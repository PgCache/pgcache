use std::collections::HashSet;
use std::sync::atomic::Ordering;

use tracing::{debug, error, trace, warn};

use super::core::WriterCore;
#[cfg(feature = "fault-injection")]
use super::core::fault;
use crate::cache::Generation;
use crate::cache::{CacheError, CacheResult, MapIntoReport, ReportExt, types::CachedQueryState};
use crate::oid::{FunctionOid, Oid};
use crate::query::Fingerprint;
use crate::result::error_chain_format;
use crate::settings::{CachePolicy, TableVerdict};

/// Maximum number of generation bumps (second chances) per eviction round.
/// Bounds re-stamping work and prevents pathological case where all queries
/// are referenced.
const MAX_BUMPS: usize = 5;

/// Pending inserts per unit of safety decay. A Pending entry loses one
/// credit per this many inserts, counted across ticks, so it is gone once
/// `divisor * credit` more first-sight queries have arrived however they
/// are paced, and the set never exceeds `divisor` times the largest stamp:
/// with the 100 floor of `dispatch::MIN_PENDING_CREDIT`, 10,000 entries in
/// cold start. The term outweighs the hit decay only when inserts exceed
/// `divisor` times the hits, so a merely high miss rate still decays on hits
/// alone (PGC-547).
pub(super) const PENDING_SAFETY_DIVISOR: u32 = 100;

/// What eviction does with one candidate.
enum CandidateAction {
    /// Pinned and Ready: bump past it (never evicted).
    PinnedBump,
    /// Referenced and Ready under CLOCK: second chance.
    ClockBump,
    /// Would be bumped but isn't Ready: revisit next round.
    Skip,
    Evict,
}

impl WriterCore {
    /// Refresh the cached `statvfs` reading for the cache PG data directory (one
    /// syscall); a no-op leaving the last reading if the data directory wasn't
    /// discovered or can't be stat'd. Disk usage is read from the filesystem,
    /// not summed via `pgcache_total_size()` (PGC-276).
    pub(super) fn disk_stats_refresh(&mut self) {
        let Some(dir) = self.data_dir.as_deref() else {
            return;
        };
        if let Some((total, available)) = crate::memory::disk_stats_bytes(dir) {
            self.disk_total = total;
            self.disk_available = available;
        }
        // Re-resolve the effective cap (config may have changed via PUT /config,
        // and the auto value tracks disk_total).
        self.disk_limit_effective = crate::memory::disk_limit_resolve(
            self.disk_total,
            self.cache.dynamic.load().disk_limit,
        );
    }

    /// Bytes in use on the cache volume (whole-filesystem, not cache-table
    /// specific). Informational gauge value.
    pub(super) fn disk_used(&self) -> u64 {
        self.disk_total.saturating_sub(self.disk_available)
    }

    /// Whether the cache volume is under disk pressure — used bytes exceed the
    /// effective `disk_limit`. `disk_total == 0` (no statvfs reading) disables
    /// disk eviction. Best-effort: reclaim sheds a bounded amount per tick and
    /// re-evaluates next tick, since DROP'd space is reclaimed asynchronously
    /// (PGC-276).
    pub(super) fn disk_pressure(&self) -> bool {
        #[cfg(feature = "fault-injection")]
        if fault::disk_pressure_forced() {
            return true;
        }
        self.disk_total != 0 && self.disk_used() > self.disk_limit_effective
    }

    /// The query-count cap eviction drives toward: the memory-derived cap
    /// (PGC-251), tightened by the fault-injection override when set.
    fn eviction_count_cap(&self) -> usize {
        let cap = self.state_view.query_count_cap.load(Ordering::Relaxed);
        #[cfg(feature = "fault-injection")]
        let cap = fault::eviction_count_cap().map_or(cap, |o| cap.min(o));
        cap
    }

    /// Run eviction loop. For CLOCK policy, uses second-chance algorithm with reference bit.
    /// For FIFO policy, evicts the oldest-registered query.
    ///
    /// `max_evictions` bounds full evictions per call (`None` = unbounded). The
    /// periodic tick passes a bound so a large count-cap overshoot is reclaimed
    /// gradually across ticks instead of stalling the single-threaded writer.
    pub(super) async fn eviction_run(&mut self, max_evictions: Option<usize>) -> CacheResult<()> {
        // Defer while a CDC frame is open: cache_query_evict / generation_purge
        // would block on the frame's uncommitted cache-table locks. Eviction is
        // periodic/best-effort — the next Ready after the frame commits runs it.
        if self.frame_holds_locks() {
            return Ok(());
        }
        let mut bumps = 0;
        let mut evicted = 0usize;

        let cache_policy = self.cache.dynamic.load().cache_policy;
        // Memory count cap (PGC-251): evict down to it. `usize::MAX` = uncapped.
        // Disk pressure is handled separately (throttle + escalating reclaim in
        // `disk_pressure_handle`, PGC-276), not here.
        let count_cap = self.eviction_count_cap();

        debug!(
            count = self.cache.cached_queries.len(),
            count_cap,
            cache_policy = ?cache_policy,
            "eviction_run entry"
        );

        // Walk candidates in generation order over a snapshot. A candidate
        // that is skipped (not Ready, see below) keeps its generation, so
        // re-reading the minimum would spin on it; the snapshot lets the round
        // move past it to the next candidate instead.
        let candidates: Vec<Generation> = self.cache.generations.iter().copied().collect();
        for candidate_gen in candidates {
            if self.cache.cached_queries.len() <= count_cap {
                break;
            }
            let Some(query) = self.cache.cached_queries.get2(&candidate_gen) else {
                continue;
            };
            let (fingerprint, pinned) = (query.fingerprint, query.pinned);
            let clock_bump_allowed = cache_policy == CachePolicy::Clock && bumps < MAX_BUMPS;
            match self.eviction_candidate_action(fingerprint, pinned, clock_bump_allowed) {
                CandidateAction::PinnedBump => {
                    crate::metrics::handles()
                        .state
                        .evictions_pinned_bump
                        .increment(1);
                    self.cache_query_generation_bump(fingerprint).await?;
                }
                CandidateAction::ClockBump => {
                    crate::metrics::handles().state.evictions_bump.increment(1);
                    self.cache_query_generation_bump(fingerprint).await?;
                    bumps += 1;
                }
                CandidateAction::Skip => {}
                CandidateAction::Evict => {
                    self.candidate_evict(fingerprint).await?;
                    bumps = 0;
                    evicted += 1;
                    if max_evictions.is_some_and(|m| evicted >= m) {
                        break;
                    }
                }
            }
        }

        // stale_entries_cleanup runs on the 1s gauges tick instead of here —
        // it is GC of dead Pending/Invalidated entries, not eviction-critical,
        // and its O(cached_queries) scan would dominate Ready handling.
        Ok(())
    }

    /// What eviction does with the candidate at the head of the generation
    /// order. A generation bump re-keys the query; a population or merge in
    /// flight is keyed by the old generation and would be abandoned with
    /// nothing to finalize or readmit it, leaving the query Loading forever
    /// (PGC-418 review). So only a Ready query is bumped; anything else that
    /// would be bumped is skipped this round and revisited once it settles.
    fn eviction_candidate_action(
        &self,
        fingerprint: Fingerprint,
        pinned: bool,
        clock_bump_allowed: bool,
    ) -> CandidateAction {
        let view = self.state_view.cached_queries.get(&fingerprint);
        let ready = view
            .as_ref()
            .is_some_and(|e| e.state == CachedQueryState::Ready);
        // Pinned queries are never evicted — bump to move past them. Unlike
        // CLOCK bumps, pinned bumps are not bounded by MAX_BUMPS.
        if pinned {
            if ready {
                trace!("pinned bump {fingerprint}");
                return CandidateAction::PinnedBump;
            }
            trace!("pinned not Ready, skipped this round {fingerprint}");
            return CandidateAction::Skip;
        }
        // CLOCK second-chance: referenced queries get bumped (bounded by
        // MAX_BUMPS). A referenced query that is not Ready keeps its chance
        // without the bump.
        let referenced = view.as_ref().is_some_and(|e| e.referenced);
        if !(clock_bump_allowed && referenced) {
            return CandidateAction::Evict;
        }
        if ready {
            trace!("clock bump {fingerprint}");
            return CandidateAction::ClockBump;
        }
        trace!("clock referenced but not Ready, skipped this round {fingerprint}");
        CandidateAction::Skip
    }

    /// Fully evict a candidate (`cache_query_evict` emits its own entry log).
    async fn candidate_evict(&mut self, fingerprint: Fingerprint) -> CacheResult<()> {
        crate::metrics::handles().state.evictions.increment(1);
        self.cache_query_evict(fingerprint).await?;
        // publication_dirty_drain drops the orphaned cache tables; the freed
        // disk space is reclaimed asynchronously and observed by a later
        // tick's statvfs read, not measured here (PGC-276).
        self.publication_dirty_drain().await
    }

    /// Disk-pressure handling on the 1 s tick (PGC-276). Disk is cheap and
    /// plentiful, so hitting the reserve is treated as an emergency ("don't fill
    /// the volume"): set the `disk_throttle` flag so dispatch stops admitting new
    /// queries, then take one escalating reclaim step per tick.
    ///
    /// Reclaim can't be a tight loop — `DROP TABLE` frees disk asynchronously and
    /// statvfs won't reflect it until a later read — so we pace it: rung 1 purges
    /// dead-generation rows, rung 2 sweeps Dirty MVs, rung 3+ drops the
    /// fewest-queries source table (least collateral). After a rung-3 drop we
    /// skip one tick so the freed space lands in statvfs before deciding again.
    pub(super) async fn disk_pressure_handle(&mut self) -> CacheResult<()> {
        let pressure = self.disk_pressure();
        self.state_view
            .disk_throttle
            .store(pressure, Ordering::Relaxed);
        if !pressure {
            self.disk_pressure_ticks = 0;
            self.disk_drop_backoff = false;
            return Ok(());
        }
        // Reclaim mutates db_cache (purge/evict/drop); defer while a frame holds
        // cache-table locks — the throttle alone holds the line until it commits.
        if self.frame_holds_locks() {
            return Ok(());
        }
        // One-tick backoff after a dramatic drop so the async reclaim shows up in
        // statvfs before we consider dropping another table.
        if self.disk_drop_backoff {
            self.disk_drop_backoff = false;
            return Ok(());
        }

        self.disk_pressure_ticks = self.disk_pressure_ticks.saturating_add(1);
        match self.disk_pressure_ticks {
            1 => {
                // Rung 1: reclaim that costs no cached content: superseded
                // generations, and snapshot tables no portal has rows in.
                let threshold = self.cache.generation_purge_threshold();
                self.generation_purge(threshold).await?;
                if self.portal_snapshot_tables_drop().await {
                    self.disk_drop_backoff = true;
                }
            }
            2 => {
                // Rung 2: truncate Dirty MV tables (queries fall back to source eval).
                self.mv_dirty_sweep().await?;
            }
            _ => {
                // Rung 3+: drop the fewest-queries source table — coarse, but disk
                // pressure is an emergency. Back off a tick afterwards. Snapshot
                // tables that went idle since rung 1 go with it.
                self.portal_snapshot_tables_drop().await;
                self.disk_reclaim_drop_smallest().await?;
                self.disk_drop_backoff = true;
            }
        }
        Ok(())
    }

    /// Drop every portal snapshot table no portal has rows in (ADR-076):
    /// its next use creates it again. Returns whether any space was freed.
    async fn portal_snapshot_tables_drop(&mut self) -> bool {
        let idle = self.state_view.portal_snapshots.idle_take();
        if idle.is_empty() {
            return false;
        }
        let names = idle.names().collect::<Vec<_>>().join(", ");
        let dropped = self
            .db_cache
            .batch_execute(&format!("DROP TABLE IF EXISTS {names}"))
            .await
            .map_into_report::<CacheError>()
            .attach_loc("dropping idle portal snapshot tables");
        match dropped {
            Ok(()) => {
                let tables = idle.dropped();
                if tables > 0 {
                    warn!(tables, "disk pressure: dropped idle portal snapshot tables");
                }
                tables > 0
            }
            Err(e) => {
                error!(
                    "portal snapshot table drop failed: {}",
                    error_chain_format(e.current_context()),
                );
                false
            }
        }
    }

    /// Emergency reclaim: drop the source cache table referenced by the fewest
    /// cached queries (least collateral) by evicting all of its queries — the
    /// last release leaves the table unreferenced, and `publication_dirty_drain`
    /// drops it, freeing disk. No-op when the cache is empty.
    async fn disk_reclaim_drop_smallest(&mut self) -> CacheResult<()> {
        let fingerprints = self
            .cache
            .update_queries
            .iter()
            .filter(|entry| entry.fingerprint_count() > 0)
            .min_by_key(|entry| entry.fingerprint_count())
            .map(|entry| entry.fingerprints().collect::<Vec<Fingerprint>>());
        let Some(fingerprints) = fingerprints else {
            return Ok(());
        };
        warn!(
            query_count = fingerprints.len(),
            "disk pressure: dropping the fewest-queries source table and invalidating its queries"
        );
        for fingerprint in fingerprints {
            crate::metrics::handles().state.evictions.increment(1);
            self.cache_query_evict(fingerprint).await?;
        }
        // Drop the now-unreferenced source cache table(s), freeing disk.
        self.publication_dirty_drain().await?;
        Ok(())
    }

    /// Bump a cached query's generation to give it a second chance in CLOCK eviction.
    /// Re-executes the query against cache DB so the CustomScan tracker re-stamps
    /// dshash entries from old_gen to new_gen.
    async fn cache_query_generation_bump(&mut self, fingerprint: Fingerprint) -> CacheResult<()> {
        let Some(query) = self.cache.cached_queries.get1(&fingerprint) else {
            return Ok(());
        };

        let old_generation = query.generation;
        let sql = query.bound.sql();

        // 1. Assign new generation (insert before removing old — keeps old gen valid for re-stamp)
        let new_generation = self.cache.generation_allocate();

        // 2. Set query generation on cache DB connection for row tracking
        let set_gen_sql = format!("SET mem.query_generation = {new_generation}");
        self.db_cache
            .batch_execute(&set_gen_sql)
            .await
            .map_into_report::<CacheError>()?;

        // 3. Re-execute query against cache DB (discard results).
        //    The CustomScan tracker side-effect updates dshash from old_gen to new_gen.
        self.db_cache
            .batch_execute(&sql)
            .await
            .map_into_report::<CacheError>()?;

        // 4. Reset query generation
        self.db_cache
            .batch_execute("SET mem.query_generation = 0")
            .await
            .map_into_report::<CacheError>()?;

        // 5. Now safe to remove old generation (rows are re-stamped)
        self.cache.generations.remove(&old_generation);
        self.population_staged_drop(fingerprint, old_generation);

        // 6. Update CachedQuery in BiHashMap (generation is key2, must remove/reinsert)
        if let Some(mut cached) = self.cache.cached_queries.remove1(fingerprint) {
            cached.generation = new_generation;
            self.cache.cached_queries.insert_overwrite(cached);
        }

        // 7. Clear reference bit and update generation in state_view
        if let Some(mut entry) = self.state_view.cached_queries.get_mut(&fingerprint) {
            entry.referenced = false;
            entry.generation = new_generation;
        }

        Ok(())
    }

    /// Pending credit lost per tick: the tick's hits, or when the Pending set's
    /// own growth dwarfs them, that growth over [`PENDING_SAFETY_DIVISOR`].
    /// The hit term is the design (a high miss rate keeps candidates longer);
    /// the growth term only bounds the set where hits never come. Inserts
    /// below one unit carry over, so a trickle is charged exactly, not
    /// rounded up to a credit per tick.
    fn pending_decay(&mut self, hit_delta: u32, insert_delta: u32) -> u32 {
        let divisor = PENDING_SAFETY_DIVISOR;
        #[cfg(feature = "fault-injection")]
        let divisor = fault::pending_safety_divisor().unwrap_or(divisor);
        let inserts = self.pending_insert_carry.saturating_add(insert_delta);
        self.pending_insert_carry = inserts % divisor;
        hit_delta.max(inserts / divisor)
    }

    /// GC dead entries across writer state and the shared state view.
    ///
    /// Four passes:
    /// - Snapshot the hit and Pending-insert counters; the hit delta seeds
    ///   dispatch-side Pending-credit sizing, and [`Self::pending_decay`]
    ///   of the two decays existing credits.
    /// - Invalidated, non-pinned entries in `cache.cached_queries` whose
    ///   generation is below the purge threshold (CLOCK-policy carryover
    ///   after CDC invalidation that wasn't readmitted).
    /// - Entries in `state_view.cached_queries`: Pending entries decay their
    ///   credit by the tick delta and are retained iff credit remains;
    ///   Invalidated entries are retained iff generation is above the purge
    ///   threshold.
    /// - Orphaned per-query entries in `state_view.metrics` whose
    ///   fingerprint no longer exists in either map.
    ///
    /// Runs on the 1s gauges tick, not per-command — see callsite.
    pub(super) fn stale_entries_cleanup(&mut self) {
        let cleanup_threshold = self.cache.generation_purge_threshold();

        let hit_delta = self.state_view.hits_since_gc.swap(0, Ordering::Relaxed);
        self.state_view
            .last_hits_per_gc
            .store(hit_delta, Ordering::Relaxed);
        let insert_delta = self
            .state_view
            .pending_inserts_since_gc
            .swap(0, Ordering::Relaxed);
        let decay = self.pending_decay(hit_delta, insert_delta);

        // Remove invalidated entries from cached_queries that are below threshold
        let stale_fingerprints: Vec<Fingerprint> = self
            .cache
            .cached_queries
            .iter()
            .filter(|q| q.invalidated && !q.pinned && q.generation < cleanup_threshold)
            .map(|q| q.fingerprint)
            .collect();

        for fp in &stale_fingerprints {
            if let Some(query) = self.cache.cached_queries.remove1(*fp) {
                self.cache
                    .update_queries_remove_fingerprint(*fp, &query.relation_oids);
                self.active_relations_release(&query.relation_oids);
            }
            self.memo_eligible_remove(*fp);
        }

        self.state_view
            .cached_queries
            .retain(|_fp, entry| match &mut entry.state {
                CachedQueryState::Pending { credit, .. } => {
                    *credit = credit.saturating_sub(decay);
                    *credit > 0
                }
                CachedQueryState::Invalidated => entry.generation >= cleanup_threshold,
                CachedQueryState::Loading | CachedQueryState::Ready => true,
            });

        self.metrics_sweep();
        self.aliases_sweep();
    }

    /// Whether `fingerprint` still names a cached query in either map.
    fn fingerprint_live(&self, fingerprint: &Fingerprint) -> bool {
        self.cache.cached_queries.contains_key1(fingerprint)
            || self.state_view.cached_queries.contains_key(fingerprint)
    }

    /// Drop per-query metrics for fingerprints no longer in either map.
    fn metrics_sweep(&self) {
        self.state_view
            .metrics
            .retain(|fp, _| self.fingerprint_live(fp));
    }

    /// Drop aliases whose fingerprint is gone from both maps. An alias
    /// inserted since the previous sweep is spared: its dispatch may still
    /// be between the Resolve reply and inserting the entry.
    fn aliases_sweep(&mut self) {
        let current_tick = self.alias_tick;
        self.alias_tick += 1;
        self.state_view.aliases.retain(|_, alias| {
            alias.tick >= current_tick || self.fingerprint_live(&alias.fingerprint)
        });
    }

    /// Promote generation-0 entries to `generation_counter + 1` so they become
    /// purgeable in future cycles. Only bumps the counter if entries were promoted.
    async fn generation_zero_promote(&mut self) -> CacheResult<()> {
        let new_gen = self.cache.generation_counter.next();
        let promoted: i64 = self
            .db_cache
            .query_one(
                "SELECT pgcache_generation_zero_promote($1)",
                &[&new_gen.get()],
            )
            .await
            .map_into_report::<CacheError>()?
            .get(0);

        if promoted > 0 {
            self.cache.generation_counter = new_gen;
            debug!("promoted {promoted} gen-0 entries to generation {new_gen}");
        }

        Ok(())
    }

    /// Purge rows with generation <= threshold.
    /// First promotes any gen-0 entries so they become purgeable in future cycles.
    ///
    /// Returns `Ok(0)` *without purging* while a CDC frame is open (the purge
    /// is deferred to `CommitMark`). Callers must not treat that `0` as
    /// "nothing to reclaim" — the deferred purge runs once the frame commits.
    pub(super) async fn generation_purge(&mut self, threshold: Generation) -> CacheResult<i64> {
        // Defer while a CDC frame is open: pgcache_purge_rows DELETEs source
        // cache-table rows on db_cache, which would block on the frame's
        // uncommitted locks. Record the intent; flushed after frame_commit.
        if self.frame_holds_locks() {
            self.purge_pending = true;
            return Ok(0);
        }
        debug!(threshold = threshold.get(), "generation_purge entry");
        self.generation_zero_promote().await?;

        if threshold > Generation::ZERO {
            let deleted: i64 = self
                .db_cache
                .query_one("SELECT pgcache_purge_rows($1)", &[&threshold.get()])
                .await
                .map_into_report::<CacheError>()?
                .get(0);
            debug!(
                threshold = threshold.get(),
                deleted, "generation_purge complete"
            );
            Ok(deleted)
        } else {
            Ok(0)
        }
    }
    /// Invalidate all cached queries that reference a table.
    pub(super) async fn cache_table_invalidate(&mut self, relation_oid: Oid) -> CacheResult<()> {
        let fingerprints: Vec<Fingerprint> = self
            .cache
            .cached_queries
            .iter()
            .filter(|q| q.relation_oids.contains(&relation_oid))
            .map(|q| q.fingerprint)
            .collect();

        for fp in fingerprints {
            self.cache_query_evict(fp).await?;
        }
        Ok(())
    }

    /// What the table filter, as it stands now, makes of a table.
    pub(super) fn table_verdict(&self, schema: &str, name: &str) -> TableVerdict {
        self.cache
            .dynamic
            .load()
            .table_filter
            .table_verdict(Some(schema), name)
    }

    /// Evict the cached queries on every table the table filter has come
    /// to refuse, at most `budget` a call so a table with many queries
    /// does not stall the writer: a table excluded or dropped from the
    /// allowlist at runtime stops being served and maintained. Registration
    /// refuses the tables meanwhile, so the pass ends; the publication
    /// drain drops their cache tables as it does any table no query
    /// references.
    pub(super) async fn filtered_tables_evict(&mut self, budget: usize) -> CacheResult<()> {
        let filter = {
            let config = self.cache.dynamic.load();
            if config.table_filter == self.table_filter_applied {
                return Ok(());
            }
            config.table_filter.clone()
        };
        let refused: HashSet<Oid> = self
            .cache
            .tables
            .iter()
            .filter(|table| {
                filter.table_verdict(Some(&table.schema), &table.name) != TableVerdict::Cacheable
            })
            .map(|table| table.relation_oid)
            .collect();
        let mut fingerprints: Vec<Fingerprint> = Vec::new();
        if !refused.is_empty() {
            fingerprints.extend(
                self.cache
                    .cached_queries
                    .iter()
                    .filter(|q| q.relation_oids.iter().any(|oid| refused.contains(oid)))
                    .map(|q| q.fingerprint)
                    .take(budget.saturating_add(1)),
            );
        }
        let complete = fingerprints.len() <= budget;
        fingerprints.truncate(budget);
        for fingerprint in fingerprints {
            self.cache_query_evict(fingerprint).await?;
        }
        // Left unset while queries remain, so the next call continues.
        if complete {
            self.table_filter_applied = filter;
        }
        self.publication_dirty_drain().await
    }

    /// Evict every query that calls the function `oid` (PGC-578): its body
    /// or definition changed on origin, so what the entries hold was
    /// computed by the old one.
    pub(super) async fn cache_functions_invalidate(
        &mut self,
        oids: &HashSet<FunctionOid>,
    ) -> CacheResult<()> {
        if oids.is_empty() {
            return Ok(());
        }
        let fingerprints: Vec<Fingerprint> = self
            .cache
            .cached_queries
            .iter()
            .filter(|q| q.function_oids.iter().any(|oid| oids.contains(oid)))
            .map(|q| q.fingerprint)
            .collect();
        for fp in fingerprints {
            self.cache_query_evict(fp).await?;
        }
        Ok(())
    }

    /// Fully evict a cached query: remove from all data structures and purge rows.
    /// Used by the eviction loop and schema-change (table) invalidation.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub(super) async fn cache_query_evict(&mut self, fingerprint: Fingerprint) -> CacheResult<()> {
        let Some(query) = self.cache.cached_queries.remove1(fingerprint) else {
            trace!(fingerprint = %fingerprint, "cache_query_evict: not found, skipping");
            return Ok(());
        };

        debug!(
            fingerprint = %fingerprint,
            generation = query.generation.get(),
            relation_oids = ?query.relation_oids,
            "cache_query_evict entry"
        );
        if let Some(mut m) = self.state_view.metrics.get_mut(&fingerprint) {
            m.eviction_count += 1;
            m.cached_since_ns = None;
        }
        // Removal paths defer publication sync to the end-of-command drain
        // (publication_dirty_drain) — stale subscriptions to the dropped
        // oid are filtered out by the writer ignoring its CDC events.
        self.active_relations_release(&query.relation_oids);

        let prev_generation_threshold = self.cache.generation_purge_threshold();

        // Remove generation from tracking
        self.cache.generations.remove(&query.generation);
        self.population_staged_drop(fingerprint, query.generation);

        // Drop the MV table (if any) before removing the state_view entry so we
        // can read the mv_state. Errors are logged but don't abort the eviction.
        // Unlike the other db_cache maintenance, this is NOT frame-deferred:
        // MV tables (pgcache_mv schema) are never written by the frame, which
        // only touches source cache tables — so a DROP here can't deadlock on
        // the frame's locks even when reached in-frame (e.g. via truncate
        // invalidation).
        let mv_state = self
            .state_view
            .cached_queries
            .get(&fingerprint)
            .map(|v| v.mv.state());
        if let Some(mv_state) = mv_state
            && let Err(e) = self.mv_drop(fingerprint, mv_state).await
        {
            error!(
                "mv drop on eviction failed for {fingerprint}: {}",
                error_chain_format(e.current_context()),
            );
        }

        // Remove from state view
        self.state_view.cached_queries.remove(&fingerprint);
        // Removing the memo slot turns any orphan memo stale at once (ADR-045):
        // once the query leaves `update_queries`/`eval_index` no CDC row bumps it,
        // so a re-registration could otherwise serve it before re-capture.
        self.memo_eligible_remove(fingerprint);

        // Drain coalesced waiters parked on the now-removed query (eviction can
        // remove a Loading query whose waiters would otherwise never be drained).
        self.waiters_fail(fingerprint);
        self.waiters_release_request(fingerprint);

        self.cache
            .update_queries_remove_fingerprint(fingerprint, &query.relation_oids);

        // Purge generations when the threshold moved and the cache volume is
        // under disk pressure (statvfs, PGC-276).
        let new_threshold = self.cache.generation_purge_threshold();
        if new_threshold > prev_generation_threshold && self.disk_pressure() {
            self.generation_purge(new_threshold).await?;
        }

        Ok(())
    }
}
