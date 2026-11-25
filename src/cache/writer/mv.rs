//! Writer-side MV operations: build dispatch and completion, dirty-marking,
//! eviction helpers.
//!
//! First-pop and rebuild share a single state-machine — the `has_table` bit
//! carried by `Pending` / `Scheduled` / `Building` tells the build which SQL
//! variant to run (`CREATE UNLOGGED TABLE AS` for first-pop,
//! `BEGIN; DELETE; INSERT; COMMIT;` for rebuild) and whether a Measure gate
//! is still owed (only before the first successful build).
//!
//! Build SQL runs off-thread (`mv_build.rs`) so a backlog of builds never
//! blocks CDC apply, but all `MvState` transitions stay on the writer: the
//! `Fresh` flip is serialized against CDC dirty-marking, so a build raced by
//! a relevant change is always observed as `BuildingDirty` at completion and
//! discarded (the data a build reads is snapshot-consistent either way; the
//! race is only about whether the table may claim to be current).

use std::sync::Arc;
use std::time::Instant;

use tracing::{debug, error, trace};

use super::core::WriterCore;
use super::mv_build::{MvBuildContext, mv_build_spawn};
use crate::cache::update_query::ChangeRelevance;
use crate::cache::{
    CacheError, CacheResult, MapIntoReport, ReportExt,
    messages::{MvBuildOutcome, QueryCommand},
    mv::{MvServePlan, MvState, mv_table_name},
    types::CachedQueryState,
};
use crate::oid::Oid;
use crate::pg::protocol::ByteString;
use crate::query::constraint_index::row_value_forms;
use crate::query::constraints::ColumnRange;
use crate::query::{Fingerprint, FingerprintSet};
use crate::result::error_chain_format;

impl WriterCore {
    /// Pinned queries bypass the dispatch-driven "first hit triggers MV
    /// build" flow so they stay warm across startup and readmits. Called from
    /// the Ready handler. Performs the same check-and-transition the
    /// dispatch would do on first hit and self-sends an `MvBuild` command.
    pub(super) fn mv_pinned_bootstrap(&self, fingerprint: Fingerprint) {
        let is_pinned = self
            .cache
            .cached_queries
            .get1(&fingerprint)
            .is_some_and(|q| q.pinned);
        if !is_pinned {
            return;
        }
        let Some(mut view) = self.state_view.cached_queries.get_mut(&fingerprint) else {
            return;
        };
        let MvState::Pending { has_table } = view.mv.state() else {
            return;
        };
        // Discard-backoff (PGC-364): a suppressed pinned entry is scheduled by
        // a later hit once the cooldown passes.
        if !view.mv.build_permitted(Instant::now()) {
            return;
        }
        // Pending → Scheduled: neither state is memo-eligible, so there's no
        // eligibility to record.
        view.mv.state_set(MvState::Scheduled { has_table });
        drop(view);
        let _ = self.query_tx.send(QueryCommand::MvBuild { fingerprint });
    }

    /// Handle `QueryCommand::MvBuild`. Precondition: `mv_state ==
    /// Scheduled { .. }` (set by the dispatch or pinned bootstrap before
    /// the command was enqueued) and source-row state `Ready`.
    ///
    /// Snapshot the build context, flip `Scheduled → Building`, and spawn the
    /// SQL onto the shared runtime. The build reports back via
    /// `MvBuildComplete`; `mv_build_complete` applies the terminal transition.
    ///
    /// At most one build task per fingerprint may ever be in flight: build
    /// tasks share one MV table per fingerprint, so a second task (possible
    /// when the entry was evicted mid-build and re-registered) would race the
    /// first at the SQL level. A dispatch that finds the fingerprint in
    /// flight leaves the entry `Scheduled`; the completion handler
    /// re-dispatches it.
    pub(super) fn mv_build_dispatch(&mut self, fingerprint: Fingerprint) {
        if self.mv_builds_inflight.contains(&fingerprint) {
            trace!("mv build: deferred for {fingerprint} (prior build in flight)");
            return;
        }
        let Some(ctx) = self.mv_context_snapshot(fingerprint) else {
            trace!("mv build: precondition not met for {fingerprint}");
            crate::metrics::handles().mv.skipped_rebuilds.increment(1);
            return;
        };
        self.mv_builds_inflight.insert(fingerprint);
        self.mv_state_write(
            fingerprint,
            MvState::Building {
                has_table: ctx.has_table,
            },
        );
        mv_build_spawn(
            &self.runtime,
            &self.mv_build_pool,
            ctx,
            self.query_tx.clone(),
        );
    }

    /// Handle `QueryCommand::MvBuildComplete`: apply the state transition for
    /// a finished build task. Running here (not in the task) serializes the
    /// `Fresh` flip against CDC dirty-marking — a build raced by a relevant
    /// change always lands in `BuildingDirty` first and is discarded.
    ///
    /// The in-flight guard means this completion belongs to the only build
    /// that exists for the fingerprint. A state other than `Building*` means
    /// the entry was evicted (and possibly re-registered) while the build
    /// ran — the outcome is discarded and any table the build left behind is
    /// dropped so the new incarnation starts clean.
    pub(super) async fn mv_build_complete(
        &mut self,
        fingerprint: Fingerprint,
        outcome: MvBuildOutcome,
    ) {
        self.mv_builds_inflight.remove(&fingerprint);

        // Did the finished build leave a table on disk? `Built` always does;
        // `Failed` only when it started against an existing table (a failed
        // first build drops its own partial table in task cleanup, but a
        // failed rebuild rolls back to the pre-existing table).
        let table_remains = matches!(
            outcome,
            MvBuildOutcome::Built { .. } | MvBuildOutcome::Failed { has_table: true }
        );

        let state = self
            .state_view
            .cached_queries
            .get(&fingerprint)
            .map(|v| v.mv.state());

        let Some(state) = state else {
            // Evicted during the build. Eviction skipped the MV drop (the
            // build held locks on the table); drop the orphan now that the
            // build has finished and released them.
            if table_remains {
                self.mv_table_drop(fingerprint).await;
            }
            return;
        };

        match state {
            MvState::Building { .. } | MvState::BuildingDirty { .. } => {
                self.mv_build_outcome_apply(fingerprint, state, outcome)
                    .await;
            }
            MvState::Scheduled { .. } => {
                // The entry was evicted and re-registered mid-build, and its
                // first hit re-scheduled while this build was still in
                // flight (dispatch deferred on the in-flight guard). Discard
                // this build's result and start the deferred one.
                if table_remains {
                    self.mv_table_drop(fingerprint).await;
                }
                trace!("mv build: stale completion for {fingerprint}, dispatching deferred build");
                self.mv_build_dispatch(fingerprint);
            }
            MvState::Skipped | MvState::Ineligible | MvState::Pending { .. } | MvState::Fresh => {
                // Entry was reset by a re-registration path while the build
                // ran; the new entry expects no table. (`Fresh` is
                // unreachable here — the new incarnation can't complete a
                // build while this one held the in-flight guard — but is
                // handled the same way for safety.)
                debug!(
                    "mv build: state moved to {state:?} during build for {fingerprint}, \
                     discarding outcome"
                );
                if table_remains {
                    self.mv_table_drop(fingerprint).await;
                }
            }
        }
    }

    /// Apply a build outcome to the incarnation that started it (state is
    /// `Building` or `BuildingDirty`).
    async fn mv_build_outcome_apply(
        &mut self,
        fingerprint: Fingerprint,
        state: MvState,
        outcome: MvBuildOutcome,
    ) {
        match outcome {
            MvBuildOutcome::Built {
                output_columns,
                was_first_build,
            } => {
                // State re-check only matters for first-pop: CREATE TABLE AS is
                // atomic but not transactional with any follow-up — if source-row
                // state flipped during the async SQL, drop the (now stale) table
                // and retry. Rebuild is fully wrapped in BEGIN/COMMIT and takes
                // the same snapshot-consistent "overlapping read" accommodation
                // as the existing design.
                if was_first_build && !self.source_row_state_is_ready(fingerprint) {
                    debug!(
                        "mv build: source-row state changed during first build for {fingerprint}, \
                         dropping and resetting"
                    );
                    self.mv_table_drop(fingerprint).await;
                    self.mv_state_write(fingerprint, MvState::Pending { has_table: false });
                    return;
                }

                if matches!(state, MvState::Building { .. }) {
                    let installed =
                        self.state_view
                            .cached_queries
                            .get_mut(&fingerprint)
                            .map(|mut view| {
                                let plan = view.serving.as_ref().and_then(|serving| {
                                    MvServePlan::new(fingerprint, &serving.bound, output_columns)
                                });
                                let installed = plan.is_some();
                                if let Some(plan) = plan {
                                    view.mv.serve_plan = Some(Arc::new(plan));
                                    view.mv.fresh_mark(Instant::now());
                                }
                                installed
                            });
                    if installed == Some(false) {
                        // The classifier admits only shapes whose ORDER BY the MV
                        // can express; reaching here is a regression, not a
                        // behavior change — serve from source rows for good.
                        error!("mv build: {fingerprint} has no MV serve plan; marking ineligible");
                        self.mv_table_drop(fingerprint).await;
                        self.mv_state_write(fingerprint, MvState::Ineligible);
                        return;
                    }
                    self.mv_state_write(fingerprint, MvState::Fresh);
                    crate::metrics::handles().mv.rebuilds.increment(1);
                    trace!("mv build: fresh for {fingerprint}");
                } else {
                    // BuildingDirty: a CDC change relevant to this query landed
                    // while the build was in flight; the table contents predate it.
                    self.mv_waste_record(fingerprint);
                    self.mv_state_write(fingerprint, MvState::Pending { has_table: true });
                    crate::metrics::handles().mv.skipped_rebuilds.increment(1);
                    trace!("mv build: discarded (dirtied in flight) for {fingerprint}");
                }
            }
            MvBuildOutcome::Ineligible => {
                // Gate verdict is sticky regardless of in-flight dirtying —
                // no table was created (the gate runs before CREATE).
                self.mv_state_write(fingerprint, MvState::Ineligible);
                trace!("mv build: size gate failed for {fingerprint}");
            }
            MvBuildOutcome::Failed { has_table } => {
                // A failed build is a no-payoff build: without this, a
                // persistently failing build would be retried on every hit.
                self.mv_waste_record(fingerprint);
                self.mv_state_write(fingerprint, MvState::Pending { has_table });
            }
        }
    }

    /// `DROP TABLE IF EXISTS` for a fingerprint's MV table on the writer's
    /// cache connection, logging failures. Safe to run from completion
    /// handling: the build task has finished, so no build locks are held.
    async fn mv_table_drop(&self, fingerprint: Fingerprint) {
        let mv_table = mv_table_name(fingerprint);
        if let Err(e) = self
            .db_cache
            .batch_execute(&format!("DROP TABLE IF EXISTS {mv_table}"))
            .await
            .map_into_report::<CacheError>()
        {
            error!(
                "mv table drop failed for {fingerprint}: {}",
                error_chain_format(e.current_context()),
            );
        }
    }

    /// Snapshot everything a build task needs from the state_view entry and
    /// the writer-only catalog (`core.cache`). Returns None when the entry is
    /// missing, `mv_state` isn't `Scheduled { .. }`, or the source-row state
    /// isn't `Ready` (races resolved at the call site).
    fn mv_context_snapshot(&self, fingerprint: Fingerprint) -> Option<MvBuildContext> {
        let view = self.state_view.cached_queries.get(&fingerprint)?;
        let MvState::Scheduled { has_table } = view.mv.state() else {
            return None;
        };
        if view.state != CachedQueryState::Ready {
            return None;
        }
        let bound = Arc::clone(&view.serving.as_ref()?.bound);
        let shape_gate = view.mv.shape_gate;
        // MV body uses its own cap (joins only); independent of the
        // source-row population cap in the view's serving.
        let max_limit = view.mv.limit;
        let generation = view.generation;
        let output_columns = view
            .mv
            .serve_plan
            .as_ref()
            .map(|plan| Arc::clone(&plan.output_columns));
        drop(view);

        // Real source-row count from the origin population (set at ready-mark).
        // `0`/absent means the query reached Ready without self-populating
        // (subsumed, etc.) — treat as unmeasured so the gate counts the cache.
        let populated_rows = self
            .state_view
            .metrics
            .get(&fingerprint)
            .map(|m| m.population_row_count)
            .filter(|&n| n > 0);

        let dynamic = self.cache.dynamic.load();
        Some(MvBuildContext {
            fingerprint,
            has_table,
            shape_gate,
            max_limit,
            generation,
            bound,
            output_columns,
            populated_rows,
            mv_size_ratio: u64::from(dynamic.mv_size_ratio),
            mv_compute_min_rows: dynamic.mv_compute_min_rows,
        })
    }

    fn source_row_state_is_ready(&self, fingerprint: Fingerprint) -> bool {
        self.state_view
            .cached_queries
            .get(&fingerprint)
            .is_some_and(|v| v.state == CachedQueryState::Ready)
    }

    /// Apply the dirty transition (`MvState::dirtied`) for this fingerprint:
    /// `Fresh → Pending { has_table: true }`, `Building → BuildingDirty`,
    /// with the discard-backoff bookkeeping folded in (`MvMeta::dirty_apply`,
    /// PGC-364). No-op for any other state — dirty-marking has no meaningful
    /// effect. Stays `&self` (DashMap interior mutability) so the CDC
    /// invalidation loops, which hold an immutable borrow of `core`, can call
    /// it inline.
    pub(super) fn mv_dirty_mark(&self, fingerprint: Fingerprint) {
        // Only the writer makes an MV dirtiable (dispatch flips Pending to
        // Scheduled and nothing else), so one that reads as not dirtiable
        // needs neither the shard's write lock nor the clock.
        if !self.mv_dirty_eval_required(fingerprint) {
            return;
        }
        if let Some(mut view) = self.state_view.cached_queries.get_mut(&fingerprint) {
            view.mv.dirty_apply(Instant::now());
        }
    }

    /// Record a no-payoff build for this fingerprint (discard-backoff,
    /// PGC-364). No-op when the entry is gone.
    fn mv_waste_record(&self, fingerprint: Fingerprint) {
        if let Some(mut view) = self.state_view.cached_queries.get_mut(&fingerprint) {
            view.mv.waste_record(Instant::now());
        }
    }

    /// Dirty-mark every dirtyable MV whose constraints the removed row could
    /// satisfy, via a point-probe over the relation's `eval_index` (PGC-292) —
    /// O(candidates) instead of O(queries-on-relation). Used on CDC removals
    /// (DELETE / UPDATE-out / PK-change): the old image can't be evaluated
    /// precisely (under REPLICA IDENTITY DEFAULT it carries only the PK), so
    /// non-PK columns probe as `Unknown` — a wildcard matching every query
    /// constraining that column, so a query the row may have departed on a
    /// changed non-PK column is still marked (never under-returns; preserves the
    /// PGC-254/265 departure-safety the prior relation-wide scan provided).
    /// `mv_dirty_mark` self-gates (Fresh and Building only).
    ///
    /// `pk_only` forces non-PK columns to `Unknown` even when `old_row` carries
    /// values for them: UPDATE / UPDATE-out pass the *new* tuple (the old non-PK
    /// values are gone), so only its PK is trustworthy. DELETE passes the genuine
    /// old image with `pk_only = false` — exact under REPLICA IDENTITY FULL,
    /// PK-only (via absent-column `Unknown`) under DEFAULT.
    /// Candidate queries a *removed* row image could have belonged to: the
    /// `eval_index` point probe on the old image. `pk_only` forces the `Unknown`
    /// wildcard for non-PK columns, so the probe over-returns rather than
    /// under-returns. Since PGC-255 this is the recovery ladder's *fallback* —
    /// batch-covered events probe the recovered old image with real values
    /// instead. Shared by MV dirty-marking and the memo-eviction pass (ADR-045).
    ///
    /// Fills a caller-provided scratch set (cleared first). The old-image wildcard
    /// probe over-returns to a large set; reusing the buffer keeps that big backing
    /// allocation instead of re-allocating it per row (PGC-341/344).
    pub(super) fn eval_candidates_removed_into(
        &self,
        relation_oid: Oid,
        old_row: &[Option<ByteString>],
        pk_only: bool,
        out: &mut FingerprintSet,
    ) {
        let (Some(update_queries), Some(table_metadata)) = (
            self.cache.update_queries.get(&relation_oid),
            self.cache.tables.get1(&relation_oid),
        ) else {
            out.clear();
            return;
        };
        update_queries.eval_candidates_into(
            |column| {
                if pk_only
                    && !table_metadata
                        .columns
                        .get(column)
                        .is_some_and(|m| m.is_primary_key)
                {
                    [Some(ColumnRange::Unknown), None, None]
                } else {
                    row_value_forms(table_metadata, old_row, column)
                }
            },
            out,
        );
    }

    /// Dirty-mark a precomputed candidate set (self-gating per fingerprint).
    /// Lets a caller that already ran the old-image probe for the memo pass
    /// reuse it for MV instead of probing the `eval_index` twice (ADR-045).
    /// O(candidates): `mv_dirty_mark` self-gates, so non-dirtiable entries are
    /// cheap no-ops. `relevance` keeps an MV the change cannot touch current
    /// (PGC-404); a dirtyable one so kept is counted as a skipped dirty.
    pub(super) fn mv_dirty_mark_candidates(
        &self,
        relation_oid: Oid,
        candidates: &FingerprintSet,
        relevance: ChangeRelevance<'_>,
    ) {
        let update_queries = self.cache.update_queries.get(&relation_oid);
        for &fingerprint in candidates {
            if update_queries.is_none_or(|queries| relevance.touches(queries, fingerprint)) {
                self.mv_dirty_mark(fingerprint);
            } else if self.mv_dirty_eval_required(fingerprint) {
                crate::metrics::handles().mv.dirty_skipped.increment(1);
            }
        }
    }

    /// Whether this query's MV state can still be dirtied by a CDC change
    /// (`Fresh` or `Building`). Only these queries need full CDC evaluation
    /// (so `mv_dirty_mark` can fire on a match); other states are
    /// short-circuitable in the membership check.
    pub(super) fn mv_dirty_eval_required(&self, fingerprint: Fingerprint) -> bool {
        self.state_view
            .cached_queries
            .get(&fingerprint)
            .is_some_and(|view| view.mv.state().dirtied().is_some())
    }

    /// Eviction pre-sweep: truncate every MV in `Pending { has_table: true }`
    /// so the bytes are reclaimed before we start evicting live cache entries.
    ///
    /// These entries hold rows that will never be served — dead weight until
    /// the next hit rebuilds or eviction drops the table. Reclaiming them first
    /// means size pressure preferentially removes dead weight rather than
    /// evicting cache entries that might still be useful. The table persists
    /// (empty) so the next rebuild's `BEGIN; DELETE; INSERT; COMMIT` still
    /// hits an existing table; state stays `Pending { has_table: true }` so
    /// dispatches keep falling through.
    ///
    /// Does **not** touch `Scheduled { .. }` (a build is queued; truncating
    /// would churn), `Building { .. }` / `BuildingDirty { .. }` (the build
    /// task holds locks on the table — truncating would block the writer), or
    /// `Fresh` (still serving the fast path). Collects fingerprints into a
    /// Vec first so we don't hold a DashMap guard across awaits.
    pub(super) async fn mv_dirty_sweep(&self) -> CacheResult<()> {
        let dirty: Vec<Fingerprint> = self
            .state_view
            .cached_queries
            .iter()
            .filter(|entry| entry.mv.state() == MvState::Pending { has_table: true })
            .map(|entry| *entry.key())
            .collect();

        if dirty.is_empty() {
            return Ok(());
        }

        for fingerprint in dirty {
            let mv_table = mv_table_name(fingerprint);
            if let Err(e) = self
                .db_cache
                .batch_execute(&format!("TRUNCATE {mv_table}"))
                .await
                .map_into_report::<CacheError>()
                .attach_loc("truncating dirty MV in eviction sweep")
            {
                error!(
                    "mv dirty-sweep truncate failed for {fingerprint}: {}",
                    error_chain_format(e.current_context()),
                );
            } else {
                crate::metrics::handles().mv.dirty_truncates.increment(1);
            }
        }

        Ok(())
    }

    /// Drop the MV table for a fingerprint if its state indicates an on-disk
    /// table exists. Called from `cache_query_evict` before the `CachedQueryView`
    /// entry is removed. The caller is expected to pass the current `mv_state`
    /// read just before the evict (post-read the state_view entry will be gone).
    pub(super) async fn mv_drop(
        &self,
        fingerprint: Fingerprint,
        mv_state: MvState,
    ) -> CacheResult<()> {
        // An in-flight build task holds locks on the MV table; dropping now
        // would block the writer until the build finishes. Defer to the
        // MvBuildComplete handler, which drops the table when the entry is gone.
        if matches!(
            mv_state,
            MvState::Building { .. } | MvState::BuildingDirty { .. }
        ) {
            return Ok(());
        }
        if !mv_state.has_table() {
            return Ok(());
        }
        let mv_table = mv_table_name(fingerprint);
        self.db_cache
            .batch_execute(&format!("DROP TABLE IF EXISTS {mv_table}"))
            .await
            .map_into_report::<CacheError>()
            .attach_loc("dropping MV table on eviction")?;
        Ok(())
    }

    /// The single choke point for writing an MV's state: `MvMeta.state` is
    /// writer-module-private, so every writer transition routes here. No-op when
    /// the entry is gone (evicted during a build).
    pub(super) fn mv_state_write(&mut self, fingerprint: Fingerprint, new_state: MvState) {
        let Some(mut view) = self.state_view.cached_queries.get_mut(&fingerprint) else {
            return;
        };
        view.mv.state_set(new_state);
        let eligible = view.mv.memo_eligible();
        drop(view);
        self.memo_eligibility_record(fingerprint, eligible);
    }
}
