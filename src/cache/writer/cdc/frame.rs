use std::borrow::Cow;
use std::sync::atomic::Ordering;
#[cfg(feature = "fault-injection")]
use std::time::Duration;

use ecow::EcoString;
#[cfg(feature = "fault-injection")]
use tokio::time::sleep;
use tracing::{error, info};

use super::dispatch::fault_cdc_commit_deadlock_sql;
use super::segment_eval::{BatchEvalView, SegmentEvents, SegmentMembership};
use super::toast_repair::toasted_column_names;
use super::{RelationRow, RelationUpdate, WriterCdc};
use crate::cache::memo::SlotKey;
use crate::cache::writer::core::WriterCore;
use crate::cache::writer::deadlock::{SQLSTATE_DEADLOCK, cache_error_sqlstate};
use crate::cache::writer::frame::{
    FRAME_BUF_CAPACITY, FRAME_ROWS_CAPACITY, FrameRowEvent, FrameState, ToastState,
};
use crate::cache::writer::staging::EventStamp;
use crate::cache::{CacheError, CacheResult, MapIntoReport, ReportExt};
use crate::oid::Oid;
use crate::pg::Lsn;
use crate::query::Fingerprint;

impl WriterCdc {
    /// Finish a buffered statement: append the separator, then chunk-flush if
    /// `frame_buf` has grown past `FRAME_BUF_CAPACITY` (bounds memory for large
    /// source transactions). The chunk goes out inside the open frame txn
    /// (`BEGIN` was buffered as the first write), which stays open server-side
    /// until the `COMMIT` at `frame_commit`. The flag is set before the send so
    /// `40P01` recovery knows a `BEGIN` reached the server.
    pub(super) async fn frame_write_finish(&mut self, core: &mut WriterCore) -> CacheResult<()> {
        core.frame_buf.push_str("; ");
        if core.frame_buf.len() >= FRAME_BUF_CAPACITY {
            core.frame_chunk_flushed = true;
            self.cdc_write_conn
                .batch_execute(&core.frame_buf)
                .await
                .map_into_report::<CacheError>()?;
            core.frame_buf.clear();
        }
        Ok(())
    }

    /// Flush the frame's buffered writes as a single `BEGIN; …; COMMIT`
    /// round-trip (PGC-228). A write-less frame stayed `Active` and flushes
    /// nothing (its invalidations flush separately at `CommitMark`). If chunks
    /// were already flushed, `frame_buf` holds only the tail + `COMMIT`.
    async fn frame_commit(&mut self, core: &mut WriterCore) -> CacheResult<()> {
        if core.frame_state == FrameState::TxnOpen {
            if let Some(failing) = fault_cdc_commit_deadlock_sql() {
                core.frame_buf.push_str(failing);
            }
            core.frame_buf.push_str("COMMIT");
            self.cdc_write_conn
                .batch_execute(&core.frame_buf)
                .await
                .map_into_report::<CacheError>()?;
            core.frame_buf.clear();
            core.frame_buf_relations.clear();
            core.frame_state = FrameState::Idle;
        }
        Ok(())
    }

    /// `40P01` aborted the frame: discard buffered writes, roll back the
    /// server-side txn if a chunk had already opened one, and enter `Recovering`
    /// (relation-level recovery happens at `CommitMark`, PGC-147).
    pub(super) async fn frame_recover_enter(&mut self, core: &mut WriterCore) -> CacheResult<()> {
        // A batch that failed after its `BEGIN` leaves the session in an
        // aborted txn block, as an already-flushed chunk does: only a
        // ROLLBACK ends it. A frame not yet `TxnOpen` sent nothing.
        if core.frame_chunk_flushed || core.frame_state == FrameState::TxnOpen {
            self.cdc_write_conn
                .batch_execute("ROLLBACK")
                .await
                .map_into_report::<CacheError>()?;
        }
        core.frame_buf.clear();
        core.frame_buf_relations.clear();
        // Unreplayed row events are dropped — relation-level recovery
        // (evict + truncate) supersedes whatever they would have applied.
        core.frame_rows.clear();
        // Rolled-back deletes/truncates must not affect population merges — the
        // rows may still exist (PGC-250). The recovery's own truncate re-adds the
        // affected relations in `frame_recover`.
        core.frame_deleted_keys.clear();
        core.frame_toast_stale_keys.clear();
        core.frame_fallback_matches.clear();
        core.frame_truncated_relations.clear();
        core.batch_deleted_pks.clear();
        core.toast_overlay_reset();
        core.batch_toast_guard_oids.clear();
        core.frame_state = FrameState::Recovering;
        Ok(())
    }

    /// Apply the frame's deferred invalidations just before `COMMIT` — atomic
    /// with the maintenance, past the last deadlock-retriable point (a bare
    /// `COMMIT` under READ COMMITTED can't `40P01`).
    async fn frame_invalidations_flush(&mut self, core: &mut WriterCore) -> CacheResult<()> {
        if core.frame_invalidations.is_empty() {
            return Ok(());
        }
        // Collected out: `cache_query_cdc_invalidate` needs `&mut core`, so we
        // can't hold a borrow of `core.frame_invalidations` across the loop.
        let fps: Vec<Fingerprint> = core.frame_invalidations.iter().copied().collect();
        // Count only fingerprints that actually transitioned (Ready→Invalidated
        // or FIFO-evicted), not every enqueue: the same standing-invalidated
        // query gets re-flagged each frame it keeps matching writes, and counting
        // those no-ops inflated the metric ~8x over real transitions.
        let mut count = 0u64;
        for fp in fps {
            if core
                .cache_query_cdc_invalidate(fp)
                .await
                .attach_loc("flushing deferred invalidation")?
            {
                count += 1;
            }
        }
        crate::metrics::handles().cdc.invalidations.increment(count);
        Ok(())
    }

    /// Recover an aborted (`40P01`) frame: evict every query over the affected
    /// relations, then truncate those cache tables in a dedicated txn — a
    /// skipped Delete/Truncate may have left rows origin no longer has, and
    /// the queries repopulate from origin anyway.
    async fn frame_recover(&mut self, core: &mut WriterCore) -> CacheResult<()> {
        // Collected out: `cache_table_invalidate` needs `&mut core`.
        let oids: Vec<Oid> = core.frame_relation_oids.iter().copied().collect();
        info!(
            relations = oids.len(),
            "cdc frame recovery: invalidating + truncating affected relations"
        );
        // Evict first so no query can read a mid-truncate cache table. Memos
        // need no separate handling: eviction removes the query from
        // `cached_queries`, so it is not Ready and its orphan memo is unreachable
        // (re-captured on re-register) — exactly as for a normal TRUNCATE.
        for oid in &oids {
            core.cache_table_invalidate(*oid)
                .await
                .attach_loc("recover: invalidating affected relation")?;
        }
        // Like an explicit TRUNCATE, abort in-flight populations over these
        // relations whose snapshot predates the recovery (PGC-250); stamped with
        // the commit LSN at CommitMark.
        core.batch_truncated_relations.extend(oids.iter().copied());
        if let Some(truncate) = Self::truncate_sql_build(core, oids.into_iter()) {
            self.cdc_write_conn
                .batch_execute(&format!("BEGIN; {truncate}; COMMIT"))
                .await
                .map_into_report::<CacheError>()
                .attach_loc("recover: truncating affected cache tables")?;
        }
        Ok(())
    }

    /// `40P01` from a DML handler → enter `Recovering` and swallow (PGC-147);
    /// any other error propagates (cache subsystem reset, as before).
    async fn frame_dml_result(
        &mut self,
        core: &mut WriterCore,
        r: CacheResult<()>,
    ) -> CacheResult<()> {
        let Err(e) = r else { return Ok(()) };
        if core.frame_state != FrameState::Recovering
            && cache_error_sqlstate(e.current_context()) == Some(SQLSTATE_DEADLOCK)
        {
            info!(
                relations = core.frame_relation_oids.len(),
                "cdc frame deadlocked (40P01); recovering affected relations"
            );
            self.frame_recover_enter(core).await?;
            return Ok(());
        }
        Err(e)
    }

    /// Replay the frame's buffered row events in arrival order (PGC-241:
    /// collect at arrival, evaluate + emit at the flush boundary). Arrival
    /// order is what makes the deferral pure: same-key sequences (an INSERT
    /// then DELETE of one PK) and TRUNCATE-vs-row interleavings emit exactly
    /// as per-arrival handling did.
    ///
    /// Events run in segments split at Truncate boundaries (a truncate evicts
    /// queries over its relations, changing the update-query set). Each
    /// segment's PgEval membership is batch-evaluated up front — one statement
    /// per relation per row/query chunk instead of per row — and the ordered
    /// decide/emit pass consumes the precomputed matrix. Handler errors route
    /// through `frame_dml_result` (`40P01` → `Recovering`); once `Recovering`,
    /// the remaining events are dropped, matching the per-arrival path where
    /// post-deadlock commands skip handling.
    async fn frame_rows_replay(&mut self, core: &mut WriterCore) -> CacheResult<()> {
        // Taken out for the walk (the handlers need `&mut core`) and handed
        // back cleared below, so its capacity is reused across frames.
        let mut events = std::mem::take(&mut core.frame_rows);
        // Resolve unchanged-toast images first (PGC-264): segment eval and
        // the decide pass below must only ever see complete row images.
        Self::toast_repair_events(core, &mut events).await;
        // Segments end at (and include) each Truncate: a truncate evicts
        // queries over its relations, changing the update-query set the batch
        // eval is built from, so eval never spans one. `base` keeps the global
        // event index — the identity the eval matrix is keyed by.
        let mut base = 0;
        for segment in events.split_inclusive(|e| matches!(e, FrameRowEvent::Truncate { .. })) {
            if core.frame_state == FrameState::Recovering {
                break;
            }
            self.segment_replay(core, segment, base).await?;
            base += segment.len();
        }
        // Recycle each event's row Vecs into the pool on the way back.
        for event in events.drain(..) {
            core.row_vecs_recycle(event);
        }
        core.frame_rows = events;
        Ok(())
    }

    /// Replay one segment: batched membership + row-change for its rows
    /// (PGC-241), the ordered decide/emit pass over the same events, then its
    /// trailing Truncate. Stops as soon as the frame enters `Recovering`.
    async fn segment_replay(
        &mut self,
        core: &mut WriterCore,
        segment: &[FrameRowEvent],
        base: usize,
    ) -> CacheResult<()> {
        let (rows, trailing_truncate) = match segment.split_last() {
            Some((FrameRowEvent::Truncate { relation_oids }, rows)) => (rows, Some(relation_oids)),
            _ => (segment, None),
        };
        let Some(membership) = self.segment_membership(core, rows, base).await? else {
            return Ok(());
        };
        for (offset, event) in rows.iter().enumerate() {
            if core.frame_state == FrameState::Recovering {
                return Ok(());
            }
            let slot = EventSlot {
                membership: &membership,
                index: base + offset,
            };
            let (r, loc) = self.event_replay(core, event, slot).await;
            self.frame_dml_result(core, r).await.attach_loc(loc)?;
        }
        if let Some(relation_oids) = trailing_truncate
            && core.frame_state != FrameState::Recovering
        {
            let r = self.handle_truncate(core, relation_oids).await;
            self.frame_dml_result(core, r)
                .await
                .attach_loc("cdc frame replay truncate")?;
        }
        Ok(())
    }

    /// The segment's batched membership; `None` when the eval hit a `40P01`
    /// that was swallowed into `Recovering`.
    async fn segment_membership(
        &mut self,
        core: &mut WriterCore,
        rows: &[FrameRowEvent],
        base: usize,
    ) -> CacheResult<Option<SegmentMembership>> {
        if rows.is_empty() {
            return Ok(Some(SegmentMembership::default()));
        }
        let segment = SegmentEvents {
            events: rows,
            base_idx: base,
        };
        match self.segment_eval(core, segment).await {
            Ok(membership) => Ok(Some(membership)),
            Err(e) => {
                self.frame_dml_result(core, Err(e))
                    .await
                    .attach_loc("cdc segment batch eval")?;
                Ok(None)
            }
        }
    }

    /// Run one row event's decide/emit handler; returns its result and the
    /// breadcrumb to attach.
    async fn event_replay(
        &mut self,
        core: &mut WriterCore,
        event: &FrameRowEvent,
        slot: EventSlot<'_>,
    ) -> (CacheResult<()>, &'static str) {
        match event {
            FrameRowEvent::Insert {
                relation_oid,
                row_data,
            } => (
                self.handle_insert(
                    core,
                    RelationRow::new(*relation_oid, row_data),
                    slot.view(*relation_oid),
                )
                .await,
                "cdc replay insert",
            ),
            FrameRowEvent::Update {
                relation_oid,
                key_data,
                new_row_data,
                toast: ToastState::Complete,
            } => (
                self.handle_update(
                    core,
                    RelationUpdate::new(*relation_oid, key_data, new_row_data),
                    slot.view(*relation_oid),
                )
                .await,
                "cdc replay update",
            ),
            FrameRowEvent::Update {
                relation_oid,
                key_data,
                new_row_data,
                toast: toast @ (ToastState::Unrepaired(_) | ToastState::Pending(_)),
            } => {
                let (toasted_columns, loc) = fallback_columns(core, *relation_oid, toast);
                (
                    self.handle_update_toast_fallback(
                        core,
                        RelationUpdate::new(*relation_oid, key_data, new_row_data),
                        &toasted_columns,
                    )
                    .await,
                    loc,
                )
            }
            FrameRowEvent::Delete {
                relation_oid,
                row_data,
            } => (
                self.handle_delete(
                    core,
                    RelationRow::new(*relation_oid, row_data),
                    slot.view(*relation_oid),
                )
                .await,
                "cdc replay delete",
            ),
            // Unreachable by construction (`split_last` separated the trailing
            // Truncate); a no-op keeps this panic-free.
            FrameRowEvent::Truncate { .. } => (Ok(()), "cdc replay truncate"),
            // Frame commit boundary (PGC-242): stamp the bookkeeping this
            // frame's replay produced with its commit LSN and xid.
            FrameRowEvent::Boundary { commit_lsn, xid } => {
                let stamp = EventStamp {
                    lsn: *commit_lsn,
                    xid: Some(*xid),
                };
                frame_keys_stamp(core, stamp);
                (Ok(()), "cdc replay boundary")
            }
        }
    }

    /// Mid-frame partial replay once the event log reaches its cap, bounding
    /// frame memory the way `frame_buf`'s chunk flush does.
    pub(super) async fn frame_rows_replay_if_full(
        &mut self,
        core: &mut WriterCore,
    ) -> CacheResult<()> {
        if core.frame_rows.len() >= FRAME_ROWS_CAPACITY {
            self.frame_rows_replay(core)
                .await
                .attach_loc("cdc mid-frame replay")?;
        }
        Ok(())
    }

    /// Flush the accumulated batch (PGC-242): memo-bracket the union of the
    /// batched frames' relations, replay + commit the whole event log as one
    /// cache transaction, advance the watermark to `lsn` (the last batched
    /// frame's commit), and run the deferred bookkeeping. With an empty queue
    /// every CommitMark flushes its own frame — the pre-batching behavior.
    pub(super) async fn batch_flush(&mut self, core: &mut WriterCore, lsn: Lsn) -> CacheResult<()> {
        // Replay the buffered row events first (PGC-241): this opens the cache
        // txn (`Active → TxnOpen`) or enters `Recovering`, and — for rung 3b —
        // runs the per-row handlers that accumulate the predicate-matched
        // `frame_memo_evictions`. It MUST precede the memo bracket so begin/end
        // bracket the identical (now-final) eviction set across the commit.
        // Buffered writes go to `frame_buf`; the COMMIT is in `frame_finalize`,
        // which the bracket spans.
        self.frame_rows_replay(core).await?;
        fault_memo_bracket_delay(core).await;

        memo_evictions_invalidated_add(core);
        let memo_active = memo_bracket_begin(core);
        // Always publish the post-commit version (end the seqlock) before
        // propagating any finalize error: a slot left odd would permanently
        // disable memo serving for that relation on a live subsystem.
        let finalize = self.frame_finalize(core).await;
        memo_bracket_end(core, memo_active);
        finalize?;

        batch_state_reset(core);
        self.applied_lsn_advance(core, lsn);
        // Per-frame deletes/truncates were stamped by Boundary events during
        // replay; this catches what replay didn't reach — pending entries from
        // a frame that entered `Recovering` before its boundary (no-ops in the
        // normal path, where the lists are already empty).
        frame_keys_stamp(core, EventStamp { lsn, xid: None });
        // Bulk invalidations recorded outside replay (mid-batch DDL drops,
        // 40P01 recovery) — flush-LSN-stamped by design (an upper bound on the
        // triggering frame's commit; over-aborts, never under-aborts).
        for relation_oid in core.batch_truncated_relations.drain(..) {
            core.population_deleted_keys.abort_below(relation_oid, lsn);
        }
        deferred_purge_run(core).await
    }

    /// Advance the received and the commit-only applied watermarks to a
    /// flushed batch's `lsn`.
    fn applied_lsn_advance(&mut self, core: &mut WriterCore, lsn: Lsn) {
        self.received_lsn_advance(lsn);
        core.last_received_lsn = self.last_received_lsn;
        // The commit-only watermark advances *only here*, on an actual cache
        // commit — never on the keepalive path (which can run ahead of
        // delivered data). This is the honest "everything through here is in
        // the cache" position; `last_received_lsn` is the receive/liveness
        // watermark that keepalives also advance.
        if lsn > self.last_applied_lsn {
            self.last_applied_lsn = lsn;
            // Publish for wait-free reads by proxy connections (PGC-124): the
            // read-after-write gate must never clear a pending write before it
            // is actually in the cache. `fetch_max` keeps the publication
            // monotonic against the keepalive-time advance in `cmd_handle`.
            self.settled_lsn.fetch_max(lsn.get(), Ordering::Relaxed);
        }
        core.last_applied_lsn = self.last_applied_lsn;
    }

    /// Commit (or recover) the frame. The caller (`batch_flush`) must have
    /// already run `frame_rows_replay` — that opens the txn (`Active →
    /// TxnOpen`) or enters `Recovering` and, for rung 3b, accumulates
    /// `frame_memo_evictions` — so the memo seqlock bracket sees the final
    /// state/eviction-set before the commit this performs. Extracted from
    /// `batch_flush` so the bracket can publish the post-commit version on
    /// every exit path, including an error return from here.
    async fn frame_finalize(&mut self, core: &mut WriterCore) -> CacheResult<()> {
        match core.frame_state {
            FrameState::TxnOpen => {
                self.frame_invalidations_flush(core).await?;
                // The buffered writes flush as one BEGIN; …; COMMIT here
                // (PGC-228). A 40P01 now surfaces at flush, not per statement:
                // route it through frame_dml_result so the frame enters
                // Recovering, then run relation-level recovery (same as a
                // mid-frame deadlock would).
                let r = self.frame_commit(core).await;
                self.frame_dml_result(core, r)
                    .await
                    .attach_loc("cdc commit frame")?;
                if core.frame_state == FrameState::Recovering {
                    self.frame_recover(core)
                        .await
                        .attach_loc("cdc recover frame at commit")?;
                }
            }
            // A frame can flag queries for invalidation without any in-place
            // write (e.g. a growing-join insert excluded from in-place
            // maintenance) — no `BEGIN` was opened, but the flagged queries must
            // still be invalidated here.
            FrameState::Active => {
                self.frame_invalidations_flush(core).await?;
            }
            FrameState::Recovering => {
                // Relation-level recovery evicts every query over the affected
                // relations — a superset of the selectively flagged fps, so the
                // fp flush is subsumed.
                self.frame_recover(core)
                    .await
                    .attach_loc("cdc recover frame")?;
            }
            // CommitMark without a preceding Begin: pgoutput always pairs them
            // for published txns, so this is unreachable.
            FrameState::Idle => {
                debug_assert!(false, "CommitMark without a preceding Begin");
            }
        }
        Ok(())
    }

    /// Advance `last_received_lsn` forward to `lsn`, updating the Prometheus
    /// gauge. No-op if `lsn` does not advance the watermark.
    pub(super) fn received_lsn_advance(&mut self, lsn: Lsn) {
        if lsn > self.last_received_lsn {
            self.last_received_lsn = lsn;
            // LSNs past 2^53 lose precision in f64 (~9 PB of WAL — irrelevant).
            #[allow(clippy::cast_precision_loss)]
            crate::metrics::handles()
                .cdc
                .applied_lsn
                .set(lsn.get() as f64);
        }
    }
}

/// One event's position in its segment's batched-membership matrix.
#[derive(Clone, Copy)]
struct EventSlot<'m> {
    membership: &'m SegmentMembership,
    index: usize,
}

impl<'m> EventSlot<'m> {
    fn view(self, relation_oid: Oid) -> Option<BatchEvalView<'m>> {
        self.membership.view(relation_oid, self.index)
    }
}

/// Record the frame's deferred bookkeeping against `stamp`: deleted keys
/// (PGC-250), toast-stale keys (PGC-464), toast-fallback matches of Loading
/// populations (PGC-484), and truncate abort watermarks. Drained in place so
/// the buffers keep their capacity across frames.
fn frame_keys_stamp(core: &mut WriterCore, stamp: EventStamp) {
    for (relation_oid, key) in core.frame_deleted_keys.drain(..) {
        core.population_deleted_keys
            .record(relation_oid, key, stamp);
    }
    for (relation_oid, key) in core.frame_toast_stale_keys.drain(..) {
        core.population_deleted_keys
            .record_toast_stale(relation_oid, key, stamp);
    }
    for population in core.frame_fallback_matches.drain(..) {
        core.population_deleted_keys
            .fallback_match_record(population, stamp.xid);
    }
    for relation_oid in core.frame_truncated_relations.drain(..) {
        core.population_deleted_keys
            .abort_below(relation_oid, stamp.lsn);
    }
}

/// Open the in-process memo seqlock bracket (PGC-236, rung 1): begin
/// (even→odd) over every relation the batched frames touched, so any memo
/// over them is invalidated atomically with the batch becoming visible —
/// the relation-granularity twin of the per-query MV dirty hooks in
/// `frame_finalize`. Rung 3b bumps `Memo(F)` only for the predicate-matched,
/// memo-eligible eviction set (`frame_memo_evictions`), whether or not F has an
/// entry yet; the `Relation` slot is still bumped for every touched relation as
/// the capture-window guard.
///
/// Gated on `bracket_wanted`: while memoization is enabled a capture may be
/// in flight against the current versions even when no entry exists yet, and
/// entries captured before a runtime disable still need busting. A stored
/// portal that leaves the rest of its result to origin stamps the relation
/// slots too (ADR-076). Returns whether the relation slots were bracketed.
fn memo_bracket_begin(core: &WriterCore) -> bool {
    let memo_active =
        core.state_view.memo.bracket_wanted() || core.state_view.portal_snapshots.max_rows > 0;
    if memo_active {
        for &oid in &core.frame_relation_oids {
            core.state_view
                .memo
                .slot_dirty_begin(SlotKey::Relation(oid));
        }
    }
    for &fp in &core.frame_memo_evictions {
        core.state_view.memo.slot_dirty_begin(SlotKey::Memo(fp));
    }
    memo_active
}

/// Add the frame's invalidated queries to its memo evictions. Not every
/// invalidation runs the per-row memo pass (the TOAST fallback only
/// invalidates), and a memo that survives one is served again once the query
/// is readmitted Ready.
fn memo_evictions_invalidated_add(core: &mut WriterCore) {
    core.frame_memo_evictions.extend(
        core.frame_invalidations
            .iter()
            .copied()
            .filter(|fingerprint| core.memo_eligible.contains(fingerprint)),
    );
}

/// Test-only hold between replay and the memo bracket
/// (`PGCACHE_FAULT_MEMO_BRACKET_DELAY_MS`): leaves a batch replayed but
/// uncommitted so a test can complete a capture in the gap (PGC-350). Fires
/// only on flushes that bracket memo slots, so setup run with memoization off
/// is not slowed.
#[cfg(feature = "fault-injection")]
async fn fault_memo_bracket_delay(core: &WriterCore) {
    if !core.state_view.memo.bracket_wanted() || core.frame_relation_oids.is_empty() {
        return;
    }
    if let Some(ms) = std::env::var("PGCACHE_FAULT_MEMO_BRACKET_DELAY_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|ms| *ms > 0)
    {
        sleep(Duration::from_millis(ms)).await;
    }
}
#[cfg(not(feature = "fault-injection"))]
async fn fault_memo_bracket_delay(_core: &WriterCore) {}

/// Close the bracket opened by [`memo_bracket_begin`] (odd→even).
fn memo_bracket_end(core: &WriterCore, memo_active: bool) {
    if memo_active {
        for &oid in &core.frame_relation_oids {
            core.state_view.memo.slot_dirty_end(SlotKey::Relation(oid));
        }
    }
    for &fp in &core.frame_memo_evictions {
        core.state_view.memo.slot_dirty_end(SlotKey::Memo(fp));
    }
}

/// Reset the per-batch state once the batch has committed (or recovered).
fn batch_state_reset(core: &mut WriterCore) {
    core.frame_state = FrameState::Idle;
    core.merges.batch_flushed();
    core.frame_invalidations.clear();
    core.frame_memo_evictions.clear();
    core.frame_relation_oids.clear();
    core.frame_buf.clear();
    core.frame_buf_relations.clear();
    core.frame_rows.clear();
    core.frame_chunk_flushed = false;
    core.batch_frames = 0;
    core.batch_events = 0;
    core.batch_deleted_pks.clear();
    core.toast_overlay_reset();
    core.batch_toast_guard_oids.clear();
}

/// The batch is closed; flush maintenance that was deferred while it was
/// open (it would have deadlocked on the frame's locks).
async fn deferred_purge_run(core: &mut WriterCore) -> CacheResult<()> {
    if !core.purge_pending {
        return Ok(());
    }
    let threshold = core.cache.generation_purge_threshold();
    core.generation_purge(threshold)
        .await
        .attach_loc("deferred generation purge")?;
    core.purge_pending = false;
    Ok(())
}

/// The elided column names a toast-fallback update is replayed with, and its
/// breadcrumb. A `Pending` image is unreachable here by construction
/// (`toast_repair_events` resolved every one before the segment loop); it
/// degrades to the conservative fallback rather than panicking.
fn fallback_columns<'t>(
    core: &WriterCore,
    relation_oid: Oid,
    toast: &'t ToastState,
) -> (Cow<'t, [EcoString]>, &'static str) {
    match toast {
        ToastState::Unrepaired(columns) => {
            (Cow::Borrowed(columns), "cdc replay update toast fallback")
        }
        ToastState::Pending(positions) => {
            debug_assert!(false, "pending toast survived the repair pre-pass");
            error!(relation_oid = %relation_oid, "unrepaired toasted update at decide time");
            let columns = toasted_column_names(
                core.cache.tables.get1(&relation_oid).map(|t| &**t),
                positions,
            );
            (Cow::Owned(columns), "cdc replay unrepaired toasted update")
        }
        ToastState::Complete => (Cow::Borrowed(&[]), "cdc replay update toast fallback"),
    }
}
