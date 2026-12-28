//! CDC command intake: frame begin / commit / keepalive bookkeeping, relation
//! registration, and converting row commands into buffered frame events that
//! the replay (`apply`) later decides.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use lru::LruCache;
use metrics::Histogram;
use tracing::{info, trace, warn};

use super::segment_eval::PreparedEvalKey;
use super::{BATCH_FRAMES_MAX, PREPARED_EVAL_CACHE_CAPACITY, SQL_BUFFER_CAPACITY, WriterCdc};
use crate::cache::messages::{CdcCommand, CdcValue, SchemaChange};
use crate::cache::reference_settings;
use crate::cache::writer::core::WriterCore;
use crate::cache::writer::frame::{FRAME_ROWS_CAPACITY, FrameRowEvent, FrameState, ToastState};
use crate::cache::writer::stream_route::{ColumnMap, LayoutMismatch, row_remap};
use crate::cache::{CacheError, CacheResult, MapIntoReport, ReportExt};
use crate::catalog::TableMetadata;
use crate::oid::{FunctionOid, Oid};
use crate::pg;
use crate::pg::Lsn;
use crate::result::error_chain_format;
use crate::settings::Settings;

/// A row change as the stream carries it.
enum RowChange {
    Insert(Vec<CdcValue>),
    Update {
        key_data: Vec<CdcValue>,
        row_data: Vec<CdcValue>,
    },
    Delete(Vec<CdcValue>),
}

impl RowChange {
    /// The change in the layout of a cached table above the partition.
    fn remapped(&self, map: &ColumnMap) -> Self {
        match self {
            Self::Insert(row_data) => Self::Insert(row_remap(map, row_data)),
            Self::Update { key_data, row_data } => Self::Update {
                key_data: row_remap(map, key_data),
                row_data: row_remap(map, row_data),
            },
            Self::Delete(row_data) => Self::Delete(row_remap(map, row_data)),
        }
    }
}

/// A partition and a cached table above it.
#[derive(Clone, Copy)]
struct StreamTarget {
    stream: Oid,
    cached: Oid,
}

/// Where a row change lands, by the relation it streams under.
enum StreamRoute {
    /// A cached table with no cached table above it.
    Table,
    /// A partition: each cached table holding it, with the map that carries
    /// the partition's tuples into the table's layout.
    Partition(Vec<(Oid, ColumnMap)>),
    /// No cached table takes the relation's rows.
    Unrouted,
}

/// What the schema-change signal reports for a relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SchemaChangeKind {
    Altered,
    Dropped,
}

impl SchemaChangeKind {
    fn verb(self) -> &'static str {
        match self {
            Self::Altered => "altered",
            Self::Dropped => "dropped",
        }
    }
}

fn cdc_command_histogram(cmd: &CdcCommand) -> &'static Histogram {
    let m = crate::metrics::handles();
    match cmd {
        CdcCommand::Begin { .. } => &m.cdc.cmd_begin,
        CdcCommand::TableRegister(_) => &m.cdc.cmd_table_register,
        CdcCommand::Insert { .. } => &m.cdc.cmd_insert,
        CdcCommand::Update { .. } => &m.cdc.cmd_update,
        CdcCommand::Delete { .. } => &m.cdc.cmd_delete,
        CdcCommand::Truncate { .. } => &m.cdc.cmd_truncate,
        CdcCommand::SchemaChange(_) => &m.cdc.cmd_schema_change,
        CdcCommand::CommitMark { .. } => &m.cdc.cmd_commit_mark,
        CdcCommand::KeepAliveMark { .. } => &m.cdc.cmd_keepalive_mark,
    }
}

fn frame_begin_handle(core: &mut WriterCore, xid: u32) {
    debug_assert!(
        !core.frame_open,
        "Begin within an open source-transaction frame"
    );
    trace!(xid, "cdc frame begin");
    core.frame_open = true;
    core.frame_xid = xid;
    // Reset only at a fresh batch — when accumulating (PGC-242) the log,
    // buffers, and pending bookkeeping span frames.
    if core.frame_state == FrameState::Idle {
        core.frame_state = FrameState::Active;
        core.frame_buf.clear();
        core.frame_buf_relations.clear();
        core.frame_rows.clear();
        core.frame_chunk_flushed = false;
        core.frame_deleted_keys.clear();
        core.frame_toast_stale_keys.clear();
        core.frame_fallback_matches.clear();
        core.frame_truncated_relations.clear();
        core.batch_deleted_pks.clear();
        core.toast_overlay_reset();
        core.batch_toast_guard_oids.clear();
    }
}

/// Record `relation_oid` as touched by the frame, and whether the frame still
/// takes events. Relation OIDs are recorded from frame start so a mid-frame
/// 40P01 can recover every relation the frame touched (pre-deadlock writes
/// rolled back too).
fn frame_relation_accept(core: &mut WriterCore, relation_oid: Oid) -> bool {
    core.frame_relation_oids.insert(relation_oid);
    core.frame_state != FrameState::Recovering
}

fn update_command_event(
    core: &mut WriterCore,
    relation_oid: Oid,
    key_data: Vec<CdcValue>,
    row_data: Vec<CdcValue>,
) -> Option<FrameRowEvent> {
    if !frame_relation_accept(core, relation_oid) {
        return None;
    }
    let (key_data, key_toasted) = core.row_convert(key_data);
    let (new_row_data, toasted) = core.row_convert(row_data);
    // Key tuples carry real values under every replica identity; a toasted
    // one can't even key the old-PK delete.
    if !key_toasted.is_empty() {
        WriterCdc::toast_unexpected_invalidate(core, relation_oid, "update key tuple");
        return None;
    }
    // Toasted images are resolved by the replay pre-pass
    // (`toast_repair_events`) — batched there instead of a per-event lookup
    // here.
    let toast = if toasted.is_empty() {
        ToastState::Complete
    } else {
        ToastState::Pending(toasted)
    };
    Some(FrameRowEvent::Update {
        relation_oid,
        key_data,
        new_row_data,
        toast,
    })
}

fn delete_command_event(
    core: &mut WriterCore,
    relation_oid: Oid,
    row_data: Vec<CdcValue>,
) -> Option<FrameRowEvent> {
    if !frame_relation_accept(core, relation_oid) {
        return None;
    }
    let (row_data, toasted) = core.row_convert(row_data);
    // Delete images are key/old tuples — same reasoning as the update key
    // tuple.
    if !toasted.is_empty() {
        WriterCdc::toast_unexpected_invalidate(core, relation_oid, "delete");
        return None;
    }
    Some(FrameRowEvent::Delete {
        relation_oid,
        row_data,
    })
}

fn truncate_command_event(core: &mut WriterCore, relation_oids: Vec<Oid>) -> Option<FrameRowEvent> {
    core.frame_relation_oids
        .extend(relation_oids.iter().copied());
    if core.frame_state == FrameState::Recovering {
        return None;
    }
    // Toast-repair guarding happens at the event's replay position
    // (PGC-264): pre-truncate events may still trust the pre-batch image.
    Some(FrameRowEvent::Truncate { relation_oids })
}

/// Any DDL may give a refused table what it lacked, or make its name
/// resolve to another relation: every session key resolves afresh.
fn schema_resolutions_reset(core: &mut WriterCore, change: &SchemaChange) {
    core.state_view.refusals.schema_changed();
    core.schema_resolutions.clear();
    core.state_view.aliases.clear();
    // Any DDL may change who reads what: an owner or schema change as
    // much as a GRANT, and tags are not worth enumerating (PGC-463).
    if change.privileges_changed {
        core.state_view.privileges.ddl_applied(core.frame_xid);
    }
}

/// A function's body or definition changed (PGC-578): the entries
/// computed by the old one go, then the catalog is read afresh so
/// the next registration and the proxy judge by the new one. A
/// created function has an oid no entry recorded; the alias clear
/// covers it, since every session then resolves afresh and one
/// whose path now reaches it is refused at resolution. A relocation
/// names no function; the reload finds the identities that changed.
async fn functions_changed_reload(core: &mut WriterCore, change: &SchemaChange) -> CacheResult<()> {
    if change.functions_changed.is_empty() && !change.functions_relocated {
        return Ok(());
    }
    let changed: HashSet<FunctionOid> = change.functions_changed.iter().copied().collect();
    core.cache_functions_invalidate(&changed)
        .await
        .attach_loc("a function changed on origin")?;
    core.function_catalog_reload().await
}

impl WriterCdc {
    /// Handle a CDC command, dispatching to the appropriate method.
    pub(crate) async fn cdc_command_handle(
        &mut self,
        core: &mut WriterCore,
        cmd: CdcCommand,
        queued: usize,
    ) -> CacheResult<()> {
        let cmd_handle = cdc_command_histogram(&cmd);
        let handle_start = Instant::now();
        let row_event = match cmd {
            CdcCommand::Begin { xid } => {
                frame_begin_handle(core, xid);
                None
            }
            CdcCommand::TableRegister(table_metadata) => {
                self.table_register_handle(core, table_metadata).await?;
                None
            }
            CdcCommand::Insert {
                relation_oid,
                row_data,
            } => {
                let change = RowChange::Insert(row_data);
                self.row_change_route(core, relation_oid, change).await?
            }
            CdcCommand::Update {
                relation_oid,
                key_data,
                row_data,
            } => {
                let change = RowChange::Update { key_data, row_data };
                self.row_change_route(core, relation_oid, change).await?
            }
            CdcCommand::Delete {
                relation_oid,
                row_data,
            } => {
                let change = RowChange::Delete(row_data);
                self.row_change_route(core, relation_oid, change).await?
            }
            CdcCommand::Truncate { relation_oids } => {
                let relation_oids = self.truncate_route(core, relation_oids).await?;
                truncate_command_event(core, relation_oids)
            }
            CdcCommand::SchemaChange(change) => {
                self.schema_change_handle(core, change).await?;
                None
            }
            CdcCommand::CommitMark { lsn } => {
                self.commit_mark_handle(core, lsn, queued).await?;
                None
            }
            CdcCommand::KeepAliveMark { lsn, answers } => {
                self.keepalive_mark_handle(core, lsn).await?;
                if let Some(ticket) = answers {
                    core.state_view.keepalives.answer(ticket);
                }
                None
            }
        };
        if let Some(event) = row_event {
            self.frame_row_push(core, event).await?;
        }
        // Self-defers while the frame is open; flushes here at CommitMark
        // (frame just committed) and KeepAlive (no frame).
        core.publication_dirty_drain().await?;
        cmd_handle.record(handle_start.elapsed().as_secs_f64());
        Ok(())
    }

    /// Turn a row change into its frame event where it lands: the cached
    /// table itself, or each cached table holding the partition it streams
    /// under, whose events are pushed here.
    async fn row_change_route(
        &mut self,
        core: &mut WriterCore,
        relation_oid: Oid,
        change: RowChange,
    ) -> CacheResult<Option<FrameRowEvent>> {
        match self.stream_route(core, relation_oid).await? {
            StreamRoute::Table => self.row_change_event(core, relation_oid, change).await,
            StreamRoute::Partition(targets) => {
                for (target, map) in targets {
                    let event = self
                        .row_change_event(core, target, change.remapped(&map))
                        .await?;
                    self.frame_row_push_some(core, event).await?;
                }
                Ok(None)
            }
            StreamRoute::Unrouted => Ok(None),
        }
    }

    async fn row_change_event(
        &mut self,
        core: &mut WriterCore,
        relation_oid: Oid,
        change: RowChange,
    ) -> CacheResult<Option<FrameRowEvent>> {
        match change {
            RowChange::Insert(row_data) => {
                self.insert_command_event(core, relation_oid, row_data)
                    .await
            }
            RowChange::Update { key_data, row_data } => {
                Ok(update_command_event(core, relation_oid, key_data, row_data))
            }
            RowChange::Delete(row_data) => Ok(delete_command_event(core, relation_oid, row_data)),
        }
    }

    async fn insert_command_event(
        &mut self,
        core: &mut WriterCore,
        relation_oid: Oid,
        row_data: Vec<CdcValue>,
    ) -> CacheResult<Option<FrameRowEvent>> {
        if !frame_relation_accept(core, relation_oid) {
            return Ok(None);
        }
        if fault_cdc_deadlock_should_inject(core) {
            // Behave exactly as a real 40P01 victim (PGC-147).
            self.frame_recover_enter(core)
                .await
                .attach_loc("fault: injected cdc deadlock")?;
            return Ok(None);
        }
        let (row_data, toasted) = core.row_convert(row_data);
        // pgoutput never elides toast from INSERT images; dropping the event
        // keeps the NULL-holed row out of the shared table (handle_insert's
        // tracked-key upsert would write it, and merges never overwrite).
        if !toasted.is_empty() {
            Self::toast_unexpected_invalidate(core, relation_oid, "insert");
            return Ok(None);
        }
        Ok(Some(FrameRowEvent::Insert {
            relation_oid,
            row_data,
        }))
    }

    async fn frame_row_push_some(
        &mut self,
        core: &mut WriterCore,
        event: Option<FrameRowEvent>,
    ) -> CacheResult<()> {
        match event {
            Some(event) => self.frame_row_push(core, event).await,
            None => Ok(()),
        }
    }

    /// Where a row change on `stream_oid` lands. A target whose layout the
    /// partition's tuples cannot be carried into is forgotten, to be
    /// registered again from origin's current catalog.
    async fn stream_route(
        &mut self,
        core: &mut WriterCore,
        stream_oid: Oid,
    ) -> CacheResult<StreamRoute> {
        let Some(targets) = core.stream_routes.targets(stream_oid) else {
            return Ok(if core.relation_refcounts.contains_key(&stream_oid) {
                StreamRoute::Table
            } else {
                StreamRoute::Unrouted
            });
        };
        let targets = targets.to_vec();
        let mut routed = Vec::with_capacity(targets.len());
        for target in targets {
            if target == stream_oid {
                routed.push((target, None));
                continue;
            }
            match core.stream_column_map(stream_oid, target) {
                Ok(map) => routed.push((target, map)),
                Err(mismatch) => {
                    let target = StreamTarget {
                        stream: stream_oid,
                        cached: target,
                    };
                    self.stream_target_forget(core, target, mismatch).await?;
                }
            }
        }
        Ok(StreamRoute::Partition(routed))
    }

    async fn stream_target_forget(
        &mut self,
        core: &mut WriterCore,
        target: StreamTarget,
        mismatch: LayoutMismatch,
    ) -> CacheResult<()> {
        warn!(
            relation_oid = %target.stream,
            cached_oid = %target.cached,
            "a partition's rows cannot be applied to a cached table ({}): evicting its queries",
            mismatch.reason()
        );
        self.cached_relation_forget(core, target.cached)
            .await
            .attach_loc("partition layout does not fit a cached table")
    }

    /// The relations a `TRUNCATE` empties in place. A truncated partition
    /// cached on its own is one; a cached table above it lost part of its
    /// rows and is forgotten, unless the statement truncated it as well.
    async fn truncate_route(
        &mut self,
        core: &mut WriterCore,
        relation_oids: Vec<Oid>,
    ) -> CacheResult<Vec<Oid>> {
        let mut in_place = Vec::with_capacity(relation_oids.len());
        for &relation_oid in &relation_oids {
            let above: Vec<Oid> = core
                .stream_routes
                .targets(relation_oid)
                .unwrap_or_default()
                .iter()
                .copied()
                .filter(|target| !relation_oids.contains(target))
                .collect();
            for cached_oid in above {
                // An earlier partition of the same statement may have
                // forgotten it already.
                if !core.cache.tables.contains_key1(&cached_oid) {
                    continue;
                }
                info!(
                    relation_oid = %relation_oid,
                    cached_oid = %cached_oid,
                    "origin truncated a partition of a cached table: evicting its queries"
                );
                self.cached_relation_forget(core, cached_oid)
                    .await
                    .attach_loc("partition truncated under a cached table")?;
            }
            if core.relation_refcounts.contains_key(&relation_oid) {
                in_place.push(relation_oid);
            }
        }
        Ok(in_place)
    }

    /// A `Relation` message as it concerns the partition routes: the layout
    /// is recorded, and every cached table above the relation is checked
    /// against it. Returns whether the message is fully handled, which it is
    /// for a partition that is not itself a cached table.
    async fn stream_relation_observe(
        &mut self,
        core: &mut WriterCore,
        layout: &TableMetadata,
    ) -> CacheResult<bool> {
        let stream_oid = layout.relation_oid;
        core.stream_routes.layout_record(Arc::new(layout.clone()));
        let cached = core.cache.tables.contains_key1(&stream_oid);
        let above: Vec<Oid> = core
            .stream_routes
            .targets(stream_oid)
            .unwrap_or_default()
            .iter()
            .copied()
            .filter(|target| *target != stream_oid)
            .collect();
        if !above.is_empty() {
            self.stream_targets_check(core, layout, above).await?;
            return Ok(!cached);
        }
        if cached {
            return Ok(false);
        }
        self.unannounced_partition_forget(core, stream_oid).await
    }

    /// Check a partition's layout against every cached table above it.
    async fn stream_targets_check(
        &mut self,
        core: &mut WriterCore,
        layout: &TableMetadata,
        above: Vec<Oid>,
    ) -> CacheResult<()> {
        let stream = layout.relation_oid;
        for cached in above {
            match core.stream_column_map(stream, cached) {
                Ok(_) => core.replica_identity_narrow(cached, layout.replica_identity_full),
                Err(mismatch) => {
                    let target = StreamTarget { stream, cached };
                    self.stream_target_forget(core, target, mismatch).await?;
                }
            }
        }
        Ok(())
    }

    /// A partition no create signal announced (attached): the cached
    /// tables above it were populated without it in their tree. Returns
    /// whether a cached table is above it.
    async fn unannounced_partition_forget(
        &mut self,
        core: &mut WriterCore,
        stream_oid: Oid,
    ) -> CacheResult<bool> {
        let ancestors = core
            .query_table_ancestors_get(stream_oid)
            .await
            .attach_loc("reading the ancestors of an unknown stream relation")?;
        for ancestor in &ancestors {
            if !core.cache.tables.contains_key1(ancestor) {
                continue;
            }
            info!(
                relation_oid = %stream_oid,
                cached_oid = %ancestor,
                "an unannounced partition of a cached table is streaming: evicting its queries"
            );
            self.cached_relation_forget(core, *ancestor)
                .await
                .attach_loc("unannounced partition under a cached table")?;
        }
        Ok(!ancestors.is_empty())
    }

    /// Append a row event to the frame log, replaying early if it is full.
    async fn frame_row_push(
        &mut self,
        core: &mut WriterCore,
        event: FrameRowEvent,
    ) -> CacheResult<()> {
        core.frame_rows.push(event);
        core.batch_events += 1;
        self.frame_rows_replay_if_full(core).await
    }

    async fn keepalive_mark_handle(&mut self, core: &mut WriterCore, lsn: Lsn) -> CacheResult<()> {
        // Keepalives only arrive between source transactions, so no frame may
        // be open. The guard keeps the watermark from advancing past an open
        // frame if that ever breaks.
        debug_assert!(
            !core.frame_open,
            "keepalive received with an open source-transaction frame"
        );
        if core.frame_open {
            return Ok(());
        }
        // The keepalive LSN is past every accumulated frame: flush first so
        // the watermark never claims unapplied events (PGC-242).
        if core.batch_frames > 0 {
            let up_to = core.batch_last_lsn;
            self.batch_flush(core, up_to).await?;
        }
        self.received_lsn_advance(lsn);
        core.last_received_lsn = self.last_received_lsn;
        // The writer is drained (no open frame, batch flushed) and a
        // keepalive's LSN bounds the walsender's *sent* position — every
        // decodable commit at or below it was already emitted in stream
        // order, so everything it will ever deliver up to `lsn` is applied.
        // Publish it so read-after-write logs can clear across non-decodable
        // WAL (DDL, unpublished-table commits, idle origin), where the
        // commit-only `last_applied_lsn` cannot advance (PGC-124).
        self.settled_lsn.fetch_max(lsn.get(), Ordering::Relaxed);
        Ok(())
    }

    pub(super) async fn table_register_handle(
        &mut self,
        core: &mut WriterCore,
        mut table_metadata: TableMetadata,
    ) -> CacheResult<()> {
        // Must precede the schema_eq below: the decoder's TEXT fallback for
        // origin-only types would otherwise read as a schema change on
        // every Relation message (PGC-266).
        core.table_metadata_types_resolve(&mut table_metadata).await;
        core.table_metadata_primary_key_resolve(&mut table_metadata)
            .await
            .attach_loc("resolving a Relation message's primary key")?;
        core.table_metadata_collations_resolve(&mut table_metadata)
            .await
            .attach_loc("resolving a Relation message's collations")?;
        if self.stream_relation_observe(core, &table_metadata).await? {
            return Ok(());
        }
        core.frame_relation_oids.insert(table_metadata.relation_oid);
        let relation_oid = table_metadata.relation_oid;
        // Row-level security switched since registration (PGC-112, PGC-113):
        // without the schema-change signal this re-sent Relation is the only
        // notice, and the queries' inlined form no longer matches origin's.
        let secured = core
            .query_row_security_get(relation_oid)
            .await
            .attach_loc("reading a Relation message's row security")?;
        table_metadata.row_security = secured;
        if core
            .cache
            .tables
            .get1(&relation_oid)
            .is_some_and(|current| current.row_security != secured)
        {
            info!(
                relation_oid = %relation_oid,
                secured,
                "origin switched row-level security on a cached table: evicting its queries"
            );
            self.cached_relation_forget(core, relation_oid)
                .await
                .attach_loc("row-level security switched on a cached table")?;
            core.rls_table_reload(relation_oid)
                .await
                .attach_loc("reloading a relation's policies after its Relation message")?;
            return Ok(());
        }
        // A collation changed to one the cache database cannot reproduce:
        // the table stops being cacheable, as at registration.
        if let Err(e) = core.table_collations_check(&table_metadata).await {
            info!(
                relation_oid = %relation_oid,
                "origin changed a column collation on a streamed table: {}",
                error_chain_format(e.current_context())
            );
            if core.cache.tables.contains_key1(&relation_oid) {
                self.cached_relation_forget(core, relation_oid)
                    .await
                    .attach_loc("column collation changed on a cached table")?;
            }
            return Ok(());
        }
        // A mid-frame Relation message whose metadata CHANGED (intra-txn
        // DDL): the relation's buffered events were captured under the
        // old column layout, so replaying them after the recreate
        // misaligns position-based lookups and references dropped
        // columns. (An identical re-sent Relation — e.g. after a
        // publication change — leaves everything in place.)
        let metadata_changed = core
            .cache
            .tables
            .get1(&relation_oid)
            .is_none_or(|current| !current.schema_eq(&table_metadata));
        if metadata_changed {
            self.frame_relation_reshape(core, relation_oid).await?;
        }
        core.cache_table_register(table_metadata)
            .await
            .attach_loc("cdc table register")?;
        Ok(())
    }

    /// A relation's shape changed mid-frame (intra-txn DDL): make the frame
    /// safe to continue, and drop what was derived from the old shape.
    async fn frame_relation_reshape(
        &mut self,
        core: &mut WriterCore,
        relation_oid: Oid,
    ) -> CacheResult<()> {
        if core.frame_buf_relations.contains(&relation_oid) {
            // The relation's cache-table writes (naming the old
            // columns) are already committed to `frame_buf` or
            // executed in the open cache txn — a partial replay
            // moved them out of `frame_rows`, so discarding events
            // can't retract them, and at COMMIT they would run
            // against the recreated table and fail. Escalate to
            // frame recovery: roll the cache txn back and let
            // CommitMark invalidate + repopulate every relation the
            // frame touched from post-DDL origin (PGC-264).
            self.frame_recover_enter(core)
                .await
                .attach_loc("mid-frame DDL on a buffered relation")?;
        } else {
            // No buffered writes yet: the relation's events are all
            // still in `frame_rows`. Discard them and purge its
            // toast overlay (a different relation's partial replay
            // may have recorded a stale entry under the old layout);
            // the recreate evicts its queries and empties the table,
            // so it rebuilds from origin (PGC-264).
            core.toast_overlay_relation_invalidate(relation_oid);
            let before = core.frame_rows.len();
            core.frame_rows.retain(|event| match event {
                FrameRowEvent::Insert {
                    relation_oid: r, ..
                }
                | FrameRowEvent::Update {
                    relation_oid: r, ..
                }
                | FrameRowEvent::Delete {
                    relation_oid: r, ..
                } => *r != relation_oid,
                FrameRowEvent::Truncate { .. } | FrameRowEvent::Boundary { .. } => true,
            });
            if core.frame_rows.len() != before {
                core.batch_truncated_relations.push(relation_oid);
            }
        }
        // Schema change: prepared eval SQL embeds the column list —
        // drop the relation's cached statements so the next use
        // re-prepares against the new shape.
        self.prepared_row_change.pop(&relation_oid);
        let stale: Vec<PreparedEvalKey> = self
            .prepared_membership
            .iter()
            .map(|(key, _)| *key)
            .filter(|key| key.relation_oid == relation_oid)
            .collect();
        for key in stale {
            self.prepared_membership.pop(&key);
        }
        Ok(())
    }

    /// The event-trigger signal for a DDL command, at its position in the
    /// frame. Every cached relation it lands on (the relation itself, or the
    /// cached table whose partition tree holds it) is evicted and forgotten:
    /// its queries go, in-flight populations with a pre-DDL snapshot abort at
    /// CommitMark, and the publication drain drops the cache table. The next
    /// registration reloads the relation's metadata from the origin catalog,
    /// so an added column, an attached partition's pre-existing rows, or a
    /// detached, truncated or dropped partition's absence all take effect on
    /// repopulation. Nothing is reshaped in place.
    pub(super) async fn schema_change_handle(
        &mut self,
        core: &mut WriterCore,
        change: SchemaChange,
    ) -> CacheResult<()> {
        schema_resolutions_reset(core, &change);
        let children: Vec<Oid> = change
            .partitions_created
            .iter()
            .map(|created| created.partition)
            .chain(change.altered_tables.iter().copied())
            .collect();
        self.inheritance_parents_forget(core, &children).await?;
        for created in &change.partitions_created {
            core.table_partition_add(*created)
                .await
                .attach_loc("a partition created under a cached table")?;
        }
        self.signalled_tables_forget(core, &change).await?;
        self.altered_schemas_forget(core, &change.schemas_altered)
            .await?;
        if change.views_changed {
            let cached: Vec<Oid> = core
                .cache
                .tables
                .iter()
                .map(|table| table.relation_oid)
                .collect();
            core.write_aliases_reload(&cached)
                .await
                .attach_loc("a view changed on origin")?;
        }
        self.policies_changed_reload(core, &change).await?;
        functions_changed_reload(core, &change).await
    }

    /// Forget every cached table an altered or dropped relation lands on.
    async fn signalled_tables_forget(
        &mut self,
        core: &mut WriterCore,
        change: &SchemaChange,
    ) -> CacheResult<()> {
        let altered = change
            .altered_tables
            .iter()
            .map(|oid| (*oid, SchemaChangeKind::Altered));
        let dropped = change
            .dropped_tables
            .iter()
            .map(|oid| (*oid, SchemaChangeKind::Dropped));
        for (relation_oid, kind) in altered.chain(dropped) {
            // A forgotten table leaves `cache.tables`, so a second signal on
            // the same tree in one command resolves to nothing.
            for cached_oid in core.tables_over_relation(relation_oid) {
                info!(
                    relation_oid = %relation_oid,
                    cached_oid = %cached_oid,
                    "origin {} a cached table or a relation in its partition tree: \
                     evicting its queries",
                    kind.verb()
                );
                self.cached_relation_forget(core, cached_oid)
                    .await
                    .attach_loc("schema change on a cached table")?;
            }
            if kind == SchemaChangeKind::Dropped {
                // Origin already took the table out of the publication; the
                // next `ALTER PUBLICATION` must not name it (it would fail on
                // a nonexistent relation).
                core.publication_oids.remove(&relation_oid);
            }
        }
        Ok(())
    }

    /// `ALTER SCHEMA ... RENAME` changes the name every table in it is
    /// cached and registered under, with no table object reported.
    async fn altered_schemas_forget(
        &mut self,
        core: &mut WriterCore,
        schemas_altered: &[Oid],
    ) -> CacheResult<()> {
        for namespace_oid in schemas_altered {
            for cached_oid in core
                .tables_in_namespace(*namespace_oid)
                .await
                .attach_loc("listing the cached tables of an altered schema")?
            {
                info!(
                    namespace_oid = %namespace_oid,
                    cached_oid = %cached_oid,
                    "origin altered the schema of a cached table: evicting its queries"
                );
                self.cached_relation_forget(core, cached_oid)
                    .await
                    .attach_loc("schema change on a cached table's schema")?;
            }
        }
        Ok(())
    }

    /// A policy change reshapes the inlined form of every read over its
    /// table (PGC-113): evict them and reload the policies. An altered
    /// table's row-security flags, owner or policies may have changed too.
    async fn policies_changed_reload(
        &mut self,
        core: &mut WriterCore,
        change: &SchemaChange,
    ) -> CacheResult<()> {
        let mut rls_reload: Vec<Oid> = Vec::new();
        for (schema, name) in &change.policies_changed {
            let cached = core
                .cache
                .tables
                .get2(&(schema.as_str(), name.as_str()))
                .map(|table| table.relation_oid);
            let relation_oid = match cached {
                Some(oid) => Some(oid),
                None => core.rls_table_oid_lookup(schema, name).await?,
            };
            let Some(relation_oid) = relation_oid else {
                continue;
            };
            if cached.is_some() {
                self.cached_relation_forget(core, relation_oid)
                    .await
                    .attach_loc("a policy changed on a cached table")?;
            }
            rls_reload.push(relation_oid);
        }
        // Any ALTER TABLE may have enabled, disabled or forced row-level
        // security, or changed the owner the exemption is judged against.
        rls_reload.extend(change.altered_tables.iter().copied());
        rls_reload.sort_unstable();
        rls_reload.dedup();
        for relation_oid in rls_reload {
            core.rls_table_reload(relation_oid)
                .await
                .attach_loc("reloading a secured relation's policies")?;
        }
        Ok(())
    }

    /// A created or altered table may now be an inheritance child
    /// (`INHERITS`, `ALTER TABLE … INHERIT`): a cached parent's reads lack
    /// its rows and will not see its changes, so the parent is forgotten and
    /// its next registration refused.
    async fn inheritance_parents_forget(
        &mut self,
        core: &mut WriterCore,
        children: &[Oid],
    ) -> CacheResult<()> {
        if core.cache.tables.iter().next().is_none() {
            return Ok(());
        }
        for &child in children {
            let parents = core
                .inheritance_parents_get(child)
                .await
                .attach_loc("reading the parents of a created or altered table")?;
            for parent in parents {
                if !core.cache.tables.contains_key1(&parent) {
                    continue;
                }
                info!(
                    relation_oid = %child,
                    cached_oid = %parent,
                    "a cached table gained an inheritance child: evicting its queries"
                );
                self.cached_relation_forget(core, parent)
                    .await
                    .attach_loc("inheritance child added to a cached table")?;
            }
        }
        Ok(())
    }

    async fn cached_relation_forget(
        &mut self,
        core: &mut WriterCore,
        relation_oid: Oid,
    ) -> CacheResult<()> {
        self.frame_relation_reshape(core, relation_oid).await?;
        core.cache_table_invalidate(relation_oid)
            .await
            .attach_loc("evicting a changed relation's queries")?;
        core.staging_pool_relation_purge(relation_oid).await;
        // Like TRUNCATE (ADR-035): a population whose snapshot predates this
        // commit may hold pre-DDL rows; stamped with the commit LSN at
        // CommitMark.
        core.batch_truncated_relations.push(relation_oid);
        // The metadata must go now, not at the drain: a registration can run
        // between a mid-frame signal and the frame's commit, and would reuse
        // the pre-DDL entry (or, after a drop, the old OID under the new
        // table's name). The cache table itself waits for the drain, since
        // the open frame may hold locks on it.
        if let Some(table) = core.cache.tables.remove1(relation_oid) {
            core.forgotten_tables.push(table);
            core.relations_dirty = true;
            core.write_targets_publish();
            core.stream_relations_publish();
        }
        Ok(())
    }

    pub(super) async fn commit_mark_handle(
        &mut self,
        core: &mut WriterCore,
        lsn: Lsn,
        queued: usize,
    ) -> CacheResult<()> {
        // The frame's commit boundary rides in the event log (PGC-242):
        // deleted keys and truncate watermarks are produced *during
        // replay* (`frame_cache_delete` runs in the decide pass), so
        // the per-frame LSN context must travel with the events for
        // logs that span multiple frames.
        core.frame_rows.push(FrameRowEvent::Boundary {
            commit_lsn: lsn,
            xid: core.frame_xid,
        });
        core.state_view.recent_commits.record(core.frame_xid, lsn);
        core.batch_frames += 1;
        core.batch_last_lsn = lsn;
        core.frame_open = false;

        // Flush decision (PGC-242): an empty queue flushes immediately
        // (caught up — today's per-frame behavior, zero added
        // latency); a backlog accumulates, amortizing eval and commit
        // round-trips over the frames that would otherwise wait in the
        // queue anyway. `Recovering` flushes now (recovery semantics
        // are batch-terminal), and the size caps bound memory, the
        // memo-bracket window, and the recovery blast radius — they
        // override a fault-injected hold; the queue-empty trigger
        // respects it.
        let flush = core.frame_state == FrameState::Recovering
            || core.batch_events >= FRAME_ROWS_CAPACITY
            || core.batch_frames >= BATCH_FRAMES_MAX
            || (queued == 0 && !fault_cdc_hold_flush(core.batch_frames));
        if flush {
            self.batch_flush(core, lsn).await?;
        }
        Ok(())
    }
}

impl WriterCdc {
    pub(crate) async fn new(settings: &Settings, settled_lsn: Arc<AtomicU64>) -> CacheResult<Self> {
        let cache_eval_conn = pg::connect(&settings.cache, "cache eval")
            .await
            .map_into_report::<CacheError>()?;
        reference_settings::pin(&cache_eval_conn, "cache eval").await?;

        let cdc_write_conn = pg::connect(&settings.cache, "cdc write")
            .await
            .map_into_report::<CacheError>()?;
        reference_settings::pin(&cdc_write_conn, "cdc write").await?;

        #[cfg(feature = "fault-injection")]
        fault::init();

        Ok(Self {
            cache_eval_conn,
            cdc_write_conn,
            last_received_lsn: Lsn::from_raw(0),
            last_applied_lsn: Lsn::from_raw(0),
            settled_lsn,
            pg_eval_buf: String::with_capacity(SQL_BUFFER_CAPACITY),
            fresh_keys: Vec::new(),
            rest_keys: Vec::new(),
            prepared_membership: LruCache::new(PREPARED_EVAL_CACHE_CAPACITY),
            prepared_row_change: LruCache::new(PREPARED_EVAL_CACHE_CAPACITY),
        })
    }
}

/// Test-only deterministic fault injection (PGC-147). Compiled out entirely
/// unless built with `--features fault-injection`; the writer-side CDC `40P01`
/// is a timing race that cannot be provoked probabilistically, so the recovery
/// path is exercised by forcing it here.
#[cfg(feature = "fault-injection")]
mod fault {
    use std::sync::atomic::{AtomicBool, Ordering};

    static CDC_DEADLOCK_ONCE: AtomicBool = AtomicBool::new(false);

    /// Minimum batch size before the queue-empty flush trigger fires
    /// (`PGCACHE_FAULT_CDC_HOLD_FLUSH_FRAMES`), read once.
    pub(super) fn hold_flush_frames() -> Option<usize> {
        use std::sync::OnceLock;
        static HOLD: OnceLock<Option<usize>> = OnceLock::new();
        *HOLD.get_or_init(|| {
            std::env::var("PGCACHE_FAULT_CDC_HOLD_FLUSH_FRAMES")
                .ok()
                .and_then(|s| s.parse().ok())
                .filter(|n| *n > 0)
        })
    }

    /// Arm the one-shot from the environment (read once at writer startup).
    pub(super) fn init() {
        if std::env::var_os("PGCACHE_FAULT_CDC_DEADLOCK_ONCE").is_some() {
            CDC_DEADLOCK_ONCE.store(true, Ordering::Relaxed);
        }
    }

    /// True exactly once if armed — consumes the one-shot.
    pub(super) fn cdc_deadlock_take() -> bool {
        CDC_DEADLOCK_ONCE.swap(false, Ordering::Relaxed)
    }

    /// One-shot (`PGCACHE_FAULT_CDC_COMMIT_DEADLOCK_ONCE`): the first frame
    /// commit fails with `40P01`, after the frame's invalidations were
    /// flushed, which an arrival-time deadlock never reaches.
    pub(super) fn cdc_commit_deadlock_take() -> bool {
        use std::sync::OnceLock;
        static ARMED: OnceLock<AtomicBool> = OnceLock::new();
        ARMED
            .get_or_init(|| {
                AtomicBool::new(
                    std::env::var_os("PGCACHE_FAULT_CDC_COMMIT_DEADLOCK_ONCE").is_some(),
                )
            })
            .swap(false, Ordering::Relaxed)
    }
}

/// Whether to simulate a CDC-frame `40P01` for the current insert. Always
/// `false` (and `core` untouched) unless built with `fault-injection`. The
/// one-shot is consumed only once a query is cached, so fixture-load inserts
/// (which precede any cached query) don't trip it — the injected deadlock
/// lands on a frame that actually has a relation to recover.
#[cfg(feature = "fault-injection")]
fn fault_cdc_deadlock_should_inject(core: &WriterCore) -> bool {
    core.cache.cached_queries.iter().next().is_some() && fault::cdc_deadlock_take()
}

#[cfg(not(feature = "fault-injection"))]
fn fault_cdc_deadlock_should_inject(_core: &WriterCore) -> bool {
    false
}

/// A statement that fails the frame's commit batch as a deadlock victim
/// would, when the commit-deadlock one-shot is armed.
#[cfg(feature = "fault-injection")]
pub(super) fn fault_cdc_commit_deadlock_sql() -> Option<&'static str> {
    fault::cdc_commit_deadlock_take().then_some(
        "DO $$BEGIN RAISE EXCEPTION 'fault: injected commit deadlock' USING ERRCODE = '40P01'; END$$;",
    )
}

#[cfg(not(feature = "fault-injection"))]
pub(super) fn fault_cdc_commit_deadlock_sql() -> Option<&'static str> {
    None
}

/// Test-only flush hold (PGC-242): with `PGCACHE_FAULT_CDC_HOLD_FLUSH_FRAMES=N`
/// the queue-empty trigger is suppressed until N frames have accumulated, so
/// tests can provoke deterministic multi-frame batches without real queue
/// pressure. Size caps and `Recovering` still force a flush.
#[cfg(feature = "fault-injection")]
fn fault_cdc_hold_flush(batch_frames: usize) -> bool {
    fault::hold_flush_frames().is_some_and(|n| batch_frames < n)
}

#[cfg(not(feature = "fault-injection"))]
fn fault_cdc_hold_flush(_batch_frames: usize) -> bool {
    false
}
