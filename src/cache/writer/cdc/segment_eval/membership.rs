//! Batched PgEval membership for one segment: every batchable query evaluated
//! against all the segment's rows in multi-row statements.

use std::collections::{HashMap, HashSet};

use futures_util::future;
use tokio_postgres::types::ToSql;
use tokio_postgres::{SimpleQueryMessage, Statement};
use tracing::{error, warn};

use super::{PreparedEvalKey, RelationBatch, SegmentEvents, SegmentMembership, chunk_arrays_build};
use crate::cache::update_query::{
    EvalIndexKey, MembershipEval, UpdateQueries, UpdateQuery, UpdateQueryKey, UpdateQueryKeySet,
};
use crate::cache::writer::cdc::row_match::update_query_matches_locally;
use crate::cache::writer::cdc::{PG_EVAL_CHUNK, PG_EVAL_ROW_CHUNK, WriterCdc};
use crate::cache::writer::core::WriterCore;
use crate::cache::writer::frame::{FrameRowEvent, ToastState};
use crate::cache::{CacheError, CacheResult, MapIntoReport};
use crate::catalog::TableMetadata;
use crate::oid::Oid;
use crate::pg::protocol::ByteString;
use crate::query::constraint_index::{ProbeRow, row_value_forms};
use crate::query::transform::{membership_batch_into, membership_unnest_into};
use crate::query::{Fingerprint, FingerprintMap};
use crate::result::error_chain_format;

/// One membership-eval row: `(event index, row image)`.
type EventRow<'a> = (usize, &'a [Option<ByteString>]);

/// The row image an event asks a membership question about: the new row for
/// inserts and updates. Deletes carry no membership question.
/// An `Unrepaired` toast image is excluded by design: it is incomplete, so
/// the decide pass invalidates instead of evaluating membership from it.
/// `Pending` no longer exists at eval time (resolved by the repair pre-pass)
/// (PGC-264).
fn event_membership_row(event: &FrameRowEvent) -> Option<(Oid, &[Option<ByteString>])> {
    match event {
        FrameRowEvent::Insert {
            relation_oid,
            row_data,
        } => Some((*relation_oid, row_data)),
        FrameRowEvent::Update {
            relation_oid,
            new_row_data,
            toast: ToastState::Complete,
            ..
        } => Some((*relation_oid, new_row_data)),
        FrameRowEvent::Update {
            toast: ToastState::Pending(_) | ToastState::Unrepaired(_),
            ..
        }
        | FrameRowEvent::Delete { .. }
        | FrameRowEvent::Truncate { .. }
        | FrameRowEvent::Boundary { .. } => None,
    }
}

/// Bucket the segment's membership-eval rows per relation.
fn segment_rows_bucket(segment: SegmentEvents<'_>) -> HashMap<Oid, Vec<EventRow<'_>>> {
    let mut rows_by_relation: HashMap<Oid, Vec<EventRow<'_>>> = HashMap::new();
    for (event_idx, event) in segment.indexed() {
        if let Some((relation_oid, row)) = event_membership_row(event) {
            rows_by_relation
                .entry(relation_oid)
                .or_default()
                .push((event_idx, row));
        }
    }
    rows_by_relation
}

/// Whether some fresh query already matched this event.
fn fresh_hit(
    fresh: &[&UpdateQuery],
    hits: &HashSet<(usize, UpdateQueryKey)>,
    event_idx: usize,
) -> bool {
    fresh.iter().any(|q| hits.contains(&(event_idx, q.key())))
}

/// What one relation's rows ask of the membership batch: the batch-evaluated
/// update queries among the rows' eval-index candidates, split as the per-row
/// path splits them.
#[derive(Default)]
struct BatchCandidates<'a> {
    /// Candidates whose MV a match must dirty, so every match is found.
    fresh: Vec<&'a UpdateQuery>,
    /// The other candidates of the rows that want them, which only decide
    /// the shared-table upsert.
    rest: Vec<&'a UpdateQuery>,
    fresh_keys: UpdateQueryKeySet,
    rest_keys: UpdateQueryKeySet,
    /// Per row: it has a rest candidate and no LocalEval candidate already
    /// puts it in the shared table.
    rest_wanted: Vec<bool>,
}

impl BatchCandidates<'_> {
    fn is_empty(&self) -> bool {
        self.fresh.is_empty() && self.rest.is_empty()
    }
}

/// Where a candidate fingerprint's batch-evaluated update queries stand in
/// the segment's batch. Decided once per fingerprint, so its queries land on
/// one side for the whole segment.
#[derive(Clone, Copy)]
enum BatchSide {
    /// Its MV can be dirtied: filed under fresh when first seen.
    Fresh,
    /// No row has wanted the rest queries of it yet.
    Rest,
    /// Filed under rest.
    RestFiled,
}

/// File a fingerprint's batch-evaluated update queries on one side of the
/// batch: all of them, as the decide pass asks the matrix about each.
fn batched_queries_file<'a>(
    queries: &mut Vec<&'a UpdateQuery>,
    keys: &mut UpdateQueryKeySet,
    update_queries: &'a [UpdateQuery],
) {
    for update_query in update_queries.iter().filter(|q| q.pg_batched()) {
        keys.insert(update_query.key());
        queries.push(update_query);
    }
}

/// The frame state the batch split reads, per fingerprint.
struct CandidateGates<D, M> {
    /// Whether a match must dirty the fingerprint's MV.
    mv_dirtiable: D,
    /// Whether the fingerprint is still maintained in place this frame.
    maintained: M,
}

/// The batch split in progress, with the scratch state of the row being
/// probed.
struct BatchCollector<'a, D, M> {
    update_queries: &'a UpdateQueries,
    gates: CandidateGates<D, M>,
    found: BatchCandidates<'a>,
    sides: FingerprintMap<BatchSide>,
    /// The row's LocalEval candidates.
    local: Vec<UpdateQueryKey>,
    /// The row's rest candidates no earlier row filed.
    rest_unfiled: Vec<Fingerprint>,
    has_rest: bool,
}

impl<'a, D, M> BatchCollector<'a, D, M>
where
    D: Fn(Fingerprint) -> bool,
    M: Fn(Fingerprint) -> bool,
{
    fn new(update_queries: &'a UpdateQueries, gates: CandidateGates<D, M>) -> Self {
        Self {
            update_queries,
            gates,
            found: BatchCandidates::default(),
            sides: FingerprintMap::default(),
            local: Vec::new(),
            rest_unfiled: Vec::new(),
            has_rest: false,
        }
    }

    fn row_begin(&mut self) {
        self.local.clear();
        self.rest_unfiled.clear();
        self.has_rest = false;
    }

    fn candidate_visit(&mut self, candidate: EvalIndexKey) {
        match candidate.membership {
            MembershipEval::Local => self.local.push(candidate.update_query),
            MembershipEval::Batched => self.batched_visit(candidate.update_query.fingerprint),
            MembershipEval::PerRow => {}
        }
    }

    fn batched_visit(&mut self, fingerprint: Fingerprint) {
        match self.batched_side(fingerprint) {
            BatchSide::Fresh => {}
            BatchSide::Rest => {
                self.has_rest = true;
                self.rest_unfiled.push(fingerprint);
            }
            BatchSide::RestFiled => self.has_rest = true,
        }
    }

    fn batched_side(&mut self, fingerprint: Fingerprint) -> BatchSide {
        *self.sides.entry(fingerprint).or_insert_with(|| {
            if !(self.gates.mv_dirtiable)(fingerprint) {
                return BatchSide::Rest;
            }
            batched_queries_file(
                &mut self.found.fresh,
                &mut self.found.fresh_keys,
                self.update_queries.queries_of(fingerprint),
            );
            BatchSide::Fresh
        })
    }

    /// The per-row path's `if !matched` short-circuit: a locally-matched
    /// row is upserted whatever the rest queries say.
    fn matched_locally(&self, row: &[Option<ByteString>]) -> bool {
        self.local
            .iter()
            .filter(|key| (self.gates.maintained)(key.fingerprint))
            .filter_map(|key| {
                self.update_queries
                    .queries_of(key.fingerprint)
                    .get(key.ordinal)
            })
            .any(|update_query| update_query_matches_locally(update_query, row))
    }

    fn row_finish(&mut self, row: &[Option<ByteString>]) {
        let wanted = self.has_rest && !self.matched_locally(row);
        if wanted {
            self.rest_file();
        }
        self.found.rest_wanted.push(wanted);
    }

    fn rest_file(&mut self) {
        for fingerprint in &self.rest_unfiled {
            if let Some(side @ BatchSide::Rest) = self.sides.get_mut(fingerprint) {
                *side = BatchSide::RestFiled;
                batched_queries_file(
                    &mut self.found.rest,
                    &mut self.found.rest_keys,
                    self.update_queries.queries_of(*fingerprint),
                );
            }
        }
    }
}

/// Probe the eval index for each row and collect the batch-evaluated update
/// queries its candidates bring in. The decide pass asks the matrix only
/// about a row's candidates, and the index never drops a true match
/// (PGC-292), so no query outside them needs evaluating and none outside
/// them can match the row locally. The index says how each candidate's
/// membership is decided, so a row a LocalEval candidate matches reads no
/// rest query: under load a segment's rows share most candidates, and most
/// rows are matched locally.
fn batch_candidates_collect<'a, D, M>(
    update_queries: &'a UpdateQueries,
    table_metadata: &TableMetadata,
    rows: &[EventRow<'_>],
    gates: CandidateGates<D, M>,
) -> BatchCandidates<'a>
where
    D: Fn(Fingerprint) -> bool,
    M: Fn(Fingerprint) -> bool,
{
    let mut collector = BatchCollector::new(update_queries, gates);
    for (_, row) in rows {
        collector.row_begin();
        update_queries.eval_candidates_visit(
            |column| row_value_forms(table_metadata, ProbeRow::Complete(row), column),
            |candidate| collector.candidate_visit(candidate),
        );
        collector.row_finish(row);
    }
    collector.found
}

/// One relation's membership-eval rows.
struct RelationRows<'a> {
    relation_oid: Oid,
    rows: Vec<EventRow<'a>>,
}

/// The queries one membership statement batch evaluates, over their table.
#[derive(Clone, Copy)]
struct ChunkEval<'a> {
    table_metadata: &'a TableMetadata,
    queries: &'a [&'a UpdateQuery],
}

/// Record the rows a prepared membership statement returned for a query.
fn prepared_hits_insert(
    hits: &mut HashSet<(usize, UpdateQueryKey)>,
    row_chunk: &[EventRow<'_>],
    update_query: UpdateQueryKey,
    result_rows: &[tokio_postgres::Row],
) {
    for row in result_rows {
        let Ok(local_idx) = row.try_get::<_, i32>(0) else {
            continue;
        };
        #[allow(clippy::cast_sign_loss)] // ordinals are 0..chunk len
        if let Some(&(event_idx, _)) = row_chunk.get(local_idx as usize) {
            hits.insert((event_idx, update_query));
        }
    }
}

/// Record the `(query ordinal, row ordinal)` rows an inlined statement
/// returned.
fn inline_hits_insert(
    hits: &mut HashSet<(usize, UpdateQueryKey)>,
    row_chunk: &[EventRow<'_>],
    query_chunk: &[&UpdateQuery],
    msgs: Vec<SimpleQueryMessage>,
) {
    for msg in msgs {
        let SimpleQueryMessage::Row(row) = msg else {
            continue;
        };
        let ordinal = row.get(0).and_then(|v| v.parse::<usize>().ok());
        let local_idx = row.get(1).and_then(|v| v.parse::<usize>().ok());
        let update_query = ordinal.and_then(|ordinal| query_chunk.get(ordinal));
        let event = local_idx.and_then(|local_idx| row_chunk.get(local_idx));
        if let (Some(update_query), Some(&(event_idx, _))) = (update_query, event) {
            hits.insert((event_idx, update_query.key()));
        }
    }
}

impl WriterCdc {
    /// Batch-evaluate PgEval membership for one segment of row events: per
    /// relation, every batchable query (`UpdateQuery::pg_batchable`) is
    /// evaluated against all the segment's rows in `UNION ALL`-combined
    /// multi-row VALUES statements — `⌈rows/PG_EVAL_ROW_CHUNK⌉ ×
    /// ⌈queries/PG_EVAL_CHUNK⌉` round-trips instead of one per row (PGC-241).
    ///
    /// The matrix is built unfiltered (no `frame_invalidations` / Fresh-MV
    /// partition); the decide pass applies those — they evolve as earlier
    /// events in the segment are decided. Reads run on `cache_eval_conn`'s
    /// pre-transaction snapshot, identical to the per-row path.
    pub(super) async fn segment_membership_eval(
        &mut self,
        core: &WriterCore,
        segment: SegmentEvents<'_>,
    ) -> CacheResult<SegmentMembership> {
        let mut membership = SegmentMembership::default();
        for (relation_oid, rows) in segment_rows_bucket(segment) {
            let relation = RelationRows { relation_oid, rows };
            self.relation_membership_eval(core, relation, &mut membership)
                .await?;
        }
        Ok(membership)
    }

    async fn relation_membership_eval(
        &mut self,
        core: &WriterCore,
        relation: RelationRows<'_>,
        membership: &mut SegmentMembership,
    ) -> CacheResult<()> {
        let RelationRows { relation_oid, rows } = relation;
        let (Some(update_queries), Some(table_metadata)) = (
            core.cache.update_queries.get(&relation_oid),
            core.cache.tables.get1(&relation_oid),
        ) else {
            return Ok(());
        };
        if !update_queries.batches_pg_eval() {
            return Ok(());
        }
        // A multi-row VALUES needs uniform arity; rows narrower than the
        // relation (e.g. truncated tuples) fall back to per-row eval by
        // staying out of `covered`.
        let full_width = table_metadata.columns.len();
        let batch_rows: Vec<EventRow<'_>> = rows
            .into_iter()
            .filter(|(_, row)| row.len() == full_width)
            .collect();

        // Mirror the per-row fresh/rest split: dirtyable-MV queries (Fresh or
        // Building) are always fully evaluated (every match must dirty-mark)…
        let gates = CandidateGates {
            mv_dirtiable: |fingerprint| core.mv_dirty_eval_required(fingerprint),
            maintained: |fingerprint| !core.frame_invalidations.contains(&fingerprint),
        };
        let found = batch_candidates_collect(update_queries, table_metadata, &batch_rows, gates);
        if found.is_empty() {
            return Ok(());
        }

        let batch = membership.relation_batch(relation_oid);
        let fresh = ChunkEval {
            table_metadata,
            queries: &found.fresh,
        };
        self.membership_chunks_eval(fresh, &batch_rows, &mut batch.hits)
            .await?;

        // …while rest queries only decide the shared-table upsert, so they are
        // only worth evaluating for rows nothing else matched: a row with a
        // LocalEval match or a fresh hit needs no rest eval, and `found.rest`
        // holds only what the other rows' candidates bring in. (A gating miss is
        // safe: uncovered rows fall back to per-row `pg_eval_any`, itself
        // guarded by `if !matched` at decide time.)
        let rest_rows: Vec<EventRow<'_>> = batch_rows
            .iter()
            .zip(&found.rest_wanted)
            .filter(|((event_idx, _), wanted)| {
                **wanted && !fresh_hit(&found.fresh, &batch.hits, *event_idx)
            })
            .map(|(row, _)| *row)
            .collect();
        let rest = ChunkEval {
            table_metadata,
            queries: &found.rest,
        };
        self.membership_chunks_eval(rest, &rest_rows, &mut batch.hits)
            .await?;

        batch.coverage_record(found, &batch_rows, &rest_rows);
        Ok(())
    }

    /// Evaluate `queries` against `rows` in `UNION ALL`-combined multi-row
    /// VALUES statements (`PG_EVAL_ROW_CHUNK` rows × `PG_EVAL_CHUNK` queries per
    /// statement), inserting `(event index, update query)` matches into `hits`.
    /// No-op when either side is empty.
    async fn membership_chunks_eval(
        &mut self,
        eval: ChunkEval<'_>,
        rows: &[EventRow<'_>],
        hits: &mut HashSet<(usize, UpdateQueryKey)>,
    ) -> CacheResult<()> {
        if eval.queries.is_empty() {
            return Ok(());
        }
        for row_chunk in rows.chunks(PG_EVAL_ROW_CHUNK) {
            // Prepared per-query statements, pipelined (PGC-241 stage 4);
            // self-heal on failure: drop the cached statements and run the
            // inlined-VALUES form for this chunk (re-prepare on next use).
            if let Err(e) = self.membership_chunk_prepared(eval, row_chunk, hits).await {
                warn!(
                    "prepared membership eval failed; falling back to inline: {}",
                    error_chain_format(e.current_context()),
                );
                self.membership_chunk_inline(eval, row_chunk, hits).await?;
            }
        }
        Ok(())
    }

    /// Get-or-prepare the per-`(relation, query)` membership statement. Misses
    /// prepare sequentially (cold cost, amortized: steady state is all hits).
    async fn membership_statement(
        &mut self,
        table_metadata: &TableMetadata,
        update_query: &UpdateQuery,
    ) -> CacheResult<Statement> {
        let key = PreparedEvalKey {
            relation_oid: table_metadata.relation_oid,
            update_query: update_query.key(),
        };
        if let Some(statement) = self.prepared_membership.get(&key) {
            crate::metrics::handles().cdc.prepared_hits.increment(1);
            return Ok(statement.clone());
        }
        crate::metrics::handles().cdc.prepared_misses.increment(1);
        self.pg_eval_buf.clear();
        membership_unnest_into(
            &mut self.pg_eval_buf,
            update_query.branch()?,
            table_metadata,
            update_query.table,
        )
        .map_err(|e| e.context_transform(CacheError::from))?;
        let statement = self
            .cache_eval_conn
            .prepare(&self.pg_eval_buf)
            .await
            .map_into_report::<CacheError>()?;
        self.prepared_membership.put(key, statement.clone());
        Ok(statement)
    }

    /// Prepared per-query membership for one row chunk (PGC-241 stage 4): one
    /// prepared statement per `(relation, query)` — shape fixed regardless of
    /// row count — bound to shared array parameters and executed concurrently,
    /// which tokio-postgres pipelines on `cache_eval_conn` in one flush.
    async fn membership_chunk_prepared(
        &mut self,
        eval: ChunkEval<'_>,
        row_chunk: &[EventRow<'_>],
        hits: &mut HashSet<(usize, UpdateQueryKey)>,
    ) -> CacheResult<()> {
        let table_metadata = eval.table_metadata;
        let (ordinals, column_arrays) =
            chunk_arrays_build(table_metadata, row_chunk, |&(_, row)| row);
        let mut params: Vec<&(dyn ToSql + Sync)> = Vec::with_capacity(1 + column_arrays.len());
        params.push(&ordinals);
        for array in &column_arrays {
            params.push(array);
        }

        let mut statements: Vec<(UpdateQueryKey, Statement)> =
            Vec::with_capacity(eval.queries.len());
        for update_query in eval.queries {
            let statement = self
                .membership_statement(table_metadata, update_query)
                .await?;
            statements.push((update_query.key(), statement));
        }

        // Concurrent execution = pipelined on the single connection.
        let executions = future::join_all(
            statements
                .iter()
                .map(|(_, statement)| self.cache_eval_conn.query(statement, &params)),
        )
        .await;

        // Counted per successful execution only: failed statements re-run via
        // the inline fallback, which does its own counting.
        let mut executed = 0u64;
        let mut first_error = None;
        for ((update_query, _), execution) in statements.iter().zip(executions) {
            match execution {
                Ok(result_rows) => {
                    executed += 1;
                    prepared_hits_insert(hits, row_chunk, *update_query, &result_rows);
                }
                Err(e) => {
                    // Self-heal: drop the (likely stale) statement; the caller
                    // falls back to inline for this chunk.
                    self.prepared_membership.pop(&PreparedEvalKey {
                        relation_oid: table_metadata.relation_oid,
                        update_query: *update_query,
                    });
                    first_error.get_or_insert(CacheError::PgError(e));
                }
            }
        }
        crate::metrics::handles()
            .cdc
            .pg_eval_hits
            .increment(executed);
        match first_error {
            Some(e) => Err(e.into()),
            None => Ok(()),
        }
    }

    /// Inlined-VALUES membership for one row chunk: `UNION ALL`-combined arms
    /// per `PG_EVAL_CHUNK` queries via `simple_query`. The fallback when the
    /// prepared path fails (statement invalidated by DDL, etc.).
    async fn membership_chunk_inline(
        &mut self,
        eval: ChunkEval<'_>,
        row_chunk: &[EventRow<'_>],
        hits: &mut HashSet<(usize, UpdateQueryKey)>,
    ) -> CacheResult<()> {
        let chunk_rows: Vec<&[Option<ByteString>]> =
            row_chunk.iter().map(|(_, row)| *row).collect();
        for query_chunk in eval.queries.chunks(PG_EVAL_CHUNK) {
            let arms = ChunkEval {
                table_metadata: eval.table_metadata,
                queries: query_chunk,
            };
            self.membership_inline_sql(arms, &chunk_rows)?;
            let msgs = match self.cache_eval_conn.simple_query(&self.pg_eval_buf).await {
                Ok(m) => m,
                Err(e) => {
                    error!("batched predicate eval error: {}", error_chain_format(&e));
                    return Err(CacheError::PgError(e).into());
                }
            };
            crate::metrics::handles().cdc.pg_eval_hits.increment(1);
            inline_hits_insert(hits, row_chunk, query_chunk, msgs);
        }
        Ok(())
    }

    /// Write one `UNION ALL` arm per query into `pg_eval_buf`, each tagged
    /// with its ordinal in the chunk.
    fn membership_inline_sql(
        &mut self,
        arms: ChunkEval<'_>,
        chunk_rows: &[&[Option<ByteString>]],
    ) -> CacheResult<()> {
        self.pg_eval_buf.clear();
        for (ordinal, update_query) in arms.queries.iter().enumerate() {
            if ordinal > 0 {
                self.pg_eval_buf.push_str(" UNION ALL ");
            }
            // Ordinal is bounded by PG_EVAL_CHUNK (32): never wraps.
            #[allow(clippy::cast_possible_wrap)]
            membership_batch_into(
                &mut self.pg_eval_buf,
                update_query.branch()?,
                arms.table_metadata,
                update_query.table,
                chunk_rows,
                ordinal as i64,
            )
            .map_err(|e| e.context_transform(CacheError::from))?;
        }
        Ok(())
    }
}

impl RelationBatch {
    /// Record which events and update queries the membership batch covered, so
    /// the decide pass knows when to consult `hits`.
    fn coverage_record(
        &mut self,
        found: BatchCandidates<'_>,
        batch_rows: &[EventRow<'_>],
        rest_rows: &[EventRow<'_>],
    ) {
        self.covered
            .extend(batch_rows.iter().map(|(event_idx, _)| *event_idx));
        self.rest_covered
            .extend(rest_rows.iter().map(|(event_idx, _)| *event_idx));
        self.fresh_keys = found.fresh_keys;
        self.rest_keys = found.rest_keys;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use iddqd::BiHashMap;
    use postgres_types::Type;

    use super::*;
    use crate::cache::admission::{AdmissionDepth, AdmissionQuery, query_admission_analyze};
    use crate::catalog::{
        Catalog, ColumnCollation, ColumnMetadata, ColumnPosition, TableMetadata, TypeModifier,
    };
    use crate::oid::TypeOid;
    use crate::query::resolve::ResolvedQuery;

    const ITEMS_OID: u32 = 1001;
    const OWNERS_OID: u32 = 1002;
    const POINT_A: Fingerprint = Fingerprint::from_raw(0xa);
    const POINT_B: Fingerprint = Fingerprint::from_raw(0xb);
    const JOIN_ANY: Fingerprint = Fingerprint::from_raw(0x10);
    const JOIN_KIND_C: Fingerprint = Fingerprint::from_raw(0x11);

    fn column(name: &str, position: i16, data_type: Type, type_name: &str) -> ColumnMetadata {
        ColumnMetadata {
            name: name.into(),
            position: ColumnPosition::from_raw(position),
            type_oid: TypeOid::from_raw(data_type.oid()),
            data_type,
            type_name: type_name.into(),
            cache_type_name: type_name.into(),
            type_modifier: TypeModifier::NONE,
            is_primary_key: position == 1,
            collation: ColumnCollation::BYTES,
        }
    }

    fn items() -> TableMetadata {
        TableMetadata::for_test(
            "items",
            ITEMS_OID,
            [
                column("id", 1, Type::INT4, "int4"),
                column("kind", 2, Type::TEXT, "text"),
                column("owner_id", 3, Type::INT4, "int4"),
            ],
        )
    }

    fn catalog() -> Catalog {
        let mut tables = BiHashMap::new();
        tables.insert_overwrite(items().into());
        tables.insert_overwrite(
            TableMetadata::for_test(
                "owners",
                OWNERS_OID,
                [
                    column("id", 1, Type::INT4, "int4"),
                    column("name", 2, Type::TEXT, "text"),
                ],
            )
            .into(),
        );
        tables
    }

    /// Register `sql`'s update queries on `items`, built as the writer builds them.
    fn register(queries: &mut UpdateQueries, fingerprint: Fingerprint, sql: &str) {
        let tables = catalog();
        let bound =
            Arc::new(ResolvedQuery::parse_resolve(sql, &tables, &["public"]).expect("resolve"));
        let analysis = query_admission_analyze(
            AdmissionQuery {
                bound: &bound,
                decorrelated: None,
                fingerprint,
                has_limit: false,
                join_region: None,
            },
            &HashSet::new(),
            &tables,
            AdmissionDepth::Full,
        )
        .expect("analyze");
        let entries = analysis
            .tables
            .into_iter()
            .filter(|admission| admission.relation_oid == Oid::from_raw(ITEMS_OID))
            .map(|admission| admission.update_query)
            .collect();
        queries.fingerprint_insert(fingerprint, entries);
    }

    fn row(id: &str, kind: &str) -> Vec<Option<ByteString>> {
        vec![Some(id.into()), Some(kind.into()), Some("7".into())]
    }

    fn fingerprints(queries: &[&UpdateQuery]) -> Vec<Fingerprint> {
        let mut fingerprints: Vec<_> = queries.iter().map(|q| q.fingerprint).collect();
        fingerprints.sort_unstable();
        fingerprints
    }

    /// Two locally evaluated point queries and two batch-evaluated joins
    /// over `items`.
    fn queries_registered() -> UpdateQueries {
        let mut queries = UpdateQueries::new(Oid::from_raw(ITEMS_OID));
        register(
            &mut queries,
            POINT_A,
            "SELECT id FROM items WHERE kind = 'a'",
        );
        register(
            &mut queries,
            POINT_B,
            "SELECT id FROM items WHERE kind = 'b'",
        );
        assert!(
            !queries.batches_pg_eval(),
            "single-table point queries are evaluated locally"
        );
        register(
            &mut queries,
            JOIN_ANY,
            "SELECT i.id FROM items i JOIN owners o ON o.id = i.owner_id WHERE o.name = 'x'",
        );
        register(
            &mut queries,
            JOIN_KIND_C,
            "SELECT i.id FROM items i JOIN owners o ON o.id = i.owner_id WHERE i.kind = 'c'",
        );
        assert!(queries.batches_pg_eval());
        queries
    }

    fn collect<'a>(
        queries: &'a UpdateQueries,
        rows: &[EventRow<'_>],
        mv_dirtiable: impl Fn(Fingerprint) -> bool,
        maintained: impl Fn(Fingerprint) -> bool,
    ) -> BatchCandidates<'a> {
        let gates = CandidateGates {
            mv_dirtiable,
            maintained,
        };
        batch_candidates_collect(queries, &items(), rows, gates)
    }

    /// The membership batch evaluates only the batch-evaluated update queries
    /// among its rows' eval-index candidates, and asks the rest queries only
    /// about rows no maintained LocalEval candidate already matches.
    #[test]
    fn test_batch_candidates_follow_the_rows_eval_index_candidates() {
        let mut queries = queries_registered();
        let matched_locally = row("1", "a");
        let matched_nowhere = row("2", "z");
        let rows: Vec<EventRow<'_>> = vec![(0, &matched_locally), (1, &matched_nowhere)];

        let found = collect(&queries, &rows, |_| false, |_| true);
        assert!(found.fresh.is_empty());
        assert_eq!(
            fingerprints(&found.rest),
            [JOIN_ANY],
            "the join restricted to kind 'c' is no candidate of either row"
        );
        assert_eq!(found.rest_keys.len(), 1);
        assert_eq!(
            found.rest_wanted,
            [false, true],
            "the row a point query matches needs no rest evaluation"
        );

        // Rows a point query matches bring no rest query in: the batch has
        // nothing to send for them.
        let found = collect(&queries, &rows[..1], |_| false, |_| true);
        assert!(found.is_empty());
        assert_eq!(found.rest_wanted, [false]);

        // A row of kind 'c' brings its join in.
        let kind_c = row("3", "c");
        let found = collect(&queries, &[(0, &kind_c)], |_| false, |_| true);
        assert_eq!(fingerprints(&found.rest), [JOIN_ANY, JOIN_KIND_C]);

        queries.fingerprint_remove(JOIN_ANY);
        queries.fingerprint_remove(JOIN_KIND_C);
        assert!(!queries.batches_pg_eval());
    }

    /// The frame's state moves candidates between the sides of the batch.
    #[test]
    fn test_batch_candidates_follow_the_frame_gates() {
        let queries = queries_registered();
        let matched_locally = row("1", "a");
        let matched_nowhere = row("2", "z");
        let rows: Vec<EventRow<'_>> = vec![(0, &matched_locally), (1, &matched_nowhere)];

        // A dirtyable MV moves its query to the fresh side, evaluated for
        // every row; nothing is left for the rest pass.
        let found = collect(
            &queries,
            &rows,
            |fingerprint| fingerprint == JOIN_ANY,
            |_| true,
        );
        assert_eq!(fingerprints(&found.fresh), [JOIN_ANY]);
        assert!(found.rest.is_empty());
        assert_eq!(found.rest_wanted, [false, false]);

        // A point query invalidated earlier in the frame no longer keeps its
        // row in the shared table.
        let found = collect(
            &queries,
            &rows,
            |_| false,
            |fingerprint| fingerprint != POINT_A,
        );
        assert_eq!(found.rest_wanted, [true, true]);
    }
}
