//! One population task: stream each branch's rows from origin into the
//! relation's staging table with COPY (PGC-250).

use std::collections::HashSet;
use std::fmt::Write;
use std::sync::Arc;
#[cfg(feature = "fault-injection")]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "fault-injection")]
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use ecow::EcoString;
use futures_util::SinkExt;
use postgres_protocol::escape;
use postgres_types::PgLsn;
use rootcause::Report;
#[cfg(feature = "fault-injection")]
use tokio::time::sleep;
use tokio_postgres::Client;
use tokio_stream::StreamExt;
use tracing::trace;

use super::{PopulationConnections, PopulationOutcome, PopulationWork};
use crate::cache::{CacheError, CacheResult, MapIntoReport, ReportExt};
use crate::catalog::TableMetadata;
use crate::oid::Oid;
use crate::pg::{Lsn, OriginSnapshot};
use crate::query::ast::NodeId;
use crate::query::ast::rope::deparse::{
    FilterClause, from_deparse_with, where_clause_deparse_with,
};
use crate::query::ast::rope::{Select, Table};
use crate::query::predicates::OuterJoinRole;
use crate::query::resolve::{ResolvedQuery, SlotId};
use crate::query::update::select_branches_with_source;

/// Test-only population delay (fault-injection feature, PGC-250). Sleeps after
/// the origin snapshot has been read but before the rows are inserted into the
/// cache, so a test can apply a CDC delete / update-out-of-predicate to the
/// just-read rows during the gap and deterministically provoke the
/// population-vs-CDC ordering hazard (ghost rows). Compiled out without the
/// feature.
#[cfg(feature = "fault-injection")]
async fn fault_population_delay() {
    if let Some(ms) = std::env::var("PGCACHE_FAULT_POPULATION_DELAY_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|ms| *ms > 0)
    {
        sleep(Duration::from_millis(ms)).await;
    }

    // One-shot variant: delays only the FIRST population. PGC-260 tests need a
    // long-running guard population (keeps deleted-key tracking alive) while a
    // later population runs undelayed inside the guard's window.
    static DELAY_ONCE: AtomicBool = AtomicBool::new(true);
    if let Some(ms) = std::env::var("PGCACHE_FAULT_POPULATION_DELAY_ONCE_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        && DELAY_ONCE.swap(false, Ordering::Relaxed)
    {
        sleep(Duration::from_millis(ms)).await;
    }
}
#[cfg(not(feature = "fault-injection"))]
async fn fault_population_delay() {}

/// Background task for populating cache with query results.
/// Runs on a dedicated pool connection to avoid session variable conflicts.
///
/// For queries with multiple SELECT branches (set operations), each branch is
/// processed independently. This correctly handles UNION/INTERSECT/EXCEPT where
/// different branches may reference different tables with different columns.
/// Subquery tables are handled as separate branches, so each branch only
/// loads the tables directly in its FROM clause.
#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub(super) async fn population_task(
    work: &PopulationWork,
    connections: &PopulationConnections,
) -> CacheResult<PopulationOutcome> {
    // Generation stamping no longer happens here — it moves to the writer's
    // merge, which inserts the staged rows into the tracked shared table
    // (PGC-250).
    let mut cached_bytes: usize = 0;
    let mut row_count: u64 = 0;
    let mut whole = work.max_limit.is_some();
    let task_start = Instant::now();

    // Relations whose staging table has been (re)created this attempt: the first
    // branch touching a relation starts it fresh; later branches append.
    // Reset each attempt so a deadlock retry starts clean.
    let mut reset: HashSet<Oid> = HashSet::new();
    let mut staged: Vec<(Oid, EcoString)> = Vec::new();

    // Taken before the first read, so every transaction it sees is visible to
    // each per-table read that follows.
    let snapshot = OriginSnapshot::current(&connections.origin)
        .await
        .map(Arc::new)
        .map_into_report::<CacheError>()
        .attach_loc("reading the population's origin snapshot")?;

    for PopulationRead {
        table_node,
        select,
        cap,
    } in population_reads(&work.population, work.max_limit)?
    {
        let table = table_metadata_find(&work.table_metadata, &work.population, table_node)?;
        let (staging, needs_create) = staging_table_find(&work.staging, table)?;
        let fresh = reset.insert(table.relation_oid);
        if fresh && needs_create {
            staging_table_create(&connections.cache, table, &staging).await?;
        }
        let copy_out = population_copy_out_sql(&select, table);
        let copy_in = staging_copy_in_sql(&work.population, table_node, &staging);
        let (bytes, rows) = population_stream(connections, &copy_out, &copy_in, table).await?;
        cached_bytes += bytes;
        row_count += rows;
        whole &= cap.cut_nothing(rows);
        if fresh {
            staged.push((table.relation_oid, staging));
        }
    }

    // Capture the snapshot upper-bound LSN after all reads, for the
    // deferred-Ready gate (PGC-250 Slice B).
    let snapshot_lsn = origin_snapshot_lsn(&connections.origin).await?;

    trace!(
        "population complete for query {}, total_time={:?} bytes={cached_bytes} rows={row_count} snapshot_lsn={snapshot_lsn}",
        work.fingerprint,
        task_start.elapsed()
    );
    Ok(PopulationOutcome {
        cached_bytes,
        row_count,
        whole,
        staged,
        snapshot,
        snapshot_lsn,
    })
}

/// One origin read of a population: a table of a branch and its select.
struct PopulationRead<'a> {
    table_node: Table<'a>,
    select: String,
    cap: ReadCap,
}

/// What the rows a read returned say about the population's cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadCap {
    /// The read has no cap.
    None,
    /// The read of a branch's only table stops at this many rows: fewer are
    /// every row the query has.
    Rows(u64),
    /// A join's read folds the capped rows into one table's, so their count
    /// is not the result's.
    Folded,
}

impl ReadCap {
    /// Whether a read that returned `rows` rows lost none to the cap.
    fn cut_nothing(self, rows: u64) -> bool {
        match self {
            Self::None => true,
            Self::Rows(cap) => rows < cap,
            Self::Folded => false,
        }
    }
}

fn branch_single_table(branch: Select<'_>) -> bool {
    branch.from().len() == 1 && branch.direct_tables().len() == 1
}

/// Every (branch, table) read of the population in order, skipping a read
/// another already issued. Each reference to a CTE carries its own copy of
/// the body, and all reads share one origin snapshot.
fn population_reads(
    population: &ResolvedQuery,
    max_limit: Option<u64>,
) -> CacheResult<Vec<PopulationRead<'_>>> {
    let root = population.select();
    let mut issued = HashSet::new();
    let mut reads = Vec::new();
    for (branch, _) in select_branches_with_source(population.tree().root()) {
        // A LIMIT bounds the result's rows, never a subquery's.
        let limit = max_limit.filter(|_| root.is_some_and(|root| root.id() == branch.id()));
        let padding = padding_scope_build(population, branch)?;
        let read = BranchRead {
            population,
            branch,
            limit,
        };
        for table_node in branch.direct_tables() {
            let dropped = padding.dropped_for(population, table_node);
            let select = read.select_build(table_node, dropped);
            if issued.insert((table_relation_oid(population, table_node), select.clone())) {
                reads.push(PopulationRead {
                    table_node,
                    select,
                    cap: read.cap(),
                });
            }
        }
    }
    Ok(reads)
}

/// The conjuncts of a branch a NULL-padded row can satisfy, and the
/// references whose reads leave them out: those an unreduced outer join
/// NULL-fills. Cache tables are shared, so a preserved row another query
/// loaded is served over whatever partners the cache holds; loading every
/// partner of every preserved row the other conjuncts admit keeps the
/// padding the cache assembles the padding origin has (PGC-556).
#[derive(Default)]
struct PaddingScope {
    conjuncts: Vec<NodeId>,
    null_filled: Vec<SlotId>,
}

impl PaddingScope {
    /// The conjuncts `table_node`'s read leaves out.
    fn dropped_for(&self, population: &ResolvedQuery, table_node: Table<'_>) -> &[NodeId] {
        let widened = population
            .bindings()
            .source(table_node.id())
            .is_some_and(|slot| self.null_filled.contains(&slot));
        if widened { &self.conjuncts } else { &[] }
    }
}

fn padding_scope_build(
    population: &ResolvedQuery,
    branch: Select<'_>,
) -> CacheResult<PaddingScope> {
    let predicates = population
        .predicates()
        .branch(branch.id())
        .ok_or_else(|| Report::<CacheError>::from(CacheError::InvalidQuery))
        .attach_loc("a population branch is a SELECT of its query")?;
    let conjuncts = predicates
        .null_padded_conjuncts()
        .map(|conjunct| {
            // A merged column's equality has no conjunct to drop from the
            // text, so such a read cannot be widened.
            conjunct
                .node
                .ok_or_else(|| Report::<CacheError>::from(CacheError::InvalidQuery))
                .attach_loc("a USING column's equality can hold on NULL padding")
        })
        .collect::<CacheResult<Vec<NodeId>>>()?;
    if conjuncts.is_empty() {
        return Ok(PaddingScope::default());
    }
    let null_filled = predicates
        .table_references()
        .iter()
        .map(|reference| reference.slot)
        .filter(|&slot| {
            predicates
                .table_reference_predicates(slot)
                .is_some_and(|reference| reference.outer_join_role != OuterJoinRole::Kept)
        })
        .collect();
    Ok(PaddingScope {
        conjuncts,
        null_filled,
    })
}

fn table_relation_oid(population: &ResolvedQuery, table_node: Table<'_>) -> Option<Oid> {
    let bindings = population.bindings();
    bindings
        .source(table_node.id())
        .and_then(|slot| bindings.slot(slot))
        .map(|slot| slot.table().relation_oid)
}

fn table_metadata_find<'a>(
    table_metadata: &'a [Arc<TableMetadata>],
    population: &ResolvedQuery,
    table_node: Table<'_>,
) -> CacheResult<&'a TableMetadata> {
    let relation_oid = table_relation_oid(population, table_node);
    relation_oid
        .and_then(|oid| {
            table_metadata
                .iter()
                .map(|t| &**t)
                .find(|t| t.relation_oid == oid)
        })
        .ok_or_else(|| {
            CacheError::UnknownTable {
                oid: relation_oid,
                name: Some(table_node.name().to_string()),
            }
            .into()
        })
}

/// The staging table checked out for `table` at dispatch (PGC-293), and
/// whether it is a freshly minted slot that must be created.
fn staging_table_find(
    staging_tables: &[(Oid, EcoString, bool)],
    table: &TableMetadata,
) -> CacheResult<(EcoString, bool)> {
    staging_tables
        .iter()
        .find(|(oid, _, _)| *oid == table.relation_oid)
        .map(|(_, name, needs_create)| (name.clone(), *needs_create))
        .ok_or_else(|| {
            CacheError::UnknownTable {
                oid: Some(table.relation_oid),
                name: Some(table.name.to_string()),
            }
            .into()
        })
}

/// Create a freshly minted pool slot on first touch. A reused slot is already
/// an empty table (the writer empties it on check-in — PGC-293; bloat is left
/// to autovacuum), so no DDL runs per population. `IF NOT EXISTS` keeps a
/// deadlock retry from re-creating the slot it made on the first attempt.
async fn staging_table_create(
    db_cache: &Client,
    table: &TableMetadata,
    staging: &str,
) -> CacheResult<()> {
    let create = format!(
        "CREATE UNLOGGED TABLE IF NOT EXISTS pgcache_stage.{staging} (LIKE {}.{})",
        escape::escape_identifier(&table.schema),
        escape::escape_identifier(&table.name)
    );
    db_cache
        .batch_execute(&create)
        .await
        .map_into_report::<CacheError>()
}

/// One branch of the population and the root's cap, when the branch is the
/// root: what every read of the branch's tables shares.
#[derive(Clone, Copy)]
struct BranchRead<'a> {
    population: &'a ResolvedQuery,
    branch: Select<'a>,
    limit: Option<u64>,
}

impl BranchRead<'_> {
    fn cap(self) -> ReadCap {
        match self.limit {
            None => ReadCap::None,
            Some(rows) if branch_single_table(self.branch) => ReadCap::Rows(rows),
            Some(_) => ReadCap::Folded,
        }
    }

    /// The origin SELECT for one table of the branch: the branch's FROM and
    /// WHERE with the table's columns as the select list, less the conjuncts
    /// at `dropped`. DISTINCT folds join fan-out; GROUP BY and HAVING are
    /// dropped because the cache holds raw rows and aggregates at retrieval.
    ///
    /// `limit` is the root's cap, which a plain projection with an ORDER BY
    /// it can render has (`population_max_limit`): the read is sorted as the
    /// query is, so it loads the rows of the query's top N. One table needs
    /// no DISTINCT. A join's table is projected from the join's top N rows
    /// inside a subquery, since the sort may name another table's column, and
    /// DISTINCT folds the fan-out outside it (PGC-570).
    fn select_build(self, table_node: Table<'_>, dropped: &[NodeId]) -> String {
        let Self {
            population,
            branch,
            limit,
        } = self;
        let single_table = branch_single_table(branch);
        let window = limit.and_then(|limit| {
            let order_by = population_order_by(population, branch);
            debug_assert!(order_by.is_some(), "a capped population renders its sort");
            Some((order_by?, limit))
        });
        let mut buf = String::with_capacity(1024);
        let mut cx = population.deparse_context_dropping(dropped);
        let capped_join = window.is_some() && !single_table;
        buf.push_str(match (window.is_some(), capped_join) {
            (true, true) => "SELECT DISTINCT * FROM (SELECT",
            (true, false) => "SELECT",
            (false, _) => "SELECT DISTINCT",
        });
        population.source_columns_into(table_node.id(), &mut buf);
        from_deparse_with(branch.from(), &mut cx, &mut buf);
        where_clause_deparse_with(
            branch.where_clause(),
            FilterClause::Where,
            &mut cx,
            &mut buf,
        );
        if let Some((order_by, limit)) = window {
            buf.push_str(&order_by);
            write!(buf, " LIMIT {limit}").ok();
        }
        if capped_join {
            buf.push_str(") top");
        }
        buf
    }
}

/// The query's ORDER BY over `select`'s FROM, empty when it has none; `None`
/// when an item names no output.
fn population_order_by(population: &ResolvedQuery, select: Select<'_>) -> Option<String> {
    let mut buf = String::new();
    let mut separator = " ORDER BY ";
    for clause in population.tree().root().order_by() {
        buf.push_str(separator);
        if !population.order_by_source_into(select, clause, &mut buf) {
            return None;
        }
        separator = ", ";
    }
    Some(buf)
}

/// Origin WAL position as a `u64` byte offset (the same encoding as the
/// replication stream's LSNs), captured after the population reads. Used as the
/// merge-gate snapshot LSN (PGC-272).
///
/// Uses the insert LSN (`pg_current_wal_insert_lsn`): it is always at or past
/// the commit LSN of every committed, read-visible row, so the gate holds the
/// merge until CDC has applied past everything the reads could have seen —
/// correct even under `synchronous_commit=off`, where a read-visible row's WAL
/// may not yet be flushed (a flush-LSN snapshot can fall *below* such a row's
/// commit and release the merge too early — PGC-290).
///
/// The insert pointer can sit ahead of the flushed/streamed position the apply
/// watermark reaches, so on an idle origin this LSN may not be reached by normal
/// stream progress (PGC-289). Reachability is restored on demand by the writer's
/// `origin_flush_force` (`core.rs`), which advances the origin flush pointer past
/// a stuck snapshot only when a merge has been gated past the grace window.
async fn origin_snapshot_lsn(db_origin: &Client) -> CacheResult<Lsn> {
    let row = db_origin
        .query_one("SELECT pg_current_wal_insert_lsn()", &[])
        .await
        .map_into_report::<CacheError>()?;
    Ok(Lsn::from(row.get::<_, PgLsn>(0)))
}

/// Wrap a population SELECT in the origin COPY that streams it, dropping
/// NULL-padded phantom rows from outer joins: a cached table's PK is never NULL,
/// and staging inherits its NOT NULL constraints. The filter sits outside the
/// SELECT so it applies after the LIMIT, as row skipping did.
fn population_copy_out_sql(select: &str, table: &TableMetadata) -> String {
    debug_assert!(
        !table.primary_key_columns.is_empty(),
        "populated table without a primary key"
    );
    let mut sql = format!("COPY (SELECT * FROM ({select}) population");
    let mut keyword = " WHERE ";
    for pk in &table.primary_key_columns {
        write!(
            sql,
            "{keyword}population.{} IS NOT NULL",
            escape::escape_identifier(pk)
        )
        .ok();
        keyword = " AND ";
    }
    sql.push_str(") TO STDOUT");
    sql
}

/// The cache COPY that loads a table's population rows into its staging table,
/// naming the columns in the population SELECT's order.
fn staging_copy_in_sql(population: &ResolvedQuery, table_node: Table<'_>, staging: &str) -> String {
    let mut sql = format!("COPY pgcache_stage.{staging} (");
    population.source_column_names_into(table_node.id(), &mut sql);
    sql.push_str(") FROM STDIN");
    sql
}

/// Stream one table's rows into its staging table, recording the stream time.
async fn population_stream(
    connections: &PopulationConnections,
    copy_out: &str,
    copy_in: &str,
    table: &TableMetadata,
) -> CacheResult<(usize, u64)> {
    let stream_start = Instant::now();
    let (bytes, rows) = staging_rows_load(connections, copy_out, copy_in).await?;
    let stream_elapsed = stream_start.elapsed();
    crate::metrics::handles()
        .reg
        .population_stream
        .record(stream_elapsed.as_secs_f64());
    trace!(
        "population table {}.{} elapsed={stream_elapsed:?} bytes={bytes} rows={rows}",
        table.schema, table.name
    );
    Ok((bytes, rows))
}

/// Pipe one table's rows from origin into its staging table: origin's COPY text
/// is forwarded to the cache's COPY unread, so no row is parsed, escaped or
/// rendered as SQL here. Both sessions are pinned to the reference settings,
/// so the text one renders is the text the other parses. Returns
/// `(copied_bytes, row_count)`.
async fn staging_rows_load(
    connections: &PopulationConnections,
    copy_out: &str,
    copy_in: &str,
) -> CacheResult<(usize, u64)> {
    let source = connections
        .origin
        .copy_out_simple(copy_out)
        .await
        .map_into_report::<CacheError>()
        .attach_loc("starting the population COPY from origin")?;
    tokio::pin!(source);

    // The origin statement has started, so its snapshot is fixed; rows are not
    // yet in staging. See PGC-250.
    fault_population_delay().await;

    // Extended-protocol COPY: `copy_in_simple` ends with the Sync the extended
    // protocol needs, and the stray ReadyForQuery it draws desyncs the session.
    let sink = connections
        .cache
        .copy_in::<_, Bytes>(copy_in)
        .await
        .map_into_report::<CacheError>()
        .attach_loc("starting the staging COPY on the cache")?;
    tokio::pin!(sink);

    // An error return drops the sink unfinished, which aborts the staging COPY.
    let mut copied_bytes = 0;
    while let Some(chunk) = source.next().await {
        let chunk = chunk.map_into_report::<CacheError>()?;
        copied_bytes += chunk.len();
        sink.feed(chunk).await.map_into_report::<CacheError>()?;
    }
    let rows = sink
        .as_mut()
        .finish()
        .await
        .map_into_report::<CacheError>()?;
    Ok((copied_bytes, rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    // ==================== population select ====================

    /// An int4 table whose leading `pk_count` columns form the primary key.
    fn table_metadata(name: &str, oid: u32, columns: &[&str], pk_count: usize) -> TableMetadata {
        use crate::catalog::{ColumnCollation, ColumnMetadata, ColumnPosition, TypeModifier};
        use crate::oid::TypeOid;
        use postgres_types::Type;
        let store = columns
            .iter()
            .enumerate()
            .map(|(i, column)| ColumnMetadata {
                name: (*column).into(),
                position: ColumnPosition::from_index(i).expect("column position in range"),
                type_oid: TypeOid::from_raw(23),
                data_type: Type::INT4,
                type_name: "int4".into(),
                cache_type_name: "int4".into(),
                type_modifier: TypeModifier::NONE,
                is_primary_key: i < pk_count,
                collation: ColumnCollation::BYTES,
            });
        TableMetadata::for_test(name, oid, store)
    }

    fn population_catalog() -> crate::catalog::Catalog {
        let mut tables = iddqd::BiHashMap::new();
        for table in [
            table_metadata("users", 1, &["id", "name"], 1),
            table_metadata("orders", 2, &["id", "user_id", "total"], 1),
            table_metadata("Odd Table", 3, &["Region", "id", "it's"], 2),
            table_metadata("items", 4, &["id", "order_id"], 1),
        ] {
            tables.insert_overwrite(table.into());
        }
        tables
    }

    /// Every (branch, table) population select of `sql`, in population order.
    fn population_selects(sql: &str, max_limit: Option<u64>) -> Vec<String> {
        let catalog = population_catalog();
        let population = ResolvedQuery::parse_resolve(sql, &catalog, &["public"]).expect("resolve");
        population_reads(&population, max_limit)
            .expect("population reads")
            .into_iter()
            .map(|read| read.select)
            .collect()
    }

    /// Each table of a branch is fetched with the branch's FROM and WHERE,
    /// DISTINCT, without its grouping, ordering or projection. A read another
    /// already issued, as from a CTE's copy per reference, is skipped.
    #[test]
    fn test_population_select_cases() {
        #[rustfmt::skip]
        let cases: [(&str, &str, Option<u64>, &[&str]); 19] = [
            ("single table", "SELECT name FROM users WHERE id = 1 ORDER BY name", Some(5), &[
                "SELECT public.users.id, public.users.name FROM public.users WHERE public.users.id = 1 ORDER BY public.users.name ASC LIMIT 5",
            ]),
            ("aliased join", "SELECT u.name, o.total FROM users u JOIN orders o ON o.user_id = u.id WHERE o.total > 2", None, &[
                "SELECT DISTINCT u.id, u.name FROM public.users u JOIN public.orders o ON o.user_id = u.id WHERE o.total > 2",
                "SELECT DISTINCT o.id, o.user_id, o.total FROM public.users u JOIN public.orders o ON o.user_id = u.id WHERE o.total > 2",
            ]),
            ("null test in ON", "SELECT u.name FROM users u LEFT JOIN orders o ON o.user_id = u.id AND o.total IS NULL WHERE u.id = 1", None, &[
                "SELECT DISTINCT u.id, u.name FROM public.users u LEFT JOIN public.orders o ON o.user_id = u.id AND o.total IS NULL WHERE u.id = 1",
                "SELECT DISTINCT o.id, o.user_id, o.total FROM public.users u LEFT JOIN public.orders o ON o.user_id = u.id AND o.total IS NULL WHERE u.id = 1",
            ]),
            ("grouping dropped", "SELECT user_id, count(*) FROM orders GROUP BY user_id HAVING count(*) > 1", None, &[
                "SELECT DISTINCT public.orders.id, public.orders.user_id, public.orders.total FROM public.orders",
            ]),
            ("set operation", "SELECT id FROM users WHERE id = 1 UNION SELECT user_id FROM orders WHERE total = 2", None, &[
                "SELECT DISTINCT public.users.id, public.users.name FROM public.users WHERE public.users.id = 1",
                "SELECT DISTINCT public.orders.id, public.orders.user_id, public.orders.total FROM public.orders WHERE public.orders.total = 2",
            ]),
            ("subquery branch", "SELECT id FROM users WHERE id IN (SELECT user_id FROM orders WHERE total = 3)", None, &[
                "SELECT DISTINCT public.users.id, public.users.name FROM public.users WHERE public.users.id IN (SELECT public.orders.user_id FROM public.orders WHERE public.orders.total = 3)",
                "SELECT DISTINCT public.orders.id, public.orders.user_id, public.orders.total FROM public.orders WHERE public.orders.total = 3",
            ]),
            ("CTE referenced twice", "WITH c AS (SELECT id, name FROM users WHERE id < 10) SELECT a.name FROM c a JOIN c b ON a.id = b.id", None, &[
                "SELECT DISTINCT public.users.id, public.users.name FROM public.users WHERE public.users.id < 10",
            ]),
            ("CTE in a subquery", "WITH c AS (SELECT id, name FROM users WHERE id < 10) SELECT name FROM c WHERE id IN (SELECT id FROM c WHERE name = 'x')", None, &[
                "SELECT DISTINCT public.users.id, public.users.name FROM public.users WHERE public.users.id < 10",
            ]),
            ("self-join reads both references", "SELECT u.name FROM users u JOIN users v ON v.id = u.id", None, &[
                "SELECT DISTINCT u.id, u.name FROM public.users u JOIN public.users v ON v.id = u.id",
                "SELECT DISTINCT v.id, v.name FROM public.users u JOIN public.users v ON v.id = u.id",
            ]),
            ("capped by alias", "SELECT name AS n FROM users ORDER BY n DESC", Some(3), &[
                "SELECT public.users.id, public.users.name FROM public.users ORDER BY public.users.name DESC LIMIT 3",
            ]),
            ("capped by position", "SELECT total, id FROM orders ORDER BY 1 DESC NULLS LAST, 2", Some(4), &[
                "SELECT public.orders.id, public.orders.user_id, public.orders.total FROM public.orders ORDER BY public.orders.total DESC NULLS LAST, public.orders.id ASC LIMIT 4",
            ]),
            ("capped by star position", "SELECT * FROM orders ORDER BY 3", Some(4), &[
                "SELECT public.orders.id, public.orders.user_id, public.orders.total FROM public.orders ORDER BY public.orders.total ASC LIMIT 4",
            ]),
            ("capped by expression", "SELECT name FROM users ORDER BY id + 0 DESC", Some(2), &[
                "SELECT public.users.id, public.users.name FROM public.users ORDER BY (public.users.id + 0) DESC LIMIT 2",
            ]),
            ("capped without order", "SELECT name FROM users", Some(2), &[
                "SELECT public.users.id, public.users.name FROM public.users LIMIT 2",
            ]),
            ("subquery branch uncapped", "SELECT id FROM users WHERE id IN (SELECT user_id FROM orders WHERE total > 1) ORDER BY id", Some(2), &[
                "SELECT public.users.id, public.users.name FROM public.users WHERE public.users.id IN (SELECT public.orders.user_id FROM public.orders WHERE public.orders.total > 1) ORDER BY public.users.id ASC LIMIT 2",
                "SELECT DISTINCT public.orders.id, public.orders.user_id, public.orders.total FROM public.orders WHERE public.orders.total > 1",
            ]),
            ("derived-table root uncapped", "SELECT id FROM (SELECT id, name FROM users WHERE id > 1) d ORDER BY id", Some(2), &[
                "SELECT DISTINCT public.users.id, public.users.name FROM public.users WHERE public.users.id > 1",
            ]),
            // A capped join projects each table from the join's top N rows
            // (PGC-570): the ORDER BY may name another table's column, so it
            // sorts inside a subquery and DISTINCT applies outside.
            ("capped join", "SELECT u.name, o.total FROM users u JOIN orders o ON o.user_id = u.id WHERE o.total > 2 ORDER BY o.total DESC", Some(3), &[
                "SELECT DISTINCT * FROM (SELECT u.id, u.name FROM public.users u JOIN public.orders o ON o.user_id = u.id WHERE o.total > 2 ORDER BY o.total DESC LIMIT 3) top",
                "SELECT DISTINCT * FROM (SELECT o.id, o.user_id, o.total FROM public.users u JOIN public.orders o ON o.user_id = u.id WHERE o.total > 2 ORDER BY o.total DESC LIMIT 3) top",
            ]),
            ("capped three-table join by position", "SELECT i.id, o.total FROM users u JOIN orders o ON o.user_id = u.id JOIN items i ON i.order_id = o.id ORDER BY 2 DESC, 1", Some(2), &[
                "SELECT DISTINCT * FROM (SELECT u.id, u.name FROM public.users u JOIN public.orders o ON o.user_id = u.id JOIN public.items i ON i.order_id = o.id ORDER BY o.total DESC, i.id ASC LIMIT 2) top",
                "SELECT DISTINCT * FROM (SELECT o.id, o.user_id, o.total FROM public.users u JOIN public.orders o ON o.user_id = u.id JOIN public.items i ON i.order_id = o.id ORDER BY o.total DESC, i.id ASC LIMIT 2) top",
                "SELECT DISTINCT * FROM (SELECT i.id, i.order_id FROM public.users u JOIN public.orders o ON o.user_id = u.id JOIN public.items i ON i.order_id = o.id ORDER BY o.total DESC, i.id ASC LIMIT 2) top",
            ]),
            ("capped join without order", "SELECT u.name FROM users u JOIN orders o ON o.user_id = u.id", Some(2), &[
                "SELECT DISTINCT * FROM (SELECT u.id, u.name FROM public.users u JOIN public.orders o ON o.user_id = u.id LIMIT 2) top",
                "SELECT DISTINCT * FROM (SELECT o.id, o.user_id, o.total FROM public.users u JOIN public.orders o ON o.user_id = u.id LIMIT 2) top",
            ]),
        ];
        for (label, sql, max_limit, expected) in cases {
            assert_eq!(
                population_selects(sql, max_limit),
                expected,
                "{label}: {sql}"
            );
        }
    }

    /// Only the capped read of a branch's one table shows, by returning
    /// fewer rows than the cap, that the cap cut nothing.
    #[test]
    fn test_population_read_caps() {
        let caps = |sql: &str, max_limit: Option<u64>| -> Vec<ReadCap> {
            let catalog = population_catalog();
            let population =
                ResolvedQuery::parse_resolve(sql, &catalog, &["public"]).expect("resolve");
            population_reads(&population, max_limit)
                .expect("population reads")
                .into_iter()
                .map(|read| read.cap)
                .collect()
        };
        let single = "SELECT name FROM users ORDER BY name";
        let join = "SELECT u.name FROM users u JOIN orders o ON o.user_id = u.id";
        let subquery = "SELECT id FROM users WHERE id IN (SELECT user_id FROM orders) ORDER BY id";
        assert_eq!(caps(single, None), [ReadCap::None]);
        assert_eq!(caps(single, Some(5)), [ReadCap::Rows(5)]);
        assert_eq!(caps(join, Some(5)), [ReadCap::Folded, ReadCap::Folded]);
        assert_eq!(caps(subquery, Some(5)), [ReadCap::Rows(5), ReadCap::None]);

        assert!(ReadCap::None.cut_nothing(9));
        assert!(ReadCap::Rows(5).cut_nothing(4));
        assert!(!ReadCap::Rows(5).cut_nothing(5));
        assert!(!ReadCap::Folded.cut_nothing(0));
    }

    /// A NULL-filled reference is read without the conjuncts a padded row
    /// can satisfy, so every partner of every preserved row the rest admit
    /// is loaded; a preserved reference's read keeps them all (PGC-556).
    #[test]
    fn test_population_select_null_filled_reads_widened() {
        const ANTI: &str = "FROM public.users u LEFT JOIN public.orders o ON o.user_id = u.id";
        const NESTED: &str = "FROM public.users u LEFT JOIN (public.orders o LEFT JOIN public.items i \
                              ON i.order_id = o.id)";
        #[rustfmt::skip]
        let cases: [(&str, &str, &[&str]); 9] = [
            ("anti-join", "SELECT u.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.total IS NULL", &[
                &format!("SELECT DISTINCT u.id, u.name {ANTI} WHERE o.total IS NULL"),
                &format!("SELECT DISTINCT o.id, o.user_id, o.total {ANTI}"),
            ]),
            ("preserved-side conjunct kept", "SELECT u.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE u.name = 'a' AND o.total IS NULL", &[
                &format!("SELECT DISTINCT u.id, u.name {ANTI} WHERE u.name = 'a' AND o.total IS NULL"),
                &format!("SELECT DISTINCT o.id, o.user_id, o.total {ANTI} WHERE u.name = 'a'"),
            ]),
            ("OR conjunct keeps its parentheses beside another", "SELECT u.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.total IS NULL AND u.id > 0 AND (u.name = 'a' OR u.name = 'b')", &[
                &format!("SELECT DISTINCT u.id, u.name {ANTI} WHERE o.total IS NULL AND u.id > 0 AND (u.name = 'a' OR u.name = 'b')"),
                &format!("SELECT DISTINCT o.id, o.user_id, o.total {ANTI} WHERE u.id > 0 AND (u.name = 'a' OR u.name = 'b')"),
            ]),
            ("OR conjunct left alone renders whole", "SELECT u.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.total IS NULL AND (u.name = 'a' OR u.name = 'b')", &[
                &format!("SELECT DISTINCT u.id, u.name {ANTI} WHERE o.total IS NULL AND (u.name = 'a' OR u.name = 'b')"),
                &format!("SELECT DISTINCT o.id, o.user_id, o.total {ANTI} WHERE u.name = 'a' OR u.name = 'b'"),
            ]),
            ("NULL-rejecting conjunct reduces the join", "SELECT u.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.total > 1", &[
                &format!("SELECT DISTINCT u.id, u.name {ANTI} WHERE o.total > 1"),
                &format!("SELECT DISTINCT o.id, o.user_id, o.total {ANTI} WHERE o.total > 1"),
            ]),
            ("opaque conjunct over the NULL-filled side", "SELECT u.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.total + 1 = 1", &[
                &format!("SELECT DISTINCT u.id, u.name {ANTI} WHERE (o.total + 1) = 1"),
                &format!("SELECT DISTINCT o.id, o.user_id, o.total {ANTI}"),
            ]),
            ("own ON is the partner test", "SELECT u.id FROM users u LEFT JOIN orders o ON o.user_id = u.id AND o.total IS NULL WHERE u.name = 'a'", &[
                &format!("SELECT DISTINCT u.id, u.name {ANTI} AND o.total IS NULL WHERE u.name = 'a'"),
                &format!("SELECT DISTINCT o.id, o.user_id, o.total {ANTI} AND o.total IS NULL WHERE u.name = 'a'"),
            ]),
            ("nested: every NULL-filled read widens", "SELECT u.id FROM users u LEFT JOIN (orders o LEFT JOIN items i ON i.order_id = o.id) ON o.user_id = u.id WHERE i.id IS NULL", &[
                &format!("SELECT DISTINCT u.id, u.name {NESTED} ON o.user_id = u.id WHERE i.id IS NULL"),
                &format!("SELECT DISTINCT o.id, o.user_id, o.total {NESTED} ON o.user_id = u.id"),
                &format!("SELECT DISTINCT i.id, i.order_id {NESTED} ON o.user_id = u.id"),
            ]),
            ("enclosing ON emptied to TRUE", "SELECT u.id FROM users u LEFT JOIN (orders o LEFT JOIN items i ON i.order_id = o.id) ON i.id IS NULL WHERE u.name = 'a'", &[
                &format!("SELECT DISTINCT u.id, u.name {NESTED} ON i.id IS NULL WHERE u.name = 'a'"),
                &format!("SELECT DISTINCT o.id, o.user_id, o.total {NESTED} ON TRUE WHERE u.name = 'a'"),
                &format!("SELECT DISTINCT i.id, i.order_id {NESTED} ON TRUE WHERE u.name = 'a'"),
            ]),
        ];
        for (label, sql, expected) in cases {
            assert_eq!(population_selects(sql, None), expected, "{label}: {sql}");
        }
    }

    // ==================== COPY statements ====================

    /// The origin COPY wraps the select and drops phantom rows on every PK
    /// column, quoted, after the select's own LIMIT.
    #[test]
    fn test_population_copy_out_sql() {
        let odd = table_metadata("Odd Table", 3, &["Region", "id", "it's"], 2);
        assert_eq!(
            population_copy_out_sql("SELECT DISTINCT o.\"Region\", o.id FROM t o LIMIT 5", &odd),
            "COPY (SELECT * FROM (SELECT DISTINCT o.\"Region\", o.id FROM t o LIMIT 5) population \
             WHERE population.\"Region\" IS NOT NULL AND population.\"id\" IS NOT NULL) TO STDOUT"
        );
    }

    /// The staging COPY names each table's columns in its population select's
    /// order, quoted as the select quotes them.
    #[test]
    fn test_staging_copy_in_sql() {
        let catalog = population_catalog();
        let population = ResolvedQuery::parse_resolve(
            "SELECT u.name FROM users u JOIN \"Odd Table\" o ON o.id = u.id",
            &catalog,
            &["public"],
        )
        .expect("resolve");
        let mut statements = Vec::new();
        for (branch, _) in select_branches_with_source(population.tree().root()) {
            for table_node in branch.direct_tables() {
                statements.push(staging_copy_in_sql(&population, table_node, "stage_1"));
            }
        }
        assert_eq!(
            statements,
            [
                "COPY pgcache_stage.stage_1 (id,name) FROM STDIN",
                "COPY pgcache_stage.stage_1 (\"Region\",id,\"it's\") FROM STDIN",
            ]
        );
    }
}
