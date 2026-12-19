//! Per-connection read-after-write (PGC-124). The gate tests force CDC apply
//! lag via the fault-injection sentinel, and the harness disables the feature by
//! default, so all tests here re-enable it and build only with the feature.
#![cfg(feature = "fault-injection")]

use std::io::Error;

use tokio_postgres::SimpleQueryMessage;

use crate::util::{
    MetricsSnapshot, TestContext, WireClient, assert_cache_hit, assert_cache_miss,
    assert_limit_order_decides, assert_proxy_rows_match_origin, assert_row_at, bind_message_build,
    execute_message_build, metrics_delta, parse_message_build, query_message_build,
    role_change_wait, sync_message_build,
};

mod util;

/// Re-enable per-connection read-after-write, which the shared test harness
/// turns off by default through its fault hook (most tests write and read on one
/// connection and would then forward instead of cache-hit). These tests exercise
/// the feature itself.
const RAW_ON: (&str, &str) = ("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "0");

fn row_count(msgs: &[SimpleQueryMessage]) -> usize {
    msgs.iter()
        .filter(|m| matches!(m, SimpleQueryMessage::Row(_)))
        .count()
}

/// Register a simple-protocol read into the cache and confirm it reaches a
/// steady cache hit (miss → settle → hit), the baseline the shape tests write
/// against.
async fn register(ctx: &mut TestContext, sql: &str) -> Result<(), Error> {
    let m = ctx.metrics().await?;
    let _ = ctx.simple_query(sql).await?;
    let m = assert_cache_miss(ctx, m).await?;
    ctx.cache_settle().await?;
    let _ = ctx.simple_query(sql).await?;
    let _ = assert_cache_hit(ctx, m).await?;
    Ok(())
}

/// Environment for the shape tests: read-after-write on, 1.5s CDC apply lag so a
/// pending write stays visible across the forward/drain window.
const RAW_LAG: [(&str, &str); 2] = [RAW_ON, ("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "1500")];

/// PGC-366: writes a connection forwards are recorded into its per-connection
/// log (observed via the `pgcache.raw.writes_recorded` counter), while pure
/// reads record nothing.
#[tokio::test]
async fn test_writes_recorded_into_raw_log() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;

    ctx.query(
        "CREATE TABLE raw_items (id int primary key, data text)",
        &[],
    )
    .await?;

    // Baseline after setup/DDL so we measure only the statements below.
    let before = ctx.metrics().await?;

    ctx.simple_query("INSERT INTO raw_items VALUES (1, 'a')")
        .await?;
    ctx.simple_query("UPDATE raw_items SET data = 'b' WHERE id = 1")
        .await?;
    ctx.simple_query("DELETE FROM raw_items WHERE id = 1")
        .await?;

    let after_writes = metrics_delta(&before, &ctx.metrics().await?);
    assert!(
        after_writes.raw_writes_recorded >= 3,
        "expected the INSERT/UPDATE/DELETE to be recorded, got {}",
        after_writes.raw_writes_recorded
    );

    // A pure read records nothing.
    let mid = ctx.metrics().await?;
    ctx.simple_query("SELECT * FROM raw_items WHERE id = 1")
        .await?;
    let after_read = metrics_delta(&mid, &ctx.metrics().await?);
    assert_eq!(
        after_read.raw_writes_recorded, 0,
        "a read must not record a write"
    );

    Ok(())
}

/// PGC-367: after a connection forwards a write, a subsequent quiescent
/// ReadyForQuery injects a commit-LSN probe (observed via `pgcache.raw.probes`),
/// and normal query results are unaffected by the swallowed probe round-trip.
#[tokio::test]
async fn test_commit_lsn_probe_fires_and_preserves_results() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;

    let before = ctx.metrics().await?;

    ctx.query("CREATE TABLE raw_probe (id int primary key, v int)", &[])
        .await?;
    ctx.simple_query("INSERT INTO raw_probe VALUES (1, 10)")
        .await?;

    // Results are correct despite the injected probe being swallowed on the
    // origin socket.
    let res = ctx
        .simple_query("SELECT v FROM raw_probe WHERE id = 1")
        .await?;
    assert_row_at(&res, 1, &[("v", "10")])?;

    // Give the injected probe(s) time to round-trip on the origin socket.
    ctx.cdc_apply_settle().await?;

    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert!(
        delta.raw_probes >= 1,
        "expected at least one commit-LSN probe, got {}",
        delta.raw_probes
    );

    Ok(())
}

/// A statement pipelined behind a write is in flight at the write's
/// ReadyForQuery, so the commit-LSN probe waits for it. The pipelined
/// statement gets its own response, the probe goes out once it is answered,
/// and the write is bounded and cleared so a later read on the connection
/// serves from cache.
#[tokio::test]
async fn test_commit_lsn_probe_with_pipelined_statement_behind_write() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    ctx.query("CREATE TABLE raw_pipe (id int primary key, v int)", &[])
        .await?;
    ctx.simple_query("INSERT INTO raw_pipe VALUES (1, 10)")
        .await?;
    ctx.cache_settle().await?;
    register(&mut ctx, "SELECT v FROM raw_pipe WHERE id = 1").await?;

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let before = ctx.metrics().await?;
    client
        .query_send("UPDATE raw_pipe SET v = 11 WHERE id = 1")
        .await?;
    client.query_send("SELECT 42 AS answer").await?;
    let update = client.response_read().await?;
    assert_eq!(update.command_tags(), ["UPDATE 1"]);
    let select = client.response_read().await?;
    assert_eq!(select.command_tags(), ["SELECT 1"]);
    assert_eq!(select.first_value().as_deref(), Some("42"));

    ctx.cache_settle().await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert!(
        delta.raw_probes >= 1,
        "expected a commit-LSN probe behind the pipelined statement, got {}",
        delta.raw_probes
    );

    // The write was bounded and has cleared: the read serves from cache with
    // the committed value.
    let before = ctx.metrics().await?;
    let read = client.query("SELECT v FROM raw_pipe WHERE id = 1").await?;
    assert_eq!(read.first_value().as_deref(), Some("11"));
    let delta = metrics_delta(&before, &ctx.metrics_after_outcomes(&before, 1).await?);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "cleared write must not forward the read"
    );
    Ok(())
}

/// PGC-368: under CDC apply lag, a connection's own INSERT must be visible to
/// its immediately-following cacheable read — the gate forwards the read to
/// origin rather than serving the pre-insert cached result.
#[tokio::test]
async fn test_gate_forwards_read_after_write_under_cdc_lag() -> Result<(), Error> {
    let mut ctx =
        TestContext::setup_fault(&[RAW_ON, ("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "1500")]).await?;
    ctx.query("CREATE TABLE g (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO g VALUES (1, 10), (2, 20)", &[])
        .await?;
    // Let the setup writes drain so they don't gate the prime below.
    ctx.cdc_apply_settle().await?;

    // Prime the baseline query and confirm it becomes a cache hit.
    let m = ctx.metrics().await?;
    let _ = ctx.simple_query("SELECT id, v FROM g").await?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;
    let res = ctx.simple_query("SELECT id, v FROM g").await?;
    assert_eq!(row_count(&res), 2);
    let _ = assert_cache_hit(&mut ctx, m).await?;

    // Write on this connection, then read immediately. Under 1.5s CDC lag the
    // cache still holds 2 rows, so only the gate (forwarding to origin) can
    // return all 3 — a stale cache hit would return 2.
    ctx.simple_query("INSERT INTO g VALUES (3, 30)").await?;
    let res = ctx.simple_query("SELECT id, v FROM g").await?;
    assert_eq!(
        row_count(&res),
        3,
        "read-after-write must see the connection's own insert"
    );

    // Once CDC catches up, the pending write clears and the query cache-hits
    // again (now with the applied row).
    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query("SELECT id, v FROM g").await?;
    assert_eq!(row_count(&res), 3);
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-368: the gate is table-scoped — a pending write to one table does not
/// force reads of an unrelated table to forward; those still serve from cache.
#[tokio::test]
async fn test_gate_does_not_over_forward_unrelated_tables() -> Result<(), Error> {
    let mut ctx =
        TestContext::setup_fault(&[RAW_ON, ("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "1500")]).await?;
    ctx.query("CREATE TABLE a (id int primary key)", &[])
        .await?;
    ctx.query("CREATE TABLE b (id int primary key)", &[])
        .await?;
    ctx.query("INSERT INTO a VALUES (1)", &[]).await?;
    ctx.query("INSERT INTO b VALUES (1)", &[]).await?;
    ctx.cdc_apply_settle().await?;

    // Prime a read of table `b`.
    let m = ctx.metrics().await?;
    let _ = ctx.simple_query("SELECT id FROM b").await?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;
    let _ = ctx.simple_query("SELECT id FROM b").await?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Write to `a` (not `b`), then read `b` immediately — `b` has no pending
    // write, so it still serves from cache during the lag window.
    ctx.simple_query("INSERT INTO a VALUES (2)").await?;
    let _ = ctx.simple_query("SELECT id FROM b").await?;
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-369: row-level INSERT precision. A cacheable read provably disjoint from
/// a pending INSERT still serves from cache, while a read the insert could match
/// forwards and sees the new row — both on the same connection, under CDC lag.
#[tokio::test]
async fn test_gate_row_level_insert_precision() -> Result<(), Error> {
    let mut ctx =
        TestContext::setup_fault(&[RAW_ON, ("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "1500")]).await?;
    ctx.query("CREATE TABLE t (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO t VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    // Register two point reads: id = 1 (present) and id = 3 (absent for now).
    for sql in [
        "SELECT v FROM t WHERE id = 1",
        "SELECT v FROM t WHERE id = 3",
    ] {
        let m0 = ctx.metrics().await?;
        let _ = ctx.simple_query(sql).await?;
        let _ = assert_cache_miss(&mut ctx, m0).await?;
        ctx.cache_settle().await?;
    }

    // A write this connection just made, disjoint from `id = 1`. The explicit
    // column list keeps it row-enumerable (an omitted list degrades to
    // table-level for want of catalog column order).
    ctx.simple_query("INSERT INTO t (id, v) VALUES (3, 30)")
        .await?;

    // `id = 1` is provably disjoint from the inserted id = 3 → still a cache hit,
    // and the row-precision counter records the proof.
    let m = ctx.metrics().await?;
    let res = ctx.simple_query("SELECT v FROM t WHERE id = 1").await?;
    assert_row_at(&res, 1, &[("v", "10")])?;
    let after = ctx.metrics_after_outcomes(&m, 1).await?;
    let delta = metrics_delta(&m, &after);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "disjoint read must serve from cache"
    );
    assert!(
        delta.raw_serve_disjoint_insert >= 1,
        "row-level disjointness proof expected"
    );

    // `id = 3` is matched by the pending insert → forwarded, and sees v = 30
    // (a stale cache hit would return no rows).
    let res = ctx.simple_query("SELECT v FROM t WHERE id = 3").await?;
    assert_row_at(&res, 1, &[("v", "30")])?;

    Ok(())
}

/// PGC-124: the row-level disjointness proof compares by numeric value, not
/// `LiteralValue` spelling. A read `WHERE k = 10` (integer literal) against a
/// pending `INSERT ... (10.0)` (float literal) is numerically a match and must
/// forward — before the numeric-aware fix the two spellings compared unequal,
/// so the insert was wrongly proven disjoint and the read served a stale cache
/// result that omitted the new row.
#[tokio::test]
async fn test_gate_int_float_numeric_precision() -> Result<(), Error> {
    let mut ctx =
        TestContext::setup_fault(&[RAW_ON, ("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "1500")]).await?;
    ctx.query("CREATE TABLE nf (id int primary key, k int)", &[])
        .await?;
    ctx.query("INSERT INTO nf VALUES (1, 10)", &[]).await?;
    ctx.cdc_apply_settle().await?;

    // Register both reads up front (a read can only serve disjoint from a
    // pending insert once it has a resolved cache entry): `k = 10` returns the
    // seed row, `k = 99` returns none.
    for sql in [
        "SELECT id FROM nf WHERE k = 10",
        "SELECT id FROM nf WHERE k = 99",
    ] {
        let m0 = ctx.metrics().await?;
        let _ = ctx.simple_query(sql).await?;
        let _ = assert_cache_miss(&mut ctx, m0).await?;
        ctx.cache_settle().await?;
    }

    // Insert a second `k = 10` row spelled as a float (`10.0` → k = 10). Under
    // CDC lag the cache still holds only the seed row.
    ctx.simple_query("INSERT INTO nf (id, k) VALUES (2, 10.0)")
        .await?;

    // `k = 10` numerically matches the pending `10.0` → forward → sees both rows
    // (a stale cache hit would return only the seed row).
    let res = ctx.simple_query("SELECT id FROM nf WHERE k = 10").await?;
    assert_eq!(
        row_count(&res),
        2,
        "int/float numeric match must forward, not serve stale"
    );

    // `k = 99` is provably disjoint from the float insert → still a cache hit,
    // recorded by the row-precision counter.
    let m = ctx.metrics().await?;
    let res = ctx.simple_query("SELECT id FROM nf WHERE k = 99").await?;
    assert_eq!(row_count(&res), 0);
    let after = ctx.metrics_after_outcomes(&m, 1).await?;
    let delta = metrics_delta(&m, &after);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "disjoint read must serve from cache"
    );
    assert!(
        delta.raw_serve_disjoint_insert >= 1,
        "row-level disjointness proof expected"
    );

    Ok(())
}

/// PGC-370: an extended-protocol *parameterized* INSERT (`VALUES ($1, $2)`) gets
/// the same row-level precision as a literal one — its bind values are
/// substituted at record time, so a disjoint read still serves from cache while
/// a matching read forwards and sees the new row.
#[tokio::test]
async fn test_gate_parameterized_insert_precision() -> Result<(), Error> {
    let mut ctx =
        TestContext::setup_fault(&[RAW_ON, ("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "1500")]).await?;
    ctx.query("CREATE TABLE t (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO t VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    // Register two literal point reads up front (isolates the write-side
    // substitution): id = 1 (present) and id = 3 (absent for now).
    for sql in [
        "SELECT v FROM t WHERE id = 1",
        "SELECT v FROM t WHERE id = 3",
    ] {
        let m0 = ctx.metrics().await?;
        let _ = ctx.simple_query(sql).await?;
        let _ = assert_cache_miss(&mut ctx, m0).await?;
        ctx.cache_settle().await?;
    }

    // Parameterized INSERT over the extended protocol (tokio_postgres binds the
    // int4 params in binary): disjoint from id = 1.
    ctx.query("INSERT INTO t (id, v) VALUES ($1, $2)", &[&3i32, &30i32])
        .await?;

    // id = 1 is provably disjoint from the substituted inserted id = 3 → cache
    // hit, and the row-precision counter records the proof (which only fires if
    // the `$1`/`$2` cells were substituted to concrete values).
    let m = ctx.metrics().await?;
    let res = ctx.simple_query("SELECT v FROM t WHERE id = 1").await?;
    assert_row_at(&res, 1, &[("v", "10")])?;
    let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "disjoint read must serve from cache"
    );
    assert!(
        delta.raw_serve_disjoint_insert >= 1,
        "parameterized insert must be substituted for the row-level proof"
    );

    // id = 3 is matched by the pending parameterized insert → forward, sees v = 30.
    let res = ctx.simple_query("SELECT v FROM t WHERE id = 3").await?;
    assert_row_at(&res, 1, &[("v", "30")])?;

    Ok(())
}

// ============================================================================
// #5 — the gate is correct and behavior-neutral across common query shapes.
// Each test: register a shaped read, write to a table it references, confirm the
// read forwards fresh data during the lag window, then — once CDC drains — the
// read cache-hits again.
// ============================================================================

/// A JOIN read: a write to a joined table grows the result, so the read must
/// forward during lag; after CDC applies (and re-populates the grown join) it
/// serves from cache again.
#[tokio::test]
async fn test_gate_join_shape() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE ja (id int primary key, bid int)", &[])
        .await?;
    ctx.query("CREATE TABLE jb (id int primary key, label text)", &[])
        .await?;
    ctx.query("INSERT INTO ja VALUES (1, 10)", &[]).await?;
    ctx.query("INSERT INTO jb VALUES (10, 'x')", &[]).await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT ja.id FROM ja JOIN jb ON ja.bid = jb.id";
    register(&mut ctx, q).await?;

    // A new ja row joining jb(10) grows the result to two rows.
    ctx.simple_query("INSERT INTO ja VALUES (2, 10)").await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(
        row_count(&res),
        2,
        "join read must forward the grown result"
    );

    // The growing insert invalidates the cached join; once CDC drains, the next
    // request re-populates it, and the one after that cache-hits.
    ctx.cdc_apply_settle().await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(row_count(&res), 2);
    ctx.cache_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(row_count(&res), 2);
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// An IN-subquery read: a write to the subquery's table changes membership, so
/// the read (which references that table inside the subquery) forwards during
/// lag, then serves from cache once CDC drains.
#[tokio::test]
async fn test_gate_subquery_shape() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE su (id int primary key, k int)", &[])
        .await?;
    ctx.query("CREATE TABLE sv (id int primary key)", &[])
        .await?;
    ctx.query("INSERT INTO su VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.query("INSERT INTO sv VALUES (10)", &[]).await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT id FROM su WHERE k IN (SELECT id FROM sv) ORDER BY id";
    register(&mut ctx, q).await?;

    // Admitting sv=20 makes su(2) qualify → the result grows to two rows.
    ctx.simple_query("INSERT INTO sv VALUES (20)").await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(
        row_count(&res),
        2,
        "subquery read must forward the grown membership"
    );

    // The growing membership invalidates the cached query; re-populate after the
    // drain, then confirm the following read cache-hits.
    ctx.cdc_apply_settle().await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(row_count(&res), 2);
    ctx.cache_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(row_count(&res), 2);
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// A LIMIT read: an in-place UPDATE to a row inside the limited window changes
/// the served value, so the read forwards during lag; single-table CDC applies
/// in place, so it cache-hits (with the new value) once drained.
#[tokio::test]
async fn test_gate_limit_shape() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE lt (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO lt VALUES (3, 30), (2, 20), (1, 10)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT id, v FROM lt ORDER BY id LIMIT 2";
    assert_limit_order_decides(&ctx, q).await?;
    register(&mut ctx, q).await?;
    assert_proxy_rows_match_origin(&mut ctx, q).await?;

    ctx.simple_query("UPDATE lt SET v = 99 WHERE id = 1")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("v", "99")])?;

    ctx.cdc_apply_settle().await?;
    ctx.cache_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("v", "99")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// A read with a typecast comparison (`col::text = …`): the cast column is
/// dropped from the read's ranges, so a pending write forwards conservatively;
/// behavior is neutral once CDC drains.
#[tokio::test]
async fn test_gate_typecast_shape() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE tc (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO tc VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT id, v FROM tc WHERE id::text = '1'";
    register(&mut ctx, q).await?;

    ctx.simple_query("UPDATE tc SET v = 77 WHERE id = 1")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("v", "77")])?;

    ctx.cdc_apply_settle().await?;
    ctx.cache_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("v", "77")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// An extended-protocol parameterized read (`WHERE id = $1`) gets the same
/// row-level precision as a literal one: its bind value is substituted before
/// the gate derives the read's ranges, so a read disjoint from a pending
/// (literal) UPDATE serves from cache instead of forwarding.
#[tokio::test]
async fn test_gate_prepared_read_disjoint_precision() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE pr (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO pr VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    // Register the prepared read for id = 2 (miss, then populate).
    let read = "SELECT v FROM pr WHERE id = $1";
    let m0 = ctx.metrics().await?;
    let _ = ctx.query(read, &[&2i32]).await?;
    let _ = assert_cache_miss(&mut ctx, m0).await?;
    ctx.cache_settle().await?;

    // Literal UPDATE of id = 1 on the same connection (concrete write predicate).
    ctx.simple_query("UPDATE pr SET v = 88 WHERE id = 1")
        .await?;

    // The prepared read of id = 2 is disjoint from the pending update → cache
    // hit, recorded by the update row-precision counter (which fires only if the
    // read's `$1` was substituted to a concrete value before the gate).
    let m = ctx.metrics().await?;
    let rows = ctx.query(read, &[&2i32]).await?;
    assert_eq!(rows[0].get::<_, i32>(0), 20);
    let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "disjoint prepared read must serve from cache"
    );
    assert!(
        delta.raw_serve_disjoint_update >= 1,
        "prepared read must be substituted for the row-level proof"
    );

    Ok(())
}

/// An extended-protocol parameterized read (`WHERE id = $1`) matching a pending
/// write on the same connection: the read overlaps the write, so it forwards
/// during lag and cache-hits again with the new value once CDC drains.
#[tokio::test]
async fn test_gate_prepared_read_shape() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE pt (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO pt VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let read = "SELECT v FROM pt WHERE id = $1";
    // Register the prepared read and confirm a baseline hit.
    let m = ctx.metrics().await?;
    let _ = ctx.query(read, &[&1i32]).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;
    let _ = ctx.query(read, &[&1i32]).await?;
    let _ = assert_cache_hit(&mut ctx, m).await?;

    // Write on the same connection, then read (prepared) during lag → forward,
    // sees the new value.
    ctx.simple_query("UPDATE pt SET v = 88 WHERE id = 1")
        .await?;
    let rows = ctx.query(read, &[&1i32]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>(0), 88, "prepared read must forward");

    // Drain: single-table UPDATE applies in place, so the prepared read hits.
    ctx.cdc_apply_settle().await?;
    ctx.cache_settle().await?;
    let m = ctx.metrics().await?;
    let rows = ctx.query(read, &[&1i32]).await?;
    assert_eq!(rows[0].get::<_, i32>(0), 88);
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-386: an extended-protocol *parameterized* UPDATE (`... WHERE id = $1`)
/// records a concrete predicate — its bind value is substituted at record time,
/// so a disjoint parameterized read still serves from cache. Exercises both the
/// write-side substitution and the read-side gate substitution together.
#[tokio::test]
async fn test_gate_parameterized_update_precision() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE pu (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO pu VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    // Register the prepared read for id = 2 (miss, then populate).
    let read = "SELECT v FROM pu WHERE id = $1";
    let m0 = ctx.metrics().await?;
    let _ = ctx.query(read, &[&2i32]).await?;
    let _ = assert_cache_miss(&mut ctx, m0).await?;
    ctx.cache_settle().await?;

    // Parameterized UPDATE of id = 1 over the extended protocol.
    ctx.query("UPDATE pu SET v = 88 WHERE id = $1", &[&1i32])
        .await?;

    // The read of id = 2 is disjoint from the substituted update predicate (id =
    // 1) → cache hit, recorded by the update row-precision counter (which fires
    // only if both the write predicate and the read's `$1` were substituted).
    let m = ctx.metrics().await?;
    let rows = ctx.query(read, &[&2i32]).await?;
    assert_eq!(rows[0].get::<_, i32>(0), 20);
    let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "disjoint read must serve from cache"
    );
    assert!(
        delta.raw_serve_disjoint_update >= 1,
        "parameterized update predicate must be substituted for the row-level proof"
    );

    // A read of id = 1 overlaps the substituted predicate → forward, sees v = 88.
    let rows = ctx.query(read, &[&1i32]).await?;
    assert_eq!(rows[0].get::<_, i32>(0), 88);

    Ok(())
}

/// PGC-381: row-level DELETE precision. A read provably disjoint from a pending
/// DELETE's predicate still serves from cache, while a read the delete removes
/// forwards and sees the deletion — both on the same connection, under CDC lag.
#[tokio::test]
async fn test_gate_delete_row_level_precision() -> Result<(), Error> {
    let mut ctx =
        TestContext::setup_fault(&[RAW_ON, ("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "1500")]).await?;
    ctx.query("CREATE TABLE d (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO d VALUES (1, 10), (2, 20), (3, 30)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    for sql in [
        "SELECT v FROM d WHERE id = 1",
        "SELECT v FROM d WHERE id = 3",
    ] {
        let m0 = ctx.metrics().await?;
        let _ = ctx.simple_query(sql).await?;
        let _ = assert_cache_miss(&mut ctx, m0).await?;
        ctx.cache_settle().await?;
    }

    // Delete id = 1 on this connection; id = 3 is disjoint from the delete.
    ctx.simple_query("DELETE FROM d WHERE id = 1").await?;

    // id = 3 is provably disjoint from the pending delete → still a cache hit,
    // recorded by the row-precision counter.
    let m = ctx.metrics().await?;
    let res = ctx.simple_query("SELECT v FROM d WHERE id = 3").await?;
    assert_row_at(&res, 1, &[("v", "30")])?;
    let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "disjoint read must serve from cache"
    );
    assert!(
        delta.raw_serve_disjoint_delete >= 1,
        "row-level disjointness proof expected"
    );

    // id = 1 is removed by the pending delete → forwarded, sees zero rows (a
    // stale cache hit would still return v = 10).
    let res = ctx.simple_query("SELECT v FROM d WHERE id = 1").await?;
    assert_eq!(
        row_count(&res),
        0,
        "deleted row must not be served from cache"
    );

    // Once CDC applies the single-table delete in place, the read cache-hits
    // again (now empty).
    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query("SELECT v FROM d WHERE id = 1").await?;
    assert_eq!(row_count(&res), 0);
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-382: row-level UPDATE precision. A read disjoint from both the update's
/// WHERE and its post-update image still serves; a read a row grows *into* (via
/// the SET image) forwards and sees the change — both under CDC lag.
#[tokio::test]
async fn test_gate_update_row_level_precision() -> Result<(), Error> {
    let mut ctx =
        TestContext::setup_fault(&[RAW_ON, ("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "1500")]).await?;
    ctx.query("CREATE TABLE u (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO u VALUES (1, 10), (2, 20), (3, 30)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    // id = 1 (present) and v = 99 (absent for now — the grow target).
    for sql in [
        "SELECT v FROM u WHERE id = 1",
        "SELECT id FROM u WHERE v = 99",
    ] {
        let m0 = ctx.metrics().await?;
        let _ = ctx.simple_query(sql).await?;
        let _ = assert_cache_miss(&mut ctx, m0).await?;
        ctx.cache_settle().await?;
    }

    // Update id = 2's v to 99 on this connection.
    ctx.simple_query("UPDATE u SET v = 99 WHERE id = 2").await?;

    // id = 1 is disjoint from the update (WHERE id = 2, image {id=2, v=99}) →
    // cache hit, recorded by the row-precision counter.
    let m = ctx.metrics().await?;
    let res = ctx.simple_query("SELECT v FROM u WHERE id = 1").await?;
    assert_row_at(&res, 1, &[("v", "10")])?;
    let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "disjoint read must serve from cache"
    );
    assert!(
        delta.raw_serve_disjoint_update >= 1,
        "row-level disjointness proof expected"
    );

    // `v = 99` grows to include the updated id = 2 → forwarded, sees the row
    // (a stale cache hit would return no rows).
    let res = ctx.simple_query("SELECT id FROM u WHERE v = 99").await?;
    assert_row_at(&res, 1, &[("id", "2")])?;

    // After CDC applies the single-table update in place, the read cache-hits.
    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query("SELECT id FROM u WHERE v = 99").await?;
    assert_eq!(row_count(&res), 1);
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-384: DELETE across a JOIN shape. A delete to a joined table shrinks the
/// result; the read forwards during lag and cache-hits once the (in-place)
/// shrink is applied.
#[tokio::test]
async fn test_gate_delete_join_shape() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE dja (id int primary key, bid int)", &[])
        .await?;
    ctx.query("CREATE TABLE djb (id int primary key, label text)", &[])
        .await?;
    ctx.query("INSERT INTO dja VALUES (1, 10), (2, 10)", &[])
        .await?;
    ctx.query("INSERT INTO djb VALUES (10, 'x')", &[]).await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT dja.id FROM dja JOIN djb ON dja.bid = djb.id ORDER BY dja.id";
    register(&mut ctx, q).await?;

    // Deleting dja(1) shrinks the join to a single row.
    ctx.simple_query("DELETE FROM dja WHERE id = 1").await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(
        row_count(&res),
        1,
        "join read must forward the shrunk result"
    );

    // A delete only shrinks, so CDC applies it in place — the read cache-hits.
    ctx.cdc_apply_settle().await?;
    ctx.cache_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(row_count(&res), 1);
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-384: UPDATE across an IN-subquery shape. Updating a row out of the
/// subquery's match set shrinks membership; the read forwards during lag and
/// cache-hits once applied: the subquery's own read loads its rows, so the
/// compared column links nothing and the UPDATE applies in place (PGC-520).
#[tokio::test]
async fn test_gate_update_subquery_shape() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE usu (id int primary key, k int)", &[])
        .await?;
    ctx.query("CREATE TABLE usv (id int primary key)", &[])
        .await?;
    ctx.query("INSERT INTO usu VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.query("INSERT INTO usv VALUES (10)", &[]).await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT id FROM usu WHERE k IN (SELECT id FROM usv) ORDER BY id";
    register(&mut ctx, q).await?;

    // Move usu(1) out of the k = 10 match set → the result shrinks to empty.
    ctx.simple_query("UPDATE usu SET k = 99 WHERE id = 1")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(
        row_count(&res),
        0,
        "subquery read must forward the shrunk result"
    );

    ctx.cdc_apply_settle().await?;
    ctx.cache_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(row_count(&res), 0);
    let _ = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-445: a multi-execute batch that rebinds the unnamed portal must record
/// each execute's own bind values — resolving portals at Sync time would alias
/// every entry to the last Bind, and a read matching an earlier execute's row
/// would be wrongly proven disjoint and served from a cache that predates the
/// batch's own committed writes.
#[tokio::test]
async fn test_gate_batch_portal_rebind_logs_each_execute() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE raw_batch (id int primary key, v int)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    // Register the read so a stale serve is possible at all.
    let q = "SELECT id, v FROM raw_batch WHERE id = 1";
    register(&mut ctx, q).await?;

    // One pgproto connection: INSERT $1 bound to 1 then rebound to 2 in a
    // single Sync batch, then the read of id = 1 while the writes are
    // unsettled (1.5s injected apply lag). The read must see the row.
    let m = ctx.metrics().await?;
    let output =
        crate::util::pgproto_run(ctx.cache_port, "tests/data/pgproto/raw_batch_rebind.data");
    let rows = output.matches("<= BE DataRow").count();
    assert_eq!(
        rows, 1,
        "read of the first execute's row must forward, not serve stale:\n{output}"
    );
    // Both executes must be logged, and the gated read must have forwarded —
    // a stale serve would have counted a cache hit instead.
    let after = metrics_delta(&m, &ctx.metrics().await?);
    assert_eq!(
        after.raw_writes_recorded, 2,
        "each execute must record its own write"
    );
    assert_eq!(
        after.queries_cache_hit, 0,
        "the gated read must forward, not serve from cache"
    );
    Ok(())
}

/// PGC-446: a pending text write must never be proven disjoint from a read by
/// byte *ordering* — byte order disagrees with collation order ('a' > 'B' in
/// bytes, 'a' < 'B' under en_US). A pending `DELETE ... WHERE name < 'B'`
/// must gate an equality read of 'a': byte order would "prove" 'a' outside
/// the deleted range and serve the cached (pre-delete) row.
#[tokio::test]
async fn test_gate_string_ordering_never_proves_disjoint() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE raw_text (id int primary key, name text)", &[])
        .await?;
    ctx.query("INSERT INTO raw_text VALUES (1, 'a')", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT id, name FROM raw_text WHERE name = 'a'";
    register(&mut ctx, q).await?;

    // Pending range delete on the same connection removes 'a' at origin.
    let m = ctx.metrics().await?;
    ctx.simple_query("DELETE FROM raw_text WHERE name < 'B'")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(
        row_count(&res),
        0,
        "the read must forward and observe its own pending delete"
    );
    let after = metrics_delta(&m, &ctx.metrics().await?);
    assert_eq!(
        after.queries_cache_hit, 0,
        "text ordering must not prove disjointness"
    );
    Ok(())
}

/// PGC-448: an Execute of a statement pg_query cannot parse must record
/// conservatively at connection scope (parser version skew could make it a
/// genuine write at origin), mirroring the simple path's failure direction.
#[tokio::test]
async fn test_gate_parse_error_execute_records_connection_scope() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    let m = ctx.metrics().await?;
    let _ = crate::util::pgproto_run(
        ctx.cache_port,
        "tests/data/pgproto/parse_error_execute.data",
    );
    let after = metrics_delta(&m, &ctx.metrics().await?);
    assert!(
        after.raw_writes_recorded >= 1,
        "parse-error execute must be recorded, delta: {}",
        after.raw_writes_recorded
    );
    Ok(())
}

/// PGC-449: a SELECT whose AST conversion fails has no tree to scan for
/// volatile (writing) functions, so it must record conservatively at
/// connection scope — the same failure direction as a parse failure.
#[tokio::test]
async fn test_gate_conversion_failed_select_records_connection_scope() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE raw_conv (id int primary key)", &[])
        .await?;
    ctx.query("INSERT INTO raw_conv VALUES (1)", &[]).await?;
    ctx.cdc_apply_settle().await?;
    let q = "SELECT id FROM raw_conv WHERE id = 1";
    register(&mut ctx, q).await?;

    // WITH RECURSIVE fails conversion; it could hide a volatile writing
    // function, so it must poison the connection scope.
    let m = ctx.metrics().await?;
    let _ = ctx
        .simple_query("WITH RECURSIVE r AS (SELECT 1) SELECT * FROM r")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(row_count(&res), 1);
    let after = metrics_delta(&m, &ctx.metrics().await?);
    assert!(
        after.raw_writes_recorded >= 1,
        "conversion-failed select must be recorded"
    );
    assert_eq!(
        after.queries_cache_hit, 0,
        "reads after an unconvertible select must forward until settle"
    );
    Ok(())
}

/// An UPDATE that sets only columns a join read never references cannot
/// change that read's result, so the read serves from cache during lag
/// instead of forwarding; one that sets a referenced column still forwards.
#[tokio::test]
async fn test_gate_update_of_unreferenced_column_serves_join_read() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query(
        "CREATE TABLE ua (id int primary key, bid int, note text)",
        &[],
    )
    .await?;
    ctx.query("CREATE TABLE ub (id int primary key, label text)", &[])
        .await?;
    ctx.query("INSERT INTO ua VALUES (1, 10, 'n')", &[]).await?;
    ctx.query("INSERT INTO ub VALUES (10, 'x')", &[]).await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT ua.id, ub.label FROM ua JOIN ub ON ua.bid = ub.id WHERE ua.id = 1";
    register(&mut ctx, q).await?;

    // `note` is not referenced by the read: served from cache under lag.
    ctx.simple_query("UPDATE ua SET note = 'changed' WHERE id = 1")
        .await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("label", "x")])?;
    let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "update of an unreferenced column must not forward the read"
    );
    assert!(
        delta.raw_serve_disjoint_update >= 1,
        "served under the update-precision path"
    );

    // `label` is referenced: forwarded, and sees the new value (a stale hit
    // would still return 'x').
    ctx.simple_query("UPDATE ub SET label = 'y' WHERE id = 10")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("label", "y")])?;

    Ok(())
}

// ==================== partition and view aliases (PGC-447) ====================

/// PGC-447: a write to a partition child is matched to a cached read of the
/// partitioned root. The root, not the child, is the relation the read
/// names. The insert keeps its
/// row-level precision through the alias: a read disjoint from the inserted
/// row still serves.
#[tokio::test]
async fn test_gate_matches_partition_child_write_to_cached_root() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query(
        "CREATE TABLE pr (id int primary key, v int) PARTITION BY RANGE (id)",
        &[],
    )
    .await?;
    ctx.query(
        "CREATE TABLE pr_lo PARTITION OF pr FOR VALUES FROM (0) TO (100)",
        &[],
    )
    .await?;
    ctx.query(
        "CREATE TABLE pr_hi PARTITION OF pr FOR VALUES FROM (100) TO (200)",
        &[],
    )
    .await?;
    ctx.query("INSERT INTO pr VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    // Narrow read first: registered after the full one it would be subsumed.
    register(&mut ctx, "SELECT id, v FROM pr WHERE id = 1").await?;
    register(&mut ctx, "SELECT id, v FROM pr").await?;

    // Insert straight into the child; a read of the root must see it under
    // lag (a stale hit returns 2 rows).
    ctx.simple_query("INSERT INTO pr_lo (id, v) VALUES (3, 30)")
        .await?;
    let res = ctx.simple_query("SELECT id, v FROM pr").await?;
    assert_eq!(
        row_count(&res),
        3,
        "a read of the root must see the connection's insert into its partition"
    );
    // The disjoint read of the root still serves: the rows came over with
    // the alias.
    let m = ctx.metrics().await?;
    let _ = ctx
        .simple_query("SELECT id, v FROM pr WHERE id = 1")
        .await?;
    let _ = assert_cache_hit(&mut ctx, m).await?;

    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query("SELECT id, v FROM pr").await?;
    assert_eq!(row_count(&res), 3);
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// PGC-447, the other direction: a partition cached on its own, written
/// through its root.
#[tokio::test]
async fn test_gate_matches_root_write_to_cached_partition() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query(
        "CREATE TABLE pc (id int primary key, v int) PARTITION BY RANGE (id)",
        &[],
    )
    .await?;
    ctx.query(
        "CREATE TABLE pc_lo PARTITION OF pc FOR VALUES FROM (0) TO (100)",
        &[],
    )
    .await?;
    ctx.query("INSERT INTO pc VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    register(&mut ctx, "SELECT id, v FROM pc_lo").await?;

    ctx.simple_query("INSERT INTO pc VALUES (3, 30)").await?;
    let res = ctx.simple_query("SELECT id, v FROM pc_lo").await?;
    assert_eq!(
        row_count(&res),
        3,
        "a read of the partition must see the connection's insert through its root"
    );

    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query("SELECT id, v FROM pc_lo").await?;
    assert_eq!(row_count(&res), 3);
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// PGC-447: a write through an auto-updatable view is matched to a cached
/// read of the base table.
#[tokio::test]
async fn test_gate_matches_view_write_to_base_table() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE vb (id int primary key, v int)", &[])
        .await?;
    ctx.query("CREATE VIEW vb_view AS SELECT id, v FROM vb", &[])
        .await?;
    ctx.query("INSERT INTO vb VALUES (1, 10)", &[]).await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT id, v FROM vb WHERE id = 1";
    register(&mut ctx, q).await?;

    ctx.simple_query("UPDATE vb_view SET v = 99 WHERE id = 1")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("v", "99")])?;

    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("v", "99")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// PGC-447: a view created after the base table was cached is learned from
/// the schema-change signal (ADR-058), so a write through it is matched too.
#[tokio::test]
async fn test_gate_learns_view_created_after_registration() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE vl (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO vl VALUES (1, 10)", &[]).await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT id, v FROM vl WHERE id = 1";
    register(&mut ctx, q).await?;

    // The DDL itself is a connection-scoped write on this connection; let it
    // and the signal settle so only the view write below is pending.
    ctx.query("CREATE VIEW vl_view AS SELECT id, v FROM vl", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    // The view's DDL postdates the role's verdict (PGC-463).
    ctx.verdict_warm(q).await?;
    let m = ctx.metrics().await?;
    let _ = ctx.simple_query(q).await?;
    let _ = assert_cache_hit(&mut ctx, m).await?;

    ctx.simple_query("UPDATE vl_view SET v = 99 WHERE id = 1")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("v", "99")])?;
    Ok(())
}

/// PGC-512: a conjunct the predicate model can't read (`v + 0 = 10`) does not
/// discard the ranges the recognized conjuncts give: every row the read
/// returns still satisfies `id = 1`, so a pending insert of another id is
/// provably disjoint and the read serves from cache; an insert of the read's
/// own id forwards and is seen.
#[tokio::test]
async fn test_gate_unrecognized_conjunct_keeps_recognized_ranges() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE uc (id int primary key, v int)", &[])
        .await?;
    ctx.query("INSERT INTO uc VALUES (1, 10), (2, 20)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let present = "SELECT v FROM uc WHERE id = 1 AND v + 0 = 10";
    let absent = "SELECT v FROM uc WHERE id = 3 AND v + 0 = 30";
    for sql in [present, absent] {
        let m0 = ctx.metrics().await?;
        let _ = ctx.simple_query(sql).await?;
        let _ = assert_cache_miss(&mut ctx, m0).await?;
        ctx.cache_settle().await?;
    }

    ctx.simple_query("INSERT INTO uc (id, v) VALUES (3, 30)")
        .await?;

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(present).await?;
    assert_row_at(&res, 1, &[("v", "10")])?;
    let after = ctx.metrics_after_outcomes(&m, 1).await?;
    let delta = metrics_delta(&m, &after);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "read disjoint from the pending insert must serve from cache"
    );
    assert!(
        delta.raw_serve_disjoint_insert >= 1,
        "row-level disjointness proof expected"
    );

    let res = ctx.simple_query(absent).await?;
    assert_row_at(&res, 1, &[("v", "30")])?;

    Ok(())
}

/// PGC-512: a join read carries ranges per table reference. A pending insert
/// into the filtered table outside its filter (`k = 1`) cannot reach the
/// result, so the read serves from cache; an insert inside the filter grows
/// the join and forwards.
#[tokio::test]
async fn test_gate_join_read_disjoint_insert_served() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE jra (id int primary key, bid int, k int)", &[])
        .await?;
    ctx.query("CREATE TABLE jrb (id int primary key, label text)", &[])
        .await?;
    ctx.query("INSERT INTO jra VALUES (1, 10, 1), (2, 10, 2)", &[])
        .await?;
    ctx.query("INSERT INTO jrb VALUES (10, 'x')", &[]).await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT jra.id FROM jra JOIN jrb ON jra.bid = jrb.id WHERE jra.k = 1 ORDER BY jra.id";
    register(&mut ctx, q).await?;

    // k = 2 is outside the read's filter on jra → disjoint → cache hit.
    ctx.simple_query("INSERT INTO jra (id, bid, k) VALUES (3, 10, 2)")
        .await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(row_count(&res), 1);
    let after = ctx.metrics_after_outcomes(&m, 1).await?;
    let delta = metrics_delta(&m, &after);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "join read disjoint from the pending insert must serve from cache"
    );
    assert!(
        delta.raw_serve_disjoint_insert >= 1,
        "row-level disjointness proof expected"
    );

    // k = 1 joins jrb(10) inside the filter → the read forwards and sees it.
    ctx.simple_query("INSERT INTO jra (id, bid, k) VALUES (4, 10, 1)")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(
        row_count(&res),
        2,
        "join read must forward the grown result"
    );

    Ok(())
}

/// PGC-512: the NULL-filled side of an anti-join takes no filter from the
/// WHERE (`ajb.id IS NULL` holds on the padding), only what the preserved
/// side's filter carries over the ON equality. A pending insert there is
/// proven disjoint only when it can't match a preserved row in the result;
/// one that can removes that row, and the read forwards and sees it gone.
#[tokio::test]
async fn test_gate_anti_join_left_join_insert_forwards() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE aja (id int primary key, k int)", &[])
        .await?;
    ctx.query("CREATE TABLE ajb (id int primary key, aid int)", &[])
        .await?;
    ctx.query("INSERT INTO aja VALUES (1, 1), (2, 1)", &[])
        .await?;
    ctx.query("INSERT INTO ajb VALUES (10, 1)", &[]).await?;
    ctx.cdc_apply_settle().await?;

    // `by_k` gives ajb no range (aja.id is unconstrained); `by_id` gives it
    // `aid = 2` through the ON equality.
    let by_k = "SELECT aja.id FROM aja LEFT JOIN ajb ON ajb.aid = aja.id \
                WHERE ajb.id IS NULL AND aja.k = 1 ORDER BY aja.id";
    let by_id = "SELECT aja.id FROM aja LEFT JOIN ajb ON ajb.aid = aja.id \
                 WHERE ajb.id IS NULL AND aja.id = 2";
    for q in [by_k, by_id] {
        register(&mut ctx, q).await?;
        let res = ctx.simple_query(q).await?;
        assert_row_at(&res, 1, &[("id", "2")])?;
    }

    // aid = 1 can only match aja(1), which `by_id` never returns → cache hit.
    ctx.simple_query("INSERT INTO ajb (id, aid) VALUES (12, 1)")
        .await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(by_id).await?;
    assert_row_at(&res, 1, &[("id", "2")])?;
    let after = ctx.metrics_after_outcomes(&m, 1).await?;
    let delta = metrics_delta(&m, &after);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "anti-join read disjoint from the pending insert must serve from cache"
    );
    assert!(
        delta.raw_serve_disjoint_insert >= 1,
        "row-level disjointness proof expected"
    );
    // `by_k` has no range on ajb, so the same pending insert forwards it.
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(by_k).await?;
    assert_row_at(&res, 1, &[("id", "2")])?;
    let delta = metrics_delta(&m, &ctx.metrics().await?);
    assert_eq!(
        delta.raw_forwards_table, 1,
        "anti-join read without a range on the inserted table must forward"
    );
    assert_eq!(delta.queries_cache_hit, 0, "unexpected cache hit");

    // aid = 2 matches aja(2), the last row of both reads → both forward.
    ctx.simple_query("INSERT INTO ajb (id, aid) VALUES (11, 2)")
        .await?;
    for q in [by_k, by_id] {
        let res = ctx.simple_query(q).await?;
        assert_eq!(
            row_count(&res),
            0,
            "anti-join read must forward once the pending insert matches its last row"
        );
    }

    Ok(())
}

/// PGC-512: the `NOT EXISTS` spelling of the anti-join forwards the same way.
#[tokio::test]
async fn test_gate_anti_join_not_exists_insert_forwards() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query("CREATE TABLE nea (id int primary key, k int)", &[])
        .await?;
    ctx.query("CREATE TABLE neb (id int primary key, aid int)", &[])
        .await?;
    ctx.query("INSERT INTO nea VALUES (1, 1), (2, 1)", &[])
        .await?;
    ctx.query("INSERT INTO neb VALUES (10, 1)", &[]).await?;
    ctx.cdc_apply_settle().await?;

    let q = "SELECT nea.id FROM nea WHERE nea.k = 1 \
             AND NOT EXISTS (SELECT 1 FROM neb WHERE neb.aid = nea.id) ORDER BY nea.id";
    register(&mut ctx, q).await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("id", "2")])?;

    ctx.simple_query("INSERT INTO neb (id, aid) VALUES (11, 2)")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(
        row_count(&res),
        0,
        "anti-join read must forward once the pending insert matches its last row"
    );

    Ok(())
}

/// PGC-542: a schema-qualified write is recorded against the relation it
/// names, so a cached read of a same-named table in another schema keeps
/// serving while the written table's read forwards and sees the write.
#[tokio::test]
async fn test_gate_qualified_write_forwards_only_its_schema() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    for schema in ["qw1", "qw2"] {
        ctx.query(&format!("CREATE SCHEMA {schema}"), &[]).await?;
        ctx.query(
            &format!("CREATE TABLE {schema}.orders (id int primary key, v int)"),
            &[],
        )
        .await?;
        ctx.query(&format!("INSERT INTO {schema}.orders VALUES (1, 10)"), &[])
            .await?;
    }
    ctx.cdc_apply_settle().await?;
    let q1 = "SELECT v FROM qw1.orders WHERE id = 1";
    let q2 = "SELECT v FROM qw2.orders WHERE id = 1";
    register(&mut ctx, q1).await?;
    register(&mut ctx, q2).await?;

    ctx.simple_query("UPDATE qw1.orders SET v = 11 WHERE id = 1")
        .await?;
    let res = ctx.simple_query(q1).await?;
    assert_row_at(&res, 1, &[("v", "11")])?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q2).await?;
    assert_row_at(&res, 1, &[("v", "10")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// PGC-542: an unqualified write resolves along the connection's
/// `search_path` to the cached relation origin targets, so a same-named table
/// in a schema off the path keeps serving its cached read while the written
/// one forwards and sees the write.
#[tokio::test]
async fn test_gate_unqualified_write_resolves_along_search_path() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    for schema in ["sp1", "sp2"] {
        ctx.query(&format!("CREATE SCHEMA {schema}"), &[]).await?;
        ctx.query(
            &format!("CREATE TABLE {schema}.orders (id int primary key, v int)"),
            &[],
        )
        .await?;
        ctx.query(&format!("INSERT INTO {schema}.orders VALUES (1, 10)"), &[])
            .await?;
    }
    ctx.cdc_apply_settle().await?;

    // One text, two cached relations: the path picks the schema.
    let q = "SELECT v FROM orders WHERE id = 1";
    ctx.simple_query("SET search_path = sp1, public").await?;
    register(&mut ctx, q).await?;
    ctx.simple_query("SET search_path = sp2, public").await?;
    register(&mut ctx, q).await?;

    ctx.simple_query("SET search_path = sp1, public").await?;
    // An origin before PostgreSQL 18 does not report the path: a served
    // read waits for the settings probe that reads it, ahead of the write.
    let m = ctx.metrics().await?;
    let _ = ctx.simple_query(q).await?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    ctx.simple_query("UPDATE orders SET v = 11 WHERE id = 1")
        .await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("v", "11")])?;

    // sp2.orders is off the path the write ran under: its read still hits.
    ctx.simple_query("SET search_path = sp2, public").await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_row_at(&res, 1, &[("v", "10")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// (PGC-697) A write behind a path the request set for its own transaction
/// resolves along that path at origin, while the session's path is as it
/// was: the write is recorded for any schema, so the read of the table it
/// did change is held back. The same for a role `$user` on the path follows.
#[tokio::test]
async fn test_gate_write_behind_a_path_set_for_its_request_holds_any_schema() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    let before = ctx.metrics().await?;
    ctx.query("CREATE ROLE rq_writer", &[]).await?;
    // The role poll forgets every privilege verdict once: ahead of the reads.
    role_change_wait(&mut ctx, &before).await?;
    for schema in ["rq1", "rq2", "rq_writer"] {
        ctx.query(&format!("CREATE SCHEMA {schema}"), &[]).await?;
        ctx.query(&format!("GRANT ALL ON SCHEMA {schema} TO rq_writer"), &[])
            .await?;
        for table in ["orders", "items"] {
            for sql in [
                format!("CREATE TABLE {schema}.{table} (id int primary key, v int)"),
                format!("INSERT INTO {schema}.{table} VALUES (1, 10)"),
                format!("GRANT ALL ON {schema}.{table} TO rq_writer"),
            ] {
                ctx.query(&sql, &[]).await?;
            }
        }
    }
    ctx.cdc_apply_settle().await?;
    let cases = [
        (
            "path alone",
            "SET search_path = rq1",
            "SET LOCAL search_path = rq2; UPDATE orders SET v = 11 WHERE id = 1",
            "SELECT v FROM rq2.orders WHERE id = 1",
        ),
        (
            "path ahead of BEGIN",
            "SET search_path = rq1",
            "SET LOCAL search_path = rq2; BEGIN; UPDATE items SET v = 11 WHERE id = 1; COMMIT",
            "SELECT v FROM rq2.items WHERE id = 1",
        ),
        (
            "role of $user",
            "SET search_path = \"$user\", rq1",
            "SET LOCAL ROLE rq_writer; UPDATE orders SET v = 11 WHERE id = 1",
            "SELECT v FROM rq_writer.orders WHERE id = 1",
        ),
    ];
    for (_, _, _, read) in cases {
        register(&mut ctx, read).await?;
    }
    for (label, path, write, read) in cases {
        ctx.simple_query(path).await?;
        ctx.simple_query(write).await?;
        let m = ctx.metrics().await?;
        let res = ctx.simple_query(read).await?;
        let delta = metrics_delta(&m, &ctx.metrics().await?);
        assert_eq!(
            delta.raw_forwards_table, 1,
            "{label}: the read of the written table is forwarded"
        );
        assert_row_at(&res, 1, &[("v", "11")])?;
    }
    Ok(())
}

/// How a statement of [`UnansweredCase`] reaches the proxy.
#[derive(Clone, Copy)]
enum Sent {
    /// A simple Query.
    Query(&'static str),
    /// Parse, Bind, Execute and Sync on the unnamed statement.
    Group(&'static str),
}

impl Sent {
    fn bytes(self) -> Result<Vec<u8>, Error> {
        match self {
            Sent::Query(sql) => query_message_build(sql),
            Sent::Group(sql) => Ok([
                parse_message_build("", sql, &[])?,
                bind_message_build("", &[], &[], &[])?,
                execute_message_build()?,
                sync_message_build()?,
            ]
            .concat()),
        }
    }
}

/// A write sent behind a statement that changes how its name resolves.
struct UnansweredCase {
    label: &'static str,
    /// Run one at a time, each answered, on a new connection.
    before: &'static [&'static str],
    /// Written to the proxy in one write, then answered.
    together: &'static [Sent],
    /// Run one at a time once those are answered.
    after: &'static [&'static str],
    /// The table origin wrote, and a table of the same name it did not.
    written: &'static str,
    other: &'static str,
}

const UNANSWERED_SCHEMAS: [&str; 3] = ["ur1", "ur2", "ur_writer"];

/// Create `tables` in every schema of [`UNANSWERED_SCHEMAS`], a row of
/// `v = 10` each, and the role `$user` follows.
async fn unanswered_tables_create(ctx: &mut TestContext, tables: &[&str]) -> Result<(), Error> {
    let before = ctx.metrics().await?;
    ctx.query("CREATE ROLE ur_writer", &[]).await?;
    // The role poll forgets every privilege verdict once: ahead of the reads.
    role_change_wait(ctx, &before).await?;
    for schema in UNANSWERED_SCHEMAS {
        ctx.query(&format!("CREATE SCHEMA {schema}"), &[]).await?;
        ctx.query(&format!("GRANT ALL ON SCHEMA {schema} TO ur_writer"), &[])
            .await?;
        for table in tables {
            for sql in [
                format!("CREATE TABLE {schema}.{table} (id int primary key, v int)"),
                format!("INSERT INTO {schema}.{table} VALUES (1, 10)"),
                format!("GRANT ALL ON {schema}.{table} TO ur_writer"),
            ] {
                ctx.query(&sql, &[]).await?;
            }
        }
    }
    ctx.cdc_apply_settle().await
}

/// Run a case's statements on a new connection, which then reads.
async fn unanswered_case_run(
    ctx: &TestContext,
    case: &UnansweredCase,
) -> Result<WireClient, Error> {
    let label = case.label;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    for sql in case.before {
        let response = client.query(sql).await?;
        assert_eq!(response.error_sqlstate(), None, "{label}: {sql}");
    }
    let mut bytes = Vec::new();
    for sent in case.together {
        bytes.push(sent.bytes()?);
    }
    client.messages_write(&bytes).await?;
    for _ in case.together {
        let response = client.response_read().await?;
        assert_eq!(response.error_sqlstate(), None, "{label}: written together");
    }
    for sql in case.after {
        let response = client.query(sql).await?;
        assert_eq!(response.error_sqlstate(), None, "{label}: {sql}");
    }
    Ok(client)
}

const UNANSWERED_CASES: &[UnansweredCase] = &[
    UnansweredCase {
        label: "path set, two Queries",
        before: &["SET search_path = ur1"],
        together: &[
            Sent::Query("SET search_path = ur2"),
            Sent::Query("UPDATE t_set SET v = 11 WHERE id = 1"),
        ],
        after: &[],
        written: "ur2.t_set",
        other: "ur1.t_set",
    },
    UnansweredCase {
        label: "path set, two groups",
        before: &["SET search_path = ur1"],
        together: &[
            Sent::Group("SET search_path = ur2"),
            Sent::Group("UPDATE t_group SET v = 11 WHERE id = 1"),
        ],
        after: &[],
        written: "ur2.t_group",
        other: "ur1.t_group",
    },
    UnansweredCase {
        label: "session authorization $user follows",
        before: &["SET search_path = \"$user\", ur1"],
        together: &[
            Sent::Query("SET SESSION AUTHORIZATION ur_writer"),
            Sent::Query("UPDATE t_user SET v = 11 WHERE id = 1"),
        ],
        after: &["RESET SESSION AUTHORIZATION"],
        written: "ur_writer.t_user",
        other: "ur1.t_user",
    },
    UnansweredCase {
        label: "block's own path, COMMIT and the write in one Query",
        before: &[
            "SET search_path = ur1",
            "BEGIN",
            "SET LOCAL search_path = ur2",
        ],
        together: &[Sent::Query(
            "COMMIT; UPDATE t_commit_one SET v = 11 WHERE id = 1",
        )],
        after: &[],
        written: "ur1.t_commit_one",
        other: "ur2.t_commit_one",
    },
    UnansweredCase {
        label: "block's own path, COMMIT then the write",
        before: &[
            "SET search_path = ur1",
            "BEGIN",
            "SET LOCAL search_path = ur2",
        ],
        together: &[
            Sent::Query("COMMIT"),
            Sent::Query("UPDATE t_commit SET v = 11 WHERE id = 1"),
        ],
        after: &[],
        written: "ur1.t_commit",
        other: "ur2.t_commit",
    },
    UnansweredCase {
        label: "path set in a block, ROLLBACK and the write in one Query",
        before: &["SET search_path = ur1", "BEGIN", "SET search_path = ur2"],
        together: &[Sent::Query(
            "ROLLBACK; UPDATE t_rollback_one SET v = 11 WHERE id = 1",
        )],
        after: &[],
        written: "ur1.t_rollback_one",
        other: "ur2.t_rollback_one",
    },
    UnansweredCase {
        label: "path set in a block, ROLLBACK then the write",
        before: &["SET search_path = ur1", "BEGIN", "SET search_path = ur2"],
        together: &[
            Sent::Group("ROLLBACK"),
            Sent::Group("UPDATE t_rollback SET v = 11 WHERE id = 1"),
        ],
        after: &[],
        written: "ur1.t_rollback",
        other: "ur2.t_rollback",
    },
    UnansweredCase {
        label: "block's own path, COMMIT AND CHAIN then the write",
        before: &[
            "SET search_path = ur1",
            "BEGIN",
            "SET LOCAL search_path = ur2",
        ],
        together: &[
            Sent::Query("COMMIT AND CHAIN"),
            Sent::Query("UPDATE t_chain SET v = 11 WHERE id = 1"),
        ],
        after: &["COMMIT"],
        written: "ur1.t_chain",
        other: "ur2.t_chain",
    },
    UnansweredCase {
        label: "path set behind a savepoint, ROLLBACK TO then the write",
        before: &[
            "SET search_path = ur1",
            "BEGIN",
            "SAVEPOINT s",
            "SET LOCAL search_path = ur2",
        ],
        together: &[
            Sent::Query("ROLLBACK TO SAVEPOINT s"),
            Sent::Query("UPDATE t_savepoint SET v = 11 WHERE id = 1"),
        ],
        after: &["COMMIT"],
        written: "ur1.t_savepoint",
        other: "ur2.t_savepoint",
    },
];

/// (PGC-697) Origin resolves a write's unqualified name when it runs the
/// write, behind every statement sent ahead of it; the proxy records the
/// write when it forwards it. A statement ahead that is not yet answered and
/// changes how names resolve (the path, the user `$user` follows, the end of
/// a block with a path of its own) leaves the proxy with the path as it was:
/// the write is recorded for any schema, so the read of the table origin did
/// change is held back.
#[tokio::test]
async fn test_gate_write_behind_an_unanswered_path_change_holds_any_schema() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    let tables: Vec<&str> = UNANSWERED_CASES
        .iter()
        .filter_map(|case| case.written.split('.').nth(1))
        .collect();
    unanswered_tables_create(&mut ctx, &tables).await?;
    for case in UNANSWERED_CASES {
        register(
            &mut ctx,
            &format!("SELECT v FROM {} WHERE id = 1", case.written),
        )
        .await?;
    }
    for case in UNANSWERED_CASES {
        let label = case.label;
        let mut client = unanswered_case_run(&ctx, case).await?;
        let m = ctx.metrics().await?;
        let read = client
            .query(&format!("SELECT v FROM {} WHERE id = 1", case.written))
            .await?;
        let delta = metrics_delta(&m, &ctx.metrics().await?);
        assert_eq!(
            delta.raw_forwards_table, 1,
            "{label}: the read of the written table is forwarded"
        );
        assert_eq!(read.first_value().as_deref(), Some("11"), "{label}");
    }
    Ok(())
}

/// (PGC-697) Once the statement that changed how names resolve is answered,
/// the proxy holds the path origin runs the next request under: a write is
/// recorded for the table on it alone, and the read of the same-named table
/// in another schema is still served. An origin before PostgreSQL 18 does
/// not report the path, so the proxy holds it once its settings probe is
/// answered: each case serves a read ahead of the write, which waits for
/// that.
#[tokio::test]
async fn test_gate_write_behind_an_answered_path_change_holds_its_schema() -> Result<(), Error> {
    let cases = [
        UnansweredCase {
            label: "path set",
            before: &[
                "SET search_path = ur1",
                "SET search_path = ur2",
                "SELECT v FROM ur1.t_set WHERE id = 1",
                "UPDATE t_set SET v = 11 WHERE id = 1",
            ],
            together: &[],
            after: &[],
            written: "ur2.t_set",
            other: "ur1.t_set",
        },
        UnansweredCase {
            label: "block's own path, COMMIT",
            before: &[
                "SET search_path = ur1",
                "BEGIN",
                "SET LOCAL search_path = ur2",
                "COMMIT",
                "SELECT v FROM ur2.t_commit WHERE id = 1",
                "UPDATE t_commit SET v = 11 WHERE id = 1",
            ],
            together: &[],
            after: &[],
            written: "ur1.t_commit",
            other: "ur2.t_commit",
        },
    ];
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    unanswered_tables_create(&mut ctx, &["t_set", "t_commit"]).await?;
    for case in &cases {
        register(
            &mut ctx,
            &format!("SELECT v FROM {} WHERE id = 1", case.other),
        )
        .await?;
    }
    for case in &cases {
        let label = case.label;
        let mut client = unanswered_case_run(&ctx, case).await?;
        let m = ctx.metrics().await?;
        let read = client
            .query(&format!("SELECT v FROM {} WHERE id = 1", case.other))
            .await?;
        let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
        assert_eq!(
            delta.queries_cache_hit, 1,
            "{label}: the read of the table off the path is served"
        );
        assert_eq!(read.first_value().as_deref(), Some("10"), "{label}");
    }
    Ok(())
}

/// PGC-542: when two schemas on the path hold the name, the proxy cannot tell
/// which one origin writes (it sees neither uncached relations nor `USAGE`
/// grants), so the write is recorded under both candidates and both reads
/// forward.
#[tokio::test]
async fn test_gate_unqualified_write_with_two_candidates_forwards_both() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    for schema in ["tc1", "tc2"] {
        ctx.query(&format!("CREATE SCHEMA {schema}"), &[]).await?;
        ctx.query(
            &format!("CREATE TABLE {schema}.orders (id int primary key, v int)"),
            &[],
        )
        .await?;
        ctx.query(&format!("INSERT INTO {schema}.orders VALUES (1, 10)"), &[])
            .await?;
    }
    ctx.cdc_apply_settle().await?;
    let q1 = "SELECT v FROM tc1.orders WHERE id = 1";
    let q2 = "SELECT v FROM tc2.orders WHERE id = 1";
    register(&mut ctx, q1).await?;
    register(&mut ctx, q2).await?;

    ctx.simple_query("SET search_path = tc1, tc2").await?;
    ctx.simple_query("UPDATE orders SET v = 11 WHERE id = 1")
        .await?;
    let res = ctx.simple_query(q1).await?;
    assert_row_at(&res, 1, &[("v", "11")])?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q2).await?;
    assert_row_at(&res, 1, &[("v", "10")])?;
    let delta = metrics_delta(&m, &ctx.metrics().await?);
    assert_eq!(
        delta.raw_forwards_table, 1,
        "the second candidate's read must forward too"
    );
    Ok(())
}

/// PGC-544: read ranges are kept per relation, so a join across two
/// same-named tables keeps the filtered side's ranges: a pending insert into
/// the filtered side that misses its filter serves from cache, one into the
/// unfiltered side forwards.
#[tokio::test]
async fn test_gate_read_ranges_per_relation_across_schemas() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    for schema in ["rr1", "rr2"] {
        ctx.query(&format!("CREATE SCHEMA {schema}"), &[]).await?;
        ctx.query(
            &format!("CREATE TABLE {schema}.orders (id int primary key, parent int)"),
            &[],
        )
        .await?;
    }
    ctx.query("INSERT INTO rr1.orders VALUES (1, 1)", &[])
        .await?;
    ctx.query("INSERT INTO rr2.orders VALUES (1, 0)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let q = "SELECT a.id FROM rr1.orders a JOIN rr2.orders b ON b.id = a.parent \
             WHERE a.id = 1 ORDER BY a.id";
    register(&mut ctx, q).await?;

    // rr1's reference is filtered to id = 1: an insert of id = 5 is disjoint.
    ctx.simple_query("INSERT INTO rr1.orders (id, parent) VALUES (5, 1)")
        .await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(row_count(&res), 1);
    let after = ctx.metrics_after_outcomes(&m, 1).await?;
    let delta = metrics_delta(&m, &after);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "the filtered relation's ranges must survive the unfiltered same-named one"
    );
    assert!(delta.raw_serve_disjoint_insert >= 1);

    // rr2's reference carries no filter: any insert there forwards.
    ctx.cdc_apply_settle().await?;
    ctx.simple_query("INSERT INTO rr2.orders (id, parent) VALUES (6, 0)")
        .await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(q).await?;
    assert_eq!(row_count(&res), 1);
    let delta = metrics_delta(&m, &ctx.metrics().await?);
    assert_eq!(delta.raw_forwards_table, 1, "unfiltered side must forward");
    Ok(())
}

/// A write that names a row by another spelling of the read's value is not
/// disjoint from it: `'10.50'` is `10.5` as `numeric`, `'a '` is `'a'` as
/// `char(n)`. The gate compares a read's string literal only as its column's
/// type allows, so each read after such a write is forwarded and sees it.
#[tokio::test]
async fn test_gate_forwards_write_spelled_differently_from_read() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query(
        "CREATE TABLE spelled (id int primary key, v int, price numeric, code char(3), \
         u uuid, n int, ts timestamp, b bool)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO spelled VALUES \
         (1, 0, 10.5, 'a', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 7, '2024-03-01 00:00', true)",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;

    // (read predicate, write predicate naming the same value another way)
    let cases = [
        ("price = '10.5'", "price = '10.50'"),
        ("code = 'a'", "code = 'a '"),
        (
            "u = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
            "u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'",
        ),
        ("n = '7'", "n = '07'"),
        ("ts = '2024-03-01 00:00:00'", "ts = '2024-03-01'"),
        ("b = 't'", "b = 'yes'"),
    ];
    for (version, (read, write)) in (1..).zip(cases) {
        let sql = format!("SELECT v FROM spelled WHERE {read}");
        register(&mut ctx, &sql).await?;
        ctx.simple_query(&format!("UPDATE spelled SET v = {version} WHERE {write}"))
            .await?;
        let res = ctx.simple_query(&sql).await?;
        assert_row_at(&res, 1, &[("v", &version.to_string())])?;
        ctx.cdc_apply_settle().await?;
    }
    Ok(())
}

/// A write to another value, however it is spelled, is disjoint from the
/// read: the read's literal is its column's value, and the write's bare
/// string is read as one too, so the proof holds by value and the read is
/// served from cache.
#[tokio::test]
async fn test_gate_serves_read_disjoint_from_spelled_write() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    ctx.query(
        "CREATE TABLE apart (id int primary key, v int, price numeric, code char(3), \
         ts timestamp)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO apart VALUES (1, 10, 10.5, 'a', '2024-03-01 00:00'), \
         (2, 20, 20.5, 'b', '2024-06-01 00:00')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;

    // (read predicate on row 1, write predicate on row 2 in another spelling)
    let cases = [
        ("price = '10.5'", "price = '20.50'"),
        ("code = 'a'", "code = 'b '"),
        ("ts = '2024-03-01 00:00:00'", "ts = '2024-06-01'"),
        ("ts < '2024-04-01'", "ts >= '2024-05-01 00:00'"),
    ];
    for (read, write) in cases {
        let sql = format!("SELECT v FROM apart WHERE {read}");
        register(&mut ctx, &sql).await?;
        ctx.simple_query(&format!("UPDATE apart SET v = v + 1 WHERE {write}"))
            .await?;
        let m = ctx.metrics().await?;
        let res = ctx.simple_query(&sql).await?;
        assert_row_at(&res, 1, &[("v", "10")])?;
        let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
        assert_eq!(delta.queries_cache_hit, 1, "{read} after {write}");
        assert!(
            delta.raw_serve_disjoint_update >= 1,
            "{read} is provably apart from {write}"
        );
        ctx.cdc_apply_settle().await?;
    }
    Ok(())
}

/// A SELECT whose LIMIT pgcache cannot serve still converts (PGC-640,
/// PGC-643), so it forwards as the read it is. A failed conversion is
/// recorded as a connection-scoped write, which these forms once were.
#[tokio::test]
async fn test_unsupported_limit_read_records_no_write() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;

    ctx.query(
        "CREATE TABLE raw_pages (id int primary key, data text)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO raw_pages SELECT g, 'r' FROM generate_series(1, 6) g",
        &[],
    )
    .await?;

    // Baseline after the setup writes so only the reads below are measured.
    let before = ctx.metrics().await?;

    for sql in [
        "SELECT id FROM raw_pages ORDER BY id LIMIT ALL",
        "SELECT id FROM raw_pages ORDER BY id LIMIT '2'",
        "SELECT id FROM raw_pages ORDER BY id LIMIT 2.5",
        "SELECT id FROM raw_pages ORDER BY id LIMIT 2::numeric OFFSET 1",
        "SELECT id FROM raw_pages ORDER BY data FETCH FIRST 1 ROW WITH TIES",
    ] {
        let rows = ctx.simple_query(sql).await?;
        assert!(row_count(&rows) > 0, "{sql}");
    }
    let paged = ctx
        .prepare("SELECT id FROM raw_pages ORDER BY id LIMIT $1::int OFFSET ($2 - 1) * $1")
        .await?;
    let rows = ctx.query(&paged, &[&2i32, &2i32]).await?;
    let ids: Vec<i32> = rows.iter().map(|row| row.get("id")).collect();
    assert_eq!(ids, [3, 4], "the second page of two");

    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.raw_writes_recorded, 0, "a read is not a write");
    Ok(())
}

/// A column type, the value an INSERT writes to it and a read predicate on
/// the column.
type AssignedCase = (&'static str, &'static str, &'static str);

/// For each case: a table `(id, c <type>)`, the read registered, then the
/// value inserted under CDC lag and the read run again. Returns the read's
/// row count and its metrics for each case.
async fn assigned_cases_run(
    ctx: &mut TestContext,
    prefix: &str,
    cases: &[AssignedCase],
) -> Result<Vec<(usize, MetricsSnapshot)>, Error> {
    let mut outcomes = Vec::new();
    for (index, (column_type, value, read)) in cases.iter().enumerate() {
        let table = format!("{prefix}_{index}");
        ctx.query(
            &format!("CREATE TABLE {table} (id int primary key, c {column_type})"),
            &[],
        )
        .await?;
        ctx.query(&format!("INSERT INTO {table} VALUES (1, NULL)"), &[])
            .await?;
        ctx.cdc_apply_settle().await?;
        let sql = format!("SELECT id FROM {table} WHERE {read}");
        register(ctx, &sql).await?;

        ctx.simple_query(&format!("INSERT INTO {table} (id, c) VALUES (2, {value})"))
            .await?;
        let m = ctx.metrics().await?;
        let rows = row_count(&ctx.simple_query(&sql).await?);
        let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
        outcomes.push((rows, delta));
        ctx.cdc_apply_settle().await?;
    }
    Ok(outcomes)
}

/// The cases whose read did not return the one inserted row.
fn assigned_cases_missed(
    cases: &[AssignedCase],
    outcomes: &[(usize, MetricsSnapshot)],
) -> Vec<String> {
    cases
        .iter()
        .zip(outcomes)
        .filter(|(_, (rows, _))| *rows != 1)
        .map(|((column_type, value, read), _)| format!("{column_type}: {value} then {read}"))
        .collect()
}

/// PGC-662: an inserted value is what the column stores, not what a
/// comparison with the column would read. A `float4` column rounds a number
/// to a single and an integer column rounds a decimal, so a read the stored
/// value satisfies is forwarded and sees the row.
#[tokio::test]
async fn test_gate_forwards_read_matching_value_converted_on_insert() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    let cases: [AssignedCase; 5] = [
        ("float4", "0.1", "c = '0.1'"),
        ("float4", "0.1", "c > 0.1"),
        ("float4", "16777217", "c = '16777216'"),
        ("float4", "1.00000001", "c = 1"),
        ("int", "2.5", "c = 3"),
    ];
    let outcomes = assigned_cases_run(&mut ctx, "converted", &cases).await?;
    let missed = assigned_cases_missed(&cases, &outcomes);
    assert!(
        missed.is_empty(),
        "served without the inserted row: {missed:#?}"
    );
    Ok(())
}

/// PGC-662: a column's declared scale, precision or length changes a value
/// that exceeds it on insert (`numeric(10,2)` rounds, `timestamp(0)` rounds
/// to the second, `varchar(3)` drops spaces beyond three characters), so a
/// read the stored value satisfies is forwarded and sees the row.
#[tokio::test]
async fn test_gate_forwards_read_matching_value_limited_on_insert() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    let cases: [AssignedCase; 4] = [
        ("numeric(10,2)", "1.005", "c = 1.01"),
        (
            "timestamp(0)",
            "'2024-01-01 00:00:00.6'",
            "c = '2024-01-01 00:00:01'",
        ),
        (
            "timestamptz(0)",
            "'2024-01-01 00:00:00.6+00'",
            "c = '2024-01-01 00:00:01+00'",
        ),
        ("varchar(3)", "'ab   '", "c = 'ab '"),
    ];
    let outcomes = assigned_cases_run(&mut ctx, "limited", &cases).await?;
    let missed = assigned_cases_missed(&cases, &outcomes);
    assert!(
        missed.is_empty(),
        "served without the inserted row: {missed:#?}"
    );
    Ok(())
}

/// PGC-662: a value the column stores unchanged, or rounds to a value the
/// read still excludes, is proven apart from the read, which is served from
/// cache.
#[tokio::test]
async fn test_gate_serves_read_disjoint_from_value_stored_on_insert() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&RAW_LAG).await?;
    let cases: [AssignedCase; 6] = [
        ("float4", "0.25", "c = '0.5'"),
        ("float4", "0.1", "c > 0.5"),
        ("int", "3", "c = 5"),
        ("numeric(10,2)", "19.99", "c = 5"),
        ("timestamp(0)", "'2024-01-01 00:00:01'", "c = '2024-06-01'"),
        ("varchar(3)", "'ab'", "c = 'xy'"),
    ];
    let outcomes = assigned_cases_run(&mut ctx, "stored", &cases).await?;
    for ((column_type, value, read), (rows, delta)) in cases.iter().zip(&outcomes) {
        let case = format!("{column_type}: {value} then {read}");
        assert_eq!(*rows, 0, "{case}");
        assert_eq!(delta.queries_cache_hit, 1, "{case}");
        assert!(delta.raw_serve_disjoint_insert >= 1, "{case}");
    }
    Ok(())
}
