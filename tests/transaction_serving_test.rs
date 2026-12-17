//! In-transaction cache serving under read-after-write (PGC-387). The gate
//! depends on the per-connection write log, which the shared harness turns off
//! through its fault hook, so every test here re-enables it and builds only
//! with the feature.
#![cfg(feature = "fault-injection")]

use std::io::Error;

use crate::util::{
    TestContext, WireClient, assert_cache_hit, assert_cache_miss, assert_row_at,
    bind_message_build, execute_message_build, metrics_delta, parse_message_build,
    query_bytes_message_build, query_message_build, sync_message_build,
};

mod util;

/// Re-enable per-connection read-after-write (the harness disables it by
/// default so write-then-read tests get deterministic hits).
const RAW_ON: (&str, &str) = ("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "0");

const TABLE_SQL: &str = "CREATE TABLE txn_items (id int primary key, v int)";
const SEED_SQL: &str = "INSERT INTO txn_items VALUES (1, 10), (2, 20), (3, 30)";
const READ_ONE: &str = "SELECT v FROM txn_items WHERE id = 1";
const READ_TWO: &str = "SELECT v FROM txn_items WHERE id = 2";

/// Create and seed the table, then register `sql` into a steady cache hit.
async fn seed_and_register(ctx: &mut TestContext, sql: &str) -> Result<(), Error> {
    ctx.query(TABLE_SQL, &[]).await?;
    ctx.simple_query(SEED_SQL).await?;
    ctx.cache_settle().await?;
    register(ctx, sql).await
}

/// Register a simple-protocol read into the cache and confirm it reaches a
/// steady cache hit (miss → settle → hit).
async fn register(ctx: &mut TestContext, sql: &str) -> Result<(), Error> {
    let m = ctx.metrics().await?;
    let _ = ctx.simple_query(sql).await?;
    let m = assert_cache_miss(ctx, m).await?;
    ctx.cache_settle().await?;
    let _ = ctx.simple_query(sql).await?;
    let _ = assert_cache_hit(ctx, m).await?;
    Ok(())
}

/// A read inside a READ COMMITTED block is served from cache, and the served
/// response ends with an in-transaction (`T`) ReadyForQuery so the client's
/// transaction state stays correct.
#[tokio::test]
async fn test_in_transaction_read_served_with_transaction_status() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    let mut wire = WireClient::connect(ctx.cache_port).await?;
    let begin = wire.query("BEGIN").await?;
    assert_eq!(begin.ready_status(), b'T');

    let before = ctx.metrics().await?;
    let read = wire.query(READ_ONE).await?;
    assert_eq!(read.data_row_count(), 1);
    assert_eq!(
        read.ready_status(),
        b'T',
        "a cache-served read inside a block must report in-transaction status"
    );
    let delta = metrics_delta(&before, &ctx.metrics_after_outcomes(&before, 1).await?);
    assert_eq!(delta.queries_cache_hit, 1, "expected an in-txn cache hit");
    assert_eq!(delta.txn_served, 1);

    // The block is still open on origin: a write inside it commits with it.
    wire.query("UPDATE txn_items SET v = 11 WHERE id = 3")
        .await?;
    let commit = wire.query("COMMIT").await?;
    assert_eq!(commit.ready_status(), b'I');
    let rows = ctx
        .origin_query("SELECT v FROM txn_items WHERE id = 3", &[])
        .await?;
    assert_eq!(rows[0].get::<_, i32>(0), 11);
    Ok(())
}

/// The block's own uncommitted write is visible to its reads: an intersecting
/// read forwards (and sees the write), a disjoint one still serves from cache,
/// and after ROLLBACK nothing of the write survives.
#[tokio::test]
async fn test_in_transaction_own_write_intersection_forwards_disjoint_serves() -> Result<(), Error>
{
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    register(&mut ctx, READ_TWO).await?;

    ctx.simple_query("BEGIN").await?;
    ctx.simple_query("UPDATE txn_items SET v = 99 WHERE id = 1")
        .await?;

    let before = ctx.metrics().await?;
    let res = ctx.simple_query(READ_ONE).await?;
    assert_row_at(&res, 1, &[("v", "99")])?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_hit, 0, "intersecting read must forward");
    assert_eq!(delta.txn_forward_pending_write, 1);

    let before = ctx.metrics().await?;
    let res = ctx.simple_query(READ_TWO).await?;
    assert_row_at(&res, 1, &[("v", "20")])?;
    let delta = metrics_delta(&before, &ctx.metrics_after_outcomes(&before, 1).await?);
    assert_eq!(delta.queries_cache_hit, 1, "disjoint read must serve");
    assert_eq!(delta.txn_served, 1);

    ctx.simple_query("ROLLBACK").await?;
    ctx.cache_settle().await?;
    let res = ctx.simple_query(READ_ONE).await?;
    assert_row_at(&res, 1, &[("v", "10")])?;
    Ok(())
}

/// In a failed block origin rejects every statement; a cacheable read must
/// return that error rather than rows from cache.
#[tokio::test]
async fn test_failed_transaction_read_forwards_aborted_error() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN").await?;
    let failed = wire.query("SELECT 1/0").await?;
    assert_eq!(failed.ready_status(), b'E');

    let before = ctx.metrics().await?;
    let read = wire.query(READ_ONE).await?;
    assert_eq!(
        read.error_sqlstate().as_deref(),
        Some("25P02"),
        "expected in_failed_sql_transaction"
    );
    assert_eq!(read.data_row_count(), 0);
    assert_eq!(read.ready_status(), b'E');
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_hit, 0);
    assert_eq!(delta.txn_forward_failed, 1);

    let rollback = wire.query("ROLLBACK").await?;
    assert_eq!(rollback.ready_status(), b'I');
    Ok(())
}

/// Stricter isolation levels forward, whether set on the BEGIN itself, by SET
/// TRANSACTION, or as the session default; switching the default back to READ
/// COMMITTED is confirmed by a re-probe and serving resumes.
#[tokio::test]
async fn test_strict_isolation_forwards_read_committed_serves() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    for begin in [
        "BEGIN ISOLATION LEVEL REPEATABLE READ",
        "START TRANSACTION ISOLATION LEVEL SERIALIZABLE",
    ] {
        ctx.simple_query(begin).await?;
        let before = ctx.metrics().await?;
        let res = ctx.simple_query(READ_ONE).await?;
        assert_row_at(&res, 1, &[("v", "10")])?;
        let delta = metrics_delta(&before, &ctx.metrics().await?);
        assert_eq!(delta.queries_cache_hit, 0, "{begin}: must forward");
        assert_eq!(delta.txn_forward_isolation_strict, 1, "{begin}");
        ctx.simple_query("COMMIT").await?;
    }

    ctx.simple_query("BEGIN").await?;
    ctx.simple_query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await?;
    let before = ctx.metrics().await?;
    ctx.simple_query(READ_ONE).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.txn_forward_isolation_strict, 1, "SET TRANSACTION");
    ctx.simple_query("COMMIT").await?;

    ctx.simple_query("SET default_transaction_isolation = 'serializable'")
        .await?;
    ctx.simple_query("BEGIN").await?;
    let before = ctx.metrics().await?;
    ctx.simple_query(READ_ONE).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.txn_forward_isolation_strict, 1, "session default");
    ctx.simple_query("COMMIT").await?;

    // Back to READ COMMITTED: the SET marks the default unknown, the probe
    // injected at its ReadyForQuery confirms it before the next block's read.
    let before = ctx.metrics().await?;
    ctx.simple_query("SET default_transaction_isolation = 'read committed'")
        .await?;
    ctx.simple_query("BEGIN").await?;
    ctx.simple_query(READ_ONE).await?;
    let delta = metrics_delta(&before, &ctx.metrics_after_outcomes(&before, 1).await?);
    assert!(delta.conn_settings_probes >= 1, "expected a re-probe");
    assert_eq!(delta.queries_cache_hit, 1, "READ COMMITTED serves again");
    assert_eq!(delta.txn_served, 1);
    ctx.simple_query("COMMIT").await?;
    Ok(())
}

/// A stricter default configured on the role — invisible on the wire — is
/// discovered by the connect-time probe, so a fresh connection forwards.
#[tokio::test]
async fn test_role_default_isolation_discovered_at_connect() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    ctx.origin_query(
        "ALTER ROLE postgres SET default_transaction_isolation = 'repeatable read'",
        &[],
    )
    .await?;

    let strict = ctx.proxy_client_connect().await?;
    strict.simple_query("BEGIN").await.map_err(Error::other)?;
    let before = ctx.metrics().await?;
    strict.simple_query(READ_ONE).await.map_err(Error::other)?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_hit, 0, "role default must forward");
    assert_eq!(delta.txn_forward_isolation_strict, 1);
    strict.simple_query("COMMIT").await.map_err(Error::other)?;

    // The pre-existing connection keeps its probed READ COMMITTED default.
    ctx.simple_query("BEGIN").await?;
    let before = ctx.metrics().await?;
    ctx.simple_query(READ_ONE).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.txn_served, 1);
    ctx.simple_query("COMMIT").await?;
    Ok(())
}

/// `SET LOCAL default_transaction_isolation` inside a block changes the
/// session default (until the block ends), not the open block: its reads keep
/// serving at the level the block started with, and the default is re-probed
/// after COMMIT so the next block is classified afresh.
#[tokio::test]
async fn test_set_local_isolation_rediscovered_after_commit() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    ctx.simple_query("BEGIN").await?;
    ctx.simple_query("SET LOCAL default_transaction_isolation = 'serializable'")
        .await?;
    let before = ctx.metrics().await?;
    ctx.simple_query(READ_ONE).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.txn_served, 1, "the open block stays READ COMMITTED");
    assert_eq!(delta.conn_settings_probes, 0, "no probe inside a block");
    // The txn-end re-probe is injected at COMMIT's ReadyForQuery.
    let before = ctx.metrics().await?;
    ctx.simple_query("COMMIT").await?;
    ctx.simple_query("BEGIN").await?;
    ctx.simple_query(READ_ONE).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert!(
        delta.conn_settings_probes >= 1,
        "expected a txn-end re-probe"
    );
    assert_eq!(delta.txn_served, 1, "default reverted to READ COMMITTED");
    ctx.simple_query("COMMIT").await?;
    Ok(())
}

/// Extended-protocol reads inside a block (tokio-postgres `transaction()`)
/// serve from cache too.
#[tokio::test]
async fn test_extended_protocol_read_in_transaction_served() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    ctx.query(TABLE_SQL, &[]).await?;
    ctx.simple_query(SEED_SQL).await?;
    ctx.cache_settle().await?;

    let mut client = ctx.proxy_client_connect().await?;
    let stmt = client.prepare(READ_ONE).await.map_err(Error::other)?;
    let m = ctx.metrics().await?;
    client.query(&stmt, &[]).await.map_err(Error::other)?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;
    client.query(&stmt, &[]).await.map_err(Error::other)?;
    assert_cache_hit(&mut ctx, m).await?;

    let txn = client.transaction().await.map_err(Error::other)?;
    let before = ctx.metrics().await?;
    let rows = txn.query(&stmt, &[]).await.map_err(Error::other)?;
    assert_eq!(rows[0].get::<_, i32>(0), 10);
    let delta = metrics_delta(&before, &ctx.metrics_after_outcomes(&before, 1).await?);
    assert_eq!(delta.queries_cache_hit, 1);
    assert_eq!(delta.txn_served, 1);
    txn.execute("UPDATE txn_items SET v = 12 WHERE id = 2", &[])
        .await
        .map_err(Error::other)?;
    txn.commit().await.map_err(Error::other)?;

    let rows = ctx
        .origin_query("SELECT v FROM txn_items WHERE id = 2", &[])
        .await?;
    assert_eq!(rows[0].get::<_, i32>(0), 12, "the block committed");
    Ok(())
}

/// A read pipelined right behind BEGIN (sent before BEGIN's ReadyForQuery is
/// back) is gated on the state current when its slot reaches the head: it is
/// served with in-transaction status, not idle.
#[tokio::test]
async fn test_pipelined_begin_then_read_reports_transaction_status() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    let mut wire = WireClient::connect(ctx.cache_port).await?;
    let before = ctx.metrics().await?;
    wire.query_send("BEGIN").await?;
    wire.query_send(READ_ONE).await?;
    let begin = wire.response_read().await?;
    assert_eq!(begin.ready_status(), b'T');
    let read = wire.response_read().await?;
    assert_eq!(read.data_row_count(), 1);
    assert_eq!(read.ready_status(), b'T');
    let delta = metrics_delta(&before, &ctx.metrics_after_outcomes(&before, 1).await?);
    assert_eq!(delta.queries_cache_hit, 1);
    assert_eq!(delta.txn_served, 1);
    let rollback = wire.query("ROLLBACK").await?;
    assert_eq!(rollback.ready_status(), b'I');
    Ok(())
}

// --- Review findings: block-scoped isolation under pipelining and mid-block changes ---

/// A block's level is fixed when it starts. Changing the session default
/// inside a strict block must not loosen the block; the new default applies
/// to the next block (confirmed by the re-probe at block end).
#[tokio::test]
async fn test_session_default_change_inside_block_keeps_block_level() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    ctx.origin_query(
        "ALTER ROLE postgres SET default_transaction_isolation = 'repeatable read'",
        &[],
    )
    .await?;

    let client = ctx.proxy_client_connect().await?;
    client.simple_query("BEGIN").await.map_err(Error::other)?;
    client
        .simple_query("SET default_transaction_isolation = 'read committed'")
        .await
        .map_err(Error::other)?;
    let before = ctx.metrics().await?;
    client.simple_query(READ_ONE).await.map_err(Error::other)?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(
        delta.queries_cache_hit, 0,
        "the block is still REPEATABLE READ"
    );
    assert_eq!(delta.txn_forward_isolation_strict, 1);

    // The re-probe is injected at COMMIT's ReadyForQuery.
    let before = ctx.metrics().await?;
    client.simple_query("COMMIT").await.map_err(Error::other)?;
    client.simple_query("BEGIN").await.map_err(Error::other)?;
    client.simple_query(READ_ONE).await.map_err(Error::other)?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert!(
        delta.conn_settings_probes >= 1,
        "default re-probed at block end"
    );
    assert_eq!(delta.txn_served, 1, "the next block starts READ COMMITTED");
    client.simple_query("COMMIT").await.map_err(Error::other)?;
    Ok(())
}

/// Pipelined `COMMIT; BEGIN ISOLATION LEVEL ...; read`: the new block's
/// clause must survive the previous block's end and gate the read.
#[tokio::test]
async fn test_pipelined_commit_begin_isolation_read_forwards() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN").await?;
    let before = ctx.metrics().await?;
    wire.query_send("COMMIT").await?;
    wire.query_send("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .await?;
    wire.query_send(READ_ONE).await?;
    assert_eq!(wire.response_read().await?.ready_status(), b'I');
    assert_eq!(wire.response_read().await?.ready_status(), b'T');
    let read = wire.response_read().await?;
    assert_eq!(read.data_row_count(), 1);
    assert_eq!(read.ready_status(), b'T');
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(
        delta.queries_cache_hit, 0,
        "SERIALIZABLE block must forward"
    );
    assert_eq!(delta.txn_forward_isolation_strict, 1);
    wire.query("ROLLBACK").await?;
    Ok(())
}

/// `SET TRANSACTION` outside a block is a no-op at origin (a warning); it must
/// not install a level for the next block.
#[tokio::test]
async fn test_set_transaction_outside_block_is_ignored() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    ctx.simple_query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .await?;
    ctx.simple_query("BEGIN").await?;
    let before = ctx.metrics().await?;
    ctx.simple_query(READ_ONE).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.txn_served, 1, "the block starts READ COMMITTED");
    ctx.simple_query("COMMIT").await?;
    Ok(())
}

/// Pipelined `BEGIN; SET default_transaction_isolation; ROLLBACK`: the SET is
/// forwarded before BEGIN's ReadyForQuery arrives, yet it belongs to the block
/// and reverts with it, so the default must be re-probed.
#[tokio::test]
async fn test_pipelined_begin_set_default_rollback_reprobes() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    let mut wire = WireClient::connect(ctx.cache_port).await?;
    let before = ctx.metrics().await?;
    wire.query_send("BEGIN").await?;
    wire.query_send("SET default_transaction_isolation = 'serializable'")
        .await?;
    wire.query_send("ROLLBACK").await?;
    for _ in 0..3 {
        wire.response_read().await?;
    }
    wire.query("BEGIN").await?;
    let read = wire.query(READ_ONE).await?;
    assert_eq!(read.data_row_count(), 1);
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert!(
        delta.conn_settings_probes >= 1,
        "default re-probed after rollback"
    );
    assert_eq!(
        delta.txn_served, 1,
        "the reverted default is READ COMMITTED"
    );
    wire.query("COMMIT").await?;
    Ok(())
}

/// No isolation probe is injected while a block is open, so a failed block
/// whose default became unknown (a `set_config` call) cannot loop probes
/// against origin; the probe fires once the block ends.
#[tokio::test]
async fn test_failed_block_does_not_probe_repeatedly() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    ctx.simple_query("BEGIN").await?;
    ctx.simple_query("SELECT set_config('app.tenant', 'x', false)")
        .await?;
    let _ = ctx.simple_query("SELECT 1/0").await;
    let before = ctx.metrics().await?;
    tokio::time::sleep(std::time::Duration::from_millis(700)).await;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.conn_settings_probes, 0, "no probe inside a block");

    ctx.simple_query("ROLLBACK").await?;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert!(
        delta.conn_settings_probes <= 1,
        "one probe after the block ends, got {}",
        delta.conn_settings_probes
    );
    Ok(())
}

/// A serve that fails after bytes reached the client inside a block cannot
/// be reconciled with a ReadyForQuery: the connection closes and origin
/// rolls the block back, so the block's earlier write never commits.
#[tokio::test]
async fn test_serve_failure_inside_block_closes_connection_and_rolls_back() -> Result<(), Error> {
    let mut ctx =
        TestContext::setup_fault(&[RAW_ON, ("PGCACHE_FAULT_MIDSTREAM_SERVES", "1")]).await?;
    ctx.query(TABLE_SQL, &[]).await?;
    ctx.simple_query(SEED_SQL).await?;
    ctx.cache_settle().await?;
    // Register without a hit: the fault must strike the in-block serve.
    let _ = ctx.simple_query(READ_ONE).await?;
    ctx.cache_settle().await?;

    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN").await?;
    wire.query("UPDATE txn_items SET v = 99 WHERE id = 2")
        .await?;
    let before = ctx.metrics().await?;
    wire.query_send(READ_ONE).await?;
    assert!(
        wire.response_read().await.is_err(),
        "the connection must close without a ReadyForQuery"
    );
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_error, 1);

    let rows = ctx
        .origin_query("SELECT v FROM txn_items WHERE id = 2", &[])
        .await?;
    assert_eq!(
        rows[0].get::<_, i32>(0),
        20,
        "the block must have rolled back"
    );
    Ok(())
}

/// A block that starts while the session's isolation default is unknown has
/// its own level read from origin (PGC-683). A read written behind the
/// `BEGIN` is queued before that probe goes out, and waits for its answer
/// rather than being forwarded.
#[tokio::test]
async fn test_read_queued_behind_a_block_of_unknown_level_waits_for_the_level() -> Result<(), Error>
{
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("SELECT 1").await?;
    let before = ctx.metrics().await?;
    wire.messages_write(&[
        query_message_build("SET default_transaction_isolation = 'read committed'")?,
        query_message_build("BEGIN")?,
        query_message_build(READ_ONE)?,
        query_message_build("COMMIT")?,
    ])
    .await?;

    assert_eq!(wire.response_read().await?.command_tags(), ["SET"]);
    assert_eq!(wire.response_read().await?.ready_status(), b'T');
    let read = wire.response_read().await?;
    assert_eq!(read.first_value().as_deref(), Some("10"));
    assert_eq!(read.ready_status(), b'T');
    assert_eq!(wire.response_read().await?.ready_status(), b'I');

    let delta = metrics_delta(&before, &ctx.metrics_after_outcomes(&before, 1).await?);
    assert_eq!(delta.txn_forward_isolation_unknown, 0);
    assert_eq!(delta.txn_served, 1);
    Ok(())
}

/// A `SET` of the isolation default and the `BEGIN` behind it in one write:
/// the block starts before the default can be re-read, and its own level is
/// read instead (PGC-683).
#[tokio::test]
async fn test_block_begun_in_the_same_write_as_a_default_change_serves_its_reads()
-> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("SELECT 1").await?;
    let before = ctx.metrics().await?;
    wire.messages_write(&[
        query_message_build("SET default_transaction_isolation = 'read committed'")?,
        query_message_build("BEGIN")?,
    ])
    .await?;
    assert_eq!(wire.response_read().await?.command_tags(), ["SET"]);
    assert_eq!(wire.response_read().await?.ready_status(), b'T');

    let read = wire.query(READ_ONE).await?;
    assert_eq!(read.first_value().as_deref(), Some("10"));
    let delta = metrics_delta(&before, &ctx.metrics_after_outcomes(&before, 1).await?);
    assert_eq!(delta.txn_forward_isolation_unknown, 0);
    assert_eq!(delta.txn_served, 1);
    assert_eq!(wire.query("COMMIT").await?.ready_status(), b'I');
    Ok(())
}

/// The level read for a block of unknown level is the block's own: one that
/// started at REPEATABLE READ forwards its reads. `set_config` leaves the
/// proxy without the default it set.
#[tokio::test]
async fn test_block_of_unknown_level_read_as_repeatable_read_forwards() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("SELECT 1").await?;
    let before = ctx.metrics().await?;
    wire.messages_write(&[
        query_message_build(
            "SELECT set_config('default_transaction_isolation', 'repeatable read', false)",
        )?,
        query_message_build("BEGIN")?,
    ])
    .await?;
    assert_eq!(wire.response_read().await?.command_tags(), ["SELECT 1"]);
    assert_eq!(wire.response_read().await?.ready_status(), b'T');

    let read = wire.query(READ_ONE).await?;
    assert_eq!(read.first_value().as_deref(), Some("10"));
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_hit, 0);
    assert_eq!(delta.txn_forward_isolation_unknown, 0);
    assert_eq!(delta.txn_forward_isolation_strict, 1);
    assert_eq!(wire.query("COMMIT").await?.ready_status(), b'I');
    Ok(())
}

/// Reading a block's level takes no snapshot, so a `SET TRANSACTION` the
/// client sends afterwards still succeeds on origin, and it tightens the
/// level the probe established.
#[tokio::test]
async fn test_set_transaction_after_the_block_level_probe_succeeds_and_tightens()
-> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;

    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("SELECT 1").await?;
    wire.messages_write(&[
        query_message_build("SET default_transaction_isolation = 'read committed'")?,
        query_message_build("BEGIN")?,
    ])
    .await?;
    assert_eq!(wire.response_read().await?.command_tags(), ["SET"]);
    assert_eq!(wire.response_read().await?.ready_status(), b'T');

    let before = ctx.metrics().await?;
    let set = wire
        .query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .await?;
    assert_eq!(set.error_sqlstate(), None);
    assert_eq!(set.command_tags(), ["SET"]);
    let level = wire.query("SHOW transaction_isolation").await?;
    assert_eq!(level.first_value().as_deref(), Some("serializable"));

    let read = wire.query(READ_ONE).await?;
    assert_eq!(read.first_value().as_deref(), Some("10"));
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_hit, 0);
    assert_eq!(delta.txn_forward_isolation_strict, 1);
    assert_eq!(wire.query("COMMIT").await?.ready_status(), b'I');
    Ok(())
}

// --- A BEGIN is settled by the reply to its own request (PGC-688) ---

/// A Parse, Bind and Execute of `sql` on the unnamed statement and portal.
fn statement_run_frames(sql: &str) -> Result<Vec<Vec<u8>>, Error> {
    Ok(vec![
        parse_message_build("", sql, &[])?,
        bind_message_build("", &[], &[], &[])?,
        execute_message_build()?,
    ])
}

/// How many commit-LSN probes follow one write on `wire` once it is idle:
/// one, unless the proxy believes a block is opening.
async fn write_probe_count(ctx: &mut TestContext, wire: &mut WireClient) -> Result<u64, Error> {
    let before = ctx.metrics().await?;
    let write = wire
        .query("UPDATE txn_items SET v = v WHERE id = 3")
        .await?;
    assert_eq!(write.ready_status(), b'I');
    // The probe goes out at the write's ReadyForQuery; a second request's
    // reply is behind the probe's on the wire.
    wire.query("SELECT 1").await?;
    Ok(metrics_delta(&before, &ctx.metrics().await?).raw_probes)
}

/// A `BEGIN` that opens no block (origin warns: one is open already) is
/// settled by its own ReadyForQuery, so writes after the block ends are
/// still stamped.
#[tokio::test]
async fn test_begin_inside_a_block_does_not_leave_a_block_expected() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN").await?;
    assert_eq!(wire.query("BEGIN").await?.ready_status(), b'T');
    wire.query("COMMIT").await?;
    assert_eq!(write_probe_count(&mut ctx, &mut wire).await?, 1);
    Ok(())
}

/// The same for a `BEGIN` origin refuses in a failed block.
#[tokio::test]
async fn test_begin_refused_in_a_failed_block_does_not_leave_a_block_expected() -> Result<(), Error>
{
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN").await?;
    wire.query("SELECT 1/0").await?;
    assert_eq!(wire.query("BEGIN").await?.ready_status(), b'E');
    wire.query("ROLLBACK").await?;
    assert_eq!(write_probe_count(&mut ctx, &mut wire).await?, 1);
    Ok(())
}

/// The same for a block opened and closed inside one Sync-ended group: its
/// ReadyForQuery reports idle before and after.
#[tokio::test]
async fn test_block_begun_and_ended_in_one_group_does_not_leave_a_block_expected()
-> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    let mut frames = statement_run_frames("BEGIN")?;
    frames.extend(statement_run_frames("SELECT 1")?);
    frames.extend(statement_run_frames("COMMIT")?);
    frames.push(sync_message_build()?);
    assert_eq!(wire.messages_send(&frames).await?.ready_status(), b'I');
    assert_eq!(write_probe_count(&mut ctx, &mut wire).await?, 1);
    Ok(())
}

/// The same for `COMMIT AND CHAIN`, which opens the next block from inside
/// one.
#[tokio::test]
async fn test_commit_and_chain_does_not_leave_a_block_expected() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN").await?;
    assert_eq!(wire.query("COMMIT AND CHAIN").await?.ready_status(), b'T');
    wire.query("COMMIT").await?;
    assert_eq!(write_probe_count(&mut ctx, &mut wire).await?, 1);
    Ok(())
}

/// The same for a `BEGIN` origin skips behind a frame of its group that
/// failed.
#[tokio::test]
async fn test_begin_skipped_behind_a_failed_frame_does_not_leave_a_block_expected()
-> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    let mut frames = vec![
        bind_message_build("missing", &[], &[], &[])?,
        execute_message_build()?,
    ];
    frames.extend(statement_run_frames("BEGIN")?);
    frames.push(sync_message_build()?);
    let reply = wire.messages_send(&frames).await?;
    assert_eq!(reply.tags(), ['E', 'Z']);
    assert_eq!(reply.ready_status(), b'I');
    assert_eq!(write_probe_count(&mut ctx, &mut wire).await?, 1);
    Ok(())
}

// --- A block's level comes from the reply to its own BEGIN (PGC-690) ---

/// Read `READ_ONE` on `wire` inside the open block and require that it was
/// forwarded because the block is stricter than READ COMMITTED.
async fn assert_block_read_forwards_strict(
    ctx: &mut TestContext,
    wire: &mut WireClient,
) -> Result<(), Error> {
    let level = wire.query("SHOW transaction_isolation").await?;
    assert_eq!(level.first_value().as_deref(), Some("repeatable read"));
    let before = ctx.metrics().await?;
    let read = wire.query(READ_ONE).await?;
    assert_eq!(read.ready_status(), b'T');
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_hit, 0, "REPEATABLE READ must forward");
    assert_eq!(delta.txn_forward_isolation_strict, 1);
    Ok(())
}

/// Read `READ_ONE` on `wire` inside the open READ COMMITTED block and
/// require that the cache served it.
async fn assert_block_read_served(
    ctx: &mut TestContext,
    wire: &mut WireClient,
) -> Result<(), Error> {
    let before = ctx.metrics().await?;
    let read = wire.query(READ_ONE).await?;
    assert_eq!(read.ready_status(), b'T');
    let delta = metrics_delta(&before, &ctx.metrics_after_outcomes(&before, 1).await?);
    assert_eq!(delta.txn_served, 1);
    Ok(())
}

/// A `SET TRANSACTION` sent in the same write as its `BEGIN` is forwarded
/// before the block is reported open: the level is still the block's.
#[tokio::test]
async fn test_set_transaction_pipelined_behind_its_begin_tightens_the_block() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query_send("BEGIN").await?;
    wire.query_send("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await?;
    assert_eq!(wire.response_read().await?.ready_status(), b'T');
    assert_eq!(wire.response_read().await?.ready_status(), b'T');
    assert_block_read_forwards_strict(&mut ctx, &mut wire).await?;
    wire.query("ROLLBACK").await?;
    Ok(())
}

/// With two blocks opened in one write, each `BEGIN`'s level goes to the
/// block that `BEGIN` opens, not to the first block reported.
#[tokio::test]
async fn test_level_of_a_second_pipelined_begin_goes_to_the_second_block() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query_send("BEGIN").await?;
    wire.query_send("COMMIT").await?;
    wire.query_send("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await?;
    assert_eq!(wire.response_read().await?.ready_status(), b'T');
    assert_eq!(wire.response_read().await?.ready_status(), b'I');
    assert_eq!(wire.response_read().await?.ready_status(), b'T');
    assert_block_read_forwards_strict(&mut ctx, &mut wire).await?;
    wire.query("ROLLBACK").await?;
    Ok(())
}

/// A block ended and the next begun inside one Sync-ended group: the status
/// is in-block before and after, and the new block's level still applies.
#[tokio::test]
async fn test_level_of_a_block_begun_in_the_group_that_ends_the_last_applies() -> Result<(), Error>
{
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN").await?;
    let mut frames = statement_run_frames("COMMIT")?;
    frames.extend(statement_run_frames(
        "BEGIN ISOLATION LEVEL REPEATABLE READ",
    )?);
    frames.push(sync_message_build()?);
    assert_eq!(wire.messages_send(&frames).await?.ready_status(), b'T');
    assert_block_read_forwards_strict(&mut ctx, &mut wire).await?;
    wire.query("ROLLBACK").await?;
    Ok(())
}

/// A `BEGIN` with a level inside a block that has run no query: origin
/// warns and applies the level.
#[tokio::test]
async fn test_level_of_a_begin_inside_a_block_applies() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN").await?;
    let nested = wire.query("BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    assert_eq!(nested.ready_status(), b'T');
    assert_block_read_forwards_strict(&mut ctx, &mut wire).await?;
    wire.query("ROLLBACK").await?;
    Ok(())
}

/// The level of a `BEGIN` origin refused opens no block and does not reach
/// the next one.
#[tokio::test]
async fn test_level_of_a_refused_begin_does_not_reach_the_next_block() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN").await?;
    wire.query("SELECT 1/0").await?;
    let refused = wire.query("BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    assert_eq!(refused.ready_status(), b'E');
    wire.query("ROLLBACK").await?;
    wire.query("BEGIN").await?;
    assert_block_read_served(&mut ctx, &mut wire).await?;
    wire.query("ROLLBACK").await?;
    Ok(())
}

/// `COMMIT AND CHAIN` opens the next block at the level of the one it ends,
/// strict or not.
#[tokio::test]
async fn test_chained_block_keeps_the_level_of_the_block_it_follows() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN").await?;
    assert_eq!(wire.query("COMMIT AND CHAIN").await?.ready_status(), b'T');
    assert_block_read_served(&mut ctx, &mut wire).await?;
    wire.query("COMMIT").await?;

    wire.query("BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    assert_eq!(wire.query("COMMIT AND CHAIN").await?.ready_status(), b'T');
    assert_block_read_forwards_strict(&mut ctx, &mut wire).await?;
    wire.query("ROLLBACK").await?;
    Ok(())
}

/// A plain `BEGIN` answered inside a block does not say what the open block
/// runs at (it may be a new block after a `COMMIT` in the same group): the
/// proxy asks origin, and serves once it knows.
#[tokio::test]
async fn test_block_whose_begin_does_not_settle_its_level_is_read_and_served() -> Result<(), Error>
{
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query("BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    let mut frames = statement_run_frames("COMMIT")?;
    frames.extend(statement_run_frames("BEGIN")?);
    frames.push(sync_message_build()?);
    assert_eq!(wire.messages_send(&frames).await?.ready_status(), b'T');
    assert_block_read_served(&mut ctx, &mut wire).await?;
    wire.query("ROLLBACK").await?;
    Ok(())
}

/// Open a block on a fresh connection to the proxy that has already read
/// `READ_ONE` from the cache.
async fn block_open(ctx: &mut TestContext, begin: &str) -> Result<WireClient, Error> {
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query(READ_ONE).await?;
    let begun = wire.query(begin).await?;
    assert_eq!(begun.ready_status(), b'T');
    Ok(wire)
}

/// Leave a tracked setting unknown inside the open block, and return once
/// origin has answered a statement behind any probe that followed it.
async fn block_setting_reset(wire: &mut WireClient) -> Result<(), Error> {
    wire.query("RESET bytea_output").await?;
    let shown = wire.query("SHOW bytea_output").await?;
    assert_eq!(shown.first_value().as_deref(), Some("hex"));
    Ok(())
}

/// (PGC-686) A setting left unknown in a block that has run no query is not
/// probed for there: the probe's `SELECT` would take the block's snapshot,
/// and origin then refuses the `SET TRANSACTION` the client sends next.
#[tokio::test]
async fn test_set_transaction_follows_a_settings_change_in_a_block_with_no_query()
-> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = block_open(&mut ctx, "BEGIN").await?;

    let before = ctx.metrics().await?;
    block_setting_reset(&mut wire).await?;
    let set = wire
        .query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await?;
    assert_eq!(set.error_sqlstate(), None);
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.conn_settings_probes, 0, "no probe ahead of a query");

    let level = wire.query("SHOW transaction_isolation").await?;
    assert_eq!(level.first_value().as_deref(), Some("repeatable read"));
    let before = ctx.metrics().await?;
    let read = wire.query(READ_ONE).await?;
    assert_eq!(read.first_value().as_deref(), Some("10"));
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_hit, 0, "REPEATABLE READ must forward");
    wire.query("COMMIT").await?;
    Ok(())
}

/// (PGC-686) The same when the change and the `BEGIN` arrive in one write:
/// the change is answered outside the block, the probe is due inside it.
#[tokio::test]
async fn test_set_transaction_follows_a_settings_change_pipelined_with_its_begin()
-> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = WireClient::connect(ctx.cache_port).await?;
    wire.query(READ_ONE).await?;

    wire.query_send("RESET bytea_output").await?;
    wire.query_send("BEGIN").await?;
    wire.response_read().await?;
    let begun = wire.response_read().await?;
    assert_eq!(begun.ready_status(), b'T');
    wire.query("SHOW bytea_output").await?;
    let set = wire
        .query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .await?;
    assert_eq!(set.error_sqlstate(), None);
    wire.query("COMMIT").await?;
    Ok(())
}

/// (PGC-686) A REPEATABLE READ block takes its snapshot at the client's
/// first query, not at a probe ahead of it: a row committed in between is
/// visible to the block.
#[tokio::test]
async fn test_repeatable_read_block_sees_a_row_committed_before_its_first_query()
-> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = block_open(&mut ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;

    block_setting_reset(&mut wire).await?;
    ctx.origin
        .batch_execute("INSERT INTO txn_items VALUES (4, 40)")
        .await
        .map_err(Error::other)?;
    let count = wire.query("SELECT count(*) FROM txn_items").await?;
    assert_eq!(count.first_value().as_deref(), Some("4"));
    wire.query("COMMIT").await?;
    Ok(())
}

/// (PGC-686) A cached read is the client's own first query: the held probe
/// goes out ahead of it and the read is served, as when nothing was held.
#[tokio::test]
async fn test_settings_probe_goes_out_with_the_first_cached_read_of_its_block() -> Result<(), Error>
{
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = block_open(&mut ctx, "BEGIN").await?;

    let before = ctx.metrics().await?;
    block_setting_reset(&mut wire).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.conn_settings_probes, 0, "no probe ahead of a query");

    assert_block_read_served(&mut ctx, &mut wire).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.conn_settings_probes, 1);
    wire.query("COMMIT").await?;
    Ok(())
}

/// (PGC-686) A query the proxy forwards releases the held probe when origin
/// completes it; the read behind it is served.
#[tokio::test]
async fn test_settings_probe_follows_the_first_forwarded_query_of_its_block() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = block_open(&mut ctx, "BEGIN").await?;

    let before = ctx.metrics().await?;
    block_setting_reset(&mut wire).await?;
    wire.query("SELECT 1").await?;
    wire.query("SHOW bytea_output").await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.conn_settings_probes, 1);
    assert_block_read_served(&mut ctx, &mut wire).await?;
    wire.query("COMMIT").await?;
    Ok(())
}

/// (PGC-686) A block that has already run a query is probed at once, as
/// before: its next read is served.
#[tokio::test]
async fn test_settings_probe_is_sent_at_once_in_a_block_that_has_run_a_query() -> Result<(), Error>
{
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let mut wire = block_open(&mut ctx, "BEGIN").await?;
    wire.query("SELECT 1").await?;

    let before = ctx.metrics().await?;
    block_setting_reset(&mut wire).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.conn_settings_probes, 1);
    assert_block_read_served(&mut ctx, &mut wire).await?;
    wire.query("COMMIT").await?;
    Ok(())
}

/// (PGC-686) A transaction that follows another without the connection
/// going idle starts with no snapshot, however the boundary is sent: as
/// `AND CHAIN`, as a `COMMIT` and a `BEGIN` in one Query, or in a text the
/// proxy cannot read (a LATIN1 byte, which origin takes under that client
/// encoding).
#[tokio::test]
async fn test_block_that_follows_another_starts_with_no_snapshot() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    seed_and_register(&mut ctx, READ_ONE).await?;
    let boundaries: [&[u8]; 3] = [
        b"COMMIT AND CHAIN",
        b"COMMIT; BEGIN",
        b"COMMIT; BEGIN /* \xe9 */",
    ];
    for boundary in boundaries {
        let label = String::from_utf8_lossy(boundary);
        let mut wire = block_open(&mut ctx, "BEGIN").await?;
        wire.query("SET client_encoding = 'LATIN1'").await?;
        wire.query("SELECT 1").await?;
        wire.messages_write(&[query_bytes_message_build(boundary)?])
            .await?;
        let next = wire.response_read().await?;
        assert_eq!(next.ready_status(), b'T', "{label}");
        block_setting_reset(&mut wire).await?;
        let set = wire
            .query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .await?;
        assert_eq!(set.error_sqlstate(), None, "{label}");
        wire.query("COMMIT").await?;
    }
    Ok(())
}

/// (PGC-686) The list the proxy holds the probe on, against origin itself:
/// a statement whose completion tag is read as proof of a snapshot does take
/// one (origin refuses `SET TRANSACTION` after it), and the statements a
/// client may run ahead of `SET TRANSACTION` complete under other tags.
#[tokio::test]
async fn test_completion_tags_read_as_a_snapshot_match_origin() -> Result<(), Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    ctx.query(TABLE_SQL, &[]).await?;
    let origin_port = ctx.dbs.origin.db_port();
    let cases = [
        ("SELECT 1", "SELECT", true),
        ("VALUES (1)", "SELECT", true),
        ("CREATE TABLE txn_copy AS SELECT 1 AS a", "SELECT", true),
        ("INSERT INTO txn_items VALUES (9, 90)", "INSERT", true),
        ("UPDATE txn_items SET v = v", "UPDATE", true),
        ("DELETE FROM txn_items WHERE id = 99", "DELETE", true),
        (
            "MERGE INTO txn_items t USING (SELECT 1 AS id) s ON t.id = s.id \
             WHEN MATCHED THEN DO NOTHING",
            "MERGE",
            true,
        ),
        ("COPY txn_items TO STDOUT", "COPY", true),
        ("SET bytea_output = 'hex'", "SET", false),
        ("SET LOCAL bytea_output = 'hex'", "SET", false),
        ("RESET bytea_output", "RESET", false),
        ("SHOW bytea_output", "SHOW", false),
        ("LOCK TABLE txn_items", "LOCK", false),
    ];
    for (sql, verb, takes_snapshot) in cases {
        let mut origin = WireClient::connect(origin_port).await?;
        origin.query("BEGIN").await?;
        let ran = origin.query(sql).await?;
        let tags = ran.command_tags();
        assert_eq!(
            tags.first().and_then(|tag| tag.split(' ').next()),
            Some(verb),
            "{sql}"
        );
        let set = origin
            .query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .await?;
        let refused = set.error_sqlstate().as_deref() == Some("25001");
        assert_eq!(refused, takes_snapshot, "{sql}");
    }
    Ok(())
}
