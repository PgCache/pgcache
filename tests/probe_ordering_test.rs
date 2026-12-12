//! Probe replies must never be mistaken for a client statement's response.
//!
//! pgcache injects probes (the batched session-settings sample and
//! `pg_current_wal_insert_lsn()`) on the origin socket and swallows their
//! replies. In 0.7.0 a probe's intercept swallowed whatever came back next,
//! so a client statement in flight at the injection point lost its response
//! and was answered with the probe's own rows ("read committed", the first
//! statement of most fresh connections on PG 17 and earlier). A probe now
//! holds a position in origin's reply order, and waits until origin has
//! answered every client request written so far (PGC-682).
//!
//! Pipelining puts a client statement in flight at the point a probe is
//! called for, so these tests cover the wait: the statement gets its own
//! response, and the probe still goes out once it is answered. A statement
//! that arrives behind a probe already written is routed by position, which
//! the exchange queue's unit tests cover.

use std::io::Error;

use crate::util::{
    TestContext, WireClient, assert_cache_hit, assert_cache_miss, flush_message_build,
    metrics_delta, parse_message_build, query_message_build,
};

mod util;

const TABLE_SQL: &str = "CREATE TABLE startup_items (id int primary key, v int)";
const SEED_SQL: &str = "INSERT INTO startup_items VALUES (1, 10), (2, 20)";
const READ_ONE: &str = "SELECT v FROM startup_items WHERE id = 1";

/// Open a fresh connection with `sql` pipelined behind the startup message and
/// return that statement's response.
async fn first_statement(
    ctx: &TestContext,
    sql: &str,
) -> Result<(WireClient, util::WireResponse), Error> {
    let (client, response) = WireClient::connect_pipelined(ctx.cache_port, Some(sql)).await?;
    response
        .map(|r| (client, r))
        .ok_or_else(|| Error::other("no response to the pipelined first query"))
}

/// A forwarded read pipelined behind startup is answered with its own rows,
/// and the connection is healthy afterwards.
#[tokio::test]
async fn test_first_statement_pipelined_behind_startup_gets_its_own_result() -> Result<(), Error> {
    let ctx = TestContext::setup().await?;

    let (mut client, response) = first_statement(&ctx, "SELECT 42 AS answer").await?;
    assert_eq!(response.command_tags(), ["SELECT 1"]);
    assert_eq!(response.first_value().as_deref(), Some("42"));
    assert_eq!(response.ready_status(), b'I');

    let next = client.query("SELECT 7").await?;
    assert_eq!(next.first_value().as_deref(), Some("7"));
    Ok(())
}

/// An uncacheable read (`now()`) as the first statement.
#[tokio::test]
async fn test_first_statement_uncacheable_select_pipelined_behind_startup() -> Result<(), Error> {
    let ctx = TestContext::setup().await?;

    let (_client, response) = first_statement(&ctx, "SELECT extract(year FROM now())::int").await?;
    assert_eq!(response.command_tags(), ["SELECT 1"]);
    let year: i32 = response
        .first_value()
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| {
            Error::other(format!("expected a year, got {:?}", response.first_value()))
        })?;
    assert!(year >= 2026, "year {year}");
    Ok(())
}

/// A write as the first statement: it runs on origin, and the client must see
/// its command tag rather than a probe's rows.
#[tokio::test]
async fn test_first_statement_write_pipelined_behind_startup_reports_command_tag()
-> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(TABLE_SQL, &[]).await?;
    ctx.simple_query(SEED_SQL).await?;

    let (_client, response) =
        first_statement(&ctx, "UPDATE startup_items SET v = 11 WHERE id = 1").await?;
    assert_eq!(response.command_tags(), ["UPDATE 1"]);
    assert_eq!(response.data_row_count(), 0);
    assert_eq!(response.ready_status(), b'I');

    let rows = ctx
        .origin_query("SELECT v FROM startup_items WHERE id = 1", &[])
        .await?;
    assert_eq!(rows[0].get::<_, i32>(0), 11);
    Ok(())
}

/// A cached read as the first statement: served from cache, after the startup
/// response and with the right rows.
#[tokio::test]
async fn test_first_statement_cached_read_pipelined_behind_startup() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(TABLE_SQL, &[]).await?;
    ctx.simple_query(SEED_SQL).await?;
    ctx.cache_settle().await?;

    let m = ctx.metrics().await?;
    ctx.simple_query(READ_ONE).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;
    ctx.simple_query(READ_ONE).await?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    let (mut client, response) = first_statement(&ctx, READ_ONE).await?;
    assert_eq!(response.command_tags(), ["SELECT 1"]);
    assert_eq!(response.first_value().as_deref(), Some("10"));
    let _ = assert_cache_hit(&mut ctx, m).await?;

    let next = client.query(READ_ONE).await?;
    assert_eq!(next.first_value().as_deref(), Some("10"));
    Ok(())
}

/// A statement that makes the isolation default unknown calls for a re-probe.
/// A statement pipelined behind it is in flight at its ReadyForQuery: it
/// gets its own response, and the re-probe goes out once it is answered.
#[tokio::test]
async fn test_isolation_reprobe_with_pipelined_statement_behind_it() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let before = ctx.metrics().await?;
    client
        .query_send("SET default_transaction_isolation = 'read committed'")
        .await?;
    client.query_send("SELECT 42 AS answer").await?;

    let set = client.response_read().await?;
    assert_eq!(set.command_tags(), ["SET"]);
    let select = client.response_read().await?;
    assert_eq!(select.command_tags(), ["SELECT 1"]);
    assert_eq!(select.first_value().as_deref(), Some("42"));

    // The re-probe did fire (and its reply went nowhere the client could see).
    let next = client.query("SELECT 7").await?;
    assert_eq!(next.first_value().as_deref(), Some("7"));
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert!(
        delta.conn_settings_probes >= 1,
        "expected a re-probe after SET default_transaction_isolation, got {}",
        delta.conn_settings_probes
    );
    Ok(())
}

/// A probe waits until origin has answered every client request written so
/// far (PGC-682), and a cached read behind them still gets it: the settings
/// probe the `RESET` calls for (origin reports no new value for
/// `bytea_output`) goes out at the write's ReadyForQuery, ahead of the
/// read's dispatch, so the read is answered from the cache.
#[tokio::test]
async fn test_cached_read_behind_pipelined_requests_is_served_after_the_held_probe()
-> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(TABLE_SQL, &[]).await?;
    ctx.simple_query(SEED_SQL).await?;
    ctx.query("CREATE TABLE startup_other (id int primary key)", &[])
        .await?;
    ctx.cache_settle().await?;

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let m = ctx.metrics().await?;
    client.query(READ_ONE).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;

    client.query_send("RESET bytea_output").await?;
    client
        .query_send("INSERT INTO startup_other VALUES (1)")
        .await?;
    client.query_send(READ_ONE).await?;

    assert_eq!(client.response_read().await?.command_tags(), ["RESET"]);
    assert_eq!(client.response_read().await?.command_tags(), ["INSERT 0 1"]);
    let read = client.response_read().await?;
    assert_eq!(read.first_value().as_deref(), Some("10"));
    let after = assert_cache_hit(&mut ctx, m.clone()).await?;
    let delta = metrics_delta(&m, &after);
    assert!(
        delta.conn_settings_probes >= 1,
        "the RESET is followed by a settings probe"
    );
    Ok(())
}

/// A probe held behind a Parse the proxy ended with a Sync of its own goes
/// out at that Sync's ReadyForQuery, which the client never sees: the read
/// that follows finds the settings sampled and is answered from the cache.
#[tokio::test]
async fn test_probe_held_behind_the_proxys_own_sync_is_sent_at_its_ready_for_query()
-> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(TABLE_SQL, &[]).await?;
    ctx.simple_query(SEED_SQL).await?;
    ctx.cache_settle().await?;

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let m = ctx.metrics().await?;
    client.query(READ_ONE).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;

    // The Parse and Flush go to origin with a Sync of the proxy's own, in
    // flight at the RESET's ReadyForQuery.
    client
        .messages_write(&[
            query_message_build("RESET bytea_output")?,
            parse_message_build("by_id", "SELECT v FROM startup_items WHERE id = $1", &[])?,
            flush_message_build()?,
        ])
        .await?;
    assert_eq!(client.response_read().await?.command_tags(), ["RESET"]);
    assert_eq!(client.message_read().await?.tag, b'1');

    let read = client.query(READ_ONE).await?;
    assert_eq!(read.first_value().as_deref(), Some("10"));
    assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}
