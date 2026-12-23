//! An Execute with a row limit, answered from the cache.
//!
//! Outside a transaction block the Sync ends the portal, so the cache can
//! answer the first rows: it sends at most the limit, then PortalSuspended
//! when it sent that many (as origin does, whether or not rows remain) or
//! CommandComplete when it sent fewer. Inside a block the
//! portal outlives the Sync and the rest could be asked for later, so the
//! cache keeps the result and answers the later Executes from it (ADR-076).
//! Each case is replayed against origin and through the proxy, and
//! the two must answer alike.
//!
//! A response is written as its message tags, the SQLSTATE of its error and
//! the first column of its rows: `12DsZ[1]` is ParseComplete, BindComplete,
//! a DataRow holding `1`, PortalSuspended, ReadyForQuery.

#![cfg(feature = "fault-injection")]

use std::io::Error;

use crate::util::{
    MetricsSnapshot, Request, Step, TestContext, WireClient, bind_message_build, connect_cache_db,
    describe_message_build, execute_portal_message_build, metrics_delta, parse_message_build,
    query_message_build, steps_replay, sync_message_build,
};

mod util;

const RAW_ON: (&str, &str) = ("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "0");
const READ: &str = "select id from rl_items where id >= $1 order by id";

/// Parse `READ` as the unnamed statement.
fn parse() -> Result<Vec<u8>, Error> {
    parse_message_build("", READ, &[23])
}

/// Bind the unnamed statement to rows from `from` on.
fn bind(from: &[u8]) -> Result<Vec<u8>, Error> {
    bind_message_build("", &[], &[from], &[])
}

/// Run the unnamed portal for at most `max_rows` rows (0 for all).
fn execute(max_rows: u32) -> Result<Vec<u8>, Error> {
    execute_portal_message_build("", max_rows)
}

/// Parse, bind rows from `from` on, and run them for at most `max_rows`.
fn read(from: &[u8], max_rows: u32) -> Result<Request, Error> {
    Ok(vec![
        parse()?,
        bind(from)?,
        execute(max_rows)?,
        sync_message_build()?,
    ])
}

fn query(sql: &str) -> Result<Request, Error> {
    Ok(vec![query_message_build(sql)?])
}

struct Case {
    label: &'static str,
    steps: Vec<Step>,
    /// What origin answers, one entry per request.
    expected: &'static [&'static str],
    /// The cache hits the proxy's answer counts.
    hits: u64,
}

/// A context over rows 1 to `rows` of `rl_items`, nothing cached.
async fn context_unread(rows: u32) -> Result<TestContext, Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    ctx.query("CREATE TABLE rl_items (id int primary key, name text)", &[])
        .await?;
    ctx.simple_query(&format!(
        "INSERT INTO rl_items SELECT n, 'item ' || n FROM generate_series(1, {rows}) n"
    ))
    .await?;
    ctx.cache_settle().await?;
    Ok(ctx)
}

/// A context whose cache holds `READ`, over rows 1 to 4.
async fn context() -> Result<TestContext, Error> {
    let mut ctx = context_unread(4).await?;
    request_warm(&mut ctx, &read(b"1", 0)?).await?;
    Ok(ctx)
}

/// Send `request` until the cache answers it.
async fn request_warm(ctx: &mut TestContext, request: &Request) -> Result<(), Error> {
    let mut warm = WireClient::connect(ctx.cache_port).await?;
    for _ in 0..40 {
        let before = ctx.metrics().await?;
        warm.messages_send(request).await?;
        let after = ctx.metrics_after_outcomes(&before, 1).await?;
        if after.queries_cache_hit > before.queries_cache_hit {
            return Ok(());
        }
        ctx.cache_settle().await?;
    }
    Err(Error::other("the read never served from cache"))
}

/// The ids of the rows the cache holds of `rl_items`.
async fn cached_ids(ctx: &TestContext) -> Result<Vec<i32>, Error> {
    let cache_db = connect_cache_db(&ctx.dbs).await?;
    let rows = cache_db
        .query("SELECT id FROM rl_items ORDER BY id", &[])
        .await
        .map_err(Error::other)?;
    Ok(rows.iter().map(|row| row.get(0)).collect())
}

/// Whether the cache answers `request`, sent once.
async fn request_hits(ctx: &mut TestContext, request: &Request) -> Result<bool, Error> {
    let mut client = WireClient::connect(ctx.cache_port).await?;
    let before = ctx.metrics().await?;
    client.messages_send(request).await?;
    Ok(hits_counted(ctx, &before, 1).await? == 1)
}

/// The cache hits recorded since `before`, once `hits` of them have been or
/// the wait runs out.
async fn hits_counted(
    ctx: &TestContext,
    before: &MetricsSnapshot,
    hits: u64,
) -> Result<u64, Error> {
    let after = ctx.metrics_after_outcomes(before, hits).await?;
    Ok(metrics_delta(before, &after).queries_cache_hit)
}

/// Replay every case against origin and through the proxy: origin answers
/// as the case expects, the proxy as origin does, with the hits expected.
async fn cases_assert(ctx: &mut TestContext, cases: &[Case]) -> Result<(), Error> {
    let mut failures = Vec::new();
    for case in cases {
        let origin = steps_replay(ctx.dbs.origin.db_port(), &case.steps).await?;
        let before = ctx.metrics().await?;
        let proxy = steps_replay(ctx.cache_port, &case.steps).await?;
        let hits = hits_counted(ctx, &before, case.hits).await?;
        if origin != case.expected {
            failures.push(format!(
                "{}: origin answered {origin:?}, expected {:?}",
                case.label, case.expected
            ));
        }
        if proxy != origin {
            failures.push(format!(
                "{}: origin answered {origin:?}, the proxy {proxy:?}",
                case.label
            ));
        }
        if hits != case.hits {
            failures.push(format!(
                "{}: {hits} cache hits, expected {}",
                case.label, case.hits
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// Outside a block the cache answers a row-limited Execute: the rows up to
/// the limit, then PortalSuspended if more remain.
#[tokio::test]
async fn test_row_limit_outside_a_block_is_served_from_cache() -> Result<(), Error> {
    let mut ctx = context().await?;
    let cases = [
        Case {
            label: "row limit below the row count",
            steps: vec![vec![read(b"1", 2)?]],
            expected: &["12DDsZ[1,2]"],
            hits: 1,
        },
        Case {
            label: "row limit equal to the row count",
            steps: vec![vec![read(b"3", 2)?]],
            expected: &["12DDsZ[3,4]"],
            hits: 1,
        },
        Case {
            label: "row limit above the row count",
            steps: vec![vec![read(b"1", 10)?]],
            expected: &["12DDDDCZ[1,2,3,4]"],
            hits: 1,
        },
        Case {
            label: "row limit of one row with no rows",
            steps: vec![vec![read(b"9", 1)?]],
            expected: &["12CZ"],
            hits: 1,
        },
        Case {
            label: "row limit with the portal described",
            steps: vec![vec![vec![
                parse()?,
                bind(b"1")?,
                describe_message_build(b'P', "")?,
                execute(1)?,
                sync_message_build()?,
            ]]],
            expected: &["12TDsZ[1]"],
            hits: 1,
        },
        Case {
            label: "two row-limited Executes in one group",
            steps: vec![vec![vec![
                parse()?,
                bind(b"1")?,
                execute(1)?,
                bind(b"3")?,
                execute(1)?,
                sync_message_build()?,
            ]]],
            expected: &["12Ds2DsZ[1,3]"],
            hits: 2,
        },
    ];
    cases_assert(&mut ctx, &cases).await
}

/// Outside a block the portal ends with the read, so a row-limited Execute
/// that registers its query loads the rows it reads and no more. A read of
/// more rows loads them, and a read to the end loads every row.
#[tokio::test]
async fn test_row_limit_outside_a_block_caps_what_the_cache_loads() -> Result<(), Error> {
    let mut ctx = context_unread(8).await?;

    request_warm(&mut ctx, &read(b"1", 2)?).await?;
    assert_eq!(cached_ids(&ctx).await?, [1, 2]);

    assert!(
        !request_hits(&mut ctx, &read(b"1", 3)?).await?,
        "a longer read goes to origin"
    );
    request_warm(&mut ctx, &read(b"1", 3)?).await?;
    assert_eq!(cached_ids(&ctx).await?, [1, 2, 3]);
    assert!(request_hits(&mut ctx, &read(b"1", 2)?).await?);

    assert!(
        !request_hits(&mut ctx, &read(b"1", 0)?).await?,
        "a read to the end goes to origin"
    );
    request_warm(&mut ctx, &read(b"1", 0)?).await?;
    assert_eq!(cached_ids(&ctx).await?, [1, 2, 3, 4, 5, 6, 7, 8]);
    Ok(())
}

/// A row limit above the row count loads every row, so a read to the end is
/// answered from what the first read loaded.
#[tokio::test]
async fn test_row_limit_above_the_row_count_loads_the_whole_result() -> Result<(), Error> {
    let mut ctx = context_unread(4).await?;

    request_warm(&mut ctx, &read(b"1", 10)?).await?;
    assert!(request_hits(&mut ctx, &read(b"1", 0)?).await?);
    assert!(request_hits(&mut ctx, &read(b"1", 20)?).await?);
    Ok(())
}

/// `sql` from row 1, run for two rows inside a block.
fn read_in_block(sql: &str) -> Result<Request, Error> {
    Ok(vec![
        query_message_build("begin")?,
        parse_message_build("", sql, &[23])?,
        bind(b"1")?,
        execute(2)?,
        sync_message_build()?,
        query_message_build("rollback")?,
    ])
}

/// Inside a block a row-limited Execute leaves its portal open, and the
/// portal can be read to its end. Over a total order the cache keeps four
/// pages of the result and leaves the rest to origin, so it loads those
/// rows and the one more that tells a longer result (ADR-077).
#[tokio::test]
async fn test_row_limit_inside_a_block_caps_what_the_cache_loads_at_the_rows_kept()
-> Result<(), Error> {
    let mut ctx = context_unread(20).await?;
    request_warm(&mut ctx, &read_in_block(READ)?).await?;
    assert_eq!(cached_ids(&ctx).await?, [1, 2, 3, 4, 5, 6, 7, 8, 9]);
    Ok(())
}

/// A result within the rows kept is loaded whole.
#[tokio::test]
async fn test_row_limit_inside_a_block_loads_the_whole_result() -> Result<(), Error> {
    let mut ctx = context_unread(8).await?;
    request_warm(&mut ctx, &read_in_block(READ)?).await?;
    assert_eq!(cached_ids(&ctx).await?, [1, 2, 3, 4, 5, 6, 7, 8]);
    Ok(())
}

/// Over an order that may leave rows tied the cache answers the whole
/// portal, so it loads every row.
#[tokio::test]
async fn test_row_limit_inside_a_block_over_tied_rows_loads_the_whole_result() -> Result<(), Error>
{
    let mut ctx = context_unread(20).await?;
    let read = "select id from rl_items where id >= $1 order by name";
    request_warm(&mut ctx, &read_in_block(read)?).await?;
    assert_eq!(cached_ids(&ctx).await?.len(), 20);
    Ok(())
}

/// A row-limited Execute read again and again is answered the same way once
/// the result is memoized.
#[tokio::test]
async fn test_row_limit_is_answered_alike_from_the_memo() -> Result<(), Error> {
    let mut ctx = context().await?;
    let steps: Vec<Step> = vec![vec![read(b"2", 2)?]];
    let origin = steps_replay(ctx.dbs.origin.db_port(), &steps).await?;
    assert_eq!(origin, ["12DDsZ[2,3]"]);
    let before = ctx.metrics().await?;
    for _ in 0..6 {
        let proxy = steps_replay(ctx.cache_port, &steps).await?;
        assert_eq!(proxy, origin, "the proxy answers as origin");
    }
    let after = ctx.metrics_after_outcomes(&before, 6).await?;
    let delta = metrics_delta(&before, &after);
    assert_eq!(delta.queries_cache_hit, 6, "every read is a cache hit");
    assert!(delta.cache_memo_hits > 0, "later reads are memo hits");
    Ok(())
}

/// Inside a block the portal outlives the Sync: the cache keeps the result
/// and answers the row-limited Execute and the rows that follow.
#[tokio::test]
async fn test_row_limit_inside_a_block_is_served_from_a_stored_portal() -> Result<(), Error> {
    let mut ctx = context().await?;
    let cases = [
        Case {
            label: "row limit, then the rest of the portal, in a block",
            steps: vec![
                vec![query("begin")?],
                vec![read(b"1", 1)?],
                vec![vec![execute(0)?, sync_message_build()?]],
                vec![query("commit")?],
            ],
            expected: &["CZ", "12DsZ[1]", "DDDCZ[2,3,4]", "CZ"],
            hits: 2,
        },
        Case {
            label: "row limit in the same write as the begin that opens the block",
            steps: vec![
                vec![query("begin")?, read(b"1", 1)?],
                vec![vec![execute(0)?, sync_message_build()?]],
                vec![query("commit")?],
            ],
            expected: &["CZ", "12DsZ[1]", "DDDCZ[2,3,4]", "CZ"],
            hits: 2,
        },
    ];
    cases_assert(&mut ctx, &cases).await
}
