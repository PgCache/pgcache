//! Portals the cache keeps (ADR-076): an Execute with a row limit inside a
//! transaction block, or a Bind that none of its unit's frames run, is
//! answered from the cache, which keeps the rest of the portal's result in a
//! snapshot table and answers the portal's later Executes, Describes and
//! Closes from it. Of a result the cache holds only the first rows of, or
//! one over the portal row cap, over a total order inside a block, the cache
//! stores the first rows and origin holds the portal for the rest (ADR-077).
//! Each case is replayed against origin and through the proxy, and the two
//! must answer alike, command tags included.
//!
//! A response is written as its message tags, the SQLSTATE of its error,
//! the first column of its rows and its command tags: `DDs[1,2]` is two
//! DataRows holding `1` and `2`, then PortalSuspended.

#![cfg(feature = "fault-injection")]

use std::io::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::util::{
    MetricsSnapshot, Request, Step, TestContext, WireClient, WireResponse,
    bind_portal_message_build, close_message_build, connect_cache_db, describe_message_build,
    execute_portal_message_build, flush_message_build, metrics_delta, parse_message_build,
    query_message_build, response_render, sync_message_build,
};

mod util;

const RAW_ON: (&str, &str) = ("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "0");
const READ: &str = "select id from sp_items where id >= $1 order by id";
const READ_DESCENDING: &str = "select id from sp_items where id >= $1 order by id desc";
/// Rows with the same name would tie, so the order is not known to be total.
const READ_BY_NAME: &str = "select id from sp_items where id >= $1 order by name";
const ROWS: i32 = 10;

/// Must match `cache::writer::core::fault::WRITER_DIE_SENTINEL`.
const WRITER_DIE_SENTINEL: &str = "__PGCACHE_WRITER_DIE__";

fn parse(statement: &str, sql: &str) -> Result<Vec<u8>, Error> {
    parse_message_build(statement, sql, &[23])
}

/// Bind `statement` to the portal called `portal`, over rows from `from` on.
fn bind(portal: &str, statement: &str, from: &[u8]) -> Result<Vec<u8>, Error> {
    bind_portal_message_build(portal, statement, &[], &[from], &[])
}

fn execute(portal: &str, max_rows: u32) -> Result<Vec<u8>, Error> {
    execute_portal_message_build(portal, max_rows)
}

fn sync() -> Result<Vec<u8>, Error> {
    sync_message_build()
}

fn flush() -> Result<Vec<u8>, Error> {
    flush_message_build()
}

/// A cursor's first request: the unnamed statement over `READ` from row
/// `from`, bound to the portal `p1` and described, ahead of a Flush.
fn cursor_open(from: &[u8]) -> Result<Request, Error> {
    cursor_open_sql(READ, from)
}

fn cursor_open_sql(sql: &str, from: &[u8]) -> Result<Request, Error> {
    Ok(vec![
        parse("", sql)?,
        bind("p1", "", from)?,
        describe_message_build(b'P', "p1")?,
        flush()?,
    ])
}

/// A cursor's page: `max_rows` rows of `p1`, ahead of a Flush.
fn cursor_read(max_rows: u32) -> Result<Request, Error> {
    Ok(vec![execute("p1", max_rows)?, flush()?])
}

fn cursor_close() -> Result<Request, Error> {
    Ok(vec![close_message_build(b'P', "p1")?, sync()?])
}

/// Open the portal `p1` over `READ` from row 1 and read its first `max_rows`.
fn open(max_rows: u32) -> Result<Request, Error> {
    open_sql(READ, max_rows)
}

fn open_sql(sql: &str, max_rows: u32) -> Result<Request, Error> {
    Ok(vec![
        parse("s1", sql)?,
        bind("p1", "s1", b"1")?,
        execute("p1", max_rows)?,
        sync()?,
    ])
}

fn query(sql: &str) -> Result<Request, Error> {
    Ok(vec![query_message_build(sql)?])
}

/// `requests` inside a block: BEGIN ahead, `end` behind, one request a step.
fn in_block(requests: Vec<Request>, end: &str) -> Result<Vec<Step>, Error> {
    bracketed("begin", requests, end)
}

/// `requests` outside a block, one request a step, between two reads that
/// open no block, so cases of both kinds compare the same span.
fn outside_block(requests: Vec<Request>) -> Result<Vec<Step>, Error> {
    bracketed("select 1", requests, "select 1")
}

fn bracketed(start: &str, requests: Vec<Request>, end: &str) -> Result<Vec<Step>, Error> {
    let mut steps = vec![vec![query(start)?]];
    steps.extend(requests.into_iter().map(|request| vec![request]));
    steps.push(vec![query(end)?]);
    Ok(steps)
}

/// A response in the text form above.
fn render(response: &WireResponse) -> String {
    format!(
        "{} {}",
        response_render(response),
        response.command_tags().join("|")
    )
}

async fn replay(port: u16, steps: &[Step]) -> Result<Vec<String>, Error> {
    let mut client = WireClient::connect(port).await?;
    let mut out = Vec::new();
    for requests in steps {
        client.messages_write(&requests.concat()).await?;
        for request in requests {
            out.push(render(&reply_read(&mut client, request).await?));
        }
    }
    Ok(out)
}

/// The reply to `request`: through its ReadyForQuery, or for one that ends
/// in a Flush, through the reply to the frame ahead of the Flush.
async fn reply_read(client: &mut WireClient, request: &Request) -> Result<WireResponse, Error> {
    let tags: Vec<u8> = request
        .iter()
        .filter_map(|message| message.first().copied())
        .collect();
    let ends: &[u8] = match tags.as_slice() {
        [.., b'B', b'H'] => b"2",
        [.., b'D', b'H'] => b"Tn",
        [.., b'E', b'H'] => b"sCI",
        [.., b'C', b'H'] => b"3",
        [.., b'H'] => return Err(Error::other("no reply ends this Flush")),
        _ => return client.response_read().await,
    };
    let mut messages = Vec::new();
    loop {
        let message = client.message_read().await?;
        let last = message.tag == b'E' || ends.contains(&message.tag);
        messages.push(message);
        if last {
            return Ok(WireResponse { messages });
        }
    }
}

/// A context whose cache holds `READ` and `READ_DESCENDING` whole, over rows
/// 1 to `ROWS`.
async fn context(args: &[&str], env: &[(&str, &str)]) -> Result<TestContext, Error> {
    let mut ctx = context_cold(args, env).await?;
    for sql in [READ, READ_DESCENDING] {
        read_warm(&mut ctx, sql).await?;
    }
    Ok(ctx)
}

/// A context over rows 1 to `ROWS` whose cache holds no query.
async fn context_cold(args: &[&str], env: &[(&str, &str)]) -> Result<TestContext, Error> {
    let mut env = env.to_vec();
    env.push(RAW_ON);
    let mut ctx = TestContext::setup_fault_args(args, &env).await?;
    ctx.query("CREATE TABLE sp_items (id int primary key, name text)", &[])
        .await?;
    ctx.simple_query(&format!(
        "INSERT INTO sp_items SELECT n, 'item ' || n FROM generate_series(1, {ROWS}) n"
    ))
    .await?;
    ctx.cache_settle().await?;
    Ok(ctx)
}

/// A context whose cache holds the first nine rows of `READ` and not the
/// tenth: the query is first read by a cursor in a block, two rows a page,
/// and loaded as far as the eight rows a serve keeps and one more.
async fn context_kept(args: &[&str], env: &[(&str, &str)]) -> Result<TestContext, Error> {
    let mut ctx = context_cold(args, env).await?;
    read_warm_kept(&mut ctx, &in_block(vec![open(2)?], "commit")?).await?;
    Ok(ctx)
}

/// As [`context_kept`], under a portal row cap of the eight rows kept: the
/// entry holds all the cap allows, so no read of it loads more.
async fn context_kept_at_the_cap(env: &[(&str, &str)]) -> Result<TestContext, Error> {
    context_kept(&["--portal_snapshot_max_rows", "8"], env).await
}

/// Replay `steps`, a cursor read in a block, until the cache answers its
/// first page from the first rows of a longer result.
async fn read_warm_kept(ctx: &mut TestContext, steps: &[Step]) -> Result<(), Error> {
    for _ in 0..40 {
        let before = ctx.metrics().await?;
        replay(ctx.cache_port, steps).await?;
        let after = ctx.metrics().await?;
        if after.cache_portal_snapshot_partial > before.cache_portal_snapshot_partial {
            return Ok(());
        }
        ctx.cache_settle().await?;
    }
    Err(Error::other(
        "the cache never kept the first rows of the read",
    ))
}

/// Read `sql` outside a block until the cache answers it.
async fn read_warm(ctx: &mut TestContext, sql: &str) -> Result<(), Error> {
    let mut warm = WireClient::connect(ctx.cache_port).await?;
    let request = [
        parse("", sql)?,
        bind("", "", b"1")?,
        execute("", 0)?,
        sync()?,
    ];
    for _ in 0..40 {
        let before = ctx.metrics().await?;
        warm.messages_send(&request).await?;
        let after = ctx.metrics_after_outcomes(&before, 1).await?;
        if after.queries_cache_hit > before.queries_cache_hit {
            return Ok(());
        }
        ctx.cache_settle().await?;
    }
    Err(Error::other("the read never served from cache"))
}

struct Case {
    label: &'static str,
    steps: Vec<Step>,
    /// What origin answers to the requests between BEGIN and the block's
    /// end.
    expected: &'static [&'static str],
}

/// Replay every case against origin and through the proxy: origin answers
/// as the case expects, the proxy as origin does.
async fn cases_assert(ctx: &mut TestContext, cases: &[Case]) -> Result<MetricsSnapshot, Error> {
    let before = ctx.metrics().await?;
    let mut failures = Vec::new();
    for case in cases {
        let origin = replay(ctx.dbs.origin.db_port(), &case.steps).await?;
        let proxy = replay(ctx.cache_port, &case.steps).await?;
        let inner = origin
            .get(1..origin.len().saturating_sub(1))
            .unwrap_or_default();
        if inner != case.expected {
            failures.push(format!(
                "{}: origin answered {inner:?}, expected {:?}",
                case.label, case.expected
            ));
        }
        if proxy != origin {
            failures.push(format!(
                "{}: origin answered {origin:?}, the proxy {proxy:?}",
                case.label
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(metrics_delta(&before, &ctx.metrics().await?))
}

/// The rows left in every portal snapshot table.
async fn snapshot_rows(ctx: &TestContext) -> Result<i64, Error> {
    let cache = connect_cache_db(&ctx.dbs).await?;
    let tables = cache
        .query(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'pgcache_mv' AND tablename LIKE 'p\\_%'",
            &[],
        )
        .await
        .map_err(Error::other)?;
    let mut rows = 0;
    for table in tables {
        let name: String = table.get(0);
        let count = cache
            .query_one(&format!("SELECT count(*) FROM pgcache_mv.{name}"), &[])
            .await
            .map_err(Error::other)?;
        rows += count.get::<_, i64>(0);
    }
    Ok(rows)
}

/// Wait for the rest of a portal to be stored.
async fn snapshot_rows_stored(ctx: &TestContext) -> Result<(), Error> {
    let deadline = Instant::now() + Duration::from_secs(10);
    while snapshot_rows(ctx).await? == 0 {
        assert!(
            Instant::now() < deadline,
            "the rest of the portal was never stored"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

/// Wait for the snapshot tables to empty: released rows are deleted in the
/// background.
async fn snapshot_rows_released(ctx: &TestContext) -> Result<(), Error> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let rows = snapshot_rows(ctx).await?;
        if rows == 0 {
            return Ok(());
        }
        assert!(
            Instant::now() < deadline,
            "{rows} snapshot rows left after every portal ended"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Pages of a stored portal answer as origin's: rows in order, a
/// PortalSuspended for a page that returned its whole limit, a
/// CommandComplete counting each Execute's rows, and nothing past the end.
#[tokio::test]
async fn test_stored_portal_pages_answer_as_origin() -> Result<(), Error> {
    let mut ctx = context(&[], &[]).await?;
    let cases = [
        Case {
            label: "pages to the end and past it",
            steps: in_block(
                vec![
                    open(3)?,
                    vec![execute("p1", 3)?, sync()?],
                    vec![execute("p1", 3)?, sync()?],
                    vec![execute("p1", 3)?, sync()?],
                    vec![execute("p1", 3)?, sync()?],
                ],
                "commit",
            )?,
            expected: &[
                "12DDDsZ[1,2,3] ",
                "DDDsZ[4,5,6] ",
                "DDDsZ[7,8,9] ",
                "DCZ[10] SELECT 1",
                "CZ SELECT 0",
            ],
        },
        Case {
            label: "a page that ends exactly at the last row",
            steps: in_block(
                vec![
                    open(5)?,
                    vec![execute("p1", 5)?, sync()?],
                    vec![execute("p1", 1)?, sync()?],
                ],
                "commit",
            )?,
            expected: &[
                "12DDDDDsZ[1,2,3,4,5] ",
                "DDDDDsZ[6,7,8,9,10] ",
                "CZ SELECT 0",
            ],
        },
        Case {
            label: "the rest without a limit, and a Describe, in one group",
            steps: in_block(
                vec![
                    open(2)?,
                    vec![
                        describe_message_build(b'P', "p1")?,
                        execute("p1", 2)?,
                        execute("p1", 0)?,
                        sync()?,
                    ],
                ],
                "commit",
            )?,
            expected: &["12DDsZ[1,2] ", "TDDsDDDDDDCZ[3,4,5,6,7,8,9,10] SELECT 6"],
        },
        Case {
            label: "two stored portals read in turn",
            steps: in_block(
                vec![
                    vec![
                        parse("s1", READ)?,
                        bind("p1", "s1", b"1")?,
                        execute("p1", 2)?,
                        parse("s2", READ_DESCENDING)?,
                        bind("p2", "s2", b"1")?,
                        execute("p2", 2)?,
                        sync()?,
                    ],
                    vec![
                        execute("p1", 1)?,
                        execute("p2", 1)?,
                        execute("p1", 1)?,
                        sync()?,
                    ],
                ],
                "commit",
            )?,
            expected: &["12DDs12DDsZ[1,2,10,9] ", "DsDsDsZ[3,8,4] "],
        },
        Case {
            label: "a Close of a stored portal, then a use of its name",
            steps: in_block(
                vec![
                    open(2)?,
                    vec![close_message_build(b'P', "p1")?, sync()?],
                    vec![execute("p1", 1)?, sync()?],
                ],
                "rollback",
            )?,
            expected: &["12DDsZ[1,2] ", "3Z ", "EZ(34000) "],
        },
        Case {
            label: "a Bind reusing the name of a stored portal",
            steps: in_block(
                vec![open(2)?, vec![bind("p1", "s1", b"5")?, sync()?]],
                "rollback",
            )?,
            expected: &["12DDsZ[1,2] ", "EZ(42P03) "],
        },
        Case {
            label: "frames for origin ahead of a stored portal's",
            steps: in_block(
                vec![
                    open(2)?,
                    vec![
                        parse("s3", "select 42")?,
                        bind("", "s3", b"1")?,
                        execute("", 0)?,
                        execute("p1", 2)?,
                        sync()?,
                    ],
                ],
                "commit",
            )?,
            expected: &["12DDsZ[1,2] ", "12DCDDsZ[42,3,4] SELECT 1"],
        },
        Case {
            label: "an error ahead of a stored portal's frames skips them",
            steps: in_block(
                vec![
                    open(2)?,
                    vec![parse("s3", "selec 42")?, execute("p1", 2)?, sync()?],
                    vec![execute("p1", 2)?, sync()?],
                ],
                "rollback",
            )?,
            expected: &["12DDsZ[1,2] ", "EZ(42601) ", "EZ(25P02) "],
        },
    ];
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert!(
        delta.cache_portal_snapshot_stored >= 1,
        "the portals are stored: {}",
        delta.cache_portal_snapshot_stored
    );
    assert!(
        delta.cache_portal_snapshot_pages >= 1,
        "pages are read from the snapshots: {}",
        delta.cache_portal_snapshot_pages
    );
    snapshot_rows_released(&ctx).await
}

/// A portal whose rows fit the first page is answered without a snapshot.
#[tokio::test]
async fn test_stored_portal_that_fits_the_first_page_keeps_no_snapshot() -> Result<(), Error> {
    let mut ctx = context(&[], &[]).await?;
    let cases = [Case {
        label: "a limit above the row count",
        steps: in_block(vec![open(20)?, vec![execute("p1", 5)?, sync()?]], "commit")?,
        expected: &[
            "12DDDDDDDDDDCZ[1,2,3,4,5,6,7,8,9,10] SELECT 10",
            "CZ SELECT 0",
        ],
    }];
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert_eq!(delta.cache_portal_snapshot_stored, 0, "nothing was stored");
    assert_eq!(
        delta.queries_cache_hit, 1,
        "the first page is answered by the cache"
    );
    Ok(())
}

/// A portal holding more rows than the cap, over a query whose order
/// leaves rows tied, goes to origin, which answers its first page and the
/// rest.
#[tokio::test]
async fn test_stored_portal_over_the_cap_goes_to_origin() -> Result<(), Error> {
    let mut ctx = context(&["--portal_snapshot_max_rows", "4"], &[]).await?;
    read_warm(&mut ctx, READ_BY_NAME).await?;
    let cases = [Case {
        label: "eight rows behind the first page, over a cap of four",
        steps: in_block(
            vec![open_sql(READ_BY_NAME, 2)?, vec![execute("p1", 0)?, sync()?]],
            "commit",
        )?,
        expected: &["12DDsZ[1,10] ", "DDDDDDDDCZ[2,3,4,5,6,7,8,9] SELECT 8"],
    }];
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert_eq!(delta.cache_portal_snapshot_stored, 0, "nothing was stored");
    assert_eq!(delta.cache_portal_snapshot_partial, 0, "nor any part of it");
    assert!(
        delta.cache_portal_snapshot_forward_over_cap >= 1,
        "the portal went to origin over the cap"
    );
    snapshot_rows_released(&ctx).await
}

/// The rows of a stored portal go when the portal does: when its block
/// ends, or when the connection closes with the block open.
#[tokio::test]
async fn test_stored_portal_rows_are_deleted_when_the_portal_ends() -> Result<(), Error> {
    let ctx = context(&[], &[]).await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    client.query("begin").await?;
    client.messages_write(&open(2)?).await?;
    let first = render(&client.response_read().await?);
    assert_eq!(first, "12DDsZ[1,2] ");
    snapshot_rows_stored(&ctx).await?;
    client.query("commit").await?;
    snapshot_rows_released(&ctx).await?;

    client.query("begin").await?;
    client
        .messages_write(&[bind("p1", "s1", b"1")?, execute("p1", 2)?, sync()?])
        .await?;
    assert_eq!(render(&client.response_read().await?), "2DDsZ[1,2] ");
    snapshot_rows_stored(&ctx).await?;
    drop(client);
    snapshot_rows_released(&ctx).await
}

/// Restart the cache under the portals `ctx` holds.
async fn cache_restart(ctx: &mut TestContext) -> Result<(), Error> {
    ctx.origin
        .simple_query(&format!(
            "INSERT INTO sp_items VALUES (999, '{WRITER_DIE_SENTINEL}')"
        ))
        .await
        .map_err(Error::other)?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while ctx.metrics().await?.cache_restarts_total == 0 {
        assert!(
            Instant::now() < deadline,
            "the cache did not restart after the writer died"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

/// A stored portal whose cache restarted under it cannot be read: the
/// client gets an error and the connection closes, as when origin goes.
#[tokio::test]
async fn test_stored_portal_after_a_cache_restart_closes_the_connection() -> Result<(), Error> {
    let mut ctx = context(&[], &[("PGCACHE_FAULT_WRITER_DIE", "1")]).await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    client.query("begin").await?;
    // The cache holds the whole result, and alone holds the portal.
    client.messages_write(&open(2)?).await?;
    assert_eq!(render(&client.response_read().await?), "12DDsZ[1,2] ");

    cache_restart(&mut ctx).await?;

    client.messages_write(&[execute("p1", 2)?, sync()?]).await?;
    let error = client.message_read().await?;
    assert_eq!(error.tag, b'E', "the page read fails");
    assert!(
        client.message_read().await.is_err(),
        "the connection closes after the failed page"
    );
    Ok(())
}

/// A portal origin holds too goes on from origin when the cache restarts
/// under it: origin skips the rows the client has read.
#[tokio::test]
async fn test_long_portal_after_a_cache_restart_goes_on_from_origin() -> Result<(), Error> {
    let mut ctx = context_kept_at_the_cap(&[("PGCACHE_FAULT_WRITER_DIE", "1")]).await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    client.query("begin").await?;
    client.messages_write(&open(2)?).await?;
    assert_eq!(render(&client.response_read().await?), "12DDsZ[1,2] ");
    let before = ctx.metrics().await?;

    cache_restart(&mut ctx).await?;

    client.messages_write(&[execute("p1", 2)?, sync()?]).await?;
    assert_eq!(render(&client.response_read().await?), "DDsZ[3,4] ");
    client.messages_write(&[execute("p1", 0)?, sync()?]).await?;
    assert_eq!(
        render(&client.response_read().await?),
        "DDDDDDCZ[5,6,7,8,9,10] SELECT 6"
    );
    client.query("commit").await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.cache_portal_snapshot_pages, 0, "no page is read");
    assert_eq!(
        delta.cache_portal_snapshot_handovers, 1,
        "origin takes over"
    );
    Ok(())
}

/// A portal bound in a round trip of its own, with no Execute behind the
/// Bind, is stored at the Bind: its later Executes, Describes and Closes
/// answer as origin's, in a block and outside one, at a Flush and at a Sync.
#[tokio::test]
async fn test_portal_bound_on_its_own_answers_as_origin() -> Result<(), Error> {
    let mut ctx = context(&[], &[]).await?;
    let cases = [
        Case {
            label: "a cursor read in pages outside a block",
            steps: outside_block(vec![
                cursor_open(b"1")?,
                cursor_read(4)?,
                cursor_read(4)?,
                cursor_read(4)?,
                cursor_close()?,
            ])?,
            expected: &[
                "12T ",
                "DDDDs[1,2,3,4] ",
                "DDDDs[5,6,7,8] ",
                "DDC[9,10] SELECT 2",
                "3Z ",
            ],
        },
        Case {
            label: "a cursor whose first page is asked for with the Bind",
            steps: vec![
                vec![query("select 1")?],
                vec![cursor_open(b"1")?, cursor_read(3)?],
                vec![cursor_read(20)?],
                vec![cursor_close()?],
                vec![query("select 1")?],
            ],
            expected: &[
                "12T ",
                "DDDs[1,2,3] ",
                "DDDDDDDC[4,5,6,7,8,9,10] SELECT 7",
                "3Z ",
            ],
        },
        Case {
            label: "a cursor read in pages inside a block, described between pages",
            steps: in_block(
                vec![
                    cursor_open(b"3")?,
                    cursor_read(2)?,
                    vec![
                        describe_message_build(b'P', "p1")?,
                        execute("p1", 2)?,
                        flush()?,
                    ],
                    cursor_close()?,
                    vec![execute("p1", 1)?, sync()?],
                ],
                "rollback",
            )?,
            expected: &["12T ", "DDs[3,4] ", "TDDs[5,6] ", "3Z ", "EZ(34000) "],
        },
        Case {
            label: "a portal bound behind its own Sync inside a block",
            steps: in_block(
                vec![
                    vec![parse("s1", READ)?, sync()?],
                    vec![bind("p1", "s1", b"5")?, sync()?],
                    vec![execute("p1", 3)?, sync()?],
                    vec![execute("p1", 3)?, sync()?],
                    vec![execute("p1", 3)?, sync()?],
                    vec![close_message_build(b'P', "p1")?, sync()?],
                ],
                "commit",
            )?,
            expected: &[
                "1Z ",
                "2Z ",
                "DDDsZ[5,6,7] ",
                "DDDsZ[8,9,10] ",
                "CZ SELECT 0",
                "3Z ",
            ],
        },
        Case {
            label: "a cursor over an empty result",
            steps: outside_block(vec![cursor_open(b"100")?, cursor_read(5)?, cursor_close()?])?,
            expected: &["12T ", "C SELECT 0", "3Z "],
        },
        Case {
            label: "a cursor bound with a value origin refuses",
            steps: outside_block(vec![cursor_open(b"x")?, vec![execute("p1", 2)?, sync()?]])?,
            expected: &["1E(22P02) ", "Z "],
        },
        Case {
            label: "a cursor bound under the name of one the cache stored",
            steps: in_block(
                vec![
                    cursor_open(b"1")?,
                    vec![bind("p1", "", b"5")?, flush()?],
                    vec![sync()?],
                ],
                "rollback",
            )?,
            expected: &["12T ", "E(42P03) ", "Z "],
        },
    ];
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert!(
        delta.cache_portal_snapshot_stored >= 4,
        "the portals are stored at their Binds: {}",
        delta.cache_portal_snapshot_stored
    );
    assert!(
        delta.cache_portal_snapshot_pages >= 1,
        "pages are read from the snapshots: {}",
        delta.cache_portal_snapshot_pages
    );
    snapshot_rows_released(&ctx).await
}

/// A portal bound on its own over more rows than the cap goes to origin,
/// and so does the next Bind of the same query, which the cache remembers.
#[tokio::test]
async fn test_portal_bound_on_its_own_over_the_cap_goes_to_origin() -> Result<(), Error> {
    let mut ctx = context(&["--portal_snapshot_max_rows", "4"], &[]).await?;
    let read_whole = || -> Result<Vec<Step>, Error> {
        outside_block(vec![cursor_open(b"1")?, cursor_read(0)?, cursor_close()?])
    };
    let expected: &[&str] = &["12T ", "DDDDDDDDDDC[1,2,3,4,5,6,7,8,9,10] SELECT 10", "3Z "];
    let cases = [
        Case {
            label: "ten rows over a cap of four",
            steps: read_whole()?,
            expected,
        },
        Case {
            label: "the same query again",
            steps: read_whole()?,
            expected,
        },
    ];
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert_eq!(delta.cache_portal_snapshot_stored, 0, "nothing was stored");
    assert!(
        delta.cache_portal_snapshot_forward_over_cap >= 2,
        "both Binds went to origin over the cap: {}",
        delta.cache_portal_snapshot_forward_over_cap
    );
    assert_eq!(
        snapshot_writes(&ctx).await?,
        1,
        "the second Bind is remembered over the cap and writes nothing"
    );
    snapshot_rows_released(&ctx).await
}

/// A query over the cap is stored again after 64 forwards, in case its
/// result has shrunk.
#[tokio::test]
async fn test_portal_over_the_cap_is_stored_again_once_its_result_shrinks() -> Result<(), Error> {
    let mut ctx = context(&["--portal_snapshot_max_rows", "4"], &[]).await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    cursor_read_whole(&mut client, READ).await?;
    ctx.simple_query("DELETE FROM sp_items WHERE id > 3")
        .await?;
    ctx.cache_settle().await?;

    let before = ctx.metrics().await?;
    for _ in 0..64 {
        assert_eq!(
            cursor_read_whole(&mut client, READ).await?,
            "DDDC[1,2,3] SELECT 3"
        );
    }
    let forwarded = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(forwarded.cache_portal_snapshot_forward_over_cap, 64);
    assert_eq!(snapshot_writes(&ctx).await?, 1, "no forwarded read writes");

    assert_eq!(
        cursor_read_whole(&mut client, READ).await?,
        "DDDC[1,2,3] SELECT 3"
    );
    let stored = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(stored.cache_portal_snapshot_stored, 1, "the next is stored");
    Ok(())
}

/// Queries that differ only in LIMIT share a cache entry: one whose own
/// LIMIT is within the cap is stored though the unlimited one is over it.
#[tokio::test]
async fn test_portal_limited_within_the_cap_is_stored_beside_one_over_it() -> Result<(), Error> {
    let mut ctx = context(&["--portal_snapshot_max_rows", "4"], &[]).await?;
    let limited = format!("{READ} limit 3");
    let mut client = WireClient::connect(ctx.cache_port).await?;
    let before = ctx.metrics().await?;
    cursor_read_whole(&mut client, READ).await?;
    assert_eq!(
        cursor_read_whole(&mut client, &limited).await?,
        "DDDC[1,2,3] SELECT 3"
    );
    cursor_read_whole(&mut client, READ).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.cache_portal_snapshot_stored, 1, "the limited read");
    assert_eq!(
        delta.cache_portal_snapshot_forward_over_cap, 2,
        "the others"
    );
    assert_eq!(snapshot_writes(&ctx).await?, 2);
    Ok(())
}

/// A query over the cap is stored again as soon as it is repopulated.
#[tokio::test]
async fn test_portal_over_the_cap_is_stored_again_after_a_repopulation() -> Result<(), Error> {
    const DESCENDING_NAMES: &str = "select name from sp_items where id >= $1 order by id desc";
    let mut ctx = context(&["--portal_snapshot_max_rows", "4"], &[]).await?;
    let limited = format!("{DESCENDING_NAMES} limit 5");
    read_warm(&mut ctx, &limited).await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    cursor_read_whole(&mut client, &limited).await?;
    cursor_read_whole(&mut client, &limited).await?;
    assert_eq!(snapshot_writes(&ctx).await?, 1, "the second is forwarded");

    // The unlimited query needs more rows than the entry holds.
    read_warm(&mut ctx, DESCENDING_NAMES).await?;
    cursor_read_whole(&mut client, &limited).await?;
    assert_eq!(
        snapshot_writes(&ctx).await?,
        2,
        "the repopulated query writes"
    );
    Ok(())
}

/// Read all of `sql` from row 1 through a cursor, giving the rows' reply.
async fn cursor_read_whole(client: &mut WireClient, sql: &str) -> Result<String, Error> {
    let mut rows = String::new();
    for request in [
        cursor_open_sql(sql, b"1")?,
        cursor_read(0)?,
        cursor_close()?,
    ] {
        client.messages_write(&request).await?;
        let reply = render(&reply_read(client, &request).await?);
        if request.first().and_then(|message| message.first()) == Some(&b'E') {
            rows = reply;
        }
    }
    Ok(rows)
}

/// Writes into the snapshot tables, as the cache database's statement
/// statistics count them.
async fn snapshot_writes(ctx: &TestContext) -> Result<i64, Error> {
    let cache = connect_cache_db(&ctx.dbs).await?;
    let row = cache
        .query_one(
            "SELECT coalesce(sum(calls), 0)::int8 FROM pg_stat_statements \
             WHERE query LIKE 'INSERT INTO pgcache_mv.p\\_%'",
            &[],
        )
        .await
        .map_err(Error::other)?;
    Ok(row.get(0))
}

/// The rows of a portal stored at its Bind go when the portal does: at the
/// Sync that ends the group outside a block, and at the end of a block.
#[tokio::test]
async fn test_portal_bound_on_its_own_rows_are_deleted_when_the_portal_ends() -> Result<(), Error> {
    let ctx = context(&[], &[]).await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    let open = cursor_open(b"1")?;
    client.messages_write(&open).await?;
    assert_eq!(render(&reply_read(&mut client, &open).await?), "12T ");
    snapshot_rows_stored(&ctx).await?;
    client.messages_send(&[sync()?]).await?;
    snapshot_rows_released(&ctx).await?;

    client.query("begin").await?;
    client.messages_write(&open).await?;
    assert_eq!(render(&reply_read(&mut client, &open).await?), "12T ");
    snapshot_rows_stored(&ctx).await?;
    client.query("commit").await?;
    snapshot_rows_released(&ctx).await
}

/// A portal over a result the cache serves from a materialized view is
/// stored from the view, and answers as origin's.
#[tokio::test]
async fn test_stored_portal_over_a_materialized_view_answers_as_origin() -> Result<(), Error> {
    const GROUPED: &str =
        "select grp, count(*) from sp_groups where id >= $1 group by grp order by grp";
    let mut ctx = context(&["--mv_compute_min_rows", "0"], &[]).await?;
    ctx.query("CREATE TABLE sp_groups (id int primary key, grp int)", &[])
        .await?;
    ctx.simple_query("INSERT INTO sp_groups SELECT n, n % 6 FROM generate_series(1, 30) n")
        .await?;
    ctx.cache_settle().await?;

    let mut warm = WireClient::connect(ctx.cache_port).await?;
    let read = [
        parse("", GROUPED)?,
        bind("", "", b"1")?,
        execute("", 0)?,
        sync()?,
    ];
    let mut served_from_view = false;
    for _ in 0..40 {
        let before = ctx.metrics().await?;
        warm.messages_send(&read).await?;
        let after = ctx.metrics_after_outcomes(&before, 1).await?;
        if after.cache_mv_hits > before.cache_mv_hits {
            served_from_view = true;
            break;
        }
        ctx.cache_settle().await?;
    }
    assert!(served_from_view, "the read is served from its view");

    let open_grouped = vec![
        parse("g1", GROUPED)?,
        bind("p1", "g1", b"1")?,
        execute("p1", 2)?,
        sync()?,
    ];
    let cases = [Case {
        label: "pages of a result served from a view",
        steps: in_block(
            vec![
                open_grouped,
                vec![execute("p1", 3)?, sync()?],
                vec![execute("p1", 3)?, sync()?],
            ],
            "commit",
        )?,
        expected: &["12DDsZ[0,1] ", "DDDsZ[2,3,4] ", "DCZ[5] SELECT 1"],
    }];
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert!(delta.cache_mv_hits >= 1, "the portal is read from the view");
    assert!(
        delta.cache_portal_snapshot_stored >= 1,
        "the portal is stored"
    );
    snapshot_rows_released(&ctx).await
}

/// A page renders its values under the settings in force when it is read,
/// as origin renders a portal's rows when it sends them.
#[tokio::test]
async fn test_stored_portal_pages_follow_a_settings_change() -> Result<(), Error> {
    const TIMES: &str = "select at from sp_times where id >= $1 order by id";
    let mut ctx = context(&[], &[]).await?;
    ctx.query(
        "CREATE TABLE sp_times (id int primary key, at timestamptz)",
        &[],
    )
    .await?;
    ctx.simple_query(
        "INSERT INTO sp_times SELECT n, '2026-01-01 12:00+00'::timestamptz + n * interval '1 day' FROM generate_series(1, 6) n",
    )
    .await?;
    ctx.cache_settle().await?;
    read_warm(&mut ctx, TIMES).await?;

    let open_times = vec![
        parse("t1", TIMES)?,
        bind("p1", "t1", b"1")?,
        execute("p1", 2)?,
        sync()?,
    ];
    let cases = [Case {
        label: "DateStyle and TimeZone changed between pages",
        steps: in_block(
            vec![
                open_times,
                query("set local datestyle = 'German'")?,
                vec![execute("p1", 2)?, sync()?],
                query("set local timezone = 'Asia/Tokyo'")?,
                vec![execute("p1", 0)?, sync()?],
            ],
            "commit",
        )?,
        expected: &[
            "12DDsZ[2026-01-02 04:00:00-08,2026-01-03 04:00:00-08] ",
            "CSZ SET",
            "DDsZ[04.01.2026 04:00:00 PST,05.01.2026 04:00:00 PST] ",
            "CSZ SET",
            "DDCZ[06.01.2026 21:00:00 JST,07.01.2026 21:00:00 JST] SELECT 2",
        ],
    }];
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert!(
        delta.cache_portal_snapshot_pages >= 2,
        "the later pages are read from the snapshot"
    );
    Ok(())
}

/// Reads of a ten-row result two rows a page: through it, past the eight
/// rows a serve keeps of a longer result, and by every other frame a portal
/// takes.
fn long_portal_cases() -> Result<Vec<Case>, Error> {
    let page = || -> Result<Request, Error> { Ok(vec![execute("p1", 2)?, sync()?]) };
    Ok(vec![
        Case {
            label: "pages through the kept rows and past them",
            steps: in_block(
                vec![open(2)?, page()?, page()?, page()?, page()?, page()?],
                "commit",
            )?,
            expected: &[
                "12DDsZ[1,2] ",
                "DDsZ[3,4] ",
                "DDsZ[5,6] ",
                "DDsZ[7,8] ",
                "DDsZ[9,10] ",
                "CZ SELECT 0",
            ],
        },
        Case {
            label: "an Execute that ends past the kept rows",
            steps: in_block(
                vec![
                    open(2)?,
                    vec![execute("p1", 7)?, sync()?],
                    vec![execute("p1", 0)?, sync()?],
                ],
                "commit",
            )?,
            expected: &[
                "12DDsZ[1,2] ",
                "DDDDDDDsZ[3,4,5,6,7,8,9] ",
                "DCZ[10] SELECT 1",
            ],
        },
        Case {
            label: "the rest in one Execute",
            steps: in_block(vec![open(2)?, vec![execute("p1", 0)?, sync()?]], "commit")?,
            expected: &["12DDsZ[1,2] ", "DDDDDDDDCZ[3,4,5,6,7,8,9,10] SELECT 8"],
        },
        Case {
            label: "described, closed and bound again",
            steps: in_block(
                vec![
                    open(2)?,
                    vec![describe_message_build(b'P', "p1")?, sync()?],
                    vec![close_message_build(b'P', "p1")?, sync()?],
                    vec![bind("p1", "s1", b"4")?, execute("p1", 2)?, sync()?],
                    page()?,
                ],
                "commit",
            )?,
            expected: &["12DDsZ[1,2] ", "TZ ", "3Z ", "2DDsZ[4,5] ", "DDsZ[6,7] "],
        },
        Case {
            label: "pages in one unit, across the kept rows",
            steps: in_block(
                vec![
                    open(2)?,
                    vec![
                        execute("p1", 3)?,
                        execute("p1", 3)?,
                        execute("p1", 3)?,
                        sync()?,
                    ],
                ],
                "commit",
            )?,
            expected: &["12DDsZ[1,2] ", "DDDsDDDsDDCZ[3,4,5,6,7,8,9,10] SELECT 2"],
        },
        Case {
            label: "SQL FETCH from the portal",
            steps: in_block(vec![open(2)?, query("fetch 2 from p1")?, page()?], "commit")?,
            expected: &["12DDsZ[1,2] ", "TDDCZ[3,4] FETCH 2", "DDsZ[5,6] "],
        },
        Case {
            label: "a failed block",
            steps: in_block(vec![open(2)?, query("select 1/0")?, page()?], "rollback")?,
            expected: &["12DDsZ[1,2] ", "EZ(22012) ", "EZ(25P02) "],
        },
        Case {
            label: "a Bind reusing the portal's name",
            steps: in_block(
                vec![open(2)?, vec![bind("p1", "s1", b"5")?, sync()?]],
                "rollback",
            )?,
            expected: &["12DDsZ[1,2] ", "EZ(42P03) "],
        },
    ])
}

/// A result the cache holds only the first rows of is origin's past the
/// rows a serve keeps (four pages of the first Execute's row limit): the
/// cache answers the Executes that end within the kept rows, origin every
/// other frame, and the client reads one result, as from origin alone
/// (ADR-077).
#[tokio::test]
async fn test_long_portal_is_answered_from_kept_rows_then_by_origin() -> Result<(), Error> {
    let mut ctx = context_kept_at_the_cap(&[]).await?;
    let cases = long_portal_cases()?;
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert_eq!(
        delta.cache_portal_snapshot_partial,
        u64::try_from(cases.len()).map_err(Error::other)?,
        "each case keeps the first rows of its result"
    );
    assert_eq!(
        delta.cache_portal_snapshot_forward_unproven
            + delta.cache_portal_snapshot_forward_unsettled,
        0,
        "every first page is answered by the cache"
    );
    assert!(
        delta.cache_portal_snapshot_pages >= 12,
        "pages within the kept rows are read from the cache: {}",
        delta.cache_portal_snapshot_pages
    );
    assert_eq!(
        delta.cache_portal_snapshot_handovers, 5,
        "origin takes over where a case reads past the kept rows or uses SQL"
    );
    snapshot_rows_released(&ctx).await
}

/// A result the cache holds whole, within the portal row cap, is stored
/// whole however long it is: the cache answers every page of it and needs
/// nothing of origin, which holds no portal (ADR-076).
#[tokio::test]
async fn test_long_portal_the_cache_holds_whole_is_answered_by_the_cache() -> Result<(), Error> {
    let mut ctx = context(&[], &[]).await?;
    let cases = long_portal_cases()?;
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert_eq!(
        delta.cache_portal_snapshot_partial, 0,
        "no case leaves rows to origin"
    );
    assert_eq!(
        delta.cache_portal_snapshot_stored,
        u64::try_from(cases.len()).map_err(Error::other)? + 1,
        "each case stores its result whole, and the one bound again both"
    );
    assert_eq!(
        delta.cache_portal_snapshot_handovers
            + delta.cache_portal_snapshot_forward_unproven
            + delta.cache_portal_snapshot_forward_unsettled,
        0,
        "origin holds no portal to take over or to prove rows against"
    );
    snapshot_rows_released(&ctx).await
}

/// A result the cache holds whole and the portal row cap does not is
/// origin's past the rows kept too, once a read has found it over the cap:
/// that read goes to origin, and the next ones keep its first rows. Here by
/// portals bound in a round trip of their own inside a block.
#[tokio::test]
async fn test_long_portal_over_the_cap_is_answered_from_kept_rows_then_by_origin()
-> Result<(), Error> {
    let mut ctx = context(&["--portal_snapshot_max_rows", "4"], &[]).await?;
    let cases = [
        Case {
            label: "bound at a Flush",
            steps: in_block(
                vec![
                    cursor_open(b"1")?,
                    cursor_read(2)?,
                    cursor_read(2)?,
                    cursor_read(2)?,
                    cursor_close()?,
                ],
                "commit",
            )?,
            expected: &["12T ", "DDs[1,2] ", "DDs[3,4] ", "DDs[5,6] ", "3Z "],
        },
        Case {
            label: "bound at a Sync",
            steps: in_block(
                vec![
                    vec![parse("s1", READ)?, bind("p1", "s1", b"1")?, sync()?],
                    vec![execute("p1", 3)?, sync()?],
                    vec![execute("p1", 3)?, sync()?],
                    vec![execute("p1", 0)?, sync()?],
                ],
                "commit",
            )?,
            expected: &[
                "12Z ",
                "DDDsZ[1,2,3] ",
                "DDDsZ[4,5,6] ",
                "DDDDCZ[7,8,9,10] SELECT 4",
            ],
        },
        Case {
            label: "read whole by its first Execute",
            steps: in_block(
                vec![
                    vec![parse("s1", READ)?, bind("p1", "s1", b"1")?, sync()?],
                    vec![execute("p1", 0)?, sync()?],
                ],
                "commit",
            )?,
            expected: &["12Z ", "DDDDDDDDDDCZ[1,2,3,4,5,6,7,8,9,10] SELECT 10"],
        },
    ];
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert_eq!(
        delta.cache_portal_snapshot_forward_over_cap, 1,
        "the first portal finds the result over the cap and goes to origin"
    );
    assert_eq!(
        delta.cache_portal_snapshot_partial, 2,
        "the others keep four rows"
    );
    assert_eq!(
        delta.cache_portal_snapshot_forward_unproven
            + delta.cache_portal_snapshot_forward_unsettled,
        0,
        "every first page within the kept rows is answered by the cache"
    );
    snapshot_rows_released(&ctx).await
}

/// A change origin's portal sees and the cache has yet to apply leaves the
/// kept rows behind origin's: origin answers the portal from its first
/// page, and the client never reads the stale rows.
#[tokio::test]
async fn test_long_portal_behind_origin_is_answered_by_origin() -> Result<(), Error> {
    let mut ctx = context_kept_at_the_cap(&[("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "600")]).await?;
    ctx.origin
        .simple_query("DELETE FROM sp_items WHERE id = 1")
        .await
        .map_err(Error::other)?;
    let before = ctx.metrics().await?;
    let steps = in_block(
        vec![
            open(2)?,
            vec![execute("p1", 2)?, sync()?],
            vec![execute("p1", 0)?, sync()?],
        ],
        "commit",
    )?;
    let proxy = replay(ctx.cache_port, &steps).await?;
    assert_eq!(
        proxy.get(1..4).unwrap_or_default(),
        ["12DDsZ[2,3] ", "DDsZ[4,5] ", "DDDDDCZ[6,7,8,9,10] SELECT 5"],
        "the portal reads origin's rows"
    );
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(
        delta.cache_portal_snapshot_partial, 1,
        "the cache kept rows"
    );
    assert_eq!(
        delta.cache_portal_snapshot_forward_unproven
            + delta.cache_portal_snapshot_forward_unsettled,
        1,
        "and left the first page to origin"
    );
    assert_eq!(delta.cache_portal_snapshot_pages, 0, "no page is read");
    snapshot_rows_released(&ctx).await
}

/// An entry whose first rows could not be shown to be origin's is loaded
/// whole: the cache then answers the next cursor alone, behind origin or
/// not. The cursors here close within the kept rows, so none reads past
/// them.
#[tokio::test]
async fn test_long_portal_left_to_origin_unproven_loads_the_result_whole() -> Result<(), Error> {
    let mut ctx = context_kept(&[], &[("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "600")]).await?;
    ctx.origin
        .simple_query("DELETE FROM sp_items WHERE id = 1")
        .await
        .map_err(Error::other)?;
    read_until_stored_whole(&mut ctx, &read_two_rows()?).await?;
    let whole = reads_delta(&mut ctx, &read_two_rows()?, 2).await?;
    assert_eq!(whole.cache_portal_snapshot_stored, 2);
    assert_eq!(
        whole.cache_portal_snapshot_partial
            + whole.cache_portal_snapshot_forward_unproven
            + whole.cache_portal_snapshot_forward_unsettled,
        0,
        "a result the cache holds whole is proven against nothing"
    );
    snapshot_rows_released(&ctx).await
}

/// Replay `steps`, a cursor read in a block, until the cache stores its
/// result whole. Every replay answers as origin does.
async fn read_until_stored_whole(ctx: &mut TestContext, steps: &[Step]) -> Result<(), Error> {
    let origin = replay(ctx.dbs.origin.db_port(), steps).await?;
    for _ in 0..40 {
        let before = ctx.metrics().await?;
        assert_eq!(replay(ctx.cache_port, steps).await?, origin);
        let after = ctx.metrics().await?;
        if after.cache_portal_snapshot_stored > before.cache_portal_snapshot_stored {
            return Ok(());
        }
        ctx.cache_settle().await?;
    }
    Err(Error::other("the cache never stored the result whole"))
}

/// A cursor read `times` over, counting what the cache did.
async fn reads_delta(
    ctx: &mut TestContext,
    steps: &[Step],
    times: usize,
) -> Result<MetricsSnapshot, Error> {
    let origin = replay(ctx.dbs.origin.db_port(), steps).await?;
    let before = ctx.metrics().await?;
    for _ in 0..times {
        assert_eq!(replay(ctx.cache_port, steps).await?, origin);
    }
    Ok(metrics_delta(&before, &ctx.metrics().await?))
}

/// A cursor read to the end of a ten-row result, two rows first.
fn read_to_the_end() -> Result<Vec<Step>, Error> {
    in_block(vec![open(2)?, vec![execute("p1", 0)?, sync()?]], "commit")
}

/// A cursor closed two rows into its result.
fn read_two_rows() -> Result<Vec<Step>, Error> {
    in_block(
        vec![open(2)?, vec![close_message_build(b'P', "p1")?, sync()?]],
        "commit",
    )
}

/// An entry that holds the first rows of a result is loaded whole once a
/// cursor reads past the rows kept of it: the next cursor's result is
/// stored whole, and origin holds no portal for it. A cursor closed within
/// the kept rows asks for no more.
#[tokio::test]
async fn test_long_portal_read_past_the_kept_rows_loads_the_result_whole() -> Result<(), Error> {
    let mut ctx = context_kept(&[], &[]).await?;

    let closed = reads_delta(&mut ctx, &read_two_rows()?, 3).await?;
    assert_eq!(
        closed.cache_portal_snapshot_partial, 3,
        "a cursor closed early leaves the entry its first rows"
    );

    let past = reads_delta(&mut ctx, &read_to_the_end()?, 1).await?;
    assert_eq!(past.cache_portal_snapshot_partial, 1);
    assert_eq!(past.cache_portal_snapshot_handovers, 1);

    let before = ctx.metrics().await?;
    read_until_stored_whole(&mut ctx, &read_to_the_end()?).await?;
    let grown = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(
        grown.cache_portal_snapshot_partial, 0,
        "no read after the one past the kept rows keeps the first rows"
    );

    let whole = reads_delta(&mut ctx, &read_to_the_end()?, 3).await?;
    assert_eq!(whole.cache_portal_snapshot_stored, 3);
    assert_eq!(
        whole.cache_portal_snapshot_partial + whole.cache_portal_snapshot_handovers,
        0,
        "origin holds no portal for a result the cache holds whole"
    );
    snapshot_rows_released(&ctx).await
}

/// The reads left to origin before an entry is loaded whole are as many as
/// admit a query.
#[tokio::test]
async fn test_long_portal_is_loaded_whole_at_the_admission_threshold() -> Result<(), Error> {
    let mut ctx = context_kept(&["--admission_threshold", "3"], &[]).await?;

    let past = reads_delta(&mut ctx, &read_to_the_end()?, 3).await?;
    assert_eq!(
        past.cache_portal_snapshot_partial, 3,
        "the entry keeps its first rows until three reads have gone past them"
    );

    let before = ctx.metrics().await?;
    read_until_stored_whole(&mut ctx, &read_to_the_end()?).await?;
    let grown = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(
        grown.cache_portal_snapshot_partial, 0,
        "the fourth asks for the result whole"
    );
    Ok(())
}

/// An entry under a portal row cap its result is over holds all the cap
/// allows: reads past the rows kept load no more, and each keeps the first
/// rows.
#[tokio::test]
async fn test_long_portal_over_the_cap_is_not_loaded_whole() -> Result<(), Error> {
    let mut ctx = context_kept_at_the_cap(&[]).await?;
    let past = reads_delta(&mut ctx, &read_to_the_end()?, 4).await?;
    assert_eq!(past.cache_portal_snapshot_partial, 4);
    assert_eq!(past.cache_portal_snapshot_handovers, 4);
    assert_eq!(past.cache_portal_snapshot_stored, 0);
    Ok(())
}

/// A write another session has yet to commit leaves WAL on origin that the
/// stream cannot deliver: whether the kept rows are origin's cannot be told,
/// and origin answers the portal from its first page.
#[tokio::test]
async fn test_long_portal_beside_an_open_write_is_answered_by_origin() -> Result<(), Error> {
    let mut ctx = context_kept_at_the_cap(&[]).await?;
    ctx.query("CREATE TABLE sp_other (id int primary key)", &[])
        .await?;
    ctx.cache_settle().await?;
    let settled = reads_delta(&mut ctx, &read_to_the_end()?, 1).await?;
    assert_eq!(
        settled.cache_portal_snapshot_forward_unsettled, 0,
        "with no write open the cache answers the first page"
    );

    let writer = ctx.origin_connect().await?;
    writer
        .batch_execute("BEGIN; INSERT INTO sp_other VALUES (1)")
        .await
        .map_err(Error::other)?;
    let open = reads_delta(&mut ctx, &read_to_the_end()?, 1).await?;
    writer
        .batch_execute("ROLLBACK")
        .await
        .map_err(Error::other)?;
    assert_eq!(open.cache_portal_snapshot_partial, 1, "the cache kept rows");
    assert_eq!(
        open.cache_portal_snapshot_forward_unsettled, 1,
        "and left the first page to origin"
    );
    assert_eq!(open.cache_portal_snapshot_pages, 0, "no page is read");
    Ok(())
}

/// A long portal read beside transfers that keep the sum of a column: the
/// rows the cache kept and the rows origin answers behind them are the rows
/// of one snapshot, so every read of the whole result sums alike.
#[tokio::test]
async fn test_long_portal_beside_writes_reads_one_snapshot() -> Result<(), Error> {
    // Twenty rows are kept of forty, and the cap lets the entry hold no more.
    let delta = transfers_read_beside(&["--portal_snapshot_max_rows", "20"], true).await?;
    assert!(
        delta.cache_portal_snapshot_partial > 0,
        "reads kept the first rows of their results"
    );
    Ok(())
}

/// The same reads of a result the cache holds whole: each is one snapshot
/// of the cache's, and none leaves rows to origin.
#[tokio::test]
async fn test_whole_portal_beside_writes_reads_one_snapshot() -> Result<(), Error> {
    let delta = transfers_read_beside(&[], false).await?;
    assert!(
        delta.cache_portal_snapshot_stored > 0,
        "reads stored their results whole"
    );
    assert_eq!(
        delta.cache_portal_snapshot_partial, 0,
        "none left rows to origin"
    );
    Ok(())
}

/// Read forty balances by cursor, five a page, sixty times over, beside
/// transfers between them; `kept` has the cache hold only the first rows.
async fn transfers_read_beside(args: &[&str], kept: bool) -> Result<MetricsSnapshot, Error> {
    const ACCOUNTS: i32 = 40;
    const BALANCE: i64 = 100;
    const READS: u64 = 60;
    const READ_BALANCES: &str = "select balance from sp_accounts where id >= $1 order by id";
    let mut ctx = context_cold(args, &[]).await?;
    ctx.query(
        "CREATE TABLE sp_accounts (id int primary key, balance int not null)",
        &[],
    )
    .await?;
    ctx.simple_query(&format!(
        "INSERT INTO sp_accounts SELECT n, {BALANCE} FROM generate_series(1, {ACCOUNTS}) n"
    ))
    .await?;
    ctx.cache_settle().await?;
    if kept {
        let first = in_block(vec![open_sql(READ_BALANCES, 5)?], "commit")?;
        read_warm_kept(&mut ctx, &first).await?;
    } else {
        read_warm(&mut ctx, READ_BALANCES).await?;
    }

    let writer = ctx.origin_connect().await?;
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = Arc::clone(&stop);
    // Bursts of transfers between the rows the cache keeps and the rows
    // behind them, with gaps a read's proof can settle in.
    let transfers = tokio::spawn(async move {
        let mut transfer = 0;
        while !stopped.load(Ordering::Relaxed) {
            let from = transfer % ACCOUNTS + 1;
            let to = (transfer * 7 + 23) % ACCOUNTS + 1;
            writer
                .batch_execute(&format!(
                    "BEGIN; \
                     UPDATE sp_accounts SET balance = balance - 1 WHERE id = {from}; \
                     UPDATE sp_accounts SET balance = balance + 1 WHERE id = {to}; \
                     COMMIT"
                ))
                .await
                .map_err(Error::other)?;
            transfer += 1;
            if transfer % 4 == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        Ok::<_, Error>(transfer)
    });

    let before = ctx.metrics().await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    for read in 0..READS {
        client.query("begin").await?;
        client
            .messages_write(&[
                parse("", READ_BALANCES)?,
                bind("p1", "", b"1")?,
                execute("p1", 5)?,
                sync()?,
            ])
            .await?;
        let mut balances = Vec::new();
        loop {
            let page = client.response_read().await?;
            assert_eq!(page.error_sqlstate(), None, "read {read} fails");
            balances.extend(page.first_column_values());
            if page.tags().contains(&'C') {
                break;
            }
            client.messages_write(&[execute("p1", 5)?, sync()?]).await?;
        }
        client.query("commit").await?;
        let sum = balances
            .iter()
            .map(|balance| balance.as_deref().unwrap_or_default().parse::<i64>())
            .sum::<Result<i64, _>>()
            .map_err(Error::other)?;
        assert_eq!(
            balances.len(),
            usize::try_from(ACCOUNTS).map_err(Error::other)?,
            "read {read} returns every account once"
        );
        assert_eq!(
            sum,
            BALANCE * i64::from(ACCOUNTS),
            "read {read} mixes the rows of two snapshots: {balances:?}"
        );
    }
    stop.store(true, Ordering::Relaxed);
    let transferred = transfers.await.map_err(Error::other)??;
    assert!(transferred > 0, "transfers ran beside the reads");

    Ok(metrics_delta(&before, &ctx.metrics().await?))
}

/// Origin can refuse to hold the rest of a long result, here for a lock it
/// cannot take: the client reads origin's answer to the unit, and none of
/// the rows the cache kept.
#[tokio::test]
async fn test_long_portal_origin_refuses_is_answered_as_origin() -> Result<(), Error> {
    let mut ctx = context_kept_at_the_cap(&[]).await?;
    let locker = ctx.origin_connect().await?;
    let before = ctx.metrics().await?;
    let mut answers = Vec::new();
    for port in [ctx.dbs.origin.db_port(), ctx.cache_port] {
        let mut client = WireClient::connect(port).await?;
        let mut answer = Vec::new();
        // Parsed outside the block, where the statement's lock on the
        // table goes at the Sync.
        client
            .messages_write(&[parse("s1", READ)?, sync()?])
            .await?;
        answer.push(render(&client.response_read().await?));
        client.query("begin").await?;
        locker
            .batch_execute("BEGIN; LOCK TABLE sp_items IN ACCESS EXCLUSIVE MODE")
            .await
            .map_err(Error::other)?;
        client.query("set local lock_timeout = '200ms'").await?;
        client
            .messages_write(&[bind("p1", "s1", b"1")?, execute("p1", 2)?, sync()?])
            .await?;
        answer.push(render(&client.response_read().await?));
        client.messages_write(&[execute("p1", 2)?, sync()?]).await?;
        answer.push(render(&client.response_read().await?));
        client.query("rollback").await?;
        locker
            .batch_execute("ROLLBACK")
            .await
            .map_err(Error::other)?;
        answers.push(answer);
    }
    assert_eq!(
        answers.first().map(Vec::as_slice),
        Some(["1Z ", "EZ(55P03) ", "IZ "].map(String::from).as_slice()),
        "origin refuses the Bind"
    );
    assert_eq!(answers.first(), answers.get(1), "the proxy answers alike");
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(
        delta.cache_portal_snapshot_partial, 1,
        "the cache had kept the first rows"
    );
    assert_eq!(delta.cache_portal_snapshot_pages, 0, "and answered none");
    snapshot_rows_released(&ctx).await
}

const READ_NAMES: &str = "select name from sp_items where id >= $1 order by id";

/// A path that forces disk pressure while a file is there, not there yet.
fn pressure_sentinel(label: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "pgc_portal_pressure_{label}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    path
}

/// How many portal snapshot tables the cache database has.
async fn snapshot_tables(ctx: &TestContext) -> Result<i64, Error> {
    let cache = connect_cache_db(&ctx.dbs).await?;
    let count = cache
        .query_one(
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'pgcache_mv' AND tablename LIKE 'p\\_%'",
            &[],
        )
        .await
        .map_err(Error::other)?;
    Ok(count.get(0))
}

/// Wait for the cache database to have `tables` portal snapshot tables.
async fn snapshot_tables_await(ctx: &TestContext, tables: i64) -> Result<(), Error> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let found = snapshot_tables(ctx).await?;
        if found == tables {
            return Ok(());
        }
        assert!(
            Instant::now() < deadline,
            "{found} portal snapshot tables, expected {tables}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Under disk pressure a snapshot table no portal has rows in is dropped,
/// and the next result of its row type creates it again.
#[tokio::test]
async fn test_stored_portal_table_is_dropped_under_disk_pressure_and_created_again()
-> Result<(), Error> {
    let sentinel = pressure_sentinel("dropped");
    let env = [(
        "PGCACHE_FAULT_DISK_PRESSURE",
        sentinel
            .to_str()
            .ok_or_else(|| Error::other("sentinel path"))?,
    )];
    let mut ctx = context(&[], &env).await?;
    let steps = in_block(vec![open(2)?, vec![execute("p1", 0)?, sync()?]], "commit")?;
    let origin = replay(ctx.dbs.origin.db_port(), &steps).await?;

    assert_eq!(replay(ctx.cache_port, &steps).await?, origin);
    snapshot_rows_released(&ctx).await?;
    assert_eq!(snapshot_tables(&ctx).await?, 1);
    assert_eq!(ctx.metrics().await?.cache_portal_snapshot_tables, 1);

    std::fs::write(&sentinel, b"").map_err(Error::other)?;
    snapshot_tables_await(&ctx, 0).await?;
    assert_eq!(ctx.metrics().await?.cache_portal_snapshot_tables, 0);

    // With the pressure gone the query is admitted and stored again.
    std::fs::remove_file(&sentinel).map_err(Error::other)?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while snapshot_tables(&ctx).await? == 0 {
        assert!(Instant::now() < deadline, "no result was stored again");
        assert_eq!(replay(ctx.cache_port, &steps).await?, origin);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let before = ctx.metrics().await?;
    assert_eq!(replay(ctx.cache_port, &steps).await?, origin);
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert!(
        delta.cache_portal_snapshot_pages > 0,
        "pages are read from the table created again"
    );
    assert_eq!(ctx.metrics().await?.cache_portal_snapshot_tables, 1);
    Ok(())
}

/// A snapshot table a portal still reads stays through disk pressure, while
/// one no portal reads is dropped beside it; it goes once its portal ends.
#[tokio::test]
async fn test_stored_portal_table_a_portal_reads_outlives_disk_pressure() -> Result<(), Error> {
    let sentinel = pressure_sentinel("live");
    let env = [(
        "PGCACHE_FAULT_DISK_PRESSURE",
        sentinel
            .to_str()
            .ok_or_else(|| Error::other("sentinel path"))?,
    )];
    let mut ctx = context(&[], &env).await?;
    read_warm(&mut ctx, READ_NAMES).await?;
    let steps = in_block(vec![open(2)?, vec![execute("p1", 0)?, sync()?]], "commit")?;
    let origin = replay(ctx.dbs.origin.db_port(), &steps).await?;

    // A result of another row type, its portal ended: a second table.
    let names = in_block(vec![open_sql(READ_NAMES, 2)?], "commit")?;
    replay(ctx.cache_port, &names).await?;
    snapshot_rows_released(&ctx).await?;

    let mut client = WireClient::connect(ctx.cache_port).await?;
    client.query("begin").await?;
    client.messages_write(&open(2)?).await?;
    let first = render(&client.response_read().await?);
    assert_eq!(Some(&first), origin.get(1));
    snapshot_rows_stored(&ctx).await?;
    assert_eq!(snapshot_tables(&ctx).await?, 2);

    std::fs::write(&sentinel, b"").map_err(Error::other)?;
    snapshot_tables_await(&ctx, 1).await?;

    client.messages_write(&[execute("p1", 0)?, sync()?]).await?;
    let rest = render(&client.response_read().await?);
    assert_eq!(
        Some(&rest),
        origin.get(2),
        "the portal's rows are all there"
    );

    client.query("commit").await?;
    snapshot_tables_await(&ctx, 0).await?;
    let _ = std::fs::remove_file(&sentinel);
    Ok(())
}

/// While the cache volume is over its limit a read that would store its
/// result goes to origin, and no table is created for it; a read whose
/// result fits its first page stores nothing and is still the cache's.
#[tokio::test]
async fn test_stored_portal_is_not_stored_under_disk_pressure() -> Result<(), Error> {
    let sentinel = pressure_sentinel("unstored");
    let env = [(
        "PGCACHE_FAULT_DISK_PRESSURE",
        sentinel
            .to_str()
            .ok_or_else(|| Error::other("sentinel path"))?,
    )];
    let mut ctx = context(&[], &env).await?;
    // A table one query reads: under pressure it is dropped ahead of the
    // table of the two queries read here, which stay cached meanwhile.
    ctx.query("CREATE TABLE sp_decoy (id int primary key)", &[])
        .await?;
    ctx.simple_query("INSERT INTO sp_decoy VALUES (1)").await?;
    ctx.cache_settle().await?;
    for _ in 0..2 {
        ctx.simple_query("select id from sp_decoy where id = 1")
            .await?;
    }
    ctx.cache_settle().await?;

    let paged = in_block(vec![open(2)?, vec![execute("p1", 0)?, sync()?]], "commit")?;
    let fits = in_block(vec![open(20)?], "commit")?;
    let origin_paged = replay(ctx.dbs.origin.db_port(), &paged).await?;
    let origin_fits = replay(ctx.dbs.origin.db_port(), &fits).await?;

    std::fs::write(&sentinel, b"").map_err(Error::other)?;
    let start = ctx.metrics().await?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert_eq!(replay(ctx.cache_port, &paged).await?, origin_paged);
        let delta = metrics_delta(&start, &ctx.metrics().await?);
        if delta.cache_portal_snapshot_forward_disk_pressure > 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no read was sent to origin for disk pressure"
        );
    }

    let before = ctx.metrics().await?;
    assert_eq!(replay(ctx.cache_port, &fits).await?, origin_fits);
    assert_eq!(replay(ctx.cache_port, &paged).await?, origin_paged);
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(
        delta.cache_portal_snapshot_stored, 0,
        "nothing is stored under pressure"
    );
    assert_eq!(delta.cache_portal_snapshot_forward_disk_pressure, 1);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "a result that fits its first page is the cache's"
    );

    // Tables of results stored before the throttle are dropped, and none
    // is created while it lasts.
    snapshot_tables_await(&ctx, 0).await?;
    assert_eq!(replay(ctx.cache_port, &paged).await?, origin_paged);
    assert_eq!(snapshot_tables(&ctx).await?, 0);
    let _ = std::fs::remove_file(&sentinel);
    Ok(())
}
