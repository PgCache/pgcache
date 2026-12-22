//! Portals the cache keeps (ADR-076): an Execute with a row limit inside a
//! transaction block, or a Bind that none of its unit's frames run, is
//! answered from the cache, which keeps the rest of the portal's result in a
//! snapshot table and answers the portal's later Executes, Describes and
//! Closes from it. Each case is replayed against
//! origin and through the proxy, and the two must answer alike, command
//! tags included.
//!
//! A response is written as its message tags, the SQLSTATE of its error,
//! the first column of its rows and its command tags: `DDs[1,2]` is two
//! DataRows holding `1` and `2`, then PortalSuspended.

#![cfg(feature = "fault-injection")]

use std::io::Error;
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
    Ok(vec![
        parse("s1", READ)?,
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

/// A context whose cache holds `READ` and `READ_DESCENDING`, over rows 1 to
/// `ROWS`.
async fn context(args: &[&str], env: &[(&str, &str)]) -> Result<TestContext, Error> {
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
    for sql in [READ, READ_DESCENDING] {
        read_warm(&mut ctx, sql).await?;
    }
    Ok(ctx)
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

/// A portal holding more rows than the cap goes to origin, which answers
/// its first page and the rest.
#[tokio::test]
async fn test_stored_portal_over_the_cap_goes_to_origin() -> Result<(), Error> {
    let mut ctx = context(&["--portal_snapshot_max_rows", "4"], &[]).await?;
    let cases = [Case {
        label: "eight rows behind the first page, over a cap of four",
        steps: in_block(vec![open(2)?, vec![execute("p1", 0)?, sync()?]], "commit")?,
        expected: &["12DDsZ[1,2] ", "DDDDDDDDCZ[3,4,5,6,7,8,9,10] SELECT 8"],
    }];
    let delta = cases_assert(&mut ctx, &cases).await?;
    assert_eq!(delta.cache_portal_snapshot_stored, 0, "nothing was stored");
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

/// A stored portal whose cache restarted under it cannot be read: the
/// client gets an error and the connection closes, as when origin goes.
#[tokio::test]
async fn test_stored_portal_after_a_cache_restart_closes_the_connection() -> Result<(), Error> {
    let mut ctx = context(&[], &[("PGCACHE_FAULT_WRITER_DIE", "1")]).await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    client.query("begin").await?;
    client.messages_write(&open(2)?).await?;
    assert_eq!(render(&client.response_read().await?), "12DDsZ[1,2] ");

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

    client.messages_write(&[execute("p1", 2)?, sync()?]).await?;
    let error = client.message_read().await?;
    assert_eq!(error.tag, b'E', "the page read fails");
    assert!(
        client.message_read().await.is_err(),
        "the connection closes after the failed page"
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
