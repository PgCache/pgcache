//! Result-column format codes on a Bind (PGC-675): a cache hit returns each
//! column in the format the client asked for, and a Bind origin would refuse
//! is origin's to refuse.

use std::io::Error;
use std::time::Duration;

use crate::util::{
    TestContext, WireClient, WireResponse, assert_cache_hit, assert_cache_miss, bind_message_build,
    describe_message_build, execute_message_build, metrics_delta, parse_message_build,
    sync_message_build,
};

mod util;

const INT4: u32 = 23;
const SQL: &str = "select id, name, quantity from format_items where id = $1";

/// `format_items` with three rows of `(integer, text, integer)`.
async fn format_items_create(ctx: &mut TestContext) -> Result<(), Error> {
    ctx.query(
        "create table format_items (id integer primary key, name text not null, quantity integer)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into format_items values (1, 'one', 10), (2, 'two', 20), (3, 'three', 30)",
        &[],
    )
    .await?;
    Ok(())
}

/// `SQL` for `id = 1` on the unnamed statement: Parse, Bind with a binary
/// parameter and `result_formats`, a portal Describe, Execute, Sync.
async fn read_send(client: &mut WireClient, result_formats: &[i16]) -> Result<WireResponse, Error> {
    client
        .messages_send(&[
            parse_message_build("", SQL, &[INT4])?,
            bind_message_build("", &[1], &[&1i32.to_be_bytes()], result_formats)?,
            describe_message_build(b'P', "")?,
            execute_message_build()?,
            sync_message_build()?,
        ])
        .await
}

/// What a reply says, without the RowDescription's table OIDs (the cache
/// database's differ): the message order, each field's format code, the rows
/// and the SQLSTATE.
fn reply_facts(response: &WireResponse) -> impl PartialEq + std::fmt::Debug {
    (
        response.tags(),
        response.row_description_formats(),
        response
            .data_rows()
            .into_iter()
            .map(<[u8]>::to_vec)
            .collect::<Vec<_>>(),
        response.command_tags(),
        response.error_sqlstate(),
    )
}

/// A read bound with mixed per-column result formats is cached, and a hit
/// answers as origin does: the binary columns binary, the text column text.
#[tokio::test]
async fn test_mixed_result_formats_hit() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    format_items_create(&mut ctx).await?;
    let formats = [1, 0, 1];

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let expected = read_send(&mut origin, &formats).await?;
    assert_eq!(expected.row_description_formats(), Some(formats.to_vec()));
    assert_eq!(
        expected.data_rows(),
        vec![&b"\0\x03\0\0\0\x04\0\0\0\x01\0\0\0\x03one\0\0\0\x04\0\0\0\x0a"[..]],
        "origin's row: binary id, text name, binary quantity"
    );

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let m = ctx.metrics().await?;
    let miss = read_send(&mut client, &formats).await?;
    assert_eq!(reply_facts(&miss), reply_facts(&expected));
    let mut m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;

    for _ in 0..2 {
        let hit = read_send(&mut client, &formats).await?;
        assert_eq!(reply_facts(&hit), reply_facts(&expected));
        m = assert_cache_hit(&mut ctx, m).await?;
    }
    Ok(())
}

/// The reported client shape: a named statement described once, then bound
/// with per-column result formats and executed with no Parse or Describe.
#[tokio::test]
async fn test_mixed_result_formats_named_statement_reuse() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    format_items_create(&mut ctx).await?;
    let formats = [1, 0, 1];

    async fn prepare(client: &mut WireClient) -> Result<WireResponse, Error> {
        client
            .messages_send(&[
                parse_message_build("format_read", SQL, &[INT4])?,
                describe_message_build(b'S', "format_read")?,
                sync_message_build()?,
            ])
            .await
    }
    async fn execute(client: &mut WireClient, formats: &[i16]) -> Result<WireResponse, Error> {
        client
            .messages_send(&[
                bind_message_build("format_read", &[1], &[&1i32.to_be_bytes()], formats)?,
                execute_message_build()?,
                sync_message_build()?,
            ])
            .await
    }

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    prepare(&mut origin).await?;
    let expected = execute(&mut origin, &formats).await?;
    assert_eq!(expected.data_row_count(), 1);

    let mut client = WireClient::connect(ctx.cache_port).await?;
    prepare(&mut client).await?;
    let m = ctx.metrics().await?;
    let miss = execute(&mut client, &formats).await?;
    assert_eq!(reply_facts(&miss), reply_facts(&expected));
    let mut m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;

    for _ in 0..3 {
        let hit = execute(&mut client, &formats).await?;
        assert_eq!(reply_facts(&hit), reply_facts(&expected));
        m = assert_cache_hit(&mut ctx, m).await?;
    }
    Ok(())
}

/// The table and read of GitHub issue #10.
const ISSUE_SQL: &str = "SELECT id, name FROM t WHERE id = $1";

async fn issue_table_create(ctx: &mut TestContext) -> Result<(), Error> {
    ctx.query(
        "CREATE TABLE t (id integer PRIMARY KEY, name text NOT NULL)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO t VALUES (1, 'one'), (2, 'two'), (3, 'three')",
        &[],
    )
    .await?;
    Ok(())
}

/// The issue's captured first execution: Parse of `P0`, a statement
/// Describe, Bind with a binary parameter and `[1, 0]` result formats,
/// Execute, Sync.
async fn issue_first_execution(client: &mut WireClient) -> Result<WireResponse, Error> {
    client
        .messages_send(&[
            parse_message_build("P0", ISSUE_SQL, &[INT4])?,
            describe_message_build(b'S', "P0")?,
            bind_message_build("P0", &[1], &[&1i32.to_be_bytes()], &[1, 0])?,
            execute_message_build()?,
            sync_message_build()?,
        ])
        .await
}

/// Where a later execution of `P0` describes the statement.
#[derive(Clone, Copy, PartialEq)]
enum StatementDescribe {
    Absent,
    BeforeBind,
    AfterBind,
}

/// A later execution of `P0`: Bind, Execute, Sync, with a statement Describe
/// where `describe` puts it.
async fn issue_later_execution(
    client: &mut WireClient,
    describe: StatementDescribe,
) -> Result<WireResponse, Error> {
    let mut messages = Vec::new();
    if describe == StatementDescribe::BeforeBind {
        messages.push(describe_message_build(b'S', "P0")?);
    }
    messages.push(bind_message_build(
        "P0",
        &[1],
        &[&1i32.to_be_bytes()],
        &[1, 0],
    )?);
    if describe == StatementDescribe::AfterBind {
        messages.push(describe_message_build(b'S', "P0")?);
    }
    messages.push(execute_message_build()?);
    messages.push(sync_message_build()?);
    client.messages_send(&messages).await
}

/// Three executions of the issue's read on one connection, the later two
/// describing the statement again where `describe` says. The first forwards, since
/// it describes a statement the connection has not seen; the second is the
/// miss that caches the read; the third is a hit. Each reply is origin's.
async fn issue_replay(describe: StatementDescribe) -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    issue_table_create(&mut ctx).await?;

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let expected_first = issue_first_execution(&mut origin).await?;
    let expected_later = issue_later_execution(&mut origin, describe).await?;
    assert_eq!(
        expected_later.data_rows(),
        vec![&b"\0\x02\0\0\0\x04\0\0\0\x01\0\0\0\x03one"[..]],
        "origin's row: binary id, text name"
    );

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let m = ctx.metrics().await?;
    let first = issue_first_execution(&mut client).await?;
    assert_eq!(reply_facts(&first), reply_facts(&expected_first));
    let after = ctx.metrics().await?;
    let delta = metrics_delta(&m, &after);
    assert_eq!(delta.queries_uncacheable, 1, "the first execution forwards");
    assert_eq!(delta.queries_cacheable, 0);

    let m = ctx.metrics().await?;
    let miss = issue_later_execution(&mut client, describe).await?;
    assert_eq!(reply_facts(&miss), reply_facts(&expected_later));
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;

    let hit = issue_later_execution(&mut client, describe).await?;
    assert_eq!(reply_facts(&hit), reply_facts(&expected_later));
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// GitHub issue #10, the default Bun path as captured, with the named
/// statement reused by Bind alone.
#[tokio::test]
async fn test_issue_10_named_statement_replay() -> Result<(), Error> {
    issue_replay(StatementDescribe::Absent).await
}

/// The same replay with the statement described again on every execution.
/// A hit answers the Describe as origin does: ahead of BindComplete, with
/// format zero for every column whatever the Bind asks for.
#[tokio::test]
async fn test_issue_10_named_statement_replay_describing_each_execution() -> Result<(), Error> {
    issue_replay(StatementDescribe::BeforeBind).await
}

/// The replay with each later Describe sent after its Bind: the description
/// follows BindComplete.
#[tokio::test]
async fn test_statement_describe_after_bind_hit() -> Result<(), Error> {
    issue_replay(StatementDescribe::AfterBind).await
}

/// One cached read asked for under different format lists returns each
/// list's own encoding, from the serve pool and from the in-process memo.
#[tokio::test]
async fn test_result_format_lists_do_not_share_a_memo() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    format_items_create(&mut ctx).await?;
    let lists: [&[i16]; 4] = [&[1, 0, 1], &[0, 0, 1], &[], &[1]];

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let mut expected = Vec::new();
    for formats in lists {
        expected.push(read_send(&mut origin, formats).await?);
    }

    let mut client = WireClient::connect(ctx.cache_port).await?;
    read_send(&mut client, lists[0]).await?;
    ctx.cache_settle().await?;

    // Each list is served until the memo holds it, so the later rounds read
    // a memo that has every list's entry for this one query.
    for (formats, expected) in lists.iter().zip(&expected) {
        let memo_hits = ctx.metrics().await?.cache_memo_hits;
        let mut memoized = false;
        for _ in 0..20 {
            let served = read_send(&mut client, formats).await?;
            assert_eq!(reply_facts(&served), reply_facts(expected), "{formats:?}");
            if ctx.metrics().await?.cache_memo_hits > memo_hits {
                memoized = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(memoized, "{formats:?} never served from the memo");
    }
    for _ in 0..2 {
        for (formats, expected) in lists.iter().zip(&expected) {
            let m = ctx.metrics().await?;
            let served = read_send(&mut client, formats).await?;
            assert_eq!(reply_facts(&served), reply_facts(expected), "{formats:?}");
            let _ = assert_cache_hit(&mut ctx, m).await?;
        }
    }
    Ok(())
}

/// A Bind origin refuses gets origin's refusal even when the read is cached:
/// a code list that is not one per column, and a code that is no format. The
/// cache database is never asked, and the connection carries on.
#[tokio::test]
async fn test_refused_result_formats_are_origin_errors() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    format_items_create(&mut ctx).await?;

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    read_send(&mut client, &[]).await?;
    ctx.cache_settle().await?;
    let m = ctx.metrics().await?;
    let hit = read_send(&mut client, &[]).await?;
    assert_eq!(hit.data_row_count(), 1);
    let m = assert_cache_hit(&mut ctx, m).await?;

    let refused: [&[i16]; 4] = [&[1, 0], &[1, 0, 1, 0], &[2], &[1, 2, 0]];
    for formats in refused {
        let expected = read_send(&mut origin, formats).await?;
        assert!(expected.error_sqlstate().is_some(), "{formats:?}");
        let served = read_send(&mut client, formats).await?;
        assert_eq!(reply_facts(&served), reply_facts(&expected), "{formats:?}");
    }
    let after = ctx.metrics().await?;
    let delta = metrics_delta(&m, &after);
    assert_eq!(
        delta.queries_cache_error, 0,
        "a refused Bind reached the cache"
    );
    assert_eq!(delta.queries_cache_hit, 0, "a refused Bind was served");

    let hit = read_send(&mut client, &[1, 0, 1]).await?;
    assert_eq!(hit.data_row_count(), 1, "the connection carries on");
    Ok(())
}
