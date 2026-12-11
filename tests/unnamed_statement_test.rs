//! A client that parses the unnamed statement afresh in every batch and
//! describes it there: Bun and postgres.js with `prepare: false` (PGC-676).
//! Every reply is compared whole with origin's, since a statement Describe is
//! answered with origin's own bytes whether the batch forwards or hits.

use std::io::Error;

use crate::util::{
    TestContext, WireClient, WireResponse, assert_cache_hit, assert_cache_miss, bind_message_build,
    describe_message_build, execute_message_build, flush_message_build, metrics_delta,
    parse_message_build, sync_message_build,
};

mod util;

const INT4: u32 = 23;
const TEXT: u32 = 25;

/// One read of `items` as a `prepare: false` client sends it.
#[derive(Clone, Copy)]
struct Read {
    sql: &'static str,
    parameter_oids: &'static [u32],
    /// The one parameter's value, bound in binary.
    parameter: &'static [u8],
    result_formats: &'static [i16],
}

const NAME_BY_ID: Read = Read {
    sql: "select id, name from items where id = $1",
    parameter_oids: &[INT4],
    parameter: &[0, 0, 0, 1],
    result_formats: &[1, 0],
};

/// `NAME_BY_ID` with the parameter's type left for origin to infer.
const NAME_BY_ID_UNTYPED: Read = Read {
    parameter_oids: &[],
    ..NAME_BY_ID
};

/// A read whose parameter and row descriptions both differ from
/// `NAME_BY_ID`'s.
const QUANTITY_BY_NAME: Read = Read {
    sql: "select quantity from items where name = $1",
    parameter_oids: &[TEXT],
    parameter: b"one",
    result_formats: &[1],
};

/// A read with `NAME_BY_ID`'s parameter and a row description of its own.
const QUANTITY_BY_ID: Read = Read {
    sql: "select quantity from items where id = $1",
    parameter_oids: &[INT4],
    parameter: &[0, 0, 0, 1],
    result_formats: &[1],
};

async fn items_create(ctx: &mut TestContext) -> Result<(), Error> {
    ctx.query(
        "create table items (id integer primary key, name text not null, quantity integer)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into items values (1, 'one', 10), (2, 'two', 20), (3, 'three', 30)",
        &[],
    )
    .await?;
    Ok(())
}

/// Parse of the unnamed statement and a Describe of it.
fn prepare_messages(read: Read) -> Result<Vec<Vec<u8>>, Error> {
    Ok(vec![
        parse_message_build("", read.sql, read.parameter_oids)?,
        describe_message_build(b'S', "")?,
    ])
}

/// Bind of the unnamed statement, Execute, Sync.
fn execute_messages(read: Read) -> Result<Vec<Vec<u8>>, Error> {
    Ok(vec![
        bind_message_build("", &[1], &[read.parameter], read.result_formats)?,
        execute_message_build()?,
        sync_message_build()?,
    ])
}

/// The whole execution in one batch: Parse, Describe, Bind, Execute, Sync.
fn batch_messages(read: Read) -> Result<Vec<Vec<u8>>, Error> {
    let mut messages = prepare_messages(read)?;
    messages.extend(execute_messages(read)?);
    Ok(messages)
}

async fn read_send(client: &mut WireClient, read: Read) -> Result<WireResponse, Error> {
    client.messages_send(&batch_messages(read)?).await
}

/// `read` once through the proxy, answered as origin answers it, without the
/// cache being asked.
async fn read_forwarded(
    ctx: &mut TestContext,
    client: &mut WireClient,
    read: Read,
    expected: &WireResponse,
) -> Result<(), Error> {
    let before = ctx.metrics().await?;
    let reply = read_send(client, read).await?;
    assert_eq!(reply.messages, expected.messages);
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_uncacheable, 1, "the execution forwards");
    assert_eq!(delta.queries_cacheable, 0);
    Ok(())
}

/// `read` once through the proxy as the miss that caches it.
async fn read_missed(
    ctx: &mut TestContext,
    client: &mut WireClient,
    read: Read,
    expected: &WireResponse,
) -> Result<(), Error> {
    let before = ctx.metrics().await?;
    let reply = read_send(client, read).await?;
    assert_eq!(reply.messages, expected.messages);
    assert_cache_miss(ctx, before).await?;
    ctx.cache_settle().await
}

/// `read` once through the proxy as a hit.
async fn read_hit(
    ctx: &mut TestContext,
    client: &mut WireClient,
    read: Read,
    expected: &WireResponse,
) -> Result<(), Error> {
    let before = ctx.metrics().await?;
    let reply = read_send(client, read).await?;
    assert_eq!(reply.messages, expected.messages);
    assert_cache_hit(ctx, before).await?;
    Ok(())
}

/// GitHub issue #10 with `prepare: false`: the same batch on one connection
/// forwards once to learn the statement's description, then is a miss, then
/// hits.
#[tokio::test]
async fn test_unnamed_statement_described_in_each_batch_hits() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let expected = read_send(&mut origin, NAME_BY_ID).await?;
    assert_eq!(expected.tags(), ['1', 't', 'T', '2', 'D', 'C', 'Z']);

    let mut client = WireClient::connect(ctx.cache_port).await?;
    read_forwarded(&mut ctx, &mut client, NAME_BY_ID, &expected).await?;
    read_missed(&mut ctx, &mut client, NAME_BY_ID, &expected).await?;
    for _ in 0..3 {
        read_hit(&mut ctx, &mut client, NAME_BY_ID, &expected).await?;
    }
    Ok(())
}

/// A binary parameter whose type the client does not declare is typed from
/// origin's description of the statement, as it would be were the statement
/// still held.
#[tokio::test]
async fn test_unnamed_statement_undeclared_parameter_type_hits() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let expected = read_send(&mut origin, NAME_BY_ID_UNTYPED).await?;
    assert_eq!(expected.data_row_count(), 1);

    let mut client = WireClient::connect(ctx.cache_port).await?;
    read_forwarded(&mut ctx, &mut client, NAME_BY_ID_UNTYPED, &expected).await?;
    read_missed(&mut ctx, &mut client, NAME_BY_ID_UNTYPED, &expected).await?;
    read_hit(&mut ctx, &mut client, NAME_BY_ID_UNTYPED, &expected).await?;
    Ok(())
}

/// Two reads taking turns on the unnamed statement each keep their own
/// description: both reach hits, each answered as origin answers it.
#[tokio::test]
async fn test_unnamed_statement_alternating_reads_hit() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;
    let reads = [NAME_BY_ID, QUANTITY_BY_NAME];

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let mut expected = Vec::new();
    for read in reads {
        expected.push(read_send(&mut origin, read).await?);
    }
    assert_ne!(expected[0].messages, expected[1].messages);

    let mut client = WireClient::connect(ctx.cache_port).await?;
    for (read, expected) in reads.into_iter().zip(&expected) {
        read_forwarded(&mut ctx, &mut client, read, expected).await?;
    }
    for (read, expected) in reads.into_iter().zip(&expected) {
        read_missed(&mut ctx, &mut client, read, expected).await?;
    }
    for _ in 0..2 {
        for (read, expected) in reads.into_iter().zip(&expected) {
            read_hit(&mut ctx, &mut client, read, expected).await?;
        }
    }
    Ok(())
}

/// A search_path change drops the descriptions the connection holds, so the
/// next execution forwards to learn the statement's description again.
#[tokio::test]
async fn test_unnamed_statement_search_path_change_forwards_once() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let expected = read_send(&mut origin, NAME_BY_ID).await?;

    let mut client = WireClient::connect(ctx.cache_port).await?;
    read_forwarded(&mut ctx, &mut client, NAME_BY_ID, &expected).await?;
    read_missed(&mut ctx, &mut client, NAME_BY_ID, &expected).await?;
    read_hit(&mut ctx, &mut client, NAME_BY_ID, &expected).await?;

    client.query("set search_path to public").await?;
    read_forwarded(&mut ctx, &mut client, NAME_BY_ID, &expected).await?;

    // The read may register again under the new search_path before it hits.
    let before = ctx.metrics().await?;
    let reply = read_send(&mut client, NAME_BY_ID).await?;
    assert_eq!(reply.messages, expected.messages);
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_cacheable, 1, "the cache is asked again");
    ctx.cache_settle().await?;
    read_hit(&mut ctx, &mut client, NAME_BY_ID, &expected).await?;
    Ok(())
}

/// The two-write shape a client uses when it must read the parameter types
/// before it can bind: Parse, Describe, Flush, then Bind, Execute, Sync once
/// origin has described the statement.
async fn read_send_describing_first(
    client: &mut WireClient,
    read: Read,
) -> Result<(WireResponse, WireResponse), Error> {
    let mut prepare = prepare_messages(read)?;
    prepare.push(flush_message_build()?);
    client.messages_write(&prepare).await?;
    let described = client.describe_reply_read().await?;
    let executed = client.messages_send(&execute_messages(read)?).await?;
    Ok((described, executed))
}

/// The two-write shape answers as origin does on every execution, and leaves
/// origin holding nothing once its Sync is answered.
#[tokio::test]
async fn test_unnamed_statement_described_before_a_flush() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let (expected_described, expected_executed) =
        read_send_describing_first(&mut origin, NAME_BY_ID_UNTYPED).await?;
    assert_eq!(expected_described.tags(), ['1', 't', 'T']);
    assert_eq!(expected_executed.tags(), ['2', 'D', 'C', 'Z']);

    let mut client = WireClient::connect(ctx.cache_port).await?;
    for execution in 0..4 {
        let (described, executed) =
            read_send_describing_first(&mut client, NAME_BY_ID_UNTYPED).await?;
        assert_eq!(
            described.messages, expected_described.messages,
            "execution {execution}"
        );
        assert_eq!(
            executed.messages, expected_executed.messages,
            "execution {execution}"
        );
        ctx.cache_settle().await?;

        let holders = ctx
            .origin_query(
                "select a.state, a.query from pg_locks l \
                 join pg_class c on c.oid = l.relation \
                 join pg_stat_activity a on a.pid = l.pid \
                 where c.relname = 'items' and l.pid <> pg_backend_pid()",
                &[],
            )
            .await?;
        let holders: Vec<(String, String)> =
            holders.iter().map(|row| (row.get(0), row.get(1))).collect();
        assert!(
            holders.is_empty(),
            "execution {execution}: origin still holds a lock on items: {holders:?}"
        );
    }
    Ok(())
}

/// The two-write shape is served from the cache: the Parse and Describe ahead
/// of the Flush leave origin at rest, so the Bind and Execute behind it are a
/// read the cache can answer (GitHub issue #10, PGC-475).
/// Mirrors `docs/walkthroughs/extended-protocol-unit.md`.
#[tokio::test]
async fn test_unnamed_statement_described_before_a_flush_hits() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let (expected_described, expected_executed) =
        read_send_describing_first(&mut origin, NAME_BY_ID).await?;

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let before = ctx.metrics().await?;
    let (described, executed) = read_send_describing_first(&mut client, NAME_BY_ID).await?;
    assert_eq!(described.messages, expected_described.messages);
    assert_eq!(executed.messages, expected_executed.messages);
    assert_cache_miss(&mut ctx, before).await?;
    ctx.cache_settle().await?;

    for execution in 0..3 {
        let before = ctx.metrics().await?;
        let (described, executed) = read_send_describing_first(&mut client, NAME_BY_ID).await?;
        assert_eq!(
            described.messages, expected_described.messages,
            "execution {execution}"
        );
        assert_eq!(
            executed.messages, expected_executed.messages,
            "execution {execution}"
        );
        assert_cache_hit(&mut ctx, before).await?;
    }
    Ok(())
}

/// Two different reads sent back to back before either reply is read each
/// keep their own description on the executions that follow.
#[tokio::test]
async fn test_unnamed_statement_pipelined_reads_keep_their_own_descriptions() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;
    let reads = [NAME_BY_ID, QUANTITY_BY_ID];

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let mut expected = Vec::new();
    for read in reads {
        expected.push(read_send(&mut origin, read).await?);
    }

    // Another connection caches the second read, so this one's later
    // executions of it can hit.
    let mut other = WireClient::connect(ctx.cache_port).await?;
    read_send(&mut other, QUANTITY_BY_ID).await?;
    read_send(&mut other, QUANTITY_BY_ID).await?;
    ctx.cache_settle().await?;

    let mut client = WireClient::connect(ctx.cache_port).await?;
    for _ in 0..3 {
        let mut pipelined = batch_messages(NAME_BY_ID)?;
        pipelined.extend(batch_messages(QUANTITY_BY_ID)?);
        let first = client.messages_send(&pipelined).await?;
        let second = client.response_read().await?;
        assert_eq!(first.messages, expected[0].messages);
        assert_eq!(second.messages, expected[1].messages);

        for (read, expected) in reads.into_iter().zip(&expected) {
            let reply = read_send(&mut client, read).await?;
            assert_eq!(reply.messages, expected.messages, "{}", read.sql);
        }
    }
    Ok(())
}

/// Parse of `read` as the named `statement`, a Describe of it, Sync.
fn named_prepare_messages(statement: &str, read: Read) -> Result<Vec<Vec<u8>>, Error> {
    Ok(vec![
        parse_message_build(statement, read.sql, read.parameter_oids)?,
        describe_message_build(b'S', statement)?,
        sync_message_build()?,
    ])
}

/// Two named prepares sent back to back before either reply is read: a later
/// prepare of the second read's text is described as origin describes it.
#[tokio::test]
async fn test_pipelined_prepares_keep_their_own_descriptions() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let expected = origin
        .messages_send(&named_prepare_messages("s3", QUANTITY_BY_NAME)?)
        .await?;

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let mut pipelined = named_prepare_messages("s1", NAME_BY_ID)?;
    pipelined.extend(named_prepare_messages("s2", QUANTITY_BY_NAME)?);
    client.messages_send(&pipelined).await?;
    client.response_read().await?;

    let reply = client
        .messages_send(&named_prepare_messages("s3", QUANTITY_BY_NAME)?)
        .await?;
    assert_eq!(reply.messages, expected.messages);
    Ok(())
}

/// A forwarded batch whose statement origin has not yet been given, sent
/// right behind another forwarded batch: each reply keeps its own
/// ParseComplete. `lazy` is prepared from the describe cache, so origin
/// learns it only when the proxy prepends its Parse to the forward.
#[tokio::test]
async fn test_pipelined_forward_of_a_statement_origin_lacks() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;

    // Two Binds make the batch one the cache is never asked for.
    fn pipelined_messages() -> Result<Vec<Vec<u8>>, Error> {
        let bind = bind_message_build("lazy", &[1], &[NAME_BY_ID.parameter], &[1, 0])?;
        Ok(vec![
            parse_message_build("", "select now() is not null", &[])?,
            bind_message_build("", &[], &[], &[])?,
            execute_message_build()?,
            sync_message_build()?,
            bind.clone(),
            bind,
            execute_message_build()?,
            sync_message_build()?,
        ])
    }

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    origin
        .messages_send(&named_prepare_messages("lazy", NAME_BY_ID)?)
        .await?;
    let expected_first = origin.messages_send(&pipelined_messages()?).await?;
    let expected_second = origin.response_read().await?;
    assert_eq!(expected_first.tags(), ['1', '2', 'D', 'C', 'Z']);
    assert_eq!(expected_second.tags(), ['2', '2', 'D', 'C', 'Z']);

    let mut client = WireClient::connect(ctx.cache_port).await?;
    client
        .messages_send(&named_prepare_messages("warm", NAME_BY_ID)?)
        .await?;
    let before = ctx.metrics().await?;
    client
        .messages_send(&named_prepare_messages("lazy", NAME_BY_ID)?)
        .await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(
        delta.protocol_describe_cache_hits, 1,
        "lazy is prepared without origin"
    );

    let first = client.messages_send(&pipelined_messages()?).await?;
    let second = client.response_read().await?;
    assert_eq!(first.messages, expected_first.messages);
    assert_eq!(second.messages, expected_second.messages);
    Ok(())
}

/// Parse of the unnamed statement, Bind, Execute, Sync, for `id`.
fn unnamed_parse_execute_messages(read: Read, id: i32) -> Result<Vec<Vec<u8>>, Error> {
    Ok(vec![
        parse_message_build("", read.sql, read.parameter_oids)?,
        bind_message_build("", &[1], &[&id.to_be_bytes()], read.result_formats)?,
        execute_message_build()?,
        sync_message_build()?,
    ])
}

/// A Bind of the unnamed statement with no Parse in its batch runs the
/// statement the client last parsed, even when that Parse was answered from
/// the cache and origin still holds an earlier unnamed statement.
#[tokio::test]
async fn test_unnamed_statement_bound_again_after_a_hit() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;

    async fn sequence_send(client: &mut WireClient) -> Result<Vec<WireResponse>, Error> {
        let mut replies = Vec::new();
        let earlier = unnamed_parse_execute_messages(QUANTITY_BY_ID, 1)?;
        replies.push(client.messages_send(&earlier).await?);
        let parsed = unnamed_parse_execute_messages(NAME_BY_ID, 1)?;
        replies.push(client.messages_send(&parsed).await?);
        let bound_again = [
            bind_message_build("", &[1], &[&2i32.to_be_bytes()], NAME_BY_ID.result_formats)?,
            execute_message_build()?,
            sync_message_build()?,
        ];
        replies.push(client.messages_send(&bound_again).await?);
        Ok(replies)
    }

    let mut origin = WireClient::connect(ctx.dbs.origin.db_port()).await?;
    let expected = sequence_send(&mut origin).await?;

    // Another connection caches the read for `id = 1`, so this one's Parse of
    // it is answered without origin.
    let mut other = WireClient::connect(ctx.cache_port).await?;
    for _ in 0..2 {
        other
            .messages_send(&unnamed_parse_execute_messages(NAME_BY_ID, 1)?)
            .await?;
        ctx.cache_settle().await?;
    }

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let replies = sequence_send(&mut client).await?;
    for (step, (reply, expected)) in replies.iter().zip(&expected).enumerate() {
        assert_eq!(
            (reply.tags(), reply.error_sqlstate(), reply.data_rows()),
            (
                expected.tags(),
                expected.error_sqlstate(),
                expected.data_rows()
            ),
            "step {step}"
        );
    }
    Ok(())
}
