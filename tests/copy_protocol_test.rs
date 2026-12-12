//! COPY FROM STDIN through the extended protocol, as libpq sends it: a Sync
//! behind the COPY's Execute, then the data, then a second Sync. Origin reads
//! the first Sync as part of the copy and ignores it, so the copy's result
//! and the one ReadyForQuery follow the second (PGC-475).
//!
//! Origin reads everything behind a COPY as copy data until the copy ends,
//! a query of the proxy's own included, so no probe is written while a
//! client request is unanswered (PGC-682).

use std::io::Error;
use std::time::Duration;

use crate::util::{
    TestContext, WireClient, WireResponse, assert_cache_hit, assert_cache_miss, bind_message_build,
    execute_message_build, parse_message_build, query_message_build, sync_message_build,
};

mod util;

const READ: &str = "select name from items where id = 1";

fn copy_data_message_build(row: &[u8]) -> Result<Vec<u8>, Error> {
    let len = u32::try_from(row.len() + 4).map_err(Error::other)?;
    let mut message = vec![b'd'];
    message.extend_from_slice(&len.to_be_bytes());
    message.extend_from_slice(row);
    Ok(message)
}

fn copy_done_message_build() -> Vec<u8> {
    vec![b'c', 0, 0, 0, 4]
}

/// Tables for the copy and the cached read, and a connection that has the
/// read cached.
async fn copy_setup(ctx: &mut TestContext) -> Result<(WireClient, WireResponse), Error> {
    ctx.query(
        "create table items (id integer primary key, name text not null)",
        &[],
    )
    .await?;
    ctx.query("insert into items values (1, 'one')", &[])
        .await?;
    ctx.query("create table loaded (id integer primary key)", &[])
        .await?;

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let before = ctx.metrics().await?;
    let expected = client.query(READ).await?;
    assert_eq!(expected.first_value().as_deref(), Some("one"));
    assert_cache_miss(ctx, before).await?;
    ctx.cache_settle().await?;
    Ok((client, expected))
}

/// Send the COPY with a Sync behind its Execute and read up to the
/// CopyInResponse, which is all origin sends before the data.
async fn copy_begin(client: &mut WireClient) -> Result<(), Error> {
    let no_values: [&[u8]; 0] = [];
    client
        .messages_write(&[
            parse_message_build("", "copy loaded from stdin", &[])?,
            bind_message_build("", &[], &no_values, &[])?,
            execute_message_build()?,
            sync_message_build()?,
        ])
        .await?;
    let mut tags = Vec::new();
    while tags.last() != Some(&'G') {
        tags.push(char::from(client.message_read().await?.tag));
    }
    assert_eq!(tags, ['1', '2', 'G']);
    Ok(())
}

/// The tags of every message up to and including the first `last`.
async fn tags_through(client: &mut WireClient, last: char) -> Result<Vec<char>, Error> {
    let mut tags = Vec::new();
    while tags.last() != Some(&last) {
        let message = tokio::time::timeout(Duration::from_secs(5), client.message_read())
            .await
            .map_err(|_| Error::other(format!("no reply after {tags:?}")))??;
        tags.push(char::from(message.tag));
    }
    Ok(tags)
}

/// A context whose proxy runs the read-after-write gate, which follows a
/// write with a commit-LSN probe. The suite runs with it off.
async fn gated_setup() -> Result<TestContext, Error> {
    TestContext::setup_fault(&[("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "0")]).await
}

/// The cached read is answered from the cache: nothing the copy left behind
/// holds its reply back.
async fn read_hits(
    ctx: &mut TestContext,
    client: &mut WireClient,
    expected: &WireResponse,
) -> Result<(), Error> {
    ctx.cache_settle().await?;
    let before = ctx.metrics().await?;
    let reply = tokio::time::timeout(Duration::from_secs(5), client.query(READ))
        .await
        .map_err(|_| Error::other("the read after the copy got no reply"))??;
    assert_eq!(reply.tags(), expected.tags());
    assert_eq!(reply.first_value(), expected.first_value());
    assert_cache_hit(ctx, before).await?;
    Ok(())
}

#[tokio::test]
async fn test_extended_copy_in_leaves_the_connection_in_step() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    let (mut client, expected) = copy_setup(&mut ctx).await?;

    copy_begin(&mut client).await?;
    let reply = client
        .messages_send(&[
            copy_data_message_build(b"1\n")?,
            copy_data_message_build(b"2\n")?,
            copy_done_message_build(),
            sync_message_build()?,
        ])
        .await?;
    assert_eq!(reply.tags(), ['C', 'Z']);
    assert_eq!(reply.command_tags(), ["COPY 2"]);

    read_hits(&mut ctx, &mut client, &expected).await
}

/// A copy that fails on its data: origin reports the error at once and
/// skips to the Sync that follows the data.
#[tokio::test]
async fn test_extended_copy_in_that_fails_leaves_the_connection_in_step() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    let (mut client, expected) = copy_setup(&mut ctx).await?;

    copy_begin(&mut client).await?;
    let reply = client
        .messages_send(&[
            copy_data_message_build(b"not a number\n")?,
            copy_done_message_build(),
            sync_message_build()?,
        ])
        .await?;
    assert_eq!(reply.tags(), ['E', 'Z']);
    assert_eq!(reply.error_sqlstate().as_deref(), Some("22P02"));

    read_hits(&mut ctx, &mut client, &expected).await
}

/// The COPY, its data and both Syncs in one write, so the data and the
/// copy's end reach origin before the proxy reads its CopyInResponse.
#[tokio::test]
async fn test_extended_copy_in_written_in_one_write_leaves_the_connection_in_step()
-> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    let (mut client, expected) = copy_setup(&mut ctx).await?;

    let no_values: [&[u8]; 0] = [];
    let reply = client
        .messages_send(&[
            parse_message_build("", "copy loaded from stdin", &[])?,
            bind_message_build("", &[], &no_values, &[])?,
            execute_message_build()?,
            sync_message_build()?,
            copy_data_message_build(b"1\n")?,
            copy_data_message_build(b"2\n")?,
            copy_done_message_build(),
            sync_message_build()?,
        ])
        .await?;
    assert_eq!(reply.tags(), ['1', '2', 'G', 'C', 'Z']);
    assert_eq!(reply.command_tags(), ["COPY 2"]);

    read_hits(&mut ctx, &mut client, &expected).await
}

/// A write and the COPY in one write: the write's ReadyForQuery finds the
/// COPY unanswered, and its commit-LSN probe waits for the copy to end.
#[tokio::test]
async fn test_copy_in_written_with_a_write_ahead_is_not_met_by_a_probe() -> Result<(), Error> {
    let mut ctx = gated_setup().await?;
    let (mut client, expected) = copy_setup(&mut ctx).await?;
    let before = ctx.metrics().await?;

    client
        .messages_write(&[
            query_message_build("insert into loaded values (100)")?,
            query_message_build("copy loaded from stdin")?,
        ])
        .await?;
    assert_eq!(tags_through(&mut client, 'G').await?, ['C', 'Z', 'G']);
    client
        .messages_write(&[copy_data_message_build(b"1\n")?, copy_done_message_build()])
        .await?;
    assert_eq!(tags_through(&mut client, 'Z').await?, ['C', 'Z']);

    read_hits(&mut ctx, &mut client, &expected).await?;
    let probes = ctx.metrics().await?.raw_probes - before.raw_probes;
    assert!(
        probes > 0,
        "the writes are bounded by a probe once answered"
    );
    Ok(())
}

/// The COPY sent once the write is answered, while the write's probe is in
/// flight: the probe's ReadyForQuery finds the COPY unanswered, and the
/// probe for the COPY's own write waits for the copy to end.
#[tokio::test]
async fn test_copy_in_right_after_a_write_is_not_met_by_a_probe() -> Result<(), Error> {
    let mut ctx = gated_setup().await?;
    let (mut client, expected) = copy_setup(&mut ctx).await?;

    for round in 0..10 {
        client
            .query(&format!("insert into loaded values ({})", 1000 + round))
            .await?;
        client.query_send("copy loaded from stdin").await?;
        assert_eq!(
            tags_through(&mut client, 'G').await?,
            ['G'],
            "round {round}"
        );
        // Time for the probe's reply to arrive while origin reads data.
        tokio::time::sleep(Duration::from_millis(20)).await;
        client
            .messages_write(&[
                copy_data_message_build(format!("{round}\n").as_bytes())?,
                copy_done_message_build(),
            ])
            .await?;
        assert_eq!(
            tags_through(&mut client, 'Z').await?,
            ['C', 'Z'],
            "round {round}"
        );
    }

    read_hits(&mut ctx, &mut client, &expected).await
}

/// A `RESET` and the COPY in one write: the settings probe the `RESET`
/// calls for (origin reports no new value for `bytea_output`) waits for the
/// copy to end, and the read after it is keyed on what the probe then
/// samples.
#[tokio::test]
async fn test_copy_in_written_with_a_reset_ahead_is_not_met_by_a_probe() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    let (mut client, expected) = copy_setup(&mut ctx).await?;

    client
        .messages_write(&[
            query_message_build("reset bytea_output")?,
            query_message_build("copy loaded from stdin")?,
        ])
        .await?;
    assert_eq!(tags_through(&mut client, 'G').await?, ['C', 'Z', 'G']);
    client
        .messages_write(&[copy_data_message_build(b"1\n")?, copy_done_message_build()])
        .await?;
    assert_eq!(tags_through(&mut client, 'Z').await?, ['C', 'Z']);

    read_hits(&mut ctx, &mut client, &expected).await
}
