//! COPY FROM STDIN through the extended protocol, as libpq sends it: a Sync
//! behind the COPY's Execute, then the data, then a second Sync. Origin reads
//! the first Sync as part of the copy and ignores it, so the copy's result
//! and the one ReadyForQuery follow the second (PGC-475).

use std::io::Error;
use std::time::Duration;

use crate::util::{
    TestContext, WireClient, WireResponse, assert_cache_hit, assert_cache_miss, bind_message_build,
    execute_message_build, parse_message_build, sync_message_build,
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
