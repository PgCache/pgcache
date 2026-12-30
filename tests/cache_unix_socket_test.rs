//! pgcache reaching the cache database through a Unix socket: `--cache_host`
//! given a socket directory instead of a hostname.
#![cfg(unix)]

use std::io::Error;

use crate::util::{TestContext, connect_cache_db, origin_change_applied_in_place, query_warm};

mod util;

/// With the memo off every hit is read from the cache database, so serving,
/// population and CDC apply all cross the socket.
#[tokio::test]
async fn test_cache_unix_socket_serves_and_applies_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup_cache_unix_socket(&["--memo_cache_size", "0"]).await?;

    ctx.query("CREATE TABLE item (id integer PRIMARY KEY, name text)", &[])
        .await?;
    ctx.query("INSERT INTO item VALUES (1, 'a'), (2, 'b')", &[])
        .await?;
    ctx.cdc_decode_settle().await?;

    let query = "SELECT id, name FROM item WHERE id = 1";
    let m = query_warm(&mut ctx, query).await?;
    origin_change_applied_in_place(
        &mut ctx,
        m,
        "UPDATE item SET name = 'c' WHERE id = 1",
        query,
    )
    .await?;

    // A backend reached through a Unix socket has no client address; this
    // test's own connection is the only one over TCP.
    let cache_db = connect_cache_db(&ctx.dbs).await?;
    let row = cache_db
        .query_one(
            "SELECT count(*) FILTER (WHERE client_addr IS NULL), \
                    count(*) FILTER (WHERE client_addr IS NOT NULL) \
             FROM pg_stat_activity \
             WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()",
            &[],
        )
        .await
        .map_err(Error::other)?;
    let (over_socket, over_tcp): (i64, i64) = (row.get(0), row.get(1));
    assert!(over_socket > 0, "pgcache holds cache connections");
    assert_eq!(over_tcp, 0, "every pgcache connection uses the socket");
    Ok(())
}
