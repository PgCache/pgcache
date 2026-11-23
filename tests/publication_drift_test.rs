//! The publication is pgcache's own: it is recreated at start and nobody
//! else is meant to change it (PGC-672). The writer's poll compares it with
//! the state the writer maintains. What someone added is removed in place;
//! a change under which rows were not streamed tears the cache down and
//! rebuilds it, as a lost schema-change signal does.

use std::io::Error;
use std::time::Duration;

use crate::util::{TestContext, assert_cache_hit, assert_proxy_rows_match_origin, query_warm};

mod util;

const QUERY: &str = "select id, val from drift_items order by id";

/// Polls of the catalog or the metrics before a test gives up: well past
/// the writer's poll interval.
const ATTEMPTS: usize = 120;
const ATTEMPT_PAUSE: Duration = Duration::from_millis(250);

async fn items_create(ctx: &mut TestContext) -> Result<(), Error> {
    ctx.query(
        "create table drift_items (id integer primary key, val text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into drift_items (id, val) values (1, 'one'), (2, 'two')",
        &[],
    )
    .await?;
    Ok(())
}

async fn publication_name(ctx: &mut TestContext) -> Result<String, Error> {
    let rows = ctx
        .origin_query("select pubname::text from pg_publication", &[])
        .await?;
    rows.first()
        .map(|row| row.get(0))
        .ok_or_else(|| Error::other("origin has no publication"))
}

/// Waits until `count_sql`, a count over origin's catalog, returns zero.
async fn origin_count_zero_wait(ctx: &mut TestContext, count_sql: &str) -> Result<(), Error> {
    for _ in 0..ATTEMPTS {
        let rows = ctx.origin_query(count_sql, &[]).await?;
        if rows.first().map(|row| row.get::<_, i64>(0)) == Some(0) {
            return Ok(());
        }
        tokio::time::sleep(ATTEMPT_PAUSE).await;
    }
    Err(Error::other(format!("never reached zero: {count_sql}")))
}

/// A table and a schema entry someone else added carry rows nobody reads:
/// the poll takes them out again, with no cached query and with one, and
/// the cache is kept.
#[tokio::test]
async fn test_outside_additions_are_removed_and_cache_kept() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;
    ctx.query(
        "create table drift_other (id integer primary key, val text)",
        &[],
    )
    .await?;
    ctx.query("create schema drift_schema", &[]).await?;
    ctx.query(
        "create table drift_schema.inner_items (id integer primary key)",
        &[],
    )
    .await?;
    let publication = publication_name(&mut ctx).await?;
    let tables = "select count(*) from pg_publication_rel where prrelid = 'drift_other'::regclass";
    let schemas = "select count(*) from pg_publication_namespace";

    ctx.origin_query(
        &format!("alter publication {publication} add table drift_other"),
        &[],
    )
    .await?;
    origin_count_zero_wait(&mut ctx, tables).await?;

    let m = query_warm(&mut ctx, QUERY).await?;
    ctx.origin_query(
        &format!(
            "alter publication {publication} add table drift_other, tables in schema drift_schema"
        ),
        &[],
    )
    .await?;
    origin_count_zero_wait(&mut ctx, tables).await?;
    origin_count_zero_wait(&mut ctx, schemas).await?;

    assert_proxy_rows_match_origin(&mut ctx, QUERY).await?;
    let m = assert_cache_hit(&mut ctx, m).await?;
    assert_eq!(m.cache_restarts_total, 0, "nothing was lost: no rebuild");
    Ok(())
}

/// The cached table whole in a publication with the default options.
const ENTRY_WHOLE_SQL: &str = "select count(*) from pg_publication p \
     join pg_publication_rel r on r.prpubid = p.oid \
     where p.pubinsert and p.pubupdate and p.pubdelete and p.pubtruncate \
       and r.prrelid = 'drift_items'::regclass and r.prqual is null and r.prattrs is null";

async fn entry_whole(ctx: &mut TestContext) -> Result<bool, Error> {
    let rows = ctx.origin_query(ENTRY_WHOLE_SQL, &[]).await?;
    Ok(rows.first().map(|row| row.get::<_, i64>(0)) == Some(1))
}

/// Applies `change` (with `{publication}` in it) to a publication holding a
/// cached table, writes to the table, and expects the poll to rebuild the
/// cache: the write may never have been streamed.
async fn lossy_change_rebuilds(change: &str) -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;
    let publication = publication_name(&mut ctx).await?;
    let m = query_warm(&mut ctx, QUERY).await?;
    assert_eq!(m.cache_restarts_total, 0);

    ctx.origin_query(&change.replace("{publication}", &publication), &[])
        .await?;
    ctx.origin_query("update drift_items set val = 'changed' where id = 1", &[])
        .await?;

    let mut rebuilt = false;
    for _ in 0..ATTEMPTS {
        if ctx.metrics().await?.cache_restarts_total > 0 {
            rebuilt = true;
            break;
        }
        tokio::time::sleep(ATTEMPT_PAUSE).await;
    }
    assert!(rebuilt, "the poll tears the cache down: {change}");

    assert_proxy_rows_match_origin(&mut ctx, QUERY).await?;
    ctx.verdict_warm(QUERY).await?;
    assert_proxy_rows_match_origin(&mut ctx, QUERY).await?;

    assert!(
        entry_whole(&mut ctx).await?,
        "the rebuilt publication is pgcache's again: {change}"
    );
    Ok(())
}

/// A cached table taken out of the publication stops streaming.
#[tokio::test]
async fn test_cached_table_dropped_from_publication_rebuilds_cache() -> Result<(), Error> {
    lossy_change_rebuilds("alter publication {publication} drop table drift_items").await
}

/// A row filter on a cached table streams only some of its rows.
#[tokio::test]
async fn test_row_filter_on_cached_table_rebuilds_cache() -> Result<(), Error> {
    lossy_change_rebuilds("alter publication {publication} set table drift_items where (id > 100)")
        .await
}

/// A column list on a cached table streams only some of its columns. The
/// first write under it reports the table with fewer columns, which evicts
/// the table's queries before the poll runs: no rebuild is needed for reads
/// to stay right, and the entry is whole again once the table is cached
/// anew.
#[tokio::test]
async fn test_column_list_on_cached_table_is_undone() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    items_create(&mut ctx).await?;
    let publication = publication_name(&mut ctx).await?;
    query_warm(&mut ctx, QUERY).await?;

    ctx.origin_query(
        &format!("alter publication {publication} set table drift_items (id)"),
        &[],
    )
    .await?;
    ctx.origin_query("update drift_items set val = 'changed' where id = 1", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let mut whole = false;
    for _ in 0..ATTEMPTS {
        assert_proxy_rows_match_origin(&mut ctx, QUERY).await?;
        if entry_whole(&mut ctx).await? {
            whole = true;
            break;
        }
        tokio::time::sleep(ATTEMPT_PAUSE).await;
    }
    assert!(whole, "the column list is gone from the publication");
    ctx.verdict_warm(QUERY).await?;
    assert_proxy_rows_match_origin(&mut ctx, QUERY).await?;
    Ok(())
}

/// Publish options narrowed to inserts stream no update or delete.
#[tokio::test]
async fn test_publish_options_changed_rebuilds_cache() -> Result<(), Error> {
    lossy_change_rebuilds("alter publication {publication} set (publish = 'insert')").await
}
