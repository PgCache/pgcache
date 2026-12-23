use std::io::Error;

use tokio_postgres::error::SqlState;

use crate::util::{
    TestContext, assert_cache_hit, assert_cache_miss, assert_limit_order_decides,
    assert_proxy_rows_match_origin, assert_row_at, metrics_delta, origin_change_applied_in_place,
    origin_change_invalidates, query_warm,
};

mod util;

/// Shared table setup used across all limit/offset sub-tests: an `items`
/// table with ids 1..=10, inserted in descending id order so a population
/// that ignored `ORDER BY id` would load the wrong rows.
async fn setup_items_table(ctx: &mut TestContext) -> Result<(), Error> {
    ctx.query(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, category TEXT)",
        &[],
    )
    .await?;

    ctx.query(
        "INSERT INTO items (id, name, category) VALUES \
         (10, 'j', 'z'), (9, 'i', 'z'), (8, 'h', 'z'), (7, 'g', 'z'), (6, 'f', 'y'), \
         (5, 'e', 'y'), (4, 'd', 'y'), (3, 'c', 'x'), (2, 'b', 'x'), (1, 'a', 'x')",
        &[],
    )
    .await?;

    Ok(())
}

/// Test that a LIMIT query is cached and served correctly.
///
/// Flow:
///   1. SELECT ... LIMIT 2 → cache miss, forwarded to origin
///   2. Wait for cache population
///   3. Same query → cache hit, served from cache with correct 2 rows
#[tokio::test]
async fn test_limit_basic_cache() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let query = "SELECT id, name FROM items WHERE category = 'x' ORDER BY id LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;

    // First query — cache miss
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query).await?;
    // RowDescription + 2 DataRows + CommandComplete = 4 messages
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("name", "a")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("name", "b")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Second query — cache hit, same data
    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("name", "a")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("name", "b")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test that LIMIT and OFFSET queries share a cache entry.
///
/// Flow:
///   1. SELECT ... ORDER BY id LIMIT 3 → cache miss, populates with 3 rows
///   2. SELECT ... ORDER BY id LIMIT 2 → cache hit (2 ≤ 3, sufficient)
///   3. SELECT ... ORDER BY id LIMIT 2 OFFSET 1 → cache hit (2+1=3 ≤ 3)
#[tokio::test]
async fn test_limit_shared_fingerprint() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let base = "SELECT id, name FROM items WHERE category = 'z' ORDER BY id";
    assert_limit_order_decides(&ctx, &format!("{base} LIMIT 3")).await?;

    // LIMIT 3 → cache miss, populates up to 3 rows
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(&format!("{base} LIMIT 3")).await?;
    assert_eq!(res.len(), 5); // RowDescription + 3 rows + CommandComplete
    assert_row_at(&res, 1, &[("id", "7")])?;
    assert_row_at(&res, 3, &[("id", "9")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // LIMIT 2 → cache hit (2 ≤ 3)
    let res = ctx.simple_query(&format!("{base} LIMIT 2")).await?;
    assert_eq!(res.len(), 4); // RowDescription + 2 rows + CommandComplete
    assert_row_at(&res, 1, &[("id", "7"), ("name", "g")])?;
    assert_row_at(&res, 2, &[("id", "8"), ("name", "h")])?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    // LIMIT 2 OFFSET 1 → cache hit (2+1=3 ≤ 3)
    let res = ctx
        .simple_query(&format!("{base} LIMIT 2 OFFSET 1"))
        .await?;
    assert_eq!(res.len(), 4); // RowDescription + 2 rows + CommandComplete
    assert_row_at(&res, 1, &[("id", "8"), ("name", "h")])?;
    assert_row_at(&res, 2, &[("id", "9"), ("name", "i")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test limit bump: when a query requests more rows than currently cached,
/// it should forward to origin and re-populate with the higher limit.
///
/// Flow:
///   1. SELECT ... LIMIT 2 → cache miss, populates with 2 rows
///   2. SELECT ... LIMIT 2 → cache hit
///   3. SELECT ... LIMIT 4 → cache miss (4 > 2, triggers limit bump)
///   4. Wait for re-population
///   5. SELECT ... LIMIT 4 → cache hit with 4 rows
///   6. SELECT ... LIMIT 2 → cache hit (2 ≤ 4, still works)
#[tokio::test]
async fn test_limit_bump() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let base = "SELECT id, name FROM items WHERE category = 'y' ORDER BY id";
    assert_limit_order_decides(&ctx, &format!("{base} LIMIT 2")).await?;

    // LIMIT 2 → cache miss, populates with 2 rows
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(&format!("{base} LIMIT 2")).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "4"), ("name", "d")])?;
    assert_row_at(&res, 2, &[("id", "5"), ("name", "e")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // LIMIT 2 → cache hit
    let res = ctx.simple_query(&format!("{base} LIMIT 2")).await?;
    assert_eq!(res.len(), 4);
    let m = assert_cache_hit(&mut ctx, m).await?;

    // LIMIT 3 → cache miss (3 > 2, limit bump)
    let res = ctx.simple_query(&format!("{base} LIMIT 3")).await?;
    assert_eq!(res.len(), 5);
    assert_row_at(&res, 1, &[("id", "4")])?;
    assert_row_at(&res, 2, &[("id", "5")])?;
    assert_row_at(&res, 3, &[("id", "6")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // LIMIT 3 → cache hit after re-population
    let res = ctx.simple_query(&format!("{base} LIMIT 3")).await?;
    assert_eq!(res.len(), 5);
    assert_row_at(&res, 1, &[("id", "4"), ("name", "d")])?;
    assert_row_at(&res, 2, &[("id", "5"), ("name", "e")])?;
    assert_row_at(&res, 3, &[("id", "6"), ("name", "f")])?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    // LIMIT 2 → still a cache hit (2 ≤ 3)
    let res = ctx.simple_query(&format!("{base} LIMIT 2")).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "4"), ("name", "d")])?;
    assert_row_at(&res, 2, &[("id", "5"), ("name", "e")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test that the same base query without LIMIT also works with an
/// existing limited cache entry — it should trigger a limit bump to
/// unlimited and then serve all rows.
///
/// Flow:
///   1. SELECT ... LIMIT 2 → cache miss, populates with 2 rows
///   2. SELECT ... (no LIMIT) → cache miss (needs unlimited, triggers bump)
///   3. Wait for re-population
///   4. SELECT ... (no LIMIT) → cache hit with all rows
///   5. SELECT ... LIMIT 2 → still cache hit
#[tokio::test]
async fn test_limit_bump_to_unlimited() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let base = "SELECT id, name FROM items WHERE category = 'x' ORDER BY id";
    assert_limit_order_decides(&ctx, &format!("{base} LIMIT 2")).await?;

    // LIMIT 2 → cache miss, then a hit serving the populated top 2
    let m = ctx.metrics().await?;
    ctx.simple_query(&format!("{base} LIMIT 2")).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;
    assert_proxy_rows_match_origin(&mut ctx, &format!("{base} LIMIT 2")).await?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    // No LIMIT → cache miss (needs all rows, only 2 cached)
    let res = ctx.simple_query(base).await?;
    // category 'x' has 3 rows (ids 1,2,3)
    assert_eq!(res.len(), 5); // RowDescription + 3 rows + CommandComplete
    assert_row_at(&res, 1, &[("id", "1")])?;
    assert_row_at(&res, 2, &[("id", "2")])?;
    assert_row_at(&res, 3, &[("id", "3")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // No LIMIT → cache hit (now unlimited)
    let res = ctx.simple_query(base).await?;
    assert_eq!(res.len(), 5);
    let m = assert_cache_hit(&mut ctx, m).await?;

    // LIMIT 2 → cache hit (2 ≤ unlimited)
    let res = ctx.simple_query(&format!("{base} LIMIT 2")).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("name", "a")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("name", "b")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test CDC invalidation: DELETE on a limited query's table should invalidate
/// the cache because the cached result may have fewer rows than the LIMIT window.
///
/// Flow:
///   1. SELECT ... LIMIT 3 → cache miss, populates
///   2. Cache hit
///   3. DELETE a row from origin (via CDC)
///   4. Same query → cache miss (invalidated by DELETE)
#[tokio::test]
async fn test_limit_cdc_delete_invalidates() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let query = "SELECT id, name FROM items WHERE category = 'z' ORDER BY id LIMIT 3";
    assert_limit_order_decides(&ctx, query).await?;

    // First query — cache miss
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 5);
    assert_row_at(&res, 1, &[("id", "7")])?;
    assert_row_at(&res, 2, &[("id", "8")])?;
    assert_row_at(&res, 3, &[("id", "9")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Cache hit
    assert_proxy_rows_match_origin(&mut ctx, query).await?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Delete a row from origin (bypassing proxy, directly on origin)
    ctx.origin_query("DELETE FROM items WHERE id = 7", &[])
        .await?;

    ctx.cdc_apply_settle().await?;

    // Should be cache miss — DELETE on a limited query invalidates
    let res = ctx.simple_query(query).await?;
    // After delete: remaining z-category rows are 8,9,10 → LIMIT 3 returns all 3
    assert_eq!(res.len(), 5);
    assert_row_at(&res, 1, &[("id", "8")])?;
    assert_row_at(&res, 2, &[("id", "9")])?;
    assert_row_at(&res, 3, &[("id", "10")])?;
    let _m = assert_cache_miss(&mut ctx, m).await?;

    Ok(())
}

/// Test CDC behavior: INSERT on a limited query's table should NOT invalidate.
/// The extra row is added to the cache table; LIMIT is applied at serve time,
/// so the result is still correct.
///
/// Flow:
///   1. SELECT ... LIMIT 2 → cache miss, populates
///   2. Cache hit
///   3. INSERT a matching row on origin (via CDC)
///   4. Same query → cache hit (not invalidated by INSERT)
#[tokio::test]
async fn test_limit_cdc_insert_no_invalidation() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let query = "SELECT id, name FROM items WHERE category = 'x' ORDER BY id LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;

    // First query — cache miss
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("name", "a")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("name", "b")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Cache hit
    ctx.simple_query(query).await?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Insert a new matching row on origin
    ctx.origin_query(
        "INSERT INTO items (id, name, category) VALUES (11, 'k', 'x')",
        &[],
    )
    .await?;

    ctx.cdc_apply_settle().await?;

    // Should still be cache hit — INSERT doesn't invalidate limited queries
    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    // LIMIT 2 ORDER BY id → still returns first 2 rows
    assert_row_at(&res, 1, &[("id", "1"), ("name", "a")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("name", "b")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test LIMIT with OFFSET serving from cache.
///
/// Flow:
///   1. SELECT ... LIMIT 3 → cache miss, populates 3 rows
///   2. SELECT ... LIMIT 2 OFFSET 1 → cache hit with correct window
#[tokio::test]
async fn test_limit_offset_cache_hit() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let base = "SELECT id, name FROM items WHERE category = 'z' ORDER BY id";
    assert_limit_order_decides(&ctx, &format!("{base} LIMIT 3")).await?;

    // LIMIT 3 → cache miss, populates 3 rows
    let m = ctx.metrics().await?;
    ctx.simple_query(&format!("{base} LIMIT 3")).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // LIMIT 2 OFFSET 1 → cache hit (2+1=3 ≤ 3)
    let res = ctx
        .simple_query(&format!("{base} LIMIT 2 OFFSET 1"))
        .await?;
    assert_eq!(res.len(), 4); // RowDescription + 2 rows + CommandComplete
    assert_row_at(&res, 1, &[("id", "8"), ("name", "h")])?;
    assert_row_at(&res, 2, &[("id", "9"), ("name", "i")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test LIMIT with OFFSET serving from cache.
///
/// Flow:
///   1. SELECT ... LIMIT 1 OFFSET 2 → cache miss, populates 3 rows
///   2. SELECT ... LIMIT 3 → cache hit with correct window
#[tokio::test]
async fn test_limit_offset_limit_cache_hit() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let base = "SELECT id, name FROM items WHERE category = 'z' ORDER BY id";
    assert_limit_order_decides(&ctx, &format!("{base} LIMIT 3")).await?;

    // LIMIT 1 OFFSET 2 → cache miss, populates 3 rows
    let m = ctx.metrics().await?;
    ctx.simple_query(&format!("{base} LIMIT 1 OFFSET 2"))
        .await?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    let res = ctx.simple_query(&format!("{base} LIMIT 3")).await?;
    assert_eq!(res.len(), 5); // RowDescription + 3 rows + CommandComplete
    assert_row_at(&res, 1, &[("id", "7"), ("name", "g")])?;
    assert_row_at(&res, 2, &[("id", "8"), ("name", "h")])?;
    assert_row_at(&res, 3, &[("id", "9"), ("name", "i")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test LIMIT with extended protocol (parameterized queries).
///
/// Flow:
///   1. Prepared statement with LIMIT $2 → cache miss
///   2. Same params → cache hit
///   3. Different LIMIT value within cached range → cache hit
#[tokio::test]
async fn test_limit_extended_protocol() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let stmt = ctx
        .prepare("SELECT id, name FROM items WHERE category = $1 ORDER BY id LIMIT $2")
        .await?;
    assert_limit_order_decides(
        &ctx,
        "SELECT id, name FROM items WHERE category = 'z' ORDER BY id LIMIT 3",
    )
    .await?;

    // LIMIT 3 → cache miss
    let m = ctx.metrics().await?;
    let rows = ctx.query(&stmt, &[&"z", &3i64]).await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].get::<_, i32>("id"), 7);
    assert_eq!(rows[2].get::<_, i32>("id"), 9);
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // LIMIT 3 → cache hit
    let rows = ctx.query(&stmt, &[&"z", &3i64]).await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].get::<_, i32>("id"), 7);
    let m = assert_cache_hit(&mut ctx, m).await?;

    // LIMIT 2 → cache hit (2 ≤ 3)
    let rows = ctx.query(&stmt, &[&"z", &2i64]).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, i32>("id"), 7);
    assert_eq!(rows[1].get::<_, i32>("id"), 8);
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test that LIMIT on set operations (UNION) is cacheable.
/// All rows are populated per-branch, LIMIT is applied at serve time.
#[tokio::test]
async fn test_limit_union_cacheable() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let query = "SELECT id FROM items WHERE category = 'x' \
                 UNION SELECT id FROM items WHERE category = 'y' \
                 LIMIT 3";

    // First query — cache miss, triggers population
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query).await?;
    // UNION produces 6 unique ids (1-6), LIMIT 3 → 3 rows
    assert_eq!(res.len(), 5); // RowDescription + 3 rows + CommandComplete
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Second query — cache hit, LIMIT applied at serve time
    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 5);
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test OFFSET-only queries (no LIMIT count).
/// OFFSET without LIMIT means "all rows starting from offset",
/// which requires all rows to be cached (unlimited).
///
/// Flow:
///   1. SELECT ... OFFSET 1 → cache miss, populates all rows (unlimited)
///   2. Same query → cache hit
#[tokio::test]
async fn test_offset_only() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let query = "SELECT id, name FROM items WHERE category = 'x' ORDER BY id OFFSET 1";

    // OFFSET only → cache miss (needs unlimited)
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query).await?;
    // category 'x' has 3 rows, OFFSET 1 → 2 rows
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "2"), ("name", "b")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("name", "c")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Same query → cache hit (unlimited rows cached)
    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "2"), ("name", "b")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("name", "c")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

// ----- CDC UPDATE on a LIMIT-cached row (PGC-94) -----

/// UPDATE on an untracked row that promotes it into the window. The
/// LocalEval upsert path adds the row to the per-table cache and
/// serving's ORDER BY + LIMIT picks the new top-N from the superset.
#[tokio::test]
async fn test_limit_cdc_update_promotes_untracked_row_single_table() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "CREATE TABLE rankings (id INTEGER PRIMARY KEY, value INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO rankings (id, value) VALUES \
         (5, 10), (4, 20), (3, 30), (2, 40), (1, 50)",
        &[],
    )
    .await?;

    let query = "SELECT id, value FROM rankings ORDER BY value DESC LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("value", "50")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("value", "40")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;
    ctx.simple_query(query).await?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    ctx.origin_query("UPDATE rankings SET value = 100 WHERE id = 5", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "5"), ("value", "100")])?;
    assert_row_at(&res, 2, &[("id", "1"), ("value", "50")])?;

    Ok(())
}

/// Multi-table promotion via JOIN. The new top-ranked post's owner is
/// not in cache_users, so the join needs fresh data — `row_uncached_invalidation_check`
/// invalidates via `join_membership_unchanged` (non-PK join column).
#[tokio::test]
async fn test_limit_cdc_update_promotes_untracked_row_via_join() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)",
        &[],
    )
    .await?;
    ctx.query(
        "CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER, score INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO posts (id, user_id, score) VALUES \
         (1, 1, 50), (2, 1, 40), (3, 2, 30), (4, 2, 20), (5, 3, 10)",
        &[],
    )
    .await?;

    let query = "SELECT p.id, p.score, u.name \
                 FROM posts p JOIN users u ON u.id = p.user_id \
                 ORDER BY p.score DESC LIMIT 2";

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("score", "50"), ("name", "alice")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("score", "40"), ("name", "alice")])?;
    let _m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    ctx.origin_query("UPDATE posts SET score = 100 WHERE id = 5", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "5"), ("score", "100"), ("name", "carol")])?;
    assert_row_at(&res, 2, &[("id", "1"), ("score", "50"), ("name", "alice")])?;

    Ok(())
}

/// PGC-94 regression. UPDATE on a *cached* row whose new value demotes
/// it out of the LIMIT window. The row that should take its place is
/// outside the cache. `row_cached_invalidation_check` invalidates
/// because the ORDER BY column changed — repopulation pulls in the
/// correct top-N from origin.
#[tokio::test]
async fn test_limit_cdc_update_demotes_cached_row_leaves_gap() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "CREATE TABLE rankings (id INTEGER PRIMARY KEY, value INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO rankings (id, value) VALUES \
         (5, 10), (4, 20), (3, 30), (2, 40), (1, 50)",
        &[],
    )
    .await?;

    let query = "SELECT id, value FROM rankings ORDER BY value DESC LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("value", "50")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("value", "40")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;
    ctx.simple_query(query).await?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    ctx.origin_query("UPDATE rankings SET value = 5 WHERE id = 1", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "2"), ("value", "40")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("value", "30")])?;

    Ok(())
}

/// Positive control: UPDATE on a column that does NOT define the LIMIT
/// window stays a cache hit. The row is upserted in place with the
/// new value; no spurious invalidation.
#[tokio::test]
async fn test_limit_cdc_update_non_window_column_keeps_cache() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "CREATE TABLE rankings (id INTEGER PRIMARY KEY, name TEXT, value INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO rankings (id, name, value) VALUES \
         (3, 'gamma', 30), (2, 'beta', 40), (1, 'alpha', 50)",
        &[],
    )
    .await?;

    let query = "SELECT id, name, value FROM rankings ORDER BY value DESC LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("name", "alpha"), ("value", "50")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("name", "beta"), ("value", "40")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;
    assert_proxy_rows_match_origin(&mut ctx, query).await?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    ctx.origin_query("UPDATE rankings SET name = 'AAA' WHERE id = 1", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let res = ctx.simple_query(query).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("name", "AAA"), ("value", "50")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("name", "beta"), ("value", "40")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-336 regression. Two cached `WHERE owner = K ORDER BY score DESC LIMIT`
/// queries share the same table. A sort-key UPDATE on one owner's row must NOT
/// invalidate the *other* owner's query — the changed row fails its predicate,
/// so it can neither be in nor enter that window. Before the predicate-aware
/// gate, the LIMIT-window branch invalidated every `ORDER BY score` query on
/// the table regardless of owner (~500x over-invalidation on the demo).
#[tokio::test]
async fn test_limit_cdc_sort_update_spares_other_predicate() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "CREATE TABLE posts (id INTEGER PRIMARY KEY, owner INTEGER, score INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO posts (id, owner, score) VALUES \
         (3, 10, 30), (2, 10, 40), (1, 10, 50), \
         (6, 20, 30), (5, 20, 40), (4, 20, 50)",
        &[],
    )
    .await?;

    let query_a = "SELECT id, score FROM posts WHERE owner = 10 ORDER BY score DESC LIMIT 2";
    let query_b = "SELECT id, score FROM posts WHERE owner = 20 ORDER BY score DESC LIMIT 2";
    assert_limit_order_decides(&ctx, query_a).await?;
    assert_limit_order_decides(&ctx, query_b).await?;

    // Warm both owner pages into cache.
    let m = ctx.metrics().await?;
    ctx.simple_query(query_a).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.simple_query(query_b).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;
    ctx.simple_query(query_a).await?;
    let m = assert_cache_hit(&mut ctx, m).await?;
    ctx.simple_query(query_b).await?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Bump owner 10's top score. owner 20's page does not contain post 1.
    ctx.origin_query("UPDATE posts SET score = 100 WHERE id = 1", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    // owner 20's query is untouched by an owner-10 row change → stays cached.
    let res = ctx.simple_query(query_b).await?;
    assert_row_at(&res, 1, &[("id", "4"), ("score", "50")])?;
    assert_row_at(&res, 2, &[("id", "5"), ("score", "40")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    // owner 10's own page does match the changed row; the score rise is a
    // promotion, so it is maintained in place (PGC-334) and serves the new
    // top-2 with post 1 (score 100) leading.
    let res = ctx.simple_query(query_a).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("score", "100")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("score", "40")])?;

    Ok(())
}

/// PGC-336 soundness guard. The predicate-aware gate must keep invalidating
/// when the *predicate* column itself changes: a row leaving its owner's window
/// has no cached replacement, so the window query must repopulate (the original
/// PGC-94 hazard). This protects the `predicate_changed` escape hatch.
#[tokio::test]
async fn test_limit_cdc_predicate_column_change_still_invalidates() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "CREATE TABLE posts (id INTEGER PRIMARY KEY, owner INTEGER, score INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO posts (id, owner, score) VALUES \
         (4, 10, 20), (3, 10, 30), (2, 10, 40), (1, 10, 50)",
        &[],
    )
    .await?;

    let query = "SELECT id, score FROM posts WHERE owner = 10 ORDER BY score DESC LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("score", "50")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("score", "40")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;
    ctx.simple_query(query).await?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    // Move post 1 out of owner 10. It leaves the cached window; post 3 (score
    // 30, outside the cached top-2) must take the second slot — and is not in
    // cache, so the query must repopulate from origin to stay correct.
    ctx.origin_query("UPDATE posts SET owner = 20 WHERE id = 1", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "2"), ("score", "40")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("score", "30")])?;

    Ok(())
}

/// Shared setup for the PGC-334 direction tests: three posts for owner 10.
async fn setup_posts_table(ctx: &mut TestContext, rows: &str) -> Result<(), Error> {
    ctx.query(
        "CREATE TABLE posts (id INTEGER PRIMARY KEY, owner INTEGER, score INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        &format!("INSERT INTO posts (id, owner, score) VALUES {rows}"),
        &[],
    )
    .await?;
    Ok(())
}

/// A sort-key rise under DESC is a promotion: the row can only push
/// already-cached rows down, so the window is maintained in place — cache hit,
/// re-sorted result, no invalidation (PGC-334).
#[tokio::test]
async fn test_limit_cdc_promotion_desc_keeps_cache() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_posts_table(&mut ctx, "(3, 10, 30), (2, 10, 40), (1, 10, 50)").await?;

    let query = "SELECT id, score FROM posts WHERE owner = 10 ORDER BY score DESC LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;
    let m = query_warm(&mut ctx, query).await?;

    ctx.origin_query("UPDATE posts SET score = 100 WHERE id = 2", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "2"), ("score", "100")])?;
    assert_row_at(&res, 2, &[("id", "1"), ("score", "50")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// ASC mirror of the direction check: a sort-key *fall* is the promotion
/// (maintained in place), a rise is the demotion (must invalidate — the row
/// that takes the vacated slot may not be cached).
#[tokio::test]
async fn test_limit_cdc_direction_asc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_posts_table(&mut ctx, "(3, 10, 30), (2, 10, 20), (1, 10, 10)").await?;

    let query = "SELECT id, score FROM posts WHERE owner = 10 ORDER BY score ASC LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;
    let m = query_warm(&mut ctx, query).await?;

    // Promotion (ASC: value falls): in place, cache hit, re-sorted.
    ctx.origin_query("UPDATE posts SET score = 5 WHERE id = 2", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "2"), ("score", "5")])?;
    assert_row_at(&res, 2, &[("id", "1"), ("score", "10")])?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Demotion (ASC: value rises past the window): post 3 (score 30) enters
    // the top-2 — it may not be cached, so the query must repopulate.
    ctx.origin_query("UPDATE posts SET score = 35 WHERE id = 2", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("score", "10")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("score", "30")])?;
    let _m = assert_cache_miss(&mut ctx, m).await?;

    Ok(())
}

/// NULL transitions under DESC NULLS LAST: leaving the NULL region is a
/// promotion (in place); entering it is a demotion (invalidate, conservatively
/// even when every row is cached).
#[tokio::test]
async fn test_limit_cdc_null_transitions_nulls_last() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_posts_table(&mut ctx, "(1, 10, 100), (2, 10, 40), (3, 10, NULL)").await?;

    let query =
        "SELECT id, score FROM posts WHERE owner = 10 ORDER BY score DESC NULLS LAST LIMIT 3";
    let m = query_warm(&mut ctx, query).await?;

    // NULL → value with NULLS LAST: the row leaves the trailing NULL region —
    // promotion, maintained in place.
    ctx.origin_query("UPDATE posts SET score = 60 WHERE id = 3", &[])
        .await?;
    ctx.cdc_decode_settle().await?;
    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("score", "100")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("score", "60")])?;
    assert_row_at(&res, 3, &[("id", "2"), ("score", "40")])?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    // value → NULL with NULLS LAST: demotion — invalidates.
    ctx.origin_query("UPDATE posts SET score = NULL WHERE id = 2", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("score", "100")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("score", "60")])?;
    let _m = assert_cache_miss(&mut ctx, m).await?;

    Ok(())
}

/// Multi-key ORDER BY: with the primary key unchanged, the tiebreak key
/// decides direction lexicographically — a fall under ASC tiebreak is a
/// promotion (in place), a rise is a demotion (invalidates).
#[tokio::test]
async fn test_limit_cdc_multi_key_tiebreak_direction() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "CREATE TABLE posts (id INTEGER PRIMARY KEY, owner INTEGER, score INTEGER, \
         tiebreak INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO posts (id, owner, score, tiebreak) VALUES \
         (3, 10, 50, 9), (2, 10, 50, 7), (1, 10, 50, 5)",
        &[],
    )
    .await?;

    let query = "SELECT id, tiebreak FROM posts WHERE owner = 10 \
                 ORDER BY score DESC, tiebreak ASC LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;
    let m = query_warm(&mut ctx, query).await?;

    // Tiebreak falls (ASC key): promotion — post 2 overtakes post 1 in place.
    ctx.origin_query("UPDATE posts SET tiebreak = 4 WHERE id = 2", &[])
        .await?;
    ctx.cdc_decode_settle().await?;
    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "2"), ("tiebreak", "4")])?;
    assert_row_at(&res, 2, &[("id", "1"), ("tiebreak", "5")])?;
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Tiebreak rises: demotion — invalidates.
    ctx.origin_query("UPDATE posts SET tiebreak = 8 WHERE id = 2", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("tiebreak", "5")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("tiebreak", "8")])?;
    let _m = assert_cache_miss(&mut ctx, m).await?;

    Ok(())
}

/// A SELECT-list alias in ORDER BY resolves through the alias chase; a rise
/// under DESC is still recognized as a promotion.
#[tokio::test]
async fn test_limit_cdc_alias_sort_key_promotion() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_posts_table(&mut ctx, "(3, 10, 30), (2, 10, 40), (1, 10, 50)").await?;

    let query = "SELECT id, score AS s FROM posts WHERE owner = 10 ORDER BY s DESC LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;
    let m = query_warm(&mut ctx, query).await?;

    ctx.origin_query("UPDATE posts SET score = 100 WHERE id = 2", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "2"), ("s", "100")])?;
    assert_row_at(&res, 2, &[("id", "1"), ("s", "50")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Soundness guard for the direction gate's punt: an expression sort key has
/// no usable key spec (`order_by_keys == None`), so even a would-be promotion
/// keeps the conservative invalidation.
#[tokio::test]
async fn test_limit_cdc_expression_sort_key_stays_conservative() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_posts_table(&mut ctx, "(3, 10, 30), (2, 10, 40), (1, 10, 50)").await?;

    let query = "SELECT id, score FROM posts WHERE owner = 10 ORDER BY score + 0 DESC LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;
    let m = query_warm(&mut ctx, query).await?;

    ctx.origin_query("UPDATE posts SET score = 100 WHERE id = 2", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    let res = ctx.simple_query(query).await?;
    assert_row_at(&res, 1, &[("id", "2"), ("score", "100")])?;
    assert_row_at(&res, 2, &[("id", "1"), ("score", "50")])?;
    let _m = assert_cache_miss(&mut ctx, m).await?;

    Ok(())
}

// ----- Capped population (PGC-523, PGC-524) -----

/// Tables `pa (id, x)` and `pb (id)`, each holding 1..=200 inserted in
/// ascending order, with `x = id`.
async fn setup_population_cap_tables(ctx: &mut TestContext) -> Result<(), Error> {
    ctx.query("CREATE TABLE pa (id INTEGER PRIMARY KEY, x INTEGER)", &[])
        .await?;
    ctx.query("CREATE TABLE pb (id INTEGER PRIMARY KEY)", &[])
        .await?;
    ctx.query(
        "INSERT INTO pa SELECT g, g FROM generate_series(1, 200) g",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO pb SELECT g FROM generate_series(1, 200) g",
        &[],
    )
    .await?;
    ctx.cdc_decode_settle().await
}

/// Populates `query` from a miss, then asserts a hit serves origin's rows.
async fn cached_rows_match_origin(ctx: &mut TestContext, query: &str) -> Result<(), Error> {
    query_warm(ctx, query).await.map(drop)
}

/// A capped population loads the query's top rows, not the first rows
/// origin returns: `ORDER BY id DESC` over ascending inserts (PGC-523).
#[tokio::test]
async fn test_limit_population_follows_order_by() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_population_cap_tables(&mut ctx).await?;

    let query = "SELECT id FROM pa ORDER BY id DESC LIMIT 3";
    assert_limit_order_decides(&ctx, query).await?;
    cached_rows_match_origin(&mut ctx, query).await
}

/// The outer LIMIT doesn't cap an `IN` subquery's rows: a capped subquery
/// would miss the match of a populated outer row (PGC-524).
#[tokio::test]
async fn test_limit_population_leaves_in_subquery_whole() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_population_cap_tables(&mut ctx).await?;
    ctx.query("DELETE FROM pa WHERE id <= 150 AND id % 2 = 0", &[])
        .await?;
    ctx.cdc_decode_settle().await?;

    cached_rows_match_origin(
        &mut ctx,
        "SELECT id FROM pa WHERE x IN (SELECT id FROM pb WHERE id > 100) ORDER BY id LIMIT 3",
    )
    .await
}

/// The outer LIMIT doesn't cap a `NOT IN` subquery's rows: rows another
/// query cached would pass a capped exclusion list (PGC-524).
#[tokio::test]
async fn test_limit_population_leaves_not_in_subquery_whole() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_population_cap_tables(&mut ctx).await?;

    cached_rows_match_origin(&mut ctx, "SELECT id FROM pa WHERE id <= 5").await?;
    cached_rows_match_origin(
        &mut ctx,
        "SELECT id FROM pa WHERE x NOT IN (SELECT id FROM pb WHERE id <= 100) ORDER BY id LIMIT 3",
    )
    .await
}

/// A shape that computes its result populates whole even when its ORDER BY
/// names no output, which demotes its MV gate: a cap would compute over N
/// source rows (PGC-527).
#[tokio::test]
async fn test_limit_computed_shapes_populate_whole() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_population_cap_tables(&mut ctx).await?;
    ctx.query("CREATE TABLE pg (id INTEGER PRIMARY KEY, status TEXT)", &[])
        .await?;
    ctx.query(
        "INSERT INTO pg SELECT g, CASE WHEN g % 2 = 0 THEN 'a' ELSE 'b' END \
         FROM generate_series(1, 10) g",
        &[],
    )
    .await?;
    ctx.cdc_decode_settle().await?;

    for query in [
        "SELECT count(*) FROM pg GROUP BY status ORDER BY status LIMIT 2",
        "SELECT id, row_number() OVER (ORDER BY x) AS rank FROM pa ORDER BY x DESC LIMIT 3",
        "SELECT pa.id FROM pa JOIN pb ON pb.id = pa.x ORDER BY pb.id DESC LIMIT 3",
    ] {
        cached_rows_match_origin(&mut ctx, query).await?;
    }
    Ok(())
}

/// A subquery change that shrinks a capped query's result invalidates it:
/// the row that takes the vacated place was never loaded. An `IN` set losing
/// a row, and a `NOT IN` set gaining one (PGC-527).
#[tokio::test]
async fn test_limit_subquery_shrink_invalidates() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_population_cap_tables(&mut ctx).await?;
    ctx.query("CREATE TABLE pc (id INTEGER PRIMARY KEY)", &[])
        .await?;
    ctx.query("INSERT INTO pc (id) VALUES (100)", &[]).await?;
    ctx.cdc_decode_settle().await?;

    let query = "SELECT id FROM pa WHERE x IN (SELECT id FROM pb) ORDER BY id LIMIT 2";
    let m = query_warm(&mut ctx, query).await?;
    origin_change_invalidates(&mut ctx, m, "DELETE FROM pb WHERE id = 1", query).await?;

    let query = "SELECT id FROM pa WHERE x NOT IN (SELECT id FROM pc) ORDER BY id LIMIT 2";
    let m = query_warm(&mut ctx, query).await?;
    origin_change_invalidates(&mut ctx, m, "INSERT INTO pc (id) VALUES (1)", query).await
}

/// A positional sort key is a window column: demoting the top row out of an
/// `ORDER BY 1` or star-positional window invalidates (PGC-527).
#[tokio::test]
async fn test_limit_positional_sort_key_demotion_invalidates() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    for table in ["totals", "totals_star"] {
        ctx.query(
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, total INTEGER)"),
            &[],
        )
        .await?;
        ctx.query(
            &format!(
                "INSERT INTO {table} (id, total) VALUES (5, 60), (4, 70), (3, 80), (2, 90), (1, 100)"
            ),
            &[],
        )
        .await?;
    }
    ctx.cdc_decode_settle().await?;

    for (query, demotion) in [
        (
            "SELECT total, id FROM totals ORDER BY 1 DESC LIMIT 4",
            "UPDATE totals SET total = 10 WHERE id = 1",
        ),
        (
            "SELECT * FROM totals_star ORDER BY 2 DESC LIMIT 4",
            "UPDATE totals_star SET total = 10 WHERE id = 1",
        ),
    ] {
        assert_limit_order_decides(&ctx, query).await?;
        let m = query_warm(&mut ctx, query).await?;
        origin_change_invalidates(&mut ctx, m, demotion, query).await?;
    }
    Ok(())
}

/// A capped IN query whose subquery is filtered on a non-key column still
/// sees a DELETE from the subquery's table shrink its window (PGC-528).
#[tokio::test]
async fn test_limit_filtered_subquery_delete_invalidates() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_population_cap_tables(&mut ctx).await?;
    ctx.query(
        "CREATE TABLE pf (id INTEGER PRIMARY KEY, flag INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO pf SELECT g, 1 FROM generate_series(1, 10) g",
        &[],
    )
    .await?;
    ctx.cdc_decode_settle().await?;

    let query = "SELECT id FROM pa WHERE x IN (SELECT id FROM pf WHERE flag = 1) \
                 ORDER BY id LIMIT 2";
    let m = query_warm(&mut ctx, query).await?;
    origin_change_invalidates(&mut ctx, m, "DELETE FROM pf WHERE id = 1", query).await
}

/// Two owners' capped pages share a table. A DELETE of an owner-20 row
/// that owner 20's page holds invalidates that page alone: the recovered
/// image fails owner 10's filter, so the row never sat in owner 10's window.
#[tokio::test]
async fn test_limit_cdc_delete_spares_other_predicate() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "CREATE TABLE posts (id INTEGER PRIMARY KEY, owner INTEGER, score INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO posts (id, owner, score) VALUES \
         (3, 10, 30), (2, 10, 40), (1, 10, 50), \
         (6, 20, 30), (5, 20, 40), (4, 20, 50)",
        &[],
    )
    .await?;

    let query_a = "SELECT id, score FROM posts WHERE owner = 10 ORDER BY score DESC LIMIT 2";
    let query_b = "SELECT id, score FROM posts WHERE owner = 20 ORDER BY score DESC LIMIT 2";
    assert_limit_order_decides(&ctx, query_a).await?;
    assert_limit_order_decides(&ctx, query_b).await?;

    query_warm(&mut ctx, query_a).await?;
    let m = query_warm(&mut ctx, query_b).await?;

    origin_change_invalidates(&mut ctx, m, "DELETE FROM posts WHERE id = 4", query_b).await?;

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(query_a).await?;
    assert_row_at(&res, 1, &[("id", "1"), ("score", "50")])?;
    assert_row_at(&res, 2, &[("id", "2"), ("score", "40")])?;
    assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// A DELETE of a row no cache table holds can't have taken a row out of any
/// window: the capped population loaded the top two only, so the third row
/// of the owner leaves without a repopulation.
#[tokio::test]
async fn test_limit_cdc_delete_of_uncached_row_keeps_cache() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "CREATE TABLE posts (id INTEGER PRIMARY KEY, owner INTEGER, score INTEGER)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO posts (id, owner, score) VALUES \
         (3, 10, 30), (2, 10, 40), (1, 10, 50), (4, 20, 50)",
        &[],
    )
    .await?;

    let query = "SELECT id, score FROM posts WHERE owner = 10 ORDER BY score DESC LIMIT 2";
    assert_limit_order_decides(&ctx, query).await?;

    let m = query_warm(&mut ctx, query).await?;
    let m = origin_change_applied_in_place(&mut ctx, m, "DELETE FROM posts WHERE id = 3", query)
        .await?;
    origin_change_applied_in_place(&mut ctx, m, "DELETE FROM posts WHERE id = 4", query).await?;
    Ok(())
}

/// A NULL bound to LIMIT is no limit on origin (PGC-630): the read is
/// registered and served as the unlimited query it is.
#[tokio::test]
async fn test_limit_bound_null_reads_every_row() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let stmt = ctx
        .prepare("SELECT id, name FROM items WHERE category = $1 ORDER BY id LIMIT $2")
        .await?;
    let no_limit: Option<i64> = None;
    let start = ctx.metrics().await?;

    let rows = ctx.query(&stmt, &[&"z", &no_limit]).await?;
    assert_eq!(rows.len(), 4);
    let m = assert_cache_miss(&mut ctx, start.clone()).await?;
    ctx.cache_settle().await?;

    let rows = ctx.query(&stmt, &[&"z", &no_limit]).await?;
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0].get::<_, i32>("id"), 7);
    assert_eq!(rows[3].get::<_, i32>("id"), 10);
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Every row is cached, so any window of it is too.
    let rows = ctx.query(&stmt, &[&"z", &2i64]).await?;
    assert_eq!(rows.len(), 2);
    let m = assert_cache_hit(&mut ctx, m).await?;

    let delta = metrics_delta(&start, &m);
    assert_eq!(delta.queries_cache_error, 0, "no serve may fail");
    Ok(())
}

/// Origin rejects a negative LIMIT (PGC-630). The read forwards before the
/// cache is involved, so the client gets origin's error and no serve
/// connection is spent on a statement that cannot run.
#[tokio::test]
async fn test_limit_negative_bound_value_forwards() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let stmt = ctx
        .prepare("SELECT id, name FROM items WHERE category = $1 ORDER BY id LIMIT $2")
        .await?;
    let start = ctx.metrics().await?;

    for _ in 0..2 {
        let error = ctx
            .cache
            .query(&stmt, &[&"z", &-1i64])
            .await
            .expect_err("origin rejects a negative LIMIT");
        assert_eq!(
            error.code(),
            Some(&SqlState::INVALID_ROW_COUNT_IN_LIMIT_CLAUSE),
            "{error}"
        );
        ctx.cache_settle().await?;
    }

    let delta = metrics_delta(&start, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_error, 0, "the cache is not asked");
    assert_eq!(delta.cache_pool_replenished, 0, "no serve connection lost");
    Ok(())
}

/// A LIMIT that limits nothing, and one spelled as an untyped string, are
/// cached as the forms PostgreSQL reads them as (PGC-640).
#[tokio::test]
async fn test_limit_all_and_string_forms_are_cached() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let unlimited =
        "SELECT id, name FROM items WHERE category = 'z' ORDER BY id LIMIT ALL OFFSET NULL";
    let start = ctx.metrics().await?;

    let rows = ctx.query(unlimited, &[]).await?;
    assert_eq!(rows.len(), 4);
    let m = assert_cache_miss(&mut ctx, start.clone()).await?;
    ctx.cache_settle().await?;

    let rows = ctx.query(unlimited, &[]).await?;
    assert_eq!(rows.len(), 4);
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Every row is cached, so a window of it written as a string is too.
    let rows = ctx
        .query(
            "SELECT id, name FROM items WHERE category = 'z' ORDER BY id LIMIT '2' OFFSET '1'",
            &[],
        )
        .await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, i32>("id"), 8);
    let m = assert_cache_hit(&mut ctx, m).await?;

    let delta = metrics_delta(&start, &m);
    assert_eq!(delta.queries_cache_error, 0, "no serve may fail");
    Ok(())
}

/// A LIMIT above the row count loads every row of the result, so the entry
/// is kept as a query with no LIMIT is: a DELETE is applied in place, and a
/// larger LIMIT of the same query is served without loading again.
#[tokio::test]
async fn test_limit_above_the_row_count_is_kept_as_no_limit() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let query = "SELECT id, name FROM items WHERE category = 'z' ORDER BY id LIMIT 10";
    let m = query_warm(&mut ctx, query).await?;
    let m = origin_change_applied_in_place(&mut ctx, m, "DELETE FROM items WHERE id = 7", query)
        .await?;

    let larger = "SELECT id, name FROM items WHERE category = 'z' ORDER BY id LIMIT 20";
    assert_proxy_rows_match_origin(&mut ctx, larger).await?;
    assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// A reload reads under the LIMIT again. Once the result has grown past it
/// the entry is a limited one: a subquery change that shrinks the result
/// invalidates it, since the row that takes the vacated place was not loaded.
/// Under the CLOCK policy, which reloads an invalidated entry as registered.
#[tokio::test]
async fn test_limit_reached_by_a_reload_is_a_limit_again() -> Result<(), Error> {
    let mut ctx = TestContext::setup_clock(1).await?;
    setup_population_cap_tables(&mut ctx).await?;
    ctx.query("CREATE TABLE pg (id INTEGER PRIMARY KEY)", &[])
        .await?;
    ctx.query("INSERT INTO pg (id) VALUES (1), (2)", &[])
        .await?;
    ctx.cdc_decode_settle().await?;

    let query = "SELECT id FROM pa WHERE x IN (SELECT id FROM pg) ORDER BY id LIMIT 3";
    let m = query_warm(&mut ctx, query).await?;
    origin_change_invalidates(&mut ctx, m, "INSERT INTO pg (id) VALUES (3), (4)", query).await?;

    let m = ctx.metrics().await?;
    origin_change_invalidates(&mut ctx, m, "DELETE FROM pg WHERE id = 1", query).await
}

/// `FETCH FIRST n ROWS WITH TIES` returns every row tied with the last one
/// (PGC-643). The count alone does not say how many rows that is, so the
/// read goes to origin every time.
#[tokio::test]
async fn test_limit_with_ties_returns_the_tied_rows() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let ties = "SELECT id, category FROM items ORDER BY category FETCH FIRST 1 ROW WITH TIES";
    let start = ctx.metrics().await?;

    for _ in 0..3 {
        let rows = ctx.query(ties, &[]).await?;
        assert_eq!(rows.len(), 3, "the three rows of category x");
        assert_proxy_rows_match_origin(&mut ctx, ties).await?;
        ctx.cache_settle().await?;
    }

    let delta = metrics_delta(&start, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_hit, 0, "never served from cache");
    Ok(())
}
