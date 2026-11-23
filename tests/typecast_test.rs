//! Integration tests for `TypeCast` nodes in WHERE clauses.

use std::io::Error;

use crate::util::{
    TestContext, assert_cache_hit, assert_cache_miss, assert_proxy_rows_match_origin,
    assert_row_at, metrics_delta,
};

mod util;

/// `WHERE col::text = 'literal'` — column cast against a text literal.
/// The canonical ORM pattern (PGC-120 cites `WHERE col::text = 'foo'`).
#[tokio::test]
async fn test_typecast_column_to_text_cacheable() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text (id integer primary key, val integer)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text (id, val) values (1, 5), (2, 42), (3, 99)",
        &[],
    )
    .await?;

    let sql = "select id, val from tc_text where val::text = '42' order by id";

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    assert_row_at(&res, 1, &[("id", "2"), ("val", "42")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    assert_row_at(&res, 1, &[("id", "2"), ("val", "42")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// `WHERE (a + b)::int > 10` — arithmetic-result cast.
#[tokio::test]
async fn test_typecast_arithmetic_result_cacheable() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_arith (id integer primary key, a integer, b integer)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_arith (id, a, b) values (1, 1, 2), (2, 5, 7), (3, 100, 200)",
        &[],
    )
    .await?;

    let sql = "select id from tc_arith where (a + b)::int > 10 order by id";

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "2")])?;
    assert_row_at(&res, 2, &[("id", "3")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-149: `WHERE col::text = 'literal'` on a text column must take the
/// **CDC LocalEval** fast path on subsequent writes — the identity cast is
/// stripped, so per-row predicate evaluation runs in Rust rather than
/// round-tripping to origin via PgEval.
#[tokio::test]
async fn test_typecast_text_column_uses_local_eval_on_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text_col (id integer primary key, name text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text_col (id, name) values (1, 'alice'), (2, 'bob')",
        &[],
    )
    .await?;

    let sql = "select id, name from tc_text_col where name::text = 'alice' order by id";

    // Populate the cache.
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    assert_row_at(&res, 1, &[("id", "1"), ("name", "alice")])?;
    ctx.cache_settle().await?;

    // Issue a CDC-triggering write. The new row matches the predicate
    // (`name = 'alice'`) so the CDC handler must decide whether to insert
    // it into the cache. With identity-cast strip, that decision happens
    // locally (LocalEval); without it, the writer would punt to PgEval.
    let m_before = ctx.metrics().await?;
    ctx.query(
        "insert into tc_text_col (id, name) values (3, 'alice')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    let m_after = ctx.metrics().await?;

    let delta = metrics_delta(&m_before, &m_after);
    assert!(
        delta.cache_cdc_local_eval_hits >= 1,
        "expected LocalEval CDC hit, got delta {delta:?}"
    );
    assert_eq!(
        delta.cache_cdc_pg_eval_hits, 0,
        "no PgEval round-trip should be needed for an identity ::text cast"
    );

    // And the result reflects the new row from cache.
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("name", "alice")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("name", "alice")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-177: `WHERE col::text = '42'` on an **int** column must also take
/// the CDC LocalEval fast path — int wire-text matches canonical int→text
/// byte-for-byte, so the cast is identity even though the column isn't text.
#[tokio::test]
async fn test_typecast_int_column_uses_local_eval_on_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_int_col (id integer primary key, val integer)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_int_col (id, val) values (1, 42), (2, 7)",
        &[],
    )
    .await?;

    let sql = "select id, val from tc_int_col where val::text = '42' order by id";

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    assert_row_at(&res, 1, &[("id", "1"), ("val", "42")])?;
    ctx.cache_settle().await?;

    let m_before = ctx.metrics().await?;
    ctx.query("insert into tc_int_col (id, val) values (3, 42)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let m_after = ctx.metrics().await?;

    let delta = metrics_delta(&m_before, &m_after);
    assert!(
        delta.cache_cdc_local_eval_hits >= 1,
        "expected LocalEval CDC hit for int::text identity cast, got delta {delta:?}"
    );
    assert_eq!(
        delta.cache_cdc_pg_eval_hits, 0,
        "no PgEval round-trip should be needed for an identity ::text cast on an int column"
    );

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("val", "42")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("val", "42")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-178: `WHERE text_col::int = N` must take CDC LocalEval — the row's
/// stored text is coerced to int locally and compared against the literal
/// without round-tripping to origin.
#[tokio::test]
async fn test_typecast_text_to_int4_uses_local_eval_on_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text_int (id integer primary key, code text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text_int (id, code) values (1, '42'), (2, '7')",
        &[],
    )
    .await?;

    let sql = "select id, code from tc_text_int where code::int = 42 order by id";

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    assert_row_at(&res, 1, &[("id", "1"), ("code", "42")])?;
    ctx.cache_settle().await?;

    let m_before = ctx.metrics().await?;
    ctx.query("insert into tc_text_int (id, code) values (3, '42')", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let m_after = ctx.metrics().await?;

    let delta = metrics_delta(&m_before, &m_after);
    assert!(
        delta.cache_cdc_local_eval_hits >= 1,
        "expected LocalEval CDC hit for text::int coercion, got delta {delta:?}"
    );
    assert_eq!(
        delta.cache_cdc_pg_eval_hits, 0,
        "no PgEval round-trip should be needed for a whitelisted text::int coercion"
    );

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("code", "42")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("code", "42")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-653: a row whose text the integer input accepts in a form other than
/// plain digits (whitespace around, the `0x` and underscore forms of
/// PostgreSQL 16) matches `text_col::int = N` locally, as it does at origin.
/// One underscore may follow a radix prefix (PGC-666).
#[tokio::test]
async fn test_typecast_text_to_int4_accepts_integer_input_forms_on_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text_int_forms (id integer primary key, code text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text_int_forms (id, code) values (1, '42'), (2, '7')",
        &[],
    )
    .await?;

    let sql = "select id, code from tc_text_int_forms where code::int = 42 order by id";

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    ctx.cache_settle().await?;

    let m_before = ctx.metrics().await?;
    ctx.query(
        "insert into tc_text_int_forms (id, code) values \
         (3, ' 42 '), (4, '0x2A'), (5, '4_2'), (6, '43'), \
         (7, '0x_2A'), (8, '0b_101010'), (9, '-0o_52')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    let m_after = ctx.metrics().await?;

    let delta = metrics_delta(&m_before, &m_after);
    assert!(
        delta.cache_cdc_local_eval_hits >= 1,
        "expected LocalEval CDC hit for text::int coercion, got delta {delta:?}"
    );
    assert_eq!(
        delta.cache_cdc_pg_eval_hits, 0,
        "no PgEval round-trip should be needed for a text::int coercion"
    );

    let m = ctx.metrics().await?;
    assert_proxy_rows_match_origin(&mut ctx, sql).await?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 8, "ids 1, 3, 4, 5, 7 and 8 are 42");
    Ok(())
}

/// PGC-653: the literal a `text_col::int` is compared with is read as origin
/// reads it too: a padded string is the integer it spells, and a typed
/// integer literal is its value.
#[tokio::test]
async fn test_typecast_text_to_int4_reads_literal_forms_on_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text_int_literals (id integer primary key, code text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text_int_literals (id, code) values (1, '42'), (2, '7')",
        &[],
    )
    .await?;

    let queries = [
        "select id from tc_text_int_literals where code::int = ' 42' order by id",
        "select id from tc_text_int_literals where code::int = '42'::int8 order by id",
    ];
    for sql in queries {
        let m = ctx.metrics().await?;
        ctx.simple_query(sql).await?;
        let _m = assert_cache_miss(&mut ctx, m).await?;
        ctx.cache_settle().await?;
    }

    ctx.query(
        "insert into tc_text_int_literals (id, code) values (3, '42'), (4, '43')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;

    for sql in queries {
        let m = ctx.metrics().await?;
        assert_proxy_rows_match_origin(&mut ctx, sql).await?;
        let _m = assert_cache_hit(&mut ctx, m).await?;
    }
    Ok(())
}

/// PGC-179: `WHERE text_col::numeric = N` takes CDC LocalEval, comparing the
/// row's text as an exact decimal (`'10.00'` equals `10`).
#[tokio::test]
async fn test_typecast_text_to_numeric_integer_literal_uses_local_eval_on_cdc() -> Result<(), Error>
{
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text_numeric_int (id integer primary key, amount text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text_numeric_int (id, amount) values (1, '10'), (2, '7.5')",
        &[],
    )
    .await?;

    let sql = "select id, amount from tc_text_numeric_int where amount::numeric = 10 order by id";

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    assert_row_at(&res, 1, &[("id", "1"), ("amount", "10")])?;
    ctx.cache_settle().await?;

    let m_before = ctx.metrics().await?;
    ctx.query(
        "insert into tc_text_numeric_int (id, amount) values (3, '10.00')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    let m_after = ctx.metrics().await?;

    let delta = metrics_delta(&m_before, &m_after);
    assert!(
        delta.cache_cdc_local_eval_hits >= 1,
        "expected LocalEval CDC hit for text::numeric against an integer, got delta {delta:?}"
    );
    assert_eq!(
        delta.cache_cdc_pg_eval_hits, 0,
        "no PgEval round-trip should be needed for text::numeric against an integer"
    );

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("amount", "10")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("amount", "10.00")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-179: `WHERE text_col::numeric = '10.5'` takes CDC LocalEval with the
/// string literal read as an exact decimal (`'10.50'` equals `'10.5'`).
#[tokio::test]
async fn test_typecast_text_to_numeric_string_literal_uses_local_eval_on_cdc() -> Result<(), Error>
{
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text_numeric_str (id integer primary key, amount text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text_numeric_str (id, amount) values (1, '10.50'), (2, '7')",
        &[],
    )
    .await?;

    let sql =
        "select id, amount from tc_text_numeric_str where amount::numeric = '10.5' order by id";

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    assert_row_at(&res, 1, &[("id", "1"), ("amount", "10.50")])?;
    ctx.cache_settle().await?;

    let m_before = ctx.metrics().await?;
    ctx.query(
        "insert into tc_text_numeric_str (id, amount) values (3, '10.5')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    let m_after = ctx.metrics().await?;

    let delta = metrics_delta(&m_before, &m_after);
    assert!(
        delta.cache_cdc_local_eval_hits >= 1,
        "expected LocalEval CDC hit for text::numeric against a string, got delta {delta:?}"
    );
    assert_eq!(
        delta.cache_cdc_pg_eval_hits, 0,
        "no PgEval round-trip should be needed for text::numeric against a string"
    );

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("amount", "10.50")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("amount", "10.5")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// PGC-179: a decimal literal against `text_col::numeric` is exact and
/// local, whatever numeric spelling the row's text uses.
#[tokio::test]
async fn test_typecast_text_to_numeric_decimal_literal_uses_local_eval_on_cdc() -> Result<(), Error>
{
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text_numeric_dec (id integer primary key, amount text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text_numeric_dec (id, amount) values (1, '10.5'), (2, '10.50000000000000000001')",
        &[],
    )
    .await?;

    let sql = "select id, amount from tc_text_numeric_dec where amount::numeric = 10.5 order by id";

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    assert_row_at(&res, 1, &[("id", "1"), ("amount", "10.5")])?;
    ctx.cache_settle().await?;

    let m_before = ctx.metrics().await?;
    ctx.query(
        "insert into tc_text_numeric_dec (id, amount) values \
         (3, ' 1.05e1 '), (4, '10.50'), (5, '10.6')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    let m_after = ctx.metrics().await?;

    let delta = metrics_delta(&m_before, &m_after);
    assert!(
        delta.cache_cdc_local_eval_hits >= 1,
        "expected LocalEval CDC hit for text::numeric against a decimal, got delta {delta:?}"
    );
    assert_eq!(
        delta.cache_cdc_pg_eval_hits, 0,
        "no PgEval round-trip should be needed for text::numeric against a decimal"
    );

    let m = ctx.metrics().await?;
    assert_proxy_rows_match_origin(&mut ctx, sql).await?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 5, "ids 1, 3 and 4 equal 10.5");
    Ok(())
}

/// PGC-181: `WHERE text_col::bool = true` must take CDC LocalEval — the
/// stored text is parsed locally per postgres bool rules and compared
/// against the literal without round-tripping to origin.
#[tokio::test]
async fn test_typecast_text_to_bool_uses_local_eval_on_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text_bool (id integer primary key, flag text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text_bool (id, flag) values (1, 'true'), (2, 'false')",
        &[],
    )
    .await?;

    let sql = "select id, flag from tc_text_bool where flag::bool = true order by id";

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    assert_row_at(&res, 1, &[("id", "1"), ("flag", "true")])?;
    ctx.cache_settle().await?;

    let m_before = ctx.metrics().await?;
    ctx.query("insert into tc_text_bool (id, flag) values (3, 't')", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let m_after = ctx.metrics().await?;

    let delta = metrics_delta(&m_before, &m_after);
    assert!(
        delta.cache_cdc_local_eval_hits >= 1,
        "expected LocalEval CDC hit for text::bool coercion, got delta {delta:?}"
    );
    assert_eq!(
        delta.cache_cdc_pg_eval_hits, 0,
        "no PgEval round-trip should be needed for text::bool"
    );

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1"), ("flag", "true")])?;
    assert_row_at(&res, 2, &[("id", "3"), ("flag", "t")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// A row whose text the boolean input accepts as a prefix (`tru`, `ye`,
/// `of`) or with whitespace and capitals matches `text_col::bool` locally,
/// as it does at origin.
#[tokio::test]
async fn test_typecast_text_to_bool_accepts_boolean_input_forms_on_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text_bool_forms (id integer primary key, flag text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text_bool_forms (id, flag) values (1, 'true'), (2, 'false')",
        &[],
    )
    .await?;

    let sql = "select id from tc_text_bool_forms where flag::bool = true order by id";
    let m = ctx.metrics().await?;
    ctx.simple_query(sql).await?;
    let _m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;

    ctx.query(
        "insert into tc_text_bool_forms (id, flag) values \
         (3, 'tru'), (4, 'ye'), (5, ' TRUE '), (6, 'of'), (7, 'fal'), (8, 'on')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;

    let m = ctx.metrics().await?;
    assert_proxy_rows_match_origin(&mut ctx, sql).await?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 7, "ids 1, 3, 4, 5 and 8 are true");
    Ok(())
}

/// `text_col::bool` under an ordering operator compares as booleans
/// (`false < true`), as at origin.
#[tokio::test]
async fn test_typecast_text_to_bool_orders_as_boolean_on_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_text_bool_order (id integer primary key, flag text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_text_bool_order (id, flag) values (1, 'true'), (2, 'false')",
        &[],
    )
    .await?;

    let sql = "select id from tc_text_bool_order where flag::bool > false order by id";
    let m = ctx.metrics().await?;
    ctx.simple_query(sql).await?;
    let _m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;

    ctx.query(
        "insert into tc_text_bool_order (id, flag) values (3, 'yes'), (4, 'no')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;

    let m = ctx.metrics().await?;
    assert_proxy_rows_match_origin(&mut ctx, sql).await?;
    let _m = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// PGC-180: `WHERE timestamp_col::date = '2024-01-15'` on a plain
/// `timestamp` column must take CDC LocalEval — the date prefix of the
/// timestamp wire-text is extracted locally and compared lexicographically.
#[tokio::test]
async fn test_typecast_timestamp_to_date_uses_local_eval_on_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_ts_date (id integer primary key, created_at timestamp)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_ts_date (id, created_at) values \
         (1, '2024-01-15 09:00:00'), \
         (2, '2024-01-16 23:59:59')",
        &[],
    )
    .await?;

    let sql = "select id from tc_ts_date where created_at::date = '2024-01-15' order by id";

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 3);
    assert_row_at(&res, 1, &[("id", "1")])?;
    ctx.cache_settle().await?;

    let m_before = ctx.metrics().await?;
    ctx.query(
        "insert into tc_ts_date (id, created_at) values (3, '2024-01-15 23:45:00')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    let m_after = ctx.metrics().await?;

    let delta = metrics_delta(&m_before, &m_after);
    assert!(
        delta.cache_cdc_local_eval_hits >= 1,
        "expected LocalEval CDC hit for timestamp::date coercion, got delta {delta:?}"
    );
    assert_eq!(
        delta.cache_cdc_pg_eval_hits, 0,
        "no PgEval round-trip should be needed for timestamp::date"
    );

    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1")])?;
    assert_row_at(&res, 2, &[("id", "3")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// `WHERE col::date = 'YYYY-MM-DD'` — date cast against a date literal.
#[tokio::test]
async fn test_typecast_timestamp_to_date_cacheable() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table tc_date (id integer primary key, created_at timestamp)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tc_date (id, created_at) values \
         (1, '2024-01-01 09:00:00'), \
         (2, '2024-01-01 23:59:59'), \
         (3, '2024-01-02 00:00:00')",
        &[],
    )
    .await?;

    let sql = "select id from tc_date where created_at::date = '2024-01-01' order by id";

    // ids 1 and 2 fall on 2024-01-01; id 3 rolls into 2024-01-02.
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1")])?;
    assert_row_at(&res, 2, &[("id", "2")])?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// A table with an origin-only column type (domain) under a
/// change-dependent (LIMIT) query must survive origin updates without a
/// writer reset — and, with the Relation re-resolve fix (PGC-266), stay
/// cached through them.
///
/// The row-change batch runs against the domain column, so this guards the
/// `cache_type_name` casts in `row_change_chunk_prepared`/`_inline` (review
/// finding B3): an origin-type cast would fail in the cache db and reset the
/// writer, failing the settle below with a 503. The final hit assertion
/// guards the re-resolve fix itself: pre-fix, the update's Relation message
/// recreated the cache table and evicted the query, so the post-update read
/// missed.
#[tokio::test]
async fn test_domain_column_update_with_change_dependent_query() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.origin_query("create domain pgc_year as int check (value >= 1900)", &[])
        .await?;
    ctx.simple_query(
        "create table domain_rc (id int primary key, yr pgc_year not null, v int not null)",
    )
    .await?;
    ctx.simple_query(
        "insert into domain_rc (id, yr, v) values (1, 1999, 10), (2, 2005, 20), (3, 2020, 30)",
    )
    .await?;
    ctx.cdc_decode_settle().await?;

    // LIMIT makes the query change-dependent (limit-window invalidation needs
    // row_changes), forcing updates through the batched row-change eval.
    let q = "select id, v from domain_rc where v > 0 order by id limit 5";
    ctx.simple_query(q).await?;
    ctx.cache_settle().await?;

    // The update's row-change batch casts the yr array to the cache type
    // (int4) — a ::pgc_year cast would fail in the cache db (no domain
    // there) → writer reset loop and the settle below fails on /status 503.
    ctx.origin_query("update domain_rc set v = 11 where id = 1", &[])
        .await?;
    ctx.cdc_apply_settle().await?;

    // The update legitimately invalidates the LIMIT query (predicate column
    // changed → conservative window invalidation), so this read forwards
    // and triggers repopulation.
    let served = ctx.simple_query(q).await?;
    assert_row_at(&served, 1, &[("id", "1"), ("v", "11")])?;

    // The query must still be registered and repopulate to a hit — pre-fix,
    // the Relation-message recreate loop kept evicting it (PGC-266).
    ctx.cache_settle().await?;
    let m = ctx.metrics().await?;
    let served = ctx.simple_query(q).await?;
    assert_row_at(&served, 1, &[("id", "1"), ("v", "11")])?;
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// An integer column cast to text compares as text at origin (`'9' > '10'`,
/// `'42' <> '042'`), so only an equality against the integer's own spelling
/// may be decided as an integer comparison. Rows that enter each query's
/// result only under text comparison are served after their insert.
#[tokio::test]
async fn test_typecast_int_to_text_compares_as_text() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table tc_int_text (id integer primary key, val integer)",
        &[],
    )
    .await?;
    ctx.query("insert into tc_int_text values (1, 20)", &[])
        .await?;

    let queries = [
        "select id from tc_int_text where val::text > '10' order by id",
        "select id from tc_int_text where val::text < '5' order by id",
        "select id from tc_int_text where val::text <> '042' order by id",
        "select id from tc_int_text where val::text = '42' order by id",
    ];
    for query in queries {
        ctx.simple_query(query).await?;
        ctx.cache_settle().await?;
        assert_proxy_rows_match_origin(&mut ctx, query).await?;
    }

    // 9 sorts above '10' as text, 100 below '5', and 42 is not '042'.
    ctx.origin_query(
        "insert into tc_int_text values (2, 9), (3, 42), (4, 100)",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    for query in queries {
        let m = ctx.metrics().await?;
        assert_proxy_rows_match_origin(&mut ctx, query).await?;
        let _ = assert_cache_hit(&mut ctx, m).await?;
    }
    Ok(())
}
