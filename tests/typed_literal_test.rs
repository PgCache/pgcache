//! CDC membership for predicates whose literal is spelled differently from
//! the row's wire text (PGC-478): the local evaluator and the eval index
//! compare by column type, so an inserted or updated row that belongs to the
//! cached result is applied in place whatever the spelling.

use std::io::Error;

use crate::util::{
    TestContext, assert_cache_hit, assert_cache_miss, assert_proxy_rows_match_origin, assert_row_at,
};

mod util;

async fn warm(ctx: &mut TestContext, sql: &str) -> Result<(), Error> {
    let m = ctx.metrics().await?;
    ctx.simple_query(sql).await?;
    let m = assert_cache_miss(ctx, m).await?;
    ctx.cache_settle().await?;
    ctx.simple_query(sql).await?;
    let _ = assert_cache_hit(ctx, m).await?;
    Ok(())
}

/// A `timestamp` equality written without seconds matches the wire spelling
/// `… 10:00:00` once the row arrives over CDC.
#[tokio::test]
async fn test_timestamp_literal_without_seconds_matches_inserted_row() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table ts_items (id integer primary key, at timestamp)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into ts_items values (1, '2024-01-15 10:00:00')",
        &[],
    )
    .await?;
    let sql = "select id from ts_items where at = '2024-01-15 10:00' order by id";
    warm(&mut ctx, sql).await?;

    ctx.origin_query(
        "insert into ts_items values (2, '2024-01-15 10:00:00')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(
        res.len(),
        4,
        "two rows plus RowDescription and CommandComplete"
    );
    assert_row_at(&res, 1, &[("id", "1")])?;
    assert_row_at(&res, 2, &[("id", "2")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// A `timestamptz` range bound with an explicit offset admits a row whose
/// wire text carries a different offset for the same instant.
#[tokio::test]
async fn test_timestamptz_literal_with_offset_matches_inserted_row() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table tstz_items (id integer primary key, at timestamptz)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into tstz_items values (1, '2024-01-15 12:00:00+00')",
        &[],
    )
    .await?;
    let sql = "select id from tstz_items where at >= '2024-01-15T10:00:00+05:00' order by id";
    warm(&mut ctx, sql).await?;

    // 05:30 UTC: after the bound (05:00 UTC). Written with its own offset.
    ctx.origin_query(
        "insert into tstz_items values (2, '2024-01-15 11:00:00+05:30')",
        &[],
    )
    .await?;
    // 04:00 UTC: before the bound; must not appear.
    ctx.origin_query(
        "insert into tstz_items values (3, '2024-01-15 04:00:00+00')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1")])?;
    assert_row_at(&res, 2, &[("id", "2")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// A `numeric` literal with trailing zeros matches the wire `10.5`.
#[tokio::test]
async fn test_numeric_literal_spelling_matches_inserted_row() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table price_items (id integer primary key, price numeric(10,2))",
        &[],
    )
    .await?;
    ctx.query("insert into price_items values (1, 10.50)", &[])
        .await?;
    let sql = "select id from price_items where price = '10.500' order by id";
    warm(&mut ctx, sql).await?;

    ctx.origin_query("insert into price_items values (2, 10.5), (3, 9.99)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1")])?;
    assert_row_at(&res, 2, &[("id", "2")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// A decimal literal past f64 precision is populated and served at its exact
/// value, not the f64 it rounds to (PGC-185).
#[tokio::test]
async fn test_numeric_literal_beyond_f64_precision_serves_origin_rows() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table exact_amounts (id integer primary key, amount numeric)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into exact_amounts values (1, 0.1), (2, 0.10000000000000000001)",
        &[],
    )
    .await?;
    let sql = "select id from exact_amounts where amount = 0.10000000000000000001 order by id";
    let m = ctx.metrics().await?;
    ctx.simple_query(sql).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;
    ctx.cache_settle().await?;

    assert_proxy_rows_match_origin(&mut ctx, sql).await?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// Two decimal literals that round to the same f64 are different queries:
/// the second is not answered from the first's cached result (PGC-185).
#[tokio::test]
async fn test_numeric_literals_equal_as_f64_do_not_share_a_result() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table shared_amounts (id integer primary key, amount numeric)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into shared_amounts values (1, 0.1), (2, 0.10000000000000000001)",
        &[],
    )
    .await?;
    warm(
        &mut ctx,
        "select id from shared_amounts where amount = 0.1 order by id",
    )
    .await?;

    assert_proxy_rows_match_origin(
        &mut ctx,
        "select id from shared_amounts where amount = 0.10000000000000000001 order by id",
    )
    .await?;
    Ok(())
}

/// A decimal literal in an expression keeps its type and scale: `id / 2.0`
/// is a numeric division and `price * 1.50` carries three decimals (PGC-185).
#[tokio::test]
async fn test_decimal_literal_in_expression_keeps_type_and_scale() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table scaled_items (id integer primary key, price numeric(10,2))",
        &[],
    )
    .await?;
    ctx.query("insert into scaled_items values (1, 10.00), (3, 2.50)", &[])
        .await?;
    for sql in [
        "select id, id / 2.0 as half, price * 1.50 as scaled from scaled_items \
         where id > 0 order by id",
        "select id from scaled_items where id / 2.0 > 0.4 order by id",
    ] {
        let m = ctx.metrics().await?;
        ctx.simple_query(sql).await?;
        let m = assert_cache_miss(&mut ctx, m).await?;
        ctx.cache_settle().await?;

        assert_proxy_rows_match_origin(&mut ctx, sql).await?;
        let _ = assert_cache_hit(&mut ctx, m).await?;
    }
    Ok(())
}

/// An integer literal past a double's precision matches exactly, whether it
/// fits `bigint` or needs `numeric` (PGC-185).
#[tokio::test]
async fn test_wide_integer_literal_matches_exactly() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table wide_ids (id integer primary key, big bigint, huge numeric(20,0))",
        &[],
    )
    .await?;
    ctx.query(
        "insert into wide_ids values \
         (1, 9007199254740993, 12345678901234567890), \
         (2, 9007199254740992, 12345678901234567000)",
        &[],
    )
    .await?;
    for sql in [
        "select id from wide_ids where big = 9007199254740993 order by id",
        "select id from wide_ids where huge = 12345678901234567890 order by id",
    ] {
        let m = ctx.metrics().await?;
        ctx.simple_query(sql).await?;
        let m = assert_cache_miss(&mut ctx, m).await?;
        ctx.cache_settle().await?;

        assert_proxy_rows_match_origin(&mut ctx, sql).await?;
        let _ = assert_cache_hit(&mut ctx, m).await?;
    }
    Ok(())
}

/// A `float8` column compares against the double a decimal literal converts
/// to, so a row equal to that double joins the result over CDC.
#[tokio::test]
async fn test_decimal_literal_rounds_to_double_in_float_column() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table ratios (id integer primary key, ratio float8)",
        &[],
    )
    .await?;
    ctx.query("insert into ratios values (1, 0.1), (2, 0.2)", &[])
        .await?;
    let sql = "select id from ratios where ratio = 0.10000000000000000001 order by id";
    warm(&mut ctx, sql).await?;

    ctx.origin_query("insert into ratios values (3, 0.1)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4, "both rows equal to the double 0.1");
    assert_row_at(&res, 1, &[("id", "1")])?;
    assert_row_at(&res, 2, &[("id", "3")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// A `float4` column compares widened to a double against a numeric literal,
/// as at origin: a stored `0.1` is above the literal `0.1` and equal to its
/// own widened value, so the row joins both results over CDC. A string
/// literal is read as `float4` and equals it (PGC-652). One table per
/// predicate, so a row one predicate admits is not there for another's.
#[tokio::test]
async fn test_float4_column_compares_widened_to_double() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    let cases = [
        ("single_above", "ratio > 0.1"),
        ("single_widened", "ratio = 0.10000000149011612"),
        ("single_text", "ratio = '0.1'"),
    ];
    for (table, predicate) in cases {
        ctx.query(
            &format!("create table {table} (id integer primary key, ratio float4)"),
            &[],
        )
        .await?;
        ctx.query(&format!("insert into {table} values (1, 0.5)"), &[])
            .await?;
        let sql = format!("select id from {table} where {predicate} order by id");
        warm(&mut ctx, &sql).await?;

        ctx.origin_query(
            &format!("insert into {table} values (2, 0.1), (3, 0.05)"),
            &[],
        )
        .await?;
        ctx.cdc_apply_settle().await?;
        let m = ctx.metrics().await?;
        assert_proxy_rows_match_origin(&mut ctx, &sql).await?;
        let _ = assert_cache_hit(&mut ctx, m).await?;
    }
    Ok(())
}

/// An integer literal is `int4` or `int8` on the cache database as at
/// origin, whatever column it meets (PGC-658): against a `float4` column it
/// compares as a double, and against a narrower integer column it is not
/// read as that column's type.
#[tokio::test]
async fn test_integer_literal_keeps_its_type_against_narrower_column() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table narrow_items (id integer primary key, ratio float4, small int2, n int4)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into narrow_items values (1, 16777216, 7, 7), (2, 0.5, 8, 8)",
        &[],
    )
    .await?;
    // The first query puts row 1 in the cache table for the second to meet.
    for sql in [
        "select id from narrow_items where id = 1 order by id",
        "select id from narrow_items where ratio = 16777217 order by id",
        "select id from narrow_items where small < 100000 order by id",
        "select id from narrow_items where n < 3000000000 order by id",
    ] {
        ctx.simple_query(sql).await?;
        ctx.cache_settle().await?;
        let m = ctx.metrics().await?;
        assert_proxy_rows_match_origin(&mut ctx, sql).await?;
        let _ = assert_cache_hit(&mut ctx, m).await?;
    }
    Ok(())
}

/// A boolean literal is a `bool` on the cache database as at origin
/// (PGC-663): cast to text it is `'true'` or `'false'`, where the text `t`
/// it is bound as would be read as the string itself.
#[tokio::test]
async fn test_boolean_literal_keeps_its_type_under_a_cast() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table bool_labels (id integer primary key, label text)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into bool_labels values (1, 'true'), (2, 't'), (3, 'false'), (4, 'f')",
        &[],
    )
    .await?;
    let queries = [
        "select id from bool_labels where label = true::text order by id",
        "select id from bool_labels where label = false::text order by id",
    ];
    for sql in queries {
        ctx.simple_query(sql).await?;
        ctx.cache_settle().await?;
        let m = ctx.metrics().await?;
        assert_proxy_rows_match_origin(&mut ctx, sql).await?;
        let _ = assert_cache_hit(&mut ctx, m).await?;
    }

    ctx.origin_query(
        "insert into bool_labels values (5, 'true'), (6, 't'), (7, 'false')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    for sql in queries {
        let m = ctx.metrics().await?;
        assert_proxy_rows_match_origin(&mut ctx, sql).await?;
        let _ = assert_cache_hit(&mut ctx, m).await?;
    }
    Ok(())
}

/// A date spelled with time of day matches the `date` column's wire text,
/// and an update moving a row into the predicate is applied in place.
#[tokio::test]
async fn test_date_literal_with_time_matches_updated_row() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table day_items (id integer primary key, day date)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into day_items values (1, '2024-01-15'), (2, '2024-01-16')",
        &[],
    )
    .await?;
    let sql = "select id from day_items where day = '2024-01-15 00:00' order by id";
    warm(&mut ctx, sql).await?;

    ctx.origin_query("update day_items set day = '2024-01-15' where id = 2", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4);
    assert_row_at(&res, 1, &[("id", "1")])?;
    assert_row_at(&res, 2, &[("id", "2")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// A row whose value is `infinity` belongs to an open-ended range predicate
/// and must be applied in place like any other.
#[tokio::test]
async fn test_infinite_timestamptz_row_applies_under_cdc() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table contracts (id integer primary key, valid_to timestamptz)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into contracts values (1, '2024-12-31 00:00:00+00')",
        &[],
    )
    .await?;
    let sql = "select id from contracts where valid_to > '2024-06-01 00:00:00+00' order by id";
    warm(&mut ctx, sql).await?;

    ctx.origin_query(
        "insert into contracts values (2, 'infinity'), (3, '-infinity')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;
    let m = ctx.metrics().await?;
    let res = ctx.simple_query(sql).await?;
    assert_eq!(res.len(), 4, "the open-ended row joins the result");
    assert_row_at(&res, 1, &[("id", "1")])?;
    assert_row_at(&res, 2, &[("id", "2")])?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}
