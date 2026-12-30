//! A CDC row stays in a cached result it belongs to when the local
//! evaluator cannot decide it, and a predicate the evaluator reads is
//! decided as origin decides it.

use std::io::Error;

use crate::util::{
    CachedRowsCase, TestContext, assert_proxy_rows_match_origin, cached_rows_case_run,
    metrics_delta,
};

mod util;

/// A date past year 9999 is one the local evaluator does not read: the
/// row is kept, and the cache database decides it.
#[tokio::test]
async fn test_date_row_past_year_9999_stays_in_range() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "far_date",
        columns: "d date",
        predicate: "d >= '2024-01-01'",
        seed: "(1, '2024-06-01'), (2, '2023-06-01')",
        seeded_ids: &["1"],
        inserts: "(3, '10000-01-01'), (4, '2023-01-01')",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// An instant past year 9999 is kept the same way.
#[tokio::test]
async fn test_timestamptz_row_past_year_9999_stays_in_range() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "far_instant",
        columns: "at timestamptz",
        predicate: "at > '2024-01-01 00:00+00'",
        seed: "(1, '2024-06-01 00:00+00')",
        seeded_ids: &["1"],
        inserts: "(2, '10000-01-01 00:00+00'), (3, '2023-01-01 00:00+00')",
        inserted_ids: &["1", "2"],
    })
    .await
}

/// A row the local evaluator keeps without deciding is not served by a
/// query it does not match.
#[tokio::test]
async fn test_row_kept_undecided_is_served_only_where_it_matches() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "far_below",
        columns: "d date",
        predicate: "d <= '2030-01-01'",
        seed: "(1, '2024-06-01')",
        seeded_ids: &["1"],
        inserts: "(2, '10000-01-01'), (3, '2025-06-01')",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// A negated comparison of a row the local evaluator does not read keeps
/// the row.
#[tokio::test]
async fn test_undecided_comparison_under_not_keeps_the_row() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "far_not",
        columns: "d date",
        predicate: "not (d < '2024-01-01')",
        seed: "(1, '2024-06-01')",
        seeded_ids: &["1"],
        inserts: "(2, '10000-01-01'), (3, '2023-06-01')",
        inserted_ids: &["1", "2"],
    })
    .await
}

/// A timestamp before 1 AD casts to a date before 1 AD.
#[tokio::test]
async fn test_date_cast_of_bc_timestamp() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "bc_date",
        columns: "at timestamp",
        predicate: "at::date < '0010-01-01'",
        seed: "(1, '2024-06-01 00:00:00')",
        seeded_ids: &[],
        inserts: "(2, '0044-03-15 12:00:00 BC'), (3, '2024-06-02 00:00:00')",
        inserted_ids: &["2"],
    })
    .await
}

/// An infinite timestamp casts to the infinite date of its sign.
#[tokio::test]
async fn test_date_cast_of_infinite_timestamps() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "inf_date",
        columns: "at timestamp",
        predicate: "at::date > '2024-01-01'",
        seed: "(1, '2024-06-01 00:00:00')",
        seeded_ids: &["1"],
        inserts: "(2, 'infinity'), (3, '-infinity')",
        inserted_ids: &["1", "2"],
    })
    .await
}

/// A timestamp past year 9999 under a date cast is kept for the cache
/// database to decide.
#[tokio::test]
async fn test_date_cast_of_timestamp_past_year_9999() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "far_cast",
        columns: "at timestamp",
        predicate: "at::date > '2024-01-01'",
        seed: "(1, '2024-06-01 00:00:00')",
        seeded_ids: &["1"],
        inserts: "(2, '10000-01-01 00:00:00'), (3, '2023-06-01 00:00:00')",
        inserted_ids: &["1", "2"],
    })
    .await
}

/// A boolean column standing as a conjunct holds where the column is true.
#[tokio::test]
async fn test_bare_boolean_column_conjunct() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "bool_and",
        columns: "v integer, active boolean",
        predicate: "active and v = 5",
        seed: "(1, 5, true), (2, 5, false)",
        seeded_ids: &["1"],
        inserts: "(3, 5, true), (4, 5, false), (5, 6, true), (6, 5, null)",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// A boolean column is a whole predicate.
#[tokio::test]
async fn test_bare_boolean_column_alone() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "bool_alone",
        columns: "v integer, active boolean",
        predicate: "active",
        seed: "(1, 5, true), (2, 5, false)",
        seeded_ids: &["1"],
        inserts: "(3, 5, true), (4, 5, false), (5, 5, null)",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// A negated boolean column holds where the column is false.
#[tokio::test]
async fn test_negated_boolean_column_conjunct() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "bool_not",
        columns: "v integer, active boolean",
        predicate: "not active and v = 5",
        seed: "(1, 5, false), (2, 5, true)",
        seeded_ids: &["1"],
        inserts: "(3, 5, false), (4, 5, true), (5, 5, null)",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// A boolean literal standing as a conjunct is its value.
#[tokio::test]
async fn test_boolean_literal_conjunct() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "bool_literal",
        columns: "v integer",
        predicate: "true and v = 5",
        seed: "(1, 5), (2, 6)",
        seeded_ids: &["1"],
        inserts: "(3, 5), (4, 6)",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// A negated predicate that is NULL for a row does not match it: the row
/// is not written to the cache, where one the predicate holds for is.
#[tokio::test]
async fn test_null_under_negation_is_not_a_local_match() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.origin_query(
        "create table null_not (id integer primary key, v integer, active boolean)",
        &[],
    )
    .await?;
    ctx.origin_query(
        "insert into null_not values (1, 5, false), (2, 5, true)",
        &[],
    )
    .await?;
    let sql = "select id from null_not where not active and not (v = 6) order by id";
    ctx.simple_query(sql).await?;
    ctx.cache_settle().await?;

    // (id, v, active) and whether the predicate holds: `active` NULL, then
    // `v` NULL, then neither.
    for (row, matches) in [
        ("(3, 5, null)", false),
        ("(4, null, false)", false),
        ("(5, 5, false)", true),
    ] {
        let before = ctx.metrics().await?;
        ctx.origin_query(&format!("insert into null_not values {row}"), &[])
            .await?;
        ctx.cdc_apply_settle().await?;
        let after = ctx.metrics().await?;
        let delta = metrics_delta(&before, &after);
        assert_eq!(
            delta.cache_cdc_local_eval_hits,
            u64::from(matches),
            "local matches for {row}"
        );
        assert_eq!(delta.cache_cdc_pg_eval_hits, 0, "{row}");
    }
    assert_proxy_rows_match_origin(&mut ctx, sql).await
}
