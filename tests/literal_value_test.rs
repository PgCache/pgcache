//! A literal means the value origin reads it as, however it is spelled: a
//! cached query serves the rows origin returns for it, from population and
//! through the CDC changes applied after.

use std::io::Error;

use crate::util::{CachedRowsCase, cached_rows_case_run};

mod util;

/// Origin rounds a seventh fractional digit into the sixth.
#[tokio::test]
async fn test_timestamp_literal_rounds_past_microseconds() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "ts_round",
        columns: "at timestamp",
        predicate: "at = '2024-01-01 00:00:00.1234567'",
        seed: "(1, '2024-01-01 00:00:00.123457'), (2, '2024-01-01 00:00:00.123456')",
        seeded_ids: &["1"],
        inserts: "(3, '2024-01-01 00:00:00.123457'), (4, '2024-01-01 00:00:00.123456')",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// A nanosecond instant, as `time.RFC3339Nano` writes one.
#[tokio::test]
async fn test_timestamptz_nanosecond_literal_rounds() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "tstz_round",
        columns: "at timestamptz",
        predicate: "at = '2024-01-01T00:00:00.123456789Z'",
        seed: "(1, '2024-01-01 00:00:00.123457+00'), (2, '2024-01-01 00:00:00.123456+00')",
        seeded_ids: &["1"],
        inserts: "(3, '2024-01-01 00:00:00.123457+00'), (4, '2024-01-01 00:00:00.123456+00')",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// A fraction that rounds up to a whole second carries into the next day.
#[tokio::test]
async fn test_timestamp_literal_fraction_carries_into_next_day() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "ts_carry",
        columns: "at timestamp",
        predicate: "at = '2024-01-01 23:59:59.9999999'",
        seed: "(1, '2024-01-02 00:00:00'), (2, '2024-01-01 23:59:59.999999')",
        seeded_ids: &["1"],
        inserts: "(3, '2024-01-02 00:00:00'), (4, '2024-01-01 23:59:59.999999')",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// Second 60 is the start of the next minute.
#[tokio::test]
async fn test_timestamp_literal_second_sixty_is_next_minute() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "ts_sixty",
        columns: "at timestamp",
        predicate: "at = '2024-01-01 23:59:60'",
        seed: "(1, '2024-01-02 00:00:00'), (2, '2024-01-01 23:59:59')",
        seeded_ids: &["1"],
        inserts: "(3, '2024-01-02 00:00:00'), (4, '2024-01-01 23:59:59')",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// The row a rounded literal equals is not above it: no row is served that
/// origin leaves out.
#[tokio::test]
async fn test_timestamp_literal_rounds_under_greater_than() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "ts_above",
        columns: "at timestamp",
        predicate: "at > '2024-01-01 00:00:00.1234567'",
        seed: "(1, '2024-01-01 00:00:00.123457')",
        seeded_ids: &[],
        inserts: "(2, '2024-01-01 00:00:00.123457'), (3, '2024-01-01 00:00:00.123458')",
        inserted_ids: &["3"],
    })
    .await
}

/// The row just under a rounded literal is below it.
#[tokio::test]
async fn test_timestamp_literal_rounds_under_less_than() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "ts_below",
        columns: "at timestamp",
        predicate: "at < '2024-01-01 00:00:00.1234567'",
        seed: "(1, '2024-01-01 00:00:00.123456')",
        seeded_ids: &["1"],
        inserts: "(2, '2024-01-01 00:00:00.123456'), (3, '2024-01-01 00:00:00.123457')",
        inserted_ids: &["1", "2"],
    })
    .await
}

/// Each member of an IN list rounds as a lone literal does.
#[tokio::test]
async fn test_timestamptz_in_list_literals_round() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "tstz_in",
        columns: "at timestamptz",
        predicate: "at in ('2024-01-01T00:00:00.123456789Z', '2025-01-01T00:00:00.9999999Z')",
        seed: "(1, '2024-01-01 00:00:00.123457+00'), (2, '2024-06-01 00:00:00+00')",
        seeded_ids: &["1"],
        inserts: "(3, '2025-01-01 00:00:01+00'), (4, '2025-01-01 00:00:00.999999+00')",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// A uuid in braces is the uuid a row prints without them.
#[tokio::test]
async fn test_uuid_literal_in_braces_matches() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "uuid_braces",
        columns: "ref uuid",
        predicate: "ref = '{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}'",
        seed: "(1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), (2, 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        seeded_ids: &["1"],
        inserts: "(3, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), (4, 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        inserted_ids: &["1", "3"],
    })
    .await
}

/// Members of an IN list written without hyphens, or with them after other
/// groups of four digits, are the uuids rows print.
#[tokio::test]
async fn test_uuid_in_list_spellings_match() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "uuid_in",
        columns: "ref uuid",
        predicate: "ref in ('a0eebc999c0b4ef8bb6d6bb9bd380a11', 'b0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11')",
        seed: "(1, 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        seeded_ids: &[],
        inserts: "(2, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), (3, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), (4, 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12')",
        inserted_ids: &["2", "3"],
    })
    .await
}

/// A uuid range bound in another spelling orders rows as the value does.
#[tokio::test]
async fn test_uuid_range_bound_spelling_orders_as_value() -> Result<(), Error> {
    cached_rows_case_run(&CachedRowsCase {
        table: "uuid_range",
        columns: "ref uuid",
        predicate: "ref >= '{b0eebc999c0b4ef8bb6d6bb9bd380a11}'",
        seed: "(1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), (2, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        seeded_ids: &["2"],
        inserts: "(3, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a10'), (4, 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        inserted_ids: &["2", "4"],
    })
    .await
}
