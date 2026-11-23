//! Binary serve-path coverage for named prepared statements (PGC-229).
//!
//! `pg_prepared_statements` is session-local, so a test client can't observe
//! the worker pool's prepared statements directly — these verify the behavior
//! instead: correct results across the statement-reuse path, the parameterized
//! `LIMIT $1 OFFSET $2` (including the NULL = no-limit case), and that the
//! eviction-driven close sweep doesn't corrupt pooled connections.
//!
//! `ctx.query` goes through tokio-postgres' extended protocol with binary
//! result format, which is the serve path these tests target.

use std::io::Error;

use tokio_postgres::types::{ToSql, Type};

use crate::util::{TestContext, assert_cache_hit, assert_cache_miss, metrics_delta};

mod util;

/// Creates an `items` table with 10 rows; category 'z' holds ids 7..=10.
async fn setup_items_table(ctx: &mut TestContext) -> Result<(), Error> {
    ctx.query(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, category TEXT)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO items (id, name, category) VALUES \
         (1, 'a', 'x'), (2, 'b', 'x'), (3, 'c', 'x'), (4, 'd', 'y'), (5, 'e', 'y'), \
         (6, 'f', 'y'), (7, 'g', 'z'), (8, 'h', 'z'), (9, 'i', 'z'), (10, 'j', 'z')",
        &[],
    )
    .await?;
    Ok(())
}

/// A cached binary query served repeatedly must stay correct across the
/// statement-reuse path: the first hit on a pool connection prepares the named
/// statement, later hits skip Parse and only Bind/Execute (no ParseComplete in
/// the response). Repeating well past the pool size exercises reuse on every
/// connection.
#[tokio::test]
async fn test_binary_hit_statement_reuse() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let query = "SELECT id, name FROM items WHERE category = 'z' ORDER BY id";

    let m = ctx.metrics().await?;
    let rows = ctx.query(query, &[]).await?;
    assert_eq!(rows.len(), 4);
    let mut m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    for _ in 0..10 {
        let rows = ctx.query(query, &[]).await?;
        let ids: Vec<i32> = rows.iter().map(|r| r.get::<_, i32>("id")).collect();
        assert_eq!(ids, vec![7, 8, 9, 10]);
        assert_eq!(rows[0].get::<_, String>("name"), "g");
        m = assert_cache_hit(&mut ctx, m).await?;
    }

    Ok(())
}

/// The cached query is populated once with no limit (full result), then served
/// with assorted LIMIT/OFFSET combinations off that one prepared statement via
/// the `$1`/`$2` params — including a final no-limit hit that binds NULL for
/// both (PG reads LIMIT NULL as no limit, OFFSET NULL as 0).
#[tokio::test]
async fn test_binary_limit_offset_params() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    setup_items_table(&mut ctx).await?;

    let base = "SELECT id, name FROM items WHERE category = 'z' ORDER BY id";

    // Miss with no limit → full result (ids 7,8,9,10) populated.
    let m = ctx.metrics().await?;
    let rows = ctx.query(base, &[]).await?;
    assert_eq!(rows.len(), 4);
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    let ids = |rows: &[tokio_postgres::Row]| -> Vec<i32> {
        rows.iter().map(|r| r.get::<_, i32>("id")).collect()
    };

    // LIMIT 2 → 7,8
    let rows = ctx.query(&format!("{base} LIMIT 2"), &[]).await?;
    assert_eq!(ids(&rows), vec![7, 8]);
    let m = assert_cache_hit(&mut ctx, m).await?;

    // LIMIT 2 OFFSET 1 → 8,9
    let rows = ctx.query(&format!("{base} LIMIT 2 OFFSET 1"), &[]).await?;
    assert_eq!(ids(&rows), vec![8, 9]);
    let m = assert_cache_hit(&mut ctx, m).await?;

    // OFFSET 2, no limit → 9,10
    let rows = ctx.query(&format!("{base} OFFSET 2"), &[]).await?;
    assert_eq!(ids(&rows), vec![9, 10]);
    let m = assert_cache_hit(&mut ctx, m).await?;

    // No limit again → all rows (both params bind NULL).
    let rows = ctx.query(base, &[]).await?;
    assert_eq!(ids(&rows), vec![7, 8, 9, 10]);
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Binary serving stays correct while reconciliation closes evicted statements.
/// Prepared statements are per-connection and decoupled from eviction: each
/// serve runs one round-robin reconciliation step that closes a statement whose
/// query was evicted (pipelined ahead of the serve). After ps_a is prepared then
/// evicted, continuing to serve a live query drives that close path on the pool
/// connections — if the CloseComplete handling desynced a connection, these
/// serves would return wrong data, error, or hang.
// Eviction is forced via the fault-injection count cap, so this test only
// builds with the `fault-injection` feature (PGC-276).
#[cfg(feature = "fault-injection")]
#[tokio::test]
async fn test_binary_reconciliation_closes_evicted_statement() -> Result<(), Error> {
    // Count cap of 2 — registering a 3rd query evicts the oldest (ps_a).
    let mut ctx = TestContext::setup_small_cache(2).await?;

    for table in &["ps_a", "ps_b", "ps_c"] {
        ctx.query(
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, data TEXT)"),
            &[],
        )
        .await?;
        for i in 0..500 {
            ctx.query(
                &format!("INSERT INTO {table} (id, data) VALUES ($1, $2)"),
                &[&i, &format!("payload-{table}-{i:060}")],
            )
            .await?;
        }
    }

    // Populate + hit ps_a on the binary path so its named statement is prepared.
    let q_a = "SELECT id, data FROM ps_a WHERE id < 5 ORDER BY id";
    ctx.query(q_a, &[]).await?;
    ctx.cache_settle().await?;
    assert_eq!(ctx.query(q_a, &[]).await?.len(), 5);

    // Register big queries on ps_b/ps_c to push the cache over the limit and
    // evict ps_a — its prepared statements are now dead weight on the pool.
    ctx.query("SELECT id, data FROM ps_b", &[]).await?;
    ctx.query("SELECT id, data FROM ps_c", &[]).await?;
    ctx.cache_settle().await?;
    // Eviction runs on the ~1s writer tick now (not per Ready); wait for it so
    // ps_a is actually evicted before driving the reconciliation path.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    // Keep serving a live query: each serve reconciles one statement, so the
    // connection(s) holding ps_a's evicted statement close it (CloseComplete
    // pipelined ahead of the serve). Results must stay correct throughout.
    let q_c = "SELECT id, data FROM ps_c WHERE id < 3 ORDER BY id";
    for _ in 0..20 {
        let rows = ctx.query(q_c, &[]).await?;
        let ids: Vec<i32> = rows.iter().map(|r| r.get::<_, i32>("id")).collect();
        assert_eq!(ids, vec![0, 1, 2]);
    }

    Ok(())
}

/// A `float8` bind parameter keeps its type in the cached query (PGC-654):
/// against a `numeric` column the comparison is a `float8` one, so every
/// value that rounds to the parameter's double matches, and `id / $1` is a
/// float division.
#[tokio::test]
async fn test_float8_parameter_keeps_its_type() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "CREATE TABLE float_param_amounts (id INTEGER PRIMARY KEY, amount NUMERIC)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO float_param_amounts VALUES \
         (1, 0.1), (2, 0.10000000000000000001), (3, 0.2)",
        &[],
    )
    .await?;

    let float8 = [tokio_postgres::types::Type::FLOAT8];
    let cases: [(&str, f64); 2] = [
        (
            "SELECT id::text AS value FROM float_param_amounts WHERE amount = $1 ORDER BY id",
            0.1,
        ),
        (
            "SELECT (id / $1)::text AS value FROM float_param_amounts WHERE id > 0 ORDER BY id",
            2.0,
        ),
    ];
    for (sql, parameter) in cases {
        let values = |rows: &[tokio_postgres::Row]| -> Vec<String> {
            rows.iter().map(|row| row.get("value")).collect()
        };
        let origin_statement = ctx
            .origin
            .prepare_typed(sql, &float8)
            .await
            .map_err(Error::other)?;
        let expected = values(&ctx.origin_query(&origin_statement, &[&parameter]).await?);

        let statement = ctx
            .cache
            .prepare_typed(sql, &float8)
            .await
            .map_err(Error::other)?;
        let m = ctx.metrics().await?;
        ctx.query(&statement, &[&parameter]).await?;
        let m = assert_cache_miss(&mut ctx, m).await?;
        ctx.cache_settle().await?;

        let served = values(&ctx.query(&statement, &[&parameter]).await?);
        assert_eq!(served, expected, "{sql}");
        let _ = assert_cache_hit(&mut ctx, m).await?;
    }
    Ok(())
}

/// An `int8` or `int2` parameter keeps the width the client declares for it
/// in the cached query (PGC-664). Typed by its size instead, an `int8` `2` is
/// an `int4`: `n * $1` then has an `int4` result the client reads as the
/// `int8` origin described, or overflows where origin does not.
#[tokio::test]
async fn test_integer_parameter_keeps_its_declared_width() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "CREATE TABLE int_param_items (id INTEGER PRIMARY KEY, n INTEGER, small INT2)",
        &[],
    )
    .await?;
    ctx.query(
        "INSERT INTO int_param_items VALUES (1, 2000000000, 20000), (2, 5, 3)",
        &[],
    )
    .await?;

    // Each row's one column as the integer its described type decodes to.
    let values = |rows: &[tokio_postgres::Row]| -> Vec<Result<i64, String>> {
        rows.iter()
            .map(|row| {
                let decoded = match *row.columns()[0].type_() {
                    Type::INT2 => row.try_get::<_, i16>(0).map(i64::from),
                    Type::INT4 => row.try_get::<_, i32>(0).map(i64::from),
                    _ => row.try_get::<_, i64>(0),
                };
                decoded.map_err(|e| e.to_string())
            })
            .collect()
    };
    let cases: [(&str, Type, i64, &[i64]); 5] = [
        (
            "SELECT n * $1 AS value FROM int_param_items WHERE id = 2",
            Type::INT8,
            2,
            &[10],
        ),
        (
            "SELECT $1 AS value FROM int_param_items WHERE id = 2",
            Type::INT8,
            2,
            &[2],
        ),
        (
            "SELECT n * $1 AS value FROM int_param_items WHERE id = 1",
            Type::INT8,
            2,
            &[4_000_000_000],
        ),
        (
            "SELECT id::int8 AS value FROM int_param_items WHERE n + $1 > 2147483647 ORDER BY id",
            Type::INT8,
            200_000_000,
            &[1],
        ),
        (
            "SELECT small * $1 AS value FROM int_param_items WHERE id = 2",
            Type::INT2,
            2,
            &[6],
        ),
    ];
    let mut wrong = Vec::new();
    for (sql, declared, value, expected) in cases {
        let small = if declared == Type::INT2 {
            i16::try_from(value).map_err(Error::other)?
        } else {
            0
        };
        let parameter: &(dyn ToSql + Sync) = if declared == Type::INT2 {
            &small
        } else {
            &value
        };
        let expected: Vec<Result<i64, String>> = expected.iter().copied().map(Ok).collect();
        let statement = ctx
            .cache
            .prepare_typed(sql, std::slice::from_ref(&declared))
            .await
            .map_err(Error::other)?;
        // The first run populates, or is answered from an earlier case's rows.
        let first = ctx.query(&statement, &[parameter]).await;
        ctx.cache_settle().await?;

        let m = ctx.metrics().await?;
        let served = ctx.query(&statement, &[parameter]).await;
        let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
        let served = served.map(|rows| values(&rows)).map_err(|e| e.to_string());
        if first.is_err() || served.as_ref() != Ok(&expected) || delta.queries_cache_hit != 1 {
            wrong.push(format!(
                "{sql} with {value}: served {served:?} (cache hits {}), expected {expected:?}",
                delta.queries_cache_hit
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}
