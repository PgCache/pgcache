use std::io::Error;

use crate::util::{
    TestContext, WireClient, assert_cache_hit, assert_cache_miss, bind_message_build,
    bind_portal_message_build, execute_message_build, execute_portal_message_build,
    flush_message_build, metrics_delta, parse_message_build, sync_message_build,
};

mod util;

/// Test basic extended protocol with parameterized query
#[tokio::test]
async fn test_extended_protocol_basic() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table test_basic (id integer primary key, data text)",
        &[],
    )
    .await?;

    ctx.query(
        "insert into test_basic (id, data) values (1, 'foo'), (2, 'bar')",
        &[],
    )
    .await?;

    let stmt = ctx
        .prepare("select id, data from test_basic where data = $1")
        .await?;

    // First query — cache miss
    let m = ctx.metrics().await?;
    ctx.query(&stmt, &[&"foo"]).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Second query — cache hit
    let rows = ctx.query(&stmt, &[&"foo"]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>("id"), 1);
    assert_eq!(rows[0].get::<_, &str>("data"), "foo");
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test statement reuse with different parameter values
#[tokio::test]
async fn test_extended_protocol_statement_reuse() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table test_reuse (id integer primary key, data text)",
        &[],
    )
    .await?;

    ctx.query(
        "insert into test_reuse (id, data) values (1, 'foo'), (2, 'bar'), (3, 'baz')",
        &[],
    )
    .await?;

    let stmt = ctx
        .prepare("select id, data from test_reuse where data = $1")
        .await?;

    // First parameter value — cache miss
    let m = ctx.metrics().await?;
    ctx.query(&stmt, &[&"foo"]).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Same parameter — cache hit
    let rows1 = ctx.query(&stmt, &[&"foo"]).await?;
    assert_eq!(rows1.len(), 1);
    assert_eq!(rows1[0].get::<_, i32>("id"), 1);
    assert_eq!(rows1[0].get::<_, &str>("data"), "foo");
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Second parameter value — cache miss
    ctx.query(&stmt, &[&"bar"]).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Same parameter — cache hit
    let rows2 = ctx.query(&stmt, &[&"bar"]).await?;
    assert_eq!(rows2.len(), 1);
    assert_eq!(rows2[0].get::<_, i32>("id"), 2);
    assert_eq!(rows2[0].get::<_, &str>("data"), "bar");
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test query with multiple parameters
#[tokio::test]
async fn test_extended_protocol_multiple_params() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table test_multi (id integer primary key, data text, value integer)",
        &[],
    )
    .await?;

    ctx.query(
        "insert into test_multi (id, data, value) values (1, 'foo', 100), (2, 'bar', 200), (3, 'baz', 150)",
        &[],
    )
    .await?;

    let stmt = ctx
        .prepare("select id, data, value from test_multi where data = $1 and value > $2")
        .await?;

    // First parameter combination — cache miss
    let m = ctx.metrics().await?;
    ctx.query(&stmt, &[&"foo", &50]).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Same parameters — cache hit
    let rows = ctx.query(&stmt, &[&"foo", &50]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>("id"), 1);
    assert_eq!(rows[0].get::<_, &str>("data"), "foo");
    assert_eq!(rows[0].get::<_, i32>("value"), 100);
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Different data parameter — cache miss (different fingerprint)
    ctx.query(&stmt, &[&"bar", &100]).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Same parameters — cache hit
    let rows = ctx.query(&stmt, &[&"bar", &100]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>("id"), 2);
    assert_eq!(rows[0].get::<_, &str>("data"), "bar");
    assert_eq!(rows[0].get::<_, i32>("value"), 200);
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// Test NULL parameter handling
#[tokio::test]
async fn test_extended_protocol_null_parameter() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table test_null (id integer primary key, data text)",
        &[],
    )
    .await?;

    ctx.query(
        "insert into test_null (id, data) values (1, 'foo'), (2, NULL)",
        &[],
    )
    .await?;

    let stmt = ctx
        .prepare("select id, data from test_null where data IS NOT DISTINCT FROM $1")
        .await?;

    let null_data: Option<&str> = None;
    let rows = ctx.query(&stmt, &[&null_data]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>("id"), 2);
    assert_eq!(rows[0].get::<_, Option<&str>>("data"), None);

    Ok(())
}

/// Test unnamed (inline) statements
#[tokio::test]
async fn test_extended_protocol_unnamed_statement() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table test_unnamed (id integer primary key, data text)",
        &[],
    )
    .await?;

    ctx.query(
        "insert into test_unnamed (id, data) values (1, 'foo'), (2, 'bar')",
        &[],
    )
    .await?;

    // query_one creates unnamed statements - each execution replaces the previous
    let row = ctx
        .query_one("select data from test_unnamed where id = $1", &[&1])
        .await?;
    assert_eq!(row.get::<_, &str>("data"), "foo");

    let row = ctx
        .query_one("select data from test_unnamed where id = $1", &[&2])
        .await?;
    assert_eq!(row.get::<_, &str>("data"), "bar");

    Ok(())
}

/// Test INSERT RETURNING statement
#[tokio::test]
async fn test_extended_protocol_insert_returning() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table test_returning (id serial primary key, data text)",
        &[],
    )
    .await?;

    let stmt = ctx
        .prepare("insert into test_returning (data) values ($1) returning id, data")
        .await?;

    let rows = ctx.query(&stmt, &[&"foo"]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>("id"), 1);
    assert_eq!(rows[0].get::<_, &str>("data"), "foo");

    let rows = ctx.query(&stmt, &[&"bar"]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>("id"), 2);
    assert_eq!(rows[0].get::<_, &str>("data"), "bar");

    Ok(())
}

/// Test parameterized cache hit with CDC updates
#[tokio::test]
async fn test_extended_protocol_parameterized_cache_hit() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;

    ctx.query(
        "create table test_cache_hit (id integer primary key, data text)",
        &[],
    )
    .await?;

    ctx.query(
        "insert into test_cache_hit (id, data) values (1, 'foo'), (2, 'bar')",
        &[],
    )
    .await?;

    let stmt = ctx
        .prepare("select id, data from test_cache_hit where data = $1 order by id")
        .await?;

    // First execution — cache miss, populates cache
    let m = ctx.metrics().await?;
    ctx.query(&stmt, &[&"foo"]).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Second execution — cache hit
    let rows = ctx.query(&stmt, &[&"foo"]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>("id"), 1);
    assert_eq!(rows[0].get::<_, &str>("data"), "foo");
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Insert directly to origin to trigger CDC
    ctx.origin_query(
        "insert into test_cache_hit (id, data) values (3, 'foo')",
        &[],
    )
    .await?;
    ctx.cdc_apply_settle().await?;

    // Query again — cache was updated via CDC INSERT, still a cache hit
    let rows = ctx.query(&stmt, &[&"foo"]).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, i32>("id"), 1);
    assert_eq!(rows[1].get::<_, i32>("id"), 3);
    let m = assert_cache_hit(&mut ctx, m).await?;

    // Different parameter — cache miss, creates separate cache entry
    ctx.query(&stmt, &[&"bar"]).await?;
    let m = assert_cache_miss(&mut ctx, m).await?;

    ctx.cache_settle().await?;

    // Cache hit for 'bar'
    let rows = ctx.query(&stmt, &[&"bar"]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>("id"), 2);
    assert_eq!(rows[0].get::<_, &str>("data"), "bar");
    let _m = assert_cache_hit(&mut ctx, m).await?;

    Ok(())
}

/// A parameter's text and the ids the query returns for it.
type BoundCase = (&'static str, &'static [&'static str]);

/// The column a query returns when none of its values is NULL.
fn non_null_values(values: &[&str]) -> Vec<Option<String>> {
    values
        .iter()
        .map(|value| Some((*value).to_owned()))
        .collect()
}

/// A text-format parameter keeps the type the client declares for it in the
/// cached query, as a binary one does. Each case binds text under a declared
/// type that differs from what the position alone would infer, so origin's
/// answer depends on the declared type:
/// - `bool` text in any spelling the boolean input accepts;
/// - a `numeric` divisor makes `id / $1` a numeric division;
/// - a `numeric` value meets a `float4` column as a double, which the stored
///   `0.1` does not equal.
#[tokio::test]
async fn test_text_parameter_keeps_declared_type() -> Result<(), Error> {
    const BOOL: u32 = 16;
    const NUMERIC: u32 = 1700;

    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table text_param_items (id integer primary key, flag boolean, ratio float4)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into text_param_items values (1, true, 0.1), (2, false, 0.5)",
        &[],
    )
    .await?;

    let cases: [(&str, u32, &str, &[&str]); 4] = [
        (
            "select id from text_param_items where flag = $1 order by id",
            BOOL,
            "yes",
            &["1"],
        ),
        (
            "select id from text_param_items where flag = $1 and id > 0 order by id",
            BOOL,
            "True",
            &["1"],
        ),
        (
            "select (id / $1)::text from text_param_items where id > 0 order by id",
            NUMERIC,
            "2",
            &["0.50000000000000000000", "1.00000000000000000000"],
        ),
        (
            "select id from text_param_items where ratio = $1 order by id",
            NUMERIC,
            "0.1",
            &[],
        ),
    ];
    let mut client = WireClient::connect(ctx.cache_port).await?;
    let mut wrong = Vec::new();
    for (sql, oid, value, expected) in cases {
        // The first run populates, or is answered from an earlier case's
        // rows; either way the second is a cache hit.
        client.extended_query_text(sql, &[(oid, value)]).await?;
        ctx.cache_settle().await?;

        let m = ctx.metrics().await?;
        let served = client
            .extended_query_text(sql, &[(oid, value)])
            .await?
            .first_column_values();
        if served != non_null_values(expected) {
            wrong.push(format!(
                "{sql} with {value:?}: served {served:?}, expected {expected:?}"
            ));
            continue;
        }
        let _ = assert_cache_hit(&mut ctx, m).await?;
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// A text-format array parameter keeps the array type the client declares
/// for it in the cached query, as a binary one does (PGC-665). Left untyped,
/// the array takes the column's type: a `float8[]` or `numeric[]` element
/// then meets a `float4` column as a `float4`, which the stored `0.1` equals,
/// a `numeric[]` element is read as an integer, and an array that meets no
/// column has no type at all.
#[tokio::test]
async fn test_text_array_parameter_keeps_declared_type() -> Result<(), Error> {
    const CHAR_ARRAY: u32 = 1002;
    const INT4_ARRAY: u32 = 1007;
    const TEXT_ARRAY: u32 = 1009;
    const FLOAT4_ARRAY: u32 = 1021;
    const FLOAT8_ARRAY: u32 = 1022;
    const NUMERIC_ARRAY: u32 = 1231;

    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table text_array_items \
         (id integer primary key, ratio float4, name text, kind \"char\")",
        &[],
    )
    .await?;
    ctx.query(
        "insert into text_array_items values \
         (1, 0.1, 'a', 'r'), (2, 0.5, 'b c', 'v'), (3, 0.25, 'NULL', 'r')",
        &[],
    )
    .await?;

    let by_ratio = "select id from text_array_items where ratio = any($1) order by id";
    let by_id = "select id from text_array_items where id = any($1) order by id";
    let cases: [(&str, u32, &str, &[&str]); 10] = [
        (by_ratio, FLOAT8_ARRAY, "{0.1,0.5}", &["2"]),
        (by_ratio, NUMERIC_ARRAY, "{0.1,0.5}", &["2"]),
        (by_ratio, FLOAT4_ARRAY, "{0.1,0.5}", &["1", "2"]),
        (by_id, NUMERIC_ARRAY, "{1.0,2.5}", &["1"]),
        (by_id, INT4_ARRAY, "{1, NULL}", &["1"]),
        (by_id, INT4_ARRAY, "[0:1]={1,3}", &["1", "3"]),
        (by_id, INT4_ARRAY, "{{1,2},{2,2}}", &["1", "2"]),
        (
            "select id from text_array_items where name = any($1) order by id",
            TEXT_ARRAY,
            "{a,\"b c\",\"NULL\"}",
            &["1", "2", "3"],
        ),
        (
            "select id from text_array_items where kind = any($1) order by id",
            CHAR_ARRAY,
            "{r}",
            &["1", "3"],
        ),
        (
            "select array_length($1, 1)::text from text_array_items where id = 1",
            INT4_ARRAY,
            "{1,2}",
            &["2"],
        ),
    ];
    let mut client = WireClient::connect(ctx.cache_port).await?;
    let mut wrong = Vec::new();
    for (sql, oid, value, expected) in cases {
        // The first run populates, or is answered from an earlier case's rows.
        client.extended_query_text(sql, &[(oid, value)]).await?;
        ctx.cache_settle().await?;

        let m = ctx.metrics().await?;
        let served = client
            .extended_query_text(sql, &[(oid, value)])
            .await?
            .first_column_values();
        let delta = metrics_delta(&m, &ctx.metrics_after_outcomes(&m, 1).await?);
        if served != non_null_values(expected) || delta.queries_cache_hit != 1 {
            wrong.push(format!(
                "{sql} with {value:?} as {oid}: served {served:?} (cache hits {}), expected {expected:?}",
                delta.queries_cache_hit
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// A typed string parameter is bound to the cache database under its type
/// (`$N::date`), so the values of one query share a statement and each is
/// served right: a date, an instant, bytes and a document (PGC-660).
#[tokio::test]
async fn test_typed_text_parameters_share_a_served_shape() -> Result<(), Error> {
    const BYTEA: u32 = 17;
    const DATE: u32 = 1082;
    const TIMESTAMPTZ: u32 = 1184;
    const JSONB: u32 = 3802;

    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table typed_param_items \
         (id integer primary key, day date, at timestamptz, payload bytea, doc jsonb)",
        &[],
    )
    .await?;
    ctx.query(
        "insert into typed_param_items values \
         (1, '2024-01-15', '2024-01-15 10:00:00+00', '\\x0102', '{\"a\": 1}'), \
         (2, '2024-02-01', '2024-02-01 00:00:00+00', '\\xff', '{\"a\": 2}')",
        &[],
    )
    .await?;

    let cases: [(&str, u32, [BoundCase; 2]); 4] = [
        (
            "select id from typed_param_items where day = $1 order by id",
            DATE,
            [("2024-01-15", &["1"]), ("2024-02-01", &["2"])],
        ),
        (
            "select id from typed_param_items where at >= $1 order by id",
            TIMESTAMPTZ,
            [
                ("2024-01-20 00:00:00+00", &["2"]),
                ("2024-01-01 00:00:00+00", &["1", "2"]),
            ],
        ),
        (
            "select id from typed_param_items where payload = $1 order by id",
            BYTEA,
            [("\\x0102", &["1"]), ("\\xff", &["2"])],
        ),
        (
            "select id from typed_param_items where doc = $1 order by id",
            JSONB,
            [("{\"a\": 1}", &["1"]), ("{\"a\":2}", &["2"])],
        ),
    ];
    let mut client = WireClient::connect(ctx.cache_port).await?;
    for (sql, oid, values) in cases {
        for (value, expected) in values {
            let first = client.extended_query_text(sql, &[(oid, value)]).await?;
            assert_eq!(
                first.first_column_values(),
                non_null_values(expected),
                "{sql} with {value:?}"
            );
            ctx.cache_settle().await?;

            let m = ctx.metrics().await?;
            let served = client.extended_query_text(sql, &[(oid, value)]).await?;
            assert_eq!(
                served.first_column_values(),
                non_null_values(expected),
                "{sql} with {value:?}"
            );
            let _ = assert_cache_hit(&mut ctx, m).await?;
        }
    }
    Ok(())
}

/// A read whose placeholder no value binds is origin's to refuse, under
/// either protocol: the writer is never asked to resolve it, so it registers
/// and populates nothing for it.
#[tokio::test]
async fn test_unbound_placeholder_read_never_reaches_the_writer() -> Result<(), Error> {
    const INT4: u32 = 23;
    let mut ctx = TestContext::setup().await?;
    ctx.query(
        "create table unbound_items (id integer primary key, data text)",
        &[],
    )
    .await?;
    let sql = "select id, data from unbound_items where id = $1";
    let mut client = WireClient::connect(ctx.cache_port).await?;

    let before = ctx.metrics().await?;
    let simple = client.query(sql).await?;
    assert_eq!(simple.error_sqlstate().as_deref(), Some("42P02"));
    let extended = client.extended_query_text(sql, &[]).await?;
    assert_eq!(extended.error_sqlstate().as_deref(), Some("08P01"));
    ctx.cache_settle().await?;
    let after = ctx.metrics().await?;
    assert_eq!(metrics_delta(&before, &after).cache_writer_resolves, 0);

    // The same text with its value bound is cached as usual.
    client.extended_query_text(sql, &[(INT4, "1")]).await?;
    ctx.cache_settle().await?;
    let m = ctx.metrics().await?;
    client.extended_query_text(sql, &[(INT4, "1")]).await?;
    let _ = assert_cache_hit(&mut ctx, m).await?;
    Ok(())
}

/// The read whose column is dropped under the statement that holds it.
fn dropped_column_read(table: &str) -> String {
    format!("select id, name from {table} where id = $1")
}

/// On `port`: prepare `first` and the read of `table`, run the read, drop
/// its column on origin, then run `first` and the read as one batch ended
/// by `end`. Returns the batch's reply tags, its SQLSTATE, and how many
/// Parses the proxy sent origin of its own accord for it.
async fn dropped_column_batch_run(
    ctx: &mut TestContext,
    port: u16,
    table: &str,
    first: &str,
    end: &[Vec<u8>],
) -> Result<(Vec<char>, Option<String>, u64), Error> {
    let mut client = WireClient::connect(port).await?;
    client
        .messages_send(&[
            parse_message_build("first", first, &[23])?,
            sync_message_build()?,
        ])
        .await?;
    client
        .messages_send(&[
            parse_message_build("read", &dropped_column_read(table), &[23])?,
            bind_message_build("read", &[], &[b"1"], &[])?,
            execute_message_build()?,
            sync_message_build()?,
        ])
        .await?;
    ctx.origin
        .batch_execute(&format!("alter table {table} drop column name"))
        .await
        .map_err(Error::other)?;
    ctx.cdc_apply_settle().await?;

    let before = ctx.metrics().await?;
    let mut batch = vec![
        bind_message_build("first", &[], &[b"1"], &[])?,
        execute_message_build()?,
        bind_message_build("read", &[], &[b"1"], &[])?,
        execute_message_build()?,
    ];
    batch.extend_from_slice(end);
    let reply = client.messages_send(&batch).await?;
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    Ok((
        reply.tags(),
        reply.error_sqlstate(),
        delta.protocol_lazy_parse_forwarded,
    ))
}

/// Run [`dropped_column_batch_run`] against origin and through the proxy,
/// each on a table of its own, and require the same replies. The proxy
/// answers the read's Parse from the cache, so origin first sees the
/// statement in the batch, after the column is gone. `first` is the batch's
/// first statement, given the table name.
async fn dropped_column_batch_compare(
    first: fn(&str) -> String,
    end: &[Vec<u8>],
) -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    let (direct, proxied) = ("dropped_direct", "dropped_proxied");
    for table in [direct, proxied] {
        ctx.query(
            &format!("create table {table} (id integer primary key, v integer, name text)"),
            &[],
        )
        .await?;
        ctx.query(
            &format!("insert into {table} values (1, 10, 'a'), (2, 20, 'b')"),
            &[],
        )
        .await?;
    }
    ctx.cache_settle().await?;
    let mut warm = WireClient::connect(ctx.cache_port).await?;
    for sql in [first(proxied), dropped_column_read(proxied)] {
        for _ in 0..2 {
            warm.extended_query_text(&sql, &[(23, "1")]).await?;
            ctx.cache_settle().await?;
        }
    }

    let cache_port = ctx.cache_port;
    let origin_port = ctx.dbs.origin.db_port();
    let (proxy_tags, proxy_sqlstate, proxy_parses) =
        dropped_column_batch_run(&mut ctx, cache_port, proxied, &first(proxied), end).await?;
    let (origin_tags, origin_sqlstate, _) =
        dropped_column_batch_run(&mut ctx, origin_port, direct, &first(direct), end).await?;

    assert_eq!(
        origin_tags,
        ['2', 'D', 'C', 'E', 'Z'],
        "origin answers the first statement and refuses the Bind of the read"
    );
    assert_eq!(
        proxy_parses, 1,
        "the proxy sends origin the read's Parse with the batch"
    );
    assert_eq!(proxy_tags, origin_tags);
    assert_eq!(proxy_sqlstate, origin_sqlstate);
    Ok(())
}

/// A statement the proxy answered the Parse of, refused by origin when the
/// proxy sends it there with a forwarded batch, fails the batch where its
/// Bind is: the statements ahead of it are answered (PGC-689).
#[tokio::test]
async fn test_statement_origin_refuses_fails_at_its_bind_in_a_forwarded_batch() -> Result<(), Error>
{
    dropped_column_batch_compare(
        |_| "select $1::int4 + 1".to_owned(),
        &[sync_message_build()?],
    )
    .await
}

/// The same when the batch ends with a Flush ahead of its Sync.
#[tokio::test]
async fn test_statement_origin_refuses_fails_at_its_bind_in_a_flushed_batch() -> Result<(), Error> {
    dropped_column_batch_compare(
        |_| "select $1::int4 + 1".to_owned(),
        &[flush_message_build()?, sync_message_build()?],
    )
    .await
}

/// The same when the batch's first statement is a cacheable read that
/// misses, which forwards the batch from the cache's queue.
#[tokio::test]
async fn test_statement_origin_refuses_fails_at_its_bind_in_a_batch_the_cache_missed()
-> Result<(), Error> {
    dropped_column_batch_compare(
        |table| format!("select v from {table} where id = $1"),
        &[sync_message_build()?],
    )
    .await
}

/// A portal the cache ran inside a block, which origin refuses when the
/// proxy brings it there with a forwarded batch, fails the batch where the
/// portal is used: the statement ahead of it is answered (PGC-689). Origin
/// talked to directly would hold the table against the change.
#[tokio::test]
async fn test_portal_origin_refuses_fails_at_its_use_in_a_forwarded_batch() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    let table = "dropped_portal";
    ctx.query(
        &format!("create table {table} (id integer primary key, v integer, name text)"),
        &[],
    )
    .await?;
    ctx.query(&format!("insert into {table} values (1, 10, 'a')"), &[])
        .await?;
    ctx.cache_settle().await?;
    let read = dropped_column_read(table);
    let mut client = WireClient::connect(ctx.cache_port).await?;
    for _ in 0..2 {
        client.extended_query_text(&read, &[(23, "1")]).await?;
        ctx.cache_settle().await?;
    }
    client
        .messages_send(&[
            parse_message_build("first", "select $1::int4 + 1", &[23])?,
            sync_message_build()?,
        ])
        .await?;

    client.query("begin").await?;
    let before = ctx.metrics().await?;
    let reply = client
        .messages_send(&[
            parse_message_build("read", &read, &[23])?,
            bind_portal_message_build("held", "read", &[], &[b"1"], &[])?,
            execute_portal_message_build("held", 0)?,
            sync_message_build()?,
        ])
        .await?;
    assert_eq!(reply.tags(), ['1', '2', 'D', 'C', 'Z']);
    assert_cache_hit(&mut ctx, before).await?;

    ctx.origin
        .batch_execute(&format!("alter table {table} drop column name"))
        .await
        .map_err(Error::other)?;
    ctx.cdc_apply_settle().await?;

    let reply = client
        .messages_send(&[
            bind_message_build("first", &[], &[b"1"], &[])?,
            execute_message_build()?,
            execute_portal_message_build("held", 0)?,
            sync_message_build()?,
        ])
        .await?;
    assert_eq!(reply.tags(), ['2', 'D', 'C', 'E', 'Z']);
    assert_eq!(reply.error_sqlstate().as_deref(), Some("42703"));
    Ok(())
}
