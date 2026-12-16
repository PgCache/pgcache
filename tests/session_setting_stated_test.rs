//! Setting values the proxy reads off a statement (PGC-695).
//!
//! A literal `SET app.x = '…'` or `set_config('app.x', '…', …)` tells the
//! proxy the setting's value without a probe. Origin decides whether that
//! value took: a request that fails outside a block rolls its statements
//! back, and a `set_config` call origin never evaluates sets nothing. Each
//! script here is replayed against origin and through the proxy, with the
//! reads by tenant 1 and by tenant 2 both cached, and the two must answer
//! alike.
//!
//! A response is written as its message tags, the SQLSTATE of its error and
//! the first column of its rows: `TDDCZ[1,3]` is a RowDescription, two
//! DataRows holding `1` and `3`, CommandComplete, ReadyForQuery.

#![cfg(feature = "fault-injection")]

use std::io::Error;

use crate::util::{
    TestContext, WireClient, WireResponse, bind_message_build, execute_message_build,
    metrics_delta, parse_message_build, query_message_build, sync_message_build,
};

mod util;

const RAW_ON: (&str, &str) = ("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "0");
const DOCS: &[&str] = &[
    "CREATE TABLE docs (id int primary key, tenant int, body text)",
    "INSERT INTO docs VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 1, 'c')",
];
const TENANT_READ: &str =
    "SELECT id, body FROM docs WHERE tenant = current_setting('app.tenant')::int ORDER BY id";
const TENANT_1: &str = "TDDCZ[1,3]";
const TENANT_2: &str = "TDCZ[2]";
const SESSION_CALL: &str = "set_config('app.tenant', '2', false)";
const BLOCK_CALL: &str = "set_config('app.tenant', '2', true)";

/// One request: the messages up to a Sync, or one simple Query.
type Request = Vec<Vec<u8>>;

/// Requests the client writes before it reads the reply to any of them.
type Step = Vec<Request>;

fn query(sql: &str) -> Result<Step, Error> {
    Ok(vec![vec![query_message_build(sql)?]])
}

/// Each statement through Parse, Bind and Execute, under one Sync.
fn group(statements: &[&str]) -> Result<Request, Error> {
    let mut request = Vec::new();
    for sql in statements {
        request.push(parse_message_build("", sql, &[])?);
        request.push(bind_message_build("", &[], &[], &[])?);
        request.push(execute_message_build()?);
    }
    request.push(sync_message_build()?);
    Ok(request)
}

fn rendered(response: &WireResponse) -> String {
    let mut out: String = response.tags().iter().collect();
    if let Some(sqlstate) = response.error_sqlstate() {
        out.push_str(&format!("({sqlstate})"));
    }
    let values: Vec<String> = response
        .first_column_values()
        .into_iter()
        .map(|value| value.unwrap_or_else(|| "NULL".to_owned()))
        .collect();
    if !values.is_empty() {
        out.push_str(&format!("[{}]", values.join(",")));
    }
    out
}

async fn steps_run(client: &mut WireClient, steps: &[Step]) -> Result<Vec<String>, Error> {
    let mut out = Vec::new();
    for requests in steps {
        for request in requests {
            client.messages_write(request).await?;
        }
        for _ in requests {
            out.push(rendered(&client.response_read().await?));
        }
    }
    Ok(out)
}

async fn replay(port: u16, steps: &[Step]) -> Result<Vec<String>, Error> {
    let mut client = WireClient::connect(port).await?;
    steps_run(&mut client, steps).await
}

/// The proxy with the reads by tenant 1 and by tenant 2 cached, outside a
/// block and inside one.
async fn setup() -> Result<TestContext, Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    for sql in DOCS {
        ctx.origin_query(*sql, &[]).await?;
    }
    ctx.cdc_apply_settle().await?;
    for tenant in ["1", "2"] {
        let session = [
            query(&format!("SET app.tenant = '{tenant}'"))?,
            query(TENANT_READ)?,
        ];
        let block = [
            query("BEGIN")?,
            query(&format!("SET LOCAL app.tenant = '{tenant}'"))?,
            query(TENANT_READ)?,
            query("COMMIT")?,
        ];
        for _ in 0..3 {
            replay(ctx.cache_port, &session).await?;
            replay(ctx.cache_port, &block).await?;
            ctx.cache_settle().await?;
        }
    }
    Ok(ctx)
}

/// Replay `steps` against origin and through the proxy, and check the two
/// agree and that the last response is `last`.
async fn answers_check(
    ctx: &TestContext,
    label: &str,
    steps: &[Step],
    last: &str,
) -> Result<(), Error> {
    let origin = replay(ctx.dbs.origin.db_port(), steps).await?;
    let proxy = replay(ctx.cache_port, steps).await?;
    assert_eq!(proxy, origin, "{label}: the proxy answers as origin");
    assert_eq!(origin.last().map(String::as_str), Some(last), "{label}");
    Ok(())
}

/// A session at tenant 1 that runs `middle`, then reads by tenant twice.
fn session_script(middle: Vec<Step>) -> Result<Vec<Step>, Error> {
    let mut steps = vec![query("SET app.tenant = '1'")?, query(TENANT_READ)?];
    steps.extend(middle);
    steps.push(query(TENANT_READ)?);
    steps.push(query(TENANT_READ)?);
    Ok(steps)
}

/// A request that sets the tenant and then fails is rolled back whole at
/// origin: the session still reads as tenant 1.
#[tokio::test]
async fn test_setting_of_a_request_that_fails_is_not_kept() -> Result<(), Error> {
    let ctx = setup().await?;
    let call = format!("select {SESSION_CALL}");
    let cases: Vec<(&str, Vec<Step>)> = vec![
        (
            "group whose later statement fails",
            vec![vec![group(&[&call, "select 1/0"])?]],
        ),
        (
            "group whose earlier statement fails",
            vec![vec![group(&["select 1/0", &call])?]],
        ),
        (
            "group that sets by SET, then fails",
            vec![vec![group(&["SET app.tenant = '2'", "select 1/0"])?]],
        ),
        (
            "one statement that fails after the call",
            vec![query(&format!("select {SESSION_CALL}, 1/(select 0)"))?],
        ),
        (
            "several statements in one Query, the last failing",
            vec![query(&format!("{call}; select 1/0"))?],
        ),
        (
            "failing group with the read written behind it",
            vec![vec![
                group(&[&call, "select 1/0"])?,
                vec![query_message_build(TENANT_READ)?],
            ]],
        ),
    ];
    for (label, middle) in cases {
        answers_check(&ctx, label, &session_script(middle)?, TENANT_1).await?;
    }
    answers_check(
        &ctx,
        "control: group that succeeds",
        &session_script(vec![vec![group(&[&call, "select 1"])?]])?,
        TENANT_2,
    )
    .await
}

/// A `set_config` call origin does not evaluate sets nothing, and no error
/// says so: the session, or the block, still reads as tenant 1.
#[tokio::test]
async fn test_set_config_call_origin_skips_sets_nothing() -> Result<(), Error> {
    let ctx = setup().await?;
    let shapes = |call: &str| {
        vec![
            ("where false", format!("select {call} where false")),
            (
                "from a table, no row matching",
                format!("select {call} from docs where id = 99"),
            ),
            ("limit 0", format!("select {call} limit 0")),
            ("having false", format!("select {call} having false")),
            (
                "case branch not taken",
                format!("select case when false then {call} end"),
            ),
            (
                "coalesce argument not reached",
                format!("select coalesce('x', {call})"),
            ),
            (
                "cte never referenced",
                format!("with x as (select {call}) select 1"),
            ),
            (
                "from an empty set",
                format!("select {call} from generate_series(1, 0)"),
            ),
        ]
    };
    for (label, sql) in shapes(SESSION_CALL) {
        let steps = session_script(vec![query(&sql)?])?;
        answers_check(&ctx, &format!("session: {label}"), &steps, TENANT_1).await?;
    }
    for (label, sql) in shapes(BLOCK_CALL) {
        let steps = [
            query("SET app.tenant = '1'")?,
            query("BEGIN")?,
            query(&sql)?,
            query(TENANT_READ)?,
            query(TENANT_READ)?,
        ];
        answers_check(&ctx, &format!("block: {label}"), &steps, TENANT_1).await?;
    }
    Ok(())
}

/// Calls origin does evaluate set the tenant, wherever in the statement
/// they sit and whether or not their row is returned.
#[tokio::test]
async fn test_set_config_call_origin_runs_sets_the_value() -> Result<(), Error> {
    let ctx = setup().await?;
    for (label, sql) in [
        ("plain call", format!("select {SESSION_CALL}")),
        ("call over rows", format!("select {SESSION_CALL} from docs")),
        (
            "call beside an empty set in the select list",
            format!("select {SESSION_CALL}, generate_series(1, 0)"),
        ),
        (
            "call in a cte that is read",
            format!("with x as (select {SESSION_CALL}) select * from x"),
        ),
        (
            "call inside an expression",
            format!("select length({SESSION_CALL})"),
        ),
        (
            "call whose row an offset drops",
            format!("select {SESSION_CALL} offset 1"),
        ),
    ] {
        let steps = session_script(vec![query(&sql)?])?;
        answers_check(&ctx, label, &steps, TENANT_2).await?;
    }
    let steps = [
        query("SET app.tenant = '1'")?,
        query("BEGIN")?,
        query(&format!("select {BLOCK_CALL}"))?,
        query(TENANT_READ)?,
        query(TENANT_READ)?,
    ];
    answers_check(&ctx, "block: plain call", &steps, TENANT_2).await
}

/// A value the statement states for certain is still taken without a
/// probe, and the read behind it is served from the cache; after a request
/// that fails, one probe reads the value again and the cache serves on.
#[tokio::test]
async fn test_stated_value_needs_a_probe_only_after_an_error() -> Result<(), Error> {
    let mut ctx = setup().await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    let start = [query("SET app.tenant = '1'")?, query(TENANT_READ)?];
    assert_eq!(steps_run(&mut client, &start).await?[1], TENANT_1);

    let before = ctx.metrics().await?;
    let stated = [
        query(&format!("select {SESSION_CALL}"))?,
        query(TENANT_READ)?,
        query("SET app.tenant = '1'")?,
        query(TENANT_READ)?,
    ];
    let answers = steps_run(&mut client, &stated).await?;
    assert_eq!(answers[1], TENANT_2);
    assert_eq!(answers[3], TENANT_1);
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.conn_settings_probes, 0, "stated values need no probe");
    assert_eq!(delta.queries_cache_hit, 2, "both reads are served");

    let before = ctx.metrics().await?;
    let failed = [
        vec![group(&[&format!("select {SESSION_CALL}"), "select 1/0"])?],
        query(TENANT_READ)?,
        query(TENANT_READ)?,
    ];
    let answers = steps_run(&mut client, &failed).await?;
    assert_eq!(answers[1], TENANT_1);
    assert_eq!(answers[2], TENANT_1);
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.conn_settings_probes, 1, "one probe after the error");
    assert_eq!(delta.queries_cache_hit, 2, "the cache serves on");
    Ok(())
}
