//! A simple Query holding several statements (PGC-631).
//!
//! Origin runs the text as one request, so the proxy forwards it whole. What
//! it leaves on the connection is what each statement leaves sent alone, in
//! order: a setting changed, a table written. A text with a
//! transaction-control statement behind another statement is the exception,
//! kept as one statement the proxy cannot read.
//!
//! The replayed scripts run against origin and through the proxy, and the
//! two must answer alike. A response is written as its message tags, the
//! SQLSTATE of its error and the first column of its rows: `TDDCZ[1,3]` is a
//! RowDescription, two DataRows holding `1` and `3`, CommandComplete,
//! ReadyForQuery.

#![cfg(feature = "fault-injection")]

use std::io::Error;

use crate::util::{
    TestContext, WireClient, WireResponse, assert_cache_hit, assert_cache_miss, metrics_delta,
    query_message_build,
};

mod util;

const RAW_ON: (&str, &str) = ("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "0");
const DOCS: &[&str] = &[
    "CREATE TABLE docs (id int primary key, tenant int, owner text, body text)",
    "INSERT INTO docs VALUES (1, 1, 'ann', 'a'), (2, 2, 'bob', 'b'), (3, 1, 'ann', 'c')",
    "CREATE ROLE ann LOGIN",
    "GRANT SELECT ON docs TO ann",
];
const TENANT_READ: &str =
    "SELECT id, body FROM docs WHERE tenant = current_setting('app.tenant')::int ORDER BY id";
const CLAIM_READ: &str = "SELECT id, body FROM docs \
     WHERE owner = (current_setting('request.jwt.claims', true)::jsonb ->> 'sub') ORDER BY id";
const TENANT_1: &str = "TDDCZ[1,3]";
const TENANT_2: &str = "TDCZ[2]";
const ANN_CLAIMS: &str =
    r#"select set_config('request.jwt.claims', '{"sub":"ann","role":"authenticated"}', true)"#;
const ANN_SUB: &str = "select set_config('request.jwt.claim.sub', 'ann', true)";
const ANN_ROLE: &str = "set local role ann";

/// Simple Queries the client writes before it reads the reply to any.
type Step = Vec<Vec<u8>>;

fn query(sql: &str) -> Result<Step, Error> {
    Ok(vec![query_message_build(sql)?])
}

fn queries(statements: &[&str]) -> Result<Vec<Step>, Error> {
    statements.iter().map(|sql| query(sql)).collect()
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
            client.messages_write(std::slice::from_ref(request)).await?;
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

/// A block that runs `setup`, then `read` three times.
fn block(setup: &[&str], read: &str) -> Result<Vec<Step>, Error> {
    let mut steps = vec![query("BEGIN")?];
    steps.extend(queries(setup)?);
    steps.extend(queries(&[read, read, read])?);
    steps.push(query("COMMIT")?);
    Ok(steps)
}

/// The proxy with the reads by tenant cached outside a block and inside
/// one, and the read by claim cached inside a block, with and without the
/// role.
async fn setup() -> Result<TestContext, Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    for sql in DOCS {
        ctx.origin_query(*sql, &[]).await?;
    }
    ctx.cdc_apply_settle().await?;
    let mut warm = Vec::new();
    for tenant in ["1", "2"] {
        let set = format!("SET app.tenant = '{tenant}'");
        let set_local = format!("SET LOCAL app.tenant = '{tenant}'");
        warm.push(queries(&[&set, TENANT_READ])?);
        warm.push(block(&[&set_local], TENANT_READ)?);
    }
    warm.push(block(&[ANN_CLAIMS, ANN_SUB], CLAIM_READ)?);
    warm.push(block(&[ANN_CLAIMS, ANN_SUB, ANN_ROLE], CLAIM_READ)?);
    for steps in &warm {
        for _ in 0..3 {
            replay(ctx.cache_port, steps).await?;
            ctx.cache_settle().await?;
        }
    }
    Ok(ctx)
}

/// Settings sent as one text inside a block key the reads behind it as the
/// same statements sent one by one do: every read is served from the cache,
/// with the rows origin returns. The setup texts are what Drizzle's
/// Supabase helper sends.
#[tokio::test]
async fn test_settings_sent_as_one_text_key_the_reads_behind_it() -> Result<(), Error> {
    let mut ctx = setup().await?;
    let cases: [(&str, &[&str], &str); 3] = [
        (
            "claims, subject and role",
            &[ANN_CLAIMS, ANN_SUB, ANN_ROLE],
            CLAIM_READ,
        ),
        ("claims and subject", &[ANN_CLAIMS, ANN_SUB], CLAIM_READ),
        (
            "tenant beside another setting",
            &["SET LOCAL app.tenant = '2'", "SET LOCAL app.trace = 'on'"],
            TENANT_READ,
        ),
    ];
    for (label, statements, read) in cases {
        let origin = replay(ctx.dbs.origin.db_port(), &block(statements, read)?).await?;
        let text = format!("{};", statements.join("; "));
        for (form, setup) in [
            ("one by one", statements),
            ("one text", &[text.as_str()][..]),
        ] {
            let before = ctx.metrics().await?;
            let answers = replay(ctx.cache_port, &block(setup, read)?).await?;
            let delta = metrics_delta(&before, &ctx.metrics().await?);
            assert_eq!(
                answers.get(setup.len() + 1..),
                origin.get(statements.len() + 1..),
                "{label}, {form}: the reads and the commit answer as origin's"
            );
            assert_eq!(
                delta.queries_cache_hit, 3,
                "{label}, {form}: every read is served"
            );
        }
    }
    Ok(())
}

/// A session at tenant 1 that runs `middle`, then reads by tenant twice.
fn session_script(middle: &[&str]) -> Result<Vec<Step>, Error> {
    let mut steps = queries(&["SET app.tenant = '1'", TENANT_READ])?;
    steps.extend(queries(middle)?);
    steps.extend(queries(&[TENANT_READ, TENANT_READ])?);
    Ok(steps)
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

/// Each text leaves the session, or the block, reading as origin does:
/// a value set for the session lasts, one set for the transaction ends with
/// the text or with the block the text is in, and a text that fails sets
/// nothing.
#[tokio::test]
async fn test_text_of_several_statements_answers_as_origin() -> Result<(), Error> {
    let ctx = setup().await?;
    let cases: [(&str, &[&str], &str); 16] = [
        (
            "session value",
            &["SET app.tenant = '2'; SELECT 1"],
            TENANT_2,
        ),
        (
            "session value set by a call",
            &["select set_config('app.tenant', '2', false); SELECT 1"],
            TENANT_2,
        ),
        (
            "transaction value ends with the text",
            &["SET LOCAL app.tenant = '2'; SELECT 1"],
            TENANT_1,
        ),
        (
            "text whose last statement fails",
            &["SET app.tenant = '2'; SELECT 1/0"],
            TENANT_1,
        ),
        (
            "text whose first statement fails",
            &["SELECT 1/0; SET app.tenant = '2'"],
            TENANT_1,
        ),
        (
            "transaction value inside a block",
            &["BEGIN", "SET LOCAL app.tenant = '2'; SELECT 1"],
            TENANT_2,
        ),
        (
            "transaction value gone with its block",
            &["BEGIN", "SET LOCAL app.tenant = '2'; SELECT 1", "COMMIT"],
            TENANT_1,
        ),
        (
            "session value of a block rolled back",
            &["BEGIN", "SET app.tenant = '2'; SELECT 1", "ROLLBACK"],
            TENANT_1,
        ),
        (
            "text that fails inside a block",
            &[
                "BEGIN",
                "SET LOCAL app.tenant = '2'; SELECT 1/0",
                "ROLLBACK",
            ],
            TENANT_1,
        ),
        (
            "text that opens the block it sets in",
            &["BEGIN; SET LOCAL app.tenant = '2'"],
            TENANT_2,
        ),
        (
            "block a text opened, rolled back",
            &["BEGIN; SET LOCAL app.tenant = '2'", TENANT_READ, "ROLLBACK"],
            TENANT_1,
        ),
        (
            "session value in a block a text opened, rolled back",
            &["BEGIN; SET app.tenant = '2'", TENANT_READ, "ROLLBACK"],
            TENANT_1,
        ),
        (
            "session value in a block a text opened, committed",
            &["BEGIN; SET app.tenant = '2'", TENANT_READ, "COMMIT"],
            TENANT_2,
        ),
        ("text with no statement", &["", ";"], TENANT_1),
        // Transaction control behind another statement: read as unknown.
        (
            "session value the text rolls back",
            &["SET app.tenant = '2'; ROLLBACK"],
            TENANT_1,
        ),
        (
            "whole block in one text",
            &["BEGIN; SET LOCAL app.tenant = '2'; COMMIT; SELECT 1"],
            TENANT_1,
        ),
    ];
    for (label, middle, last) in cases {
        answers_check(&ctx, label, &session_script(middle)?, last).await?;
    }
    Ok(())
}

/// A text that sets a value states it as the lone statement does: the read
/// behind it is served without a probe.
#[tokio::test]
async fn test_text_that_sets_a_session_value_needs_no_probe() -> Result<(), Error> {
    let mut ctx = setup().await?;
    let mut client = WireClient::connect(ctx.cache_port).await?;
    let start = queries(&["SET app.tenant = '1'", TENANT_READ])?;
    assert_eq!(steps_run(&mut client, &start).await?[1], TENANT_1);

    let before = ctx.metrics().await?;
    let steps = queries(&[
        "SET app.tenant = '2'; SET app.trace = 'on'",
        TENANT_READ,
        TENANT_READ,
    ])?;
    let answers = steps_run(&mut client, &steps).await?;
    assert_eq!(answers[1..], [TENANT_2, TENANT_2]);
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.conn_settings_probes, 0, "the text states the value");
    assert_eq!(delta.queries_cache_hit, 2, "both reads are served");
    Ok(())
}

/// A write among the statements is recorded against its own table: while it
/// waits on CDC, a read of that table goes to origin and sees it, and a read
/// of another table is still served.
#[tokio::test]
async fn test_write_in_a_text_gates_only_its_table() -> Result<(), Error> {
    let mut ctx =
        TestContext::setup_fault(&[RAW_ON, ("PGCACHE_FAULT_CDC_APPLY_LAG_MS", "1500")]).await?;
    for sql in [
        "CREATE TABLE written (id int primary key)",
        "CREATE TABLE other (id int primary key)",
        "INSERT INTO written VALUES (1)",
        "INSERT INTO other VALUES (1)",
    ] {
        ctx.query(sql, &[]).await?;
    }
    ctx.cdc_apply_settle().await?;
    for read in ["SELECT id FROM written", "SELECT id FROM other"] {
        let m = ctx.metrics().await?;
        ctx.simple_query(read).await?;
        let m = assert_cache_miss(&mut ctx, m).await?;
        ctx.cache_settle().await?;
        ctx.simple_query(read).await?;
        assert_cache_hit(&mut ctx, m).await?;
    }

    let mut client = WireClient::connect(ctx.cache_port).await?;
    let before = ctx.metrics().await?;
    let steps = queries(&[
        "SET application_name = 'batch'; INSERT INTO written VALUES (2)",
        "SELECT id FROM other",
        "SELECT id FROM written",
    ])?;
    let answers = steps_run(&mut client, &steps).await?;
    assert_eq!(answers[1], "TDCZ[1]");
    assert_eq!(answers[2], "TDDCZ[1,2]", "the read sees the text's insert");
    let delta = metrics_delta(&before, &ctx.metrics().await?);
    assert_eq!(delta.queries_cache_hit, 1, "only the other table is served");
    Ok(())
}
