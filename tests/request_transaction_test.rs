//! Transaction control among the statements of one request (PGC-697).
//!
//! Outside a block the statements of a request share a transaction: an
//! extended-protocol group up to its Sync, or one simple Query. A `BEGIN`
//! among them makes that transaction the block, with the settings changed
//! ahead of it; a `COMMIT` or a `ROLLBACK` among them ends it. The proxy
//! follows that, so the reads behind such a request are keyed on the values
//! origin holds. Each script here is replayed against origin and through the
//! proxy, with the reads by tenant 1 and by tenant 2 both cached, and the
//! two must answer alike.

#![cfg(feature = "fault-injection")]

use std::io::Error;

use crate::util::{
    Request, Step, TestContext, WireClient, bind_message_build, execute_message_build,
    flush_message_build, metrics_delta, parse_message_build, query_message_build, steps_replay,
    steps_run, sync_message_build,
};

mod util;

const RAW_ON: (&str, &str) = ("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "0");
const DOCS: &[&str] = &[
    "CREATE TABLE docs (id int primary key, tenant int, body text)",
    "INSERT INTO docs VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 1, 'c')",
];
const READ: &str =
    "SELECT id, body FROM docs WHERE tenant = current_setting('app.tenant')::int ORDER BY id";
const TENANT_1: &str = "TDDCZ[1,3]";
const TENANT_2: &str = "TDCZ[2]";
const SET_2: &str = "SET app.tenant = '2'";
const SET_LOCAL_2: &str = "SET LOCAL app.tenant = '2'";
const CALL_LOCAL_2: &str = "select set_config('app.tenant', '2', true)";
const SERIALIZABLE: &str = "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE";

/// How the statements of one request are sent.
#[derive(Debug, Clone, Copy)]
enum Form {
    /// Parse, Bind and Execute each, under one Sync.
    Group,
    /// The same, with a Flush behind every Execute.
    Flushed,
    /// One simple Query.
    Query,
}

const FORMS: [Form; 3] = [Form::Group, Form::Flushed, Form::Query];

fn query(sql: &str) -> Result<Step, Error> {
    Ok(vec![vec![query_message_build(sql)?]])
}

fn group(statements: &[&str], flushed: bool) -> Result<Request, Error> {
    let mut request = Vec::new();
    for sql in statements {
        request.push(parse_message_build("", sql, &[])?);
        request.push(bind_message_build("", &[], &[], &[])?);
        request.push(execute_message_build()?);
        if flushed {
            request.push(flush_message_build()?);
        }
    }
    request.push(sync_message_build()?);
    Ok(request)
}

fn request(form: Form, statements: &[&str]) -> Result<Step, Error> {
    match form {
        Form::Group => Ok(vec![group(statements, false)?]),
        Form::Flushed => Ok(vec![group(statements, true)?]),
        Form::Query => query(&statements.join("; ")),
    }
}

/// A session at tenant 1 that sends `before` a statement at a time, then
/// `statements` as one request, then `after` a statement at a time.
fn script(
    form: Form,
    before: &[&str],
    statements: &[&str],
    after: &[&str],
) -> Result<Vec<Step>, Error> {
    let mut steps = vec![query("SET app.tenant = '1'")?, query(READ)?];
    for sql in before {
        steps.push(query(sql)?);
    }
    steps.push(request(form, statements)?);
    for sql in after {
        steps.push(query(sql)?);
    }
    Ok(steps)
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
            query(READ)?,
        ];
        let block = [
            query("BEGIN")?,
            query(&format!("SET LOCAL app.tenant = '{tenant}'"))?,
            query(READ)?,
            query("COMMIT")?,
        ];
        for _ in 0..3 {
            steps_replay(ctx.cache_port, &session).await?;
            steps_replay(ctx.cache_port, &block).await?;
            ctx.cache_settle().await?;
        }
    }
    Ok(ctx)
}

struct Case {
    label: &'static str,
    before: &'static [&'static str],
    statements: &'static [&'static str],
    after: &'static [&'static str],
    /// The answer to the last read.
    last: &'static str,
}

const CASES: &[Case] = &[
    Case {
        label: "transaction value ahead of BEGIN",
        before: &[],
        statements: &[SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "set_config for the transaction ahead of BEGIN",
        before: &[],
        statements: &[CALL_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "session value ahead of BEGIN, the block rolled back",
        before: &[],
        statements: &[SET_2, "BEGIN"],
        after: &[READ, "ROLLBACK", READ, READ],
        last: TENANT_1,
    },
    Case {
        label: "session value ahead of BEGIN, the block committed",
        before: &[],
        statements: &[SET_2, "BEGIN"],
        after: &[READ, "COMMIT", READ, READ],
        last: TENANT_2,
    },
    Case {
        label: "session value ahead of ROLLBACK",
        before: &[],
        statements: &[SET_2, "ROLLBACK"],
        after: &[READ, READ],
        last: TENANT_1,
    },
    Case {
        label: "session value ahead of COMMIT",
        before: &[],
        statements: &[SET_2, "COMMIT"],
        after: &[READ, READ],
        last: TENANT_2,
    },
    Case {
        label: "transaction value between a COMMIT and a BEGIN",
        before: &[],
        statements: &["BEGIN", "COMMIT", SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "session value behind a block of the same request",
        before: &[],
        statements: &["BEGIN", "COMMIT", SET_2],
        after: &[READ, READ],
        last: TENANT_2,
    },
    Case {
        label: "transaction value of a block the request rolls back",
        before: &[],
        statements: &[SET_LOCAL_2, "BEGIN", "ROLLBACK", "BEGIN"],
        after: &[READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "transaction value ahead of a COMMIT and a BEGIN",
        before: &[],
        statements: &[SET_LOCAL_2, "COMMIT", "BEGIN"],
        after: &[READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "statement failing in the block the request opened",
        before: &[],
        statements: &[SET_LOCAL_2, "BEGIN", "select 1/0"],
        after: &["ROLLBACK", READ, READ],
        last: TENANT_1,
    },
    Case {
        label: "statement failing ahead of BEGIN",
        before: &[],
        statements: &[SET_2, "select 1/0", "BEGIN"],
        after: &[READ, READ],
        last: TENANT_1,
    },
    Case {
        label: "savepoint rolled back in the block the request opened",
        before: &[],
        statements: &[
            SET_LOCAL_2,
            "BEGIN",
            "SAVEPOINT s",
            "SET LOCAL app.tenant = '1'",
            "ROLLBACK TO s",
        ],
        after: &[READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "in a block: COMMIT, transaction value, BEGIN",
        before: &["BEGIN"],
        statements: &["COMMIT", SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "in a block: transaction value, COMMIT, BEGIN",
        before: &["BEGIN"],
        statements: &[SET_LOCAL_2, "COMMIT", "BEGIN"],
        after: &[READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "in a block: session value, ROLLBACK, BEGIN",
        before: &["BEGIN"],
        statements: &[SET_2, "ROLLBACK", "BEGIN"],
        after: &[READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "in a block: ROLLBACK, session value",
        before: &["BEGIN"],
        statements: &["ROLLBACK", SET_2],
        after: &[READ, READ],
        last: TENANT_2,
    },
];

/// Every request leaves the session, and the block it opens, reading as
/// origin does, however its statements are sent.
#[tokio::test]
async fn test_request_with_transaction_control_answers_as_origin() -> Result<(), Error> {
    let ctx = setup().await?;
    for case in CASES {
        for form in FORMS {
            let label = format!("{} ({form:?})", case.label);
            let steps = script(form, case.before, case.statements, case.after)?;
            let origin = steps_replay(ctx.dbs.origin.db_port(), &steps).await?;
            let proxy = steps_replay(ctx.cache_port, &steps).await?;
            assert_eq!(proxy, origin, "{label}: the proxy answers as origin");
            assert_eq!(
                origin.last().map(String::as_str),
                Some(case.last),
                "{label}"
            );
        }
    }
    Ok(())
}

/// A block opened behind a transaction-scoped value is keyed on that value
/// straight off the statements: its reads are served with no probe.
#[tokio::test]
async fn test_block_opened_behind_a_setting_is_keyed_without_a_probe() -> Result<(), Error> {
    let mut ctx = setup().await?;
    let cases: [(&str, &[&str]); 3] = [
        ("SET LOCAL", &[SET_LOCAL_2, "BEGIN"]),
        ("set_config", &[CALL_LOCAL_2, "BEGIN"]),
        (
            "behind an earlier block",
            &["BEGIN", "COMMIT", SET_LOCAL_2, "BEGIN"],
        ),
    ];
    for (label, statements) in cases {
        for form in FORMS {
            let mut client = WireClient::connect(ctx.cache_port).await?;
            let start = [query("SET app.tenant = '1'")?, query(READ)?];
            assert_eq!(steps_run(&mut client, &start).await?[1], TENANT_1);

            let before = ctx.metrics().await?;
            let steps = [
                request(form, statements)?,
                query(READ)?,
                query(READ)?,
                query("COMMIT")?,
                query(READ)?,
            ];
            let answers = steps_run(&mut client, &steps).await?;
            let delta = metrics_delta(&before, &ctx.metrics().await?);
            let label = format!("{label} ({form:?})");
            assert_eq!(answers[1..3], [TENANT_2, TENANT_2], "{label}");
            assert_eq!(answers[4], TENANT_1, "{label}");
            assert_eq!(delta.conn_settings_probes, 0, "{label}: no probe");
            assert_eq!(delta.queries_cache_hit, 3, "{label}: every read served");
        }
    }
    Ok(())
}

/// `SET TRANSACTION` ahead of `BEGIN` sets the level of the block it opens:
/// a serializable block's reads go to origin.
#[tokio::test]
async fn test_level_set_ahead_of_begin_is_the_blocks() -> Result<(), Error> {
    let mut ctx = setup().await?;
    for form in FORMS {
        let steps = script(
            form,
            &[],
            &[SERIALIZABLE, "BEGIN"],
            &[READ, READ, "SHOW transaction_isolation", "COMMIT", READ],
        )?;
        let origin = steps_replay(ctx.dbs.origin.db_port(), &steps).await?;
        assert_eq!(origin[5], "TDCZ[serializable]", "{form:?}");

        let before = ctx.metrics().await?;
        let proxy = steps_replay(ctx.cache_port, &steps).await?;
        let delta = metrics_delta(&before, &ctx.metrics().await?);
        assert_eq!(proxy, origin, "{form:?}: the proxy answers as origin");
        assert_eq!(
            delta.txn_forward_isolation_strict, 2,
            "{form:?}: the block's reads are forwarded for its level"
        );
        assert_eq!(
            delta.queries_cache_hit, 2,
            "{form:?}: only the reads outside the block are served"
        );
    }
    Ok(())
}

/// A session value set behind the `COMMIT` of the same request is stated,
/// as it is alone: no probe. One set ahead of a `ROLLBACK` is read again.
#[tokio::test]
async fn test_session_value_beside_transaction_control_in_a_request() -> Result<(), Error> {
    let mut ctx = setup().await?;
    let cases: [(&str, &[&str], u64, &str); 2] = [
        ("behind a block", &["BEGIN", "COMMIT", SET_2], 0, TENANT_2),
        ("ahead of a rollback", &[SET_2, "ROLLBACK"], 1, TENANT_1),
    ];
    for (label, statements, probes, answer) in cases {
        for form in FORMS {
            let mut client = WireClient::connect(ctx.cache_port).await?;
            let start = [query("SET app.tenant = '1'")?, query(READ)?];
            assert_eq!(steps_run(&mut client, &start).await?[1], TENANT_1);

            let before = ctx.metrics().await?;
            let steps = [request(form, statements)?, query(READ)?, query(READ)?];
            let answers = steps_run(&mut client, &steps).await?;
            let delta = metrics_delta(&before, &ctx.metrics().await?);
            let label = format!("{label} ({form:?})");
            assert_eq!(answers[1..], [answer, answer], "{label}");
            assert_eq!(delta.conn_settings_probes, probes, "{label}: probes");
            assert_eq!(delta.queries_cache_hit, 2, "{label}: both reads served");
        }
    }
    Ok(())
}

/// A simple Query whose text is `bytes`, which need not be UTF-8.
fn query_bytes(bytes: &[u8]) -> Step {
    let length = u32::try_from(bytes.len() + 5).expect("text fits a frame");
    let mut message = vec![b'Q'];
    message.extend_from_slice(&length.to_be_bytes());
    message.extend_from_slice(bytes);
    message.push(0);
    vec![vec![message]]
}

/// A block opened by a text the proxy cannot read (LATIN1 bytes, which
/// origin takes under that client encoding) holds whatever the text set
/// ahead of its `BEGIN`. What the block reads is not taken for the session's
/// value once the block is rolled back.
#[tokio::test]
async fn test_block_opened_by_an_unreadable_text_keeps_its_values_to_itself() -> Result<(), Error> {
    let ctx = setup().await?;
    let mut opening = format!("{SET_LOCAL_2}; BEGIN /* ").into_bytes();
    opening.extend_from_slice(b"\xe9 */");
    let steps = vec![
        query("SET app.tenant = '1'")?,
        query(READ)?,
        query("SET client_encoding = 'LATIN1'")?,
        query_bytes(&opening),
        query("SELECT current_setting('app.tenant')")?,
        query("ROLLBACK")?,
        query("SET client_encoding = 'UTF8'")?,
        query(READ)?,
        query(READ)?,
    ];
    let origin = steps_replay(ctx.dbs.origin.db_port(), &steps).await?;
    let proxy = steps_replay(ctx.cache_port, &steps).await?;
    assert_eq!(origin[4], "TDCZ[2]", "the block holds the text's value");
    assert_eq!(proxy, origin, "the proxy answers as origin");
    assert_eq!(origin.last().map(String::as_str), Some(TENANT_1));
    Ok(())
}
