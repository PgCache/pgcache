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
//!
//! A request written before the one ahead of it is answered starts where
//! the proxy cannot yet know: the cases with requests `ahead` cover it.

#![cfg(feature = "fault-injection")]

use std::io::Error;

use crate::util::{
    Request, Step, TestContext, WireClient, bind_message_build, execute_message_build,
    flush_message_build, metrics_delta, parse_message_build, query_bytes_message_build,
    query_step_build, steps_answer_assert, steps_replay, steps_run, sync_message_build,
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
        Form::Query => query_step_build(&statements.join("; ")),
    }
}

/// `statements` as one request, written behind the `ahead` ones, a Query
/// each, before any of those is answered.
fn request_behind(form: Form, ahead: &[&str], statements: &[&str]) -> Result<Step, Error> {
    let mut step = Vec::new();
    for sql in ahead {
        step.extend(query_step_build(sql)?);
    }
    step.extend(request(form, statements)?);
    Ok(step)
}

/// A session at tenant 1 that sends `before` a statement at a time, then
/// `statements` as one request behind the `ahead` ones, then `after` a
/// statement at a time.
fn script(form: Form, case: &Case) -> Result<Vec<Step>, Error> {
    let mut steps = vec![
        query_step_build("SET app.tenant = '1'")?,
        query_step_build(READ)?,
    ];
    for sql in case.before {
        steps.push(query_step_build(sql)?);
    }
    steps.push(request_behind(form, case.ahead, case.statements)?);
    for sql in case.after {
        steps.push(query_step_build(sql)?);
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
            query_step_build(&format!("SET app.tenant = '{tenant}'"))?,
            query_step_build(READ)?,
        ];
        let block = [
            query_step_build("BEGIN")?,
            query_step_build(&format!("SET LOCAL app.tenant = '{tenant}'"))?,
            query_step_build(READ)?,
            query_step_build("COMMIT")?,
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
    /// Requests written with the one under test, ahead of it.
    ahead: &'static [&'static str],
    statements: &'static [&'static str],
    after: &'static [&'static str],
    /// The answer to the last read.
    last: &'static str,
}

const CASES: &[Case] = &[
    Case {
        label: "transaction value ahead of BEGIN",
        before: &[],
        ahead: &[],
        statements: &[SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "set_config for the transaction ahead of BEGIN",
        before: &[],
        ahead: &[],
        statements: &[CALL_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "session value ahead of BEGIN, the block rolled back",
        before: &[],
        ahead: &[],
        statements: &[SET_2, "BEGIN"],
        after: &[READ, "ROLLBACK", READ, READ],
        last: TENANT_1,
    },
    Case {
        label: "session value ahead of BEGIN, the block committed",
        before: &[],
        ahead: &[],
        statements: &[SET_2, "BEGIN"],
        after: &[READ, "COMMIT", READ, READ],
        last: TENANT_2,
    },
    Case {
        label: "session value ahead of ROLLBACK",
        before: &[],
        ahead: &[],
        statements: &[SET_2, "ROLLBACK"],
        after: &[READ, READ],
        last: TENANT_1,
    },
    Case {
        label: "session value ahead of COMMIT",
        before: &[],
        ahead: &[],
        statements: &[SET_2, "COMMIT"],
        after: &[READ, READ],
        last: TENANT_2,
    },
    Case {
        label: "transaction value between a COMMIT and a BEGIN",
        before: &[],
        ahead: &[],
        statements: &["BEGIN", "COMMIT", SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "session value behind a block of the same request",
        before: &[],
        ahead: &[],
        statements: &["BEGIN", "COMMIT", SET_2],
        after: &[READ, READ],
        last: TENANT_2,
    },
    Case {
        label: "transaction value of a block the request rolls back",
        before: &[],
        ahead: &[],
        statements: &[SET_LOCAL_2, "BEGIN", "ROLLBACK", "BEGIN"],
        after: &[READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "transaction value ahead of a COMMIT and a BEGIN",
        before: &[],
        ahead: &[],
        statements: &[SET_LOCAL_2, "COMMIT", "BEGIN"],
        after: &[READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "statement failing in the block the request opened",
        before: &[],
        ahead: &[],
        statements: &[SET_LOCAL_2, "BEGIN", "select 1/0"],
        after: &["ROLLBACK", READ, READ],
        last: TENANT_1,
    },
    Case {
        label: "statement failing ahead of BEGIN",
        before: &[],
        ahead: &[],
        statements: &[SET_2, "select 1/0", "BEGIN"],
        after: &[READ, READ],
        last: TENANT_1,
    },
    Case {
        label: "savepoint rolled back in the block the request opened",
        before: &[],
        ahead: &[],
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
        ahead: &[],
        statements: &["COMMIT", SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "in a block: transaction value, COMMIT, BEGIN",
        before: &["BEGIN"],
        ahead: &[],
        statements: &[SET_LOCAL_2, "COMMIT", "BEGIN"],
        after: &[READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "in a block: session value, ROLLBACK, BEGIN",
        before: &["BEGIN"],
        ahead: &[],
        statements: &[SET_2, "ROLLBACK", "BEGIN"],
        after: &[READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "in a block: ROLLBACK, session value",
        before: &["BEGIN"],
        ahead: &[],
        statements: &["ROLLBACK", SET_2],
        after: &[READ, READ],
        last: TENANT_2,
    },
    Case {
        label: "transaction value between two BEGINs",
        before: &[],
        ahead: &[],
        statements: &["BEGIN", SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "second BEGIN behind a transaction value and its BEGIN",
        before: &[],
        ahead: &[],
        statements: &[SET_LOCAL_2, "BEGIN", "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "in a block: transaction value, BEGIN",
        before: &["BEGIN"],
        ahead: &[],
        statements: &[SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered COMMIT: transaction value, BEGIN",
        before: &["BEGIN"],
        ahead: &["COMMIT"],
        statements: &[SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered ROLLBACK: set_config for the transaction, BEGIN",
        before: &["BEGIN"],
        ahead: &["ROLLBACK"],
        statements: &[CALL_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered BEGIN and COMMIT: transaction value, BEGIN",
        before: &[],
        ahead: &["BEGIN", "COMMIT"],
        statements: &[SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered block in one Query: transaction value, BEGIN",
        before: &[],
        ahead: &["BEGIN; COMMIT"],
        statements: &[SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered COMMIT: session value, BEGIN, rolled back",
        before: &["BEGIN"],
        ahead: &["COMMIT"],
        statements: &[SET_2, "BEGIN"],
        after: &[READ, "ROLLBACK", READ, READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered COMMIT: session value, BEGIN, committed",
        before: &["BEGIN"],
        ahead: &["COMMIT"],
        statements: &[SET_2, "BEGIN"],
        after: &[READ, "COMMIT", READ, READ],
        last: TENANT_2,
    },
    Case {
        label: "behind an unanswered COMMIT: session value, ROLLBACK",
        before: &["BEGIN"],
        ahead: &["COMMIT"],
        statements: &[SET_2, "ROLLBACK"],
        after: &[READ, READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered COMMIT: a failure in the block opened, undone",
        before: &["BEGIN"],
        ahead: &["COMMIT"],
        statements: &[SET_LOCAL_2, "BEGIN", "SAVEPOINT s", "select 1/0"],
        after: &["ROLLBACK TO s", READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered statement of an open block: transaction value, BEGIN",
        before: &["BEGIN"],
        ahead: &["SELECT 1"],
        statements: &[SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered BEGIN: transaction value",
        before: &[],
        ahead: &["BEGIN"],
        statements: &[SET_LOCAL_2],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered BEGIN: transaction value, BEGIN",
        before: &[],
        ahead: &["BEGIN"],
        statements: &[SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
    },
    Case {
        label: "behind an unanswered read outside a block: transaction value, BEGIN",
        before: &[],
        ahead: &["SELECT 1"],
        statements: &[SET_LOCAL_2, "BEGIN"],
        after: &[READ, READ, "COMMIT", READ],
        last: TENANT_1,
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
            steps_answer_assert(&ctx, &label, &script(form, case)?, case.last).await?;
        }
    }
    Ok(())
}

/// A block opened behind a transaction-scoped value is keyed on that value
/// straight off the statements: its reads are served with no probe. So is
/// one whose value follows its `BEGIN` before that is answered, one a
/// second `BEGIN` is sent into, and one whose `BEGIN` follows a `COMMIT`
/// not yet answered.
#[tokio::test]
async fn test_block_opened_behind_a_setting_is_keyed_without_a_probe() -> Result<(), Error> {
    struct Shape {
        label: &'static str,
        before: &'static [&'static str],
        ahead: &'static [&'static str],
        statements: &'static [&'static str],
    }
    const fn shape(label: &'static str, statements: &'static [&'static str]) -> Shape {
        Shape {
            label,
            before: &[],
            ahead: &[],
            statements,
        }
    }
    let mut ctx = setup().await?;
    let shapes = [
        shape("SET LOCAL", &[SET_LOCAL_2, "BEGIN"]),
        shape("set_config", &[CALL_LOCAL_2, "BEGIN"]),
        shape(
            "behind an earlier block",
            &["BEGIN", "COMMIT", SET_LOCAL_2, "BEGIN"],
        ),
        shape("BEGIN ahead of the value", &["BEGIN", SET_LOCAL_2]),
        shape("second BEGIN", &["BEGIN", SET_LOCAL_2, "BEGIN"]),
        shape(
            "second BEGIN behind the first",
            &[SET_LOCAL_2, "BEGIN", "BEGIN"],
        ),
        Shape {
            label: "value behind an unanswered BEGIN",
            before: &[],
            ahead: &["BEGIN"],
            statements: &[SET_LOCAL_2],
        },
        Shape {
            label: "value behind an unanswered COMMIT and BEGIN",
            before: &["BEGIN"],
            ahead: &["COMMIT", "BEGIN"],
            statements: &[SET_LOCAL_2],
        },
        Shape {
            label: "BEGIN behind an unanswered COMMIT, the value in the same request",
            before: &["BEGIN"],
            ahead: &["COMMIT"],
            statements: &["BEGIN", SET_LOCAL_2],
        },
    ];
    for shape in &shapes {
        for form in FORMS {
            let mut client = WireClient::connect(ctx.cache_port).await?;
            let mut start = vec![
                query_step_build("SET app.tenant = '1'")?,
                query_step_build(READ)?,
            ];
            for sql in shape.before {
                start.push(query_step_build(sql)?);
            }
            assert_eq!(steps_run(&mut client, &start).await?[1], TENANT_1);

            let before = ctx.metrics().await?;
            let steps = [
                request_behind(form, shape.ahead, shape.statements)?,
                query_step_build(READ)?,
                query_step_build(READ)?,
                query_step_build("COMMIT")?,
                query_step_build(READ)?,
            ];
            let answers = steps_run(&mut client, &steps).await?;
            let delta = metrics_delta(&before, &ctx.metrics().await?);
            let label = format!("{} ({form:?})", shape.label);
            let reads = shape.ahead.len() + 1;
            assert_eq!(answers[reads..reads + 2], [TENANT_2, TENANT_2], "{label}");
            assert_eq!(answers[reads + 3], TENANT_1, "{label}");
            assert_eq!(delta.conn_settings_probes, 0, "{label}: no probe");
            assert_eq!(delta.queries_cache_hit, 3, "{label}: every read served");
        }
    }
    Ok(())
}

/// `SET TRANSACTION` ahead of `BEGIN` sets the level of the block it opens:
/// a serializable block's reads go to origin. Also when the request is
/// written behind a `COMMIT` not yet answered, where the proxy still reads
/// the block the `COMMIT` ends as open.
#[tokio::test]
async fn test_level_set_ahead_of_begin_is_the_blocks() -> Result<(), Error> {
    const AFTER: &[&str] = &[READ, READ, "SHOW transaction_isolation", "COMMIT", READ];
    let mut ctx = setup().await?;
    let cases = [
        Case {
            label: "outside a block",
            before: &[],
            ahead: &[],
            statements: &[SERIALIZABLE, "BEGIN"],
            after: AFTER,
            last: TENANT_1,
        },
        Case {
            label: "behind an unanswered COMMIT",
            before: &["BEGIN"],
            ahead: &["COMMIT"],
            statements: &[SERIALIZABLE, "BEGIN"],
            after: AFTER,
            last: TENANT_1,
        },
    ];
    for case in &cases {
        for form in FORMS {
            let label = format!("{} ({form:?})", case.label);
            let steps = script(form, case)?;
            let origin = steps_replay(ctx.dbs.origin.db_port(), &steps).await?;
            let shown = 2 + case.before.len() + case.ahead.len() + 3;
            assert_eq!(origin[shown], "TDCZ[serializable]", "{label}");

            let before = ctx.metrics().await?;
            let proxy = steps_replay(ctx.cache_port, &steps).await?;
            let delta = metrics_delta(&before, &ctx.metrics().await?);
            assert_eq!(proxy, origin, "{label}: the proxy answers as origin");
            assert_eq!(
                delta.txn_forward_isolation_strict, 2,
                "{label}: the block's reads are forwarded for its level"
            );
            assert_eq!(
                delta.queries_cache_hit, 2,
                "{label}: only the reads outside the block are served"
            );
        }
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
            let start = [
                query_step_build("SET app.tenant = '1'")?,
                query_step_build(READ)?,
            ];
            assert_eq!(steps_run(&mut client, &start).await?[1], TENANT_1);

            let before = ctx.metrics().await?;
            let steps = [
                request(form, statements)?,
                query_step_build(READ)?,
                query_step_build(READ)?,
            ];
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

/// `sql` as a simple Query the proxy cannot read: it ends in a LATIN1 byte,
/// which origin takes under that client encoding.
fn unreadable_step_build(sql: &str) -> Result<Step, Error> {
    let mut text = sql.as_bytes().to_vec();
    text.extend_from_slice(b" /* \xe9 */");
    Ok(vec![vec![query_bytes_message_build(&text)?]])
}

/// A block opened by a text the proxy cannot read holds whatever the text
/// set ahead of its `BEGIN`. What the block reads is not taken for the
/// session's value once the block is rolled back.
#[tokio::test]
async fn test_block_opened_by_an_unreadable_text_keeps_its_values_to_itself() -> Result<(), Error> {
    let ctx = setup().await?;
    let steps = vec![
        query_step_build("SET app.tenant = '1'")?,
        query_step_build(READ)?,
        query_step_build("SET client_encoding = 'LATIN1'")?,
        unreadable_step_build(&format!("{SET_LOCAL_2}; BEGIN"))?,
        query_step_build("SELECT current_setting('app.tenant')")?,
        query_step_build("ROLLBACK")?,
        query_step_build("SET client_encoding = 'UTF8'")?,
        query_step_build(READ)?,
        query_step_build(READ)?,
    ];
    let origin = steps_replay(ctx.dbs.origin.db_port(), &steps).await?;
    assert_eq!(origin[4], "TDCZ[2]", "the block holds the text's value");
    steps_answer_assert(&ctx, "unreadable opening", &steps, TENANT_1).await
}

/// The same for a setting the proxy first tracks inside that block, the
/// session's value having been set in a text it could not read either: the
/// value read there is the block's, and the session's is read after it.
#[tokio::test]
async fn test_setting_first_tracked_in_a_block_opened_unseen_is_the_blocks() -> Result<(), Error> {
    let ctx = setup().await?;
    let steps = vec![
        query_step_build("SET client_encoding = 'LATIN1'")?,
        unreadable_step_build("SET app.tenant = '1'")?,
        unreadable_step_build(&format!("{SET_LOCAL_2}; BEGIN"))?,
        query_step_build("SET LOCAL client_encoding = 'UTF8'")?,
        query_step_build(READ)?,
        query_step_build(READ)?,
        query_step_build("ROLLBACK")?,
        query_step_build("SET client_encoding = 'UTF8'")?,
        query_step_build(READ)?,
        query_step_build(READ)?,
    ];
    let origin = steps_replay(ctx.dbs.origin.db_port(), &steps).await?;
    assert_eq!(origin[5], TENANT_2, "the block holds the text's value");
    steps_answer_assert(&ctx, "setting first tracked in the block", &steps, TENANT_1).await
}
