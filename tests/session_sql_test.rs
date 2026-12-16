//! SQL that names prepared statements and portals (PGC-473).
//!
//! `DEALLOCATE`, `DISCARD ALL`, `EXECUTE`, `PREPARE`, `FETCH`, `MOVE` and
//! `CLOSE` reach by name what a Parse or a Bind made. The proxy keeps its
//! own account of those, and holds some that origin does not: a statement it
//! accepted for a cached read, a portal the cache ran. Each script here is
//! replayed against origin and through the proxy, and the two must answer
//! alike.
//!
//! A response is written as its message tags, the SQLSTATE of its error and
//! the first column of its rows: `2DCZ[one]` is BindComplete, a DataRow
//! holding `one`, CommandComplete, ReadyForQuery.

#![cfg(feature = "fault-injection")]

use std::io::Error;

use crate::util::{
    TestContext, WireClient, WireResponse, bind_message_build, bind_portal_message_build,
    close_message_build, describe_message_build, execute_message_build,
    execute_portal_message_build, parse_message_build, query_message_build, sync_message_build,
};

mod util;

const RAW_ON: (&str, &str) = ("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "0");
const READ: &str = "select name from ss_items where id = $1";

/// One request: the messages up to a Sync, or one simple Query.
type Request = Vec<Vec<u8>>;

/// Requests the client writes before it reads the reply to any of them.
type Step = Vec<Request>;

fn step(request: Request) -> Step {
    vec![request]
}

fn query(sql: &str) -> Result<Request, Error> {
    Ok(vec![query_message_build(sql)?])
}

fn parse(name: &str) -> Result<Vec<u8>, Error> {
    parse_message_build(name, READ, &[23])
}

/// Parse `READ` as the statement called `name`.
fn prepare(name: &str) -> Result<Request, Error> {
    Ok(vec![parse(name)?, sync_message_build()?])
}

/// Parse and describe it, which origin answers and the proxy remembers.
fn prepare_described(name: &str) -> Result<Request, Error> {
    Ok(vec![
        parse(name)?,
        describe_message_build(b'S', name)?,
        sync_message_build()?,
    ])
}

fn close(name: &str) -> Result<Request, Error> {
    Ok(vec![
        close_message_build(b'S', name)?,
        sync_message_build()?,
    ])
}

/// Bind the statement called `name` to row 1 and run it.
fn run(name: &str) -> Result<Request, Error> {
    Ok(vec![
        bind_message_build(name, &[], &[b"1"], &[])?,
        execute_message_build()?,
        sync_message_build()?,
    ])
}

/// Run `sql` through Parse, Bind and Execute of the unnamed statement.
fn extended(sql: &str) -> Result<Request, Error> {
    Ok(vec![
        parse_message_build("", sql, &[])?,
        bind_message_build("", &[], &[], &[])?,
        execute_message_build()?,
        sync_message_build()?,
    ])
}

/// Bind `s1` to row 1 as the portal `p1` and run it, to its end or for
/// `max_rows` rows.
fn portal_run(max_rows: u32) -> Result<Request, Error> {
    Ok(vec![
        bind_portal_message_build("p1", "s1", &[], &[b"1"], &[])?,
        execute_portal_message_build("p1", max_rows)?,
        sync_message_build()?,
    ])
}

fn portal_execute() -> Result<Request, Error> {
    Ok(vec![
        execute_portal_message_build("p1", 0)?,
        sync_message_build()?,
    ])
}

/// A statement called `s1` that exists for the client and that origin does
/// not hold when the proxy is in between: origin describes it, the client
/// closes it, and the Parse that follows is one the proxy answers itself.
fn proxy_held() -> Result<Vec<Step>, Error> {
    Ok(vec![
        step(prepare_described("s1")?),
        step(close("s1")?),
        step(prepare("s1")?),
    ])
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

/// Replay `steps` on a new connection to `port`.
async fn replay(port: u16, steps: &[Step]) -> Result<Vec<String>, Error> {
    let mut client = WireClient::connect(port).await?;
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

struct Case {
    label: &'static str,
    steps: Vec<Step>,
    /// What origin answers, one entry per request.
    expected: &'static [&'static str],
}

fn case(label: &'static str, steps: Vec<Step>, expected: &'static [&'static str]) -> Case {
    Case {
        label,
        steps,
        expected,
    }
}

/// A context whose cache holds `READ` for row 1.
async fn context() -> Result<TestContext, Error> {
    let mut ctx = TestContext::setup_fault(&[RAW_ON]).await?;
    ctx.query("CREATE TABLE ss_items (id int primary key, name text)", &[])
        .await?;
    ctx.simple_query("INSERT INTO ss_items VALUES (1, 'one'), (2, 'two')")
        .await?;
    ctx.cache_settle().await?;
    let mut warm = WireClient::connect(ctx.cache_port).await?;
    for _ in 0..3 {
        let mut request = vec![parse("")?];
        request.extend(run("")?);
        warm.messages_send(&request).await?;
        ctx.cache_settle().await?;
    }
    Ok(ctx)
}

/// Replay every case against origin and through the proxy: origin answers
/// as the case expects, and the proxy as origin does.
async fn cases_assert(ctx: &TestContext, cases: &[Case]) -> Result<(), Error> {
    let mut failures = Vec::new();
    for case in cases {
        let origin = replay(ctx.dbs.origin.db_port(), &case.steps).await?;
        let proxy = replay(ctx.cache_port, &case.steps).await?;
        if origin != case.expected {
            failures.push(format!(
                "{}: origin answered {origin:?}, expected {:?}",
                case.label, case.expected
            ));
        }
        if proxy != origin {
            failures.push(format!(
                "{}: origin answered {origin:?}, the proxy {proxy:?}",
                case.label
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// A statement SQL closes is gone for the protocol too, whether origin held
/// it or only the proxy did, and its name is free again.
#[tokio::test]
async fn test_statement_sql_closes_is_closed_for_the_protocol() -> Result<(), Error> {
    let ctx = context().await?;
    let mut cases = Vec::new();

    let mut steps = proxy_held()?;
    steps.extend([step(query("deallocate s1")?), step(prepare("s1")?)]);
    cases.push(case(
        "deallocate of a statement only the proxy holds",
        steps,
        &["1tTZ", "3Z", "1Z", "CZ", "1Z"],
    ));

    for (label, sql, expected) in [
        (
            "bind after deallocate",
            "deallocate s1",
            &["1Z", "2DCZ[one]", "CZ", "EZ(26000)"],
        ),
        (
            "bind after deallocate prepare",
            "deallocate prepare s1",
            &["1Z", "2DCZ[one]", "CZ", "EZ(26000)"],
        ),
        (
            "bind after deallocate of the name in upper case",
            "DEALLOCATE S1",
            &["1Z", "2DCZ[one]", "CZ", "EZ(26000)"],
        ),
        (
            "bind after deallocate all",
            "deallocate all",
            &["1Z", "2DCZ[one]", "CZ", "EZ(26000)"],
        ),
        (
            "bind after discard all",
            "discard all",
            &["1Z", "2DCZ[one]", "CZ", "EZ(26000)"],
        ),
    ] {
        cases.push(case(
            label,
            vec![
                step(prepare("s1")?),
                step(run("s1")?),
                step(query(sql)?),
                step(run("s1")?),
            ],
            expected,
        ));
    }
    cases.push(case(
        "bind after deallocate sent as parse, bind and execute",
        vec![
            step(prepare("s1")?),
            step(run("s1")?),
            step(extended("deallocate s1")?),
            step(run("s1")?),
        ],
        &["1Z", "2DCZ[one]", "12CZ", "EZ(26000)"],
    ));
    cases.push(case(
        "bind after deallocate all sent as parse, bind and execute",
        vec![
            step(prepare("s1")?),
            step(run("s1")?),
            step(extended("deallocate all")?),
            step(run("s1")?),
        ],
        &["1Z", "2DCZ[one]", "12CZ", "EZ(26000)"],
    ));

    let mut steps = proxy_held()?;
    steps.extend([
        step(query("discard all")?),
        step(prepare("s1")?),
        step(run("s1")?),
    ]);
    cases.push(case(
        "discard all with a statement only the proxy holds, then the name again",
        steps,
        &["1tTZ", "3Z", "1Z", "CZ", "1Z", "2DCZ[one]"],
    ));

    cases.push(case(
        "deallocate of another name leaves the statement",
        vec![
            step(prepare("s1")?),
            step(query("deallocate \"S1\"")?),
            step(query("deallocate s2")?),
            step(run("s1")?),
        ],
        &["1Z", "EZ(26000)", "EZ(26000)", "2DCZ[one]"],
    ));
    cases.push(case(
        "deallocate refused in a failed block leaves the statement",
        vec![
            step(prepare("s1")?),
            step(query("begin")?),
            step(query("select 1/0")?),
            step(query("deallocate s1")?),
            step(query("rollback")?),
            step(run("s1")?),
        ],
        &["1Z", "CZ", "EZ(22012)", "EZ(25P02)", "CZ", "2DCZ[one]"],
    ));
    cases.push(case(
        "a statement closed twice",
        vec![
            step(prepare("s1")?),
            step(query("deallocate s1")?),
            step(query("deallocate s1")?),
            step(close("s1")?),
            step(prepare("s1")?),
            step(run("s1")?),
        ],
        &["1Z", "CZ", "EZ(26000)", "3Z", "1Z", "2DCZ[one]"],
    ));

    cases_assert(&ctx, &cases).await
}

/// A request written behind a `DEALLOCATE` the client has not read the
/// answer to waits for it, as it does behind a Close.
#[tokio::test]
async fn test_request_written_behind_a_deallocate_waits_for_origin() -> Result<(), Error> {
    let ctx = context().await?;
    let mut cases = Vec::new();

    for (label, sql, expected) in [
        (
            "bind pipelined behind deallocate",
            "deallocate s1",
            &["1Z", "2DCZ[one]", "CZ", "EZ(26000)"],
        ),
        (
            "bind pipelined behind deallocate all",
            "deallocate all",
            &["1Z", "2DCZ[one]", "CZ", "EZ(26000)"],
        ),
        (
            "bind pipelined behind discard all",
            "discard all",
            &["1Z", "2DCZ[one]", "CZ", "EZ(26000)"],
        ),
    ] {
        cases.push(case(
            label,
            vec![
                step(prepare("s1")?),
                step(run("s1")?),
                vec![query(sql)?, run("s1")?],
            ],
            expected,
        ));
    }
    cases.push(case(
        "bind pipelined behind a deallocate origin refuses",
        vec![
            step(prepare("s1")?),
            step(run("s1")?),
            vec![query("deallocate s2")?, run("s1")?],
        ],
        &["1Z", "2DCZ[one]", "EZ(26000)", "2DCZ[one]"],
    ));
    cases.push(case(
        "parse of the name pipelined behind deallocate all",
        vec![
            step(prepare("s1")?),
            vec![query("deallocate all")?, prepare("s1")?, run("s1")?],
        ],
        &["1Z", "CZ", "1Z", "2DCZ[one]"],
    ));
    let mut steps = proxy_held()?;
    steps.push(vec![query("deallocate s1")?, prepare("s1")?, run("s1")?]);
    cases.push(case(
        "parse pipelined behind deallocate of a statement only the proxy holds",
        steps,
        &["1tTZ", "3Z", "1Z", "CZ", "1Z", "2DCZ[one]"],
    ));
    cases.push(case(
        "deallocate all ahead of a parse in one request",
        vec![
            step(prepare("s1")?),
            step(vec![
                parse_message_build("", "deallocate all", &[])?,
                bind_message_build("", &[], &[], &[])?,
                execute_message_build()?,
                parse("s2")?,
                sync_message_build()?,
            ]),
            step(run("s2")?),
            step(run("s1")?),
        ],
        &["1Z", "12C1Z", "2DCZ[one]", "EZ(26000)"],
    ));

    cases_assert(&ctx, &cases).await
}

/// SQL that runs a statement only the proxy holds finds it on origin.
#[tokio::test]
async fn test_statement_only_the_proxy_holds_is_on_origin_for_sql_that_runs_it() -> Result<(), Error>
{
    let ctx = context().await?;
    let mut cases = Vec::new();

    for (label, sql, expected) in [
        (
            "execute",
            "execute s1(1)",
            &["1tTZ", "3Z", "1Z", "TDCZ[one]"],
        ),
        (
            "explain execute",
            "explain (costs off) execute s1(1)",
            &[
                "1tTZ",
                "3Z",
                "1Z",
                "TDDCZ[Index Scan using ss_items_pkey on ss_items,  Index Cond: (id = 1)]",
            ],
        ),
        (
            "create table as execute",
            "create temp table ss_copy as execute s1(1)",
            &["1tTZ", "3Z", "1Z", "CZ"],
        ),
    ] {
        let mut steps = proxy_held()?;
        steps.push(step(query(sql)?));
        cases.push(case(label, steps, expected));
    }
    let mut steps = proxy_held()?;
    steps.push(step(extended("execute s1(1)")?));
    cases.push(case(
        "execute sent as parse, bind and execute",
        steps,
        &["1tTZ", "3Z", "1Z", "12DCZ[one]"],
    ));

    cases.push(case(
        "execute of a statement origin holds",
        vec![
            step(prepare("s1")?),
            step(run("s1")?),
            step(query("execute s1(1)")?),
        ],
        &["1Z", "2DCZ[one]", "TDCZ[one]"],
    ));
    cases.push(case(
        "execute of a name nothing has",
        vec![step(query("execute s1(1)")?), step(query("select 1")?)],
        &["EZ(26000)", "TDCZ[1]"],
    ));

    cases_assert(&ctx, &cases).await
}

/// A name `PREPARE` took is taken for a Parse, and a name a Parse took is
/// taken for `PREPARE`, whichever of the two the proxy answered.
#[tokio::test]
async fn test_prepare_and_parse_share_their_names() -> Result<(), Error> {
    let ctx = context().await?;
    let mut cases = Vec::new();

    cases.push(case(
        "parse of a name prepare took",
        vec![
            step(query("prepare s1 as select 1")?),
            step(prepare("s1")?),
            step(run("s1")?),
        ],
        &["CZ", "EZ(42P05)", "EZ(08P01)"],
    ));
    cases.push(case(
        "parse the proxy could answer, of a name prepare took",
        vec![
            step(prepare_described("s1")?),
            step(close("s1")?),
            step(query("prepare s1 as select 1")?),
            step(prepare("s1")?),
            step(run("s1")?),
        ],
        &["1tTZ", "3Z", "CZ", "EZ(42P05)", "EZ(08P01)"],
    ));
    let mut steps = proxy_held()?;
    steps.extend([step(query("prepare s1 as select 1")?), step(run("s1")?)]);
    cases.push(case(
        "prepare of a name a statement only the proxy holds has",
        steps,
        &["1tTZ", "3Z", "1Z", "EZ(42P05)", "2DCZ[one]"],
    ));
    cases.push(case(
        "name free again once the prepared statement is deallocated",
        vec![
            step(prepare_described("s1")?),
            step(close("s1")?),
            step(query("prepare s1 as select 1")?),
            step(query("deallocate s1")?),
            step(prepare("s1")?),
            step(run("s1")?),
        ],
        &["1tTZ", "3Z", "CZ", "CZ", "1Z", "2DCZ[one]"],
    ));
    cases.push(case(
        "name free again once the prepared statement is closed",
        vec![
            step(prepare_described("s1")?),
            step(close("s1")?),
            step(query("prepare s1 as select 1")?),
            step(close("s1")?),
            step(prepare("s1")?),
            step(run("s1")?),
        ],
        &["1tTZ", "3Z", "CZ", "3Z", "1Z", "2DCZ[one]"],
    ));
    cases.push(case(
        "name free after a prepare origin refused",
        vec![
            step(prepare_described("s1")?),
            step(close("s1")?),
            step(query("prepare s1 as select missing from ss_items")?),
            step(prepare("s1")?),
            step(run("s1")?),
        ],
        &["1tTZ", "3Z", "EZ(42703)", "1Z", "2DCZ[one]"],
    ));

    cases_assert(&ctx, &cases).await
}

/// SQL that fetches from or closes a portal finds one the cache ran on
/// origin, and a portal SQL closes is closed for the protocol too.
#[tokio::test]
async fn test_portal_the_cache_ran_is_on_origin_for_sql_that_names_it() -> Result<(), Error> {
    let ctx = context().await?;
    let mut cases = Vec::new();
    let in_block = |rest: Vec<Step>| -> Result<Vec<Step>, Error> {
        let mut steps = vec![step(query("begin")?), step(prepare("s1")?)];
        steps.extend(rest);
        steps.push(step(query("rollback")?));
        Ok(steps)
    };

    for (label, sql, expected) in [
        (
            "close",
            "close p1",
            &["CZ", "1Z", "2DCZ[one]", "CZ", "EZ(34000)", "CZ"],
        ),
        (
            "close all",
            "close all",
            &["CZ", "1Z", "2DCZ[one]", "CZ", "EZ(34000)", "CZ"],
        ),
        (
            "fetch",
            "fetch 1 from p1",
            &["CZ", "1Z", "2DCZ[one]", "TCZ", "CZ", "CZ"],
        ),
        (
            "move",
            "move 1 from p1",
            &["CZ", "1Z", "2DCZ[one]", "CZ", "CZ", "CZ"],
        ),
    ] {
        cases.push(case(
            label,
            in_block(vec![
                step(portal_run(0)?),
                step(query(sql)?),
                step(portal_execute()?),
            ])?,
            expected,
        ));
    }
    cases.push(case(
        "close sent as parse, bind and execute",
        in_block(vec![
            step(portal_run(0)?),
            step(extended("close p1")?),
            step(portal_execute()?),
        ])?,
        &["CZ", "1Z", "2DCZ[one]", "12CZ", "EZ(34000)", "CZ"],
    ));
    cases.push(case(
        "fetch sent as parse, bind and execute",
        in_block(vec![
            step(portal_run(0)?),
            step(extended("fetch 1 from p1")?),
        ])?,
        &["CZ", "1Z", "2DCZ[one]", "12CZ", "CZ"],
    ));
    cases.push(case(
        "close of a portal origin stopped part way",
        in_block(vec![
            step(portal_run(1)?),
            step(query("close p1")?),
            step(portal_execute()?),
        ])?,
        &["CZ", "1Z", "2DsZ[one]", "CZ", "EZ(34000)", "CZ"],
    ));
    cases.push(case(
        "fetch from a portal bound and not run",
        in_block(vec![
            step(vec![
                bind_portal_message_build("p1", "s1", &[], &[b"1"], &[])?,
                sync_message_build()?,
            ]),
            step(query("fetch 1 from p1")?),
        ])?,
        &["CZ", "1Z", "2Z", "TDCZ[one]", "CZ"],
    ));
    cases.push(case(
        "bind to a name declare cursor took",
        in_block(vec![
            step(query("declare p1 cursor for select 2")?),
            step(portal_run(0)?),
        ])?,
        &["CZ", "1Z", "CZ", "EZ(42P03)", "CZ"],
    ));

    cases_assert(&ctx, &cases).await
}

/// SQL sent as Parse, Bind and Execute behind the end of the transaction a
/// portal was bound in finds no portal, though the cache ran it and the
/// proxy has yet to read that the transaction ended (PGC-694).
#[tokio::test]
async fn test_portal_the_cache_ran_is_gone_for_sql_behind_its_transactions_end() -> Result<(), Error>
{
    let ctx = context().await?;
    let mut cases = Vec::new();

    for (label, end, sql) in [
        ("fetch behind commit", "commit", "fetch 1 from p1"),
        ("fetch behind rollback", "rollback", "fetch 1 from p1"),
        ("close behind commit", "commit", "close p1"),
    ] {
        cases.push(case(
            label,
            vec![
                step(query("begin")?),
                step(prepare("s1")?),
                step(portal_run(0)?),
                vec![query(end)?, extended(sql)?],
            ],
            &["CZ", "1Z", "2DCZ[one]", "CZ", "12EZ(34000)"],
        ));
    }

    cases_assert(&ctx, &cases).await
}

/// A statement only the proxy holds whose table is gone cannot be brought
/// to origin: the `DEALLOCATE` is origin's to refuse, the proxy's own
/// failure reaches nobody, and the connection goes on.
#[tokio::test]
async fn test_statement_origin_refuses_to_take_leaves_the_connection_usable() -> Result<(), Error> {
    let mut ctx = context().await?;
    ctx.query("CREATE TABLE ss_gone (id int primary key)", &[])
        .await?;
    const GONE: &str = "select id from ss_gone where id = $1";
    let gone_prepare = |described: bool| -> Result<Request, Error> {
        let mut request = vec![parse_message_build("s1", GONE, &[23])?];
        if described {
            request.push(describe_message_build(b'S', "s1")?);
        }
        request.push(sync_message_build()?);
        Ok(request)
    };

    let mut client = WireClient::connect(ctx.cache_port).await?;
    for _ in 0..3 {
        let mut request = vec![parse_message_build("", GONE, &[23])?];
        request.extend(run("")?);
        client.messages_send(&request).await?;
        ctx.cache_settle().await?;
    }
    assert_eq!(
        rendered(&client.messages_send(&gone_prepare(true)?).await?),
        "1tTZ"
    );
    assert_eq!(rendered(&client.messages_send(&close("s1")?).await?), "3Z");
    assert_eq!(
        rendered(&client.messages_send(&gone_prepare(false)?).await?),
        "1Z"
    );
    ctx.query("DROP TABLE ss_gone", &[]).await?;

    assert_eq!(
        rendered(&client.messages_send(&query("deallocate s1")?).await?),
        "EZ(26000)"
    );
    assert_eq!(
        rendered(&client.messages_send(&query("select 7")?).await?),
        "TDCZ[7]"
    );
    let mut request = vec![parse("")?];
    request.extend(run("")?);
    assert_eq!(
        rendered(&client.messages_send(&request).await?),
        "12DCZ[one]"
    );
    Ok(())
}
