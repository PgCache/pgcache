//! Scripts replayed over the raw wire, on origin and through the proxy, so
//! the two can be compared answer for answer.
//!
//! A response is written as its message tags, the SQLSTATE of its error and
//! the first column of its rows: `TDDCZ[1,3]` is a RowDescription, two
//! DataRows holding `1` and `3`, CommandComplete, ReadyForQuery.

use std::io::Error;

use super::context::TestContext;
use super::wire::{WireClient, WireResponse, query_message_build};

/// One request: the messages up to a Sync, or one simple Query.
pub(crate) type Request = Vec<Vec<u8>>;

/// Requests the client writes before it reads the reply to any of them.
pub(crate) type Step = Vec<Request>;

/// A step of one request: `sql` as a simple Query.
pub(crate) fn query_step_build(sql: &str) -> Result<Step, Error> {
    Ok(vec![vec![query_message_build(sql)?]])
}

/// A response in the text form above.
pub(crate) fn response_render(response: &WireResponse) -> String {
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

/// Run `steps` on `client`, each step in one write; one rendered response
/// per request.
pub(crate) async fn steps_run(
    client: &mut WireClient,
    steps: &[Step],
) -> Result<Vec<String>, Error> {
    let mut out = Vec::new();
    for requests in steps {
        client.messages_write(&requests.concat()).await?;
        for _ in requests {
            out.push(response_render(&client.response_read().await?));
        }
    }
    Ok(out)
}

/// Run `steps` on a new connection to `port`.
pub(crate) async fn steps_replay(port: u16, steps: &[Step]) -> Result<Vec<String>, Error> {
    let mut client = WireClient::connect(port).await?;
    steps_run(&mut client, steps).await
}

/// Replay `steps` against origin and through the proxy, and check the two
/// agree and that the last response is `last`.
pub(crate) async fn steps_answer_assert(
    ctx: &TestContext,
    label: &str,
    steps: &[Step],
    last: &str,
) -> Result<(), Error> {
    let origin = steps_replay(ctx.dbs.origin.db_port(), steps).await?;
    let proxy = steps_replay(ctx.cache_port, steps).await?;
    assert_eq!(proxy, origin, "{label}: the proxy answers as origin");
    assert_eq!(origin.last().map(String::as_str), Some(last), "{label}");
    Ok(())
}
