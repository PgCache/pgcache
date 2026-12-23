//! Differential harness for the extended query protocol (PGC-475): replay a
//! script of client messages against origin and against the proxy, and
//! require the proxy to answer as origin does, to send nothing before a Flush
//! or Sync asks for it, and to leave origin's backend at rest whenever the
//! client is at ReadyForQuery.
//!
//! The suite's proxy runs with its read-after-write gate off, and so do most
//! tests here. The tests named for a write run with it on: the client shapes
//! behind a write, and generated scripts that write.
//!
//! - `PGCACHE_DIFFERENTIAL_SCRIPT` replays one script in the text form of
//!   [`script`], as a report prints it, with the gate off and with it on.
//! - `PGCACHE_DIFFERENTIAL_COUNT` sets how many generated scripts each
//!   generated test replays, `PGCACHE_DIFFERENTIAL_SEED` the first seed.
//!
//! A failing test writes its report, grouped by how the replies differ with
//! the smallest script found for each way, under `CARGO_TARGET_TMPDIR`.

use std::io::Error;

use crate::generate::{CLIENT_SHAPES, SHAPE_HEADERS, script_generate};
use crate::report::{Finding, findings_report, report_path};
use crate::run::{Harness, ReadAfterWrite};
use crate::script::Script;

mod generate;
mod report;
mod run;
mod script;
#[path = "../util/mod.rs"]
mod util;

/// Generated scripts per generated test unless the environment says.
const GENERATED_COUNT: u64 = 60;

fn environment_number(name: &str) -> Option<u64> {
    std::env::var(name).ok()?.parse().ok()
}

/// Replay every labelled script and fail with a report if any diverged.
async fn scripts_check(
    test: &str,
    gate: ReadAfterWrite,
    scripts: Vec<(String, Script)>,
) -> Result<(), Error> {
    let mut harness = Harness::setup(gate).await?;
    let mut findings = Vec::new();
    for (label, script) in &scripts {
        if let Some(divergence) = harness.script_run(script).await? {
            findings.push(Finding {
                label: label.clone(),
                script: script.clone(),
                divergence,
            });
        }
    }
    if findings.is_empty() {
        return Ok(());
    }

    let report = findings_report(&mut harness, scripts.len(), &findings).await?;
    let path = report_path(test);
    if let Some(directory) = path.parent() {
        std::fs::create_dir_all(directory)?;
    }
    std::fs::write(&path, &report)?;
    panic!("{report}\nreport kept at {}", path.display());
}

async fn generated_check(test: &str, lane: u64) -> Result<(), Error> {
    let count = environment_number("PGCACHE_DIFFERENTIAL_COUNT").unwrap_or(GENERATED_COUNT);
    let first = environment_number("PGCACHE_DIFFERENTIAL_SEED").unwrap_or(0) + lane * count;
    let scripts = (first..first + count)
        .map(|seed| (format!("seed {seed}"), script_generate(seed)))
        .collect();
    scripts_check(test, ReadAfterWrite::Off, scripts).await
}

/// Every client shape under every header, with `lead` written ahead of its
/// flights.
fn client_shapes(lead: &str) -> Result<Vec<(String, Script)>, Error> {
    let mut scripts = Vec::new();
    for (label, flights) in CLIENT_SHAPES {
        for header in SHAPE_HEADERS {
            let script = format!("{header}: {lead}{flights}")
                .parse::<Script>()
                .map_err(Error::other)?;
            scripts.push((format!("{label} ({header})"), script));
        }
    }
    Ok(scripts)
}

/// The batch shapes of known clients, and sequences that diverged before.
#[tokio::test]
async fn test_client_shapes_answer_as_origin() -> Result<(), Error> {
    scripts_check("client_shapes", ReadAfterWrite::Off, client_shapes("")?).await
}

/// The long-portal shapes are written for the route they take: on a warm
/// run the cache stores the first rows of their results, answers pages from
/// them, and origin takes over the portals read past them (ADR-077).
#[tokio::test]
async fn test_long_portal_shapes_are_answered_from_kept_rows_then_by_origin() -> Result<(), Error> {
    let mut harness = Harness::setup(ReadAfterWrite::Off).await?;
    let before = harness.kept_portals().await?;
    let mut shapes = 0;
    for (label, flights) in CLIENT_SHAPES
        .iter()
        .filter(|(label, _)| label.starts_with("long "))
    {
        let script = format!("warm x1: {flights}")
            .parse::<Script>()
            .map_err(Error::other)?;
        if let Some(divergence) = harness.script_run(&script).await? {
            panic!("{label}: {divergence}\n{script}");
        }
        shapes += 1;
    }
    let after = harness.kept_portals().await?;
    // A shape whose read arrives while its entry is still loading goes to
    // origin whole, so not every one is stored in part on every run.
    assert!(
        after.partial - before.partial >= shapes / 2,
        "few results were stored in part: {before:?} to {after:?} over {shapes} shapes"
    );
    assert!(
        after.pages > before.pages,
        "no page was answered from kept rows: {before:?} to {after:?}"
    );
    assert!(
        after.handovers > before.handovers,
        "origin took over no portal: {before:?} to {after:?}"
    );
    Ok(())
}

/// The client shapes once a write on the connection is answered: the gate's
/// probe is in flight, or answered, as the shape arrives.
#[tokio::test]
async fn test_client_shapes_after_a_write_answer_as_origin() -> Result<(), Error> {
    let scripts = client_shapes("Q:W1:1 | ")?;
    scripts_check("client_shapes_after_a_write", ReadAfterWrite::On, scripts).await
}

/// The client shapes in one write with a write ahead of them: the gate's
/// probe waits for the shape's first group to be answered.
#[tokio::test]
async fn test_client_shapes_pipelined_behind_a_write_answer_as_origin() -> Result<(), Error> {
    let scripts = client_shapes("Q:W1:1 + ")?;
    scripts_check(
        "client_shapes_pipelined_behind_a_write",
        ReadAfterWrite::On,
        scripts,
    )
    .await
}

/// Generated scripts that write, with the gate on. A script that writes
/// nothing runs the same with the gate on as off.
#[tokio::test]
async fn test_generated_scripts_that_write_answer_as_origin() -> Result<(), Error> {
    let count = environment_number("PGCACHE_DIFFERENTIAL_COUNT").unwrap_or(GENERATED_COUNT);
    let first = environment_number("PGCACHE_DIFFERENTIAL_SEED").unwrap_or(0);
    let scripts = (first..)
        .map(|seed| (format!("seed {seed}"), script_generate(seed)))
        .filter(|(_, script)| script.writes())
        .take(usize::try_from(count).map_err(Error::other)?)
        .collect();
    scripts_check("generated_that_write", ReadAfterWrite::On, scripts).await
}

#[tokio::test]
async fn test_generated_scripts_answer_as_origin_lane_0() -> Result<(), Error> {
    generated_check("generated_lane_0", 0).await
}

#[tokio::test]
async fn test_generated_scripts_answer_as_origin_lane_1() -> Result<(), Error> {
    generated_check("generated_lane_1", 1).await
}

#[tokio::test]
async fn test_generated_scripts_answer_as_origin_lane_2() -> Result<(), Error> {
    generated_check("generated_lane_2", 2).await
}

#[tokio::test]
async fn test_generated_scripts_answer_as_origin_lane_3() -> Result<(), Error> {
    generated_check("generated_lane_3", 3).await
}

/// One script from the environment, for replaying a line of a report.
#[tokio::test]
async fn test_script_from_environment_answers_as_origin() -> Result<(), Error> {
    let Ok(text) = std::env::var("PGCACHE_DIFFERENTIAL_SCRIPT") else {
        return Ok(());
    };
    let script = text.parse::<Script>().map_err(Error::other)?;
    for (test, gate) in [
        ("script", ReadAfterWrite::Off),
        ("script_read_after_write", ReadAfterWrite::On),
    ] {
        let scripts = vec![("from the environment".to_owned(), script.clone())];
        scripts_check(test, gate, scripts).await?;
    }
    Ok(())
}
