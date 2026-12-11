//! Differential harness for the extended query protocol (PGC-475): replay a
//! script of client messages against origin and against the proxy, and
//! require the proxy to answer as origin does, to send nothing before a Flush
//! or Sync asks for it, and to leave origin's backend at rest whenever the
//! client is at ReadyForQuery.
//!
//! - `PGCACHE_DIFFERENTIAL_SCRIPT` replays one script in the text form of
//!   [`script`], as a report prints it.
//! - `PGCACHE_DIFFERENTIAL_COUNT` sets how many generated scripts each
//!   generated test replays, `PGCACHE_DIFFERENTIAL_SEED` the first seed.
//!
//! A failing test writes its report, grouped by how the replies differ with
//! the smallest script found for each way, under `CARGO_TARGET_TMPDIR`.

use std::io::Error;

use crate::generate::{CLIENT_SHAPES, SHAPE_HEADERS, script_generate};
use crate::report::{Finding, findings_report, report_path};
use crate::run::Harness;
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
async fn scripts_check(test: &str, scripts: Vec<(String, Script)>) -> Result<(), Error> {
    let mut harness = Harness::setup().await?;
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
    scripts_check(test, scripts).await
}

/// The batch shapes of known clients, and sequences that diverged before.
#[tokio::test]
async fn test_client_shapes_answer_as_origin() -> Result<(), Error> {
    let mut scripts = Vec::new();
    for (label, flights) in CLIENT_SHAPES {
        for header in SHAPE_HEADERS {
            let script = format!("{header}: {flights}")
                .parse::<Script>()
                .map_err(Error::other)?;
            scripts.push((format!("{label} ({header})"), script));
        }
    }
    scripts_check("client_shapes", scripts).await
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
    scripts_check("script", vec![("from the environment".to_owned(), script)]).await
}
