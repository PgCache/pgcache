//! Reducing a diverging script to a small one, and reporting what diverged
//! grouped by how.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Error;
use std::path::PathBuf;

use crate::run::{Divergence, Harness};
use crate::script::Script;

/// Replays one diverging script may spend on getting smaller.
const SHRINK_RUNS: usize = 60;

/// A script the proxy answered differently from origin.
pub(crate) struct Finding {
    pub(crate) label: String,
    pub(crate) script: Script,
    pub(crate) divergence: Divergence,
}

/// Every script one step smaller than `script`: fewer passes, no warm-up, a
/// group, a message or a pipelined write less.
fn script_reductions(script: &Script) -> Vec<Script> {
    let mut smaller = Vec::new();
    if script.passes > 1 {
        smaller.push(Script {
            passes: 1,
            ..script.clone()
        });
        smaller.push(Script {
            passes: script.passes - 1,
            ..script.clone()
        });
    }
    if script.warm {
        smaller.push(Script {
            warm: false,
            ..script.clone()
        });
    }

    // Whole groups: the flights up to and including the one that ends a group.
    let mut start = 0;
    for (index, flight) in script.flights.iter().enumerate() {
        if flight.messages.iter().any(|message| message.ends_group()) {
            let mut without = script.clone();
            without.flights.drain(start..=index);
            smaller.push(without);
            start = index + 1;
        }
    }
    for (flight_index, flight) in script.flights.iter().enumerate() {
        for (message_index, message) in flight.messages.iter().enumerate() {
            if message.ends_group() {
                continue;
            }
            let mut without = script.clone();
            without.flights[flight_index].messages.remove(message_index);
            smaller.push(without);
        }
        if flight.pipelined {
            let mut waited = script.clone();
            waited.flights[flight_index].pipelined = false;
            smaller.push(waited);
        }
    }
    smaller
        .into_iter()
        .map(Script::normalized)
        .filter(|candidate| candidate != script && !candidate.flights.is_empty())
        .collect()
}

/// The smallest script found that still diverges the same way, with its
/// divergence. A divergence that depends on timing may not shrink at all.
pub(crate) async fn finding_shrink(
    harness: &mut Harness,
    finding: &Finding,
) -> Result<(Script, Divergence), Error> {
    let mut smallest = (finding.script.clone(), finding.divergence.clone());
    let mut runs = 0;
    'shrinking: loop {
        for candidate in script_reductions(&smallest.0) {
            if runs == SHRINK_RUNS {
                break 'shrinking;
            }
            runs += 1;
            // A candidate origin cannot judge is not a smaller reproduction.
            if let Ok(Some(divergence)) = harness.script_run(&candidate).await
                && divergence.signature() == finding.divergence.signature()
            {
                smallest = (candidate, divergence);
                continue 'shrinking;
            }
        }
        break;
    }
    Ok(smallest)
}

/// The findings grouped by signature, each group with its smallest script.
pub(crate) async fn findings_report(
    harness: &mut Harness,
    scripts_run: usize,
    findings: &[Finding],
) -> Result<String, Error> {
    let mut by_signature: BTreeMap<String, Vec<&Finding>> = BTreeMap::new();
    for finding in findings {
        by_signature
            .entry(finding.divergence.signature())
            .or_default()
            .push(finding);
    }

    let mut report = String::new();
    let _ = writeln!(
        report,
        "{} of {scripts_run} scripts diverged from origin, in {} ways",
        findings.len(),
        by_signature.len()
    );
    for (signature, group) in &by_signature {
        let _ = writeln!(report, "\n## {signature} ({} scripts)", group.len());
        if let Some(first) = group.first() {
            let (script, divergence) = finding_shrink(harness, first).await?;
            let _ = writeln!(report, "smallest: {script}\n          {divergence}");
        }
        for finding in group {
            let _ = writeln!(
                report,
                "- {}: {}\n  {}",
                finding.label, finding.script, finding.divergence
            );
        }
    }
    Ok(report)
}

/// Where a test's report is kept after the run.
pub(crate) fn report_path(test: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("protocol_differential")
        .join(format!("{test}.txt"))
}
