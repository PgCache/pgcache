//! Report assembly: aggregate the analyzed statements into the `check` and
//! `hitrate` reports.

use std::collections::{HashMap, HashSet};

use pgcache_lib::query::write::WriteClass;
use pgcache_lib::query::{Fingerprint, ShapeKey};

use crate::catalog_synth::SynthesisStats;
use crate::classify::{AnalyzedStatement, ParseOutcome, PassthroughReason, Verdict};
use crate::hitrate::{HitrateStats, ReplayConfig};
use crate::input::TraceFormat;

use super::{
    AssumptionInputs, BucketAggregate, CheckReport, HitrateReport, ReasonAggregate,
    StatementVerdict, TableWrites,
};

fn assumptions_build(inputs: &AssumptionInputs<'_>) -> Vec<String> {
    let synth = inputs.synth;
    let mut out = vec![
        "all tables assumed to have a primary key".to_owned(),
        "all relations assumed to be tables (views not detectable without schema)".to_owned(),
        "all unqualified names assumed in schema public".to_owned(),
        "enum/composite types not detectable".to_owned(),
        "function volatility from a builtin PostgreSQL snapshot; unknown \
         (extension/user-defined) functions treated as non-immutable"
            .to_owned(),
    ];
    let counted = [
        (
            "unparseable 'Parameters:' details (statements analyzed as unparameterized)",
            inputs.parameter_details_dropped,
        ),
        (
            "columns attributed heuristically to the first FROM-order table",
            synth.heuristic_attributions,
        ),
        (
            "unqualified column references skipped (derived sources in scope)",
            synth.skipped_unqualified,
        ),
        (
            "column types inferred from literal comparisons",
            synth.inferred_columns,
        ),
        (
            "columns with conflicting literal evidence left as text",
            synth.conflicted_columns,
        ),
        (
            "logged parameter values with type OIDs inferred from value shape",
            inputs.inferred_parameters,
        ),
    ];
    out.extend(
        counted
            .iter()
            .filter(|(_, count)| *count > 0)
            .map(|(assumption, count)| format!("{assumption}: {count}")),
    );
    if inputs.format == TraceFormat::PgssCsv {
        out.push(
            "pg_stat_statements input is pre-normalized ($N): fingerprints are shape-level"
                .to_owned(),
        );
    }
    out
}

fn write_class_table(write_class: &WriteClass) -> String {
    let relation = match write_class {
        WriteClass::InsertRows(insert) => Some(&insert.relation),
        WriteClass::DeleteRows(delete) => Some(&delete.relation),
        WriteClass::UpdateRows(update) => Some(&update.relation),
        WriteClass::Table(relation) => Some(relation),
        WriteClass::Connection | WriteClass::ConnectionUnstampable => None,
    };
    match relation {
        Some(r) => match &r.schema {
            Some(schema) => format!("{schema}.{}", r.name),
            None => r.name.to_string(),
        },
        None => "(connection scope)".to_owned(),
    }
}

/// What a statement's verdict contributes to its row in the verdict list.
struct VerdictClass {
    verdict: &'static str,
    reason: Option<&'static str>,
    /// Target table of a write (or of a data-modifying CTE).
    table: Option<String>,
}

/// Underlying parse/conversion error message, when there is one; for a
/// cacheable read of a session term, the values it is keyed on.
fn statement_detail(item: &AnalyzedStatement) -> Option<String> {
    match (&item.parsed.outcome, &*item.verdict) {
        (ParseOutcome::ParseError(error) | ParseOutcome::ParameterError(error), _) => {
            Some(error.clone())
        }
        (ParseOutcome::SelectUnconvertible { error, .. }, _) => Some(error.clone()),
        (_, Verdict::Passthrough { detail, .. }) => detail.clone(),
        (_, Verdict::Cacheable(analysis)) => analysis.session_terms.clone(),
        _ => None,
    }
}

fn passthrough_sorted(
    by_reason: HashMap<PassthroughReason, BucketAggregate>,
) -> Vec<ReasonAggregate> {
    let mut passthrough: Vec<ReasonAggregate> = by_reason
        .into_iter()
        .map(|(reason, bucket)| ReasonAggregate {
            reason,
            label: reason.label(),
            bucket,
        })
        .collect();
    passthrough.sort_by(|a, b| {
        (b.bucket.statements, b.bucket.calls)
            .cmp(&(a.bucket.statements, a.bucket.calls))
            .then(a.label.cmp(b.label))
    });
    passthrough
}

fn table_writes_sorted(by_table: HashMap<String, (u64, u64)>) -> Vec<TableWrites> {
    let mut writes: Vec<TableWrites> = by_table
        .into_iter()
        .map(|(table, (statements, calls))| TableWrites {
            table,
            statements,
            calls,
        })
        .collect();
    writes.sort_by(|a, b| {
        (b.statements, b.calls)
            .cmp(&(a.statements, a.calls))
            .then(a.table.cmp(&b.table))
    });
    writes
}

/// Running aggregates over the analyzed statements of one trace.
#[derive(Default)]
struct CheckTally<'a> {
    statements: u64,
    calls: u64,
    calls_available: bool,
    time_ms: f64,
    time_available: bool,
    cacheable: BucketAggregate,
    write: BucketAggregate,
    utility: BucketAggregate,
    passthrough_by_reason: HashMap<PassthroughReason, BucketAggregate>,
    /// Per table: `(statements, calls)`.
    writes_by_table: HashMap<String, (u64, u64)>,
    distinct_statements: HashSet<&'a str>,
    fingerprints: HashSet<Fingerprint>,
    shapes: HashSet<ShapeKey>,
    inferred_parameters: usize,
    verdicts: Vec<StatementVerdict>,
    /// Position in `verdicts` of each distinct (text, verdict, reason).
    verdict_index: HashMap<(&'a str, &'static str, Option<&'static str>), usize>,
}

impl<'a> CheckTally<'a> {
    fn statement_add(&mut self, item: &'a AnalyzedStatement) {
        self.totals_add(item);
        let class = self.verdict_classify(item);
        self.verdict_record(item, class);
    }

    fn totals_add(&mut self, item: &'a AnalyzedStatement) {
        self.statements += 1;
        if let Some(calls) = item.trace.calls {
            self.calls_available = true;
            self.calls += calls;
        }
        if let Some(time_ms) = item.trace.total_time_ms {
            self.time_available = true;
            self.time_ms += time_ms;
        }
        self.inferred_parameters += item.parsed.inferred_parameters;
        self.distinct_statements.insert(item.trace.sql.as_str());
    }

    /// Count the statement in its verdict's bucket and name the verdict.
    fn verdict_classify(&mut self, item: &AnalyzedStatement) -> VerdictClass {
        let calls = item.trace.calls;
        let time_ms = item.trace.total_time_ms;
        let (verdict, reason, table) = match &*item.verdict {
            Verdict::Cacheable(analysis) => {
                self.cacheable.add(calls, time_ms);
                self.fingerprints.insert(analysis.fingerprint);
                self.shapes.insert(analysis.shape_key);
                ("cacheable", None, None)
            }
            Verdict::Passthrough {
                reason, cte_write, ..
            } => {
                self.passthrough_by_reason
                    .entry(*reason)
                    .or_default()
                    .add(calls, time_ms);
                let table = cte_write.as_ref().map(write_class_table);
                self.table_write_add(table.as_deref(), calls);
                ("passthrough", Some(reason.label()), table)
            }
            Verdict::Write(write_class) => {
                self.write.add(calls, time_ms);
                let table = write_class_table(write_class);
                self.table_write_add(Some(&table), calls);
                ("write", None, Some(table))
            }
            Verdict::Utility(_) => {
                self.utility.add(calls, time_ms);
                ("utility", None, None)
            }
        };
        VerdictClass {
            verdict,
            reason,
            table,
        }
    }

    fn table_write_add(&mut self, table: Option<&str>, calls: Option<u64>) {
        let Some(table) = table else {
            return;
        };
        let entry = self.writes_by_table.entry(table.to_owned()).or_default();
        entry.0 += 1;
        entry.1 += calls.unwrap_or(0);
    }

    /// Add the statement's weight to its row in the verdict list, creating
    /// the row at first sight.
    fn verdict_record(&mut self, item: &'a AnalyzedStatement, class: VerdictClass) {
        let verdicts = &mut self.verdicts;
        let index = *self
            .verdict_index
            .entry((item.trace.sql.as_str(), class.verdict, class.reason))
            .or_insert_with(|| {
                verdicts.push(StatementVerdict {
                    sql: item.trace.sql.clone(),
                    verdict: class.verdict,
                    reason: class.reason,
                    table: class.table,
                    detail: statement_detail(item),
                    occurrences: 0,
                    calls: 0,
                    time_ms: 0.0,
                });
                verdicts.len() - 1
            });
        if let Some(entry) = verdicts.get_mut(index) {
            entry.occurrences += 1;
            entry.calls += item.trace.calls.unwrap_or(0);
            entry.time_ms += item.trace.total_time_ms.unwrap_or(0.0);
        }
    }

    fn finish(
        self,
        synth: &SynthesisStats,
        format: TraceFormat,
        parameter_details_dropped: usize,
    ) -> CheckReport {
        let assumptions = assumptions_build(&AssumptionInputs {
            synth,
            inferred_parameters: self.inferred_parameters,
            format,
            parameter_details_dropped,
        });
        CheckReport {
            statements: self.statements,
            calls_available: self.calls_available,
            calls: self.calls,
            time_available: self.time_available,
            time_ms: self.time_ms,
            cacheable: self.cacheable,
            passthrough: passthrough_sorted(self.passthrough_by_reason),
            write: self.write,
            utility: self.utility,
            writes_by_table: table_writes_sorted(self.writes_by_table),
            distinct_statements: self.distinct_statements.len(),
            distinct_fingerprints: self.fingerprints.len(),
            distinct_shapes: self.shapes.len(),
            shape_level_fingerprints: format == TraceFormat::PgssCsv,
            assumptions,
            verdicts: self.verdicts,
        }
    }
}

pub fn check_report_build(
    items: &[AnalyzedStatement],
    synth: &SynthesisStats,
    format: TraceFormat,
    parameter_details_dropped: usize,
) -> CheckReport {
    let mut tally = CheckTally::default();
    for item in items {
        tally.statement_add(item);
    }
    tally.finish(synth, format, parameter_details_dropped)
}

pub fn hitrate_report_build(
    stats: HitrateStats,
    config: ReplayConfig,
    inputs: &AssumptionInputs<'_>,
) -> HitrateReport {
    let mut assumptions = assumptions_build(inputs);
    if stats.in_transaction_calls > 0 {
        assumptions.push(format!(
            "SELECTs inside explicit transactions are forwarded, never served \
             (proxy transaction gate): {} calls",
            stats.in_transaction_calls
        ));
    }
    if stats.limit_bumps > 0 {
        assumptions.push(format!(
            "repeats needing more rows than the cached LIMIT window repopulate \
             (limit bump), not hit: {}",
            stats.limit_bumps
        ));
    }
    if config.admission_threshold > 1 {
        assumptions.push(format!(
            "admission threshold {}: a query is forwarded until its {}th sighting \
             (proxy Pending gate): {} calls",
            config.admission_threshold, config.admission_threshold, stats.pending_forwards
        ));
    }
    HitrateReport {
        admission_threshold: config.admission_threshold,
        hit_rate_cacheable: stats.rate_over_cacheable(),
        hit_rate_selects: stats.rate_over_selects(),
        hit_rate_all: stats.rate_over_all(),
        assumptions,
        stats,
    }
}
