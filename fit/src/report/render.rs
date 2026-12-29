//! Text rendering of the `check` and `hitrate` reports.

use std::fmt::Write;

use super::{BucketAggregate, CheckReport, HitrateReport, ReasonAggregate, StatementVerdict};

fn percent(part: u64, whole: u64) -> f64 {
    if whole == 0 {
        0.0
    } else {
        part as f64 / whole as f64 * 100.0
    }
}

/// Width of a left-aligned label column: the longest label plus a gap, never
/// narrower than the default so short reports keep a stable layout.
fn label_column_width<'a>(labels: impl Iterator<Item = &'a str>) -> usize {
    labels
        .map(|label| label.chars().count() + 2)
        .max()
        .unwrap_or(0)
        .max(32)
}

fn percent_time(part: f64, whole: f64) -> f64 {
    if whole <= 0.0 {
        0.0
    } else {
        part / whole * 100.0
    }
}

/// Call/time weighting appended after the statement view, only when the
/// source carries it.
fn weight_suffix(report: &CheckReport, bucket: &BucketAggregate) -> String {
    let mut suffix = String::new();
    if report.calls_available {
        let _ = write!(
            suffix,
            "   calls {:>5.1}%",
            percent(bucket.calls, report.calls)
        );
    }
    if report.time_available {
        let _ = write!(
            suffix,
            "  time {:>5.1}%",
            percent_time(bucket.time_ms, report.time_ms)
        );
    }
    suffix
}

fn bucket_of(entries: &[&StatementVerdict]) -> BucketAggregate {
    entries.iter().fold(BucketAggregate::default(), |mut b, e| {
        b.statements += e.occurrences;
        b.calls += e.calls;
        b.time_ms += e.time_ms;
        b
    })
}

fn sql_one_line(sql: &str) -> String {
    sql.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Heaviest first by the best weight the source offers; stable, so ties keep
/// first-seen order.
fn entries_sort(report: &CheckReport, entries: &mut [&StatementVerdict]) {
    if report.time_available {
        entries.sort_by(|a, b| b.time_ms.total_cmp(&a.time_ms));
    } else if report.calls_available {
        entries.sort_by_key(|e| std::cmp::Reverse(e.calls));
    } else {
        entries.sort_by_key(|e| std::cmp::Reverse(e.occurrences));
    }
}

fn entry_prefix(report: &CheckReport, entry: &StatementVerdict) -> String {
    let mut parts: Vec<String> = Vec::new();
    if entry.occurrences > 1 {
        parts.push(format!("{}×", entry.occurrences));
    }
    if report.calls_available {
        parts.push(format!("{} calls", entry.calls));
    }
    if report.time_available {
        parts.push(format!("{:.1} ms", entry.time_ms));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!("[{}] ", parts.join(", "))
    }
}

fn statements_noun(count: u64) -> &'static str {
    if count == 1 {
        "statement"
    } else {
        "statements"
    }
}

/// The label line of a group: its statement count and weight.
fn group_label_render(
    out: &mut String,
    report: &CheckReport,
    label: &str,
    entries: &[&StatementVerdict],
) {
    let bucket = bucket_of(entries);
    let _ = writeln!(
        out,
        "{label}: {} {} ({:.1}%){}",
        bucket.statements,
        statements_noun(bucket.statements),
        percent(bucket.statements, report.statements),
        weight_suffix(report, &bucket)
    );
}

/// One group of statements under an optional label line.
fn group_render(
    out: &mut String,
    report: &CheckReport,
    label: Option<&str>,
    mut entries: Vec<&StatementVerdict>,
) {
    if let Some(label) = label {
        group_label_render(out, report, label, &entries);
    }
    entries_sort(report, &mut entries);
    for entry in &entries {
        let _ = writeln!(
            out,
            "  {}{}",
            entry_prefix(report, entry),
            sql_one_line(&entry.sql)
        );
        if let Some(detail) = &entry.detail {
            let _ = writeln!(out, "    {detail}");
        }
    }
}

fn verdict_entries<'a>(report: &'a CheckReport, verdict: &str) -> Vec<&'a StatementVerdict> {
    report
        .verdicts
        .iter()
        .filter(|entry| entry.verdict == verdict)
        .collect()
}

/// The statements of one verdict as a single unlabelled group.
fn verdict_group_render(out: &mut String, report: &CheckReport, verdict: &str, heading: &str) {
    let entries = verdict_entries(report, verdict);
    if entries.is_empty() {
        return;
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "{heading}");
    group_render(out, report, None, entries);
}

/// Passthrough statements, one group per reason.
fn passthrough_groups_render(out: &mut String, report: &CheckReport) {
    let passthrough = verdict_entries(report, "passthrough");
    if passthrough.is_empty() {
        return;
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "Passthrough statements:");
    // Reason order follows the summary (heaviest reason first).
    for reason in &report.passthrough {
        let entries: Vec<&StatementVerdict> = passthrough
            .iter()
            .copied()
            .filter(|entry| entry.reason == Some(reason.label))
            .collect();
        let _ = writeln!(out);
        group_render(out, report, Some(reason.label), entries);
    }
}

/// Write statements, one group per target table.
fn write_groups_render(out: &mut String, report: &CheckReport) {
    let writes = verdict_entries(report, "write");
    if writes.is_empty() {
        return;
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "Write statements:");
    for table_writes in &report.writes_by_table {
        let entries: Vec<&StatementVerdict> = writes
            .iter()
            .copied()
            .filter(|entry| entry.table.as_deref() == Some(table_writes.table.as_str()))
            .collect();
        if entries.is_empty() {
            continue;
        }
        let _ = writeln!(out);
        group_render(out, report, Some(&table_writes.table), entries);
    }
}

/// Every statement grouped by verdict: cacheable, passthrough by reason,
/// writes by table, utility.
fn statements_render(out: &mut String, report: &CheckReport) {
    verdict_group_render(out, report, "cacheable", "Cacheable statements:");
    passthrough_groups_render(out, report);
    write_groups_render(out, report);
    verdict_group_render(out, report, "utility", "Utility statements:");
}

fn header_render(out: &mut String, report: &CheckReport) {
    let mut header = format!("pgcache-fit check — {} statements", report.statements);
    if report.calls_available {
        let _ = write!(header, " ({} calls", report.calls);
        if report.time_available {
            let _ = write!(header, ", {:.1} ms", report.time_ms);
        }
        header.push(')');
    }
    let _ = writeln!(out, "{header}");
    let _ = writeln!(out);
}

fn bucket_line_render(
    out: &mut String,
    report: &CheckReport,
    name: &str,
    bucket: &BucketAggregate,
) {
    let _ = writeln!(
        out,
        "{name:<13}{} statements ({:.1}%){}",
        bucket.statements,
        percent(bucket.statements, report.statements),
        weight_suffix(report, bucket)
    );
}

fn passthrough_total(reasons: &[ReasonAggregate]) -> BucketAggregate {
    reasons
        .iter()
        .fold(BucketAggregate::default(), |mut total, reason| {
            total.statements += reason.bucket.statements;
            total.calls += reason.bucket.calls;
            total.time_ms += reason.bucket.time_ms;
            total
        })
}

/// The passthrough total line and one line per reason.
fn passthrough_lines_render(out: &mut String, report: &CheckReport) {
    if report.passthrough.is_empty() {
        return;
    }
    let total = passthrough_total(&report.passthrough);
    bucket_line_render(out, report, "Passthrough:", &total);
    let label_width = label_column_width(report.passthrough.iter().map(|reason| reason.label));
    for reason in &report.passthrough {
        let _ = writeln!(
            out,
            "  {:<label_width$}{} ({:.1}%){}",
            reason.label,
            reason.bucket.statements,
            percent(reason.bucket.statements, report.statements),
            weight_suffix(report, &reason.bucket)
        );
    }
}

/// One line per verdict bucket; empty write and utility buckets are left
/// out.
fn buckets_render(out: &mut String, report: &CheckReport) {
    bucket_line_render(out, report, "Cacheable:", &report.cacheable);
    passthrough_lines_render(out, report);
    if report.write.statements > 0 {
        bucket_line_render(out, report, "Writes:", &report.write);
    }
    if report.utility.statements > 0 {
        bucket_line_render(out, report, "Utility:", &report.utility);
    }
}

fn write_mix_render(out: &mut String, report: &CheckReport) {
    if report.writes_by_table.is_empty() {
        return;
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "Write mix by table:");
    let label_width = label_column_width(
        report
            .writes_by_table
            .iter()
            .map(|table_writes| table_writes.table.as_str()),
    );
    for table_writes in &report.writes_by_table {
        let mut line = format!(
            "  {:<label_width$}{} {}",
            table_writes.table,
            table_writes.statements,
            statements_noun(table_writes.statements)
        );
        if report.calls_available {
            let _ = write!(line, " ({} calls)", table_writes.calls);
        }
        let _ = writeln!(out, "{line}");
    }
}

fn shapes_render(out: &mut String, report: &CheckReport) {
    let _ = writeln!(out);
    let fingerprint_kind = if report.shape_level_fingerprints {
        "fingerprints (shape-level)"
    } else {
        "fingerprints"
    };
    let _ = writeln!(
        out,
        "Shapes: {} distinct statements → {} {} → {} shapes",
        report.distinct_statements,
        report.distinct_fingerprints,
        fingerprint_kind,
        report.distinct_shapes
    );
}

fn assumptions_render(out: &mut String, assumptions: &[String]) {
    let _ = writeln!(out);
    let _ = writeln!(out, "Assumptions (schema-less mode):");
    for assumption in assumptions {
        let _ = writeln!(out, "  - {assumption}");
    }
}

pub fn check_report_render(report: &CheckReport, list_statements: bool) -> String {
    let mut out = String::new();
    header_render(&mut out, report);
    buckets_render(&mut out, report);
    write_mix_render(&mut out, report);
    shapes_render(&mut out, report);
    if list_statements {
        statements_render(&mut out, report);
    }
    assumptions_render(&mut out, &report.assumptions);
    out
}

pub fn hitrate_report_render(report: &HitrateReport) -> String {
    let stats = &report.stats;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "pgcache-fit hitrate [experimental] — {} statements, {} calls",
        stats.statements, stats.calls
    );
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "Writes:        {} calls (invalidation not simulated — future mode)",
        stats.write_calls
    );
    let _ = writeln!(out, "Utility:       {} calls", stats.utility_calls);
    let _ = writeln!(out, "Non-cacheable: {} calls", stats.non_cacheable_calls);
    if stats.in_transaction_calls > 0 {
        let _ = writeln!(
            out,
            "In-transaction:{} calls (forwarded — proxy transaction gate)",
            stats.in_transaction_calls
        );
    }
    let _ = writeln!(out, "Cacheable:     {} calls", stats.cacheable_calls);
    let _ = writeln!(out, "  hits              {}", stats.hits);
    let _ = writeln!(out, "  subsumption hits  {}", stats.subsumption_hits);
    if stats.subsumption_split_hits > 0 {
        let _ = writeln!(out, "    split on IN     {}", stats.subsumption_split_hits);
    }
    if stats.subsumption_join_hits > 0 {
        let _ = writeln!(out, "    same-shape join {}", stats.subsumption_join_hits);
    }
    let _ = writeln!(out, "  cold misses       {}", stats.cold_misses);
    if stats.limit_bumps > 0 {
        let _ = writeln!(out, "  limit bumps       {}", stats.limit_bumps);
    }
    if stats.pending_forwards > 0 {
        let _ = writeln!(out, "  pending forwards  {}", stats.pending_forwards);
    }
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "Hit rate: {:.1}% of cacheable SELECTs / {:.1}% of all SELECTs / {:.1}% of all statements",
        report.hit_rate_cacheable * 100.0,
        report.hit_rate_selects * 100.0,
        report.hit_rate_all * 100.0
    );
    assumptions_render(&mut out, &report.assumptions);
    out
}
