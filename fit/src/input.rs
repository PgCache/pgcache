//! Statement sources: plain SQL files, postgres logs (csvlog + best-effort
//! stderr), and pg_stat_statements CSV dumps.

use std::collections::HashMap;

use anyhow::Context;
use bytes::Bytes;
use clap::ValueEnum;
use ecow::EcoString;
use pgcache_lib::cache::QueryParameters;
use pgcache_lib::oid::TypeOid;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TraceFormat {
    /// Semicolon-separated SQL statements
    Sql,
    /// PostgreSQL csvlog output
    CsvLog,
    /// PostgreSQL stderr log output (best-effort)
    StderrLog,
    /// pg_stat_statements dump as CSV with a header row
    PgssCsv,
}

/// One traced statement: the SQL text, any logged bind-parameter values
/// (text form; `None` = NULL), and pg_stat_statements weights when present.
#[derive(Debug, Clone)]
pub struct TraceStatement {
    pub sql: EcoString,
    pub parameters: Vec<Option<EcoString>>,
    /// Call count from the source (pg_stat_statements); `None` when the
    /// source is one occurrence per line.
    pub calls: Option<u64>,
    pub total_time_ms: Option<f64>,
    /// Backend identity from the log line prefix (pid); 0 when the source
    /// carries none (SQL files, pgss). Scopes the replay's transaction gate.
    pub session: u64,
}

impl TraceStatement {
    fn from_sql(sql: impl Into<EcoString>) -> Self {
        TraceStatement {
            sql: sql.into(),
            parameters: Vec::new(),
            calls: None,
            total_time_ms: None,
            session: 0,
        }
    }
}

pub fn trace_format_detect(path: &std::path::Path, content: &str) -> TraceFormat {
    let extension = path.extension().and_then(|e| e.to_str()).unwrap_or("");
    if extension.eq_ignore_ascii_case("sql") {
        return TraceFormat::Sql;
    }
    let first_line = content.lines().find(|l| !l.trim().is_empty()).unwrap_or("");
    if pgss_header_is(first_line) {
        return TraceFormat::PgssCsv;
    }
    if csvlog_content_is(content) {
        return TraceFormat::CsvLog;
    }
    if content.contains("LOG:") {
        return TraceFormat::StderrLog;
    }
    TraceFormat::Sql
}

fn pgss_header_is(line: &str) -> bool {
    let fields: Vec<String> = line
        .split(',')
        .map(|f| f.trim().trim_matches('"').to_ascii_lowercase())
        .collect();
    let has = |name: &str| fields.iter().any(|f| f == name);
    has("query") && (has("calls") || has("total_exec_time") || has("total_time"))
}

/// Detect csvlog by its first *record* (the csv reader handles quoted
/// multi-line message fields, which a physical-line comma count does not):
/// enough fields to carry a message, and a timestamp-shaped first field.
fn csvlog_content_is(content: &str) -> bool {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(content.as_bytes());
    let mut record = csv::StringRecord::new();
    if !matches!(reader.read_record(&mut record), Ok(true)) {
        return false;
    }
    record.len() > CSVLOG_MESSAGE
        && record.get(0).is_some_and(|timestamp| {
            timestamp.len() > 10
                && timestamp.as_bytes().first().is_some_and(u8::is_ascii_digit)
                && timestamp.as_bytes().get(4) == Some(&b'-')
                && timestamp.as_bytes().get(7) == Some(&b'-')
        })
}

/// Statements plus reader-level data-quality counters for the report's
/// assumptions block.
pub struct TraceRead {
    pub statements: Vec<TraceStatement>,
    /// `Parameters:` details that could not be parsed; their statements are
    /// analyzed as unparameterized.
    pub parameter_details_dropped: usize,
}

pub fn statements_read(content: &str, format: TraceFormat) -> anyhow::Result<TraceRead> {
    match format {
        TraceFormat::Sql => sql_read(content),
        TraceFormat::CsvLog => csvlog_read(content),
        TraceFormat::StderrLog => Ok(stderr_log_read(content)),
        TraceFormat::PgssCsv => pgss_read(content),
    }
}

fn sql_read(content: &str) -> anyhow::Result<TraceRead> {
    let statements = pg_query::split_with_scanner(content)
        .context("splitting SQL input (if this is a log or CSV trace, pass --format)")?;
    Ok(TraceRead {
        statements: statements
            .into_iter()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(TraceStatement::from_sql)
            .collect(),
        parameter_details_dropped: 0,
    })
}

// ---------------------------------------------------------------------------
// postgres logs
// ---------------------------------------------------------------------------

/// csvlog fixed field positions (stable across supported versions; later
/// versions only append columns).
const CSVLOG_PID: usize = 3;
const CSVLOG_SEVERITY: usize = 11;
const CSVLOG_MESSAGE: usize = 13;
const CSVLOG_DETAIL: usize = 14;

fn csvlog_read(content: &str) -> anyhow::Result<TraceRead> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(content.as_bytes());
    let mut out = Vec::new();
    let mut parameter_details_dropped = 0;
    for record in reader.records() {
        let record = record.context("reading csvlog record")?;
        if record.get(CSVLOG_SEVERITY) != Some("LOG") {
            continue;
        }
        let Some(message) = record.get(CSVLOG_MESSAGE) else {
            continue;
        };
        let Some((sql, duration_ms)) = log_message_statement(message) else {
            continue;
        };
        let parameters = record
            .get(CSVLOG_DETAIL)
            .map(|detail| detail_parameters(detail, &mut parameter_details_dropped))
            .unwrap_or_default();
        let session = record
            .get(CSVLOG_PID)
            .and_then(|pid| pid.trim().parse::<u64>().ok())
            .unwrap_or(0);
        out.push(TraceStatement {
            sql: sql.into(),
            parameters,
            calls: None,
            total_time_ms: duration_ms,
            session,
        });
    }
    Ok(TraceRead {
        statements: out,
        parameter_details_dropped,
    })
}

/// Extract the SQL payload (and duration, when the message came from
/// `log_min_duration_statement`) out of a log message. Returns `None` for
/// non-statement messages, including bare `duration:` lines.
fn log_message_statement(message: &str) -> Option<(&str, Option<f64>)> {
    let mut duration_ms = None;
    let mut rest = message;
    if let Some(after) = rest.strip_prefix("duration: ") {
        let ms_end = after.find(" ms")?;
        duration_ms = after.get(..ms_end).and_then(|d| d.parse::<f64>().ok());
        rest = after.get(ms_end + 3..)?.trim_start();
    }
    if let Some(sql) = rest.strip_prefix("statement: ") {
        return Some((sql, duration_ms));
    }
    if let Some(after) = rest.strip_prefix("execute ") {
        let sql_start = after.find(": ")?;
        return Some((after.get(sql_start + 2..)?, duration_ms));
    }
    None
}

/// Parse a `Parameters: $1 = 'x', $2 = NULL` detail payload. Values are
/// single-quoted with `''` escapes; parameter indexes are 1-based. A
/// non-`Parameters:` detail yields no parameters; a malformed one also
/// yields none but increments `dropped` so the report can disclose it.
fn detail_parameters(detail: &str, dropped: &mut usize) -> Vec<Option<EcoString>> {
    let Some(list) = detail.trim_start().strip_prefix("Parameters: ") else {
        return Vec::new();
    };
    match parameter_list_parse(list) {
        Some(values) => values,
        None => {
            *dropped += 1;
            Vec::new()
        }
    }
}

/// A logged parameter: its 1-based index and its value (`None` = NULL). The
/// index is a `u16` because a Bind message counts its parameters in one, and
/// the slots allocated for a list are bounded by its largest index.
type IndexedParameter = (u16, Option<EcoString>);

/// The outcome of reading the text after one `$`.
struct ParameterScan<'a> {
    /// The parameter the text starts, when it starts one.
    parameter: Option<IndexedParameter>,
    /// Where the scan for the next `$` resumes.
    rest: &'a str,
}

fn parameter_list_parse(list: &str) -> Option<Vec<Option<EcoString>>> {
    let mut parameters: Vec<IndexedParameter> = Vec::new();
    let mut rest = list;
    while let Some((_, after_dollar)) = rest.split_once('$') {
        let scan = parameter_scan(after_dollar)?;
        parameters.extend(scan.parameter);
        rest = scan.rest;
    }
    parameter_slots_fill(parameters)
}

/// Read `<index> = <value>` from the text after a `$`. Text that is not an
/// index followed by ` = ` is passed over; `None` rejects the whole list.
fn parameter_scan(after_dollar: &str) -> Option<ParameterScan<'_>> {
    let digits_len = after_dollar.bytes().take_while(u8::is_ascii_digit).count();
    let (digits, after_index) = after_dollar.split_at_checked(digits_len)?;
    let passed_over = ParameterScan {
        parameter: None,
        rest: after_index,
    };
    let Ok(index) = digits.parse::<u16>() else {
        return Some(passed_over);
    };
    let Some(value_text) = after_index.strip_prefix(" = ") else {
        return Some(passed_over);
    };
    parameter_value_scan(index, value_text)
}

/// Read a parameter's value: `NULL` or a quoted string. Anything else
/// yields no parameter, which leaves its slot NULL; an unterminated quote
/// rejects the whole list.
fn parameter_value_scan(index: u16, value_text: &str) -> Option<ParameterScan<'_>> {
    if let Some(rest) = value_text.strip_prefix("NULL") {
        return Some(ParameterScan {
            parameter: Some((index, None)),
            rest,
        });
    }
    if !value_text.starts_with('\'') {
        return Some(ParameterScan {
            parameter: None,
            rest: value_text,
        });
    }
    let (value, consumed) = quoted_value_parse(value_text)?;
    Some(ParameterScan {
        parameter: Some((index, Some(value))),
        rest: value_text.get(consumed..)?,
    })
}

/// Place each value at its index; indexes no parameter named stay NULL.
/// Index 0 rejects the whole list.
fn parameter_slots_fill(parameters: Vec<IndexedParameter>) -> Option<Vec<Option<EcoString>>> {
    let max_index = parameters
        .iter()
        .map(|(index, _)| *index)
        .max()
        .unwrap_or(0);
    let mut slots = vec![None; usize::from(max_index)];
    for (index, value) in parameters {
        let position = usize::from(index).checked_sub(1)?;
        if let Some(slot) = slots.get_mut(position) {
            *slot = value;
        }
    }
    Some(slots)
}

/// Parse a leading `'...'` value with `''` escapes; returns the unescaped
/// value and the byte length consumed including quotes.
fn quoted_value_parse(s: &str) -> Option<(EcoString, usize)> {
    let inner = s.strip_prefix('\'')?;
    let mut value = EcoString::new();
    let mut i = 0;
    let bytes = inner.as_bytes();
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                value.push('\'');
                i += 2;
                continue;
            }
            return Some((value, i + 2));
        }
        // Multi-byte UTF-8 sequences pass through byte-wise.
        let ch_len = inner.get(i..).and_then(|s| s.chars().next())?.len_utf8();
        value.push_str(inner.get(i..i + ch_len)?);
        i += ch_len;
    }
    None
}

/// A statement whose log message has started and not yet ended.
struct PendingStatement {
    sql: EcoString,
    duration_ms: Option<f64>,
    detail: Option<String>,
    session: u64,
}

/// The message a continuation line attaches to, by backend pid.
#[derive(Clone, Copy)]
enum LastMessage {
    Statement(u64),
    Detail(u64),
}

/// The stderr log reader's state: one open statement per backend, and the
/// statements already ended.
#[derive(Default)]
struct StderrLog {
    pending: HashMap<u64, PendingStatement>,
    statements: Vec<TraceStatement>,
    parameter_details_dropped: usize,
    last_message: Option<LastMessage>,
}

impl StderrLog {
    fn line_add(&mut self, line: &str) {
        if line.starts_with('\t') || line.starts_with("        ") {
            self.continuation_add(line.trim_start_matches('\t'));
            return;
        }
        let Some((pid, severity, rest)) = log_line_split(line) else {
            return;
        };
        match severity {
            "LOG" => self.log_message_add(pid, rest),
            "DETAIL" => self.detail_add(pid, rest),
            _ => self.statement_end(pid),
        }
    }

    fn continuation_add(&mut self, continuation: &str) {
        match self.last_message {
            Some(LastMessage::Statement(pid)) => self.statement_continue(pid, continuation),
            Some(LastMessage::Detail(pid)) => self.detail_continue(pid, continuation),
            None => {}
        }
    }

    fn statement_continue(&mut self, pid: u64, continuation: &str) {
        if let Some(statement) = self.pending.get_mut(&pid) {
            statement.sql.push('\n');
            statement.sql.push_str(continuation);
        }
    }

    fn detail_continue(&mut self, pid: u64, continuation: &str) {
        let statement = self.pending.get_mut(&pid);
        if let Some(detail) = statement.and_then(|statement| statement.detail.as_mut()) {
            detail.push(' ');
            detail.push_str(continuation.trim_start());
        }
    }

    /// Any LOG message for a backend ends its open statement; a statement
    /// message opens the next one.
    fn log_message_add(&mut self, pid: u64, message: &str) {
        self.statement_end(pid);
        let Some((sql, duration_ms)) = log_message_statement(message) else {
            return;
        };
        self.pending.insert(
            pid,
            PendingStatement {
                sql: sql.into(),
                duration_ms,
                detail: None,
                session: pid,
            },
        );
        self.last_message = Some(LastMessage::Statement(pid));
    }

    fn detail_add(&mut self, pid: u64, detail: &str) {
        let detail = detail.trim_start();
        if !detail.starts_with("Parameters: ") {
            return;
        }
        if let Some(statement) = self.pending.get_mut(&pid) {
            statement.detail = Some(detail.to_owned());
            self.last_message = Some(LastMessage::Detail(pid));
        }
    }

    fn statement_end(&mut self, pid: u64) {
        if let Some(statement) = self.pending.remove(&pid) {
            self.statement_flush(statement);
        }
        self.last_message = None;
    }

    fn statement_flush(&mut self, statement: PendingStatement) {
        let parameters = statement
            .detail
            .as_deref()
            .map(|detail| detail_parameters(detail, &mut self.parameter_details_dropped))
            .unwrap_or_default();
        self.statements.push(TraceStatement {
            sql: statement.sql,
            parameters,
            calls: None,
            total_time_ms: statement.duration_ms,
            session: statement.session,
        });
    }

    fn finish(mut self) -> TraceRead {
        // Flush remaining in stable order for deterministic output.
        let mut open: Vec<PendingStatement> = self.pending.drain().map(|(_, s)| s).collect();
        open.sort_by_key(|statement| statement.session);
        for statement in open {
            self.statement_flush(statement);
        }
        TraceRead {
            statements: self.statements,
            parameter_details_dropped: self.parameter_details_dropped,
        }
    }
}

/// Best-effort stderr-format log reader: `LOG:  statement:` / `LOG:  execute`
/// lines with optional `DETAIL:  Parameters:` lines, grouped by the `[pid]`
/// from the line prefix when present. Continuation lines (leading tab) attach
/// to the most recently started message.
fn stderr_log_read(content: &str) -> TraceRead {
    let mut log = StderrLog::default();
    for line in content.lines() {
        log.line_add(line);
    }
    log.finish()
}

const SEVERITIES: &[(&str, &str)] = &[
    ("LOG:  ", "LOG"),
    ("DETAIL:  ", "DETAIL"),
    ("STATEMENT:  ", "STATEMENT"),
    ("ERROR:  ", "ERROR"),
    ("FATAL:  ", "FATAL"),
    ("PANIC:  ", "PANIC"),
    ("WARNING:  ", "WARNING"),
    ("NOTICE:  ", "NOTICE"),
    ("HINT:  ", "HINT"),
    ("INFO:  ", "INFO"),
];

/// Split a stderr log line into `([pid], SEVERITY, payload)`. The pid comes
/// from the last `[digits]` group before the severity tag; 0 when absent.
fn log_line_split(line: &str) -> Option<(u64, &str, &str)> {
    let (position, tag, severity) = SEVERITIES
        .iter()
        .filter_map(|(tag, name)| line.find(tag).map(|p| (p, *tag, *name)))
        .min_by_key(|(p, _, _)| *p)?;
    let rest = line.get(position + tag.len()..)?;
    let prefix = line.get(..position)?;
    let pid = prefix
        .rfind('[')
        .and_then(|open| {
            let after = prefix.get(open + 1..)?;
            let close = after.find(']')?;
            after.get(..close)?.parse::<u64>().ok()
        })
        .unwrap_or(0);
    Some((pid, severity, rest))
}

// ---------------------------------------------------------------------------
// pg_stat_statements
// ---------------------------------------------------------------------------

fn pgss_read(content: &str) -> anyhow::Result<TraceRead> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(content.as_bytes());
    let headers = reader.headers().context("reading pgss CSV header")?;
    let column = |name: &str| {
        headers
            .iter()
            .position(|h| h.trim().eq_ignore_ascii_case(name))
    };
    let query_column = column("query").context("pgss CSV has no 'query' column")?;
    let calls_column = column("calls");
    let time_column = column("total_exec_time").or_else(|| column("total_time"));

    let mut out = Vec::new();
    for record in reader.records() {
        let record = record.context("reading pgss CSV record")?;
        let Some(sql) = record.get(query_column) else {
            continue;
        };
        let calls = calls_column
            .and_then(|c| record.get(c))
            .and_then(|v| v.trim().parse::<f64>().ok())
            .map(|v| v.max(1.0) as u64);
        let total_time_ms = time_column
            .and_then(|c| record.get(c))
            .and_then(|v| v.trim().parse::<f64>().ok());
        out.push(TraceStatement {
            sql: sql.into(),
            parameters: Vec::new(),
            calls,
            total_time_ms,
            session: 0,
        });
    }
    Ok(TraceRead {
        statements: out,
        parameter_details_dropped: 0,
    })
}

// ---------------------------------------------------------------------------
// parameter inference
// ---------------------------------------------------------------------------

/// Build `QueryParameters` from logged text values. Logs carry no type OIDs,
/// so the OID is inferred from the value's shape: integers as int8, floats as
/// float8, everything else unknown (substituted as a string literal). Without
/// this, `execute` traffic would never fingerprint-match the same query
/// written with inline literals. Returns the count of numeric inferences for
/// the assumptions block.
pub fn query_parameters_infer(values: &[Option<EcoString>]) -> (QueryParameters, usize) {
    const OID_INT8: TypeOid = TypeOid::from_raw(20);
    const OID_FLOAT8: TypeOid = TypeOid::from_raw(701);

    let mut inferred = 0;
    let mut bytes_values = Vec::with_capacity(values.len());
    let mut oids = Vec::with_capacity(values.len());
    for value in values {
        match value {
            None => {
                bytes_values.push(None);
                oids.push(TypeOid::UNSPECIFIED);
            }
            Some(text) => {
                let oid = if text.parse::<i64>().is_ok() {
                    inferred += 1;
                    OID_INT8
                } else if text.parse::<f64>().is_ok() {
                    inferred += 1;
                    OID_FLOAT8
                } else {
                    TypeOid::UNSPECIFIED
                };
                bytes_values.push(Some(Bytes::copy_from_slice(text.as_bytes())));
                oids.push(oid);
            }
        }
    }
    let formats = vec![0; values.len()];
    (
        QueryParameters {
            values: bytes_values,
            formats,
            oids,
        },
        inferred,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sql_file_split() {
        let statements = sql_read("SELECT 1;\nSELECT * FROM users WHERE id = 2;\n")
            .expect("split sql")
            .statements;
        assert_eq!(statements.len(), 2);
        assert_eq!(statements[0].sql, "SELECT 1");
    }

    #[test]
    fn test_detail_parameters_basic() {
        let mut dropped = 0;
        let params = detail_parameters(
            "Parameters: $1 = '42', $2 = NULL, $3 = 'it''s'",
            &mut dropped,
        );
        assert_eq!(
            params,
            vec![
                Some(EcoString::from("42")),
                None,
                Some(EcoString::from("it's"))
            ]
        );
        assert_eq!(dropped, 0);
    }

    #[test]
    fn test_detail_parameters_malformed_counted() {
        let mut dropped = 0;
        // Unterminated quote: the whole list is dropped, and counted.
        let params = detail_parameters("Parameters: $1 = 'unterminated", &mut dropped);
        assert!(params.is_empty());
        assert_eq!(dropped, 1);
        // A non-Parameters detail is not a drop.
        let params = detail_parameters("Failed row contains (1, x).", &mut dropped);
        assert!(params.is_empty());
        assert_eq!(dropped, 1);
    }

    fn texts(values: &[Option<&str>]) -> Vec<Option<EcoString>> {
        values
            .iter()
            .map(|value| value.map(EcoString::from))
            .collect()
    }

    #[test]
    fn test_parameter_list_fills_slots_by_index() {
        assert_eq!(
            parameter_list_parse("$2 = '7', $1 = '1.5'"),
            Some(texts(&[Some("1.5"), Some("7")]))
        );
        // A gap in the indexes stays NULL.
        assert_eq!(
            parameter_list_parse("$1 = '42', $3 = NULL"),
            Some(texts(&[Some("42"), None, None]))
        );
        assert_eq!(
            parameter_list_parse("$1 = 'é''s', $2 = 'a $3 = b'"),
            Some(texts(&[Some("é's"), Some("a $3 = b")]))
        );
        assert_eq!(parameter_list_parse(""), Some(Vec::new()));
    }

    #[test]
    fn test_parameter_list_skips_what_is_not_a_parameter() {
        // No digits after the `$`, no ` = ` after the index, an index past
        // what a Bind message can carry: each is passed over.
        assert_eq!(
            parameter_list_parse("$x = 'a', $1 = 'b'"),
            Some(texts(&[Some("b")]))
        );
        assert_eq!(parameter_list_parse("$1"), Some(Vec::new()));
        assert_eq!(
            parameter_list_parse("$99999999999999999999999 = 'x'"),
            Some(Vec::new())
        );
        assert_eq!(
            parameter_list_parse("$9999999999999 = 'x', $1 = 'b'"),
            Some(texts(&[Some("b")]))
        );
        assert_eq!(parameter_list_parse("$65536 = 'x'"), Some(Vec::new()));
        assert_eq!(
            parameter_list_parse("$65535 = 'x'").map(|slots| slots.len()),
            Some(65_535)
        );
        // A value that is neither NULL nor quoted leaves its slot NULL.
        assert_eq!(
            parameter_list_parse("$1 = bare, $2 = 'q'"),
            Some(texts(&[None, Some("q")]))
        );
    }

    #[test]
    fn test_parameter_list_rejects_index_zero_and_open_quote() {
        assert_eq!(parameter_list_parse("$0 = 'a'"), None);
        assert_eq!(parameter_list_parse("$1 = 'open"), None);
    }

    #[test]
    fn test_stderr_log_detail_continuation_joins_the_parameters() {
        let log = "\
2026-08-28 10:00:00.000 PDT [1] LOG:  execute s: SELECT * FROM t WHERE a = $1 AND b = $2
2026-08-28 10:00:00.001 PDT [1] DETAIL:  Parameters: $1 = 'a',
\t$2 = 'b'
";
        let statements = stderr_log_read(log).statements;
        assert_eq!(statements.len(), 1);
        assert_eq!(statements[0].parameters, texts(&[Some("a"), Some("b")]));
    }

    #[test]
    fn test_stderr_log_other_message_ends_the_statement() {
        let log = "\
2026-08-28 10:00:00.000 PDT [1] LOG:  statement: SELECT 1
2026-08-28 10:00:00.001 PDT [1] ERROR:  boom
\tnot part of the statement
2026-08-28 10:00:00.002 PDT [1] DETAIL:  Parameters: $1 = 'z'
2026-08-28 10:00:00.003 PDT [2] LOG:  statement: SELECT 2
2026-08-28 10:00:00.004 PDT [2] LOG:  checkpoint starting
\tnot part of the statement either
";
        let read = stderr_log_read(log);
        let sql: Vec<&str> = read.statements.iter().map(|s| s.sql.as_str()).collect();
        assert_eq!(sql, ["SELECT 1", "SELECT 2"]);
        assert!(read.statements.iter().all(|s| s.parameters.is_empty()));
        assert_eq!(read.parameter_details_dropped, 0);
    }

    #[test]
    fn test_stderr_log_open_statements_flush_in_pid_order() {
        let log = "\
2026-08-28 10:00:00.000 PDT [9] LOG:  statement: SELECT 9
2026-08-28 10:00:00.001 PDT [3] LOG:  duration: 2.000 ms  statement: SELECT 3
2026-08-28 10:00:00.002 PDT [3] DETAIL:  Parameters: $1 = 'open
";
        let read = stderr_log_read(log);
        let sessions: Vec<u64> = read.statements.iter().map(|s| s.session).collect();
        assert_eq!(sessions, [3, 9]);
        assert_eq!(read.statements[0].total_time_ms, Some(2.0));
        assert_eq!(read.parameter_details_dropped, 1);
    }

    #[test]
    fn test_log_message_statement_forms() {
        assert_eq!(
            log_message_statement("statement: SELECT 1"),
            Some(("SELECT 1", None))
        );
        assert_eq!(
            log_message_statement("execute <unnamed>: SELECT 1"),
            Some(("SELECT 1", None))
        );
        assert_eq!(
            log_message_statement("duration: 1.234 ms  statement: SELECT 1"),
            Some(("SELECT 1", Some(1.234)))
        );
        assert_eq!(log_message_statement("duration: 1.234 ms"), None);
        assert_eq!(log_message_statement("connection received: host=x"), None);
    }

    #[test]
    fn test_stderr_log_execute_with_parameters() {
        let log = "\
2026-08-28 10:00:00.000 PDT [123] LOG:  execute stmt_1: SELECT * FROM users WHERE id = $1
2026-08-28 10:00:00.001 PDT [123] DETAIL:  Parameters: $1 = '42'
2026-08-28 10:00:00.002 PDT [456] LOG:  statement: SELECT 1
2026-08-28 10:00:00.003 PDT [123] LOG:  execute stmt_1: SELECT * FROM users WHERE id = $1
2026-08-28 10:00:00.004 PDT [123] DETAIL:  Parameters: $1 = '43'
";
        let statements = stderr_log_read(log).statements;
        assert_eq!(statements.len(), 3);
        assert_eq!(statements[0].parameters, vec![Some(EcoString::from("42"))]);
        assert!(statements.iter().any(|s| s.sql == "SELECT 1"));
        assert_eq!(statements[1].parameters, vec![Some(EcoString::from("43"))]);
    }

    #[test]
    fn test_stderr_log_multiline_statement() {
        let log = "\
2026-08-28 10:00:00.000 PDT [123] LOG:  statement: SELECT *
\tFROM users
\tWHERE id = 1
2026-08-28 10:00:00.001 PDT [123] LOG:  disconnection: session time
";
        let statements = stderr_log_read(log).statements;
        assert_eq!(statements.len(), 1);
        assert_eq!(statements[0].sql, "SELECT *\nFROM users\nWHERE id = 1");
    }

    #[test]
    fn test_pgss_csv() {
        let csv = "\
query,calls,total_exec_time
\"SELECT * FROM users WHERE id = $1\",100,12.5
\"UPDATE users SET name = $1 WHERE id = $2\",7,3.25
";
        let statements = pgss_read(csv).expect("parse pgss csv").statements;
        assert_eq!(statements.len(), 2);
        assert_eq!(statements[0].calls, Some(100));
        assert_eq!(statements[0].total_time_ms, Some(12.5));
    }

    #[test]
    fn test_format_detect() {
        assert_eq!(
            trace_format_detect(std::path::Path::new("queries.sql"), "SELECT 1;"),
            TraceFormat::Sql
        );
        assert_eq!(
            trace_format_detect(
                std::path::Path::new("pgss.csv"),
                "query,calls,total_exec_time\n\"SELECT 1\",1,0.1\n"
            ),
            TraceFormat::PgssCsv
        );
        assert_eq!(
            trace_format_detect(
                std::path::Path::new("trace.log"),
                "2026-08-28 10:00:00.000 PDT [123] LOG:  statement: SELECT 1\n"
            ),
            TraceFormat::StderrLog
        );
    }

    #[test]
    fn test_csvlog_detected_with_multiline_first_record() {
        // First record's message field is a quoted multi-line statement, so
        // the first physical line carries too few commas for a line-based
        // probe — the record-based one must still detect csvlog.
        let log = "2026-08-28 10:00:00.000 PDT,\"u\",\"db\",123,\"[local]\",\"s1\",1,\"SELECT\",2026-08-28 10:00:00 PDT,\"1/2\",0,\"LOG\",\"00000\",\"statement: SELECT *\n  FROM users\n  WHERE id = 1\",,,,,,,,,\"app\"\n";
        assert_eq!(
            trace_format_detect(std::path::Path::new("trace.csv"), log),
            TraceFormat::CsvLog
        );
        let statements = csvlog_read(log).expect("parse csvlog").statements;
        assert_eq!(statements.len(), 1);
        assert!(statements[0].sql.contains("FROM users"));
        assert_eq!(statements[0].session, 123);
    }

    #[test]
    fn test_parameter_inference_oids() {
        let (params, inferred) = query_parameters_infer(&[
            Some(EcoString::from("42")),
            Some(EcoString::from("3.14")),
            Some(EcoString::from("hello")),
            None,
        ]);
        assert_eq!(
            params.oids,
            vec![
                TypeOid::from_raw(20),
                TypeOid::from_raw(701),
                TypeOid::UNSPECIFIED,
                TypeOid::UNSPECIFIED
            ]
        );
        assert_eq!(inferred, 2);
        assert_eq!(params.values[3], None);
    }
}
