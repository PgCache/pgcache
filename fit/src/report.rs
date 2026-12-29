//! Report assembly and rendering: doc-style text output and `--json`.

use crate::catalog_synth::SynthesisStats;
use crate::classify::PassthroughReason;
use crate::hitrate::HitrateStats;
use crate::input::TraceFormat;

mod build;
mod render;

pub use build::{check_report_build, hitrate_report_build};
pub use render::{check_report_render, hitrate_report_render};

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct BucketAggregate {
    pub statements: u64,
    pub calls: u64,
    pub time_ms: f64,
}

impl BucketAggregate {
    fn add(&mut self, calls: Option<u64>, time_ms: Option<f64>) {
        self.statements += 1;
        self.calls += calls.unwrap_or(0);
        self.time_ms += time_ms.unwrap_or(0.0);
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ReasonAggregate {
    pub reason: PassthroughReason,
    pub label: &'static str,
    #[serde(flatten)]
    pub bucket: BucketAggregate,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct TableWrites {
    pub table: String,
    pub statements: u64,
    pub calls: u64,
}

/// One distinct statement (by text, verdict, and reason) with its aggregate
/// weight across the trace.
#[derive(Debug, Clone, serde::Serialize)]
pub struct StatementVerdict {
    pub sql: ecow::EcoString,
    pub verdict: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<&'static str>,
    /// Target table of a write (or of a data-modifying CTE).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// Underlying parse/conversion error message, when there is one; for a
    /// cacheable read of a session term, the values it is keyed on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub occurrences: u64,
    pub calls: u64,
    pub time_ms: f64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct CheckReport {
    pub statements: u64,
    /// Call counts exist only when the source carries them (pg_stat_statements).
    pub calls_available: bool,
    pub calls: u64,
    pub time_available: bool,
    pub time_ms: f64,
    pub cacheable: BucketAggregate,
    pub passthrough: Vec<ReasonAggregate>,
    pub write: BucketAggregate,
    pub utility: BucketAggregate,
    pub writes_by_table: Vec<TableWrites>,
    pub distinct_statements: usize,
    pub distinct_fingerprints: usize,
    pub distinct_shapes: usize,
    pub shape_level_fingerprints: bool,
    pub assumptions: Vec<String>,
    pub verdicts: Vec<StatementVerdict>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct HitrateReport {
    #[serde(flatten)]
    pub stats: HitrateStats,
    pub admission_threshold: u32,
    pub hit_rate_cacheable: f64,
    pub hit_rate_selects: f64,
    pub hit_rate_all: f64,
    pub assumptions: Vec<String>,
}

/// The reader- and analysis-level counts a report's assumptions block
/// discloses.
#[derive(Debug, Clone, Copy)]
pub struct AssumptionInputs<'a> {
    pub synth: &'a SynthesisStats,
    /// Logged parameter values whose type OID was inferred from the value.
    pub inferred_parameters: usize,
    pub format: TraceFormat,
    /// `Parameters:` details that could not be parsed.
    pub parameter_details_dropped: usize,
}
