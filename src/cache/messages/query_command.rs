//! Commands on the query-registration lifecycle, sent to the writer thread.

use std::sync::Arc;
use std::time::Instant;

use ecow::EcoString;
use tokio::sync::oneshot;
use tokio_util::bytes::BytesMut;

use crate::cache::Generation;
use crate::cache::privileges::PrivilegeLookup;
use crate::cache::serve_decision::AdmitAction;
use crate::cache::types::{SharedQueryShape, SharedResolvedQuery};
use crate::cache::{
    CacheError, CacheMessage, Report,
    query::{RequestQuery, RowLimit, SubstitutedQuery},
    query_cache::QueryType,
};
use crate::oid::Oid;
use crate::pg::protocol::session::ResultFormats;
use crate::pg::{Lsn, OriginSnapshot};
use crate::query::keying_settings::KeyingSettings;
use crate::query::{Fingerprint, SessionKey};

/// Result of a subsumption check, sent from the writer back to the dispatch
/// via a oneshot channel included in the Register command.
pub enum SubsumptionResult {
    /// Data already in cache. State is Ready, serve immediately.
    Subsumed {
        generation: Generation,
        bound: SharedResolvedQuery,
        serve_shape: SharedQueryShape,
    },
    /// Not subsumed. Forward to origin; population dispatched if admit_action was Admit.
    NotSubsumed,
}

/// Converted query data ready for processing
/// Converted query data ready for processing
pub struct QueryData {
    pub data: BytesMut,
    pub query: RequestQuery,
    /// The LIMIT with its bind values in place.
    pub limit: RowLimit,
    pub query_type: QueryType,
    pub result_formats: ResultFormats,
}

impl CacheMessage {
    /// Converts the cache message into query data ready for processing. A
    /// parameterized read keeps its values beside the placeholder tree: a
    /// hit never substitutes them, a miss does so for the writer.
    ///
    /// On error, returns the original data buffer so it can be forwarded to the origin.
    pub fn into_query_data(self) -> Result<QueryData, (Report<CacheError>, BytesMut)> {
        match self {
            CacheMessage::Query(data, cacheable_query) => {
                let query = RequestQuery::unparameterized(cacheable_query);
                query_data(data, query, QueryType::Simple, ResultFormats::Implicit)
            }
            CacheMessage::QueryParameterized(data, cacheable_query, parameters, result_formats) => {
                let query = RequestQuery::new(cacheable_query, parameters);
                query_data(data, query, QueryType::Extended, result_formats)
            }
            // Explain is routed by `dispatch_proxy` before `into_query_data`; if
            // it ever reaches here, forward the original bytes to origin.
            CacheMessage::Explain(_, data) => Err((CacheError::InvalidMessage.into(), data)),
        }
    }
}

/// Query data for a read, or the bytes to forward when a LIMIT value does
/// not decode.
fn query_data(
    data: BytesMut,
    query: RequestQuery,
    query_type: QueryType,
    result_formats: ResultFormats,
) -> Result<QueryData, (Report<CacheError>, BytesMut)> {
    match query.limit() {
        Ok(limit) => Ok(QueryData {
            data,
            query,
            limit,
            query_type,
            result_formats,
        }),
        Err(e) => Err((e.context_transform(CacheError::from), data)),
    }
}

/// Payload for `QueryCommand::Resolve`: a query whose table names are not all
/// schema-qualified, seen under a resolved search_path the alias map has no
/// entry for. The writer resolves each bare name against the catalog, records
/// the alias, and replies with the canonical fingerprint.
pub struct ResolveRequest {
    pub session_key: SessionKey,
    pub cacheable_query: SubstitutedQuery,
    /// The session's search_path and literal settings: bare names resolve
    /// on the path, date-time literals canonicalise under the settings.
    pub keying: Arc<KeyingSettings>,
    pub reply_tx: oneshot::Sender<ResolveResult>,
}

/// The writer's answer to a `Resolve`.
pub enum ResolveResult {
    /// The alias is recorded; dispatch continues under this fingerprint.
    Resolved(Fingerprint),
    /// A table name did not resolve on the path (or the catalog lookup
    /// failed). The query is forwarded, as a failed registration is.
    Unresolvable,
}

/// Payload for `QueryCommand::Register`.
pub struct RegisterRequest {
    pub fingerprint: Fingerprint,
    /// The key the request resolved under: its alias holds the binding the
    /// Resolve command made.
    pub session_key: SessionKey,
    pub cacheable_query: SubstitutedQuery,
    /// Rows of the result the registering read needs, `None` for all of
    /// them: its LIMIT cut to its Execute's row limit when the portal ends
    /// with the read. A pinned query needs what its own LIMIT says.
    pub rows_needed: Option<u64>,
    /// Rows the read needs instead when the query's order is total: its
    /// serve keeps that many of a longer result and leaves the rest to
    /// origin (ADR-077).
    pub rows_kept: Option<u64>,
    pub keying: Arc<KeyingSettings>,
    pub started_at: Instant,
    /// Writer sends subsumption result back so the dispatch can route the held request.
    pub subsumption_tx: oneshot::Sender<SubsumptionResult>,
    /// What to do when the query is not subsumed by existing cached data.
    pub admit_action: AdmitAction,
    /// Pinned queries are protected from eviction and auto-readmitted after invalidation.
    pub pinned: bool,
    /// The registering client's role, whose privilege verdicts the writer
    /// fetches before Ready so its first hit is not forwarded (PGC-463).
    /// `None` for a pinned query, which no client registers.
    pub effective_role: Option<EcoString>,
}

/// Commands for query registration lifecycle, sent to the writer thread
pub enum QueryCommand {
    /// Resolve a session key to its canonical fingerprint and record the
    /// alias. Precedes `Register` for any query with an unqualified table name.
    Resolve(ResolveRequest),

    /// Register a new query. The writer checks subsumption and responds
    /// via `subsumption_tx` before optionally dispatching population.
    Register(RegisterRequest),

    /// Query population failed. `generation` identifies which population (a
    /// query can have a superseded generation still in flight) so the writer
    /// releases the right deleted-key tracking.
    Failed {
        fingerprint: Fingerprint,
        generation: Generation,
    },

    /// Bump the max_limit for a cached query and re-populate with higher limit.
    /// Sent when an incoming query needs more rows than currently cached.
    LimitBump {
        fingerprint: Fingerprint,
        /// New max_limit value (None = unlimited)
        max_limit: Option<u64>,
    },

    /// Look up a role's read privileges on the objects a check found no
    /// verdict for (PGC-463); the writer records them in the state view.
    PrivilegeResolve(PrivilegeLookup),

    /// Readmit a pinned query after CDC invalidation.
    /// Deferred via the writer's internal channel to avoid inline population during CDC processing.
    Readmit { fingerprint: Fingerprint },

    /// The query became Ready, or never will: release the queries waiting on
    /// it as their subsumption parent (PGC-496), each to a stamp from a
    /// cover it now has, or to its own population.
    WaitersRelease { fingerprint: Fingerprint },

    /// Population staged its origin snapshot into `pgcache_stage`. The writer
    /// merges it into the shared cache table(s) — filtering rows CDC removed
    /// during the population — when no CDC frame is open, then marks the query
    /// Ready (PGC-250).
    Merge(PopulationMerge),

    /// A population worker emptied the staging tables of a population that
    /// will never merge (`StagingDiscard`); the writer returns them to the
    /// pool. `emptied` is false when the worker's `DELETE` failed, so the
    /// writer must empty them itself before reuse.
    Discarded {
        fingerprint: Fingerprint,
        generation: Generation,
        emptied: bool,
    },

    /// Build (or rebuild) the materialized result for a cached query. Sent by
    /// the dispatch when it observes `mv_state == Pending { .. }` on a cache
    /// hit and transitions to `Scheduled { .. }`. The writer's handler snapshots
    /// the build context, flips to `Building { has_table }`, and spawns the SQL
    /// onto the shared runtime; `has_table` chooses between `CREATE TABLE AS`
    /// (first build, may run the Measure size gate) and
    /// `BEGIN; TRUNCATE; INSERT; COMMIT` (rebuild; gate is sticky).
    MvBuild { fingerprint: Fingerprint },

    /// A spawned MV build task finished; the writer applies the state
    /// transition. Keeping the flip on the writer serializes it against CDC
    /// dirty-marking, so a build raced by a relevant change is always observed
    /// as `BuildingDirty` here and discarded.
    MvBuildComplete {
        fingerprint: Fingerprint,
        outcome: MvBuildOutcome,
    },
}

impl std::fmt::Debug for QueryCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Resolve(request) => f
                .debug_struct("Resolve")
                .field("session_key", &request.session_key)
                .finish_non_exhaustive(),
            Self::Register(request) => f
                .debug_struct("Register")
                .field("fingerprint", &request.fingerprint)
                .finish_non_exhaustive(),
            Self::Failed {
                fingerprint,
                generation,
            } => f
                .debug_struct("Failed")
                .field("fingerprint", fingerprint)
                .field("generation", generation)
                .finish(),
            Self::LimitBump {
                fingerprint,
                max_limit,
            } => f
                .debug_struct("LimitBump")
                .field("fingerprint", fingerprint)
                .field("max_limit", max_limit)
                .finish(),
            Self::PrivilegeResolve(lookup) => f
                .debug_struct("PrivilegeResolve")
                .field("relations", &lookup.relations.len())
                .field("functions", &lookup.functions.len())
                .finish_non_exhaustive(),
            Self::Readmit { fingerprint } => f
                .debug_struct("Readmit")
                .field("fingerprint", fingerprint)
                .finish(),
            Self::WaitersRelease { fingerprint } => f
                .debug_struct("WaitersRelease")
                .field("fingerprint", fingerprint)
                .finish(),
            Self::MvBuild { fingerprint } => f
                .debug_struct("MvBuild")
                .field("fingerprint", fingerprint)
                .finish(),
            Self::MvBuildComplete { fingerprint, .. } => f
                .debug_struct("MvBuildComplete")
                .field("fingerprint", fingerprint)
                .finish_non_exhaustive(),
            Self::Merge(m) => f
                .debug_struct("Merge")
                .field("fingerprint", &m.fingerprint)
                .field("generation", &m.generation)
                .field("relations", &m.staged.len())
                .finish_non_exhaustive(),
            Self::Discarded {
                fingerprint,
                generation,
                emptied,
            } => f
                .debug_struct("Discarded")
                .field("fingerprint", fingerprint)
                .field("generation", generation)
                .field("emptied", emptied)
                .finish(),
        }
    }
}

/// Payload for `QueryCommand::Merge`: a population staged its snapshot and the
/// writer must merge each relation's staging table into the shared cache table.
pub struct PopulationMerge {
    pub fingerprint: Fingerprint,
    pub generation: Generation,
    /// `(relation_oid, staging table name in pgcache_stage)` per relation read.
    pub staged: Vec<(Oid, EcoString)>,
    pub cached_bytes: usize,
    pub row_count: u64,
    /// The population had a row cap and no read reached it: the staged rows
    /// are every row of the result, as a population with no cap loads.
    pub whole: bool,
    /// Origin snapshot taken before the population reads: a transaction it
    /// sees is reflected in every staged table (PGC-484).
    pub snapshot: Arc<OriginSnapshot>,
    /// Origin WAL LSN captured after the population reads (upper bound on the
    /// snapshot). The merge itself is withheld until the CDC apply watermark
    /// reaches this (PGC-272, superseding the PGC-250 Slice B Ready-time
    /// gate): snapshot-state rows entering the shared table early would be
    /// served by already-Ready bystander queries as a torn mix of two origin
    /// points in time.
    pub snapshot_lsn: Lsn,
    /// When the staged population entered the merge pipeline (worker send time);
    /// drives the merge-wait histogram at apply (PGC-335).
    pub enqueued_at: std::time::Instant,
    /// Fetch+stage wall time for this population (origin read + cache staging,
    /// excluding queue wait). Feeds the per-query estimate that sets the
    /// re-population coalesce-forward deadline (PGC-335).
    pub fetch_stage_ms: f64,
}

/// Result of an off-thread MV build task. The task runs SQL only; all
/// `MvState` transitions happen in the writer's `MvBuildComplete` handler.
pub enum MvBuildOutcome {
    /// Build batch committed; the MV table holds the result.
    Built {
        output_columns: Arc<[EcoString]>,
        /// Build path taken (false = `CREATE TABLE AS` first build). On
        /// success a table exists either way; this picks the metric label
        /// and the first-build source-row-state recheck.
        was_first_build: bool,
    },
    /// Measure size gate failed. Terminal for this cache entry.
    Ineligible,
    /// Build failed; the task already rolled back / dropped the partial
    /// table. `has_table` is what remains on disk for the `Pending` reset.
    Failed { has_table: bool },
}
