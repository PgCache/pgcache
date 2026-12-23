use std::num::NonZeroU32;
use std::sync::Arc;

use ecow::EcoString;
use smallvec::SmallVec;
use tokio_util::bytes::{Bytes, BytesMut};

use super::output_settings::OutputSettings;
use super::portal_snapshot::StoredPortal;
use super::query::QueryParameters;
use super::query::{CacheableQuery, DigestedQuery};
use super::reply::ReplySender;
use super::types::ServingAt;
use crate::pg::protocol::backend::TransactionStatus;
use crate::pg::protocol::session::ResultFormats;
use crate::proxy::{ClientSocket, ExplainSpec};
use crate::query::keying_settings::KeyingSettings;
use crate::query::{Fingerprint, SessionKey};
use crate::timing::QueryTiming;

pub(crate) use super::serve_decision::AdmitAction;

mod cdc_command;
mod query_command;

pub(crate) use cdc_command::{
    CdcCommand, CdcValue, PartitionCreated, SchemaChange, cdc_values_convert,
};
pub(crate) use query_command::{
    MvBuildOutcome, PopulationMerge, QueryCommand, RegisterRequest, ResolveRequest, ResolveResult,
    SubsumptionResult,
};

/// Notifications from writer to dispatch for coalescing queue drain.
pub(crate) enum WriterNotify {
    /// Population completed — query is Ready.
    Ready {
        fingerprint: Fingerprint,
        at: ServingAt,
    },
    /// Population failed.
    Failed { fingerprint: Fingerprint },
}

/// Whether the pipeline includes a Describe and which type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum PipelineDescribe {
    /// No Describe in the pipeline
    #[default]
    None,
    /// Describe('S'), and whether it came before the Bind: origin answers in
    /// message order, so the two orders are different reply bytes.
    Statement { before_bind: bool },
    /// Describe('P') — serve path should include RowDescription only
    Portal,
}

/// Origin's answer to a statement Describe, as it was relayed when the
/// statement was first described. A statement's description names no portal,
/// so its RowDescription carries format zero whatever a Bind asks for.
#[derive(Debug, Clone)]
pub struct StatementDescription {
    pub parameter_description: Bytes,
    pub row_description: Bytes,
}

/// A pipeline's Describe with what a cache hit answers it from.
#[derive(Debug, Clone, Default)]
pub enum DescribeReply {
    /// No Describe in the pipeline.
    #[default]
    None,
    /// Describe('S'): origin's stored description, replayed.
    Statement {
        description: StatementDescription,
        before_bind: bool,
    },
    /// Describe('P'): the cache database describes its own portal.
    Portal,
}

impl DescribeReply {
    /// Which Describe this answers.
    pub fn kind(&self) -> PipelineDescribe {
        match self {
            Self::None => PipelineDescribe::None,
            Self::Statement { before_bind, .. } => PipelineDescribe::Statement {
                before_bind: *before_bind,
            },
            Self::Portal => PipelineDescribe::Portal,
        }
    }
}

/// Buffered extended-protocol message slices (Parse/Bind/Describe/Execute), one
/// refcounted `Bytes` per message. Inline-stored for the common ≤4-message
/// segment (cacheable shape) so accumulation never touches the heap; spills only
/// for dirty multi-prep batches, which take the forward path anyway.
pub(crate) type MessageSlices = SmallVec<[Bytes; 4]>;

/// Concatenate refcounted message slices into one contiguous buffer, for the
/// (cold) forward-to-origin / error fallback paths. Cache hits drop the slices
/// without ever concatenating.
pub(crate) fn slices_concat(slices: &[Bytes]) -> BytesMut {
    let mut out = BytesMut::with_capacity(slices.iter().map(Bytes::len).sum());
    for s in slices {
        out.extend_from_slice(s);
    }
    out
}

/// How far a cache request runs its portal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PortalRun {
    /// To its end: an Execute with no row limit.
    Whole,
    /// At most this many rows, then PortalSuspended when it sent that many.
    Limit(NonZeroU32),
    /// Not at all yet: a Bind with no Execute in its unit, whose result is
    /// stored for the portal's later frames (ADR-076).
    Store,
}

impl PortalRun {
    /// The row limit, `None` for a run to the end or none at all.
    pub fn max_rows(self) -> Option<NonZeroU32> {
        match self {
            Self::Limit(max_rows) => Some(max_rows),
            Self::Whole | Self::Store => None,
        }
    }
}

/// Pipeline context for atomic extended query dispatch.
/// Contains the raw Parse/Bind/Describe bytes buffered by the proxy,
/// used for origin fallback on cache miss.
pub struct PipelineContext {
    /// All buffered messages (Parse + Bind + optional Describe), one refcounted
    /// slice per message in order. Concatenated and forwarded to origin only on
    /// cache miss (Forward reply); dropped untouched on a hit.
    pub buffered_bytes: MessageSlices,
    /// The pipeline's Describe, and what a hit answers it from.
    pub describe: DescribeReply,
    /// Whether Parse was buffered in this pipeline.
    /// False for Bind-only pipelines (named statement re-execution without Parse).
    pub has_parse: bool,
    /// Whether Bind was buffered in this pipeline. Always true: the unit plan
    /// dispatches an Execute only when its Bind is in the same unit.
    pub has_bind: bool,
    /// Whether the serve path should append ReadyForQuery after this execute's
    /// response. True for a Sync-terminated dispatch's trailing execute; false
    /// for non-trailing executes and Flush dispatches (one Sync ⇒ one RFQ).
    pub emit_rfq: bool,
    /// How far the serve runs the portal.
    pub portal_run: PortalRun,
    /// The proxy can have origin hold the portal too, so a serve that keeps
    /// the portal may keep the first rows of a long result and leave the
    /// rest to origin (ADR-077).
    pub rest_on_origin: bool,
}

/// Message types for communication between proxy and cache
#[derive(Debug)]
pub enum CacheMessage {
    Query(BytesMut, DigestedQuery),
    QueryParameterized(BytesMut, DigestedQuery, QueryParameters, ResultFormats),
    /// `SELECT pgcache_explain(...)` — normally intercepted by the dispatch, but
    /// the second field carries the original simple-query bytes so a fallback
    /// path (cache unavailable) can still forward it to origin (which reports
    /// the unknown function) rather than send an empty frame (PGC-345).
    Explain(ExplainSpec, BytesMut),
}

impl CacheMessage {
    /// Extracts the raw query data buffer, discarding the parsed query information.
    pub fn into_data(self) -> BytesMut {
        match self {
            CacheMessage::Query(data, _) | CacheMessage::QueryParameterized(data, _, _, _) => data,
            CacheMessage::Explain(_, data) => data,
        }
    }

    /// The parsed cacheable query, for a `Query`/`QueryParameterized` message;
    /// `None` for `Explain` (which isn't a real table read).
    pub fn cacheable_query(&self) -> Option<&CacheableQuery> {
        match self {
            CacheMessage::Query(_, query) | CacheMessage::QueryParameterized(_, query, _, _) => {
                Some(query.cacheable())
            }
            CacheMessage::Explain(..) => None,
        }
    }
}

/// State of data stream processing
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataStreamState {
    Incomplete,
    Complete,
}

/// Reply sent from cache back to the proxy. Always returns the leased client
/// write half (`socket`) so the connection can resume; `outcome` carries what
/// the serve pool did. The socket return is kept orthogonal to the outcome so no
/// path can forget it.
#[derive(Debug)]
pub struct CacheReply {
    /// The leased client write half, returned to the connection.
    pub socket: ClientSocket,
    pub outcome: CacheOutcome,
}

/// What the serve pool did with a dispatched query (see [`CacheReply`]).
#[derive(Debug)]
pub enum CacheOutcome {
    /// Query completed successfully. Worker wrote the full response to the client.
    Complete(Option<QueryTiming>),
    /// As `Complete`, for a row-limited Execute inside a block: what the
    /// portal's later frames are answered from (ADR-076).
    Kept(StoredPortal, Option<QueryTiming>),
    /// Nothing was sent. The serve kept the first rows of a longer result:
    /// origin is to hold the portal for the rest, bound from the request's
    /// frames, which the bytes are (ADR-077).
    Prefix(StoredPortal, BytesMut, QueryTiming),
    /// A page of a stored portal was not read and nothing was sent: its
    /// rows are not known to be the first rows of origin's portal, which
    /// answers instead (ADR-077).
    Unproven,
    /// Query should be forwarded to origin (cache miss or not cacheable).
    /// Contains buffered bytes for origin (or just execute_data if no pipeline),
    /// plus the per-query timing struct so the proxy can continue stamping
    /// forward-path stages and record full per-stage histograms when the
    /// forward completes.
    Forward(BytesMut, QueryTiming),
    /// Query execution failed. Contains buffered bytes for origin fallback.
    Error(BytesMut),
    /// The serve failed after bytes reached the client inside a transaction
    /// block: the client was sent an ErrorResponse and the connection must
    /// close (no ReadyForQuery can describe origin's still-healthy block).
    Abandon,
}

/// Message from proxy containing query and connection details
pub struct ProxyMessage {
    pub message: CacheMessage,
    /// Socket for sending response data directly to the client
    pub client_socket: ClientSocket,
    pub reply_tx: ReplySender<CacheReply>,
    /// What the read is keyed under: the resolved search_path and the
    /// literal settings at this read's scope.
    pub keying: Arc<KeyingSettings>,
    /// The read's session key when the proxy could hash it once at the slot
    /// (`None` for a parameterized read with binds, keyed after substitution).
    pub session_key: Option<SessionKey>,
    /// The client's rendering settings at this read's scope (PGC-287).
    pub output_settings: Arc<OutputSettings>,
    /// The role in force at this read's scope, whose privileges a hit is
    /// checked against (PGC-463).
    pub effective_role: EcoString,
    /// Per-query timing data
    pub timing: QueryTiming,
    /// Pipeline context for atomic extended query dispatch.
    /// None for simple queries and cold-path extended queries (no pipeline active).
    pub pipeline: Option<PipelineContext>,
    /// The client's transaction status, echoed in the trailing ReadyForQuery a
    /// cache serve appends (in-transaction serving, PGC-387).
    pub transaction_status: TransactionStatus,
}
