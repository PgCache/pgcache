use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use ecow::EcoString;
use tokio::sync::Notify;
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::bytes::BytesMut;

use super::coalesce_queue::CoalesceQueue;
use super::explain::ExplainJob;
use super::messages::{
    CacheReply, DescribeReply, MessageSlices, PipelineContext, PortalRun, QueryCommand,
};
use super::mv::MvServe;
use super::output_settings::OutputSettings;
use super::portal_proof::{OriginRead, ReadStamp};
use super::portal_snapshot::{KeptQuery, PagePart};
use super::query::{RequestQuery, RowLimit};
use super::reg_bucket::RegRateBucket;
use super::reply::ReplySender;
use super::types::{CacheStateView, SharedQueryShape, SharedResolvedQuery};
use crate::cache::Generation;
use crate::pg::protocol::backend::TransactionStatus;
use crate::pg::protocol::session::ResultFormats;
use crate::proxy::ClientSocket;
use crate::query::keying_settings::KeyingSettings;
use crate::query::{Fingerprint, SessionKey};
use crate::settings::DynamicConfigHandle;
use crate::timing::QueryTiming;

mod coalesce;
mod dispatch;
mod explain;
mod handle;
mod identity;
mod page;
mod ready;
mod register;
mod request;
mod serve;

pub use handle::{CacheDispatchHandle, CacheDispatchPublisher, CacheDispatchUpdater};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueryType {
    Simple,
    Extended,
}

/// A client waiting to receive coalesced response bytes from a shared serve execution.
pub struct CoalescedClient {
    pub client_socket: ClientSocket,
    pub reply_tx: ReplySender<CacheReply>,
    pub timing: QueryTiming,
    /// Pre-computed origin fallback bytes (pipeline.buffered_bytes or raw data).
    pub data: BytesMut,
}

pub struct QueryRequest {
    pub query_type: QueryType,
    pub data: BytesMut,
    pub query: RequestQuery,
    /// The LIMIT and OFFSET with their bind values in place.
    pub limit: RowLimit,
    pub result_formats: ResultFormats,
    pub client_socket: ClientSocket,
    pub reply_tx: ReplySender<CacheReply>,
    /// What the read is keyed under: the resolved search_path and the
    /// literal settings at this read's scope.
    pub keying: Arc<KeyingSettings>,
    /// The read's session key when the proxy hashed it at the slot.
    pub session_key: Option<SessionKey>,
    /// The client's rendering settings at this read's scope (PGC-287).
    pub output_settings: Arc<OutputSettings>,
    /// The role in force at this read's scope (PGC-463).
    pub effective_role: EcoString,
    /// Per-query timing data
    pub timing: QueryTiming,
    /// Pipeline context from the proxy (None for simple queries and cold-path extended)
    pub pipeline: Option<PipelineContext>,
    /// The client's transaction status for the trailing ReadyForQuery.
    pub transaction_status: TransactionStatus,
    /// Set by the dispatch of a hit: see [`ServeRequest::kept_rows`].
    pub kept_rows: Option<u64>,
}

/// Request sent to cache serve for executing cached queries.
pub struct ServeRequest {
    pub fingerprint: Fingerprint,
    pub query_type: QueryType,
    pub data: BytesMut,
    /// The query as registered: what the serve reads, for the memo.
    pub bound: SharedResolvedQuery,
    /// Parameterized serve shape (literal-free SQL + ordered literal values):
    /// the shape-keyed prepared statement a source-row serve runs (PGC-294).
    pub serve_shape: SharedQueryShape,
    /// Generation number for row tracking in pgcache_pgrx extension
    pub generation: Generation,
    /// Serve from the MV (carrying its aliased output column names) or
    /// from source rows. Decided on the dispatch path.
    pub mv: MvServe,
    /// Applied on the serve connection before the SELECT so the cache DB
    /// renders as origin would for this client (PGC-287).
    pub output_settings: Arc<OutputSettings>,
    pub result_formats: ResultFormats,
    pub client_socket: ClientSocket,
    pub reply_tx: ReplySender<CacheReply>,
    /// Per-query timing data
    pub timing: QueryTiming,
    /// The LIMIT and OFFSET the serve reads: the query's own, cut to the
    /// row limit of `portal_run`.
    pub limit: RowLimit,
    /// How far the serve runs the portal. A reply that fills a row limit
    /// ends in PortalSuspended instead of CommandComplete.
    pub portal_run: PortalRun,
    /// The portal outlives this request: the serve keeps what the portal's
    /// later Executes read (ADR-076), and `limit` is the query's own.
    pub portal_keep: bool,
    /// Most rows the serve keeps of the result when it may leave the rest
    /// to origin; a longer result keeps this many and sends nothing
    /// (ADR-077). `None` keeps the whole result.
    pub kept_rows: Option<u64>,
    /// Whether the serve path should append ReadyForQuery after this execute's
    /// response (the trailing execute of a Sync-terminated dispatch).
    pub emit_rfq: bool,
    /// The client's transaction status for that ReadyForQuery.
    pub transaction_status: TransactionStatus,
    /// Whether Parse was buffered in the pipeline.
    /// False for Bind-only pipelines (named statement re-execution without Parse).
    pub has_parse: bool,
    /// Whether the serve answers a Bind. False for a simple query; an
    /// extended request always carries its Bind.
    pub has_bind: bool,
    /// The pipeline's Describe, and what the serve answers it from.
    pub describe: DescribeReply,
    /// Buffered message slices for origin fallback on serve error. Concatenated
    /// only on that (cold) path; a successful serve drops them untouched.
    pub forward_bytes: Option<MessageSlices>,
    /// Additional clients to receive the same response bytes.
    /// Empty for non-coalesced requests.
    pub coalesced: Vec<CoalescedClient>,
}

impl ServeRequest {
    /// The trailing ReadyForQuery this serve appends: simple-query clients
    /// always expect one, extended clients when their trailing Execute carried
    /// the Sync. Its status byte echoes the client's transaction state.
    pub fn trailing_rfq(&self) -> Option<&'static [u8]> {
        (self.query_type == QueryType::Simple || self.emit_rfq)
            .then(|| self.transaction_status.ready_for_query_message())
    }
}

/// A unit of work for the serve pool: a normal cache serve, or a one-shot
/// `pgcache_explain` (PGC-345). Both borrow a pooled cache connection from the
/// same loop; the explain variant uses a dedicated handler.
// `ServeRequest` is large and travels the serve hot path by value (as it did
// before this enum existed); boxing it to shrink the variant gap would add a
// per-serve allocation, so the size difference is accepted here.
#[allow(clippy::large_enum_variant)]
pub enum ServeJob {
    Query(ServeRequest),
    Explain(ExplainJob),
    Page(PageJob),
}

/// Frames on stored portals answered from their snapshots (ADR-076).
pub struct PageJob {
    pub parts: Vec<PagePart>,
    /// Set for the first page of a portal origin holds too: the page is
    /// read only once its rows are known to be origin's (ADR-077).
    pub proof: Option<PageProof>,
    /// Origin holds the page's portal too and answers if the page is not
    /// read: a page that cannot be read is handed back with nothing sent.
    pub origin_answers: bool,
    /// The client's rendering settings now: each page renders under the
    /// settings current when it is fetched.
    pub output_settings: Arc<OutputSettings>,
    pub client_socket: ClientSocket,
    pub reply_tx: ReplySender<CacheReply>,
    pub timing: QueryTiming,
}

/// What tells whether a stored portal's rows are the first rows of origin's.
pub struct PageProof {
    pub query: KeptQuery,
    pub stamp: ReadStamp,
    pub read: OriginRead,
}

impl ServeJob {
    /// The job's timing struct, for the serve loop's per-job stamps.
    pub fn timing_mut(&mut self) -> &mut QueryTiming {
        match self {
            ServeJob::Query(request) => &mut request.timing,
            ServeJob::Explain(job) => &mut job.timing,
            ServeJob::Page(job) => &mut job.timing,
        }
    }
}

/// Per-connection inline dispatch against the cache: routes queries and
/// delegates writes to the writer thread. `Send + Clone`; each connection holds
/// one (via the watch handle) and dispatches against it directly.
#[derive(Clone)]
pub struct CacheDispatch {
    query_tx: UnboundedSender<QueryCommand>,
    serve_tx: UnboundedSender<ServeJob>,
    state_view: Arc<CacheStateView>,
    dynamic: DynamicConfigHandle,
    waiting: Arc<CoalesceQueue>,
    /// CDC-liveness flag (set by the CDC thread). While CDC is down, queries are
    /// forwarded to origin rather than served from cache, to avoid stale reads.
    cdc_connected: Arc<AtomicBool>,
    /// Prompts the CDC thread for a keepalive from origin's sender: what a
    /// first page waits on to learn where the stream stands (ADR-077).
    watermark_nudge: Arc<Notify>,
    /// PGC-277 prototype: caps the new-registration admit rate.
    reg_bucket: Arc<RegRateBucket>,
}
