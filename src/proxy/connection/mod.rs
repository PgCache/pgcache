use std::collections::VecDeque;
use std::sync::Arc;

use ecow::EcoString;
use lru::LruCache;
use tokio_util::bytes::Bytes;

use super::cacheability_memo::CacheabilityCache;
use super::{ProxyMode, ProxyStatus};
use crate::catalog::SharedFunctionCatalog;
use crate::pg::OriginSnapshot;
use crate::proxy::cacheability_store::CacheabilityStore;
use crate::settings::SslMode;
use crate::tls::TlsAcceptor;
use crate::{
    cache::CacheDispatchHandle,
    pg::protocol::backend::TransactionStatus,
    proxy::egress::{EgressQueue, SlotId},
    proxy::exchange::ExchangeQueue,
};

mod block_snapshot;
mod cache_batch;
mod cache_outcome;
mod cache_read;
mod describe_cache;
mod describe_synth;
mod extended;
mod extended_buffer;
mod io;
mod origin;
mod plan;
mod probe;
mod relay;
mod request_transaction;
mod rls;
mod session;
mod session_sql;
mod stored_portal;
mod telemetry;
mod transaction_isolation;
mod unit;
mod write_log;

use super::origin_stream::origin_connect;
use crate::proxy::session_settings::{IsolationState, SessionSettings};
use block_snapshot::BlockSnapshot;
use cache_batch::CacheSlot;
use describe_cache::{DESCRIBE_CACHE_CAPACITY, DescribeCacheEntry, DescribeKey};
use extended_buffer::{ExtendedPending, ReplyEffect};
pub(super) use relay::connection_task;
use request_transaction::RequestLanding;
use session::Session;
use telemetry::QueryTelemetry;
use transaction_isolation::BlockOpening;
use write_log::WriteLog;

/// Per-connection values cloned into every accepted connection's task.
#[derive(Clone)]
pub(super) struct ConnectionContext {
    pub(super) ssl_mode: SslMode,
    pub(super) server_name: EcoString,
    pub(super) origin_database: EcoString,
    pub(super) dispatch_handle: CacheDispatchHandle,
    pub(super) tls_acceptor: Option<Arc<TlsAcceptor>>,
    pub(super) function_catalog: SharedFunctionCatalog,
    pub(super) cacheability_store: Arc<CacheabilityStore>,
}

/// The probes around the Bind of a portal the cache stored the first rows
/// of.
struct PortalProbe {
    portal: EcoString,
    /// Origin's snapshot ahead of the Bind, once answered.
    before: Option<OriginSnapshot>,
}

/// Manages state for a single client connection.
/// Encapsulates transaction state, query fingerprint cache, and protocol state.
pub(super) struct ConnectionState {
    /// data waiting to be written to origin
    origin_write_buf: VecDeque<Bytes>,

    /// Ordered queue of pending client-bound responses (origin relay, synth,
    /// cache). The single source of truth for client response ordering; see
    /// [`EgressQueue`].
    egress: EgressQueue<CacheSlot>,

    /// What is on the origin socket, in wire order, and who each reply is
    /// for; see [`ExchangeQueue`]. Everything written to `origin_write_buf`
    /// that origin answers has an exchange here.
    exchanges: ExchangeQueue<SlotId, ReplyEffect, BlockOpening>,

    /// Per-connection cacheability memo: bounded handles into the shared
    /// interning store.
    cacheability_cache: CacheabilityCache,

    /// Origin's transaction status as of the last ReadyForQuery. Cache serves
    /// echo it in their own ReadyForQuery, and only `InTransaction` (never
    /// `Failed`) may be cache-served inside a block (PGC-387).
    transaction_status: TransactionStatus,

    /// The open block's isolation level, settled at the ReadyForQuery that
    /// answers the statement which opened it; tightened by `SET
    /// TRANSACTION`. Meaningless outside a block.
    block_isolation: IsolationState,

    /// Where the next statement of the request being forwarded lands.
    request_landing: RequestLanding,
    /// A statement of the request being forwarded, or one whose reply is on
    /// its way, may have changed how origin resolves an unqualified name:
    /// the session settings do not hold the change yet.
    name_resolution_unanswered: bool,

    /// Whether the client has run a query in the open transaction, which
    /// takes its snapshot. An injected `SELECT` waits for one rather than
    /// take the snapshot itself.
    block_snapshot: BlockSnapshot,

    /// The portal whose Bind origin was sent with a probe either side, until
    /// both are answered (ADR-077).
    portal_probe: Option<PortalProbe>,

    /// A cache serve was abandoned mid-response inside a block: the connection
    /// closes once the serve returns so origin rolls the block back.
    close_requested: bool,

    /// Current proxy mode (reading, writing to client/origin/cache)
    proxy_mode: ProxyMode,

    /// Proxy status (normal or degraded if cache is unavailable)
    proxy_status: ProxyStatus,

    /// Extended protocol: the statements and portals that exist, for the
    /// client and on origin.
    session: Session,

    /// The tracked session settings and the views dispatch reads from them:
    /// the resolved search_path and the isolation default (PGC-287).
    session_settings: SessionSettings,

    /// Query timing instrumentation
    telemetry: QueryTelemetry,

    /// Function volatility map for cacheability checks
    function_catalog: SharedFunctionCatalog,

    /// Extended query protocol pipeline state
    extended: ExtendedPending,

    /// Configured origin database name for client database validation
    origin_database: EcoString,

    /// Caching disabled for this connection (e.g., client targets a different database)
    cache_disabled: bool,

    /// Describe-response cache keyed by `(sql, parameter_oids)`; populated on
    /// each forwarded Parse+Describe, consulted by the Parse-only synthesize
    /// path so repeat prepares skip the origin round-trip.
    describe_cache: LruCache<DescribeKey, DescribeCacheEntry>,

    /// Per-connection read-after-write log (PGC-124): the writes this connection
    /// forwarded to origin, aggregated per table, so a subsequent cacheable read
    /// on this connection is forwarded rather than served stale while those
    /// writes are in the commit→CDC-apply window.
    write_log: WriteLog,

    /// Handle to the current cache generation, used to read the CDC apply
    /// watermark for draining `write_log`. Read through this (never a cached
    /// `Arc`) so a cache restart never surfaces a stale-high watermark (PGC-124).
    dispatch_handle: CacheDispatchHandle,
}
