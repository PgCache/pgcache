use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use ecow::EcoString;
use lru::LruCache;
use tokio::sync::watch;
use tokio::{io::AsyncWriteExt, net::TcpStream, select};
use tokio_stream::StreamExt;
use tokio_util::{
    bytes::{Buf, Bytes, BytesMut},
    codec::FramedRead,
};
use tracing::{debug, error, instrument, trace, warn};

use super::block_snapshot::BlockSnapshot;
use super::cache_batch::{
    BatchEnd, CacheSlot, Dispatched, ExtendedServing, PageOrigin, PageSlot, ServingSlot,
};
use super::extended_buffer::session_reply_effect;
use super::request_transaction::RequestLanding;
use super::session::Session;
use super::unit::UnitEnd;
use super::{
    ConnectionState, DESCRIBE_CACHE_CAPACITY, ExtendedPending, IsolationState, OriginReadHalf,
    OriginWriteHalf, QueryTelemetry, RawDecision, RawForwardCause, RawForwardReason,
    TransactionForwardReason, WriteLog, forward_cause, origin_connect,
};
use crate::cache::query::SubstitutedQuery;
use crate::catalog::SharedFunctionCatalog;
use crate::pg::protocol::encode::SERVE_ERROR_MSG;
#[cfg(feature = "fault-injection")]
use crate::pg::protocol::encode::notice_response_encode;
use crate::proxy::CacheabilityStore;
use crate::proxy::ParseError;
use crate::proxy::cacheability_memo::CacheabilityCache;
use crate::proxy::client_stream::{ClientSocket, ClientStream, OwnedClientReadHalf};
use crate::proxy::query::{Action, ForwardReason, handle_query};
use crate::proxy::session_settings::SessionSettings;
use crate::proxy::{ConnectionError, ConnectionResult, ProxyMode, ProxyStatus};
use crate::query::ast::SessionDigest;
use crate::query::guc::Guc;
use crate::query::transform::SessionTermError;
use crate::query::write::{SessionEffect, StatementEffects};
use crate::result::ReportExt;
use crate::{
    cache::{
        CacheDispatchHandle, CacheMessage, CacheOutcome, CacheReply, Delivery, PageJob,
        ProxyMessage, ReplySlot, StoredPortal,
        messages::{PipelineContext, slices_concat},
    },
    pg::protocol::{
        ProtocolError,
        backend::{
            PgBackendMessage, PgBackendMessageCodec, TransactionStatus, parameter_status_parse,
        },
        frontend::{
            PgFrontendMessage, PgFrontendMessageCodec, PgFrontendMessageType,
            startup_message_parameter,
        },
    },
    proxy::egress::EgressQueue,
    proxy::exchange::ExchangeQueue,
    settings::SslMode,
    telemetry::pg_version_set,
    timing::{QueryId, QueryTiming},
    tls::{self},
};

/// Process-global "log at most once per window" gate, shared across all
/// connections. A flapping cache subsystem can drop one client per query; this
/// keeps the operator-facing warning to a single line per window per call site
/// rather than one per affected client. `last` is per-call-site state holding
/// the last emit time in whole seconds since first use (`u64::MAX` = never).
fn log_gate(last: &AtomicU64, window_secs: u64) -> bool {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    let now = START.elapsed().as_secs();
    let prev = last.load(Ordering::Relaxed);
    if prev != u64::MAX && now.wrapping_sub(prev) < window_secs {
        return false;
    }
    last.compare_exchange(prev, now, Ordering::Relaxed, Ordering::Relaxed)
        .is_ok()
}

/// Window for the cache-down operator warnings, in seconds.
const CACHE_DOWN_LOG_WINDOW_SECS: u64 = 5;

/// Gate state: cache died with a query in flight (client connection dropped).
static CACHE_DEAD_INFLIGHT_LOG: AtomicU64 = AtomicU64::new(u64::MAX);

/// Gate state: cache unavailable at dispatch (connections degraded to origin).
static CACHE_DEGRADED_LOG: AtomicU64 = AtomicU64::new(u64::MAX);

/// Guard that decrements active connections gauge when dropped.
struct ActiveConnectionGuard;

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        crate::metrics::handles().conn.active.decrement(1.0);
    }
}

#[instrument(skip_all)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
#[allow(clippy::too_many_arguments)]
async fn handle_connection(
    client_stream: ClientStream,
    addrs: Vec<SocketAddr>,
    ssl_mode: SslMode,
    server_name: &str,
    dispatch_handle: CacheDispatchHandle,
    function_catalog: SharedFunctionCatalog,
    origin_database: EcoString,
    cacheability_store: Arc<CacheabilityStore>,
) -> ConnectionResult<()> {
    // Track active connections - guard ensures decrement on any exit path
    crate::metrics::handles().conn.active.increment(1.0);
    let _connection_guard = ActiveConnectionGuard;

    // Connect to origin database (with TLS if required)
    let mut origin_stream = origin_connect(&addrs, ssl_mode, server_name)
        .await
        .attach_loc("connecting to origin")?;

    // Split origin stream (borrowed halves with .writable() support)
    let (origin_read, origin_write) = origin_stream.split();
    let origin_framed_read = FramedRead::new(origin_read, PgBackendMessageCodec::default());

    // Split the client stream into OWNED halves with one reactor registration.
    // The connection keeps the read half (framed) and owns the write half
    // (`socket`), which it leases to the cache worker per query — no per-query
    // `dup`. `socket` is a plain owned value; while it is lent to the worker
    // there is simply no `socket` binding to write through.
    let (client_read, mut socket) = client_stream.into_split();
    let client_framed_read = FramedRead::new(client_read, PgFrontendMessageCodec::default());

    let mut cacheability_epoch = cacheability_store.epoch_subscribe();
    let mut state = ConnectionState::new(
        function_catalog,
        origin_database,
        cacheability_store,
        dispatch_handle.clone(),
    );

    // Reused for every query's reply: allocated once here instead of a per-query
    // oneshot, keeping the serve hot path allocation-free.
    let reply_slot = Arc::new(ReplySlot::<CacheReply>::default());

    tokio::pin!(origin_framed_read);
    tokio::pin!(client_framed_read);
    tokio::pin!(origin_write);

    loop {
        match state.proxy_mode {
            ProxyMode::Read => {
                if let Err(err) = state
                    .connection_select(
                        &mut origin_framed_read,
                        &mut client_framed_read,
                        &mut origin_write,
                        &mut socket,
                        &mut cacheability_epoch,
                    )
                    .await
                {
                    debug!("read error [{}]", err);
                    break;
                }
            }
            ProxyMode::OriginSettle => {
                if state.settle_pending() {
                    if let Err(err) = state
                        .connection_select_drain(
                            &mut origin_framed_read,
                            &mut origin_write,
                            &mut socket,
                        )
                        .await
                    {
                        debug!("read error [{}]", err);
                        break;
                    }
                    continue;
                }
                state.proxy_mode = ProxyMode::Read;
                if let Some(end) = state.extended.held.take() {
                    state.unit_end(end).await;
                }
            }
            ProxyMode::OriginDrain => {
                // The cacheable query is queued in the egress queue. `cache_dispatch`
                // returns it (and marks its slot serving) only once the slot has
                // reached the head; until then we drain origin and flush earlier
                // responses without reading the client (no read-ahead), so the
                // cache response can't jump ahead of an in-flight origin response.
                // A probe in flight resolves what the read is keyed under or
                // the level of the block it runs in, so the slot waits for its
                // reply.
                let dispatched = if state.read_probe_pending() || state.held_probe_release() {
                    None
                } else {
                    state.egress.cache_dispatch()
                };
                let Some(slot) = dispatched else {
                    if let Err(err) = state
                        .connection_select_drain(
                            &mut origin_framed_read,
                            &mut origin_write,
                            &mut socket,
                        )
                        .await
                    {
                        debug!("read error [{}]", err);
                        break;
                    }
                    continue;
                };

                let (msg, pipeline, serving) = match slot.dispatch() {
                    Dispatched::Read(msg, pipeline, serving) => (msg, pipeline, serving),
                    Dispatched::Page(PageSlot { parts, mut origin }) => {
                        let Some(dispatch) = dispatch_handle.current() else {
                            // The stored rows went with the cache database.
                            if let Some(origin) = origin {
                                debug!("cache unavailable; origin answers a stored portal's page");
                                state.page_origin_answer(*origin);
                                continue;
                            }
                            debug!("cache unavailable with stored portal pages to read; closing");
                            let _ = socket.write_all(SERVE_ERROR_MSG).await;
                            break;
                        };
                        let job = PageJob {
                            parts,
                            proof: origin.as_mut().and_then(|origin| origin.proof.take()),
                            origin_answers: origin.is_some(),
                            output_settings: state
                                .session_settings
                                .output_settings(state.in_transaction()),
                            client_socket: socket,
                            reply_tx: reply_slot.sender(),
                            timing: QueryTiming::new(QueryId::new(0), Instant::now()),
                        };
                        dispatch.page_dispatch(job).await;
                        match state
                            .cache_serve_wait(
                                &mut origin_framed_read,
                                &mut origin_write,
                                &reply_slot,
                                ServingSlot::Page(origin),
                            )
                            .await
                        {
                            Ok(returned) => {
                                socket = returned;
                                if state.close_requested {
                                    debug!("closing connection after a failed stored portal page");
                                    break;
                                }
                            }
                            Err(err) => {
                                debug!("cache serve error [{}]", err);
                                break;
                            }
                        }
                        continue;
                    }
                };

                // The cache query is in hand and its slot is serving. Resolve
                // search_path; if unknown, forward to origin instead of caching —
                // except `pgcache_explain`, which resolves against the cached
                // query's stored form and doesn't use the client's search_path,
                // so dispatch it even on the first (unresolved) statement (PGC-345).
                let in_block = state.in_transaction();
                let keying = match state.session_settings.serve_keying(in_block) {
                    Ok(keying) => keying,
                    Err(_) if matches!(msg, CacheMessage::Explain(..)) => {
                        state.session_settings.keying_label(in_block)
                    }
                    Err(reason) => {
                        debug!("{}, forwarding to origin", reason.describe());
                        crate::metrics::handles().query.uncacheable.increment(1);
                        state.cache_slot_forward_to_origin(msg, pipeline, serving);
                        continue;
                    }
                };
                // A read over a row-level-secured relation is keyed on the
                // session values its policies read as well (PGC-113), and a
                // read with session terms of its own on their folded values
                // (PGC-580); a value the session cannot supply forwards.
                let keying = match msg.cacheable_query() {
                    Some(cq) => match state.session_keying_apply(keying, cq, in_block) {
                        Ok(keying) => keying,
                        Err(reason) => {
                            debug!("{reason}, forwarding to origin");
                            let m = crate::metrics::handles();
                            m.query.uncacheable.increment(1);
                            if matches!(reason, SessionTermError::ValueRejected { .. }) {
                                m.query.rls_forward_unsupported.increment(1);
                            } else {
                                m.query.rls_forward_setting_unknown.increment(1);
                            }
                            state.cache_slot_forward_to_origin(msg, pipeline, serving);
                            continue;
                        }
                    },
                    None => keying,
                };
                crate::metrics::handles().query.cacheable.increment(1);
                // Hashed once here for the gate, the timing id and dispatch. A
                // parameterized read is keyed on its placeholders and values,
                // never on a substituted tree.
                let session_key = match &msg {
                    CacheMessage::Query(_, cq) => Some(keying.session_key(cq.session_digest())),
                    CacheMessage::QueryParameterized(_, cq, parameters, _)
                        if parameters.is_empty() =>
                    {
                        Some(keying.session_key(cq.session_digest()))
                    }
                    CacheMessage::QueryParameterized(_, cq, parameters, _) => {
                        Some(keying.session_key_with_parameters(cq.session_digest(), parameters))
                    }
                    CacheMessage::Explain(..) => None,
                };

                // Transaction gate (PGC-387): inside a block, serve only when the
                // block is healthy and READ COMMITTED. Checked here, not at
                // message time, because every earlier response (a pipelined
                // BEGIN's RFQ, an error that failed the block) has been sealed
                // by the time the slot reaches the head.
                if let Err(reason) = state.transaction_serve_check() {
                    let m = crate::metrics::handles();
                    match reason {
                        TransactionForwardReason::Failed => m.txn.forward_failed.increment(1),
                        TransactionForwardReason::IsolationUnknown => {
                            m.txn.forward_isolation_unknown.increment(1);
                        }
                        TransactionForwardReason::IsolationStrict => {
                            m.txn.forward_isolation_strict.increment(1);
                        }
                    }
                    debug!(?reason, "in-transaction read forwarded to origin");
                    state.cache_slot_forward_to_origin(msg, pipeline, serving);
                    continue;
                }

                // Read-after-write gate (PGC-124): if this cacheable read could
                // be superseded by a still-pending write on this connection,
                // forward it to origin rather than serve a value that predates
                // the write. Skipped when the log is empty (the common case).
                if !state.write_log.is_empty() {
                    if let Some(watermark) = state.dispatch_handle.settled_lsn() {
                        state.write_log.purge(watermark);
                    }
                    if let Some(cq) = msg.cacheable_query() {
                        // Look the read's registered form up only when a
                        // pending write names one of its tables: the form
                        // gives the gate the exact relations (PGC-542) and the
                        // row-level ranges (PGC-369/381/382) it decides with.
                        let concerned = state.write_log.names_pending(cq.tree().table_names());
                        // Under the extended protocol the read still carries `$n`
                        // placeholders here; substitute the bind values so the
                        // gate's fingerprint matches the post-bind form the
                        // cache is registered under.
                        let bound = concerned.then(|| read_query_bound(&msg)).flatten();
                        let read_query = bound.as_ref().map_or(cq.tree(), SubstitutedQuery::tree);
                        let read = concerned
                            .then(|| {
                                let key = session_key.unwrap_or_else(|| {
                                    keying.session_key(SessionDigest::of(read_query))
                                });
                                state.dispatch_handle.cached_query_read_facts(key)
                            })
                            .flatten();
                        let m = crate::metrics::handles();
                        let relations = read.as_ref().map(|facts| &facts.relations);
                        match state.write_log.decide(read_query, relations) {
                            RawDecision::Forward(reason, blocker) => {
                                // Inside a block the intersecting write is the
                                // block's own uncommitted one (never stamped until
                                // commit), which is not a clearance delay: count
                                // it under the transaction gate, not PGC-440's
                                // stage attribution.
                                if state.in_transaction() {
                                    m.txn.forward_pending_write.increment(1);
                                } else {
                                    match reason {
                                        RawForwardReason::Table => {
                                            m.raw.forwards_table.increment(1)
                                        }
                                        RawForwardReason::Connection => {
                                            m.raw.forwards_connection.increment(1)
                                        }
                                    }
                                    let received = state.dispatch_handle.received_lsn();
                                    match forward_cause(blocker, received) {
                                        RawForwardCause::Unstamped => {
                                            m.raw.forward_blocked_unstamped.increment(1);
                                        }
                                        RawForwardCause::DeliveryLag => {
                                            m.raw.forward_blocked_delivery_lag.increment(1);
                                        }
                                        RawForwardCause::ApplyLag => {
                                            m.raw.forward_blocked_apply_lag.increment(1);
                                        }
                                    }
                                }
                                state.cache_slot_forward_to_origin(msg, pipeline, serving);
                                continue;
                            }
                            RawDecision::ServeDisjoint(kinds) => {
                                if kinds.insert {
                                    m.raw.serve_disjoint_insert.increment(1);
                                }
                                if kinds.delete {
                                    m.raw.serve_disjoint_delete.increment(1);
                                }
                                if kinds.update {
                                    m.raw.serve_disjoint_update.increment(1);
                                }
                            }
                            RawDecision::Serve => {}
                        }
                    }
                }

                let reply_tx = reply_slot.sender();
                let timing = state.telemetry.cache_timing_dispatch(session_key);
                // A block keeps origin's portal past the proxy's own Sync;
                // the slot can be queued ahead of the reply that opens one.
                let pipeline = pipeline.map(|mut pipeline| {
                    pipeline.rest_on_origin &=
                        state.transaction_status == TransactionStatus::InTransaction;
                    pipeline
                });

                // Lease the owned write half to the worker for this query.
                let proxy_msg = ProxyMessage {
                    message: msg,
                    client_socket: socket,
                    reply_tx,
                    keying,
                    session_key,
                    output_settings: state.session_settings.output_settings(in_block),
                    effective_role: state.session_settings.effective_role(in_block),
                    timing,
                    pipeline,
                    transaction_status: state.transaction_status,
                };

                // Inline dispatch: the connection dispatches against the shared
                // CacheDispatch directly (inline, no extra hop). A hit goes straight to
                // the worker, a miss/coalesce/registration is handled inline; the
                // reply (and the leased write half) comes back via `reply_rx`.
                match dispatch_handle.current() {
                    Some(mut dispatch) => {
                        // Last resort: under memory pressure drop the interned
                        // verdicts wholesale and let them rebuild. Sampled here
                        // because the dispatch carries the flag for the current
                        // cache generation — the restart supervisor publishes a
                        // new one per generation.
                        state
                            .cacheability_cache
                            .pressure_observe(dispatch.memory_pressure());
                        // The write half is now leased into the dispatch. Await the
                        // reply, which returns it; origin messages buffer in egress
                        // meanwhile and flush once we are back in `Read`.
                        dispatch.dispatch_proxy(proxy_msg).await;
                        match state
                            .cache_serve_wait(
                                &mut origin_framed_read,
                                &mut origin_write,
                                &reply_slot,
                                serving,
                            )
                            .await
                        {
                            Ok(returned) => {
                                // `handle_cache_outcome` set the next mode:
                                // `OriginDrain` to serve the next batched slot,
                                // or `Read` when the batch is done / forwarded.
                                socket = returned;
                                if state.close_requested {
                                    debug!("closing connection after an abandoned in-block serve");
                                    break;
                                }
                            }
                            Err(err) => {
                                debug!("cache serve error [{}]", err);
                                break;
                            }
                        }
                    }
                    None => {
                        // Cache is unavailable: recover the leased write half and
                        // fall back to proxying directly to origin.
                        debug!("cache unavailable");
                        if log_gate(&CACHE_DEGRADED_LOG, CACHE_DOWN_LOG_WINDOW_SECS) {
                            warn!(
                                "cache subsystem unavailable; forwarding connections directly to origin (root cause logged by the cache supervisor)"
                            );
                        }
                        state.proxy_status = ProxyStatus::Degraded;
                        // The query never reaches a worker; disarm so dropping the
                        // sender leaves no stale permit in the reusable reply slot
                        // for the next query's wait to trip over.
                        proxy_msg.reply_tx.disarm();
                        socket = proxy_msg.client_socket;
                        // The cache slot is now serving (message already taken);
                        // forward this entry (lazy-Parsing if origin doesn't know
                        // its statement) plus the rest of the batch + one Sync.
                        let bytes = proxy_msg.pipeline.map_or_else(
                            || proxy_msg.message.into_data(),
                            |p| slices_concat(&p.buffered_bytes),
                        );
                        state.forward_current_and_rest(bytes, serving);
                    }
                }
            }
        }
    }

    // Clean up prepared statements gauge before connection state is dropped
    let remaining_stmts = state.session.named_count();
    if remaining_stmts > 0 {
        // Gauge value; per-connection prepared statement count never approaches 2^53.
        #[allow(clippy::cast_precision_loss)]
        crate::metrics::handles()
            .conn
            .prepared_statements
            .decrement(remaining_stmts as f64);
    }

    match state.proxy_status {
        ProxyStatus::Degraded => Err(ConnectionError::CacheDead.into()),
        ProxyStatus::Normal => Ok(()),
    }
}

/// Handle one accepted client connection end-to-end (TLS negotiation + the
/// proxy loop). Spawned per accept onto the shared multi-thread runtime.
#[instrument(skip_all)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
#[allow(clippy::too_many_arguments)]
pub async fn connection_task(
    socket: TcpStream,
    addrs: Vec<SocketAddr>,
    ssl_mode: SslMode,
    server_name: EcoString,
    dispatch_handle: CacheDispatchHandle,
    tls_acceptor: Option<Arc<tls::TlsAcceptor>>,
    function_catalog: SharedFunctionCatalog,
    origin_database: EcoString,
    cacheability_store: Arc<CacheabilityStore>,
) {
    debug!("task spawn");

    // Negotiate client TLS if configured
    let client_stream = match tls::client_tls_negotiate(socket, tls_acceptor.as_deref()).await {
        Ok(tls::ClientTlsResult::Tls {
            tcp_stream,
            tls_state,
        }) => ClientStream::tls(tcp_stream, tls_state),
        Ok(tls::ClientTlsResult::Plain(stream)) => ClientStream::plain(stream),
        Ok(tls::ClientTlsResult::Closed) => {
            // Peer closed before sending anything (e.g. L4 health check). Drop it
            // without dialing origin.
            debug!("client closed before startup");
            return;
        }
        Err(e) => {
            crate::metrics::handles().conn.errors.increment(1);
            error!("TLS negotiation failed: {}", e);
            return;
        }
    };

    let res = handle_connection(
        client_stream,
        addrs,
        ssl_mode,
        &server_name,
        dispatch_handle,
        function_catalog,
        origin_database,
        cacheability_store,
    )
    .await;

    if let Err(e) = res {
        error!("{}", e);
        crate::metrics::handles().conn.errors.increment(1);
    }

    debug!("task done");
}

/// The read query with bind values substituted, for an extended-protocol
/// (`QueryParameterized`) read that still holds `$n` placeholders. `None` when
/// there is nothing to substitute (simple protocol / no parameters) or the
/// substitution fails — the caller then reasons about the placeholder form,
/// which yields no ranges and forwards conservatively.
fn read_query_bound(msg: &CacheMessage) -> Option<SubstitutedQuery> {
    let CacheMessage::QueryParameterized(_, cq, parameters, _) = msg else {
        return None;
    };
    if parameters.is_empty() {
        return None;
    }
    SubstitutedQuery::bind(cq.cacheable(), parameters).ok()
}

/// Test-only forward tag (`PGCACHE_FAULT_FORWARD_NOTICE`): a cacheable read
/// that falls back to origin is preceded by a NOTICE, so the consistency
/// harness can tell origin-served reads from cache serves (PGC-483).
#[cfg(feature = "fault-injection")]
fn fault_forward_notice_push(egress: &mut EgressQueue<CacheSlot>) {
    static ENABLED: LazyLock<bool> =
        LazyLock::new(|| std::env::var_os("PGCACHE_FAULT_FORWARD_NOTICE").is_some());
    if !*ENABLED {
        return;
    }
    let mut buf = BytesMut::new();
    if notice_response_encode(FORWARD_NOTICE, &mut buf).is_ok() {
        egress.head_origin_prepend(buf.freeze());
    }
}
#[cfg(not(feature = "fault-injection"))]
fn fault_forward_notice_push(_egress: &mut EgressQueue<CacheSlot>) {}

/// The message of the forward tag; the consistency harness matches it verbatim.
#[cfg(feature = "fault-injection")]
const FORWARD_NOTICE: &str = "pgcache: forwarded to origin";

/// Strip `SCRAM-SHA-256-PLUS` from a SASL authentication request's mechanism
/// list, in place: channel binding cannot be supported because the proxy
/// terminates TLS. The post-strip length field (bytes 1-4, big-endian i32,
/// excludes the tag byte) is computed before mutating, so an out-of-range
/// length (unreachable: auth messages are tiny) leaves the message
/// unmodified rather than panicking — the strip is best-effort anyway.
pub(super) fn sasl_plus_mechanism_strip(data: &mut BytesMut) {
    let needle = b"SCRAM-SHA-256-PLUS\0";
    let Some(pos) = data
        .windows(needle.len())
        .position(|window| window == needle)
    else {
        return;
    };
    let Some(new_len) = data
        .len()
        .checked_sub(needle.len() + 1)
        .and_then(|n| i32::try_from(n).ok())
    else {
        return;
    };
    // Remove needle in place using split/unsplit
    let mut tail = data.split_off(pos);
    let after_needle = tail.split_off(needle.len());
    data.unsplit(after_needle);

    #[expect(
        clippy::indexing_slicing,
        reason = "PostgreSQL message format guarantees 5+ bytes"
    )]
    data[1..5].copy_from_slice(&new_len.to_be_bytes());
}

/// Increment the per-reason counter for a forwarded (non-cacheable) statement.
fn forward_reason_metric(reason: ForwardReason) {
    let m = crate::metrics::handles();
    match reason {
        ForwardReason::UnsupportedStatement => m.query.unsupported.increment(1),
        ForwardReason::UncacheableSelect => m.query.uncacheable.increment(1),
        ForwardReason::Invalid => m.query.invalid.increment(1),
    }
}

impl ConnectionState {
    pub(super) fn new(
        function_catalog: SharedFunctionCatalog,
        origin_database: EcoString,
        cacheability_store: Arc<CacheabilityStore>,
        dispatch_handle: CacheDispatchHandle,
    ) -> Self {
        Self {
            origin_write_buf: VecDeque::new(),
            egress: EgressQueue::new(),
            exchanges: ExchangeQueue::new(),
            cacheability_cache: CacheabilityCache::new(cacheability_store),
            transaction_status: TransactionStatus::Idle,
            block_isolation: IsolationState::Unknown,
            request_landing: RequestLanding::default(),
            name_resolution_unanswered: false,
            block_snapshot: BlockSnapshot::default(),
            portal_probe: None,
            close_requested: false,
            proxy_mode: ProxyMode::Read,
            proxy_status: ProxyStatus::Normal,
            session: Session::new(),
            session_settings: SessionSettings::new(),
            telemetry: QueryTelemetry::new(),
            function_catalog,
            extended: ExtendedPending::new(),
            origin_database,
            cache_disabled: false,
            describe_cache: LruCache::new(DESCRIBE_CACHE_CAPACITY),
            write_log: WriteLog::new(),
            dispatch_handle,
        }
    }
    /// Apply what a statement being forwarded to origin does to the
    /// connection's tracked state: its write lands in the read-after-write
    /// log, its settings changes where the statement lands (a block, or the
    /// request's own transaction), its isolation effect and block boundary in
    /// the isolation tracker. The single apply point for every forward path.
    pub(super) fn forwarded_effects_apply(&mut self, effects: &StatementEffects) {
        self.request_landing_start();
        if let Some(class) = &effects.write {
            let targets = self.dispatch_handle.write_targets();
            let search_path = self.write_search_path();
            self.write_log
                .record(class, targets.as_deref(), search_path.as_ref());
        }
        self.name_resolution_note(effects);
        let in_block = self.request_landing.in_block();
        self.settings_effects_apply(effects.settings, &effects.custom_settings, in_block);
        self.request_transaction_remember(effects);
        self.isolation_effects_apply(effects);
    }

    /// The path origin resolves a write's unqualified target along, `None`
    /// for any schema: the session's, unless a statement ahead of the write,
    /// in its request or not yet answered, may have changed how names
    /// resolve.
    fn write_search_path(&self) -> Option<Arc<[EcoString]>> {
        if self.name_resolution_unanswered {
            return None;
        }
        self.session_settings.search_path_resolved()
    }

    /// Apply what each statement of a forwarded text of several does, in
    /// the order origin runs them.
    fn batch_effects_apply(&mut self, effects: &[StatementEffects]) {
        for statement_effects in effects {
            self.forwarded_effects_apply(statement_effects);
        }
    }

    /// Mutate the session settings; a change to the effective search_path
    /// clears the describe cache, whose RowDescription column types depend on
    /// how unqualified names resolve.
    pub(super) fn session_settings_update(&mut self, update: impl FnOnce(&mut SessionSettings)) {
        let before = self.session_settings.search_path().clone();
        update(&mut self.session_settings);
        if self.session_settings.search_path() != &before && !self.describe_cache.is_empty() {
            let n = self.describe_cache.len();
            self.describe_cache.clear();
            crate::metrics::handles()
                .conn
                .describe_invalidations
                .increment(n as u64);
        }
    }

    /// Analyze a statement forwarded without a cache decision (failed block,
    /// cache-disabled connection) and apply its effects. A cacheable read here
    /// is being forwarded so origin reports the aborted-block error; it is
    /// never dispatched, so its forward is counted here. Returns the
    /// statements and portals the statement names.
    async fn forwarded_statement_effects_apply(&mut self, data: &BytesMut) -> SessionEffect {
        match handle_query(
            data,
            &mut self.cacheability_cache,
            &self.function_catalog.load(),
        )
        .await
        {
            Ok(Action::Forward(_, effects)) => {
                self.forwarded_effects_apply(&effects);
                return effects.session;
            }
            Ok(Action::ForwardBatch(effects)) => self.batch_effects_apply(&effects),
            Ok(Action::CacheCheck(_)) => {
                if self.transaction_status == TransactionStatus::Failed {
                    crate::metrics::handles().txn.forward_failed.increment(1);
                }
            }
            Ok(Action::Explain(_)) => {}
            Err(_) => self.forwarded_effects_apply(&StatementEffects::unknown()),
        }
        SessionEffect::None
    }

    /// Forward a simple `Query` to origin, behind whatever its statement
    /// names that origin lacks.
    fn simple_query_forward(&mut self, query: BytesMut, session: &SessionEffect) {
        self.telemetry.origin_forward(None);
        self.session_effect_bring(session);
        self.session_effect_apply(session);
        let slot = self.egress.origin_open();
        if self.origin_stream_write_into(slot, query.freeze(), session_reply_effect(session)) {
            self.session.simple_query(true);
        }
    }

    /// Handle a message from the client (frontend).
    /// Determines whether to forward to origin, check cache, or take other action.
    #[expect(clippy::wildcard_enum_match_arm)]
    pub(super) async fn handle_client_message(&mut self, msg: PgFrontendMessage) {
        trace!("net: client→proxy {:?}", msg.message_type);

        match msg.message_type {
            PgFrontendMessageType::Query => self.unit_end(UnitEnd::Query(msg)).await,
            PgFrontendMessageType::Parse
            | PgFrontendMessageType::Bind
            | PgFrontendMessageType::Execute
            | PgFrontendMessageType::Describe
            | PgFrontendMessageType::Close => self.unit_frame_push(msg),
            PgFrontendMessageType::Sync => {
                self.unit_end(UnitEnd::Sync(msg.data.freeze())).await;
            }
            PgFrontendMessageType::Flush => {
                self.unit_end(UnitEnd::Flush(msg.data.freeze())).await;
            }
            PgFrontendMessageType::Startup => self.startup_handle(msg),
            PgFrontendMessageType::SslRequest => {
                // SSLRequest should be handled during connection setup before framing begins.
                // If we receive it here, something unexpected happened - log a warning.
                // Respond with 'N' to allow the connection to continue.
                debug!("unexpected SslRequest after TLS negotiation phase, responding 'N'");
                self.egress.synth_push(Bytes::from_static(b"N"));
            }
            PgFrontendMessageType::PasswordMessageFamily => {
                // Forward password/SASL messages to origin.
                // Note: Channel binding cannot be modified in transit because SCRAM includes
                // the gs2-header in the cryptographic proof. Clients connecting via TLS must
                // use channel_binding=disable in their connection string.
                self.origin_write_buf.push_back(msg.data.freeze());
            }
            PgFrontendMessageType::FunctionCall => {
                // Legacy fast-path function call: executes a function that may
                // write, and it carries no SQL to classify — record
                // conservatively so a subsequent read isn't served stale.
                self.forwarded_effects_apply(&StatementEffects::unknown());
                self.origin_stream_write(msg.data.freeze());
            }
            PgFrontendMessageType::CopyDone | PgFrontendMessageType::CopyFail => {
                self.exchanges.copy_end();
                self.origin_write_buf.push_back(msg.data.freeze());
            }
            _ => {
                // All other message types (CopyData payload, etc.) — forward
                // to origin, which answers none of them. Not writes in their
                // own right (the COPY statement itself was already classified
                // when forwarded).
                self.origin_write_buf.push_back(msg.data.freeze());
            }
        }
    }

    /// Handle a simple-protocol `Query`: route it to the cache, explain it, or
    /// forward it to origin, recording its effects on the way.
    pub(super) async fn simple_query_handle(&mut self, msg: PgFrontendMessage) {
        let m = crate::metrics::handles();
        m.query.total.increment(1);
        m.conn.simple_queries.increment(1);
        self.telemetry.query_receive();

        // A simple Query ends the group the client has open: what it sent of
        // the group goes to origin ahead of the query, behind any Close
        // answered locally.
        self.deferred_close_completes_flush();
        self.extended_buffer_flush_to_origin();
        // A simple Query ends a group origin holds open, so it goes to origin
        // whatever it reads.
        if self.cache_dispatch_possible() && self.exchanges.at_rest() {
            let analyzed = handle_query(
                &msg.data,
                &mut self.cacheability_cache,
                &self.function_catalog.load(),
            )
            .await;
            self.proxy_mode = self.simple_query_route(analyzed, msg);
        } else {
            m.query.uncacheable.increment(1);
            // A failed block (or cache-disabled connection) never
            // cache-serves, but a write among its statements must still
            // land in the log so later reads on this connection aren't
            // served stale, and a SET must still be tracked. Analyze
            // here (memoized) purely to classify.
            let session = self.forwarded_statement_effects_apply(&msg.data).await;
            self.simple_query_forward(msg.data, &session);
        }
    }

    /// Act on a simple query's analysis; returns the proxy mode it leaves the
    /// connection in.
    fn simple_query_route(
        &mut self,
        analyzed: Result<Action, ParseError>,
        msg: PgFrontendMessage,
    ) -> ProxyMode {
        match analyzed {
            Ok(Action::Forward(reason, effects)) => {
                forward_reason_metric(reason);
                self.forwarded_effects_apply(&effects);
                self.simple_query_forward(msg.data, &effects.session);
                ProxyMode::Read
            }
            Ok(Action::ForwardBatch(effects)) => {
                forward_reason_metric(ForwardReason::Invalid);
                self.batch_effects_apply(&effects);
                self.simple_query_forward(msg.data, &SessionEffect::None);
                ProxyMode::Read
            }
            Ok(Action::CacheCheck(ast)) => {
                self.telemetry.cache_timing_start();
                self.egress
                    .cache_push(CacheSlot::simple(CacheMessage::Query(msg.data, ast)));
                ProxyMode::OriginDrain
            }
            // `SELECT pgcache_explain(...)` — route to the cache to explain a
            // cached query's cache-side plan (PGC-345) rather than forward to
            // origin like a normal statement the cache can't serve.
            Ok(Action::Explain(spec)) => {
                // Carry the original bytes so a cache-unavailable fallback can
                // forward to origin instead of an empty frame (PGC-345).
                self.egress
                    .cache_push(CacheSlot::simple(CacheMessage::Explain(
                        spec.as_ref().clone(),
                        msg.data,
                    )));
                ProxyMode::OriginDrain
            }
            Err(e) => {
                let m = crate::metrics::handles();
                m.query.uncacheable.increment(1);
                m.query.invalid.increment(1);
                error!("handle_query {}", e);
                // Unparseable: can't rule out a write — record
                // connection-scoped so no read is served stale.
                self.forwarded_effects_apply(&StatementEffects::unknown());
                self.simple_query_forward(msg.data, &SessionEffect::None);
                ProxyMode::Read
            }
        }
    }

    /// Handle the client's `StartupMessage`: note the session user, and
    /// disable caching for a database other than the one the cache mirrors.
    fn startup_handle(&mut self, msg: PgFrontendMessage) {
        let user = startup_message_parameter(&msg.data, "user");
        self.session_settings_update(|settings| settings.startup_user_set(user));

        // The cache is connected to a specific database and cannot serve queries
        // for other databases.
        if let Some(client_db) = startup_message_parameter(&msg.data, "database")
            && client_db != self.origin_database.as_str()
        {
            warn!(
                "client database '{}' does not match cache database '{}', caching disabled for this connection",
                client_db, self.origin_database
            );
            self.cache_disabled = true;
            // The connection never serves from cache, so its write log
            // would only accrue dead weight.
            self.write_log.disable();
        }
        if !self.cache_disabled
            && let Some(relations) = self.dispatch_handle.rls_relations()
            && !relations.settings().is_empty()
        {
            // Tracked from the start, the policies' settings are sampled by
            // the probe at the startup ReadyForQuery, so a first read over a
            // secured relation is not refused while they are unknown (PGC-599).
            self.session_settings.custom_require(relations.settings());
        }

        // The handshake's responses are the first client-bound slot; opening
        // it here (rather than lazily on the first byte back) keeps a request
        // the client pipelines behind the startup ordered after it — and lets
        // a probe injected at the startup ReadyForQuery see it in flight.
        self.origin_stream_write(msg.data.freeze());
    }

    pub(super) fn parameter_status_handle(&mut self, data: &BytesMut) {
        let Some((name, value)) = parameter_status_parse(data) else {
            return;
        };
        if name == "server_version" {
            pg_version_set(value.to_owned());
        }
        // Origin reports a tracked setting on every change (startup, SET,
        // DISCARD ALL, a SET LOCAL reverting at block end); from the first
        // report on, that setting is never probed or marked unknown again.
        if let Some(guc) = Guc::parse(name) {
            debug!("received {guc} from ParameterStatus");
            self.session_settings_update(|settings| settings.parameter_status(guc, value));
        }
    }

    /// Track a `ReadyForQuery`: transaction status (byte 5: 'I' idle, 'T' in
    /// a block, 'E' failed block) and everything that hangs off a block ending.
    pub(super) fn ready_for_query_handle(&mut self, data: &BytesMut) {
        let previous_status = self.transaction_status;
        self.transaction_status = TransactionStatus::from_ready_for_query(data);

        self.telemetry.origin_complete();

        // A Sync outside a block, or the end of a block, drops every portal.
        if !self.in_transaction() {
            self.session.portals_clear();
            self.block_snapshot.clear();
        }

        self.isolation_block_transition(previous_status);
    }

    /// Handle the outcome of a cache reply (the leased socket has already been
    /// recovered by `cache_serve_wait`), which ends the slot `serving` was.
    /// If the cache indicates error or needs forwarding, send the query to
    /// origin instead.
    pub(super) fn handle_cache_outcome(&mut self, outcome: CacheOutcome, serving: ServingSlot) {
        let serving = match serving {
            ServingSlot::Page(origin) => {
                self.page_outcome_handle(outcome, origin);
                return;
            }
            serving @ (ServingSlot::Simple | ServingSlot::Extended(_)) => serving,
        };
        trace!(
            "net: cache→proxy reply={}",
            match &outcome {
                CacheOutcome::Complete(_) => "Complete",
                CacheOutcome::Kept(..) => "Kept",
                CacheOutcome::Prefix(..) => "Prefix",
                CacheOutcome::Unproven => "Unproven",
                CacheOutcome::Forward(_, _) => "Forward",
                CacheOutcome::Error(_) => "Error",
                CacheOutcome::Abandon => "Abandon",
            }
        );
        match outcome {
            CacheOutcome::Complete(timing) => self.cache_hit_settle(timing, serving, None),
            CacheOutcome::Kept(stored, timing) => {
                self.cache_hit_settle(timing, serving, Some(stored));
            }
            CacheOutcome::Prefix(stored, buf, timing) => match serving {
                ServingSlot::Extended(mut extended) => match extended.portal.take() {
                    Some(portal) => {
                        debug!("origin holds the portal for the rows past those stored");
                        self.prefix_settle(stored, buf.freeze(), timing, extended, portal);
                    }
                    None => {
                        self.cache_reply_forward(
                            buf,
                            Some(timing),
                            ServingSlot::Extended(extended),
                        );
                    }
                },
                serving @ (ServingSlot::Simple | ServingSlot::Page(_)) => {
                    self.cache_reply_forward(buf, Some(timing), serving);
                }
            },
            // Only a page is left unread, and pages are settled above.
            CacheOutcome::Unproven => {
                crate::metrics::handles().query.cache_error.increment(1);
                self.egress.cache_done();
                self.close_requested = true;
            }
            CacheOutcome::Error(buf) => {
                crate::metrics::handles().query.cache_error.increment(1);
                debug!("forwarding to origin");
                self.cache_reply_forward(buf, None, serving);
            }
            // A serve failed after bytes reached the client inside a block:
            // the client got an ErrorResponse but origin's block is healthy,
            // and no synthesized ReadyForQuery can reconcile the two (a `T`
            // would let a later COMMIT commit what the client believes
            // failed). Close the connection: origin rolls the block back.
            CacheOutcome::Abandon => {
                crate::metrics::handles().query.cache_error.increment(1);
                warn!(
                    "cache serve failed mid-response inside a transaction block; closing the connection so origin rolls the block back"
                );
                self.egress.cache_done();
                self.close_requested = true;
            }
            CacheOutcome::Forward(buf, timing) => {
                crate::metrics::handles().query.cache_miss.increment(1);
                debug!("forwarding to origin");
                self.cache_reply_forward(buf, Some(timing), serving);
            }
        }
    }

    /// Settle a cache hit: the worker wrote the full response directly to
    /// the client socket. Origin saw nothing; lazy-Parse-on-forward catches
    /// up the next time the proxy forwards. `stored` is what the worker kept
    /// of a portal it ran with a row limit inside a block.
    fn cache_hit_settle(
        &mut self,
        timing: Option<QueryTiming>,
        serving: ServingSlot,
        stored: Option<StoredPortal>,
    ) {
        let m = crate::metrics::handles();
        m.query.cache_hit.increment(1);
        if self.in_transaction() {
            m.txn.served.increment(1);
        }
        self.telemetry.cache_complete(timing);

        // Pop the serving cache slot so the next slot can flush.
        self.egress.cache_done();
        match serving {
            ServingSlot::Simple => self.session.simple_query(false),
            ServingSlot::Page(_) => {}
            ServingSlot::Extended(ExtendedServing {
                parse_statement,
                portal,
                ..
            }) => {
                // The worker answered the slot's Parse: the statement
                // exists, and origin has not seen it.
                if let Some(statement) = parse_statement {
                    self.session.parse_accepted_locally(statement);
                }
                match (portal, stored) {
                    (Some(portal), Some(stored)) => self.session.portal_store(&portal, stored),
                    (Some(portal), None) => self.session.portal_served_locally(&portal),
                    (None, _) => {}
                }
            }
        }

        // Advance to the next batched execute, or finish.
        self.cache_batch_advance();
        // The batch's Sync, outside a block, drops every portal.
        if matches!(self.proxy_mode, ProxyMode::Read)
            && !self.in_transaction()
            && self.extended.batch_end == BatchEnd::ClientSync
        {
            self.session.portals_clear();
        }
    }

    /// Settle the pages of stored portals. A page left unread, with
    /// nothing sent, is origin's to answer when origin holds the portal
    /// too (`origin`). Any other failure has sent the client an error, and
    /// the connection closes.
    fn page_outcome_handle(&mut self, outcome: CacheOutcome, origin: Option<Box<PageOrigin>>) {
        match (outcome, origin) {
            (CacheOutcome::Complete(_), origin) => {
                self.egress.cache_done();
                crate::metrics::handles().query.cache_hit.increment(1);
                if let Some(origin) = &origin {
                    self.session.portal_proven(&origin.portal);
                    self.page_group_end();
                }
                self.proxy_mode = if self.egress.cache_pending() {
                    ProxyMode::OriginDrain
                } else if self.extended.held.is_some() {
                    ProxyMode::OriginSettle
                } else {
                    ProxyMode::Read
                };
            }
            (CacheOutcome::Unproven, Some(origin)) => self.page_origin_answer(*origin),
            (_, _) => {
                self.egress.cache_done();
                crate::metrics::handles().query.cache_error.increment(1);
                self.close_requested = true;
            }
        }
    }

    /// A page origin could have answered was read, and its unit's end was
    /// held for it: when the page was the last of the unit and a Sync ends
    /// it, the proxy ends the group itself if origin holds none of it.
    fn page_group_end(&mut self) {
        if self.extended.unit.frames.is_empty()
            && matches!(self.extended.held, Some(UnitEnd::Sync(_)))
            && !self.egress.cache_pending()
            && self.local_ready_possible()
        {
            self.extended.held = None;
            self.local_ready_push();
        }
    }

    /// Leave the frames a page slot was to answer to origin, which holds
    /// their portal too: nothing of the page was sent. Origin skips the
    /// rows the client has, and the frames go back to the head of their
    /// unit, whose end was held.
    pub(super) fn page_origin_answer(&mut self, origin: PageOrigin) {
        self.egress.cache_done();
        crate::metrics::handles().query.cache_miss.increment(1);
        if origin.position == 0 {
            self.session.portal_sent(&origin.portal);
        } else {
            self.session
                .portal_rest_to_origin(&origin.portal, origin.position);
        }
        let mut frames = origin.frames;
        frames.extend(self.extended.unit.frames.drain(..));
        self.extended.unit.frames = frames;
        self.proxy_mode = if self.extended.held.is_some() {
            ProxyMode::OriginSettle
        } else {
            ProxyMode::Read
        };
    }

    /// Convert the serving `Cache` slot to an `Origin` slot in place and
    /// forward what `serving` was to origin, with `current_bytes` its frames:
    /// a simple Query on its own, an Execute with the rest of its batch (see
    /// [`Self::batch_forward`]). Returns to `Read`. Shared by every
    /// cache→origin fallback (miss/error, search_path-unknown,
    /// cache-unavailable).
    pub(super) fn forward_current_and_rest(
        &mut self,
        current_bytes: BytesMut,
        serving: ServingSlot,
    ) {
        let slot = self
            .egress
            .cache_to_origin()
            .unwrap_or_else(|| self.egress.origin_open());
        fault_forward_notice_push(&mut self.egress);
        self.proxy_mode = ProxyMode::Read;
        match serving {
            // A simple `Query` is its own request: origin answers it up to
            // its ReadyForQuery, and nothing is batched behind it.
            ServingSlot::Simple => {
                if self.origin_stream_write_into(slot, current_bytes.freeze(), None) {
                    self.session.simple_query(true);
                }
            }
            ServingSlot::Extended(serving) => {
                let frames = self.batch_forward(serving, current_bytes.freeze());
                self.origin_frames_write(frames, Some(slot));
            }
            // Pages are settled by their own outcome, never forwarded here.
            ServingSlot::Page(_) => self.close_requested = true,
        }
    }

    /// Forward a cache miss/error to origin: the worker returns the missed
    /// entry's bytes, which we forward along with the rest of the batch.
    pub(super) fn cache_reply_forward(
        &mut self,
        buf: BytesMut,
        timing: Option<QueryTiming>,
        serving: ServingSlot,
    ) {
        self.telemetry.origin_forward(timing);
        self.forward_current_and_rest(buf, serving);
    }

    /// Fall back to forwarding a cacheable query to origin before it reached
    /// a worker (search_path unknown, a gate that refuses the read): forward
    /// the pipeline/raw bytes plus the rest of the batch.
    pub(super) fn cache_slot_forward_to_origin(
        &mut self,
        msg: CacheMessage,
        pipeline: Option<PipelineContext>,
        serving: ServingSlot,
    ) {
        let bytes = pipeline.map_or_else(|| msg.into_data(), |p| slices_concat(&p.buffered_bytes));
        self.forward_current_and_rest(bytes, serving);
    }

    /// Whether a cacheable read may be queued for cache dispatch at all. Inside
    /// a healthy block it may; the per-slot transaction gate then decides
    /// against the state current when the slot reaches the head (PGC-387).
    /// A degraded proxy still queues (the dispatch-unavailable fallback
    /// forwards per query and the connection recovers with the cache).
    pub(super) fn cache_dispatch_possible(&self) -> bool {
        self.transaction_status != TransactionStatus::Failed && !self.cache_disabled
    }

    /// Whether origin is inside a transaction block (open or failed).
    pub(super) fn in_transaction(&self) -> bool {
        self.transaction_status != TransactionStatus::Idle
    }

    /// Dispatch the result of an origin-read poll: handle the message, or map a
    /// decode error / EOF to a connection error. Shared by the select loops.
    pub(super) fn origin_read_dispatch(
        &mut self,
        res: Option<Result<PgBackendMessage, ProtocolError>>,
    ) -> ConnectionResult<()> {
        match res {
            Some(Ok(msg)) => {
                self.handle_origin_message(msg);
                Ok(())
            }
            Some(Err(err)) => {
                debug!("origin read error [{}]", err);
                Err(ConnectionError::ProtocolError(err).into())
            }
            None => {
                debug!("origin stream closed");
                Err(ConnectionError::IoError(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "origin disconnected",
                ))
                .into())
            }
        }
    }

    /// Write one buffered chunk to origin, popping it once fully drained. Guard
    /// the call site with `!self.origin_write_buf.is_empty()`.
    #[expect(
        clippy::indexing_slicing,
        reason = "VecDeque access guarded by !is_empty() at the call site"
    )]
    pub(super) async fn origin_write_flush(
        &mut self,
        origin_write: &mut Pin<&mut OriginWriteHalf<'_>>,
    ) -> ConnectionResult<()> {
        origin_write
            .write_buf(&mut self.origin_write_buf[0])
            .await
            .map_err(ConnectionError::IoError)?;
        if !self.origin_write_buf[0].has_remaining() {
            self.origin_write_buf.pop_front();
        }
        Ok(())
    }

    /// Write the next ready egress chunk to the client. Guard the call site with
    /// `self.egress.has_writable()`.
    pub(super) async fn client_egress_flush(
        &mut self,
        client_write: &mut ClientSocket,
    ) -> ConnectionResult<()> {
        let n = client_write
            .write(self.egress.write_chunk())
            .await
            .map_err(ConnectionError::IoError)?;
        self.egress.advance(n);
        Ok(())
    }

    pub(super) async fn connection_select<'b>(
        &mut self,
        origin_read: &mut Pin<&mut FramedRead<OriginReadHalf<'b>, PgBackendMessageCodec>>,
        client_read: &mut Pin<&mut FramedRead<OwnedClientReadHalf, PgFrontendMessageCodec>>,
        origin_write: &mut Pin<&mut OriginWriteHalf<'b>>,
        client_write: &mut ClientSocket,
        cacheability_epoch: &mut watch::Receiver<u64>,
    ) -> ConnectionResult<()> {
        select! {
            res = client_read.next() => {
                match res {
                    Some(Ok(msg)) => {
                        self.handle_client_message(msg).await;
                    }
                    Some(Err(err)) => {
                        debug!("client read error [{}]", err);
                        return Err(ConnectionError::ProtocolError(err).into());
                    }
                    None => {
                        debug!("client stream closed");
                        return Err(ConnectionError::IoError(io::Error::new(
                            io::ErrorKind::ConnectionReset,
                            "client disconnected",
                        )).into());
                    }
                }
            }
            res = origin_read.next() => {
                self.origin_read_dispatch(res)?;
            }
            _ = origin_write.writable(), if !self.origin_write_buf.is_empty() => {
                self.origin_write_flush(origin_write).await?;
            }
            _ = client_write.writable(), if self.egress.has_writable() => {
                self.client_egress_flush(client_write).await?;
            }
            res = cacheability_epoch.changed() => {
                // A memory-pressure drop moved the epoch. Draining is otherwise
                // lazy (on the next `analyze`), so an idle connection would pin
                // its handles indefinitely and the drop would reclaim far less
                // than it appears to. The sender lives in the store this
                // connection holds, so an error here means shutdown.
                res.map_err(|_| ConnectionError::IoError(io::Error::other(
                    "cacheability store dropped",
                )))?;
                self.cacheability_cache.epoch_reconcile();
            }
        };

        Ok(())
    }

    /// Await the cache worker's reply for the in-flight query, returning the
    /// leased client write half it hands back. The client write half is with the
    /// worker, so this does **not** write the client — origin messages that
    /// arrive meanwhile buffer in the egress queue and flush once the socket is
    /// restored and we are back in `Read`.
    pub(super) async fn cache_serve_wait<'b>(
        &mut self,
        origin_read: &mut Pin<&mut FramedRead<OriginReadHalf<'b>, PgBackendMessageCodec>>,
        origin_write: &mut Pin<&mut OriginWriteHalf<'b>>,
        reply_slot: &ReplySlot<CacheReply>,
        serving: ServingSlot,
    ) -> ConnectionResult<ClientSocket> {
        // One pinned `Notified` polled across the whole loop: recreating it per
        // iteration would race with `notify_one` and drop the wakeup.
        let notified = reply_slot.notified();
        tokio::pin!(notified);
        loop {
            select! {
                res = origin_read.next() => {
                    self.origin_read_dispatch(res)?;
                }
                _ = &mut notified => {
                    match reply_slot.take() {
                        Some(Delivery::Sent(reply)) => {
                            self.handle_cache_outcome(reply.outcome, serving);
                            return Ok(reply.socket);
                        }
                        Some(Delivery::Dropped) => {
                            // Sender dropped without sending: cache died in flight.
                            if log_gate(&CACHE_DEAD_INFLIGHT_LOG, CACHE_DOWN_LOG_WINDOW_SECS) {
                                warn!(
                                    "cache subsystem died with a query in flight; dropping client connection (root cause logged by the cache supervisor)"
                                );
                            } else {
                                debug!("cache channel closed");
                            }
                            self.proxy_status = ProxyStatus::Degraded;
                            return Err(ConnectionError::CacheDead.into());
                        }
                        None => {
                            // Stale permit from a sender dropped while no query
                            // was waiting (dispatch-unavailable fallback): this
                            // query's outcome is still pending. The completed
                            // future must be replaced before polling again.
                            debug!("stale reply-slot wakeup; re-arming");
                            notified.set(reply_slot.notified());
                        }
                    }
                }
                _ = origin_write.writable(), if !self.origin_write_buf.is_empty() => {
                    self.origin_write_flush(origin_write).await?;
                }
            }
        }
    }

    /// Select loop for `OriginDrain`: a cacheable query is queued behind earlier
    /// responses. Drains origin and flushes the egress queue **without reading
    /// the client**, so no later request is processed before the queued cache
    /// query — preserving response order until the cache slot reaches the head.
    pub(super) async fn connection_select_drain<'b>(
        &mut self,
        origin_read: &mut Pin<&mut FramedRead<OriginReadHalf<'b>, PgBackendMessageCodec>>,
        origin_write: &mut Pin<&mut OriginWriteHalf<'b>>,
        client_write: &mut ClientSocket,
    ) -> ConnectionResult<()> {
        select! {
            res = origin_read.next() => {
                self.origin_read_dispatch(res)?;
            }
            _ = origin_write.writable(), if !self.origin_write_buf.is_empty() => {
                self.origin_write_flush(origin_write).await?;
            }
            _ = client_write.writable(), if self.egress.has_writable() => {
                self.client_egress_flush(client_write).await?;
            }
        };

        Ok(())
    }
}
