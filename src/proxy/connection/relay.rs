use std::{
    collections::VecDeque,
    net::SocketAddr,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use ecow::EcoString;
use lru::LruCache;
use tokio::net::TcpStream;
use tokio_util::{
    bytes::{Bytes, BytesMut},
    codec::FramedRead,
};
use tracing::{debug, error, instrument, trace, warn};

use super::block_snapshot::BlockSnapshot;
use super::cache_batch::CacheSlot;
use super::extended_buffer::session_reply_effect;
use super::io::ConnectionIo;
use super::request_transaction::RequestLanding;
use super::session::Session;
use super::unit::UnitEnd;
use super::{
    ConnectionContext, ConnectionState, DESCRIBE_CACHE_CAPACITY, ExtendedPending, IsolationState,
    QueryTelemetry, WriteLog, origin_connect,
};
use crate::catalog::SharedFunctionCatalog;
use crate::proxy::CacheabilityStore;
use crate::proxy::ParseError;
use crate::proxy::cacheability_memo::CacheabilityCache;
use crate::proxy::client_stream::{ClientSocket, ClientStream};
use crate::proxy::exchange::Audience;
use crate::proxy::query::{Action, ForwardReason, handle_query};
use crate::proxy::session_settings::SessionSettings;
use crate::proxy::{ConnectionError, ConnectionResult, ProxyMode, ProxyStatus};
use crate::query::guc::Guc;
use crate::query::write::{SessionEffect, StatementEffects};
use crate::result::ReportExt;
use crate::{
    cache::{CacheDispatchHandle, CacheMessage, ReplySlot},
    pg::protocol::{
        backend::{PgBackendMessageCodec, TransactionStatus, parameter_status_parse},
        frontend::{
            PgFrontendMessage, PgFrontendMessageCodec, PgFrontendMessageType,
            startup_message_parameter,
        },
    },
    proxy::egress::EgressQueue,
    proxy::exchange::ExchangeQueue,
    telemetry::pg_version_set,
    tls::{self},
};

/// Process-global "log at most once per window" gate, shared across all
/// connections. A flapping cache subsystem can drop one client per query; this
/// keeps the operator-facing warning to a single line per window per call site
/// rather than one per affected client. `last` is per-call-site state holding
/// the last emit time in whole seconds since first use (`u64::MAX` = never).
pub(super) fn log_gate(last: &AtomicU64, window_secs: u64) -> bool {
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
pub(super) const CACHE_DOWN_LOG_WINDOW_SECS: u64 = 5;

/// Guard that decrements active connections gauge when dropped.
struct ActiveConnectionGuard;

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        crate::metrics::handles().conn.active.decrement(1.0);
    }
}

#[instrument(skip_all)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
async fn handle_connection(
    client_stream: ClientStream,
    addrs: Vec<SocketAddr>,
    context: ConnectionContext,
) -> ConnectionResult<()> {
    // Track active connections - guard ensures decrement on any exit path
    crate::metrics::handles().conn.active.increment(1.0);
    let _connection_guard = ActiveConnectionGuard;

    // Connect to origin database (with TLS if required)
    let mut origin_stream = origin_connect(&addrs, context.ssl_mode, &context.server_name)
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

    let cacheability_epoch = context.cacheability_store.epoch_subscribe();
    let mut state = ConnectionState::new(
        context.function_catalog,
        context.origin_database,
        context.cacheability_store,
        context.dispatch_handle,
    );

    tokio::pin!(origin_framed_read);
    tokio::pin!(client_framed_read);
    tokio::pin!(origin_write);
    let mut io = ConnectionIo {
        origin_read: origin_framed_read,
        client_read: client_framed_read,
        origin_write,
        cacheability_epoch,
        reply_slot: Arc::new(ReplySlot::default()),
    };

    while let Some(returned) = state.mode_step(&mut io, socket).await {
        socket = returned;
    }

    state.prepared_statements_gauge_release();
    match state.proxy_status {
        ProxyStatus::Degraded => Err(ConnectionError::CacheDead.into()),
        ProxyStatus::Normal => Ok(()),
    }
}

/// Handle one accepted client connection end-to-end (TLS negotiation + the
/// proxy loop). Spawned per accept onto the shared multi-thread runtime.
#[instrument(skip_all)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub(crate) async fn connection_task(
    socket: TcpStream,
    addrs: Vec<SocketAddr>,
    context: ConnectionContext,
) {
    debug!("task spawn");

    // Negotiate client TLS if configured
    let negotiated = tls::client_tls_negotiate(socket, context.tls_acceptor.as_deref()).await;
    let client_stream = match negotiated {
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

    let res = handle_connection(client_stream, addrs, context).await;

    if let Err(e) = res {
        error!("{}", e);
        crate::metrics::handles().conn.errors.increment(1);
    }

    debug!("task done");
}

/// Whether a select pass left the connection open.
pub(super) fn select_continues(result: ConnectionResult<()>) -> bool {
    if let Err(err) = result {
        debug!("read error [{}]", err);
        return false;
    }
    true
}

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

    /// Run the connection one step in its current mode. The client write
    /// half is passed in and handed back, since a cache serve lends it to
    /// the worker; `None` ends the connection.
    async fn mode_step(
        &mut self,
        io: &mut ConnectionIo<'_, '_>,
        mut socket: ClientSocket,
    ) -> Option<ClientSocket> {
        match self.proxy_mode {
            ProxyMode::Read => {
                let read = self.connection_select(io, &mut socket).await;
                select_continues(read).then_some(socket)
            }
            ProxyMode::OriginSettle => self.settle_step(io, socket).await,
            ProxyMode::OriginDrain => self.drain_step(io, socket).await,
        }
    }

    async fn settle_step(
        &mut self,
        io: &mut ConnectionIo<'_, '_>,
        mut socket: ClientSocket,
    ) -> Option<ClientSocket> {
        if self.settle_pending() {
            let drained = self.connection_select_drain(io, &mut socket).await;
            return select_continues(drained).then_some(socket);
        }
        self.proxy_mode = ProxyMode::Read;
        if let Some(end) = self.extended.held.take() {
            self.unit_end(end).await;
        }
        Some(socket)
    }

    /// Clean up the prepared statements gauge before the state is dropped.
    fn prepared_statements_gauge_release(&self) {
        let remaining_stmts = self.session.named_count();
        if remaining_stmts > 0 {
            // Gauge value; per-connection prepared statement count never approaches 2^53.
            #[allow(clippy::cast_precision_loss)]
            crate::metrics::handles()
                .conn
                .prepared_statements
                .decrement(remaining_stmts as f64);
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

    /// Tracked from the start, the policies' settings are sampled by the
    /// probe at the startup ReadyForQuery, so a first read over a secured
    /// relation is not refused while they are unknown (PGC-599).
    fn rls_settings_require(&mut self) {
        let Some(relations) = self.dispatch_handle.rls_relations() else {
            return;
        };
        if !relations.settings().is_empty() {
            self.session_settings.custom_require(relations.settings());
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
        if !self.cache_disabled {
            self.rls_settings_require();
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
    /// `asked` says whose request it answers.
    pub(super) fn ready_for_query_handle(&mut self, data: &BytesMut, asked: Audience) {
        let previous_status = self.transaction_status;
        self.transaction_status = TransactionStatus::from_ready_for_query(data);

        self.telemetry.origin_complete();

        // A Sync outside a block, or the end of a block, drops every portal.
        // A Sync of the proxy's own ends origin's transaction and not the
        // client's group: a portal only the proxy holds lives on.
        if !self.in_transaction() {
            match asked {
                Audience::Client => self.session.portals_clear(),
                Audience::Proxy => self.session.portals_origin_clear(),
            }
            self.block_snapshot.clear();
        }

        self.isolation_block_transition(previous_status);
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
}
