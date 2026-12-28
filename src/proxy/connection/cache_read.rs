//! Serving the cache slot at the head of the egress queue. A read passes
//! the keying, transaction and read-after-write gates and is dispatched to
//! the cache, or forwarded to origin; a stored portal's page is read.
//! Either lends the client write half to the worker until its reply.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

use tokio::io::AsyncWriteExt;
use tracing::{debug, warn};

use super::ConnectionState;
use super::cache_batch::{Dispatched, PageOrigin, PageSlot, ServingSlot, SlotRead};
use super::io::ConnectionIo;
use super::relay::{CACHE_DOWN_LOG_WINDOW_SECS, log_gate, select_continues};
use super::transaction_isolation::TransactionForwardReason;
use super::write_log::{
    DisjointKinds, RawBlocker, RawDecision, RawForwardCause, RawForwardReason, forward_cause,
};
use crate::cache::messages::{PipelineContext, slices_concat};
use crate::cache::query::SubstitutedQuery;
use crate::cache::{CacheDispatch, CacheMessage, CacheReply, PageJob, ProxyMessage, ReplySlot};
use crate::pg::protocol::backend::TransactionStatus;
use crate::pg::protocol::encode::SERVE_ERROR_MSG;
use crate::proxy::ProxyStatus;
use crate::proxy::client_stream::ClientSocket;
use crate::query::SessionKey;
use crate::query::ast::SessionDigest;
use crate::query::keying_settings::KeyingSettings;
use crate::query::transform::SessionTermError;
use crate::timing::{QueryId, QueryTiming};

/// Gate state: cache unavailable at dispatch (connections degraded to origin).
static CACHE_DEGRADED_LOG: AtomicU64 = AtomicU64::new(u64::MAX);

/// A read the gates admitted, ready for the cache: the dispatch of the
/// current cache generation, the message that lends it the client write
/// half, and what the outcome settles.
struct ReadDispatch {
    dispatch: CacheDispatch,
    message: ProxyMessage,
    serving: ServingSlot,
}

/// What an admitted read is keyed under.
struct ReadKeys {
    keying: Arc<KeyingSettings>,
    /// Hashed once for the gate, the timing id and dispatch; `None` for
    /// `pgcache_explain`.
    session_key: Option<SessionKey>,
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

/// The key of a read. A parameterized read is keyed on its placeholders and
/// values, never on a substituted tree.
fn read_session_key(msg: &CacheMessage, keying: &KeyingSettings) -> Option<SessionKey> {
    match msg {
        CacheMessage::Query(_, cq) => Some(keying.session_key(cq.session_digest())),
        CacheMessage::QueryParameterized(_, cq, parameters, _) if parameters.is_empty() => {
            Some(keying.session_key(cq.session_digest()))
        }
        CacheMessage::QueryParameterized(_, cq, parameters, _) => {
            Some(keying.session_key_with_parameters(cq.session_digest(), parameters))
        }
        CacheMessage::Explain(..) => None,
    }
}

fn transaction_forward_count(reason: TransactionForwardReason) {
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
}

fn session_term_forward_count(reason: &SessionTermError) {
    let m = crate::metrics::handles();
    m.query.uncacheable.increment(1);
    if matches!(reason, SessionTermError::ValueRejected { .. }) {
        m.query.rls_forward_unsupported.increment(1);
    } else {
        m.query.rls_forward_setting_unknown.increment(1);
    }
}

fn disjoint_serve_count(kinds: DisjointKinds) {
    let m = crate::metrics::handles();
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

impl ConnectionState {
    /// The connection's step in `OriginDrain`. The cacheable query is
    /// queued in the egress queue. `cache_dispatch` returns it (and marks
    /// its slot serving) only once the slot has reached the head; until
    /// then we drain origin and flush earlier responses without reading
    /// the client (no read-ahead), so the cache response can't jump ahead
    /// of an in-flight origin response. A probe in flight resolves what
    /// the read is keyed under or the level of the block it runs in, so
    /// the slot waits for its reply.
    ///
    /// The client write half is passed in and handed back; `None` ends
    /// the connection.
    pub(super) async fn drain_step(
        &mut self,
        io: &mut ConnectionIo<'_, '_>,
        mut socket: ClientSocket,
    ) -> Option<ClientSocket> {
        let dispatched = if self.read_probe_pending() || self.held_probe_release() {
            None
        } else {
            self.egress.cache_dispatch()
        };
        let Some(slot) = dispatched else {
            let drained = self.connection_select_drain(io, &mut socket).await;
            return select_continues(drained).then_some(socket);
        };
        let read = match slot.dispatch() {
            Dispatched::Read(read) => read,
            Dispatched::Page(page) => return self.page_serve(io, socket, page).await,
        };
        let ReadDispatch {
            mut dispatch,
            message,
            serving,
        } = match self.read_prepare(&io.reply_slot, socket, read) {
            Ok(prepared) => prepared,
            Err(socket) => return Some(socket),
        };
        // Inline dispatch: the connection dispatches against the shared
        // CacheDispatch directly (inline, no extra hop). A hit goes straight
        // to the worker, a miss/coalesce/registration is handled inline. The
        // write half is now leased into the dispatch; the reply returns it.
        // Origin messages buffer in egress meanwhile and flush once we are
        // back in `Read`.
        dispatch.dispatch_proxy(message).await;
        self.serve_reply_wait(io, serving).await
    }

    /// Read the pages of stored portals `page` answers.
    async fn page_serve(
        &mut self,
        io: &mut ConnectionIo<'_, '_>,
        socket: ClientSocket,
        page: PageSlot,
    ) -> Option<ClientSocket> {
        let PageSlot { parts, mut origin } = page;
        let Some(dispatch) = self.dispatch_handle.current() else {
            return self.page_cache_unavailable(socket, origin).await;
        };
        let job = PageJob {
            parts,
            proof: origin.as_mut().and_then(|origin| origin.proof.take()),
            origin_answers: origin.is_some(),
            output_settings: self.session_settings.output_settings(self.in_transaction()),
            client_socket: socket,
            reply_tx: io.reply_slot.sender(),
            timing: QueryTiming::new(QueryId::new(0), Instant::now()),
        };
        dispatch.page_dispatch(job).await;
        self.serve_reply_wait(io, ServingSlot::Page(origin)).await
    }

    /// The stored rows went with the cache database: origin answers the
    /// page if it holds the portal too, else the connection closes.
    async fn page_cache_unavailable(
        &mut self,
        mut socket: ClientSocket,
        origin: Option<Box<PageOrigin>>,
    ) -> Option<ClientSocket> {
        let Some(origin) = origin else {
            debug!("cache unavailable with stored portal pages to read; closing");
            let _ = socket.write_all(SERVE_ERROR_MSG).await;
            return None;
        };
        debug!("cache unavailable; origin answers a stored portal's page");
        self.page_origin_answer(*origin);
        Some(socket)
    }

    /// Await the worker's reply for the slot `serving` was, which hands
    /// the client write half back. `None` ends the connection: the cache
    /// died with the query in flight, or the serve failed with the client
    /// already told.
    async fn serve_reply_wait(
        &mut self,
        io: &mut ConnectionIo<'_, '_>,
        serving: ServingSlot,
    ) -> Option<ClientSocket> {
        let page = matches!(serving, ServingSlot::Page(_));
        let socket = match self.cache_serve_wait(io, serving).await {
            Ok(socket) => socket,
            Err(err) => {
                debug!("cache serve error [{}]", err);
                return None;
            }
        };
        if self.close_requested {
            let failed = if page {
                "a failed stored portal page"
            } else {
                "an abandoned in-block serve"
            };
            debug!("closing connection after {failed}");
            return None;
        }
        // `handle_cache_outcome` set the next mode: `OriginDrain` to serve
        // the next batched slot, or `Read` when the batch is done / forwarded.
        Some(socket)
    }

    /// Take the read whose slot reached the head of the egress queue
    /// through the gates and make the message that lends the client write
    /// half to the cache. `Err` hands the write half back: the read went
    /// to origin instead.
    ///
    /// Not async, so the message is held by nothing but the dispatch it
    /// is sent with: the connection's future carries one copy of it.
    fn read_prepare(
        &mut self,
        reply_slot: &Arc<ReplySlot<CacheReply>>,
        socket: ClientSocket,
        read: SlotRead,
    ) -> Result<ReadDispatch, ClientSocket> {
        let SlotRead {
            message,
            pipeline,
            serving,
        } = read;
        let Some(keys) = self.read_admit(&message) else {
            self.cache_slot_forward_to_origin(message, pipeline, serving);
            return Err(socket);
        };
        let in_block = self.in_transaction();
        let message = ProxyMessage {
            message,
            client_socket: socket,
            reply_tx: reply_slot.sender(),
            output_settings: self.session_settings.output_settings(in_block),
            effective_role: self.session_settings.effective_role(in_block),
            timing: self.telemetry.cache_timing_dispatch(keys.session_key),
            pipeline: self.pipeline_origin_rest(pipeline),
            transaction_status: self.transaction_status,
            keying: keys.keying,
            session_key: keys.session_key,
        };
        let Some(dispatch) = self.dispatch_handle.current() else {
            return Err(self.cache_unavailable_forward(message, serving));
        };
        // Last resort: under memory pressure drop the interned verdicts
        // wholesale and let them rebuild. Sampled here because the dispatch
        // carries the flag for the current cache generation — the restart
        // supervisor publishes a new one per generation.
        self.cacheability_cache
            .pressure_observe(dispatch.memory_pressure());
        Ok(ReadDispatch {
            dispatch,
            message,
            serving,
        })
    }

    /// A block keeps origin's portal past the proxy's own Sync; the slot
    /// can be queued ahead of the reply that opens one.
    fn pipeline_origin_rest(&self, pipeline: Option<PipelineContext>) -> Option<PipelineContext> {
        pipeline.map(|mut pipeline| {
            pipeline.rest_on_origin &= self.transaction_status == TransactionStatus::InTransaction;
            pipeline
        })
    }

    /// Cache is unavailable: recover the leased write half and fall back
    /// to proxying directly to origin.
    fn cache_unavailable_forward(
        &mut self,
        proxy_msg: ProxyMessage,
        serving: ServingSlot,
    ) -> ClientSocket {
        debug!("cache unavailable");
        if log_gate(&CACHE_DEGRADED_LOG, CACHE_DOWN_LOG_WINDOW_SECS) {
            warn!(
                "cache subsystem unavailable; forwarding connections directly to origin (root cause logged by the cache supervisor)"
            );
        }
        self.proxy_status = ProxyStatus::Degraded;
        // The query never reaches a worker; disarm so dropping the sender
        // leaves no stale permit in the reusable reply slot for the next
        // query's wait to trip over.
        proxy_msg.reply_tx.disarm();
        // The cache slot is now serving (message already taken); forward
        // this entry (lazy-Parsing if origin doesn't know its statement)
        // plus the rest of the batch + one Sync.
        let bytes = proxy_msg.pipeline.map_or_else(
            || proxy_msg.message.into_data(),
            |p| slices_concat(&p.buffered_bytes),
        );
        self.forward_current_and_rest(bytes, serving);
        proxy_msg.client_socket
    }

    /// Run a read through the gates, in order: what it is keyed under, the
    /// transaction gate, the read-after-write gate. `None` forwards it.
    fn read_admit(&mut self, msg: &CacheMessage) -> Option<ReadKeys> {
        let keying = self.read_keying(msg)?;
        crate::metrics::handles().query.cacheable.increment(1);
        let session_key = read_session_key(msg, &keying);
        // Transaction gate (PGC-387): inside a block, serve only when the
        // block is healthy and READ COMMITTED. Checked here, not at
        // message time, because every earlier response (a pipelined
        // BEGIN's RFQ, an error that failed the block) has been sealed
        // by the time the slot reaches the head.
        if let Err(reason) = self.transaction_serve_check() {
            transaction_forward_count(reason);
            debug!(?reason, "in-transaction read forwarded to origin");
            return None;
        }
        let keys = ReadKeys {
            keying,
            session_key,
        };
        self.write_log_admits(msg, &keys).then_some(keys)
    }

    /// Resolve search_path; if unknown, forward to origin instead of
    /// caching — except `pgcache_explain`, which resolves against the
    /// cached query's stored form and doesn't use the client's search_path,
    /// so dispatch it even on the first (unresolved) statement (PGC-345).
    fn read_keying(&mut self, msg: &CacheMessage) -> Option<Arc<KeyingSettings>> {
        let in_block = self.in_transaction();
        let keying = match self.session_settings.serve_keying(in_block) {
            Ok(keying) => keying,
            Err(_) if matches!(msg, CacheMessage::Explain(..)) => {
                self.session_settings.keying_label(in_block)
            }
            Err(reason) => {
                debug!("{}, forwarding to origin", reason.describe());
                crate::metrics::handles().query.uncacheable.increment(1);
                return None;
            }
        };
        // A read over a row-level-secured relation is keyed on the
        // session values its policies read as well (PGC-113), and a
        // read with session terms of its own on their folded values
        // (PGC-580); a value the session cannot supply forwards.
        let Some(cq) = msg.cacheable_query() else {
            return Some(keying);
        };
        match self.session_keying_apply(keying, cq, in_block) {
            Ok(keying) => Some(keying),
            Err(reason) => {
                debug!("{reason}, forwarding to origin");
                session_term_forward_count(&reason);
                None
            }
        }
    }

    /// Read-after-write gate (PGC-124): if this cacheable read could be
    /// superseded by a still-pending write on this connection, forward it
    /// to origin rather than serve a value that predates the write.
    /// Skipped when the log is empty (the common case).
    fn write_log_admits(&mut self, msg: &CacheMessage, keys: &ReadKeys) -> bool {
        if self.write_log.is_empty() {
            return true;
        }
        if let Some(watermark) = self.dispatch_handle.settled_lsn() {
            self.write_log.purge(watermark);
        }
        match self.write_log_decide(msg, keys) {
            Some(RawDecision::Forward(reason, blocker)) => {
                self.raw_forward_count(reason, blocker);
                false
            }
            Some(RawDecision::ServeDisjoint(kinds)) => {
                disjoint_serve_count(kinds);
                true
            }
            Some(RawDecision::Serve) | None => true,
        }
    }

    /// The gate's verdict for a read; `None` for a message that reads no
    /// query of its own.
    fn write_log_decide(&self, msg: &CacheMessage, keys: &ReadKeys) -> Option<RawDecision> {
        let cq = msg.cacheable_query()?;
        // Look the read's registered form up only when a pending write
        // names one of its tables: the form gives the gate the exact
        // relations (PGC-542) and the row-level ranges (PGC-369/381/382)
        // it decides with.
        let concerned = self.write_log.names_pending(cq.tree().table_names());
        // Under the extended protocol the read still carries `$n`
        // placeholders here; substitute the bind values so the gate's
        // fingerprint matches the post-bind form the cache is registered
        // under.
        let bound = concerned.then(|| read_query_bound(msg)).flatten();
        let read_query = bound.as_ref().map_or(cq.tree(), SubstitutedQuery::tree);
        let read = concerned
            .then(|| {
                let key = keys
                    .session_key
                    .unwrap_or_else(|| keys.keying.session_key(SessionDigest::of(read_query)));
                self.dispatch_handle.cached_query_read_facts(key)
            })
            .flatten();
        let relations = read.as_ref().map(|facts| &facts.relations);
        Some(self.write_log.decide(read_query, relations))
    }

    /// Count a read the read-after-write gate forwarded. Inside a block
    /// the intersecting write is the block's own uncommitted one (never
    /// stamped until commit), which is not a clearance delay: count it
    /// under the transaction gate, not PGC-440's stage attribution.
    fn raw_forward_count(&self, reason: RawForwardReason, blocker: RawBlocker) {
        let m = crate::metrics::handles();
        if self.in_transaction() {
            m.txn.forward_pending_write.increment(1);
            return;
        }
        match reason {
            RawForwardReason::Table => m.raw.forwards_table.increment(1),
            RawForwardReason::Connection => m.raw.forwards_connection.increment(1),
        }
        let received = self.dispatch_handle.received_lsn();
        match forward_cause(blocker, received) {
            RawForwardCause::Unstamped => m.raw.forward_blocked_unstamped.increment(1),
            RawForwardCause::DeliveryLag => m.raw.forward_blocked_delivery_lag.increment(1),
            RawForwardCause::ApplyLag => m.raw.forward_blocked_apply_lag.increment(1),
        }
    }
}
