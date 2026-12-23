use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use dashmap::Entry;
use ecow::EcoString;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::{Notify, oneshot};
use tokio_util::bytes::BytesMut;
use tracing::{debug, error, info, instrument, trace};

use super::explain::ExplainClient;
use super::{CacheDispatch, QueryRequest, ServeJob};
use crate::cache::Generation;
use crate::cache::coalesce_queue::{CoalesceKey, CoalesceQueue, coalesce_deadline};
use crate::cache::messages::{
    CacheMessage, CacheOutcome, CacheReply, PipelineContext, PortalRun, ProxyMessage, QueryCommand,
    ResolveRequest, ResolveResult, slices_concat,
};
use crate::cache::mv::MvMeta;
use crate::cache::mv_shape::ShapeGate;
use crate::cache::portal_snapshot::KeptQuery;
use crate::cache::privileges::PrivilegeCheck;
use crate::cache::query::{RowLimit, SubstitutedQuery, limit_is_sufficient};
use crate::cache::reference_settings;
use crate::cache::refusals::Refusal;
use crate::cache::reg_bucket::RegRateBucket;
use crate::cache::reply::ReplySender;
use crate::cache::serve_decision::{DecisionInput, EntrySnapshot, ServeDecision, serve_decide};
use crate::cache::types::{
    CacheStateView, CachedQueryState, CachedQueryView, QueryMetrics, ReadFacts, RlsRelations,
    WriteTargetMap,
};
use crate::cache::{CacheError, CacheResult, fast_path};
use crate::pg::Lsn;
use crate::pg::protocol::backend::TransactionStatus;
use crate::proxy::ClientSocket;
use crate::query::keying_settings::KeyingSettings;
use crate::query::resolve::PrivilegeNeeds;
use crate::query::{Fingerprint, SessionKey};
use crate::result::error_chain_format;
use crate::settings::{CachePolicy, DynamicConfig, Settings, TableVerdict};
use crate::timing::{QueryTiming, duration_to_ns_u64};

/// Minimum credit stamped on a Pending entry when the previous tick saw fewer
/// hits (cold start, low traffic). Without hits a candidate survives this
/// many units of Pending-set growth, each `eviction::PENDING_SAFETY_DIVISOR`
/// inserts, which also bounds the set in cold start at floor times divisor
/// entries.
const MIN_PENDING_CREDIT: u32 = 100;

/// Test-only deterministic fault injection for the coalesce enqueue/drain race.
/// The race window between observing `Loading` and enqueuing the waiter is a few
/// microseconds and cannot be provoked probabilistically, so a stress test widens
/// it here. Compiled out entirely unless built with `--features fault-injection`.
#[cfg(feature = "fault-injection")]
mod fault {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    static COALESCE_DELAY: AtomicBool = AtomicBool::new(false);

    /// Arm from the environment (read once at `CacheDispatch` construction).
    pub(super) fn init() {
        if std::env::var_os("PGCACHE_FAULT_COALESCE_DELAY").is_some() {
            COALESCE_DELAY.store(true, Ordering::Relaxed);
        }
    }

    /// When armed, delay between the `Loading` observation and the enqueue so a
    /// concurrently-completing population's drain reliably interleaves.
    pub(super) async fn coalesce_enqueue_delay() {
        if COALESCE_DELAY.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

#[cfg(feature = "fault-injection")]
async fn fault_coalesce_enqueue_delay() {
    fault::coalesce_enqueue_delay().await;
}
#[cfg(not(feature = "fault-injection"))]
async fn fault_coalesce_enqueue_delay() {}

/// Kept reads of an entry's first rows left to origin before one asks for
/// the result whole: what admits a query, for the same reason. The cost of
/// loading it is worth paying for a read seen that often.
fn growth_threshold(cfg: &DynamicConfig) -> u32 {
    match cfg.cache_policy {
        CachePolicy::Fifo => 1,
        CachePolicy::Clock => cfg.admission_threshold.max(1),
    }
}

/// The per-dispatch identity and decision inputs every decision arm reads.
struct DispatchTarget {
    fingerprint: Fingerprint,
    input: DecisionInput,
}

impl QueryRequest {
    /// The LIMIT the serve reads: the query's own, cut to the Execute's row
    /// limit.
    pub(super) fn serve_limit(&self) -> RowLimit {
        match self.pipeline.as_ref().and_then(|p| p.portal_run.max_rows()) {
            Some(max_rows) => self.limit.count_capped(u64::from(max_rows.get())),
            None => self.limit,
        }
    }

    /// Rows of the query's result this read needs, `None` for all of them.
    /// A portal the serve keeps can be read to its end.
    pub(super) fn rows_needed(&self) -> Option<u64> {
        if self.portal_keep() {
            self.limit.rows_needed()
        } else {
            self.serve_limit().rows_needed()
        }
    }

    /// Rows the read needs when its serve may keep only the first `kept`
    /// rows of the result: those and one more, which tells a longer result.
    pub(super) fn rows_needed_kept(&self, kept: u64) -> Option<u64> {
        self.limit
            .count_capped(kept.saturating_add(1))
            .rows_needed()
    }

    /// Whether the serve keeps what the portal's later Executes read
    /// (ADR-076): a Bind run by none of its unit's frames, or a row-limited
    /// Execute inside a block, whose portal outlives the Sync.
    pub(super) fn portal_keep(&self) -> bool {
        match self.pipeline.as_ref().map(|p| p.portal_run) {
            Some(PortalRun::Store) => true,
            Some(PortalRun::Limit(_)) => {
                self.transaction_status == TransactionStatus::InTransaction
            }
            Some(PortalRun::Whole) | None => false,
        }
    }

    /// Forward this request to origin.
    pub(super) fn forward(self) -> CacheResult<()> {
        reply_forward(
            self.reply_tx,
            self.client_socket,
            forward_bytes(self.pipeline, self.data),
            self.timing,
        )
    }
}

impl CacheDispatch {
    /// Whether the cache is under memory pressure. Read by the proxy to drop
    /// its interned cacheability verdicts as a last resort; the flag is
    /// per-cache-generation and this dispatch is republished on restart, so
    /// callers always observe the live one rather than a stale capture.
    pub fn memory_pressure(&self) -> bool {
        self.state_view
            .registration_throttled
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The settled watermark for this generation — every origin
    /// transaction committing at or below it is either applied to the cache or
    /// produced no decodable output. Read by proxy connections to clear
    /// per-connection read-after-write logs (PGC-124). Read through the current
    /// dispatch (never a cached `Arc`) so a cache restart never surfaces a
    /// stale-high value.
    pub fn settled_lsn(&self) -> Lsn {
        Lsn::from_raw(self.state_view.settled_lsn.load(Ordering::Relaxed))
    }

    /// Count a kept read of `query` that origin answered or finished.
    pub(crate) fn growth_vote(&self, query: KeptQuery) {
        self.state_view.growth_vote(query);
    }

    /// The decode-stage receive cursor for this generation — the highest WAL
    /// position origin has delivered. Read by the read-after-write gate's
    /// forward attribution (PGC-440) to split apply lag from delivery lag.
    pub fn received_lsn(&self) -> Lsn {
        Lsn::from_raw(self.state_view.received_lsn.load(Ordering::Relaxed))
    }

    /// The write-target map for this generation: which cached relations a
    /// write to a name lands rows in (ADR-048, PGC-542).
    pub fn write_targets(&self) -> Arc<WriteTargetMap> {
        self.state_view.write_targets.load_full()
    }

    /// The row-level-secured relations and the settings their policies read
    /// (PGC-113), for the proxy's keying of a read naming one.
    pub fn rls_relations(&self) -> Arc<RlsRelations> {
        self.state_view.rls_relations.load_full()
    }

    /// The resolved form of a registered (Ready) query, if present. Used by the
    /// read-after-write gate for row-level INSERT disjointness (PGC-124) — the
    /// proxy has no catalog to resolve the query itself, so it reads the resolved
    /// node the writer produced at registration. `None` for unregistered or
    /// still-loading queries, or a session key with no alias yet (the gate
    /// then forwards conservatively).
    pub(crate) fn cached_query_read_facts(&self, key: SessionKey) -> Option<Arc<ReadFacts>> {
        let fingerprint = self.fingerprint_for_key(key)?;
        let view = self.state_view.cached_queries.get(&fingerprint)?;
        if !matches!(view.state, CachedQueryState::Ready) {
            return None;
        }
        view.serving
            .as_ref()
            .map(|serving| Arc::clone(&serving.read_facts))
    }

    /// The fingerprint the alias map has for a session key; `None` is an
    /// alias miss.
    pub(super) fn fingerprint_for_key(&self, key: SessionKey) -> Option<Fingerprint> {
        self.state_view
            .aliases
            .get(&key)
            .map(|alias| alias.fingerprint)
    }

    /// Ask the writer which fingerprint a session key resolves to under the
    /// request's keying settings. One round trip per (query, settings) pair
    /// process wide: the writer records the alias, so later requests find it
    /// in `fingerprint_for_key`. `None` when the query does not resolve
    /// (forward).
    pub(super) async fn session_key_resolve(
        &self,
        session_key: SessionKey,
        cacheable_query: SubstitutedQuery,
        keying: &Arc<KeyingSettings>,
    ) -> Option<Fingerprint> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let request = ResolveRequest {
            session_key,
            cacheable_query,
            keying: Arc::clone(keying),
            reply_tx,
        };
        if self.query_tx.send(QueryCommand::Resolve(request)).is_err() {
            debug!("resolve channel closed; forwarding query to origin");
            return None;
        }
        match reply_rx.await {
            Ok(ResolveResult::Resolved(fingerprint)) => Some(fingerprint),
            Ok(ResolveResult::Unresolvable) => {
                debug!("session key {session_key} did not resolve; forwarding");
                None
            }
            Err(_) => {
                debug!("resolve reply dropped; forwarding query to origin");
                None
            }
        }
    }

    pub async fn new(
        settings: &Settings,
        query_tx: UnboundedSender<QueryCommand>,
        serve_tx: UnboundedSender<ServeJob>,
        state_view: Arc<CacheStateView>,
        cdc_connected: Arc<AtomicBool>,
        watermark_nudge: Arc<Notify>,
    ) -> CacheResult<Self> {
        #[cfg(feature = "fault-injection")]
        fault::init();
        let cfg = settings.dynamic.load();
        let filter = &cfg.table_filter;
        if let Some(names) = &cfg.allowed_tables
            && filter.has_allowlist()
        {
            info!("table allowlist enabled: {names:?}");
        }
        if let Some(names) = &cfg.excluded_tables
            && filter.has_exclusions()
        {
            info!("tables excluded from caching: {names:?}");
        }
        if !filter.has_allowlist() && !filter.has_exclusions() {
            info!("no table allowlist or exclusions, all tables cacheable");
        }
        filter.conflicts_warn();

        let reg_bucket = Arc::new(RegRateBucket::new(Arc::clone(&state_view.reg_gate)));
        Ok(Self {
            query_tx,
            serve_tx,
            state_view,
            dynamic: settings.dynamic.clone(),
            waiting: Arc::new(CoalesceQueue::new()),
            cdc_connected,
            watermark_nudge,
            reg_bucket,
        })
    }

    /// Inline dispatch entry point for a connection task. Applies CDC-liveness
    /// gating, converts the proxy message (parameter substitution), and routes
    /// to [`query_dispatch`](Self::query_dispatch). Replaces the former central
    /// dispatch hop: every connection calls this directly.
    pub async fn dispatch_proxy(&mut self, proxy_msg: ProxyMessage) {
        let ProxyMessage {
            message,
            client_socket,
            reply_tx,
            keying,
            session_key,
            output_settings,
            effective_role,
            timing,
            pipeline,
            transaction_status,
        } = proxy_msg;

        // `pgcache_explain(...)` is a diagnostic that runs against cached state
        // directly; route it before CDC-liveness gating and query conversion.
        if let CacheMessage::Explain(spec, _) = message {
            self.explain_dispatch(
                spec,
                ExplainClient {
                    client_socket,
                    reply_tx,
                    timing,
                    transaction_status,
                },
                &keying,
            );
            return;
        }

        // CDC down, or not yet settled past the writer's startup position:
        // forward to origin rather than serve possibly-stale data.
        if !self.cdc_connected.load(Ordering::Relaxed) || !self.state_view.cdc_caught_up() {
            let data = message.into_data();
            let _ = reply_forward(
                reply_tx,
                client_socket,
                forward_bytes(pipeline, data),
                timing,
            );
            return;
        }

        match message.into_query_data() {
            Ok(query_data) => {
                let request = QueryRequest {
                    query_type: query_data.query_type,
                    data: query_data.data,
                    query: query_data.query,
                    limit: query_data.limit,
                    result_formats: query_data.result_formats,
                    client_socket,
                    reply_tx,
                    keying,
                    session_key,
                    output_settings,
                    effective_role,
                    timing,
                    pipeline,
                    transaction_status,
                    kept_rows: None,
                };
                self.query_dispatch_logged(request).await;
            }
            Err((e, data)) => {
                debug!("forwarding to origin due to parameter conversion error: {e}");
                let _ = reply_forward(
                    reply_tx,
                    client_socket,
                    forward_bytes(pipeline, data),
                    timing,
                );
            }
        }
    }

    /// Dispatch a request and log a failure: the client has been answered or
    /// forwarded by then, so nothing upstream can act on it.
    async fn query_dispatch_logged(&mut self, request: QueryRequest) {
        if let Err(e) = self.query_dispatch(request).await {
            error!(
                "query dispatch failed: {}",
                error_chain_format(e.current_context()),
            );
        }
    }

    // Span at trace level: at info/debug the fmt layer allocates per-span
    // extensions, which would put one heap allocation on every cache hit.
    #[instrument(skip_all, level = "trace")]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn query_dispatch(&mut self, mut msg: QueryRequest) -> CacheResult<()> {
        let cfg = self.dynamic.load();
        let Some((session_key, fingerprint)) = self.identity_resolve(&msg, &cfg).await else {
            return msg.forward();
        };
        trace!("{fingerprint}");

        let mut cache_entry = self.entry_lookup_timed(fingerprint);
        let rows_needed = self.rows_needed_route(&msg, cache_entry.as_ref(), &cfg);
        let target = self.dispatch_target(fingerprint, rows_needed, &cfg);
        // Stamp lookup_complete uniformly across all paths so `lookup_seconds`
        // means "proxy dispatch → cache state lookup done." Path-specific
        // post-lookup work is captured by dedicated histograms
        // (forward_decision / coalesce_intake / coalesce_wait).
        msg.timing.lookup_complete_at = Some(Instant::now());

        // Retry loop: decisions that write state re-decide under the write
        // guard (`transition_apply`), and the coalesce arm re-checks under the
        // waiting lock. Losing either race falls through to re-read the entry
        // and re-dispatch against the fresh state.
        loop {
            let snapshot = cache_entry.as_ref().map(EntrySnapshot::from);
            let decision = serve_decide(snapshot.as_ref(), &target.input, || {
                self.reg_bucket.try_take()
            });
            match decision {
                ServeDecision::Hit => {
                    return self.ready_hit(&target, cache_entry.as_ref(), msg).await;
                }

                // Ready but insufficient rows — forward and request a limit bump.
                // A single dispatch claims the bump; if another bumper won (or a
                // completed bump made the entry sufficient), re-dispatch.
                ServeDecision::LimitBump { .. } => {
                    trace!(
                        "limit bump {fingerprint} cached={:?} needed={:?}",
                        snapshot.and_then(|s| s.max_limit),
                        target.input.rows_needed
                    );
                    if self
                        .transition_apply(fingerprint, decision, &target.input)
                        .is_some()
                    {
                        return self.limit_bump_forward(&target, msg);
                    }
                }

                ServeDecision::Coalesce => match self.coalesce_enqueue(&target, msg).await {
                    Ok(()) => return Ok(()),
                    Err(returned) => msg = returned,
                },

                // Pending (count a hit, admit at threshold), Invalidated (fast
                // readmit) or cold (claim the slot): the writer runs the
                // subsumption check and, on `Admit`, registers and populates.
                ServeDecision::Register { .. } => {
                    trace!(
                        "register {fingerprint} from {:?}",
                        snapshot.map(|s| s.state)
                    );
                    if let Some(ServeDecision::Register { action, .. }) =
                        self.transition_apply(fingerprint, decision, &target.input)
                    {
                        return self
                            .subsumption_await(msg, session_key, fingerprint, action)
                            .await;
                    }
                }

                // Memory pressure or the new-registration rate cap (PGC-277):
                // forward to origin without touching cache state.
                ServeDecision::Forward(reason) => {
                    trace!("forward {fingerprint}: {reason:?}");
                    crate::metrics::handles()
                        .cache
                        .registration_throttled_total
                        .increment(1);
                    return msg.forward();
                }
            }

            // Lost a race: re-read the entry and re-dispatch against the
            // now-current state.
            cache_entry = self.entry_snapshot_read(fingerprint);
        }
    }

    /// A refusal the writer remembered for a table this read names
    /// (ADR-074): the read forwards without asking the writer again.
    fn read_refusal(&self, msg: &QueryRequest) -> Option<Refusal> {
        let role = msg
            .keying
            .rls
            .as_ref()
            .and_then(|rls| rls.current_user.as_deref());
        self.state_view.refusals.find(
            msg.query.tree().table_names(),
            &msg.keying.search_path,
            role,
        )
    }

    /// The identity of an admissible request, with the session key it was
    /// found under: through the alias map, or — once per (query, keying
    /// settings) pair — by asking the writer to resolve the query. `None`
    /// forwards: a table the table filter refuses, a table the writer
    /// refused before, a brand-new pair under throttle (before resolving,
    /// as a brand-new entry would), or a query that does not resolve.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn identity_resolve(
        &self,
        msg: &QueryRequest,
        cfg: &DynamicConfig,
    ) -> Option<(SessionKey, Fingerprint)> {
        let tables = msg.query.tree().table_names();
        match cfg.table_filter.references_verdict(tables) {
            TableVerdict::Cacheable => {}
            TableVerdict::NotAllowed => {
                crate::metrics::handles()
                    .query
                    .allowlist_skipped
                    .increment(1);
                return None;
            }
            TableVerdict::Excluded => {
                crate::metrics::handles()
                    .query
                    .excluded_skipped
                    .increment(1);
                return None;
            }
        }
        let session_key = msg
            .session_key
            .unwrap_or_else(|| msg.query.session_key(&msg.keying));
        if let Some(fingerprint) = self.fingerprint_for_key(session_key) {
            return Some((session_key, fingerprint));
        }
        if let Some(refusal) = self.read_refusal(msg) {
            trace!("session key {session_key} names a refused table: {refusal:?}");
            refusal.forward_count();
            return None;
        }
        if self.state_view.throttled() {
            crate::metrics::handles()
                .cache
                .registration_throttled_total
                .increment(1);
            return None;
        }
        let Ok(cacheable_query) = msg.query.substituted() else {
            debug!("session key {session_key} has a placeholder no value binds; forwarding");
            return None;
        };
        let fingerprint = self
            .session_key_resolve(session_key, cacheable_query, &msg.keying)
            .await?;
        Some((session_key, fingerprint))
    }

    /// Whether `role` may be served a read needing `needs` (PGC-463). A
    /// missing verdict forwards the read and asks the writer to look it up;
    /// a denied one forwards it to origin's own error.
    pub(super) fn privilege_gate(&self, role: &EcoString, needs: &PrivilegeNeeds) -> bool {
        let m = crate::metrics::handles();
        match self.state_view.privileges.check(role, needs) {
            PrivilegeCheck::Allowed => true,
            PrivilegeCheck::Denied => {
                m.query.privilege_forward_denied.increment(1);
                false
            }
            PrivilegeCheck::Pending(lookup) => {
                m.query.privilege_forward_pending.increment(1);
                if !lookup.is_empty()
                    && self
                        .query_tx
                        .send(QueryCommand::PrivilegeResolve(lookup))
                        .is_err()
                {
                    debug!("privilege lookup channel closed; forwarding");
                }
                false
            }
        }
    }

    /// The dispatch's fingerprint and decision inputs.
    fn dispatch_target(
        &self,
        fingerprint: Fingerprint,
        rows_needed: Option<u64>,
        cfg: &DynamicConfig,
    ) -> DispatchTarget {
        DispatchTarget {
            fingerprint,
            input: DecisionInput {
                rows_needed,
                admission_threshold: cfg.admission_threshold,
                cache_policy: cfg.cache_policy,
                throttled: self.state_view.throttled(),
                pending_credit: self.pending_initial_credit(),
            },
        }
    }

    /// Rows of the query's result the read of `msg` needs of `entry`. A read
    /// whose serve keeps the first rows needs those, until the entry's kept
    /// reads have been left to origin often enough: then it needs the
    /// result whole, up to the portal row cap, and an entry short of that
    /// is repopulated (ADR-077).
    fn rows_needed_route(
        &self,
        msg: &QueryRequest,
        entry: Option<&CachedQueryView>,
        cfg: &DynamicConfig,
    ) -> Option<u64> {
        let Some(kept) = self.kept_rows(msg, entry) else {
            return msg.rows_needed();
        };
        let votes = entry.map_or(0, |entry| entry.growth_votes);
        if votes >= growth_threshold(cfg) && !self.state_view.throttled() {
            msg.rows_needed_kept(self.state_view.portal_snapshots.max_rows)
        } else {
            msg.rows_needed_kept(kept)
        }
    }

    /// Rows the serve of `msg` keeps of a longer result, leaving the rest
    /// to origin (ADR-077). `None` keeps the whole result: the cache holds
    /// it, within the portal row cap, and needs nothing of origin. A serve
    /// keeps the first rows only of a result the entry holds part of, or
    /// one that outgrew the row cap; the proxy can bind the portal on
    /// origin, and the query's order is total, so its first rows are the
    /// same rows there.
    fn kept_rows(&self, msg: &QueryRequest, entry: Option<&CachedQueryView>) -> Option<u64> {
        let entry = entry?;
        let serving = entry.serving.as_ref()?;
        if !serving.read_facts.order_total {
            return None;
        }
        let kept = self.kept_rows_offered(msg)?;
        let whole = limit_is_sufficient(serving.max_limit, msg.rows_needed());
        let over_cap = entry.over_cap_forwards > 0 && self.over_cap_possible(msg.limit);
        (!whole || over_cap).then_some(kept)
    }

    /// Rows the serve of `msg` would keep of a longer result if the query's
    /// order is total.
    pub(super) fn kept_rows_offered(&self, msg: &QueryRequest) -> Option<u64> {
        let pipeline = msg.pipeline.as_ref()?;
        if !pipeline.rest_on_origin || !msg.portal_keep() {
            return None;
        }
        self.state_view
            .portal_snapshots
            .kept_rows(pipeline.portal_run)
    }

    /// The first entry lookup, timed into `lookup_latency`.
    fn entry_lookup_timed(&self, fingerprint: Fingerprint) -> Option<CachedQueryView> {
        let lookup_start = Instant::now();
        let entry = self.entry_snapshot_read(fingerprint);
        crate::metrics::handles()
            .cache
            .lookup_latency
            .record(lookup_start.elapsed().as_secs_f64());
        entry
    }

    /// A clone of the query's current state-view entry, if any.
    fn entry_snapshot_read(&self, fingerprint: Fingerprint) -> Option<CachedQueryView> {
        self.state_view
            .cached_queries
            .get(&fingerprint)
            .map(|entry| entry.clone())
    }

    /// Serve a Ready query from the cache.
    async fn ready_hit(
        &self,
        target: &DispatchTarget,
        entry: Option<&CachedQueryView>,
        mut msg: QueryRequest,
    ) -> CacheResult<()> {
        let fingerprint = target.fingerprint;
        let Some((generation, serving)) =
            entry.and_then(|entry| Some((entry.generation, entry.serving.as_ref()?)))
        else {
            // The writer writes Ready with its serving; serve from origin
            // rather than guess if not.
            debug_assert!(false, "Ready entry without a serving {fingerprint}");
            debug!("ready entry without a serving, forwarding {fingerprint}");
            return msg.forward();
        };
        // A literal the writer could not canonicalise means what the
        // reference settings make of it; a session on other settings would
        // read different rows from origin.
        if serving.reference_only && msg.keying.literals != reference_settings::current().literals {
            crate::metrics::handles()
                .cache
                .reference_only_forward_total
                .increment(1);
            return msg.forward();
        }
        if !self.privilege_gate(&msg.effective_role, &serving.read_facts.privilege_needs) {
            return msg.forward();
        }
        // The entry may be another registration than the one the rows
        // needed were worked out against.
        let kept_rows = self.kept_rows(&msg, entry);
        // A result that outgrew the row cap is not stored whole again for
        // the reads the mark counts: one that can keep its first rows does,
        // the others go to origin.
        if msg.portal_keep()
            && entry.is_some_and(|entry| entry.over_cap_forwards > 0)
            && self.over_cap_possible(msg.limit)
            && self.state_view.over_cap_forward_take(fingerprint)
            && kept_rows.is_none()
        {
            crate::metrics::handles()
                .cache
                .portal_snapshot_forward_over_cap
                .increment(1);
            self.metrics_miss_record(fingerprint);
            return msg.forward();
        }
        if msg.portal_keep()
            && kept_rows.is_none()
            && !limit_is_sufficient(serving.max_limit, msg.rows_needed())
        {
            self.metrics_miss_record(fingerprint);
            return msg.forward();
        }
        msg.kept_rows = kept_rows;
        self.metrics_hit_record(fingerprint);
        self.clock_reference_set(target.input.cache_policy, &fingerprint);
        self.hit_serve(
            fingerprint,
            msg,
            Arc::clone(&serving.bound),
            Arc::clone(&serving.serve_shape),
            generation,
            target.input.rows_needed,
        )
        .await
    }

    /// Whether a result under `limit` can outgrow the portal row cap. Queries
    /// that differ only in LIMIT share an entry, so one that cannot must not
    /// follow the entry's over-cap forwards.
    fn over_cap_possible(&self, limit: RowLimit) -> bool {
        limit
            .count
            .is_none_or(|count| count > self.state_view.portal_snapshots.max_rows)
    }

    /// The limit bump was claimed: forward this request and ask the writer to
    /// re-populate with the larger limit.
    fn limit_bump_forward(&self, target: &DispatchTarget, msg: QueryRequest) -> CacheResult<()> {
        self.metrics_miss_record(target.fingerprint);
        msg.forward()?;
        self.query_tx
            .send(QueryCommand::LimitBump {
                fingerprint: target.fingerprint,
                max_limit: target.input.rows_needed,
            })
            .map_err(|_| CacheError::WriterSend)?;
        Ok(())
    }

    /// Loading — coalesce: queue the request for dispatch from cache once the
    /// population completes. The state is re-checked under the waiting lock to
    /// avoid an orphaned waiter: the writer sets `Ready` before sending the
    /// notify that drains this queue, so if we still observe `Loading` while
    /// holding the lock, the drain has not yet removed our group (or will see
    /// us). Otherwise the request comes back for re-dispatch.
    // The large `Err` payload is intentional, as in `enqueue_if_loading`: it
    // returns the message by move for re-dispatch, and boxing would allocate
    // on the (rare) state-advanced path.
    #[allow(clippy::result_large_err)]
    async fn coalesce_enqueue(
        &self,
        target: &DispatchTarget,
        mut msg: QueryRequest,
    ) -> Result<(), QueryRequest> {
        let fingerprint = target.fingerprint;
        // A kept serve answers one portal; origin answers this one meanwhile.
        if msg.portal_keep() {
            self.metrics_miss_record(fingerprint);
            if let Err(e) = msg.forward() {
                debug!("forwarding a row-limited read in a block failed: {e}");
            }
            return Ok(());
        }
        trace!("cache loading, coalesce {fingerprint}");
        fault_coalesce_enqueue_delay().await;
        let key = CoalesceKey::from_request(&msg);
        let now = Instant::now();
        msg.timing.waiter_enqueued_at = Some(now);
        // Forward to origin once this waiter has waited longer than the
        // population is expected to take (cold: fixed; re-pop: scaled by the
        // per-query fetch+stage estimate), so a slow population can't stall
        // serving (PGC-335).
        let estimate = self
            .state_view
            .metrics
            .get(&fingerprint)
            .and_then(|m| m.population_fetch_stage_ewma_ms);
        msg.timing.deadline_at = Some(now + coalesce_deadline(estimate));
        self.waiting
            .enqueue_if_loading(&self.state_view, fingerprint, key, msg)?;
        self.metrics_miss_record(fingerprint);
        #[allow(clippy::cast_precision_loss)]
        // queue depth, never near 2^53
        crate::metrics::handles()
            .cache
            .coalesce_waiting
            .set(self.waiting.waiter_count() as f64);
        Ok(())
    }

    /// Record a cache hit in per-query metrics.
    pub(super) fn metrics_hit_record(&self, fingerprint: Fingerprint) {
        fast_path::metrics_hit_record(&self.state_view, fingerprint);
    }

    /// Credit stamped on a Pending entry at insert and on each re-hit. Sized to
    /// the previous GC tick's hit count (floored at `MIN_PENDING_CREDIT`) so
    /// candidates survive ~1 GC interval of hits unless re-hit: a high miss
    /// rate keeps them longer on purpose. The writer decays `credit` by the
    /// current tick's hit delta (or, when that is dwarfed by the set's own
    /// growth, by a fraction of the tick's Pending inserts) on every GC pass
    /// and purges entries that drain to zero.
    fn pending_initial_credit(&self) -> u32 {
        self.state_view
            .last_hits_per_gc
            .load(Ordering::Relaxed)
            .max(MIN_PENDING_CREDIT)
    }

    /// Record a cache miss in per-query metrics.
    pub(super) fn metrics_miss_record(&self, fingerprint: Fingerprint) {
        if let Some(mut m) = self.state_view.metrics.get_mut(&fingerprint) {
            m.miss_count += 1;
        }
    }

    /// Set the CLOCK reference bit for eviction tracking.
    fn clock_reference_set(&self, cache_policy: CachePolicy, fingerprint: &Fingerprint) {
        fast_path::clock_reference_set(&self.state_view, cache_policy, fingerprint);
    }

    /// Apply a decision's state write under the write guard. For an existing
    /// entry the decision is re-made from the guarded state rather than
    /// trusting the caller's snapshot — the compare-and-set that makes the cold
    /// arms race-safe under the multi-thread runtime (cf.
    /// `fast_path::mv_schedule`); a cold claim inserts iff the slot is still
    /// vacant. Returns the decision actually applied (same kind as `decision`,
    /// possibly with a different admit action), or `None` when the entry
    /// advanced and the caller must re-dispatch.
    fn transition_apply(
        &self,
        fingerprint: Fingerprint,
        decision: ServeDecision,
        input: &DecisionInput,
    ) -> Option<ServeDecision> {
        let transition = decision.transition()?;
        if transition.expected.is_none() {
            // Cold claim: the caller's decision already consumed the
            // registration budget, so insert exactly what it decided.
            match self.state_view.cached_queries.entry(fingerprint) {
                Entry::Occupied(_) => return None,
                Entry::Vacant(slot) => {
                    if matches!(transition.new, CachedQueryState::Pending { .. }) {
                        self.state_view
                            .pending_inserts_since_gc
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    slot.insert(CachedQueryView {
                        state: transition.new,
                        generation: Generation::ZERO,
                        serving: None,
                        referenced: false,
                        over_cap_forwards: 0,
                        growth_votes: 0,
                        // Writer fills this in after resolution/classification.
                        mv: MvMeta::new(ShapeGate::Skip, None),
                    });
                }
            }
            let now = NonZeroU64::new(duration_to_ns_u64(self.state_view.started_at.elapsed()));
            self.state_view
                .metrics
                .entry(fingerprint)
                .or_insert_with(|| QueryMetrics::new(now, &self.state_view.latency_template));
            return Some(decision);
        }

        let mut entry = self.state_view.cached_queries.get_mut(&fingerprint)?;
        // The caller's decision already took the token a readmission needs
        // (and the other transitions need none): the guarded re-decide must
        // not forward on an empty bucket, or a readmit would loop and drain it.
        let guarded = serve_decide(Some(&EntrySnapshot::from(&*entry)), input, || true);
        if std::mem::discriminant(&guarded) != std::mem::discriminant(&decision) {
            return None;
        }
        entry.state = guarded.transition()?.new;
        Some(guarded)
    }
}

/// What a forwarded request sends to origin: the buffered pipeline bytes for
/// an extended-protocol request, else the request's own bytes.
pub(super) fn forward_bytes(pipeline: Option<PipelineContext>, data: BytesMut) -> BytesMut {
    match pipeline {
        Some(pipeline) => slices_concat(&pipeline.buffered_bytes),
        None => data,
    }
}

/// Forward a query to origin by sending the reply through the oneshot channel.
/// Returns the leased client write half to the connection.
pub(super) fn reply_forward(
    reply_tx: ReplySender<CacheReply>,
    socket: ClientSocket,
    buf: BytesMut,
    timing: QueryTiming,
) -> CacheResult<()> {
    reply_tx
        .send(CacheReply {
            socket,
            outcome: CacheOutcome::Forward(buf, timing),
        })
        .map_err(|_| CacheError::Reply.into())
}
