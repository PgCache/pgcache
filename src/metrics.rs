use std::fmt;
use std::sync::OnceLock;

use metrics::{Counter, Gauge, Histogram};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use rootcause::Report;

/// Metrics subsystem errors.
#[derive(Debug)]
pub enum MetricsError {
    /// Prometheus recorder build failed.
    Build(String),
    /// A global metrics recorder was already installed.
    RecorderInstall,
}

impl fmt::Display for MetricsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MetricsError::Build(msg) => write!(f, "{msg}"),
            MetricsError::RecorderInstall => {
                write!(f, "global metrics recorder already installed")
            }
        }
    }
}

impl std::error::Error for MetricsError {}

pub type MetricsResult<T> = Result<T, Report<MetricsError>>;

/// Metric names as constants for consistency
pub mod names {
    // Counter metrics
    pub const QUERIES_TOTAL: &str = "pgcache.queries.total";
    pub const QUERIES_CACHEABLE: &str = "pgcache.queries.cacheable";
    pub const QUERIES_UNCACHEABLE: &str = "pgcache.queries.uncacheable";
    pub const QUERIES_UNSUPPORTED: &str = "pgcache.queries.unsupported";
    pub const QUERIES_INVALID: &str = "pgcache.queries.invalid";
    pub const QUERIES_CACHE_HIT: &str = "pgcache.queries.cache_hit";
    pub const QUERIES_CACHE_MISS: &str = "pgcache.queries.cache_miss";
    pub const QUERIES_CACHE_ERROR: &str = "pgcache.queries.cache_error";
    /// Reads forwarded because a table is outside `allowed_tables`; counted
    /// at dispatch and at registration like `QUERIES_EXCLUDED_SKIPPED`.
    pub const QUERIES_ALLOWLIST_SKIPPED: &str = "pgcache.queries.allowlist_skipped";
    /// Reads forwarded because a table is in `excluded_tables`: at dispatch
    /// on the names the query writes, and at registration on the tables
    /// they resolve to.
    pub const QUERIES_EXCLUDED_SKIPPED: &str = "pgcache.queries.excluded_skipped";
    /// Registrations refused because a table has row-level security enabled
    /// (PGC-112); each such read forwards.
    pub const QUERIES_RLS_SKIPPED: &str = "pgcache.queries.rls_skipped";
    /// Cache hits forwarded on the role's privileges (PGC-463), by reason:
    /// `pending` (verdict being looked up) or `denied`.
    pub const QUERIES_PRIVILEGE_FORWARDS: &str = "pgcache.queries.privilege_forwards";
    /// Reads over a row-level-secured relation forwarded instead of inlined
    /// (PGC-113), by reason: `setting_unknown`, `default_deny`,
    /// `row_security_off`, `unsupported`.
    pub const QUERIES_RLS_FORWARDS: &str = "pgcache.queries.rls_forwards";
    /// Registrations refused on a function call (PGC-578), by reason:
    /// `unknown` (no function of the name and arity on the search_path),
    /// `not_on_cache` (a user or extension function the cache PG lacks),
    /// `not_immutable` (the overload the path picks, where only an immutable
    /// function may stand) or `inlined_elsewhere` (the path resolves a call
    /// whose body the proxy inlined to another function, PGC-579).
    pub const QUERIES_FUNCTION_FORWARDS: &str = "pgcache.queries.function_forwards";

    // Read-after-write tracking (PGC-124)
    /// Writes folded into a connection's read-after-write log.
    pub const RAW_WRITES_RECORDED: &str = "pgcache.raw.writes_recorded";
    /// Table-scoped writes naming no cached relation, recorded by name alone
    /// (PGC-542).
    pub const RAW_WRITES_UNRESOLVED: &str = "pgcache.raw.writes_unresolved";
    /// Waiting-tier merges: a table was stamped again before its previous bound
    /// cleared, coarsening that table's clearance to the later LSN — a signal
    /// that the apply watermark is falling behind the write rate.
    pub const RAW_TIER_MERGES: &str = "pgcache.raw.tier_merges";
    /// Commit-LSN probes injected on connections' origin sockets to bound
    /// pending writes.
    pub const RAW_PROBES: &str = "pgcache.raw.probes";
    /// Cacheable reads forwarded to origin by the read-after-write gate because
    /// they intersected a pending write. Labeled `scope` = table | connection.
    pub const RAW_FORWARDS: &str = "pgcache.raw.forwards";
    /// Forward attribution (PGC-440): which pipeline stage the blocking write
    /// was stuck at. Labeled `cause` = unstamped (commit-LSN probe not yet
    /// returned) | delivery_lag (bound past the decode-stage receive cursor —
    /// origin hasn't shipped the WAL) | apply_lag (WAL received but decode/
    /// apply/settle behind). Sums to `pgcache.raw.forwards`; the delivery vs
    /// apply split sizes what walsender solicitation vs faster settle recovers.
    pub const RAW_FORWARD_BLOCKED: &str = "pgcache.raw.forward_blocked";
    /// Realized clearance latency of a stamped tier: stamp → settled-watermark
    /// purge. A folded tier keeps its earliest stamp time, so this reports
    /// worst-case content age at clearance (PGC-440); tiers dropped at
    /// connection close or disable are not observed.
    pub const RAW_CLEARANCE_SECONDS: &str = "pgcache.raw.clearance_seconds";
    /// Cacheable reads served from cache despite a pending row-enumerable write,
    /// because the gate proved the read disjoint from it (row-level precision,
    /// PGC-379). One counter per write kind; a read disjoint from more than one
    /// kind increments each, so the sum can exceed the number of reads served.
    pub const RAW_SERVE_DISJOINT_INSERT: &str = "pgcache.raw.serve_disjoint_insert";
    pub const RAW_SERVE_DISJOINT_DELETE: &str = "pgcache.raw.serve_disjoint_delete";
    pub const RAW_SERVE_DISJOINT_UPDATE: &str = "pgcache.raw.serve_disjoint_update";
    /// A table's pending row-predicates overflowed its per-table cap and degraded
    /// to table-level opaque, losing row-precision until the segment clears. Split
    /// by cap: inserted rows vs combined update/delete predicates. The signal for
    /// whether the caps bite in practice (and thus whether raising/indexing them
    /// is worthwhile).
    pub const RAW_CAP_DEGRADED_INSERT: &str = "pgcache.raw.cap_degraded_insert";
    pub const RAW_CAP_DEGRADED_UPDATE_DELETE: &str = "pgcache.raw.cap_degraded_update_delete";

    // In-transaction serving (PGC-387)
    /// Cacheable reads served from cache inside a transaction block.
    pub const TXN_SERVED: &str = "pgcache.txn.served";
    /// Cacheable reads inside a transaction block forwarded to origin by the
    /// transaction gate. Labeled `reason` = failed (aborted block) |
    /// isolation_unknown | isolation_strict | pending_write (the block's own
    /// uncommitted writes intersect the read).
    pub const TXN_FORWARDS: &str = "pgcache.txn.forwards";

    // Histogram metrics (latency in seconds per Prometheus convention)
    /// End-to-end latency for cache hits: client message received → response written to client.
    pub const CACHE_QUERY_LATENCY_SECONDS: &str = "pgcache.query.cache_latency_seconds";
    /// End-to-end latency for origin queries: client message received → ReadyForQuery forwarded to client.
    pub const ORIGIN_QUERY_LATENCY_SECONDS: &str = "pgcache.query.origin_latency_seconds";
    /// Pure origin execution time: forward decision made → ReadyForQuery received (excludes proxy overhead).
    pub const ORIGIN_EXECUTION_SECONDS: &str = "pgcache.origin.execution_seconds";
    pub const CACHE_LOOKUP_LATENCY_SECONDS: &str = "pgcache.cache.lookup_latency_seconds";
    pub const QUERY_REGISTRATION_LATENCY_SECONDS: &str =
        "pgcache.query.registration_latency_seconds";

    // Connection metrics
    pub const CONNECTIONS_TOTAL: &str = "pgcache.connections.total";
    pub const CONNECTIONS_ACTIVE: &str = "pgcache.connections.active";
    pub const CONNECTIONS_ERRORS: &str = "pgcache.connections.errors";
    /// Interned cacheability verdicts shared across connections. Bounded by
    /// distinct SQL texts referenced by live connections, not by connection
    /// count.
    pub const CACHEABILITY_ENTRIES: &str = "pgcache.connections.cacheability_entries";

    // CDC/Replication metrics
    pub const CDC_EVENTS_PROCESSED: &str = "pgcache.cdc.events_processed";
    pub const CDC_INSERTS: &str = "pgcache.cdc.inserts";
    pub const CDC_UPDATES: &str = "pgcache.cdc.updates";
    pub const CDC_DELETES: &str = "pgcache.cdc.deletes";
    /// Logical decoding messages (`pg_logical_emit_message`) delivered on the
    /// stream, every prefix; pgcache's own carry the schema-change signal.
    pub const CDC_MESSAGES: &str = "pgcache.cdc.messages";
    pub const CDC_LAG_BYTES: &str = "pgcache.cdc.lag_bytes";
    pub const CDC_LAG_SECONDS: &str = "pgcache.cdc.lag_seconds";
    /// Keepalive marks absorbed into the run they arrived in (PGC-420): a run of
    /// consecutive marks is handled as one, at its highest LSN.
    pub const CDC_KEEPALIVE_MARKS_COALESCED: &str = "pgcache.cdc.keepalive_marks_coalesced";
    pub const CDC_FLUSH_STALENESS_SECONDS: &str = "pgcache.cdc.flush_staleness_seconds";
    /// Last LSN received from origin via XLogData. Set in the CDC processor
    /// thread on every replication message.
    pub const CDC_RECEIVED_LSN: &str = "pgcache.cdc.received_lsn";
    /// Last LSN acknowledged to origin via standby status update. Set in the
    /// CDC processor thread after each successful keep-alive send.
    pub const CDC_FLUSHED_LSN: &str = "pgcache.cdc.flushed_lsn";
    /// Highest LSN whose effects (cache mutations and invalidations) have been
    /// fully applied by the writer. Advances on transaction-commit and keep-alive
    /// marks delivered through the CDC command channel.
    pub const CDC_APPLIED_LSN: &str = "pgcache.cdc.applied_lsn";

    // Cache performance metrics
    pub const CACHE_INVALIDATIONS: &str = "pgcache.cache.invalidations";
    pub const CACHE_CDC_LOCAL_EVAL_HITS: &str = "pgcache.cache.cdc_local_eval_hits";
    pub const CACHE_CDC_PG_EVAL_HITS: &str = "pgcache.cache.cdc_pg_eval_hits";
    pub const CACHE_CDC_PREPARED_HITS: &str = "pgcache.cache.cdc_prepared_hits";
    pub const CACHE_CDC_PREPARED_MISSES: &str = "pgcache.cache.cdc_prepared_misses";
    pub const CACHE_CDC_TOAST_REPAIRS: &str = "pgcache.cache.cdc_toast_repairs";
    pub const CACHE_CDC_TOAST_FALLBACKS: &str = "pgcache.cache.cdc_toast_fallbacks";
    /// Population merges aborted (and repopulated) because their staging held
    /// a row a toast fallback left unrepairable (PGC-464).
    pub const CACHE_CDC_TOAST_STALE_ABORTS: &str = "pgcache.cache.cdc_toast_stale_aborts";
    pub const CACHE_EVICTIONS: &str = "pgcache.cache.evictions";
    pub const CACHE_READMISSIONS: &str = "pgcache.cache.readmissions";
    /// Readmissions served by a Ready parent instead of a population (PGC-532).
    pub const CACHE_READMISSION_SUBSUMPTIONS: &str = "pgcache.cache.readmission_subsumptions";
    /// Readmissions deferred because the pending-merge head had waited longer
    /// than the query's last Ready period lasted (PGC-553).
    pub const CACHE_READMISSIONS_DEFERRED: &str = "pgcache.cache.readmissions_deferred";
    pub const CACHE_SUBSUMPTIONS: &str = "pgcache.cache.subsumptions";
    /// Subsumptions that covered a reference value by value, split on its
    /// in-set columns (PGC-494).
    pub const CACHE_SUBSUMPTIONS_SPLIT: &str = "pgcache.cache.subsumptions_split";
    /// Subsumptions served by a cached join of the same shape under a wider
    /// WHERE (PGC-417).
    pub const CACHE_SUBSUMPTIONS_JOIN: &str = "pgcache.cache.subsumptions_join";
    /// Registrations parked on a populating parent that covers them instead
    /// of populating (PGC-496).
    pub const CACHE_SUBSUMPTION_WAITS: &str = "pgcache.cache.subsumption_waits";
    /// Parked registrations released to their own population after all.
    pub const CACHE_SUBSUMPTION_WAIT_FALLBACKS: &str = "pgcache.cache.subsumption_wait_fallbacks";
    pub const CACHE_SUBSUMPTION_LATENCY_SECONDS: &str = "pgcache.cache.subsumption_latency_seconds";

    // Materialized result metrics
    /// Requests served directly from the MV table (fast path).
    pub const CACHE_MV_HITS: &str = "pgcache.cache.mv_hits";
    /// Cache hits where mv_state != Fresh — fell through to source-row eval.
    pub const CACHE_MV_FALLTHROUGH: &str = "pgcache.cache.mv_fallthrough";
    /// `Pending` hits whose rebuild scheduling was suppressed by the
    /// discard-backoff cooldown (PGC-364); a subset of `mv_fallthrough`.
    pub const CACHE_MV_BUILDS_SUPPRESSED: &str = "pgcache.cache.mv_builds_suppressed";
    /// Rebuilds committed by the writer (Dirty → Fresh transitions).
    pub const CACHE_MV_REBUILDS: &str = "pgcache.cache.mv_rebuilds";
    /// Builds dropped without producing a Fresh MV: dispatch preconditions not
    /// met (source-row state not Ready), or the build was dirtied by a CDC
    /// change while its task was in flight and discarded at completion.
    pub const CACHE_MV_SKIPPED_REBUILDS: &str = "pgcache.cache.mv_skipped_rebuilds";
    /// Dirty MV tables truncated by the eviction pre-sweep.
    pub const CACHE_MV_DIRTY_TRUNCATES: &str = "pgcache.cache.mv_dirty_truncates";
    /// Dirty marks skipped on a Fresh or Building MV because the UPDATE
    /// changed no column its query reads (PGC-404), per row and MV.
    pub const CACHE_MV_DIRTY_SKIPPED: &str = "pgcache.cache.mv_dirty_skipped";
    /// Histogram of MV build durations (seconds). Labeled by `kind={first_pop,rebuild}`
    /// so operators can correlate with replication slot lag to decide whether
    /// off-thread builds (Option B) are needed.
    pub const CACHE_MV_BUILD_DURATION_SECONDS: &str = "pgcache.cache.mv_build_duration_seconds";
    /// MV build tasks spawned and waiting for a build-pool connection. With
    /// per-fingerprint exclusivity this counts distinct MVs queued for
    /// rebuild; sustained growth means builds can't keep up with dirtying.
    pub const CACHE_MV_BUILD_QUEUE: &str = "pgcache.cache.mv_build_queue";
    /// MV first-build gate decisions, labeled `outcome={admit,reject}`. Tracks
    /// how often the row-reduction-OR-compute-avoidance gate admits vs rejects a
    /// `Gated` shape — the signal for tuning `mv_compute_min_rows` (PGC-330).
    pub const CACHE_MV_GATE: &str = "pgcache.cache.mv_gate";

    // In-process result memo metrics (PGC-236)
    /// Cache hits served inline from the in-process memo (no worker hop / cache-DB).
    pub const CACHE_MEMO_HITS: &str = "pgcache.cache.memo_hits";
    /// Result snapshots stored into the memo by the capture path.
    pub const CACHE_MEMO_CAPTURES: &str = "pgcache.cache.memo_captures";
    /// Serves that applied the client's rendering settings on the cache
    /// connection (not skipped as already applied) (PGC-287).
    pub const CACHE_SERVE_SETTINGS_APPLIED: &str = "pgcache.cache.serve_settings_applied";
    /// Row-limited results stored in the cache database for later pages
    /// (ADR-076).
    pub const CACHE_PORTAL_SNAPSHOT_STORED: &str = "pgcache.cache.portal_snapshot.stored";
    /// Later pages of stored results served.
    pub const CACHE_PORTAL_SNAPSHOT_PAGES: &str = "pgcache.cache.portal_snapshot.pages";
    /// Row-limited Executes inside a block sent to origin instead of stored,
    /// by reason.
    pub const CACHE_PORTAL_SNAPSHOT_FORWARDS: &str = "pgcache.cache.portal_snapshot.forwards";
    /// Results whose first rows were stored and whose rest was left to a
    /// portal on origin (ADR-077).
    pub const CACHE_PORTAL_SNAPSHOT_PARTIAL: &str = "pgcache.cache.portal_snapshot.partial";
    /// Portals read past their stored rows, which origin answered from
    /// there on.
    pub const CACHE_PORTAL_SNAPSHOT_HANDOVERS: &str = "pgcache.cache.portal_snapshot.handovers";
    /// Snapshot tables in the cache database.
    pub const CACHE_PORTAL_SNAPSHOT_TABLES: &str = "pgcache.cache.portal_snapshot.tables";
    /// Memo entries dropped as stale (CDC-evicted via the seqlock). Entries
    /// displaced for room are `memo_replacements`, not counted here.
    pub const CACHE_MEMO_EVICTIONS: &str = "pgcache.cache.memo_evictions";
    /// Memo-eligible candidates not evicted because the UPDATE changed no
    /// column their query reads (PGC-247), per row and candidate.
    pub const CACHE_MEMO_EVICTIONS_SKIPPED: &str = "pgcache.cache.memo_evictions_skipped";
    /// Memo entries displaced to make room for a more valuable capture (PGC-576).
    pub const CACHE_MEMO_REPLACEMENTS: &str = "pgcache.cache.memo_replacements";
    /// Captures refused over budget: the entries worth less than the newcomer
    /// could not free enough room, or there were none (PGC-576).
    pub const CACHE_MEMO_REFUSED: &str = "pgcache.cache.memo_refused";
    /// Current number of live memo entries.
    pub const CACHE_MEMO_ENTRIES: &str = "pgcache.cache.memo_entries";
    /// Current total bytes held by the memo.
    pub const CACHE_MEMO_BYTES: &str = "pgcache.cache.memo_bytes";
    /// Current number of memo version slots: one `Memo` slot per memo-eligible
    /// query plus one `Relation` slot per relation a frame has touched.
    pub const CACHE_MEMO_SLOTS: &str = "pgcache.cache.memo_slots";

    // Cache state metrics (admission/eviction policy)
    pub const CACHE_QUERIES_PENDING: &str = "pgcache.cache.queries_pending";
    pub const CACHE_QUERIES_INVALIDATED: &str = "pgcache.cache.queries_invalidated";

    // Queue depth gauges
    pub const CACHE_WRITER_QUERY_QUEUE: &str = "pgcache.cache.writer_query_queue";
    pub const CACHE_WRITER_CDC_QUEUE: &str = "pgcache.cache.writer_cdc_queue";
    pub const CACHE_WRITER_INTERNAL_QUEUE: &str = "pgcache.cache.writer_internal_queue";
    pub const CACHE_WORKER_QUEUE: &str = "pgcache.cache.worker_queue";
    /// Depth of the shared population work queue (undispatched items). The
    /// queue is shared across all workers, so this is a single gauge rather
    /// than per-worker.
    pub const CACHE_POPULATION_QUEUE: &str = "pgcache.cache.population_queue";
    /// Live population worker count (elastic pool, PGC-437).
    pub const CACHE_POPULATION_WORKERS: &str = "pgcache.cache.population_workers";
    /// Elastic-pool scale events (PGC-437).
    pub const CACHE_POPULATION_SCALE_UP: &str = "pgcache.cache.population_scale_up";
    pub const CACHE_POPULATION_SCALE_DOWN: &str = "pgcache.cache.population_scale_down";
    /// Pool growth taken on the backstop cadence: the wait breach persisted
    /// while the probe's verify signal was indeterminate (too few completions
    /// to judge). Sustained firing means the controller is flying blind —
    /// long-task storm or origin saturation (ADR-052).
    pub const CACHE_POPULATION_BACKSTOP_GROWS: &str = "pgcache.cache.population_backstop_grows";
    /// The wait a population dispatched now should expect before a worker
    /// picks it up: its turn behind the queue at the pool's recent service
    /// rate. With the merge head age, the readmission horizon (PGC-554).
    pub const CACHE_POPULATION_EXPECTED_WAIT_SECONDS: &str =
        "pgcache.cache.population.expected_wait_seconds";
    pub const CACHE_HANDLE_INSERTS: &str = "pgcache.cache.handle_inserts";
    pub const CACHE_HANDLE_UPDATES: &str = "pgcache.cache.handle_updates";
    pub const CACHE_HANDLE_DELETES: &str = "pgcache.cache.handle_deletes";

    // CDC handler latency (histograms)
    pub const CACHE_HANDLE_INSERT_SECONDS: &str = "pgcache.cache.handle_insert_seconds";
    pub const CACHE_HANDLE_UPDATE_SECONDS: &str = "pgcache.cache.handle_update_seconds";
    pub const CACHE_HANDLE_DELETE_SECONDS: &str = "pgcache.cache.handle_delete_seconds";

    // Cache state metrics
    pub const CACHE_QUERIES_REGISTERED: &str = "pgcache.cache.queries_registered";
    pub const CACHE_QUERIES_LOADING: &str = "pgcache.cache.queries_loading";
    // Cache-volume disk stats (statvfs, PGC-276). Whole-filesystem figures for
    // the cache PG data directory — not cache-table-specific.
    pub const CACHE_DISK_TOTAL_BYTES: &str = "pgcache.cache.disk_total_bytes";
    pub const CACHE_DISK_AVAILABLE_BYTES: &str = "pgcache.cache.disk_available_bytes";
    pub const CACHE_DISK_USED_BYTES: &str = "pgcache.cache.disk_used_bytes";
    /// Effective disk-usage cap (explicit `disk_limit`, else auto from free space);
    /// reclaim engages when `disk_used` exceeds it.
    pub const CACHE_DISK_LIMIT_BYTES: &str = "pgcache.cache.disk_limit_bytes";
    pub const CACHE_GENERATION: &str = "pgcache.cache.generation";
    pub const CACHE_TABLES_TRACKED: &str = "pgcache.cache.tables_tracked";

    // Request coalescing metrics
    pub const CACHE_COALESCE_WAITING: &str = "pgcache.cache.coalesce_waiting";
    pub const CACHE_COALESCE_SERVED: &str = "pgcache.cache.coalesce_served";
    /// Coalesced waiters forwarded to origin because their population exceeded
    /// the forward deadline (PGC-335).
    pub const CACHE_COALESCE_DEADLINE_FORWARD: &str =
        "pgcache.cache.coalesce_deadline_forward_total";
    /// Successful cache-subsystem restarts performed by the supervisor.
    pub const CACHE_RESTARTS_TOTAL: &str = "pgcache.cache.restarts_total";
    /// Role catalog changes seen by the role poll (PGC-548), each forgetting
    /// every stored privilege verdict; a poll that could not be read counts.
    pub const CACHE_ROLE_CHANGES: &str = "pgcache.cache.role_changes";
    /// Cache-DB serve-pool connections reconnected after a poisoned discard.
    pub const CACHE_POOL_REPLENISHED: &str = "pgcache.cache.pool_replenished";
    /// Cache-DB serve-pool connections recycled under memory pressure to reclaim
    /// plan-cache RSS (PGC-251 Slice 1d).
    pub const CACHE_POOL_RECYCLED: &str = "pgcache.cache.pool_recycled";
    /// Current resident set size of the pgcache process, in bytes.
    pub const CACHE_RSS_BYTES: &str = "pgcache.cache.rss_bytes";
    /// Whole-system used memory (pgcache + cache Postgres), in bytes.
    pub const CACHE_MEMORY_USED_BYTES: &str = "pgcache.cache.memory_used_bytes";
    /// Registration memory budget (used-memory high-water mark), in bytes.
    pub const CACHE_MEMORY_BUDGET_BYTES: &str = "pgcache.cache.memory_budget_bytes";
    /// 1 while new-query registration is throttled by memory pressure, else 0.
    /// Box CPU pressure (PSI `some`: the fraction of wall time a runnable task
    /// waited for a CPU) over the last 10 s and 60 s, as the controllers see
    /// it (PGC-554). 0 where PSI is unavailable.
    pub const CACHE_CPU_PRESSURE_AVG10: &str = "pgcache.cache.cpu_pressure_avg10";
    pub const CACHE_CPU_PRESSURE_AVG60: &str = "pgcache.cache.cpu_pressure_avg60";
    /// Tasks waiting for a CPU, box-wide average over the last few seconds,
    /// from the scheduler's run-queue wait time: the magnitude the pool
    /// controllers judge their probes and sheds on (PGC-554).
    pub const CACHE_CPU_WAITING_TASKS: &str = "pgcache.cache.cpu_waiting_tasks";
    pub const CACHE_REGISTRATION_THROTTLED: &str = "pgcache.cache.registration_throttled";
    /// Queries forwarded to origin (not registered) due to memory-pressure throttling.
    pub const CACHE_REGISTRATION_THROTTLED_TOTAL: &str =
        "pgcache.cache.registration_throttled_total";
    /// Hits on an entry holding a reference-only literal, forwarded because
    /// the session's literal settings differ from the reference (PGC-287).
    pub const CACHE_REFERENCE_ONLY_FORWARD_TOTAL: &str =
        "pgcache.cache.reference_only_forward_total";
    /// Max registered queries that fit the memory budget (0 = uncapped) (PGC-251).
    pub const CACHE_QUERY_COUNT_CAP: &str = "pgcache.cache.query_count_cap";
    /// Measured per-query memory footprint, EWMA-smoothed bytes (PGC-251).
    pub const CACHE_MARGINAL_BYTES_PER_QUERY: &str = "pgcache.cache.marginal_bytes_per_query";
    /// Cache-DB serves currently executing (hold a pool connection, not yet returned).
    pub const CACHE_SERVES_IN_FLIGHT: &str = "pgcache.cache.serves_in_flight";
    /// Idle (available) cache-DB serve-pool connections. A sustained 0 with serves
    /// in flight is pool exhaustion (PGC-278).
    pub const CACHE_POOL_AVAILABLE: &str = "pgcache.cache.pool_available";
    /// Live serve-pool connection count (elastic pool, ADR-053).
    pub const CACHE_SERVE_POOL_SIZE: &str = "pgcache.cache.serve_pool_size";
    /// Elastic serve-pool scale events (ADR-053); backstop grows are steps
    /// taken while the verify signal was indeterminate.
    pub const CACHE_SERVE_POOL_SCALE_UP: &str = "pgcache.cache.serve_pool_scale_up";
    pub const CACHE_SERVE_POOL_SCALE_DOWN: &str = "pgcache.cache.serve_pool_scale_down";
    pub const CACHE_SERVE_POOL_BACKSTOP_GROWS: &str = "pgcache.cache.serve_pool_backstop_grows";
    /// Serves that exceeded the stall deadline (poisoned + forwarded to origin) —
    /// a stuck cache-DB read or a response desync (PGC-278).
    pub const CACHE_SERVE_STALL_TOTAL: &str = "pgcache.cache.serve_stall_total";
    /// Serves that finished with unconsumed bytes still in the connection read
    /// buffer — a response desync caught at its source (PGC-278).
    pub const CACHE_SERVE_DIRTY_RETURN_TOTAL: &str = "pgcache.cache.serve_dirty_return_total";
    /// Unexpected backend frames in the serve relay (poisoned + forwarded at
    /// detection instead of waiting out the stall deadline) — PGC-278.
    pub const CACHE_SERVE_DESYNC_TOTAL: &str = "pgcache.cache.serve_desync_total";
    /// BBR-lite adaptive registration gate (PGC-277): paced admit rate (reg/s),
    /// the windowed-max drain-rate capacity estimate (BtlBw), the backlog window
    /// min (standing-queue signal), and the latest drain-rate sample.
    pub const CACHE_REG_GATE_RATE: &str = "pgcache.cache.reg_gate_rate";
    pub const CACHE_REG_GATE_BTLBW: &str = "pgcache.cache.reg_gate_btlbw";
    pub const CACHE_REG_GATE_QUEUE_MIN: &str = "pgcache.cache.reg_gate_queue_min";
    pub const CACHE_REG_GATE_DRAIN_RATE: &str = "pgcache.cache.reg_gate_drain_rate";
    pub const CACHE_REG_GATE_LOADING: &str = "pgcache.cache.reg_gate_loading";

    // Extended protocol metrics
    pub const PROTOCOL_SIMPLE_QUERIES: &str = "pgcache.protocol.simple_queries";
    pub const PROTOCOL_EXTENDED_QUERIES: &str = "pgcache.protocol.extended_queries";
    pub const PROTOCOL_PREPARED_STATEMENTS: &str = "pgcache.protocol.prepared_statements";

    // Per-connection describe-response cache, keyed by (sql, parameter_oids).
    // Hits serve Parse-only batches locally instead of forwarding to origin.
    pub const PROTOCOL_DESCRIBE_CACHE_HITS: &str = "pgcache.protocol.describe_cache.hits";
    pub const PROTOCOL_DESCRIBE_CACHE_MISSES: &str = "pgcache.protocol.describe_cache.misses";
    pub const PROTOCOL_DESCRIBE_CACHE_EVICTIONS: &str = "pgcache.protocol.describe_cache.evictions";
    pub const PROTOCOL_DESCRIBE_CACHE_INVALIDATIONS: &str =
        "pgcache.protocol.describe_cache.invalidations";
    /// Session-settings probes injected on origin connections (PGC-287).
    pub const CONN_SETTINGS_PROBES: &str = "pgcache.conn.settings_probes";
    /// Bind+Execute forwards where pgcache prepended a lazy `Parse` because
    /// origin didn't yet know the statement.
    pub const PROTOCOL_LAZY_PARSE_FORWARDED: &str = "pgcache.protocol.lazy_parse_forwarded";
    /// `Close(statement)` handled locally (statement never prepared on origin):
    /// CloseComplete synthesized, Close+Sync not forwarded to origin (PGC-234).
    pub const PROTOCOL_CLOSE_LOCAL: &str = "pgcache.protocol.close_local";

    // Writer thread instrumentation (PGC-117)
    /// Per-command handler latency. Labeled with `cmd` for each QueryCommand /
    /// CdcCommand variant.
    pub const CACHE_WRITER_COMMAND_HANDLE_SECONDS: &str =
        "pgcache.cache.writer.command_handle_seconds";
    /// Phase timings inside `query_register`. Suspected O(N) growth lives in
    /// `subsumption_check` and (transitively) in `resolve.update_queries_register`.
    /// `bind` is recorded for every registration, including a check-only
    /// miss that ends at the subsumption check; `resolve` only when the
    /// resolution is completed for an entry.
    pub const CACHE_WRITER_REGISTER_BIND_SECONDS: &str =
        "pgcache.cache.writer.register.bind_seconds";
    pub const CACHE_WRITER_REGISTER_RESOLVE_SECONDS: &str =
        "pgcache.cache.writer.register.resolve_seconds";
    pub const CACHE_WRITER_REGISTER_SUBSUMPTION_CHECK_SECONDS: &str =
        "pgcache.cache.writer.register.subsumption_check_seconds";
    pub const CACHE_WRITER_REGISTER_SUBSUME_SECONDS: &str =
        "pgcache.cache.writer.register.subsume_seconds";
    pub const CACHE_WRITER_REGISTER_INSERT_SECONDS: &str =
        "pgcache.cache.writer.register.insert_seconds";
    pub const CACHE_WRITER_REGISTER_PUBLICATION_UPDATE_SECONDS: &str =
        "pgcache.cache.writer.register.publication_update_seconds";
    pub const CACHE_WRITER_REGISTER_POPULATE_DISPATCH_SECONDS: &str =
        "pgcache.cache.writer.register.populate_dispatch_seconds";
    /// Sub-phases inside `query_resolve`.
    pub const CACHE_WRITER_RESOLVE_UPDATE_QUERIES_REGISTER_SECONDS: &str =
        "pgcache.cache.writer.resolve.update_queries_register_seconds";
    pub const CACHE_WRITER_RESOLVE_DEPARSE_SECONDS: &str =
        "pgcache.cache.writer.resolve.deparse_seconds";
    /// Population pipeline timings (per-task, per-stream, channel-wait).
    pub const CACHE_POPULATION_TASK_SECONDS: &str = "pgcache.cache.population.task_seconds";
    pub const CACHE_POPULATION_STREAM_SECONDS: &str = "pgcache.cache.population.stream_seconds";
    pub const CACHE_POPULATION_WAIT_SECONDS: &str = "pgcache.cache.population.wait_seconds";
    /// Depth of the writer's pending-merges heap (staged populations awaiting the
    /// Idle+watermark drain gate). A persistent backlog here localizes the stall
    /// to the merge stage rather than fetch/queue (PGC-335).
    pub const CACHE_MERGE_PENDING_DEPTH: &str = "pgcache.cache.merge.pending_depth";
    /// Time a staged population waits from merge-enqueue to merge-apply (the merge
    /// stage); complements population.wait (queue) + population.task (fetch+stage).
    pub const CACHE_MERGE_WAIT_SECONDS: &str = "pgcache.cache.merge.wait_seconds";
    /// Age of the staged population at the top of the pending-merges heap: the
    /// least wait a merge enqueued now will see (PGC-553).
    pub const CACHE_MERGE_HEAD_AGE_SECONDS: &str = "pgcache.cache.merge.head_age_seconds";
    /// Staged populations dropped before or during their merge because the
    /// query was superseded, invalidated or evicted while they waited — the
    /// wasted-population signal readmission deferral drives down (PGC-553).
    pub const CACHE_MERGES_SUPERSEDED: &str = "pgcache.cache.merge.superseded_total";
    /// Population merges applied (drain throughput) — compare against the
    /// invalidation rate to see if the pipeline keeps up.
    pub const CACHE_MERGES_APPLIED: &str = "pgcache.cache.merge.applied_total";
    /// Merge chunks applied. A merge drains its staging tables in bounded
    /// chunks so CDC apply interleaves between them (PGC-418).
    pub const CACHE_MERGE_CHUNKS: &str = "pgcache.cache.merge.chunks_total";
    /// Wall time of one merge chunk statement — the longest a CDC frame waits
    /// behind an in-progress merge.
    pub const CACHE_MERGE_CHUNK_SECONDS: &str = "pgcache.cache.merge.chunk_seconds";
    /// Populations whose staging was handed to a population worker to empty
    /// (superseded, invalidated, evicted, aborted or failed) rather than
    /// merged (PGC-553).
    pub const CACHE_MERGE_DISCARDS: &str = "pgcache.cache.merge.discards_total";
    /// Discards handed to the workers and not yet acked: the staging those
    /// populations still hold is on its way back to the pool.
    pub const CACHE_MERGE_DISCARDS_PENDING: &str = "pgcache.cache.merge.discards_pending";
    /// Populations currently holding staging tables: loading, staged behind
    /// the merge gate, merging, or awaiting discard. Every one holds a full
    /// snapshot copy on the cache volume (PGC-553).
    pub const CACHE_STAGING_HELD: &str = "pgcache.cache.staging.held";
    /// Per-worker time waiting on rx.recv() between tasks. With \`task_seconds\`
    /// and wall clock, gives a clear utilization signal at a given pool size.
    pub const CACHE_POPULATION_WORKER_IDLE_SECONDS: &str =
        "pgcache.cache.population.worker_idle_seconds";
    /// Scaling signals for correlating per-Register cost against state size.
    pub const CACHE_WRITER_UPDATE_QUERIES_TOTAL: &str = "pgcache.cache.writer.update_queries_total";
    pub const CACHE_WRITER_UPDATE_QUERIES_MAX_PER_RELATION: &str =
        "pgcache.cache.writer.update_queries_max_per_relation";

    // Per-stage timing histograms
    pub const QUERY_STAGE_PARSE_SECONDS: &str = "pgcache.query.stage.parse_seconds";
    pub const QUERY_STAGE_DISPATCH_SECONDS: &str = "pgcache.query.stage.dispatch_seconds";
    pub const QUERY_STAGE_LOOKUP_SECONDS: &str = "pgcache.query.stage.lookup_seconds";
    pub const QUERY_STAGE_QUEUE_WAIT_SECONDS: &str = "pgcache.query.stage.queue_wait_seconds";
    pub const QUERY_STAGE_CONN_WAIT_SECONDS: &str = "pgcache.query.stage.conn_wait_seconds";
    pub const QUERY_STAGE_SPAWN_WAIT_SECONDS: &str = "pgcache.query.stage.spawn_wait_seconds";
    pub const QUERY_STAGE_WORKER_EXEC_SECONDS: &str = "pgcache.query.stage.worker_exec_seconds";
    pub const QUERY_STAGE_RESPONSE_WRITE_SECONDS: &str =
        "pgcache.query.stage.response_write_seconds";
    /// Forward-path only: dispatched_at → forwarded_at. Cache-thread decision
    /// time plus the channel hop back to the proxy. Surfaces hidden cost on
    /// the cache-miss path that `lookup_seconds` doesn't capture.
    pub const QUERY_STAGE_FORWARD_DECISION_SECONDS: &str =
        "pgcache.query.stage.forward_decision_seconds";
    /// Coalesce path: lookup_complete_at → waiter_enqueued_at. Cache-thread
    /// book-keeping into the waiting map. Expected to be sub-microsecond;
    /// non-zero values would point at dispatch contention.
    pub const QUERY_STAGE_COALESCE_INTAKE_SECONDS: &str =
        "pgcache.query.stage.coalesce_intake_seconds";
    /// Coalesce path: waiter_enqueued_at → drain_started_at. The actual wait
    /// — population pipeline + writer Ready notify + dispatch drain
    /// pickup. The "we have a 2-second p95 even though population is 2 ms"
    /// signal lives here.
    pub const QUERY_STAGE_COALESCE_WAIT_SECONDS: &str = "pgcache.query.stage.coalesce_wait_seconds";
    pub const QUERY_STAGE_TOTAL_SECONDS: &str = "pgcache.query.stage.total_seconds";

    /// Log lines dropped because the non-blocking appender's queue was full
    /// (PGC-357). Only a stalled stdout reader backs the queue up, so any
    /// non-zero value means log output is being lost *and* the consumer of fd 1
    /// is not keeping up.
    pub const LOG_DROPPED_LINES: &str = "pgcache.log.dropped_lines";
}

/// Cached metric handles, grouped by usage area.
///
/// The `metrics::histogram!`/`counter!`/`gauge!` macros re-hash the metric key on
/// every call to look the handle up in the recorder registry. Profiling under
/// load showed that key hashing + registration accounted for ~12% of on-CPU time
/// — `timing_record` alone fires 12 histograms per query. Resolving each handle
/// once and reusing it skips the per-call SipHash + registry lookup. Handles are
/// cheap clonable references to the underlying metric, so caching them is sound.
///
/// Access via [`handles`]; `names::` constants appear only in the builders below.
pub struct Handles {
    /// Connection lifecycle + wire-protocol counters (proxy connection/server).
    pub conn: ConnHandles,
    /// Per-query routing outcomes + end-to-end latency (proxy).
    pub query: QueryHandles,
    /// Per-stage query timing histograms (timing.rs).
    pub stage: StageHandles,
    /// Cache-worker serving: lookup, MV serve, request coalescing.
    pub cache: CacheHandles,
    /// CDC ingest + apply: events, row ops, lag, LSN watermarks.
    pub cdc: CdcHandles,
    /// Materialized-view rebuild instrumentation (writer).
    pub mv: MvHandles,
    /// Query registration + population pipeline (writer).
    pub reg: RegHandles,
    /// Cache state, sizing, admission/eviction, and queue-depth gauges.
    pub state: StateHandles,
    /// Per-connection read-after-write tracking (PGC-124).
    pub raw: RawHandles,
    /// In-transaction cache serving (PGC-387).
    pub txn: TxnHandles,
}

pub struct TxnHandles {
    pub served: Counter,
    pub forward_failed: Counter,
    pub forward_isolation_unknown: Counter,
    pub forward_isolation_strict: Counter,
    pub forward_pending_write: Counter,
}

impl TxnHandles {
    fn build() -> Self {
        use names::{TXN_FORWARDS, TXN_SERVED};
        Self {
            served: metrics::counter!(TXN_SERVED),
            forward_failed: metrics::counter!(TXN_FORWARDS, "reason" => "failed"),
            forward_isolation_unknown: metrics::counter!(TXN_FORWARDS, "reason" => "isolation_unknown"),
            forward_isolation_strict: metrics::counter!(TXN_FORWARDS, "reason" => "isolation_strict"),
            forward_pending_write: metrics::counter!(TXN_FORWARDS, "reason" => "pending_write"),
        }
    }
}

pub struct RawHandles {
    pub writes_recorded: Counter,
    pub writes_unresolved: Counter,
    pub tier_merges: Counter,
    pub probes: Counter,
    /// Reads forwarded because they intersect a table-scoped pending write.
    pub forwards_table: Counter,
    /// Reads forwarded because a connection-scoped pending write poisons all reads.
    pub forwards_connection: Counter,
    /// Forward attribution by blocking stage (PGC-440); the three sum to the
    /// forwards total.
    pub forward_blocked_unstamped: Counter,
    pub forward_blocked_delivery_lag: Counter,
    pub forward_blocked_apply_lag: Counter,
    /// Stamp → watermark-purge latency per waiting tier (PGC-440).
    pub clearance: Histogram,
    /// Reads served despite a pending row-enumerable write proven disjoint,
    /// per write kind (row-level precision, PGC-379).
    pub serve_disjoint_insert: Counter,
    pub serve_disjoint_delete: Counter,
    pub serve_disjoint_update: Counter,
    /// A per-table row-predicate cap overflowed and the table degraded to opaque,
    /// split by which cap (inserted rows vs update/delete predicates).
    pub cap_degraded_insert: Counter,
    pub cap_degraded_update_delete: Counter,
}

impl RawHandles {
    fn build() -> Self {
        use names::{
            RAW_CAP_DEGRADED_INSERT, RAW_CAP_DEGRADED_UPDATE_DELETE, RAW_CLEARANCE_SECONDS,
            RAW_FORWARD_BLOCKED, RAW_FORWARDS, RAW_PROBES, RAW_SERVE_DISJOINT_DELETE,
            RAW_SERVE_DISJOINT_INSERT, RAW_SERVE_DISJOINT_UPDATE, RAW_TIER_MERGES,
            RAW_WRITES_RECORDED, RAW_WRITES_UNRESOLVED,
        };
        Self {
            writes_recorded: metrics::counter!(RAW_WRITES_RECORDED),
            writes_unresolved: metrics::counter!(RAW_WRITES_UNRESOLVED),
            tier_merges: metrics::counter!(RAW_TIER_MERGES),
            probes: metrics::counter!(RAW_PROBES),
            forwards_table: metrics::counter!(RAW_FORWARDS, "scope" => "table"),
            forwards_connection: metrics::counter!(RAW_FORWARDS, "scope" => "connection"),
            forward_blocked_unstamped: metrics::counter!(RAW_FORWARD_BLOCKED, "cause" => "unstamped"),
            forward_blocked_delivery_lag: metrics::counter!(RAW_FORWARD_BLOCKED, "cause" => "delivery_lag"),
            forward_blocked_apply_lag: metrics::counter!(RAW_FORWARD_BLOCKED, "cause" => "apply_lag"),
            clearance: metrics::histogram!(RAW_CLEARANCE_SECONDS),
            serve_disjoint_insert: metrics::counter!(RAW_SERVE_DISJOINT_INSERT),
            serve_disjoint_delete: metrics::counter!(RAW_SERVE_DISJOINT_DELETE),
            serve_disjoint_update: metrics::counter!(RAW_SERVE_DISJOINT_UPDATE),
            cap_degraded_insert: metrics::counter!(RAW_CAP_DEGRADED_INSERT),
            cap_degraded_update_delete: metrics::counter!(RAW_CAP_DEGRADED_UPDATE_DELETE),
        }
    }
}

pub struct ConnHandles {
    pub total: Counter,
    pub active: Gauge,
    pub errors: Counter,
    pub cacheability_entries: Gauge,
    pub simple_queries: Counter,
    pub extended_queries: Counter,
    pub prepared_statements: Gauge,
    pub describe_hits: Counter,
    pub describe_misses: Counter,
    pub describe_evictions: Counter,
    pub describe_invalidations: Counter,
    /// Session-settings probes injected on origin connections (PGC-287).
    pub settings_probes: Counter,
    pub lazy_parse_forwarded: Counter,
    pub close_local: Counter,
}

impl ConnHandles {
    fn build() -> Self {
        use names::{
            CACHEABILITY_ENTRIES, CONN_SETTINGS_PROBES, CONNECTIONS_ACTIVE, CONNECTIONS_ERRORS,
            CONNECTIONS_TOTAL, PROTOCOL_CLOSE_LOCAL, PROTOCOL_DESCRIBE_CACHE_EVICTIONS,
            PROTOCOL_DESCRIBE_CACHE_HITS, PROTOCOL_DESCRIBE_CACHE_INVALIDATIONS,
            PROTOCOL_DESCRIBE_CACHE_MISSES, PROTOCOL_EXTENDED_QUERIES,
            PROTOCOL_LAZY_PARSE_FORWARDED, PROTOCOL_PREPARED_STATEMENTS, PROTOCOL_SIMPLE_QUERIES,
        };
        Self {
            total: metrics::counter!(CONNECTIONS_TOTAL),
            active: metrics::gauge!(CONNECTIONS_ACTIVE),
            errors: metrics::counter!(CONNECTIONS_ERRORS),
            cacheability_entries: metrics::gauge!(CACHEABILITY_ENTRIES),
            simple_queries: metrics::counter!(PROTOCOL_SIMPLE_QUERIES),
            extended_queries: metrics::counter!(PROTOCOL_EXTENDED_QUERIES),
            prepared_statements: metrics::gauge!(PROTOCOL_PREPARED_STATEMENTS),
            describe_hits: metrics::counter!(PROTOCOL_DESCRIBE_CACHE_HITS),
            describe_misses: metrics::counter!(PROTOCOL_DESCRIBE_CACHE_MISSES),
            describe_evictions: metrics::counter!(PROTOCOL_DESCRIBE_CACHE_EVICTIONS),
            describe_invalidations: metrics::counter!(PROTOCOL_DESCRIBE_CACHE_INVALIDATIONS),
            settings_probes: metrics::counter!(CONN_SETTINGS_PROBES),
            lazy_parse_forwarded: metrics::counter!(PROTOCOL_LAZY_PARSE_FORWARDED),
            close_local: metrics::counter!(PROTOCOL_CLOSE_LOCAL),
        }
    }
}

pub struct QueryHandles {
    pub total: Counter,
    pub cacheable: Counter,
    pub uncacheable: Counter,
    pub unsupported: Counter,
    pub invalid: Counter,
    pub cache_hit: Counter,
    pub cache_miss: Counter,
    pub cache_error: Counter,
    pub allowlist_skipped: Counter,
    pub excluded_skipped: Counter,
    pub rls_skipped: Counter,
    pub privilege_forward_pending: Counter,
    pub privilege_forward_denied: Counter,
    pub rls_forward_setting_unknown: Counter,
    pub rls_forward_default_deny: Counter,
    pub rls_forward_row_security_off: Counter,
    pub rls_forward_unsupported: Counter,
    pub function_forward_unknown: Counter,
    pub function_forward_not_on_cache: Counter,
    pub function_forward_not_immutable: Counter,
    pub function_forward_inlined_elsewhere: Counter,
    pub cache_latency: Histogram,
    pub origin_latency: Histogram,
    pub origin_execution: Histogram,
}

impl QueryHandles {
    fn build() -> Self {
        use names::{
            CACHE_QUERY_LATENCY_SECONDS, ORIGIN_EXECUTION_SECONDS, ORIGIN_QUERY_LATENCY_SECONDS,
            QUERIES_ALLOWLIST_SKIPPED, QUERIES_CACHE_ERROR, QUERIES_CACHE_HIT, QUERIES_CACHE_MISS,
            QUERIES_CACHEABLE, QUERIES_EXCLUDED_SKIPPED, QUERIES_FUNCTION_FORWARDS,
            QUERIES_INVALID, QUERIES_PRIVILEGE_FORWARDS, QUERIES_RLS_FORWARDS, QUERIES_RLS_SKIPPED,
            QUERIES_TOTAL, QUERIES_UNCACHEABLE, QUERIES_UNSUPPORTED,
        };
        Self {
            total: metrics::counter!(QUERIES_TOTAL),
            cacheable: metrics::counter!(QUERIES_CACHEABLE),
            uncacheable: metrics::counter!(QUERIES_UNCACHEABLE),
            unsupported: metrics::counter!(QUERIES_UNSUPPORTED),
            invalid: metrics::counter!(QUERIES_INVALID),
            cache_hit: metrics::counter!(QUERIES_CACHE_HIT),
            cache_miss: metrics::counter!(QUERIES_CACHE_MISS),
            cache_error: metrics::counter!(QUERIES_CACHE_ERROR),
            allowlist_skipped: metrics::counter!(QUERIES_ALLOWLIST_SKIPPED),
            excluded_skipped: metrics::counter!(QUERIES_EXCLUDED_SKIPPED),
            rls_skipped: metrics::counter!(QUERIES_RLS_SKIPPED),
            privilege_forward_pending: metrics::counter!(QUERIES_PRIVILEGE_FORWARDS, "reason" => "pending"),
            privilege_forward_denied: metrics::counter!(QUERIES_PRIVILEGE_FORWARDS, "reason" => "denied"),
            rls_forward_setting_unknown: metrics::counter!(QUERIES_RLS_FORWARDS, "reason" => "setting_unknown"),
            rls_forward_default_deny: metrics::counter!(QUERIES_RLS_FORWARDS, "reason" => "default_deny"),
            rls_forward_row_security_off: metrics::counter!(QUERIES_RLS_FORWARDS, "reason" => "row_security_off"),
            rls_forward_unsupported: metrics::counter!(QUERIES_RLS_FORWARDS, "reason" => "unsupported"),
            function_forward_unknown: metrics::counter!(QUERIES_FUNCTION_FORWARDS, "reason" => "unknown"),
            function_forward_not_on_cache: metrics::counter!(QUERIES_FUNCTION_FORWARDS, "reason" => "not_on_cache"),
            function_forward_not_immutable: metrics::counter!(QUERIES_FUNCTION_FORWARDS, "reason" => "not_immutable"),
            function_forward_inlined_elsewhere: metrics::counter!(QUERIES_FUNCTION_FORWARDS, "reason" => "inlined_elsewhere"),
            cache_latency: metrics::histogram!(CACHE_QUERY_LATENCY_SECONDS),
            origin_latency: metrics::histogram!(ORIGIN_QUERY_LATENCY_SECONDS),
            origin_execution: metrics::histogram!(ORIGIN_EXECUTION_SECONDS),
        }
    }
}

pub struct StageHandles {
    pub parse: Histogram,
    pub dispatch: Histogram,
    pub lookup: Histogram,
    pub queue_wait: Histogram,
    pub conn_wait: Histogram,
    pub spawn_wait: Histogram,
    pub worker_exec: Histogram,
    pub response_write: Histogram,
    pub forward_decision: Histogram,
    pub coalesce_intake: Histogram,
    pub coalesce_wait: Histogram,
    pub total: Histogram,
}

impl StageHandles {
    fn build() -> Self {
        use names::{
            QUERY_STAGE_COALESCE_INTAKE_SECONDS, QUERY_STAGE_COALESCE_WAIT_SECONDS,
            QUERY_STAGE_CONN_WAIT_SECONDS, QUERY_STAGE_DISPATCH_SECONDS,
            QUERY_STAGE_FORWARD_DECISION_SECONDS, QUERY_STAGE_LOOKUP_SECONDS,
            QUERY_STAGE_PARSE_SECONDS, QUERY_STAGE_QUEUE_WAIT_SECONDS,
            QUERY_STAGE_RESPONSE_WRITE_SECONDS, QUERY_STAGE_SPAWN_WAIT_SECONDS,
            QUERY_STAGE_TOTAL_SECONDS, QUERY_STAGE_WORKER_EXEC_SECONDS,
        };
        Self {
            parse: metrics::histogram!(QUERY_STAGE_PARSE_SECONDS),
            dispatch: metrics::histogram!(QUERY_STAGE_DISPATCH_SECONDS),
            lookup: metrics::histogram!(QUERY_STAGE_LOOKUP_SECONDS),
            queue_wait: metrics::histogram!(QUERY_STAGE_QUEUE_WAIT_SECONDS),
            conn_wait: metrics::histogram!(QUERY_STAGE_CONN_WAIT_SECONDS),
            spawn_wait: metrics::histogram!(QUERY_STAGE_SPAWN_WAIT_SECONDS),
            worker_exec: metrics::histogram!(QUERY_STAGE_WORKER_EXEC_SECONDS),
            response_write: metrics::histogram!(QUERY_STAGE_RESPONSE_WRITE_SECONDS),
            forward_decision: metrics::histogram!(QUERY_STAGE_FORWARD_DECISION_SECONDS),
            coalesce_intake: metrics::histogram!(QUERY_STAGE_COALESCE_INTAKE_SECONDS),
            coalesce_wait: metrics::histogram!(QUERY_STAGE_COALESCE_WAIT_SECONDS),
            total: metrics::histogram!(QUERY_STAGE_TOTAL_SECONDS),
        }
    }
}

pub struct CacheHandles {
    pub lookup_latency: Histogram,
    pub mv_hits: Counter,
    pub mv_fallthrough: Counter,
    pub mv_builds_suppressed: Counter,
    pub coalesce_waiting: Gauge,
    pub coalesce_served: Counter,
    pub coalesce_deadline_forward: Counter,
    /// In-process result memo (PGC-236).
    pub memo_hits: Counter,
    pub memo_captures: Counter,
    pub memo_evictions: Counter,
    pub memo_replacements: Counter,
    pub memo_refused: Counter,
    /// Rendering-settings applications on serve connections (PGC-287).
    pub serve_settings_applied: Counter,
    /// Stored row-limited results (ADR-076).
    pub portal_snapshot_stored: Counter,
    pub portal_snapshot_pages: Counter,
    pub portal_snapshot_forward_disabled: Counter,
    pub portal_snapshot_forward_over_cap: Counter,
    pub portal_snapshot_forward_disk_pressure: Counter,
    pub portal_snapshot_forward_table_pending: Counter,
    pub portal_snapshot_forward_table_failed: Counter,
    pub portal_snapshot_forward_unproven: Counter,
    pub portal_snapshot_forward_unsettled: Counter,
    pub portal_snapshot_partial: Counter,
    pub portal_snapshot_handovers: Counter,
    pub portal_snapshot_tables: Gauge,
    pub memo_entries: Gauge,
    pub memo_bytes: Gauge,
    pub memo_slots: Gauge,
    /// Incremented each time the supervisor rebuilds the cache subsystem.
    pub restarts_total: Counter,
    /// Role catalog changes observed by the writer's role poll (PGC-548).
    pub role_changes: Counter,
    /// Incremented each time a discarded serve-pool connection is replaced.
    pub pool_replenished: Counter,
    /// Incremented each time a serve-pool connection is recycled for memory reclaim.
    pub pool_recycled: Counter,
    /// Process RSS, system used memory, registration budget, and throttle state.
    pub rss_bytes: Gauge,
    pub memory_used_bytes: Gauge,
    pub memory_budget_bytes: Gauge,
    /// Count-cap eviction signals (PGC-251).
    pub query_count_cap: Gauge,
    pub marginal_bytes_per_query: Gauge,
    pub registration_throttled: Gauge,
    pub registration_throttled_total: Counter,
    /// Box CPU pressure as published to the controllers (PGC-554).
    pub cpu_pressure_avg10: Gauge,
    pub cpu_pressure_avg60: Gauge,
    pub cpu_waiting_tasks: Gauge,
    pub reference_only_forward_total: Counter,
    /// Serve-pool liveness observability (PGC-278).
    pub serves_in_flight: Gauge,
    pub pool_available: Gauge,
    pub serve_pool_size: Gauge,
    pub serve_pool_scale_up: Counter,
    pub serve_pool_scale_down: Counter,
    pub serve_pool_backstop_grows: Counter,
    pub serve_stall_total: Counter,
    pub serve_dirty_return_total: Counter,
    pub serve_desync_total: Counter,
    /// Adaptive registration gate (PGC-277).
    pub reg_gate_rate: Gauge,
    pub reg_gate_btlbw: Gauge,
    pub reg_gate_queue_min: Gauge,
    pub reg_gate_drain_rate: Gauge,
    pub reg_gate_loading: Gauge,
}

impl CacheHandles {
    fn build() -> Self {
        use names::{
            CACHE_COALESCE_DEADLINE_FORWARD, CACHE_COALESCE_SERVED, CACHE_COALESCE_WAITING,
            CACHE_CPU_PRESSURE_AVG10, CACHE_CPU_PRESSURE_AVG60, CACHE_CPU_WAITING_TASKS,
            CACHE_LOOKUP_LATENCY_SECONDS, CACHE_MARGINAL_BYTES_PER_QUERY, CACHE_MEMO_BYTES,
            CACHE_MEMO_CAPTURES, CACHE_MEMO_ENTRIES, CACHE_MEMO_EVICTIONS, CACHE_MEMO_HITS,
            CACHE_MEMO_REFUSED, CACHE_MEMO_REPLACEMENTS, CACHE_MEMO_SLOTS,
            CACHE_MEMORY_BUDGET_BYTES, CACHE_MEMORY_USED_BYTES, CACHE_MV_BUILDS_SUPPRESSED,
            CACHE_MV_FALLTHROUGH, CACHE_MV_HITS, CACHE_POOL_AVAILABLE, CACHE_POOL_RECYCLED,
            CACHE_POOL_REPLENISHED, CACHE_PORTAL_SNAPSHOT_FORWARDS,
            CACHE_PORTAL_SNAPSHOT_HANDOVERS, CACHE_PORTAL_SNAPSHOT_PAGES,
            CACHE_PORTAL_SNAPSHOT_PARTIAL, CACHE_PORTAL_SNAPSHOT_STORED,
            CACHE_PORTAL_SNAPSHOT_TABLES, CACHE_QUERY_COUNT_CAP,
            CACHE_REFERENCE_ONLY_FORWARD_TOTAL, CACHE_REG_GATE_BTLBW, CACHE_REG_GATE_DRAIN_RATE,
            CACHE_REG_GATE_LOADING, CACHE_REG_GATE_QUEUE_MIN, CACHE_REG_GATE_RATE,
            CACHE_REGISTRATION_THROTTLED, CACHE_REGISTRATION_THROTTLED_TOTAL, CACHE_RESTARTS_TOTAL,
            CACHE_ROLE_CHANGES, CACHE_RSS_BYTES, CACHE_SERVE_DESYNC_TOTAL,
            CACHE_SERVE_DIRTY_RETURN_TOTAL, CACHE_SERVE_POOL_BACKSTOP_GROWS,
            CACHE_SERVE_POOL_SCALE_DOWN, CACHE_SERVE_POOL_SCALE_UP, CACHE_SERVE_POOL_SIZE,
            CACHE_SERVE_SETTINGS_APPLIED, CACHE_SERVE_STALL_TOTAL, CACHE_SERVES_IN_FLIGHT,
        };
        Self {
            lookup_latency: metrics::histogram!(CACHE_LOOKUP_LATENCY_SECONDS),
            mv_hits: metrics::counter!(CACHE_MV_HITS),
            mv_fallthrough: metrics::counter!(CACHE_MV_FALLTHROUGH),
            mv_builds_suppressed: metrics::counter!(CACHE_MV_BUILDS_SUPPRESSED),
            coalesce_waiting: metrics::gauge!(CACHE_COALESCE_WAITING),
            coalesce_served: metrics::counter!(CACHE_COALESCE_SERVED),
            coalesce_deadline_forward: metrics::counter!(CACHE_COALESCE_DEADLINE_FORWARD),
            memo_hits: metrics::counter!(CACHE_MEMO_HITS),
            memo_captures: metrics::counter!(CACHE_MEMO_CAPTURES),
            serve_settings_applied: metrics::counter!(CACHE_SERVE_SETTINGS_APPLIED),
            portal_snapshot_stored: metrics::counter!(CACHE_PORTAL_SNAPSHOT_STORED),
            portal_snapshot_pages: metrics::counter!(CACHE_PORTAL_SNAPSHOT_PAGES),
            portal_snapshot_forward_disabled: metrics::counter!(CACHE_PORTAL_SNAPSHOT_FORWARDS, "reason" => "disabled"),
            portal_snapshot_forward_over_cap: metrics::counter!(CACHE_PORTAL_SNAPSHOT_FORWARDS, "reason" => "over_cap"),
            portal_snapshot_forward_disk_pressure: metrics::counter!(CACHE_PORTAL_SNAPSHOT_FORWARDS, "reason" => "disk_pressure"),
            portal_snapshot_forward_table_pending: metrics::counter!(CACHE_PORTAL_SNAPSHOT_FORWARDS, "reason" => "table_pending"),
            portal_snapshot_forward_table_failed: metrics::counter!(CACHE_PORTAL_SNAPSHOT_FORWARDS, "reason" => "table_failed"),
            portal_snapshot_forward_unproven: metrics::counter!(CACHE_PORTAL_SNAPSHOT_FORWARDS, "reason" => "unproven"),
            portal_snapshot_forward_unsettled: metrics::counter!(CACHE_PORTAL_SNAPSHOT_FORWARDS, "reason" => "unsettled"),
            portal_snapshot_partial: metrics::counter!(CACHE_PORTAL_SNAPSHOT_PARTIAL),
            portal_snapshot_handovers: metrics::counter!(CACHE_PORTAL_SNAPSHOT_HANDOVERS),
            portal_snapshot_tables: metrics::gauge!(CACHE_PORTAL_SNAPSHOT_TABLES),
            memo_evictions: metrics::counter!(CACHE_MEMO_EVICTIONS),
            memo_replacements: metrics::counter!(CACHE_MEMO_REPLACEMENTS),
            memo_refused: metrics::counter!(CACHE_MEMO_REFUSED),
            memo_entries: metrics::gauge!(CACHE_MEMO_ENTRIES),
            memo_bytes: metrics::gauge!(CACHE_MEMO_BYTES),
            memo_slots: metrics::gauge!(CACHE_MEMO_SLOTS),
            restarts_total: metrics::counter!(CACHE_RESTARTS_TOTAL),
            role_changes: metrics::counter!(CACHE_ROLE_CHANGES),

            pool_replenished: metrics::counter!(CACHE_POOL_REPLENISHED),
            pool_recycled: metrics::counter!(CACHE_POOL_RECYCLED),
            rss_bytes: metrics::gauge!(CACHE_RSS_BYTES),
            memory_used_bytes: metrics::gauge!(CACHE_MEMORY_USED_BYTES),
            memory_budget_bytes: metrics::gauge!(CACHE_MEMORY_BUDGET_BYTES),
            query_count_cap: metrics::gauge!(CACHE_QUERY_COUNT_CAP),
            marginal_bytes_per_query: metrics::gauge!(CACHE_MARGINAL_BYTES_PER_QUERY),
            registration_throttled: metrics::gauge!(CACHE_REGISTRATION_THROTTLED),
            cpu_pressure_avg10: metrics::gauge!(CACHE_CPU_PRESSURE_AVG10),
            cpu_pressure_avg60: metrics::gauge!(CACHE_CPU_PRESSURE_AVG60),
            cpu_waiting_tasks: metrics::gauge!(CACHE_CPU_WAITING_TASKS),
            registration_throttled_total: metrics::counter!(CACHE_REGISTRATION_THROTTLED_TOTAL),
            reference_only_forward_total: metrics::counter!(CACHE_REFERENCE_ONLY_FORWARD_TOTAL),
            serves_in_flight: metrics::gauge!(CACHE_SERVES_IN_FLIGHT),
            pool_available: metrics::gauge!(CACHE_POOL_AVAILABLE),
            serve_pool_size: metrics::gauge!(CACHE_SERVE_POOL_SIZE),
            serve_pool_scale_up: metrics::counter!(CACHE_SERVE_POOL_SCALE_UP),
            serve_pool_scale_down: metrics::counter!(CACHE_SERVE_POOL_SCALE_DOWN),
            serve_pool_backstop_grows: metrics::counter!(CACHE_SERVE_POOL_BACKSTOP_GROWS),
            serve_stall_total: metrics::counter!(CACHE_SERVE_STALL_TOTAL),
            serve_dirty_return_total: metrics::counter!(CACHE_SERVE_DIRTY_RETURN_TOTAL),
            serve_desync_total: metrics::counter!(CACHE_SERVE_DESYNC_TOTAL),
            reg_gate_rate: metrics::gauge!(CACHE_REG_GATE_RATE),
            reg_gate_btlbw: metrics::gauge!(CACHE_REG_GATE_BTLBW),
            reg_gate_queue_min: metrics::gauge!(CACHE_REG_GATE_QUEUE_MIN),
            reg_gate_drain_rate: metrics::gauge!(CACHE_REG_GATE_DRAIN_RATE),
            reg_gate_loading: metrics::gauge!(CACHE_REG_GATE_LOADING),
        }
    }
}

pub struct CdcHandles {
    pub events_processed: Counter,
    pub inserts: Counter,
    pub updates: Counter,
    pub deletes: Counter,
    pub messages: Counter,
    pub lag_seconds: Gauge,
    pub lag_bytes: Gauge,
    pub flush_staleness: Gauge,
    pub received_lsn: Gauge,
    pub flushed_lsn: Gauge,
    pub applied_lsn: Gauge,
    pub invalidations: Counter,
    pub local_eval_hits: Counter,
    pub pg_eval_hits: Counter,
    /// Prepared-eval statement cache hits/misses (PGC-241 stage 4). Misses ≈
    /// executions is the LRU-thrash tripwire: the live query working set
    /// exceeds the cache capacity and prepare-per-use is making things worse.
    pub prepared_hits: Counter,
    pub prepared_misses: Counter,
    /// Unchanged-toast UPDATE images completed from the cache-table row
    /// vs. routed to conservative invalidation (PGC-264). A high fallback
    /// rate is the trigger for batched/overlay repair.
    pub toast_repairs: Counter,
    pub toast_fallbacks: Counter,
    pub toast_stale_aborts: Counter,
    /// Memo-eligible candidates an in-place UPDATE left untouched (PGC-247).
    pub memo_evictions_skipped: Counter,
    pub handle_inserts: Counter,
    pub handle_updates: Counter,
    pub handle_deletes: Counter,
    pub handle_insert_seconds: Histogram,
    pub handle_update_seconds: Histogram,
    pub handle_delete_seconds: Histogram,
    // Per-command handle latency, one cached handle per CdcCommand `cmd` label.
    pub cmd_begin: Histogram,
    pub cmd_table_register: Histogram,
    pub cmd_insert: Histogram,
    pub cmd_update: Histogram,
    pub cmd_delete: Histogram,
    pub cmd_truncate: Histogram,
    pub cmd_schema_change: Histogram,
    pub cmd_commit_mark: Histogram,
    pub cmd_keepalive_mark: Histogram,
    pub keepalive_marks_coalesced: Counter,
}

impl CdcHandles {
    fn build() -> Self {
        use names::{
            CACHE_CDC_LOCAL_EVAL_HITS, CACHE_CDC_PG_EVAL_HITS, CACHE_CDC_PREPARED_HITS,
            CACHE_CDC_PREPARED_MISSES, CACHE_CDC_TOAST_FALLBACKS, CACHE_CDC_TOAST_REPAIRS,
            CACHE_CDC_TOAST_STALE_ABORTS, CACHE_HANDLE_DELETE_SECONDS, CACHE_HANDLE_DELETES,
            CACHE_HANDLE_INSERT_SECONDS, CACHE_HANDLE_INSERTS, CACHE_HANDLE_UPDATE_SECONDS,
            CACHE_HANDLE_UPDATES, CACHE_INVALIDATIONS, CACHE_MEMO_EVICTIONS_SKIPPED,
            CACHE_WRITER_COMMAND_HANDLE_SECONDS, CDC_APPLIED_LSN, CDC_DELETES,
            CDC_EVENTS_PROCESSED, CDC_FLUSH_STALENESS_SECONDS, CDC_FLUSHED_LSN, CDC_INSERTS,
            CDC_KEEPALIVE_MARKS_COALESCED, CDC_LAG_BYTES, CDC_LAG_SECONDS, CDC_MESSAGES,
            CDC_RECEIVED_LSN, CDC_UPDATES,
        };
        Self {
            events_processed: metrics::counter!(CDC_EVENTS_PROCESSED),
            inserts: metrics::counter!(CDC_INSERTS),
            updates: metrics::counter!(CDC_UPDATES),
            deletes: metrics::counter!(CDC_DELETES),
            messages: metrics::counter!(CDC_MESSAGES),
            lag_seconds: metrics::gauge!(CDC_LAG_SECONDS),
            lag_bytes: metrics::gauge!(CDC_LAG_BYTES),
            flush_staleness: metrics::gauge!(CDC_FLUSH_STALENESS_SECONDS),
            received_lsn: metrics::gauge!(CDC_RECEIVED_LSN),
            flushed_lsn: metrics::gauge!(CDC_FLUSHED_LSN),
            applied_lsn: metrics::gauge!(CDC_APPLIED_LSN),
            invalidations: metrics::counter!(CACHE_INVALIDATIONS),
            local_eval_hits: metrics::counter!(CACHE_CDC_LOCAL_EVAL_HITS),
            pg_eval_hits: metrics::counter!(CACHE_CDC_PG_EVAL_HITS),
            toast_repairs: metrics::counter!(CACHE_CDC_TOAST_REPAIRS),
            toast_fallbacks: metrics::counter!(CACHE_CDC_TOAST_FALLBACKS),
            toast_stale_aborts: metrics::counter!(CACHE_CDC_TOAST_STALE_ABORTS),
            memo_evictions_skipped: metrics::counter!(CACHE_MEMO_EVICTIONS_SKIPPED),
            prepared_hits: metrics::counter!(CACHE_CDC_PREPARED_HITS),
            prepared_misses: metrics::counter!(CACHE_CDC_PREPARED_MISSES),
            handle_inserts: metrics::counter!(CACHE_HANDLE_INSERTS),
            handle_updates: metrics::counter!(CACHE_HANDLE_UPDATES),
            handle_deletes: metrics::counter!(CACHE_HANDLE_DELETES),
            handle_insert_seconds: metrics::histogram!(CACHE_HANDLE_INSERT_SECONDS),
            handle_update_seconds: metrics::histogram!(CACHE_HANDLE_UPDATE_SECONDS),
            handle_delete_seconds: metrics::histogram!(CACHE_HANDLE_DELETE_SECONDS),
            cmd_begin: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "cdc_begin"),
            cmd_table_register: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "cdc_table_register"),
            cmd_insert: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "cdc_insert"),
            cmd_update: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "cdc_update"),
            cmd_delete: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "cdc_delete"),
            cmd_truncate: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "cdc_truncate"),
            cmd_schema_change: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "cdc_schema_change"),
            cmd_commit_mark: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "cdc_commit_mark"),
            cmd_keepalive_mark: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "cdc_keepalive_mark"),
            keepalive_marks_coalesced: metrics::counter!(CDC_KEEPALIVE_MARKS_COALESCED),
        }
    }
}

pub struct MvHandles {
    pub rebuilds: Counter,
    pub skipped_rebuilds: Counter,
    pub dirty_truncates: Counter,
    /// Dirty marks an in-place UPDATE left unapplied on a dirtyable MV (PGC-404).
    pub dirty_skipped: Counter,
    pub build_queue: Gauge,
    // Build-duration histogram, one cached handle per `kind` label.
    pub build_first_pop: Histogram,
    pub build_rebuild: Histogram,
    // MV first-build gate (PGC-330), one cached handle per label.
    pub gate_admit: Counter,
    pub gate_reject: Counter,
}

impl MvHandles {
    fn build() -> Self {
        use names::{
            CACHE_MV_BUILD_DURATION_SECONDS, CACHE_MV_BUILD_QUEUE, CACHE_MV_DIRTY_SKIPPED,
            CACHE_MV_DIRTY_TRUNCATES, CACHE_MV_GATE, CACHE_MV_REBUILDS, CACHE_MV_SKIPPED_REBUILDS,
        };
        Self {
            rebuilds: metrics::counter!(CACHE_MV_REBUILDS),
            skipped_rebuilds: metrics::counter!(CACHE_MV_SKIPPED_REBUILDS),
            dirty_truncates: metrics::counter!(CACHE_MV_DIRTY_TRUNCATES),
            dirty_skipped: metrics::counter!(CACHE_MV_DIRTY_SKIPPED),
            build_queue: metrics::gauge!(CACHE_MV_BUILD_QUEUE),
            build_first_pop: metrics::histogram!(CACHE_MV_BUILD_DURATION_SECONDS, "kind" => "first_pop"),
            build_rebuild: metrics::histogram!(CACHE_MV_BUILD_DURATION_SECONDS, "kind" => "rebuild"),
            gate_admit: metrics::counter!(CACHE_MV_GATE, "outcome" => "admit"),
            gate_reject: metrics::counter!(CACHE_MV_GATE, "outcome" => "reject"),
        }
    }
}

pub struct RegHandles {
    // Per-command handle latency, one cached handle per QueryCommand `cmd` label.
    pub cmd_resolve: Histogram,
    pub cmd_register: Histogram,
    pub cmd_ready: Histogram,
    pub cmd_failed: Histogram,
    pub cmd_discarded: Histogram,
    pub cmd_limit_bump: Histogram,
    pub cmd_readmit: Histogram,
    pub cmd_waiters_release: Histogram,
    pub cmd_mv_build: Histogram,
    pub cmd_mv_build_complete: Histogram,
    pub cmd_privilege_resolve: Histogram,
    pub register_bind: Histogram,
    pub register_resolve: Histogram,
    pub register_subsumption_check: Histogram,
    pub register_subsume: Histogram,
    pub register_insert: Histogram,
    pub register_publication_update: Histogram,
    pub register_populate_dispatch: Histogram,
    pub resolve_update_queries_register: Histogram,
    pub resolve_deparse: Histogram,
    pub subsumptions: Counter,
    pub subsumptions_split: Counter,
    pub subsumptions_join: Counter,
    pub subsumption_waits: Counter,
    pub subsumption_wait_fallbacks: Counter,
    pub subsumption_latency: Histogram,
    pub registration_latency: Histogram,
    pub population_task: Histogram,
    pub population_stream: Histogram,
    pub population_wait: Histogram,
    pub population_workers: Gauge,
    pub population_scale_up: Counter,
    pub population_scale_down: Counter,
    pub population_backstop_grows: Counter,
    pub population_expected_wait: Gauge,
    pub merge_pending_depth: Gauge,
    pub merge_head_age: Gauge,
    pub merge_wait: Histogram,
    pub merges_applied: Counter,
    pub merges_superseded: Counter,
    pub merge_chunks: Counter,
    pub merge_chunk: Histogram,
    pub merge_discards: Counter,
    pub merge_discards_pending: Gauge,
    pub staging_held: Gauge,
}

impl RegHandles {
    fn build() -> Self {
        use names::{
            CACHE_MERGE_CHUNK_SECONDS, CACHE_MERGE_CHUNKS, CACHE_MERGE_DISCARDS,
            CACHE_MERGE_DISCARDS_PENDING, CACHE_MERGE_HEAD_AGE_SECONDS, CACHE_MERGE_PENDING_DEPTH,
            CACHE_MERGE_WAIT_SECONDS, CACHE_MERGES_APPLIED, CACHE_MERGES_SUPERSEDED,
            CACHE_POPULATION_BACKSTOP_GROWS, CACHE_POPULATION_EXPECTED_WAIT_SECONDS,
            CACHE_POPULATION_SCALE_DOWN, CACHE_POPULATION_SCALE_UP,
            CACHE_POPULATION_STREAM_SECONDS, CACHE_POPULATION_TASK_SECONDS,
            CACHE_POPULATION_WAIT_SECONDS, CACHE_POPULATION_WORKERS, CACHE_STAGING_HELD,
            CACHE_SUBSUMPTION_LATENCY_SECONDS, CACHE_SUBSUMPTION_WAIT_FALLBACKS,
            CACHE_SUBSUMPTION_WAITS, CACHE_SUBSUMPTIONS, CACHE_SUBSUMPTIONS_JOIN,
            CACHE_SUBSUMPTIONS_SPLIT, CACHE_WRITER_COMMAND_HANDLE_SECONDS,
            CACHE_WRITER_REGISTER_BIND_SECONDS, CACHE_WRITER_REGISTER_INSERT_SECONDS,
            CACHE_WRITER_REGISTER_POPULATE_DISPATCH_SECONDS,
            CACHE_WRITER_REGISTER_PUBLICATION_UPDATE_SECONDS,
            CACHE_WRITER_REGISTER_RESOLVE_SECONDS, CACHE_WRITER_REGISTER_SUBSUME_SECONDS,
            CACHE_WRITER_REGISTER_SUBSUMPTION_CHECK_SECONDS, CACHE_WRITER_RESOLVE_DEPARSE_SECONDS,
            CACHE_WRITER_RESOLVE_UPDATE_QUERIES_REGISTER_SECONDS,
            QUERY_REGISTRATION_LATENCY_SECONDS,
        };
        Self {
            cmd_resolve: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "resolve"),
            cmd_register: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "register"),
            cmd_ready: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "ready"),
            cmd_failed: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "failed"),
            cmd_discarded: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "discarded"),
            cmd_limit_bump: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "limit_bump"),
            cmd_readmit: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "readmit"),
            cmd_waiters_release: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "waiters_release"),
            cmd_mv_build: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "mv_build"),
            cmd_privilege_resolve: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "privilege_resolve"),
            cmd_mv_build_complete: metrics::histogram!(CACHE_WRITER_COMMAND_HANDLE_SECONDS, "cmd" => "mv_build_complete"),
            register_bind: metrics::histogram!(CACHE_WRITER_REGISTER_BIND_SECONDS),
            register_resolve: metrics::histogram!(CACHE_WRITER_REGISTER_RESOLVE_SECONDS),
            register_subsumption_check: metrics::histogram!(
                CACHE_WRITER_REGISTER_SUBSUMPTION_CHECK_SECONDS
            ),
            register_subsume: metrics::histogram!(CACHE_WRITER_REGISTER_SUBSUME_SECONDS),
            register_insert: metrics::histogram!(CACHE_WRITER_REGISTER_INSERT_SECONDS),
            register_publication_update: metrics::histogram!(
                CACHE_WRITER_REGISTER_PUBLICATION_UPDATE_SECONDS
            ),
            register_populate_dispatch: metrics::histogram!(
                CACHE_WRITER_REGISTER_POPULATE_DISPATCH_SECONDS
            ),
            resolve_update_queries_register: metrics::histogram!(
                CACHE_WRITER_RESOLVE_UPDATE_QUERIES_REGISTER_SECONDS
            ),
            resolve_deparse: metrics::histogram!(CACHE_WRITER_RESOLVE_DEPARSE_SECONDS),
            subsumptions: metrics::counter!(CACHE_SUBSUMPTIONS),
            subsumptions_split: metrics::counter!(CACHE_SUBSUMPTIONS_SPLIT),
            subsumptions_join: metrics::counter!(CACHE_SUBSUMPTIONS_JOIN),
            subsumption_waits: metrics::counter!(CACHE_SUBSUMPTION_WAITS),
            subsumption_wait_fallbacks: metrics::counter!(CACHE_SUBSUMPTION_WAIT_FALLBACKS),
            subsumption_latency: metrics::histogram!(CACHE_SUBSUMPTION_LATENCY_SECONDS),
            registration_latency: metrics::histogram!(QUERY_REGISTRATION_LATENCY_SECONDS),
            population_task: metrics::histogram!(CACHE_POPULATION_TASK_SECONDS),
            population_stream: metrics::histogram!(CACHE_POPULATION_STREAM_SECONDS),
            population_wait: metrics::histogram!(CACHE_POPULATION_WAIT_SECONDS),
            population_workers: metrics::gauge!(CACHE_POPULATION_WORKERS),
            population_scale_up: metrics::counter!(CACHE_POPULATION_SCALE_UP),
            population_scale_down: metrics::counter!(CACHE_POPULATION_SCALE_DOWN),
            population_backstop_grows: metrics::counter!(CACHE_POPULATION_BACKSTOP_GROWS),
            population_expected_wait: metrics::gauge!(CACHE_POPULATION_EXPECTED_WAIT_SECONDS),
            merge_pending_depth: metrics::gauge!(CACHE_MERGE_PENDING_DEPTH),
            merge_head_age: metrics::gauge!(CACHE_MERGE_HEAD_AGE_SECONDS),
            merge_wait: metrics::histogram!(CACHE_MERGE_WAIT_SECONDS),
            merges_applied: metrics::counter!(CACHE_MERGES_APPLIED),
            merges_superseded: metrics::counter!(CACHE_MERGES_SUPERSEDED),
            merge_chunks: metrics::counter!(CACHE_MERGE_CHUNKS),
            merge_chunk: metrics::histogram!(CACHE_MERGE_CHUNK_SECONDS),
            merge_discards: metrics::counter!(CACHE_MERGE_DISCARDS),
            merge_discards_pending: metrics::gauge!(CACHE_MERGE_DISCARDS_PENDING),
            staging_held: metrics::gauge!(CACHE_STAGING_HELD),
        }
    }
}

pub struct StateHandles {
    pub queries_registered: Gauge,
    pub queries_loading: Gauge,
    pub queries_pending: Gauge,
    pub queries_invalidated: Gauge,
    pub disk_total: Gauge,
    pub disk_available: Gauge,
    pub disk_used: Gauge,
    pub disk_limit: Gauge,
    pub generation: Gauge,
    pub tables_tracked: Gauge,
    pub update_queries_total: Gauge,
    pub update_queries_max_per_relation: Gauge,
    pub evictions: Counter,
    pub evictions_pinned_bump: Counter,
    pub evictions_bump: Counter,
    pub readmissions: Counter,
    pub readmission_subsumptions: Counter,
    pub readmissions_deferred: Counter,
    pub queue_writer_query: Gauge,
    pub queue_writer_cdc: Gauge,
    pub queue_writer_internal: Gauge,
    pub queue_worker: Gauge,
}

impl StateHandles {
    fn build() -> Self {
        use names::{
            CACHE_DISK_AVAILABLE_BYTES, CACHE_DISK_LIMIT_BYTES, CACHE_DISK_TOTAL_BYTES,
            CACHE_DISK_USED_BYTES, CACHE_EVICTIONS, CACHE_GENERATION, CACHE_QUERIES_INVALIDATED,
            CACHE_QUERIES_LOADING, CACHE_QUERIES_PENDING, CACHE_QUERIES_REGISTERED,
            CACHE_READMISSION_SUBSUMPTIONS, CACHE_READMISSIONS, CACHE_READMISSIONS_DEFERRED,
            CACHE_TABLES_TRACKED, CACHE_WORKER_QUEUE, CACHE_WRITER_CDC_QUEUE,
            CACHE_WRITER_INTERNAL_QUEUE, CACHE_WRITER_QUERY_QUEUE,
            CACHE_WRITER_UPDATE_QUERIES_MAX_PER_RELATION, CACHE_WRITER_UPDATE_QUERIES_TOTAL,
        };
        Self {
            queries_registered: metrics::gauge!(CACHE_QUERIES_REGISTERED),
            queries_loading: metrics::gauge!(CACHE_QUERIES_LOADING),
            queries_pending: metrics::gauge!(CACHE_QUERIES_PENDING),
            queries_invalidated: metrics::gauge!(CACHE_QUERIES_INVALIDATED),
            disk_total: metrics::gauge!(CACHE_DISK_TOTAL_BYTES),
            disk_available: metrics::gauge!(CACHE_DISK_AVAILABLE_BYTES),
            disk_used: metrics::gauge!(CACHE_DISK_USED_BYTES),
            disk_limit: metrics::gauge!(CACHE_DISK_LIMIT_BYTES),
            generation: metrics::gauge!(CACHE_GENERATION),
            tables_tracked: metrics::gauge!(CACHE_TABLES_TRACKED),
            update_queries_total: metrics::gauge!(CACHE_WRITER_UPDATE_QUERIES_TOTAL),
            update_queries_max_per_relation: metrics::gauge!(
                CACHE_WRITER_UPDATE_QUERIES_MAX_PER_RELATION
            ),
            evictions: metrics::counter!(CACHE_EVICTIONS),
            evictions_pinned_bump: metrics::counter!(CACHE_EVICTIONS, "result" => "pinned_bump"),
            evictions_bump: metrics::counter!(CACHE_EVICTIONS, "result" => "bump"),
            readmissions: metrics::counter!(CACHE_READMISSIONS),
            readmission_subsumptions: metrics::counter!(CACHE_READMISSION_SUBSUMPTIONS),
            readmissions_deferred: metrics::counter!(CACHE_READMISSIONS_DEFERRED),
            queue_writer_query: metrics::gauge!(CACHE_WRITER_QUERY_QUEUE),
            queue_writer_cdc: metrics::gauge!(CACHE_WRITER_CDC_QUEUE),
            queue_writer_internal: metrics::gauge!(CACHE_WRITER_INTERNAL_QUEUE),
            queue_worker: metrics::gauge!(CACHE_WORKER_QUEUE),
        }
    }
}

impl Handles {
    fn build() -> Self {
        Self {
            conn: ConnHandles::build(),
            query: QueryHandles::build(),
            stage: StageHandles::build(),
            cache: CacheHandles::build(),
            cdc: CdcHandles::build(),
            mv: MvHandles::build(),
            reg: RegHandles::build(),
            state: StateHandles::build(),
            raw: RawHandles::build(),
            txn: TxnHandles::build(),
        }
    }
}

static HANDLES: OnceLock<Handles> = OnceLock::new();

/// Cached metric handles grouped by usage area. First call binds handles to the
/// currently installed recorder; `metrics_recorder_install` primes this after
/// install so the handles bind to the real Prometheus recorder rather than a
/// no-op.
pub fn handles() -> &'static Handles {
    HANDLES.get_or_init(Handles::build)
}

/// Per-worker population idle-time histogram, labeled `worker={id}`. The label
/// value is dynamic, so it can't live in the global [`Handles`]; resolve once
/// per worker and reuse across the worker loop.
pub fn population_worker_idle_handle(id: usize) -> Histogram {
    metrics::histogram!(names::CACHE_POPULATION_WORKER_IDLE_SECONDS, "worker" => id.to_string())
}

/// Shared population work-queue depth gauge (one queue feeds all workers).
pub fn population_queue_handle() -> Gauge {
    metrics::gauge!(names::CACHE_POPULATION_QUEUE)
}

/// Install the global Prometheus metrics recorder.
///
/// This only builds the recorder and sets it as global. Call `admin_server_spawn`
/// separately to start the HTTP server once the status channel is available.
pub fn metrics_recorder_install() -> MetricsResult<PrometheusHandle> {
    let recorder = PrometheusBuilder::new()
        .set_quantiles(&[0.5, 0.95, 0.99])
        .map_err(|e| MetricsError::Build(e.to_string()))?
        .build_recorder();

    let handle = recorder.handle();

    metrics::set_global_recorder(recorder)
        .map_err(|_| Report::new(MetricsError::RecorderInstall))?;

    // Bind the cached handles to the recorder we just installed.
    let _ = handles();

    Ok(handle)
}
