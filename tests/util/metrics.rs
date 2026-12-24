#![allow(clippy::indexing_slicing)]

use std::io::Error;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::assertions::assert_proxy_rows_match_origin;
use super::context::TestContext;

/// Point-in-time snapshot of metrics for test assertions.
/// Populated by parsing metrics from the Prometheus HTTP endpoint.
#[derive(Debug, Clone, Default)]
pub(crate) struct MetricsSnapshot {
    pub queries_total: u64,
    pub queries_cacheable: u64,
    pub queries_uncacheable: u64,
    pub queries_unsupported: u64,
    pub queries_invalid: u64,
    pub queries_cache_hit: u64,
    pub queries_cache_miss: u64,
    pub queries_cache_error: u64,
    pub queries_allowlist_skipped: u64,
    pub queries_excluded_skipped: u64,
    pub queries_rls_skipped: u64,
    pub queries_privilege_forward_pending: u64,
    pub queries_privilege_forward_denied: u64,
    /// Reads over an RLS table forwarded instead of inlined (PGC-113), by reason.
    pub queries_rls_forward_setting_unknown: u64,
    pub queries_rls_forward_default_deny: u64,
    pub queries_rls_forward_row_security_off: u64,
    /// A session value origin rejects in every form of the read (text that is
    /// not json, or that the cast's type rejects), at the proxy or the writer.
    pub queries_rls_forward_unsupported: u64,
    /// Registrations refused on a function call (PGC-578).
    pub queries_function_forward_unknown: u64,
    pub queries_function_forward_not_on_cache: u64,
    pub queries_function_forward_not_immutable: u64,
    /// An inlined body's function the session's search_path resolves to
    /// another function, or not at all (PGC-579).
    pub queries_function_forward_inlined_elsewhere: u64,
    pub cache_subsumptions: u64,
    /// Subsumptions that needed an in-set column split to cover (PGC-494).
    pub cache_subsumptions_split: u64,
    /// Subsumptions served by a cached join of the same shape (PGC-417).
    pub cache_subsumptions_join: u64,
    /// Registrations parked on a populating parent (PGC-496).
    pub cache_subsumption_waits: u64,
    /// Parked registrations released to their own population (PGC-496).
    pub cache_subsumption_wait_fallbacks: u64,
    pub cache_invalidations: u64,
    pub cache_readmissions: u64,
    pub cache_readmission_subsumptions: u64,
    /// Readmissions deferred behind a congested merge queue (PGC-553).
    pub cache_readmissions_deferred: u64,
    pub cache_merge_applied: u64,
    /// Staged populations dropped before or during their merge (PGC-553).
    pub cache_merge_superseded: u64,
    /// Populations whose staging a worker was asked to empty (PGC-553).
    pub cache_merge_discards: u64,
    /// Gauge: discards handed to workers and not yet acked.
    pub cache_merge_discards_pending: u64,
    /// Gauge: staged populations waiting for the merge gate.
    pub cache_merge_pending_depth: u64,
    /// Gauge: populations holding staging tables.
    pub cache_staging_held: u64,
    /// Gauge: live population workers.
    pub cache_population_workers: u64,
    /// Gauge: live serve-pool connections.
    pub cache_serve_pool_size: u64,
    pub cache_coalesce_served: u64,
    /// Coalesced waiters forwarded to origin on the population deadline (PGC-335).
    pub cache_coalesce_deadline_forward: u64,
    /// Gauge: waiters currently parked in the coalesce queue (point-in-time,
    /// not a delta).
    pub cache_coalesce_waiting: u64,
    pub cache_restarts_total: u64,
    /// Role catalog changes seen by the writer's role poll (PGC-548).
    pub cache_role_changes: u64,
    pub cache_pool_replenished: u64,
    pub cache_serve_desync_total: u64,
    pub cache_mv_hits: u64,
    pub cache_mv_fallthrough: u64,
    pub cache_mv_builds_suppressed: u64,
    pub cache_mv_rebuilds: u64,
    pub cache_mv_skipped_rebuilds: u64,
    pub cache_mv_dirty_truncates: u64,
    /// MV dirty marks skipped because the UPDATE changed no column the MV's
    /// query reads (PGC-404).
    pub cache_mv_dirty_skipped: u64,
    pub cache_memo_hits: u64,
    /// Portals whose results the cache stored in a snapshot (ADR-076).
    pub cache_portal_snapshot_stored: u64,
    /// Page requests read from portal snapshots.
    pub cache_portal_snapshot_pages: u64,
    /// Kept portals forwarded for holding more rows than the cap.
    pub cache_portal_snapshot_forward_over_cap: u64,
    /// Kept portals forwarded while the cache volume was over its limit.
    pub cache_portal_snapshot_forward_disk_pressure: u64,
    /// First pages left to origin: the stored rows could not be told from
    /// origin's (ADR-077).
    pub cache_portal_snapshot_forward_unproven: u64,
    /// First pages left to origin: the stream did not settle in time.
    pub cache_portal_snapshot_forward_unsettled: u64,
    /// Results whose first rows were stored, the rest left to origin.
    pub cache_portal_snapshot_partial: u64,
    /// Portals read past their stored rows.
    pub cache_portal_snapshot_handovers: u64,
    /// Gauge: portal snapshot tables created.
    pub cache_portal_snapshot_tables: u64,
    pub cache_memo_captures: u64,
    pub cache_serve_settings_applied: u64,
    pub cache_reference_only_forwards: u64,
    pub cache_memo_evictions: u64,
    /// Memo evictions skipped because the UPDATE changed no column the
    /// query reads (PGC-247).
    pub cache_memo_evictions_skipped: u64,
    /// Memo entries displaced to make room for a more valuable capture (PGC-576).
    pub cache_memo_replacements: u64,
    /// Captures refused over budget: the entries worth less than the newcomer
    /// could not free enough room (PGC-576).
    pub cache_memo_refused: u64,
    /// Gauge: memo version slots currently held.
    pub cache_memo_slots: u64,
    /// Gauge: entries Pending below the admission threshold.
    pub cache_queries_pending: u64,
    pub cache_cdc_local_eval_hits: u64,
    pub cache_cdc_pg_eval_hits: u64,
    pub protocol_describe_cache_hits: u64,
    pub protocol_describe_cache_misses: u64,
    pub protocol_lazy_parse_forwarded: u64,
    pub protocol_close_local: u64,
    pub cache_hit_rate: f64,
    pub cacheability_rate: f64,
    /// Writes folded into per-connection read-after-write logs (PGC-124).
    pub raw_writes_recorded: u64,
    /// Commit-LSN probes injected to bound pending writes (PGC-124).
    pub raw_probes: u64,
    /// Reads the read-after-write gate forwarded over a pending write to a table they reference.
    pub raw_forwards_table: u64,
    /// Pending-INSERT aggregates the gate proved a read disjoint from (PGC-124).
    pub raw_serve_disjoint_insert: u64,
    pub raw_serve_disjoint_delete: u64,
    pub raw_serve_disjoint_update: u64,
    /// Unchanged-toast repair outcomes (PGC-264 / PGC-464).
    pub cache_cdc_toast_repairs: u64,
    pub cache_cdc_toast_fallbacks: u64,
    pub cache_cdc_toast_stale_aborts: u64,
    /// In-transaction serving (PGC-387).
    pub txn_served: u64,
    pub txn_forward_failed: u64,
    pub txn_forward_isolation_unknown: u64,
    pub txn_forward_isolation_strict: u64,
    pub txn_forward_pending_write: u64,
    pub conn_settings_probes: u64,
    /// Registrations that bound their query in the Register command instead
    /// of reusing the Resolve command's binding.
    pub cache_writer_register_binds: u64,
    /// Resolve commands the writer has handled: one per read whose session
    /// key has no alias and whose tables carry no remembered refusal.
    pub cache_writer_resolves: u64,
}

/// Fetch metrics via HTTP from the Prometheus endpoint.
pub(crate) async fn metrics_http_get(port: u16) -> Result<MetricsSnapshot, Error> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", port))
        .await
        .map_err(Error::other)?;

    // Send HTTP GET request
    let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(Error::other)?;

    // Read response
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .await
        .map_err(Error::other)?;

    // Parse Prometheus text format
    metrics_prometheus_parse(&response)
}

/// A sample's Prometheus name and the snapshot field it fills.
struct Sample {
    name: &'static str,
    field: fn(&mut MetricsSnapshot) -> &mut u64,
}

macro_rules! samples {
    ($($name:literal => $field:ident,)*) => {
        &[$(Sample { name: $name, field: |snapshot| &mut snapshot.$field },)*]
    };
}

/// Every sample the snapshot records, by its exported name.
const SAMPLES: &[Sample] = samples! {
    "pgcache_queries_total" => queries_total,
    "pgcache_cache_writer_register_bind_seconds_count" => cache_writer_register_binds,
    "pgcache_cache_writer_command_handle_seconds_count{cmd=\"resolve\"}" => cache_writer_resolves,
    "pgcache_queries_cacheable" => queries_cacheable,
    "pgcache_queries_uncacheable" => queries_uncacheable,
    "pgcache_queries_unsupported" => queries_unsupported,
    "pgcache_queries_rls_skipped" => queries_rls_skipped,
    "pgcache_queries_privilege_forwards{reason=\"pending\"}" => queries_privilege_forward_pending,
    "pgcache_queries_privilege_forwards{reason=\"denied\"}" => queries_privilege_forward_denied,
    "pgcache_queries_rls_forwards{reason=\"setting_unknown\"}" => queries_rls_forward_setting_unknown,
    "pgcache_queries_rls_forwards{reason=\"default_deny\"}" => queries_rls_forward_default_deny,
    "pgcache_queries_rls_forwards{reason=\"row_security_off\"}" => queries_rls_forward_row_security_off,
    "pgcache_queries_rls_forwards{reason=\"unsupported\"}" => queries_rls_forward_unsupported,
    "pgcache_queries_function_forwards{reason=\"unknown\"}" => queries_function_forward_unknown,
    "pgcache_queries_function_forwards{reason=\"not_on_cache\"}" => queries_function_forward_not_on_cache,
    "pgcache_queries_function_forwards{reason=\"not_immutable\"}" => queries_function_forward_not_immutable,
    "pgcache_queries_function_forwards{reason=\"inlined_elsewhere\"}" => queries_function_forward_inlined_elsewhere,
    "pgcache_raw_writes_recorded" => raw_writes_recorded,
    "pgcache_raw_probes" => raw_probes,
    "pgcache_raw_forwards{scope=\"table\"}" => raw_forwards_table,
    "pgcache_raw_serve_disjoint_insert" => raw_serve_disjoint_insert,
    "pgcache_raw_serve_disjoint_delete" => raw_serve_disjoint_delete,
    "pgcache_raw_serve_disjoint_update" => raw_serve_disjoint_update,
    "pgcache_cache_cdc_toast_repairs" => cache_cdc_toast_repairs,
    "pgcache_cache_cdc_toast_fallbacks" => cache_cdc_toast_fallbacks,
    "pgcache_cache_cdc_toast_stale_aborts" => cache_cdc_toast_stale_aborts,
    "pgcache_txn_served" => txn_served,
    "pgcache_txn_forwards{reason=\"failed\"}" => txn_forward_failed,
    "pgcache_txn_forwards{reason=\"isolation_unknown\"}" => txn_forward_isolation_unknown,
    "pgcache_txn_forwards{reason=\"isolation_strict\"}" => txn_forward_isolation_strict,
    "pgcache_txn_forwards{reason=\"pending_write\"}" => txn_forward_pending_write,
    "pgcache_conn_settings_probes" => conn_settings_probes,
    "pgcache_queries_invalid" => queries_invalid,
    "pgcache_queries_cache_hit" => queries_cache_hit,
    "pgcache_queries_cache_miss" => queries_cache_miss,
    "pgcache_queries_cache_error" => queries_cache_error,
    "pgcache_queries_allowlist_skipped" => queries_allowlist_skipped,
    "pgcache_queries_excluded_skipped" => queries_excluded_skipped,
    "pgcache_cache_subsumptions" => cache_subsumptions,
    "pgcache_cache_subsumptions_split" => cache_subsumptions_split,
    "pgcache_cache_subsumptions_join" => cache_subsumptions_join,
    "pgcache_cache_subsumption_waits" => cache_subsumption_waits,
    "pgcache_cache_subsumption_wait_fallbacks" => cache_subsumption_wait_fallbacks,
    "pgcache_cache_invalidations" => cache_invalidations,
    "pgcache_cache_readmissions" => cache_readmissions,
    "pgcache_cache_readmission_subsumptions" => cache_readmission_subsumptions,
    "pgcache_cache_readmissions_deferred" => cache_readmissions_deferred,
    "pgcache_cache_merge_applied_total" => cache_merge_applied,
    "pgcache_cache_merge_superseded_total" => cache_merge_superseded,
    "pgcache_cache_merge_discards_total" => cache_merge_discards,
    "pgcache_cache_merge_discards_pending" => cache_merge_discards_pending,
    "pgcache_cache_merge_pending_depth" => cache_merge_pending_depth,
    "pgcache_cache_staging_held" => cache_staging_held,
    "pgcache_cache_population_workers" => cache_population_workers,
    "pgcache_cache_serve_pool_size" => cache_serve_pool_size,
    "pgcache_cache_coalesce_served" => cache_coalesce_served,
    "pgcache_cache_coalesce_deadline_forward_total" => cache_coalesce_deadline_forward,
    "pgcache_cache_coalesce_waiting" => cache_coalesce_waiting,
    "pgcache_cache_restarts_total" => cache_restarts_total,
    "pgcache_cache_role_changes" => cache_role_changes,

    "pgcache_cache_pool_replenished" => cache_pool_replenished,
    "pgcache_cache_serve_desync_total" => cache_serve_desync_total,
    "pgcache_cache_mv_hits" => cache_mv_hits,
    "pgcache_cache_mv_fallthrough" => cache_mv_fallthrough,
    "pgcache_cache_mv_builds_suppressed" => cache_mv_builds_suppressed,
    "pgcache_cache_mv_rebuilds" => cache_mv_rebuilds,
    "pgcache_cache_mv_skipped_rebuilds" => cache_mv_skipped_rebuilds,
    "pgcache_cache_mv_dirty_truncates" => cache_mv_dirty_truncates,
    "pgcache_cache_mv_dirty_skipped" => cache_mv_dirty_skipped,
    "pgcache_cache_memo_hits" => cache_memo_hits,
    "pgcache_cache_portal_snapshot_stored" => cache_portal_snapshot_stored,
    "pgcache_cache_portal_snapshot_pages" => cache_portal_snapshot_pages,
    "pgcache_cache_portal_snapshot_forwards{reason=\"over_cap\"}" => cache_portal_snapshot_forward_over_cap,
    "pgcache_cache_portal_snapshot_forwards{reason=\"disk_pressure\"}" => cache_portal_snapshot_forward_disk_pressure,
    "pgcache_cache_portal_snapshot_forwards{reason=\"unproven\"}" => cache_portal_snapshot_forward_unproven,
    "pgcache_cache_portal_snapshot_forwards{reason=\"unsettled\"}" => cache_portal_snapshot_forward_unsettled,
    "pgcache_cache_portal_snapshot_partial" => cache_portal_snapshot_partial,
    "pgcache_cache_portal_snapshot_handovers" => cache_portal_snapshot_handovers,
    "pgcache_cache_portal_snapshot_tables" => cache_portal_snapshot_tables,
    "pgcache_cache_memo_captures" => cache_memo_captures,
    "pgcache_cache_serve_settings_applied" => cache_serve_settings_applied,
    "pgcache_cache_reference_only_forward_total" => cache_reference_only_forwards,
    "pgcache_cache_memo_evictions" => cache_memo_evictions,
    "pgcache_cache_memo_evictions_skipped" => cache_memo_evictions_skipped,
    "pgcache_cache_memo_replacements" => cache_memo_replacements,
    "pgcache_cache_memo_refused" => cache_memo_refused,
    "pgcache_cache_memo_slots" => cache_memo_slots,
    "pgcache_cache_queries_pending" => cache_queries_pending,
    "pgcache_cache_cdc_local_eval_hits" => cache_cdc_local_eval_hits,
    "pgcache_cache_cdc_pg_eval_hits" => cache_cdc_pg_eval_hits,
    "pgcache_protocol_describe_cache_hits" => protocol_describe_cache_hits,
    "pgcache_protocol_describe_cache_misses" => protocol_describe_cache_misses,
    "pgcache_protocol_lazy_parse_forwarded" => protocol_lazy_parse_forwarded,
    "pgcache_protocol_close_local" => protocol_close_local,
};

/// Parse Prometheus text format into MetricsSnapshot.
fn metrics_prometheus_parse(response: &str) -> Result<MetricsSnapshot, Error> {
    let mut snapshot = MetricsSnapshot::default();
    for line in response.lines() {
        let Some((name, value)) = sample_parse(line) else {
            continue;
        };
        if let Some(sample) = SAMPLES.iter().find(|sample| sample.name == name) {
            *(sample.field)(&mut snapshot) = value;
        }
    }
    snapshot.rates_derive();
    Ok(snapshot)
}

/// `name value` from one exposition line; `None` for comments, blank lines
/// and anything else. A gauge prints as `0`, `1` or `1.0`: the integer part
/// is the value.
fn sample_parse(line: &str) -> Option<(&str, u64)> {
    if line.starts_with('#') {
        return None;
    }
    let mut parts = line.split_whitespace();
    let name = parts.next()?;
    let whole = parts.next()?.split('.').next().unwrap_or_default();
    Some((name, whole.parse().unwrap_or(0)))
}

impl MetricsSnapshot {
    /// The hit and cacheability rates from the counts.
    fn rates_derive(&mut self) {
        // Test telemetry rates; query counts in tests never approach 2^53.
        #[allow(clippy::cast_precision_loss)]
        if self.queries_cacheable > 0 {
            self.cache_hit_rate =
                (self.queries_cache_hit as f64 / self.queries_cacheable as f64) * 100.0;
        }
        let queries_select = self
            .queries_total
            .saturating_sub(self.queries_unsupported)
            .saturating_sub(self.queries_invalid);
        #[allow(clippy::cast_precision_loss)]
        if queries_select > 0 {
            self.cacheability_rate =
                (self.queries_cacheable as f64 / queries_select as f64) * 100.0;
        }
    }
}

/// The gauges among the samples: a current value, not a count, so a delta
/// carries the later snapshot's value instead of a difference.
const GAUGES: &[&str] = &[
    "pgcache_cache_merge_discards_pending",
    "pgcache_cache_merge_pending_depth",
    "pgcache_cache_staging_held",
    "pgcache_cache_population_workers",
    "pgcache_cache_serve_pool_size",
    "pgcache_cache_coalesce_waiting",
    "pgcache_cache_memo_slots",
    "pgcache_cache_queries_pending",
    "pgcache_cache_portal_snapshot_tables",
];

/// Calculate metrics delta between two snapshots.
/// Useful for asserting metrics within a consolidated test where metrics accumulate.
pub(crate) fn metrics_delta(before: &MetricsSnapshot, after: &MetricsSnapshot) -> MetricsSnapshot {
    let mut before = before.clone();
    let mut after = after.clone();
    let mut delta = MetricsSnapshot::default();
    for sample in SAMPLES {
        let (before, after) = (*(sample.field)(&mut before), *(sample.field)(&mut after));
        if GAUGES.contains(&sample.name) {
            *(sample.field)(&mut delta) = after;
            continue;
        }
        assert!(
            after >= before,
            "{} fell from {before} to {after}: a gauge sampled as a counter, add it to GAUGES",
            sample.name
        );
        *(sample.field)(&mut delta) = after - before;
    }
    // Rates are cumulative averages, not meaningful for deltas: left at zero.
    delta
}

/// How long [`metrics_after_outcomes`] waits for outcomes to be recorded.
const OUTCOME_WAIT: Duration = Duration::from_secs(2);
const OUTCOME_POLL: Duration = Duration::from_millis(10);

/// Cache hits, misses and errors recorded between two snapshots.
fn outcomes_recorded(before: &MetricsSnapshot, after: &MetricsSnapshot) -> u64 {
    (after.queries_cache_hit + after.queries_cache_miss + after.queries_cache_error)
        - (before.queries_cache_hit + before.queries_cache_miss + before.queries_cache_error)
}

/// Re-read metrics until `outcomes` cache outcomes (hit, miss or error) have
/// been recorded since `before`, or the wait runs out — the caller's
/// assertion then reports the shortfall. A hit is counted by the proxy only
/// after the serve worker has written the response to the client, so a read
/// straight after the response can precede it (PGC-469); misses and errors
/// are counted before the query is forwarded.
pub(crate) async fn metrics_after_outcomes(
    metrics_port: u16,
    before: &MetricsSnapshot,
    outcomes: u64,
) -> Result<MetricsSnapshot, Error> {
    let deadline = Instant::now() + OUTCOME_WAIT;
    loop {
        let after = metrics_http_get(metrics_port).await?;
        if outcomes_recorded(before, &after) >= outcomes || Instant::now() >= deadline {
            return Ok(after);
        }
        tokio::time::sleep(OUTCOME_POLL).await;
    }
}

/// Assert the last cacheable query was a cache miss. Returns updated snapshot.
pub(crate) async fn assert_cache_miss(
    ctx: &mut TestContext,
    before: MetricsSnapshot,
) -> Result<MetricsSnapshot, Error> {
    let after = ctx.metrics_after_outcomes(&before, 1).await?;
    let delta = metrics_delta(&before, &after);
    assert_eq!(delta.queries_cache_miss, 1, "expected cache miss");
    assert_eq!(delta.queries_cache_hit, 0, "unexpected cache hit");
    Ok(after)
}

/// Assert the last cacheable query was a cache hit. Returns updated snapshot.
pub(crate) async fn assert_cache_hit(
    ctx: &mut TestContext,
    before: MetricsSnapshot,
) -> Result<MetricsSnapshot, Error> {
    let after = ctx.metrics_after_outcomes(&before, 1).await?;
    let delta = metrics_delta(&before, &after);
    assert_eq!(delta.queries_cache_hit, 1, "expected cache hit");
    assert_eq!(delta.queries_cache_miss, 0, "unexpected cache miss");
    Ok(after)
}

/// The writer's role poll has seen a role catalog change since `before`.
pub(crate) async fn role_change_wait(
    ctx: &mut TestContext,
    before: &MetricsSnapshot,
) -> Result<(), Error> {
    for _ in 0..100 {
        if ctx.metrics().await?.cache_role_changes > before.cache_role_changes {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(Error::other("the role poll never saw the role change"))
}

/// Warm `query` into cache: a miss, settle, then a hit serving origin's
/// rows. Returns the metrics after the hit.
pub(crate) async fn query_warm(
    ctx: &mut TestContext,
    query: &str,
) -> Result<MetricsSnapshot, Error> {
    let m = ctx.metrics().await?;
    ctx.simple_query(query).await?;
    let m = assert_cache_miss(ctx, m).await?;
    ctx.cache_settle().await?;
    assert_proxy_rows_match_origin(ctx, query).await?;
    assert_cache_hit(ctx, m).await
}

/// Applies `change` on origin, then asserts the next read of `query` serves
/// origin's rows from cache. Returns the metrics after that hit.
pub(crate) async fn origin_change_applied_in_place(
    ctx: &mut TestContext,
    m: MetricsSnapshot,
    change: &str,
    query: &str,
) -> Result<MetricsSnapshot, Error> {
    ctx.origin_query(change, &[]).await?;
    ctx.cdc_apply_settle().await?;
    assert_proxy_rows_match_origin(ctx, query).await?;
    assert_cache_hit(ctx, m).await
}

/// Applies `change` on origin, then asserts it invalidated `query`: the next
/// read misses, and once repopulated a hit serves origin's rows.
pub(crate) async fn origin_change_invalidates(
    ctx: &mut TestContext,
    m: MetricsSnapshot,
    change: &str,
    query: &str,
) -> Result<(), Error> {
    ctx.origin_query(change, &[]).await?;
    ctx.cdc_apply_settle().await?;
    assert_proxy_rows_match_origin(ctx, query).await?;
    let m = assert_cache_miss(ctx, m).await?;
    ctx.cache_settle().await?;
    assert_proxy_rows_match_origin(ctx, query).await?;
    assert_cache_hit(ctx, m).await?;
    Ok(())
}

/// Assert that the last query was subsumed (cache hit via subsumption).
/// Returns updated metrics snapshot for chaining.
pub(crate) async fn assert_subsume_hit(
    ctx: &mut TestContext,
    before: MetricsSnapshot,
) -> Result<MetricsSnapshot, Error> {
    let after = ctx.metrics_after_outcomes(&before, 1).await?;
    let delta = metrics_delta(&before, &after);
    assert_eq!(
        delta.queries_cache_hit, 1,
        "expected cache hit from subsumption"
    );
    assert_eq!(delta.queries_cache_miss, 0, "unexpected cache miss");
    assert_eq!(delta.cache_subsumptions, 1, "expected subsumption");
    Ok(after)
}

/// Assert that the last query was NOT subsumed.
/// Returns updated metrics snapshot for chaining.
pub(crate) async fn assert_not_subsumed(
    ctx: &mut TestContext,
    before: MetricsSnapshot,
) -> Result<MetricsSnapshot, Error> {
    let after = ctx.metrics().await?;
    let delta = metrics_delta(&before, &after);
    assert_eq!(delta.cache_subsumptions, 0, "unexpected subsumption");
    Ok(after)
}
