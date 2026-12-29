//! Orchestration: spawn the stack, seed, drive load, snapshot-and-check, then
//! verify cache == origin once the dust settles.

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use pgcache_conformance::cdc_settling::{lsn_parse, settle, settle_while_progressing};
use pgcache_conformance::poll::poll_until;
use pgcache_conformance::spawn::{SpawnOptions, SpawnedPgcache};
use pgcache_conformance::status_client::StatusClient;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_postgres::Client;

use crate::cli::Cli;
use crate::db;
use crate::invariants::{MonotonicTracker, Violation, intra_snapshot_reduce, pair_check};
use crate::scenario::Scenario;
use crate::snapshot;
use crate::workload::{LoadPlan, OpCounts, TxnIsolation, TxnMix, reader_task, writer_task};

const SETTLE_TIMEOUT: Duration = Duration::from_secs(60);
const READY_TIMEOUT: Duration = Duration::from_secs(60);
/// How long the final cache-vs-origin check polls for convergence. Transient
/// lag (CDC mid-apply, writer queues draining, pending merge/ready flush)
/// resolves in well under a second; a persistent divergence is a real bug.
const CONVERGE_TIMEOUT: Duration = Duration::from_secs(20);

pub async fn run(cli: Cli) -> Result<()> {
    let run = StressRun::start(cli).await?;
    match run.phases_run().await {
        Ok(()) => {
            db::teardown_begin();
            run.stack.shutdown().await;
            Ok(())
        }
        Err(error) => run.failure_finish(error).await,
    }
}

fn cli_check(cli: &Cli) -> Result<()> {
    if cli.groups < 1 {
        bail!("--groups must be at least 1");
    }
    if cli.pairs < 1 {
        bail!("--pairs must be at least 1");
    }
    Ok(())
}

fn start_log(cli: &Cli, seed: u64) {
    tracing::info!(
        seed,
        scenario = ?cli.scenario,
        groups = cli.groups,
        pairs = cli.pairs,
        rows_per_group = cli.rows_per_group,
        writers = cli.writers,
        readers = cli.readers,
        duration_secs = cli.duration_secs,
        cdc_lag_ms = cli.cdc_lag_ms,
        population_delay_ms = cli.population_delay_ms,
        txn_reads = cli.txn_reads,
        txn_isolation = ?cli.txn_isolation,
        "starting consistency stress run (use --seed {seed} to reproduce)"
    );
}

/// The fault hooks a run asks the spawned pgcache for, and the slack they
/// add to every wait.
struct FaultPlan {
    env: Vec<(String, String)>,
    /// Whether the run asked for a fault the binary must support.
    requested: bool,
    /// Injected delays stretch every settle/converge phase; their budgets
    /// are padded by this so a long configured lag isn't misreported as a
    /// hang.
    slack: Duration,
}

impl FaultPlan {
    fn new(cli: &Cli) -> Self {
        let mut env = Vec::new();
        if let Some(ms) = cli.cdc_lag_ms.filter(|ms| *ms > 0) {
            env.push(("PGCACHE_FAULT_CDC_APPLY_LAG_MS".to_owned(), ms.to_string()));
        }
        if let Some(ms) = cli.population_delay_ms.filter(|ms| *ms > 0) {
            env.push((
                "PGCACHE_FAULT_POPULATION_DELAY_MS".to_owned(),
                ms.to_string(),
            ));
        }
        let requested = !env.is_empty();
        // Not a requested fault: a build without the hook ignores it, and the
        // monotonicity check then treats every read as cache-served.
        env.push(("PGCACHE_FAULT_FORWARD_NOTICE".to_owned(), "1".to_owned()));
        let slack = Duration::from_millis(
            cli.cdc_lag_ms.unwrap_or(0) + cli.population_delay_ms.unwrap_or(0),
        );
        Self {
            env,
            requested,
            slack,
        }
    }
}

/// Fail when the run asked for faults the spawned pgcache was built
/// without; warn when it only lacks the forward notice.
async fn fault_support_check(status: &StatusClient, faults_requested: bool) -> Result<()> {
    let supported = status
        .fault_injection()
        .await
        .context("checking /status for fault-injection support")?;
    if supported {
        return Ok(());
    }
    if faults_requested {
        bail!(
            "--cdc-lag-ms / --population-delay-ms need fault hooks, but the spawned pgcache \
             was built without them; rebuild with `cargo build --features fault-injection` \
             (or point --pgcache-bin at a fault-enabled build)"
        );
    }
    tracing::warn!(
        "pgcache built without fault hooks: forwarded reads can't be told from cache \
         serves, so a cache read below an earlier forwarded read (ADR-054) fails the run"
    );
    Ok(())
}

/// The SQL each read uses, resolved once for the active scenario.
struct ReadQueries {
    per_group: String,
    pair: String,
    cross: String,
    full: String,
}

/// What the load tasks did, and the first error one of them returned.
struct LoadTally {
    counts: OpCounts,
    reads: u64,
    task_error: Option<anyhow::Error>,
}

/// Each task's result, and the first error a task returned. A task that was
/// aborted or panicked contributes neither.
async fn tasks_join<T>(
    handles: Vec<JoinHandle<Result<T>>>,
    what: &'static str,
) -> (Vec<T>, Option<anyhow::Error>) {
    let mut results = Vec::new();
    let mut first_error = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(result)) => results.push(result),
            Ok(Err(error)) => {
                first_error.get_or_insert(error.context(what));
            }
            Err(_) => {}
        }
    }
    (results, first_error)
}

/// A launched stack with the scenario provisioned on origin, and what every
/// later phase of the run reads from.
struct StressRun {
    cli: Cli,
    seed: u64,
    scenario: Scenario,
    txn: TxnMix,
    /// Settle/converge budgets, padded by any injected fault delays.
    settle_timeout: Duration,
    converge_timeout: Duration,
    stack: SpawnedPgcache,
    status: StatusClient,
    origin: Client,
    proxy: Client,
    queries: ReadQueries,
    all_groups: Vec<i32>,
}

impl StressRun {
    async fn start(cli: Cli) -> Result<Self> {
        cli_check(&cli)?;
        let seed = cli.seed.unwrap_or_else(rand::random::<u64>);
        let scenario = Scenario::new(cli.scenario, cli.groups, cli.pairs);
        start_log(&cli, seed);
        let txn = TxnMix {
            enabled: cli.txn_reads,
            isolation: cli.txn_isolation,
        };

        let faults = FaultPlan::new(&cli);
        let stack = SpawnedPgcache::launch(SpawnOptions {
            pgcache_bin: cli.pgcache_bin.clone(),
            workers: cli.workers,
            log_level: cli.log_level.clone(),
            ready_timeout: READY_TIMEOUT,
            env: faults.env,
        })
        .await
        .context("launching pgcache stack")?;

        let status = StatusClient::new(stack.status_url.clone());
        fault_support_check(&status, faults.requested).await?;
        let origin = db::connect(&stack.origin_url).await?;
        let proxy = db::connect(&stack.cache_url).await?;

        scenario
            .provision(&origin, cli.rows_per_group)
            .await
            .context("provisioning schema")?;

        let queries = ReadQueries {
            per_group: scenario.per_group_select(),
            pair: scenario.pair_select(),
            cross: scenario.cross_group_select(snapshot::PROBE_DATA_HI),
            full: scenario.full_table_select(),
        };
        let all_groups = scenario.model.all_groups();
        Ok(Self {
            cli,
            seed,
            scenario,
            txn,
            settle_timeout: SETTLE_TIMEOUT + faults.slack,
            converge_timeout: CONVERGE_TIMEOUT + faults.slack,
            stack,
            status,
            origin,
            proxy,
            queries,
            all_groups,
        })
    }

    /// Everything between provisioning and shutdown: warm the reads, drive
    /// the load, verify what it left behind and log the summary.
    async fn phases_run(&self) -> Result<()> {
        let reader = self.reads_warm().await?;
        let (loop_result, mut tally) = self.load_drive(&reader).await;
        let stats = loop_result?;
        let final_rows = self.load_verify(&reader, tally.task_error.take()).await?;
        self.summary_log(&stats, &tally, final_rows).await
    }

    /// Let CDC catch up with the seed, then warm the probe query so the loop
    /// reads cache hits, and connect the per-group reader pool.
    async fn reads_warm(&self) -> Result<snapshot::GroupReader> {
        let seeded = origin_lsn(&self.origin).await?;
        settle(&self.status, seeded, self.settle_timeout)
            .await
            .context("settling after seed")?;
        // Deliberately do NOT warm the per-group queries: they must populate
        // *during* load so their population races the concurrent removals —
        // that race is the bug under test. Warming them would make them cache
        // hits before any write lands and mask it. Only the maintained-in-place
        // probe is warmed.
        snapshot::cross_group_probe(&self.proxy, &self.queries.cross).await?;
        self.status
            .cache_settle(self.settle_timeout)
            .await
            .context("warming probe query")?;

        // Pool connects only now: it prepares the per-group query, which
        // provision created the tables for.
        snapshot::GroupReader::connect(
            &self.stack.cache_url,
            self.cli.snapshot_conns,
            &self.queries.per_group,
        )
        .await
    }

    /// Run the writer and reader tasks under the snapshot loop until the
    /// run's duration elapses or the loop finds a violation.
    async fn load_drive(&self, reader: &snapshot::GroupReader) -> (Result<LoopStats>, LoadTally) {
        let deadline = Instant::now() + Duration::from_secs(self.cli.duration_secs);
        let plan = LoadPlan {
            proxy_url: self.stack.cache_url.clone(),
            scenario: self.scenario.clone(),
            txn: self.txn,
            deadline,
            write_think_ms: self.cli.write_think_ms,
            bump_groups: self.cli.bump_groups,
        };
        let writers: Vec<JoinHandle<Result<OpCounts>>> = (0..self.cli.writers)
            .map(|i| tokio::spawn(writer_task(plan.clone(), self.seed ^ (0x1000 + i as u64))))
            .collect();
        let readers: Vec<JoinHandle<Result<u64>>> = (0..self.cli.readers)
            .map(|i| tokio::spawn(reader_task(plan.clone(), self.seed ^ (0x2000 + i as u64))))
            .collect();

        let loop_result = self.snapshot_loop(reader, deadline).await;
        if loop_result.is_err() {
            writers.iter().for_each(JoinHandle::abort);
            readers.iter().for_each(JoinHandle::abort);
        }

        let (writer_counts, writer_error) = tasks_join(writers, "writer task").await;
        let (reader_reads, reader_error) = tasks_join(readers, "reader task").await;
        let mut counts = OpCounts::default();
        writer_counts
            .into_iter()
            .for_each(|task_counts| counts.merge(task_counts));
        // Task errors only count when the loop succeeded: a loop failure
        // aborts the tasks, so their cancellation errors are expected noise.
        let task_error = match &loop_result {
            Ok(_) => writer_error.or(reader_error),
            Err(_) => None,
        };
        let tally = LoadTally {
            counts,
            reads: reader_reads.into_iter().sum(),
            task_error,
        };
        (loop_result, tally)
    }

    /// Snapshot-and-check until `deadline`, returning what the loop observed
    /// or the first invariant violation.
    async fn snapshot_loop(
        &self,
        reader: &snapshot::GroupReader,
        deadline: Instant,
    ) -> Result<LoopStats> {
        let interval = Duration::from_millis(self.cli.snapshot_interval_ms);
        let pairs = &self.scenario.model.pairs;
        let pair_ids: Vec<i32> = pairs.iter().flat_map(|&(a, b)| [a, b]).collect();
        let mut tracker = MonotonicTracker::new();
        let mut snapshots = 0u64;
        let mut forwarded_reads = 0u64;

        while Instant::now() < deadline {
            // Per-group reads (one query per group, each atomic), fanned across
            // the connection pool: intra-group atomicity and per-group
            // monotonicity.
            let reads = reader.read_tagged(&self.all_groups).await?;
            let forwarded: HashSet<i32> = reads
                .iter()
                .filter(|read| read.forwarded)
                .map(|read| read.group)
                .collect();
            forwarded_reads += forwarded.len() as u64;
            let rows: Vec<_> = reads.into_iter().flat_map(|read| read.rows).collect();
            let group_versions = snapshot::group_versions(&rows);
            let group_versions = match intra_snapshot_reduce(&group_versions) {
                Ok(map) => map,
                Err(violation) => {
                    torn_group_log(&violation, &rows);
                    return violation_fail(violation);
                }
            };
            if let Some(violation) = tracker.observe(&group_versions, &forwarded) {
                return violation_fail(violation);
            }

            // Paired groups read in one atomic query: cross-group frame
            // atomicity.
            let pair_rows =
                snapshot::pair_versions(&self.proxy, &self.queries.pair, &pair_ids).await?;
            let pair_map = match intra_snapshot_reduce(&pair_rows) {
                Ok(map) => map,
                Err(violation) => return violation_fail(violation),
            };
            if let Some(violation) = pair_check(&pair_map, pairs) {
                return violation_fail(violation);
            }

            // Predicated cached query: its result must also be internally
            // atomic.
            let probe = snapshot::cross_group_probe(&self.proxy, &self.queries.cross).await?;
            if let Err(violation) = intra_snapshot_reduce(&probe) {
                return violation_fail(violation);
            }

            snapshots += 1;
            tokio::time::sleep(interval).await;
        }

        Ok(LoopStats {
            snapshots,
            forwarded_reads,
            forward_regressions: tracker.forward_regressions(),
        })
    }

    /// What the load must leave behind: no task error, the in-transaction
    /// serving the isolation level calls for, and a cache equal to origin
    /// once everything drains. Returns the converged row count.
    async fn load_verify(
        &self,
        reader: &snapshot::GroupReader,
        task_error: Option<anyhow::Error>,
    ) -> Result<usize> {
        if let Some(error) = task_error {
            return Err(error);
        }
        if self.txn.enabled {
            txn_metrics_check(&self.stack.metrics_url, self.txn.isolation).await?;
        }
        equality_converge(&EqualityCheck {
            metrics_url: &self.stack.metrics_url,
            status: &self.status,
            origin: &self.origin,
            proxy: &self.proxy,
            reader,
            per_group_sql: &self.queries.per_group,
            full_sql: &self.queries.full,
            all_groups: &self.all_groups,
            settle_timeout: self.settle_timeout,
            converge_timeout: self.converge_timeout,
        })
        .await
    }

    async fn summary_log(
        &self,
        stats: &LoopStats,
        tally: &LoadTally,
        final_rows: usize,
    ) -> Result<()> {
        let http = reqwest::Client::new();
        let body = metrics_body(&http, &self.stack.metrics_url).await?;
        let metric = |name: &str| metrics_lines_sum(&body, name);
        let counts = &tally.counts;
        tracing::info!(
            snapshots = stats.snapshots,
            forwarded_group_reads = stats.forwarded_reads,
            forward_regressions = stats.forward_regressions,
            reads = tally.reads,
            memo_hits = metric("pgcache_cache_memo_hits"),
            memo_captures = metric("pgcache_cache_memo_captures"),
            invalidations = metric("pgcache_cache_invalidations"),
            toast_fallbacks = metric("pgcache_cache_cdc_toast_fallbacks"),
            toast_stale_aborts = metric("pgcache_cache_cdc_toast_stale_aborts"),
            populations = metric("pgcache_cache_population_task_seconds_count"),
            readmissions = metric("pgcache_cache_readmissions"),
            merges_applied = metric("pgcache_cache_merge_applied_total"),
            merge_wait_seconds = metric("pgcache_cache_merge_wait_seconds_sum"),
            writes = counts.total(),
            version_bumps = counts.version_bump,
            cross_group_txns = counts.cross_group_txn,
            pk_updates = counts.pk_update,
            inserts = counts.insert,
            deletes = counts.delete,
            serialization_failures = counts.serialization_failure,
            final_rows,
            "consistency stress run passed"
        );
        Ok(())
    }

    /// Best-effort failure diagnostics: dump pgcache's per-query states and
    /// key gauges and both databases' non-idle backends (with wait events),
    /// so an intermittent stall leaves evidence instead of just an
    /// op-timeout message.
    async fn failure_diagnostics(&self) {
        status_dump(&self.stack.metrics_url).await;
        gauges_dump(&self.stack.metrics_url).await;
        backends_dump("origin", &self.stack.origin_url).await;
        backends_dump("cache-db", &self.stack.cache_db_url).await;
    }

    /// Dump the diagnostics, stop the stack and fail the run with `error`.
    async fn failure_finish(self, error: anyhow::Error) -> Result<()> {
        self.failure_diagnostics().await;
        db::teardown_begin();
        self.stack.shutdown().await;
        Err(error)
    }
}

/// Forensics: the torn group's full served rows identify which rows are
/// stale (e.g. a pk_update predecessor frozen at an old version next to its
/// successor).
fn torn_group_log(violation: &Violation, rows: &[snapshot::ItemRow]) {
    if let Violation::Intra { group, .. } = violation {
        let torn: Vec<_> = rows.iter().filter(|row| row.1 == *group).collect();
        tracing::error!(
            ?torn,
            "torn group served rows (id, group_id, version, data, payload_len)"
        );
    }
}

/// What the snapshot loop observed, for the run summary.
struct LoopStats {
    snapshots: u64,
    /// Per-group reads pgcache forwarded to origin.
    forwarded_reads: u64,
    /// Cache-served reads below an earlier forwarded read (ADR-054).
    forward_regressions: u64,
}

/// Log the violation and fail the run.
fn violation_fail<T>(violation: Violation) -> Result<T> {
    tracing::error!(%violation, "consistency violation in served view");
    bail!("consistency violation: {violation}");
}

/// Everything the final cache-vs-origin check needs.
struct EqualityCheck<'a> {
    metrics_url: &'a str,
    status: &'a StatusClient,
    origin: &'a Client,
    proxy: &'a Client,
    reader: &'a snapshot::GroupReader,
    per_group_sql: &'a str,
    full_sql: &'a str,
    all_groups: &'a [i32],
    /// Settle/converge budgets, padded by any injected fault delays.
    settle_timeout: Duration,
    converge_timeout: Duration,
}

/// Poll the final cache-vs-origin equality until it converges or the
/// converge budget elapses. Each round first drains everything that can
/// legitimately lag — the CDC watermark, in-flight populations, and the writer
/// channel queues — so a surviving mismatch is a genuine, persistent divergence
/// (a ghost row or lost update), not transient catch-up. Returns the converged
/// row count.
async fn equality_converge(c: &EqualityCheck<'_>) -> Result<usize> {
    let http = reqwest::Client::new();
    let deadline = Instant::now() + c.converge_timeout;
    loop {
        // Progress-based: the run can legitimately bank a deep backlog
        // (cross-frame batching drains it in bulk after load stops), so only
        // a STALLED watermark is a failure — not a long healthy drain.
        settle_while_progressing(c.status, origin_lsn(c.origin).await?, c.settle_timeout)
            .await
            .context("final CDC settle")?;
        c.status
            .cache_settle(c.settle_timeout)
            .await
            .context("final cache settle")?;
        writer_queues_drain(&http, c.metrics_url, c.settle_timeout)
            .await
            .context("final writer-queue drain")?;

        let cache_pg = c.reader.read(c.all_groups).await?;
        let origin_pg = snapshot::per_group_rows(c.origin, c.per_group_sql, c.all_groups).await?;
        let cache_ft = snapshot::full_table(c.proxy, c.full_sql).await?;
        let origin_ft = snapshot::full_table(c.origin, c.full_sql).await?;

        let per_group = snapshot::equality_diff(&cache_pg, &origin_pg);
        let full_table = snapshot::equality_diff(&cache_ft, &origin_ft);
        if per_group.is_none() && full_table.is_none() {
            return Ok(cache_ft.len());
        }
        if Instant::now() >= deadline {
            bail!(
                "final cache/origin mismatch persisted for {:?} after settle + \
                 queue drain (transient lag would have converged; a persistent divergence is a \
                 real consistency bug)\n  per-group: {}\n  full-table: {}",
                c.converge_timeout,
                per_group.as_deref().unwrap_or("ok"),
                full_table.as_deref().unwrap_or("ok"),
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The in-transaction serving expectation for the configured isolation level
/// (PGC-387): READ COMMITTED must have served in-block reads from cache;
/// stricter levels must have served none and forwarded on isolation.
async fn txn_metrics_check(metrics_url: &str, isolation: TxnIsolation) -> Result<()> {
    let http = reqwest::Client::new();
    let served = metric_sum(&http, metrics_url, "pgcache_txn_served").await?;
    let strict = metric_sum(
        &http,
        metrics_url,
        "pgcache_txn_forwards{reason=\"isolation_strict\"}",
    )
    .await?;
    let pending = metric_sum(
        &http,
        metrics_url,
        "pgcache_txn_forwards{reason=\"pending_write\"}",
    )
    .await?;
    let unknown = metric_sum(
        &http,
        metrics_url,
        "pgcache_txn_forwards{reason=\"isolation_unknown\"}",
    )
    .await?;
    let failed = metric_sum(
        &http,
        metrics_url,
        "pgcache_txn_forwards{reason=\"failed\"}",
    )
    .await?;
    let hits = metric_sum(&http, metrics_url, "pgcache_queries_cache_hit").await?;
    let misses = metric_sum(&http, metrics_url, "pgcache_queries_cache_miss").await?;
    tracing::info!(
        cache_hits = hits,
        cache_misses = misses,
        served,
        forwarded_isolation_strict = strict,
        forwarded_isolation_unknown = unknown,
        forwarded_failed = failed,
        forwarded_pending_write = pending,
        "in-transaction serving metrics"
    );
    // Served counts depend on the run's hit rate (low under the harness's write
    // churn), so READ COMMITTED asserts the gate's decisions, not a hit quota.
    match isolation {
        TxnIsolation::ReadCommitted => {
            if strict > 0.0 {
                bail!("--txn-reads at READ COMMITTED forwarded {strict} reads as isolation-strict");
            }
            if pending <= 0.0 {
                bail!("--txn-reads at READ COMMITTED never forwarded an own-write read");
            }
        }
        TxnIsolation::RepeatableRead => {
            if served > 0.0 {
                bail!(
                    "--txn-reads at {isolation:?} served {served} in-transaction reads from cache"
                );
            }
            if strict <= 0.0 {
                bail!("--txn-reads at {isolation:?} recorded no isolation-strict forwards");
            }
        }
    }
    Ok(())
}

/// Block until the writer's query/CDC/internal channel queues are all empty, so
/// the final comparison doesn't race work the writer has accepted but not yet
/// applied. These depths are only on `/metrics`, not `/status`.
async fn writer_queues_drain(
    http: &reqwest::Client,
    metrics_url: &str,
    timeout: Duration,
) -> Result<()> {
    poll_until(timeout, Duration::from_millis(50), || async {
        let depth = writer_queue_depth(http, metrics_url).await?;
        if depth <= 0.0 {
            Ok(ControlFlow::Break(()))
        } else {
            Ok(ControlFlow::Continue(format!(
                "writer queues not drained (depth {depth})"
            )))
        }
    })
    .await
}

/// Best-effort GET for diagnostics: `None` on any failure.
async fn body_fetch(url: &str) -> Option<String> {
    reqwest::get(url).await.ok()?.text().await.ok()
}

/// Per-query states: which fingerprints are non-Ready (and might hold parked
/// coalesce waiters).
async fn status_dump(metrics_url: &str) {
    if let Some(body) = body_fetch(&metrics_url.replace("/metrics", "/status")).await {
        let head: String = body.chars().take(4000).collect();
        tracing::error!("diagnostics /status: {head}");
    }
}

const DIAGNOSTIC_GAUGES: [&str; 6] = [
    "pgcache_cache_writer_cdc_queue",
    "pgcache_cdc_applied_lsn",
    "pgcache_cdc_received_lsn",
    "pgcache_cache_queries_loading",
    "pgcache_cache_coalesce_waiting",
    "pgcache_connections_active",
];

async fn gauges_dump(metrics_url: &str) {
    let Some(body) = body_fetch(metrics_url).await else {
        return;
    };
    let gauge_lines = body
        .lines()
        .filter(|line| DIAGNOSTIC_GAUGES.iter().any(|name| line.starts_with(name)));
    for line in gauge_lines {
        tracing::error!("diagnostics: {line}");
    }
}

const ACTIVE_BACKENDS_SQL: &str = "select pid::text, coalesce(state,'-'), \
     coalesce(wait_event_type,'-') || '/' || coalesce(wait_event,'-'), \
     coalesce(round(extract(epoch from now()-query_start))::text,'-'), \
     left(coalesce(query,''),120) \
     from pg_stat_activity \
     where state <> 'idle' and pid <> pg_backend_pid()";

/// One database's non-idle backends, with their wait events.
async fn backends_dump(label: &str, url: &str) {
    let Ok(client) = db::connect(url).await else {
        return;
    };
    let Ok(rows) = client.query(ACTIVE_BACKENDS_SQL, &[]).await else {
        return;
    };
    for row in rows {
        let (pid, state, wait, dur, q): (String, String, String, String, String) =
            (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4));
        tracing::error!(
            "diagnostics {label}: pid={pid} state={state} wait={wait} dur={dur}s q={q}"
        );
    }
}

/// Sum of the three writer channel-queue gauges scraped from `/metrics`.
async fn writer_queue_depth(http: &reqwest::Client, metrics_url: &str) -> Result<f64> {
    const NAMES: [&str; 3] = [
        "pgcache_cache_writer_query_queue",
        "pgcache_cache_writer_cdc_queue",
        "pgcache_cache_writer_internal_queue",
    ];
    let body = metrics_body(http, metrics_url).await?;
    Ok(NAMES
        .iter()
        .map(|name| metrics_lines_sum(&body, name))
        .sum())
}

async fn metrics_body(http: &reqwest::Client, metrics_url: &str) -> Result<String> {
    http.get(metrics_url)
        .send()
        .await
        .context("GET /metrics")?
        .error_for_status()
        .context("/metrics status")?
        .text()
        .await
        .context("/metrics body")
}

/// Sum of every sample of `name` (a bare name matches all its label sets; a
/// name with labels matches that series only).
async fn metric_sum(http: &reqwest::Client, metrics_url: &str, name: &str) -> Result<f64> {
    let body = metrics_body(http, metrics_url).await?;
    Ok(metrics_lines_sum(&body, name))
}

fn metrics_lines_sum(body: &str, name: &str) -> f64 {
    body.lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| sample_value(line, name))
        .fold(0.0, |sum, value| sum + value)
}

/// The value of `line` when it is a sample of `name`: the name must be
/// followed by its label set or by the value, so a longer metric name that
/// starts with `name` does not match.
fn sample_value(line: &str, name: &str) -> Option<f64> {
    let rest = line.strip_prefix(name)?;
    if !matches!(rest.chars().next(), Some(' ') | Some('{')) {
        return None;
    }
    let value = rest.rsplit(' ').next()?;
    value.trim().parse::<f64>().ok()
}

async fn origin_lsn(client: &Client) -> Result<u64> {
    let row = client
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await
        .context("reading origin LSN")?;
    lsn_parse(row.get(0))
}
