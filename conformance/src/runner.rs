//! Top-level orchestration: resolve the pgcache source, load fixtures,
//! parse `.slt` suites, and drive the per-statement
//! compare/route/cdc/log checks.
//!
//! Origin is the oracle. Inlined sqllogictest expectations are ignored;
//! every statement's behavior is defined by origin and pgcache is
//! required to match it, route as annotated, and log no swallowed error.

use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use sqllogictest::{DefaultColumnType, QueryExpect, Record, SortMode, parse_file};
use tokio::time::{Instant, sleep};

use crate::annotation::{self, Routing};
use crate::cdc_settling;
use crate::cli::{CacheSource, Cli};
use crate::compare::{SortStrategy, results_match};
use crate::drivers::{RunOutcome, SqlDriver};
use crate::fixtures;
use crate::log_tail::LogTailer;
use crate::report::{Bucket, Outcome, Report};
use crate::routing_check::assert_routing;
use crate::spawn::{SpawnOptions, SpawnedPgcache};
use crate::status_client::{StatusClient, StatusSnapshot};

/// The endpoints a run targets, regardless of how they were obtained.
struct ResolvedEndpoints {
    origin_url: String,
    cache_url: String,
    status_url: String,
    logs_file: Option<PathBuf>,
    publication: Option<String>,
}

pub async fn run(cli: Cli) -> Result<()> {
    let (endpoints, spawned) = endpoints_resolve(&cli).await?;

    let origin = SqlDriver::connect(&endpoints.origin_url, "origin").await?;
    let pgcache = SqlDriver::connect(&endpoints.cache_url, "pgcache").await?;
    origin.ping().await?;
    pgcache.ping().await?;
    tracing::info!("preflight ok: origin and pgcache reachable");

    fixtures_load(&origin).await?;

    let status = StatusClient::new(endpoints.status_url);
    let log_tailer = log_tailer_open(endpoints.logs_file.as_deref())?;
    let cdc_timeout = Duration::from_secs(cli.cdc_timeout_secs);
    if endpoints.publication.is_some() {
        fixture_load_settle(&origin, &status, cdc_timeout).await?;
    }

    let mut runner = Runner {
        origin,
        pgcache,
        status,
        log_tailer,
        cdc_timeout,
        report: Report::new(),
        unhealthy_streak: 0,
        suite: String::new(),
        routing: Routing::Any,
        pending_lsn: None,
    };
    // No `--tests` → run every bundled suite.
    let tests_path = cli
        .tests
        .clone()
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("suites"));
    runner.suites_run(&tests_path).await?;

    let report = &runner.report;
    println!("{}", report.summary());
    if let Some(path) = &cli.junit {
        report.junit_write(path)?;
        tracing::info!(path = %path.display(), "wrote JUnit XML");
    }

    if let Some(stack) = spawned {
        stack.shutdown().await;
    }

    if report.failed() {
        bail!(
            "conformance failed: {} of {} statements",
            report.failures(),
            report.total()
        );
    }
    Ok(())
}

/// The endpoints to run against, and the ephemeral stack behind them when
/// this run launched one.
async fn endpoints_resolve(cli: &Cli) -> Result<(ResolvedEndpoints, Option<SpawnedPgcache>)> {
    match cli.cache_source()? {
        CacheSource::External {
            origin_url,
            cache_url,
            status_url,
            logs_file,
            ..
        } => Ok((
            ResolvedEndpoints {
                origin_url,
                cache_url,
                status_url,
                logs_file,
                publication: cli.publication.clone(),
            },
            None,
        )),
        CacheSource::Ephemeral => {
            let stack = stack_launch(cli).await?;
            let endpoints = ResolvedEndpoints {
                origin_url: stack.origin_url.clone(),
                cache_url: stack.cache_url.clone(),
                status_url: stack.status_url.clone(),
                logs_file: Some(stack.logs_file.clone()),
                publication: Some(stack.publication.clone()),
            };
            Ok((endpoints, Some(stack)))
        }
    }
}

async fn stack_launch(cli: &Cli) -> Result<SpawnedPgcache> {
    let stack = SpawnedPgcache::launch(SpawnOptions {
        pgcache_bin: cli.pgcache_bin.clone(),
        workers: cli.pgcache_workers,
        log_level: cli.pgcache_log_level.clone(),
        ready_timeout: Duration::from_secs(cli.spawn_timeout_secs),
        env: Vec::new(),
    })
    .await
    .context("launching ephemeral pgcache")?;
    tracing::info!(
        origin = %stack.origin_url,
        cache = %stack.cache_url,
        status = %stack.status_url,
        logs = %stack.logs_file.display(),
        "ephemeral stack ready"
    );
    Ok(stack)
}

async fn fixtures_load(origin: &SqlDriver) -> Result<()> {
    let client = origin.client();
    fixtures::onek_load(client)
        .await
        .context("loading onek fixture")?;
    fixtures::test_setup_load(client)
        .await
        .context("loading test_setup shared environment")?;
    fixtures::join_tables_load(client)
        .await
        .context("loading join fixtures")?;
    fixtures::select_tables_load(client)
        .await
        .context("loading select fixtures")?;
    fixtures::aggregates_tables_load(client)
        .await
        .context("loading aggregate fixtures")?;
    fixtures::subselect_tables_load(client)
        .await
        .context("loading subselect fixtures")?;
    fixtures::window_tables_load(client)
        .await
        .context("loading window fixtures")?;
    fixtures::with_tables_load(client)
        .await
        .context("loading with fixtures")?;
    fixtures::case_tables_load(client)
        .await
        .context("loading case fixtures")?;
    Ok(())
}

fn log_tailer_open(logs_file: Option<&Path>) -> Result<Option<LogTailer>> {
    match logs_file {
        Some(path) => Ok(Some(LogTailer::open(path)?)),
        None => {
            tracing::info!("no log source; swallowed-error detection (PGC-102 check) is disabled");
            Ok(None)
        }
    }
}

/// Let pgcache's stream pass the fixture load before the first query, so
/// no registration races it. Only meaningful when replication is wired up
/// (publication given).
async fn fixture_load_settle(
    origin: &SqlDriver,
    status: &StatusClient,
    cdc_timeout: Duration,
) -> Result<()> {
    let target = origin
        .current_wal_lsn()
        .await
        .context("WAL LSN after fixture load")?;
    cdc_settling::settle(status, target, cdc_timeout)
        .await
        .context("waiting for pgcache's stream to pass the fixture load")?;
    tracing::info!("pgcache's stream passed the fixture load");
    Ok(())
}

fn suite_files(path: &Path) -> Result<Vec<PathBuf>> {
    let meta = std::fs::metadata(path).with_context(|| format!("stat {}", path.display()))?;
    if meta.is_file() {
        return Ok(vec![path.to_path_buf()]);
    }
    let mut files: Vec<PathBuf> = std::fs::read_dir(path)
        .with_context(|| format!("read dir {}", path.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "slt"))
        .collect();
    files.sort();
    Ok(files)
}

/// Consecutive cache-health failures (status unreachable, CDC- or
/// cache-settle timeout) before the run aborts. A pass or a plain
/// result/routing diff on a reachable cache resets the streak, so a
/// failing-but-up cache never trips this.
const UNHEALTHY_ABORT_THRESHOLD: u32 = 3;

/// Backoff between asserted-run retries while waiting for a `cached`
/// query's deferred registration/population to land (PGC-148).
const ROUTING_RETRY_BACKOFF: Duration = Duration::from_millis(50);

/// Count one more consecutive unhealthy query. Trips the breaker once
/// the cache has been unavailable for `UNHEALTHY_ABORT_THRESHOLD`
/// queries in a row: records a single `CacheUnavailable` marker and
/// signals the run to abort (so it still gets a summary + JUnit + clean
/// pgcache shutdown, rather than a raw `?` bail or per-query spinning).
fn breaker_bump(streak: &mut u32, report: &mut Report, suite: &str) -> ControlFlow<()> {
    *streak += 1;
    if *streak < UNHEALTHY_ABORT_THRESHOLD {
        return ControlFlow::Continue(());
    }
    report.record(Outcome {
        suite: suite.to_string(),
        statement: format!("<circuit breaker after {streak} unhealthy queries>"),
        bucket: Some(Bucket::CacheUnavailable),
        detail: "cache subsystem persistently unavailable; run aborted".to_string(),
    });
    ControlFlow::Break(())
}

/// Why a query ended without a verdict.
enum QueryStop {
    /// The cache was unhealthy for this query and an outcome is already
    /// recorded: `Break` aborts the run, `Continue` moves to the next
    /// record.
    Unhealthy(ControlFlow<()>),
    Failed(anyhow::Error),
}

impl From<anyhow::Error> for QueryStop {
    fn from(error: anyhow::Error) -> Self {
        Self::Failed(error)
    }
}

/// One execution of a query through pgcache with the `/status` snapshot
/// taken right after it.
struct HitAttempt {
    actual: RunOutcome,
    after: StatusSnapshot,
}

/// The two engines, the cache's status and log sources, and the state a
/// run carries from record to record.
struct Runner {
    origin: SqlDriver,
    pgcache: SqlDriver,
    status: StatusClient,
    log_tailer: Option<LogTailer>,
    cdc_timeout: Duration,
    report: Report,
    unhealthy_streak: u32,
    suite: String,
    routing: Routing,
    /// LSN captured after the last mutation; the next query must settle to
    /// it before pgcache is queried.
    pending_lsn: Option<u64>,
}

impl Runner {
    async fn suites_run(&mut self, tests_path: &Path) -> Result<()> {
        for file in suite_files(tests_path)? {
            let control = self
                .suite_run(&file)
                .await
                .with_context(|| format!("running suite {}", file.display()))?;
            if control.is_break() {
                tracing::error!(
                    "aborting remaining suites: cache subsystem persistently unavailable"
                );
                break;
            }
        }
        Ok(())
    }

    async fn suite_run(&mut self, file: &Path) -> Result<ControlFlow<()>> {
        let records: Vec<Record<DefaultColumnType>> =
            parse_file(file).with_context(|| format!("parsing {}", file.display()))?;
        self.suite = file
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("unknown")
            .to_string();
        self.routing = Routing::Any;
        self.pending_lsn = None;

        for record in records {
            if matches!(record, Record::Halt { .. }) {
                break;
            }
            if self.record_run(record).await?.is_break() {
                return Ok(ControlFlow::Break(()));
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    async fn record_run(&mut self, record: Record<DefaultColumnType>) -> Result<ControlFlow<()>> {
        match record {
            Record::Comment(lines) => {
                self.routing = annotation::scan(lines.iter().map(String::as_str))
                    .with_context(|| format!("in {}", self.suite))?;
            }
            Record::Statement { sql, .. } => self.statement_run(&sql).await?,
            Record::Query { sql, expected, .. } => return self.query_run(&sql, &expected).await,
            _ => {}
        }
        Ok(ControlFlow::Continue(()))
    }

    async fn statement_run(&mut self, sql: &str) -> Result<()> {
        let origin_outcome = self.origin.run(sql).await;
        let pgcache_outcome = self.pgcache.run(sql).await;
        let (bucket, detail) = compare_statement(&origin_outcome, &pgcache_outcome);
        self.outcome_record(sql, bucket, detail);
        // A DDL/DML statement produces WAL the next query depends on;
        // settle to here before reading through pgcache.
        self.pending_lsn = Some(
            self.origin
                .current_wal_lsn()
                .await
                .context("capturing WAL LSN after a statement")?,
        );
        self.routing = Routing::Any;
        Ok(())
    }

    async fn query_run(
        &mut self,
        sql: &str,
        expected: &QueryExpect<DefaultColumnType>,
    ) -> Result<ControlFlow<()>> {
        let checked = self.query_check(sql, expected).await;
        self.routing = Routing::Any;
        match checked {
            Ok(control) | Err(QueryStop::Unhealthy(control)) => Ok(control),
            Err(QueryStop::Failed(error)) => Err(error),
        }
    }

    async fn query_check(
        &mut self,
        sql: &str,
        expected: &QueryExpect<DefaultColumnType>,
    ) -> Result<ControlFlow<()>, QueryStop> {
        self.pending_settle(sql).await?;
        let oracle = self.origin.run(sql).await;

        let before = self.snapshot_take("before", sql).await?;
        if let Some(tailer) = self.log_tailer.as_mut() {
            tailer.mark()?;
        }
        // First execution registers/populates the query; population is
        // async, so wait for it to settle before the cache-hit attempt —
        // otherwise a cached query races a cold-start populate and looks
        // like a routing miss.
        let _ = self.pgcache.run(sql).await;
        let settle_failed = self.status.cache_settle(self.cdc_timeout).await.is_err();
        if settle_failed {
            tracing::warn!("cache did not settle before hit attempt");
        }
        let first = self.hit_attempt("after", sql).await?;
        let attempt = self.cached_hit_await(sql, &before, first).await?;

        let strategy = sort_strategy(sql, expected);
        let offending_log = match self.log_tailer.as_mut() {
            Some(tailer) => tailer.offending_since_mark()?,
            None => Vec::new(),
        };
        let (bucket, detail) = evaluate_query(&QueryEvidence {
            oracle: &oracle,
            actual: &attempt.actual,
            strategy,
            routing: self.routing,
            before: &before,
            after: &attempt.after,
            offending_log: &offending_log,
        });
        self.outcome_record(sql, bucket, detail);
        Ok(self.health_record(settle_failed))
    }

    /// Wait for the cache to pass the last mutation. A timeout is recorded
    /// as this query's outcome and counts against the cache's health.
    async fn pending_settle(&mut self, sql: &str) -> Result<(), QueryStop> {
        let Some(target) = self.pending_lsn.take() else {
            return Ok(());
        };
        let Err(error) = cdc_settling::settle(&self.status, target, self.cdc_timeout).await else {
            return Ok(());
        };
        self.outcome_record(sql, Some(Bucket::CdcTimeout), error.to_string());
        Err(QueryStop::Unhealthy(self.breaker_bump()))
    }

    /// A `/status` snapshot, or a recorded `CacheUnavailable` outcome plus
    /// the breaker's verdict when the cache is unreachable.
    ///
    /// `/status` must be reachable to verify routing and to gate the
    /// cache-hit attempt on population. Persistent unreachability is the
    /// dead / restart-looping-cache signal the breaker trips on, instead
    /// of `?`-bailing the whole run past the summary and JUnit output.
    async fn snapshot_take(&mut self, when: &str, sql: &str) -> Result<StatusSnapshot, QueryStop> {
        match self.status.snapshot().await {
            Ok(snapshot) => Ok(snapshot),
            Err(error) => {
                self.outcome_record(
                    sql,
                    Some(Bucket::CacheUnavailable),
                    format!("status {when}: {error:#}"),
                );
                Err(QueryStop::Unhealthy(self.breaker_bump()))
            }
        }
    }

    async fn hit_attempt(&mut self, when: &str, sql: &str) -> Result<HitAttempt, QueryStop> {
        let actual = self.pgcache.run(sql).await;
        let after = self.snapshot_take(when, sql).await?;
        Ok(HitAttempt { actual, after })
    }

    /// `cache_settle` only sees registered queries, so a just-seen `cached`
    /// query whose registration hasn't reached the writer yet looks
    /// "settled" and the asserted run races population (PGC-148). Re-run
    /// until the asserted hit lands, bounded by the timeout; normally the
    /// first run already hit so this never loops.
    async fn cached_hit_await(
        &mut self,
        sql: &str,
        before: &StatusSnapshot,
        first: HitAttempt,
    ) -> Result<HitAttempt, QueryStop> {
        let mut attempt = first;
        if self.routing != Routing::Cached {
            return Ok(attempt);
        }
        let deadline = Instant::now() + self.cdc_timeout;
        while assert_routing(self.routing, before, &attempt.after).is_err()
            && Instant::now() < deadline
        {
            sleep(ROUTING_RETRY_BACKOFF).await;
            // A cache that goes unreachable mid-retry feeds the health
            // breaker here, rather than reaching the streak reset on a
            // stale `after`.
            attempt = self.hit_attempt("retry", sql).await?;
        }
        Ok(attempt)
    }

    /// A timed-out cache-settle (cache reachable but a query stuck
    /// mid-population, e.g. a restart-looping writer) is a health signal
    /// even if the result happened to match. A reachable cache that merely
    /// produced a wrong/forwarded result is not — resetting the streak
    /// keeps genuine diffs from masquerading as unavailability.
    fn health_record(&mut self, settle_failed: bool) -> ControlFlow<()> {
        if settle_failed {
            return self.breaker_bump();
        }
        self.unhealthy_streak = 0;
        ControlFlow::Continue(())
    }

    fn breaker_bump(&mut self) -> ControlFlow<()> {
        breaker_bump(&mut self.unhealthy_streak, &mut self.report, &self.suite)
    }

    fn outcome_record(&mut self, sql: &str, bucket: Option<Bucket>, detail: String) {
        self.report.record(Outcome {
            suite: self.suite.clone(),
            statement: sql.to_string(),
            bucket,
            detail,
        });
    }
}

/// Compare a non-result statement (DDL/DML) across the two engines.
/// Compare origin (oracle) vs pgcache outcomes. `Ok(())` = match;
/// `Err(detail)` = a result-diff. `strategy` applies only when both
/// sides returned a result set.
fn outcomes_compare(o: &RunOutcome, c: &RunOutcome, strategy: SortStrategy) -> Result<(), String> {
    match (o, c) {
        (RunOutcome::Error(a), RunOutcome::Error(b)) if a == b => Ok(()),
        (RunOutcome::Error(a), RunOutcome::Error(b)) => {
            Err(format!("error mismatch: origin {a}, pgcache {b}"))
        }
        (RunOutcome::Error(a), _) => Err(format!("origin errored ({a}); pgcache did not")),
        (_, RunOutcome::Error(b)) => Err(format!("pgcache errored ({b}); origin did not")),
        (RunOutcome::Query(o), RunOutcome::Query(c)) => results_match(o, c, strategy),
        (RunOutcome::Statement { .. }, RunOutcome::Statement { .. }) => Ok(()),
        _ => Err("origin/pgcache returned different result kinds".to_string()),
    }
}

fn compare_statement(o: &RunOutcome, c: &RunOutcome) -> (Option<Bucket>, String) {
    match outcomes_compare(o, c, SortStrategy::Rows) {
        Ok(()) => (None, "ok".to_string()),
        Err(detail) => (Some(Bucket::ResultDiff), detail),
    }
}

/// What one query's verdict is decided from.
struct QueryEvidence<'a> {
    oracle: &'a RunOutcome,
    actual: &'a RunOutcome,
    strategy: SortStrategy,
    routing: Routing,
    before: &'a StatusSnapshot,
    after: &'a StatusSnapshot,
    offending_log: &'a [String],
}

/// Evaluate a query: result diff (vs origin), swallowed log error, then
/// routing. A swallowed error fails even when the result matched — the
/// PGC-102 case.
fn evaluate_query(evidence: &QueryEvidence<'_>) -> (Option<Bucket>, String) {
    let result = outcomes_compare(evidence.oracle, evidence.actual, evidence.strategy);
    if let Err(detail) = result {
        return (Some(Bucket::ResultDiff), detail);
    }

    if !evidence.offending_log.is_empty() {
        return (
            Some(Bucket::SwallowedError),
            format!(
                "result matched origin but pgcache logged: {}",
                evidence.offending_log.join(" | ")
            ),
        );
    }

    if let Err(error) = assert_routing(evidence.routing, evidence.before, evidence.after) {
        return (Some(Bucket::RoutingMismatch), error.to_string());
    }

    (None, "ok".to_string())
}

/// Pick the comparison strategy. Honor an explicit sqllogictest sort
/// mode; otherwise a query with `ORDER BY` is compared row-wise and one
/// without falls back to a sorted multiset (hash-mode equivalent).
fn sort_strategy(sql: &str, expected: &QueryExpect<DefaultColumnType>) -> SortStrategy {
    let sort_mode = match expected {
        QueryExpect::Results { sort_mode, .. } => *sort_mode,
        QueryExpect::Error(_) => None,
    };
    match sort_mode {
        Some(SortMode::RowSort) => SortStrategy::Rows,
        Some(SortMode::ValueSort) => SortStrategy::Values,
        Some(SortMode::NoSort) => SortStrategy::None,
        _ => {
            if sql.to_lowercase().contains("order by") {
                SortStrategy::None
            } else {
                SortStrategy::Rows
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_breaker_trips_only_after_threshold() {
        let mut report = Report::new();
        let mut streak = 0u32;
        for _ in 0..UNHEALTHY_ABORT_THRESHOLD - 1 {
            assert!(breaker_bump(&mut streak, &mut report, "s").is_continue());
        }
        assert_eq!(report.total(), 0, "no marker recorded before the threshold");

        assert!(breaker_bump(&mut streak, &mut report, "s").is_break());
        assert_eq!(streak, UNHEALTHY_ABORT_THRESHOLD);
        assert_eq!(report.failures(), 1, "one CacheUnavailable marker on trip");
    }
}
