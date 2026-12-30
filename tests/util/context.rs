use std::io::Error;
use std::time::{Duration, Instant};

use postgres_types::ToSql;
use tokio_postgres::{Client, Config, NoTls, Row, SimpleQueryMessage, Statement, ToStatement};

use super::assertions::result_rows;
use super::http::http_get;

use super::metrics::MetricsSnapshot;
use super::process::{
    PgCacheProcess, TempDBs, connect_pgcache, connect_pgcache_allowlist, connect_pgcache_args,
    connect_pgcache_clock, connect_pgcache_fault, connect_pgcache_fault_args,
    connect_pgcache_fault_policy, connect_pgcache_pinned, connect_pgcache_pinned_fault,
    connect_pgcache_pinned_small_cache, connect_pgcache_small_cache, start_databases,
    test_db_connect,
};

/// Test context combining all resources needed for integration tests.
/// Fields are ordered for correct drop sequence: drop clients first
/// (closing connections and allowing spawned tasks to exit), then kill
/// pgcache, and finally tear down temp databases.
pub(crate) struct TestContext {
    pub cache: Client,     // connected through pgcache proxy
    pub origin: Client,    // direct connection to origin database
    pub cache_port: u16,   // port pgcache proxy is listening on
    pub metrics_port: u16, // port for HTTP metrics endpoint
    pub pgcache: PgCacheProcess,
    pub dbs: TempDBs,
}

/// A CDC stage a settle waits on.
#[derive(Clone, Copy)]
enum CdcStage {
    /// Decoded: the receive watermark has reached the target.
    Decode,
    /// Applied: the settled watermark has reached the target.
    Apply,
}

impl CdcStage {
    fn name(self) -> &'static str {
        match self {
            Self::Decode => "decode",
            Self::Apply => "apply",
        }
    }

    fn watermark(self, cdc: &CdcStatusSnapshot) -> u64 {
        match self {
            Self::Decode => cdc.received,
            Self::Apply => cdc.settled,
        }
    }

    /// The watermarks a timeout message reports for this stage.
    fn progress(self, cdc: &CdcStatusSnapshot) -> String {
        match self {
            Self::Decode => format!("received={}", cdc.received),
            Self::Apply => format!(
                "settled={} applied={} received={}",
                cdc.settled, cdc.applied, cdc.received
            ),
        }
    }
}

/// Whether a walsender on origin reports waiting for WAL while short of the
/// position `$1`.
const WALSENDER_ASLEEP: &str = "SELECT EXISTS (\
     SELECT FROM pg_stat_replication r JOIN pg_stat_activity a USING (pid) \
     WHERE a.wait_event = 'WalSenderWaitForWal' AND r.sent_lsn < $1::text::pg_lsn)";

/// The CDC watermarks read from `/status`.
struct CdcStatusSnapshot {
    /// `last_received_lsn`: the receive/liveness watermark (keepalive-advanced).
    received: u64,
    /// `last_applied_lsn`: the commit-only apply watermark.
    applied: u64,
    /// `settled_lsn`: every origin transaction committing at or below it is
    /// either applied to the cache or produced no decodable output.
    settled: u64,
    /// `startup_lsn`: origin's position after the writer's startup loads;
    /// cacheable reads forward until `settled` reaches it.
    startup: u64,
}

/// Wait until the proxy serves cacheable reads: the writer has published its
/// startup position and the stream has settled past it. `/status` answers
/// 503 until the writer is up, so that is waited through too.
pub(crate) async fn cdc_startup_wait(metrics_port: u16) -> Result<(), Error> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok((200, body)) = http_get(metrics_port, "/status").await
            && let Ok(cdc) = cdc_snapshot_parse(&body)
            && cdc.startup != u64::MAX
            && cdc.settled >= cdc.startup
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(Error::other(
                "the stream never settled past the writer's startup position",
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn cdc_snapshot_parse(body: &str) -> Result<CdcStatusSnapshot, Error> {
    let json: serde_json::Value = serde_json::from_str(body).map_err(Error::other)?;
    let cdc = json
        .get("cdc")
        .ok_or_else(|| Error::other("status body missing cdc block"))?;
    let lsn = |field: &str| {
        cdc.get(field)
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| Error::other(format!("cdc.{field} missing or not a u64")))
    };
    Ok(CdcStatusSnapshot {
        received: lsn("last_received_lsn")?,
        applied: lsn("last_applied_lsn")?,
        settled: lsn("settled_lsn")?,
        startup: lsn("startup_lsn")?,
    })
}

/// What a `connect_pgcache_*` call yields: the spawned proxy, its listen
/// and metrics ports, and a client connected through it.
type ConnectedPgCache = (PgCacheProcess, u16, u16, Client);

impl TestContext {
    pub(crate) async fn setup() -> Result<Self, Error> {
        let (dbs, origin) = start_databases().await?;
        let connected = connect_pgcache(&dbs).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// Set up a test context whose `before_start` closure runs against origin
    /// before pgcache spawns, for state pgcache must see at startup (a role's
    /// default settings, tables a pinned query needs).
    pub(crate) async fn setup_before_start<F, Fut>(before_start: F) -> Result<Self, Error>
    where
        F: FnOnce(Client) -> Fut,
        Fut: std::future::Future<Output = Result<Client, Error>>,
    {
        Self::setup_before_start_with_args(before_start, &[]).await
    }

    /// Read `sql` until it is served from cache. A role's first read of a
    /// relation after a verdict gap (a pinned query it never registered, a
    /// DDL its verdict predates) forwards while the writer looks the
    /// privilege verdicts up (PGC-463); the reads after serve.
    pub(crate) async fn verdict_warm(&mut self, sql: &str) -> Result<(), Error> {
        for _ in 0..40 {
            let before = self.metrics().await?;
            self.simple_query(sql).await?;
            let after = self.metrics_after_outcomes(&before, 1).await?;
            if after.queries_cache_hit > before.queries_cache_hit {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(Error::other(format!("`{sql}` never served from cache")))
    }

    /// A fresh direct connection to origin: a session started now, with the
    /// role defaults in force now.
    pub(crate) async fn origin_connect(&self) -> Result<Client, Error> {
        test_db_connect(&self.dbs.origin).await
    }

    /// A direct connection to origin as `user`, for the rows a role sees
    /// without pgcache in between.
    pub(crate) async fn origin_connect_as(&self, user: &str) -> Result<Client, Error> {
        let (client, connection) = Config::new()
            .host("127.0.0.1")
            .port(self.dbs.origin.db_port())
            .user(user)
            .dbname(self.dbs.origin.db_name())
            .connect(NoTls)
            .await
            .map_err(Error::other)?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                eprintln!("origin connection error: {e}");
            }
        });
        Ok(client)
    }

    /// Set up a test context with extra pgcache CLI args (e.g.
    /// `--mv_compute_min_rows 0` to force MV materialization of `Gated` shapes
    /// regardless of size).
    pub(crate) async fn setup_with_args(extra_args: &[&str]) -> Result<Self, Error> {
        let (dbs, origin) = start_databases().await?;
        let connected = connect_pgcache_args(&dbs, extra_args).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// Set up a test context whose pgcache reaches the cache database through
    /// the cache cluster's Unix socket instead of TCP.
    pub(crate) async fn setup_cache_unix_socket(extra_args: &[&str]) -> Result<Self, Error> {
        let (dbs, origin) = start_databases().await?;
        let socket_dir = dbs.cache.data_dir();
        let socket_dir = socket_dir
            .to_str()
            .ok_or_else(|| Error::other("cache data directory is not UTF-8"))?;
        // Given after the harness's own `--cache_host`, so this one is used.
        let args = [&["--cache_host", socket_dir], extra_args].concat();
        let connected = connect_pgcache_args(&dbs, &args).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// [`Self::setup_before_start`] with extra pgcache CLI args, for state
    /// the args point at (an origin database `before_start` creates).
    pub(crate) async fn setup_before_start_with_args<F, Fut>(
        before_start: F,
        extra_args: &[&str],
    ) -> Result<Self, Error>
    where
        F: FnOnce(Client) -> Fut,
        Fut: std::future::Future<Output = Result<Client, Error>>,
    {
        let (dbs, origin) = start_databases().await?;
        let origin = before_start(origin).await?;
        let connected = connect_pgcache_args(&dbs, extra_args).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// Set up a test context with fault-injection environment variables set on
    /// the pgcache process (requires the binary built with `fault-injection`).
    pub(crate) async fn setup_fault(env: &[(&str, &str)]) -> Result<Self, Error> {
        let (dbs, origin) = start_databases().await?;
        let connected = connect_pgcache_fault(&dbs, env).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// [`Self::setup_fault`] with extra pgcache CLI args.
    pub(crate) async fn setup_fault_args(
        args: &[&str],
        env: &[(&str, &str)],
    ) -> Result<Self, Error> {
        let (dbs, origin) = start_databases().await?;
        let connected = connect_pgcache_fault_args(&dbs, args, env).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// [`Self::setup_fault`] with a `before_start` closure run against origin
    /// before pgcache spawns, as [`Self::setup_before_start`].
    pub(crate) async fn setup_fault_before_start<F, Fut>(
        env: &[(&str, &str)],
        before_start: F,
    ) -> Result<Self, Error>
    where
        F: FnOnce(Client) -> Fut,
        Fut: std::future::Future<Output = Result<Client, Error>>,
    {
        let (dbs, origin) = start_databases().await?;
        let origin = before_start(origin).await?;
        let connected = connect_pgcache_fault(&dbs, env).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// [`Self::setup_fault`] under the clock eviction policy, where an
    /// invalidated query is kept for fast readmission.
    pub(crate) async fn setup_fault_clock(env: &[(&str, &str)]) -> Result<Self, Error> {
        let (dbs, origin) = start_databases().await?;
        let connected = connect_pgcache_fault_policy(&dbs, "clock", env).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// CLOCK policy admitting on the first miss, with fault-injection
    /// environment variables set.
    pub(crate) async fn setup_fault_clock_admitting(env: &[(&str, &str)]) -> Result<Self, Error> {
        let (dbs, origin) = start_databases().await?;
        let connected = connect_pgcache_fault_args(
            &dbs,
            &["--cache_policy", "clock", "--admission_threshold", "1"],
            env,
        )
        .await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// Set up a test context that force-evicts down to `max_cached_queries` via
    /// the fault-injection count cap (requires `--features fault-injection`).
    pub(crate) async fn setup_small_cache(max_cached_queries: usize) -> Result<Self, Error> {
        let (dbs, origin) = start_databases().await?;
        let connected = connect_pgcache_small_cache(&dbs, max_cached_queries).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// Set up a test context with clock eviction policy.
    pub(crate) async fn setup_clock(admission_threshold: u32) -> Result<Self, Error> {
        let (dbs, origin) = start_databases().await?;
        let connected = connect_pgcache_clock(&dbs, admission_threshold).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// Set up a test context with a table allowlist.
    pub(crate) async fn setup_allowlist(allowed_tables: &str) -> Result<Self, Error> {
        let (dbs, origin) = start_databases().await?;
        let connected = connect_pgcache_allowlist(&dbs, allowed_tables).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// Set up a test context with pinned queries.
    /// The `before_start` closure runs against the origin database after tables
    /// are created but before pgcache spawns, so pinned queries can reference
    /// existing tables.
    pub(crate) async fn setup_pinned<F, Fut>(
        pinned_queries: &str,
        before_start: F,
    ) -> Result<Self, Error>
    where
        F: FnOnce(Client) -> Fut,
        Fut: std::future::Future<Output = Result<Client, Error>>,
    {
        let (dbs, origin) = start_databases().await?;
        let origin = before_start(origin).await?;
        let connected = connect_pgcache_pinned(&dbs, pinned_queries).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    /// Set up a test context with pinned queries that force-evicts down to
    /// `max_cached_queries` via the fault-injection count cap (requires
    /// `--features fault-injection`).
    /// Pinned queries plus fault-injection environment on the child process.
    pub(crate) async fn setup_pinned_fault<F, Fut>(
        pinned_queries: &str,
        env: &[(&str, &str)],
        before_start: F,
    ) -> Result<Self, Error>
    where
        F: FnOnce(Client) -> Fut,
        Fut: std::future::Future<Output = Result<Client, Error>>,
    {
        let (dbs, origin) = start_databases().await?;
        let origin = before_start(origin).await?;
        let connected = connect_pgcache_pinned_fault(&dbs, pinned_queries, env).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    pub(crate) async fn setup_pinned_small_cache<F, Fut>(
        pinned_queries: &str,
        max_cached_queries: usize,
        before_start: F,
    ) -> Result<Self, Error>
    where
        F: FnOnce(Client) -> Fut,
        Fut: std::future::Future<Output = Result<Client, Error>>,
    {
        let (dbs, origin) = start_databases().await?;
        let origin = before_start(origin).await?;
        let connected =
            connect_pgcache_pinned_small_cache(&dbs, pinned_queries, max_cached_queries).await?;
        Ok(Self::assemble(dbs, origin, connected))
    }

    fn assemble(
        dbs: TempDBs,
        origin: Client,
        (pgcache, cache_port, metrics_port, cache): ConnectedPgCache,
    ) -> Self {
        Self {
            cache,
            origin,
            cache_port,
            metrics_port,
            pgcache,
            dbs,
        }
    }

    /// Create an additional client connection through the pgcache proxy.
    pub(crate) async fn proxy_client_connect(&self) -> Result<Client, Error> {
        self.proxy_client_connect_as("postgres").await
    }

    /// Connect through the pgcache proxy as `user`: a login role origin
    /// authenticates (the cluster trusts every role), so forwards run as it.
    pub(crate) async fn proxy_client_connect_as(&self, user: &str) -> Result<Client, Error> {
        let (client, connection) = Config::new()
            .host("127.0.0.1")
            .port(self.cache_port)
            .user(user)
            .dbname("origin_test")
            .connect(NoTls)
            .await
            .map_err(Error::other)?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                eprintln!("proxy connection error: {e}");
            }
        });

        Ok(client)
    }

    /// Execute query through pgcache proxy
    pub(crate) async fn query<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, Error>
    where
        T: ?Sized + ToStatement,
    {
        self.cache
            .query(statement, params)
            .await
            .map_err(Error::other)
    }

    /// Execute query directly on origin (bypassing pgcache)
    pub(crate) async fn origin_query<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, Error>
    where
        T: ?Sized + ToStatement,
    {
        self.origin
            .query(statement, params)
            .await
            .map_err(Error::other)
    }

    /// Execute simple query through pgcache proxy
    pub(crate) async fn simple_query(
        &mut self,
        query: &str,
    ) -> Result<Vec<SimpleQueryMessage>, Error> {
        self.cache.simple_query(query).await.map_err(Error::other)
    }

    /// `query` through pgcache and directly on origin.
    pub(crate) async fn proxy_and_origin_rows(
        &mut self,
        query: &str,
    ) -> Result<(Vec<Vec<Option<String>>>, Vec<Vec<Option<String>>>), Error> {
        let proxied = result_rows(&self.simple_query(query).await?);
        let origin = result_rows(
            &self
                .origin
                .simple_query(query)
                .await
                .map_err(Error::other)?,
        );
        Ok((proxied, origin))
    }

    /// Get metrics from pgcache HTTP endpoint
    pub(crate) async fn metrics(&mut self) -> Result<MetricsSnapshot, Error> {
        super::metrics::metrics_http_get(self.metrics_port).await
    }

    /// Metrics once `outcomes` cache outcomes have been recorded since
    /// `before` (see [`super::metrics::metrics_after_outcomes`]).
    pub(crate) async fn metrics_after_outcomes(
        &self,
        before: &MetricsSnapshot,
        outcomes: u64,
    ) -> Result<MetricsSnapshot, Error> {
        super::metrics::metrics_after_outcomes(self.metrics_port, before, outcomes).await
    }

    /// Prepare a statement through pgcache proxy
    pub(crate) async fn prepare(&self, query: &str) -> Result<Statement, Error> {
        self.cache.prepare(query).await.map_err(Error::other)
    }

    /// Execute query_one through pgcache proxy
    pub(crate) async fn query_one<T>(
        &self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Row, Error>
    where
        T: ?Sized + ToStatement,
    {
        self.cache
            .query_one(statement, params)
            .await
            .map_err(Error::other)
    }

    /// Wait until CDC has *consumed the replication stream* up to the origin's
    /// current WAL position — the decode stage. Polls until `last_received_lsn`
    /// (the decode/liveness watermark, advanced by keepalives as well as
    /// commits) reaches the captured position.
    ///
    /// Use this as a drain barrier where there may be nothing to apply — e.g.
    /// after setup writes to tables no cached query references yet — since the
    /// decode watermark advances via keepalives regardless of application.
    /// When a test then asserts that a committed change is *reflected in the
    /// cache*, use [`cdc_apply_settle`](Self::cdc_apply_settle) instead: this
    /// one can return while a delivered commit's effects are still pending.
    ///
    /// Times out after 5 seconds.
    pub(crate) async fn cdc_decode_settle(&self) -> Result<(), Error> {
        self.cdc_decode_settle_with_timeout(Duration::from_secs(5))
            .await
    }

    /// Same as [`cdc_decode_settle`](Self::cdc_decode_settle) with an explicit
    /// timeout.
    pub(crate) async fn cdc_decode_settle_with_timeout(
        &self,
        timeout: Duration,
    ) -> Result<(), Error> {
        self.cdc_settle_until(CdcStage::Decode, timeout).await
    }

    /// Wait until pgcache has *applied to the cache* every committed change up
    /// to the origin's current WAL position — the apply stage.
    ///
    /// Use this after a write to a table a cached query references, before
    /// reading data that must reflect the write. Unlike
    /// [`cdc_decode_settle`](Self::cdc_decode_settle)'s cursor (which advances
    /// on decode regardless of application), the settled watermark polled here
    /// advances past an LSN only once everything decodable below it is applied
    /// — so an invalidation or in-place update is visible once it returns.
    ///
    /// Times out after 5 seconds.
    pub(crate) async fn cdc_apply_settle(&self) -> Result<(), Error> {
        self.cdc_apply_settle_with_timeout(Duration::from_secs(5))
            .await
    }

    /// Same as [`cdc_apply_settle`](Self::cdc_apply_settle) with an explicit
    /// timeout.
    ///
    /// Settles when the settled watermark reaches the flush target. The target
    /// can land past the last real commit — on a *flushed* background record
    /// (e.g. a running-xacts snapshot) that produces no cache mutation — which
    /// the settled watermark covers via keepalives processed at drained
    /// points, so no idle-window fallback is needed: the watermark itself
    /// asserts that everything decodable at or below it is applied.
    pub(crate) async fn cdc_apply_settle_with_timeout(
        &self,
        timeout: Duration,
    ) -> Result<(), Error> {
        self.cdc_settle_until(CdcStage::Apply, timeout).await
    }

    /// Poll `/status` until `stage`'s watermark reaches the origin's flush
    /// position captured now.
    async fn cdc_settle_until(&self, stage: CdcStage, timeout: Duration) -> Result<(), Error> {
        let captured_lsn_str = self.flush_lsn_capture().await?;
        let captured_lsn = lsn_parse(&captured_lsn_str)?;
        let deadline = Instant::now() + timeout;
        loop {
            let cdc = self.cdc_status().await?;
            if stage.watermark(&cdc) >= captured_lsn {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::other(format!(
                    "cdc {} settle timed out: {} captured={captured_lsn} ({captured_lsn_str})",
                    stage.name(),
                    stage.progress(&cdc)
                )));
            }
            self.walsender_wake(&captured_lsn_str).await?;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Wake origin's walsender if it sleeps on WAL below `target` that it has
    /// not sent. A logical walsender can miss the wakeup of a WAL flush and
    /// sleep until the next one (fixed in PostgreSQL after 18.6, "Fix lost
    /// wakeups in logical WAL senders"); an empty commit is that next flush.
    async fn walsender_wake(&self, target: &str) -> Result<(), Error> {
        let asleep: bool = self
            .origin
            .query_one(WALSENDER_ASLEEP, &[&target])
            .await
            .map_err(Error::other)?
            .get(0);
        if asleep {
            // Its own session: the test may hold a transaction open on `origin`.
            self.origin_connect()
                .await?
                .batch_execute("SELECT txid_current()")
                .await
                .map_err(Error::other)?;
        }
        Ok(())
    }

    /// The origin's current flush position, as the `0/HEX` text form.
    ///
    /// The target is `pg_current_wal_flush_lsn()`, not the *insert* position:
    /// the insert position can include a background record (e.g. a
    /// running-xacts snapshot) left unflushed in the WAL buffer, which the
    /// logical walsender never decodes or sends. The flush position is the
    /// ceiling CDC can reach, and under `synchronous_commit=on` (the harness
    /// default) it already includes every committed write.
    async fn flush_lsn_capture(&self) -> Result<String, Error> {
        Ok(self
            .origin
            .query_one("SELECT pg_current_wal_flush_lsn()::text", &[])
            .await
            .map_err(Error::other)?
            .get(0))
    }

    /// Read the CDC watermarks from `/status`.
    async fn cdc_status(&self) -> Result<CdcStatusSnapshot, Error> {
        let (status, body) = http_get(self.metrics_port, "/status").await?;
        if status != 200 {
            return Err(Error::other(format!("/status returned {status}: {body}")));
        }
        cdc_snapshot_parse(&body)
    }

    /// Wait until the writer reports exactly `count` registered queries on
    /// `/status`. Orders a test step after an eviction the writer performs
    /// on its own (a truncate's replay, the count cap) when no settle can
    /// stand in, such as under a held batch.
    pub(crate) async fn queries_registered_wait(
        &self,
        count: usize,
        timeout: Duration,
    ) -> Result<(), Error> {
        let deadline = Instant::now() + timeout;
        loop {
            let (status, body) = http_get(self.metrics_port, "/status").await?;
            if status != 200 {
                return Err(Error::other(format!("/status returned {status}: {body}")));
            }
            let json: serde_json::Value = serde_json::from_str(&body)
                .map_err(|e| Error::other(format!("invalid JSON: {e}\nbody: {body}")))?;
            let registered = json
                .get("cache")
                .and_then(|cache| cache.get("queries_registered"))
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| Error::other("cache.queries_registered missing"))?;
            if registered == count as u64 {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::other(format!(
                    "expected {count} registered queries, still {registered} after {timeout:?}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Wait for all currently-registered queries to reach a terminal state
    /// (i.e. no entry remains in `Loading` or `Pending(_)`). Use after a
    /// cache miss when the next read should be served from cache.
    ///
    /// A small grace period precedes the first poll because there's a brief
    /// window after a SELECT returns to the client during which the
    /// proxy → coordinator → writer registration message hasn't yet been
    /// processed. The grace lets registration land so we observe the
    /// `Loading` state we then wait to leave.
    ///
    /// Times out after 5 seconds. The error lists the offending entries.
    pub(crate) async fn cache_settle(&self) -> Result<(), Error> {
        self.cache_settle_with_timeout(Duration::from_secs(5)).await
    }

    /// Same as `cache_settle` with an explicit timeout.
    pub(crate) async fn cache_settle_with_timeout(&self, timeout: Duration) -> Result<(), Error> {
        cache_settle_at(self.metrics_port, timeout).await
    }
}

/// Free-function variant of `TestContext::cache_settle_with_timeout` for
/// tests that don't use `TestContext` (e.g. those that drive the proxy
/// through a custom client like `connect_pgcache_tls`).
pub(crate) async fn cache_settle_at(metrics_port: u16, timeout: Duration) -> Result<(), Error> {
    // Grace window for the registration message to reach the writer.
    // Typical hop latency is sub-millisecond; 20 ms is comfortably above.
    // If registration takes longer, the subsequent poll will observe
    // the resulting `Loading` state and continue to wait.
    tokio::time::sleep(Duration::from_millis(20)).await;

    let deadline = Instant::now() + timeout;
    loop {
        let (status, body) = http_get(metrics_port, "/status").await?;
        if status != 200 {
            return Err(Error::other(format!("/status returned {status}: {body}")));
        }
        let in_flight = status_in_flight_queries(&body)?;
        if in_flight.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(Error::other(format!(
                "cache_settle timed out: {in_flight:?}"
            )));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The queries a `/status` body shows with unsettled work, each as
/// `fingerprint=state/mv:mv_state`.
fn status_in_flight_queries(body: &str) -> Result<Vec<String>, Error> {
    let json: serde_json::Value = serde_json::from_str(body)
        .map_err(|e| Error::other(format!("invalid JSON: {e}\nbody: {body}")))?;
    let queries = json
        .get("queries")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| Error::other("queries missing or not an array"))?;
    Ok(queries.iter().filter_map(query_in_flight).collect())
}

/// `Some` while the query is loading or pending, or has an MV build
/// scheduled or running: builds run off the writer thread, so a `/status`
/// response doesn't imply a dispatched build has finished.
fn query_in_flight(query: &serde_json::Value) -> Option<String> {
    let state = query.get("state").and_then(serde_json::Value::as_str)?;
    let mv_state = query
        .get("mv_state")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let state_in_flight = state == "Loading" || state.starts_with("Pending");
    let mv_in_flight = mv_state.starts_with("Scheduled") || mv_state.starts_with("Building");
    if !state_in_flight && !mv_in_flight {
        return None;
    }
    let fp = query
        .get("fingerprint")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    Some(format!("{fp}={state}/mv:{mv_state}"))
}

/// Parse a PostgreSQL LSN in `"X/Y"` hex form (as returned by
/// `pg_current_wal_lsn()::text`) into a `u64` matching the wire-protocol
/// encoding used in `cdc.last_applied_lsn`.
pub(crate) fn lsn_parse(s: &str) -> Result<u64, Error> {
    let (hi, lo) = s
        .split_once('/')
        .ok_or_else(|| Error::other(format!("invalid LSN format: {s}")))?;
    let hi = u64::from_str_radix(hi, 16)
        .map_err(|e| Error::other(format!("invalid LSN high: {s}: {e}")))?;
    let lo = u64::from_str_radix(lo, 16)
        .map_err(|e| Error::other(format!("invalid LSN low: {s}: {e}")))?;
    Ok((hi << 32) | lo)
}
