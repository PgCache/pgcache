#![allow(clippy::indexing_slicing)]
#![allow(clippy::unwrap_used)]

use std::{
    io::{Error, Read, Write, stdout},
    net::TcpListener,
    ops::{Deref, DerefMut},
    path::Path,
    process::{Child, ChildStdout, Command, Output, Stdio},
    sync::Once,
    thread::JoinHandle,
    time::{Duration, Instant},
};

use pgcache_lib::tls::{MakeRustlsConnect, tls_config_with_cert};
use tokio_postgres::{Client, Config, NoTls};
use tokio_util::bytes::{Buf, BytesMut};

use super::cluster::{CLUSTER_ADDR, TestCluster, TestClusterBuilder};
use super::context::cdc_startup_wait;

static CRYPTO_INIT: Once = Once::new();

/// Initialize the rustls crypto provider (required before using TLS)
fn crypto_provider_init() {
    CRYPTO_INIT.call_once(|| {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .expect("install crypto provider");
    });
}

pub(crate) fn find_available_port() -> Result<u16, Error> {
    // Bind to port 0 to let the OS assign an available port
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    // Drop the listener to free the port
    drop(listener);
    Ok(port)
}

/// The ports one pgcache process listens on.
#[derive(Clone, Copy)]
struct ProxyPorts {
    listen: u16,
    metrics: u16,
}

impl ProxyPorts {
    fn pick() -> Result<Self, Error> {
        Ok(Self {
            listen: find_available_port()?,
            metrics: find_available_port()?,
        })
    }
}

const FIFO_POLICY: [&str; 2] = ["--cache_policy", "fifo"];
const EVICTION_COUNT_CAP_VAR: &str = "PGCACHE_FAULT_EVICTION_COUNT_CAP";

/// Guard structure that automatically kills and waits for the pgcache process on drop.
/// This ensures proper cleanup even if tests panic.
pub(crate) struct PgCacheProcess {
    child: Child,
}

impl PgCacheProcess {
    fn new(child: Child) -> Self {
        Self { child }
    }
}

impl Drop for PgCacheProcess {
    fn drop(&mut self) {
        // Kill the process and wait for it to exit
        // We ignore errors here because the process might already be dead
        let _ = self.child.kill();
        let _ = self.child.wait();

        // Drain stdout if available
        if let Some(ref mut child_stdout) = self.child.stdout {
            let _ = std::io::copy(child_stdout, &mut stdout());
        }
    }
}

impl Deref for PgCacheProcess {
    type Target = Child;

    fn deref(&self) -> &Self::Target {
        &self.child
    }
}

impl DerefMut for PgCacheProcess {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.child
    }
}

pub(crate) fn proxy_wait_for_ready(pgcache: &mut PgCacheProcess) -> Result<(), Error> {
    let mut stdout = pgcache.stdout.take().expect("take pgcache stdout");
    ready_line_wait(&mut stdout)?;
    stdout_drain_spawn(stdout);
    Ok(())
}

/// Echo the child's stdout up to the line that says the proxy is listening.
fn ready_line_wait(stdout: &mut ChildStdout) -> Result<(), Error> {
    const NEEDLE: &str = "Listening to";
    let mut buf = BytesMut::new();
    let mut read_buf = [0u8; 1024];

    while !String::from_utf8_lossy(&buf).contains(NEEDLE) {
        if buf.len() > NEEDLE.len() {
            buf.advance(buf.len() - NEEDLE.len());
        }
        let cnt = stdout.read(&mut read_buf).unwrap_or_default();
        if cnt == 0 {
            return Err(Error::other("Unexpected end of stdout"));
        }
        std::io::stdout().write_all(&read_buf[0..cnt])?;
        buf.extend_from_slice(&read_buf[0..cnt]);
    }
    Ok(())
}

/// Keep draining the child's stdout for the rest of the run. pgcache logs
/// synchronously, so once the OS pipe buffer fills, the *async task* doing
/// the logging blocks inside its `write` — wedging whatever it was doing
/// (e.g. the coalesce drain loop, which then never forwards parked waiters
/// and hangs every client on that fingerprint). Reading to EOF on a
/// background thread keeps the pipe from ever filling.
fn stdout_drain_spawn(mut stdout: ChildStdout) {
    std::thread::spawn(move || {
        let mut buf = [0u8; 8192];
        while let Ok(n) = stdout.read(&mut buf) {
            if n == 0 {
                break;
            }
            let _ = std::io::stdout().write_all(&buf[..n]);
        }
    });
}

pub(crate) struct TempDBs {
    pub origin: TestCluster,
    pub cache: TestCluster,
}

/// Connect to a test database on [`CLUSTER_ADDR`].
pub(crate) async fn test_db_connect(db: &TestCluster) -> Result<Client, Error> {
    let mut config = Config::new();
    config
        .host(CLUSTER_ADDR)
        .port(db.db_port())
        .user(db.db_user())
        .dbname(db.db_name());
    config_connect(&config).await
}

/// Connect over plain TCP and drive the connection on a task of its own.
async fn config_connect(config: &Config) -> Result<Client, Error> {
    let (client, connection) = config.connect(NoTls).await.map_err(Error::other)?;
    connection_spawn(connection);
    Ok(client)
}

fn connection_spawn<F>(connection: F)
where
    F: Future<Output = Result<(), tokio_postgres::Error>> + Send + 'static,
{
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {e}");
        }
    });
}

/// The directory of the PostgreSQL binaries origin runs on, when it is to be
/// another major version than the one on the path. The cache database always
/// runs the one on the path: it needs the `pgcache_pgrx` extension.
const ORIGIN_BIN_PATH_VAR: &str = "PGCACHE_TEST_ORIGIN_BIN";

fn origin_builder() -> TestClusterBuilder {
    let builder = TestCluster::builder("origin_test");
    match std::env::var_os(ORIGIN_BIN_PATH_VAR) {
        Some(path) => builder.bin_directory(path),
        None => builder,
    }
}

pub(crate) async fn start_databases() -> Result<(TempDBs, Client), Error> {
    let origin = origin_builder()
        .param("wal_level", "logical")
        .param("synchronous_commit", "on")
        // The collector keeps origin's log off the server's stderr and in
        // `/tmp/`, where it outlasts the test.
        .param("log_destination", "stderr")
        .param("logging_collector", "on")
        .param("log_directory", "/tmp/")
        .start();

    // pgcache drops and recreates the cache database at startup, with its
    // extensions, so the cluster starts without it.
    let cache = TestCluster::builder("cache_test")
        .database_absent()
        .param("log_destination", "stderr")
        .param("log_directory", "/tmp/")
        .param("logging_collector", "on")
        .param(
            "shared_preload_libraries",
            "pgcache_pgrx,pg_stat_statements",
        )
        .start();

    let (origin, cache) = tokio::try_join!(origin, cache)?;

    // Publication and replication slot are created by pgcache's
    // replication_provision(); origin only needs wal_level=logical.
    let origin_client = test_db_connect(&origin).await?;

    Ok((TempDBs { origin, cache }, origin_client))
}

/// Spawn a pgcache process with the given extra CLI arguments.
/// Copies the default config to a temp file so each process gets its own copy
/// (prevents concurrent tests from corrupting the shared config via PUT /config).
fn pgcache_cmd(dbs: &TempDBs, ports: ProxyPorts, extra_args: &[&str]) -> Command {
    let listen_socket = format!("127.0.0.1:{}", ports.listen);
    let metrics_socket = format!("127.0.0.1:{}", ports.metrics);

    let config_path = std::env::temp_dir().join(format!("pgcache_test_{}.toml", ports.listen));
    std::fs::copy("tests/data/default_config.toml", &config_path)
        .expect("copy default config to temp file");

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pgcache"));
    cmd.arg("--config")
        .arg(&config_path)
        .arg("--origin_host")
        .arg("127.0.0.1")
        .arg("--origin_port")
        .arg(dbs.origin.db_port().to_string())
        .arg("--origin_user")
        .arg(dbs.origin.db_user())
        .arg("--origin_database")
        .arg(dbs.origin.db_name())
        .arg("--cache_host")
        .arg("127.0.0.1")
        .arg("--cache_port")
        .arg(dbs.cache.db_port().to_string())
        .arg("--cache_user")
        .arg(dbs.cache.db_user())
        .arg("--cache_database")
        .arg(dbs.cache.db_name())
        .arg("--listen_socket")
        .arg(&listen_socket)
        .arg("--metrics_socket")
        .arg(&metrics_socket)
        .arg("--log_level")
        .arg("info");

    // Pin the PGC-277 registration admission gate open by default: every
    // integration test predates the gate and assumes deterministic
    // registration of its working set. A test that exercises the gate itself
    // overrides this (env set later wins). Without it, a test that registers a
    // burst of fingerprints (e.g. origin_traffic's warmup) is throttled and
    // serves spurious misses.
    cmd.env("PGCACHE_REG_RATE", "1000000");

    // Disable per-connection read-after-write (PGC-124) by default via its
    // fault-injection hook (a no-op on a non-fault build): nearly every
    // integration test loads its data and reads it back on the *same* connection,
    // which the gate correctly forwards to origin until CDC catches up — turning
    // deterministic cache hits into (timing-dependent) misses. Tests that
    // exercise the feature itself override this (env set later wins).
    cmd.env("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "1");

    for arg in extra_args {
        cmd.arg(arg);
    }

    cmd
}

/// Spawn pgcache with the args and environment given. The environment is set
/// on the child process only, so it cannot leak to parallel tests.
fn pgcache_spawn(
    dbs: &TempDBs,
    ports: ProxyPorts,
    extra_args: &[&str],
    env: &[(&str, &str)],
) -> PgCacheProcess {
    let child = pgcache_cmd(dbs, ports, extra_args)
        .envs(env.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("run pgcache");

    PgCacheProcess::new(child)
}

/// Start pgcache on ports of its own and wait until it serves and its CDC
/// stream is up.
async fn pgcache_start(
    dbs: &TempDBs,
    args: &[&str],
    env: &[(&str, &str)],
) -> Result<(PgCacheProcess, ProxyPorts), Error> {
    let ports = ProxyPorts::pick()?;
    let mut pgcache = pgcache_spawn(dbs, ports, args, env);
    proxy_wait_for_ready(&mut pgcache)?;
    cdc_startup_wait(ports.metrics).await?;
    Ok((pgcache, ports))
}

/// Start pgcache and connect a plain TCP client to it.
async fn pgcache_connect(
    dbs: &TempDBs,
    args: &[&str],
    env: &[(&str, &str)],
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let (pgcache, ports) = pgcache_start(dbs, args, env).await?;
    let client = pgcache_client_connect(ports.listen).await?;
    Ok((pgcache, ports.listen, ports.metrics, client))
}

/// How a client reaches pgcache on `listen_port`, dialling `host`.
fn proxy_config(host: &str, listen_port: u16) -> Config {
    let mut config = Config::new();
    config
        .host(host)
        .port(listen_port)
        .user("postgres")
        .dbname("origin_test");
    config
}

/// Connect a plain TCP client to pgcache.
pub(crate) async fn pgcache_client_connect(listen_port: u16) -> Result<Client, Error> {
    config_connect(&proxy_config("127.0.0.1", listen_port)).await
}

pub(crate) async fn connect_pgcache(
    dbs: &TempDBs,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    pgcache_connect(dbs, &FIFO_POLICY, &[]).await
}

/// Run pgcache to exit with the args and environment given and return its
/// status and output, for a startup pgcache is expected to refuse. Waits at
/// most `timeout`; a process still running then is killed and reported.
pub(crate) fn pgcache_run_to_exit(
    dbs: &TempDBs,
    extra_args: &[&str],
    env: &[(&str, &str)],
    timeout: Duration,
) -> Result<Output, Error> {
    let mut cmd = pgcache_cmd(dbs, ProxyPorts::pick()?, extra_args);
    cmd.envs(env.iter().copied());
    let mut child = cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
    // Drain both pipes while waiting: pgcache logs synchronously, and a full
    // pipe would stall it before the line the caller is looking for.
    let stdout = pipe_drain(child.stdout.take());
    let stderr = pipe_drain(child.stderr.take());
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if started.elapsed() > timeout {
            let _ = child.kill();
            let _ = child.wait();
            return Err(Error::other(format!(
                "pgcache still running after {timeout:?}; expected it to exit"
            )));
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    Ok(Output {
        status,
        stdout: stdout.join().unwrap_or_default(),
        stderr: stderr.join().unwrap_or_default(),
    })
}

/// Read a child's pipe to EOF on its own thread.
fn pipe_drain<R: Read + Send + 'static>(pipe: Option<R>) -> JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let mut bytes = Vec::new();
        if let Some(mut pipe) = pipe {
            let _ = pipe.read_to_end(&mut bytes);
        }
        bytes
    })
}

/// Connect to pgcache with extra CLI args appended after the default
/// `--cache_policy fifo` (e.g. per-test gate thresholds).
pub(crate) async fn connect_pgcache_args(
    dbs: &TempDBs,
    extra_args: &[&str],
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let args = [FIFO_POLICY.as_slice(), extra_args].concat();
    pgcache_connect(dbs, &args, &[]).await
}

/// Connect to pgcache with fault-injection environment variables set on the
/// child process (requires the binary built with `--features fault-injection`).
pub(super) async fn connect_pgcache_fault(
    dbs: &TempDBs,
    env: &[(&str, &str)],
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    connect_pgcache_fault_policy(dbs, "fifo", env).await
}

/// Connect to pgcache under `cache_policy` with fault-injection environment
/// variables set.
pub(super) async fn connect_pgcache_fault_policy(
    dbs: &TempDBs,
    cache_policy: &str,
    env: &[(&str, &str)],
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    connect_pgcache_fault_args(dbs, &["--cache_policy", cache_policy], env).await
}

/// Connect to pgcache with the CLI args given, which name the policy, and
/// fault-injection environment variables set.
pub(super) async fn connect_pgcache_fault_args(
    dbs: &TempDBs,
    args: &[&str],
    env: &[(&str, &str)],
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    pgcache_connect(dbs, args, env).await
}

/// Connect to pgcache with clock eviction policy.
pub(crate) async fn connect_pgcache_clock(
    dbs: &TempDBs,
    admission_threshold: u32,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let threshold = admission_threshold.to_string();
    let args = [
        "--cache_policy",
        "clock",
        "--admission_threshold",
        &threshold,
    ];
    pgcache_connect(dbs, &args, &[]).await
}

/// Connect to pgcache that force-evicts down to `max_cached_queries` via the
/// fault-injection count cap (requires `--features fault-injection`).
pub(crate) async fn connect_pgcache_small_cache(
    dbs: &TempDBs,
    max_cached_queries: usize,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let cap = max_cached_queries.to_string();
    pgcache_connect(dbs, &FIFO_POLICY, &[(EVICTION_COUNT_CAP_VAR, &cap)]).await
}

/// Connect to pgcache with a table allowlist.
pub(crate) async fn connect_pgcache_allowlist(
    dbs: &TempDBs,
    allowed_tables: &str,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    connect_pgcache_args(dbs, &["--allowed_tables", allowed_tables]).await
}

/// Connect to pgcache with pinned queries (FIFO policy).
pub(crate) async fn connect_pgcache_pinned(
    dbs: &TempDBs,
    pinned_queries: &str,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    connect_pgcache_pinned_fault(dbs, pinned_queries, &[]).await
}

/// Connect to pgcache with pinned queries that force-evicts down to
/// `max_cached_queries` via the fault-injection count cap (FIFO policy;
/// requires `--features fault-injection`).
pub(crate) async fn connect_pgcache_pinned_small_cache(
    dbs: &TempDBs,
    pinned_queries: &str,
    max_cached_queries: usize,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let cap = max_cached_queries.to_string();
    connect_pgcache_pinned_fault(dbs, pinned_queries, &[(EVICTION_COUNT_CAP_VAR, &cap)]).await
}

/// Connect to pgcache with pinned queries and fault-injection environment
/// variables set on the child process (requires the binary built with
/// `--features fault-injection`).
pub(crate) async fn connect_pgcache_pinned_fault(
    dbs: &TempDBs,
    pinned_queries: &str,
    env: &[(&str, &str)],
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let args = [
        FIFO_POLICY.as_slice(),
        &["--pinned_queries", pinned_queries],
    ]
    .concat();
    pgcache_connect(dbs, &args, env).await
}

/// Connect to pgcache with TLS enabled on the proxy.
pub(crate) async fn connect_pgcache_tls(
    dbs: &TempDBs,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    crypto_provider_init();

    let args = [
        "--tls_cert",
        "tests/data/certs/server.crt",
        "--tls_key",
        "tests/data/certs/server.key",
        "--cache_policy",
        "fifo",
    ];
    let (pgcache, ports) = pgcache_start(dbs, &args, &[]).await?;

    let cert_path = Path::new("tests/data/certs/server.crt");
    let tls_config = tls_config_with_cert(cert_path)?;
    let tls = MakeRustlsConnect::new(tls_config);

    // The certificate names `localhost`; dial the address pgcache listens on.
    let (client, connection) = proxy_config("localhost", ports.listen)
        .hostaddr(std::net::IpAddr::from([127, 0, 0, 1]))
        .connect(tls)
        .await
        .map_err(Error::other)?;
    connection_spawn(connection);

    Ok((pgcache, ports.listen, ports.metrics, client))
}

/// Connect directly to the cache database (bypassing pgcache proxy).
/// Useful for verifying internal cache state like indexes.
pub(crate) async fn connect_cache_db(dbs: &TempDBs) -> Result<Client, Error> {
    test_db_connect(&dbs.cache).await
}
