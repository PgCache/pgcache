#![allow(clippy::indexing_slicing)]
#![allow(clippy::unwrap_used)]

use std::{
    io::{Error, Read, Write, stdout},
    net::TcpListener,
    ops::{Deref, DerefMut},
    path::Path,
    process::{Child, Command, Output, Stdio},
    sync::Once,
    thread::JoinHandle,
    time::{Duration, Instant},
};

use pgcache_lib::tls::{MakeRustlsConnect, tls_config_with_cert};
use pgtemp::{PgTempDB, PgTempDBBuilder};
use tokio_postgres::{Client, Config, NoTls};
use tokio_util::bytes::{Buf, BytesMut};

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
    const NEEDLE: &str = "Listening to";
    //wait for listening message from proxy before proceeding
    let mut buf = BytesMut::new();
    let mut read_buf = [0u8; 1024];

    let mut stdout = pgcache.stdout.take().unwrap();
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
    // Keep draining the child's stdout for the rest of the run. pgcache logs
    // synchronously, so once the OS pipe buffer fills, the *async task* doing
    // the logging blocks inside its `write` — wedging whatever it was doing
    // (e.g. the coalesce drain loop, which then never forwards parked waiters
    // and hangs every client on that fingerprint). Reading to EOF on a
    // background thread keeps the pipe from ever filling.
    std::thread::spawn(move || {
        let mut buf = [0u8; 8192];
        while let Ok(n) = stdout.read(&mut buf) {
            if n == 0 {
                break;
            }
            let _ = std::io::stdout().write_all(&buf[..n]);
        }
    });

    Ok(())
}

pub(crate) struct TempDBs {
    pub origin: PgTempDB,
    pub cache: PgTempDB,
}

/// Attempts to start a test database on a fresh port before giving up.
const PGTEMP_START_ATTEMPTS: usize = 5;

/// The one address test databases listen on and every client dials. pgtemp
/// alone checks its port free on `::1` only, and PostgreSQL starts even when
/// the `127.0.0.1` side is taken, so a `127.0.0.1` client could reach another
/// test's socket instead (PGC-471).
const TEST_DB_ADDR: &str = "127.0.0.1";

/// Start `builder`'s server listening only on [`TEST_DB_ADDR`], on a port
/// checked free there, and prove the server answering on it is this one. A
/// port taken between the check and PostgreSQL's bind fails the start (pgtemp
/// panics) or the identity check; either retries on a fresh port.
pub(crate) async fn pgtemp_start(builder: PgTempDBBuilder) -> Result<PgTempDB, Error> {
    let mut last_error = Error::other("pgtemp start: no attempts made");
    for _ in 0..PGTEMP_START_ATTEMPTS {
        let port = find_available_port()?;
        let attempt = builder
            .clone()
            .with_port(port)
            .with_config_param("listen_addresses", TEST_DB_ADDR);
        last_error = match tokio::task::spawn_blocking(move || attempt.start()).await {
            Ok(db) => match pgtemp_identity_check(&db).await {
                Ok(()) => return Ok(db),
                Err(e) => e,
            },
            Err(e) => Error::other(format!("pgtemp start on port {port}: {e}")),
        };
    }
    Err(last_error)
}

/// Whether the server on `db`'s port is `db` itself: its data directory must
/// be the one pgtemp created.
async fn pgtemp_identity_check(db: &PgTempDB) -> Result<(), Error> {
    let client = test_db_connect(db).await?;
    let row = client
        .query_one("SELECT current_setting('data_directory')", &[])
        .await
        .map_err(Error::other)?;
    let reported = std::fs::canonicalize(row.get::<_, String>(0))?;
    let expected = std::fs::canonicalize(db.data_dir())?;
    if reported == expected {
        Ok(())
    } else {
        Err(Error::other(format!(
            "port {} answered by {} instead of {}",
            db.db_port(),
            reported.display(),
            expected.display()
        )))
    }
}

/// Connect to a test database on [`TEST_DB_ADDR`].
pub(crate) async fn test_db_connect(db: &PgTempDB) -> Result<Client, Error> {
    let (client, connection) = Config::new()
        .host(TEST_DB_ADDR)
        .port(db.db_port())
        .user(db.db_user())
        .dbname(db.db_name())
        .connect(NoTls)
        .await
        .map_err(Error::other)?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {e}");
        }
    });
    Ok(client)
}

/// The directory of the PostgreSQL binaries origin runs on, when it is to be
/// another major version than the one on the path. The cache database always
/// runs the one on the path: it needs the `pgcache_pgrx` extension.
const ORIGIN_BIN_PATH_VAR: &str = "PGCACHE_TEST_ORIGIN_BIN";

fn origin_builder() -> PgTempDBBuilder {
    match std::env::var_os(ORIGIN_BIN_PATH_VAR) {
        Some(path) => PgTempDBBuilder::new().with_bin_path(path),
        None => PgTempDBBuilder::new(),
    }
}

pub(crate) async fn start_databases() -> Result<(TempDBs, Client), Error> {
    let db = pgtemp_start(
        origin_builder()
            .with_dbname("origin_test")
            .with_config_param("wal_level", "logical")
            .with_config_param("synchronous_commit", "on")
            // Postgres inherits a *pipe* for stderr from pgtemp, and nothing drains
            // it. Without the collector, backends log straight to that pipe; once
            // its 16 KB buffer fills, a backend blocks inside `write()` in
            // `EmitErrorReport` — mid-query, holding the client's response — until
            // something frees space. The cache DB already runs a collector; origin
            // did not, so any test that makes origin log heavily (e.g. an error per
            // query) could stall a client for tens of seconds. Give origin its own
            // syslogger so the pipe is always drained.
            .with_config_param("log_destination", "stderr")
            .with_config_param("logging_collector", "on")
            .with_config_param("log_directory", "/tmp/"),
    )
    .await?;

    let db_cache = pgtemp_start(
        PgTempDBBuilder::new()
            .with_dbname("cache_test")
            .with_config_param("log_destination", "stderr")
            .with_config_param("log_directory", "/tmp/")
            .with_config_param("logging_collector", "on")
            .with_config_param(
                "shared_preload_libraries",
                "pgcache_pgrx,pg_stat_statements",
            ),
    )
    .await?;

    // Set up pgcache_pgrx extension on cache database
    let cache_client = test_db_connect(&db_cache).await?;

    cache_client
        .execute("CREATE EXTENSION pgcache_pgrx", &[])
        .await
        .map_err(Error::other)?;

    // Set up logical replication on origin
    let origin_client = test_db_connect(&db).await?;

    // Publication and replication slot are created by pgcache's replication_provision().
    // The test only needs wal_level=logical on the origin (set in PgTempDBBuilder above).

    Ok((
        TempDBs {
            origin: db,
            cache: db_cache,
        },
        origin_client,
    ))
}

/// Spawn a pgcache process with the given extra CLI arguments.
/// Copies the default config to a temp file so each process gets its own copy
/// (prevents concurrent tests from corrupting the shared config via PUT /config).
fn pgcache_cmd(dbs: &TempDBs, listen_port: u16, metrics_port: u16, extra_args: &[&str]) -> Command {
    let listen_socket = format!("127.0.0.1:{}", listen_port);
    let metrics_socket = format!("127.0.0.1:{}", metrics_port);

    let config_path = std::env::temp_dir().join(format!("pgcache_test_{listen_port}.toml"));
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

fn pgcache_spawn(
    dbs: &TempDBs,
    listen_port: u16,
    metrics_port: u16,
    extra_args: &[&str],
) -> PgCacheProcess {
    let child = pgcache_cmd(dbs, listen_port, metrics_port, extra_args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("run pgcache");

    PgCacheProcess::new(child)
}

/// Spawn pgcache with extra environment variables (e.g. fault-injection arming).
/// Env is set on the child process only, so it cannot leak to parallel tests.
fn pgcache_spawn_env(
    dbs: &TempDBs,
    listen_port: u16,
    metrics_port: u16,
    extra_args: &[&str],
    env: &[(&str, &str)],
) -> PgCacheProcess {
    let mut cmd = pgcache_cmd(dbs, listen_port, metrics_port, extra_args);
    cmd.envs(env.iter().copied());
    let child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("run pgcache");

    PgCacheProcess::new(child)
}

/// Connect a plain TCP client to pgcache.
pub(crate) async fn pgcache_client_connect(listen_port: u16) -> Result<Client, Error> {
    let (client, connection) = Config::new()
        .host("127.0.0.1")
        .port(listen_port)
        .user("postgres")
        .dbname("origin_test")
        .connect(NoTls)
        .await
        .map_err(Error::other)?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {e}");
        }
    });

    Ok(client)
}

pub(crate) async fn connect_pgcache(
    dbs: &TempDBs,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let mut pgcache = pgcache_spawn(dbs, listen_port, metrics_port, &["--cache_policy", "fifo"]);
    proxy_wait_for_ready(&mut pgcache).map_err(Error::other)?;
    cdc_startup_wait(metrics_port).await?;
    let client = pgcache_client_connect(listen_port).await?;
    Ok((pgcache, listen_port, metrics_port, client))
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
    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let mut cmd = pgcache_cmd(dbs, listen_port, metrics_port, extra_args);
    for (name, value) in env {
        cmd.env(name, value);
    }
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
    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let mut args: Vec<&str> = vec!["--cache_policy", "fifo"];
    args.extend_from_slice(extra_args);
    let mut pgcache = pgcache_spawn(dbs, listen_port, metrics_port, &args);
    proxy_wait_for_ready(&mut pgcache).map_err(Error::other)?;
    cdc_startup_wait(metrics_port).await?;
    let client = pgcache_client_connect(listen_port).await?;
    Ok((pgcache, listen_port, metrics_port, client))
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
    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let mut pgcache = pgcache_spawn_env(dbs, listen_port, metrics_port, args, env);
    proxy_wait_for_ready(&mut pgcache).map_err(Error::other)?;
    cdc_startup_wait(metrics_port).await?;
    let client = pgcache_client_connect(listen_port).await?;
    Ok((pgcache, listen_port, metrics_port, client))
}

/// Connect to pgcache with clock eviction policy.
pub(crate) async fn connect_pgcache_clock(
    dbs: &TempDBs,
    admission_threshold: u32,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let threshold_str = admission_threshold.to_string();
    let mut pgcache = pgcache_spawn(
        dbs,
        listen_port,
        metrics_port,
        &[
            "--cache_policy",
            "clock",
            "--admission_threshold",
            &threshold_str,
        ],
    );
    proxy_wait_for_ready(&mut pgcache).map_err(Error::other)?;
    cdc_startup_wait(metrics_port).await?;
    let client = pgcache_client_connect(listen_port).await?;
    Ok((pgcache, listen_port, metrics_port, client))
}

/// Connect to pgcache that force-evicts down to `max_cached_queries` via the
/// fault-injection count cap (requires `--features fault-injection`).
pub(crate) async fn connect_pgcache_small_cache(
    dbs: &TempDBs,
    max_cached_queries: usize,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let cap = max_cached_queries.to_string();
    let mut pgcache = pgcache_spawn_env(
        dbs,
        listen_port,
        metrics_port,
        &["--cache_policy", "fifo"],
        &[("PGCACHE_FAULT_EVICTION_COUNT_CAP", &cap)],
    );
    proxy_wait_for_ready(&mut pgcache).map_err(Error::other)?;
    cdc_startup_wait(metrics_port).await?;
    let client = pgcache_client_connect(listen_port).await?;
    Ok((pgcache, listen_port, metrics_port, client))
}

/// Connect to pgcache with a table allowlist.
pub(crate) async fn connect_pgcache_allowlist(
    dbs: &TempDBs,
    allowed_tables: &str,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let mut pgcache = pgcache_spawn(
        dbs,
        listen_port,
        metrics_port,
        &["--cache_policy", "fifo", "--allowed_tables", allowed_tables],
    );
    proxy_wait_for_ready(&mut pgcache).map_err(Error::other)?;
    cdc_startup_wait(metrics_port).await?;
    let client = pgcache_client_connect(listen_port).await?;
    Ok((pgcache, listen_port, metrics_port, client))
}

/// Connect to pgcache with pinned queries (FIFO policy).
pub(crate) async fn connect_pgcache_pinned(
    dbs: &TempDBs,
    pinned_queries: &str,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let mut pgcache = pgcache_spawn(
        dbs,
        listen_port,
        metrics_port,
        &["--cache_policy", "fifo", "--pinned_queries", pinned_queries],
    );
    proxy_wait_for_ready(&mut pgcache).map_err(Error::other)?;
    cdc_startup_wait(metrics_port).await?;
    let client = pgcache_client_connect(listen_port).await?;
    Ok((pgcache, listen_port, metrics_port, client))
}

/// Connect to pgcache with pinned queries that force-evicts down to
/// `max_cached_queries` via the fault-injection count cap (FIFO policy;
/// requires `--features fault-injection`).
pub(crate) async fn connect_pgcache_pinned_small_cache(
    dbs: &TempDBs,
    pinned_queries: &str,
    max_cached_queries: usize,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let cap = max_cached_queries.to_string();
    let mut pgcache = pgcache_spawn_env(
        dbs,
        listen_port,
        metrics_port,
        &["--cache_policy", "fifo", "--pinned_queries", pinned_queries],
        &[("PGCACHE_FAULT_EVICTION_COUNT_CAP", &cap)],
    );
    proxy_wait_for_ready(&mut pgcache).map_err(Error::other)?;
    cdc_startup_wait(metrics_port).await?;
    let client = pgcache_client_connect(listen_port).await?;
    Ok((pgcache, listen_port, metrics_port, client))
}

/// Connect to pgcache with pinned queries and fault-injection environment
/// variables set on the child process (requires the binary built with
/// `--features fault-injection`).
pub(crate) async fn connect_pgcache_pinned_fault(
    dbs: &TempDBs,
    pinned_queries: &str,
    env: &[(&str, &str)],
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let mut pgcache = pgcache_spawn_env(
        dbs,
        listen_port,
        metrics_port,
        &["--cache_policy", "fifo", "--pinned_queries", pinned_queries],
        env,
    );
    proxy_wait_for_ready(&mut pgcache).map_err(Error::other)?;
    cdc_startup_wait(metrics_port).await?;
    let client = pgcache_client_connect(listen_port).await?;
    Ok((pgcache, listen_port, metrics_port, client))
}

/// Connect to pgcache with TLS enabled on the proxy.
pub(crate) async fn connect_pgcache_tls(
    dbs: &TempDBs,
) -> Result<(PgCacheProcess, u16, u16, Client), Error> {
    crypto_provider_init();

    let listen_port = find_available_port()?;
    let metrics_port = find_available_port()?;
    let mut pgcache = pgcache_spawn(
        dbs,
        listen_port,
        metrics_port,
        &[
            "--tls_cert",
            "tests/data/certs/server.crt",
            "--tls_key",
            "tests/data/certs/server.key",
            "--cache_policy",
            "fifo",
        ],
    );
    proxy_wait_for_ready(&mut pgcache).map_err(Error::other)?;
    cdc_startup_wait(metrics_port).await?;

    let cert_path = Path::new("tests/data/certs/server.crt");
    let tls_config = tls_config_with_cert(cert_path)?;
    let tls = MakeRustlsConnect::new(tls_config);

    // The certificate names `localhost`; dial the address pgcache listens on.
    let (client, connection) = Config::new()
        .host("localhost")
        .hostaddr(std::net::IpAddr::from([127, 0, 0, 1]))
        .port(listen_port)
        .user("postgres")
        .dbname("origin_test")
        .connect(tls)
        .await
        .map_err(Error::other)?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {e}");
        }
    });

    Ok((pgcache, listen_port, metrics_port, client))
}

/// Connect directly to the cache database (bypassing pgcache proxy).
/// Useful for verifying internal cache state like indexes.
pub(crate) async fn connect_cache_db(dbs: &TempDBs) -> Result<Client, Error> {
    test_db_connect(&dbs.cache).await
}
