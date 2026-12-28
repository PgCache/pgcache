//! Per-test PostgreSQL clusters. A data directory is built once per
//! PostgreSQL version and copied for each cluster, so no test pays for
//! `initdb`.

#[cfg(target_os = "macos")]
use std::{ffi::CString, os::unix::ffi::OsStrExt};
use std::{
    fs::{self, File},
    io::Error,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    time::{Duration, Instant},
};

use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use tempfile::TempDir;
use tokio_postgres::{Client, Config, NoTls};

use super::process::find_available_port;

/// The one address test clusters listen on and every client dials. A server
/// that also listened on `::1` would start even with the `127.0.0.1` side of
/// its port taken, so a `127.0.0.1` client could reach another test's
/// cluster instead (PGC-471).
pub(super) const CLUSTER_ADDR: &str = "127.0.0.1";

const CLUSTER_USER: &str = "postgres";

/// The database the template holds. A cluster under another name creates
/// its own at start.
const TEMPLATE_DATABASE: &str = "origin_test";

/// Part of the template's name: raise it when the template's recipe changes,
/// so a template built by the old recipe is not reused.
const TEMPLATE_REVISION: u32 = 1;

/// Attempts to start a cluster on a fresh port before giving up.
const START_ATTEMPTS: usize = 5;

const READY_TIMEOUT: Duration = Duration::from_secs(30);
const READY_POLL: Duration = Duration::from_millis(5);

const DATA_DIRECTORY: &str = "data";
const SERVER_LOG: &str = "server.log";

/// The settings every test cluster runs under: nothing durable, since the
/// files do not outlive the test.
const SERVER_PARAMS: &[(&str, &str)] = &[
    ("listen_addresses", CLUSTER_ADDR),
    ("fsync", "off"),
    ("synchronous_commit", "off"),
    ("full_page_writes", "off"),
    ("autovacuum", "off"),
];

/// A PostgreSQL installation: the directory its binaries are in, or the
/// one on the path.
#[derive(Clone, Default)]
struct Binaries {
    directory: Option<PathBuf>,
}

impl Binaries {
    fn command(&self, name: &str) -> Command {
        match &self.directory {
            Some(directory) => Command::new(directory.join(name)),
            None => Command::new(name),
        }
    }

    /// `postgres --version` as a file name part.
    fn version_label(&self) -> Result<String, Error> {
        let output = self.command("postgres").arg("--version").output()?;
        if !output.status.success() {
            return Err(Error::other("postgres --version failed"));
        }
        let label = String::from_utf8_lossy(&output.stdout)
            .trim()
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '.' {
                    c
                } else {
                    '-'
                }
            })
            .collect();
        Ok(label)
    }
}

/// A running `postgres`, stopped when dropped.
struct Server {
    child: Child,
}

impl Server {
    /// Signal the server and wait for it to exit. `None` if it had already
    /// exited.
    fn stop(&mut self, signal: Signal) -> Option<ExitStatus> {
        if matches!(self.child.try_wait(), Ok(Some(_))) {
            return None;
        }
        let signalled = i32::try_from(self.child.id())
            .is_ok_and(|pid| kill(Pid::from_raw(pid), signal).is_ok());
        if !signalled {
            let _ = self.child.kill();
        }
        self.child.wait().ok()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Immediate shutdown: the files are discarded, so no checkpoint.
        self.stop(Signal::SIGQUIT);
    }
}

/// A PostgreSQL cluster of one test. It stops, and its files go, when
/// dropped.
pub(crate) struct TestCluster {
    // Declared ahead of `directory`: the server stops before its files go.
    server: Server,
    directory: TempDir,
    port: u16,
    database: String,
}

impl TestCluster {
    /// A cluster whose clients use `database`.
    pub(crate) fn builder(database: &str) -> TestClusterBuilder {
        TestClusterBuilder {
            binaries: Binaries::default(),
            database: database.to_owned(),
            database_create: true,
            params: Vec::new(),
        }
    }

    pub(crate) fn db_port(&self) -> u16 {
        self.port
    }

    pub(crate) fn db_user(&self) -> &str {
        CLUSTER_USER
    }

    pub(crate) fn db_name(&self) -> &str {
        &self.database
    }

    pub(crate) fn data_dir(&self) -> PathBuf {
        self.directory.path().join(DATA_DIRECTORY)
    }
}

#[derive(Clone)]
pub(crate) struct TestClusterBuilder {
    binaries: Binaries,
    database: String,
    database_create: bool,
    params: Vec<(String, String)>,
}

impl TestClusterBuilder {
    /// Run the PostgreSQL whose binaries are in `directory`, not the one on
    /// the path.
    pub(crate) fn bin_directory(mut self, directory: impl Into<PathBuf>) -> Self {
        self.binaries.directory = Some(directory.into());
        self
    }

    /// A server setting, given on the command line after the defaults.
    pub(crate) fn param(mut self, name: &str, value: &str) -> Self {
        self.params.push((name.to_owned(), value.to_owned()));
        self
    }

    /// Leave the database for pgcache to create; `db_name` still names it.
    pub(crate) fn database_absent(mut self) -> Self {
        self.database_create = false;
        self
    }

    /// Start the cluster on a port checked free on [`CLUSTER_ADDR`]. A port
    /// taken between the check and the server's bind fails the attempt, and
    /// the next takes a fresh one.
    pub(crate) async fn start(self) -> Result<TestCluster, Error> {
        let template = template_directory(&self.binaries).await?;
        let mut last_error = Error::other("cluster start: no attempts made");
        for _ in 0..START_ATTEMPTS {
            match self.start_attempt(&template).await {
                Ok(cluster) => return Ok(cluster),
                Err(e) => last_error = e,
            }
        }
        Err(last_error)
    }

    async fn start_attempt(&self, template: &Path) -> Result<TestCluster, Error> {
        let directory = tempfile::Builder::new().prefix("pgc-").tempdir()?;
        let data = directory.path().join(DATA_DIRECTORY);
        directory_clone(template, &data)?;
        let port = find_available_port()?;
        let mut server = server_spawn(&self.binaries, &data, port, &self.params)?;
        let client = server_connect(&mut server, port, &data).await?;
        if self.database_create && self.database != TEMPLATE_DATABASE {
            client
                .batch_execute(&format!("CREATE DATABASE \"{}\"", self.database))
                .await
                .map_err(Error::other)?;
        }
        Ok(TestCluster {
            server,
            directory,
            port,
            database: self.database.clone(),
        })
    }
}

/// The template data directory for `binaries`, built if no test process has
/// built it yet. It lives under the target directory, so it outlasts the
/// run.
async fn template_directory(binaries: &Binaries) -> Result<PathBuf, Error> {
    let name = format!(
        "pg-template-{TEMPLATE_REVISION}-{}",
        binaries.version_label()?
    );
    let template = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    if !template.is_dir() {
        template_build(binaries, &template).await?;
    }
    Ok(template)
}

/// Build the template beside its final place and rename it in, so a test
/// process sees either no template or a complete one. Processes that build
/// at once each build their own, and the first rename wins.
async fn template_build(binaries: &Binaries, template: &Path) -> Result<(), Error> {
    let parent = template
        .parent()
        .ok_or_else(|| Error::other("template directory has no parent"))?;
    fs::create_dir_all(parent)?;
    let build = tempfile::Builder::new()
        .prefix("pg-template-build-")
        .tempdir_in(parent)?;
    let data = build.path().join(DATA_DIRECTORY);

    let initdb = binaries
        .command("initdb")
        .arg("-D")
        .arg(&data)
        .args(["-N", "--auth", "trust", "--username", CLUSTER_USER])
        .output()?;
    if !initdb.status.success() {
        return Err(Error::other(format!(
            "initdb failed: {}",
            String::from_utf8_lossy(&initdb.stderr)
        )));
    }

    let port = find_available_port()?;
    let mut server = server_spawn(binaries, &data, port, &[])?;
    let client = server_connect(&mut server, port, &data).await?;
    client
        .batch_execute(&format!("CREATE DATABASE {TEMPLATE_DATABASE}"))
        .await
        .map_err(Error::other)?;
    drop(client);
    // Fast shutdown checkpoints, so a copy starts without recovery.
    let clean = server
        .stop(Signal::SIGINT)
        .is_some_and(|status| status.success());
    if !clean {
        return Err(Error::other(format!(
            "template server did not shut down cleanly: {}",
            server_log_tail(&data)
        )));
    }

    match fs::rename(&data, template) {
        Ok(()) => Ok(()),
        Err(_) if template.is_dir() => Ok(()),
        Err(e) => Err(e),
    }
}

/// Copy the tree at `source` to `target`, which must not exist.
fn directory_clone(source: &Path, target: &Path) -> Result<(), Error> {
    #[cfg(target_os = "macos")]
    if tree_clonefile(source, target).is_ok() {
        return Ok(());
    }
    let _ = fs::remove_dir_all(target);
    directory_copy(source, target)
}

/// Clone the whole tree copy-on-write in one call, which APFS does about ten
/// times faster than a clone per file. Fails across volumes and on other
/// file systems.
#[cfg(target_os = "macos")]
fn tree_clonefile(source: &Path, target: &Path) -> Result<(), Error> {
    let source = CString::new(source.as_os_str().as_bytes())?;
    let target = CString::new(target.as_os_str().as_bytes())?;
    // SAFETY: both pointers are NUL-terminated paths that outlive the call.
    let result = unsafe { libc::clonefile(source.as_ptr(), target.as_ptr(), 0) };
    if result == 0 {
        Ok(())
    } else {
        Err(Error::last_os_error())
    }
}

fn directory_copy(source: &Path, target: &Path) -> Result<(), Error> {
    fs::create_dir(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let to = target.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            directory_copy(&entry.path(), &to)?;
        } else {
            fs::copy(entry.path(), &to)?;
        }
    }
    // PostgreSQL refuses a data directory others can read.
    fs::set_permissions(target, fs::metadata(source)?.permissions())
}

/// Start `postgres` on the data directory `data`. Its output goes to a file
/// beside the directory: an undrained pipe would block a backend that logs
/// past the pipe's buffer.
fn server_spawn(
    binaries: &Binaries,
    data: &Path,
    port: u16,
    params: &[(String, String)],
) -> Result<Server, Error> {
    let log = File::create(data.with_file_name(SERVER_LOG))?;
    let mut command = binaries.command("postgres");
    command
        .arg("-D")
        .arg(data)
        .arg("-c")
        .arg(format!("port={port}"))
        .arg("-c")
        .arg(format!("unix_socket_directories={}", data.display()));
    let defaults = SERVER_PARAMS.iter().copied();
    let given = params
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()));
    for (name, value) in defaults.chain(given) {
        command.arg("-c").arg(format!("{name}={value}"));
    }
    let child = command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()?;
    Ok(Server { child })
}

/// Connect to the server on `port` once it accepts connections, and prove
/// it is `server`: the data directory it reports must be `data`.
async fn server_connect(server: &mut Server, port: u16, data: &Path) -> Result<Client, Error> {
    let deadline = Instant::now() + READY_TIMEOUT;
    let client = loop {
        if let Some(status) = server.child.try_wait()? {
            return Err(Error::other(format!(
                "postgres on port {port} exited at start ({status}): {}",
                server_log_tail(data)
            )));
        }
        match maintenance_connect(port).await {
            Ok(client) => break client,
            Err(_) if Instant::now() < deadline => tokio::time::sleep(READY_POLL).await,
            Err(e) => return Err(e),
        }
    };
    let row = client
        .query_one("SELECT current_setting('data_directory')", &[])
        .await
        .map_err(Error::other)?;
    let reported = fs::canonicalize(row.get::<_, String>(0))?;
    let expected = fs::canonicalize(data)?;
    if reported == expected {
        Ok(client)
    } else {
        Err(Error::other(format!(
            "port {port} answered by {} instead of {}",
            reported.display(),
            expected.display()
        )))
    }
}

/// Connect to the `postgres` database every cluster has.
async fn maintenance_connect(port: u16) -> Result<Client, Error> {
    let (client, connection) = Config::new()
        .host(CLUSTER_ADDR)
        .port(port)
        .user(CLUSTER_USER)
        .dbname("postgres")
        .connect(NoTls)
        .await
        .map_err(Error::other)?;
    tokio::spawn(connection);
    Ok(client)
}

fn server_log_tail(data: &Path) -> String {
    let log = fs::read_to_string(data.with_file_name(SERVER_LOG)).unwrap_or_default();
    let lines: Vec<&str> = log.lines().rev().take(10).collect();
    lines.into_iter().rev().collect::<Vec<_>>().join("\n")
}
