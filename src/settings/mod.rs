use std::error::Error;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use error_set::error_set;
use rootcause::Report;
use serde::{Deserialize, Serialize};

mod cli;
mod dynamic;
mod table_filter;
mod toml_file;

#[cfg(test)]
mod tests;

pub use dynamic::{
    DEFAULT_ADMISSION_THRESHOLD, DynamicConfig, DynamicConfigHandle, DynamicConfigInputs,
    DynamicConfigPatch, LogReloadHandle, StaticConfigSnapshot,
};
pub use table_filter::{TableFilter, TableVerdict};
pub use toml_file::config_file_dynamic_update;

error_set! {
    ConfigError := {
        ArgumentError(BoxedError),
        /// The config file does not parse. Carries the parser's message and
        /// the line, never the document: the file holds passwords, and the
        /// toml errors render the offending line or the whole input.
        #[display("config file: {message}")]
        TomlParse {
            message: String,
        },

        #[display("Missing argument: {name}")]
        ArgumentMissing{ name: &'static str},
        IoError(io::Error),
    }
}

/// A config file parse error located in `content` by `span`, as the `toml`
/// and `toml_edit` parsers report it. A key no table takes is an error, and
/// the message says so when it is a top-level key written below a `[table]`
/// header, which TOML reads as a key of that table.
pub(super) fn toml_parse_error(
    message: &str,
    span: Option<std::ops::Range<usize>>,
    content: &str,
) -> ConfigError {
    let line = span.filter(|span| span.end > 0).map(|span| {
        content
            .get(..span.start)
            .map_or(1, |before| before.matches('\n').count() + 1)
    });
    let located = match line {
        Some(line) => format!("{message} at line {line}"),
        None => message.to_owned(),
    };
    let message = match misplaced_top_level_key_find(message) {
        Some(key) => format!(
            "{located} (`{key}` is a top-level key and must come before the first [table] header)"
        ),
        None => located,
    };
    ConfigError::TomlParse { message }
}

/// The key an "unknown field" message names, when the top level of the
/// config file takes that key: it was written below a `[table]` header,
/// which TOML reads as a key of that table.
fn misplaced_top_level_key_find(message: &str) -> Option<&str> {
    let key = message.strip_prefix("unknown field `")?.split('`').next()?;
    let bare = !key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    // A document of the key alone fails on something else when the top
    // level knows the key, so the set of keys is never listed twice.
    let known = bare
        && toml::from_str::<SettingsToml>(&format!("{key} = 0"))
            .is_err_and(|e| !e.message().starts_with("unknown field"));
    known.then_some(key)
}

/// Concrete wrapper around an arbitrary boxed error so it satisfies the
/// `std::error::Error` bound that `error_set` now requires on source variants
/// (a bare `Box<dyn Error>` trait object is unsized and does not implement it).
#[derive(Debug)]
pub struct BoxedError(Box<dyn Error + Send + Sync + 'static>);

impl BoxedError {
    fn new(error: impl Into<Box<dyn Error + Send + Sync + 'static>>) -> Self {
        Self(error.into())
    }
}

impl fmt::Display for BoxedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl Error for BoxedError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.0.source()
    }
}

/// Result type with location-tracking error reports for configuration operations.
pub type ConfigResult<T> = Result<T, Report<ConfigError>>;

impl From<lexopt::Error> for ConfigError {
    fn from(error: lexopt::Error) -> Self {
        Self::ArgumentError(BoxedError::new(error))
    }
}

/// SSL/TLS connection mode for PostgreSQL connections.
///
/// Matches PostgreSQL semantics:
/// - `disable`: no encryption
/// - `require`: encrypt but don't verify the server certificate
/// - `verify-full`: encrypt and verify the server certificate against trusted CAs
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SslMode {
    /// No TLS encryption (default for backwards compatibility)
    #[default]
    Disable,
    /// Require TLS encryption, but don't verify the server certificate.
    /// Matches PostgreSQL's `sslmode=require`.
    Require,
    /// Require TLS encryption and verify the server certificate against trusted CAs.
    /// Matches PostgreSQL's `sslmode=verify-full`.
    VerifyFull,
}

/// How a TLS connection checks the server certificate. Only the encrypting
/// [`SslMode`]s have one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsVerification {
    /// `sslmode=require`: encrypt without verifying the certificate.
    None,
    /// `sslmode=verify-full`: verify the certificate against trusted CAs.
    Full,
}

impl SslMode {
    /// The certificate check for an encrypting mode; `None` for `Disable`.
    pub fn tls_verification(self) -> Option<TlsVerification> {
        match self {
            SslMode::Disable => None,
            SslMode::Require => Some(TlsVerification::None),
            SslMode::VerifyFull => Some(TlsVerification::Full),
        }
    }
}

/// Error returned when parsing an invalid SSL mode string
#[derive(Debug, Clone)]
pub struct ParseSslModeError(String);

impl fmt::Display for ParseSslModeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid SSL mode: '{}', expected 'disable', 'require', or 'verify-full'",
            self.0
        )
    }
}

impl Error for ParseSslModeError {}

/// Cache eviction policy
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CachePolicy {
    /// FIFO eviction: oldest-registered query evicted first, no admission gating
    Fifo,
    /// CLOCK eviction: second-chance algorithm with frequency-based admission
    #[default]
    Clock,
}

/// Error returned when parsing an invalid cache policy string
#[derive(Debug, Clone)]
pub struct ParseCachePolicyError(String);

impl fmt::Display for ParseCachePolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid cache policy: '{}', expected 'fifo' or 'clock'",
            self.0
        )
    }
}

impl Error for ParseCachePolicyError {}

impl FromStr for CachePolicy {
    type Err = ParseCachePolicyError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "fifo" => Ok(CachePolicy::Fifo),
            "clock" => Ok(CachePolicy::Clock),
            _ => Err(ParseCachePolicyError(s.to_owned())),
        }
    }
}

pub const DEFAULT_PUBLICATION_NAME: &str = "pgcache_pub";
pub const DEFAULT_SLOT_NAME: &str = "pgcache_slot";

impl FromStr for SslMode {
    type Err = ParseSslModeError;

    /// Parse SSL mode from string (case-insensitive)
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "disable" => Ok(SslMode::Disable),
            "require" => Ok(SslMode::Require),
            "verify-full" | "verify_full" => Ok(SslMode::VerifyFull),
            _ => Err(ParseSslModeError(s.to_owned())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgSettings {
    pub host: String,
    pub port: u16,
    pub user: String,
    #[serde(default)]
    pub password: Option<String>,
    pub database: String,
    #[serde(default)]
    pub ssl_mode: SslMode,
}

impl PgSettings {
    /// The Unix socket this connection uses when `host` is a socket directory:
    /// a host starting with `/`, as libpq reads it. `None` for a TCP host, and
    /// always on a platform without Unix sockets.
    pub fn unix_socket_path(&self) -> Option<PathBuf> {
        (cfg!(unix) && self.host.starts_with('/'))
            .then(|| Path::new(&self.host).join(format!(".s.PGSQL.{}", self.port)))
    }

    /// Where this connection goes, for log lines: `host:port` or the socket path.
    pub fn endpoint(&self) -> PgEndpoint<'_> {
        PgEndpoint(self)
    }
}

/// Displays a [`PgSettings`] connection target; see [`PgSettings::endpoint`].
pub struct PgEndpoint<'a>(&'a PgSettings);

impl fmt::Display for PgEndpoint<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0.unix_socket_path() {
            Some(path) => write!(f, "{}", path.display()),
            None => write!(f, "{}:{}", self.0.host, self.0.port),
        }
    }
}

/// Partial PostgreSQL settings where all fields are optional.
/// Used for replication settings that cascade defaults from origin.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgSettingsPartial {
    pub host: Option<String>,
    pub port: Option<u16>,
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    pub database: Option<String>,
    #[serde(default)]
    pub ssl_mode: Option<SslMode>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CdcSettings {
    pub publication_name: String,
    pub slot_name: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListenSettings {
    pub socket: SocketAddr,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsSettings {
    pub socket: SocketAddr,
}

/// Internal struct for TOML deserialization with optional replication settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SettingsToml {
    origin: PgSettings,
    #[serde(default)]
    replication: Option<PgSettingsPartial>,
    /// Optional: the image's entrypoint gives the cache connection by flag.
    #[serde(default)]
    cache: Option<PgSettings>,
    cdc: CdcSettings,
    listen: ListenSettings,
    num_workers: usize,
    cache_size: Option<usize>,
    #[serde(default)]
    tls_cert: Option<PathBuf>,
    #[serde(default)]
    tls_key: Option<PathBuf>,
    #[serde(default)]
    metrics: Option<MetricsSettings>,
    #[serde(default)]
    log_level: Option<String>,
    #[serde(default)]
    cache_policy: Option<CachePolicy>,
    #[serde(default)]
    admission_threshold: Option<u32>,
    /// Materialized-view size gate: a Measure query is materialized iff
    /// `result_rows × mv_size_ratio ≤ source_rows` at first population.
    /// Defaults to 10.
    #[serde(default)]
    mv_size_ratio: Option<u32>,
    /// Materialized-view compute-avoidance gate: a `Gated` query is materialized
    /// iff its origin-population source-row count is `>= mv_compute_min_rows`.
    /// Defaults to 1000.
    #[serde(default)]
    mv_compute_min_rows: Option<u64>,
    /// Total-bytes budget for the in-process hot-result cache (PGC-236).
    /// 0 disables in-memory result memoization. Defaults to a quarter of the
    /// memory budget, at least 64 MiB.
    #[serde(default)]
    memo_cache_size: Option<usize>,
    /// Optional absolute RSS ceiling (bytes) for registration throttling.
    /// Omitted → 80% of detected RAM. Can only lower the effective ceiling.
    #[serde(default)]
    memory_limit: Option<usize>,
    /// Optional cap (bytes) on cache-volume space used; over it, pgcache
    /// throttles registration and drops tables. Omitted → auto from free space.
    #[serde(default)]
    disk_limit: Option<usize>,
    /// Only cache queries referencing these tables.
    /// Supports both unqualified ("orders") and schema-qualified ("audit.orders") names.
    /// If omitted or empty, all tables are cacheable.
    #[serde(default)]
    allowed_tables: Option<Vec<String>>,
    /// Never cache queries referencing these tables; wins over
    /// `allowed_tables`. Same name forms. If omitted or empty, no table is
    /// excluded.
    #[serde(default)]
    excluded_tables: Option<Vec<String>>,
    /// Queries to pin in cache at startup. Pinned queries are pre-registered,
    /// protected from eviction, and auto-readmitted after CDC invalidation.
    #[serde(default)]
    pinned_queries: Option<Vec<String>>,
    /// Tables to pin in cache at startup. Syntactic sugar — each table name is
    /// expanded to `SELECT * FROM {table}` and merged with `pinned_queries`.
    #[serde(default)]
    pinned_tables: Option<Vec<String>>,
    /// Enable anonymous telemetry (default: true). Set to false to disable.
    #[serde(default)]
    telemetry: Option<bool>,
    /// Minimum (and initial) population worker count. Defaults to
    /// `max(num_workers, 2)`.
    #[serde(default)]
    population_workers_min: Option<usize>,
    /// Ceiling for the elastic population worker pool. Defaults to
    /// `num_workers * 8`; never below `population_workers_min`.
    #[serde(default)]
    population_workers_max: Option<usize>,
    /// Seconds between polls of the origin's role catalog for membership
    /// and attribute changes, which the schema-change signal cannot report
    /// (PGC-548). 0 disables the poll. Defaults to 5.
    #[serde(default)]
    role_poll_interval: Option<u64>,
    /// Most rows a row-limited Execute's result may store in the cache
    /// database for the pages that follow (ADR-076); a larger result goes to
    /// origin. 0 disables storing. Defaults to 1,000,000.
    #[serde(default)]
    portal_snapshot_max_rows: Option<u64>,
}

/// The origin-side subset of [`Settings`] that `--check` needs. Cache-side
/// settings are not required, so a check runs without an embedded cache.
#[derive(Debug, Clone)]
pub struct PreflightSettings {
    pub origin: PgSettings,
    pub replication: PgSettings,
    pub cdc: CdcSettings,
    pub table_filter: TableFilter,
}

/// What the binary was asked to do, decided by the CLI.
pub enum RunMode {
    Serve(Box<Settings>),
    Check(Box<PreflightSettings>),
    /// `--cleanup`: remove this instance's replication slot and publication
    /// from origin and exit; with `--purge`, the shared event triggers and
    /// schema too.
    Cleanup {
        settings: Box<PreflightSettings>,
        purge: bool,
    },
    /// `--healthcheck`: probe the admin socket of a running pgcache and exit.
    Healthcheck(SocketAddr),
    /// `--origin_locale`: print origin's database locale on one line and exit;
    /// the image's entrypoint picks its cache PostgreSQL flavour from it.
    OriginLocale(Box<PreflightSettings>),
}

#[derive(Debug, Clone)]
pub struct Settings {
    pub origin: PgSettings,
    /// Replication connection settings. Defaults to origin if not specified.
    /// Each field cascades from origin if not explicitly set.
    pub replication: PgSettings,
    pub cache: PgSettings,
    pub cdc: CdcSettings,
    pub listen: ListenSettings,
    pub num_workers: usize,
    /// TLS certificate file path (PEM format) for client connections
    pub tls_cert: Option<PathBuf>,
    /// TLS private key file path (PEM format) for client connections
    pub tls_key: Option<PathBuf>,
    /// Prometheus metrics endpoint configuration
    pub metrics: Option<MetricsSettings>,
    /// Runtime-adjustable configuration (cache_size, cache_policy, etc.)
    /// Backed by ArcSwap for lock-free reads on the hot path.
    pub dynamic: DynamicConfigHandle,
    /// Queries to pin in cache at startup. Pinned queries are pre-registered,
    /// protected from eviction, and auto-readmitted after CDC invalidation.
    pub pinned_queries: Option<Vec<String>>,
    /// Enable anonymous telemetry (default: true).
    /// Disable via CLI --telemetry_off, TOML telemetry = false, or env PGCACHE_TELEMETRY=off.
    pub telemetry: bool,
    /// Minimum (and initial) population worker count. Population tasks are
    /// origin-I/O-bound, so this floor is deliberately decoupled from
    /// `num_workers` (CPU sizing). Set via CLI --population_workers_min, TOML
    /// population_workers_min, or env PGCACHE_POPULATION_WORKERS_MIN; defaults
    /// to `max(num_workers, 2)`.
    pub population_workers_min: usize,
    /// Ceiling for the elastic population worker pool — the origin-protection
    /// bound on concurrent population SELECTs. Set via CLI
    /// --population_workers_max, TOML population_workers_max, or env
    /// PGCACHE_POPULATION_WORKERS_MAX; defaults to `num_workers * 8`, and is
    /// clamped to at least `population_workers_min`.
    pub population_workers_max: usize,
    /// How often the writer polls the origin's role catalog for membership
    /// and attribute changes, which no schema-change signal reports
    /// (PGC-548); a change forgets every cached privilege verdict. Zero
    /// disables the poll. Set via CLI --role_poll_interval SECONDS, TOML
    /// role_poll_interval, or env PGCACHE_ROLE_POLL_INTERVAL; defaults to
    /// 5 seconds.
    pub role_poll_interval: Duration,
    /// Most rows a row-limited Execute's result may store in the cache
    /// database for the pages that follow (ADR-076); a larger result goes to
    /// origin, and 0 disables storing. Set via CLI --portal_snapshot_max_rows,
    /// TOML portal_snapshot_max_rows, or env PGCACHE_PORTAL_SNAPSHOT_MAX_ROWS;
    /// defaults to 1,000,000.
    pub portal_snapshot_max_rows: u64,
}
