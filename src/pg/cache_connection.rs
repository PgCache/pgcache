use std::collections::{HashSet, VecDeque};
use std::io;

use ecow::EcoString;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::bytes::{BufMut, BytesMut};
use tokio_util::codec::{Decoder, FramedRead};
use tracing::debug;

use super::protocol::PgMessage;
use super::protocol::backend::{
    AUTHENTICATION_OK, PgBackendMessageCodec, PgBackendMessageType, data_rows_first_columns,
};
use super::protocol::frontend_encode::{
    INT8_OID, SETGEN_SQL, SETGEN_STATEMENT_NAME, SETOUT_STATEMENT_NAME, TEXT_OID,
    extended_query_build, frontend_msg_append, startup_message_build, statement_name_bytes,
};
use super::protocol::session::ResultFormats;
use crate::cache::Generation;
use crate::cache::output_settings::{OUTPUT_GUCS, OutputProfile, OutputSettings, SETOUT_SQL};
use crate::cache::{CacheError, CacheResult, MapIntoReport};
use crate::oid::TypeOid;
use crate::query::ShapeKey;
use crate::query::ast::LiteralValue;
use crate::settings::PgSettings;

/// FIFO cap on named prepared statements per connection. Statements key by query
/// *shape* (PGC-294), so the working set is bounded by query-shape diversity —
/// tens to low hundreds, regardless of literal cardinality — not by the per-
/// literal fingerprint count (which the old per-fingerprint registry had to
/// actively reconcile to bound). The cap never trips in practice; it is a
/// backstop for a pathologically long-lived connection that serves an unbounded
/// stream of distinct shapes.
const PREPARED_STATEMENT_CAP: usize = 512;

/// Per-connection registry of named prepared statements, keyed by [`ShapeKey`].
/// PG prepared statements are session-local, so each connection tracks its own.
/// A shape statement queries the shared per-relation cache tables and stays valid
/// while the relation is cached; query eviction does not invalidate it, and a
/// schema change evicts every query on the relation (so the statement is simply
/// never executed again and ages out via the FIFO cap). Lifecycle is therefore
/// decoupled from cache eviction — no per-serve reconciliation against the cache.
pub(crate) struct PreparedStatements {
    /// Prepared shapes in insertion order; front = oldest (first to evict).
    order: VecDeque<ShapeKey>,
    /// Membership set for O(1) lookup; mirrors `order`.
    live: HashSet<ShapeKey>,
}

impl PreparedStatements {
    fn new() -> Self {
        Self {
            order: VecDeque::new(),
            live: HashSet::default(),
        }
    }

    fn contains(&self, key: ShapeKey) -> bool {
        self.live.contains(&key)
    }

    /// Record `key` as newly prepared on this connection. If that pushes the
    /// registry past [`PREPARED_STATEMENT_CAP`], evict the oldest shape and return
    /// its key so the caller closes that statement on the cache DB.
    fn insert(&mut self, key: ShapeKey) -> Option<ShapeKey> {
        self.order.push_back(key);
        self.live.insert(key);
        if self.order.len() > PREPARED_STATEMENT_CAP {
            let evicted = self.order.pop_front();
            if let Some(evicted) = evicted {
                self.live.remove(&evicted);
            }
            evicted
        } else {
            None
        }
    }
}

/// What `pipelined_named_query_send` put on the wire, so the caller's response
/// state machine knows which completion messages to expect.
pub(crate) struct PrepareOutcome {
    /// The rendering-settings statement was sent ahead of everything else
    /// (expect its BindComplete, one DataRow and CommandComplete). Skipped when
    /// the connection already runs under this client's settings (PGC-287).
    pub sent_setout: bool,
    /// A Parse for the rendering-settings statement was sent (expect a
    /// ParseComplete before its BindComplete). First application per connection.
    pub sent_setout_parse: bool,
    /// The generation-stamp statement was sent (source-row serves; the MV path
    /// has none).
    pub sent_setgen: bool,
    /// A Parse for the `set_config` generation-stamp statement was sent (expect a
    /// ParseComplete before its BindComplete). First serve per connection only.
    pub sent_setgen_parse: bool,
    /// A Parse for the SELECT was sent (expect a ParseComplete).
    pub sent_parse: bool,
    /// A Close for a FIFO-evicted shape statement was sent ahead of the SELECT
    /// (expect a CloseComplete before the SELECT's ParseComplete).
    pub sent_close: bool,
}

/// Raw TCP connection to the cache database with PG protocol framing.
///
/// Avoids per-row overhead of tokio-postgres by providing direct access
/// to the underlying stream and codec for zero-copy frame forwarding.
pub(crate) struct CacheConnection {
    pub stream: TcpStream,
    pub read_buf: BytesMut,
    pub codec: PgBackendMessageCodec,
    /// Recycled SQL assembly buffer. The worker clears and rewrites this on every
    /// cache hit (the SELECT body + optional `LIMIT $1 OFFSET $2`), avoiding
    /// per-request String allocations.
    pub sql_buf: String,
    /// Recycled wire-encode buffer. Every serve clears and rebuilds the pipelined
    /// message group (set_config + optional Close + Parse/Bind/Execute + Sync)
    /// here, so the per-hit allocation is amortized to zero at steady state.
    pub write_buf: BytesMut,
    /// Named prepared statements (`pgc_<fp>`) live on this connection, FIFO-capped.
    pub(crate) prepared: PreparedStatements,
    /// Whether the `pgc_setgen` generation-stamp statement has been Parsed on this
    /// connection yet (parsed once, then Bind+Execute'd per serve — PGC-235).
    pub(crate) setgen_parsed: bool,
    /// Whether the `pgc_setout` rendering-settings statement has been Parsed
    /// on this connection yet (PGC-287).
    pub(crate) setout_parsed: bool,
    /// The rendering settings this session currently runs under, so a serve
    /// for a client on the same settings sends nothing to apply them.
    pub(crate) applied_output: Option<OutputProfile>,
}

/// The non-read-half state of a [`CacheConnection`], held aside while its read
/// half is wrapped in a `FramedRead` for a serve and restored by
/// [`CacheConnection::from_framed`]. Opaque to callers — they only carry it
/// between [`CacheConnection::into_framed`] and `from_framed`.
pub(crate) struct ParkedConnection {
    sql_buf: String,
    write_buf: BytesMut,
    prepared: PreparedStatements,
    setgen_parsed: bool,
    setout_parsed: bool,
    applied_output: Option<OutputProfile>,
}

/// One source-row serve: the prepared shape to execute and what to bind.
pub(crate) struct NamedQuerySend<'a> {
    pub(crate) shape_key: ShapeKey,
    pub(crate) generation: Generation,
    /// Applied before the SELECT so the cache DB renders as origin would.
    pub(crate) output: &'a OutputSettings,
    /// The shape's `$1..$k` literals.
    pub(crate) literals: &'a [LiteralValue],
    pub(crate) limit_text: Option<&'a str>,
    pub(crate) offset_text: Option<&'a str>,
    pub(crate) include_describe: bool,
    /// The client's result format codes, bound as given.
    pub(crate) result_formats: &'a ResultFormats,
}

impl CacheConnection {
    /// Move the read half (`stream` + `codec`) into a `FramedRead`, reusing the
    /// recycled `read_buf`, and return it alongside the parked rest of the
    /// connection. `with_capacity(.., 0)` so `FramedRead` doesn't allocate its
    /// default 8 KiB read buffer — we immediately swap in `read_buf`, which would
    /// otherwise drop that fresh allocation every serve.
    pub(crate) fn into_framed(
        self,
    ) -> (
        FramedRead<TcpStream, PgBackendMessageCodec>,
        ParkedConnection,
    ) {
        let mut framed = FramedRead::with_capacity(self.stream, self.codec, 0);
        *framed.read_buffer_mut() = self.read_buf;
        (
            framed,
            ParkedConnection {
                sql_buf: self.sql_buf,
                write_buf: self.write_buf,
                prepared: self.prepared,
                setgen_parsed: self.setgen_parsed,
                setout_parsed: self.setout_parsed,
                applied_output: self.applied_output,
            },
        )
    }

    /// Reassemble a `CacheConnection` from a `FramedRead` and the parked state
    /// returned by [`into_framed`](Self::into_framed).
    pub(crate) fn from_framed(
        framed: FramedRead<TcpStream, PgBackendMessageCodec>,
        parked: ParkedConnection,
    ) -> Self {
        let parts = framed.into_parts();
        Self {
            stream: parts.io,
            read_buf: parts.read_buf,
            codec: parts.codec,
            sql_buf: parked.sql_buf,
            write_buf: parked.write_buf,
            prepared: parked.prepared,
            setgen_parsed: parked.setgen_parsed,
            setout_parsed: parked.setout_parsed,
            applied_output: parked.applied_output,
        }
    }

    /// Connect to the cache database and complete the PG startup handshake.
    /// Assumes trust authentication (no password exchange).
    pub(crate) async fn connect(settings: &PgSettings) -> CacheResult<Self> {
        let addr = format!("{}:{}", settings.host, settings.port);
        let stream = TcpStream::connect(&addr)
            .await
            .map_into_report::<CacheError>()?;
        let _ = stream.set_nodelay(true);

        let mut conn = Self {
            stream,
            read_buf: BytesMut::with_capacity(64 * 1024),
            codec: PgBackendMessageCodec::default(),
            sql_buf: String::with_capacity(1024),
            write_buf: BytesMut::with_capacity(4096),
            prepared: PreparedStatements::new(),
            setgen_parsed: false,
            setout_parsed: false,
            applied_output: None,
        };

        // Send startup message
        let startup = startup_message_build(&settings.user, &settings.database)?;
        conn.stream
            .write_all(&startup)
            .await
            .map_into_report::<CacheError>()?;

        // Read until ReadyForQuery — trust auth sends:
        // AuthenticationOk → ParameterStatus* → BackendKeyData → ReadyForQuery
        conn.startup_handshake().await?;

        debug!(
            "cache connection established to {}:{}",
            settings.host, settings.port
        );
        Ok(conn)
    }

    /// Read one framed backend message, awaiting more bytes as needed. Errors on
    /// EOF (connection closed mid-stream).
    pub(crate) async fn frame_next(&mut self) -> CacheResult<PgMessage<PgBackendMessageType>> {
        loop {
            if let Some(msg) = self
                .codec
                .decode(&mut self.read_buf)
                .map_err(|_| CacheError::InvalidMessage)?
            {
                return Ok(msg);
            }
            let n = self
                .stream
                .read_buf(&mut self.read_buf)
                .await
                .map_into_report::<CacheError>()?;
            if n == 0 {
                return Err(CacheError::IoError(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "cache connection closed mid-stream",
                ))
                .into());
            }
        }
    }

    /// Read startup responses until ReadyForQuery is received.
    async fn startup_handshake(&mut self) -> CacheResult<()> {
        loop {
            let msg = self.frame_next().await?;
            #[allow(clippy::wildcard_enum_match_arm)]
            match msg.message_type {
                PgBackendMessageType::Authentication => {
                    // Verify it's AuthenticationOk (auth type at bytes 5..9)
                    let auth_type = msg
                        .data
                        .get(5..9)
                        .and_then(|b| b.try_into().ok())
                        .map(i32::from_be_bytes)
                        .unwrap_or(-1);
                    if auth_type != AUTHENTICATION_OK {
                        return Err(CacheError::InvalidMessage.into());
                    }
                }
                PgBackendMessageType::ReadyForQuery => return Ok(()),
                PgBackendMessageType::ErrorResponse => {
                    return Err(CacheError::InvalidMessage.into());
                }
                // Skip ParameterStatus, BackendKeyData, NegotiateProtocolVersion, etc.
                _ => {}
            }
        }
    }

    /// Send a pipelined generation-stamp + a *named* prepared-statement
    /// Bind/Execute for the SELECT in `self.sql_buf` (which must already carry
    /// the trailing `LIMIT $1 OFFSET $2` placeholders), all under a single Sync.
    ///
    /// The generation is set via a prepared `SELECT set_config('mem.query_generation',
    /// $1, false)` (PGC-235) rather than a per-hit simple-query `SET`: the
    /// statement is parsed once per connection, and folding it into the same
    /// extended pipeline as the SELECT removes the SET's per-hit parse/plan *and*
    /// its separate implicit-transaction boundary. `pgcache_pgrx`'s CustomScan
    /// reads the GUC at scan-begin to record scanned rows under the generation, so
    /// this must run before the SELECT — pipeline order guarantees that.
    ///
    /// The SELECT in `self.sql_buf` is the shape SQL, carrying `$1..$k` for the
    /// shape's literals followed by `$(k+1)`/`$(k+2)` for `LIMIT`/`OFFSET`.
    /// `literal_params` binds `$1..$k` (text format, all non-NULL by construction);
    /// `limit_text`/`offset_text` bind the trailing two (None → NULL = no limit /
    /// offset 0). The literal params are Parsed with type OID 0 (inferred from
    /// context); the LIMIT/OFFSET pair is typed `int8`.
    ///
    /// A Parse is emitted for the SELECT only the first time `shape_key`'s statement
    /// is used on this connection; the set_config Parse only the first time anything
    /// is served on this connection.
    ///
    /// If preparing this shape evicts the oldest shape from the FIFO cap, a `Close`
    /// for the evicted statement is pipelined so its CloseComplete precedes the
    /// SELECT response. Returns a [`PrepareOutcome`] so the caller's response state
    /// machine knows which completion messages to expect. Built into the recycled
    /// `write_buf`, sent in one write.
    pub(crate) async fn pipelined_named_query_send(
        &mut self,
        query: NamedQuerySend<'_>,
    ) -> CacheResult<PrepareOutcome> {
        let send_parse = !self.prepared.contains(query.shape_key);
        let name = statement_name_bytes(query.shape_key);
        let close_victim = if send_parse {
            self.prepared.insert(query.shape_key)
        } else {
            None
        };

        self.write_buf.clear();
        let (sent_setout, sent_setout_parse) = self.output_settings_append(query.output)?;
        let sent_setgen_parse = self.generation_stamp_append(query.generation)?;
        if let Some(victim_key) = close_victim {
            self.statement_close_append(victim_key)?;
        }

        // Params: the shape's `$1..$k` literals (rendered inline, OID 0 inferred)
        // then `LIMIT`/`OFFSET` typed `int8`. Borrowed slices only — no per-hit
        // allocation.
        extended_query_build(
            &mut self.write_buf,
            &name,
            &self.sql_buf,
            send_parse,
            query.literals,
            &[INT8_OID, INT8_OID],
            &[query.limit_text, query.offset_text],
            query.include_describe,
            query.result_formats,
            true, // single trailing Sync for the whole pipeline
        )?;

        self.stream
            .write_all(&self.write_buf)
            .await
            .map_into_report::<CacheError>()?;

        Ok(PrepareOutcome {
            sent_setout,
            sent_setout_parse,
            sent_setgen: true,
            sent_setgen_parse,
            sent_parse: send_parse,
            sent_close: close_victim.is_some(),
        })
    }

    /// Append the generation stamp: prepared `set_config(...)`
    /// (parse-on-first-use), bound to the generation as text, no Describe —
    /// its one-row result is consumed by the caller's state machine. No
    /// trailing Sync (shared). Returns whether the Parse was sent.
    pub(crate) fn generation_stamp_append(&mut self, generation: Generation) -> CacheResult<bool> {
        let send_setgen_parse = !self.setgen_parsed;
        self.setgen_parsed = true;
        let mut gen_buf = itoa::Buffer::new();
        let gen_text = gen_buf.format(generation.get());
        extended_query_build(
            &mut self.write_buf,
            SETGEN_STATEMENT_NAME,
            SETGEN_SQL,
            send_setgen_parse,
            &[],
            &[TEXT_OID],
            &[Some(gen_text)],
            false,                    // no Describe
            &ResultFormats::Implicit, // text result (consumed)
            false,                    // no Sync — shared with the SELECT
        )?;
        Ok(send_setgen_parse)
    }

    /// Close a FIFO-evicted shape statement ahead of the SELECT so its
    /// CloseComplete precedes the SELECT response.
    fn statement_close_append(&mut self, victim_key: ShapeKey) -> CacheResult<()> {
        let victim_name = statement_name_bytes(victim_key);
        frontend_msg_append(&mut self.write_buf, b'C', |b| {
            b.put_u8(b'S'); // close a prepared statement
            b.put_slice(&victim_name);
            b.put_u8(0);
            Ok(())
        })
    }

    /// Append the rendering-settings statement to `write_buf` unless the
    /// session already runs under `output`'s values: a prepared
    /// `set_config(…)` per setting (parse-on-first-use), bound as text, no
    /// Describe, no Sync (shared with what follows). Returns what was sent.
    pub(crate) fn output_settings_append(
        &mut self,
        output: &OutputSettings,
    ) -> CacheResult<(bool, bool)> {
        let profile = output.profile();
        if self.applied_output == Some(profile) {
            return Ok((false, false));
        }
        let send_parse = !self.setout_parsed;
        let values: [Option<&str>; OUTPUT_GUCS.len()] =
            std::array::from_fn(|i| output.values().get(i).map(EcoString::as_str));
        extended_query_build(
            &mut self.write_buf,
            SETOUT_STATEMENT_NAME,
            SETOUT_SQL,
            send_parse,
            &[],
            &[TEXT_OID; OUTPUT_GUCS.len()],
            &values,
            false,                    // no Describe
            &ResultFormats::Implicit, // text result (consumed)
            false,                    // no Sync — shared with what follows
        )?;
        self.setout_parsed = true;
        self.applied_output = Some(profile);
        crate::metrics::handles()
            .cache
            .serve_settings_applied
            .increment(1);
        Ok((true, send_parse))
    }

    /// Start a pipeline of statements in `write_buf`, sent by
    /// [`pipeline_send`](Self::pipeline_send).
    pub(crate) fn pipeline_clear(&mut self) {
        self.write_buf.clear();
    }

    /// Append an unnamed statement to the pipeline: `literals` bind `$1..$k`
    /// and `tail_params`, typed `tail_param_oids`, the parameters after them.
    /// No Describe, no Sync.
    pub(crate) fn unnamed_statement_append(
        &mut self,
        sql: &str,
        literals: &[LiteralValue],
        tail_param_oids: &[TypeOid],
        tail_params: &[Option<&str>],
        result_formats: &ResultFormats,
    ) -> CacheResult<()> {
        extended_query_build(
            &mut self.write_buf,
            b"",
            sql,
            true,
            literals,
            tail_param_oids,
            tail_params,
            false,
            result_formats,
            false,
        )
    }

    /// End the pipeline with a Sync and send it.
    pub(crate) async fn pipeline_send(&mut self) -> CacheResult<()> {
        frontend_msg_append(&mut self.write_buf, b'S', |_| Ok(()))?;
        self.stream
            .write_all(&self.write_buf)
            .await
            .map_into_report::<CacheError>()
    }

    /// Send `sql` as a simple Query.
    pub(crate) async fn simple_query_send(&mut self, sql: &str) -> CacheResult<()> {
        self.write_buf.clear();
        frontend_msg_append(&mut self.write_buf, b'Q', |b| {
            b.put_slice(sql.as_bytes());
            b.put_u8(0);
            Ok(())
        })?;
        self.stream
            .write_all(&self.write_buf)
            .await
            .map_into_report::<CacheError>()
    }

    /// Extended-protocol serve with an *unnamed* statement and no parameters for
    /// the SELECT in `self.sql_buf` (MV reads: no generation SET — MV tables
    /// aren't `pgcache_pgrx`-tracked — and the LIMIT is baked into the SQL).
    /// Built into the recycled `write_buf`.
    pub(crate) async fn extended_query_unnamed_send(
        &mut self,
        output: &OutputSettings,
        include_describe: bool,
        result_formats: &ResultFormats,
    ) -> CacheResult<PrepareOutcome> {
        self.write_buf.clear();
        let (sent_setout, sent_setout_parse) = self.output_settings_append(output)?;
        extended_query_build(
            &mut self.write_buf,
            b"",
            &self.sql_buf,
            true,
            &[],
            &[],
            &[],
            include_describe,
            result_formats,
            true, // MV path is standalone — terminate with its own Sync
        )?;
        self.stream
            .write_all(&self.write_buf)
            .await
            .map_into_report::<CacheError>()?;
        Ok(PrepareOutcome {
            sent_setout,
            sent_setout_parse,
            sent_setgen: false,
            sent_setgen_parse: false,
            sent_parse: true,
            sent_close: false,
        })
    }

    /// Reset the session `mem.query_generation` GUC to 0 (simple query, drained
    /// through `ReadyForQuery`). The serve path sets it with session scope
    /// (`SETGEN_SQL`, `is_local=false`), so a pooled connection carries the last
    /// serve's generation; without this reset an `EXPLAIN ANALYZE` would execute
    /// the pgcache_pgrx custom scan at that generation and stamp the GC tracker
    /// (PGC-345).
    async fn generation_reset(&mut self) -> CacheResult<()> {
        self.write_buf.clear();
        frontend_msg_append(&mut self.write_buf, b'Q', |b| {
            b.put_slice(b"SET mem.query_generation TO 0");
            b.put_u8(0);
            Ok(())
        })?;
        self.stream
            .write_all(&self.write_buf)
            .await
            .map_into_report::<CacheError>()?;
        loop {
            if self.frame_next().await?.message_type == PgBackendMessageType::ReadyForQuery {
                return Ok(());
            }
        }
    }

    /// Run an already-`EXPLAIN`-wrapped statement via an unnamed extended-protocol
    /// query, binding `literals` as `$1..$k`, and collect the `QUERY PLAN` rows
    /// (PGC-345). Resets `mem.query_generation` to 0 first (see
    /// [`generation_reset`](Self::generation_reset)) so an `EXPLAIN ANALYZE`
    /// cannot stamp the pgcache_pgrx generation tracker. The response is read
    /// through `ReadyForQuery`, leaving the connection protocol-clean for reuse;
    /// a cache-DB `ErrorResponse` is captured rather than failing the connection.
    /// Not a hot path — clarity over zero-copy.
    pub(crate) async fn explain_collect(
        &mut self,
        explain_sql: &str,
        literals: &[LiteralValue],
    ) -> CacheResult<ExplainOutcome> {
        self.generation_reset().await?;

        self.write_buf.clear();
        extended_query_build(
            &mut self.write_buf,
            b"",
            explain_sql,
            true,
            literals,
            &[],
            &[],
            true, // Describe('P'): the plan's RowDescription is returned, then consumed here
            &ResultFormats::Implicit, // text results
            true, // standalone Sync
        )?;
        self.stream
            .write_all(&self.write_buf)
            .await
            .map_into_report::<CacheError>()?;

        let mut plan = Vec::new();
        let mut cache_error: Option<String> = None;
        loop {
            let frame = self.frame_next().await?;
            #[allow(clippy::wildcard_enum_match_arm)]
            match frame.message_type {
                // The codec batches consecutive DataRow messages into one frame,
                // so extract every row's plan line, not just the first.
                PgBackendMessageType::DataRows => {
                    data_rows_first_columns(&frame.data, &mut plan);
                }
                PgBackendMessageType::ErrorResponse => {
                    cache_error = Some(error_response_display(&frame.data));
                }
                PgBackendMessageType::ReadyForQuery => break,
                _ => {}
            }
        }

        Ok(match cache_error {
            Some(message) => ExplainOutcome::CacheError(message),
            None => ExplainOutcome::Plan(plan),
        })
    }
}

/// Outcome of [`CacheConnection::explain_collect`].
pub(crate) enum ExplainOutcome {
    /// Plan text — one entry per `QUERY PLAN` row from the cache DB.
    Plan(Vec<String>),
    /// The cache DB rejected the statement (bad EXPLAIN options, or the cache
    /// table was dropped during an eviction race). Carries a display message.
    CacheError(String),
}

/// Render a backend `ErrorResponse` frame to `[<sqlstate>] <message>` for display.
/// Fields are `code (1 byte) | value (null-terminated)`, list terminated by a 0
/// code; only `C` (SQLSTATE) and `M` (message) are read.
fn error_response_display(data: &[u8]) -> String {
    let mut sqlstate: Option<&str> = None;
    let mut message: Option<&str> = None;
    let mut payload = data.get(5..).unwrap_or_default();
    while let Some((&code, rest)) = payload.split_first() {
        if code == 0 {
            break;
        }
        let end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
        let value = std::str::from_utf8(rest.get(..end).unwrap_or_default()).unwrap_or("");
        match code {
            b'C' => sqlstate = Some(value),
            b'M' => message = Some(value),
            _ => {}
        }
        payload = rest.get(end + 1..).unwrap_or_default();
    }
    match (sqlstate, message) {
        (Some(code), Some(text)) => format!("[{code}] {text}"),
        (None, Some(text)) => text.to_owned(),
        (Some(code), None) => format!("[{code}]"),
        (None, None) => "cache DB error".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_prepared_statements_insert_tracks_membership_no_eviction_under_cap() {
        let mut p = PreparedStatements::new();
        assert_eq!(p.insert(ShapeKey::from_raw(10)), None);
        assert_eq!(p.insert(ShapeKey::from_raw(20)), None);
        assert_eq!(p.insert(ShapeKey::from_raw(30)), None);
        assert!(
            p.contains(ShapeKey::from_raw(10))
                && p.contains(ShapeKey::from_raw(20))
                && p.contains(ShapeKey::from_raw(30))
        );
        assert!(!p.contains(ShapeKey::from_raw(40)));
    }

    #[test]
    fn test_prepared_statements_evicts_oldest_at_cap() {
        let mut p = PreparedStatements::new();
        for i in 0..PREPARED_STATEMENT_CAP as u64 {
            assert_eq!(p.insert(ShapeKey::from_raw(i)), None);
        }
        // One past the cap evicts the oldest (shape 0), returned for the caller to
        // close; everything else stays.
        assert_eq!(
            p.insert(ShapeKey::from_raw(PREPARED_STATEMENT_CAP as u64)),
            Some(ShapeKey::from_raw(0))
        );
        assert!(!p.contains(ShapeKey::from_raw(0)));
        assert!(p.contains(ShapeKey::from_raw(1)));
        assert!(p.contains(ShapeKey::from_raw(PREPARED_STATEMENT_CAP as u64)));
    }
}
