//! A request whose portal outlives it (ADR-076): a row-limited Execute
//! inside a transaction block, or a Bind that none of its unit's frames run.
//! The serve keeps what the portal's later Executes read. For an Execute the
//! query is read for one row past the limit first; a result that fits is the
//! whole answer, and a longer one is stored in a snapshot table and its first
//! page read back from there. A Bind's result is stored whole, and nothing of
//! it is sent. Nothing reaches the client before the result is known to be
//! safe to answer, so every failure up to then still falls back to origin.
//!
//! A serve told how many rows to keep stores no more of a longer result
//! and sends nothing: origin holds the portal for the rest, and the first
//! page is read once the stored rows are known to be origin's (ADR-077).

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio_util::bytes::{Bytes, BytesMut};

use super::pipeline_frames::{ClientWriter, PipelineFrames};
use super::{leading_replies, row_count_bind_text, serve_query_send};
use crate::cache::messages::{DescribeReply, PortalRun};
use crate::cache::mv::{MvServe, MvServePlan, mv_serve_sql_into};
use crate::cache::portal_proof::ReadStamp;
use crate::cache::portal_snapshot::{
    KeptQuery, OriginRest, PortalSnapshot, SnapshotTable, StoredPortal, TableClaim,
    row_description_column_types,
};
use crate::cache::query::RowLimit;
use crate::cache::query_cache::ServeRequest;
use crate::cache::runtime::serve_pool::ConnectionGuard;
use crate::cache::types::CacheStateView;
use crate::cache::{CacheError, CacheResult};
use crate::pg::cache_connection::CacheConnection;
use crate::pg::protocol::PgMessage;
use crate::pg::protocol::backend::{
    PgBackendMessageType, data_rows_first_columns, data_rows_prefix,
};
use crate::pg::protocol::encode::PORTAL_SUSPENDED_MSG;
use crate::pg::protocol::frontend_encode::INT8_OID;
use crate::pg::protocol::session::ResultFormats;
use crate::query::QueryShape;

/// Most bytes of rows held back while finding out whether a result fits its
/// first page; past it, the result is stored.
const PROBE_BYTES_MAX: usize = 1 << 20;

/// Bound on a kept serve. Storing a result writes every row of it, so this
/// is well past the hit path's stall bound.
const KEPT_SERVE_TIMEOUT: Duration = Duration::from_secs(120);

/// What a kept serve did.
pub(crate) enum KeptOutcome {
    /// The client has its first page; the record answers the rest.
    Served(StoredPortal),
    /// Nothing was sent; the record holds the first rows of a longer
    /// result, and origin is to hold the portal for the rest.
    Prefix(StoredPortal),
    /// Nothing was sent; origin answers.
    Forward,
}

/// Serve a request whose portal outlives it, keeping what the portal's
/// later Executes read. A failure after bytes reached the client is
/// `ServeAbandonedInBlock`: the client got an error and the connection
/// closes.
pub(crate) async fn handle_kept_query(
    mut guard: ConnectionGuard,
    msg: &mut ServeRequest,
    state_view: &CacheStateView,
) -> CacheResult<KeptOutcome> {
    let mut sent = false;
    let served = match guard.conn.as_mut() {
        Some(conn) => {
            let serve = KeptServe {
                conn,
                msg: &mut *msg,
                state_view,
                sent: &mut sent,
            };
            tokio::time::timeout(KEPT_SERVE_TIMEOUT, serve.run())
                .await
                .unwrap_or_else(|_| Err(CacheError::Write.into()))
        }
        None => Err(CacheError::NoConnection.into()),
    };
    match served {
        Ok(outcome) => {
            guard.release().await?;
            Ok(outcome)
        }
        Err(e) => {
            guard.poisoned = true;
            if sent {
                ClientWriter::new(&mut msg.client_socket, &mut sent)
                    .error_send()
                    .await;
                return Err(CacheError::ServeAbandonedInBlock.into());
            }
            Err(e)
        }
    }
}

/// The rows the request's Execute reads; `None` for a Bind, which reads no
/// rows yet.
fn execute_rows(portal_run: PortalRun) -> CacheResult<Option<u64>> {
    match portal_run {
        PortalRun::Limit(max_rows) => Ok(Some(u64::from(max_rows.get()))),
        PortalRun::Store => Ok(None),
        PortalRun::Whole => Err(CacheError::InvalidMessage.into()),
    }
}

/// One kept serve: its connection, its request, and whether any byte may
/// have reached the client.
struct KeptServe<'a> {
    conn: &'a mut CacheConnection,
    msg: &'a mut ServeRequest,
    state_view: &'a CacheStateView,
    sent: &'a mut bool,
}

/// What the probe told a kept serve of its result.
struct KeptResult {
    row_description: Bytes,
    reply: KeptReply,
    /// See [`execute_rows`].
    max_rows: Option<u64>,
}

impl KeptServe<'_> {
    async fn run(self) -> CacheResult<KeptOutcome> {
        let max_rows = execute_rows(self.msg.portal_run)?;
        // A Bind's probe reads no rows: it describes the result, and its
        // parameter values fail here, before anything is sent.
        let probe_rows = max_rows.map_or(0, |max_rows| max_rows.saturating_add(1));
        let probe = probe_read(self.conn, self.msg, probe_rows).await?;
        let row_description = probe
            .row_description
            .clone()
            .ok_or(CacheError::InvalidMessage)?;
        let result = KeptResult {
            reply: KeptReply {
                leading: leading_replies(self.msg),
                row_description: matches!(self.msg.describe, DescribeReply::Portal)
                    .then(|| row_description.clone()),
                trailing: self.msg.trailing_rfq(),
            },
            row_description,
            max_rows,
        };
        match max_rows.filter(|max_rows| probe.answers(*max_rows)) {
            Some(max_rows) => self.probe_answer(probe, max_rows, result).await,
            None => self.result_store(result).await,
        }
    }

    /// Answer an Execute whose whole result the probe read.
    async fn probe_answer(
        self,
        probe: Probe,
        max_rows: u64,
        result: KeptResult,
    ) -> CacheResult<KeptOutcome> {
        let end = if probe.count == max_rows {
            Bytes::from_static(PORTAL_SUSPENDED_MSG)
        } else {
            probe.command_complete.ok_or(CacheError::InvalidMessage)?
        };
        let mut client = ClientWriter::new(&mut self.msg.client_socket, self.sent);
        result.reply.head_push(&mut client);
        client.push(probe.rows);
        client.push(end);
        result.reply.trailing_push(&mut client);
        client.flush().await?;
        Ok(KeptOutcome::Served(StoredPortal {
            row_description: result.row_description,
            rows: probe.count,
            position: probe.count,
            snapshot: None,
            origin: None,
        }))
    }

    /// Store the result in a snapshot table, and answer by how many rows
    /// that came to.
    async fn result_store(mut self, result: KeptResult) -> CacheResult<KeptOutcome> {
        let state_view = self.state_view;
        let snapshots = &state_view.portal_snapshots;
        let Some(snapshot) = snapshot_claim(self.conn, state_view, &result.row_description).await?
        else {
            return Ok(KeptOutcome::Forward);
        };
        let kept_rows = self.msg.kept_rows;
        // Stamped ahead of the read that fills the table.
        let stamp =
            kept_rows.and_then(|_| ReadStamp::take(state_view, &self.msg.bound.relation_oids()));
        let rows_max = kept_rows.unwrap_or(snapshots.max_rows);
        let write = self
            .snapshot_write_send(&snapshot, rows_max, result.max_rows)
            .await?;
        let mut frames = PipelineFrames::default();
        let stored = stored_rows_read(&mut frames, self.conn, write.insert).await?;

        if let Some(kept) = kept_rows.filter(|kept| stored > *kept) {
            frames.drain(self.conn).await?;
            let prefix = StoredPortal {
                row_description: result.row_description,
                rows: kept,
                position: 0,
                snapshot: Some(Arc::new(snapshot)),
                origin: None,
            };
            return Ok(prefix_outcome(self.msg, state_view, stamp, prefix));
        }
        if stored > snapshots.max_rows {
            state_view.over_cap_mark(self.msg.fingerprint, self.msg.generation);
            crate::metrics::handles()
                .cache
                .portal_snapshot_forward_over_cap
                .increment(1);
            drop(snapshot);
            frames.drain(self.conn).await?;
            return Ok(KeptOutcome::Forward);
        }

        let page_rows = result.max_rows.map_or(0, |max_rows| stored.min(max_rows));
        let mut client = ClientWriter::new(&mut self.msg.client_socket, self.sent);
        result.reply.head_push(&mut client);
        match write.page.zip(result.max_rows) {
            Some((statement, max_rows)) => {
                let page = FirstPage {
                    statement,
                    rows: page_rows,
                    max_rows,
                };
                page.relay(&mut frames, self.conn, &mut client).await?;
            }
            // A Bind sends no rows.
            None => frames.drain(self.conn).await?,
        }
        result.reply.trailing_push(&mut client);
        client.flush().await?;
        crate::metrics::handles()
            .cache
            .portal_snapshot_stored
            .increment(1);
        Ok(KeptOutcome::Served(StoredPortal {
            row_description: result.row_description,
            rows: stored,
            position: page_rows,
            snapshot: (page_rows < stored).then(|| Arc::new(snapshot)),
            origin: None,
        }))
    }
}

/// How many rows the write pipeline's insert stored.
async fn stored_rows_read(
    frames: &mut PipelineFrames,
    conn: &mut CacheConnection,
    insert: usize,
) -> CacheResult<u64> {
    loop {
        let Some((statement, frame)) = frames.next(conn).await? else {
            return Err(CacheError::InvalidMessage.into());
        };
        if statement == insert && frame.message_type == PgBackendMessageType::CommandComplete {
            return command_complete_rows(&frame.data)
                .ok_or_else(|| CacheError::InvalidMessage.into());
        }
    }
}

/// The outcome of a serve that stored the first rows of a longer result as
/// `prefix`: origin holds the portal for the rest, if the stored rows can
/// be proven origin's.
fn prefix_outcome(
    msg: &ServeRequest,
    state_view: &CacheStateView,
    stamp: Option<ReadStamp>,
    prefix: StoredPortal,
) -> KeptOutcome {
    let query = KeptQuery {
        fingerprint: msg.fingerprint,
        generation: msg.generation,
    };
    let Some(stamp) = stamp else {
        // A change to the query's relations was being applied.
        state_view.growth_vote(query);
        crate::metrics::handles()
            .cache
            .portal_snapshot_forward_unproven
            .increment(1);
        return KeptOutcome::Forward;
    };
    crate::metrics::handles()
        .cache
        .portal_snapshot_partial
        .increment(1);
    KeptOutcome::Prefix(StoredPortal {
        origin: Some(OriginRest {
            query,
            stamp,
            read: None,
            proven: false,
        }),
        ..prefix
    })
}

/// The first page's read among the write pipeline's statements.
struct FirstPage {
    statement: usize,
    /// Rows the page holds.
    rows: u64,
    /// The Execute's row limit.
    max_rows: u64,
}

impl FirstPage {
    /// Send the page's rows as they arrive and then the Execute's end,
    /// reading the pipeline to its end.
    async fn relay(
        &self,
        frames: &mut PipelineFrames,
        conn: &mut CacheConnection,
        client: &mut ClientWriter<'_>,
    ) -> CacheResult<()> {
        let mut read = 0;
        while let Some((statement, frame)) = frames.next(conn).await? {
            if statement != self.statement {
                continue;
            }
            if frame.message_type == PgBackendMessageType::DataRows {
                read += data_rows_prefix(&frame.data, u64::MAX).rows;
                client.push(frame.data);
                client.flush().await?;
            } else if frame.message_type == PgBackendMessageType::CommandComplete {
                if read != self.rows {
                    return Err(CacheError::InvalidMessage.into());
                }
                if self.rows == self.max_rows {
                    client.push(Bytes::from_static(PORTAL_SUSPENDED_MSG));
                } else {
                    client.push(frame.data);
                }
            }
        }
        Ok(())
    }
}

/// The replies around the first page's rows.
struct KeptReply {
    leading: [Option<Bytes>; 4],
    /// Sent when the client described the portal.
    row_description: Option<Bytes>,
    trailing: Option<&'static [u8]>,
}

impl KeptReply {
    fn head_push(&self, client: &mut ClientWriter<'_>) {
        for reply in self.leading.iter().flatten() {
            client.push(reply.clone());
        }
        if let Some(row_description) = &self.row_description {
            client.push(row_description.clone());
        }
    }

    fn trailing_push(&self, client: &mut ClientWriter<'_>) {
        if let Some(rfq) = self.trailing {
            client.push(Bytes::from_static(rfq));
        }
    }
}

/// The query's first rows, held back until it is known whether they are
/// the whole result.
#[derive(Default)]
struct Probe {
    row_description: Option<Bytes>,
    rows: BytesMut,
    count: u64,
    /// The rows outgrew [`PROBE_BYTES_MAX`] and were dropped.
    overflow: bool,
    command_complete: Option<Bytes>,
}

impl Probe {
    /// Whether the rows read are the whole answer to an Execute of
    /// `max_rows` rows.
    fn answers(&self, max_rows: u64) -> bool {
        !self.overflow && self.count <= max_rows
    }

    fn frame_take(&mut self, frame: PgMessage<PgBackendMessageType>) {
        let message_type = frame.message_type;
        if message_type == PgBackendMessageType::RowDescription {
            self.row_description = Some(frame.data.freeze());
        } else if message_type == PgBackendMessageType::DataRows {
            self.count += data_rows_prefix(&frame.data, u64::MAX).rows;
            if self.overflow || self.rows.len() + frame.data.len() > PROBE_BYTES_MAX {
                self.overflow = true;
                self.rows = BytesMut::new();
            } else {
                self.rows.unsplit(frame.data);
            }
        } else if message_type == PgBackendMessageType::CommandComplete {
            self.command_complete = Some(frame.data.freeze());
        }
    }
}

/// Read at most `rows` rows of the query, described.
async fn probe_read(
    conn: &mut CacheConnection,
    msg: &ServeRequest,
    rows: u64,
) -> CacheResult<Probe> {
    let limit = msg.limit.count_capped(rows);
    let prepare = serve_query_send(conn, msg, limit, true).await?;
    let select = usize::from(prepare.sent_setout) + usize::from(prepare.sent_setgen);
    let mut frames = PipelineFrames::default();
    let mut probe = Probe::default();
    while let Some((statement, frame)) = frames.next(conn).await? {
        if statement == select {
            probe.frame_take(frame);
        }
    }
    Ok(probe)
}

/// A new snapshot for a result described by `row_description`, creating
/// its table if this serve is the first to need it; `None` when the result
/// cannot be stored now.
async fn snapshot_claim(
    conn: &mut CacheConnection,
    state_view: &CacheStateView,
    row_description: &[u8],
) -> CacheResult<Option<PortalSnapshot>> {
    let m = &crate::metrics::handles().cache;
    let snapshots = &state_view.portal_snapshots;
    if snapshots.max_rows == 0 {
        m.portal_snapshot_forward_disabled.increment(1);
        return Ok(None);
    }
    // The cache volume is over its limit: nothing more is written to it,
    // and a table dropped for the space is not created again.
    if state_view.disk_throttle.load(Ordering::Relaxed) {
        m.portal_snapshot_forward_disk_pressure.increment(1);
        return Ok(None);
    }
    let column_types =
        row_description_column_types(row_description).ok_or(CacheError::InvalidMessage)?;
    let table = match snapshots.table_claim(&column_types) {
        TableClaim::Ready(table) => table,
        TableClaim::Create(creation) => {
            let Some(table) = creation.table().cloned() else {
                return Ok(None);
            };
            snapshot_table_create(conn, &table).await?;
            let Some(table) = creation.ready() else {
                return Ok(None);
            };
            table
        }
        TableClaim::Pending => {
            m.portal_snapshot_forward_table_pending.increment(1);
            return Ok(None);
        }
        TableClaim::Failed | TableClaim::Collision => {
            m.portal_snapshot_forward_table_failed.increment(1);
            return Ok(None);
        }
    };
    Ok(Some(snapshots.snapshot_open(table)))
}

/// Create `table` and its index, its result columns typed as the cache
/// database names their types.
async fn snapshot_table_create(
    conn: &mut CacheConnection,
    table: &SnapshotTable,
) -> CacheResult<()> {
    let type_names = column_type_names_read(conn, table).await?;
    conn.simple_query_send(&table_ddl(table, &type_names))
        .await?;
    PipelineFrames::default().drain(conn).await
}

/// The cache database's name for the type of each of `table`'s result
/// columns.
async fn column_type_names_read(
    conn: &mut CacheConnection,
    table: &SnapshotTable,
) -> CacheResult<Vec<String>> {
    let mut type_oids = String::new();
    let mut type_modifiers = String::new();
    for (i, (type_oid, type_modifier)) in table.column_types.iter().enumerate() {
        let separator = if i == 0 { "" } else { "," };
        let _ = write!(type_oids, "{separator}{type_oid}");
        let _ = write!(type_modifiers, "{separator}{type_modifier}");
    }
    conn.simple_query_send(&format!(
        "SELECT format_type(o, m) FROM unnest('{{{type_oids}}}'::oid[], \
         '{{{type_modifiers}}}'::int4[]) WITH ORDINALITY AS t(o, m, i) ORDER BY i"
    ))
    .await?;
    let mut type_names = Vec::with_capacity(table.column_types.len());
    let mut frames = PipelineFrames::default();
    while let Some((_, frame)) = frames.next(conn).await? {
        if frame.message_type == PgBackendMessageType::DataRows {
            data_rows_first_columns(&frame.data, &mut type_names);
        }
    }
    if type_names.len() != table.column_types.len() {
        return Err(CacheError::InvalidMessage.into());
    }
    Ok(type_names)
}

/// The statements that create `table` and its index.
fn table_ddl(table: &SnapshotTable, type_names: &[String]) -> String {
    let mut ddl = format!(
        "CREATE UNLOGGED TABLE IF NOT EXISTS {} (portal_id int8 NOT NULL, rn int8 NOT NULL",
        table.name
    );
    for (i, type_name) in type_names.iter().enumerate() {
        let _ = write!(ddl, ", c{} {type_name}", i + 1);
    }
    let _ = write!(
        ddl,
        "); CREATE INDEX IF NOT EXISTS {} ON {} (portal_id, rn)",
        table.index_name(),
        table.name
    );
    ddl
}

/// Where the write pipeline's statements are among its CommandCompletes.
struct SnapshotWrite {
    insert: usize,
    /// The first page's read, when there is one.
    page: Option<usize>,
}

impl KeptServe<'_> {
    /// Send the write of the result's first `rows_max` rows and one more
    /// into `snapshot`, and the read of its first `page_rows` rows, if any,
    /// under the client's settings and one Sync: the read sees the write,
    /// and a failure leaves nothing stored.
    async fn snapshot_write_send(
        &mut self,
        snapshot: &PortalSnapshot,
        rows_max: u64,
        page_rows: Option<u64>,
    ) -> CacheResult<SnapshotWrite> {
        let (conn, msg) = (&mut *self.conn, &*self.msg);
        let limit = msg.limit.count_capped(rows_max.saturating_add(1));
        let mut portal_id = itoa::Buffer::new();
        let target = SnapshotTarget {
            table: snapshot.table(),
            portal_id: portal_id.format(snapshot.portal_id()),
        };

        conn.pipeline_clear();
        let (sent_setout, _) = conn.output_settings_append(&msg.output_settings)?;
        let mut insert = usize::from(sent_setout);
        match &msg.mv {
            MvServe::Mv(plan) => target.mv_insert_append(conn, plan, limit)?,
            MvServe::SourceRow => {
                conn.generation_stamp_append(msg.generation)?;
                insert += 1;
                target.source_row_insert_append(conn, &msg.serve_shape, limit)?;
            }
        }
        if let Some(page_rows) = page_rows {
            target.page_read_append(conn, page_rows, &msg.result_formats)?;
        }
        conn.pipeline_send().await?;
        Ok(SnapshotWrite {
            insert,
            page: page_rows.map(|_| insert + 1),
        })
    }
}

/// The rows of one portal in a snapshot table, as the write pipeline's
/// statements address them.
struct SnapshotTarget<'a> {
    table: &'a SnapshotTable,
    /// The portal's id as bind text.
    portal_id: &'a str,
}

impl SnapshotTarget<'_> {
    /// The insert of `select`'s rows, numbered in the order the read emits
    /// them, under the portal id bound as `$portal_parameter`.
    fn insert_sql(&self, portal_parameter: usize, select: impl std::fmt::Display) -> String {
        format!(
            "INSERT INTO {} SELECT ${portal_parameter}, row_number() OVER (), q.* FROM ({select}) q",
            self.table.name
        )
    }

    /// Append the insert of a result read from its materialized view.
    fn mv_insert_append(
        &self,
        conn: &mut CacheConnection,
        plan: &MvServePlan,
        limit: RowLimit,
    ) -> CacheResult<()> {
        let mut select = String::new();
        mv_serve_sql_into(&mut select, plan, limit);
        conn.unnamed_statement_append(
            &self.insert_sql(1, select),
            &[],
            &[INT8_OID],
            &[Some(self.portal_id)],
            &ResultFormats::Implicit,
        )
    }

    /// Append the insert of a result read from source rows.
    fn source_row_insert_append(
        &self,
        conn: &mut CacheConnection,
        shape: &QueryShape,
        limit: RowLimit,
    ) -> CacheResult<()> {
        let literal_count = shape.literals.len();
        let select = format_args!(
            "{} LIMIT ${} OFFSET ${}",
            shape.sql,
            literal_count + 1,
            literal_count + 2
        );
        let sql = self.insert_sql(literal_count + 3, select);
        let mut limit_itoa = itoa::Buffer::new();
        let mut offset_itoa = itoa::Buffer::new();
        let limit_text = row_count_bind_text(limit.count, &mut limit_itoa);
        let offset = (limit.offset > 0).then_some(limit.offset);
        let offset_text = row_count_bind_text(offset, &mut offset_itoa);
        conn.unnamed_statement_append(
            &sql,
            &shape.literals,
            &[INT8_OID, INT8_OID, INT8_OID],
            &[limit_text, offset_text, Some(self.portal_id)],
            &ResultFormats::Implicit,
        )
    }

    /// Append the read of the portal's first `page_rows` rows.
    fn page_read_append(
        &self,
        conn: &mut CacheConnection,
        page_rows: u64,
        result_formats: &ResultFormats,
    ) -> CacheResult<()> {
        let mut page_rows_itoa = itoa::Buffer::new();
        conn.unnamed_statement_append(
            &self.table.page_sql(),
            &[],
            &[INT8_OID, INT8_OID, INT8_OID],
            &[
                Some(self.portal_id),
                Some("0"),
                Some(page_rows_itoa.format(page_rows)),
            ],
            result_formats,
        )
    }
}

/// The row count a CommandComplete reports: the last word of its tag.
fn command_complete_rows(data: &[u8]) -> Option<u64> {
    let tag = data.get(5..data.len().checked_sub(1)?)?;
    let count = tag.rsplit(|byte| *byte == b' ').next()?;
    std::str::from_utf8(count).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command_complete(tag: &str) -> Vec<u8> {
        let mut frame = vec![b'C'];
        frame.extend_from_slice(
            &u32::try_from(tag.len() + 5)
                .expect("frame length fits")
                .to_be_bytes(),
        );
        frame.extend_from_slice(tag.as_bytes());
        frame.push(0);
        frame
    }

    #[test]
    fn test_command_complete_rows_reads_the_count() {
        assert_eq!(
            command_complete_rows(&command_complete("INSERT 0 1500")),
            Some(1500)
        );
        assert_eq!(
            command_complete_rows(&command_complete("SELECT 7")),
            Some(7)
        );
        assert_eq!(command_complete_rows(&command_complete("BEGIN")), None);
        assert_eq!(command_complete_rows(b"C"), None);
    }
}
