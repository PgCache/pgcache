use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, UNIX_EPOCH};

use ecow::EcoString;
use error_set::error_set;
use postgres_replication::{
    LogicalReplicationStream,
    protocol::{
        BeginBody, CommitBody, DeleteBody, InsertBody, LogicalReplicationMessage, MessageBody,
        OriginBody, PrimaryKeepAliveBody, RelationBody, ReplicationMessage, TruncateBody, TypeBody,
        UpdateBody, XLogDataBody,
    },
};
use postgres_types::PgLsn;
use tokio::sync::Notify;
use tokio::sync::mpsc::UnboundedSender;
use tokio::{
    pin,
    time::{Interval, interval},
};
use tokio_postgres::{Client, Error};
use tokio_stream::StreamExt;
use tokio_util::bytes::Bytes;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, trace};

use crate::cache::keepalive_exchange::KeepaliveExchange;
use crate::cache::reference_settings;
use crate::oid::Oid;
use crate::pg::Lsn;
use crate::pg::cdc::{MESSAGE_PREFIX, connect_replication, stream_backend_record};
use crate::result::error_chain_format;
use crate::settings::Settings;

mod decode;
mod schema_change;

use super::{
    CacheError, CacheResult, MapIntoReport, ReportExt, messages::CdcCommand, types::StreamRelations,
};
use decode::{
    parse_delete_row_data, parse_insert_row_data, parse_relation_to_table_metadata,
    parse_update_row_data,
};
use schema_change::schema_change_parse;

error_set! {
    /// Why the replication processor stopped. A `PgError` is a stream or
    /// connection failure, resumed by reconnecting; every other variant is
    /// unrecoverable and restarts the cache. No failure skips a change.
    CdcError := {
        PgError(Error),
    } || CdcEventError

    /// A replication message the processor could not hand to the writer.
    /// Unrecoverable: skipping it would leave the cache missing a change.
    CdcEventError := {
        /// The writer exited, so nothing can apply the change.
        #[display("cache writer is gone")]
        WriterGone,
    } || CdcDecodeError

    /// A replication message pgcache cannot decode.
    CdcDecodeError := {
        #[display("binary tuple data on a text-format replication stream")]
        BinaryTupleData,
    }
}

/// Test-only CDC delivery delay (fault-injection feature, PGC-250 Slice B).
/// Once a relation is tracked, sleeps before processing each replication
/// message, so the writer's apply watermark lags behind origin — exercising the
/// deferred-Ready gate (a freshly populated query whose snapshot LSN is ahead of
/// the watermark must forward to origin, not serve a transiently-stale cache).
/// Gated on `stream_relations` so setup (before any cached query) is unaffected.
/// Compiled out without the feature.
#[cfg(feature = "fault-injection")]
async fn fault_cdc_deliver_delay(stream_relations: &StreamRelations) {
    if stream_relations.load().is_empty() {
        return;
    }
    if let Some(ms) = std::env::var("PGCACHE_FAULT_CDC_DELIVER_DELAY_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|ms| *ms > 0)
    {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
}
#[cfg(not(feature = "fault-injection"))]
async fn fault_cdc_deliver_delay(_stream_relations: &StreamRelations) {}

/// Handles Change Data Capture (CDC) processing from PostgreSQL logical replication.
/// Processes replication messages and synchronizes changes with the cache database.
/// The handles a CDC processor shares with the rest of the cache subsystem;
/// cloned into each (re)connected processor.
#[derive(Clone)]
pub(super) struct CdcProcessorHandles {
    pub(super) cdc_tx: UnboundedSender<CdcCommand>,
    pub(super) stream_relations: StreamRelations,
    pub(super) watermark_nudge: Arc<Notify>,
    pub(super) received_lsn: Arc<AtomicU64>,
    pub(super) keepalives: Arc<KeepaliveExchange>,
}

pub(super) struct CdcProcessor {
    cdc_client: Client,
    publication_name: EcoString,
    slot_name: EcoString,

    cdc_tx: UnboundedSender<CdcCommand>,
    /// The relations whose rows the writer applies (maintained by writer).
    stream_relations: StreamRelations,
    /// Partitions a create signal on this stream announced. The writer adds
    /// one to `stream_relations` when it handles the signal, which may be
    /// after this processor has decoded the partition's first rows.
    announced_partitions: HashSet<Oid>,

    last_received_lsn: Lsn,
    /// Highest LSN whose XLogData has been decoded by this processor and
    /// whose CdcCommands have been enqueued to the writer. Distinct from
    /// the writer's `last_applied_lsn`, which only advances after the
    /// writer has actually executed the resulting cache mutations.
    last_decoded_lsn: Lsn,
    /// Highest position acknowledged to origin for this slot. Starts from
    /// what was acknowledged before this stream, so a drop before its first
    /// status update is still compared against the slot's real position.
    last_flushed_lsn: Lsn,
    keep_alive_timer: Interval,
    last_flush_sent: Option<Instant>,
    keep_alive_sent_count: u64,
    /// Signalled by the writer when a populated query is gated on the apply
    /// watermark; prompts an immediate reply-requested standby status update so
    /// the server returns its current `wal_end`, advancing the watermark within
    /// a round-trip (PGC-250 Slice B).
    watermark_nudge: Arc<Notify>,
    /// Shared publication of `last_received_lsn` for the read-after-write
    /// gate's forward attribution (PGC-440); see `CacheStateView::received_lsn`.
    received_lsn_shared: Arc<AtomicU64>,
    keepalives: Arc<KeepaliveExchange>,
    /// The highest keepalive ticket the last reply-requested status update
    /// covered, until the keepalive that answers it arrives.
    answer_pending: Option<u64>,
    /// The highest ticket a mark sent to the writer has answered.
    answer_sent: u64,
    /// Between a Begin and its Commit. A keepalive in there answers no
    /// ticket: the writer publishes one only between source transactions.
    transaction_open: bool,
}

impl CdcProcessor {
    /// Connect a processor for the slot. `acknowledged_lsn` is the highest
    /// position already acknowledged for it: the slot's confirmed position
    /// at first start, the previous stream's on a reconnect.
    pub(super) async fn new(
        settings: &Settings,
        handles: CdcProcessorHandles,
        acknowledged_lsn: Lsn,
    ) -> CacheResult<Self> {
        let CdcProcessorHandles {
            cdc_tx,
            stream_relations,
            watermark_nudge,
            received_lsn: received_lsn_shared,
            keepalives,
        } = handles;
        let origin_cdc_client = connect_replication(&settings.replication, "CDC replication")
            .await
            .map_into_report::<CacheError>()
            .attach_loc("connecting to origin for CDC")?;
        stream_backend_record(&origin_cdc_client)
            .await
            .map_into_report::<CacheError>()
            .attach_loc("reading the CDC stream's backend pid")?;
        // pgoutput renders row text under this session: ISO dates and the
        // reference zone are what the typed comparator parses (PGC-478).
        reference_settings::pin(&origin_cdc_client, "CDC replication").await?;

        // Create keep-alive timer with 30-second interval (hardcoded for POC)
        let mut timer = interval(Duration::from_secs(30));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        Ok(Self {
            cdc_client: origin_cdc_client,
            publication_name: settings.cdc.publication_name.as_str().into(),
            slot_name: settings.cdc.slot_name.as_str().into(),
            cdc_tx,
            stream_relations,
            announced_partitions: HashSet::new(),
            last_received_lsn: Lsn::from_raw(0),
            last_decoded_lsn: Lsn::from_raw(0),
            last_flushed_lsn: acknowledged_lsn,
            keep_alive_timer: timer,
            last_flush_sent: None,
            keep_alive_sent_count: 0,
            watermark_nudge,
            received_lsn_shared,
            keepalives,
            answer_pending: None,
            answer_sent: 0,
            transaction_open: false,
        })
    }

    /// Returns the last LSN acknowledged to PostgreSQL.
    pub(super) fn last_flushed_lsn(&self) -> Lsn {
        self.last_flushed_lsn
    }

    /// Starts the CDC replication stream and processes incoming messages.
    /// Uses tokio::select! for concurrent message processing and periodic keep-alives.
    /// Returns Ok(()) on graceful shutdown via cancellation token.
    pub(super) async fn run(&mut self, cancel: CancellationToken) -> Result<(), CdcError> {
        // Start replication stream
        let slot = self.slot_name.as_str();
        let publ = self.publication_name.as_str();
        // `messages` delivers every `pg_logical_emit_message` in the database,
        // transactional ones at their position inside the source transaction;
        // the origin event triggers signal schema changes through them.
        let query = format!(
            "START_REPLICATION SLOT {slot} LOGICAL 0/0 (proto_version '4', publication_names '{publ}', messages 'true')"
        );

        let copy_stream = self.cdc_client.copy_both_simple::<Bytes>(&query).await?;

        let stream = LogicalReplicationStream::new(copy_stream);
        pin!(stream);

        debug!("Starting CDC replication stream with keep-alive intervals");

        // One pinned `Notified` reused across the loop: recreating it per
        // iteration drops the permit a `notify_one` left when a sibling branch
        // (e.g. `stream.next`) wins the select, so a writer's watermark nudge is
        // lost and the gated population waits for the 30s keepalive (PGC-289).
        // Clone the `Arc` to a local so the borrow does not conflict with the
        // `&mut self` branches. Mirrors `cache_serve_wait` / `reply.rs`.
        let watermark_nudge = Arc::clone(&self.watermark_nudge);
        let nudge = watermark_nudge.notified();
        tokio::pin!(nudge);

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    debug!("CDC shutdown signal received");
                    break;
                }
                // Handle incoming replication messages
                msg_result = stream.next() => {
                    fault_cdc_deliver_delay(&self.stream_relations).await;
                    trace!("cdc stream result {msg_result:?}");
                    match msg_result {
                        Some(Ok(msg)) => {
                            self.process_replication_message(msg, stream.as_mut()).await?;
                            // Flush LSN progress to PostgreSQL periodically while processing
                            self.status_update_throttled(stream.as_mut()).await;
                        }
                        Some(Err(e)) => {
                            error!("Replication stream error: {}", error_chain_format(&e));
                            return Err(e.into());
                        }
                        None => {
                            debug!("Replication stream ended");
                            break;
                        }
                    }
                }
                // Handle periodic keep-alive timer
                _ = self.keep_alive_timer.tick() => {
                    debug!("Keep-alive timer tick - sending periodic status update");
                    if let Err(e) = self.send_standby_status_update(stream.as_mut(), false).await {
                        error!(
                            "Error sending periodic keep-alive: {}",
                            error_chain_format(&e),
                        );
                        // Continue despite keep-alive errors (graceful degradation)
                    }
                }
                // Writer is waiting on the apply watermark (a gated population).
                // Request an immediate server keepalive so `wal_end` (hence the
                // watermark) advances within a round-trip (PGC-250 Slice B).
                _ = &mut nudge => {
                    // Re-arm before the await so a nudge arriving during the
                    // send is not missed; coalescing a burst into one keepalive
                    // is fine — it advances the watermark for every snapshot
                    // <= wal_end.
                    nudge.set(watermark_nudge.notified());
                    // Read after re-arming: a ticket taken since is nudged
                    // for again. The sender's next keepalive answers these.
                    self.answer_pending = Some(self.keepalives.requested());
                    if let Err(e) = self.send_standby_status_update(stream.as_mut(), true).await {
                        error!(
                            "Error sending reply-requested keep-alive: {}",
                            error_chain_format(&e),
                        );
                    }
                }
            }
        }

        Ok(())
    }

    /// Updates the last received LSN from XLogData message and records lag metrics.
    async fn update_lsn(&mut self, xlog_data: &XLogDataBody<LogicalReplicationMessage>) {
        let lsn = Lsn::from_raw(xlog_data.wal_start());
        self.last_received_lsn = lsn;
        // fetch_max: the keepalive path advances the shared cursor to the
        // decoder's read position, which runs ahead of ReorderBuffer-buffered
        // transactions — their wal_start arriving later must not regress the
        // cursor (attribution would misread delivered writes as delivery lag,
        // PGC-454). Same guard after a reconnect replays lower positions.
        self.received_lsn_shared
            .fetch_max(lsn.get(), Ordering::Relaxed);
        // LSNs past 2^53 lose precision in f64 (~9 PB of WAL — irrelevant).
        #[allow(clippy::cast_precision_loss)]
        crate::metrics::handles()
            .cdc
            .received_lsn
            .set(lsn.get() as f64);

        // Calculate time-based lag: difference between server timestamp and our current time
        let server_timestamp = xlog_data.timestamp();
        let now = Self::get_pg_timestamp();
        let lag_micros = now.saturating_sub(server_timestamp);
        // Lag values are floats for Prometheus; precision past 2^53 µs (~285 yr) is irrelevant.
        #[allow(clippy::cast_precision_loss)]
        let lag_seconds = lag_micros as f64 / 1_000_000.0;
        crate::metrics::handles().cdc.lag_seconds.set(lag_seconds);

        // Byte-based lag: difference between WAL end and our last acknowledged position
        let wal_end = Lsn::from_raw(xlog_data.wal_end());
        let lag_bytes = wal_end.saturating_bytes_since(self.last_flushed_lsn);
        #[allow(clippy::cast_precision_loss)]
        crate::metrics::handles()
            .cdc
            .lag_bytes
            .set(lag_bytes as f64);

        // How long since we last acknowledged our position to PostgreSQL
        let flush_staleness = self
            .last_flush_sent
            .map_or(0.0, |t| t.elapsed().as_secs_f64());
        crate::metrics::handles()
            .cdc
            .flush_staleness
            .set(flush_staleness);
    }

    /// Marks the current LSN as decoded after successful processing.
    /// Only advances forward — keep-alive acknowledgments may have already moved
    /// past this position when the decoder read ahead of buffered transaction output.
    fn mark_lsn_decoded(&mut self) {
        let received = self.last_received_lsn;
        if received > self.last_decoded_lsn {
            self.last_decoded_lsn = received;
        }
    }

    /// Send a standby status update if at least 5 seconds have elapsed since the last one.
    async fn status_update_throttled(
        &mut self,
        stream: std::pin::Pin<&mut LogicalReplicationStream>,
    ) {
        let should_send = self
            .last_flush_sent
            .is_none_or(|t| t.elapsed() >= Duration::from_secs(5));

        if should_send && let Err(e) = self.send_standby_status_update(stream, false).await {
            error!(
                "Error sending throttled status update: {}",
                error_chain_format(&e),
            );
        }
    }

    /// Gets the current PostgreSQL timestamp in microseconds since PostgreSQL epoch (2000-01-01).
    fn get_pg_timestamp() -> i64 {
        let pg_epoch = UNIX_EPOCH + Duration::from_secs(946_684_800); // PostgreSQL epoch: 2000-01-01
        let micros = pg_epoch.elapsed().unwrap_or(Duration::ZERO).as_micros();
        i64::try_from(micros).unwrap_or(i64::MAX)
    }

    /// Sends a standby status update to PostgreSQL with current LSN progress.
    /// Returns Ok(()) on success, logs warnings on failure and continues gracefully.
    async fn send_standby_status_update(
        &mut self,
        stream: std::pin::Pin<&mut LogicalReplicationStream>,
        reply_requested: bool,
    ) -> Result<(), Error> {
        // Never acknowledge backwards: a reconnected stream replays positions
        // below what the previous one acknowledged.
        let ack_lsn = self.last_decoded_lsn.max(self.last_flushed_lsn);
        let pg_lsn = PgLsn::from(ack_lsn);
        let timestamp = Self::get_pg_timestamp();
        let reply_flag = if reply_requested { 1 } else { 0 };

        // Send standby status update: write_lsn, flush_lsn, apply_lsn all set to ack_lsn
        match stream
            .standby_status_update(pg_lsn, pg_lsn, pg_lsn, timestamp, reply_flag)
            .await
        {
            Ok(()) => {
                // Update tracking on successful send
                self.last_flushed_lsn = ack_lsn;
                #[allow(clippy::cast_precision_loss)]
                crate::metrics::handles()
                    .cdc
                    .flushed_lsn
                    .set(ack_lsn.get() as f64);
                self.last_flush_sent = Some(Instant::now());
                self.keep_alive_sent_count += 1;
                let count = self.keep_alive_sent_count;

                debug!("Sent keep-alive #{count} (LSN: {ack_lsn}, reply: {reply_flag})");

                Ok(())
            }
            Err(e) => {
                // Log warning but don't terminate CDC processing for keep-alive failures
                error!(
                    "Warning: Failed to send standby status update (LSN: {ack_lsn}, reply: {reply_flag}): {e}"
                );
                error!("CDC processing will continue despite keep-alive failure");
                Ok(()) // Return Ok to continue processing
            }
        }
    }

    /// Handles incoming keep-alive messages and sends appropriate responses.
    ///
    /// The keep-alive's `wal_end` is the logical decoder's `sentPtr` — the position of
    /// the last WAL record read by the decoder. This may be ahead of data sent to us
    /// (in-progress transactions are buffered in PostgreSQL's ReorderBuffer), but it is
    /// safe to acknowledge: on reconnect, PostgreSQL re-decodes from `confirmed_flush`
    /// and replays any buffered transactions. Advancing here keeps our LSN tracking
    /// accurate for reconnect decisions and allows the server to release retained WAL.
    async fn handle_keep_alive(
        &mut self,
        keep_alive: &PrimaryKeepAliveBody,
        stream: std::pin::Pin<&mut LogicalReplicationStream>,
    ) -> Result<(), CdcError> {
        let reply_requested = keep_alive.reply() == 1;
        let wal_end = Lsn::from_raw(keep_alive.wal_end());

        debug!(
            "Received keep-alive from PostgreSQL (wal_end: {}, reply_requested: {})",
            wal_end, reply_requested
        );

        // A ticket waits on this keepalive reaching the writer, advance or not.
        let answers = if self.transaction_open {
            None
        } else {
            self.answer_pending
                .take()
                .filter(|ticket| *ticket > self.answer_sent)
        };
        if let Some(ticket) = answers {
            self.answer_sent = ticket;
        }
        let advances = wal_end > self.last_decoded_lsn;

        // Advance our position to the decoder's read cursor. All WAL up to this point
        // has been processed by the logical decoder — any pending output is buffered
        // server-side and will be re-decoded on reconnect.
        if advances {
            self.last_received_lsn = wal_end;
            self.last_decoded_lsn = wal_end;
            self.received_lsn_shared
                .fetch_max(wal_end.get(), Ordering::Relaxed);
            #[allow(clippy::cast_precision_loss)]
            crate::metrics::handles()
                .cdc
                .received_lsn
                .set(wal_end.get() as f64);
        }
        // Forward a keep-alive mark to the writer so its applied-LSN
        // watermark can advance during idle periods (no published-table
        // transactions).
        if advances || answers.is_some() {
            self.writer_send(CdcCommand::KeepAliveMark {
                lsn: wal_end,
                answers,
            })?;
        }

        if reply_requested {
            debug!("PostgreSQL requested immediate keep-alive response");
            self.send_standby_status_update(stream, false).await?;
        }

        Ok(())
    }

    /// Processes a single replication message.
    async fn process_replication_message(
        &mut self,
        msg: ReplicationMessage<LogicalReplicationMessage>,
        stream: std::pin::Pin<&mut LogicalReplicationStream>,
    ) -> Result<(), CdcError> {
        match msg {
            ReplicationMessage::XLogData(xlog_data) => {
                crate::metrics::handles().cdc.events_processed.increment(1);
                self.update_lsn(&xlog_data).await;
                let result = match xlog_data.into_data() {
                    LogicalReplicationMessage::Begin(body) => self.process_begin(&body).await,
                    LogicalReplicationMessage::Commit(body) => self.process_commit(&body).await,
                    LogicalReplicationMessage::Origin(body) => self.process_origin(&body).await,
                    LogicalReplicationMessage::Relation(body) => self.process_relation(&body).await,
                    LogicalReplicationMessage::Type(body) => self.process_type(&body).await,
                    LogicalReplicationMessage::Insert(body) => self.process_insert(body).await,
                    LogicalReplicationMessage::Update(body) => self.process_update(body).await,
                    LogicalReplicationMessage::Delete(body) => self.process_delete(body).await,
                    LogicalReplicationMessage::Truncate(body) => self.process_truncate(&body).await,
                    LogicalReplicationMessage::Message(body) => self.process_message(&body),
                    _ => {
                        debug!("unhandled replication message type");
                        Ok::<(), CdcEventError>(())
                    }
                };
                if result.is_ok() {
                    self.mark_lsn_decoded();
                }
                Ok(result?)
            }
            ReplicationMessage::PrimaryKeepAlive(keep_alive) => {
                self.handle_keep_alive(&keep_alive, stream).await
            }
            _ => {
                error!("ReplicationMessage error: {:?}", &msg);
                Ok(())
            }
        }
    }

    /// Processes transaction begin messages.
    ///
    /// Forwards a `Begin` marker so the writer enters a source-transaction
    /// frame explicitly. The watermark does not advance here (only at
    /// `CommitMark`/`KeepAliveMark`); this is purely the frame delimiter.
    async fn process_begin(&mut self, body: &BeginBody) -> Result<(), CdcEventError> {
        self.transaction_open = true;
        self.writer_send(CdcCommand::Begin { xid: body.xid() })
    }

    /// Processes transaction commit messages.
    ///
    /// Forwards a `CommitMark` to the writer carrying the commit's `end_lsn`.
    /// The writer advances its `last_applied_lsn` watermark on this mark,
    /// guaranteeing the watermark is transaction-aligned: by the time the
    /// writer processes the mark, every mutation enqueued earlier in this
    /// transaction has been applied (mpsc preserves order).
    async fn process_commit(&mut self, body: &CommitBody) -> Result<(), CdcEventError> {
        self.transaction_open = false;
        // A keepalive inside the transaction answered nothing: ask again.
        if self.answer_pending.is_some() {
            self.watermark_nudge.notify_one();
        }
        self.writer_send(CdcCommand::CommitMark {
            lsn: Lsn::from_raw(body.end_lsn()),
        })
    }

    /// Processes origin messages.
    async fn process_origin(&self, _body: &OriginBody) -> Result<(), CdcEventError> {
        // origin messages are not relevant to the cache
        Ok(())
    }

    /// Processes relation (table schema) messages.
    async fn process_relation(&self, body: &RelationBody) -> Result<(), CdcEventError> {
        self.writer_send(CdcCommand::TableRegister(parse_relation_to_table_metadata(
            body,
        )))
    }

    /// Processes type definition messages.
    async fn process_type(&self, _body: &TypeBody) -> Result<(), CdcEventError> {
        Ok(())
    }

    /// Processes insert messages with query-aware filtering.
    async fn process_insert(&mut self, body: InsertBody) -> Result<(), CdcEventError> {
        crate::metrics::handles().cdc.inserts.increment(1);
        let relation_oid = Oid::from_raw(body.rel_id());

        // Check if there are any cached queries for this table
        if !self.is_relation_active(relation_oid) {
            return Ok(()); // No cached queries for this table
        }

        // Parse row data from InsertBody
        let row_data = parse_insert_row_data(body)?;

        // Let cache handle the insert with query-aware filtering
        self.writer_send(CdcCommand::Insert {
            relation_oid,
            row_data,
        })
    }

    /// Processes update messages with query-aware filtering.
    async fn process_update(&mut self, body: UpdateBody) -> Result<(), CdcEventError> {
        crate::metrics::handles().cdc.updates.increment(1);
        let relation_oid = Oid::from_raw(body.rel_id());

        // Check if there are any cached queries for this table
        if !self.is_relation_active(relation_oid) {
            return Ok(()); // No cached queries for this table
        }

        // Parse old and new row data from UpdateBody
        let (key_data, new_row_data) = parse_update_row_data(body)?;

        // Let cache handle the update with query-aware filtering
        self.writer_send(CdcCommand::Update {
            relation_oid,
            key_data,
            row_data: new_row_data,
        })
    }

    /// Processes delete messages with query-aware filtering.
    async fn process_delete(&mut self, body: DeleteBody) -> Result<(), CdcEventError> {
        crate::metrics::handles().cdc.deletes.increment(1);
        let relation_oid = Oid::from_raw(body.rel_id());

        // Check if there are any cached queries for this table
        if !self.is_relation_active(relation_oid) {
            return Ok(()); // No cached queries for this table
        }

        // Parse row data from DeleteBody
        let row_data = parse_delete_row_data(body)?;

        // Let cache handle the delete with query-aware filtering
        self.writer_send(CdcCommand::Delete {
            relation_oid,
            row_data,
        })
    }

    /// Processes truncate messages.
    async fn process_truncate(&mut self, body: &TruncateBody) -> Result<(), CdcEventError> {
        let mut ids: Vec<Oid> = Vec::with_capacity(body.rel_ids().len());
        for &id in body.rel_ids() {
            let id = Oid::from_raw(id);
            if self.is_relation_active(id) {
                ids.push(id);
            }
        }
        self.writer_send(CdcCommand::Truncate { relation_oids: ids })
    }

    /// Processes logical decoding messages (`pg_logical_emit_message`).
    ///
    /// Only the `pgcache` prefix is ours; any other tool's messages on the same
    /// database arrive too and are dropped. An empty payload is the writer's
    /// WAL-flush marker (PGC-290): its transaction frame alone does the work.
    /// Anything else is the event triggers' schema-change signal, forwarded
    /// unfiltered: a drop must reach the writer even for a relation already
    /// leaving `stream_relations`, so the publication bookkeeping stays honest.
    fn process_message(&mut self, body: &MessageBody) -> Result<(), CdcEventError> {
        crate::metrics::handles().cdc.messages.increment(1);
        if body.prefix().ok() != Some(MESSAGE_PREFIX) {
            trace!("foreign logical message dropped");
            return Ok(());
        }
        if body.content().is_empty() {
            return Ok(());
        }
        let change = match schema_change_parse(body.content()) {
            Ok(change) => change,
            // Our own trigger wrote it, so this is a version skew between the
            // installed trigger and this binary: report it rather than stop
            // the stream over a message no reinstall of ours would change.
            Err(e) => {
                error!("undecodable pgcache schema-change message: {e}");
                return Ok(());
            }
        };
        if change.is_empty() {
            return Ok(());
        }
        for created in &change.partitions_created {
            self.announced_partitions.insert(created.partition);
        }
        for dropped in &change.dropped_tables {
            self.announced_partitions.remove(dropped);
        }
        debug!(
            altered = change.altered_tables.len(),
            dropped = change.dropped_tables.len(),
            "schema change signalled"
        );
        self.writer_send(CdcCommand::SchemaChange(change))
    }

    fn writer_send(&self, command: CdcCommand) -> Result<(), CdcEventError> {
        writer_command_send(&self.cdc_tx, command)
    }

    /// Whether the writer applies the relation's row changes: it is in the
    /// shared stream relations, or a partition announced on this stream that
    /// the writer may not have added yet (the writer drops the rows of one
    /// that belongs to no cached table).
    fn is_relation_active(&self, relation_oid: Oid) -> bool {
        self.stream_relations.load().contains(&relation_oid)
            || self.announced_partitions.contains(&relation_oid)
    }
}

/// Hand a command to the writer. Failing means the writer exited; the change
/// is unappliable, so the stream must stop rather than skip it.
fn writer_command_send(
    cdc_tx: &UnboundedSender<CdcCommand>,
    command: CdcCommand,
) -> Result<(), CdcEventError> {
    cdc_tx.send(command).map_err(|_| CdcEventError::WriterGone)
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;

    #[test]
    fn test_writer_command_send_reports_a_gone_writer() {
        let (cdc_tx, cdc_rx) = unbounded_channel();
        let command = || CdcCommand::Begin { xid: 7 };
        assert!(writer_command_send(&cdc_tx, command()).is_ok());
        drop(cdc_rx);
        assert!(matches!(
            writer_command_send(&cdc_tx, command()),
            Err(CdcEventError::WriterGone)
        ));
    }
}
