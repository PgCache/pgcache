//! Relaying one serve's cache-DB response to the primary client and coalesced
//! waiters, and settling the pooled connection afterwards.

use std::num::NonZeroU32;
use std::time::Instant;

use tokio::io::AsyncWriteExt;
use tokio_util::bytes::{Buf, Bytes, BytesMut};
use tokio_util::codec::FramedRead;
use tracing::{debug, error, trace, warn};

use super::ServeResult;
use super::coalesce::{
    BroadcastState, CoalescedOutcome, broadcast_error_reply, broadcast_join, push_and_broadcast,
};
#[cfg(feature = "fault-injection")]
use super::fault;
use super::response_state::ServeResponseState;
use super::sqlstate::sqlstate_extract;
use crate::cache::memo::MemoCapture;
use crate::cache::runtime::serve_pool::ConnectionGuard;
use crate::cache::types::CacheStateView;
use crate::cache::write_queue::WriteQueue;
use crate::cache::{CacheError, CacheResult};
use crate::pg::cache_connection::{CacheConnection, ParkedConnection, PrepareOutcome};
use crate::pg::cache_stream::CacheStream;
use crate::pg::protocol::PgMessage;
use crate::pg::protocol::backend::{PgBackendMessageCodec, PgBackendMessageType, data_rows_prefix};
use crate::pg::protocol::encode::{PORTAL_SUSPENDED_MSG, SERVE_ERROR_MSG};
use crate::proxy::ClientSocket;
use crate::query::Fingerprint;
use crate::timing::QueryTiming;

/// Handle an `ErrorResponse` from the cache DB on the hit path. Poisons the
/// connection (the trailing ReadyForQuery would otherwise leak to the next
/// user) and returns a typed error so `handle_serve_request` forwards to
/// origin via `CacheReply::Error`.
///
/// Safe to call only when `bytes_served == 0` — the cache emits ErrorResponse
/// before RowDescription/DataRow, so the serve pool has not streamed any cache
/// payload toward the client yet. A mid-stream error would need a different
/// recovery path.
async fn cache_error_response_handle(
    guard: &mut ConnectionGuard,
    frame_data: &[u8],
    bytes_served: usize,
    broadcast: &mut Option<BroadcastState>,
) -> rootcause::Report<CacheError> {
    guard.poisoned = true;
    let error = match sqlstate_extract(frame_data) {
        Some(sqlstate) => CacheError::CacheServerError { sqlstate },
        None => CacheError::CacheServerErrorMalformed,
    };
    debug!("{error}, bytes_served={bytes_served}: forwarding to origin");
    if let Some(bc) = broadcast.take() {
        broadcast_error_reply(bc).await;
    }
    error.into()
}

/// The primary client's side of one serve: its socket and buffered reply, plus
/// the PGC-291 flags that decide whether a failure can still forward to origin.
///
/// `committed` defers the first client flush until the cache-DB confirms the
/// query plan (relay reaches the data phase), so a stall/error *before* that
/// leaves nothing on the wire and forwards cleanly. `bytes_sent` records whether
/// any byte actually reached the client; if so, a later failure terminates the
/// entry with a synthetic ErrorResponse instead of forwarding (origin would
/// replay the already-sent prefix — e.g. a duplicate BindComplete — desyncing
/// the client).
pub(super) struct ServeClient<'a> {
    pub(super) socket: &'a mut ClientSocket,
    pub(super) write_queue: WriteQueue,
    /// The ReadyForQuery the client expects after this entry, if any.
    pub(super) trailing_rfq: Option<&'static [u8]>,
    /// The client is inside a transaction block.
    pub(super) in_block: bool,
    pub(super) committed: bool,
    pub(super) bytes_sent: bool,
    /// Set when a client write fails mid-serve. The cache-DB connection is still
    /// healthy, so rather than poison it we stop relaying and drain the remaining
    /// cache-DB response, returning the connection to the pool protocol-clean.
    pub(super) gone: bool,
}

impl ServeClient<'_> {
    /// PGC-291: resolve a serve failure under the A+C invariant. If any byte
    /// already reached the client, the serve can no longer fall back to origin.
    /// Terminate this entry on the client with a synthetic `ErrorResponse` (plus
    /// `ReadyForQuery` when the client sent a Sync) and return `Ok`. Otherwise
    /// nothing is on the wire, so return `forward_error` and the caller forwards
    /// to origin transparently.
    ///
    /// Termination reuses the existing queue with static bytes — no allocation.
    /// Best-effort: if the client is already gone the write just fails and the
    /// connection is torn down.
    pub(super) async fn failure_resolve(
        &mut self,
        bytes_served: usize,
        forward_error: rootcause::Report<CacheError>,
    ) -> ServeResult {
        if !self.bytes_sent {
            return Err(forward_error);
        }
        self.write_queue.clear();
        self.write_queue.push(Bytes::from_static(SERVE_ERROR_MSG));
        // Inside a block no ReadyForQuery is right: origin's block is healthy, so
        // `T` would let the client commit what it just saw fail, and `E` would
        // misreport origin. Send the error alone and have the connection close
        // (PGC-387); origin then rolls the block back.
        if self.in_block {
            let _ = self.socket.write_all_buf(&mut self.write_queue).await;
            return Err(CacheError::ServeAbandonedInBlock.into());
        }
        if let Some(rfq) = self.trailing_rfq {
            self.write_queue.push(Bytes::from_static(rfq));
        }
        let _ = self.socket.write_all_buf(&mut self.write_queue).await;
        Ok((bytes_served, Vec::new()))
    }

    /// Whether buffered reply bytes can go to the client now: the serve is
    /// committed and the client is still there.
    pub(super) fn flush_ready(&self) -> bool {
        let writable = self.committed && !self.gone;
        writable && !self.write_queue.is_empty()
    }

    /// Record what a write of buffered reply bytes to the client came to.
    pub(super) fn write_result_apply(&mut self, result: std::io::Result<usize>) {
        match result {
            Ok(cnt) => {
                if cnt > 0 {
                    self.bytes_sent = true;
                }
                trace!(
                    "net: cache→client flush (serve, partial write, {} bytes)",
                    cnt
                );
            }
            Err(_) => {
                // Primary client went away mid-serve. The cache-DB
                // connection is healthy — do NOT poison it. Stop relaying
                // to the primary but keep reading (and broadcasting) the
                // rest of the response: coalesced waiters are independent
                // and must still be served. Draining to completion also
                // returns the connection to the pool protocol-clean
                // (avoids serve-pool exhaustion).
                debug!(
                    "primary client write failed mid-serve; draining cache-DB response, coalesced waiters still served"
                );
                self.gone = true;
            }
        }
    }

    /// Settle the client side after one round of the relay loop.
    pub(super) fn round_settle(&mut self, state: ServeResponseState) {
        // PGC-291: once the relay reaches the data phase the cache-DB has
        // confirmed the query plan (BindComplete) and rows/CommandComplete are
        // imminent — commit, releasing the buffered response prefix to flush.
        // Before this point write_queue stays unflushed, so a stall/error
        // forwards transparently with nothing on the client wire.
        if matches!(
            state,
            ServeResponseState::DataRows | ServeResponseState::Done
        ) {
            self.committed = true;
        }

        // While draining for a departed client, discard the relay buffer so it
        // can't grow with the rest of the response.
        if self.gone {
            self.write_queue.clear();
        }
    }

    /// Fault (tests): once any response bytes exist, push them to the client
    /// and report a failure — the PGC-291 "already on the wire" shape.
    #[cfg(feature = "fault-injection")]
    async fn midstream_fault(&mut self) -> bool {
        let response_started = self.bytes_sent || !self.write_queue.is_empty();
        if !(response_started && fault::midstream_serve()) {
            return false;
        }
        let _ = self.socket.write_all_buf(&mut self.write_queue).await;
        self.bytes_sent = true;
        true
    }

    /// Flush whatever is still buffered. The primary socket is dead when `gone`;
    /// its buffered reply is moot (coalesced waiters were served by broadcast).
    pub(super) async fn flush_final(&mut self) -> CacheResult<()> {
        if self.gone || self.write_queue.is_empty() {
            return Ok(());
        }
        trace!(
            "net: cache→client final flush (serve, {} bytes remaining)",
            self.write_queue.remaining()
        );
        self.socket
            .write_all_buf(&mut self.write_queue)
            .await
            .map_err(|e| {
                error!("no client: {e}");
                CacheError::Write.into()
            })
    }
}

/// What is left of an Execute's row limit as the serve's rows arrive.
#[derive(Debug, Clone, Copy)]
pub(super) struct ExecuteLimit {
    rows_left: u64,
}

impl ExecuteLimit {
    pub(super) fn new(max_rows: NonZeroU32) -> Self {
        Self {
            rows_left: u64::from(max_rows.get()),
        }
    }

    /// How many leading bytes of a DataRows batch the client gets.
    fn batch_take(&mut self, batch: &[u8]) -> usize {
        let prefix = data_rows_prefix(batch, self.rows_left);
        self.rows_left -= prefix.rows;
        prefix.len
    }

    /// PostgreSQL ends an Execute that returned its whole row limit with
    /// PortalSuspended, whether or not rows remain.
    fn suspended(self) -> bool {
        self.rows_left == 0
    }
}

/// Request shape logged when a serve stalls or desyncs.
pub(super) struct ServeDiagnostics {
    pub(super) fingerprint: Fingerprint,
    pub(super) has_parse: bool,
    pub(super) has_bind: bool,
    pub(super) mv: bool,
}

/// Mutable relay state plus read-only config for one serve's response stream,
/// and the guard over the pooled connection it reads from. The client side
/// lives in [`ServeClient`], so the `select!` loop's read and write arms borrow
/// the two independently.
pub(super) struct Relay {
    pub(super) state: ServeResponseState,
    pub(super) guard: ConnectionGuard,
    /// Broadcast handle for coalesced clients (`None` when not coalesced).
    pub(super) broadcast: Option<BroadcastState>,
    /// In-flight memo capture (`None` when this serve isn't being memoized).
    pub(super) memo_capture: Option<MemoCapture>,
    /// The Execute's row limit (`None` runs the portal to its end).
    pub(super) execute_limit: Option<ExecuteLimit>,
    pub(super) bytes_served: usize,
    // Read-only for the relay's duration:
    pub(super) prepare: PrepareOutcome,
    pub(super) include_describe: bool,
    pub(super) diagnostics: ServeDiagnostics,
}

impl Relay {
    /// The serve outran its stall deadline (PGC-278): log its shape, poison
    /// the connection and hand back the error the client's fate is resolved
    /// with — forwarded to origin if no bytes were sent, else an error to the
    /// client (PGC-291).
    pub(super) async fn stall_fail(&mut self, client_gone: bool) -> rootcause::Report<CacheError> {
        let diagnostics = &self.diagnostics;
        warn!(
            fingerprint = %diagnostics.fingerprint,
            state = ?self.state,
            bytes_served = self.bytes_served,
            client_gone,
            has_parse = diagnostics.has_parse,
            has_bind = diagnostics.has_bind,
            include_describe = self.include_describe,
            mv = diagnostics.mv,
            sent_setgen_parse = self.prepare.sent_setgen_parse,
            sent_parse = self.prepare.sent_parse,
            sent_close = self.prepare.sent_close,
            "cache serve exceeded stall deadline; poisoning connection; forwarding to origin if no bytes sent, else erroring the client (PGC-278/PGC-291)"
        );
        crate::metrics::handles()
            .cache
            .serve_stall_total
            .increment(1);
        self.poison().await;
        CacheError::Write.into()
    }

    /// Take the next frame read from the cache DB, `None` when the read
    /// failed or the stream ended. An error leaves the connection poisoned.
    pub(super) async fn frame_step(
        &mut self,
        frame: Option<PgMessage<PgBackendMessageType>>,
        client: &mut ServeClient<'_>,
        timing: &mut QueryTiming,
    ) -> CacheResult<()> {
        #[cfg(feature = "fault-injection")]
        if client.midstream_fault().await {
            self.poison().await;
            return Err(CacheError::InvalidMessage.into());
        }
        let Some(frame) = frame else {
            self.poison().await;
            return Err(CacheError::InvalidMessage.into());
        };
        self.frame_apply(frame, &mut client.write_queue, timing)
            .await
    }

    /// Advance the response state machine for one cache-DB frame: update
    /// `state`, relay the frame to the primary client (and broadcast to
    /// coalesced clients), and feed the memo capture. Returns `Err` on a
    /// cache-DB `ErrorResponse` or a desync — the connection is poisoned and
    /// coalesced waiters get an error reply. The caller breaks the loop once
    /// `state` reaches `Done`.
    async fn frame_apply(
        &mut self,
        frame: PgMessage<PgBackendMessageType>,
        write_queue: &mut WriteQueue,
        timing: &mut QueryTiming,
    ) -> CacheResult<()> {
        // Fault (tests): corrupt the frame type so it lands in the desync arm.
        #[cfg(feature = "fault-injection")]
        let frame = {
            let mut frame = frame;
            if fault::desync_serve() {
                frame.message_type = PgBackendMessageType::CopyData;
            }
            frame
        };
        let message_type = frame.message_type;
        if let Some(next) = self
            .state
            .advance(message_type, &self.prepare, self.include_describe)
        {
            self.state = next;
            return Ok(());
        }
        let Some(frame) = self.frame_relay(frame, write_queue, timing) else {
            return Ok(());
        };
        if message_type == PgBackendMessageType::ErrorResponse {
            return Err(cache_error_response_handle(
                &mut self.guard,
                &frame.data,
                self.bytes_served,
                &mut self.broadcast,
            )
            .await);
        }
        // Async session messages can arrive at any point in the exchange and
        // carry no sequencing meaning — pass over them.
        if matches!(
            message_type,
            PgBackendMessageType::ParameterStatus
                | PgBackendMessageType::NoticeResponse
                | PgBackendMessageType::NotificationResponse
        ) {
            return Ok(());
        }
        // Any other frame is a protocol desync: poison immediately rather than
        // letting the stall deadline catch it 10s later (PGC-278). NoData is
        // intentionally NOT special-cased: a row-returning portal Describe
        // always yields RowDescription (zero-field for a column-less SELECT),
        // so NoData here would itself be a desync.
        warn!(
            "unexpected cache backend frame {message_type:?} in serve state {:?}; poisoning connection",
            self.state
        );
        crate::metrics::handles()
            .cache
            .serve_desync_total
            .increment(1);
        self.poison().await;
        Err(CacheError::InvalidMessage.into())
    }

    /// Relay a response frame the client receives — RowDescription, DataRow,
    /// CommandComplete — feeding the memo capture. Hands the frame back when it
    /// is not one this state relays.
    fn frame_relay(
        &mut self,
        frame: PgMessage<PgBackendMessageType>,
        write_queue: &mut WriteQueue,
        timing: &mut QueryTiming,
    ) -> Option<PgMessage<PgBackendMessageType>> {
        match (self.state, frame.message_type) {
            (ServeResponseState::DescribeRow, PgBackendMessageType::RowDescription) => {
                self.row_description_relay(frame.data, write_queue);
            }
            (ServeResponseState::DataRows, PgBackendMessageType::DataRows) => {
                trace!(
                    "net: cache→client DataRow (serve, {} bytes)",
                    frame.data.len()
                );
                if let Some(cap) = &mut self.memo_capture {
                    cap.data_push(&frame.data);
                }
                let mut data = frame.data;
                if let Some(limit) = &mut self.execute_limit {
                    data.truncate(limit.batch_take(&data));
                }
                if !data.is_empty() {
                    self.bytes_served += data.len();
                    push_and_broadcast(write_queue, &self.broadcast, data);
                }
            }
            (ServeResponseState::DataRows, PgBackendMessageType::CommandComplete) => {
                trace!(
                    "net: cache→client CommandComplete (serve, {} bytes)",
                    frame.data.len()
                );
                if let Some(cap) = &mut self.memo_capture {
                    cap.command_complete_push(&frame.data);
                }
                if self.execute_limit.is_some_and(ExecuteLimit::suspended) {
                    push_and_broadcast(
                        write_queue,
                        &self.broadcast,
                        Bytes::from_static(PORTAL_SUSPENDED_MSG),
                    );
                } else {
                    push_and_broadcast(write_queue, &self.broadcast, frame.data);
                }
                timing.query_done_at = Some(Instant::now());
            }
            (_, _) => return Some(frame),
        }
        None
    }

    /// Relay the cache portal's RowDescription.
    fn row_description_relay(&mut self, data: BytesMut, write_queue: &mut WriteQueue) {
        trace!(
            "net: cache→client RowDescription (serve, {} bytes)",
            data.len()
        );
        if let Some(cap) = &mut self.memo_capture {
            cap.row_description_push(&data);
        }
        push_and_broadcast(write_queue, &self.broadcast, data);
        self.state = ServeResponseState::DataRows;
    }

    /// Poison the cache-DB connection and fail any coalesced waiters. The caller
    /// then resolves the primary client's fate (forward vs. terminate) separately
    /// — see [`ServeClient::failure_resolve`].
    pub(super) async fn poison(&mut self) {
        self.guard.poisoned = true;
        if let Some(bc) = self.broadcast.take() {
            broadcast_error_reply(bc).await;
        }
    }

    /// Return the cache-DB connection to the pool, or discard it if the serve
    /// left bytes unread.
    ///
    /// PGC-278: the response is fully consumed at `Done` — the single trailing
    /// Sync means `ReadyForQuery` is the last frame, and no next response arrives
    /// until this connection serves again. Any bytes still buffered are therefore
    /// a response desync introduced by THIS serve (the state machine consumed the
    /// wrong number of frames for its pipeline shape). Discard the connection
    /// (poison ⇒ replenish) rather than hand the leftover frame to the next
    /// borrower, and record it at its source. The client's reply is unaffected —
    /// it already received a complete response.
    pub(super) fn connection_return_or_discard(
        &mut self,
        framed: FramedRead<CacheStream, PgBackendMessageCodec>,
        parked: ParkedConnection,
    ) {
        let residual = framed.read_buffer().len();
        if residual == 0 {
            self.guard.conn = Some(CacheConnection::from_framed(framed, parked));
            return;
        }

        let lead = framed.read_buffer().first().copied().map(char::from);
        let diagnostics = &self.diagnostics;
        warn!(
            fingerprint = %diagnostics.fingerprint,
            residual_bytes = residual,
            ?lead,
            has_parse = diagnostics.has_parse,
            has_bind = diagnostics.has_bind,
            include_describe = self.include_describe,
            mv = diagnostics.mv,
            sent_setgen_parse = self.prepare.sent_setgen_parse,
            sent_parse = self.prepare.sent_parse,
            sent_close = self.prepare.sent_close,
            "serve left unconsumed cache-DB bytes after ReadyForQuery (response desync); discarding connection (PGC-278)"
        );
        crate::metrics::handles()
            .cache
            .serve_dirty_return_total
            .increment(1);
        self.guard.poisoned = true;
        // Drop the dirty connection; the poisoned guard's `Drop` replenishes.
        drop(framed);
        drop(parked);
    }

    /// Finalize a completed serve: return the connection to the pool, append
    /// the trailing ReadyForQuery when the client expects one, join the
    /// coalesced broadcast, flush any buffered bytes to the primary, and store
    /// the memo capture. The connection must already be reattached to the guard.
    pub(super) async fn finish(
        self,
        client: &mut ServeClient<'_>,
        timing: &mut QueryTiming,
        state_view: &CacheStateView,
    ) -> ServeResult {
        let Relay {
            guard,
            broadcast,
            memo_capture,
            bytes_served,
            ..
        } = self;
        let broadcast = connection_release(guard, broadcast).await?;
        let outcomes = broadcast_finish(broadcast, client).await;
        client.flush_final().await?;
        timing.response_written_at = Some(Instant::now());

        // Store the captured snapshot iff the serve completed cleanly and no CDC
        // change touched a read relation across the capture (re-checked in
        // `finish`). Error paths returned earlier, so reaching here means a
        // clean response.
        // The serve's cost ends at CommandComplete: the client flush above is
        // paid by a memo hit too, so it is not time the entry saves.
        if let Some(cap) = memo_capture {
            let done = timing.query_done_at.unwrap_or_else(Instant::now);
            cap.finish_at(&state_view.memo, done);
        }

        debug!("cache hit");
        Ok((bytes_served, outcomes))
    }
}

/// Return the connection to the pool, handing the broadcast back; on failure
/// coalesced waiters get an error reply.
async fn connection_release(
    guard: ConnectionGuard,
    broadcast: Option<BroadcastState>,
) -> CacheResult<Option<BroadcastState>> {
    if let Err(e) = guard.release().await {
        if let Some(bc) = broadcast {
            broadcast_error_reply(bc).await;
        }
        return Err(e);
    }
    Ok(broadcast)
}

/// Append the trailing ReadyForQuery when the client expects one and join the
/// coalesced broadcast. Simple-query clients always terminate with
/// ReadyForQuery; extended clients do when their trailing Execute carried the
/// Sync.
async fn broadcast_finish(
    broadcast: Option<BroadcastState>,
    client: &mut ServeClient<'_>,
) -> Vec<CoalescedOutcome> {
    if let Some(rfq) = client.trailing_rfq {
        trace!("net: cache→client ReadyForQuery");
        push_and_broadcast(&mut client.write_queue, &broadcast, Bytes::from_static(rfq));
    }
    match broadcast {
        Some(bc) => broadcast_join(bc).await,
        None => vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A DataRow ('D') with one text column.
    fn data_row(value: &str) -> Vec<u8> {
        let body_len = u32::try_from(4 + 2 + 4 + value.len()).expect("row length fits");
        let value_len = u32::try_from(value.len()).expect("value length fits");
        let mut frame = vec![b'D'];
        frame.extend_from_slice(&body_len.to_be_bytes());
        frame.extend_from_slice(&1u16.to_be_bytes());
        frame.extend_from_slice(&value_len.to_be_bytes());
        frame.extend_from_slice(value.as_bytes());
        frame
    }

    fn limit(max_rows: u32) -> ExecuteLimit {
        ExecuteLimit::new(NonZeroU32::new(max_rows).expect("row limit above zero"))
    }

    #[test]
    fn test_execute_limit_takes_rows_up_to_the_limit_across_batches() {
        let mut limit = limit(3);
        let first: Vec<u8> = [data_row("a"), data_row("b")].concat();
        assert_eq!(limit.batch_take(&first), first.len());
        let second: Vec<u8> = [data_row("c"), data_row("d")].concat();
        assert_eq!(limit.batch_take(&second), data_row("c").len());
        assert!(limit.suspended());
        assert_eq!(limit.batch_take(&data_row("e")), 0);
    }

    #[test]
    fn test_execute_limit_is_suspended_only_once_the_limit_is_reached() {
        let mut limit = limit(2);
        assert_eq!(limit.batch_take(&data_row("a")), data_row("a").len());
        assert!(!limit.suspended());
        assert_eq!(limit.batch_take(&data_row("b")), data_row("b").len());
        assert!(limit.suspended());
    }
}
