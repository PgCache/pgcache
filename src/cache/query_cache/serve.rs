use std::num::NonZeroU32;
use std::time::Instant;

use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc::error::SendError;
use tokio_util::bytes::{Buf, Bytes};
use tracing::{debug, trace};

use super::request::reply_forward;
use super::{CacheDispatch, CoalescedClient, QueryRequest, QueryType, ServeJob, ServeRequest};
use crate::cache::Generation;
use crate::cache::fast_path::{self, MvDecision};
use crate::cache::memo::{MemoHit, MemoKey};
use crate::cache::messages::{CacheOutcome, CacheReply, DescribeReply, PortalRun, slices_concat};
use crate::cache::mv::MvServe;
use crate::cache::types::{SharedQueryShape, SharedResolvedQuery};
use crate::cache::write_queue::WriteQueue;
use crate::cache::{CacheError, CacheResult};
use crate::pg::protocol::backend::{TransactionStatus, data_rows_prefix};
use crate::pg::protocol::encode::{BIND_COMPLETE_MSG, PARSE_COMPLETE_MSG, PORTAL_SUSPENDED_MSG};
use crate::query::Fingerprint;

/// A pre-checked plan to serve a request from an in-process memo snapshot: the
/// matched snapshot plus which envelope frames to regenerate around its core.
struct MemoServe {
    hit: MemoHit,
    has_parse: bool,
    has_bind: bool,
    /// Whether the client expects a RowDescription (simple query, or extended
    /// with Describe). When false the stored leading RowDescription is sliced off.
    wants_row_description: bool,
    emit_rfq: bool,
    execute_max_rows: Option<NonZeroU32>,
}

/// Where a memo core's rows stop when they fill an Execute's row limit,
/// which PostgreSQL ends with PortalSuspended; `None` when fewer rows fit.
fn core_rows_end(core: &[u8], rd_len: usize, max_rows: NonZeroU32) -> Option<usize> {
    let rows = core.get(rd_len..)?;
    let max_rows = u64::from(max_rows.get());
    let prefix = data_rows_prefix(rows, max_rows);
    (prefix.rows == max_rows).then_some(rd_len + prefix.len)
}

/// The trailing ReadyForQuery a serve appends, or `None` when the client
/// expects none (a non-trailing or Flush-terminated extended execute).
fn trailing_rfq(emit_rfq: bool, status: TransactionStatus) -> Option<&'static [u8]> {
    emit_rfq.then(|| status.ready_for_query_message())
}

/// The registration a pool serve reads: what the writer published for the
/// query when it turned Ready.
pub(super) struct ServeEntry {
    pub(super) fingerprint: Fingerprint,
    pub(super) bound: SharedResolvedQuery,
    pub(super) serve_shape: SharedQueryShape,
    pub(super) generation: Generation,
}

impl ServeEntry {
    /// The entry read from its materialized view or its source rows.
    pub(super) fn read_from(self, mv: MvServe) -> ServeRead {
        ServeRead { entry: self, mv }
    }
}

/// A [`ServeEntry`] and where its rows are read from.
pub(super) struct ServeRead {
    entry: ServeEntry,
    mv: MvServe,
}

impl ServeRequest {
    /// The pool's request to answer `msg` and its coalesced clients from
    /// `read`.
    fn new(read: ServeRead, msg: QueryRequest, coalesced: Vec<CoalescedClient>) -> Self {
        let ServeRead { entry, mv } = read;
        // `lookup_complete_at` is stamped earlier in `query_dispatch` (and
        // copied through coalesce drains), so it's already set on
        // `msg.timing` at this point.
        let portal_keep = msg.portal_keep();
        let limit = if portal_keep {
            msg.limit
        } else {
            msg.serve_limit()
        };
        let (emit_rfq, has_parse, has_bind, describe, forward_bytes, portal_run) =
            match msg.pipeline {
                Some(pipeline) => (
                    pipeline.emit_rfq,
                    pipeline.has_parse,
                    pipeline.has_bind,
                    pipeline.describe,
                    Some(pipeline.buffered_bytes),
                    pipeline.portal_run,
                ),
                None => (
                    false,
                    false,
                    false,
                    DescribeReply::None,
                    None,
                    PortalRun::Whole,
                ),
            };
        Self {
            fingerprint: entry.fingerprint,
            query_type: msg.query_type,
            data: msg.data,
            bound: entry.bound,
            serve_shape: entry.serve_shape,
            generation: entry.generation,
            mv,
            output_settings: msg.output_settings,
            result_formats: msg.result_formats,
            client_socket: msg.client_socket,
            reply_tx: msg.reply_tx,
            timing: msg.timing,
            limit,
            portal_run,
            portal_keep,
            kept_rows: msg.kept_rows.filter(|_| portal_keep),
            emit_rfq,
            transaction_status: msg.transaction_status,
            has_parse,
            has_bind,
            describe,
            forward_bytes,
            coalesced,
        }
    }
}

/// Whether the request's per-column result format codes are not one per
/// result column. Origin refuses such a Bind; so would the cache database,
/// at the cost of its connection.
fn format_count_mismatch(msg: &QueryRequest, bound: &SharedResolvedQuery) -> bool {
    let Some(format_count) = msg.result_formats.column_count() else {
        return false;
    };
    bound
        .output_count(bound.tree().root())
        .is_some_and(|column_count| column_count != format_count)
}

/// Forward each coalesced client to origin.
fn coalesced_forward(coalesced: Vec<CoalescedClient>) {
    for c in coalesced {
        let _ = reply_forward(c.reply_tx, c.client_socket, c.data, c.timing);
    }
}

/// Forward a query job the pool did not take, and its coalesced clients, to
/// origin.
fn serve_job_forward(job: ServeJob) {
    let ServeJob::Query(req) = job else {
        return;
    };
    let buf = req
        .forward_bytes
        .map_or(req.data, |slices| slices_concat(&slices));
    let _ = reply_forward(req.reply_tx, req.client_socket, buf, req.timing);
    coalesced_forward(req.coalesced);
}

impl CacheDispatch {
    /// Serve a Ready cache hit. Two backends for the same logical work: the
    /// in-process memo (served inline on the connection thread — no serve hop,
    /// no cache-DB round trip) when a live snapshot matches this request's
    /// (format, shape), otherwise a pool serve (from the MV table or source
    /// rows, decided here). Scoped to the single-request Ready path: coalesced
    /// groups and subsumption serves dispatch to the serve pool directly.
    pub(super) async fn hit_serve(
        &self,
        entry: ServeEntry,
        mut msg: QueryRequest,
        rows_needed: Option<u64>,
    ) -> CacheResult<()> {
        let fingerprint = entry.fingerprint;
        if let Some(serve) = self.memo_serve_plan(fingerprint, &msg) {
            return self.memo_serve(msg, fingerprint, serve).await;
        }
        // No memo: hand off to the serve pool. `mv_dispatch_decide` picks the MV fast
        // path vs source-row fallthrough and, on a dirty MV, schedules a rebuild.
        // A result kept in part is read from source rows; the materialized
        // result answers only when it holds all of it.
        let rows_needed = match msg.kept_rows {
            Some(_) => msg.rows_needed(),
            None => rows_needed,
        };
        let mv = self.mv_dispatch_decide(fingerprint, rows_needed);
        if matches!(mv, MvServe::Mv(_)) {
            msg.kept_rows = None;
        }
        self.pool_serve(entry.read_from(mv), msg)
    }

    /// Send a pool serve of `read` for one client.
    pub(super) fn pool_serve(&self, read: ServeRead, msg: QueryRequest) -> CacheResult<()> {
        self.pool_serve_coalesced(read, msg, vec![])
    }

    /// Build a plan to serve this Ready hit from an in-process memo, or `None`
    /// to fall through to the serve pool. Returns `None` for: memoization disabled,
    /// cold-path extended (no pipeline), a pipeline that describes its
    /// statement (the serve pool replays that reply), a memo miss, or a stale
    /// snapshot (dropped by `get`).
    fn memo_serve_plan(&self, fingerprint: Fingerprint, msg: &QueryRequest) -> Option<MemoServe> {
        if !self.state_view.memo.enabled() || msg.portal_keep() {
            return None;
        }
        let (has_parse, has_bind, wants_row_description, emit_rfq, execute_max_rows) =
            match msg.query_type {
                QueryType::Simple => (false, false, true, true, None),
                QueryType::Extended => {
                    let pipeline = msg.pipeline.as_ref()?;
                    let wants_rd = match pipeline.describe {
                        DescribeReply::Statement { .. } => return None,
                        DescribeReply::Portal => true,
                        DescribeReply::None => false,
                    };
                    (
                        pipeline.has_parse,
                        pipeline.has_bind,
                        wants_rd,
                        pipeline.emit_rfq,
                        pipeline.portal_run.max_rows(),
                    )
                }
            };
        let key = MemoKey {
            fingerprint,
            result_formats: msg.result_formats.clone(),
            limit: msg.serve_limit(),
            profile: msg.output_settings.profile(),
        };
        let hit = self.state_view.memo.get(&key, wants_row_description)?;
        Some(MemoServe {
            hit,
            has_parse,
            has_bind,
            wants_row_description,
            emit_rfq,
            execute_max_rows,
        })
    }

    /// Serve a memo snapshot inline on the connection thread: regenerate the
    /// per-client envelope (ParseComplete / BindComplete / ReadyForQuery) around
    /// the cached core, slicing off the leading RowDescription when the client
    /// doesn't expect one, write it to the client, and return the socket.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn memo_serve(
        &self,
        mut msg: QueryRequest,
        fingerprint: Fingerprint,
        serve: MemoServe,
    ) -> CacheResult<()> {
        let MemoServe {
            hit,
            has_parse,
            has_bind,
            wants_row_description,
            emit_rfq,
            execute_max_rows,
        } = serve;
        // The cached core is a refcounted `Bytes`; push it around the small
        // static envelope frames instead of memcpying the whole body. Slicing
        // off the leading RowDescription is a zero-copy `Bytes::slice`.
        let rd_len = hit.rd_len.min(hit.core.len());
        let start = if wants_row_description { 0 } else { rd_len };
        let mut buf = WriteQueue::new();
        if has_parse {
            buf.push(Bytes::from_static(PARSE_COMPLETE_MSG));
        }
        if has_bind {
            buf.push(Bytes::from_static(BIND_COMPLETE_MSG));
        }
        match execute_max_rows.and_then(|max_rows| core_rows_end(&hit.core, rd_len, max_rows)) {
            Some(end) => {
                buf.push(hit.core.slice(start..end));
                buf.push(Bytes::from_static(PORTAL_SUSPENDED_MSG));
            }
            None => buf.push(hit.core.slice(start..)),
        }
        if let Some(rfq) = trailing_rfq(emit_rfq, msg.transaction_status) {
            buf.push(Bytes::from_static(rfq));
        }

        let served = buf.remaining() as u64;
        trace!("memo serve {served} bytes inline");
        crate::metrics::handles().cache.memo_hits.increment(1);
        // Keep per-fingerprint served-byte volume in step with the serve path
        // (serve_metrics_record), so served bytes don't appear to drop to zero
        // as a fingerprint moves onto the memo fast path.
        if let Some(mut m) = self.state_view.metrics.get_mut(&fingerprint) {
            m.total_bytes_served += served;
        }
        msg.timing.query_done_at = Some(Instant::now());
        msg.timing.response_written_at = Some(Instant::now());
        if let Err(e) = msg.client_socket.write_all_buf(&mut buf).await {
            // The client is gone. Still reply `Complete` (not `Error`): the
            // response was already (partially) written, so forwarding to origin
            // would re-execute and double-respond; the connection detects the
            // dead socket on its next use and tears down.
            debug!("memo serve: client write failed: {e}");
        }
        msg.reply_tx
            .send(CacheReply {
                socket: msg.client_socket,
                outcome: CacheOutcome::Complete(Some(msg.timing)),
            })
            .map_err(|_| CacheError::Reply.into())
    }

    /// Inspect `mv_state` to decide whether this dispatch serves from the MV
    /// fast path.
    ///
    /// On `Pending { has_table }`, transitions to `Scheduled { has_table }` and
    /// sends `MvBuild`. The current request falls through to source-row eval;
    /// the next hit after the writer builds the MV gets the fast path.
    ///
    /// Fast path (Fresh / terminal / already-scheduled states) takes only a
    /// shared DashMap guard; the write guard is acquired only for the
    /// `Pending → Scheduled` flip.
    pub(super) fn mv_dispatch_decide(
        &self,
        fingerprint: Fingerprint,
        rows_needed: Option<u64>,
    ) -> MvServe {
        match fast_path::mv_serve_decide(&self.state_view, fingerprint, rows_needed) {
            MvDecision::Serve(mv) => mv,
            // CacheDispatch owns `query_tx`: flip Pending → Scheduled and dispatch
            // the build, then serve this request from source rows.
            MvDecision::NeedsSchedule { has_table } => {
                if let Some(cmd) = fast_path::mv_schedule(&self.state_view, fingerprint, has_table)
                {
                    let _ = self.query_tx.send(cmd);
                }
                MvServe::SourceRow
            }
        }
    }

    /// Send a pool serve of `read` for `msg`, with coalesced clients
    /// attached.
    pub(super) fn pool_serve_coalesced(
        &self,
        read: ServeRead,
        msg: QueryRequest,
        coalesced: Vec<CoalescedClient>,
    ) -> CacheResult<()> {
        if format_count_mismatch(&msg, &read.entry.bound) {
            debug!(
                "result format count is not the column count; forwarding {}",
                read.entry.fingerprint
            );
            msg.forward()?;
            coalesced_forward(coalesced);
            return Ok(());
        }

        let request = ServeRequest::new(read, msg, coalesced);
        if let Err(SendError(job)) = self.serve_tx.send(ServeJob::Query(request)) {
            // Worker channel closed (cache subsystem torn down or restarting):
            // degrade gracefully by forwarding the query — and any coalesced
            // waiters — to origin rather than surfacing a hard cache error.
            debug!("serve channel closed; forwarding query to origin");
            serve_job_forward(job);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg::protocol::backend::DATA_ROW_TAG;

    fn message(tag: u8, body: &[u8]) -> Vec<u8> {
        let len = u32::try_from(4 + body.len()).expect("message length fits");
        let mut frame = vec![tag];
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(body);
        frame
    }

    /// A RowDescription, three DataRows and a CommandComplete, and the
    /// RowDescription's length.
    fn core() -> (Vec<u8>, usize) {
        let row_description = message(b'T', &[0, 0]);
        let rd_len = row_description.len();
        let rows = (0..3).map(|row| message(DATA_ROW_TAG, &[0, 1, 0, 0, 0, 1, b'0' + row]));
        let core = [row_description]
            .into_iter()
            .chain(rows)
            .chain([message(b'C', b"SELECT 3\0")])
            .collect::<Vec<_>>()
            .concat();
        (core, rd_len)
    }

    fn max_rows(rows: u32) -> NonZeroU32 {
        NonZeroU32::new(rows).expect("row limit above zero")
    }

    #[test]
    fn test_core_rows_end_cuts_where_the_rows_fill_the_limit() {
        let (core, rd_len) = core();
        let row_len = 5 + 7;
        assert_eq!(
            core_rows_end(&core, rd_len, max_rows(2)),
            Some(rd_len + 2 * row_len)
        );
        assert_eq!(
            core_rows_end(&core, rd_len, max_rows(3)),
            Some(rd_len + 3 * row_len)
        );
    }

    #[test]
    fn test_core_rows_end_is_none_when_fewer_rows_fit() {
        let (core, rd_len) = core();
        assert_eq!(core_rows_end(&core, rd_len, max_rows(4)), None);
    }
}
