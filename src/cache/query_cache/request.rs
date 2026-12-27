//! What a request tells its dispatch about the read, and forwarding it to
//! origin.

use tokio_util::bytes::BytesMut;

use super::QueryRequest;
use crate::cache::messages::{CacheOutcome, CacheReply, PipelineContext, PortalRun, slices_concat};
use crate::cache::query::RowLimit;
use crate::cache::reply::ReplySender;
use crate::cache::{CacheError, CacheResult};
use crate::pg::protocol::backend::TransactionStatus;
use crate::proxy::ClientSocket;
use crate::timing::QueryTiming;

impl QueryRequest {
    /// The LIMIT the serve reads: the query's own, cut to the Execute's row
    /// limit.
    pub(super) fn serve_limit(&self) -> RowLimit {
        match self.pipeline.as_ref().and_then(|p| p.portal_run.max_rows()) {
            Some(max_rows) => self.limit.count_capped(u64::from(max_rows.get())),
            None => self.limit,
        }
    }

    /// Rows of the query's result this read needs, `None` for all of them.
    /// A portal the serve keeps can be read to its end.
    pub(super) fn rows_needed(&self) -> Option<u64> {
        if self.portal_keep() {
            self.limit.rows_needed()
        } else {
            self.serve_limit().rows_needed()
        }
    }

    /// Rows the read needs when its serve may keep only the first `kept`
    /// rows of the result: those and one more, which tells a longer result.
    pub(super) fn rows_needed_kept(&self, kept: u64) -> Option<u64> {
        self.limit
            .count_capped(kept.saturating_add(1))
            .rows_needed()
    }

    /// Whether the serve keeps what the portal's later Executes read
    /// (ADR-076): a Bind run by none of its unit's frames, or a row-limited
    /// Execute inside a block, whose portal outlives the Sync.
    pub(super) fn portal_keep(&self) -> bool {
        match self.pipeline.as_ref().map(|p| p.portal_run) {
            Some(PortalRun::Store) => true,
            Some(PortalRun::Limit(_)) => {
                self.transaction_status == TransactionStatus::InTransaction
            }
            Some(PortalRun::Whole) | None => false,
        }
    }

    /// Forward this request to origin.
    pub(super) fn forward(self) -> CacheResult<()> {
        reply_forward(
            self.reply_tx,
            self.client_socket,
            forward_bytes(self.pipeline, self.data),
            self.timing,
        )
    }
}

/// What a forwarded request sends to origin: the buffered pipeline bytes for
/// an extended-protocol request, else the request's own bytes.
pub(super) fn forward_bytes(pipeline: Option<PipelineContext>, data: BytesMut) -> BytesMut {
    match pipeline {
        Some(pipeline) => slices_concat(&pipeline.buffered_bytes),
        None => data,
    }
}

/// Forward a query to origin by sending the reply through the oneshot channel.
/// Returns the leased client write half to the connection.
pub(super) fn reply_forward(
    reply_tx: ReplySender<CacheReply>,
    socket: ClientSocket,
    buf: BytesMut,
    timing: QueryTiming,
) -> CacheResult<()> {
    reply_tx
        .send(CacheReply {
            socket,
            outcome: CacheOutcome::Forward(buf, timing),
        })
        .map_err(|_| CacheError::Reply.into())
}
