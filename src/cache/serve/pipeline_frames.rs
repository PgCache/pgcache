//! Reading a pipeline of statements the serve sent itself, and writing to
//! the client as the rows arrive. For the serves that read more than one
//! statement's rows (ADR-076); the hot path relays through
//! [`Relay`](super::relay::Relay) instead.

use tokio::io::AsyncWriteExt;
use tokio_util::bytes::Bytes;

use super::sqlstate::sqlstate_extract;
use crate::cache::write_queue::WriteQueue;
use crate::cache::{CacheError, CacheResult};
use crate::pg::cache_connection::CacheConnection;
use crate::pg::protocol::PgMessage;
use crate::pg::protocol::backend::PgBackendMessageType;
use crate::pg::protocol::encode::SERVE_ERROR_MSG;
use crate::proxy::ClientSocket;

/// The frames of a pipeline's statements up to its ReadyForQuery, each with
/// the position of the statement it belongs to: the number of
/// CommandCompletes before it.
#[derive(Default)]
pub(super) struct PipelineFrames {
    statement: usize,
}

impl PipelineFrames {
    /// The next RowDescription, DataRows or CommandComplete, and its
    /// statement; `None` at the ReadyForQuery. A cache-database error fails
    /// the read.
    pub(super) async fn next(
        &mut self,
        conn: &mut CacheConnection,
    ) -> CacheResult<Option<(usize, PgMessage<PgBackendMessageType>)>> {
        loop {
            let frame = conn.frame_next().await?;
            let message_type = frame.message_type;
            if message_type == PgBackendMessageType::ReadyForQuery {
                return Ok(None);
            }
            if message_type == PgBackendMessageType::ErrorResponse {
                return Err(match sqlstate_extract(&frame.data) {
                    Some(sqlstate) => CacheError::CacheServerError { sqlstate },
                    None => CacheError::CacheServerErrorMalformed,
                }
                .into());
            }
            if message_type == PgBackendMessageType::CommandComplete {
                let statement = self.statement;
                self.statement += 1;
                return Ok(Some((statement, frame)));
            }
            if matches!(
                message_type,
                PgBackendMessageType::RowDescription | PgBackendMessageType::DataRows
            ) {
                return Ok(Some((self.statement, frame)));
            }
            if !matches!(
                message_type,
                PgBackendMessageType::ParseComplete
                    | PgBackendMessageType::BindComplete
                    | PgBackendMessageType::CloseComplete
                    | PgBackendMessageType::NoData
                    | PgBackendMessageType::ParameterStatus
                    | PgBackendMessageType::NoticeResponse
                    | PgBackendMessageType::NotificationResponse
            ) {
                return Err(CacheError::InvalidMessage.into());
            }
        }
    }

    /// Read past the rest of the pipeline.
    pub(super) async fn drain(&mut self, conn: &mut CacheConnection) -> CacheResult<()> {
        while self.next(conn).await?.is_some() {}
        Ok(())
    }
}

/// The client side of a serve that writes as it reads.
pub(super) struct ClientWriter<'a> {
    socket: &'a mut ClientSocket,
    queue: WriteQueue,
    /// Whether any byte may have reached the client: past that, a failure
    /// cannot fall back to origin. Owned by the caller, which outlives the
    /// writer to decide that.
    sent: &'a mut bool,
}

impl<'a> ClientWriter<'a> {
    pub(super) fn new(socket: &'a mut ClientSocket, sent: &'a mut bool) -> Self {
        Self {
            socket,
            queue: WriteQueue::new(),
            sent,
        }
    }

    pub(super) fn push(&mut self, bytes: impl Into<Bytes>) {
        self.queue.push(bytes);
    }

    pub(super) async fn flush(&mut self) -> CacheResult<()> {
        if self.queue.is_empty() {
            return Ok(());
        }
        *self.sent = true;
        self.socket
            .write_all_buf(&mut self.queue)
            .await
            .map_err(|_| CacheError::Write.into())
    }

    /// End the client's reply with an error after part of it was sent. No
    /// ReadyForQuery: inside a block none describes origin's, so the
    /// connection closes.
    pub(super) async fn error_send(&mut self) {
        self.queue.clear();
        self.queue.push(Bytes::from_static(SERVE_ERROR_MSG));
        let _ = self.socket.write_all_buf(&mut self.queue).await;
    }
}
