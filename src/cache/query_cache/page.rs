//! Handing frames on stored portals to the serve pool (ADR-076).

use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc::error::SendError;
use tracing::debug;

use super::{CacheDispatch, PageJob, ServeJob};
use crate::cache::messages::{CacheOutcome, CacheReply};
use crate::pg::protocol::encode::SERVE_ERROR_MSG;

impl CacheDispatch {
    /// Send `job` to the serve pool. A page reads a snapshot fixed when its
    /// portal ran, so it is not gated on the stream: no change since can
    /// alter it, as none alters an open portal on origin.
    pub async fn page_dispatch(&self, job: PageJob) {
        let Err(SendError(ServeJob::Page(mut job))) = self.serve_tx.send(ServeJob::Page(job))
        else {
            return;
        };
        // The stored rows went with the cache subsystem.
        debug!("serve channel closed; failing stored portal pages");
        let _ = job.client_socket.write_all(SERVE_ERROR_MSG).await;
        let _ = job.reply_tx.send(CacheReply {
            socket: job.client_socket,
            outcome: CacheOutcome::Abandon,
        });
    }
}
