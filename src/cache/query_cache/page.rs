//! Handing frames on stored portals to the serve pool (ADR-076).

use std::pin::pin;
use std::sync::atomic::Ordering;

use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc::error::SendError;
use tracing::debug;

use super::{CacheDispatch, PageJob, ServeJob};
use crate::cache::messages::{CacheOutcome, CacheReply};
use crate::cache::portal_proof::ReadVerdict;
use crate::pg::protocol::encode::SERVE_ERROR_MSG;

impl CacheDispatch {
    /// Send `job` to the serve pool. A page reads a snapshot fixed when its
    /// portal ran, so it is not gated on the stream: no change since can
    /// alter it, as none alters an open portal on origin. The first page of
    /// a portal origin holds too is read once its rows are known to be
    /// origin's (ADR-077), and left to origin otherwise.
    pub async fn page_dispatch(&self, job: PageJob) {
        match self.page_verdict(&job) {
            ReadVerdict::Same => self.page_send(job).await,
            ReadVerdict::Differs => self.page_unproven_reply(job, ReadVerdict::Differs),
            ReadVerdict::Unsettled => {
                let Some(ticket) = self.keepalive_request() else {
                    return self.page_unproven_reply(job, ReadVerdict::Unsettled);
                };
                // Off the connection's task, and holding no cache connection.
                let dispatch = self.clone();
                tokio::spawn(async move {
                    let verdict = dispatch.page_settle_wait(&job, ticket).await;
                    if verdict == ReadVerdict::Same {
                        dispatch.page_send(job).await;
                    } else {
                        dispatch.page_unproven_reply(job, verdict);
                    }
                });
            }
        }
    }

    fn page_verdict(&self, job: &PageJob) -> ReadVerdict {
        match &job.proof {
            Some(proof) => proof.stamp.verify(&self.state_view, &proof.read),
            None => ReadVerdict::Same,
        }
    }

    /// Ask origin's sender where the stream stands, for a first page origin
    /// is ahead of. `None` when the answer would not decide it soon: the
    /// cache has changes delivered and not yet applied, and how long they
    /// take is not origin's to say, or the stream is down.
    fn keepalive_request(&self) -> Option<u64> {
        let settled = self.state_view.settled_lsn.load(Ordering::Relaxed);
        let received = self.state_view.received_lsn.load(Ordering::Relaxed);
        if settled < received || !self.stream_up() {
            return None;
        }
        let ticket = self.state_view.keepalives.request();
        self.watermark_nudge.notify_one();
        Some(ticket)
    }

    fn stream_up(&self) -> bool {
        self.cdc_connected.load(Ordering::Relaxed) && !self.state_view.keepalives.closed()
    }

    /// The verdict once the writer has handled the sender's answer to
    /// `ticket`: everything the sender had flushed WAL for is applied, so a
    /// page still unsettled then waits on WAL origin has yet to flush, which
    /// nothing here hurries. Also returns when the stream goes down.
    async fn page_settle_wait(&self, job: &PageJob, ticket: u64) -> ReadVerdict {
        let keepalives = &self.state_view.keepalives;
        loop {
            let mut woken = pin!(keepalives.woken());
            woken.as_mut().enable();
            // Read ahead of the verdict: the writer moves the watermark,
            // then answers.
            let answered = keepalives.answered() >= ticket;
            let verdict = self.page_verdict(job);
            if verdict != ReadVerdict::Unsettled || answered || !self.stream_up() {
                return verdict;
            }
            woken.await;
        }
    }

    async fn page_send(&self, job: PageJob) {
        let Err(SendError(ServeJob::Page(mut job))) = self.serve_tx.send(ServeJob::Page(job))
        else {
            return;
        };
        // The stored rows went with the cache subsystem.
        let outcome = if job.origin_answers {
            debug!("serve channel closed; origin answers a stored portal's page");
            CacheOutcome::Unproven
        } else {
            debug!("serve channel closed; failing stored portal pages");
            let _ = job.client_socket.write_all(SERVE_ERROR_MSG).await;
            CacheOutcome::Abandon
        };
        let _ = job.reply_tx.send(CacheReply {
            socket: job.client_socket,
            outcome,
        });
    }

    /// Hand a first page that was not read back to the connection: origin's
    /// portal answers it. Counted against the entry, which is loaded whole
    /// once its first rows have been left to origin often enough.
    fn page_unproven_reply(&self, job: PageJob, verdict: ReadVerdict) {
        let m = &crate::metrics::handles().cache;
        if verdict == ReadVerdict::Unsettled {
            m.portal_snapshot_forward_unsettled.increment(1);
        } else {
            m.portal_snapshot_forward_unproven.increment(1);
        }
        if let Some(proof) = &job.proof {
            self.state_view.growth_vote(proof.query);
        }
        let _ = job.reply_tx.send(CacheReply {
            socket: job.client_socket,
            outcome: CacheOutcome::Unproven,
        });
    }
}
