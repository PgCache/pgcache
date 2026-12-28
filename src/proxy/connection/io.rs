//! The connection's sockets and the select loops over them.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use tokio::io::AsyncWriteExt;
use tokio::select;
use tokio::sync::watch;
use tokio_stream::StreamExt;
use tokio_util::bytes::Buf;
use tokio_util::codec::FramedRead;
use tracing::{debug, warn};

use super::ConnectionState;
use super::cache_batch::ServingSlot;
use super::relay::{CACHE_DOWN_LOG_WINDOW_SECS, log_gate};
use crate::cache::{CacheReply, Delivery, ReplySlot};
use crate::pg::protocol::ProtocolError;
use crate::pg::protocol::backend::{PgBackendMessage, PgBackendMessageCodec};
use crate::pg::protocol::frontend::PgFrontendMessageCodec;
use crate::proxy::client_stream::{ClientSocket, OwnedClientReadHalf};
use crate::proxy::origin_stream::{OriginReadHalf, OriginWriteHalf};
use crate::proxy::{ConnectionError, ConnectionResult, ProxyStatus};

/// Gate state: cache died with a query in flight (client connection dropped).
static CACHE_DEAD_INFLIGHT_LOG: AtomicU64 = AtomicU64::new(u64::MAX);

/// The connection's sockets other than the client write half, which is
/// lent to the cache worker per query and so moves by value.
pub(super) struct ConnectionIo<'p, 'o> {
    pub(super) origin_read: Pin<&'p mut FramedRead<OriginReadHalf<'o>, PgBackendMessageCodec>>,
    pub(super) client_read: Pin<&'p mut FramedRead<OwnedClientReadHalf, PgFrontendMessageCodec>>,
    pub(super) origin_write: Pin<&'p mut OriginWriteHalf<'o>>,
    pub(super) cacheability_epoch: watch::Receiver<u64>,
    /// Reused for every query's reply: allocated once per connection
    /// instead of a per-query oneshot, keeping the serve hot path
    /// allocation-free.
    pub(super) reply_slot: Arc<ReplySlot<CacheReply>>,
}

impl ConnectionState {
    /// Dispatch the result of an origin-read poll: handle the message, or map a
    /// decode error / EOF to a connection error. Shared by the select loops.
    fn origin_read_dispatch(
        &mut self,
        res: Option<Result<PgBackendMessage, ProtocolError>>,
    ) -> ConnectionResult<()> {
        match res {
            Some(Ok(msg)) => {
                self.handle_origin_message(msg);
                Ok(())
            }
            Some(Err(err)) => {
                debug!("origin read error [{}]", err);
                Err(ConnectionError::ProtocolError(err).into())
            }
            None => {
                debug!("origin stream closed");
                Err(ConnectionError::IoError(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "origin disconnected",
                ))
                .into())
            }
        }
    }

    /// Write one buffered chunk to origin, popping it once fully drained. Guard
    /// the call site with `!self.origin_write_buf.is_empty()`.
    #[expect(
        clippy::indexing_slicing,
        reason = "VecDeque access guarded by !is_empty() at the call site"
    )]
    async fn origin_write_flush(
        &mut self,
        origin_write: &mut Pin<&mut OriginWriteHalf<'_>>,
    ) -> ConnectionResult<()> {
        origin_write
            .write_buf(&mut self.origin_write_buf[0])
            .await
            .map_err(ConnectionError::IoError)?;
        if !self.origin_write_buf[0].has_remaining() {
            self.origin_write_buf.pop_front();
        }
        Ok(())
    }

    /// Write the next ready egress chunk to the client. Guard the call site with
    /// `self.egress.has_writable()`.
    async fn client_egress_flush(
        &mut self,
        client_write: &mut ClientSocket,
    ) -> ConnectionResult<()> {
        let n = client_write
            .write(self.egress.write_chunk())
            .await
            .map_err(ConnectionError::IoError)?;
        self.egress.advance(n);
        Ok(())
    }

    /// Select loop for `Read`: the client, origin and both write sides.
    pub(super) async fn connection_select(
        &mut self,
        io: &mut ConnectionIo<'_, '_>,
        client_write: &mut ClientSocket,
    ) -> ConnectionResult<()> {
        select! {
            res = io.client_read.next() => {
                match res {
                    Some(Ok(msg)) => {
                        self.handle_client_message(msg).await;
                    }
                    Some(Err(err)) => {
                        debug!("client read error [{}]", err);
                        return Err(ConnectionError::ProtocolError(err).into());
                    }
                    None => {
                        debug!("client stream closed");
                        return Err(ConnectionError::IoError(io::Error::new(
                            io::ErrorKind::ConnectionReset,
                            "client disconnected",
                        )).into());
                    }
                }
            }
            res = io.origin_read.next() => {
                self.origin_read_dispatch(res)?;
            }
            _ = io.origin_write.writable(), if !self.origin_write_buf.is_empty() => {
                self.origin_write_flush(&mut io.origin_write).await?;
            }
            _ = client_write.writable(), if self.egress.has_writable() => {
                self.client_egress_flush(client_write).await?;
            }
            res = io.cacheability_epoch.changed() => {
                // A memory-pressure drop moved the epoch. Draining is otherwise
                // lazy (on the next `analyze`), so an idle connection would pin
                // its handles indefinitely and the drop would reclaim far less
                // than it appears to. The sender lives in the store this
                // connection holds, so an error here means shutdown.
                res.map_err(|_| ConnectionError::IoError(io::Error::other(
                    "cacheability store dropped",
                )))?;
                self.cacheability_cache.epoch_reconcile();
            }
        };

        Ok(())
    }

    /// Await the cache worker's reply for the in-flight query, returning the
    /// leased client write half it hands back. The client write half is with the
    /// worker, so this does **not** write the client — origin messages that
    /// arrive meanwhile buffer in the egress queue and flush once the socket is
    /// restored and we are back in `Read`.
    pub(super) async fn cache_serve_wait(
        &mut self,
        io: &mut ConnectionIo<'_, '_>,
        serving: ServingSlot,
    ) -> ConnectionResult<ClientSocket> {
        // One pinned `Notified` polled across the whole loop: recreating it per
        // iteration would race with `notify_one` and drop the wakeup.
        let reply_slot = &io.reply_slot;
        let notified = reply_slot.notified();
        tokio::pin!(notified);
        loop {
            select! {
                res = io.origin_read.next() => {
                    self.origin_read_dispatch(res)?;
                }
                _ = &mut notified => {
                    match reply_slot.take() {
                        Some(Delivery::Sent(reply)) => {
                            self.handle_cache_outcome(reply.outcome, serving);
                            return Ok(reply.socket);
                        }
                        Some(Delivery::Dropped) => {
                            // Sender dropped without sending: cache died in flight.
                            if log_gate(&CACHE_DEAD_INFLIGHT_LOG, CACHE_DOWN_LOG_WINDOW_SECS) {
                                warn!(
                                    "cache subsystem died with a query in flight; dropping client connection (root cause logged by the cache supervisor)"
                                );
                            } else {
                                debug!("cache channel closed");
                            }
                            self.proxy_status = ProxyStatus::Degraded;
                            return Err(ConnectionError::CacheDead.into());
                        }
                        None => {
                            // Stale permit from a sender dropped while no query
                            // was waiting (dispatch-unavailable fallback): this
                            // query's outcome is still pending. The completed
                            // future must be replaced before polling again.
                            debug!("stale reply-slot wakeup; re-arming");
                            notified.set(reply_slot.notified());
                        }
                    }
                }
                _ = io.origin_write.writable(), if !self.origin_write_buf.is_empty() => {
                    self.origin_write_flush(&mut io.origin_write).await?;
                }
            }
        }
    }

    /// Select loop for `OriginDrain`: a cacheable query is queued behind earlier
    /// responses. Drains origin and flushes the egress queue **without reading
    /// the client**, so no later request is processed before the queued cache
    /// query — preserving response order until the cache slot reaches the head.
    pub(super) async fn connection_select_drain(
        &mut self,
        io: &mut ConnectionIo<'_, '_>,
        client_write: &mut ClientSocket,
    ) -> ConnectionResult<()> {
        select! {
            res = io.origin_read.next() => {
                self.origin_read_dispatch(res)?;
            }
            _ = io.origin_write.writable(), if !self.origin_write_buf.is_empty() => {
                self.origin_write_flush(&mut io.origin_write).await?;
            }
            _ = client_write.writable(), if self.egress.has_writable() => {
                self.client_egress_flush(client_write).await?;
            }
        };

        Ok(())
    }
}
