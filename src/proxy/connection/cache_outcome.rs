//! Settling the cache slot in flight: a hit confirms what the worker
//! answered, a page of a stored portal settles on its own outcome, and
//! any fallback hands the slot's frames to origin.

#[cfg(feature = "fault-injection")]
use std::sync::LazyLock;

use tokio_util::bytes::BytesMut;
use tracing::{debug, trace, warn};

use super::ConnectionState;
use super::cache_batch::{BatchEnd, CacheSlot, ExtendedServing, PageOrigin, ServingSlot};
use super::unit::UnitEnd;
use crate::cache::messages::{PipelineContext, slices_concat};
use crate::cache::{CacheMessage, CacheOutcome, StoredPortal};
#[cfg(feature = "fault-injection")]
use crate::pg::protocol::encode::notice_response_encode;
use crate::proxy::ProxyMode;
use crate::proxy::egress::EgressQueue;
use crate::timing::QueryTiming;

/// Test-only forward tag (`PGCACHE_FAULT_FORWARD_NOTICE`): a cacheable read
/// that falls back to origin is preceded by a NOTICE, so the consistency
/// harness can tell origin-served reads from cache serves (PGC-483).
#[cfg(feature = "fault-injection")]
fn fault_forward_notice_push(egress: &mut EgressQueue<CacheSlot>) {
    static ENABLED: LazyLock<bool> =
        LazyLock::new(|| std::env::var_os("PGCACHE_FAULT_FORWARD_NOTICE").is_some());
    if !*ENABLED {
        return;
    }
    let mut buf = BytesMut::new();
    if notice_response_encode(FORWARD_NOTICE, &mut buf).is_ok() {
        egress.head_origin_prepend(buf.freeze());
    }
}
#[cfg(not(feature = "fault-injection"))]
fn fault_forward_notice_push(_egress: &mut EgressQueue<CacheSlot>) {}

/// The message of the forward tag; the consistency harness matches it verbatim.
#[cfg(feature = "fault-injection")]
const FORWARD_NOTICE: &str = "pgcache: forwarded to origin";

impl ConnectionState {
    /// Handle the outcome of a cache reply (the leased socket has already been
    /// recovered by `cache_serve_wait`), which ends the slot `serving` was.
    /// If the cache indicates error or needs forwarding, send the query to
    /// origin instead.
    pub(super) fn handle_cache_outcome(&mut self, outcome: CacheOutcome, serving: ServingSlot) {
        let serving = match serving {
            ServingSlot::Page(origin) => {
                self.page_outcome_handle(outcome, origin);
                return;
            }
            serving @ (ServingSlot::Simple | ServingSlot::Extended(_)) => serving,
        };
        trace!(
            "net: cache→proxy reply={}",
            match &outcome {
                CacheOutcome::Complete(_) => "Complete",
                CacheOutcome::Kept(..) => "Kept",
                CacheOutcome::Prefix(..) => "Prefix",
                CacheOutcome::Unproven => "Unproven",
                CacheOutcome::Forward(_, _) => "Forward",
                CacheOutcome::Error(_) => "Error",
                CacheOutcome::Abandon => "Abandon",
            }
        );
        match outcome {
            CacheOutcome::Complete(timing) => self.cache_hit_settle(timing, serving, None),
            CacheOutcome::Kept(stored, timing) => {
                self.cache_hit_settle(timing, serving, Some(stored));
            }
            CacheOutcome::Prefix(stored, buf, timing) => match serving {
                ServingSlot::Extended(mut extended) => match extended.portal.take() {
                    Some(portal) => {
                        debug!("origin holds the portal for the rows past those stored");
                        self.prefix_settle(stored, buf.freeze(), timing, extended, portal);
                    }
                    None => {
                        self.cache_reply_forward(
                            buf,
                            Some(timing),
                            ServingSlot::Extended(extended),
                        );
                    }
                },
                serving @ (ServingSlot::Simple | ServingSlot::Page(_)) => {
                    self.cache_reply_forward(buf, Some(timing), serving);
                }
            },
            // Only a page is left unread, and pages are settled above.
            CacheOutcome::Unproven => {
                crate::metrics::handles().query.cache_error.increment(1);
                self.egress.cache_done();
                self.close_requested = true;
            }
            CacheOutcome::Error(buf) => {
                crate::metrics::handles().query.cache_error.increment(1);
                debug!("forwarding to origin");
                self.cache_reply_forward(buf, None, serving);
            }
            // A serve failed after bytes reached the client inside a block:
            // the client got an ErrorResponse but origin's block is healthy,
            // and no synthesized ReadyForQuery can reconcile the two (a `T`
            // would let a later COMMIT commit what the client believes
            // failed). Close the connection: origin rolls the block back.
            CacheOutcome::Abandon => {
                crate::metrics::handles().query.cache_error.increment(1);
                warn!(
                    "cache serve failed mid-response inside a transaction block; closing the connection so origin rolls the block back"
                );
                self.egress.cache_done();
                self.close_requested = true;
            }
            CacheOutcome::Forward(buf, timing) => {
                crate::metrics::handles().query.cache_miss.increment(1);
                debug!("forwarding to origin");
                self.cache_reply_forward(buf, Some(timing), serving);
            }
        }
    }

    /// Settle a cache hit: the worker wrote the full response directly to
    /// the client socket. Origin saw nothing; lazy-Parse-on-forward catches
    /// up the next time the proxy forwards. `stored` is what the worker kept
    /// of a portal it ran with a row limit inside a block.
    fn cache_hit_settle(
        &mut self,
        timing: Option<QueryTiming>,
        serving: ServingSlot,
        stored: Option<StoredPortal>,
    ) {
        let m = crate::metrics::handles();
        m.query.cache_hit.increment(1);
        if self.in_transaction() {
            m.txn.served.increment(1);
        }
        self.telemetry.cache_complete(timing);

        // Pop the serving cache slot so the next slot can flush.
        self.egress.cache_done();
        match serving {
            ServingSlot::Simple => self.session.simple_query(false),
            ServingSlot::Page(_) => {}
            ServingSlot::Extended(ExtendedServing {
                parse_statement,
                portal,
                ..
            }) => {
                // The worker answered the slot's Parse: the statement
                // exists, and origin has not seen it.
                if let Some(statement) = parse_statement {
                    self.session.parse_accepted_locally(statement);
                }
                match (portal, stored) {
                    (Some(portal), Some(stored)) => self.session.portal_store(&portal, stored),
                    (Some(portal), None) => self.session.portal_served_locally(&portal),
                    (None, _) => {}
                }
            }
        }

        // Advance to the next batched execute, or finish.
        self.cache_batch_advance();
        // The batch's Sync, outside a block, drops every portal.
        if self.batch_synced_outside_block() {
            self.session.portals_clear();
        }
    }

    /// Whether the batch just served is done and ended at the client's
    /// Sync outside a block.
    fn batch_synced_outside_block(&self) -> bool {
        matches!(self.proxy_mode, ProxyMode::Read)
            && !self.in_transaction()
            && self.extended.batch_end == BatchEnd::ClientSync
    }

    /// Settle the pages of stored portals. A page left unread, with
    /// nothing sent, is origin's to answer when origin holds the portal
    /// too (`origin`). Any other failure has sent the client an error, and
    /// the connection closes.
    fn page_outcome_handle(&mut self, outcome: CacheOutcome, origin: Option<Box<PageOrigin>>) {
        match (outcome, origin) {
            (CacheOutcome::Complete(_), origin) => {
                self.egress.cache_done();
                crate::metrics::handles().query.cache_hit.increment(1);
                if let Some(origin) = &origin {
                    self.session.portal_proven(&origin.portal);
                    self.page_group_end();
                }
                self.proxy_mode = if self.egress.cache_pending() {
                    ProxyMode::OriginDrain
                } else if self.extended.held.is_some() {
                    ProxyMode::OriginSettle
                } else {
                    ProxyMode::Read
                };
            }
            (CacheOutcome::Unproven, Some(origin)) => self.page_origin_answer(*origin),
            (_, _) => {
                self.egress.cache_done();
                crate::metrics::handles().query.cache_error.increment(1);
                self.close_requested = true;
            }
        }
    }

    /// A page origin could have answered was read, and its unit's end was
    /// held for it: when the page was the last of the unit and a Sync ends
    /// it, the proxy ends the group itself if origin holds none of it.
    fn page_group_end(&mut self) {
        if self.page_group_ends_locally() {
            self.extended.held = None;
            self.local_ready_push();
        }
    }

    /// Whether the page read was the last frame of a unit a Sync ends,
    /// with nothing of the group on origin.
    fn page_group_ends_locally(&self) -> bool {
        self.extended.unit.frames.is_empty()
            && matches!(self.extended.held, Some(UnitEnd::Sync(_)))
            && !self.egress.cache_pending()
            && self.local_ready_possible()
    }

    /// Leave the frames a page slot was to answer to origin, which holds
    /// their portal too: nothing of the page was sent. Origin skips the
    /// rows the client has, and the frames go back to the head of their
    /// unit, whose end was held.
    pub(super) fn page_origin_answer(&mut self, origin: PageOrigin) {
        self.egress.cache_done();
        crate::metrics::handles().query.cache_miss.increment(1);
        if origin.position == 0 {
            self.session.portal_sent(&origin.portal);
        } else {
            self.session
                .portal_rest_to_origin(&origin.portal, origin.position);
        }
        let mut frames = origin.frames;
        frames.extend(self.extended.unit.frames.drain(..));
        self.extended.unit.frames = frames;
        self.proxy_mode = if self.extended.held.is_some() {
            ProxyMode::OriginSettle
        } else {
            ProxyMode::Read
        };
    }

    /// Convert the serving `Cache` slot to an `Origin` slot in place and
    /// forward what `serving` was to origin, with `current_bytes` its frames:
    /// a simple Query on its own, an Execute with the rest of its batch (see
    /// [`Self::batch_forward`]). Returns to `Read`. Shared by every
    /// cache→origin fallback (miss/error, search_path-unknown,
    /// cache-unavailable).
    pub(super) fn forward_current_and_rest(
        &mut self,
        current_bytes: BytesMut,
        serving: ServingSlot,
    ) {
        let slot = self
            .egress
            .cache_to_origin()
            .unwrap_or_else(|| self.egress.origin_open());
        fault_forward_notice_push(&mut self.egress);
        self.proxy_mode = ProxyMode::Read;
        match serving {
            // A simple `Query` is its own request: origin answers it up to
            // its ReadyForQuery, and nothing is batched behind it.
            ServingSlot::Simple => {
                if self.origin_stream_write_into(slot, current_bytes.freeze(), None) {
                    self.session.simple_query(true);
                }
            }
            ServingSlot::Extended(serving) => {
                let frames = self.batch_forward(serving, current_bytes.freeze());
                self.origin_frames_write(frames, Some(slot));
            }
            // Pages are settled by their own outcome, never forwarded here.
            ServingSlot::Page(_) => self.close_requested = true,
        }
    }

    /// Forward a cache miss/error to origin: the worker returns the missed
    /// entry's bytes, which we forward along with the rest of the batch.
    pub(super) fn cache_reply_forward(
        &mut self,
        buf: BytesMut,
        timing: Option<QueryTiming>,
        serving: ServingSlot,
    ) {
        self.telemetry.origin_forward(timing);
        self.forward_current_and_rest(buf, serving);
    }

    /// Fall back to forwarding a cacheable query to origin before it reached
    /// a worker (search_path unknown, a gate that refuses the read): forward
    /// the pipeline/raw bytes plus the rest of the batch.
    pub(super) fn cache_slot_forward_to_origin(
        &mut self,
        msg: CacheMessage,
        pipeline: Option<PipelineContext>,
        serving: ServingSlot,
    ) {
        let bytes = pipeline.map_or_else(|| msg.into_data(), |p| slices_concat(&p.buffered_bytes));
        self.forward_current_and_rest(bytes, serving);
    }
}
