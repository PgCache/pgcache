//! What the proxy does with a client unit, decided once at the unit's end.
//!
//! First match wins:
//!
//! 1. the client's group has failed: the unit is discarded, as origin would
//!    skip it, and the group's Sync is answered;
//! 2. a statement name in the unit is waiting on origin's answer to an
//!    earlier Parse or Close, the client's or a Parse the proxy sent for a
//!    statement origin lacked, or the unit uses a portal only the proxy
//!    holds while origin owes a reply, or origin has yet to say where it
//!    stood when it bound a portal the cache stored the first rows of: the
//!    unit waits for it;
//! 3. the unit uses a portal whose result the cache stored, outside a failed
//!    block: the Executes, Describes and Closes of stored portals at its
//!    head are answered from the cache, and frames ahead of one go to origin
//!    ending in a Flush of the proxy's own, the rest waiting for their
//!    replies (ADR-076). Of a portal origin holds too, only the Executes
//!    that end within the stored rows are answered so (ADR-077);
//! 4. origin holds part of the group: the unit goes to origin;
//! 5. the proxy can answer every frame itself (Close of a statement origin
//!    does not hold, Parse and Describe from a stored description);
//! 6. every Execute is a cacheable read in clean shape, at a Sync: one cache
//!    slot each, a miss sending it and the rest to origin; one with a row
//!    limit inside a block keeps what its portal's later frames read. A Bind
//!    of a cacheable read that no frame runs, at a Flush once origin owes
//!    the client no reply or at a Sync inside a block, is one slot that
//!    stores the portal's result (ADR-076). A
//!    slot that stored the first rows of a longer result sends its Bind to
//!    origin and holds its Execute as a unit of its own (ADR-077);
//! 7. only statements are parsed, described or closed, at a Flush: the unit
//!    goes to origin ending in a Sync of the proxy's own, so origin is at
//!    rest for what the client sends next;
//! 8. anything else goes to origin, behind the statements it needs there.

use smallvec::smallvec;
use tokio_util::bytes::Bytes;
use tracing::trace;

use super::ConnectionState;
use super::cache_batch::BatchEnd;
use super::extended_buffer::{ExecuteEntry, ExtendedBuffer, OriginFrames};
use super::session::StatementState;
use super::stored_portal::StoredPlan;
use super::unit::UnitEnd;
use crate::cache::messages::PortalRun;
use crate::pg::protocol::backend::TransactionStatus;
use crate::pg::protocol::frontend::PgFrontendMessage;
use crate::proxy::{ProxyMode, ProxyStatus};

/// How frames forwarded to origin end.
pub(super) enum ForwardEnd<'a> {
    /// With the client's own Flush or Sync.
    Client(&'a [u8]),
    /// With a Sync of the proxy's own, whose ReadyForQuery it keeps.
    ProxySync,
}

impl ConnectionState {
    /// Gather an extended-protocol frame into the unit.
    pub(super) fn unit_frame_push(&mut self, msg: PgFrontendMessage) {
        let data = msg.data.freeze();
        if data.first() == Some(&b'E') {
            let m = crate::metrics::handles();
            m.query.total.increment(1);
            m.conn.extended_queries.increment(1);
            self.telemetry.query_receive();
        }
        self.extended.unit.frames.push(data);
    }

    /// The client reached a flush point: plan the unit.
    pub(super) async fn unit_end(&mut self, end: UnitEnd) {
        if self.extended.group_failed {
            self.unit_discard(end);
            return;
        }
        if self.unit_waits() {
            trace!("net: unit waits for origin to settle what it names");
            self.extended.held = Some(end);
            self.proxy_mode = ProxyMode::OriginSettle;
            return;
        }
        let StoredPlan::Plan(end) = self.unit_stored_plan(end) else {
            return;
        };
        self.unit_walk();
        match end {
            UnitEnd::Sync(sync) => self.unit_sync(sync),
            UnitEnd::Flush(flush) => self.unit_client_flush(flush),
            UnitEnd::Query(query) => self.simple_query_handle(query).await,
        }
    }

    /// Whether the client must not be read yet: a Sync of the proxy's own is
    /// unanswered, or the unit held back still waits on origin's answer.
    pub(super) fn settle_pending(&self) -> bool {
        self.exchanges.proxy_sync_pending() || (self.extended.held.is_some() && self.unit_waits())
    }

    /// Whether the unit names a statement or a portal origin has yet to
    /// settle. Only while a reply is on its way: with none, waiting would
    /// change nothing.
    fn unit_waits(&self) -> bool {
        !self.exchanges.is_empty() && self.unit_speculative()
    }

    /// Origin is skipping this group to its Sync, so the proxy drops the
    /// unit: a Flush gets nothing, a simple Query is discarded unanswered,
    /// and the Sync ends the group.
    fn unit_discard(&mut self, end: UnitEnd) {
        self.extended.unit.frames.clear();
        let UnitEnd::Sync(sync) = end else {
            return;
        };
        self.extended.group_failed = false;
        if self.local_ready_possible() {
            trace!("net: Sync of a failed group → local ReadyForQuery");
            self.local_ready_push();
        } else {
            self.origin_frames_write(OriginFrames::client(sync), None);
        }
    }

    /// Whether the proxy may end a group itself: origin holds none of it,
    /// and the transaction status the proxy knows is the one origin would
    /// report.
    pub(super) fn local_ready_possible(&self) -> bool {
        self.exchanges.at_rest() && self.status_current()
    }

    /// Whether no reply on its way can change the transaction status.
    /// Outside a block only a simple Query or an Execute can; inside one any
    /// failure does.
    pub(super) fn status_current(&self) -> bool {
        if self.in_transaction() {
            !self.exchanges.client_replies_pending()
        } else {
            !self.exchanges.status_may_move()
        }
    }

    /// A ReadyForQuery of the proxy's own, which ends a group as origin's
    /// does.
    pub(super) fn local_ready_push(&mut self) {
        self.egress.synth_push(Bytes::from_static(
            self.transaction_status.ready_for_query_message(),
        ));
        if !self.in_transaction() {
            self.session.portals_clear();
        }
    }

    /// Plan a unit that ends in a Sync.
    fn unit_sync(&mut self, sync: Bytes) {
        let local_closes = self.deferred_close_completes_flush();
        let origin_group_open = !self.exchanges.at_rest();

        let Some(mut buffer) = self.extended.buffer_take() else {
            // Nothing for origin in the whole group: it has nothing to end.
            if local_closes > 0 && self.local_ready_possible() {
                trace!("net: bare Sync → local ReadyForQuery (local closes only)");
                self.local_ready_push();
            } else {
                trace!("net: proxy→origin Sync (no buffer)");
                self.origin_frames_write(OriginFrames::client(sync), None);
            }
            return;
        };

        if origin_group_open {
            self.extended_buffer_forward_to_origin(buffer, ForwardEnd::Client(&sync));
            trace!("net: Sync → origin (group already forwarded)");
        } else if self.local_parse_answer(&buffer, true) {
            trace!("net: Sync → local ParseComplete and description");
        } else if self.cache_batch_eligible(&buffer) {
            let entries = buffer.entries;
            trace!("net: Sync → cache batch ({} executes)", entries.len());
            self.cache_batch_dispatch(entries, BatchEnd::ClientSync);
        } else if let Some(entry) = self
            .block_open()
            .then(|| self.bind_store_entry(&mut buffer))
            .flatten()
        {
            trace!("net: Sync → cache stores the result of a Bind");
            self.cache_batch_dispatch(smallvec![entry], BatchEnd::ClientSync);
        } else {
            self.extended_buffer_forward_to_origin(buffer, ForwardEnd::Client(&sync));
            trace!("net: Sync → origin (forwarded buffer)");
        }
    }

    /// Plan a unit the client's Flush ends: the cache may store the result
    /// of a Bind no frame of it runs, which a Flush of the proxy's own does
    /// not allow, since the rest of its unit waits on origin's replies alone.
    /// Not while origin owes the client a reply: outside a block its
    /// ReadyForQuery, for a request sent ahead of the Bind, drops every
    /// portal the session holds.
    fn unit_client_flush(&mut self, flush: Bytes) {
        if self.exchanges.at_rest()
            && !self.exchanges.client_replies_pending()
            && let Some(mut buffer) = self.extended.buffer_take()
        {
            if let Some(entry) = self.bind_store_entry(&mut buffer) {
                self.deferred_close_completes_flush();
                trace!("net: Flush → cache stores the result of a Bind");
                self.cache_batch_dispatch(smallvec![entry], BatchEnd::ClientFlush);
                return;
            }
            self.extended.buffer = Some(buffer);
        }
        self.unit_flush(flush);
    }

    /// Plan a unit that ends in a Flush.
    pub(super) fn unit_flush(&mut self, flush: Bytes) {
        self.deferred_close_completes_flush();
        let Some(buffer) = self.extended.buffer_take() else {
            self.origin_write_buf.push_back(flush);
            return;
        };

        if !self.exchanges.at_rest() {
            self.extended_buffer_forward_to_origin(buffer, ForwardEnd::Client(&flush));
            trace!("net: Flush → origin (group already forwarded)");
        } else if self.local_parse_answer(&buffer, false) {
            trace!("net: Flush → local ParseComplete and description");
        } else if buffer.statements_only() {
            self.extended_buffer_forward_to_origin(buffer, ForwardEnd::ProxySync);
            self.proxy_mode = ProxyMode::OriginSettle;
            trace!("net: Flush → origin, ended by the proxy's Sync");
        } else {
            self.extended_buffer_forward_to_origin(buffer, ForwardEnd::Client(&flush));
            trace!("net: Flush → origin (forwarded buffer)");
        }
    }

    /// Whether every Execute in the unit can be answered from the cache:
    /// global cache gating, no trailing frames, nothing only origin can
    /// answer, no portal used that the frame's own segment does not bind,
    /// and each entry certain — see [`Self::cache_entry_certain`].
    fn cache_batch_eligible(&self, buffer: &ExtendedBuffer) -> bool {
        !buffer.entries.is_empty()
            && buffer.pending.bytes.is_empty()
            && !buffer.forward_only
            && buffer.portal_needs.is_empty()
            && self.cache_dispatch_possible()
            && self.proxy_status == ProxyStatus::Normal
            && buffer
                .entries
                .iter()
                .all(|entry| self.cache_entry_certain(entry))
    }

    /// The unit's Bind as an entry of its own, when no frame of the unit runs
    /// the portal and the cache can store its result for the frames that
    /// will (ADR-076): one clean Bind of a cacheable read, with its Parse
    /// and a Describe if any, and nothing only origin can answer.
    fn bind_store_entry(&mut self, buffer: &mut ExtendedBuffer) -> Option<ExecuteEntry> {
        let shape = buffer.entries.is_empty()
            && buffer.pending.has_bind
            && !buffer.forward_only
            && buffer.portal_needs.is_empty()
            && self.cache_dispatch_possible()
            && self.proxy_status == ProxyStatus::Normal;
        if !shape {
            return None;
        }
        let portal = buffer.pending.bind_portal.clone()?;
        let candidate =
            self.execute_cache_candidate(&portal, buffer.pending.describe, PortalRun::Store)?;
        let entry = buffer.bind_seal(candidate);
        if self.cache_entry_certain(&entry) {
            return Some(entry);
        }
        buffer.pending = entry.prep;
        None
    }

    /// Whether origin holds the session in a block that has not failed.
    fn block_open(&self) -> bool {
        self.transaction_status == TransactionStatus::InTransaction
    }

    /// Whether the proxy can answer `entry` for origin: a cacheable read of
    /// the portal the entry binds itself (origin runs a portal once), over a
    /// statement whose Parse is not on the wire unanswered. A Parse or a
    /// statement Describe in the entry is of that statement, and the Parse
    /// one origin would accept.
    fn cache_entry_certain(&self, entry: &ExecuteEntry) -> bool {
        let Some(candidate) = &entry.candidate else {
            return false;
        };
        let settled = self
            .session
            .statement(candidate.statement)
            .is_some_and(|stmt| stmt.state() != StatementState::Proposed);
        !entry.prep.dirty
            && entry.prep.has_bind
            && entry.prep.bind_portal == entry.portal_name
            && settled
            && entry.prep.parses.iter().all(|statement| {
                *statement == candidate.statement && self.session.parse_certain(*statement)
            })
            && entry
                .prep
                .describes
                .iter()
                .all(|describe| describe.statement == Some(candidate.statement))
    }
}
