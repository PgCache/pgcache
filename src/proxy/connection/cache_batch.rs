//! Serving an extended-protocol batch from the cache: one cache slot per
//! Execute, dispatched in order, with the remainder forwarded to origin as one
//! run on a miss.

use std::collections::VecDeque;

use smallvec::SmallVec;
use tokio_util::bytes::Bytes;

use super::ConnectionState;
use super::extended_buffer::{
    AwaitedReplies, DispatchContext, ExecuteEntry, OriginFrames, SYNC_MESSAGE,
};
use crate::cache::messages::slices_concat;
use crate::proxy::ProxyMode;

impl ConnectionState {
    /// Build a dispatch context per entry, queue them, and begin the first slot.
    /// The plan sends only units whose every entry has a candidate.
    pub(super) fn cache_batch_dispatch(&mut self, entries: SmallVec<[ExecuteEntry; 1]>) {
        // Common case: a single Parse/Bind/Describe/Execute. Begin it directly
        // without allocating a batch queue (the trailing-most slots empty).
        if entries.len() == 1 {
            if let Some(mut entry) = entries.into_iter().next()
                && let Some(candidate) = entry.candidate.take()
            {
                self.extended.batch.clear();
                self.cache_slot_begin(DispatchContext::build(entry, candidate, true));
                self.proxy_mode = ProxyMode::OriginDrain;
            }
            return;
        }
        let last = entries.len() - 1;
        let mut contexts = VecDeque::with_capacity(entries.len());
        for (i, mut entry) in entries.into_iter().enumerate() {
            // Eligibility guarantees a candidate; skip defensively rather than
            // panic if that invariant is ever violated.
            let Some(candidate) = entry.candidate.take() else {
                continue;
            };
            contexts.push_back(DispatchContext::build(entry, candidate, i == last));
        }
        if let Some(first) = contexts.pop_front() {
            self.extended.batch = contexts;
            self.cache_slot_begin(first);
            self.proxy_mode = ProxyMode::OriginDrain;
        }
    }

    /// Apply a dispatch context as the current in-flight cache slot: stamp
    /// timing, install pipeline + forward-fallback state, and push the egress
    /// Cache slot.
    pub(super) fn cache_slot_begin(&mut self, ctx: DispatchContext) {
        self.telemetry.cache_timing_start();
        self.extended.dispatch_is_extended = true;
        self.extended.pipeline_context = Some(ctx.pipeline);
        self.extended.slot_parse_statement = ctx.parse_statement;
        self.extended.slot_describe = ctx.describe;
        self.extended.slot_portal = ctx.portal;
        self.extended.pending_lazy_parse = ctx.lazy_parse;
        self.egress.cache_push(ctx.msg);
    }

    /// Advance the batch after a cache hit: begin the next queued slot (staying
    /// in `OriginDrain`) or, when the batch is exhausted, return to `Read`.
    pub(super) fn cache_batch_advance(&mut self) {
        if let Some(next) = self.extended.batch.pop_front() {
            self.cache_slot_begin(next);
            self.proxy_mode = ProxyMode::OriginDrain;
        } else {
            self.proxy_mode = ProxyMode::Read;
        }
    }

    /// What origin owes when the cache slot in flight and the batch entries
    /// behind it are forwarded as one run: each one's Parse and Describe('S'),
    /// in wire order.
    pub(super) fn batch_awaited_take(&mut self) -> AwaitedReplies {
        let mut awaited = AwaitedReplies::default();
        awaited
            .parses
            .extend(self.extended.slot_parse_statement.take());
        awaited.describes.extend(self.extended.slot_describe.take());
        for next in &mut self.extended.batch {
            awaited.parses.extend(next.parse_statement.take());
            awaited.describes.extend(next.describe.take());
        }
        awaited
    }

    /// The cache slot in flight and the batch entries behind it go to origin
    /// with their Binds: origin holds each portal they bind.
    pub(super) fn batch_portals_sent(&mut self) {
        if let Some(portal) = self.extended.slot_portal.take() {
            self.session.portal_sent(&portal);
        }
        for portal in self
            .extended
            .batch
            .iter()
            .filter_map(|next| next.portal.as_ref())
        {
            self.session.portal_sent(portal);
        }
    }

    /// Add the remaining batch entries (each without a Sync) and one
    /// synthesized `Sync` to `frames`, so origin runs them in a single implicit
    /// transaction and emits exactly one ReadyForQuery. Puts a lazy Parse ahead
    /// of any entry that needs one.
    pub(super) fn batch_remaining_forward(&mut self, frames: &mut OriginFrames) {
        while let Some(next) = self.extended.batch.pop_front() {
            if let Some(statement) = next.lazy_parse {
                self.origin_statement_ensure(frames, statement);
            }
            frames.client_frames(slices_concat(&next.pipeline.buffered_bytes).freeze());
        }
        frames.client_frames(Bytes::from_static(SYNC_MESSAGE.as_slice()));
    }
}
