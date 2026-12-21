//! Ordered egress queue — the single source of truth for the order in which
//! client-bound responses leave a connection.
//!
//! A connection's client responses are produced by three sources that can
//! complete out of order:
//! * **origin relay** — bytes streamed back from the origin database,
//! * **synth** — locally synthesized responses (e.g. cached ParseComplete +
//!   Describe), and
//! * **cache** — responses produced by the cache worker.
//!
//! Each accepted client request reserves a slot here in receive order. Slots
//! flush to the client strictly in order, and a slot may flush only once it is
//! complete *and* every earlier slot has flushed.
//!
//! The queue knows nothing of origin's reply order: which slot an origin
//! message belongs in is decided by the exchange queue (`proxy::exchange`),
//! which holds the [`SlotId`] of each origin-bound write.
//!
//! ## Flush model
//!
//! Only the **head** slot is ever written:
//! * `Origin` — its already-arrived bytes may stream out as they arrive; the
//!   slot is popped once it is sealed (nothing more will be relayed into it)
//!   and drained.
//! * `Synth` — complete on enqueue; popped once drained.
//! * `Cache` — carries no bytes here. When it reaches the head it signals the
//!   connection to dispatch the query to the worker (which writes the response
//!   directly to the client socket); the slot is popped on `CacheReply`.
//!
//! Because the `Cache` slot only dispatches once it is at the head, the worker
//! never writes while earlier responses are still pending — closing the
//! interleaving/reordering hazard (PGC-213) by construction.

use std::collections::VecDeque;

use tokio_util::bytes::Bytes;

/// Names one slot for as long as it is queued. Slots leave from the head
/// only, so ids are consecutive in queue order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SlotId(u64);

/// One pending client-bound response, in receive order. Generic over the cache
/// payload `C` (the proxy uses its `CacheSlot`), which the queue treats
/// opaquely.
enum EgressSlot<C> {
    /// Response relayed from origin. `buf` accumulates relayed bytes; `sealed`
    /// is set once no further bytes will be appended.
    Origin { buf: VecDeque<Bytes>, sealed: bool },
    /// Locally synthesized response — complete the moment it is enqueued.
    Synth { buf: Bytes },
    /// Cacheable query served by the worker. The message is taken when the slot
    /// reaches the head and is dispatched; `serving` then marks the in-flight
    /// window until `CacheReply`.
    Cache { msg: Option<C>, serving: bool },
}

/// Ordered queue of pending client responses for one connection.
pub(super) struct EgressQueue<C> {
    slots: VecDeque<EgressSlot<C>>,
    /// Id of the head slot, or of the next slot pushed when the queue is
    /// empty.
    head_id: u64,
    /// Buffers of removed `Origin` slots, kept for the next one opened so a
    /// forward in steady state allocates no queue.
    spare_buffers: Vec<VecDeque<Bytes>>,
}

/// Spare origin buffers kept; a connection rarely has more open at once.
const SPARE_BUFFERS: usize = 2;

impl<C> EgressQueue<C> {
    pub(super) fn new() -> Self {
        Self {
            slots: VecDeque::new(),
            head_id: 0,
            spare_buffers: Vec::new(),
        }
    }

    /// Remove the head slot and any slot behind it that is already complete.
    fn head_remove(&mut self) {
        self.head_pop();
        self.prune_done();
    }

    /// Remove the head slot, keeping an `Origin` slot's buffer as a spare.
    fn head_pop(&mut self) {
        if let Some(removed) = self.slots.pop_front() {
            self.head_id += 1;
            if let EgressSlot::Origin { mut buf, .. } = removed
                && self.spare_buffers.len() < SPARE_BUFFERS
            {
                buf.clear();
                self.spare_buffers.push(buf);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    fn slot_mut(&mut self, slot: SlotId) -> Option<&mut EgressSlot<C>> {
        let index = usize::try_from(slot.0.checked_sub(self.head_id)?).ok()?;
        self.slots.get_mut(index)
    }

    // --- Producers ---------------------------------------------------------

    /// Reserve a slot for a response origin will send. Call this as the
    /// request is written to origin, so a later synth or cache slot can't
    /// jump ahead of a response whose bytes haven't arrived yet.
    pub(super) fn origin_open(&mut self) -> SlotId {
        let slot = SlotId(self.head_id + self.slots.len() as u64);
        self.slots.push_back(EgressSlot::Origin {
            buf: self.spare_buffers.pop().unwrap_or_default(),
            sealed: false,
        });
        slot
    }

    /// Append relayed origin bytes to `slot`.
    pub(super) fn origin_append(&mut self, slot: SlotId, bytes: Bytes) {
        if bytes.is_empty() {
            return;
        }
        match self.slot_mut(slot) {
            Some(EgressSlot::Origin { buf, .. }) => buf.push_back(bytes),
            Some(EgressSlot::Synth { .. } | EgressSlot::Cache { .. }) | None => {
                debug_assert!(false, "origin bytes appended to a slot that takes none");
            }
        }
    }

    /// Nothing more will be relayed into `slot`.
    pub(super) fn origin_seal(&mut self, slot: SlotId) {
        if let Some(EgressSlot::Origin { sealed, .. }) = self.slot_mut(slot) {
            *sealed = true;
        }
        // A slot sealed while already drained (a reply with no ReadyForQuery,
        // flushed before the seal) is complete and must be removed so it
        // can't block later slots.
        self.prune_done();
    }

    /// Remove fully delivered slots at the head: a sealed, drained `Origin`
    /// slot. (`Synth` slots are dropped by `advance` when drained; `Cache`
    /// slots only by `cache_done`.)
    fn prune_done(&mut self) {
        while matches!(
            self.slots.front(),
            Some(EgressSlot::Origin { buf, sealed: true }) if buf.is_empty()
        ) {
            self.head_pop();
        }
    }

    /// Enqueue a fully-formed synthesized response.
    pub(super) fn synth_push(&mut self, buf: Bytes) {
        if !buf.is_empty() {
            self.slots.push_back(EgressSlot::Synth { buf });
        }
    }

    /// Enqueue a cacheable query to be served by the worker when it reaches the
    /// head of the queue.
    pub(super) fn cache_push(&mut self, msg: C) {
        self.slots.push_back(EgressSlot::Cache {
            msg: Some(msg),
            serving: false,
        });
    }

    // --- Driver ------------------------------------------------------------

    /// Whether the head slot has bytes ready to write to the client right now.
    /// A `Cache` slot is never writable here — it is dispatched to the worker
    /// (via [`Self::cache_dispatch`]) when it reaches the head, and the worker
    /// writes its response directly.
    pub(super) fn has_writable(&self) -> bool {
        match self.slots.front() {
            Some(EgressSlot::Synth { .. }) => true,
            Some(EgressSlot::Origin { buf, .. }) => !buf.is_empty(),
            Some(EgressSlot::Cache { .. }) | None => false,
        }
    }

    /// Next contiguous bytes to write from the head slot, or empty if the head
    /// is not writable.
    pub(super) fn write_chunk(&self) -> &[u8] {
        match self.slots.front() {
            Some(EgressSlot::Synth { buf }) => buf,
            Some(EgressSlot::Origin { buf, .. }) => buf.front().map_or(&[], |b| b),
            Some(EgressSlot::Cache { .. }) | None => &[],
        }
    }

    /// Record that `n` bytes from the head slot were written, popping the slot
    /// when it is fully delivered (a `Synth` slot once drained; an `Origin`
    /// slot once sealed and drained).
    pub(super) fn advance(&mut self, mut n: usize) {
        let done = match self.slots.front_mut() {
            Some(EgressSlot::Synth { buf }) => {
                let take = n.min(buf.len());
                let _ = buf.split_to(take);
                buf.is_empty()
            }
            Some(EgressSlot::Origin { buf, sealed }) => {
                while n > 0 {
                    let Some(chunk) = buf.front_mut() else { break };
                    let take = n.min(chunk.len());
                    let _ = chunk.split_to(take);
                    n -= take;
                    if chunk.is_empty() {
                        buf.pop_front();
                    }
                }
                *sealed && buf.is_empty()
            }
            Some(EgressSlot::Cache { .. }) | None => {
                debug_assert!(n == 0, "advance on a non-writable head");
                false
            }
        };
        if done {
            self.head_remove();
        }
    }

    /// Whether the head slot is a cache read not yet dispatched: every
    /// response ahead of it has been written out.
    pub(super) fn cache_dispatch_ready(&self) -> bool {
        matches!(
            self.slots.front(),
            Some(EgressSlot::Cache { serving: false, .. })
        )
    }

    /// Transition the head `Cache` slot into the serving state and take its
    /// message for dispatch to the worker. Returns `None` if the head is not a
    /// pending cache slot.
    pub(super) fn cache_dispatch(&mut self) -> Option<C> {
        match self.slots.front_mut() {
            Some(EgressSlot::Cache { msg, serving }) if !*serving => {
                *serving = true;
                msg.take()
            }
            _ => None,
        }
    }

    /// Replace the head `Cache` slot with a fresh `Origin` slot in place — used
    /// when a dispatched cacheable query falls back to origin (cache miss/error,
    /// search_path unknown, socket creation failure, or the worker being
    /// unavailable). The slot keeps its position, and its id, so the forwarded
    /// response stays correctly ordered ahead of any later pipelined slots.
    /// The caller already holds the query message (taken by `cache_dispatch`),
    /// so it is not returned. `None` if the head is not a cache slot.
    pub(super) fn cache_to_origin(&mut self) -> Option<SlotId> {
        let buf = self.spare_buffers.pop().unwrap_or_default();
        match self.slots.front_mut() {
            Some(slot @ EgressSlot::Cache { .. }) => {
                *slot = EgressSlot::Origin { buf, sealed: false };
                Some(SlotId(self.head_id))
            }
            _ => {
                self.spare_buffers.push(buf);
                None
            }
        }
    }

    /// Put `bytes` ahead of everything in the head `Origin` slot, so they reach
    /// the client right before the origin response it awaits. No-op unless the
    /// head is an `Origin` slot.
    #[cfg(feature = "fault-injection")]
    pub(super) fn head_origin_prepend(&mut self, bytes: Bytes) {
        if let Some(EgressSlot::Origin { buf, .. }) = self.slots.front_mut() {
            buf.push_front(bytes);
        }
    }

    /// Whether a cache slot waits anywhere in the queue.
    pub(super) fn cache_pending(&self) -> bool {
        self.slots
            .iter()
            .any(|slot| matches!(slot, EgressSlot::Cache { .. }))
    }

    /// Pop the head `Cache` slot after its `CacheReply` was received.
    pub(super) fn cache_done(&mut self) {
        debug_assert!(
            matches!(self.slots.front(), Some(EgressSlot::Cache { serving, .. }) if *serving),
            "cache_done without a serving cache head",
        );
        if matches!(self.slots.front(), Some(EgressSlot::Cache { .. })) {
            self.head_remove();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The Cache slot payload is opaque to the queue, so tests use a trivial
    // stand-in instead of constructing a real `CacheMessage`.
    type TestQueue = EgressQueue<&'static str>;

    #[test]
    fn test_empty_queue_is_idle() {
        let q = TestQueue::new();
        assert!(q.is_empty());
        assert!(!q.has_writable());
        assert!(q.write_chunk().is_empty());
    }

    #[test]
    fn test_origin_streams_then_pops_on_seal() {
        let mut q = TestQueue::new();
        let slot = q.origin_open();
        q.origin_append(slot, Bytes::from_static(b"row1"));
        assert!(q.has_writable());
        assert_eq!(q.write_chunk(), b"row1");

        // Partial write within the chunk.
        q.advance(2);
        assert_eq!(q.write_chunk(), b"w1");
        q.advance(2);
        // Unsealed and drained → still present (more may arrive), but idle.
        assert!(!q.is_empty());
        assert!(!q.has_writable());

        q.origin_append(slot, Bytes::from_static(b"Z"));
        q.origin_seal(slot);
        assert!(q.has_writable());
        q.advance(1);
        // Sealed and drained → popped.
        assert!(q.is_empty());
    }

    #[test]
    fn test_synth_flushes_and_pops() {
        let mut q = TestQueue::new();
        q.synth_push(Bytes::from_static(b"12345"));
        assert!(q.has_writable());
        q.advance(5);
        assert!(q.is_empty());
    }

    #[test]
    fn test_empty_synth_ignored() {
        let mut q = TestQueue::new();
        q.synth_push(Bytes::new());
        assert!(q.is_empty());
    }

    #[test]
    fn test_synth_does_not_jump_ahead_of_earlier_unsealed_origin() {
        // R1 forwarded (origin), R2 synth: the synth must wait behind R1.
        let mut q = TestQueue::new();
        let r1 = q.origin_open();
        q.synth_push(Bytes::from_static(b"R2"));

        // R1 has no bytes yet → head idle even though R2 is ready.
        assert!(!q.has_writable());

        // R1's bytes arrive and seal.
        q.origin_append(r1, Bytes::from_static(b"R1"));
        q.origin_seal(r1);
        assert_eq!(q.write_chunk(), b"R1");
        q.advance(2); // R1 done → popped
        // Now R2 (synth) is at the head.
        assert!(q.has_writable());
        assert_eq!(q.write_chunk(), b"R2");
        q.advance(2);
        assert!(q.is_empty());
    }

    #[test]
    fn test_origin_bytes_land_in_the_slot_named() {
        // R1 and R3 both forwarded; bytes for R3 may arrive while R1 is
        // still at the head.
        let mut q = TestQueue::new();
        let r1 = q.origin_open();
        q.synth_push(Bytes::from_static(b"r2"));
        let r3 = q.origin_open();
        q.origin_append(r3, Bytes::from_static(b"r3"));
        q.origin_seal(r3);
        assert!(!q.has_writable());

        q.origin_append(r1, Bytes::from_static(b"r1"));
        q.origin_seal(r1);
        for expected in [b"r1", b"r2", b"r3"] {
            assert_eq!(q.write_chunk(), expected);
            q.advance(2);
        }
        assert!(q.is_empty());
    }

    #[test]
    fn test_slot_sealed_empty_does_not_block() {
        // A forward origin never answers (it was skipping to a Sync) leaves
        // an empty slot; sealing it lets what follows through.
        let mut q = TestQueue::new();
        let unanswered = q.origin_open();
        q.synth_push(Bytes::from_static(b"S"));
        assert!(!q.has_writable());
        q.origin_seal(unanswered);
        assert_eq!(q.write_chunk(), b"S");
        q.advance(1);
        assert!(q.is_empty());

        // Ids stay in step once the head has moved on.
        let next = q.origin_open();
        q.origin_append(next, Bytes::from_static(b"n"));
        assert_eq!(q.write_chunk(), b"n");
    }

    #[test]
    fn test_slot_sealed_empty_behind_the_head_is_removed_with_it() {
        let mut q = TestQueue::new();
        q.synth_push(Bytes::from_static(b"S"));
        let unanswered = q.origin_open();
        q.origin_seal(unanswered);
        q.cache_push("q1");
        q.advance(1);
        assert_eq!(q.cache_dispatch(), Some("q1"));
    }

    #[test]
    fn test_cache_fallback_keeps_its_place() {
        let mut q = TestQueue::new();
        q.cache_push("q1");
        q.synth_push(Bytes::from_static(b"S"));
        assert_eq!(q.cache_dispatch(), Some("q1"));
        let slot = q.cache_to_origin().expect("cache slot at the head");
        q.origin_append(slot, Bytes::from_static(b"q1"));
        q.origin_seal(slot);
        assert_eq!(q.write_chunk(), b"q1");
        q.advance(2);
        assert_eq!(q.write_chunk(), b"S");
        q.advance(1);
        assert!(q.is_empty());
        assert!(q.cache_to_origin().is_none());
    }

    #[test]
    fn test_cache_dispatches_only_at_head() {
        let mut q = TestQueue::new();
        let r1 = q.origin_open(); // R1 ahead of the cache query
        q.cache_push("q2"); // R2 cacheable

        // R1 not yet flushed → cache must not dispatch.
        q.origin_append(r1, Bytes::from_static(b"r1"));
        q.origin_seal(r1);
        assert!(q.has_writable());
        assert!(q.cache_dispatch().is_none());
        q.advance(2); // R1 popped

        // Now the cache slot is at the head.
        assert!(!q.has_writable()); // not writable, but dispatchable
        assert!(q.cache_dispatch().is_some());
        // Dispatched → serving → idle (worker writes directly).
        assert!(!q.has_writable());
        assert!(q.cache_dispatch().is_none());

        q.cache_done();
        assert!(q.is_empty());
    }
}
