//! Cache slots: a cacheable read waiting its turn in the egress queue, and
//! what the connection settles once the cache has answered or refused it. An
//! extended-protocol batch is one slot per Execute, dispatched in order, with
//! the remainder forwarded to origin as one run on a miss.

use std::collections::VecDeque;

use ecow::EcoString;
use smallvec::SmallVec;
use tokio_util::bytes::{Bytes, BytesMut};

use super::ConnectionState;
use super::extended_buffer::{
    AwaitedDescribe, AwaitedReplies, CacheCandidate, ExecuteEntry, FLUSH_MESSAGE, OriginFrames,
    SYNC_MESSAGE,
};
use super::session::StatementId;
use super::unit::UnitEnd;
use crate::cache::messages::{PipelineContext, slices_concat};
use crate::cache::portal_snapshot::PagePart;
use crate::cache::{CacheMessage, PageProof, StoredPortal};
use crate::proxy::ProxyMode;
use crate::timing::QueryTiming;

/// What ends a batch the cache answers, which its last slot's reply and a
/// fallback's frames to origin end with.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum BatchEnd {
    /// The client's Sync: the last slot's reply ends in ReadyForQuery.
    #[default]
    ClientSync,
    /// The client's Flush: the group goes on, and with it the portals the
    /// batch binds.
    ClientFlush,
}

impl BatchEnd {
    /// The frame a fallback sends origin after the batch's frames.
    fn frame(self) -> &'static [u8] {
        match self {
            Self::ClientSync => SYNC_MESSAGE.as_slice(),
            Self::ClientFlush => FLUSH_MESSAGE.as_slice(),
        }
    }
}

/// A request for the cache queued until it reaches the head of the egress
/// queue.
// A read travels by value as it did before pages existed; boxing it would add
// an allocation per cache request.
#[allow(clippy::large_enum_variant)]
pub(super) enum CacheSlot {
    /// A cacheable read.
    Read {
        msg: CacheMessage,
        /// The frames the worker answers and what the outcome settles, for
        /// one Execute of an extended-protocol batch. `None` for a simple
        /// Query or `pgcache_explain`, which is its own request.
        extended: Option<(PipelineContext, ExtendedServing)>,
    },
    /// Frames on stored portals, answered from their snapshots (ADR-076).
    Page(PageSlot),
}

/// The answer to a run of frames on stored portals.
pub(super) struct PageSlot {
    pub(super) parts: Vec<PagePart>,
    /// Set when origin can answer the run instead. Without it nothing
    /// gates or forwards the slot: origin never held its portals. Boxed:
    /// most slots have none, and the slot rides in the connection's future.
    pub(super) origin: Option<Box<PageOrigin>>,
}

/// The one portal a page slot's frames name, which origin holds too for
/// the rows past those the cache stored (ADR-077): origin answers the
/// frames if the cache does not read the page.
pub(super) struct PageOrigin {
    pub(super) portal: EcoString,
    /// Rows the client had been sent when the frames arrived.
    pub(super) position: u64,
    /// The slot's frames as the client sent them.
    pub(super) frames: SmallVec<[Bytes; 6]>,
    /// Set for the portal's first page, which is read only once its rows
    /// are known to be origin's.
    pub(super) proof: Option<PageProof>,
}

/// A slot that reached the head of the egress queue, taken apart.
#[allow(clippy::large_enum_variant)]
pub(super) enum Dispatched {
    Read(SlotRead),
    Page(PageSlot),
}

/// A read slot taken apart: the message for the worker, the frames it
/// answers, and what the outcome settles.
pub(super) struct SlotRead {
    pub(super) message: CacheMessage,
    pub(super) pipeline: Option<PipelineContext>,
    pub(super) serving: ServingSlot,
}

impl CacheSlot {
    pub(super) fn simple(msg: CacheMessage) -> Self {
        Self::Read {
            msg,
            extended: None,
        }
    }

    fn extended(ctx: DispatchContext) -> Self {
        Self::Read {
            msg: ctx.msg,
            extended: Some((ctx.pipeline, ctx.serving)),
        }
    }

    pub(super) fn dispatch(self) -> Dispatched {
        match self {
            Self::Read {
                msg,
                extended: None,
            } => Dispatched::Read(SlotRead {
                message: msg,
                pipeline: None,
                serving: ServingSlot::Simple,
            }),
            Self::Read {
                msg,
                extended: Some((pipeline, serving)),
            } => Dispatched::Read(SlotRead {
                message: msg,
                pipeline: Some(pipeline),
                serving: ServingSlot::Extended(serving),
            }),
            Self::Page(slot) => Dispatched::Page(slot),
        }
    }
}

/// The connection's side of the cache slot in flight. It is handed to
/// whichever of a hit or a fallback to origin ends the slot, so nothing of
/// one slot is left for the next.
pub(super) enum ServingSlot {
    Simple,
    Extended(ExtendedServing),
    /// Pages of stored portals, which only origin holding their portal too
    /// can answer instead.
    Page(Option<Box<PageOrigin>>),
}

/// What one Execute's Parse, Describe and Bind leave to settle: a hit
/// confirms them, a fallback sends them to origin.
pub(super) struct ExtendedServing {
    /// The statement the entry binds without parsing it: origin must hold it
    /// before a fallback's frames reach it.
    pub(super) lazy_parse: Option<StatementId>,
    /// The entry's Parse, which origin answers on a fallback.
    pub(super) parse_statement: Option<StatementId>,
    /// The entry's Describe('S'), likewise.
    pub(super) describe: Option<AwaitedDescribe>,
    /// The portal the entry binds and runs.
    pub(super) portal: Option<EcoString>,
}

/// Everything needed to dispatch one execute as a cache slot, computed at Sync
/// from an [`ExecuteEntry`]'s snapshot.
pub(super) struct DispatchContext {
    pub(super) msg: CacheMessage,
    pub(super) pipeline: PipelineContext,
    pub(super) serving: ExtendedServing,
}

impl DispatchContext {
    /// Assemble a dispatch context from an entry and its cache candidate.
    /// `emit_rfq` carries the single trailing `ReadyForQuery` for the batch.
    /// `rest_on_origin` says origin can be sent the entry's Bind to hold
    /// the portal for the rows past those the cache keeps, if the slot is
    /// dispatched inside a block.
    pub(super) fn build(
        entry: ExecuteEntry,
        candidate: CacheCandidate,
        emit_rfq: bool,
        rest_on_origin: bool,
    ) -> Self {
        let prep = entry.prep;
        let lazy_parse = (!prep.has_parse).then_some(candidate.statement);
        let pipeline = PipelineContext {
            buffered_bytes: prep.bytes,
            describe: candidate.describe,
            has_parse: prep.has_parse,
            has_bind: prep.has_bind,
            emit_rfq,
            portal_run: candidate.portal_run,
            rest_on_origin,
        };
        let msg = CacheMessage::QueryParameterized(
            BytesMut::new(),
            candidate.cacheable_query,
            candidate.parameters,
            candidate.result_formats,
        );
        Self {
            msg,
            pipeline,
            serving: ExtendedServing {
                lazy_parse,
                // A cacheable (non-dirty) entry has at most one Parse /
                // Describe('S').
                parse_statement: if prep.has_parse {
                    prep.parses.into_iter().next()
                } else {
                    None
                },
                describe: prep.describes.into_iter().next(),
                portal: entry.portal_name,
            },
        }
    }
}

/// Split a slot's frames ahead of the Execute they end with, if they end
/// with one.
fn frames_execute_split(frames: Bytes) -> (Bytes, Option<Bytes>) {
    let mut at = 0;
    let mut last = None;
    while let Some(len) = frames
        .get(at + 1..at + 5)
        .and_then(|len| len.first_chunk::<4>())
        .and_then(|len| usize::try_from(u32::from_be_bytes(*len)).ok())
    {
        if frames.len() < at + 1 + len {
            break;
        }
        last = Some(at);
        at += 1 + len;
    }
    match last {
        Some(start) if frames.get(start) == Some(&b'E') => {
            (frames.slice(..start), Some(frames.slice(start..)))
        }
        Some(_) | None => (frames, None),
    }
}

impl ConnectionState {
    /// Build a dispatch context per entry, queue them, and begin the first slot.
    /// The plan sends only units whose every entry has a candidate.
    pub(super) fn cache_batch_dispatch(
        &mut self,
        entries: SmallVec<[ExecuteEntry; 1]>,
        end: BatchEnd,
    ) {
        self.extended.batch_end = end;
        let synced = end == BatchEnd::ClientSync;
        // Common case: a single Parse/Bind/Describe/Execute. Begin it directly
        // without allocating a batch queue (the trailing-most slots empty).
        if entries.len() == 1 {
            if let Some(mut entry) = entries.into_iter().next()
                && let Some(candidate) = entry.candidate.take()
            {
                self.extended.batch.clear();
                // Origin can hold the portal for the rest of a long result
                // when the slot is the whole batch, inside a block (ADR-077).
                self.cache_slot_begin(DispatchContext::build(entry, candidate, synced, true));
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
            contexts.push_back(DispatchContext::build(
                entry,
                candidate,
                synced && i == last,
                false,
            ));
        }
        if let Some(first) = contexts.pop_front() {
            self.extended.batch = contexts;
            self.cache_slot_begin(first);
            self.proxy_mode = ProxyMode::OriginDrain;
        }
    }

    /// Queue a dispatch context as the next cache slot.
    pub(super) fn cache_slot_begin(&mut self, ctx: DispatchContext) {
        self.telemetry.cache_timing_start();
        self.egress.cache_push(CacheSlot::extended(ctx));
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

    /// The cache stored the first rows of the slot's result and sent
    /// nothing: have origin hold the portal for the rest (ADR-077). The
    /// slot's frames up to its Bind go to origin with a probe either side,
    /// and its Execute waits for their answers as a unit of its own, which
    /// the stored rows answer once they are known to be origin's.
    pub(super) fn prefix_settle(
        &mut self,
        stored: StoredPortal,
        frames: Bytes,
        timing: QueryTiming,
        serving: ExtendedServing,
        portal: EcoString,
    ) {
        self.telemetry.origin_forward(Some(timing));
        let slot = self
            .egress
            .cache_to_origin()
            .unwrap_or_else(|| self.egress.origin_open());
        let (head, execute) = frames_execute_split(frames);
        let mut awaited = AwaitedReplies::default();
        awaited.parses.extend(serving.parse_statement);
        awaited.describes.extend(serving.describe);
        let mut origin = OriginFrames::new(awaited);
        if let Some(statement) = serving.lazy_parse {
            self.origin_statement_ensure(&mut origin, statement);
        }
        origin.client_frames(head);
        self.session.portal_store_origin(&portal, stored);
        self.portal_probe_begin(portal);
        match (execute, self.extended.batch_end) {
            // A Bind alone at the client's Sync: the Sync ends it.
            (None, BatchEnd::ClientSync) => {
                origin.client_frames(Bytes::from_static(SYNC_MESSAGE.as_slice()));
                self.proxy_mode = ProxyMode::Read;
            }
            (execute, end) => {
                origin.proxy_sync();
                self.extended.unit.frames = execute.into_iter().collect();
                self.extended.held = (end == BatchEnd::ClientSync)
                    .then(|| UnitEnd::Sync(Bytes::from_static(SYNC_MESSAGE.as_slice())));
                self.proxy_mode = ProxyMode::OriginSettle;
            }
        }
        self.origin_frames_write(origin, Some(slot));
        self.portal_probe_end();
    }

    /// Forward the slot `serving` was, with `current_bytes` its frames, and
    /// the batch entries behind it to origin as one run ended as the batch
    /// is: by one Sync, so origin runs them in a single implicit transaction
    /// and sends one ReadyForQuery, or by the client's Flush. Each entry's Parse and Describe('S') become origin's
    /// to answer, a statement an entry binds without parsing goes ahead of
    /// it, and origin holds every portal the run binds.
    pub(super) fn batch_forward(
        &mut self,
        serving: ExtendedServing,
        current_bytes: Bytes,
    ) -> OriginFrames {
        let mut awaited = AwaitedReplies::default();
        awaited.parses.extend(serving.parse_statement);
        awaited.describes.extend(serving.describe);
        for next in &mut self.extended.batch {
            awaited.parses.extend(next.serving.parse_statement.take());
            awaited.describes.extend(next.serving.describe.take());
        }

        let mut frames = OriginFrames::new(awaited);
        if let Some(statement) = serving.lazy_parse {
            self.origin_statement_ensure(&mut frames, statement);
        }
        if let Some(portal) = &serving.portal {
            self.session.portal_sent(portal);
        }
        frames.client_frames(current_bytes);
        while let Some(next) = self.extended.batch.pop_front() {
            if let Some(statement) = next.serving.lazy_parse {
                self.origin_statement_ensure(&mut frames, statement);
            }
            if let Some(portal) = &next.serving.portal {
                self.session.portal_sent(portal);
            }
            frames.client_frames(slices_concat(&next.pipeline.buffered_bytes).freeze());
        }
        frames.client_frames(Bytes::from_static(self.extended.batch_end.frame()));
        frames
    }
}
