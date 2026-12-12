//! The extended-protocol buffer a connection accumulates until Sync/Flush,
//! the per-execute snapshots it seals, and the origin-response bookkeeping
//! for what it forwards.

use std::collections::VecDeque;

use ecow::EcoString;
use smallvec::SmallVec;
use tokio_util::bytes::{Bytes, BytesMut};

use super::session::StatementId;
use super::unit::{Unit, UnitEnd};
use crate::cache::messages::{DescribeReply, MessageSlices, PipelineContext, PipelineDescribe};
use crate::cache::query::DigestedQuery;
use crate::cache::{CacheMessage, QueryParameters};
use crate::pg::protocol::session::ResultFormats;
use crate::proxy::exchange::{Audience, Expected, ExpectedReplies, FramesEnd, Reply};
use crate::query::write::StatementEffects;

/// Each Execute's effects snapshot, in batch order, for a forwarded buffer.
/// Captured at Execute time (`execute_effects`), not resolved here: by
/// Sync/Flush a later execute in the batch has usually rebound the same —
/// typically unnamed — portal, so the live portal map reflects only the
/// *last* Bind's values (PGC-445).
pub(super) fn buffer_effects(buffer: &ExtendedBuffer) -> SmallVec<[StatementEffects; 1]> {
    buffer
        .entries
        .iter()
        .map(|entry| entry.effects.clone())
        .collect()
}

/// A cacheable-query snapshot captured at Execute time. Taken eagerly (not at
/// Sync) because a multi-execute batch typically reuses the unnamed portal /
/// statement, so the session's portals and statements reflect only the *last*
/// Bind/Parse by Sync time. Snapshotting per entry keeps each execute's own
/// parameters and query.
pub(super) struct CacheCandidate {
    pub(super) cacheable_query: DigestedQuery,
    pub(super) parameters: QueryParameters,
    pub(super) result_formats: ResultFormats,
    /// The segment's Describe, and what a hit answers it from.
    pub(super) describe: DescribeReply,
    /// The statement the portal binds.
    pub(super) statement: StatementId,
}

/// A Describe('S') whose reply origin owes.
pub(super) struct AwaitedDescribe {
    /// The statement the Describe meant when it arrived, if it named one.
    pub(super) statement: Option<StatementId>,
    /// That statement's Parse frame, which keys its description once the
    /// statement itself may be gone.
    pub(super) parse_bytes: Option<Bytes>,
    /// Whether the reply belongs in the describe cache.
    pub(super) cacheable: bool,
    /// Origin's ParameterDescription, held until the RowDescription or NoData
    /// that completes the reply.
    pub(super) parameter_description: Option<Bytes>,
}

/// What a completed origin reply changes in the connection.
pub(super) enum ReplyEffect {
    /// Origin prepared the statement.
    Prepared(StatementId),
    /// Origin described a statement.
    Described(AwaitedDescribe),
    /// Origin closed the statement of this name.
    Closed(EcoString),
}

/// What the Parses and statement Describes of frames about to be forwarded
/// change once origin answers them, in wire order.
#[derive(Default)]
pub(super) struct AwaitedReplies {
    /// The statement each forwarded Parse proposes; each ParseComplete takes
    /// the front.
    pub(super) parses: VecDeque<StatementId>,
    /// One per forwarded Describe('S'); the reply's RowDescription or NoData
    /// takes the front.
    pub(super) describes: VecDeque<AwaitedDescribe>,
}

/// A Sync.
pub(super) const SYNC_MESSAGE: [u8; 5] = [b'S', 0, 0, 0, 4];

/// Extended-protocol frames bound for origin as one write, with the reply
/// origin owes each.
pub(super) struct OriginFrames {
    pub(super) bytes: SmallVec<[Bytes; 4]>,
    pub(super) expected: ExpectedReplies<ReplyEffect>,
    pub(super) end: FramesEnd,
    awaited: AwaitedReplies,
}

impl OriginFrames {
    /// `awaited` belongs to the client frames the write will carry.
    pub(super) fn new(awaited: AwaitedReplies) -> Self {
        Self {
            bytes: SmallVec::new(),
            expected: ExpectedReplies::new(),
            end: FramesEnd::Open,
            awaited,
        }
    }

    /// Client frames that carry no Parse or statement Describe the
    /// connection tracks.
    pub(super) fn client(frames: Bytes) -> Self {
        let mut write = Self::new(AwaitedReplies::default());
        write.client_frames(frames);
        write
    }

    /// The Parse of `statement`, sent on the proxy's own account: its
    /// ParseComplete is swallowed.
    pub(super) fn proxy_parse(&mut self, statement: StatementId, parse: Bytes) {
        self.expected.push(Expected {
            reply: Reply::ParseComplete,
            audience: Audience::Proxy,
            effect: Some(ReplyEffect::Prepared(statement)),
        });
        self.bytes.push(parse);
    }

    /// A frame sent on the proxy's own account: its reply is swallowed.
    pub(super) fn proxy_frame(&mut self, reply: Reply, frame: Bytes) {
        self.expected.push(Expected {
            reply,
            audience: Audience::Proxy,
            effect: None,
        });
        self.bytes.push(frame);
    }

    /// End the frames with a Sync of the proxy's own.
    pub(super) fn proxy_sync(&mut self) {
        self.bytes.push(Bytes::from_static(SYNC_MESSAGE.as_slice()));
        self.end = FramesEnd::ProxySync;
    }

    /// Whole client frames. A truncated frame ends the scan.
    pub(super) fn client_frames(&mut self, frames: Bytes) {
        let mut rest = frames.as_ref();
        while let Some((&tag, after_tag)) = rest.split_first() {
            let Some(len) = after_tag
                .first_chunk::<4>()
                .and_then(|len| usize::try_from(u32::from_be_bytes(*len)).ok())
            else {
                break;
            };
            let Some(body) = after_tag.get(4..len) else {
                break;
            };
            rest = after_tag.get(len..).unwrap_or_default();
            let (reply, effect) = match tag {
                b'P' => (
                    Reply::ParseComplete,
                    self.awaited.parses.pop_front().map(ReplyEffect::Prepared),
                ),
                b'B' => (Reply::BindComplete, None),
                b'D' if body.first() == Some(&b'S') => (
                    Reply::StatementDescription,
                    self.awaited
                        .describes
                        .pop_front()
                        .map(ReplyEffect::Described),
                ),
                b'D' => (Reply::PortalDescription, None),
                b'E' => (Reply::ExecuteResult, None),
                b'C' => (Reply::CloseComplete, close_effect(body)),
                b'S' => {
                    self.end = FramesEnd::Sync;
                    continue;
                }
                _ => continue,
            };
            self.expected.push(Expected {
                reply,
                audience: Audience::Client,
                effect,
            });
        }
        self.bytes.push(frames);
    }
}

/// What the Close in `body` changes once origin answers it: a statement
/// Close removes a name.
fn close_effect(body: &[u8]) -> Option<ReplyEffect> {
    let (b'S', name) = body.split_first()? else {
        return None;
    };
    let name = name.split(|byte| *byte == 0).next()?;
    let name = std::str::from_utf8(name).ok()?;
    Some(ReplyEffect::Closed(name.into()))
}

/// Parse/Bind/Describe messages accumulated toward the next Execute. Sealed
/// into an [`ExecuteEntry`] when an Execute arrives.
#[derive(Default)]
pub(super) struct Segment {
    /// Raw bytes of the segment's messages, one refcounted slice per message in
    /// arrival order. Accumulating `Bytes` (zero-copy frozen from the codec
    /// split) avoids deep-copying every Parse/Bind/Describe into a contiguous
    /// buffer that is only ever needed on the (cold) forward path. Inline-stored
    /// (`MessageSlices`) so the common segment never heap-allocates.
    pub(super) bytes: MessageSlices,
    /// Whether a Parse was buffered in this segment.
    pub(super) has_parse: bool,
    /// Whether a Bind was buffered in this segment.
    pub(super) has_bind: bool,
    /// The portal the segment's last Bind binds.
    pub(super) bind_portal: Option<EcoString>,
    /// Whether/what Describe was buffered in this segment.
    pub(super) describe: PipelineDescribe,
    /// The statement each Parse in this segment proposes, in order. One per
    /// Parse — a dirty segment has several. Becomes the awaited
    /// ParseCompletes on forward.
    pub(super) parses: SmallVec<[StatementId; 1]>,
    /// Each Describe('S') in this segment, in order.
    pub(super) describes: SmallVec<[AwaitedDescribe; 1]>,
    /// True once the segment holds more than one of any Parse/Bind/Describe —
    /// i.e. more than one executable's worth of prep. Such a segment can't be
    /// served from cache (the worker synthesizes exactly one ParseComplete /
    /// BindComplete / Describe response), so it forces the forward path.
    pub(super) dirty: bool,
}

impl Segment {
    /// The statement a Parse-only (or Parse + Describe('S')) segment
    /// proposes, when its shape allows a synthesized response: exactly one
    /// Parse, no Bind (no portal exists), no portal Describe.
    pub(super) fn synth_parse_target(&self) -> Option<StatementId> {
        let one_parse = self.has_parse && !self.dirty;
        let no_portal = !self.has_bind && self.describe != PipelineDescribe::Portal;
        if !(one_parse && no_portal) {
            return None;
        }
        self.parses.first().copied()
    }
}

/// The Parse and Bind that make a portal the cache ran, under the proxy's own
/// statement name.
pub(super) struct PortalBring {
    pub(super) parse: Bytes,
    pub(super) bind: Bytes,
}

/// A portal the frames use and do not bind themselves.
pub(super) struct PortalNeed {
    pub(super) name: EcoString,
    /// What brings the portal onto origin, when the cache ran it and origin
    /// never saw its Bind. Read when the frame that uses the portal is: a
    /// later Bind of the unit may take the name.
    pub(super) bring: Option<PortalBring>,
}

/// What an Execute snapshots at arrival (see [`ExecuteEntry`]).
pub(super) struct ExecuteSnapshot {
    /// Portal name from Execute (None if the Execute failed to parse).
    pub(super) portal_name: Option<EcoString>,
    pub(super) candidate: Option<CacheCandidate>,
    pub(super) effects: StatementEffects,
}

/// One Execute plus the Parse/Bind/Describe messages that preceded it since the
/// previous Execute (or batch start). Sealed at Execute; carries its own bytes
/// so it can be dispatched independently (cached) or concatenated for forward.
pub(super) struct ExecuteEntry {
    /// The sealed segment; its `bytes` end with the Execute message. A clean
    /// (cacheable) entry has at most one Parse / Describe('S').
    pub(super) prep: Segment,
    /// Portal name from Execute (None if the Execute failed to parse).
    pub(super) portal_name: Option<EcoString>,
    /// Cacheable-query snapshot captured at Execute time, if this execute is a
    /// cacheable SELECT with a resolvable portal. `None` ⇒ not cacheable.
    pub(super) candidate: Option<CacheCandidate>,
    /// What forwarding this execute does to the connection's tracked state,
    /// captured at Execute time with this execute's own bind values — the same
    /// rebind hazard `candidate` documents (PGC-445). An unresolvable
    /// portal/statement snapshots the conservative unknown effects.
    pub(super) effects: StatementEffects,
}

/// Buffered extended protocol messages, accumulated until Sync/Flush.
/// All decision-making (cache vs. forward) is deferred to Sync/Flush time.
#[derive(Default)]
pub(super) struct ExtendedBuffer {
    /// Sealed executes, in arrival order. One per Execute message.
    pub(super) entries: SmallVec<[ExecuteEntry; 1]>,
    /// Messages accumulated since the last Execute (or batch start).
    pub(super) pending: Segment,
    /// Statements the frames use and do not parse themselves. Origin must
    /// hold each when the frames reach it.
    pub(super) needs: SmallVec<[StatementId; 2]>,
    /// A frame uses the unnamed statement while the client has none: origin
    /// must have none either when the frames reach it.
    pub(super) unnamed_missing: bool,
    /// A frame only origin can answer: a Close of something it holds, a
    /// Bind of a named portal that may exist.
    pub(super) forward_only: bool,
    /// Portals the frames use and do not bind themselves. Origin must hold
    /// each when the frames reach it.
    pub(super) portal_needs: SmallVec<[PortalNeed; 1]>,
    /// A portal is described.
    pub(super) portal_described: bool,
}

impl ExtendedBuffer {
    /// Seal the pending segment together with this Execute's bytes into an
    /// entry, starting a fresh segment for the next Execute.
    pub(super) fn pending_seal(&mut self, execute_bytes: Bytes, snapshot: ExecuteSnapshot) {
        let mut prep = std::mem::take(&mut self.pending);
        prep.bytes.push(execute_bytes);
        self.entries.push(ExecuteEntry {
            prep,
            portal_name: snapshot.portal_name,
            candidate: snapshot.candidate,
            effects: snapshot.effects,
        });
    }

    /// Every segment in wire order: the sealed entries', then the trailing
    /// pending one.
    fn segments(&self) -> impl Iterator<Item = &Segment> {
        self.entries
            .iter()
            .map(|e| &e.prep)
            .chain(std::iter::once(&self.pending))
    }

    /// Take every Parse and Describe('S') across the window, in wire order
    /// (entries then the trailing pending segment), as what origin owes once
    /// the window is forwarded.
    pub(super) fn awaited_take(&mut self) -> AwaitedReplies {
        let mut awaited = AwaitedReplies::default();
        let segments = self
            .entries
            .iter_mut()
            .map(|e| &mut e.prep)
            .chain(std::iter::once(&mut self.pending));
        for segment in segments {
            awaited.parses.extend(segment.parses.drain(..));
            awaited.describes.extend(segment.describes.drain(..));
        }
        awaited
    }

    /// Concatenate all buffered bytes (entries in order, then the trailing
    /// pending segment) into the wire stream as originally received. Only the
    /// (cold) forward path needs the contiguous form.
    pub(super) fn bytes_concat(&self) -> BytesMut {
        let mut out = BytesMut::new();
        for slice in self.segments().flat_map(|s| s.bytes.iter()) {
            out.extend_from_slice(slice);
        }
        out
    }

    /// Whether the frames only parse, describe or close statements: no
    /// portal is bound, described or run.
    pub(super) fn statements_only(&self) -> bool {
        self.entries.is_empty() && !self.pending.has_bind && !self.portal_described
    }

    /// Note that the frames use the portal called `name` without binding
    /// it, if that is so. `bring` is what brings the portal onto origin as
    /// it stands now.
    pub(super) fn portal_use(&mut self, name: &EcoString, bring: Option<PortalBring>) {
        let bound_here = self.pending.bind_portal.as_ref() == Some(name);
        if !bound_here && !self.portal_needs.iter().any(|need| need.name == *name) {
            self.portal_needs.push(PortalNeed {
                name: name.clone(),
                bring,
            });
        }
    }

    /// Note that the frames use `statement` without parsing it.
    pub(super) fn need_add(&mut self, statement: StatementId) {
        if !self.needs.contains(&statement) {
            self.needs.push(statement);
        }
    }
}

/// State for the extended query protocol pipeline.
/// Accumulates messages until Sync/Flush, then tracks pending origin responses
/// and pipeline context for cache dispatch.
pub(super) struct ExtendedPending {
    /// The Parse of the cache slot in flight, awaited from origin if the slot
    /// falls back to a forward.
    pub(super) slot_parse_statement: Option<StatementId>,

    /// The Describe('S') of the cache slot in flight, likewise.
    pub(super) slot_describe: Option<AwaitedDescribe>,

    /// The portal the cache slot in flight runs.
    pub(super) slot_portal: Option<EcoString>,

    /// The statement the cache slot in flight binds without parsing it: if
    /// the slot falls back to a forward, origin must hold it first.
    pub(super) pending_lazy_parse: Option<StatementId>,

    /// The client's frames since its last flush point.
    pub(super) unit: Unit,

    /// The end of a unit that waits on origin's answer to an earlier Parse
    /// or Close.
    pub(super) held: Option<UnitEnd>,

    /// Origin refused a frame of the client's group and skips the rest: so
    /// does the proxy, until the group's Sync.
    pub(super) group_failed: bool,

    /// The unit's frames as read against the session, from the walk at the
    /// unit's end to its plan.
    pub(super) buffer: Option<ExtendedBuffer>,

    /// Pipeline context ready for cache dispatch.
    /// Built at Sync time from ExtendedBuffer, consumed by ProxyMessage.
    pub(super) pipeline_context: Option<PipelineContext>,

    /// Remaining cache slots of a multi-execute batch, queued in order. The
    /// current in-flight slot lives in `pipeline_context` (+ the egress Cache
    /// slot); each hit advances to the next here. On a miss the remainder is
    /// forwarded to origin as one run.
    pub(super) batch: VecDeque<DispatchContext>,

    /// Whether the in-flight cache dispatch is an extended-protocol pipeline (vs
    /// a self-terminating simple `Query`). Gates the synthesized trailing `Sync`
    /// on the forward-fallback path: extended entries carry no `Sync`, a simple
    /// `Query` already triggers its own `ReadyForQuery`.
    pub(super) dispatch_is_extended: bool,

    /// Count of `Close(statement)` messages handled locally (statement absent
    /// on origin, so origin has nothing to close) whose `CloseComplete` is
    /// still owed to the client. Synthesized — and the counter reset — at the
    /// next Sync (or before any origin forward, to preserve response order).
    /// PGC-234: avoids forwarding useless Close+Sync round-trips to origin for
    /// cache-served statements.
    pub(super) deferred_close_completes: u32,
}

/// Everything needed to dispatch one execute as a cache slot, computed at Sync
/// from an [`ExecuteEntry`]'s snapshot. Held in `ExtendedPending::batch` until
/// its turn; on dispatch the pipeline/statement state is applied to the
/// connection and the message is leased to a worker.
pub(super) struct DispatchContext {
    pub(super) msg: CacheMessage,
    pub(super) pipeline: PipelineContext,
    /// The statement the entry binds without parsing it.
    pub(super) lazy_parse: Option<StatementId>,
    pub(super) parse_statement: Option<StatementId>,
    pub(super) describe: Option<AwaitedDescribe>,
    /// The portal the entry binds and runs.
    pub(super) portal: Option<EcoString>,
}

impl DispatchContext {
    /// Assemble a dispatch context from an entry and its cache candidate.
    /// `is_last` carries the single trailing `ReadyForQuery` for the batch.
    pub(super) fn build(entry: ExecuteEntry, candidate: CacheCandidate, is_last: bool) -> Self {
        let prep = entry.prep;
        let lazy_parse = (!prep.has_parse).then_some(candidate.statement);
        let pipeline = PipelineContext {
            buffered_bytes: prep.bytes,
            describe: candidate.describe,
            has_parse: prep.has_parse,
            has_bind: prep.has_bind,
            emit_rfq: is_last,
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
            lazy_parse,
            // A cacheable (non-dirty) entry has at most one Parse / Describe('S').
            parse_statement: if prep.has_parse {
                prep.parses.into_iter().next()
            } else {
                None
            },
            describe: prep.describes.into_iter().next(),
            portal: entry.portal_name,
        }
    }
}

impl ExtendedPending {
    pub(super) fn new() -> Self {
        Self {
            slot_parse_statement: None,
            slot_describe: None,
            slot_portal: None,
            pending_lazy_parse: None,
            unit: Unit::default(),
            held: None,
            group_failed: false,
            buffer: None,
            pipeline_context: None,
            batch: VecDeque::new(),
            dispatch_is_extended: false,
            deferred_close_completes: 0,
        }
    }

    /// Get or create the ExtendedBuffer for accumulating messages.
    pub(super) fn buffer_get_or_create(&mut self) -> &mut ExtendedBuffer {
        self.buffer.get_or_insert_with(ExtendedBuffer::default)
    }

    /// Take the buffer contents. Returns None if no buffer was active.
    pub(super) fn buffer_take(&mut self) -> Option<ExtendedBuffer> {
        self.buffer.take()
    }

    /// Borrow the active buffer, if any — for inspecting entries before a flush.
    pub(super) fn buffer_peek(&self) -> Option<&ExtendedBuffer> {
        self.buffer.as_ref()
    }

    /// Take pipeline context (for origin fallback or cache dispatch).
    pub(super) fn pipeline_take(&mut self) -> Option<PipelineContext> {
        self.pipeline_context.take()
    }
}
