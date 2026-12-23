//! The extended-protocol buffer a connection accumulates until Sync/Flush,
//! the per-execute snapshots it seals, and the origin-response bookkeeping
//! for what it forwards.

use std::collections::VecDeque;

use ecow::EcoString;
use smallvec::SmallVec;
use tokio_util::bytes::{Bytes, BytesMut};

use super::cache_batch::{BatchEnd, DispatchContext};
use super::session::StatementId;
use super::unit::{Unit, UnitEnd};
use crate::cache::messages::{DescribeReply, MessageSlices, PipelineDescribe, PortalRun};
use crate::cache::query::DigestedQuery;
use crate::cache::{KeptQuery, QueryParameters};
use crate::pg::protocol::session::ResultFormats;
use crate::proxy::exchange::{Audience, Expected, ExpectedReplies, FramesEnd, Reply};
use crate::query::write::{SessionEffect, StatementEffects};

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
    /// How far the serve runs the portal.
    pub(super) portal_run: PortalRun,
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
    /// Origin closed every named statement.
    ClosedAll,
}

/// What origin completing a statement changes in the session, when the
/// change waits for origin's answer: a statement SQL closes goes as one a
/// Close closes does.
pub(super) fn session_reply_effect(effect: &SessionEffect) -> Option<ReplyEffect> {
    match effect {
        SessionEffect::StatementClose(name) => Some(ReplyEffect::Closed(name.clone())),
        SessionEffect::StatementsCloseAll => Some(ReplyEffect::ClosedAll),
        SessionEffect::None
        | SessionEffect::StatementPrepare(_)
        | SessionEffect::StatementUse(_)
        | SessionEffect::PortalUse(_)
        | SessionEffect::PortalClose(_)
        | SessionEffect::PortalsCloseAll => None,
    }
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
    /// One per forwarded Execute of the unit: what the statement it runs
    /// changes in the session once origin completes it.
    pub(super) executes: VecDeque<Option<ReplyEffect>>,
}

/// A Sync.
pub(super) const SYNC_MESSAGE: [u8; 5] = [b'S', 0, 0, 0, 4];

/// A Flush.
pub(super) const FLUSH_MESSAGE: [u8; 5] = [b'H', 0, 0, 0, 4];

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
                b'E' => (
                    Reply::ExecuteResult,
                    self.awaited.executes.pop_front().flatten(),
                ),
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

/// What puts origin's portal where the client has read to.
pub(super) struct PortalBring {
    /// The Parse and Bind that make a portal the cache ran, under the
    /// proxy's own statement name. `None` when origin holds the portal
    /// already, for the rows past those the cache stored (ADR-077).
    pub(super) make: Option<(Bytes, Bytes)>,
    /// The rows the client has read, which origin's run of the portal
    /// skips; 0 runs it to its end, and `None` runs none of it.
    pub(super) execute_max_rows: Option<i32>,
    /// Set when an Execute brings a portal origin holds for the rows past
    /// those the cache kept: the entry the kept rows were read from, which
    /// the read counts against (ADR-077).
    pub(super) read_past: Option<KeptQuery>,
}

/// A statement the frames use and do not parse themselves.
pub(super) struct StatementNeed {
    pub(super) statement: StatementId,
    /// Where the first frame that uses it starts among the unit's bytes.
    pub(super) at: usize,
}

/// A portal the frames use and do not bind themselves.
pub(super) struct PortalNeed {
    pub(super) name: EcoString,
    /// Where the first frame that uses it starts among the unit's bytes.
    pub(super) at: usize,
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
    /// Statements the frames use and do not parse themselves, in the order
    /// of their first use. Origin must hold each when that frame reaches it.
    pub(super) needs: SmallVec<[StatementNeed; 2]>,
    /// A frame uses the unnamed statement while the client has none: origin
    /// must have none either when the frames reach it.
    pub(super) unnamed_missing: bool,
    /// A frame only origin can answer: a Close of something it holds, a
    /// Bind of a named portal that may exist.
    pub(super) forward_only: bool,
    /// Portals the frames use and do not bind themselves, in the order of
    /// their first use. Origin must hold each when that frame reaches it.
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

    /// Seal the pending segment, whose Bind no frame of the unit runs, into
    /// an entry of its own.
    pub(super) fn bind_seal(&mut self, candidate: CacheCandidate) -> ExecuteEntry {
        let prep = std::mem::take(&mut self.pending);
        ExecuteEntry {
            portal_name: prep.bind_portal.clone(),
            prep,
            candidate: Some(candidate),
            effects: StatementEffects::default(),
        }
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
        awaited.executes.extend(
            self.entries
                .iter()
                .map(|entry| session_reply_effect(&entry.effects.session)),
        );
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

    /// The length of the frames buffered so far.
    fn buffered_len(&self) -> usize {
        self.segments()
            .flat_map(|segment| segment.bytes.iter())
            .map(Bytes::len)
            .sum()
    }

    /// Note that the frame about to be buffered uses the portal called
    /// `name` without the frames binding it, if that is so. `bring` is what
    /// brings the portal onto origin as it stands now.
    pub(super) fn portal_use(&mut self, name: &EcoString, bring: Option<PortalBring>) {
        let bound_here = self.pending.bind_portal.as_ref() == Some(name);
        if !bound_here && !self.portal_needs.iter().any(|need| need.name == *name) {
            self.portal_needs.push(PortalNeed {
                name: name.clone(),
                at: self.buffered_len(),
                bring,
            });
        }
    }

    /// Note that the frame about to be buffered uses `statement` without
    /// the frames parsing it.
    pub(super) fn need_add(&mut self, statement: StatementId) {
        if !self.needs.iter().any(|need| need.statement == statement) {
            self.needs.push(StatementNeed {
                statement,
                at: self.buffered_len(),
            });
        }
    }
}

/// State for the extended query protocol pipeline: the unit accumulated
/// until Sync/Flush, and the cache batch entries still to dispatch.
pub(super) struct ExtendedPending {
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

    /// Remaining cache slots of a multi-execute batch, queued in order. The
    /// slot in flight is the egress queue's; each hit advances to the next
    /// here. On a miss the remainder is forwarded to origin as one run.
    pub(super) batch: VecDeque<DispatchContext>,

    /// What ends the batch the cache is answering.
    pub(super) batch_end: BatchEnd,

    /// Count of `Close(statement)` messages handled locally (statement absent
    /// on origin, so origin has nothing to close) whose `CloseComplete` is
    /// still owed to the client. Synthesized — and the counter reset — at the
    /// next Sync (or before any origin forward, to preserve response order).
    /// PGC-234: avoids forwarding useless Close+Sync round-trips to origin for
    /// cache-served statements.
    pub(super) deferred_close_completes: u32,
}

impl ExtendedPending {
    pub(super) fn new() -> Self {
        Self {
            unit: Unit::default(),
            held: None,
            group_failed: false,
            buffer: None,
            batch: VecDeque::new(),
            batch_end: BatchEnd::ClientSync,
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
}
