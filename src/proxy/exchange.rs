//! Exchange queue — the single account of what is on a connection's origin
//! socket, and of who each reply is for.
//!
//! Origin answers everything written to it in order, and it answers an
//! extended-protocol frame only once a Flush or Sync follows. Every write to
//! origin that expects a reply therefore pushes an **exchange** here, in wire
//! order, and each origin message is read against the oldest one:
//! * **frames** — extended-protocol frames, with one [`Expected`] reply per
//!   frame saying whether the client or the proxy asked for it and what it
//!   changes once it arrives;
//! * **stream** — a request whose whole reply runs to its `ReadyForQuery` (a
//!   simple `Query`, a function call, the startup handshake), with what its
//!   one statement changes once origin has run it;
//! * **probe** — a query of the proxy's own, swallowed whole.
//!
//! A reply is matched by position, never by timing: an `ErrorResponse` is
//! sent ahead of any Flush, so only *when a reply is due* depends on flush
//! points. After an error origin skips every frame up to the next Sync, and
//! a simple `Query` sent meanwhile gets no reply at all; the queue voids
//! those exchanges rather than wait for replies that will not come. The same
//! goes for a Sync or Flush origin reads while it is taking COPY data: it
//! ignores them, so the queue does too. A client may write its copy data and
//! the copy's end before origin's `CopyInResponse` is read, so each exchange
//! records whether a copy's end was written ahead of it.
//!
//! The queue is generic over `S`, the handle of the client-bound slot an
//! exchange's replies are relayed into, and `F`, what a completed reply
//! changes in the connection; it treats both opaquely.

use std::collections::VecDeque;
use std::mem::discriminant;

use ecow::EcoString;
use smallvec::SmallVec;

/// A query the proxy injects on the origin socket for its own bookkeeping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProbeKind {
    /// One `current_setting(…)` column per tracked session setting
    /// (PGC-287; covers the pre-PG18 search_path discovery of ADR-006 and the
    /// isolation default of ADR-054). `seq` is the connection's mutation
    /// sequence at injection: the sample fills only values unknown since
    /// before it.
    SessionSettings { seq: u64 },
    /// `SELECT pg_current_wal_insert_lsn()`: its LSN bounds the writes recorded
    /// through `stamp_seq` (ADR-048).
    CommitLsn { stamp_seq: u64 },
    /// `SHOW transaction_isolation` inside a block whose level the proxy
    /// does not know (ADR-054).
    BlockIsolation,
    /// An empty query: origin drops an unnamed statement the client no
    /// longer has.
    UnnamedRelease,
    /// `SELECT pg_current_snapshot()` ahead of the Bind of a portal the
    /// cache stored the first rows of (ADR-077).
    PortalSnapshot,
    /// `SELECT pg_current_wal_insert_lsn()` behind that Bind.
    PortalLsn,
}

/// The columns of a probe's one `DataRow`; `None` is SQL NULL.
pub(super) type ProbeRow = SmallVec<[Option<EcoString>; 8]>;

impl ProbeKind {
    fn same_kind(self, other: Self) -> bool {
        discriminant(&self) == discriminant(&other)
    }
}

/// A probe whose `ReadyForQuery` arrived: what it was, and the columns of its
/// one `DataRow` (`None` if the probe errored or returned nothing).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProbeResult {
    pub(super) kind: ProbeKind,
    pub(super) row: Option<ProbeRow>,
}

/// What origin answers one extended-protocol frame with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reply {
    ParseComplete,
    BindComplete,
    CloseComplete,
    /// ParameterDescription, then RowDescription or NoData.
    StatementDescription,
    /// RowDescription or NoData.
    PortalDescription,
    /// Rows (or a COPY) up to CommandComplete, PortalSuspended or
    /// EmptyQueryResponse.
    ExecuteResult,
}

impl Reply {
    /// Whether `message` is the one that ends this reply.
    fn ended_by(self, message: OriginMessage) -> bool {
        match self {
            Reply::ParseComplete => message == OriginMessage::ParseComplete,
            Reply::BindComplete => message == OriginMessage::BindComplete,
            Reply::CloseComplete => message == OriginMessage::CloseComplete,
            Reply::StatementDescription | Reply::PortalDescription => {
                message == OriginMessage::Description
            }
            Reply::ExecuteResult => message == OriginMessage::ExecuteEnd,
        }
    }
}

/// Who asked for a reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Audience {
    Client,
    /// A frame the proxy put on the wire itself: its reply is swallowed.
    Proxy,
}

/// The reply one frame is owed.
#[derive(Debug)]
pub(super) struct Expected<F> {
    pub(super) reply: Reply,
    pub(super) audience: Audience,
    /// What the reply changes once it has arrived in full.
    pub(super) effect: Option<F>,
}

/// The replies owed to the frames of one write, in wire order.
pub(super) type ExpectedReplies<F> = SmallVec<[Expected<F>; 4]>;

/// How a run of frames ends on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FramesEnd {
    /// No Sync: origin's group stays open, and the run is answered once its
    /// last reply has arrived.
    Open,
    /// A Sync: the run is answered by its `ReadyForQuery`.
    Sync,
    /// A Sync the proxy added to frames the client ended with a Flush: its
    /// `ReadyForQuery` is swallowed, and the client's group goes on.
    ProxySync,
}

/// An origin message, as far as routing needs to tell it apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OriginMessage {
    ParseComplete,
    BindComplete,
    CloseComplete,
    /// The first half of a statement description.
    ParameterDescription,
    /// RowDescription or NoData.
    Description,
    /// CommandComplete, PortalSuspended or EmptyQueryResponse.
    ExecuteEnd,
    Error,
    ReadyForQuery,
    /// Origin now reads COPY data, and ignores a Sync or Flush until the
    /// copy ends.
    CopyIn,
    /// ParameterStatus or NotificationResponse: sent on origin's own
    /// initiative, whatever it is answering.
    Unsolicited,
    /// NoticeResponse: part of the reply in progress, or unsolicited.
    Notice,
    /// Part of a reply in progress: rows, COPY traffic, authentication.
    Part,
}

/// Where one origin message goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Destination<S> {
    /// Relayed into this client-bound slot.
    Client(S),
    /// Swallowed: the proxy asked for it.
    Proxy,
    /// Part of the probe at the head; see [`ExchangeQueue::probe_row`] and
    /// [`ExchangeQueue::probe_complete`].
    Probe,
    /// Nothing on the wire asked for it.
    Unowned,
}

/// What to do with one origin message.
#[derive(Debug)]
pub(super) struct Routed<S, F> {
    pub(super) to: Destination<S>,
    /// The effect of the reply this message completed.
    pub(super) effect: Option<F>,
    /// The effect of the reply this `ErrorResponse` stands in for: origin
    /// refused that frame.
    pub(super) refused: Option<F>,
    /// Slots that receive nothing after this message.
    pub(super) finished: SmallVec<[S; 1]>,
    /// This `ErrorResponse` failed a group whose Sync the client has not
    /// sent yet: origin answers nothing more of the group.
    pub(super) group_failed: bool,
}

impl<S, F> Routed<S, F> {
    fn to(to: Destination<S>) -> Self {
        Self {
            to,
            effect: None,
            refused: None,
            finished: SmallVec::new(),
            group_failed: false,
        }
    }
}

/// Effects of replies origin will not send.
type Skipped<F> = SmallVec<[F; 4]>;

/// Move the effects of `expected[from..]` to `skipped`: origin skipped
/// those frames.
fn effects_skip<F>(skipped: &mut Skipped<F>, expected: &mut ExpectedReplies<F>, from: usize) {
    skipped.extend(
        expected
            .iter_mut()
            .skip(from)
            .filter_map(|reply| reply.effect.take()),
    );
}

enum Exchange<S, F> {
    Frames {
        expected: ExpectedReplies<F>,
        /// How many of `expected` are answered or void.
        answered: usize,
        end: FramesEnd,
        slot: S,
        after_copy_end: bool,
        /// How many block-opening statements were written up to its end.
        begins: u64,
    },
    Stream {
        slot: S,
        after_copy_end: bool,
        /// How many block-opening statements were written up to its end.
        begins: u64,
        /// What the request's statement changes once origin completes it.
        effect: Option<F>,
    },
    Probe {
        kind: ProbeKind,
        row: Option<ProbeRow>,
        after_copy_end: bool,
    },
}

impl<S, F> Exchange<S, F> {
    /// Whether this is the first write behind a copy's end that reached the
    /// wire before origin's `CopyInResponse` was read.
    fn after_copy_end_mut(&mut self) -> &mut bool {
        match self {
            Exchange::Frames { after_copy_end, .. }
            | Exchange::Stream { after_copy_end, .. }
            | Exchange::Probe { after_copy_end, .. } => after_copy_end,
        }
    }
}

/// What is on one connection's origin socket, oldest first.
pub(super) struct ExchangeQueue<S, F, B> {
    exchanges: VecDeque<Exchange<S, F>>,
    /// Origin met an error in a group whose Sync is not yet on the wire: it
    /// answers nothing more until that Sync.
    skipping: bool,
    /// The last write left origin's group open (no Sync, no simple Query).
    group_open: bool,
    /// Origin is reading COPY data: it ignores a Sync or Flush.
    copy_in: bool,
    /// A copy's end was written before origin's `CopyInResponse` was read,
    /// and nothing has been written behind it yet.
    copy_end_last: bool,
    /// Effects of frames origin skipped, until [`Self::skipped_take`].
    skipped: Skipped<F>,
    /// Block-opening statements no `ReadyForQuery` has answered yet, in wire
    /// order.
    begins: VecDeque<B>,
    /// Block-opening statements written so far.
    begins_marked: u64,
    /// How many of them a `ReadyForQuery` has answered.
    begins_answered: u64,
    /// Those the last `ReadyForQuery` answered, until
    /// [`Self::begins_answered_take`].
    begun: SmallVec<[B; 1]>,
}

impl<S: Copy, F, B> ExchangeQueue<S, F, B> {
    pub(super) fn new() -> Self {
        Self {
            exchanges: VecDeque::new(),
            skipping: false,
            group_open: false,
            copy_in: false,
            copy_end_last: false,
            skipped: SmallVec::new(),
            begins: VecDeque::new(),
            begins_marked: 0,
            begins_answered: 0,
            begun: SmallVec::new(),
        }
    }

    /// The effects of the frames origin skipped since the last call: their
    /// replies will not come. Ask after every write and every routed reply.
    pub(super) fn skipped_take(&mut self) -> SmallVec<[F; 4]> {
        std::mem::take(&mut self.skipped)
    }

    /// Whether origin holds no open extended-protocol group, as of the last
    /// write: a simple Query may go on the wire.
    pub(super) fn at_rest(&self) -> bool {
        !self.group_open
    }

    /// Whether a Sync of the proxy's own awaits its `ReadyForQuery`.
    pub(super) fn proxy_sync_pending(&self) -> bool {
        self.exchanges.iter().any(|exchange| {
            matches!(
                exchange,
                Exchange::Frames {
                    end: FramesEnd::ProxySync,
                    ..
                }
            )
        })
    }

    /// Whether a reply bound for the client is still on its way.
    pub(super) fn client_replies_pending(&self) -> bool {
        self.exchanges
            .iter()
            .any(|exchange| !matches!(exchange, Exchange::Probe { .. }))
    }

    /// Whether something on the wire may begin or end a transaction block: a
    /// simple Query, or an Execute. Until its reply has arrived the
    /// transaction status the proxy knows may be behind.
    pub(super) fn status_may_move(&self) -> bool {
        self.exchanges.iter().any(|exchange| match exchange {
            Exchange::Stream { .. } => true,
            Exchange::Frames { expected, .. } => expected
                .iter()
                .any(|reply| matches!(reply.reply, Reply::ExecuteResult)),
            Exchange::Probe { .. } => false,
        })
    }

    /// Whether nothing on the wire awaits a reply.
    pub(super) fn is_empty(&self) -> bool {
        self.exchanges.is_empty()
    }

    /// Whether a block-opening statement awaits the `ReadyForQuery` that
    /// answers it: until then the status the proxy knows predates it.
    pub(super) fn begin_pending(&self) -> bool {
        !self.begins.is_empty()
    }

    /// A statement that opens a transaction block is about to be written.
    /// The `ReadyForQuery` of the request it is part of answers it, whether
    /// or not a block is open by then.
    pub(super) fn begin_mark(&mut self, opening: B) {
        self.begins.push_back(opening);
        self.begins_marked += 1;
    }

    /// The first block-opening statement written that is still unanswered.
    pub(super) fn begin_first(&self) -> Option<&B> {
        self.begins.front()
    }

    /// The last block-opening statement written, while it is unanswered: a
    /// statement written now lands behind it.
    pub(super) fn begin_last_mut(&mut self) -> Option<&mut B> {
        self.begins.back_mut()
    }

    /// The block-opening statements the last `ReadyForQuery` answered, in
    /// wire order. Ask at every `ReadyForQuery` routed.
    pub(super) fn begins_answered_take(&mut self) -> SmallVec<[B; 1]> {
        std::mem::take(&mut self.begun)
    }

    /// A `ReadyForQuery` answered every block-opening statement written up
    /// to the `through`th.
    fn begins_answer(&mut self, through: u64) {
        let answered = through.saturating_sub(self.begins_answered);
        let answered = usize::try_from(answered)
            .unwrap_or(usize::MAX)
            .min(self.begins.len());
        self.begun.extend(self.begins.drain(..answered));
        self.begins_answered = through;
    }

    // --- Writes ------------------------------------------------------------

    /// Extended-protocol frames were written to origin. Returns `false` when
    /// origin will not answer them (it is skipping to a Sync that is not
    /// among them): `slot` then receives nothing.
    #[must_use]
    pub(super) fn frames_push(
        &mut self,
        mut expected: ExpectedReplies<F>,
        end: FramesEnd,
        slot: S,
    ) -> bool {
        if expected.is_empty() && (self.copy_in || end == FramesEnd::Open) {
            return false;
        }
        match end {
            FramesEnd::Open => {
                self.group_open = true;
                if self.skipping {
                    effects_skip(&mut self.skipped, &mut expected, 0);
                    return false;
                }
                let after_copy_end = std::mem::take(&mut self.copy_end_last);
                self.exchanges.push_back(Exchange::Frames {
                    expected,
                    answered: 0,
                    end,
                    slot,
                    after_copy_end,
                    begins: self.begins_marked,
                });
            }
            FramesEnd::Sync | FramesEnd::ProxySync => {
                self.group_open = false;
                // A skipping origin answers the Sync alone.
                let answered = if self.skipping {
                    effects_skip(&mut self.skipped, &mut expected, 0);
                    expected.len()
                } else {
                    0
                };
                self.skipping = false;
                let after_copy_end = std::mem::take(&mut self.copy_end_last);
                self.exchanges.push_back(Exchange::Frames {
                    expected,
                    answered,
                    end,
                    slot,
                    after_copy_end,
                    begins: self.begins_marked,
                });
            }
        }
        true
    }

    /// A request answered by everything up to its `ReadyForQuery` was
    /// written, with the `effect` of its statement completing. Returns
    /// `false` when origin, skipping to a Sync, discards it unanswered: the
    /// effect is then among the skipped ones.
    #[must_use]
    pub(super) fn stream_push(&mut self, slot: S, effect: Option<F>) -> bool {
        if self.skipping {
            self.skipped.extend(effect);
            return false;
        }
        self.group_open = false;
        let after_copy_end = std::mem::take(&mut self.copy_end_last);
        self.exchanges.push_back(Exchange::Stream {
            slot,
            after_copy_end,
            begins: self.begins_marked,
            effect,
        });
        true
    }

    /// The client's CopyDone or CopyFail was written: origin stops reading
    /// COPY data. Written before the `CopyInResponse` of a copy on the wire
    /// is read, it is remembered for [`Self::copy_in_route`].
    pub(super) fn copy_end(&mut self) {
        if !self.copy_in && !self.exchanges.is_empty() {
            self.copy_end_last = true;
        }
        self.copy_in = false;
    }

    /// A probe was written. Only at rest, where origin answers it.
    pub(super) fn probe_push(&mut self, kind: ProbeKind) {
        debug_assert!(self.at_rest(), "probe written into an open group");
        let after_copy_end = std::mem::take(&mut self.copy_end_last);
        self.exchanges.push_back(Exchange::Probe {
            kind,
            row: None,
            after_copy_end,
        });
    }

    // --- Probes ------------------------------------------------------------

    /// Whether a probe of this kind (ignoring its payload) is awaiting a reply.
    pub(super) fn probe_pending(&self, kind: ProbeKind) -> bool {
        self.exchanges
            .iter()
            .any(|e| matches!(e, Exchange::Probe { kind: k, .. } if k.same_kind(kind)))
    }

    /// Record the row of the probe origin is answering. No-op if it is not
    /// answering a probe.
    pub(super) fn probe_row(&mut self, columns: ProbeRow) {
        if let Some(Exchange::Probe { row, .. }) = self.exchanges.front_mut() {
            *row = Some(columns);
        }
    }

    /// The `ReadyForQuery` of the probe origin is answering arrived: remove
    /// it and hand back what it collected.
    pub(super) fn probe_complete(&mut self) -> Option<ProbeResult> {
        match self.exchanges.front() {
            Some(Exchange::Probe { .. }) => {}
            _ => return None,
        }
        match self.exchanges.pop_front() {
            Some(Exchange::Probe { kind, row, .. }) => Some(ProbeResult { kind, row }),
            _ => None,
        }
    }

    // --- Replies -----------------------------------------------------------

    /// The effect of the reply origin is sending now, to fill in from a
    /// message that does not complete it.
    pub(super) fn reply_effect_mut(&mut self) -> Option<&mut F> {
        match self.exchanges.front_mut() {
            Some(Exchange::Frames {
                expected, answered, ..
            }) => expected.get_mut(*answered)?.effect.as_mut(),
            _ => None,
        }
    }

    /// Route one origin message: where it goes, what it completes, and which
    /// slots are done.
    pub(super) fn reply_route(&mut self, message: OriginMessage) -> Routed<S, F> {
        match message {
            OriginMessage::ReadyForQuery => self.ready_route(),
            OriginMessage::Unsolicited => Routed::to(match self.exchanges.front() {
                Some(Exchange::Frames { slot, .. } | Exchange::Stream { slot, .. }) => {
                    Destination::Client(*slot)
                }
                Some(Exchange::Probe { .. }) | None => Destination::Unowned,
            }),
            OriginMessage::Error => self.error_route(),
            OriginMessage::CopyIn => self.copy_in_route(),
            OriginMessage::ParameterDescription | OriginMessage::Part | OriginMessage::Notice => {
                Routed::to(match self.exchanges.front() {
                    Some(Exchange::Frames {
                        expected,
                        answered,
                        slot,
                        ..
                    }) => match expected.get(*answered).map(|e| e.audience) {
                        Some(Audience::Proxy) => Destination::Proxy,
                        Some(Audience::Client) | None => Destination::Client(*slot),
                    },
                    Some(Exchange::Stream { slot, .. }) => Destination::Client(*slot),
                    Some(Exchange::Probe { .. }) => Destination::Probe,
                    None => Destination::Unowned,
                })
            }
            OriginMessage::ParseComplete
            | OriginMessage::BindComplete
            | OriginMessage::CloseComplete
            | OriginMessage::Description
            | OriginMessage::ExecuteEnd => self.completion_route(message),
        }
    }

    /// A message that ends the reply to one frame. One that does not end the
    /// reply origin owes next is relayed without being counted.
    fn completion_route(&mut self, message: OriginMessage) -> Routed<S, F> {
        let (mut routed, done) = match self.exchanges.front_mut() {
            Some(Exchange::Frames {
                expected,
                answered,
                end,
                slot,
                ..
            }) => {
                let slot = *slot;
                let Some(reply) = expected
                    .get_mut(*answered)
                    .filter(|reply| reply.reply.ended_by(message))
                else {
                    return Routed::to(Destination::Client(slot));
                };
                *answered += 1;
                let routed = Routed {
                    to: match reply.audience {
                        Audience::Client => Destination::Client(slot),
                        Audience::Proxy => Destination::Proxy,
                    },
                    effect: reply.effect.take(),
                    ..Routed::to(Destination::Proxy)
                };
                let done = *end == FramesEnd::Open && *answered == expected.len();
                (routed, done.then_some(slot))
            }
            // Inside a stream these are part of the one reply; the end of
            // its statement completes what the statement changes.
            Some(Exchange::Stream { slot, effect, .. }) => {
                let effect = (message == OriginMessage::ExecuteEnd)
                    .then(|| effect.take())
                    .flatten();
                return Routed {
                    effect,
                    ..Routed::to(Destination::Client(*slot))
                };
            }
            Some(Exchange::Probe { .. }) => return Routed::to(Destination::Probe),
            None => return Routed::to(Destination::Unowned),
        };
        if let Some(slot) = done {
            self.exchanges.pop_front();
            routed.finished.push(slot);
        }
        routed
    }

    /// A `CopyInResponse`: origin reads COPY data until the copy's end, so a
    /// Sync written behind the COPY's Execute and ahead of that end is read
    /// as part of the copy and ignored. The end may be on the wire already.
    fn copy_in_route(&mut self) -> Routed<S, F> {
        let slot = match self.exchanges.front_mut() {
            Some(Exchange::Frames { end, slot, .. }) => {
                *end = FramesEnd::Open;
                *slot
            }
            Some(Exchange::Stream { slot, .. }) => *slot,
            Some(Exchange::Probe { .. }) => return Routed::to(Destination::Probe),
            None => return Routed::to(Destination::Unowned),
        };
        // The first exchange written behind the copy's end, if the end is
        // on the wire with something behind it.
        let behind_end = self
            .exchanges
            .iter_mut()
            .skip(1)
            .map(Exchange::after_copy_end_mut)
            .position(std::mem::take);
        let ended = behind_end.is_some() || std::mem::take(&mut self.copy_end_last);
        self.copy_in = !ended;
        // How many of the exchanges behind the COPY's were written ahead
        // of its end.
        let mut during_copy = behind_end.unwrap_or(self.exchanges.len());
        let mut routed = Routed::to(Destination::Client(slot));
        while during_copy > 0
            && let Some(Exchange::Frames { expected, slot, .. }) = self.exchanges.get(1)
            && expected.is_empty()
        {
            routed.finished.push(*slot);
            self.exchanges.remove(1);
            during_copy -= 1;
        }
        if self.exchanges.len() == 1
            && matches!(self.exchanges.front(), Some(Exchange::Frames { .. }))
        {
            self.group_open = true;
        }
        routed
    }

    /// An `ErrorResponse`: the client's, whoever asked for the failed frame,
    /// and the end of every reply origin owed up to the next Sync. One for a
    /// run that is the proxy's alone, its Sync included, is the proxy's: no
    /// frame of the client's failed.
    fn error_route(&mut self) -> Routed<S, F> {
        self.copy_in = false;
        let (slot, end, refused, proxy_only) = match self.exchanges.front_mut() {
            Some(Exchange::Frames {
                expected,
                answered,
                end,
                slot,
                ..
            }) => {
                let proxy_only = expected
                    .iter()
                    .all(|reply| reply.audience == Audience::Proxy);
                let refused = expected
                    .get_mut(*answered)
                    .and_then(|reply| reply.effect.take());
                effects_skip(&mut self.skipped, expected, *answered);
                *answered = expected.len();
                (*slot, *end, refused, proxy_only)
            }
            Some(Exchange::Stream { slot, effect, .. }) => {
                return Routed {
                    refused: effect.take(),
                    ..Routed::to(Destination::Client(*slot))
                };
            }
            Some(Exchange::Probe { .. }) => return Routed::to(Destination::Probe),
            None => return Routed::to(Destination::Unowned),
        };
        let mut routed = Routed::to(Destination::Client(slot));
        routed.refused = refused;
        match end {
            FramesEnd::Open => {
                self.exchanges.pop_front();
                routed.finished.push(slot);
                self.skipped_void(&mut routed.finished);
                routed.group_failed = self.skipping;
            }
            FramesEnd::ProxySync if proxy_only => routed.to = Destination::Proxy,
            FramesEnd::ProxySync => routed.group_failed = true,
            FramesEnd::Sync => {}
        }
        routed
    }

    /// Origin is skipping to the next Sync: void what is on the wire up to
    /// it, or remember to void what is written before it.
    fn skipped_void(&mut self, finished: &mut SmallVec<[S; 1]>) {
        loop {
            match self.exchanges.front_mut() {
                Some(Exchange::Frames {
                    expected,
                    answered,
                    end: FramesEnd::Sync | FramesEnd::ProxySync,
                    ..
                }) => {
                    effects_skip(&mut self.skipped, expected, *answered);
                    *answered = expected.len();
                    return;
                }
                Some(Exchange::Frames {
                    expected,
                    answered,
                    slot,
                    ..
                }) => {
                    effects_skip(&mut self.skipped, expected, *answered);
                    finished.push(*slot);
                    self.exchanges.pop_front();
                }
                Some(Exchange::Stream { slot, effect, .. }) => {
                    self.skipped.extend(effect.take());
                    finished.push(*slot);
                    self.exchanges.pop_front();
                }
                Some(Exchange::Probe { .. }) => {
                    self.exchanges.pop_front();
                }
                None => {
                    self.skipping = true;
                    self.group_open = true;
                    return;
                }
            }
        }
    }

    /// A `ReadyForQuery` ends the oldest exchange that a Sync or a stream
    /// ended on the wire; an open run still ahead of it was skipped.
    fn ready_route(&mut self) -> Routed<S, F> {
        let mut finished = SmallVec::new();
        let to = loop {
            match self.exchanges.front_mut() {
                Some(Exchange::Frames {
                    expected,
                    answered,
                    end,
                    slot,
                    begins,
                    ..
                }) => {
                    // Whatever is still unanswered here, origin skipped.
                    effects_skip(&mut self.skipped, expected, *answered);
                    let (slot, end, begins) = (*slot, *end, *begins);
                    self.exchanges.pop_front();
                    finished.push(slot);
                    if end != FramesEnd::Open {
                        self.begins_answer(begins);
                    }
                    match end {
                        FramesEnd::Sync => break Destination::Client(slot),
                        FramesEnd::ProxySync => break Destination::Proxy,
                        FramesEnd::Open => {}
                    }
                }
                Some(Exchange::Stream {
                    slot,
                    begins,
                    effect,
                    ..
                }) => {
                    // A statement that never completed changed nothing.
                    self.skipped.extend(effect.take());
                    let (slot, begins) = (*slot, *begins);
                    self.begins_answer(begins);
                    self.exchanges.pop_front();
                    finished.push(slot);
                    break Destination::Client(slot);
                }
                Some(Exchange::Probe { .. }) => break Destination::Probe,
                None => break Destination::Unowned,
            }
        };
        Routed {
            finished,
            ..Routed::to(to)
        }
    }
}

#[cfg(test)]
mod tests {
    use smallvec::smallvec;

    use super::*;

    type TestQueue = ExchangeQueue<u8, &'static str, &'static str>;

    fn expected(reply: Reply) -> Expected<&'static str> {
        Expected {
            reply,
            audience: Audience::Client,
            effect: None,
        }
    }

    fn effect(reply: Reply, audience: Audience, effect: &'static str) -> Expected<&'static str> {
        Expected {
            reply,
            audience,
            effect: Some(effect),
        }
    }

    fn client(routed: &Routed<u8, &'static str>) -> Option<u8> {
        match routed.to {
            Destination::Client(slot) => Some(slot),
            Destination::Proxy | Destination::Probe | Destination::Unowned => None,
        }
    }

    #[test]
    fn test_replies_go_to_the_oldest_exchange_in_frame_order() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![
                effect(Reply::ParseComplete, Audience::Client, "s1 prepared"),
                expected(Reply::BindComplete),
                expected(Reply::ExecuteResult),
            ],
            FramesEnd::Sync,
            1,
        ));
        assert!(q.frames_push(
            smallvec![effect(
                Reply::ParseComplete,
                Audience::Client,
                "s2 prepared"
            )],
            FramesEnd::Sync,
            2,
        ));

        let parse = q.reply_route(OriginMessage::ParseComplete);
        assert_eq!(client(&parse), Some(1));
        assert_eq!(parse.effect, Some("s1 prepared"));
        assert_eq!(client(&q.reply_route(OriginMessage::BindComplete)), Some(1));
        assert_eq!(client(&q.reply_route(OriginMessage::Part)), Some(1));
        assert_eq!(client(&q.reply_route(OriginMessage::ExecuteEnd)), Some(1));
        let ready = q.reply_route(OriginMessage::ReadyForQuery);
        assert_eq!(client(&ready), Some(1));
        assert_eq!(ready.finished.as_slice(), &[1]);

        let parse = q.reply_route(OriginMessage::ParseComplete);
        assert_eq!(client(&parse), Some(2));
        assert_eq!(parse.effect, Some("s2 prepared"));
        assert_eq!(
            q.reply_route(OriginMessage::ReadyForQuery)
                .finished
                .as_slice(),
            &[2]
        );
        assert!(q.is_empty());
    }

    /// A Parse the proxy put ahead of a client's frames is swallowed at its
    /// own position, however many forwards are in flight ahead of it.
    #[test]
    fn test_proxy_frame_is_swallowed_at_its_own_position() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![
                expected(Reply::ParseComplete),
                expected(Reply::BindComplete)
            ],
            FramesEnd::Sync,
            1,
        ));
        assert!(q.frames_push(
            smallvec![
                effect(Reply::ParseComplete, Audience::Proxy, "s2 prepared"),
                expected(Reply::BindComplete),
            ],
            FramesEnd::Sync,
            2,
        ));

        assert_eq!(
            client(&q.reply_route(OriginMessage::ParseComplete)),
            Some(1)
        );
        assert_eq!(client(&q.reply_route(OriginMessage::BindComplete)), Some(1));
        q.reply_route(OriginMessage::ReadyForQuery);

        let lazy = q.reply_route(OriginMessage::ParseComplete);
        assert_eq!(lazy.to, Destination::Proxy);
        assert_eq!(lazy.effect, Some("s2 prepared"));
        assert_eq!(client(&q.reply_route(OriginMessage::BindComplete)), Some(2));
    }

    #[test]
    fn test_statement_description_completes_on_its_second_half() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![effect(
                Reply::StatementDescription,
                Audience::Client,
                "described"
            )],
            FramesEnd::Sync,
            1,
        ));
        let first = q.reply_route(OriginMessage::ParameterDescription);
        assert_eq!(client(&first), Some(1));
        assert_eq!(first.effect, None);
        assert_eq!(q.reply_effect_mut(), Some(&mut "described"));
        let second = q.reply_route(OriginMessage::Description);
        assert_eq!(second.effect, Some("described"));
        assert_eq!(q.reply_effect_mut(), None);
    }

    /// A run with no Sync is answered once its last reply is in; its slot is
    /// done without a `ReadyForQuery`.
    #[test]
    fn test_open_run_finishes_on_its_last_reply() {
        let mut q = TestQueue::new();
        assert!(q.at_rest());
        assert!(q.frames_push(
            smallvec![
                expected(Reply::ParseComplete),
                expected(Reply::StatementDescription),
            ],
            FramesEnd::Open,
            1,
        ));
        assert!(!q.at_rest());
        assert!(
            q.reply_route(OriginMessage::ParseComplete)
                .finished
                .is_empty()
        );
        q.reply_route(OriginMessage::ParameterDescription);
        let last = q.reply_route(OriginMessage::Description);
        assert_eq!(last.finished.as_slice(), &[1]);
        assert!(q.is_empty());

        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 2));
        assert!(q.at_rest());
        assert_eq!(
            client(&q.reply_route(OriginMessage::ReadyForQuery)),
            Some(2)
        );
    }

    /// An error in an open run voids everything origin was sent up to the
    /// next Sync: later open runs, a simple Query, and the frames ahead of
    /// that Sync.
    #[test]
    fn test_error_in_an_open_run_voids_up_to_the_sync() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![
                expected(Reply::ExecuteResult),
                expected(Reply::CloseComplete)
            ],
            FramesEnd::Open,
            1,
        ));
        assert!(q.frames_push(
            smallvec![expected(Reply::CloseComplete)],
            FramesEnd::Open,
            2,
        ));
        assert!(q.stream_push(3, None));
        assert!(q.frames_push(
            smallvec![effect(Reply::ParseComplete, Audience::Client, "prepared")],
            FramesEnd::Sync,
            4,
        ));

        let error = q.reply_route(OriginMessage::Error);
        assert_eq!(client(&error), Some(1));
        assert_eq!(error.finished.as_slice(), &[1, 2, 3]);

        // The skipped Parse is never answered: the Sync's ReadyForQuery is
        // the next thing origin sends.
        let ready = q.reply_route(OriginMessage::ReadyForQuery);
        assert_eq!(client(&ready), Some(4));
        assert_eq!(ready.effect, None);
        assert!(q.is_empty());
        assert!(q.at_rest());
    }

    /// Writes that reach a skipping origin before its Sync are discarded by
    /// it; the Sync is answered alone.
    #[test]
    fn test_writes_to_a_skipping_origin_are_void() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![expected(Reply::ExecuteResult)],
            FramesEnd::Open,
            1,
        ));
        assert_eq!(
            q.reply_route(OriginMessage::Error).finished.as_slice(),
            &[1]
        );
        assert!(!q.at_rest());

        assert!(!q.frames_push(
            smallvec![expected(Reply::CloseComplete)],
            FramesEnd::Open,
            2,
        ));
        assert!(!q.stream_push(3, None));
        assert!(!q.at_rest());
        assert!(q.frames_push(smallvec![expected(Reply::BindComplete)], FramesEnd::Sync, 4,));
        assert!(q.at_rest());
        let ready = q.reply_route(OriginMessage::ReadyForQuery);
        assert_eq!(client(&ready), Some(4));
        assert!(q.is_empty());

        // The group is over: origin answers again.
        assert!(q.stream_push(5, None));
    }

    /// An error in a run its own Sync ends leaves the rest of the queue
    /// alone.
    #[test]
    fn test_error_before_its_own_sync_voids_only_its_run() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![
                expected(Reply::ParseComplete),
                effect(Reply::BindComplete, Audience::Client, "bound"),
            ],
            FramesEnd::Sync,
            1,
        ));
        assert!(q.frames_push(
            smallvec![effect(Reply::ParseComplete, Audience::Client, "prepared")],
            FramesEnd::Sync,
            2,
        ));
        let error = q.reply_route(OriginMessage::Error);
        assert_eq!(client(&error), Some(1));
        assert!(error.finished.is_empty());
        assert_eq!(
            client(&q.reply_route(OriginMessage::ReadyForQuery)),
            Some(1)
        );
        assert_eq!(
            q.reply_route(OriginMessage::ParseComplete).effect,
            Some("prepared")
        );
    }

    /// Origin ignores the Sync that follows a COPY's Execute: the copy's
    /// result and the `ReadyForQuery` come only after the Sync that follows
    /// the data.
    #[test]
    fn test_sync_read_during_copy_in_is_ignored() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![
                expected(Reply::ParseComplete),
                expected(Reply::BindComplete),
                expected(Reply::ExecuteResult),
            ],
            FramesEnd::Sync,
            1,
        ));
        assert!(q.at_rest());
        q.reply_route(OriginMessage::ParseComplete);
        q.reply_route(OriginMessage::BindComplete);
        assert_eq!(client(&q.reply_route(OriginMessage::CopyIn)), Some(1));
        assert!(!q.at_rest());
        // A Sync sent while origin reads the data is ignored as well.
        assert!(!q.frames_push(smallvec![], FramesEnd::Sync, 2));

        q.copy_end();
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 3));
        assert!(q.at_rest());
        let complete = q.reply_route(OriginMessage::ExecuteEnd);
        assert_eq!(client(&complete), Some(1));
        assert_eq!(complete.finished.as_slice(), &[1]);
        let ready = q.reply_route(OriginMessage::ReadyForQuery);
        assert_eq!(client(&ready), Some(3));
        assert!(q.is_empty());
    }

    /// A copy that fails while origin reads its data leaves origin skipping
    /// to the Sync that follows the data.
    #[test]
    fn test_error_during_copy_in_skips_to_the_sync_after_the_data() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![expected(Reply::ExecuteResult)],
            FramesEnd::Sync,
            1,
        ));
        q.reply_route(OriginMessage::CopyIn);
        let error = q.reply_route(OriginMessage::Error);
        assert_eq!(client(&error), Some(1));
        assert_eq!(error.finished.as_slice(), &[1]);
        q.copy_end();
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 2));
        assert_eq!(
            client(&q.reply_route(OriginMessage::ReadyForQuery)),
            Some(2)
        );
        assert!(q.is_empty());
    }

    /// A client that writes the data, the copy's end and the Sync behind
    /// them before origin's CopyInResponse is read: origin answers that Sync,
    /// and is not reading COPY data afterwards.
    #[test]
    fn test_copy_end_written_ahead_of_copy_in_keeps_the_sync_behind_it() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![expected(Reply::ExecuteResult)],
            FramesEnd::Sync,
            1,
        ));
        q.copy_end();
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 2));

        let copy_in = q.reply_route(OriginMessage::CopyIn);
        assert_eq!(client(&copy_in), Some(1));
        assert!(copy_in.finished.is_empty());
        assert!(q.at_rest());
        assert_eq!(
            q.reply_route(OriginMessage::ExecuteEnd).finished.as_slice(),
            &[1]
        );
        assert_eq!(
            client(&q.reply_route(OriginMessage::ReadyForQuery)),
            Some(2)
        );
        assert!(q.is_empty());

        // The copy is over: a bare Sync is answered again.
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 3));
        assert_eq!(
            client(&q.reply_route(OriginMessage::ReadyForQuery)),
            Some(3)
        );
    }

    /// Of two Syncs written ahead of the CopyInResponse, origin ignores the
    /// one ahead of the copy's end and answers the one behind it.
    #[test]
    fn test_sync_ahead_of_a_copy_end_written_early_is_ignored() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![expected(Reply::ExecuteResult)],
            FramesEnd::Sync,
            1,
        ));
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 2));
        q.copy_end();
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 3));

        assert_eq!(
            q.reply_route(OriginMessage::CopyIn).finished.as_slice(),
            &[2]
        );
        assert_eq!(
            q.reply_route(OriginMessage::ExecuteEnd).finished.as_slice(),
            &[1]
        );
        assert_eq!(
            client(&q.reply_route(OriginMessage::ReadyForQuery)),
            Some(3)
        );
        assert!(q.is_empty());
    }

    /// A copy's end written ahead of the CopyInResponse with nothing behind
    /// it: the Sync behind the Execute was ignored, so the group is open.
    #[test]
    fn test_copy_end_written_last_ahead_of_copy_in_leaves_the_group_open() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![expected(Reply::ExecuteResult)],
            FramesEnd::Sync,
            1,
        ));
        q.copy_end();
        assert!(q.at_rest());

        q.reply_route(OriginMessage::CopyIn);
        assert!(!q.at_rest());
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 2));
        assert!(q.at_rest());
        assert_eq!(
            q.reply_route(OriginMessage::ExecuteEnd).finished.as_slice(),
            &[1]
        );
        assert_eq!(
            client(&q.reply_route(OriginMessage::ReadyForQuery)),
            Some(2)
        );
        assert!(q.is_empty());
    }

    /// A simple-Query copy whose end is written ahead of the CopyInResponse
    /// does not leave the queue believing origin still reads COPY data.
    #[test]
    fn test_simple_copy_end_written_ahead_of_copy_in_ends_the_copy() {
        let mut q = TestQueue::new();
        assert!(q.stream_push(1, None));
        q.copy_end();
        assert_eq!(client(&q.reply_route(OriginMessage::CopyIn)), Some(1));
        assert_eq!(client(&q.reply_route(OriginMessage::ExecuteEnd)), Some(1));
        assert_eq!(
            q.reply_route(OriginMessage::ReadyForQuery)
                .finished
                .as_slice(),
            &[1]
        );
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 2));
    }

    /// Two copies in one write, each with its data, end and Sync: each
    /// copy's end is matched to its own CopyInResponse.
    #[test]
    fn test_two_copies_written_ahead_each_keep_their_own_sync() {
        let mut q = TestQueue::new();
        for slot in [1, 3] {
            assert!(q.frames_push(
                smallvec![expected(Reply::ExecuteResult)],
                FramesEnd::Sync,
                slot,
            ));
            q.copy_end();
            assert!(q.frames_push(smallvec![], FramesEnd::Sync, slot + 1));
        }
        for slot in [1, 3] {
            assert!(q.reply_route(OriginMessage::CopyIn).finished.is_empty());
            assert_eq!(
                q.reply_route(OriginMessage::ExecuteEnd).finished.as_slice(),
                &[slot]
            );
            assert_eq!(
                client(&q.reply_route(OriginMessage::ReadyForQuery)),
                Some(slot + 1)
            );
        }
        assert!(q.is_empty());
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 5));
    }

    /// A reply that is not the one owed next leaves the account as it was.
    #[test]
    fn test_reply_out_of_place_is_relayed_uncounted() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![effect(Reply::BindComplete, Audience::Proxy, "bound")],
            FramesEnd::Sync,
            1,
        ));
        let stray = q.reply_route(OriginMessage::ParseComplete);
        assert_eq!(client(&stray), Some(1));
        assert_eq!(stray.effect, None);
        let bound = q.reply_route(OriginMessage::BindComplete);
        assert_eq!(bound.to, Destination::Proxy);
        assert_eq!(bound.effect, Some("bound"));
    }

    /// The frame origin refused and the frames it skipped are told apart:
    /// a refused Parse and a skipped one leave different things behind.
    #[test]
    fn test_error_reports_the_refused_frame_and_the_skipped_ones() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![
                effect(Reply::ParseComplete, Audience::Client, "s1"),
                effect(Reply::ParseComplete, Audience::Client, "s2"),
                effect(Reply::ParseComplete, Audience::Client, "s3"),
            ],
            FramesEnd::Open,
            1,
        ));
        assert!(q.frames_push(
            smallvec![effect(Reply::ParseComplete, Audience::Client, "s4")],
            FramesEnd::Open,
            2,
        ));
        assert_eq!(
            q.reply_route(OriginMessage::ParseComplete).effect,
            Some("s1")
        );
        let error = q.reply_route(OriginMessage::Error);
        assert_eq!(error.refused, Some("s2"));
        assert_eq!(q.skipped_take().as_slice(), ["s3", "s4"]);

        assert!(!q.frames_push(
            smallvec![effect(Reply::ParseComplete, Audience::Client, "s5")],
            FramesEnd::Open,
            3,
        ));
        assert!(q.frames_push(
            smallvec![effect(Reply::ParseComplete, Audience::Client, "s6")],
            FramesEnd::Sync,
            4,
        ));
        assert_eq!(q.skipped_take().as_slice(), ["s5", "s6"]);
        assert!(q.skipped_take().is_empty());
    }

    #[test]
    fn test_stream_takes_everything_up_to_its_ready_for_query() {
        let mut q = TestQueue::new();
        assert!(q.stream_push(1, None));
        for message in [
            OriginMessage::Description,
            OriginMessage::Part,
            OriginMessage::ExecuteEnd,
            OriginMessage::Error,
            OriginMessage::Unsolicited,
            OriginMessage::Notice,
        ] {
            let routed = q.reply_route(message);
            assert_eq!(client(&routed), Some(1));
            assert!(routed.finished.is_empty());
        }
        assert_eq!(
            q.reply_route(OriginMessage::ReadyForQuery)
                .finished
                .as_slice(),
            &[1]
        );
        assert!(q.is_empty());
    }

    #[test]
    fn test_probe_is_answered_at_its_place_in_wire_order() {
        let mut q = TestQueue::new();
        assert!(q.stream_push(1, None));
        q.probe_push(ProbeKind::SessionSettings { seq: 0 });
        assert!(q.probe_pending(ProbeKind::SessionSettings { seq: 9 }));
        assert!(!q.probe_pending(ProbeKind::CommitLsn { stamp_seq: 0 }));
        assert!(q.probe_complete().is_none());

        assert_eq!(client(&q.reply_route(OriginMessage::Part)), Some(1));
        q.reply_route(OriginMessage::ReadyForQuery);

        assert_eq!(q.reply_route(OriginMessage::Part).to, Destination::Probe);
        q.probe_row(smallvec![Some("public".into()), None]);
        assert_eq!(
            q.reply_route(OriginMessage::ReadyForQuery).to,
            Destination::Probe
        );
        let done = q.probe_complete().expect("probe at the head");
        assert_eq!(done.kind, ProbeKind::SessionSettings { seq: 0 });
        assert_eq!(done.row, Some(smallvec![Some("public".into()), None]));
        assert!(q.is_empty());
    }

    /// What origin sends on its own initiative is the client's even while a
    /// probe is being answered, and has no owner on an idle socket.
    #[test]
    fn test_unsolicited_message_is_never_a_probe_reply() {
        let mut q = TestQueue::new();
        assert_eq!(
            q.reply_route(OriginMessage::Unsolicited).to,
            Destination::Unowned
        );
        q.probe_push(ProbeKind::CommitLsn { stamp_seq: 1 });
        assert_eq!(
            q.reply_route(OriginMessage::Unsolicited).to,
            Destination::Unowned
        );
        assert_eq!(q.reply_route(OriginMessage::Notice).to, Destination::Probe);
        assert!(q.probe_pending(ProbeKind::CommitLsn { stamp_seq: 0 }));
    }

    #[test]
    fn test_reply_with_nothing_on_the_wire_is_unowned() {
        let mut q = TestQueue::new();
        for message in [
            OriginMessage::Error,
            OriginMessage::Part,
            OriginMessage::ReadyForQuery,
        ] {
            assert_eq!(q.reply_route(message).to, Destination::Unowned);
        }
    }

    #[test]
    fn test_status_may_move_only_behind_a_query_or_an_execute() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![
                expected(Reply::ParseComplete),
                expected(Reply::CloseComplete)
            ],
            FramesEnd::Sync,
            1,
        ));
        assert!(q.client_replies_pending());
        assert!(!q.status_may_move());

        assert!(q.frames_push(
            smallvec![
                expected(Reply::BindComplete),
                expected(Reply::ExecuteResult)
            ],
            FramesEnd::Sync,
            2,
        ));
        assert!(q.status_may_move());

        let mut q = TestQueue::new();
        assert!(q.stream_push(1, None));
        assert!(q.status_may_move());
    }

    #[test]
    fn test_proxy_sync_keeps_its_ready_for_query() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![effect(Reply::ParseComplete, Audience::Client, "prepared")],
            FramesEnd::ProxySync,
            1,
        ));
        assert!(q.at_rest());
        assert!(q.proxy_sync_pending());

        let parse = q.reply_route(OriginMessage::ParseComplete);
        assert_eq!(client(&parse), Some(1));
        assert!(parse.finished.is_empty());
        let ready = q.reply_route(OriginMessage::ReadyForQuery);
        assert_eq!(ready.to, Destination::Proxy);
        assert_eq!(ready.finished.as_slice(), &[1]);
        assert!(!q.proxy_sync_pending());
        assert!(q.is_empty());
    }

    /// A run the proxy sent whole, ahead of a simple Query: origin refusing
    /// it fails nothing of the client's, and the query behind it is still
    /// answered.
    #[test]
    fn test_error_in_a_run_of_the_proxys_own_is_the_proxys() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![effect(Reply::ParseComplete, Audience::Proxy, "prepared")],
            FramesEnd::ProxySync,
            1,
        ));
        assert!(q.stream_push(2, Some("closed")));

        let error = q.reply_route(OriginMessage::Error);
        assert_eq!(error.to, Destination::Proxy);
        assert_eq!(error.refused, Some("prepared"));
        assert!(!error.group_failed);
        assert_eq!(
            q.reply_route(OriginMessage::ReadyForQuery).to,
            Destination::Proxy
        );

        let complete = q.reply_route(OriginMessage::ExecuteEnd);
        assert_eq!(client(&complete), Some(2));
        assert_eq!(complete.effect, Some("closed"));
        assert_eq!(
            client(&q.reply_route(OriginMessage::ReadyForQuery)),
            Some(2)
        );
        assert!(q.is_empty());
        assert!(q.skipped_take().is_empty());
    }

    /// What a simple Query's statement changes is known when origin
    /// completes it, and not before.
    #[test]
    fn test_stream_effect_completes_with_its_statement() {
        let mut q = TestQueue::new();
        assert!(q.stream_push(1, Some("closed")));
        let description = q.reply_route(OriginMessage::Description);
        assert_eq!(client(&description), Some(1));
        assert_eq!(description.effect, None);
        assert_eq!(q.reply_route(OriginMessage::Part).effect, None);
        assert_eq!(
            q.reply_route(OriginMessage::ExecuteEnd).effect,
            Some("closed")
        );
        let ready = q.reply_route(OriginMessage::ReadyForQuery);
        assert_eq!(ready.finished.as_slice(), &[1]);
        assert!(q.skipped_take().is_empty());
    }

    #[test]
    fn test_stream_effect_is_refused_with_its_statement() {
        let mut q = TestQueue::new();
        assert!(q.stream_push(1, Some("closed")));
        let error = q.reply_route(OriginMessage::Error);
        assert_eq!(client(&error), Some(1));
        assert_eq!(error.refused, Some("closed"));
        assert!(!error.group_failed);
        assert_eq!(
            client(&q.reply_route(OriginMessage::ReadyForQuery)),
            Some(1)
        );
        assert!(q.skipped_take().is_empty());
    }

    /// A simple Query origin discards while it skips to a Sync changes
    /// nothing, whether it was written before the error was read or after.
    #[test]
    fn test_stream_effect_is_skipped_with_a_query_origin_discards() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(smallvec![expected(Reply::BindComplete)], FramesEnd::Open, 1));
        assert!(q.stream_push(2, Some("written before")));
        let error = q.reply_route(OriginMessage::Error);
        assert_eq!(error.finished.as_slice(), &[1, 2]);
        assert_eq!(q.skipped_take().as_slice(), &["written before"]);

        assert!(!q.stream_push(3, Some("written after")));
        assert_eq!(q.skipped_take().as_slice(), &["written after"]);
    }

    #[test]
    fn test_error_under_a_proxy_sync_fails_the_client_group() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(
            smallvec![
                effect(Reply::ParseComplete, Audience::Client, "prepared"),
                expected(Reply::StatementDescription),
            ],
            FramesEnd::ProxySync,
            1,
        ));
        let error = q.reply_route(OriginMessage::Error);
        assert_eq!(client(&error), Some(1));
        assert_eq!(error.refused, Some("prepared"));
        assert!(error.group_failed);
        assert_eq!(
            q.reply_route(OriginMessage::ReadyForQuery).to,
            Destination::Proxy
        );
        assert!(q.at_rest());
    }

    #[test]
    fn test_error_fails_the_client_group_only_while_its_sync_is_unsent() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(smallvec![expected(Reply::BindComplete)], FramesEnd::Open, 1,));
        assert!(q.reply_route(OriginMessage::Error).group_failed);

        // With the group's Sync already on the wire, the next group is whole.
        let mut q = TestQueue::new();
        assert!(q.frames_push(smallvec![expected(Reply::BindComplete)], FramesEnd::Open, 1,));
        assert!(q.frames_push(
            smallvec![expected(Reply::ExecuteResult)],
            FramesEnd::Sync,
            2
        ));
        assert!(!q.reply_route(OriginMessage::Error).group_failed);
    }

    #[test]
    fn test_begin_is_pending_until_the_ready_for_query_of_its_request() {
        let mut q = TestQueue::new();
        assert!(!q.begin_pending());
        q.begin_mark("begin");
        assert!(q.stream_push(1, None));
        assert!(q.begin_pending());
        q.reply_route(OriginMessage::ExecuteEnd);
        assert!(q.begin_pending());
        q.reply_route(OriginMessage::ReadyForQuery);
        assert!(!q.begin_pending());
    }

    #[test]
    fn test_begin_behind_another_request_outlasts_its_ready_for_query() {
        let mut q = TestQueue::new();
        assert!(q.stream_push(1, None));
        q.begin_mark("begin");
        assert!(q.frames_push(
            smallvec![expected(Reply::ExecuteResult)],
            FramesEnd::Sync,
            2
        ));
        q.reply_route(OriginMessage::ReadyForQuery);
        assert!(q.begin_pending());
        q.reply_route(OriginMessage::ExecuteEnd);
        q.reply_route(OriginMessage::ReadyForQuery);
        assert!(!q.begin_pending());
    }

    /// An open run is finished by its last reply, before origin reports the
    /// block it opened.
    #[test]
    fn test_begin_in_an_open_run_is_pending_until_the_groups_sync_is_answered() {
        let mut q = TestQueue::new();
        q.begin_mark("begin");
        assert!(q.frames_push(
            smallvec![expected(Reply::ExecuteResult)],
            FramesEnd::Open,
            1
        ));
        q.reply_route(OriginMessage::ExecuteEnd);
        assert!(q.is_empty());
        assert!(q.begin_pending());
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 2));
        assert!(q.begin_pending());
        q.reply_route(OriginMessage::ReadyForQuery);
        assert!(!q.begin_pending());
    }

    #[test]
    fn test_ready_for_query_hands_back_the_begins_of_its_own_request_in_order() {
        let mut q = TestQueue::new();
        q.begin_mark("first");
        assert!(q.stream_push(1, None));
        q.begin_mark("second");
        *q.begin_last_mut().expect("begin unanswered") = "second, tightened";
        q.begin_mark("third");
        assert!(q.frames_push(
            smallvec![expected(Reply::ExecuteResult)],
            FramesEnd::Sync,
            2
        ));

        q.reply_route(OriginMessage::ReadyForQuery);
        assert_eq!(q.begins_answered_take().as_slice(), &["first"]);
        q.reply_route(OriginMessage::ExecuteEnd);
        assert!(q.begins_answered_take().is_empty());
        q.reply_route(OriginMessage::ReadyForQuery);
        assert_eq!(
            q.begins_answered_take().as_slice(),
            &["second, tightened", "third"]
        );
        assert!(!q.begin_pending());
        assert!(q.begin_last_mut().is_none());
    }

    #[test]
    fn test_begin_a_skipping_origin_discards_is_answered_by_the_sync() {
        let mut q = TestQueue::new();
        assert!(q.frames_push(smallvec![expected(Reply::BindComplete)], FramesEnd::Open, 1));
        q.reply_route(OriginMessage::Error);
        q.begin_mark("begin");
        assert!(!q.frames_push(
            smallvec![expected(Reply::ExecuteResult)],
            FramesEnd::Open,
            2
        ));
        assert!(q.begin_pending());
        assert!(q.frames_push(smallvec![], FramesEnd::Sync, 3));
        q.reply_route(OriginMessage::ReadyForQuery);
        assert!(!q.begin_pending());
    }
}
