//! Isolation-level tracking for in-transaction cache serving (PGC-387).
//!
//! A read inside a transaction block may be served from cache only at READ
//! COMMITTED, where each statement sees the latest committed state plus the
//! transaction's own writes — exactly the cache plus the per-connection write
//! log. Stricter levels pin a snapshot the cache cannot reproduce, so they
//! forward. The effective level is invisible on the wire (neither
//! `transaction_isolation` nor `default_transaction_isolation` is reported),
//! so the proxy discovers the session default once with an injected `SHOW`
//! (an ordered probe, see `probe.rs`) and tracks every statement that can
//! change it from then on.
//!
//! A block's level is fixed when the block starts: PostgreSQL reads
//! `default_transaction_isolation` at `BEGIN`, and a later change to the
//! default applies to the *next* block. The proxy mirrors that at the
//! ReadyForQuery that answers the `BEGIN`: a level the `BEGIN` declared, or
//! a `SET TRANSACTION` forwarded behind it, or ahead of it in the
//! transaction of the same request (`request_transaction.rs`), is the
//! block's, else the session default as known then. It never samples the
//! default while a block is open or a forwarded `BEGIN` is unanswered — a
//! sample there would not say what the next block starts at. A block whose
//! level that leaves open (the default unknown, a `BEGIN` answered inside a
//! block, several in one request, a block no statement the proxy read
//! opened) has it read with `SHOW transaction_isolation`, which inside a
//! block is the block's level. So has a block a `BEGIN` opened behind changes
//! its request made on an unsettled reading of where it ran. Explicit
//! statements only ever tighten the tracked state; only a probe establishes
//! READ COMMITTED, so a statement that failed at origin can never make the
//! proxy serve wrongly. Unknown means forward, and unknown is transient: one
//! round trip.
//!
//! Effects are applied when a statement is forwarded, which can run ahead of
//! the ReadyForQuery that reports the block it lands in (pipelining). Block
//! membership is therefore the status or a forwarded `BEGIN` whose
//! ReadyForQuery has not arrived (the exchange queue's), not the lagging
//! status alone, and is certain only once no reply on its way can move the
//! status. Within a request, the transaction control already forwarded says
//! where the next statement lands (`request_transaction.rs`).
//!
//! Not observable, and documented as limitations: a `postgresql.conf` reload
//! that changes the default under a live session, and a `SET` executed from
//! inside a function body.

use super::ConnectionState;
use crate::pg::protocol::backend::TransactionStatus;
use crate::proxy::exchange::{ProbeKind, ProbeRow};
use crate::proxy::session_settings::IsolationState;
use crate::query::guc::Guc;
use crate::query::write::{IsolationEffect, IsolationLevel, StatementEffects, TransactionBoundary};

/// How a statement that opens a transaction block was forwarded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OpeningKind {
    /// `BEGIN`, with every change the block starts with applied behind it.
    Begin,
    /// `BEGIN` behind settings changes its request made while a block read
    /// as open, on a status a reply on its way could still move. If that
    /// block was gone the changes are this one's, so its values are read by
    /// a probe.
    BeginUnsettled,
    /// `COMMIT AND CHAIN` / `ROLLBACK AND CHAIN`: the block it opens keeps
    /// the level of the one it ends.
    Chain,
}

/// A forwarded statement that opens a transaction block, until the
/// ReadyForQuery of its request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BlockOpening {
    kind: OpeningKind,
    /// A level stricter than READ COMMITTED declared for the block: by the
    /// statement's own clause, or by a `SET TRANSACTION` forwarded behind it
    /// or ahead of it in the transaction of its request.
    level: Option<IsolationLevel>,
    /// The settings mutation the statement was forwarded behind: a block
    /// value marked later was set in the block this opens, or a later one.
    settings_seq: u64,
}

/// Why an in-transaction cacheable read was forwarded instead of served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TransactionForwardReason {
    /// The block is in the failed state: origin rejects every statement until
    /// it ends, and the client must see that error.
    Failed,
    /// The block's isolation level was not established when it started.
    IsolationUnknown,
    /// REPEATABLE READ or SERIALIZABLE: the read must see the block's snapshot.
    IsolationStrict,
}

impl BlockOpening {
    fn chained(&self) -> bool {
        self.kind == OpeningKind::Chain
    }
}

impl ConnectionState {
    /// Whether the statement being forwarded lands inside a block: the status
    /// says so, or a forwarded `BEGIN` has not been answered yet.
    pub(super) fn forwarding_into_block(&self) -> bool {
        self.in_transaction() || self.exchanges.begin_pending()
    }

    /// Fold a forwarded statement's isolation effect into the tracked state.
    /// A statement can only tighten what is known: an explicit READ COMMITTED
    /// is confirmed by re-probing rather than trusted (it may have failed at
    /// origin, e.g. `SET TRANSACTION` after the first query).
    pub(super) fn isolation_effects_apply(&mut self, effects: &StatementEffects) {
        let in_block = self.request.landing.in_block();
        let declared = match effects.isolation {
            IsolationEffect::None => None,
            // READ COMMITTED never tightens anything, so it is ignored.
            IsolationEffect::Transaction(level) => {
                (level != IsolationLevel::ReadCommitted).then_some(level)
            }
            IsolationEffect::SessionDefault(IsolationLevel::ReadCommitted)
            | IsolationEffect::SessionUnknown => {
                self.session_settings_update(|settings| {
                    settings.session_unknown_mark(Guc::DefaultTransactionIsolation);
                });
                None
            }
            // Inside a block the new default may yet roll back: leave it
            // unknown (the settings effect already did) for the probe after
            // the block to confirm.
            IsolationEffect::SessionDefault(level) if !in_block => {
                self.session_settings_update(|settings| settings.isolation_known_set(level));
                None
            }
            IsolationEffect::SessionDefault(_) => None,
        };
        match effects.transaction {
            Some(TransactionBoundary::Begin) => self.request_block_begin(declared),
            Some(TransactionBoundary::Chain) => {
                self.block_opening_mark(OpeningKind::Chain, declared);
            }
            Some(TransactionBoundary::End) => self.request_transaction_end(),
            None => {
                if let Some(level) = declared {
                    self.transaction_level_tighten(level);
                }
            }
        }
    }

    /// A statement that opens a block is about to be written, declaring
    /// `level` for it if any.
    pub(super) fn block_opening_mark(&mut self, kind: OpeningKind, level: Option<IsolationLevel>) {
        self.exchanges.begin_mark(BlockOpening {
            kind,
            level,
            settings_seq: self.session_settings.probe_seq(),
        });
    }

    /// `SET TRANSACTION` to a level stricter than READ COMMITTED. In the
    /// request's own transaction it is the level of the block a `BEGIN`
    /// behind it opens; else a block takes it.
    fn transaction_level_tighten(&mut self, level: IsolationLevel) {
        if !self.request.landing.level_declare(level) {
            self.block_level_tighten(level);
        }
    }

    /// A level stricter than READ COMMITTED lands in the open block, or in
    /// the one a `BEGIN` still unanswered opens: which is not known yet, so
    /// both are tightened.
    pub(super) fn block_level_tighten(&mut self, level: IsolationLevel) {
        if self.in_transaction() {
            self.block_isolation = IsolationState::Known(level);
        }
        if let Some(opening) = self.exchanges.begin_last_mut() {
            opening.level = Some(level);
        }
    }

    /// Whether a cacheable read may be served from cache given the current
    /// transaction state: outside a block always; inside one only when the
    /// block is healthy and started at READ COMMITTED.
    pub(super) fn transaction_serve_check(&self) -> Result<(), TransactionForwardReason> {
        match self.transaction_status {
            TransactionStatus::Idle => Ok(()),
            TransactionStatus::Failed => Err(TransactionForwardReason::Failed),
            TransactionStatus::InTransaction => match self.block_isolation {
                IsolationState::Known(IsolationLevel::ReadCommitted) => Ok(()),
                IsolationState::Known(_) => Err(TransactionForwardReason::IsolationStrict),
                IsolationState::Unknown => Err(TransactionForwardReason::IsolationUnknown),
            },
        }
    }

    /// Track block boundaries from a ReadyForQuery's status and the
    /// block-opening statements it answers. A block open afterwards has its
    /// level settled from them and the settings of the blocks before it
    /// dropped; idle drops every block that was open and, if the session
    /// default was touched inside one, re-probes it — a `SET` inside a
    /// rolled-back block reverts, and `SET LOCAL` reverts regardless.
    pub(super) fn isolation_block_transition(&mut self, previous: TransactionStatus) {
        let openings = self.exchanges.begins_answered_take();
        let was_in_block = previous != TransactionStatus::Idle;
        let unsettled = openings
            .last()
            .is_some_and(|opening| opening.kind == OpeningKind::BeginUnsettled);
        let unseen = unsettled || (!was_in_block && openings.is_empty());
        if unseen && self.in_transaction() {
            self.block_unseen_mark();
        }
        match self.transaction_status {
            TransactionStatus::Idle if was_in_block || !openings.is_empty() => self.block_exit(),
            TransactionStatus::Idle => {}
            TransactionStatus::InTransaction => {
                if !unsettled {
                    self.block_settings_settle(&openings, !was_in_block);
                }
                self.block_level_settle(&openings, !was_in_block);
            }
            // A failed block serves nothing, and what its settings are is
            // decided by how the client leaves the failure.
            TransactionStatus::Failed => self.block_level_settle(&openings, !was_in_block),
        }
    }

    /// Settle whose block-scoped settings are in force once a ReadyForQuery
    /// that answers `openings` leaves a healthy block open. Values marked
    /// ahead of the last opening were set in a block that ended, when the
    /// opening began one for certain: the connection was idle (`entered`),
    /// or the statement was an `AND CHAIN`. A plain `BEGIN` answered inside
    /// a block was either refused, the block going on, or follows a `COMMIT`
    /// of the same request: those values are read again.
    fn block_settings_settle(&mut self, openings: &[BlockOpening], entered: bool) {
        let Some(through) = openings.last().map(|opening| opening.settings_seq) else {
            return;
        };
        if entered || openings.iter().all(BlockOpening::chained) {
            self.session_settings_update(|settings| settings.block_values_drop(Some(through)));
        } else {
            self.session_settings_update(|settings| settings.block_values_unknown_mark(through));
        }
    }

    /// A block is open whose start the proxy did not follow: a text it
    /// could not read opened it, or a `BEGIN` behind changes that an
    /// unsettled reading filed under an earlier block. What was changed
    /// ahead of the `BEGIN` is the block's, so every block value is for an
    /// in-block probe to read, and a session value stated behind it may be
    /// the block's too.
    fn block_unseen_mark(&mut self) {
        self.session_settings_update(|settings| {
            settings.block_values_all_unknown_mark();
            settings.stated_values_revoke();
        });
    }

    /// Whether the open block's level is unknown and no probe is reading it.
    /// A failed block rejects the probe like any statement.
    pub(super) fn block_isolation_probe_wanted(&self) -> bool {
        self.transaction_status == TransactionStatus::InTransaction
            && self.block_isolation == IsolationState::Unknown
            && !self.exchanges.probe_pending(ProbeKind::BlockIsolation)
    }

    /// Apply the block-level probe's row. The probe went out with nothing
    /// unanswered ahead of it, so no block boundary lies between it and its
    /// reply: the sample is the open block's. A level tightened by a
    /// statement behind the probe stays; an unreadable sample forwards the
    /// block's reads rather than probing again.
    pub(super) fn block_isolation_sample_apply(
        &mut self,
        row: Option<ProbeRow>,
        status: TransactionStatus,
    ) {
        if self.block_isolation != IsolationState::Unknown {
            return;
        }
        let level = row
            .filter(|_| status == TransactionStatus::InTransaction)
            .and_then(|columns| columns.into_iter().next().flatten())
            .and_then(|value| IsolationLevel::parse(&value));
        self.block_isolation = IsolationState::Known(level.unwrap_or(IsolationLevel::Serializable));
    }

    /// Settle the level of the block open after a ReadyForQuery that
    /// answered `openings`; `entered` when it found the connection idle.
    /// Where they do not say which statement opened the block, or at which
    /// level, the level is unknown and a probe reads it.
    fn block_level_settle(&mut self, openings: &[BlockOpening], entered: bool) {
        let declared = openings.last().and_then(|opening| opening.level);
        self.block_isolation = match (declared, openings) {
            (Some(level), _) => IsolationState::Known(level),
            (None, [opening]) if entered && opening.kind != OpeningKind::BeginUnsettled => {
                self.session_settings.isolation()
            }
            (None, _) if !entered && openings.iter().all(BlockOpening::chained) => return,
            (None, _) => IsolationState::Unknown,
        };
    }

    /// Every open block ended: the level is gone, and so are the
    /// block-scoped settings, except those forwarded behind a block-opening
    /// statement still unanswered, which are the next block's. A session
    /// default changed inside a block was marked unknown when its `SET` was
    /// forwarded, so the next probe re-reads it.
    fn block_exit(&mut self) {
        self.block_isolation = IsolationState::Unknown;
        let through = self
            .exchanges
            .begin_first()
            .map(|opening| opening.settings_seq);
        self.session_settings_update(|settings| settings.block_values_drop(through));
    }
}
