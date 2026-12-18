//! The transaction a request runs in when no block holds it.
//!
//! Outside a block the statements of one request share a transaction: an
//! extended-protocol group up to its Sync, or one simple Query. A `BEGIN`
//! among them turns that transaction into the block, with everything that
//! already ran in it; a `COMMIT` or a `ROLLBACK` among them ends it, and the
//! next statement starts another. Effects are applied as each statement is
//! forwarded, so the proxy follows where the next statement lands and
//! remembers what the request's transaction changed, until the request ends
//! or a block takes the changes over.
//!
//! Where a request starts is the status and the `BEGIN`s still unanswered.
//! A block read from them is certain only once no reply on its way can move
//! the status: until then the block may have ended, or never opened, by the
//! time origin runs the request. Such a request's changes are applied as the
//! block's and remembered as its own transaction's too, and a `BEGIN` behind
//! them opens a block whose values an in-block probe reads. No block read
//! from them needs no such care: a block origin opened unseen is found at
//! the ReadyForQuery that reports it.
//!
//! A write's unqualified name is resolved when origin runs it, along a path
//! the session settings may not hold yet. A change to a setting origin
//! reports is known only at the reply; one scoped to the request's own
//! transaction changes no tracked value; a block's values are tracked until
//! the reply to the statement that ends it. A write behind such a statement,
//! in its request or while its reply is on its way, is recorded for any
//! schema.

use smallvec::SmallVec;

use super::ConnectionState;
use super::transaction_isolation::OpeningKind;
use crate::proxy::session_settings::SessionSettings;
use crate::query::guc::Guc;
use crate::query::write::{
    CustomSettingEffect, CustomSettingEffects, IsolationLevel, SettingsEffect, StatementEffects,
    TransactionBoundary,
};

/// What the statements of a request changed in the request's own
/// transaction: a block's, if a `BEGIN` follows them.
#[derive(Debug, Default)]
pub(super) struct RequestTransaction {
    /// The settings changes, a statement each, in the order forwarded.
    settings: SmallVec<[(SettingsEffect, CustomSettingEffects); 1]>,
    /// A level stricter than READ COMMITTED a `SET TRANSACTION` declared.
    level: Option<IsolationLevel>,
}

/// Where the next statement of the request being forwarded lands.
#[derive(Debug, Default)]
pub(super) enum RequestLanding {
    /// Nothing of the request has been forwarded.
    #[default]
    Unstarted,
    /// In a transaction block: one open, or one a forwarded `BEGIN` of the
    /// request opens.
    Block,
    /// In a block as the status and the unanswered `BEGIN`s read, while a
    /// reply on its way may show there is none: the request's own
    /// transaction then, with what the request changed.
    BlockUnsettled(RequestTransaction),
    /// In the request's own transaction.
    Transaction(RequestTransaction),
}

impl RequestLanding {
    /// Whether the statement is applied as one inside a block.
    pub(super) fn in_block(&self) -> bool {
        match self {
            RequestLanding::Block | RequestLanding::BlockUnsettled(_) => true,
            RequestLanding::Unstarted | RequestLanding::Transaction(_) => false,
        }
    }

    /// `SET TRANSACTION` to `level`: the request's transaction takes it,
    /// where the statement may land there. `false` when a block may take it
    /// instead.
    pub(super) fn level_declare(&mut self, level: IsolationLevel) -> bool {
        match self {
            RequestLanding::Transaction(transaction) => {
                transaction.level = Some(level);
                true
            }
            RequestLanding::BlockUnsettled(transaction) => {
                transaction.level = Some(level);
                false
            }
            RequestLanding::Unstarted | RequestLanding::Block => false,
        }
    }
}

impl ConnectionState {
    /// The first statement of a request is being forwarded: it lands where
    /// the connection is. The statements behind it land where the
    /// transaction control among them leaves it.
    pub(super) fn request_landing_start(&mut self) {
        if !matches!(self.request_landing, RequestLanding::Unstarted) {
            return;
        }
        // Every earlier request is answered: the settings hold what they did.
        if !self.exchanges.client_replies_pending() {
            self.name_resolution_unanswered = false;
        }
        self.request_landing = if !self.forwarding_into_block() {
            RequestLanding::Transaction(RequestTransaction::default())
        } else if self.status_current() {
            RequestLanding::Block
        } else {
            RequestLanding::BlockUnsettled(RequestTransaction::default())
        };
    }

    /// A write left origin with no group open: the request it ends, and the
    /// request's transaction, are over.
    pub(super) fn request_end_check(&mut self) {
        if self.exchanges.at_rest() {
            self.request_landing = RequestLanding::Unstarted;
        }
    }

    /// A statement being forwarded may change how origin resolves an
    /// unqualified name behind it: it sets the path or a role `$user` on it
    /// follows, undoes such a change (`ROLLBACK TO SAVEPOINT`), or ends a
    /// block, whose own values end with it.
    pub(super) fn name_resolution_note(&mut self, effects: &StatementEffects) {
        let settings = effects.settings;
        let resolution = [Guc::SearchPath, Guc::Role, Guc::SessionAuthorization];
        let set = settings.block_revert || resolution.into_iter().any(|guc| settings.touches(guc));
        let block_ended = self.request_landing.in_block()
            && matches!(
                effects.transaction,
                Some(TransactionBoundary::End | TransactionBoundary::Chain)
            );
        if set || block_ended {
            self.name_resolution_unanswered = true;
        }
    }

    /// Apply a statement's settings changes as they land inside a block or
    /// outside one.
    pub(super) fn settings_effects_apply(
        &mut self,
        settings: SettingsEffect,
        custom_settings: &[CustomSettingEffect],
        in_block: bool,
    ) {
        self.session_settings_update(|state| state.effect_apply(settings, in_block));
        if !custom_settings.is_empty() {
            self.session_settings
                .custom_effects_apply(custom_settings, in_block);
        }
    }

    /// Keep a statement's settings changes with the request's transaction,
    /// when that is where it may have landed.
    pub(super) fn request_transaction_remember(&mut self, effects: &StatementEffects) {
        let (RequestLanding::Transaction(transaction)
        | RequestLanding::BlockUnsettled(transaction)) = &mut self.request_landing
        else {
            return;
        };
        if effects.settings.is_none() && effects.custom_settings.is_empty() {
            return;
        }
        transaction
            .settings
            .push((effects.settings, effects.custom_settings.clone()));
    }

    /// `BEGIN`: the statements behind it land in a block.
    ///
    /// Out of the request's transaction the block opens with what that
    /// changed: each change is applied again as one made inside the block,
    /// behind the opening, and a `SET TRANSACTION` level is the block's
    /// unless the `BEGIN` declares its own. Where the changes were applied
    /// as an open block's on an unsettled reading, the opening says so
    /// instead. In a block that is open for certain origin opens no other,
    /// and applies only the level.
    pub(super) fn request_block_begin(&mut self, declared: Option<IsolationLevel>) {
        let landing = std::mem::replace(&mut self.request_landing, RequestLanding::Block);
        let transaction = match landing {
            RequestLanding::Block => {
                if let Some(level) = declared {
                    self.block_level_tighten(level);
                }
                return;
            }
            RequestLanding::BlockUnsettled(transaction) => {
                let kind = if transaction.settings.is_empty() {
                    OpeningKind::Begin
                } else {
                    OpeningKind::BeginUnsettled
                };
                self.block_opening_mark(kind, declared.or(transaction.level));
                return;
            }
            RequestLanding::Transaction(transaction) => transaction,
            RequestLanding::Unstarted => RequestTransaction::default(),
        };
        self.block_opening_mark(OpeningKind::Begin, declared.or(transaction.level));
        for (settings, custom_settings) in &transaction.settings {
            self.settings_effects_apply(*settings, custom_settings, true);
        }
    }

    /// `COMMIT` or `ROLLBACK`: the statements behind it land in a new
    /// transaction of the request's. Which of the two ended the request's
    /// own is not told apart, so a session value it stated is read again.
    /// One applied as a block's was left to a probe already.
    pub(super) fn request_transaction_end(&mut self) {
        let landing = std::mem::replace(
            &mut self.request_landing,
            RequestLanding::Transaction(RequestTransaction::default()),
        );
        if let RequestLanding::Transaction(transaction) = landing
            && !transaction.settings.is_empty()
        {
            self.session_settings_update(SessionSettings::stated_values_revoke);
        }
    }
}
