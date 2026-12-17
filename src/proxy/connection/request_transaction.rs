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
//! Where a request starts is the status and the `BEGIN`s still unanswered,
//! as for a single statement: a request written behind an unanswered
//! `COMMIT` is taken as inside the block.

use smallvec::SmallVec;

use super::ConnectionState;
use crate::proxy::session_settings::SessionSettings;
use crate::query::write::{
    CustomSettingEffect, CustomSettingEffects, IsolationLevel, SettingsEffect, StatementEffects,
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
    /// In a transaction block: one open, or one a forwarded `BEGIN` opens.
    Block,
    /// In the request's own transaction.
    Transaction(RequestTransaction),
}

impl RequestLanding {
    /// `SET TRANSACTION` to `level`: the request's transaction takes it.
    /// `false` when the statement lands in a block instead.
    pub(super) fn level_declare(&mut self, level: IsolationLevel) -> bool {
        match self {
            RequestLanding::Transaction(transaction) => {
                transaction.level = Some(level);
                true
            }
            RequestLanding::Unstarted | RequestLanding::Block => false,
        }
    }
}

impl ConnectionState {
    /// Whether the statement being forwarded lands inside a block. The first
    /// statement of a request lands where the connection is; the ones behind
    /// it, where the transaction control among them leaves it.
    pub(super) fn statement_in_block(&mut self) -> bool {
        if matches!(self.request_landing, RequestLanding::Unstarted) {
            self.request_landing = if self.forwarding_into_block() {
                RequestLanding::Block
            } else {
                RequestLanding::Transaction(RequestTransaction::default())
            };
        }
        matches!(self.request_landing, RequestLanding::Block)
    }

    /// The request ended: a Sync or a simple Query was planned.
    pub(super) fn request_landing_reset(&mut self) {
        self.request_landing = RequestLanding::Unstarted;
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
    /// when that is where it landed.
    pub(super) fn request_transaction_remember(&mut self, effects: &StatementEffects) {
        let RequestLanding::Transaction(transaction) = &mut self.request_landing else {
            return;
        };
        if effects.settings.is_none() && effects.custom_settings.is_empty() {
            return;
        }
        transaction
            .settings
            .push((effects.settings, effects.custom_settings.clone()));
    }

    /// `BEGIN`: the statements behind it land in the block. Out of the
    /// request's transaction the block opens with what that changed: each
    /// change is applied again as one made inside the block, behind the
    /// opening, and a `SET TRANSACTION` level is the block's unless the
    /// `BEGIN` declares its own.
    pub(super) fn request_block_begin(&mut self, declared: Option<IsolationLevel>) {
        let landing = std::mem::replace(&mut self.request_landing, RequestLanding::Block);
        let transaction = match landing {
            RequestLanding::Transaction(transaction) => transaction,
            RequestLanding::Unstarted | RequestLanding::Block => RequestTransaction::default(),
        };
        self.block_opening_mark(false, declared.or(transaction.level));
        for (settings, custom_settings) in &transaction.settings {
            self.settings_effects_apply(*settings, custom_settings, true);
        }
    }

    /// `COMMIT` or `ROLLBACK`: the statements behind it land in a new
    /// transaction of the request's. Which of the two ended the request's
    /// own is not told apart, so a session value it stated is read again.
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
