//! SQL that names the session's statements and portals.
//!
//! `EXECUTE`, `DEALLOCATE`, `FETCH` and `CLOSE` reach by name what a Parse
//! or a Bind made, and origin holds only part of that: not a statement the
//! proxy accepted for a cached read, nor a portal the cache ran. So whatever
//! such a statement names goes to origin ahead of it, and what it closes
//! leaves the session as it does for the protocol's own Close: a portal when
//! the statement is read, a statement when origin has run it.

use super::ConnectionState;
use super::extended_buffer::{AwaitedReplies, OriginFrames, PortalNeed};
use crate::query::write::SessionEffect;

impl ConnectionState {
    /// Note that the frame about to be buffered parses, binds or runs a
    /// statement with `effect`: origin must hold what it names by then.
    pub(super) fn session_effect_needs_add(&mut self, effect: &SessionEffect) {
        match effect {
            SessionEffect::StatementPrepare(name)
            | SessionEffect::StatementUse(name)
            | SessionEffect::StatementClose(name) => {
                let needed = self
                    .session
                    .statement_resolve(name)
                    .and_then(|statement| self.statement_needed(statement));
                if let Some(needed) = needed {
                    self.extended.buffer_get_or_create().need_add(needed);
                }
            }
            SessionEffect::PortalUse(name) | SessionEffect::PortalClose(name) => {
                // A reply still on its way may show the portal's transaction
                // ended: origin answers for itself then.
                let bring = self
                    .exchanges
                    .is_empty()
                    .then(|| self.portal_bring(name))
                    .flatten();
                self.extended.buffer_get_or_create().portal_use(name, bring);
            }
            SessionEffect::None
            | SessionEffect::StatementsCloseAll
            | SessionEffect::PortalsCloseAll => {}
        }
    }

    /// Bring what a simple Query with `effect` names onto origin ahead of
    /// it, in a group of the proxy's own: origin refusing it fails no frame
    /// of the client's, and the query is then origin's to refuse.
    pub(super) fn session_effect_bring(&mut self, effect: &SessionEffect) {
        // The proxy's Sync would end a group origin holds open.
        if !self.exchanges.at_rest() {
            return;
        }
        let mut frames = OriginFrames::new(AwaitedReplies::default());
        match effect {
            SessionEffect::StatementPrepare(name)
            | SessionEffect::StatementUse(name)
            | SessionEffect::StatementClose(name) => {
                if let Some(statement) = self.session.statement_resolve(name) {
                    self.origin_statement_ensure(&mut frames, statement);
                }
            }
            SessionEffect::PortalUse(name) | SessionEffect::PortalClose(name) => {
                let bring = self.portal_bring(name);
                self.origin_portal_ensure(
                    &mut frames,
                    PortalNeed {
                        name: name.clone(),
                        at: 0,
                        bring,
                    },
                );
            }
            SessionEffect::None
            | SessionEffect::StatementsCloseAll
            | SessionEffect::PortalsCloseAll => {}
        }
        if frames.expected.is_empty() {
            return;
        }
        frames.proxy_sync();
        self.origin_frames_write(frames, None);
    }

    /// A statement with `effect` is on its way to origin: what the session
    /// drops, or may no longer take for free, from here on. A statement it
    /// closes goes when origin answers.
    pub(super) fn session_effect_apply(&mut self, effect: &SessionEffect) {
        match effect {
            SessionEffect::StatementPrepare(name) => self.session.prepare_sent(name),
            SessionEffect::PortalClose(name) => self.session.portal_close(name),
            SessionEffect::PortalsCloseAll => self.session.portals_clear(),
            SessionEffect::None
            | SessionEffect::StatementUse(_)
            | SessionEffect::StatementClose(_)
            | SessionEffect::StatementsCloseAll
            | SessionEffect::PortalUse(_) => {}
        }
    }
}
