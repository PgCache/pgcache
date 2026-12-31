//! What exists in a connection's extended-protocol session: the statements
//! and portals the client may name, and which of them origin holds.
//!
//! A statement is an object of its own, not a name: a Parse proposes one,
//! and it takes its name only once something has answered that Parse —
//! origin with a ParseComplete, or the proxy from what it already knows. A
//! Parse origin refuses or skips leaves the name as it was. Every change to
//! the session goes through the methods here, each one a row of what
//! PostgreSQL does on that event.
//!
//! SQL reaches the same statements and portals: `DEALLOCATE` is a Close by
//! another route, answered by a CommandComplete, and `PREPARE` gives origin
//! a statement no Parse proposed.

use std::collections::HashMap;

use ecow::EcoString;
use smallvec::SmallVec;
use tokio_util::bytes::Bytes;

use crate::cache::StoredPortal;
use crate::cache::portal_proof::OriginRead;
use crate::oid::TypeOid;
use crate::pg::protocol::ByteString;
use crate::pg::protocol::extended::ParsedParseMessage;
use crate::pg::protocol::session::{ResultFormats, StatementType};
use crate::query::write::StatementEffects;

/// Names one statement for as long as anything refers to it. Never reused
/// for another statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StatementId {
    index: u32,
    generation: u32,
}

/// Where a statement stands between the client, the proxy and origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StatementState {
    /// Its Parse has arrived and nothing has answered it.
    Received,
    /// Its Parse is on the wire to origin, unanswered. Only what goes to
    /// origin behind it may use the statement.
    Proposed,
    /// Accepted, and not on origin now: its Parse frame can be sent again.
    Absent,
    /// Origin holds it.
    Present,
}

/// A prepared statement.
#[derive(Debug)]
pub(super) struct Statement {
    /// The name its Parse gave it; empty for the unnamed statement.
    pub(super) name: EcoString,
    /// A refcounted view into the Parse frame.
    pub(super) sql: ByteString,
    /// Parameter type OIDs as resolved by origin's `ParameterDescription`,
    /// falling back to the client-supplied OIDs until origin replies. Used
    /// for query fingerprinting under cacheable execution.
    pub(super) parameter_oids: Vec<TypeOid>,
    /// Immutable snapshot of the client-supplied OIDs from `Parse`. Used in
    /// the describe-cache key so populate and lookup hash identically.
    pub(super) client_parameter_oids: Vec<TypeOid>,
    pub(super) sql_type: StatementType,
    /// Origin's ParameterDescription of the statement, once it has sent one.
    pub(super) parameter_description: Option<Bytes>,
    /// Origin's RowDescription. `None` when origin returned `NoData`; pair
    /// with `describe_no_data` to distinguish "not yet captured" from
    /// "captured, no result columns".
    pub(super) row_description: Option<Bytes>,
    /// Origin's Describe('S') response was `NoData`. See `row_description`.
    pub(super) describe_no_data: bool,
    /// The Parse frame, sent to origin again when the statement is needed
    /// there and absent.
    pub(super) parse_frame: Bytes,
    /// What executing the statement does to the connection's tracked state
    /// (write log, isolation, block boundary), captured at Parse time.
    pub(super) effects: StatementEffects,
    state: StatementState,
    /// How many things keep the statement: its name, a Parse not yet
    /// answered, each portal bound to it.
    holds: u32,
    /// A simple Query went to origin behind this statement's Parse: origin
    /// drops the statement as soon as it has prepared it.
    origin_dropped: bool,
    /// That simple Query was the client's, so the client's unnamed statement
    /// is gone as well.
    client_dropped: bool,
}

impl Statement {
    /// The statement a Parse proposes.
    pub(super) fn new(
        parsed: ParsedParseMessage,
        sql_type: StatementType,
        effects: StatementEffects,
        parse_frame: Bytes,
    ) -> Self {
        Self {
            name: parsed.statement_name,
            sql: parsed.sql,
            client_parameter_oids: parsed.parameter_oids.clone(),
            parameter_oids: parsed.parameter_oids,
            sql_type,
            parameter_description: None,
            row_description: None,
            describe_no_data: false,
            parse_frame,
            effects,
            state: StatementState::Received,
            holds: 0,
            origin_dropped: false,
            client_dropped: false,
        }
    }

    pub(super) fn state(&self) -> StatementState {
        self.state
    }

    /// Settle the statement's answered Parse. Origin holds it only if
    /// `origin` answered and no simple Query dropped it behind the Parse.
    fn accept(&mut self, origin: bool) -> Accepted {
        let origin_holds = origin && !self.origin_dropped;
        let client_dropped = self.client_dropped;
        self.origin_dropped = false;
        self.client_dropped = false;
        self.state = if origin_holds {
            StatementState::Present
        } else {
            StatementState::Absent
        };
        Accepted {
            name: self.name.clone(),
            origin_holds,
            client_dropped,
        }
    }

    /// Origin no longer holds the statement.
    fn origin_lose(&mut self) {
        if self.state == StatementState::Present {
            self.state = StatementState::Absent;
        }
    }

    /// A simple Query went to origin behind the statement's Parse: an
    /// unnamed Parse still on the wire is prepared and then dropped.
    fn parse_overtake(&mut self, client: bool) {
        let unnamed_proposed = self.name.is_empty() && self.state == StatementState::Proposed;
        if unnamed_proposed {
            self.origin_dropped = true;
            self.client_dropped |= client;
        }
    }
}

/// What settling an answered Parse found.
struct Accepted {
    name: EcoString,
    origin_holds: bool,
    /// A simple Query of the client's dropped the statement behind its Parse.
    client_dropped: bool,
}

impl Portal {
    /// Whether the proxy answers frames of the portal: the cache ran it,
    /// or stored rows of it.
    pub(super) fn proxy_answered(&self) -> bool {
        self.local_only || self.stored.is_some()
    }
}

/// A portal: a statement bound to parameter values.
#[derive(Debug)]
pub(super) struct Portal {
    pub(super) statement: StatementId,
    /// The Bind frame, sent to origin when the portal is needed there and
    /// only the proxy has it.
    pub(super) bind_frame: Bytes,
    /// The cache ran the portal and origin never saw its Bind.
    pub(super) local_only: bool,
    /// What the cache kept of a portal it ran with a row limit inside a
    /// block, which answers its later frames (ADR-076): on a `local_only`
    /// portal, or on one origin holds too for the rows past those kept
    /// (ADR-077).
    pub(super) stored: Option<StoredPortal>,
    pub(super) parameter_values: Vec<Option<Bytes>>,
    /// 0 = text, 1 = binary.
    pub(super) parameter_formats: Vec<i16>,
    pub(super) result_formats: ResultFormats,
}

struct Slot {
    generation: u32,
    statement: Option<Statement>,
}

pub(super) struct Session {
    slots: Vec<Slot>,
    free: Vec<u32>,
    /// What each name resolves to, for a frame behind every answered Parse.
    names: HashMap<EcoString, StatementId>,
    /// Statements whose Parse nothing has answered yet, oldest first.
    unanswered: SmallVec<[StatementId; 2]>,
    /// Statements the client holds whose Parse the proxy put on the wire to
    /// origin, unanswered: origin may yet skip it.
    resent: SmallVec<[StatementId; 2]>,
    portals: HashMap<EcoString, Portal>,
    /// The statement origin's unnamed slot holds. It may be one the client
    /// no longer has.
    origin_unnamed: Option<StatementId>,
    /// Names whose Close or `DEALLOCATE` is on the wire to origin,
    /// unanswered.
    closing: SmallVec<[EcoString; 1]>,
    /// How many `DEALLOCATE ALL` or `DISCARD ALL` are on the wire to origin,
    /// unanswered: each closes every named statement.
    closing_all: u32,
    /// Names a `PREPARE` may have given a statement on origin that the
    /// session does not hold. Origin alone can answer a Parse of one.
    foreign: SmallVec<[EcoString; 1]>,
}

impl Session {
    pub(super) fn new() -> Self {
        Self {
            slots: Vec::new(),
            free: Vec::new(),
            names: HashMap::new(),
            unanswered: SmallVec::new(),
            resent: SmallVec::new(),
            portals: HashMap::new(),
            origin_unnamed: None,
            closing: SmallVec::new(),
            closing_all: 0,
            foreign: SmallVec::new(),
        }
    }

    // --- Lookup ------------------------------------------------------------

    pub(super) fn statement(&self, id: StatementId) -> Option<&Statement> {
        let slot = self.slots.get(id.index as usize)?;
        (slot.generation == id.generation)
            .then_some(slot.statement.as_ref())
            .flatten()
    }

    pub(super) fn statement_mut(&mut self, id: StatementId) -> Option<&mut Statement> {
        let slot = self.slots.get_mut(id.index as usize)?;
        (slot.generation == id.generation)
            .then_some(slot.statement.as_mut())
            .flatten()
    }

    /// The statement a frame arriving now means by `name`: the one its
    /// latest unanswered Parse proposes, else the one the name is bound to.
    pub(super) fn statement_resolve(&self, name: &str) -> Option<StatementId> {
        self.unanswered
            .iter()
            .rev()
            .copied()
            .find(|id| self.statement(*id).is_some_and(|stmt| stmt.name == name))
            .or_else(|| self.statement_bound(name))
    }

    /// The statement `name` is bound to, whatever Parse is still unanswered.
    pub(super) fn statement_bound(&self, name: &str) -> Option<StatementId> {
        self.names.get(name).copied()
    }

    pub(super) fn portal(&self, name: &str) -> Option<&Portal> {
        self.portals.get(name)
    }

    /// Whether the session holds a portal the proxy answers frames of.
    pub(super) fn portal_local_any(&self) -> bool {
        self.portals.values().any(Portal::proxy_answered)
    }

    /// What the cache kept of the portal called `name`, if it kept it.
    pub(super) fn portal_stored(&self, name: &str) -> Option<&StoredPortal> {
        self.portals.get(name)?.stored.as_ref()
    }

    /// The portal called `name` and what the cache kept of it.
    pub(super) fn portal_stored_mut(
        &mut self,
        name: &str,
    ) -> Option<(&mut StoredPortal, &ResultFormats)> {
        let portal = self.portals.get_mut(name)?;
        Some((portal.stored.as_mut()?, &portal.result_formats))
    }

    /// Whether the session holds a portal the cache kept.
    pub(super) fn portal_stored_any(&self) -> bool {
        self.portals.values().any(|portal| portal.stored.is_some())
    }

    /// The portal called `name` and the statement it binds.
    pub(super) fn portal_statement(&self, name: &str) -> Option<(&Portal, &Statement)> {
        let portal = self.portals.get(name)?;
        Some((portal, self.statement(portal.statement)?))
    }

    /// How many named statements the client holds.
    pub(super) fn named_count(&self) -> usize {
        self.names.keys().filter(|name| !name.is_empty()).count()
    }

    /// Whether origin still holds an unnamed statement while the client has
    /// none: a Bind of the unnamed statement would reach it.
    pub(super) fn origin_unnamed_stale(&self) -> bool {
        self.origin_unnamed.is_some() && self.statement_bound("").is_none()
    }

    /// Whether origin has yet to answer a Parse or a statement Close: what
    /// some name means, or whether origin holds it, is not settled.
    pub(super) fn names_in_flight(&self) -> bool {
        !self.unanswered.is_empty()
            || !self.resent.is_empty()
            || !self.closing.is_empty()
            || self.closing_all > 0
    }

    /// Whether origin has yet to answer a Parse or a Close of `name`, the
    /// client's or one the proxy sent for a statement origin lacked.
    pub(super) fn name_in_flight(&self, name: &str) -> bool {
        (self.closing_all > 0 && !name.is_empty())
            || self.closing.iter().any(|closing| closing == name)
            || self
                .unanswered
                .iter()
                .chain(&self.resent)
                .any(|id| self.statement(*id).is_some_and(|stmt| stmt.name == name))
    }

    // --- Parse -------------------------------------------------------------

    /// A Parse arrived: the statement it proposes.
    pub(super) fn parse_receive(&mut self, mut statement: Statement) -> StatementId {
        statement.state = StatementState::Received;
        statement.holds = 1;
        let id = match self.free.pop() {
            Some(index) => {
                let generation = match self.slots.get_mut(index as usize) {
                    Some(slot) => {
                        slot.statement = Some(statement);
                        slot.generation
                    }
                    None => 0,
                };
                StatementId { index, generation }
            }
            None => {
                let index = u32::try_from(self.slots.len()).unwrap_or(u32::MAX);
                self.slots.push(Slot {
                    generation: 0,
                    statement: Some(statement),
                });
                StatementId {
                    index,
                    generation: 0,
                }
            }
        };
        self.unanswered.push(id);
        id
    }

    /// Whether origin is certain to accept the Parse of `id` as far as its
    /// name goes: the unnamed statement always, a named one when neither a
    /// statement, another unanswered Parse nor a `PREPARE` has the name.
    pub(super) fn parse_certain(&self, id: StatementId) -> bool {
        let Some(statement) = self.statement(id) else {
            return false;
        };
        if statement.name.is_empty() {
            return true;
        }
        !self.names.contains_key(&statement.name)
            && !self.foreign.contains(&statement.name)
            && !self.unanswered.iter().any(|other| {
                *other != id
                    && self
                        .statement(*other)
                        .is_some_and(|stmt| stmt.name == statement.name)
            })
    }

    /// The Parse of `id` was written to origin.
    pub(super) fn parse_sent(&mut self, id: StatementId) {
        let Some(statement) = self.statement_mut(id) else {
            return;
        };
        match statement.state {
            StatementState::Received => statement.state = StatementState::Proposed,
            StatementState::Absent => {
                statement.state = StatementState::Proposed;
                self.resent.push(id);
            }
            StatementState::Proposed | StatementState::Present => {}
        }
    }

    /// The proxy answered the Parse of `id` itself: the statement exists,
    /// and origin has not seen it.
    pub(super) fn parse_accepted_locally(&mut self, id: StatementId) {
        self.parse_accept(id, false);
    }

    /// Origin answered the Parse of `id` with a ParseComplete.
    pub(super) fn parse_answered(&mut self, id: StatementId) {
        self.parse_accept(id, true);
    }

    fn parse_accept(&mut self, id: StatementId, origin: bool) {
        let unanswered = self.parse_settle(id);
        let Some(accepted) = self
            .statement_mut(id)
            .map(|statement| statement.accept(origin))
        else {
            return;
        };
        if origin {
            self.origin_accept_note(id, &accepted);
        }
        if !unanswered {
            return;
        }
        if accepted.client_dropped {
            self.statement_release(id);
            return;
        }
        self.name_hold(accepted.name, id);
    }

    /// Origin answered the Parse of `id` itself.
    fn origin_accept_note(&mut self, id: StatementId, accepted: &Accepted) {
        if accepted.name.is_empty() {
            self.origin_unnamed = accepted.origin_holds.then_some(id);
        }
        // Origin had no statement of the name, whatever a PREPARE did.
        self.foreign.retain(|foreign| *foreign != accepted.name);
    }

    /// The hold the unanswered Parse of `id` had becomes the name's.
    fn name_hold(&mut self, name: EcoString, id: StatementId) {
        let named = !name.is_empty();
        match self.names.insert(name, id) {
            Some(previous) => self.statement_release(previous),
            None if named => crate::metrics::handles()
                .conn
                .prepared_statements
                .increment(1.0),
            None => {}
        }
    }

    /// Origin refused the Parse of `id`. A refused unnamed Parse has
    /// already dropped the unnamed statement before it; a refused named one
    /// changes nothing.
    pub(super) fn parse_refused(&mut self, id: StatementId) {
        let unanswered = self.parse_settle(id);
        let Some(statement) = self.statement_mut(id) else {
            return;
        };
        let unnamed = statement.name.is_empty();
        if unnamed {
            self.origin_unnamed = None;
        }
        if !unanswered {
            if let Some(statement) = self.statement_mut(id) {
                statement.state = StatementState::Absent;
            }
            return;
        }
        if unnamed && let Some(previous) = self.names.remove("") {
            self.statement_release(previous);
        }
        self.statement_release(id);
    }

    /// Origin skipped the Parse of `id` on its way to a Sync: nothing
    /// changed there.
    pub(super) fn parse_skipped(&mut self, id: StatementId) {
        if self.parse_settle(id) {
            self.statement_release(id);
        } else if let Some(statement) = self.statement_mut(id)
            && statement.state == StatementState::Proposed
        {
            statement.state = StatementState::Absent;
        }
    }

    /// The Parse of `id` is no longer on the wire. Whether it was the
    /// client's own, unanswered until now.
    fn parse_settle(&mut self, id: StatementId) -> bool {
        self.resent.retain(|other| *other != id);
        match self.unanswered.iter().position(|other| *other == id) {
            Some(position) => {
                self.unanswered.remove(position);
                true
            }
            None => false,
        }
    }

    // --- Close, portals ----------------------------------------------------

    /// A Close or a `DEALLOCATE` of the statement called `name` was written
    /// to origin.
    pub(super) fn close_sent(&mut self, name: &EcoString) {
        self.closing.push(name.clone());
    }

    /// Origin skipped or refused a Close or a `DEALLOCATE` of `name`.
    pub(super) fn close_skipped(&mut self, name: &str) {
        self.closing_remove(name);
    }

    /// A `DEALLOCATE ALL` or `DISCARD ALL` was written to origin.
    pub(super) fn close_all_sent(&mut self) {
        self.closing_all += 1;
    }

    /// Origin skipped or refused a `DEALLOCATE ALL` or `DISCARD ALL`.
    pub(super) fn close_all_skipped(&mut self) {
        self.closing_all = self.closing_all.saturating_sub(1);
    }

    /// Origin ran a `DEALLOCATE ALL` or `DISCARD ALL`: every named statement
    /// is gone, origin's and the ones only the proxy held. A portal keeps
    /// the statement it runs.
    pub(super) fn statements_close_all(&mut self) {
        self.closing_all = self.closing_all.saturating_sub(1);
        self.foreign.clear();
        let named: SmallVec<[EcoString; 8]> = self
            .names
            .keys()
            .filter(|name| !name.is_empty())
            .cloned()
            .collect();
        for name in named {
            self.statement_close(&name, false);
        }
    }

    /// A `PREPARE name` was written to origin: origin may hold a statement
    /// of that name from now on.
    pub(super) fn prepare_sent(&mut self, name: &EcoString) {
        if !self.foreign.contains(name) {
            self.foreign.push(name.clone());
        }
    }

    fn closing_remove(&mut self, name: &str) {
        if let Some(position) = self.closing.iter().position(|closing| closing == name) {
            self.closing.remove(position);
        }
    }

    /// The statement called `name` was closed: by origin (`origin`), or by
    /// the proxy for a statement origin does not hold. Closing a name
    /// nothing has is not an error.
    pub(super) fn statement_close(&mut self, name: &str, origin: bool) {
        if origin {
            self.origin_close_note(name);
        }
        if let Some(id) = self.names.remove(name) {
            if !name.is_empty() {
                crate::metrics::handles()
                    .conn
                    .prepared_statements
                    .decrement(1.0);
            }
            self.statement_release(id);
        }
    }

    /// Origin closed the statement called `name`.
    fn origin_close_note(&mut self, name: &str) {
        self.closing_remove(name);
        self.foreign.retain(|foreign| foreign != name);
        if name.is_empty() {
            self.origin_unnamed = None;
        }
    }

    /// A Bind made `portal` the portal called `name`. The portal keeps its
    /// statement: a portal still runs after its statement is closed.
    pub(super) fn portal_bind(&mut self, name: EcoString, portal: Portal) {
        if let Some(statement) = self.statement_mut(portal.statement) {
            statement.holds += 1;
        }
        if let Some(previous) = self.portals.insert(name, portal) {
            self.statement_release(previous.statement);
        }
    }

    /// The cache answered the Execute of the portal called `name`.
    pub(super) fn portal_served_locally(&mut self, name: &str) {
        if let Some(portal) = self.portals.get_mut(name) {
            portal.local_only = true;
        }
    }

    /// The cache ran the portal called `name` with a row limit inside a
    /// block, and kept `stored` to answer its later frames.
    pub(super) fn portal_store(&mut self, name: &str, stored: StoredPortal) {
        if let Some(portal) = self.portals.get_mut(name) {
            portal.local_only = true;
            portal.stored = Some(stored);
        }
    }

    /// The cache kept the first rows of the portal called `name`, and
    /// origin is sent its Bind to hold the rest (ADR-077).
    pub(super) fn portal_store_origin(&mut self, name: &str, stored: StoredPortal) {
        if let Some(portal) = self.portals.get_mut(name) {
            portal.local_only = false;
            portal.stored = Some(stored);
        }
    }

    /// Record what origin reported around its Bind of the portal called
    /// `name`. Returns whether the portal's stored rows can now be told
    /// from origin's.
    pub(super) fn portal_origin_read(&mut self, name: &str, read: Option<OriginRead>) -> bool {
        let rest = self
            .portals
            .get_mut(name)
            .and_then(|portal| portal.stored.as_mut()?.origin.as_mut());
        match (rest, read) {
            (Some(rest), Some(read)) => {
                rest.read = Some(read);
                true
            }
            (Some(_) | None, _) => false,
        }
    }

    /// The stored rows of the portal called `name` are known to be the
    /// first rows of origin's.
    pub(super) fn portal_proven(&mut self, name: &str) {
        if let Some(rest) = self
            .portals
            .get_mut(name)
            .and_then(|portal| portal.stored.as_mut()?.origin.as_mut())
        {
            rest.proven = true;
        }
    }

    /// Leave every row of the portal called `name` past `position` to
    /// origin, the client having been sent that many.
    pub(super) fn portal_rest_to_origin(&mut self, name: &str, position: u64) {
        if let Some(stored) = self
            .portals
            .get_mut(name)
            .and_then(|portal| portal.stored.as_mut())
        {
            stored.position = position;
            stored.rows = position;
            stored.snapshot = None;
        }
    }

    /// The portal called `name` was brought onto origin.
    pub(super) fn portal_sent(&mut self, name: &str) {
        if let Some(portal) = self.portals.get_mut(name) {
            portal.local_only = false;
            portal.stored = None;
        }
    }

    pub(super) fn portal_close(&mut self, name: &str) {
        if let Some(portal) = self.portals.remove(name) {
            self.statement_release(portal.statement);
        }
    }

    /// A Sync ended a group outside a transaction block, or a block ended:
    /// every portal is gone.
    pub(super) fn portals_clear(&mut self) {
        if self.portals.is_empty() {
            return;
        }
        let statements: SmallVec<[StatementId; 4]> = self
            .portals
            .drain()
            .map(|(_, portal)| portal.statement)
            .collect();
        for statement in statements {
            self.statement_release(statement);
        }
    }

    /// A Sync of the proxy's own ended origin's transaction outside a block
    /// while the client's group goes on: the portals origin held are gone,
    /// and those only the proxy holds are not.
    pub(super) fn portals_origin_clear(&mut self) {
        let gone: SmallVec<[EcoString; 2]> = self
            .portals
            .iter()
            .filter(|(_, portal)| !portal.local_only)
            .map(|(name, _)| name.clone())
            .collect();
        for name in gone {
            self.portal_close(&name);
        }
    }

    // --- Simple queries ----------------------------------------------------

    /// The client's simple Query was answered, by origin (`origin`) or from
    /// the cache. Either way the client's unnamed statement and portal are
    /// gone, even when the query is refused; origin's own unnamed statement
    /// goes only if origin saw the query.
    pub(super) fn simple_query(&mut self, origin: bool) {
        if let Some(id) = self.names.remove("") {
            self.statement_release(id);
        }
        self.portal_close("");
        if origin {
            self.origin_unnamed_drop(true);
        }
    }

    /// A simple Query of the proxy's own (a probe) was written to origin:
    /// origin's unnamed statement is gone, the client's is not.
    pub(super) fn origin_simple_query(&mut self) {
        self.origin_unnamed_drop(false);
    }

    fn origin_unnamed_drop(&mut self, client: bool) {
        let unnamed = self.origin_unnamed.take();
        if let Some(statement) = unnamed.and_then(|id| self.statement_mut(id)) {
            statement.origin_lose();
        }
        // An unnamed Parse still on the wire ahead of the query is prepared
        // and then dropped.
        let proposed: SmallVec<[StatementId; 2]> = self
            .unanswered
            .iter()
            .copied()
            .chain(self.statement_bound(""))
            .collect();
        for id in proposed {
            if let Some(statement) = self.statement_mut(id) {
                statement.parse_overtake(client);
            }
        }
    }

    // --- Storage -----------------------------------------------------------

    fn statement_release(&mut self, id: StatementId) {
        let Some(slot) = self.slots.get_mut(id.index as usize) else {
            return;
        };
        if slot.generation != id.generation {
            return;
        }
        let Some(statement) = slot.statement.as_mut() else {
            return;
        };
        statement.holds = statement.holds.saturating_sub(1);
        if statement.holds == 0 {
            slot.statement = None;
            slot.generation = slot.generation.wrapping_add(1);
            self.free.push(id.index);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn statement(name: &str, sql: &'static str) -> Statement {
        Statement::new(
            ParsedParseMessage {
                statement_name: name.into(),
                sql: ByteString::from_utf8(Bytes::from_static(sql.as_bytes()))
                    .expect("sql is utf-8"),
                parameter_oids: Vec::new(),
            },
            StatementType::NonSelect,
            StatementEffects::default(),
            Bytes::from_static(sql.as_bytes()),
        )
    }

    fn sql(session: &Session, name: &str) -> Option<String> {
        let id = session.statement_bound(name)?;
        Some(session.statement(id)?.sql.to_string())
    }

    fn state(session: &Session, name: &str) -> Option<StatementState> {
        let id = session.statement_bound(name)?;
        Some(session.statement(id)?.state())
    }

    fn portal(statement: StatementId) -> Portal {
        Portal {
            statement,
            bind_frame: Bytes::new(),
            local_only: false,
            stored: None,
            parameter_values: Vec::new(),
            parameter_formats: Vec::new(),
            result_formats: ResultFormats::Implicit,
        }
    }

    /// A statement prepared on origin under `name`.
    fn prepared(session: &mut Session, name: &str, text: &'static str) -> StatementId {
        let id = session.parse_receive(statement(name, text));
        session.parse_sent(id);
        session.parse_answered(id);
        id
    }

    #[test]
    fn test_named_parse_takes_its_name_when_origin_answers() {
        let mut session = Session::new();
        let id = session.parse_receive(statement("s1", "select 1"));
        assert_eq!(session.statement_bound("s1"), None);
        // A frame behind the Parse already means the proposed statement.
        assert_eq!(session.statement_resolve("s1"), Some(id));
        session.parse_sent(id);
        assert_eq!(
            session.statement(id).map(Statement::state),
            Some(StatementState::Proposed)
        );
        session.parse_answered(id);
        assert_eq!(state(&session, "s1"), Some(StatementState::Present));
        assert_eq!(session.named_count(), 1);
    }

    #[test]
    fn test_named_parse_refused_leaves_the_name_as_it_was() {
        let mut session = Session::new();
        prepared(&mut session, "s1", "select 1");
        let again = session.parse_receive(statement("s1", "select 2"));
        assert!(!session.parse_certain(again));
        session.parse_sent(again);
        session.parse_refused(again);
        assert_eq!(sql(&session, "s1").as_deref(), Some("select 1"));
        assert_eq!(session.statement(again).map(Statement::state), None);
    }

    #[test]
    fn test_unnamed_parse_replaces_the_unnamed_statement() {
        let mut session = Session::new();
        let first = prepared(&mut session, "", "select 1");
        let second = prepared(&mut session, "", "select 2");
        assert_eq!(sql(&session, "").as_deref(), Some("select 2"));
        assert!(session.statement(first).is_none());
        assert_eq!(session.origin_unnamed, Some(second));
        assert_eq!(session.named_count(), 0);
    }

    #[test]
    fn test_unnamed_parse_refused_drops_the_previous_unnamed_statement() {
        let mut session = Session::new();
        prepared(&mut session, "", "select 1");
        let refused = session.parse_receive(statement("", "select missing"));
        session.parse_sent(refused);
        session.parse_refused(refused);
        assert_eq!(session.statement_bound(""), None);
        assert_eq!(session.origin_unnamed, None);
    }

    #[test]
    fn test_parse_skipped_changes_nothing() {
        let mut session = Session::new();
        let held = prepared(&mut session, "", "select 1");
        let skipped = session.parse_receive(statement("", "select 2"));
        session.parse_sent(skipped);
        session.parse_skipped(skipped);
        assert_eq!(sql(&session, "").as_deref(), Some("select 1"));
        assert_eq!(session.origin_unnamed, Some(held));
        assert_eq!(session.statement_resolve(""), Some(held));
    }

    #[test]
    fn test_parse_answered_locally_is_absent_on_origin() {
        let mut session = Session::new();
        let earlier = prepared(&mut session, "", "select 1");
        let local = session.parse_receive(statement("", "select 2"));
        assert!(session.parse_certain(local));
        session.parse_accepted_locally(local);
        assert_eq!(state(&session, ""), Some(StatementState::Absent));
        // Origin still holds the earlier one, which the client cannot reach.
        assert_eq!(session.origin_unnamed, Some(earlier));
        assert!(!session.origin_unnamed_stale());

        // Sent again when needed there, it is origin's unnamed statement.
        session.parse_sent(local);
        assert_eq!(state(&session, ""), Some(StatementState::Proposed));
        session.parse_answered(local);
        assert_eq!(state(&session, ""), Some(StatementState::Present));
        assert_eq!(session.origin_unnamed, Some(local));
    }

    #[test]
    fn test_second_parse_of_a_name_in_flight_is_not_certain() {
        let mut session = Session::new();
        let first = session.parse_receive(statement("s1", "select 1"));
        let second = session.parse_receive(statement("s1", "select 2"));
        assert!(!session.parse_certain(first));
        assert!(!session.parse_certain(second));
        assert_eq!(session.statement_resolve("s1"), Some(second));
    }

    #[test]
    fn test_close_removes_the_name_and_keeps_a_bound_portal_running() {
        let mut session = Session::new();
        let id = prepared(&mut session, "s1", "select 1");
        session.portal_bind("p1".into(), portal(id));
        session.statement_close("s1", true);
        assert_eq!(session.statement_bound("s1"), None);
        assert_eq!(session.named_count(), 0);
        assert!(session.portal_statement("p1").is_some());

        // Closing a name nothing has is not an error.
        session.statement_close("s1", true);
        session.portals_clear();
        assert!(session.statement(id).is_none());
    }

    #[test]
    fn test_origin_clear_keeps_a_portal_only_the_proxy_holds() {
        let mut session = Session::new();
        let id = prepared(&mut session, "s1", "select 1");
        session.portal_bind("p1".into(), portal(id));
        session.portal_bind("p2".into(), portal(id));
        session.portal_served_locally("p2");

        session.portals_origin_clear();
        assert!(session.portal("p1").is_none());
        assert!(session.portal("p2").is_some_and(Portal::proxy_answered));

        // The client's group ending takes the rest.
        session.portals_clear();
        assert!(session.portal("p2").is_none());
    }

    #[test]
    fn test_name_is_in_flight_until_origin_answers() {
        let mut session = Session::new();
        let id = session.parse_receive(statement("s1", "select 1"));
        session.parse_sent(id);
        assert!(session.name_in_flight("s1"));
        assert!(!session.name_in_flight("s2"));
        session.parse_answered(id);
        assert!(!session.names_in_flight());

        session.close_sent(&"s1".into());
        assert!(session.name_in_flight("s1"));
        session.statement_close("s1", true);
        assert!(!session.names_in_flight());

        // A Close origin skipped leaves the statement, and nothing pending.
        let id = prepared(&mut session, "s2", "select 2");
        session.close_sent(&"s2".into());
        session.close_skipped("s2");
        assert!(!session.names_in_flight());
        assert_eq!(session.statement_bound("s2"), Some(id));
    }

    /// `DEALLOCATE ALL` and `DISCARD ALL` close every named statement, the
    /// ones only the proxy holds included, once origin has run them.
    #[test]
    fn test_close_of_every_statement_waits_for_origin() {
        let mut session = Session::new();
        let present = prepared(&mut session, "s1", "select 1");
        let local = session.parse_receive(statement("s2", "select 2"));
        session.parse_accepted_locally(local);
        let unnamed = prepared(&mut session, "", "select 3");

        session.close_all_sent();
        assert!(session.names_in_flight());
        assert!(session.name_in_flight("s1"));
        assert!(session.name_in_flight("never parsed"));
        assert!(!session.name_in_flight(""));
        assert_eq!(session.statement_bound("s1"), Some(present));

        session.statements_close_all();
        assert!(!session.names_in_flight());
        assert_eq!(session.statement_bound("s1"), None);
        assert_eq!(session.statement_bound("s2"), None);
        assert_eq!(session.statement_bound(""), Some(unnamed));
        assert_eq!(session.named_count(), 0);
        assert!(session.statement(present).is_none());
    }

    #[test]
    fn test_close_of_every_statement_origin_refuses_leaves_them() {
        let mut session = Session::new();
        let id = prepared(&mut session, "s1", "select 1");
        session.close_all_sent();
        session.close_all_skipped();
        assert!(!session.names_in_flight());
        assert_eq!(session.statement_bound("s1"), Some(id));
    }

    #[test]
    fn test_portal_keeps_a_statement_closed_with_every_other() {
        let mut session = Session::new();
        let id = prepared(&mut session, "s1", "select 1");
        session.portal_bind("p1".into(), portal(id));
        session.close_all_sent();
        session.statements_close_all();
        assert_eq!(session.statement_bound("s1"), None);
        assert!(session.portal_statement("p1").is_some());
        session.portal_close("p1");
        assert!(session.statement(id).is_none());
    }

    /// A name `PREPARE` may have taken is origin's to answer for, until
    /// origin shows it free: by accepting a Parse of it, or by closing it.
    #[test]
    fn test_name_prepare_took_is_not_certain_until_origin_frees_it() {
        let mut session = Session::new();
        session.prepare_sent(&"s1".into());
        session.prepare_sent(&"s2".into());
        session.prepare_sent(&"s3".into());

        let accepted = session.parse_receive(statement("s1", "select 1"));
        assert!(!session.parse_certain(accepted));
        session.parse_sent(accepted);
        session.parse_answered(accepted);
        session.statement_close("s1", true);
        let again = session.parse_receive(statement("s1", "select 1"));
        assert!(session.parse_certain(again));

        let refused = session.parse_receive(statement("s2", "select 2"));
        session.parse_sent(refused);
        session.parse_refused(refused);
        let again = session.parse_receive(statement("s2", "select 2"));
        assert!(!session.parse_certain(again));
        session.parse_skipped(again);
        session.close_sent(&"s2".into());
        session.statement_close("s2", true);
        let again = session.parse_receive(statement("s2", "select 2"));
        assert!(session.parse_certain(again));

        session.close_all_sent();
        session.statements_close_all();
        let freed = session.parse_receive(statement("s3", "select 3"));
        assert!(session.parse_certain(freed));
    }

    #[test]
    fn test_name_is_in_flight_while_a_parse_the_proxy_sent_is_unanswered() {
        let mut session = Session::new();
        let id = session.parse_receive(statement("s1", "select 1"));
        session.parse_accepted_locally(id);
        assert!(!session.names_in_flight());

        // Skipped behind a failed frame, origin still lacks it.
        session.parse_sent(id);
        assert!(session.name_in_flight("s1"));
        assert!(!session.name_in_flight("s2"));
        session.parse_skipped(id);
        assert!(!session.names_in_flight());
        assert_eq!(state(&session, "s1"), Some(StatementState::Absent));

        session.parse_sent(id);
        assert!(session.name_in_flight("s1"));
        session.parse_refused(id);
        assert!(!session.names_in_flight());

        session.parse_sent(id);
        session.parse_answered(id);
        assert!(!session.names_in_flight());
        assert_eq!(state(&session, "s1"), Some(StatementState::Present));
    }

    #[test]
    fn test_simple_query_drops_the_unnamed_statement_and_portal() {
        let mut session = Session::new();
        let id = prepared(&mut session, "", "select 1");
        let named = prepared(&mut session, "s1", "select 2");
        session.portal_bind("".into(), portal(id));
        session.portal_bind("p1".into(), portal(named));
        session.simple_query(true);
        assert_eq!(session.statement_bound(""), None);
        assert!(session.portal("").is_none());
        assert!(session.portal("p1").is_some());
        assert_eq!(session.origin_unnamed, None);
        assert_eq!(state(&session, "s1"), Some(StatementState::Present));
    }

    /// A simple Query answered from the cache never reaches origin, which
    /// keeps an unnamed statement the client no longer has.
    #[test]
    fn test_simple_query_from_the_cache_leaves_origin_unnamed_stale() {
        let mut session = Session::new();
        prepared(&mut session, "", "select 1");
        session.simple_query(false);
        assert_eq!(session.statement_bound(""), None);
        assert!(session.origin_unnamed_stale());
        session.origin_simple_query();
        assert!(!session.origin_unnamed_stale());
    }

    #[test]
    fn test_probe_leaves_the_unnamed_statement_absent_on_origin() {
        let mut session = Session::new();
        prepared(&mut session, "", "select 1");
        session.origin_simple_query();
        assert_eq!(state(&session, ""), Some(StatementState::Absent));
        assert_eq!(session.origin_unnamed, None);
    }

    /// A probe written behind an unnamed Parse still on the wire: origin
    /// prepares the statement, then the probe drops it.
    #[test]
    fn test_probe_behind_an_unnamed_parse_in_flight() {
        let mut session = Session::new();
        let id = session.parse_receive(statement("", "select 1"));
        session.parse_sent(id);
        session.origin_simple_query();
        session.parse_answered(id);
        assert_eq!(state(&session, ""), Some(StatementState::Absent));
        assert_eq!(session.origin_unnamed, None);
    }

    /// The client's own simple Query behind its unnamed Parse: the statement
    /// is gone for the client too.
    #[test]
    fn test_simple_query_behind_an_unnamed_parse_in_flight() {
        let mut session = Session::new();
        let id = session.parse_receive(statement("", "select 1"));
        session.parse_sent(id);
        session.simple_query(true);
        session.parse_answered(id);
        assert_eq!(session.statement_bound(""), None);
        assert!(session.statement(id).is_none());
        assert_eq!(session.origin_unnamed, None);
    }

    #[test]
    fn test_statement_id_is_not_reused() {
        let mut session = Session::new();
        let first = prepared(&mut session, "s1", "select 1");
        session.statement_close("s1", true);
        let second = prepared(&mut session, "s1", "select 2");
        assert_ne!(first, second);
        assert!(session.statement(first).is_none());
        assert_eq!(sql(&session, "s1").as_deref(), Some("select 2"));
    }
}
