//! The connection's side of the origin socket: every write that origin
//! answers goes out here with the exchange that says who its replies are
//! for, and every origin message is routed by that account (see
//! `proxy::exchange`).

use tokio_util::bytes::{BufMut, Bytes, BytesMut};
use tracing::trace;

use super::ConnectionState;
use super::extended_buffer::{OriginFrames, PortalBring, PortalNeed, ReplyEffect};
use super::relay::sasl_plus_mechanism_strip;
use super::session::{StatementId, StatementState};
use crate::pg::protocol::backend::{
    AUTHENTICATION_SASL, PgBackendMessage, PgBackendMessageType, TransactionStatus,
    authentication_type,
};
use crate::proxy::egress::SlotId;
use crate::proxy::exchange::{Audience, Destination, FramesEnd, OriginMessage, ProbeKind, Reply};
use crate::proxy::session_settings::SessionSettings;

/// An empty simple Query.
const EMPTY_QUERY_MESSAGE: [u8; 6] = [b'Q', 0, 0, 0, 5, 0];

/// What an origin message is, as far as its routing goes.
fn origin_message_kind(message_type: PgBackendMessageType) -> OriginMessage {
    match message_type {
        PgBackendMessageType::ParseComplete => OriginMessage::ParseComplete,
        PgBackendMessageType::BindComplete => OriginMessage::BindComplete,
        PgBackendMessageType::CloseComplete => OriginMessage::CloseComplete,
        PgBackendMessageType::ParameterDescription => OriginMessage::ParameterDescription,
        PgBackendMessageType::RowDescription | PgBackendMessageType::NoData => {
            OriginMessage::Description
        }
        PgBackendMessageType::CommandComplete
        | PgBackendMessageType::EmptyQueryResponse
        | PgBackendMessageType::PortalSuspended => OriginMessage::ExecuteEnd,
        PgBackendMessageType::ErrorResponse => OriginMessage::Error,
        PgBackendMessageType::ReadyForQuery => OriginMessage::ReadyForQuery,
        PgBackendMessageType::CopyInResponse => OriginMessage::CopyIn,
        PgBackendMessageType::ParameterStatus | PgBackendMessageType::NotificationResponse => {
            OriginMessage::Unsolicited
        }
        PgBackendMessageType::NoticeResponse => OriginMessage::Notice,
        PgBackendMessageType::SslRequestResponse
        | PgBackendMessageType::Authentication
        | PgBackendMessageType::BackendKeyData
        | PgBackendMessageType::NegotiateProtocolVersion
        | PgBackendMessageType::FunctionCallResponse
        | PgBackendMessageType::DataRows
        | PgBackendMessageType::CopyData
        | PgBackendMessageType::CopyDone
        | PgBackendMessageType::CopyOutResponse
        | PgBackendMessageType::CopyBothResponse => OriginMessage::Part,
    }
}

/// The name the proxy prepares a statement under at origin to bind a portal
/// the cache served. The statement's own name may mean something else by
/// then, or nothing.
const PORTAL_STATEMENT_NAME: &str = "_pgcache_portal";

/// An Execute of the portal called `name`, with row limit `max_rows`.
fn execute_frame_build(name: &str, max_rows: i32) -> Bytes {
    let mut frame = BytesMut::with_capacity(name.len() + 10);
    frame.put_u8(b'E');
    frame.put_u32(u32::try_from(name.len() + 9).unwrap_or(u32::MAX));
    frame.put_slice(name.as_bytes());
    frame.put_u8(0);
    frame.put_i32(max_rows);
    frame.freeze()
}

/// A Close of the statement called `name`.
fn statement_close_frame_build(name: &str) -> Bytes {
    let mut frame = BytesMut::with_capacity(name.len() + 7);
    frame.put_u8(b'C');
    frame.put_u32(u32::try_from(name.len() + 6).unwrap_or(u32::MAX));
    frame.put_u8(b'S');
    frame.put_slice(name.as_bytes());
    frame.put_u8(0);
    frame.freeze()
}

/// `frame` with the name after its first `skip` names replaced by `name`: a
/// Parse's statement (`skip` 0), a Bind's statement (`skip` 1).
fn frame_name_replace(frame: &[u8], skip: usize, name: &str) -> Option<Bytes> {
    let (tag, body) = (*frame.first()?, frame.get(5..)?);
    let mut start = 0;
    for _ in 0..skip {
        start += body.get(start..)?.iter().position(|byte| *byte == 0)? + 1;
    }
    let end = start + body.get(start..)?.iter().position(|byte| *byte == 0)?;
    let length = body.len() - (end - start) + name.len() + 4;
    let mut renamed = BytesMut::with_capacity(length + 1);
    renamed.put_u8(tag);
    renamed.put_u32(u32::try_from(length).ok()?);
    renamed.put_slice(body.get(..start)?);
    renamed.put_slice(name.as_bytes());
    renamed.put_slice(body.get(end..)?);
    Some(renamed.freeze())
}

impl ConnectionState {
    /// Write a request origin answers with everything up to its
    /// `ReadyForQuery` (a simple Query, a function call, the startup
    /// handshake), reserving the next client-bound slot for the reply.
    /// Returns whether origin reads the request: it discards one that
    /// arrives while it skips to a Sync.
    pub(super) fn origin_stream_write(&mut self, bytes: Bytes) -> bool {
        let slot = self.egress.origin_open();
        self.origin_stream_write_into(slot, bytes, None)
    }

    /// [`Self::origin_stream_write`] with the reply bound for `slot`, and
    /// `effect` what the request's statement changes once origin completes
    /// it.
    pub(super) fn origin_stream_write_into(
        &mut self,
        slot: SlotId,
        bytes: Bytes,
        effect: Option<ReplyEffect>,
    ) -> bool {
        if let Some(effect) = &effect {
            self.reply_effect_sent(effect);
        }
        let read = self.exchanges.stream_push(slot, effect);
        if !read {
            self.egress.origin_seal(slot);
            self.skipped_effects_apply();
        }
        self.request_end_check();
        self.origin_write_buf.push_back(bytes);
        read
    }

    /// A request whose reply carries `effect` was written to origin.
    fn reply_effect_sent(&mut self, effect: &ReplyEffect) {
        match effect {
            ReplyEffect::Prepared(statement) => self.session.parse_sent(*statement),
            ReplyEffect::Closed(name) => self.session.close_sent(name),
            ReplyEffect::ClosedAll => self.session.close_all_sent(),
            ReplyEffect::Described(_) => {}
        }
    }

    /// Origin skipped or refused the request this effect waited on.
    fn reply_effect_void(&mut self, effect: ReplyEffect, refused: bool) {
        match effect {
            ReplyEffect::Prepared(statement) if refused => self.session.parse_refused(statement),
            ReplyEffect::Prepared(statement) => self.session.parse_skipped(statement),
            ReplyEffect::Closed(name) => self.session.close_skipped(&name),
            ReplyEffect::ClosedAll => self.session.close_all_skipped(),
            ReplyEffect::Described(_) => {}
        }
    }

    /// Write extended-protocol frames, their replies bound for `slot` or
    /// else for the next client-bound slot.
    pub(super) fn origin_frames_write(&mut self, frames: OriginFrames, slot: Option<SlotId>) {
        let OriginFrames {
            bytes,
            expected,
            end,
            ..
        } = frames;
        for effect in expected.iter().filter_map(|reply| reply.effect.as_ref()) {
            self.reply_effect_sent(effect);
        }
        let unanswered = expected.is_empty() && end == FramesEnd::Open;
        if slot.is_some() || !unanswered {
            let slot = slot.unwrap_or_else(|| self.egress.origin_open());
            if !self.exchanges.frames_push(expected, end, slot) {
                self.egress.origin_seal(slot);
            }
            self.skipped_effects_apply();
            self.request_end_check();
        }
        self.origin_write_buf.extend(bytes);
    }

    /// Have origin drop an unnamed statement the client's session no longer
    /// has (a simple Query answered from the cache dropped it), so origin
    /// refuses a Bind of it as the client expects. An empty simple Query
    /// does it, which only fits between groups.
    pub(super) fn origin_unnamed_release(&mut self) {
        if self.session.origin_unnamed_stale() && self.exchanges.at_rest() {
            self.probe_send(
                ProbeKind::UnnamedRelease,
                Bytes::from_static(EMPTY_QUERY_MESSAGE.as_slice()),
            );
        }
    }

    /// Origin skipped these frames on its way to a Sync: nothing they asked
    /// for happened.
    fn skipped_effects_apply(&mut self) {
        for effect in self.exchanges.skipped_take() {
            self.reply_effect_void(effect, false);
        }
    }

    /// Whether `statement` exists and origin does not hold it.
    pub(super) fn origin_statement_lacked(&self, statement: StatementId) -> bool {
        self.session
            .statement(statement)
            .is_some_and(|stmt| stmt.state() == StatementState::Absent)
    }

    /// Put the Parse of `statement` ahead of client frames that use it, when
    /// the statement exists and origin does not hold it: named and unnamed
    /// alike.
    pub(super) fn origin_statement_ensure(
        &mut self,
        frames: &mut OriginFrames,
        statement: StatementId,
    ) {
        let Some(stmt) = self.session.statement(statement) else {
            return;
        };
        if stmt.state() != StatementState::Absent {
            return;
        }
        frames.proxy_parse(statement, stmt.parse_frame.clone());
        self.session.parse_sent(statement);
        crate::metrics::handles()
            .conn
            .lazy_parse_forwarded
            .increment(1);
    }

    /// What brings the portal called `name` onto origin, when the cache ran
    /// it and origin never saw its Bind, or puts origin's own where the
    /// client has read to, when the cache answered its first rows.
    pub(super) fn portal_bring(&self, name: &str) -> Option<PortalBring> {
        let (portal, statement) = self
            .session
            .portal_statement(name)
            .filter(|(portal, _)| portal.proxy_answered())?;
        // A stored portal is part read: origin's runs past what the client
        // has. A row limit of 0 would run all of it, so one nothing was
        // read of is not run at all.
        let execute_max_rows = match &portal.stored {
            None => Some(0),
            Some(stored) if stored.position == 0 => None,
            Some(stored) => Some(i32::try_from(stored.position).unwrap_or(i32::MAX)),
        };
        // One only the proxy holds is bound now, on a newer snapshot than
        // the stored rows came from.
        let make = if portal.local_only {
            Some((
                frame_name_replace(&statement.parse_frame, 0, PORTAL_STATEMENT_NAME)?,
                frame_name_replace(&portal.bind_frame, 1, PORTAL_STATEMENT_NAME)?,
            ))
        } else {
            None
        };
        Some(PortalBring {
            make,
            execute_max_rows,
            read_past: None,
        })
    }

    /// As [`portal_bring`](Self::portal_bring), for an Execute: one that
    /// brings a portal origin holds reads past the rows the cache kept.
    pub(super) fn portal_bring_read(&self, name: &str) -> Option<PortalBring> {
        let mut bring = self.portal_bring(name)?;
        bring.read_past = self
            .session
            .portal_stored(name)
            .and_then(|stored| Some(stored.origin.as_ref()?.query));
        Some(bring)
    }

    /// Bring a portal the cache ran onto origin ahead of client frames that
    /// use it: bind it there and run it as far as the client had read it
    /// when it sent the frame that uses it.
    pub(super) fn origin_portal_ensure(&mut self, frames: &mut OriginFrames, need: PortalNeed) {
        let Some(bring) = need.bring else {
            return;
        };
        // A Bind that failed on an earlier connection use leaves the name.
        let close = statement_close_frame_build(PORTAL_STATEMENT_NAME);
        let made = bring.make.is_some();
        if let Some((parse, bind)) = bring.make {
            frames.proxy_frame(Reply::CloseComplete, close.clone());
            frames.proxy_frame(Reply::ParseComplete, parse);
            frames.proxy_frame(Reply::BindComplete, bind);
        }
        if let Some(max_rows) = bring.execute_max_rows {
            frames.proxy_frame(
                Reply::ExecuteResult,
                execute_frame_build(&need.name, max_rows),
            );
        }
        if made {
            frames.proxy_frame(Reply::CloseComplete, close);
        }
        // In a failed block origin refuses the bring, and the portal stays
        // the proxy's for a rollback to a savepoint to bring back.
        if self.transaction_status != TransactionStatus::Failed {
            self.session.portal_sent(&need.name);
            if !made {
                crate::metrics::handles()
                    .cache
                    .portal_snapshot_handovers
                    .increment(1);
            }
            if let Some(query) = bring.read_past {
                self.dispatch_handle.growth_vote(query);
            }
        }
    }

    /// Handle a message from the origin database (backend): apply what it
    /// completes, and hand it to whoever asked for it.
    pub(super) fn handle_origin_message(&mut self, mut msg: PgBackendMessage) {
        trace!("net: origin→proxy {:?}", msg.message_type);

        if msg.message_type == PgBackendMessageType::ParameterDescription {
            self.parameter_description_received(&msg.data);
        }
        if msg.message_type == PgBackendMessageType::CommandComplete {
            self.block_snapshot.command_complete_apply(&msg.data);
        }
        let routed = self
            .exchanges
            .reply_route(origin_message_kind(msg.message_type));
        match routed.effect {
            Some(ReplyEffect::Prepared(statement)) => {
                self.session.parse_answered(statement);
            }
            Some(ReplyEffect::Closed(name)) => self.session.statement_close(&name, true),
            Some(ReplyEffect::ClosedAll) => self.session.statements_close_all(),
            Some(ReplyEffect::Described(describe)) => {
                let row_description = (msg.message_type == PgBackendMessageType::RowDescription)
                    .then_some(msg.data.as_ref());
                self.statement_description_received(describe, row_description);
            }
            None => {}
        }
        if let Some(refused) = routed.refused {
            self.reply_effect_void(refused, true);
        }
        self.skipped_effects_apply();
        if routed.group_failed {
            self.extended.group_failed = true;
        }
        // Outside a block an error rolls back every statement of its
        // request. A probe's request holds none of the client's.
        if msg.message_type == PgBackendMessageType::ErrorResponse
            && routed.to != Destination::Probe
        {
            self.session_settings_update(SessionSettings::stated_values_revoke);
        }

        let request_answered = match routed.to {
            Destination::Probe => {
                self.probe_message_handle(&msg);
                false
            }
            Destination::Proxy => {
                trace!("net: origin reply swallowed {:?}", msg.message_type);
                // The ReadyForQuery of the proxy's own Sync still says where
                // the transaction stands, and may be the one a probe waits on.
                let ready = msg.message_type == PgBackendMessageType::ReadyForQuery;
                if ready {
                    self.ready_for_query_handle(&msg.data, Audience::Proxy);
                }
                ready
            }
            Destination::Client(slot) => self.origin_message_relay(slot, &mut msg),
            // Nothing asked for it (a notification on an idle socket, a
            // setting reported while a probe runs): it is the client's, in a
            // slot of its own.
            Destination::Unowned => {
                let slot = self.egress.origin_open();
                let ready = self.origin_message_relay(slot, &mut msg);
                self.egress.origin_seal(slot);
                ready
            }
        };
        for slot in routed.finished {
            self.egress.origin_seal(slot);
        }
        if request_answered {
            // Re-sync unknown session state (search_path on pre-PG18, the
            // isolation default) and bound pending writes (ADR-048).
            self.probes_inject();
        }
    }

    /// Relay an origin message into `slot`, tracking what it tells the
    /// connection on the way. Returns whether it was a `ReadyForQuery`.
    #[expect(clippy::wildcard_enum_match_arm)]
    fn origin_message_relay(&mut self, slot: SlotId, msg: &mut PgBackendMessage) -> bool {
        match msg.message_type {
            PgBackendMessageType::ParameterStatus => self.parameter_status_handle(&msg.data),
            PgBackendMessageType::Authentication => {
                if authentication_type(&msg.data).is_some_and(|v| v == AUTHENTICATION_SASL) {
                    sasl_plus_mechanism_strip(&mut msg.data);
                }
            }
            PgBackendMessageType::ReadyForQuery => {
                self.ready_for_query_handle(&msg.data, Audience::Client);
            }
            _ => {}
        }
        trace!(
            "net: origin→client {:?} ({} bytes)",
            msg.message_type,
            msg.data.len()
        );
        self.egress
            .origin_append(slot, std::mem::take(&mut msg.data).freeze());
        msg.message_type == PgBackendMessageType::ReadyForQuery
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_frame_name_replace_renames_a_statement() {
        let parse = b"P\x00\x00\x00\x12s1\x00select 1\x00\x00\x00";
        let renamed = frame_name_replace(parse, 0, "other").expect("rename the Parse");
        assert_eq!(
            &renamed[..],
            b"P\x00\x00\x00\x15other\x00select 1\x00\x00\x00"
        );

        let bind = b"B\x00\x00\x00\x0ep1\x00\x00\x00\x00\x00\x00\x00\x00";
        let renamed = frame_name_replace(bind, 1, "other").expect("rename the Bind");
        assert_eq!(
            &renamed[..],
            b"B\x00\x00\x00\x13p1\x00other\x00\x00\x00\x00\x00\x00\x00"
        );

        assert!(frame_name_replace(b"B\x00\x00\x00\x06p1", 1, "other").is_none());
    }
}
