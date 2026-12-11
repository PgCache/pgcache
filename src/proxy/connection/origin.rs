//! The connection's side of the origin socket: every write that origin
//! answers goes out here with the exchange that says who its replies are
//! for, and every origin message is routed by that account (see
//! `proxy::exchange`).

use tokio_util::bytes::Bytes;
use tracing::trace;

use super::ConnectionState;
use super::extended_buffer::{OriginFrames, ReplyEffect};
use super::relay::sasl_plus_mechanism_strip;
use super::session::{StatementId, StatementState};
use crate::pg::protocol::backend::{
    AUTHENTICATION_SASL, PgBackendMessage, PgBackendMessageType, authentication_type,
};
use crate::proxy::egress::SlotId;
use crate::proxy::exchange::{Destination, FramesEnd, OriginMessage, ProbeKind};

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

impl ConnectionState {
    /// Write a request origin answers with everything up to its
    /// `ReadyForQuery` (a simple Query, a function call, the startup
    /// handshake), reserving the next client-bound slot for the reply.
    /// Returns whether origin reads the request: it discards one that
    /// arrives while it skips to a Sync.
    pub(super) fn origin_stream_write(&mut self, bytes: Bytes) -> bool {
        let slot = self.egress.origin_open();
        self.origin_stream_write_into(slot, bytes)
    }

    /// [`Self::origin_stream_write`] with the reply bound for `slot`.
    pub(super) fn origin_stream_write_into(&mut self, slot: SlotId, bytes: Bytes) -> bool {
        let read = self.exchanges.stream_push(slot);
        if !read {
            self.egress.origin_seal(slot);
        }
        self.origin_write_buf.push_back(bytes);
        read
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
        for reply in &expected {
            if let Some(ReplyEffect::Prepared(statement)) = &reply.effect {
                self.session.parse_sent(*statement);
            }
        }
        let unanswered = expected.is_empty() && end == FramesEnd::Open;
        if slot.is_some() || !unanswered {
            let slot = slot.unwrap_or_else(|| self.egress.origin_open());
            if !self.exchanges.frames_push(expected, end, slot) {
                self.egress.origin_seal(slot);
            }
            self.skipped_effects_apply();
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
            match effect {
                ReplyEffect::Prepared(statement) => self.session.parse_skipped(statement),
                ReplyEffect::Described(_) | ReplyEffect::Closed(_) => {}
            }
        }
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

    /// Handle a message from the origin database (backend): apply what it
    /// completes, and hand it to whoever asked for it.
    pub(super) fn handle_origin_message(&mut self, mut msg: PgBackendMessage) {
        trace!("net: origin→proxy {:?}", msg.message_type);

        if msg.message_type == PgBackendMessageType::ParameterDescription {
            self.parameter_description_received(&msg.data);
        }
        let routed = self
            .exchanges
            .reply_route(origin_message_kind(msg.message_type));
        match routed.effect {
            Some(ReplyEffect::Prepared(statement)) => {
                self.session.parse_answered(statement);
            }
            Some(ReplyEffect::Closed(name)) => self.session.statement_close(&name, true),
            Some(ReplyEffect::Described(describe)) => {
                let row_description = (msg.message_type == PgBackendMessageType::RowDescription)
                    .then_some(msg.data.as_ref());
                self.statement_description_received(describe, row_description);
            }
            None => {}
        }
        if let Some(ReplyEffect::Prepared(statement)) = routed.refused {
            self.session.parse_refused(statement);
        }
        self.skipped_effects_apply();

        let client_ready = match routed.to {
            Destination::Probe => {
                self.probe_message_handle(&msg);
                false
            }
            Destination::Proxy => {
                trace!("net: origin reply swallowed {:?}", msg.message_type);
                false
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
        if client_ready {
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
            PgBackendMessageType::ReadyForQuery => self.ready_for_query_handle(&msg.data),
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
