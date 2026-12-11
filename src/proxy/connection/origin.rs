//! The connection's side of the origin socket: every write that origin
//! answers goes out here with the exchange that says who its replies are
//! for, and every origin message is routed by that account (see
//! `proxy::exchange`).

use tokio_util::bytes::Bytes;
use tracing::trace;

use super::ConnectionState;
use super::extended_buffer::{OriginFrames, ReplyEffect};
use super::relay::sasl_plus_mechanism_strip;
use crate::pg::protocol::backend::{
    AUTHENTICATION_SASL, PgBackendMessage, PgBackendMessageType, authentication_type,
};
use crate::proxy::egress::SlotId;
use crate::proxy::exchange::{Destination, FramesEnd, OriginMessage};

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
    pub(super) fn origin_stream_write(&mut self, bytes: Bytes) {
        let slot = self.egress.origin_open();
        self.origin_stream_write_into(slot, bytes);
    }

    /// [`Self::origin_stream_write`] with the reply bound for `slot`.
    pub(super) fn origin_stream_write_into(&mut self, slot: SlotId, bytes: Bytes) {
        if !self.exchanges.stream_push(slot) {
            self.egress.origin_seal(slot);
        }
        self.origin_write_buf.push_back(bytes);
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
        let unanswered = expected.is_empty() && end == FramesEnd::Open;
        if slot.is_some() || !unanswered {
            let slot = slot.unwrap_or_else(|| self.egress.origin_open());
            if !self.exchanges.frames_push(expected, end, slot) {
                self.egress.origin_seal(slot);
            }
        }
        self.origin_write_buf.extend(bytes);
    }

    /// Put a Parse of `statement_name` ahead of client frames that use the
    /// statement, when origin neither holds it nor has a Parse of it on the
    /// way. Never for the unnamed statement, which origin keeps only until
    /// the next Parse or simple Query.
    pub(super) fn origin_parse_ensure(&self, frames: &mut OriginFrames, statement_name: &str) {
        if statement_name.is_empty() {
            return;
        }
        let Some(stmt) = self.prepared_statements.get(statement_name) else {
            return;
        };
        if stmt.origin_prepared {
            return;
        }
        let Some(parse) = stmt.parse_bytes.clone() else {
            return;
        };
        if frames
            .effects()
            .any(|effect| effect.prepares(statement_name))
            || self.origin_parse_pending(statement_name)
        {
            return;
        }
        frames.proxy_parse(statement_name.into(), parse);
        crate::metrics::handles()
            .conn
            .lazy_parse_forwarded
            .increment(1);
    }

    /// Whether a Parse of `statement_name` is on its way to origin, or
    /// awaiting origin's answer.
    pub(super) fn origin_parse_pending(&self, statement_name: &str) -> bool {
        self.exchanges
            .effects_pending()
            .any(|effect| effect.prepares(statement_name))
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
            Some(ReplyEffect::StatementPrepared(statement_name)) => {
                self.parse_complete_received(&statement_name);
            }
            Some(ReplyEffect::StatementDescribed(describe)) => {
                let row_description = (msg.message_type == PgBackendMessageType::RowDescription)
                    .then_some(msg.data.as_ref());
                self.statement_description_received(describe, row_description);
            }
            None => {}
        }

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
