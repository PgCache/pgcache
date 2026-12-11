//! Answering a Parse-only (or Parse + Describe('S')) batch from the
//! per-connection describe cache, without an origin round-trip.

use tokio_util::bytes::Bytes;

use super::ConnectionState;
use super::describe_cache::describe_cache_get;
use super::extended_buffer::ExtendedBuffer;
use super::session::StatementId;
use crate::cache::messages::PipelineDescribe;
use crate::pg::protocol::session::StatementType;

/// ParseComplete.
const PARSE_COMPLETE: &[u8] = &[b'1', 0, 0, 0, 4];
/// ParseComplete + ReadyForQuery('I').
const PARSE_COMPLETE_RFQ_IDLE: &[u8] = &[b'1', 0, 0, 0, 4, b'Z', 0, 0, 0, 5, b'I'];
/// Length of a ReadyForQuery message.
const READY_FOR_QUERY_LEN: usize = 6;

impl ConnectionState {
    /// The statement a Parse-only / Parse+Describe('S') unit proposes, when
    /// the proxy may answer for origin. `None` if the unit's shape, the
    /// statement or the session disqualifies it.
    ///
    /// In-transaction is excluded because a statement Parsed mid-txn would
    /// resolve against the txn's snapshot. The shape is
    /// [`Segment::synth_parse_target`](super::extended_buffer::Segment::synth_parse_target),
    /// with no Execute at all and no frame only origin can answer. The
    /// statement's name is one origin is certain to accept.
    fn local_parse_target(&self, buffer: &ExtendedBuffer) -> Option<StatementId> {
        // The answer ends in the transaction status, which a reply still on
        // its way may change.
        let settled = !self.in_transaction() && self.status_current();
        if !buffer.entries.is_empty() || buffer.forward_only || !settled {
            return None;
        }
        let statement = buffer.pending.synth_parse_target()?;
        let stmt = self.session.statement(statement)?;
        // A Describe in the unit must be of the statement the Parse
        // proposes, and behind it.
        let described = buffer
            .pending
            .describes
            .iter()
            .all(|describe| describe.statement == Some(statement));
        let eligible = described
            && matches!(stmt.sql_type, StatementType::Cacheable(_))
            && self.session.parse_certain(statement);
        eligible.then_some(statement)
    }

    /// Answer a `Parse` (+ `Describe('S')`) unit from the per-connection
    /// describe cache, with a ReadyForQuery when the unit ends in a Sync
    /// (`ready`). Returns `true` when answered: the caller must not forward
    /// to origin. `false` on a miss or an ineligible unit.
    pub(super) fn local_parse_answer(&mut self, buffer: &ExtendedBuffer, ready: bool) -> bool {
        let Some(statement) = self.local_parse_target(buffer) else {
            return false;
        };
        let Some(stmt) = self.session.statement_mut(statement) else {
            return false;
        };
        let Some(entry) = describe_cache_get(&mut self.describe_cache, stmt) else {
            return false;
        };
        // A later Bind + Execute of the statement is then typed without an
        // origin round-trip.
        entry.described.statement_apply(stmt);
        let describe_response = entry.describe_response.clone();
        self.session.parse_accepted_locally(statement);

        let described = matches!(buffer.pending.describe, PipelineDescribe::Statement { .. });
        let out = match (described, ready) {
            (true, true) => describe_response,
            (true, false) => {
                let end = describe_response.len().saturating_sub(READY_FOR_QUERY_LEN);
                describe_response.slice(..end)
            }
            (false, true) => Bytes::from_static(PARSE_COMPLETE_RFQ_IDLE),
            (false, false) => Bytes::from_static(PARSE_COMPLETE),
        };

        // Enqueue as an ordered slot: the egress queue keeps it behind any
        // earlier in-flight origin response so the synth bytes can't jump ahead.
        self.egress.synth_push(out);
        if ready {
            self.session.portals_clear();
        }

        true
    }
}
