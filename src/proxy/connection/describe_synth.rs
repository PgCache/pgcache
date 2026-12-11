//! Answering a Parse-only (or Parse + Describe('S')) batch from the
//! per-connection describe cache, without an origin round-trip.

use tokio_util::bytes::Bytes;

use super::ConnectionState;
use super::describe_cache::describe_cache_get;
use super::extended_buffer::ExtendedBuffer;
use super::session::StatementId;
use crate::cache::messages::PipelineDescribe;
use crate::pg::protocol::session::StatementType;

/// Synth response for a Parse-only batch (no Describe): ParseComplete + RFQ('I').
const PARSE_COMPLETE_RFQ_IDLE: &[u8] = &[b'1', 0, 0, 0, 4, b'Z', 0, 0, 0, 5, b'I'];

impl ConnectionState {
    /// Return the named statement proposed by a Parse-only / Parse+Describe('S')
    /// Sync batch that's eligible for synthesize. `None` if the batch shape,
    /// statement state, or session state disqualifies it.
    ///
    /// In-transaction is excluded because a statement Parsed mid-txn would
    /// resolve against the txn's snapshot. The batch shape is
    /// [`Segment::synth_parse_target`](super::extended_buffer::Segment::synth_parse_target),
    /// with no Execute at all. The statement is a named one — origin's
    /// unnamed slot is one-shot per Sync — under a name origin is certain to
    /// accept.
    pub(super) fn synth_eligible(&self, buffer: &ExtendedBuffer) -> Option<StatementId> {
        if !buffer.entries.is_empty() || self.in_transaction() {
            return None;
        }
        let statement = buffer.pending.synth_parse_target()?;
        let stmt = self.session.statement(statement)?;
        // A Describe in the batch must be of the statement the Parse
        // proposes, and behind it.
        let described = buffer
            .pending
            .describes
            .iter()
            .all(|describe| describe.statement == Some(statement));
        let eligible = described
            && !stmt.name.is_empty()
            && matches!(stmt.sql_type, StatementType::Cacheable(_))
            && self.session.parse_certain(statement);
        eligible.then_some(statement)
    }

    /// Attempt to serve a `Parse+Describe('S')+Sync` (or `Parse+Sync`) batch
    /// from the per-connection describe-response cache. Returns `true` on
    /// hit, in which case the synthesized response was pushed (or deferred)
    /// and the caller must not forward to origin. Returns `false` on miss
    /// or ineligible batch — caller falls through to the normal forward.
    pub(super) fn try_synthesize_parse_describe_response(
        &mut self,
        buffer: &ExtendedBuffer,
    ) -> bool {
        let Some(statement) = self.synth_eligible(buffer) else {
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

        let out = if matches!(buffer.pending.describe, PipelineDescribe::Statement { .. }) {
            describe_response
        } else {
            Bytes::from_static(PARSE_COMPLETE_RFQ_IDLE)
        };

        // Enqueue as an ordered slot: the egress queue keeps it behind any
        // earlier in-flight origin response so the synth bytes can't jump ahead.
        self.egress.synth_push(out);

        true
    }
}
