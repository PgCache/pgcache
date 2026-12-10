//! Answering a Parse-only (or Parse + Describe('S')) batch from the
//! per-connection describe cache, without an origin round-trip.

use tokio_util::bytes::Bytes;

use super::ConnectionState;
use super::describe_cache::describe_cache_get;
use super::extended_buffer::ExtendedBuffer;
use crate::cache::messages::PipelineDescribe;
use crate::pg::protocol::session::StatementType;

/// Synth response for a Parse-only batch (no Describe): ParseComplete + RFQ('I').
const PARSE_COMPLETE_RFQ_IDLE: &[u8] = &[b'1', 0, 0, 0, 4, b'Z', 0, 0, 0, 5, b'I'];

impl ConnectionState {
    /// Return the named statement targeted by a Parse-only / Parse+Describe('S')
    /// Sync batch that's eligible for synthesize. `None` if the batch shape,
    /// statement state, or session state disqualifies it.
    ///
    /// In-transaction is excluded because a statement Parsed mid-txn would
    /// resolve against the txn's snapshot. The batch shape is
    /// [`Segment::synth_parse_target`](super::extended_buffer::Segment::synth_parse_target),
    /// with no Execute at all.
    pub(super) fn synth_eligible<'a>(&self, buffer: &'a ExtendedBuffer) -> Option<&'a str> {
        if !buffer.entries.is_empty() || self.in_transaction() {
            return None;
        }
        let stmt_name = buffer.pending.synth_parse_target()?;
        let stmt = self.prepared_statements.get(stmt_name)?;
        matches!(stmt.sql_type, StatementType::Cacheable(_)).then_some(stmt_name)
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
        let Some(stmt_name) = self.synth_eligible(buffer) else {
            return false;
        };
        let Some(stmt) = self.prepared_statements.get_mut(stmt_name) else {
            return false;
        };
        let Some(entry) = describe_cache_get(&mut self.describe_cache, stmt) else {
            return false;
        };
        // A later Bind + Execute of the statement is then typed without an
        // origin round-trip.
        entry.described.statement_apply(stmt);
        let describe_response = entry.describe_response.clone();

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
