use std::num::NonZeroUsize;

use lru::LruCache;
use tokio_util::bytes::{BufMut, Bytes, BytesMut};
use tracing::{debug, trace};

use super::ConnectionState;
use super::extended_buffer::AwaitedDescribe;
use crate::oid::TypeOid;
use crate::pg::protocol::{
    ByteString,
    encode::{NO_DATA_MSG, PARSE_COMPLETE_MSG, READY_FOR_QUERY_IDLE_MSG},
    extended::{parse_parameter_description, parse_parse_message},
    session::PreparedStatement,
};

/// Bounded per connection so dynamic-SQL workloads can't grow it unbounded.
pub(super) const DESCRIBE_CACHE_CAPACITY: NonZeroUsize = NonZeroUsize::new(256).unwrap();

/// A given SQL can have different `ParameterDescription` responses depending
/// on the OID hints the client supplied in its `Parse` message, so both go
/// into the key.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub(super) struct DescribeKey {
    pub(super) sql: ByteString,
    pub(super) parameter_oids: Vec<TypeOid>,
}

/// Origin's reply to a Describe('S').
#[derive(Debug, Clone)]
pub(super) struct StatementDescribed {
    pub(super) parameter_description: Bytes,
    /// `None` when origin returned `NoData`.
    pub(super) row_description: Option<Bytes>,
    /// Origin-resolved parameter OIDs, parsed once from `parameter_description`
    /// when the reply arrives (`None` if it didn't parse).
    pub(super) parameter_oids: Option<Vec<TypeOid>>,
}

#[derive(Debug, Clone)]
pub(super) struct DescribeCacheEntry {
    pub(super) described: StatementDescribed,
    /// Pre-assembled ParseComplete + ParameterDescription + (RowDescription |
    /// NoData) + ReadyForQuery('I') — a synth hit serves a refcount clone of
    /// this instead of building the response per hit.
    pub(super) describe_response: Bytes,
}

impl StatementDescribed {
    /// Leave `stmt` as origin's own description of it would: typed
    /// parameters and both descriptions stored.
    pub(super) fn statement_apply(&self, stmt: &mut PreparedStatement) {
        if let Some(oids) = &self.parameter_oids {
            stmt.parameter_oids.clone_from(oids);
        }
        stmt.parameter_description = Some(self.parameter_description.clone());
        stmt.describe_no_data = self.row_description.is_none();
        stmt.row_description.clone_from(&self.row_description);
    }

    fn into_cache_entry(self) -> DescribeCacheEntry {
        let mut describe_response = BytesMut::with_capacity(
            PARSE_COMPLETE_MSG.len()
                + self.parameter_description.len()
                + self
                    .row_description
                    .as_ref()
                    .map_or(NO_DATA_MSG.len(), Bytes::len)
                + READY_FOR_QUERY_IDLE_MSG.len(),
        );
        describe_response.put_slice(PARSE_COMPLETE_MSG);
        describe_response.put_slice(&self.parameter_description);
        match &self.row_description {
            Some(row_description) => describe_response.put_slice(row_description),
            None => describe_response.put_slice(NO_DATA_MSG),
        }
        // RFQ('I') is safe to bake in: the synth path only fires outside a
        // transaction (synth_eligible).
        describe_response.put_slice(READY_FOR_QUERY_IDLE_MSG);
        DescribeCacheEntry {
            described: self,
            describe_response: describe_response.freeze(),
        }
    }
}

/// Origin's description of `stmt`'s SQL under the parameter types its Parse
/// declared, if this connection has received one. Counts a hit or a miss.
pub(super) fn describe_cache_get<'a>(
    cache: &'a mut LruCache<DescribeKey, DescribeCacheEntry>,
    stmt: &PreparedStatement,
) -> Option<&'a DescribeCacheEntry> {
    let key = DescribeKey {
        sql: stmt.sql.clone(),
        parameter_oids: stmt.client_parameter_oids.clone(),
    };
    let entry = cache.get(&key);
    let m = &crate::metrics::handles().conn;
    match entry {
        Some(_) => m.describe_hits.increment(1),
        None => m.describe_misses.increment(1),
    }
    entry
}

/// The describe-cache key of the statement `parse_bytes` parsed.
fn describe_key_parse(parse_bytes: &Bytes) -> Option<DescribeKey> {
    let parsed = parse_parse_message(parse_bytes).ok()?;
    Some(DescribeKey {
        sql: parsed.sql,
        parameter_oids: parsed.parameter_oids,
    })
}

/// Whether `stmt` is the statement `parse_bytes` parsed, not a later Parse
/// under the same name. The awaited reply holds the frame, so its address is
/// not reused while the comparison can be made.
fn statement_parsed_by(stmt: &PreparedStatement, parse_bytes: &Bytes) -> bool {
    stmt.parse_bytes
        .as_ref()
        .is_some_and(|own| own.as_ptr() == parse_bytes.as_ptr() && own.len() == parse_bytes.len())
}

impl ConnectionState {
    /// A ParseComplete for a forwarded Parse: origin now holds the statement.
    pub(super) fn parse_complete_received(&mut self) {
        let Some(awaited) = self.egress.origin_reply_awaited() else {
            return;
        };
        if let Some(statement_name) = awaited.parses.pop_front()
            && let Some(stmt) = self.prepared_statements.get_mut(statement_name.as_str())
        {
            stmt.origin_prepared = true;
            trace!("origin_prepared set for statement '{}'", statement_name);
        }
    }

    /// Hold a ParameterDescription with the Describe('S') it answers, until
    /// the RowDescription or NoData that completes the reply.
    pub(super) fn parameter_description_received(&mut self, data: &[u8]) {
        if let Some(describe) = self
            .egress
            .origin_reply_awaited()
            .and_then(|awaited| awaited.describes.front_mut())
        {
            describe.parameter_description = Some(Bytes::copy_from_slice(data));
        }
    }

    /// The RowDescription (or NoData, `None`) that completes origin's reply to
    /// a Describe('S'): store the reply on the statement it describes and,
    /// for a cacheable one, in the describe cache.
    pub(super) fn statement_description_received(&mut self, row_description: Option<&[u8]>) {
        let Some(awaited) = self.egress.origin_reply_awaited() else {
            return;
        };
        // A portal Describe's reply has no ParameterDescription ahead of it.
        if awaited
            .describes
            .front()
            .is_none_or(|describe| describe.parameter_description.is_none())
        {
            return;
        }
        let Some(describe) = awaited.describes.pop_front() else {
            return;
        };
        let AwaitedDescribe {
            statement_name,
            parse_bytes: Some(parse_bytes),
            cacheable,
            parameter_description: Some(parameter_description),
        } = describe
        else {
            return;
        };
        let described = StatementDescribed {
            parameter_oids: parse_parameter_description(parameter_description.as_ref())
                .ok()
                .map(|parsed| parsed.parameter_oids),
            parameter_description,
            row_description: row_description.map(Bytes::copy_from_slice),
        };

        if let Some(stmt) = self.prepared_statements.get_mut(statement_name.as_str())
            && statement_parsed_by(stmt, &parse_bytes)
        {
            debug!(
                "statement '{}' described with parameter OIDs {:?}",
                statement_name, described.parameter_oids
            );
            described.statement_apply(stmt);
        }
        if cacheable && let Some(key) = describe_key_parse(&parse_bytes) {
            self.describe_cache_put(key, described.into_cache_entry());
        }
    }

    fn describe_cache_put(&mut self, key: DescribeKey, entry: DescribeCacheEntry) {
        let was_at_capacity = self.describe_cache.len() == DESCRIBE_CACHE_CAPACITY.get();
        let replaced = self.describe_cache.put(key, entry).is_some();
        if !replaced && was_at_capacity {
            crate::metrics::handles()
                .conn
                .describe_evictions
                .increment(1);
        }
    }
}
