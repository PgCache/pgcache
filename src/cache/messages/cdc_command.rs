//! Commands for CDC mutations and relation tracking, sent to the writer thread.

use ecow::EcoString;

use crate::catalog::TableMetadata;
use crate::oid::{FunctionOid, Oid};
use crate::pg::Lsn;
use crate::pg::protocol::ByteString;

/// A single column value decoded from a pgoutput tuple (PGC-264).
///
/// `Toasted` is pgoutput's "unchanged TOASTed value" marker: the origin elides
/// the value from UPDATE new-row images when the column didn't change, on the
/// contract that the consumer already holds it. It must never be conflated
/// with `Null` — doing so overwrites cached TOAST values with NULL.
// ByteString (ADR-032 boundary exception): each value is a zero-copy
// refcounted view into its replication frame, so decoding and cloning never
// copy the text. The view pins its frame, which is bounded by the row size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CdcValue {
    Null,
    Text(ByteString),
    Toasted,
}

/// Convert decoded tuple values to the downstream row representation,
/// appending to `row_data` (callers pass a recycled Vec so steady-state
/// conversion allocates nothing) and reporting the column indexes that
/// carried the unchanged-toast marker (`Toasted` maps to `None` in the
/// output). Past the writer's repair step the indexes must be empty or
/// handled — this is the only path from `CdcValue` rows to
/// `Option<ByteString>` rows.
pub(crate) fn cdc_values_convert(
    values: Vec<CdcValue>,
    row_data: &mut Vec<Option<ByteString>>,
) -> Vec<usize> {
    let mut toasted = Vec::new();
    row_data.reserve(values.len());
    for (idx, value) in values.into_iter().enumerate() {
        row_data.push(match value {
            CdcValue::Null => None,
            CdcValue::Text(text) => Some(text),
            CdcValue::Toasted => {
                toasted.push(idx);
                None
            }
        });
    }
    toasted
}

/// Origin relations a DDL command changed, decoded from the event-trigger
/// logical message (`pg::event_trigger`). Every listed OID is as origin
/// reports it; the writer ignores the ones it has no cache table for.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SchemaChange {
    /// `ALTER TABLE` in any form: column changes, partition attach/detach,
    /// RLS flags, owner.
    pub(crate) altered_tables: Vec<Oid>,
    /// `DROP TABLE`, directly or by cascade.
    pub(crate) dropped_tables: Vec<Oid>,
    /// `CREATE TABLE … PARTITION OF`: a new, empty partition. Nothing to
    /// evict, but the parent's partition list must learn of it.
    pub(crate) partitions_created: Vec<PartitionCreated>,
    /// A view was created, replaced, altered or dropped: the write-alias
    /// lists of the cached tables are reloaded (ADR-048).
    pub(crate) views_changed: bool,
    /// `CREATE`, `ALTER` or `DROP POLICY`, as `(schema, table)` of the
    /// policy's table (PGC-113): its queries are evicted and its policies
    /// reloaded.
    pub(crate) policies_changed: Vec<(EcoString, EcoString)>,
    /// Any DDL or drop at all, a `GRANT` or an owner change included: who
    /// may read what may have changed, so the privilege verdicts are
    /// flushed (PGC-463).
    pub(crate) privileges_changed: bool,
    /// A function, procedure or aggregate created, replaced, altered or
    /// dropped, by `pg_proc` oid (PGC-578): the queries calling it are
    /// evicted and the function catalog reloaded.
    pub(crate) functions_changed: Vec<FunctionOid>,
    /// `ALTER EXTENSION` or `ALTER SCHEMA`: functions may have moved or
    /// been renamed with no function object reported, so the catalog is
    /// reloaded and the queries calling a function whose identity changed
    /// are evicted.
    pub(crate) functions_relocated: bool,
    /// `ALTER SCHEMA`, by namespace oid: a rename changes the name every
    /// table in it is cached under, with no table object reported, so the
    /// cached tables origin holds in the schema are evicted.
    pub(crate) schemas_altered: Vec<Oid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PartitionCreated {
    pub(crate) partition: Oid,
    /// The direct parent, itself possibly a partition.
    pub(crate) parent: Oid,
}

impl SchemaChange {
    pub(crate) fn is_empty(&self) -> bool {
        self.altered_tables.is_empty()
            && self.dropped_tables.is_empty()
            && self.partitions_created.is_empty()
            && !self.views_changed
            && self.policies_changed.is_empty()
            && !self.privileges_changed
            && !self.functions_relocated
            && self.functions_changed.is_empty()
            && self.schemas_altered.is_empty()
    }
}

/// Commands for CDC mutations and relation tracking, sent to the writer thread
#[derive(Debug)]
pub(crate) enum CdcCommand {
    /// Source-transaction begin marker. Emitted by the CDC processor for each
    /// pgoutput BEGIN, carrying the source transaction's `xid`. The explicit
    /// delimiter lets the writer enter a frame deterministically (rather than
    /// inferring it from the first mutation), so `FrameState::Idle` genuinely
    /// means "between source transactions".
    Begin { xid: u32 },

    /// Register table metadata from CDC
    TableRegister(TableMetadata),

    /// CDC Insert operation
    Insert {
        relation_oid: Oid,
        row_data: Vec<CdcValue>,
    },

    /// CDC Update operation
    Update {
        relation_oid: Oid,
        key_data: Vec<CdcValue>,
        row_data: Vec<CdcValue>,
    },

    /// CDC Delete operation
    Delete {
        relation_oid: Oid,
        row_data: Vec<CdcValue>,
    },

    /// CDC Truncate operation
    Truncate { relation_oids: Vec<Oid> },

    /// A DDL command on origin, at its position inside the source
    /// transaction (the event-trigger message is transactional).
    SchemaChange(SchemaChange),

    /// Transaction commit marker. Emitted by the CDC processor after all
    /// mutations from a single transaction have been sent. Carries the
    /// `end_lsn` of the commit record. The writer advances its
    /// `last_applied_lsn` watermark when it processes this command —
    /// guaranteeing the watermark is transaction-aligned.
    CommitMark { lsn: Lsn },

    /// Keep-alive marker. Emitted when the CDC processor receives a
    /// PrimaryKeepAlive whose `wal_end` advances past the previously
    /// observed position. Carries `wal_end`. Allows the writer's
    /// `last_received_lsn` watermark to advance during idle periods
    /// (no published-table transactions) so the gauge remains current.
    ///
    /// `answers` is set on a keepalive origin's sender sent in reply to a
    /// request: the highest ticket of the [`KeepaliveExchange`] the request
    /// covered. Such a mark is sent whether or not it advances, for the
    /// writer to publish once it has handled it.
    ///
    /// [`KeepaliveExchange`]: crate::cache::keepalive_exchange::KeepaliveExchange
    KeepAliveMark { lsn: Lsn, answers: Option<u64> },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cdc_values_convert_reports_toasted_indexes() {
        let mut row_data = Vec::new();
        let toasted = cdc_values_convert(
            vec![
                CdcValue::Text("a".into()),
                CdcValue::Toasted,
                CdcValue::Null,
                CdcValue::Toasted,
            ],
            &mut row_data,
        );
        assert_eq!(
            row_data,
            vec![Some("a".into()), None, None, None],
            "Toasted and Null both map to None in the row representation"
        );
        assert_eq!(toasted, vec![1, 3]);
    }

    #[test]
    fn test_cdc_values_convert_no_toast() {
        let mut row_data = Vec::new();
        let toasted = cdc_values_convert(
            vec![CdcValue::Null, CdcValue::Text("b".into())],
            &mut row_data,
        );
        assert_eq!(row_data, vec![None, Some("b".into())]);
        assert!(toasted.is_empty());
    }
}
