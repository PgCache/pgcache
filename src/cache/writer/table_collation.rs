//! Column collations: read from origin and checked against the cache database.

use std::collections::HashMap;

use ecow::EcoString;
use tokio_postgres::Row;
use tracing::warn;

use super::core::WriterCore;
use crate::cache::runtime::collation_probe::sample_sorted_under;
use crate::cache::{CacheError, CacheResult, MapIntoReport, ReportExt};
use crate::catalog::{
    CollationName, ColumnCollation, ColumnMetadata, ColumnStore, TableMetadata, TextOrder,
};
use crate::result::error_chain_format;

impl WriterCore {
    /// A column's collation from the `collation_*` columns of a catalog row:
    /// the one it declares, else the database default.
    pub(super) fn column_collation_read(&self, row: &Row) -> ColumnCollation {
        let (Some(provider), Some(schema), Some(name)) = (
            row.get::<_, Option<&str>>("collation_provider"),
            row.get::<_, Option<&str>>("collation_schema"),
            row.get::<_, Option<&str>>("collation_name"),
        ) else {
            return ColumnCollation::database_default(self.database_text_order);
        };
        let collate: Option<&str> = row.get("collation_collate");
        let deterministic: bool = row.get("collation_deterministic");
        ColumnCollation {
            name: Some(CollationName {
                schema: schema.into(),
                name: name.into(),
            }),
            text_order: TextOrder::of_collation(provider, collate, deterministic),
        }
    }

    /// Refuse a table with a column whose declared collation the cache
    /// database lacks or orders differently from origin: the cache table is
    /// created under it, and a served `ORDER BY` or range reads its order.
    /// The database default was checked at startup.
    pub(super) async fn table_collations_check(&self, metadata: &TableMetadata) -> CacheResult<()> {
        for column in &metadata.columns {
            let Some(collation) = &column.collation.name else {
                continue;
            };
            let known = self.collation_verdicts.borrow().get(collation).copied();
            let verdict = match known {
                Some(verdict) => verdict,
                None => {
                    let verdict = self
                        .collation_verdict(collation, column.collation.text_order)
                        .await?;
                    self.collation_verdicts
                        .borrow_mut()
                        .insert(collation.clone(), verdict);
                    verdict
                }
            };
            if let Some(reason) = verdict {
                return Err(CacheError::CollationUnavailable {
                    schema: metadata.schema.clone(),
                    name: metadata.name.clone(),
                    column: column.name.clone(),
                    collation: format!("{}.{}", collation.schema, collation.name).into(),
                    reason,
                }
                .into());
            }
        }
        Ok(())
    }

    /// Why the cache database cannot stand in for origin under `collation`,
    /// or `None` when it can. A byte-ordered collation only has to exist;
    /// any other has to sort the probe sample as origin does.
    async fn collation_verdict(
        &self,
        collation: &CollationName,
        text_order: TextOrder,
    ) -> CacheResult<Option<&'static str>> {
        // Asked of the catalog first: a failed statement would abort a CDC
        // transaction open on the cache session.
        let present = self
            .db_cache
            .query_opt(
                COLLATION_PRESENT_SQL,
                &[&collation.schema.as_str(), &collation.name.as_str()],
            )
            .await
            .map_into_report::<CacheError>()
            .attach_loc("looking a collation up on the cache database")?
            .is_some();
        if !present {
            return Ok(Some("does not have"));
        }
        if text_order == TextOrder::Bytes {
            return Ok(None);
        }
        let cache_order = sample_sorted_under(&self.db_cache, collation)
            .await
            .attach_loc("sorting the collation sample on the cache database")?;
        let origin_order = sample_sorted_under(&self.db_origin, collation)
            .await
            .attach_loc("sorting the collation sample on origin")?;
        Ok((origin_order != cache_order).then_some("orders differently from origin"))
    }

    /// Fill the collations a Relation message does not carry from the
    /// catalog, so `schema_eq` compares like against like and a collation
    /// changed without the schema-change signal is seen. If the catalog can't
    /// be read, the registered table's collations stand in rather than
    /// failing the stream.
    pub(super) async fn table_metadata_collations_resolve(
        &self,
        metadata: &mut TableMetadata,
    ) -> CacheResult<()> {
        let read = self
            .db_origin
            .query(RELATION_COLLATIONS_SQL, &[&metadata.relation_oid])
            .await
            .map_into_report::<CacheError>();
        let collations: HashMap<EcoString, ColumnCollation> = match read {
            Ok(rows) => rows
                .iter()
                .map(|row| {
                    let name: &str = row.get("column_name");
                    (name.into(), self.column_collation_read(row))
                })
                .collect(),
            Err(e) => {
                let Some(table) = self.cache.tables.get1(&metadata.relation_oid) else {
                    return Err(e);
                };
                warn!(
                    "reading the collations of {}.{} failed, keeping the registered ones: {}",
                    metadata.schema,
                    metadata.name,
                    error_chain_format(e.current_context())
                );
                table
                    .columns
                    .iter()
                    .map(|column| (column.name.clone(), column.collation.clone()))
                    .collect()
            }
        };
        let columns: Vec<ColumnMetadata> = metadata
            .columns
            .iter()
            .map(|column| ColumnMetadata {
                collation: collations
                    .get(&column.name)
                    .cloned()
                    .unwrap_or(ColumnCollation::UNRESOLVED),
                ..column.clone()
            })
            .collect();
        metadata.columns = ColumnStore::new(columns);
        Ok(())
    }
}

/// Each live column's declared collation, for a relation named by oid. The
/// join leaves the `pg_collation` columns NULL for the database default
/// (oid 100) and for a type without a collation, as the table columns
/// query does.
const RELATION_COLLATIONS_SQL: &str = r"
    SELECT
        a.attname AS column_name,
        co.collprovider::text AS collation_provider,
        co.collcollate AS collation_collate,
        co.collisdeterministic AS collation_deterministic,
        con.nspname AS collation_schema,
        co.collname AS collation_name
    FROM pg_attribute a
    LEFT JOIN pg_collation co ON co.oid = a.attcollation AND a.attcollation <> 100
    LEFT JOIN pg_namespace con ON con.oid = co.collnamespace
    WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped";

/// A row when the connected database has collation `$1.$2` for its encoding.
const COLLATION_PRESENT_SQL: &str = r"
    SELECT 1
    FROM pg_collation co
    JOIN pg_namespace n ON n.oid = co.collnamespace
    WHERE n.nspname = $1 AND co.collname = $2
    AND co.collencoding IN (
        -1, (SELECT encoding FROM pg_database WHERE datname = current_database())
    )";
