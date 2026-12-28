//! Cache-side tables: created from origin metadata, dropped when forgotten.

use postgres_protocol::escape;
use tracing::{debug, error, instrument, warn};

use super::cache_index::index_sql_retarget;
use super::core::WriterCore;
use crate::cache::{CacheError, CacheResult, MapIntoReport};
use crate::catalog::{CatalogTable, TableMetadata};
use crate::oid::Oid;
use crate::result::error_chain_format;

impl WriterCore {
    #[instrument(skip_all)]
    pub(super) async fn cache_table_create(
        &self,
        schema: &str,
        table: &str,
    ) -> CacheResult<TableMetadata> {
        let table = self.query_table_metadata(schema, table).await?;
        self.cache_table_create_from_metadata(&table).await?;
        Ok(table)
    }

    #[instrument(skip_all)]
    pub(super) async fn cache_table_create_from_metadata(
        &self,
        table_metadata: &TableMetadata,
    ) -> CacheResult<()> {
        let ddl = cache_table_ddl_build(table_metadata);
        for sql in [&ddl.create_schema, &ddl.drop_table, &ddl.create_table] {
            self.db_cache
                .execute(sql, &[])
                .await
                .map_into_report::<CacheError>()?;
        }
        self.cache_indexes_create(table_metadata).await;
        self.db_cache
            .execute(&ddl.enable_tracking, &[])
            .await
            .map_into_report::<CacheError>()?;
        Ok(())
    }

    /// Best-effort: an index is a performance optimization, not a
    /// correctness requirement. An expression index may reference a function
    /// absent from the cache DB; let it fail without aborting table caching.
    async fn cache_indexes_create(&self, table_metadata: &TableMetadata) {
        let schema = escape::escape_identifier(&table_metadata.schema);
        let table = escape::escape_identifier(&table_metadata.name);
        for index in &table_metadata.indexes {
            let Some(index_sql) = index_sql_retarget(
                &index.definition,
                index.is_unique,
                &table_metadata.schema,
                &table_metadata.name,
                &table_metadata.primary_key_columns,
            ) else {
                warn!(
                    "skipping index {} on {schema}.{table}: no USING clause in definition",
                    index.name
                );
                continue;
            };
            if let Err(e) = self
                .db_cache
                .execute(&index_sql, &[])
                .await
                .map_into_report::<CacheError>()
            {
                warn!(
                    "creating index {} on {schema}.{table}: {}",
                    index.name,
                    error_chain_format(e.current_context()),
                );
            }
        }
    }

    /// Drop the source-row cache tables for `relation_oids` and remove their
    /// metadata. Dropping the table unlinks its files, returning the disk space
    /// to the cache volume (observed by a later tick's statvfs read, PGC-276).
    ///
    /// Best-effort: logs and continues on DB failures rather than aborting
    /// the eviction path. Oids without metadata are silently skipped.
    #[instrument(skip(self, relation_oids))]
    pub(super) async fn cache_tables_drop(&mut self, relation_oids: &[Oid]) {
        let tables: Vec<CatalogTable> = relation_oids
            .iter()
            .filter_map(|oid| self.cache.tables.remove1(*oid))
            .collect();
        if !tables.is_empty() {
            self.write_targets_publish();
        }
        self.cache_table_objects_drop(&tables).await;
    }

    /// Drop the cache tables of metadata a schema-change signal already
    /// removed from `cache.tables`. One recreated since under the same name
    /// (a registration, or a Relation message) replaced the object on the way
    /// in, so dropping by name now would take the new table with it.
    pub(super) async fn forgotten_tables_drop(&mut self) {
        if self.forgotten_tables.is_empty() {
            return;
        }
        let forgotten = std::mem::take(&mut self.forgotten_tables);
        let orphaned: Vec<CatalogTable> = forgotten
            .into_iter()
            .filter(|table| {
                !self
                    .cache
                    .tables
                    .contains_key2(&(table.schema.as_str(), table.name.as_str()))
            })
            .collect();
        self.cache_table_objects_drop(&orphaned).await;
    }

    async fn cache_table_objects_drop(&mut self, tables: &[CatalogTable]) {
        let quoted: Vec<String> = tables
            .iter()
            .map(|table| {
                format!(
                    "{}.{}",
                    escape::escape_identifier(&table.schema),
                    escape::escape_identifier(&table.name)
                )
            })
            .collect();
        if quoted.is_empty() {
            return;
        }
        let sql = format!("DROP TABLE IF EXISTS {}", quoted.join(", "));
        debug!("dropping {} orphaned cache table(s)", quoted.len());
        if let Err(e) = self
            .db_cache
            .execute(&sql, &[])
            .await
            .map_into_report::<CacheError>()
        {
            error!(
                "dropping orphaned cache tables: {}",
                error_chain_format(e.current_context()),
            );
        }
    }
}

/// The statements that create a source-row cache table: schema, drop of a
/// previous copy, the unlogged table itself, and the generation-tracking
/// trigger enable that runs once its indexes are in place.
struct CacheTableDdl {
    create_schema: String,
    drop_table: String,
    create_table: String,
    enable_tracking: String,
}

fn cache_table_ddl_build(table_metadata: &TableMetadata) -> CacheTableDdl {
    let schema = escape::escape_identifier(&table_metadata.schema);
    let table = escape::escape_identifier(&table_metadata.name);
    let column_defs: Vec<String> = table_metadata
        .columns
        .iter()
        .map(|c| {
            let collate = c.collation.name.as_ref().map_or_else(String::new, |n| {
                format!(
                    " COLLATE {}.{}",
                    escape::escape_identifier(&n.schema),
                    escape::escape_identifier(&n.name)
                )
            });
            format!(
                "    {} {}{collate}",
                escape::escape_identifier(&c.name),
                c.cache_type_name
            )
        })
        .collect();
    let column_defs = column_defs.join(",\n");
    let primary_key = table_metadata
        .primary_key_columns
        .iter()
        .map(|c| escape::escape_identifier(c))
        .collect::<Vec<_>>()
        .join(", ");
    CacheTableDdl {
        create_schema: format!("CREATE SCHEMA IF NOT EXISTS {schema}"),
        drop_table: format!("DROP TABLE IF EXISTS {schema}.{table}"),
        create_table: format!(
            "CREATE UNLOGGED TABLE {schema}.{table} (\n{column_defs},\n\tPRIMARY KEY({primary_key})\n)"
        ),
        enable_tracking: format!(
            "SELECT pgcache_enable_tracking({}::regclass::oid)",
            escape::escape_literal(&format!("{schema}.{table}"))
        ),
    }
}

#[cfg(test)]
mod tests {
    use tokio_postgres::types::Type;

    use super::*;
    use crate::catalog::{
        CollationName, ColumnCollation, ColumnMetadata, ColumnPosition, TextOrder, TypeModifier,
    };
    use crate::oid::TypeOid;

    #[test]
    fn test_cache_table_ddl_build_quotes_and_keys() {
        let column = |name: &str, is_primary_key: bool| ColumnMetadata {
            name: name.into(),
            position: ColumnPosition::from_raw(1),
            type_oid: TypeOid::from_raw(23),
            data_type: Type::INT4,
            type_name: "int4".into(),
            cache_type_name: "int4".into(),
            type_modifier: TypeModifier::NONE,
            is_primary_key,
            collation: ColumnCollation::BYTES,
        };
        let metadata =
            TableMetadata::for_test("Posts", 1, [column("id", true), column("order", false)]);
        let ddl = cache_table_ddl_build(&metadata);
        assert_eq!(ddl.create_schema, "CREATE SCHEMA IF NOT EXISTS \"public\"");
        assert_eq!(ddl.drop_table, "DROP TABLE IF EXISTS \"public\".\"Posts\"");
        assert_eq!(
            ddl.create_table,
            "CREATE UNLOGGED TABLE \"public\".\"Posts\" (\n    \"id\" int4,\n    \"order\" int4,\n\tPRIMARY KEY(\"id\")\n)"
        );
        assert_eq!(
            ddl.enable_tracking,
            "SELECT pgcache_enable_tracking('\"public\".\"Posts\"'::regclass::oid)"
        );
    }

    /// A column that declares a collation is created under it; one on the
    /// database default names none.
    #[test]
    fn test_cache_table_ddl_build_names_declared_collations() {
        let column = |name: &str, collation: ColumnCollation| ColumnMetadata {
            name: name.into(),
            position: ColumnPosition::from_raw(1),
            type_oid: TypeOid::from_raw(25),
            data_type: Type::TEXT,
            type_name: "text".into(),
            cache_type_name: "text".into(),
            type_modifier: TypeModifier::NONE,
            is_primary_key: name == "id",
            collation,
        };
        let declared = ColumnCollation {
            name: Some(CollationName {
                schema: "pg_catalog".into(),
                name: "C".into(),
            }),
            text_order: TextOrder::Bytes,
        };
        let metadata = TableMetadata::for_test(
            "t",
            1,
            [
                column("id", ColumnCollation::LINGUISTIC),
                column("code", declared),
            ],
        );
        assert_eq!(
            cache_table_ddl_build(&metadata).create_table,
            "CREATE UNLOGGED TABLE \"public\".\"t\" (\n    \"id\" text,\n    \"code\" text COLLATE \"pg_catalog\".\"C\",\n\tPRIMARY KEY(\"id\")\n)"
        );
    }
}
