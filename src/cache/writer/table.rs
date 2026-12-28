use std::collections::HashMap;
use std::sync::Arc;

use ecow::EcoString;
use rootcause::Report;
use tokio_postgres::Row;
use tokio_postgres::types::Type;
use tracing::{info, instrument, warn};

use super::core::WriterCore;
use super::table_catalog::{KeyColumns, ReplicaIdentity};
use crate::cache::messages::PartitionCreated;
use crate::cache::types::WriteTargetMap;
use crate::cache::{CacheError, CacheResult, MapIntoReport};
use crate::catalog::{
    ColumnMetadata, ColumnPosition, ColumnStore, RelationName, TableMetadata, TypeModifier,
    WriteAlias, cache_type_name_resolve,
};
use crate::oid::{Oid, TypeOid};
use crate::result::error_chain_format;

/// What a relation's first column row says of the relation itself.
struct RelationFacts {
    relation_oid: Oid,
    row_security: bool,
}

/// Read the relation-wide facts off its column rows, refusing a relation
/// that cannot be cached: unknown, not a table, or without a primary key.
fn relation_facts_read(rows: &[Row], schema: &str, table: &str) -> CacheResult<RelationFacts> {
    let Some(first) = rows.first() else {
        return Err(CacheError::UnknownTable {
            oid: None,
            name: Some(table.to_owned()),
        }
        .into());
    };
    let relation_oid: Oid = first.get("relation_oid");
    let is_table: bool = first.try_get("is_table").map_into_report::<CacheError>()?;
    if !is_table {
        return Err(CacheError::RelationNotTable { name: table.into() }.into());
    }
    let has_primary_key: bool = first
        .try_get("has_primary_key")
        .map_into_report::<CacheError>()?;
    if !has_primary_key {
        return Err(CacheError::PrimaryKeyMissing {
            schema: schema.into(),
            name: table.into(),
        }
        .into());
    }
    Ok(RelationFacts {
        relation_oid,
        row_security: first.get("row_security"),
    })
}

/// A column's resolved type triple — one resolution shared by both
/// metadata-derivation paths (registration and CDC Relation re-resolve),
/// so `schema_eq` compares like against like (PGC-266).
pub(super) struct ColumnTypeInfo {
    pub(super) data_type: Type,
    pub(super) type_name: EcoString,
    pub(super) cache_type_name: EcoString,
}

impl WriterCore {
    /// Resolve a column type oid: builtin fast path via `Type::from_oid`,
    /// else origin catalog lookup (memoized per connection), then the
    /// cache-side type mapping.
    pub(super) async fn column_type_resolve(
        &self,
        type_oid: TypeOid,
    ) -> CacheResult<ColumnTypeInfo> {
        let data_type = match type_oid.pg_type() {
            Some(t) => t,
            None => self
                .db_origin
                .get_type(type_oid.get())
                .await
                .map_into_report::<CacheError>()?,
        };
        let type_name: EcoString = data_type.name().into();
        let cache_type_name: EcoString = cache_type_name_resolve(&data_type)?.into();
        Ok(ColumnTypeInfo {
            data_type,
            type_name,
            cache_type_name,
        })
    }

    /// Re-resolve origin-only column types (enums, domains, arrays of
    /// such) in CDC-decoded Relation metadata. The decoder is sync with no
    /// origin access and falls back to TEXT for non-builtin oids; without
    /// this pass `schema_eq` sees a phantom schema change on every
    /// Relation message and recreates the cache table (PGC-266).
    ///
    /// Never errors the CDC path: a failed lookup (type dropped
    /// concurrently) or unsupported type keeps the decode-time TEXT
    /// fallback, degrading to the recreate behavior for that table only.
    pub(super) async fn table_metadata_types_resolve(&self, metadata: &mut TableMetadata) {
        if metadata
            .columns
            .iter()
            .all(|c| c.type_oid.pg_type().is_some())
        {
            return;
        }

        let mut columns: Vec<ColumnMetadata> = metadata.columns.iter().cloned().collect();
        for column in &mut columns {
            if column.type_oid.pg_type().is_some() {
                continue;
            }
            match self.column_type_resolve(column.type_oid).await {
                Ok(info) => {
                    column.data_type = info.data_type;
                    column.type_name = info.type_name;
                    column.cache_type_name = info.cache_type_name;
                }
                Err(e) => {
                    warn!(
                        "type resolve failed for oid {} of {}.{}, keeping text fallback: {}",
                        column.type_oid,
                        metadata.schema,
                        metadata.name,
                        error_chain_format(e.current_context())
                    );
                }
            }
        }
        metadata.columns = ColumnStore::new(columns);
    }

    #[instrument(skip_all)]
    pub(super) async fn query_table_metadata(
        &self,
        schema: &str,
        table: &str,
    ) -> CacheResult<TableMetadata> {
        let rows = self.query_table_columns_get(schema, table).await?;
        let RelationFacts {
            relation_oid,
            row_security,
        } = relation_facts_read(&rows, schema, table)?;
        if self.inheritance_children_exist(relation_oid).await? {
            return Err(CacheError::InheritanceParent {
                schema: schema.into(),
                name: table.into(),
            }
            .into());
        }

        let mut columns: Vec<ColumnMetadata> = Vec::with_capacity(rows.len());
        for row in &rows {
            columns.push(self.column_metadata_build(row, table).await?);
        }

        let indexes = self.query_table_indexes_get(relation_oid).await?;
        let identity = self.query_replica_identity_get(relation_oid).await?;
        let primary_key_columns = self
            .table_key_resolve(identity, relation_oid, &mut columns)
            .await?;
        let partitions = self.query_table_partitions_get(relation_oid).await?;
        let ancestors = self.query_table_ancestors_get(relation_oid).await?;
        let write_aliases = self
            .query_write_aliases_get(&[relation_oid])
            .await?
            .remove(&relation_oid)
            .unwrap_or_default();
        // Old tuples are written under the identity of the partition that
        // holds the row, which a partitioned table's own does not set.
        if !self
            .partitions_carry_key(&partitions, &primary_key_columns)
            .await?
        {
            return Err(CacheError::PartitionIdentity {
                schema: schema.into(),
                name: table.into(),
            }
            .into());
        }
        let replica_identity_full =
            identity == ReplicaIdentity::Full && self.partitions_identity_full(&partitions).await?;

        let table_metadata = TableMetadata {
            replica_identity_full,
            row_security,
            name: table.into(),
            schema: schema.into(),
            relation_oid,
            primary_key_columns,
            columns: ColumnStore::new(columns),
            indexes,
            partitions,
            ancestors,
            write_aliases,
        };
        self.table_collations_check(&table_metadata).await?;
        Ok(table_metadata)
    }

    /// The columns old tuples are keyed by: the replica identity's when it
    /// names its own, the primary key's otherwise. Marks them in `columns`.
    async fn table_key_resolve(
        &self,
        identity: ReplicaIdentity,
        relation_oid: Oid,
        columns: &mut [ColumnMetadata],
    ) -> CacheResult<Vec<EcoString>> {
        let primary_key_columns = primary_key_columns_of(columns);
        match self
            .replica_identity_key_get(identity, relation_oid)
            .await?
        {
            Some(key) => {
                key_columns_mark(columns, &key);
                Ok(key)
            }
            None => Ok(primary_key_columns),
        }
    }

    /// One column's metadata from a [`Self::query_table_columns_get`] row.
    async fn column_metadata_build(&self, row: &Row, table: &str) -> CacheResult<ColumnMetadata> {
        let type_oid: TypeOid = row.get("type_oid");
        let type_info = self.column_type_resolve(type_oid).await?;
        let pg_position: i64 = row.get("position");
        let column_name: String = row.get("column_name");
        let position = ColumnPosition::from_attnum(pg_position).ok_or_else(|| {
            Report::from(CacheError::ColumnPositionOutOfRange {
                position: pg_position,
                column_name: column_name.clone(),
                table_name: table.to_owned(),
            })
        })?;
        Ok(ColumnMetadata {
            name: column_name.into(),
            position,
            type_oid,
            data_type: type_info.data_type,
            type_name: type_info.type_name,
            cache_type_name: type_info.cache_type_name,
            type_modifier: TypeModifier::from_raw(row.get("type_modifier")),
            is_primary_key: row.get("is_primary_key"),
            collation: self.column_collation_read(row),
        })
    }

    /// The relations a write can name whose rows are a root's: every
    /// partition below and above it, and the views over any of those, views
    /// over views included (`pg_depend` from a view's rewrite rule to the
    /// relations it reads). Keyed by root; a root with no aliases has no entry.
    #[instrument(skip_all)]
    pub(super) async fn query_write_aliases_get(
        &self,
        roots: &[Oid],
    ) -> CacheResult<HashMap<Oid, Vec<WriteAlias>>> {
        if roots.is_empty() {
            return Ok(HashMap::new());
        }
        let sql = r"
            WITH RECURSIVE down(root, oid) AS (
                SELECT oid, oid FROM unnest($1::oid[]) AS r(oid)
                UNION
                SELECT d.root, i.inhrelid FROM pg_inherits i JOIN down d ON i.inhparent = d.oid
            ), up(root, oid) AS (
                SELECT oid, oid FROM unnest($1::oid[]) AS r(oid)
                UNION
                SELECT u.root, i.inhparent FROM pg_inherits i JOIN up u ON i.inhrelid = u.oid
            ), related(root, oid) AS (
                (SELECT root, oid FROM down UNION SELECT root, oid FROM up)
                UNION
                SELECT v.root, r.ev_class
                  FROM related v
                  JOIN pg_depend d ON d.refclassid = 'pg_class'::regclass AND d.refobjid = v.oid
                  JOIN pg_rewrite r ON d.classid = 'pg_rewrite'::regclass AND r.oid = d.objid
                  JOIN pg_class c ON c.oid = r.ev_class AND c.relkind = 'v'
                 WHERE r.ev_class <> v.oid
            )
            SELECT rel.root::oid, n.nspname, c.relname, c.relkind = 'v' AS is_view
              FROM related rel
              JOIN pg_class c ON c.oid = rel.oid
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE rel.oid <> rel.root
        ";
        let rows = self
            .db_origin
            .query(sql, &[&roots])
            .await
            .map_into_report::<CacheError>()?;
        let mut aliases: HashMap<Oid, Vec<WriteAlias>> = HashMap::new();
        for row in rows {
            let schema: &str = row.get(1);
            let name: &str = row.get(2);
            aliases
                .entry(row.get::<_, Oid>(0))
                .or_default()
                .push(WriteAlias {
                    relation: RelationName {
                        schema: schema.into(),
                        name: name.into(),
                    },
                    is_view: row.get(3),
                });
        }
        Ok(aliases)
    }

    /// Republish the write-target map the read-after-write gate resolves a
    /// forwarded write with (ADR-048, PGC-542). Called after every change to
    /// the cached tables or their alias lists.
    pub(super) fn write_targets_publish(&self) {
        let map = WriteTargetMap::from_tables(self.cache.tables.iter().map(|table| &**table));
        self.state_view.write_targets.store(Arc::new(map));
    }

    /// Reload the alias lists of the cached tables in `roots` from the origin
    /// catalog and republish the map.
    pub(super) async fn write_aliases_reload(&mut self, roots: &[Oid]) -> CacheResult<()> {
        let mut aliases = self.query_write_aliases_get(roots).await?;
        for root in roots {
            let Some(table) = self.cache.tables.get1(root) else {
                continue;
            };
            let write_aliases = aliases.remove(root).unwrap_or_default();
            if table.write_aliases == write_aliases {
                continue;
            }
            let mut table = (**table).clone();
            table.write_aliases = write_aliases;
            self.cache.tables.insert_overwrite(table.into());
        }
        self.write_targets_publish();
        Ok(())
    }

    /// Fill the primary key a Relation message left empty under FULL or
    /// NOTHING (PGC-530) from the catalog, which also catches a key redefined
    /// without the schema-change signal. If the catalog can't be read, the
    /// registered table's key stands in rather than failing the stream.
    pub(super) async fn table_metadata_primary_key_resolve(
        &self,
        metadata: &mut TableMetadata,
    ) -> CacheResult<()> {
        if !metadata.primary_key_columns.is_empty() {
            return Ok(());
        }
        let key = match self
            .query_key_columns_get(KeyColumns::PrimaryKey, metadata.relation_oid)
            .await
        {
            Ok(key) => key,
            Err(e) => {
                let Some(table) = self.cache.tables.get1(&metadata.relation_oid) else {
                    return Err(e);
                };
                warn!(
                    "reading the primary key of {}.{} failed, keeping the registered key: {}",
                    metadata.schema,
                    metadata.name,
                    error_chain_format(e.current_context())
                );
                table.primary_key_columns.clone()
            }
        };
        if key.is_empty() {
            return Ok(());
        }
        let columns: Vec<ColumnMetadata> = metadata
            .columns
            .iter()
            .map(|column| ColumnMetadata {
                is_primary_key: key.contains(&column.name),
                ..column.clone()
            })
            .collect();
        metadata.columns = ColumnStore::new(columns);
        metadata.primary_key_columns = key;
        Ok(())
    }

    /// The cached tables a signal on `relation_oid` lands on: the tables
    /// whose partition tree holds it, and every cached partition under it
    /// (an `ALTER TABLE` on a partitioned root reaches its partitions).
    /// The cached tables origin holds in `namespace_oid`: the ones an `ALTER
    /// SCHEMA` renamed or re-owned, which the signal does not list.
    pub(super) async fn tables_in_namespace(&self, namespace_oid: Oid) -> CacheResult<Vec<Oid>> {
        let cached: Vec<Oid> = self
            .cache
            .tables
            .iter()
            .map(|table| table.relation_oid)
            .collect();
        if cached.is_empty() {
            return Ok(Vec::new());
        }
        let rows = self
            .db_origin
            .query(
                "SELECT oid FROM pg_class WHERE relnamespace = $1 AND oid = ANY($2)",
                &[&namespace_oid, &cached],
            )
            .await
            .map_into_report::<CacheError>()?;
        rows.iter()
            .map(|row| row.try_get(0).map_into_report::<CacheError>())
            .collect()
    }

    pub(super) fn tables_over_relation(&self, relation_oid: Oid) -> Vec<Oid> {
        self.tables_where(|table| {
            table_tree_holds(table, relation_oid) || table.ancestors.contains(&relation_oid)
        })
    }

    fn tables_where(&self, holds: impl Fn(&TableMetadata) -> bool) -> Vec<Oid> {
        self.cache
            .tables
            .iter()
            .filter(|table| holds(table))
            .map(|table| table.relation_oid)
            .collect()
    }

    /// The cached tables whose own partition tree holds `relation_oid`: the
    /// relation itself when cached, and every cached table above it (a
    /// partition's rows are its root's; a cached mid-level partition counts
    /// too).
    fn tables_holding_relation(&self, relation_oid: Oid) -> Vec<Oid> {
        self.tables_where(|table| table_tree_holds(table, relation_oid))
    }

    /// A partition created under a cached table (directly or under one of its
    /// partitions): extend the partition list so a later truncate or drop of
    /// it resolves to the table, and reload the write aliases so a write to it
    /// does. A registration that loaded the catalog after the create already
    /// lists it.
    pub(super) async fn table_partition_add(
        &mut self,
        created: PartitionCreated,
    ) -> CacheResult<()> {
        let owners = self.tables_holding_relation(created.parent);
        for owner in &owners {
            let Some(table) = self.cache.tables.get1(owner) else {
                continue;
            };
            if table.partitions.contains(&created.partition) {
                continue;
            }
            let mut table = (**table).clone();
            table.partitions.push(created.partition);
            self.cache.tables.insert_overwrite(table.into());
        }
        self.stream_relations_publish();
        self.write_aliases_reload(&owners).await
    }
}

fn table_tree_holds(table: &TableMetadata, relation_oid: Oid) -> bool {
    table.relation_oid == relation_oid || table.partitions.contains(&relation_oid)
}

impl WriterCore {
    /// Register table metadata from CDC processing.
    #[instrument(skip_all)]
    pub(super) async fn cache_table_register(
        &mut self,
        mut table_metadata: TableMetadata,
    ) -> CacheResult<()> {
        let relation_oid = table_metadata.relation_oid;

        let table_exists = self.cache.tables.contains_key1(&relation_oid);
        if table_exists {
            if let Some(current_table) = self.cache.tables.get1(&relation_oid)
                && current_table.schema_eq(&table_metadata)
            {
                // Without the schema-change signal a replica identity change
                // arrives only here; the shape and its queries stand.
                if current_table.replica_identity_full != table_metadata.replica_identity_full {
                    let updated = TableMetadata {
                        replica_identity_full: table_metadata.replica_identity_full,
                        ..TableMetadata::clone(current_table)
                    };
                    self.cache.tables.insert_overwrite(updated.into());
                }
                return Ok(());
            }

            info!(
                "Table {} (OID: {}) recreating table, invalidating queries",
                table_metadata.name, relation_oid
            );

            self.cache_table_invalidate(relation_oid).await?;
            // The cache table is about to be recreated with a new shape; discard
            // the relation's pooled staging tables so no population reuses an
            // old-shape one (PGC-293 review).
            self.staging_pool_relation_purge(relation_oid).await;
        }

        // A Relation message carries columns only; the catalog-only facts
        // are read fresh (a stale partition tree would lose a drop signal).
        if table_metadata.indexes.is_empty() {
            table_metadata.indexes = self.query_table_indexes_get(relation_oid).await?;
        }
        table_metadata.partitions = self.query_table_partitions_get(relation_oid).await?;
        table_metadata.ancestors = self.query_table_ancestors_get(relation_oid).await?;
        table_metadata.write_aliases = self
            .query_write_aliases_get(&[relation_oid])
            .await?
            .remove(&relation_oid)
            .unwrap_or_default();

        self.cache_table_create_from_metadata(&table_metadata)
            .await?;

        self.cache.tables.insert_overwrite(table_metadata.into());
        self.write_targets_publish();
        self.stream_relations_publish();

        Ok(())
    }
}

/// The names of the columns marked primary key, in column order.
fn primary_key_columns_of(columns: &[ColumnMetadata]) -> Vec<EcoString> {
    columns
        .iter()
        .filter(|column| column.is_primary_key)
        .map(|column| column.name.clone())
        .collect()
}

/// Marks exactly the columns in `key` as the primary key.
fn key_columns_mark(columns: &mut [ColumnMetadata], key: &[EcoString]) {
    for column in columns {
        column.is_primary_key = key.contains(&column.name);
    }
}
