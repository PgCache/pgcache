//! Origin catalog reads for a table being registered or re-read.

use std::sync::Arc;

use ecow::EcoString;
use tokio_postgres::Row;
use tracing::instrument;

use super::core::WriterCore;
use crate::cache::{CacheError, CacheResult, MapIntoReport};
use crate::catalog::IndexMetadata;
use crate::oid::Oid;

impl WriterCore {
    /// The key the cache keys on under REPLICA IDENTITY USING INDEX: a CDC
    /// key tuple carries only the identity's columns, unique and NOT NULL by
    /// rule (PGC-531). `None` under any other identity, or an index the
    /// catalog no longer has.
    pub(super) async fn replica_identity_key_get(
        &self,
        identity: ReplicaIdentity,
        relation_oid: Oid,
    ) -> CacheResult<Option<Vec<EcoString>>> {
        if identity != ReplicaIdentity::Index {
            return Ok(None);
        }
        let key = self
            .query_key_columns_get(KeyColumns::ReplicaIdentityIndex, relation_oid)
            .await?;
        Ok((!key.is_empty()).then_some(key))
    }

    #[instrument(skip_all)]
    pub(super) async fn query_table_columns_get(
        &self,
        schema: &str,
        table: &str,
    ) -> CacheResult<Vec<Row>> {
        self.db_origin
            .query(TABLE_COLUMNS_SQL, &[&table, &schema])
            .await
            .map_into_report::<CacheError>()
    }

    /// Find one child partition of a partitioned table, if any.
    /// Returns None for regular tables or partitioned tables with no children.
    #[instrument(skip_all)]
    pub(super) async fn partition_child_find(&self, relation_oid: Oid) -> CacheResult<Option<Oid>> {
        let sql = r"
            SELECT inhrelid::oid
            FROM pg_inherits
            WHERE inhparent = $1
            LIMIT 1
        ";

        let row = self
            .db_origin
            .query_opt(sql, &[&relation_oid])
            .await
            .map_into_report::<CacheError>()?;

        Ok(row.map(|r| r.get::<_, Oid>(0)))
    }

    /// Every descendant partition of the relation, in no particular order.
    pub(super) async fn query_table_partitions_get(
        &self,
        relation_oid: Oid,
    ) -> CacheResult<Vec<Oid>> {
        self.query_inherits_closure_get(InheritsDirection::Descendants, relation_oid)
            .await
    }

    /// Every ancestor of the relation, in no particular order.
    pub(super) async fn query_table_ancestors_get(
        &self,
        relation_oid: Oid,
    ) -> CacheResult<Vec<Oid>> {
        self.query_inherits_closure_get(InheritsDirection::Ancestors, relation_oid)
            .await
    }

    #[instrument(skip_all)]
    async fn query_inherits_closure_get(
        &self,
        direction: InheritsDirection,
        relation_oid: Oid,
    ) -> CacheResult<Vec<Oid>> {
        let rows = self
            .db_origin
            .query(direction.closure_sql(), &[&relation_oid])
            .await
            .map_into_report::<CacheError>()?;
        Ok(rows.iter().map(|row| row.get::<_, Oid>(0)).collect())
    }

    /// Whether the relation has children that are not partitions: plain
    /// table inheritance.
    #[instrument(skip_all)]
    pub(super) async fn inheritance_children_exist(&self, relation_oid: Oid) -> CacheResult<bool> {
        let row = self
            .db_origin
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_inherits i \
                 JOIN pg_class c ON c.oid = i.inhrelid \
                 WHERE i.inhparent = $1 AND NOT c.relispartition)",
                &[&relation_oid],
            )
            .await
            .map_into_report::<CacheError>()?;
        Ok(row.get(0))
    }

    /// Whether every partition that holds rows writes old tuples carrying
    /// `key`: REPLICA IDENTITY FULL, or an identity (the primary key by
    /// default, or the index named) whose columns include it.
    #[instrument(skip_all)]
    pub(super) async fn partitions_carry_key(
        &self,
        partitions: &[Oid],
        key: &[EcoString],
    ) -> CacheResult<bool> {
        if partitions.is_empty() {
            return Ok(true);
        }
        let key: Vec<&str> = key.iter().map(EcoString::as_str).collect();
        let row = self
            .db_origin
            .query_one(
                "SELECT NOT EXISTS ( \
                     SELECT 1 FROM pg_class c \
                     WHERE c.oid = ANY($1) AND c.relkind <> 'p' AND c.relreplident <> 'f' \
                       AND NOT $2::text[] <@ coalesce(( \
                           SELECT array_agg(a.attname::text) \
                           FROM pg_index i \
                           JOIN pg_attribute a \
                             ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
                           WHERE i.indrelid = c.oid \
                             AND ((c.relreplident = 'd' AND i.indisprimary) \
                               OR (c.relreplident = 'i' AND i.indisreplident))), '{}'))",
                &[&partitions, &key],
            )
            .await
            .map_into_report::<CacheError>()?;
        Ok(row.get(0))
    }

    /// Whether every partition that holds rows is REPLICA IDENTITY FULL.
    #[instrument(skip_all)]
    pub(super) async fn partitions_identity_full(&self, partitions: &[Oid]) -> CacheResult<bool> {
        if partitions.is_empty() {
            return Ok(true);
        }
        let row = self
            .db_origin
            .query_one(
                "SELECT coalesce(bool_and(relreplident = 'f'), true) FROM pg_class \
                 WHERE oid = ANY($1) AND relkind <> 'p'",
                &[&partitions],
            )
            .await
            .map_into_report::<CacheError>()?;
        Ok(row.get(0))
    }

    /// The parents of an inheritance child, as origin holds them now. Empty
    /// for a partition, a table with no parent, and a relation dropped since.
    #[instrument(skip_all)]
    pub(super) async fn inheritance_parents_get(&self, relation_oid: Oid) -> CacheResult<Vec<Oid>> {
        let rows = self
            .db_origin
            .query(
                "SELECT i.inhparent FROM pg_inherits i \
                 JOIN pg_class c ON c.oid = i.inhrelid \
                 WHERE i.inhrelid = $1 AND NOT c.relispartition",
                &[&relation_oid],
            )
            .await
            .map_into_report::<CacheError>()?;
        Ok(rows.iter().map(|row| row.get::<_, Oid>(0)).collect())
    }

    /// A key's columns in column order; empty when the relation has none.
    pub(super) async fn query_key_columns_get(
        &self,
        key: KeyColumns,
        relation_oid: Oid,
    ) -> CacheResult<Vec<EcoString>> {
        let rows = self
            .db_origin
            .query(key.columns_sql(), &[&relation_oid])
            .await
            .map_into_report::<CacheError>()?;
        rows.iter()
            .map(|row| {
                row.try_get::<_, &str>(0)
                    .map(EcoString::from)
                    .map_into_report::<CacheError>()
            })
            .collect()
    }

    #[instrument(skip_all)]
    /// The origin relation's REPLICA IDENTITY (`pg_class.relreplident`).
    /// Absent rows (dropped mid-registration) read as DEFAULT — the
    /// conservative old-image ladder then applies.
    pub(super) async fn query_replica_identity_get(
        &self,
        relation_oid: Oid,
    ) -> CacheResult<ReplicaIdentity> {
        let rows = self
            .db_origin
            .query(
                "SELECT relreplident::text AS identity FROM pg_class WHERE oid = $1",
                &[&relation_oid],
            )
            .await
            .map_into_report::<CacheError>()?;
        let identity = match rows.first() {
            Some(row) => row
                .try_get::<_, &str>("identity")
                .map_into_report::<CacheError>()?,
            None => "d",
        };
        Ok(match identity {
            "f" => ReplicaIdentity::Full,
            "i" => ReplicaIdentity::Index,
            "n" => ReplicaIdentity::Nothing,
            _ => ReplicaIdentity::Default,
        })
    }

    /// Whether `pg_class.relrowsecurity` is set on the origin relation. An
    /// absent row (dropped mid-stream) reads as not secured.
    pub(super) async fn query_row_security_get(&self, relation_oid: Oid) -> CacheResult<bool> {
        let rows = self
            .db_origin
            .query(
                "SELECT relrowsecurity FROM pg_class WHERE oid = $1",
                &[&relation_oid],
            )
            .await
            .map_into_report::<CacheError>()?;
        rows.first()
            .map(|row| row.try_get(0).map_into_report::<CacheError>())
            .unwrap_or(Ok(false))
    }

    pub(super) async fn query_table_indexes_get(
        &self,
        relation_oid: Oid,
    ) -> CacheResult<Vec<IndexMetadata>> {
        // For partitioned tables, query indexes from a child partition.
        // Falls back to parent (works for regular tables and partitioned tables with no children).
        let child_oid = self.partition_child_find(relation_oid).await?;
        let target_oid = child_oid.unwrap_or(relation_oid);

        let sql = r"
            SELECT
                i.relname AS index_name,
                ix.indisunique AS is_unique,
                pg_get_indexdef(ix.indexrelid) AS definition
            FROM pg_index ix
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_class t ON t.oid = ix.indrelid
            WHERE t.oid = $1
              AND NOT ix.indisprimary
            ORDER BY i.relname;
        ";

        let rows = self
            .db_origin
            .query(sql, &[&target_oid])
            .await
            .map_into_report::<CacheError>()?;

        let indexes = rows
            .iter()
            .map(|row| IndexMetadata {
                name: row.get::<_, String>("index_name").into(),
                is_unique: row.get("is_unique"),
                definition: row.get::<_, String>("definition").into(),
            })
            .collect();

        Ok(indexes)
    }

    /// The schema an unqualified table name resolves to under `search_path`:
    /// that of the first relation of that name on the path, which is the one
    /// origin reads, when it is a table. Memoized per (path, name) in
    /// `schema_resolutions` until origin's next DDL.
    #[instrument(skip_all)]
    pub(super) async fn schema_for_table_find(
        &mut self,
        table_name: &str,
        search_path: &Arc<[EcoString]>,
    ) -> CacheResult<EcoString> {
        if let Some(schema) = self
            .schema_resolutions
            .get(search_path.as_ref())
            .and_then(|by_name| by_name.get(table_name))
        {
            return Ok(schema.clone());
        }
        let schema = self.schema_for_table_query(table_name, search_path).await?;
        self.schema_resolutions
            .entry(Arc::clone(search_path))
            .or_default()
            .insert(EcoString::from(table_name), schema.clone());
        Ok(schema)
    }

    async fn schema_for_table_query(
        &self,
        table_name: &str,
        search_path: &[EcoString],
    ) -> CacheResult<EcoString> {
        let search_path: Vec<&str> = search_path.iter().map(EcoString::as_str).collect();
        // No relkind filter: a view, an index or a composite type earlier on
        // the path is what origin resolves the name to.
        let sql = r"
            SELECT n.nspname, c.relkind IN ('r', 'p')
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relname = $1
            AND n.nspname = any($2)
            ORDER BY array_position($2::text[], n.nspname::text)
            LIMIT 1;
        ";

        let row = self
            .db_origin
            .query_opt(sql, &[&table_name, &search_path])
            .await
            .map_into_report::<CacheError>()?;
        let Some(row) = row else {
            return Err(CacheError::UnknownTable {
                oid: None,
                name: Some(table_name.to_owned()),
            }
            .into());
        };
        let is_table: bool = row.try_get(1).map_into_report::<CacheError>()?;
        if !is_table {
            return Err(CacheError::RelationNotTable {
                name: table_name.into(),
            }
            .into());
        }
        let schema: &str = row.try_get(0).map_into_report::<CacheError>()?;
        Ok(EcoString::from(schema))
    }
}

/// A relation's REPLICA IDENTITY setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReplicaIdentity {
    Default,
    Full,
    Index,
    Nothing,
}

/// The live columns of the relation named `$1` in schema `$2`. It answers
/// for any relation of the name, `is_table` and `has_primary_key` telling a
/// refusal's reason from a missing name without a second lookup.
const TABLE_COLUMNS_SQL: &str = r"
    SELECT
        c.oid AS relation_oid,
        a.attname AS column_name,
        RANK() OVER (order by a.attnum) AS position,
        a.atttypid AS type_oid,
        pg_catalog.format_type(a.atttypid, a.atttypmod) as type_name,
        a.atttypmod AS type_modifier,
        coalesce(a.attnum = any(pgc.conkey), false) AS is_primary_key,
        c.relkind IN ('r', 'p') AS is_table,
        pgc.oid IS NOT NULL AS has_primary_key,
        c.relrowsecurity AS row_security,
        co.collprovider::text AS collation_provider,
        co.collcollate AS collation_collate,
        co.collisdeterministic AS collation_deterministic,
        con.nspname AS collation_schema,
        co.collname AS collation_name
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_attribute a ON a.attrelid = c.oid
    JOIN pg_type t ON t.oid = a.atttypid
    LEFT JOIN pg_constraint pgc ON pgc.conrelid = c.oid AND pgc.contype = 'p'
    LEFT JOIN pg_collation co ON co.oid = a.attcollation AND a.attcollation <> 100
    LEFT JOIN pg_namespace con ON con.oid = co.collnamespace
    WHERE c.relname = $1
    AND n.nspname = $2
    AND a.attnum > 0
    AND NOT a.attisdropped
    ORDER BY a.attnum";

/// A direction through `pg_inherits`.
#[derive(Clone, Copy)]
enum InheritsDirection {
    Descendants,
    Ancestors,
}

impl InheritsDirection {
    /// The transitive closure of `$1` in this direction, one oid per row.
    fn closure_sql(self) -> &'static str {
        match self {
            Self::Descendants => {
                r"
                WITH RECURSIVE descendants(oid) AS (
                    SELECT inhrelid FROM pg_inherits WHERE inhparent = $1
                    UNION
                    SELECT i.inhrelid FROM pg_inherits i JOIN descendants d ON i.inhparent = d.oid
                )
                SELECT oid::oid FROM descendants
                "
            }
            Self::Ancestors => {
                r"
                WITH RECURSIVE ancestors(oid) AS (
                    SELECT inhparent FROM pg_inherits WHERE inhrelid = $1
                    UNION
                    SELECT i.inhparent FROM pg_inherits i JOIN ancestors a ON i.inhrelid = a.oid
                )
                SELECT oid::oid FROM ancestors
                "
            }
        }
    }
}

/// A key of relation `$1` whose column names the cache keys on.
#[derive(Clone, Copy)]
pub(super) enum KeyColumns {
    /// The primary key's columns, as registration reads them.
    PrimaryKey,
    /// The replica identity index's columns.
    ReplicaIdentityIndex,
}

impl KeyColumns {
    /// The key's column names in column order, one per row.
    fn columns_sql(self) -> &'static str {
        match self {
            Self::PrimaryKey => {
                "SELECT a.attname FROM pg_constraint pgc \
                 JOIN pg_attribute a ON a.attrelid = pgc.conrelid AND a.attnum = any(pgc.conkey) \
                 WHERE pgc.conrelid = $1 AND pgc.contype = 'p' AND NOT a.attisdropped \
                 ORDER BY a.attnum"
            }
            Self::ReplicaIdentityIndex => {
                "SELECT a.attname FROM pg_index i \
                 JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = any(i.indkey) \
                 WHERE i.indrelid = $1 AND i.indisreplident AND NOT a.attisdropped \
                 ORDER BY a.attnum"
            }
        }
    }
}
