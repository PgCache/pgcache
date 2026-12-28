//! The system catalog rule: a query that reads one is never cached.

use ecow::EcoString;

use super::CacheabilityError;
use crate::query::ast::rope::{NodeKind, QueryTree};

/// Reject queries that reference a PostgreSQL system catalog: a `pg_`
/// prefix on the schema or the table name, anywhere in the tree.
pub(super) fn references_system_catalog(tree: &QueryTree) -> Result<(), CacheabilityError> {
    for node in tree.nodes() {
        let NodeKind::Table { schema, name, .. } = &node.kind else {
            continue;
        };
        let schema = (!schema.is_empty()).then_some(schema);
        if schema.is_some_and(|schema| pg_prefixed(schema)) || pg_prefixed(name) {
            let relation = match schema {
                Some(schema) => EcoString::from(format!("{schema}.{name}")),
                None => name.clone(),
            };
            return Err(CacheabilityError::SystemCatalogReference { relation });
        }
    }
    Ok(())
}

/// Whether `s` begins with PostgreSQL's reserved `pg_` prefix, ASCII
/// case-insensitively and without allocating.
fn pg_prefixed(s: &str) -> bool {
    s.as_bytes()
        .get(..3)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"pg_"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::query::CacheableQuery;
    use crate::catalog::FunctionCatalog;
    use crate::query::ast::query_tree_parse;

    #[test]
    fn test_system_catalog_reference_uncacheable() {
        // psql's \d and friends query system catalogs, which can't be logically
        // replicated or registered against the cache db.
        let cases = [
            "SELECT * FROM pg_catalog.pg_class",
            "SELECT relname FROM pg_class",
            "SELECT * FROM pg_namespace WHERE nspname = 'public'",
            "SELECT * FROM pg_catalog.pg_attribute a JOIN pg_class c ON a.attrelid = c.oid",
            "SELECT * FROM users WHERE id IN (SELECT oid FROM pg_class)",
            "SELECT n.nspname FROM PG_NAMESPACE n",
        ];
        for sql in cases {
            let result = CacheableQuery::try_new(
                query_tree_parse(sql).expect("convert"),
                &FunctionCatalog::default(),
            );
            assert!(
                matches!(
                    result,
                    Err(CacheabilityError::SystemCatalogReference { .. })
                ),
                "should reject system catalog reference: {sql} (got {result:?})"
            );
        }
    }

    #[test]
    fn test_non_catalog_table_cacheable() {
        // A user table whose name merely contains "pg" is not a catalog reference.
        let sql = "SELECT * FROM pgbench_accounts WHERE aid = 1";
        let result = CacheableQuery::try_new(
            query_tree_parse(sql).expect("convert"),
            &FunctionCatalog::default(),
        );
        assert!(
            result.is_ok(),
            "table name containing 'pg' should be cacheable: {result:?}"
        );
    }
}
