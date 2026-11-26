use std::sync::Arc;

use ecow::EcoString;

use crate::cache::query::{CacheableQuery, QueryParameters};
use crate::query::ast::LiteralValue;
use crate::query::ast::rope::{NodeKind, QueryTree};
use crate::query::transform::{AstTransformError, AstTransformResult};

/// A cacheable query with no `$n` placeholder left in it: what the writer
/// resolves and registers. Both constructors check the finished tree, so one
/// in hand is proof of it. Session terms may remain: the writer folds those
/// under the request's keying settings.
#[derive(Debug, Clone)]
pub struct SubstitutedQuery(Arc<CacheableQuery>);

impl SubstitutedQuery {
    /// A query read with no bind values, shared as it is.
    pub fn unparameterized(query: Arc<CacheableQuery>) -> AstTransformResult<Self> {
        Self::checked(query)
    }

    /// `query` with `parameters` in place of its placeholders.
    pub fn bind(query: &CacheableQuery, parameters: &QueryParameters) -> AstTransformResult<Self> {
        Self::checked(Arc::new(query.parameters_replace(parameters)?))
    }

    fn checked(query: Arc<CacheableQuery>) -> AstTransformResult<Self> {
        match tree_placeholder_first(query.tree()) {
            Some(placeholder) => Err(AstTransformError::ParameterUnbound {
                placeholder: placeholder.clone(),
            }
            .into()),
            None => Ok(Self(query)),
        }
    }

    pub fn cacheable(&self) -> &Arc<CacheableQuery> {
        &self.0
    }

    pub fn tree(&self) -> &QueryTree {
        self.0.tree()
    }
}

fn tree_placeholder_first(tree: &QueryTree) -> Option<&EcoString> {
    tree.nodes().find_map(|node| {
        if let NodeKind::Literal(LiteralValue::Parameter(placeholder)) = &node.kind {
            Some(placeholder)
        } else {
            None
        }
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use postgres_types::Type as PgType;

    use super::*;
    use crate::catalog::FunctionCatalog;
    use crate::oid::TypeOid;
    use crate::query::ast::query_tree_parse;

    fn cacheable(sql: &str) -> CacheableQuery {
        let tree = query_tree_parse(sql).expect("parse query");
        CacheableQuery::try_new(tree, &FunctionCatalog::default()).expect("cacheable query")
    }

    fn int_params(values: &[&[u8]]) -> QueryParameters {
        QueryParameters {
            values: values
                .iter()
                .map(|v| Some(Bytes::copy_from_slice(v)))
                .collect(),
            formats: vec![0; values.len()],
            oids: vec![TypeOid::from_type(&PgType::INT4); values.len()],
        }
    }

    fn unbound_placeholder(result: AstTransformResult<SubstitutedQuery>) -> EcoString {
        let error = result.expect_err("placeholder refused");
        let AstTransformError::ParameterUnbound { placeholder } = error.current_context() else {
            panic!("expected ParameterUnbound, got {}", error.current_context());
        };
        placeholder.clone()
    }

    #[test]
    fn test_unparameterized_shares_a_query_without_placeholders() {
        let query = Arc::new(cacheable("SELECT id FROM users WHERE id = 1"));
        let substituted =
            SubstitutedQuery::unparameterized(Arc::clone(&query)).expect("no placeholder");
        assert!(Arc::ptr_eq(substituted.cacheable(), &query));
    }

    #[test]
    fn test_unparameterized_refuses_a_placeholder() {
        for sql in [
            "SELECT id FROM users WHERE id = $1",
            "SELECT id FROM users WHERE id = 1 LIMIT $1",
            "SELECT id FROM users WHERE id IN (SELECT user_id FROM orders WHERE total > $2)",
            "SELECT id, $1 + 1 FROM users",
        ] {
            let query = Arc::new(cacheable(sql));
            let placeholder = unbound_placeholder(SubstitutedQuery::unparameterized(query));
            assert!(sql.contains(placeholder.as_str()), "{sql}: {placeholder}");
        }
    }

    #[test]
    fn test_bind_leaves_no_placeholder() {
        let cases: [(&str, &[&[u8]], &str); 4] = [
            (
                "SELECT id FROM users WHERE id = $1",
                &[b"42"],
                "SELECT id FROM users WHERE id = 42",
            ),
            (
                "SELECT id FROM users WHERE id > $1 + 1 LIMIT $2 OFFSET $3",
                &[b"7", b"10", b"5"],
                "SELECT id FROM users WHERE id > 8 LIMIT 10 OFFSET 5",
            ),
            (
                "SELECT id FROM users WHERE id IN (SELECT user_id FROM orders WHERE total > $1)",
                &[b"3"],
                "SELECT id FROM users WHERE id IN (SELECT user_id FROM orders WHERE total > 3)",
            ),
            (
                "SELECT id FROM users WHERE id = $1 OR id = $1",
                &[b"9"],
                "SELECT id FROM users WHERE id = 9 OR id = 9",
            ),
        ];
        for (sql, values, expected) in cases {
            let substituted =
                SubstitutedQuery::bind(&cacheable(sql), &int_params(values)).expect("bind");
            assert_eq!(substituted.tree().sql(), expected, "{sql}");
            assert!(
                tree_placeholder_first(substituted.tree()).is_none(),
                "{sql}"
            );
        }
    }

    #[test]
    fn test_bind_refuses_a_placeholder_without_a_value() {
        let query = cacheable("SELECT id FROM users WHERE id = $1 AND org = $2");
        let error = SubstitutedQuery::bind(&query, &int_params(&[b"1"])).expect_err("one value");
        assert!(matches!(
            error.current_context(),
            AstTransformError::ParameterOutOfBounds { index: 1, count: 1 }
        ));
    }
}
