//! A cacheable read as dispatched: the query as parsed and the bind values
//! it still holds placeholders for. A hit needs the session key and the
//! LIMIT, and both come from the values without substituting; the
//! substituted tree is built for the writer on a miss.

use std::sync::Arc;

use crate::cache::query::{DigestedQuery, QueryParameters, RowLimit, SubstitutedQuery};
use crate::query::SessionKey;
use crate::query::ast::rope::QueryTree;
use crate::query::keying_settings::KeyingSettings;
use crate::query::transform::AstTransformResult;

#[derive(Debug)]
pub struct RequestQuery {
    cacheable: DigestedQuery,
    /// `None` when the query has no values to substitute.
    parameters: Option<QueryParameters>,
}

impl RequestQuery {
    pub fn new(cacheable: DigestedQuery, parameters: QueryParameters) -> Self {
        let parameters = (!parameters.is_empty()).then_some(parameters);
        Self {
            cacheable,
            parameters,
        }
    }

    pub fn unparameterized(cacheable: DigestedQuery) -> Self {
        Self {
            cacheable,
            parameters: None,
        }
    }

    /// The query as parsed, placeholders included: what a table-level read
    /// such as the allowlist check needs.
    pub fn tree(&self) -> &QueryTree {
        self.cacheable.tree()
    }

    /// The proxy's key for this read under `keying`; the one the alias map
    /// is filled under, so it must match what the connection computed.
    pub fn session_key(&self, keying: &KeyingSettings) -> SessionKey {
        let digest = self.cacheable.session_digest();
        match &self.parameters {
            None => keying.session_key(digest),
            Some(parameters) => keying.session_key_with_parameters(digest, parameters),
        }
    }

    /// The LIMIT and OFFSET this read runs with, bind values included.
    pub fn limit(&self) -> AstTransformResult<RowLimit> {
        RowLimit::decode(self.tree().root(), self.parameters.as_ref())
    }

    /// The query with its bind values in place: what the writer resolves
    /// and registers. An error when a placeholder has no value, which is
    /// every placeholder of a read that binds none.
    pub fn substituted(&self) -> AstTransformResult<SubstitutedQuery> {
        let cacheable = self.cacheable.cacheable();
        match &self.parameters {
            None => SubstitutedQuery::unparameterized(Arc::clone(cacheable)),
            Some(parameters) => SubstitutedQuery::bind(cacheable, parameters),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use postgres_types::Type as PgType;

    use super::*;
    use crate::cache::query::CacheableQuery;
    use crate::catalog::FunctionCatalog;
    use crate::oid::TypeOid;
    use crate::query::ast::{SessionDigest, query_tree_parse};

    fn cacheable(sql: &str) -> DigestedQuery {
        let tree = query_tree_parse(sql).expect("parse query");
        DigestedQuery::new(
            CacheableQuery::try_new(tree, &FunctionCatalog::default()).expect("cacheable query"),
        )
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

    fn empty_params() -> QueryParameters {
        QueryParameters {
            values: Vec::new(),
            formats: Vec::new(),
            oids: Vec::new(),
        }
    }

    #[test]
    fn test_limit_reads_bound_values_without_substituting_the_tree() {
        let request = RequestQuery::new(
            cacheable("SELECT id FROM users WHERE id = $1 LIMIT $2 OFFSET $3"),
            int_params(&[b"7", b"10", b"5"]),
        );
        let limit = request.limit().expect("limit decodes");
        assert_eq!(
            limit,
            RowLimit {
                count: Some(10),
                offset: 5
            }
        );
        assert_eq!(
            request.tree().sql(),
            "SELECT id FROM users WHERE id = $1 LIMIT $2 OFFSET $3"
        );
    }

    #[test]
    fn test_limit_without_values_is_the_clause_as_written() {
        let request = RequestQuery::new(cacheable("SELECT id FROM users LIMIT 3"), empty_params());
        let limit = request.limit().expect("limit decodes");
        assert_eq!(
            limit,
            RowLimit {
                count: Some(3),
                offset: 0
            }
        );
        assert_eq!(
            RequestQuery::unparameterized(cacheable("SELECT id FROM users"))
                .limit()
                .expect("limit decodes"),
            RowLimit::default()
        );
    }

    #[test]
    fn test_limit_reports_a_value_that_does_not_decode() {
        let request = RequestQuery::new(
            cacheable("SELECT id FROM users LIMIT $1"),
            int_params(&[b"ten"]),
        );
        assert!(request.limit().is_err());
    }

    /// A client that declares no parameter types (node-postgres) binds a
    /// LIMIT as text of unspecified type; the position makes it a bigint.
    #[test]
    fn test_limit_reads_an_undeclared_text_value_as_a_bigint() {
        let request = RequestQuery::new(
            cacheable("SELECT id FROM users ORDER BY id LIMIT $1 OFFSET $2"),
            QueryParameters {
                values: vec![
                    Some(Bytes::from_static(b"1000")),
                    Some(Bytes::from_static(b"0")),
                ],
                formats: Vec::new(),
                oids: Vec::new(),
            },
        );
        assert_eq!(
            request.limit().expect("limit decodes"),
            RowLimit {
                count: Some(1000),
                offset: 0
            }
        );
    }

    #[test]
    fn test_substituted_shares_the_query_when_nothing_binds() {
        let query = cacheable("SELECT id FROM users WHERE id = 1");
        let request = RequestQuery::new(query.clone(), empty_params());
        let substituted = request.substituted().expect("substitute");
        assert!(Arc::ptr_eq(substituted.cacheable(), query.cacheable()));
    }

    #[test]
    fn test_substituted_refuses_a_placeholder_when_nothing_binds() {
        let query = cacheable("SELECT id FROM users WHERE id = $1");
        assert!(
            RequestQuery::new(query.clone(), empty_params())
                .substituted()
                .is_err()
        );
        assert!(RequestQuery::unparameterized(query).substituted().is_err());
    }

    #[test]
    fn test_substituted_binds_the_values() {
        let request = RequestQuery::new(
            cacheable("SELECT id FROM users WHERE id = $1"),
            int_params(&[b"42"]),
        );
        let substituted = request.substituted().expect("substitute");
        assert_eq!(
            substituted.tree().sql(),
            "SELECT id FROM users WHERE id = 42"
        );
    }

    #[test]
    fn test_session_key_is_the_connection_key() {
        let keying = KeyingSettings::default();
        let query = cacheable("SELECT id FROM users WHERE id = $1");
        let bound = RequestQuery::new(query.clone(), int_params(&[b"1"]));
        let other = RequestQuery::new(query.clone(), int_params(&[b"2"]));
        assert_eq!(
            bound.session_key(&keying),
            keying
                .session_key_with_parameters(SessionDigest::of(query.tree()), &int_params(&[b"1"]))
        );
        assert_ne!(bound.session_key(&keying), other.session_key(&keying));
        let plain = RequestQuery::new(query.clone(), empty_params());
        assert_eq!(
            plain.session_key(&keying),
            keying.session_key(SessionDigest::of(query.tree()))
        );
    }
}
