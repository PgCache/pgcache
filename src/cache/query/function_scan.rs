//! Scans of a whole query tree for the calls the proxy and the writer
//! decide on: a stable call the serve recomputes, a volatile one that may
//! write, one that may run user code.

#[cfg(feature = "proxy")]
use crate::catalog::{FunctionCatalog, schema_is_builtin};
use crate::catalog::{FunctionFacts, FunctionVolatility};
use crate::query::ast::ScalarOp;
use crate::query::ast::rope::{NodeKind, QueryTree};

/// Whether the query calls a stable function or operator: one the serve
/// must evaluate per hit, since a materialized result or a memoized
/// response would freeze its value (PGC-589). On a cacheable query such a
/// call stands in the SELECT list, the one place the rule admits it.
pub(crate) fn query_tree_has_stable_call(tree: &QueryTree, functions: &dyn FunctionFacts) -> bool {
    tree.nodes().any(|node| {
        if let NodeKind::Function {
            schema,
            name,
            arg_count,
            ..
        } = &node.kind
        {
            return functions.call_volatility(schema.as_deref(), name, *arg_count)
                == Some(FunctionVolatility::Stable);
        }
        matches!(&node.kind, NodeKind::Operator { op, .. } if matches!(op, ScalarOp::Json(op) if !op.is_immutable()))
    })
}

/// Whether the query contains any function that can modify the database:
/// a VOLATILE function, or one absent from the catalog (unknown, so
/// conservatively volatile). Every function anywhere in the tree counts,
/// under the worst of the name's overloads in any schema. The built-in
/// calls of `exempt` are left out: `set_config` is volatile yet writes no
/// table, and its effect on the session is tracked by name, so a SELECT
/// calling nothing else volatile is no write for the read-after-write gate.
#[cfg(feature = "proxy")]
pub(crate) fn query_tree_has_volatile_function_except(
    tree: &QueryTree,
    functions: &FunctionCatalog,
    exempt: Option<&str>,
) -> bool {
    tree.nodes().any(|node| {
        let NodeKind::Function { schema, name, .. } = &node.kind else {
            return false;
        };
        if exempt.is_some_and(|exempt| name.eq_ignore_ascii_case(exempt))
            && schema_is_builtin(schema.as_deref())
        {
            return false;
        }
        !matches!(
            functions.name_worst_volatility(name),
            Some(FunctionVolatility::Immutable | FunctionVolatility::Stable)
        )
    })
}

/// Whether any call in the tree may run code that is not PostgreSQL's own
/// (see [`FunctionCatalog::call_may_run_user_code`]): such code can change the
/// session's settings or role without the statement text saying so.
#[cfg(feature = "proxy")]
pub(crate) fn query_tree_has_user_function(tree: &QueryTree, functions: &FunctionCatalog) -> bool {
    tree.nodes().any(|node| {
        let NodeKind::Function { schema, name, .. } = &node.kind else {
            return false;
        };
        functions.call_may_run_user_code(schema.as_deref(), name)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{FunctionCatalog, FunctionRow};
    use crate::query::ast::query_tree_parse;

    /// The scan the shape gate reads: a stable call or operator anywhere in
    /// a cacheable query means the serve must recompute the result per hit.
    #[test]
    fn test_query_tree_has_stable_call() {
        let rows = [
            ("lower", FunctionVolatility::Immutable),
            ("count", FunctionVolatility::Immutable),
            ("max", FunctionVolatility::Immutable),
            ("now", FunctionVolatility::Stable),
            ("to_char", FunctionVolatility::Stable),
        ]
        .map(|(name, volatility)| FunctionRow::test_builtin(name, volatility));
        let functions = FunctionCatalog::from_rows(rows.to_vec());
        let has = |sql: &str| {
            query_tree_has_stable_call(&query_tree_parse(sql).expect("convert"), &functions)
        };
        assert!(has("SELECT now(), id FROM a"));
        assert!(has(
            "SELECT count(*), to_char(max(created_at), 'YYYY') FROM a"
        ));
        assert!(has("SELECT data || '{}' FROM docs"));
        assert!(!has("SELECT lower(name), count(*) FROM a GROUP BY name"));
        assert!(!has("SELECT data -> 'a' FROM docs"));
    }
}
