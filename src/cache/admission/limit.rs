//! The root LIMIT at admission: stripping it from the registered form, the
//! population cap it gives, and whether the query's order is total.

use std::collections::HashSet;

use ecow::EcoString;

use super::update_classify::order_key;
use crate::cache::mv_shape::select_reshapes;
use crate::cache::query::limit_rows_needed;
use crate::query::ast::JoinType;
use crate::query::ast::rope::{
    Body, LimitCount, NodeKind, QueryTree, Select, Source, TreeBuilder, View,
};
use crate::query::resolve::{ColumnBinding, ResolvedQuery, SlotId};

/// The query without its root LIMIT, and max_limit for population. Set
/// operations force max_limit = None since population runs per-branch.
pub fn base_query_prepare(query: &QueryTree) -> (QueryTree, Option<u64>) {
    let root = query.root();
    let max_limit = match root.body() {
        Body::SetOp(_) => None,
        Body::Select(_) | Body::Values(_) => limit_rows_needed(root),
    };
    (query_tree_without_limit(query), max_limit)
}

/// The population cap: the root's LIMIT plus OFFSET when the population form
/// (`decorrelated` when there is one) is a plain projection over base tables,
/// alone or joined inner, whose ORDER BY the capped read can render. A shape
/// that computes its result gets none, whether or not its ORDER BY can be
/// served: its rows map to no bounded set of source rows (ADR-060).
pub fn population_max_limit(
    bound: &ResolvedQuery,
    decorrelated: Option<&ResolvedQuery>,
    aggregate_functions: &HashSet<EcoString>,
    user_max_limit: Option<u64>,
) -> Option<u64> {
    let population = decorrelated.unwrap_or(bound);
    population
        .select()
        .filter(|select| {
            select_cappable(*select, aggregate_functions)
                && population
                    .tree()
                    .root()
                    .order_by()
                    .all(|clause| population.order_by_source(*select, clause).is_some())
        })
        .and(user_max_limit)
}

/// Whether the query's ORDER BY puts its rows in one order wherever it runs:
/// a plain projection over base tables joined inner whose ORDER BY names
/// every primary-key column of every table reference, so no two rows tie.
/// The first rows read from the cache are then the first rows origin's own
/// run returns (ADR-076).
pub fn order_total(bound: &ResolvedQuery, aggregate_functions: &HashSet<EcoString>) -> bool {
    let Some(select) = bound
        .select()
        .filter(|select| select_cappable(*select, aggregate_functions))
    else {
        return false;
    };
    let bindings = bound.bindings();
    let keys: Vec<ColumnBinding> = bound
        .tree()
        .root()
        .order_by()
        .filter_map(|clause| order_key(bound, clause, select))
        .collect();
    let ranked = |slot: SlotId, column: &EcoString| {
        keys.iter().any(|key| {
            key.slot == slot
                && bindings
                    .binding_column(key)
                    .is_some_and(|ranked| ranked.name == *column)
        })
    };
    select.direct_tables().into_iter().all(|table| {
        bindings
            .source(table.id())
            .and_then(|slot| Some((slot, bindings.slot(slot)?.table())))
            .is_some_and(|(slot, metadata)| {
                !metadata.primary_key_columns.is_empty()
                    && metadata
                        .primary_key_columns
                        .iter()
                        .all(|column| ranked(slot, column))
            })
    })
}

/// Whether a branch's top N maps to a bounded set of each table's rows: a
/// plain projection over base tables joined inner (ADR-060, PGC-570). A
/// reshaping select computes its rows, and an outer join's NULL-filled side
/// is read widened (PGC-556), which a window does not compose with; both
/// populate whole.
fn select_cappable(select: Select<'_>, aggregate_functions: &HashSet<EcoString>) -> bool {
    !select_reshapes(select, aggregate_functions) && select.from().all(source_is_inner_base_tables)
}

fn source_is_inner_base_tables(source: Source<'_>) -> bool {
    match source {
        Source::Table(_) => true,
        Source::Join(join) => {
            join.join_type() == JoinType::Inner
                && source_is_inner_base_tables(join.left())
                && source_is_inner_base_tables(join.right())
        }
        Source::Subquery(_) | Source::CteRef(_) => false,
    }
}

/// `query` with its root LIMIT/OFFSET dropped: the root re-emitted without
/// the limit children, everything under it kept. The tree itself when it
/// has none.
fn query_tree_without_limit(query: &QueryTree) -> QueryTree {
    let root = query.root();
    let NodeKind::Query {
        cte_count,
        order_by_count,
        ..
    } = *root.node_ref().kind()
    else {
        return query.clone();
    };
    if !root.has_limit() {
        return query.clone();
    }
    let mut builder = TreeBuilder::over(query);
    let open = builder.open_from(
        NodeKind::Query {
            cte_count,
            order_by_count,
            limit_count: LimitCount::Absent,
            has_limit_offset: false,
        },
        root.id(),
    );
    for cte in root.ctes() {
        builder.keep(cte.id());
    }
    builder.keep(root.body().id());
    for clause in root.order_by() {
        builder.keep(clause.id());
    }
    builder.close(open);
    builder.finish().0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::admission::fixtures::catalog;
    use crate::cache::admission::query_decorrelate_checked;

    /// A total order needs every primary-key column of every table
    /// reference among the ORDER BY's plain columns, over a shape whose rows
    /// are its tables' rows.
    #[test]
    fn test_order_total() {
        let tables = catalog();
        let aggregate_functions = HashSet::from([EcoString::from("count")]);
        #[rustfmt::skip]
        let cases = [
            ("SELECT x FROM a ORDER BY id", true),
            ("SELECT x FROM a ORDER BY x, id DESC", true),
            ("SELECT id AS k, x FROM a ORDER BY k", true),
            ("SELECT id, x FROM a ORDER BY 1", true),
            ("SELECT * FROM a ORDER BY 1", true),
            ("SELECT a.x FROM a JOIN b ON b.x = a.id ORDER BY a.id, b.id", true),
            ("SELECT s.x FROM a s JOIN a t ON t.x = s.id ORDER BY s.id, t.id", true),
            ("SELECT x FROM a WHERE x IN (SELECT y FROM b) ORDER BY id", true),
            ("SELECT x FROM a", false),
            ("SELECT x FROM a ORDER BY x", false),
            ("SELECT x FROM a ORDER BY id + 0", false),
            ("SELECT a.x FROM a JOIN b ON b.x = a.id ORDER BY a.id", false),
            ("SELECT s.x FROM a s JOIN a t ON t.x = s.id ORDER BY s.id", false),
            ("SELECT a.x FROM a LEFT JOIN b ON b.x = a.id ORDER BY a.id, b.id", false),
            ("SELECT DISTINCT id FROM a ORDER BY id", false),
            ("SELECT id, count(*) FROM a GROUP BY id ORDER BY id", false),
            ("SELECT id FROM (SELECT id FROM a) d ORDER BY id", false),
            ("SELECT id FROM a UNION SELECT id FROM b ORDER BY id", false),
        ];
        for (sql, expected) in cases {
            let bound = ResolvedQuery::parse_resolve(sql, &tables, &["public"]).expect("resolve");
            assert_eq!(order_total(&bound, &aggregate_functions), expected, "{sql}");
        }
    }

    /// The population cap goes to a plain projection whose ORDER BY the read
    /// can render, judged on the decorrelated form (ADR-060).
    #[test]
    fn test_population_max_limit() {
        let tables = catalog();
        let aggregate_functions = HashSet::from([EcoString::from("count")]);
        for (sql, capped) in [
            ("SELECT id, x FROM a ORDER BY x DESC LIMIT 3", true),
            ("SELECT * FROM a ORDER BY 3 LIMIT 3", true),
            ("SELECT x FROM a ORDER BY 2 LIMIT 3", false),
            (
                "SELECT x, count(*) FROM a GROUP BY x ORDER BY x LIMIT 3",
                false,
            ),
            // A plain projection over an inner join is capped: each table's
            // read projects its rows from the join's top N (PGC-570).
            (
                "SELECT a.id FROM a JOIN b ON b.id = a.x ORDER BY b.y LIMIT 3",
                true,
            ),
            (
                "SELECT a.id FROM a JOIN b ON b.id = a.x JOIN a c ON c.id = b.id ORDER BY b.y, c.x LIMIT 3",
                true,
            ),
            (
                "SELECT a.id FROM a, b WHERE b.id = a.x ORDER BY b.y LIMIT 3",
                true,
            ),
            (
                "SELECT a.id FROM a JOIN b ON b.id = a.x ORDER BY 2 LIMIT 3",
                false,
            ),
            (
                "SELECT DISTINCT a.id FROM a JOIN b ON b.id = a.x ORDER BY a.id LIMIT 3",
                false,
            ),
            // Outer joins stay uncapped: a NULL-filled side is read widened
            // (PGC-556), which a window does not compose with.
            (
                "SELECT a.id FROM a LEFT JOIN b ON b.id = a.x ORDER BY a.id LIMIT 3",
                false,
            ),
            (
                "SELECT a.id FROM a JOIN (SELECT id FROM b) d ON d.id = a.x ORDER BY a.id LIMIT 3",
                false,
            ),
            // Decorrelated to a join with DISTINCT, which computes.
            (
                "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.id = a.x) ORDER BY id LIMIT 3",
                false,
            ),
        ] {
            let bound = ResolvedQuery::parse_resolve(sql, &tables, &["public"]).expect("resolve");
            let decorrelated =
                query_decorrelate_checked(&bound, &aggregate_functions).expect("decorrelate");
            assert_eq!(
                population_max_limit(&bound, decorrelated.as_ref(), &aggregate_functions, Some(3))
                    .is_some(),
                capped,
                "{sql}"
            );
        }
    }
}
