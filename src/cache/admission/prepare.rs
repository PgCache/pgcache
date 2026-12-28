//! The steps a query goes through before its admission is analysed:
//! resolution to its canonical form, predicate pushdown, decorrelation and
//! the shape gate.

use std::collections::HashSet;
use std::sync::Arc;

use ecow::EcoString;

#[cfg(feature = "proxy")]
use crate::cache::mv_shape::{ShapeGate, shape_classify};
use crate::cache::{CacheError, CacheResult};
use crate::catalog::Catalog;
use crate::query::ast::rope::QueryTree;
use crate::query::decorrelate::query_decorrelate;
use crate::query::literal_settings::LiteralSettings;
use crate::query::resolve::{ResolveResult, ResolvedQuery, query_tree_resolve};
use crate::query::transform::{
    LiteralCanonOutcome, query_literals_canonicalise, query_predicate_pushdown,
};
use crate::result::ReportExt;

/// The identity-bearing form of a query.
pub struct CanonicalResolution {
    /// The canonical plain tree with its bindings (ADR-057).
    pub bound: Arc<ResolvedQuery>,
    pub literals: LiteralCanonOutcome,
}

/// Resolve `base_query` on `search_path` and canonicalise its date-time
/// literals under `settings`.
pub fn query_resolve_canonical(
    base_query: QueryTree,
    tables: &Catalog,
    search_path: &[&str],
    settings: &LiteralSettings,
) -> ResolveResult<CanonicalResolution> {
    let bindings = query_tree_resolve(&base_query, tables, search_path)?;
    let (tree, bindings, literals) = query_literals_canonicalise(base_query, bindings, settings);
    Ok(CanonicalResolution {
        bound: Arc::new(ResolvedQuery::new(tree, bindings)),
        literals,
    })
}

/// Predicate pushdown (ADR-012) on the bound query; the query comes back as
/// it was when nothing moves.
pub fn query_pushdown(bound: Arc<ResolvedQuery>) -> Arc<ResolvedQuery> {
    match query_predicate_pushdown(&bound) {
        Some(pushed) => Arc::new(pushed),
        None => bound,
    }
}

/// Decorrelation (ADR-014 to ADR-017) on the bound query; `None` when there
/// is nothing to decorrelate. Runs once at registration for the shape gate,
/// admission and population alike.
pub fn query_decorrelate_checked(
    bound: &ResolvedQuery,
    aggregate_functions: &HashSet<EcoString>,
) -> CacheResult<Option<ResolvedQuery>> {
    query_decorrelate(bound, aggregate_functions)
        .map_err(|e| e.context_transform(CacheError::from))
        .attach_loc("decorrelating correlated subqueries")
}

/// Classify a query's shape for MV eligibility on its decorrelated form
/// when it has one, so the shape classified is the shape population and
/// rebuild see. A query whose SELECT list the serve must recompute per hit
/// (a stable call, PGC-589) is `Recompute` whatever its shape.
#[cfg(feature = "proxy")]
pub(crate) fn shape_gate_classify(
    bound: &ResolvedQuery,
    decorrelated: Option<&ResolvedQuery>,
    aggregate_functions: &HashSet<EcoString>,
    recompute_per_hit: bool,
) -> ShapeGate {
    if recompute_per_hit {
        return ShapeGate::Recompute;
    }
    shape_classify(decorrelated.unwrap_or(bound), aggregate_functions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::admission::fixtures::catalog;

    /// A query whose SELECT list the serve must recompute per hit is
    /// `Recompute` whatever its shape (PGC-589); otherwise the shape decides.
    #[test]
    fn test_shape_gate_recompute_per_hit_overrides_the_shape() {
        let tables = catalog();
        let aggregate_functions = HashSet::from([EcoString::from("count")]);
        for sql in [
            "SELECT id, x FROM a WHERE id = 1",
            "SELECT count(*) FROM a JOIN b ON a.id = b.id WHERE a.x = 1",
        ] {
            let bound = ResolvedQuery::parse_resolve(sql, &tables, &["public"]).expect("resolve");
            assert_eq!(
                shape_gate_classify(&bound, None, &aggregate_functions, true),
                ShapeGate::Recompute,
                "{sql}"
            );
            assert_ne!(
                shape_gate_classify(&bound, None, &aggregate_functions, false),
                ShapeGate::Recompute,
                "{sql}"
            );
        }
    }
}
