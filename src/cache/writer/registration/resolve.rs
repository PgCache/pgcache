//! Registration phase 1: ensure the query's tables exist in the cache and
//! bind it to them; then, for a query that gets an entry, render its serve
//! shape, classify its shape and limits, and register its per-table update
//! queries.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use ecow::EcoString;
use rootcause::Report;

use super::{QueryResolution, WriterRegistration};
use crate::cache::admission::{
    AdmissionDepth, AdmissionQuery, CanonicalResolution, base_query_prepare, order_total,
    population_max_limit, query_admission_analyze, query_decorrelate_checked, query_pushdown,
    query_resolve_canonical, shape_gate_classify,
};
use crate::cache::messages::RegisterRequest;
use crate::cache::mv::{query_has_join, query_has_window};
use crate::cache::query::{
    CacheabilityError, CacheableQuery, SubstitutedQuery, query_tree_has_stable_call,
};
use crate::cache::refusals::{NamedTable, TableRefusal};
use crate::cache::types::{AliasResolution, ReadFacts, SharedQueryShape, SharedResolvedQuery};
use crate::cache::update_query::{UpdateQueries, UpdateQuery};
use crate::cache::writer::core::WriterCore;
use crate::cache::{CacheError, CacheResult, MapIntoReport, ReportExt};
use crate::catalog::{FunctionCall, FunctionCatalog, FunctionRow, PathFunctions, is_sql_form};
use crate::oid::{FunctionOid, Oid};
use crate::query::Fingerprint;
use crate::query::ast::rope::{Body, Node, NodeKind, QueryTree};
use crate::query::keying_settings::KeyingSettings;
use crate::query::resolve::{ResolvedQuery, TableSlot};
use crate::query::transform::{InlinedCall, query_tree_term_fragments_replace};
use crate::settings::TableVerdict;

/// Resolve schema for a table: use explicit schema if provided, otherwise lookup via search path.
async fn table_schema_resolve(
    core: &mut WriterCore,
    schema: Option<&str>,
    table_name: &str,
    search_path: &Arc<[EcoString]>,
) -> CacheResult<EcoString> {
    match schema {
        Some(schema) => Ok(EcoString::from(schema)),
        None => core.schema_for_table_find(table_name, search_path).await,
    }
}

/// Refuse a table the table filter does not let be cached, known here by
/// the schema it resolved to: the proxy's check sees only the names a query
/// writes, not a policy's tables or a pinned query's.
fn table_filter_refuse(core: &WriterCore, schema: &str, name: &str) -> CacheResult<()> {
    let m = crate::metrics::handles();
    let (schema, name) = (EcoString::from(schema), EcoString::from(name));
    match core.table_verdict(&schema, &name) {
        TableVerdict::Cacheable => Ok(()),
        TableVerdict::NotAllowed => {
            m.query.allowlist_skipped.increment(1);
            Err(Report::from(CacheError::TableNotAllowed { schema, name }))
        }
        TableVerdict::Excluded => {
            m.query.excluded_skipped.increment(1);
            Err(Report::from(CacheError::TableExcluded { schema, name }))
        }
    }
}

/// Ensure one table a tree names exists in the cache: its schema resolved
/// on the path and its cache table created when new. A table the table
/// filter refuses fails before it gets one.
async fn cache_table_ensure(
    core: &mut WriterCore,
    schema: Option<&str>,
    table_name: &str,
    search_path: &Arc<[EcoString]>,
) -> CacheResult<()> {
    let schema = table_schema_resolve(core, schema, table_name, search_path).await?;
    table_filter_refuse(core, &schema, table_name)?;
    if !core
        .cache
        .tables
        .contains_key2(&(schema.as_str(), table_name))
    {
        let table = core.cache_table_create(&schema, table_name).await?;
        core.cache.tables.insert_overwrite(table.into());
        core.write_targets_publish();
    }
    Ok(())
}

fn tree_table_names(tree: &QueryTree) -> Vec<(Option<EcoString>, EcoString)> {
    tree.table_names()
        .map(|(schema, name)| (schema.map(EcoString::from), EcoString::from(name)))
        .collect()
}

/// Ensure the tables the read itself names exist in the cache. One that
/// cannot be cached is remembered under the name the read wrote, so
/// dispatch forwards the next read naming it without asking (ADR-074).
async fn query_tables_ensure(
    core: &mut WriterCore,
    base_query: &QueryTree,
    search_path: &Arc<[EcoString]>,
) -> CacheResult<()> {
    for (schema, table_name) in &tree_table_names(base_query) {
        let ensured = cache_table_ensure(core, schema.as_deref(), table_name, search_path).await;
        if let Err(e) = ensured {
            if let Some(refusal) = TableRefusal::of(e.current_context()) {
                core.state_view.refusals.table_record(
                    NamedTable::new(search_path, schema.as_deref(), table_name),
                    refusal,
                );
            }
            return Err(e);
        }
    }
    Ok(())
}

/// Ensure the tables an inlined policy reads exist in the cache. Nothing is
/// remembered for one that cannot be: the read names the secured table, not
/// these.
async fn policy_tables_ensure(
    core: &mut WriterCore,
    inlined: &QueryTree,
    search_path: &Arc<[EcoString]>,
) -> CacheResult<()> {
    for (schema, table_name) in &tree_table_names(inlined) {
        cache_table_ensure(core, schema.as_deref(), table_name, search_path).await?;
    }
    Ok(())
}

/// A query in its canonical form with what the binding learned beside it.
struct CanonicalBinding {
    resolution: CanonicalResolution,
    /// The user's LIMIT split off before binding.
    user_max_limit: Option<u64>,
    /// The functions the query calls, resolved on the session's search_path.
    function_oids: Vec<FunctionOid>,
}

/// Resolve every function the tree calls on `search_path`: the oids the
/// entry depends on (PGC-578). A call no function fits refuses the query,
/// and so does one a function the cache database cannot run could answer:
/// a user or extension function is admissible only when the cache database
/// holds it with origin's body. The parser's own forms (`coalesce`, ...)
/// have no row and need none. With the path known, the volatility rule is
/// applied once more: the proxy judged a call by the catalog alone. A call
/// the proxy replaced by its body (PGC-579) is gone from the tree: the path
/// must resolve it to the function inlined, whose oid the entry records.
async fn functions_resolve(
    core: &mut WriterCore,
    tree: &QueryTree,
    search_path: &[&str],
    inlined: &[InlinedCall],
) -> CacheResult<Vec<FunctionOid>> {
    let catalog = core.function_catalog.load_full();
    let mut oids = inlined_calls_resolve(&catalog, inlined, search_path)?;
    for call in tree.nodes().filter_map(function_call_of) {
        let candidates: Vec<&FunctionRow> = catalog.on_path(call, search_path).collect();
        if candidates.is_empty() {
            return Err(function_refusal(CacheError::FunctionUnknown {
                function: EcoString::from(call.name),
                arg_count: call.arg_count,
            }));
        }
        candidates_admit(core, &candidates, &mut oids).await?;
    }
    path_volatility_check(tree, &catalog, search_path)?;
    oids.sort_unstable();
    oids.dedup();
    Ok(oids)
}

/// The call a function node spells, unless it is one of the parser's own
/// forms, which have no catalog row.
fn function_call_of(node: &Node) -> Option<FunctionCall<'_>> {
    let NodeKind::Function {
        schema,
        name,
        arg_count,
        ..
    } = &node.kind
    else {
        return None;
    };
    if schema.is_none() && is_sql_form(name) {
        return None;
    }
    Some(FunctionCall {
        schema: schema.as_deref(),
        name,
        arg_count: *arg_count,
    })
}

/// Record each candidate's oid, refusing one the cache database cannot run.
async fn candidates_admit(
    core: &mut WriterCore,
    candidates: &[&FunctionRow],
    oids: &mut Vec<FunctionOid>,
) -> CacheResult<()> {
    for row in candidates {
        if !row.oid.is_builtin() && !function_on_cache(core, row).await? {
            return Err(function_refusal(CacheError::FunctionNotOnCache {
                function: row.identity.clone(),
            }));
        }
        oids.push(row.oid);
    }
    Ok(())
}

/// The volatility rule over the functions `search_path` resolves.
fn path_volatility_check(
    tree: &QueryTree,
    catalog: &FunctionCatalog,
    search_path: &[&str],
) -> CacheResult<()> {
    let on_path = PathFunctions {
        catalog,
        search_path,
    };
    CacheableQuery::cacheable(tree, &on_path).map_err(|e| {
        if let CacheabilityError::NonImmutableFunction { function }
        | CacheabilityError::VolatileFunction { function } = e
        {
            function_refusal(CacheError::FunctionNotImmutable { function })
        } else {
            Report::from(CacheError::CanonicalUncacheable {
                reason: EcoString::from(e.to_string()),
            })
        }
    })?;
    Ok(())
}

/// The oid of each inlined call, each still naming on `search_path` the
/// function and definition it was inlined from.
fn inlined_calls_resolve(
    catalog: &FunctionCatalog,
    inlined: &[InlinedCall],
    search_path: &[&str],
) -> CacheResult<Vec<FunctionOid>> {
    let mut oids = Vec::new();
    for call in inlined {
        let named = FunctionCall {
            schema: call.schema.as_deref(),
            name: &call.name,
            arg_count: call.arg_count,
        };
        let mut on_path = catalog.on_path(named, search_path);
        match (on_path.next(), on_path.next()) {
            (Some(row), None) if row.oid == call.oid && catalog.inlined_call_is_current(call) => {
                oids.push(row.oid);
            }
            _ => {
                return Err(function_refusal(CacheError::FunctionInlinedElsewhere {
                    function: call.name.clone(),
                }));
            }
        }
    }
    Ok(oids)
}

/// The body digest of the function `$1` names on the cache database, if
/// any; the same expression as the catalog's.
const FUNCTION_DIGEST_SQL: &str = "SELECT md5(coalesce(pg_get_function_sqlbody(oid), prosrc)) \
     FROM pg_proc WHERE oid = to_regprocedure($1)";

/// Whether the cache database holds `row`'s function with origin's body.
/// A presence is remembered until the next function signal; an absence is
/// asked again each time, since the operator may install the function at
/// any moment and nothing signals that.
async fn function_on_cache(core: &mut WriterCore, row: &FunctionRow) -> CacheResult<bool> {
    if core.function_presence.contains(&row.oid) {
        return Ok(true);
    }
    let found = core
        .db_cache
        .query_opt(FUNCTION_DIGEST_SQL, &[&row.identity.as_str()])
        .await
        .map_into_report::<CacheError>()
        .attach_loc("looking a function up on the cache database")?;
    let digest: Option<String> = match found {
        Some(found) => found.try_get(0).map_into_report::<CacheError>()?,
        None => None,
    };
    let present = digest.is_some_and(|digest| digest == row.source_digest.as_str());
    if present {
        core.function_presence.insert(row.oid);
    }
    Ok(present)
}

/// Count a function refusal by reason and wrap it as the registration's error.
fn function_refusal(error: CacheError) -> Report<CacheError> {
    let m = crate::metrics::handles();
    let counter = if matches!(error, CacheError::FunctionNotOnCache { .. }) {
        &m.query.function_forward_not_on_cache
    } else if matches!(error, CacheError::FunctionNotImmutable { .. }) {
        &m.query.function_forward_not_immutable
    } else if matches!(error, CacheError::FunctionInlinedElsewhere { .. }) {
        &m.query.function_forward_inlined_elsewhere
    } else {
        &m.query.function_forward_unknown
    };
    counter.increment(1);
    Report::from(error)
}

/// Ensure the query's tables exist in the cache and bind it to them under
/// the session's keying settings, with the user's LIMIT split off. The one
/// path to a query's canonical form: the fingerprint dispatch resolves and
/// the one registration asserts on both come from here.
async fn query_bind_canonical(
    core: &mut WriterCore,
    query: &SubstitutedQuery,
    keying: &KeyingSettings,
) -> CacheResult<CanonicalBinding> {
    let query = query.cacheable();
    // The session terms the proxy folded take their literals first (PGC-580),
    // so the canonical form holds the values the read was keyed on.
    let substituted;
    let mut inlined_calls = query.inlined_calls().to_vec();
    let query = if keying.term_values.is_empty() && !query.has_session_terms() {
        query.tree()
    } else {
        substituted = query_tree_term_fragments_replace(
            query.tree(),
            query.term_fragments(),
            &keying.term_values,
        )
        .map_err(|e| {
            Report::from(CacheError::SessionTermValues {
                reason: e.to_string().into(),
            })
        })?;
        &substituted
    };
    let (base_query, user_max_limit) = base_query_prepare(query);
    query_tables_ensure(core, &base_query, &keying.search_path).await?;
    let path = search_path(keying);
    let mut resolution =
        query_resolve_canonical(base_query, &core.cache.tables, &path, &keying.literals)
            .map_err(|e| e.context_transform(CacheError::from))
            .attach_loc("resolving query expression")?;
    // A secured relation's references take the policies that apply to the
    // read's role (PGC-113); the inlined form is the one the query is
    // registered and keyed under, and it may name tables of its own.
    if let Some(inlined) = core.rls_inline(&resolution.bound, keying).await? {
        policy_tables_ensure(core, &inlined.tree, &keying.search_path).await?;
        let path = search_path(keying);
        resolution =
            query_resolve_canonical(inlined.tree, &core.cache.tables, &path, &keying.literals)
                .map_err(|e| e.context_transform(CacheError::from))
                .attach_loc("resolving the query with its policies inlined")?;
        inlined_calls.extend(inlined.calls);
    }
    // A policy applied at two references records its calls twice.
    let mut seen = HashSet::new();
    inlined_calls.retain(|call| seen.insert(call.clone()));
    let function_oids = functions_resolve(
        core,
        resolution.bound.tree(),
        &search_path(keying),
        &inlined_calls,
    )
    .await?;
    // An inlined function is called all the same at origin: the hit needs
    // EXECUTE on it as on a call the tree still shows. The resolution is
    // this binding's alone until it is returned.
    if !inlined_calls.is_empty() {
        let Some(bound) = Arc::get_mut(&mut resolution.bound) else {
            return Err(Report::from(CacheError::CanonicalUncacheable {
                reason: "the resolution is shared before its privilege needs are complete".into(),
            }));
        };
        bound.privilege_functions_extend(inlined_calls.iter().map(|call| call.name.clone()));
    }
    Ok(CanonicalBinding {
        resolution,
        user_max_limit,
        function_oids,
    })
}

/// The fingerprint of a query under the session's keying settings, the hash
/// of its serve SQL (schema-qualified tables, canonical literals), with the
/// binding that produced it for the registration to reuse.
pub(super) async fn query_fingerprint_resolve(
    core: &mut WriterCore,
    query: &SubstitutedQuery,
    keying: &KeyingSettings,
) -> CacheResult<(Fingerprint, AliasResolution)> {
    let CanonicalBinding {
        resolution: CanonicalResolution { bound, literals },
        user_max_limit,
        function_oids,
    } = query_bind_canonical(core, query, keying)
        .await
        .attach_loc("resolving query expression for its fingerprint")?;
    let fingerprint = bound.fingerprint();
    Ok((
        fingerprint,
        AliasResolution {
            bound,
            function_oids,
            reference_only: literals.residual,
            user_max_limit,
        },
    ))
}

/// The binding the Resolve command left on the request's alias, when every
/// table it bound is still the catalog's entry and the table filter still
/// lets it be cached; a table replaced (schema change) or filtered out
/// since binds afresh against the current catalog and table filter.
fn alias_resolution_take(core: &WriterCore, request: &RegisterRequest) -> Option<AliasResolution> {
    let resolution = core
        .state_view
        .aliases
        .get_mut(&request.session_key)?
        .resolution
        .take()?;
    let current = resolution
        .bound
        .bindings()
        .slots()
        .iter()
        .all(|slot| match slot {
            TableSlot::Base { table, .. } => {
                core.table_verdict(&table.schema, &table.name) == TableVerdict::Cacheable
                    && core
                        .cache
                        .tables
                        .get1(&table.relation_oid)
                        .is_some_and(|catalog| Arc::ptr_eq(catalog.shared(), table))
            }
            TableSlot::Derived { .. } => true,
        });
    current.then_some(resolution)
}

fn search_path(keying: &KeyingSettings) -> Vec<&str> {
    keying.search_path.iter().map(EcoString::as_str).collect()
}

/// Render the serve shape once at registration (PGC-294): the per-shape
/// serve statement and its binds, which every cache hit splices in instead
/// of re-rendering the tree.
fn serve_shape_render(bound: &ResolvedQuery) -> SharedQueryShape {
    let render_start = Instant::now();
    let shape = Arc::new(bound.shape());
    crate::metrics::handles()
        .reg
        .resolve_deparse
        .record(render_start.elapsed().as_secs_f64());
    shape
}

/// `(max_limit, mv_limit)` for a resolved query and its decorrelated form:
/// the population cap of [`population_max_limit`], and the MV cap.
///
/// `mv_limit` caps the MV body to a top-N, independent of the population cap.
/// Only joins benefit (other reducers already collapse their input), and never
/// window functions — a windowed MV must store the full result because the
/// window depends on the whole partition.
fn resolution_limits(
    bound: &ResolvedQuery,
    decorrelated: Option<&ResolvedQuery>,
    aggregate_functions: &HashSet<EcoString>,
    user_max_limit: Option<u64>,
) -> (Option<u64>, Option<u64>) {
    let max_limit = population_max_limit(bound, decorrelated, aggregate_functions, user_max_limit);
    let query = bound.tree().root();
    let mv_limit = if query_has_join(query) && !query_has_window(query) {
        user_max_limit
    } else {
        None
    };
    (max_limit, mv_limit)
}

/// The rows a population needs for a read of `rows_needed` rows of `bound`:
/// the lesser of the query's own LIMIT and the read's. A set operation
/// populates per branch, which a row count of the result does not bound.
fn read_max_limit(
    bound: &ResolvedQuery,
    user_max_limit: Option<u64>,
    rows_needed: Option<u64>,
) -> Option<u64> {
    match (user_max_limit, rows_needed) {
        (Some(limit), Some(rows)) => Some(limit.min(rows)),
        (None, Some(rows)) if !matches!(bound.tree().root().body(), Body::SetOp(_)) => Some(rows),
        (limit, _) => limit,
    }
}

/// A query bound against the cache catalog: what the subsumption check reads.
/// A check-only miss nothing covers stops here, so the rest of the
/// resolution is never built for it.
pub(super) struct BoundQuery {
    pub(super) bound: SharedResolvedQuery,
    function_oids: Vec<FunctionOid>,
    user_max_limit: Option<u64>,
    reference_only: bool,
}

impl WriterRegistration {
    /// The query bound to its cache tables: the Resolve command's binding
    /// when its alias still holds it, else bound here (a pinned query, a
    /// re-registration, or a schema change since).
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub(super) async fn query_bind(
        &self,
        core: &mut WriterCore,
        request: &RegisterRequest,
    ) -> CacheResult<BoundQuery> {
        let AliasResolution {
            bound,
            function_oids,
            reference_only,
            user_max_limit,
        } = match alias_resolution_take(core, request) {
            Some(resolution) => resolution,
            None => {
                let bind_start = Instant::now();
                let CanonicalBinding {
                    resolution: CanonicalResolution { bound, literals },
                    user_max_limit,
                    function_oids,
                } = query_bind_canonical(core, &request.cacheable_query, &request.keying).await?;
                crate::metrics::handles()
                    .reg
                    .register_bind
                    .record(bind_start.elapsed().as_secs_f64());
                AliasResolution {
                    bound,
                    function_oids,
                    reference_only: literals.residual,
                    user_max_limit,
                }
            }
        };
        // A schema change since dispatch read the alias can bind a name to
        // another relation: registering that under the alias's fingerprint
        // would key one query's rows by another's identity.
        if bound.fingerprint() != request.fingerprint {
            return Err(CacheError::AliasStale.into());
        }
        let bound = query_pushdown(bound);
        let rows_needed = match request.rows_kept {
            Some(rows) if order_total(&bound, &self.aggregate_functions) => Some(rows),
            Some(_) | None => request.rows_needed,
        };
        let user_max_limit = read_max_limit(&bound, user_max_limit, rows_needed);

        bound
            .enum_order_dependence_check()
            .map_err(|e| e.context_transform(CacheError::from))
            .attach_loc("enum order-dependence gate")?;

        Ok(BoundQuery {
            bound,
            function_oids,
            user_max_limit,
            reference_only,
        })
    }

    /// Complete a bound query's resolution for its entry: render the serve
    /// shape, classify shape and limits, register the update queries and
    /// build the read facts.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub(super) fn query_resolve(
        &self,
        core: &mut WriterCore,
        fingerprint: Fingerprint,
        query: BoundQuery,
    ) -> CacheResult<QueryResolution> {
        let BoundQuery {
            bound,
            function_oids,
            user_max_limit,
            reference_only,
        } = query;

        let serve_shape = serve_shape_render(&bound);

        // Decorrelate once; the shape gate and admission read the result,
        // and `query_register` / MV setup reuse `shape_gate`.
        let decorrelated =
            query_decorrelate_checked(&bound, &self.aggregate_functions)?.map(Arc::new);
        let recompute_per_hit =
            query_tree_has_stable_call(bound.tree(), &**core.function_catalog.load());
        let shape_gate = shape_gate_classify(
            &bound,
            decorrelated.as_deref(),
            &self.aggregate_functions,
            recompute_per_hit,
        );
        let (max_limit, mv_limit) = resolution_limits(
            &bound,
            decorrelated.as_deref(),
            &self.aggregate_functions,
            user_max_limit,
        );

        let uq_start = Instant::now();
        let relation_oids = self.update_queries_register(
            core,
            AdmissionQuery {
                bound: &bound,
                decorrelated: decorrelated.as_ref(),
                fingerprint,
                has_limit: max_limit.is_some(),
                join_region: bound.predicates().join_region(),
            },
        )?;
        crate::metrics::handles()
            .reg
            .resolve_update_queries_register
            .record(uq_start.elapsed().as_secs_f64());

        let population = decorrelated.unwrap_or_else(|| Arc::clone(&bound));
        let read_facts = Arc::new(ReadFacts::build(&bound, &self.aggregate_functions));
        Ok(QueryResolution {
            serve_shape,
            relation_oids,
            function_oids,
            bound,
            read_facts,
            population,
            max_limit,
            mv_limit,
            shape_gate,
            reference_only,
        })
    }

    /// Run the pure admission analysis (decorrelation, per-table update
    /// queries, subsumer eligibility) and store the results: the update-query
    /// map plus the constraint indexes for sub-linear subsumption candidate
    /// lookup, and the query as a join parent when it can be one. Returns
    /// the relation OIDs that have update queries registered.
    fn update_queries_register(
        &self,
        core: &mut WriterCore,
        query: AdmissionQuery<'_>,
    ) -> CacheResult<Vec<Oid>> {
        let fingerprint = query.fingerprint;
        let has_limit = query.has_limit;
        let analysis = query_admission_analyze(
            query,
            &self.aggregate_functions,
            &core.cache.tables,
            AdmissionDepth::Full,
        )?;

        let mut relation_oids = Vec::new();
        let mut registrations: Vec<(Oid, Vec<UpdateQuery>)> = Vec::new();
        for admission in analysis.tables {
            let relation_oid = admission.relation_oid;
            let update_query = admission.update_query;
            match registrations
                .iter_mut()
                .find(|(oid, _)| *oid == relation_oid)
            {
                Some((_, group)) => group.push(update_query),
                None => registrations.push((relation_oid, vec![update_query])),
            }
            relation_oids.push(relation_oid);
        }
        for (relation_oid, group) in registrations {
            core.cache
                .update_queries
                .entry(relation_oid)
                .or_insert_with(|| UpdateQueries::new(relation_oid))
                .fingerprint_insert(fingerprint, group);
        }
        if let Some(region) = &analysis.join_region {
            core.cache
                .join_subsumers
                .fingerprint_insert(fingerprint, region, has_limit);
        }
        Ok(relation_oids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::mv_shape::tests::test_tables;

    /// A read's row count lowers the query's own LIMIT and stands in for a
    /// missing one, except over a set operation.
    #[test]
    fn test_read_max_limit() {
        let catalog = test_tables();
        let bound = |sql: &str| {
            ResolvedQuery::parse_resolve(sql, &catalog, &["public"]).expect("resolve query")
        };
        let select = bound("SELECT id FROM orders ORDER BY id");
        let union = bound("SELECT id FROM orders UNION SELECT id FROM users");

        assert_eq!(read_max_limit(&select, None, None), None);
        assert_eq!(read_max_limit(&select, Some(10), None), Some(10));
        assert_eq!(read_max_limit(&select, None, Some(4)), Some(4));
        assert_eq!(read_max_limit(&select, Some(10), Some(4)), Some(4));
        assert_eq!(read_max_limit(&select, Some(10), Some(40)), Some(10));
        assert_eq!(read_max_limit(&union, None, Some(4)), None);
    }
}
