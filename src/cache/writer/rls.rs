//! Row-level security by policy inlining (PGC-113). The writer loads each
//! secured relation's policies from origin, decides which apply to the role
//! a read runs as (attributes, ownership, `FORCE`, membership in the
//! policies' role lists, all origin's own answers), substitutes the folded
//! term fragments the read carries (the proxy folded them under the session
//! from this writer's publication, ADR-066), and ANDs the result onto the
//! relation's references before the query is resolved for its fingerprint. The inlined
//! predicate is an ordinary conjunct from then on: population, CDC and
//! serving need nothing more. What cannot be inlined is refused, and the
//! read forwards.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ecow::EcoString;
use tokio_postgres::Row;
use tracing::{debug, info, warn};

use super::core::WriterCore;
use crate::cache::query::CacheableQuery;
use crate::cache::refusals::RlsRefusal;
use crate::cache::types::{RlsPolicyTerms, RlsRelationTerms, RlsRelations};
use crate::cache::{CacheError, CacheResult, MapIntoReport, Report, ReportExt};
use crate::catalog::{Catalog, is_sql_form};
use crate::oid::Oid;
use crate::pg::identifier_quote_into;
use crate::query::ast::rope::{
    Body, NodeKind, NodeRef, QueryTree, Select, Source, TreeBuilder, View, Where,
};
use crate::query::ast::{BinaryOp, JoinType, NodeId, query_tree_parse};
use crate::query::keying_settings::{KeyingSettings, RlsKeying, RlsRelationFold};
use crate::query::resolve::{ColumnTarget, ResolvedQuery, TableSlot};
use crate::query::transform::{
    FoldedTerm, InlinedCall, SessionTermError, TermFoldError, query_tree_functions_inline,
    query_tree_setting_names, query_tree_term_fragments_replace_remapped,
};
use crate::result::error_chain_format;

/// Whether the writer's own role sees every row of a secured relation
/// (superuser or `BYPASSRLS`): what inlining relies on for population.
const RLS_BYPASS_SQL: &str =
    "SELECT r.rolsuper OR r.rolbypassrls FROM pg_roles r WHERE r.rolname = current_user";

/// Every relation origin applies row-level security to.
const RLS_TABLES_SQL: &str = "SELECT c.oid FROM pg_class c \
     WHERE c.relrowsecurity AND c.relkind IN ('r', 'p')";

const RLS_TABLE_SQL: &str = "SELECT n.nspname, c.relname, c.relrowsecurity \
     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = $1";

/// The policies a `SELECT` is subject to: `FOR SELECT` and `FOR ALL`, with
/// their USING expression deparsed under the connection's search_path.
const RLS_POLICIES_SQL: &str = "SELECT p.polname::text, p.polpermissive, \
            pg_get_expr(p.polqual, p.polrelid) \
     FROM pg_policy p \
     WHERE p.polrelid = $1 AND p.polqual IS NOT NULL AND p.polcmd IN ('r', '*') \
     ORDER BY p.polname";

/// Whether `$1` is exempt from `$2`'s policies (superuser, `BYPASSRLS`, or
/// the privileges of the owner without `FORCE`: origin's `object_ownercheck`
/// is `has_privs_of_role`, so a member of the owning role is exempt too), and
/// the policies whose role list it has the privileges of, as origin decides
/// (`has_privs_of_role`). No row: no such role or relation.
/// The version the next loaded table takes. Process-wide, not per writer:
/// a restarted writer loads every table afresh, and a fold the proxy took
/// under the previous writer's publication must pair with nothing.
static RLS_VERSIONS: AtomicU64 = AtomicU64::new(1);

const RLS_APPLICABILITY_SQL: &str = "SELECT c.relrowsecurity, \
            r.rolsuper OR r.rolbypassrls \
              OR (pg_has_role(r.oid, c.relowner, 'USAGE') AND NOT c.relforcerowsecurity), \
            p.polname::text, p.polpermissive, pg_get_expr(p.polqual, p.polrelid) \
     FROM pg_roles r CROSS JOIN pg_class c \
          LEFT JOIN pg_policy p ON p.polrelid = c.oid \
               AND p.polqual IS NOT NULL AND p.polcmd IN ('r', '*') \
               AND (0 = ANY(p.polroles) \
                    OR EXISTS (SELECT 1 FROM unnest(p.polroles) AS pr(oid) \
                                WHERE pg_has_role(r.oid, pr.oid, 'USAGE'))) \
     WHERE r.rolname = $1 AND c.oid = $2 \
     ORDER BY p.polname";

/// A policy's USING expression, parsed as the WHERE of `SELECT 1 FROM
/// <table>` with every table it names schema-qualified and its term
/// fragments found, shared with the publication the proxy folds from, and
/// the positions of the column references that are the policy table's own
/// (as opposed to a subquery's), which take the reference's qualifier when
/// inlined.
struct ParsedQual {
    terms: Arc<RlsPolicyTerms>,
    own_columns: HashSet<NodeId>,
    /// The sql functions whose bodies replaced the policy's calls
    /// (PGC-579): checked on the reading session's path and recorded on
    /// the entry like the query's own.
    inlined_calls: Vec<InlinedCall>,
}

/// A query with its applicable policies inlined, and the calls the policies'
/// bodies replaced.
pub(super) struct RlsInlined {
    pub(super) tree: QueryTree,
    pub(super) calls: Vec<InlinedCall>,
}

struct RlsPolicy {
    name: EcoString,
    permissive: bool,
    /// The USING expression as deparsed at the load, compared with origin's
    /// at each resolution: a change whose signal is still in flight.
    qual_text: EcoString,
    /// The parsed qual, or why it cannot be inlined.
    qual: Result<ParsedQual, EcoString>,
}

struct RlsTable {
    name: EcoString,
    /// The load this state came from, so a read keyed under an earlier
    /// publication of the policies is told apart.
    version: u64,
    policies: Vec<RlsPolicy>,
}

/// The secured relations the writer knows, by relation OID.
#[derive(Default)]
pub(super) struct RlsCatalog {
    tables: HashMap<Oid, RlsTable>,
    /// Whether pgcache's role bypasses the policies. Without it a population
    /// of an inlined query would still be filtered by origin for pgcache's
    /// own role, so nothing secured is inlined and such reads forward.
    population_bypasses: bool,
}

/// One policy origin applies to a role's SELECT, as its catalog holds it now.
struct ApplicablePolicy {
    name: EcoString,
    permissive: bool,
    qual: EcoString,
}

/// What origin does with a role's read of a secured relation.
enum Applicability {
    /// Not secured after all, or the role bypasses the policies.
    Exempt,
    /// The SELECT policies whose role list the role has the privileges of.
    Policies(Vec<ApplicablePolicy>),
}

/// One policy's predicate, ready to inline under a reference's qualifier.
struct InlinedPolicy {
    tree: QueryTree,
    own_columns: HashSet<NodeId>,
    permissive: bool,
}

/// The predicates to AND onto one table reference.
struct ReferencePredicate {
    qualifier: EcoString,
    /// At least one, or there is no predicate: no permissive policy is
    /// default deny, decided before this is built.
    permissive: Vec<InlinedPolicy>,
    restrictive: Vec<InlinedPolicy>,
}

impl ReferencePredicate {
    /// `None` when no policy is permissive: the reference admits no row.
    fn new(qualifier: EcoString, policies: Vec<InlinedPolicy>) -> Option<Self> {
        let (permissive, restrictive): (Vec<_>, Vec<_>) =
            policies.into_iter().partition(|policy| policy.permissive);
        (!permissive.is_empty()).then_some(Self {
            qualifier,
            permissive,
            restrictive,
        })
    }
}

impl WriterCore {
    /// Load every secured relation's policies at writer start and publish
    /// their names, so a connection's first read over one is keyed on the
    /// session values the policies read. A relation that fails to load is
    /// skipped and loaded again at its first registration.
    pub(super) async fn rls_startup_load(&mut self) -> CacheResult<()> {
        self.rls.population_bypasses = self.rls_bypass_read().await?;
        let rows = self
            .db_origin
            .query(RLS_TABLES_SQL, &[])
            .await
            .map_into_report::<CacheError>()
            .attach_loc("listing the relations with row-level security")?;
        if !rows.is_empty() && !self.rls.population_bypasses {
            warn!(
                secured_relations = rows.len(),
                "pgcache's role cannot bypass row-level security: reads over secured relations \
                 forward until it is a superuser or has BYPASSRLS"
            );
        }
        for row in &rows {
            let oid: Oid = row.try_get(0).map_into_report::<CacheError>()?;
            if let Err(e) = self.rls_table_load(oid).await {
                warn!(
                    relation_oid = %oid,
                    "loading a secured relation's policies failed, retried at its first read: {}",
                    error_chain_format(e.current_context())
                );
            }
        }
        self.rls_relations_publish();
        Ok(())
    }

    async fn rls_bypass_read(&self) -> CacheResult<bool> {
        let bypass = self
            .db_origin
            .query_one(RLS_BYPASS_SQL, &[])
            .await
            .map_into_report::<CacheError>()
            .attach_loc("reading whether the writer's role bypasses row-level security")?;
        bypass.try_get(0).map_into_report::<CacheError>()
    }

    /// Read the writer's bypass again after the role poll saw the role
    /// catalog change: an `ALTER ROLE` on pgcache's own role takes effect
    /// without a restart. A read that fails keeps the last value; a
    /// population under a role that lost its bypass fails on its own.
    pub(super) async fn rls_bypass_refresh(&mut self) {
        match self.rls_bypass_read().await {
            Ok(bypasses) if bypasses == self.rls.population_bypasses => {}
            Ok(true) => {
                info!(
                    "pgcache's role now bypasses row-level security: secured relations are cached"
                );
                self.rls.population_bypasses = true;
            }
            Ok(false) => {
                warn!(
                    "pgcache's role no longer bypasses row-level security: reads over secured \
                     relations forward until it is a superuser or has BYPASSRLS"
                );
                self.rls.population_bypasses = false;
            }
            Err(e) => debug!(
                "reading the writer's row-level security bypass failed, kept as before: {}",
                error_chain_format(e.current_context())
            ),
        }
    }

    /// A secured relation's policies changed, or it stopped or started being
    /// secured: reload it, republish the names, and drop every alias whose
    /// inlined form may have changed with it.
    pub(super) async fn rls_table_reload(&mut self, relation_oid: Oid) -> CacheResult<()> {
        let was_secured = self.rls.tables.contains_key(&relation_oid);
        let secured = self.rls_table_load(relation_oid).await?;
        // An unsecured table's ALTER changes nothing an alias depends on.
        if was_secured || secured {
            self.rls_relations_publish();
            self.rls_outcomes_forget();
        }
        Ok(())
    }

    /// Every loaded relation's policies parsed again, after the function
    /// catalog changed: a qual's calls are qualified against the catalog at
    /// parse time, so a function renamed or moved since, or one the catalog
    /// lacked, leaves a verdict only a fresh parse corrects. A relation whose
    /// read fails is forgotten and loaded again at its first read, as at
    /// startup; the signal that brought the change is not failed over it.
    pub(super) async fn rls_policies_reparse(&mut self) {
        let loaded: Vec<Oid> = self.rls.tables.keys().copied().collect();
        if loaded.is_empty() {
            return;
        }
        for relation_oid in loaded {
            if let Err(e) = self.rls_table_load(relation_oid).await {
                self.rls.tables.remove(&relation_oid);
                warn!(
                    relation_oid = %relation_oid,
                    "reparsing a secured relation's policies failed, retried at its first read: {}",
                    error_chain_format(e.current_context())
                );
            }
        }
        self.rls_relations_publish();
        self.rls_outcomes_forget();
    }

    /// The relation a policy signal names, from origin's catalog: the one
    /// place the writer learns of a relation it has never cached or loaded.
    pub(super) async fn rls_table_oid_lookup(
        &self,
        schema: &str,
        name: &str,
    ) -> CacheResult<Option<Oid>> {
        let row = self
            .db_origin
            .query_opt(
                "SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2",
                &[&schema, &name],
            )
            .await
            .map_into_report::<CacheError>()
            .attach_loc("resolving a policy's table")?;
        row.map(|row| row.try_get(0).map_into_report::<CacheError>())
            .transpose()
    }

    /// Forget what resolving a read under an RLS context left behind: every
    /// alias keyed with one (PGC-113) and every refusal recorded for a role
    /// (ADR-074). The next read under each resolves again, onto the same
    /// fingerprint or refusal when nothing changed for it.
    pub(super) fn rls_outcomes_forget(&self) {
        self.state_view.aliases.retain(|_, alias| !alias.rls);
        self.state_view.refusals.policies_changed();
    }

    /// Remember that `role`'s reads of the secured table at `reference` are
    /// refused, under the name the read wrote it by.
    fn rls_refusal_record(
        &self,
        bound: &ResolvedQuery,
        reference: NodeId,
        keying: &KeyingSettings,
        role: &str,
        refusal: RlsRefusal,
    ) {
        let NodeKind::Table { schema, name, .. } = &bound.tree().node(reference).kind else {
            debug_assert!(false, "a secured reference is a table node");
            return;
        };
        self.state_view.refusals.role_record(
            &keying.search_path,
            (!schema.is_empty()).then_some(schema.as_str()),
            name,
            role,
            refusal,
        );
    }

    fn rls_relations_publish(&self) {
        let relations = RlsRelations::new(self.rls.tables.iter().map(|(oid, table)| {
            Arc::new(RlsRelationTerms::new(
                table.name.clone(),
                *oid,
                table.version,
                table
                    .policies
                    .iter()
                    .filter_map(|policy| policy.qual.as_ref().ok())
                    .map(|parsed| Arc::clone(&parsed.terms))
                    .collect(),
            ))
        }));
        self.state_view.rls_relations.store(Arc::new(relations));
    }

    /// Load (or drop, when origin no longer secures it) one relation's
    /// policies. Each USING expression is parsed and bound against the
    /// tables it names; one the converter cannot model is kept as
    /// uninlinable, so the relation's reads forward while its name is
    /// still published.
    async fn rls_table_load(&mut self, relation_oid: Oid) -> CacheResult<bool> {
        let Some(row) = self
            .db_origin
            .query_opt(RLS_TABLE_SQL, &[&relation_oid])
            .await
            .map_into_report::<CacheError>()
            .attach_loc("reading a secured relation")?
        else {
            self.rls.tables.remove(&relation_oid);
            return Ok(false);
        };
        let schema: &str = row.try_get(0).map_into_report::<CacheError>()?;
        let name: &str = row.try_get(1).map_into_report::<CacheError>()?;
        let secured: bool = row.try_get(2).map_into_report::<CacheError>()?;
        if !secured {
            self.rls.tables.remove(&relation_oid);
            return Ok(false);
        }
        let (schema, name) = (EcoString::from(schema), EcoString::from(name));
        let rows = self
            .db_origin
            .query(RLS_POLICIES_SQL, &[&relation_oid])
            .await
            .map_into_report::<CacheError>()
            .attach_loc("reading a relation's policies")?;
        let mut policies = Vec::with_capacity(rows.len());
        for row in &rows {
            policies.push(
                self.rls_policy_build(row, relation_oid, &schema, &name)
                    .await?,
            );
        }
        debug!(
            relation_oid = %relation_oid,
            policies = policies.len(),
            "loaded a secured relation's policies"
        );
        self.rls.tables.insert(
            relation_oid,
            RlsTable {
                name,
                version: RLS_VERSIONS.fetch_add(1, Ordering::Relaxed),
                policies,
            },
        );
        Ok(true)
    }

    async fn rls_policy_build(
        &mut self,
        row: &Row,
        relation_oid: Oid,
        schema: &str,
        name: &str,
    ) -> CacheResult<RlsPolicy> {
        let policy_name: &str = row.try_get(0).map_into_report::<CacheError>()?;
        let permissive: bool = row.try_get(1).map_into_report::<CacheError>()?;
        let qual: &str = row.try_get(2).map_into_report::<CacheError>()?;
        let qual_text = EcoString::from(qual);
        let qual = self
            .rls_qual_parse(qual, policy_name, relation_oid, schema, name)
            .await
            .map_err(|reason| {
                debug!(
                    relation_oid = %relation_oid,
                    policy = policy_name,
                    "policy cannot be inlined: {reason}"
                );
                reason
            });
        Ok(RlsPolicy {
            name: EcoString::from(policy_name),
            permissive,
            qual_text,
            qual,
        })
    }

    /// `qual` as the WHERE of a one-table SELECT, its table and function
    /// names schema-qualified as the writer's connection resolves them (the
    /// context `pg_get_expr` deparsed them under), bound to find the
    /// policy table's own column references. A catalog read failure is an
    /// uninlinable policy, not a failed load.
    async fn rls_qual_parse(
        &mut self,
        qual: &str,
        policy_name: &str,
        relation_oid: Oid,
        schema: &str,
        name: &str,
    ) -> Result<ParsedQual, EcoString> {
        let mut sql = String::with_capacity(qual.len() + 48);
        sql.push_str("SELECT 1 FROM ");
        identifier_quote_into(schema, &mut sql);
        sql.push('.');
        identifier_quote_into(name, &mut sql);
        sql.push_str(" WHERE ");
        sql.push_str(qual);
        let tree = query_tree_parse(&sql).map_err(|e| EcoString::from(e.to_string()))?;
        let qualified = self.rls_names_qualify(&tree).await?;
        // A call of a sql function takes its body (PGC-579), qualified first
        // so the body is the function the policy means; a body's own bare
        // calls and tables resolve on the reading session's path, as at
        // origin.
        let (qualified, inlined_calls) =
            match query_tree_functions_inline(&qualified, &**self.function_catalog.load()) {
                Ok(Some(inlined)) => (inlined.tree, inlined.calls),
                Ok(None) => (qualified, Vec::new()),
                Err(e) => return Err(EcoString::from(e.to_string())),
            };
        // A second reference to the policy table is a different row set than
        // the one the predicate filters; not modelled here.
        let self_references = qualified
            .table_names()
            .filter(|(table_schema, table_name)| {
                *table_schema == Some(schema) && *table_name == name
            })
            .count();
        if self_references > 1 {
            return Err("the policy reads its own table in a subquery".into());
        }
        let mut catalog = Catalog::new();
        for (table_schema, table_name) in qualified.table_names() {
            let Some(table_schema) = table_schema else {
                return Err("a table the policy reads has no schema".into());
            };
            if catalog.contains_key2(&(table_schema, table_name)) {
                continue;
            }
            let metadata = self
                .query_table_metadata(table_schema, table_name)
                .await
                .map_err(|e| EcoString::from(error_chain_format(e.current_context())))?;
            // Origin applies another secured table's own policies to the
            // subquery too, which is not modelled here.
            if metadata.relation_oid != relation_oid && metadata.row_security {
                return Err(format!(
                    "the policy reads {}.{}, which has row-level security of its own",
                    metadata.schema, metadata.name
                )
                .into());
            }
            catalog.insert_overwrite(metadata.into());
        }
        let bound = ResolvedQuery::resolve(qualified, &catalog, &[])
            .map_err(|e| EcoString::from(error_chain_format(e.current_context())))?;
        // A built-in setting is not tracked per connection the way a custom
        // (dotted) one is, so its value at origin could differ from any the
        // read is keyed under.
        if let Some(name) = query_tree_setting_names(bound.tree()).find(|name| !name.contains('.'))
        {
            return Err(format!("the policy reads the built-in setting {name}").into());
        }
        Ok(parsed_qual_of(
            &bound,
            relation_oid,
            policy_name,
            inlined_calls,
        ))
    }

    /// `tree` with every bare table and function name given the schema it
    /// resolves to on the writer connection's search_path, the path
    /// `pg_get_expr` left it bare under. A policy holds its calls by oid;
    /// qualified, the inlined call names that oid for every session's
    /// resolution, the population and the cache database alike.
    async fn rls_names_qualify(&mut self, tree: &QueryTree) -> Result<QueryTree, EcoString> {
        let mut schemas: HashMap<EcoString, EcoString> = HashMap::new();
        for (schema, name) in tree.table_names() {
            if schema.is_some() || schemas.contains_key(name) {
                continue;
            }
            let path = Arc::clone(&self.origin_search_path);
            let resolved = self
                .schema_for_table_find(name, &path)
                .await
                .map_err(|e| EcoString::from(error_chain_format(e.current_context())))?;
            schemas.insert(EcoString::from(name), resolved);
        }
        let functions = self.rls_function_schemas(tree)?;
        if schemas.is_empty() && functions.is_empty() {
            return Ok(tree.clone());
        }
        let mut builder = TreeBuilder::new();
        tree_emit_mapped(&mut builder, tree.root().node_ref(), &|node| {
            if let NodeKind::Table {
                schema,
                name,
                alias,
                alias_column_count,
            } = node.kind()
                && schema.is_empty()
            {
                return schemas.get(name).map(|resolved| NodeKind::Table {
                    schema: resolved.clone(),
                    name: name.clone(),
                    alias: alias.clone(),
                    alias_column_count: *alias_column_count,
                });
            }
            if let NodeKind::Function {
                schema: None,
                name,
                arg_count,
                agg_star,
                agg_distinct,
                order_count,
                has_filter,
                has_over,
            } = node.kind()
            {
                return functions.get(&(name.clone(), *arg_count)).map(|resolved| {
                    NodeKind::Function {
                        schema: Some(resolved.clone()),
                        name: name.clone(),
                        arg_count: *arg_count,
                        agg_star: *agg_star,
                        agg_distinct: *agg_distinct,
                        order_count: *order_count,
                        has_filter: *has_filter,
                        has_over: *has_over,
                    }
                });
            }
            None
        });
        Ok(builder.finish().0)
    }

    /// The schema to qualify each bare function call with, by name and
    /// arity: the one its candidates on the writer connection's search_path
    /// share. A call only `pg_catalog` answers stays bare, since no session
    /// path can take it elsewhere; one with candidates in two schemas is
    /// not told apart by arity, and makes the policy uninlinable, as does
    /// one nothing answers.
    fn rls_function_schemas(
        &self,
        tree: &QueryTree,
    ) -> Result<HashMap<(EcoString, u32), EcoString>, EcoString> {
        let catalog = self.function_catalog.load();
        let path: Vec<&str> = self
            .origin_search_path
            .iter()
            .map(EcoString::as_str)
            .collect();
        let mut schemas: HashMap<(EcoString, u32), EcoString> = HashMap::new();
        for node in tree.nodes() {
            let NodeKind::Function {
                schema: None,
                name,
                arg_count,
                ..
            } = &node.kind
            else {
                continue;
            };
            let key = (name.clone(), *arg_count);
            if is_sql_form(name) || schemas.contains_key(&key) {
                continue;
            }
            let mut candidates = catalog
                .on_path(None, name, *arg_count, &path)
                .map(|row| row.schema.as_str());
            let Some(first) = candidates.next() else {
                return Err(format!(
                    "the policy calls {name}, which no function on the writer's search_path answers"
                )
                .into());
            };
            if candidates.any(|schema| schema != first) {
                return Err(format!(
                    "the policy calls {name}, which more than one schema on the writer's search_path holds"
                )
                .into());
            }
            if first != "pg_catalog" {
                schemas.insert(key, EcoString::from(first));
            }
        }
        Ok(schemas)
    }

    async fn rls_applicability(&self, role: &str, relation_oid: Oid) -> CacheResult<Applicability> {
        let rows = self
            .db_origin
            .query(RLS_APPLICABILITY_SQL, &[&role, &relation_oid])
            .await
            .map_into_report::<CacheError>()
            .attach_loc("reading a role's policy applicability")?;
        let Some(first) = rows.first() else {
            return Err(rls_refusal(CacheError::RlsRoleUnknown));
        };
        let secured: bool = first.try_get(0).map_into_report::<CacheError>()?;
        let exempt: bool = first.try_get(1).map_into_report::<CacheError>()?;
        if !secured || exempt {
            return Ok(Applicability::Exempt);
        }
        let mut policies = Vec::with_capacity(rows.len());
        for row in &rows {
            let Some(name) = row
                .try_get::<_, Option<&str>>(2)
                .map_into_report::<CacheError>()?
            else {
                continue;
            };
            let permissive: bool = row.try_get(3).map_into_report::<CacheError>()?;
            let qual: &str = row.try_get(4).map_into_report::<CacheError>()?;
            policies.push(ApplicablePolicy {
                name: EcoString::from(name),
                permissive,
                qual: EcoString::from(qual),
            });
        }
        Ok(Applicability::Policies(policies))
    }

    /// `bound` with the policies that apply to the read's role inlined onto
    /// every reference of a secured relation, or `None` when nothing is
    /// secured or the role is exempt everywhere. A read the writer cannot
    /// inline for is refused with the reason, counted, and forwards.
    pub(super) async fn rls_inline(
        &mut self,
        bound: &ResolvedQuery,
        keying: &KeyingSettings,
    ) -> CacheResult<Option<RlsInlined>> {
        let secured = secured_references(bound);
        if secured.is_empty() {
            return Ok(None);
        }
        if !self.rls.population_bypasses {
            let role = keying
                .rls
                .as_ref()
                .and_then(|rls| rls.current_user.as_ref());
            if let Some(role) = role {
                for (reference, _) in &secured {
                    let refusal = RlsRefusal::RoleCannotBypass;
                    self.rls_refusal_record(bound, *reference, keying, role, refusal);
                }
            }
            return Err(rls_refusal(CacheError::RlsRoleCannotBypass));
        }
        for (_, relation_oid) in &secured {
            if !self.rls.tables.contains_key(relation_oid) {
                self.rls_table_load(*relation_oid).await?;
                self.rls_relations_publish();
            }
        }
        let Some(rls) = &keying.rls else {
            // The proxy keyed the read without a context: its published
            // relation set predates this relation. The names are out now.
            return Err(rls_refusal(CacheError::RlsNoContext));
        };
        let Some(role) = &rls.current_user else {
            return Err(rls_refusal(CacheError::RlsRoleUnknown));
        };

        let mut predicates: HashMap<NodeId, ReferencePredicate> = HashMap::new();
        let mut applicability: HashMap<Oid, Applicability> = HashMap::new();
        let mut calls: Vec<InlinedCall> = Vec::new();
        for (reference, relation_oid) in &secured {
            if !applicability.contains_key(relation_oid) {
                let applies = self.rls_applicability(role, *relation_oid).await?;
                applicability.insert(*relation_oid, applies);
            }
            let Some(Applicability::Policies(applicable)) = applicability.get(relation_oid) else {
                continue;
            };
            if rls.row_security == Some(false) {
                return Err(rls_refusal(CacheError::RlsRowSecurityOff));
            }
            // A policy created or altered since the load, its signal still in
            // flight, would inline the old form: reload now, and the read is
            // keyed afresh under the new publication.
            let loaded = self
                .rls
                .tables
                .get(relation_oid)
                .is_some_and(|table| policies_loaded(table, applicable));
            if !loaded {
                self.rls_table_reload(*relation_oid).await?;
                return Err(rls_refusal(CacheError::RlsNoContext));
            }
            let Some(table) = self.rls.tables.get(relation_oid) else {
                return Err(rls_refusal(CacheError::RlsUnsupported {
                    reason: "a secured relation's policies are not loaded",
                }));
            };
            // The fold the proxy took from another publication of these
            // policies pairs with nothing here: the read forwards once and
            // is keyed afresh.
            let Some(folds) = rls_relation_fold(rls, *relation_oid, table.version) else {
                return Err(rls_refusal(CacheError::RlsNoContext));
            };
            let mut policies = Vec::new();
            for policy in &table.policies {
                if !applicable.iter().any(|applies| applies.name == policy.name) {
                    continue;
                }
                let parsed = match &policy.qual {
                    Ok(parsed) => parsed,
                    Err(reason) => {
                        let refusal = RlsRefusal::Uninlinable;
                        self.rls_refusal_record(bound, *reference, keying, role, refusal);
                        return Err(rls_refusal(CacheError::RlsUninlinable {
                            policy: policy.name.clone(),
                            reason: reason.clone(),
                        }));
                    }
                };
                let Some(fold) = folds.policies.iter().find(|fold| fold.name == policy.name) else {
                    return Err(rls_refusal(CacheError::RlsNoContext));
                };
                let inlined = policy_inline(parsed, &fold.values, policy.permissive)
                    .map_err(|e| rls_refusal(fold_error(e)))?;
                calls.extend(parsed.inlined_calls.iter().cloned());
                // The verdict is on the policy's functions and structure, the
                // same whatever values the session folded in.
                if let Err(e) =
                    CacheableQuery::cacheable(&inlined.tree, &**self.function_catalog.load())
                {
                    let refusal = RlsRefusal::Uninlinable;
                    self.rls_refusal_record(bound, *reference, keying, role, refusal);
                    return Err(rls_refusal(CacheError::RlsUninlinable {
                        policy: policy.name.clone(),
                        reason: EcoString::from(e.to_string()),
                    }));
                }
                policies.push(inlined);
            }
            let qualifier = reference_qualifier(bound.tree(), *reference);
            let Some(predicate) = ReferencePredicate::new(qualifier, policies) else {
                let refusal = RlsRefusal::DefaultDeny;
                self.rls_refusal_record(bound, *reference, keying, role, refusal);
                return Err(rls_refusal(CacheError::RlsDefaultDeny));
            };
            predicates.insert(*reference, predicate);
        }
        if predicates.is_empty() {
            return Ok(None);
        }
        let tree = rls_rewrite(bound, &predicates)?;
        Ok(Some(RlsInlined { tree, calls }))
    }
}

/// A bound policy qual (`SELECT 1 FROM <table> WHERE <qual>`) with the
/// positions of the policy table's own column references.
fn parsed_qual_of(
    bound: &ResolvedQuery,
    relation_oid: Oid,
    policy_name: &str,
    inlined_calls: Vec<InlinedCall>,
) -> ParsedQual {
    let bindings = bound.bindings();
    let own_columns = bound
        .tree()
        .root()
        .node_ref()
        .subtree()
        .filter(|node| matches!(node.kind(), NodeKind::Column { .. }))
        .filter(|node| match bindings.column_by_id(node.id()) {
            Some(ColumnTarget::Column(binding)) => bindings
                .slot(binding.slot)
                .is_some_and(|slot| slot.table().relation_oid == relation_oid),
            Some(ColumnTarget::Merged(_) | ColumnTarget::Output) | None => false,
        })
        .map(|node| node.id())
        .collect();
    ParsedQual {
        terms: Arc::new(RlsPolicyTerms::new(
            EcoString::from(policy_name),
            bound.tree().clone(),
        )),
        own_columns,
        inlined_calls,
    }
}

/// `parsed` with `values` substituted for its fragments, ready to inline.
/// A fragment of several nodes becomes one leaf, so the own-column
/// positions follow the substitution through its remap.
fn policy_inline(
    parsed: &ParsedQual,
    values: &[FoldedTerm],
    permissive: bool,
) -> Result<InlinedPolicy, TermFoldError> {
    let (tree, remap) = query_tree_term_fragments_replace_remapped(
        &parsed.terms.tree,
        &parsed.terms.fragments,
        values,
    )?;
    let own_columns = parsed
        .own_columns
        .iter()
        .filter_map(|id| remap.new_id(*id))
        .collect();
    Ok(InlinedPolicy {
        tree,
        own_columns,
        permissive,
    })
}

/// The fold the proxy carried for `relation_oid`, when it was taken from
/// the publication `version`.
fn rls_relation_fold(rls: &RlsKeying, relation_oid: Oid, version: u64) -> Option<&RlsRelationFold> {
    rls.relations
        .iter()
        .find(|fold| fold.relation_oid == relation_oid && fold.version == version)
}

/// `bound` with each reference's predicate ANDed onto the WHERE of the
/// SELECT it belongs to.
fn rls_rewrite(
    bound: &ResolvedQuery,
    predicates: &HashMap<NodeId, ReferencePredicate>,
) -> CacheResult<QueryTree> {
    let plan = select_plan(bound.tree(), predicates)?;
    let mut inliner = Inliner {
        builder: TreeBuilder::over(bound.tree()),
        plan: &plan,
        predicates,
    };
    inliner.emit(bound.tree().root().node_ref());
    Ok(inliner.builder.finish().0)
}

/// Every base table reference of a secured relation: the `Table` node and
/// its relation.
fn secured_references(bound: &ResolvedQuery) -> Vec<(NodeId, Oid)> {
    let bindings = bound.bindings();
    bound
        .tree()
        .root()
        .node_ref()
        .subtree()
        .filter(|node| matches!(node.kind(), NodeKind::Table { .. }))
        .filter_map(|node| {
            let slot = bindings.slot(bindings.source(node.id())?)?;
            match slot {
                TableSlot::Base { table, .. } if table.row_security => {
                    Some((node.id(), table.relation_oid))
                }
                TableSlot::Base { .. } | TableSlot::Derived { .. } => None,
            }
        })
        .collect()
}

/// The name a reference's columns are qualified by: its alias, else the
/// table name.
fn reference_qualifier(tree: &QueryTree, reference: NodeId) -> EcoString {
    let NodeKind::Table { name, alias, .. } = &tree.node(reference).kind else {
        debug_assert!(false, "a secured reference is a table node");
        return EcoString::new();
    };
    if alias.is_empty() {
        name.clone()
    } else {
        alias.clone()
    }
}

/// Which SELECT each secured reference belongs to, and so takes its
/// predicate in its WHERE. A reference on the nullable side of an outer
/// join cannot take it there (origin filters the relation before the join
/// preserves the other side's rows), so such a read is refused.
fn select_plan(
    tree: &QueryTree,
    predicates: &HashMap<NodeId, ReferencePredicate>,
) -> CacheResult<HashMap<NodeId, Vec<NodeId>>> {
    let mut plan: HashMap<NodeId, Vec<NodeId>> = HashMap::new();
    for node in tree.root().node_ref().subtree() {
        if !matches!(node.kind(), NodeKind::Select { .. }) {
            continue;
        }
        let select = Select::from_ref(node);
        let mut references = Vec::new();
        for source in select.from() {
            source_references(source, false, &mut references);
        }
        for (reference, nullable) in references {
            if !predicates.contains_key(&reference) {
                continue;
            }
            if nullable {
                return Err(rls_refusal(CacheError::RlsUnsupported {
                    reason: "a secured relation on the nullable side of an outer join",
                }));
            }
            plan.entry(select.id()).or_default().push(reference);
        }
    }
    Ok(plan)
}

/// The base table references under `source` with whether each sits on a
/// side an outer join can null.
fn source_references(source: Source<'_>, nullable: bool, out: &mut Vec<(NodeId, bool)>) {
    match source {
        Source::Table(table) => out.push((table.id(), nullable)),
        Source::Join(join) => {
            let (left_nullable, right_nullable) = match join.join_type() {
                JoinType::Inner => (false, false),
                JoinType::Left => (false, true),
                JoinType::Right => (true, false),
                JoinType::Full => (true, true),
            };
            source_references(join.left(), nullable || left_nullable, out);
            source_references(join.right(), nullable || right_nullable, out);
        }
        // A derived table's own SELECT is planned on its own.
        Source::Subquery(_) | Source::CteRef(_) => {}
    }
}

/// The error a session term that cannot be substituted refuses the read with.
fn fold_error(error: TermFoldError) -> CacheError {
    match error {
        TermFoldError::Term(SessionTermError::UserUnknown) => CacheError::RlsRoleUnknown,
        TermFoldError::Term(
            SessionTermError::SettingUnknown { name } | SessionTermError::SettingUnset { name },
        ) => CacheError::RlsSettingUnknown { name },
        TermFoldError::Term(SessionTermError::ValueRejected { reason })
        | TermFoldError::Unfoldable { reason } => CacheError::RlsUnsupported { reason },
    }
}

/// Whether every policy origin applies is among the loaded ones, unchanged in
/// kind and expression. The loaded set may hold more: policies of other roles.
fn policies_loaded(table: &RlsTable, applicable: &[ApplicablePolicy]) -> bool {
    applicable.iter().all(|applies| {
        table.policies.iter().any(|policy| {
            policy.name == applies.name
                && policy.permissive == applies.permissive
                && policy.qual_text == applies.qual
        })
    })
}

/// Count a refusal by reason and wrap it as the registration's error.
fn rls_refusal(error: CacheError) -> Report<CacheError> {
    let m = crate::metrics::handles();
    let counter = if matches!(error, CacheError::RlsSettingUnknown { .. }) {
        &m.query.rls_forward_setting_unknown
    } else if matches!(error, CacheError::RlsDefaultDeny) {
        &m.query.rls_forward_default_deny
    } else if matches!(error, CacheError::RlsRowSecurityOff) {
        &m.query.rls_forward_row_security_off
    } else if matches!(
        error,
        CacheError::RlsUninlinable { .. } | CacheError::RlsRoleCannotBypass
    ) {
        &m.query.rls_skipped
    } else {
        &m.query.rls_forward_unsupported
    };
    counter.increment(1);
    Report::from(error)
}

/// Emit `node` and its subtree afresh, each node's kind through `map` (a
/// replacement kind, or the node's own).
fn tree_emit_mapped(
    builder: &mut TreeBuilder<'_>,
    node: NodeRef<'_>,
    map: &dyn Fn(NodeRef<'_>) -> Option<NodeKind>,
) {
    let kind = map(node).unwrap_or_else(|| node.kind().clone());
    let open = builder.open(kind);
    for child in node.children() {
        tree_emit_mapped(builder, child, map);
    }
    builder.close(open);
}

/// The rewrite: the base tree with each planned SELECT re-emitted, its
/// WHERE extended by the predicates of the secured references it holds.
struct Inliner<'t, 'p> {
    builder: TreeBuilder<'t>,
    plan: &'p HashMap<NodeId, Vec<NodeId>>,
    predicates: &'p HashMap<NodeId, ReferencePredicate>,
}

impl<'t> Inliner<'t, '_> {
    fn emit(&mut self, node: NodeRef<'t>) {
        if let Some(references) = self.plan.get(&node.id()) {
            self.select_emit(Select::from_ref(node), references);
        } else if !self.plan_within(node) {
            self.builder.keep(node.id());
        } else {
            let open = self.builder.open(node.kind().clone());
            for child in node.children() {
                self.emit(child);
            }
            self.builder.close(open);
        }
    }

    /// Whether a planned SELECT lies under `node`.
    fn plan_within(&self, node: NodeRef<'t>) -> bool {
        let start = node.id().index();
        let end = node.end() as usize;
        self.plan
            .keys()
            .any(|select| select.index() > start && select.index() < end)
    }

    fn select_emit(&mut self, select: Select<'t>, references: &[NodeId]) {
        let mut kind = select.node_ref().kind().clone();
        if let NodeKind::Select { has_where, .. } = &mut kind {
            *has_where = true;
        }
        let open = self.builder.open(kind);
        for item in select.items().into_iter().flatten() {
            self.emit(item.node_ref());
        }
        for source in select.from() {
            self.emit(source.node_ref());
        }
        let existing = select.where_clause();
        let count = usize::from(existing.is_some()) + references.len();
        self.where_chain_emit(existing, references, count);
        for column in select.group_by() {
            self.emit(column.node_ref());
        }
        if let Some(having) = select.having() {
            self.emit(having.node_ref());
        }
        self.builder.close(open);
    }

    /// The first `count` conjuncts (the existing WHERE, then one predicate
    /// per reference) as a left-associated AND chain.
    fn where_chain_emit(
        &mut self,
        existing: Option<Where<'t>>,
        references: &[NodeId],
        count: usize,
    ) {
        if count > 1 {
            let open = self.builder.open(NodeKind::Binary { op: BinaryOp::And });
            self.where_chain_emit(existing, references, count - 1);
            self.conjunct_emit(existing, references, count - 1);
            self.builder.close(open);
        } else {
            self.conjunct_emit(existing, references, 0);
        }
    }

    /// Conjunct `index`: 0 is the existing WHERE when there is one, the
    /// rest the references' predicates in order.
    fn conjunct_emit(&mut self, existing: Option<Where<'t>>, references: &[NodeId], index: usize) {
        let reference = match existing {
            Some(existing) if index == 0 => {
                self.emit(existing.node_ref());
                return;
            }
            Some(_) => index - 1,
            None => index,
        };
        let Some(predicate) = references
            .get(reference)
            .and_then(|reference| self.predicates.get(reference))
        else {
            debug_assert!(false, "every planned reference has a predicate");
            self.builder
                .leaf(NodeKind::Literal(crate::query::ast::LiteralValue::Boolean(
                    true,
                )));
            return;
        };
        self.predicate_emit(predicate);
    }

    /// `(p1 OR p2 …) AND r1 AND r2 …`: the permissive policies ORed, the
    /// restrictive ones ANDed on, as origin combines them.
    fn predicate_emit(&mut self, predicate: &ReferencePredicate) {
        let permissive: Vec<&InlinedPolicy> = predicate.permissive.iter().collect();
        let restrictive: Vec<&InlinedPolicy> = predicate.restrictive.iter().collect();
        let mut opens = Vec::with_capacity(restrictive.len());
        for _ in &restrictive {
            opens.push(self.builder.open(NodeKind::Binary { op: BinaryOp::And }));
        }
        self.policies_chain_emit(&permissive, BinaryOp::Or, &predicate.qualifier);
        for (policy, open) in restrictive.iter().zip(opens.into_iter().rev()) {
            self.policy_emit(policy, &predicate.qualifier);
            self.builder.close(open);
        }
    }

    fn policies_chain_emit(
        &mut self,
        policies: &[&InlinedPolicy],
        op: BinaryOp,
        qualifier: &EcoString,
    ) {
        let Some((last, init)) = policies.split_last() else {
            return;
        };
        if init.is_empty() {
            self.policy_emit(last, qualifier);
            return;
        }
        let open = self.builder.open(NodeKind::Binary { op });
        self.policies_chain_emit(init, op, qualifier);
        self.policy_emit(last, qualifier);
        self.builder.close(open);
    }

    /// A policy's WHERE, its own column references qualified by the
    /// reference's name. A source inside the policy (a subquery's table or
    /// alias) spelled like that name would capture them, so such a source
    /// is renamed, with the references to it, before the policy is emitted.
    fn policy_emit(&mut self, policy: &InlinedPolicy, qualifier: &EcoString) {
        let Body::Select(select) = policy.tree.root().body() else {
            debug_assert!(false, "a policy qual is parsed as a SELECT");
            return;
        };
        let Some(where_clause) = select.where_clause() else {
            debug_assert!(false, "a policy qual is parsed with a WHERE");
            return;
        };
        let shadowed = where_clause
            .node_ref()
            .subtree()
            .any(|node| source_qualifier(node.kind()).is_some_and(|name| name == qualifier));
        let renamed = EcoString::from(SHADOW_RENAME);
        tree_emit_mapped(&mut self.builder, where_clause.node_ref(), &|node| {
            let kind = node.kind();
            if let NodeKind::Column { column, .. } = kind
                && policy.own_columns.contains(&node.id())
            {
                return Some(NodeKind::Column {
                    table: Some(qualifier.clone()),
                    column: column.clone(),
                });
            }
            if !shadowed {
                return None;
            }
            if let NodeKind::Column {
                table: Some(table),
                column,
            } = kind
                && table == qualifier
            {
                return Some(NodeKind::Column {
                    table: Some(renamed.clone()),
                    column: column.clone(),
                });
            }
            if source_qualifier(kind) != Some(qualifier) {
                return None;
            }
            source_renamed(kind, &renamed)
        });
    }
}

/// The alias a source inside a policy is renamed to when it would shadow
/// the outer reference's qualifier. Not an identifier a client would write.
const SHADOW_RENAME: &str = "__pgcache_rls";

/// The name a FROM source's columns are qualified by, when the node is one.
fn source_qualifier(kind: &NodeKind) -> Option<&EcoString> {
    if let NodeKind::Table { name, alias, .. } = kind {
        return Some(if alias.is_empty() { name } else { alias });
    }
    if let NodeKind::Subquery { alias, .. } | NodeKind::CteRef { alias, .. } = kind {
        return alias.as_ref();
    }
    None
}

/// A FROM source under the alias `renamed`; `None` for any other node.
fn source_renamed(kind: &NodeKind, renamed: &EcoString) -> Option<NodeKind> {
    if let NodeKind::Table {
        schema,
        name,
        alias_column_count,
        ..
    } = kind
    {
        return Some(NodeKind::Table {
            schema: schema.clone(),
            name: name.clone(),
            alias: renamed.clone(),
            alias_column_count: *alias_column_count,
        });
    }
    if let NodeKind::Subquery {
        lateral,
        alias_column_count,
        kind: subquery_kind,
        ..
    } = kind
    {
        return Some(NodeKind::Subquery {
            lateral: *lateral,
            alias: Some(renamed.clone()),
            alias_column_count: *alias_column_count,
            kind: *subquery_kind,
        });
    }
    if let NodeKind::CteRef {
        cte_name,
        column_alias_count,
        materialization,
        alias_column_count,
        ..
    } = kind
    {
        return Some(NodeKind::CteRef {
            cte_name: cte_name.clone(),
            column_alias_count: *column_alias_count,
            materialization: *materialization,
            alias: Some(renamed.clone()),
            alias_column_count: *alias_column_count,
        });
    }
    None
}

#[cfg(test)]
mod tests {
    use iddqd::BiHashMap;
    use postgres_types::Type;

    use super::*;
    use crate::catalog::{
        ColumnCollation, ColumnMetadata, ColumnPosition, TableMetadata, TypeModifier,
    };
    use crate::oid::TypeOid;
    use crate::query::ast::LiteralValue;
    use crate::query::keying_settings::RlsPolicyFold;

    /// `docs` (secured) and `memberships`, text columns, OIDs 1001 and 1002.
    fn catalog() -> Catalog {
        let specs: [(&str, &[&str], bool); 2] = [
            ("docs", &["id", "tenant", "owner"], true),
            ("memberships", &["user_name", "tenant"], false),
        ];
        let mut tables = BiHashMap::new();
        for (oid, (name, columns, secured)) in (1001..).zip(specs) {
            let store = columns
                .iter()
                .enumerate()
                .map(|(i, column)| ColumnMetadata {
                    name: (*column).into(),
                    position: ColumnPosition::from_index(i).expect("column position in range"),
                    type_oid: TypeOid::from_raw(25),
                    data_type: Type::TEXT,
                    type_name: "text".into(),
                    cache_type_name: "text".into(),
                    type_modifier: TypeModifier::NONE,
                    is_primary_key: i == 0,
                    collation: ColumnCollation::BYTES,
                });
            let mut metadata = TableMetadata::for_test(name, oid, store);
            metadata.row_security = secured;
            tables.insert_overwrite(metadata.into());
        }
        tables
    }

    fn bind(sql: &str, tables: &Catalog) -> ResolvedQuery {
        ResolvedQuery::parse_resolve(sql, tables, &["public"])
            .unwrap_or_else(|e| panic!("{sql} resolves: {e:?}"))
    }

    /// A policy over `docs` with `values` substituted for its fragments.
    fn policy_with(
        qual: &str,
        values: &[FoldedTerm],
        permissive: bool,
        tables: &Catalog,
    ) -> InlinedPolicy {
        let bound = bind(&format!("SELECT 1 FROM docs WHERE {qual}"), tables);
        let parsed = parsed_qual_of(&bound, Oid::from_raw(1001), "policy", Vec::new());
        policy_inline(&parsed, values, permissive).expect("the values pair with the fragments")
    }

    fn policy(qual: &str, permissive: bool, tables: &Catalog) -> InlinedPolicy {
        policy_with(qual, &[], permissive, tables)
    }

    /// `sql` rewritten with `policies` on every reference of `docs`.
    fn rewrite(sql: &str, policies: Vec<InlinedPolicy>) -> CacheResult<String> {
        let tables = catalog();
        let bound = bind(sql, &tables);
        let predicates: HashMap<NodeId, ReferencePredicate> = secured_references(&bound)
            .into_iter()
            .map(|(reference, _)| {
                let policies = policies
                    .iter()
                    .map(|p| InlinedPolicy {
                        tree: p.tree.clone(),
                        own_columns: p.own_columns.clone(),
                        permissive: p.permissive,
                    })
                    .collect();
                let qualifier = reference_qualifier(bound.tree(), reference);
                let predicate =
                    ReferencePredicate::new(qualifier, policies).expect("a permissive policy");
                (reference, predicate)
            })
            .collect();
        Ok(rls_rewrite(&bound, &predicates)?.sql())
    }

    /// A fold pairs with a relation's policies only when the proxy took it
    /// from the publication the writer holds now; another version, or a
    /// relation the fold does not carry, pairs with nothing.
    #[test]
    fn test_relation_fold_pairs_by_oid_and_version() {
        let fold = |oid: u32, version: u64| RlsRelationFold {
            relation_oid: Oid::from_raw(oid),
            version,
            policies: vec![RlsPolicyFold {
                name: "tenant".into(),
                values: vec![FoldedTerm::Value(LiteralValue::String("7".into()))],
            }],
        };
        let rls = RlsKeying {
            current_user: Some("alice".into()),
            row_security: Some(true),
            relations: vec![fold(1001, 3), fold(1002, 1)],
        };
        assert!(rls_relation_fold(&rls, Oid::from_raw(1001), 3).is_some());
        assert!(rls_relation_fold(&rls, Oid::from_raw(1002), 1).is_some());
        assert!(rls_relation_fold(&rls, Oid::from_raw(1001), 4).is_none());
        assert!(rls_relation_fold(&rls, Oid::from_raw(1003), 1).is_none());
    }

    /// A fragment of several nodes (`current_setting(…)::int`) substitutes
    /// to one leaf, moving every position after it: the own columns still
    /// take the reference's qualifier.
    #[test]
    fn test_own_columns_after_a_fragment_follow_the_substitution() {
        let tables = catalog();
        let tenant = policy_with(
            "tenant = current_setting('app.tenant')::int AND owner = 'alice'",
            &[FoldedTerm::Value(LiteralValue::StringWithCast(
                "7".into(),
                "int4".into(),
            ))],
            true,
            &tables,
        );
        assert_eq!(
            rewrite("SELECT id FROM docs d", vec![tenant]).expect("rewrites"),
            "SELECT id FROM docs d WHERE d.tenant = '7'::int4 AND d.owner = 'alice'"
        );
    }

    #[test]
    fn test_policy_is_anded_onto_the_where_under_the_reference_qualifier() {
        let tables = catalog();
        let tenant = policy("tenant = '7'", true, &tables);
        assert_eq!(
            rewrite("SELECT id FROM docs d WHERE id = '1'", vec![tenant]).expect("rewrites"),
            "SELECT id FROM docs d WHERE id = '1' AND d.tenant = '7'"
        );
        let tenant = policy("tenant = '7'", true, &tables);
        assert_eq!(
            rewrite("SELECT id FROM docs", vec![tenant]).expect("rewrites"),
            "SELECT id FROM docs WHERE docs.tenant = '7'"
        );
    }

    #[test]
    fn test_permissive_policies_or_and_restrictive_policies_and() {
        let tables = catalog();
        let rewritten = rewrite(
            "SELECT id FROM docs",
            vec![
                policy("tenant = '7'", true, &tables),
                policy("owner = 'alice'", true, &tables),
                policy("owner <> 'nobody'", false, &tables),
            ],
        )
        .expect("rewrites");
        assert_eq!(
            rewritten,
            "SELECT id FROM docs WHERE (docs.tenant = '7' OR docs.owner = 'alice') AND docs.owner != 'nobody'"
        );
    }

    #[test]
    fn test_policy_subquery_keeps_its_own_tables_and_requalifies_the_outer_column() {
        let tables = catalog();
        let membership = policy(
            "EXISTS (SELECT 1 FROM memberships m WHERE m.user_name = 'alice' AND m.tenant = docs.tenant)",
            true,
            &tables,
        );
        let rewritten = rewrite("SELECT id FROM docs d", vec![membership]).expect("rewrites");
        assert!(
            rewritten.contains("m.user_name = 'alice' AND m.tenant = d.tenant"),
            "{rewritten}"
        );
    }

    /// A source inside the policy spelled like the outer reference's alias
    /// would capture the requalified outer columns; it is renamed instead.
    #[test]
    fn test_policy_source_shadowing_the_reference_alias_is_renamed() {
        let tables = catalog();
        let membership = policy(
            "EXISTS (SELECT 1 FROM memberships m WHERE m.user_name = 'alice' AND m.tenant = docs.tenant)",
            true,
            &tables,
        );
        let rewritten = rewrite("SELECT id FROM docs m", vec![membership]).expect("rewrites");
        assert_eq!(
            rewritten,
            "SELECT id FROM docs m WHERE EXISTS (SELECT 1 FROM memberships __pgcache_rls \
             WHERE __pgcache_rls.user_name = 'alice' AND __pgcache_rls.tenant = m.tenant)"
        );
    }

    #[test]
    fn test_secured_reference_in_an_inner_join_takes_the_predicate_in_the_where() {
        let tables = catalog();
        let tenant = policy("tenant = '7'", true, &tables);
        let rewritten = rewrite(
            "SELECT d.id FROM memberships m JOIN docs d ON d.tenant = m.tenant WHERE m.user_name = 'a'",
            vec![tenant],
        )
        .expect("rewrites");
        assert!(
            rewritten.ends_with("WHERE m.user_name = 'a' AND d.tenant = '7'"),
            "{rewritten}"
        );
    }

    #[test]
    fn test_secured_reference_on_the_nullable_side_of_an_outer_join_is_refused() {
        let tables = catalog();
        let tenant = policy("tenant = '7'", true, &tables);
        let refused = rewrite(
            "SELECT m.user_name FROM memberships m LEFT JOIN docs d ON d.tenant = m.tenant",
            vec![tenant],
        );
        assert!(
            matches!(
                refused.as_ref().map_err(|e| e.current_context()),
                Err(CacheError::RlsUnsupported { .. })
            ),
            "{refused:?}"
        );
        // The preserved side takes it as usual.
        let tenant = policy("tenant = '7'", true, &tables);
        let rewritten = rewrite(
            "SELECT d.id FROM docs d LEFT JOIN memberships m ON m.tenant = d.tenant",
            vec![tenant],
        )
        .expect("rewrites");
        assert!(rewritten.ends_with("WHERE d.tenant = '7'"), "{rewritten}");
    }
}
