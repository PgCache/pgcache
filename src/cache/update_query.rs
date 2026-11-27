use std::collections::HashMap;
#[cfg(feature = "proxy")]
use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use ecow::EcoString;
use iddqd::{IdHashItem, id_upcast};
use rootcause::Report;
#[cfg(feature = "proxy")]
use smallvec::SmallVec;

use crate::cache::{CacheError, CacheResult};
use crate::catalog::ColumnMask;
#[cfg(feature = "proxy")]
use crate::id_hash::BuildIdHasher;
use crate::id_hash::impl_id_hashable;
use crate::oid::Oid;
use crate::query::ast::NodeId;
use crate::query::compiled_predicate::CompiledPredicate;
#[cfg(feature = "proxy")]
use crate::query::constraint_index::ColumnForms;
use crate::query::constraint_index::ConstraintIndex;
use crate::query::constraints::TableRanges;
use crate::query::predicates::RelationPredicates;
use crate::query::resolve::{QueryBranch, ResolvedQuery};
use crate::query::transform::PgEvalTemplate;
use crate::query::{Fingerprint, FingerprintMap, FingerprintSet};

/// The kind of subquery context a table was found in.
/// Determines invalidation behavior based on whether the subquery's
/// result set growing or shrinking affects the outer query.
#[derive(Debug, Clone, Copy, PartialEq, Hash)]
pub enum SubqueryKind {
    /// IN, EXISTS, FROM subquery, CTE.
    /// Set growth → outer result grows → invalidate.
    /// Set shrink → outer result shrinks → skip.
    Inclusion,
    /// NOT IN (<> ALL), NOT EXISTS.
    /// Set growth → outer result shrinks → skip.
    /// Set shrink → outer result grows → invalidate.
    Exclusion,
    /// Scalar subquery returning a single value.
    /// Any change → invalidate.
    Scalar,
}

/// Strategy for evaluating an update query's WHERE clause during CDC handling.
///
/// Determined once at registration time based on the shape of the resolved query.
/// `LocalEval` rows skip per-query PG round-trips; `PgEval` rows fall through to
/// the `INSERT ... WHERE EXISTS` dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateEvalStrategy {
    /// WHERE clause is fully representable by the Rust evaluator and can be
    /// decided against a single CDC row without touching the cache DB.
    LocalEval,
    /// WHERE clause shape is not representable by the Rust evaluator (subqueries,
    /// GROUP BY/HAVING, unsupported expressions, multi-table, or non-FromClause
    /// source). CDC must use the per-query `INSERT ... WHERE EXISTS` path.
    PgEval,
}

/// Who decides whether a changed row belongs to an update query, and how
/// many rows a decision takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MembershipEval {
    /// The Rust evaluator, against the row.
    Local,
    /// The cache database, many rows to a statement (PGC-241).
    Batched,
    /// The cache database, a row at a time.
    PerRow,
}

/// One ORDER BY key of a LIMIT-windowed query, resolved to a plain local
/// column with PG's sort semantics made explicit (`Default` null ordering is
/// resolved at construction: NULLs sort as larger than every value, so
/// ASC → last, DESC → first). Consumed by the direction-aware window
/// invalidation check (PGC-334).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderByKey {
    pub column: EcoString,
    pub descending: bool,
    pub nulls_first: bool,
}

/// One column's result of the CDC row-change lookup. `changed` mirrors the
/// `IS DISTINCT FROM` projection; the ordering fields are populated only for
/// columns in the relation's `limit_order_columns` union and feed the
/// window-direction check (PGC-334). `old_less_than_new` is `None` when either side
/// is NULL (or the projection wasn't emitted) — consumers treat that as
/// unknown and stay conservative.
#[cfg(feature = "proxy")]
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct ColumnChange {
    pub(super) changed: bool,
    pub(super) old_less_than_new: Option<bool>,
    pub(super) old_is_null: bool,
}

/// What one CDC UPDATE did to its row's columns, by column index
/// (`ColumnMetadata::index`), from `query_row_changes` or the batched segment
/// eval. A column the lookup delivered a flag for is in exactly one of
/// `changed` and `unchanged`; one it did not deliver is in neither, so each
/// check reads the mask that errs its own way.
#[cfg(feature = "proxy")]
#[derive(Debug, Clone, Default)]
pub(super) struct RowChanges {
    changed: ColumnMask,
    unchanged: ColumnMask,
    /// Old-versus-new ordering, for the limit-order columns only.
    order: SmallVec<[(usize, ColumnOrder); 2]>,
}

#[cfg(feature = "proxy")]
#[derive(Debug, Clone, Copy, Default)]
struct ColumnOrder {
    old_less_than_new: Option<bool>,
    old_is_null: bool,
}

#[cfg(feature = "proxy")]
impl RowChanges {
    /// No flags yet, sized for a table of `columns` columns.
    pub(super) fn with_len(columns: usize) -> Self {
        Self {
            changed: ColumnMask::with_len(columns),
            unchanged: ColumnMask::with_len(columns),
            order: SmallVec::new(),
        }
    }

    /// Record the flag the lookup delivered for column `index`.
    pub(super) fn changed_set(&mut self, index: usize, changed: bool) {
        if changed {
            self.changed.set(index);
            self.unchanged.remove(index);
        } else {
            self.unchanged.set(index);
            self.changed.remove(index);
        }
    }

    pub(super) fn old_less_than_new_set(&mut self, index: usize, less_than: Option<bool>) {
        self.order_update(index, |order| order.old_less_than_new = less_than);
    }

    pub(super) fn old_is_null_set(&mut self, index: usize, is_null: bool) {
        self.order_update(index, |order| order.old_is_null = is_null);
    }

    fn order_update(&mut self, index: usize, update: impl FnOnce(&mut ColumnOrder)) {
        match self.order.iter_mut().find(|(column, _)| *column == index) {
            Some((_, order)) => update(order),
            None => {
                let mut order = ColumnOrder::default();
                update(&mut order);
                self.order.push((index, order));
            }
        }
    }

    /// Whether a delivered flag says one of `columns` changed.
    pub(super) fn any_changed(&self, columns: &ColumnMask) -> bool {
        columns.intersects(&self.changed)
    }

    /// Whether every one of `columns` was delivered as unchanged.
    pub(super) fn all_unchanged(&self, columns: &ColumnMask) -> bool {
        columns.is_subset_of(&self.unchanged)
    }

    /// The columns delivered as unchanged.
    pub(super) fn unchanged(&self) -> &ColumnMask {
        &self.unchanged
    }

    /// Column `index`'s change, or `None` when the lookup delivered no flag
    /// for it.
    pub(super) fn column(&self, index: usize) -> Option<ColumnChange> {
        let changed = self.changed.contains(index);
        if !changed && !self.unchanged.contains(index) {
            return None;
        }
        let order = self
            .order
            .iter()
            .find(|(column, _)| *column == index)
            .map(|(_, order)| *order)
            .unwrap_or_default();
        Some(ColumnChange {
            changed,
            old_less_than_new: order.old_less_than_new,
            old_is_null: order.old_is_null,
        })
    }
}

/// Whether an update query was derived from a direct table or a subquery table
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum UpdateQuerySource {
    /// Table appears in the FROM clause (inner join or single table)
    FromClause,
    /// Table appears inside a subquery, CTE, or derived table
    Subquery(SubqueryKind),
    /// Table is on the terminal optional side of an outer join.
    /// Its columns don't appear in WHERE or other join conditions, so
    /// CDC INSERT/DELETE can be handled in place without invalidation.
    /// The preserved side already has the row — changes here only affect
    /// which values fill the NULL-padded columns.
    OuterJoinTerminal,
    /// Table is on the non-terminal optional side of an outer join
    /// (its columns appear in WHERE or other join conditions).
    /// CDC events trigger full query invalidation rather than row-level updates.
    OuterJoinOptional,
}

/// One update query of a cached query on a relation. A query that reads the
/// relation from several branches has one per branch, numbered by `ordinal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpdateQueryKey {
    pub fingerprint: Fingerprint,
    pub ordinal: usize,
}

impl Hash for UpdateQueryKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // `IdHasher` keeps one write, so the ordinal is mixed into the
        // fingerprint, which is already a uniform hash.
        state.write_u64(
            self.fingerprint.get() ^ (self.ordinal as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
        );
    }
}

impl_id_hashable!(UpdateQueryKey);

/// An update query as its relation's eval index holds it: with how its
/// membership is decided, so a row probe sorts its candidates without
/// reading the queries themselves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EvalIndexKey {
    pub(crate) update_query: UpdateQueryKey,
    pub(crate) membership: MembershipEval,
}

impl Hash for EvalIndexKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.update_query.hash(state);
    }
}

impl_id_hashable!(EvalIndexKey);

/// `HashSet` of `UpdateQueryKey` with the passthrough hasher.
#[cfg(feature = "proxy")]
pub(crate) type UpdateQueryKeySet = HashSet<UpdateQueryKey, BuildIdHasher<UpdateQueryKey>>;

/// Query used to update cached results when data changes
#[derive(Debug, Clone)]
pub struct UpdateQuery {
    /// Fingerprint of cached query that generated this update query
    pub fingerprint: Fingerprint,
    /// Position among the fingerprint's update queries on this relation,
    /// assigned when they are registered.
    pub ordinal: usize,
    /// The query the update query is a branch of: the cached query, or its
    /// decorrelated form. Every update query derived from it shares it.
    pub bound: Arc<ResolvedQuery>,
    /// The branch the table sits in, by node id (ADR-057).
    pub branch: NodeId,
    /// Whether this table was found directly in FROM or inside a subquery
    pub source: UpdateQuerySource,
    /// The table reference it stands for: the `Table` node of the branch.
    pub table: NodeId,
    /// What that reference's rows answer to, by column name: the filters CDC
    /// matches rows against and the link columns whose change can move a row
    /// to partners that were never loaded. Shared with the query's model.
    pub predicates: Arc<RelationPredicates>,
    /// Whether the parent cached query's population is capped
    /// (`max_limit.is_some()`). CDC then invalidates on any change that could
    /// open a gap at the window's boundary: every DELETE on a FromClause
    /// reference, and a shrink as well as a growth of a subquery (ADR-060).
    pub has_limit: bool,
    /// Eval strategy for this query's WHERE clause during CDC row matching.
    pub eval_strategy: UpdateEvalStrategy,
    /// Columns from ORDER BY / WHERE / HAVING that define the LIMIT window.
    /// Populated only when `has_limit`; consumed by row_cached_invalidation_check
    /// to detect updates that may demote a cached row out of the window (PGC-94).
    pub limit_window_columns: ColumnMask,
    /// The full ORDER BY key spec when every key is a plain local column and
    /// the shape is a single-table FromClause SELECT without GROUP BY / HAVING
    /// / DISTINCT. Lets the window check tell promotions (row can only rise —
    /// provably safe in place) from demotions (may open an uncached gap at the
    /// window boundary — must invalidate). `None` → always invalidate on a
    /// window-column change, the pre-PGC-334 behavior.
    pub order_by_keys: Option<Box<[OrderByKey]>>,
    /// Whether a CDC UPDATE for this query can ever invalidate. When `false`,
    /// `handle_update` skips the `query_row_changes` SELECT and the invalidation
    /// check entirely (PGC-227). Set at registration from
    /// `update_invalidation_possible` (the single source of truth).
    pub change_dependent: bool,
    /// Whether this query's PgEval membership can be evaluated for many CDC
    /// rows in one multi-row VALUES statement (PGC-241). Requires per-row
    /// independence: no GROUP BY / HAVING and no aggregates in the SELECT list
    /// (those evaluate against the substituted rows *as a set*, so a multi-row
    /// VALUES would change the per-row answer). Set at registration; only
    /// meaningful for `eval_strategy == PgEval`.
    pub pg_batchable: bool,
    /// This relation's columns whose values CDC eval reads: WHERE, join
    /// predicates, GROUP BY, HAVING — not the outer SELECT list. An
    /// unchanged-toast UPDATE that elides one of these and can't be repaired
    /// makes every eval verdict for this query untrustworthy, forcing
    /// invalidation (PGC-264).
    pub predicate_columns: ColumnMask,
    /// `predicates.link_columns` as a mask over the relation's table, for the
    /// per-row check of whether an UPDATE changed one.
    pub link_columns: ColumnMask,
    /// This relation's columns the query reads anywhere: select list,
    /// predicates, ON, GROUP BY, ORDER BY, subqueries, stars expanded. An
    /// UPDATE that keeps its PK and changes none of them leaves the query's
    /// result byte-identical, so its memo and MV stand (PGC-247/404). `None`
    /// when unknown, read as every column.
    pub read_columns: Option<ColumnMask>,
    /// `QueryBranch::is_single_table` of the branch, kept because the CDC
    /// invalidation checks consult it per row per query and it walks the tree.
    pub is_single_table: bool,
    /// Pre-canonicalized WHERE clause for the LocalEval membership probe
    /// (`update_query_matches_locally`), built once at registration so the per
    /// row CDC path skips re-destructuring the tree (PGC-339). `None`
    /// means either no WHERE clause (unconditional match) or a non-LocalEval
    /// query (never consulted — `eval_strategy != LocalEval`).
    pub compiled_where: Option<CompiledPredicate>,
    /// Precomputed membership-SELECT template for the PgEval path (PGC-343): the
    /// query with its CDC'd table replaced by a `VALUES` subquery, deparsed once
    /// so the per-row check renders only the row literals instead of cloning and
    /// re-deparsing the whole AST. `None` for LocalEval queries or shapes the
    /// template builder can't handle (the per-row deparse still works).
    pub pg_eval_template: Option<PgEvalTemplate>,
}

impl UpdateQuery {
    pub fn key(&self) -> UpdateQueryKey {
        UpdateQueryKey {
            fingerprint: self.fingerprint,
            ordinal: self.ordinal,
        }
    }

    /// The branch CDC evaluates a changed row against.
    pub fn branch(&self) -> CacheResult<QueryBranch<'_>> {
        QueryBranch::find(&self.bound, self.branch).ok_or_else(|| {
            debug_assert!(false, "an update query names a branch of its query");
            Report::from(CacheError::InvalidQuery)
        })
    }

    /// Whether a CDC UPDATE (`operation = Upsert`) for this query could ever
    /// invalidate it: the static upper bound of `row_cached_invalidation_check`
    /// ∪ `row_uncached_invalidation_check` over all possible row values. This is
    /// the single source of truth for `change_dependent` (PGC-227); each clause
    /// mirrors a check branch and the two must stay in lockstep — the
    /// `debug_assert` in `update_queries_check_invalidate` enforces it at
    /// runtime by failing if a check ever invalidates while this returns false.
    pub fn update_invalidation_possible(&self) -> bool {
        // Cached path: Subquery / non-terminal outer join always invalidate.
        matches!(
            self.source,
            UpdateQuerySource::Subquery(_) | UpdateQuerySource::OuterJoinOptional
        )
        // Cached path: a windowed FromClause query invalidates when a window
        // column changes (PGC-94).
        || (matches!(self.source, UpdateQuerySource::FromClause)
            && self.has_limit
            && !self.limit_window_columns.is_empty())
        // Cached path: a link column on this table changing can invalidate.
        || !self.predicates.link_columns.is_empty()
        // Uncached path: any multi-table FromClause query invalidates on a row
        // that newly satisfies the join — the partner side may not be cached,
        // so in-place maintenance can't materialize it. Independent of whether
        // the equivalence was recorded as `col = col`, so cross joins and
        // expression/cast equi-joins land here rather than the join-column clause.
        || (matches!(self.source, UpdateQuerySource::FromClause) && !self.is_single_table)
    }

    pub fn membership_eval(&self) -> MembershipEval {
        match (self.eval_strategy, self.pg_batchable) {
            (UpdateEvalStrategy::LocalEval, _) => MembershipEval::Local,
            (UpdateEvalStrategy::PgEval, true) => MembershipEval::Batched,
            (UpdateEvalStrategy::PgEval, false) => MembershipEval::PerRow,
        }
    }

    /// Whether the segment's membership batch evaluates this query: its
    /// membership is the cache PG's to decide, and many rows can share one
    /// statement (PGC-241).
    pub fn pg_batched(&self) -> bool {
        self.membership_eval() == MembershipEval::Batched
    }

    fn eval_index_key(&self) -> EvalIndexKey {
        EvalIndexKey {
            update_query: self.key(),
            membership: self.membership_eval(),
        }
    }
}

/// Whether a CDC row change can alter a candidate query's result
/// (PGC-247/404). An UPDATE that keeps its PK and changes no column a query
/// reads leaves membership, output and order as they were, so its memo and
/// MV need no eviction; everything else, and any row the cache cannot
/// compare, touches every candidate.
#[cfg(feature = "proxy")]
#[derive(Debug, Clone, Copy)]
pub(crate) enum ChangeRelevance<'a> {
    /// INSERT, DELETE, a PK change, or nothing provable about the row.
    All,
    /// An in-place UPDATE whose row provably kept these columns.
    Unchanged(&'a ColumnMask),
}

#[cfg(feature = "proxy")]
impl ChangeRelevance<'_> {
    /// Whether the change can alter `fingerprint`'s result on this relation.
    pub(crate) fn touches(self, update_queries: &UpdateQueries, fingerprint: Fingerprint) -> bool {
        match self {
            Self::All => true,
            Self::Unchanged(unchanged) => update_queries.update_touches(fingerprint, unchanged),
        }
    }
}

/// Collection of update queries for a specific relation.
///
/// `queries` holds every update query of a fingerprint on the relation: one
/// per branch reading it (PGC-506). A fingerprint's group is registered and
/// removed as a whole, through `fingerprint_insert`/`fingerprint_remove`,
/// which keep the indexes and carve-outs in lockstep with it.
#[derive(Debug)]
pub struct UpdateQueries {
    pub relation_oid: Oid,
    queries: FingerprintMap<Vec<UpdateQuery>>,
    /// Typed index over subsumption parents' regions, for sub-linear
    /// candidate lookup (PGC-119). Holds each exact reference of a
    /// fingerprint without a LIMIT, under its ranges: population loads
    /// that region in full whatever the fingerprint's other references on
    /// the relation load (PGC-511).
    subsumption: ConstraintIndex<UpdateQueryKey>,
    /// Per-table constraint index over the *full* update-query population of
    /// this relation — LocalEval and PgEval alike (PGC-292). Probed point-wise
    /// (`eval_candidates_into`) to narrow CDC per-row work: the upsert matcher
    /// (`update_queries_execute_batch`, which filters to LocalEval after the
    /// probe), the memo-eviction pass, and MV dirty-marking. Queries
    /// with no/partial extractable constraints land in the unconstrained class
    /// and are returned for every row, so narrowing never drops a true match
    /// (no stale reads).
    eval_index: ConstraintIndex<EvalIndexKey>,
    /// ADR-045 invalidation carve-outs — queries that can invalidate even when
    /// the changed row is not in the `eval_index` candidate set, so the narrowed
    /// invalidation pass must always include them. `always_check`: Subquery /
    /// OuterJoinOptional sources (invalidate unconditionally). `has_limit_from`:
    /// `has_limit` FromClause queries (a DELETE invalidates all of them; an
    /// UPDATE of a limit predicate column can push a row out of their window).
    /// A fingerprint is in a set when any of its update queries qualifies.
    pub always_check: FingerprintSet,
    pub has_limit_from: FingerprintSet,
    /// Union of `predicate_columns` over `has_limit_from`, refcounted per
    /// column index in `limit_predicate_counts`. Lets the UPDATE narrowing
    /// decide in one mask test whether a change could move a row out of some
    /// limit window (then it expands to `has_limit_from`).
    limit_predicate_columns: ColumnMask,
    limit_predicate_counts: Vec<usize>,
    /// Refcounted union of `order_by_keys` columns over `has_limit_from`. The
    /// row-change SQL projects old-vs-new ordering for exactly these columns
    /// (PGC-334); columns of queries with `order_by_keys == None` are excluded
    /// (those queries never consult direction).
    limit_order_columns: HashMap<EcoString, usize>,
    /// Bumped on every insert/remove. Keys the batched row-change
    /// prepared-statement cache so a registration that changes
    /// `limit_order_columns` (or the column contract generally) can't keep
    /// serving a stale prepared projection list.
    epoch: u64,
    /// Count of update queries with `change_dependent == true`, so
    /// `needs_change_eval` is O(1) on the CDC hot path. `needs_change_eval`
    /// debug-asserts it against a recompute so a missed account call can't
    /// silently desync (a missed increment risks stale reads, a missed
    /// decrement disables the PGC-227 skip).
    change_dependent_count: usize,
    /// Count of update queries with [`UpdateQuery::pg_batched`], so a
    /// relation with none skips the segment's membership batch without
    /// walking its queries. Debug-asserted against a recompute like
    /// `change_dependent_count`; a desync only costs the skip or a probe.
    pg_batched_count: usize,
}

impl UpdateQueries {
    pub fn new(relation_oid: Oid) -> Self {
        Self {
            relation_oid,
            queries: HashMap::default(),
            subsumption: ConstraintIndex::new(),
            eval_index: ConstraintIndex::new(),
            always_check: FingerprintSet::default(),
            has_limit_from: FingerprintSet::default(),
            limit_predicate_columns: ColumnMask::default(),
            limit_predicate_counts: Vec::new(),
            limit_order_columns: HashMap::new(),
            epoch: 0,
            change_dependent_count: 0,
            pg_batched_count: 0,
        }
    }

    /// The update queries `fingerprint` registered on this relation.
    pub fn queries_of(&self, fingerprint: Fingerprint) -> &[UpdateQuery] {
        self.queries.get(&fingerprint).map_or(&[], Vec::as_slice)
    }

    /// Every update query on this relation.
    pub fn iter(&self) -> impl Iterator<Item = &UpdateQuery> {
        self.queries.values().flatten()
    }

    /// The fingerprints with update queries on this relation.
    pub fn fingerprints(&self) -> impl Iterator<Item = Fingerprint> + '_ {
        self.queries.keys().copied()
    }

    pub fn fingerprint_count(&self) -> usize {
        self.queries.len()
    }

    pub fn update_query_count(&self) -> usize {
        self.queries.values().map(Vec::len).sum()
    }

    /// The fingerprints whose update queries a row with `col_forms_fn`'s
    /// values could satisfy, into `out` (cleared first).
    #[cfg(feature = "proxy")]
    pub(crate) fn eval_candidates_into<F>(&self, col_forms_fn: F, out: &mut FingerprintSet)
    where
        F: Fn(&str) -> ColumnForms,
    {
        self.eval_index
            .candidates_point_into(col_forms_fn, out, |key| key.update_query.fingerprint);
    }

    /// Visit the update queries a row with `col_forms_fn`'s values could
    /// satisfy. One a value reaches through two of its forms is visited
    /// twice.
    #[cfg(feature = "proxy")]
    pub(crate) fn eval_candidates_visit<F>(&self, col_forms_fn: F, visit: impl FnMut(EvalIndexKey))
    where
        F: Fn(&str) -> ColumnForms,
    {
        self.eval_index.candidates_point_visit(col_forms_fn, visit);
    }

    /// The columns the eval index probes a row by.
    pub fn eval_index_columns(&self) -> impl Iterator<Item = &EcoString> {
        self.eval_index.columns()
    }

    /// Update queries whose region might cover `ranges`, the new query's.
    /// Each exact reference is a parent on its own.
    pub fn subsumption_candidates(&self, ranges: &TableRanges) -> Vec<UpdateQueryKey> {
        self.subsumption.candidates(ranges).into_iter().collect()
    }

    /// The region the update query `key` holds in full, when it can parent
    /// a subsumption on this relation: an exact reference's ranges, which
    /// population loads whatever the fingerprint's other references load
    /// (PGC-511).
    pub fn subsumer_region(&self, key: UpdateQueryKey) -> Option<&TableRanges> {
        let update_query = self.queries_of(key.fingerprint).get(key.ordinal)?;
        update_query
            .predicates
            .exact
            .then_some(&update_query.predicates.ranges)
    }

    /// Carve-out membership for a query: `(always_check, has_limit_fromclause)`.
    fn carveout_membership(q: &UpdateQuery) -> (bool, bool) {
        let always = matches!(
            q.source,
            UpdateQuerySource::Subquery(_) | UpdateQuerySource::OuterJoinOptional
        );
        let limit_from = q.has_limit && matches!(q.source, UpdateQuerySource::FromClause);
        (always, limit_from)
    }

    /// Add (`added`) or remove a fingerprint's carve-out memberships, keeping
    /// `always_check` / `has_limit_from` / `limit_predicate_columns` /
    /// `limit_order_columns` in lockstep with `queries`. The sets hold the
    /// fingerprint when any of `entries` qualifies; the column unions are
    /// refcounted per entry, so several limit queries sharing a column are
    /// handled correctly.
    fn carveout_account(&mut self, fp: Fingerprint, entries: &[UpdateQuery], added: bool) {
        for q in entries {
            let (always, limit_from) = Self::carveout_membership(q);
            if always && added {
                self.always_check.insert(fp);
            }
            if limit_from {
                if added {
                    self.has_limit_from.insert(fp);
                }
                self.limit_predicate_account(&q.predicate_columns, added);
                Self::column_refcounts_account(
                    &mut self.limit_order_columns,
                    q.order_by_keys.iter().flatten().map(|k| &k.column),
                    added,
                );
            }
        }
        if !added {
            self.always_check.remove(&fp);
            self.has_limit_from.remove(&fp);
        }
    }

    /// Count (`added`) or uncount a limit query's predicate columns, keeping
    /// `limit_predicate_columns` the set of columns with a count.
    fn limit_predicate_account(&mut self, columns: &ColumnMask, added: bool) {
        for index in columns.iter() {
            if self.limit_predicate_counts.len() <= index {
                self.limit_predicate_counts.resize(index + 1, 0);
            }
            let Some(count) = self.limit_predicate_counts.get_mut(index) else {
                continue;
            };
            if added {
                *count += 1;
                self.limit_predicate_columns.set(index);
            } else {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.limit_predicate_columns.remove(index);
                }
            }
        }
    }

    /// Increment (`added`) or decrement a refcounted column union, dropping
    /// zero-count entries.
    fn column_refcounts_account<'a>(
        counts: &mut HashMap<EcoString, usize>,
        columns: impl Iterator<Item = &'a EcoString>,
        added: bool,
    ) {
        for c in columns {
            if added {
                *counts.entry(c.clone()).or_insert(0) += 1;
            } else if let Some(n) = counts.get_mut(c) {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    counts.remove(c);
                }
            }
        }
    }

    /// Columns the row-change SQL must project old-vs-new ordering for: the
    /// ORDER BY key columns of every `has_limit` FromClause query with a usable
    /// key spec (PGC-334).
    pub fn limit_order_columns(&self) -> impl Iterator<Item = &EcoString> {
        self.limit_order_columns.keys()
    }

    /// Registration epoch — bumped on every insert/remove. Keys caches whose
    /// contents depend on this relation's query population (e.g. the batched
    /// row-change prepared statement).
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Whether any column the UPDATE changed is a predicate column of some
    /// `has_limit` FromClause query — i.e. the change could push a row out of a
    /// limit window, so the invalidation pass must expand to `has_limit_from`.
    #[cfg(feature = "proxy")]
    pub(super) fn limit_predicate_changed(&self, row_changes: &RowChanges) -> bool {
        row_changes.any_changed(&self.limit_predicate_columns)
    }

    /// Whether any query over this relation needs `query_row_changes` to decide
    /// a CDC UPDATE's invalidation. When false, `handle_update` skips the
    /// SELECT and the invalidation check entirely (PGC-227).
    pub fn needs_change_eval(&self) -> bool {
        debug_assert_eq!(
            self.change_dependent_count,
            self.iter().filter(|q| q.change_dependent).count(),
            "change_dependent_count desynced from queries — insert/remove must go \
             through fingerprint_insert/fingerprint_remove"
        );
        self.change_dependent_count > 0
    }

    /// Whether the segment's membership batch has any update query to
    /// evaluate on this relation.
    pub fn batches_pg_eval(&self) -> bool {
        debug_assert_eq!(
            self.pg_batched_count,
            self.iter().filter(|q| q.pg_batched()).count(),
            "pg_batched_count desynced from queries — insert/remove must go \
             through fingerprint_insert/fingerprint_remove"
        );
        self.pg_batched_count > 0
    }

    /// Whether the row-change booleans of a CDC UPDATE have a consumer on
    /// this relation. The invalidation check needs them only when
    /// [`Self::needs_change_eval`]; the memo and MV relevance test
    /// ([`Self::update_touches`]) needs them for any query, as every Ready
    /// query is memo-eligible or an MV candidate (PGC-247/404).
    pub fn wants_row_changes(&self) -> bool {
        !self.queries.is_empty()
    }

    /// Whether an in-place UPDATE that left `unchanged` as it was can alter
    /// `fingerprint`'s result: one of its update queries here reads a
    /// changed column or has no known read set. A fingerprint with no update
    /// query on this relation proves nothing and counts as touched.
    pub fn update_touches(&self, fingerprint: Fingerprint, unchanged: &ColumnMask) -> bool {
        self.queries.get(&fingerprint).is_none_or(|entries| {
            entries.iter().any(|query| {
                query
                    .read_columns
                    .as_ref()
                    .is_none_or(|read| !read.is_subset_of(unchanged))
            })
        })
    }

    /// Register `fingerprint`'s update queries on this relation, replacing
    /// any it had: one entry per table reference, each exact one a
    /// subsumption parent of its own.
    pub fn fingerprint_insert(&mut self, fingerprint: Fingerprint, mut entries: Vec<UpdateQuery>) {
        self.fingerprint_remove(fingerprint);
        self.epoch += 1;
        for (ordinal, update_query) in entries.iter_mut().enumerate() {
            update_query.fingerprint = fingerprint;
            update_query.ordinal = ordinal;
            // Each literal is its column's value, so the row probe and the
            // region probe match on value (PGC-478).
            self.eval_index.insert(
                update_query.eval_index_key(),
                &update_query.predicates.ranges,
            );
            self.change_dependent_account(update_query.change_dependent, true);
            if update_query.pg_batched() {
                self.pg_batched_count += 1;
            }
        }
        if entries.iter().all(|entry| !entry.has_limit) {
            for entry in entries.iter().filter(|entry| entry.predicates.exact) {
                self.subsumption
                    .insert(entry.key(), &entry.predicates.ranges);
            }
        }
        self.carveout_account(fingerprint, &entries, true);
        self.queries.insert(fingerprint, entries);
    }

    /// Remove every update query of `fingerprint` on this relation, with its
    /// index entries. Returns whether it had any.
    pub fn fingerprint_remove(&mut self, fingerprint: Fingerprint) -> bool {
        let Some(entries) = self.queries.remove(&fingerprint) else {
            return false;
        };
        self.epoch += 1;
        for entry in &entries {
            self.subsumption.remove(entry.key());
            self.eval_index.remove(entry.eval_index_key());
            self.change_dependent_account(entry.change_dependent, false);
            if entry.pg_batched() {
                self.pg_batched_count = self.pg_batched_count.saturating_sub(1);
            }
        }
        self.carveout_account(fingerprint, &entries, false);
        true
    }

    /// Set whether `fingerprint`'s parent query has a LIMIT, re-deriving what
    /// depends on it: the carve-outs, `change_dependent`, and its place in
    /// the subsumption index, which holds only unlimited parents.
    pub fn has_limit_set(&mut self, fingerprint: Fingerprint, has_limit: bool) {
        let Some(mut entries) = self.queries.remove(&fingerprint) else {
            return;
        };
        self.epoch += 1;
        self.carveout_account(fingerprint, &entries, false);
        for entry in &mut entries {
            self.change_dependent_account(entry.change_dependent, false);
            entry.has_limit = has_limit;
            entry.change_dependent = entry.update_invalidation_possible();
            self.change_dependent_account(entry.change_dependent, true);
        }
        self.carveout_account(fingerprint, &entries, true);
        for entry in &entries {
            let key = entry.key();
            self.subsumption.remove(key);
            if !has_limit && entry.predicates.exact {
                self.subsumption.insert(key, &entry.predicates.ranges);
            }
        }
        self.queries.insert(fingerprint, entries);
    }

    /// Account for a query being added to / removed from the set. `added`
    /// increments on insert, decrements on remove.
    fn change_dependent_account(&mut self, change_dependent: bool, added: bool) {
        if !change_dependent {
            return;
        }
        if added {
            self.change_dependent_count += 1;
        } else {
            self.change_dependent_count = self.change_dependent_count.saturating_sub(1);
        }
    }
}

impl IdHashItem for UpdateQueries {
    type Key<'a> = Oid;

    fn key(&self) -> Self::Key<'_> {
        self.relation_oid
    }

    id_upcast!();
}

#[cfg(test)]
mod tests {
    use std::hash::BuildHasher;

    use iddqd::BiHashMap;
    use postgres_types::Type;

    use super::*;
    use crate::cache::admission::{AdmissionDepth, AdmissionQuery, query_admission_analyze};
    use crate::catalog::{
        Catalog, ColumnCollation, ColumnMetadata, ColumnPosition, TableMetadata, TypeModifier,
    };
    use crate::id_hash::BuildIdHasher;
    use crate::oid::TypeOid;
    use crate::pg::protocol::ByteString;
    use crate::query::constraint_index::{ProbeRow, row_value_forms};
    use crate::query::constraints::TableConstraint;

    const FINGERPRINT: Fingerprint = Fingerprint::from_raw(0x5eed);
    const ITEMS_OID: u32 = 1001;

    fn column(name: &str, position: i16, data_type: Type, type_name: &str) -> ColumnMetadata {
        ColumnMetadata {
            name: name.into(),
            position: ColumnPosition::from_raw(position),
            type_oid: TypeOid::from_raw(data_type.oid()),
            data_type,
            type_name: type_name.into(),
            cache_type_name: type_name.into(),
            type_modifier: TypeModifier::NONE,
            is_primary_key: position == 1,
            collation: ColumnCollation::BYTES,
        }
    }

    fn items() -> TableMetadata {
        TableMetadata::for_test(
            "items",
            ITEMS_OID,
            [
                column("id", 1, Type::INT4, "int4"),
                column("kind", 2, Type::TEXT, "text"),
            ],
        )
    }

    fn catalog() -> Catalog {
        let mut tables = BiHashMap::new();
        tables.insert_overwrite(items().into());
        tables
    }

    /// The update queries of `sql` on `items`, built as the writer builds them.
    fn registrations(sql: &str, has_limit: bool) -> Vec<UpdateQuery> {
        let tables = catalog();
        let bound =
            Arc::new(ResolvedQuery::parse_resolve(sql, &tables, &["public"]).expect("resolve"));
        let analysis = query_admission_analyze(
            AdmissionQuery {
                bound: &bound,
                decorrelated: None,
                fingerprint: FINGERPRINT,
                has_limit,
                join_region: None,
            },
            &HashSet::new(),
            &tables,
            AdmissionDepth::Full,
        )
        .expect("analyze");
        analysis
            .tables
            .into_iter()
            .map(|admission| admission.update_query)
            .collect()
    }

    fn registered(sql: &str, has_limit: bool) -> UpdateQueries {
        let mut queries = UpdateQueries::new(Oid::from_raw(ITEMS_OID));
        queries.fingerprint_insert(FINGERPRINT, registrations(sql, has_limit));
        queries
    }

    /// Whether the eval index offers the fingerprint for an `items` row of `kind`.
    fn row_candidate(queries: &UpdateQueries, kind: &str) -> bool {
        let table = items();
        let row: Vec<Option<ByteString>> = vec![Some("1".into()), Some(kind.into())];
        let mut candidates = FingerprintSet::default();
        queries.eval_candidates_into(
            |c| row_value_forms(&table, ProbeRow::Complete(&row), c),
            &mut candidates,
        );
        candidates.contains(&FINGERPRINT)
    }

    /// Whether the subsumption index offers the fingerprint to a child
    /// reading the `items` rows of `kind`.
    fn subsumer_for(queries: &UpdateQueries, kind: &str) -> bool {
        queries
            .subsumption_candidates(&TableRanges::build(&[TableConstraint {
                column: "kind".into(),
                kind: crate::query::constraints::ColumnConstraintKind::Comparison {
                    op: crate::query::ast::BinaryOp::Equal,
                    value: crate::query::ast::LiteralValue::String(kind.into()).into(),
                },
            }]))
            .iter()
            .any(|key| key.fingerprint == FINGERPRINT)
    }

    fn subsumer(queries: &UpdateQueries) -> bool {
        queries
            .subsumption_candidates(&TableRanges::default())
            .iter()
            .any(|key| key.fingerprint == FINGERPRINT)
            || subsumer_for(queries, "x")
    }

    fn mask(indexes: &[usize]) -> ColumnMask {
        let mut mask = ColumnMask::with_len(2);
        for &index in indexes {
            mask.set(index);
        }
        mask
    }

    /// A column the lookup delivered no flag for is neither changed nor
    /// unchanged, so a check for a change skips it and a check that nothing
    /// changed fails on it; the ordering projections ride with the flag.
    #[test]
    fn test_row_changes_keep_an_undelivered_column_out_of_both_sets() {
        let mut changes = RowChanges::with_len(3);
        changes.changed_set(0, false);
        changes.changed_set(1, true);
        changes.old_less_than_new_set(1, Some(true));
        changes.old_is_null_set(2, true);

        assert!(changes.any_changed(&mask(&[0, 1])));
        assert!(!changes.any_changed(&mask(&[0])));
        assert!(!changes.any_changed(&mask(&[2])), "no flag delivered");
        assert!(changes.all_unchanged(&mask(&[0])));
        assert!(changes.all_unchanged(&mask(&[])));
        assert!(!changes.all_unchanged(&mask(&[0, 1])));
        assert!(!changes.all_unchanged(&mask(&[2])), "no flag delivered");
        assert_eq!(changes.unchanged(), &mask(&[0]));

        let changed = changes.column(1).expect("flag delivered");
        assert!(changed.changed);
        assert_eq!(changed.old_less_than_new, Some(true));
        assert!(!changed.old_is_null);
        let unchanged = changes.column(0).expect("flag delivered");
        assert!(!unchanged.changed);
        assert_eq!(unchanged.old_less_than_new, None);
        assert!(changes.column(2).is_none(), "ordering without a flag");

        // A later flag for the same column replaces the earlier one.
        changes.changed_set(1, false);
        assert!(!changes.any_changed(&mask(&[1])));
        assert!(changes.all_unchanged(&mask(&[0, 1])));
    }

    /// A limit query's window and predicate columns are masks over its
    /// table, and the relation's union of limit predicate columns follows
    /// the queries registered on it.
    #[test]
    fn test_limit_predicate_columns_follow_registered_limit_queries() {
        let sql = "SELECT id FROM items WHERE kind = 'x' ORDER BY id";
        let update_query = registrations(sql, true).pop().expect("one update query");
        assert_eq!(update_query.predicate_columns, mask(&[1]));
        assert_eq!(update_query.limit_window_columns, mask(&[0, 1]));
        assert!(update_query.link_columns.is_empty());

        let changes = |index: usize| {
            let mut changes = RowChanges::with_len(2);
            changes.changed_set(index, true);
            changes.changed_set(1 - index, false);
            changes
        };
        let mut queries = registered(sql, true);
        assert!(queries.limit_predicate_changed(&changes(1)));
        assert!(!queries.limit_predicate_changed(&changes(0)));
        assert!(!registered(sql, false).limit_predicate_changed(&changes(1)));

        queries.fingerprint_remove(FINGERPRINT);
        assert!(!queries.limit_predicate_changed(&changes(1)));
    }

    /// A fingerprint is touched by an in-place UPDATE when a column its
    /// query reads changed: the read set spans the select list and the
    /// predicates, a star reads every column, an aggregate over no column
    /// reads none, and an unknown fingerprint proves nothing.
    #[test]
    fn test_update_touches_follows_read_columns() {
        let mask = |indexes: &[usize]| {
            let mut mask = ColumnMask::with_len(2);
            for &index in indexes {
                mask.set(index);
            }
            mask
        };
        let id_kind = mask(&[0, 1]);
        let id_only = mask(&[0]);
        let nothing = mask(&[]);

        let queries = registered("SELECT id FROM items WHERE kind = 'x'", false);
        assert!(!queries.update_touches(FINGERPRINT, &id_kind));
        assert!(
            queries.update_touches(FINGERPRINT, &id_only),
            "kind changed"
        );
        assert!(queries.update_touches(Fingerprint::from_raw(99), &id_kind));

        let star = registered("SELECT * FROM items", false);
        assert!(star.update_touches(FINGERPRINT, &id_only));
        assert!(!star.update_touches(FINGERPRINT, &id_kind));

        let count = registered("SELECT count(*) FROM items", false);
        assert!(!count.update_touches(FINGERPRINT, &nothing));
    }

    const UNION: &str = "SELECT id FROM items WHERE kind = 'x' \
                         UNION SELECT id FROM items WHERE kind = 'y'";

    /// Each branch reading the relation keeps its own update query, and a
    /// row matching either branch reaches the fingerprint (PGC-506).
    #[test]
    fn test_update_queries_branch_each_registered() {
        let queries = registered(UNION, false);
        assert_eq!(queries.queries_of(FINGERPRINT).len(), 2);
        assert_eq!(queries.fingerprint_count(), 1);
        assert!(row_candidate(&queries, "x"));
        assert!(row_candidate(&queries, "y"));
        assert!(!row_candidate(&queries, "z"));
    }

    /// Each reference of a self-join is its own entry with its own filters,
    /// so a row matching either reference's filter is a candidate and one
    /// matching neither is not.
    #[test]
    fn test_update_queries_self_join_entry_per_reference() {
        let queries = registered(
            "SELECT a.id FROM items a JOIN items b ON b.id = a.id \
             WHERE a.kind = 'x' AND b.kind = 'y'",
            false,
        );
        assert_eq!(queries.queries_of(FINGERPRINT).len(), 2);
        assert!(row_candidate(&queries, "x"));
        assert!(row_candidate(&queries, "y"));
        assert!(!row_candidate(&queries, "z"));
    }

    /// Registering a fingerprint again replaces its whole group.
    #[test]
    fn test_update_queries_insert_replaces_group() {
        let mut queries = registered(UNION, false);
        queries.fingerprint_insert(
            FINGERPRINT,
            registrations("SELECT id FROM items WHERE kind = 'x'", false),
        );
        assert_eq!(queries.update_query_count(), 1);
        assert!(row_candidate(&queries, "x"));
        assert!(!row_candidate(&queries, "y"));
    }

    /// Removing a fingerprint clears its group, its index entries and its
    /// carve-outs.
    #[test]
    fn test_update_queries_remove_clears_indexes() {
        let mut queries = registered(
            "SELECT id FROM items WHERE kind = 'x' \
             AND id IN (SELECT id FROM items WHERE kind = 'y')",
            false,
        );
        assert_eq!(queries.queries_of(FINGERPRINT).len(), 2);
        assert!(queries.always_check.contains(&FINGERPRINT));
        assert!(queries.fingerprint_remove(FINGERPRINT));
        assert_eq!(queries.update_query_count(), 0);
        assert!(queries.always_check.is_empty());
        assert!(!row_candidate(&queries, "x"));
        assert!(!row_candidate(&queries, "y"));
        assert!(!queries.fingerprint_remove(FINGERPRINT));
    }

    /// A LIMIT keeps a parent out of the subsumption index; dropping it
    /// re-adds the parent and its carve-outs follow.
    #[test]
    fn test_update_queries_has_limit_set_reindexes() {
        let mut queries = registered("SELECT id FROM items WHERE kind = 'x'", true);
        assert!(queries.has_limit_from.contains(&FINGERPRINT));
        assert!(!subsumer(&queries));

        queries.has_limit_set(FINGERPRINT, false);
        assert!(queries.has_limit_from.is_empty());
        assert!(subsumer(&queries));

        queries.has_limit_set(FINGERPRINT, true);
        assert!(queries.has_limit_from.contains(&FINGERPRINT));
        assert!(!subsumer(&queries));
    }

    /// Each exact reference of a fingerprint is a parent on its own: a child
    /// under either arm finds the fingerprint, one under neither does not,
    /// and a LIMIT or removal takes every arm out together (PGC-511).
    #[test]
    fn test_update_queries_each_exact_reference_subsumer() {
        let mut queries = registered(UNION, false);
        assert!(subsumer_for(&queries, "x"));
        assert!(subsumer_for(&queries, "y"));
        assert!(!subsumer_for(&queries, "z"));

        queries.has_limit_set(FINGERPRINT, true);
        assert!(!subsumer_for(&queries, "x"));
        assert!(!subsumer_for(&queries, "y"));
        queries.has_limit_set(FINGERPRINT, false);
        assert!(subsumer_for(&queries, "x"));
        assert!(subsumer_for(&queries, "y"));

        assert!(queries.fingerprint_remove(FINGERPRINT));
        assert!(!subsumer_for(&queries, "x"));
        assert!(!subsumer_for(&queries, "y"));
    }

    /// Only an exact arm is indexed: one whose WHERE the model can't read
    /// whole describes no region (PGC-511).
    #[test]
    fn test_update_queries_inexact_arm_not_subsumer() {
        let queries = registered(
            "SELECT id FROM items WHERE kind = 'x' \
             UNION ALL SELECT id FROM items WHERE kind = 'y' OR id = 3",
            false,
        );
        assert_eq!(queries.queries_of(FINGERPRINT).len(), 2);
        assert!(subsumer_for(&queries, "x"));
        assert!(!subsumer_for(&queries, "y"));
    }

    /// Update queries of one fingerprint hash apart; the first hashes as its
    /// fingerprint.
    #[test]
    fn test_update_query_key_hash() {
        let hasher = BuildIdHasher::<UpdateQueryKey>::default();
        let key = |ordinal| UpdateQueryKey {
            fingerprint: FINGERPRINT,
            ordinal,
        };
        assert_eq!(hasher.hash_one(key(0)), FINGERPRINT.get());
        assert_ne!(hasher.hash_one(key(0)), hasher.hash_one(key(1)));
    }
}
