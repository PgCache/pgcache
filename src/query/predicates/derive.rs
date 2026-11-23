//! The per-reference facts a branch's predicates imply: which conjuncts
//! filter a reference, which outer joins they reduce, and what each
//! reference's rows must answer to.

use super::{
    ColumnConstraint, Conjunct, ConjunctForm, ConjunctScope, FromJoin, JoinId, JoinKind,
    JoinPathStep, JoinSide, OuterJoinRole, QueryBranchPredicates, RelationPredicates,
    TableReference, TableReferencePredicates,
};
use std::sync::Arc;

use crate::catalog::{ColumnPosition, TableMetadata};
use crate::query::constraints::{ColumnConstraintKind, NullTest, TableRanges};
use crate::query::resolve::{Bindings, ColumnBinding, SlotId, TableSlot};
#[cfg(feature = "proxy")]
use crate::query::typed_compare::AssignmentLimit;
use crate::query::typed_compare::ColumnCompare;

impl FromJoin {
    /// Whether this join's ON restricts the rows of `side`: both sides of an
    /// inner join, only the NULL-filled side of an outer one.
    fn on_reaches(&self, side: JoinSide) -> bool {
        match self.kind {
            JoinKind::Inner | JoinKind::Cross => true,
            JoinKind::Left => self.reduced || side == JoinSide::Right,
            JoinKind::Right => self.reduced || side == JoinSide::Left,
            JoinKind::Full => false,
        }
    }

    /// Whether this join pads `side` with NULLs where it finds no match.
    fn null_fills(&self, side: JoinSide) -> bool {
        !self.reduced
            && match self.kind {
                JoinKind::Left => side == JoinSide::Right,
                JoinKind::Right => side == JoinSide::Left,
                JoinKind::Full => true,
                JoinKind::Inner | JoinKind::Cross => false,
            }
    }

    /// Whether every row of `side` survives this join.
    fn preserves(&self, side: JoinSide) -> bool {
        !self.reduced
            && match self.kind {
                JoinKind::Left => side == JoinSide::Left,
                JoinKind::Right => side == JoinSide::Right,
                JoinKind::Full => true,
                JoinKind::Inner | JoinKind::Cross => false,
            }
    }

    /// The slots an outer join pads with NULLs; none for any other join.
    fn null_side(&self) -> &[SlotId] {
        match self.kind {
            JoinKind::Left => &self.right,
            JoinKind::Right => &self.left,
            JoinKind::Inner | JoinKind::Cross | JoinKind::Full => &[],
        }
    }
}

impl ColumnConstraintKind {
    /// Whether a NULL in the column fails the constraint. Every comparison
    /// does; `IS NULL` is the one constraint NULL satisfies.
    fn rejects_null(&self) -> bool {
        match self {
            ColumnConstraintKind::Comparison { .. }
            | ColumnConstraintKind::AnyOf(_)
            | ColumnConstraintKind::CastComparison { .. } => true,
            ColumnConstraintKind::NullTest(test) => *test == NullTest::IsNotNull,
        }
    }
}

impl ConjunctForm {
    /// The slots a row must have non-NULL for this conjunct to hold.
    fn null_rejected_slots(&self) -> impl Iterator<Item = SlotId> {
        let (first, second) = match self {
            ConjunctForm::Constraint(constraint) => (
                constraint
                    .kind
                    .rejects_null()
                    .then_some(constraint.column.slot),
                None,
            ),
            ConjunctForm::Equality(left, right) => (Some(left.slot), Some(right.slot)),
            ConjunctForm::Opaque => (None, None),
        };
        first.into_iter().chain(second)
    }
}

impl Conjunct {
    fn mentions(&self, slot: SlotId) -> bool {
        self.columns.iter().any(|column| column.slot == slot)
    }
}

impl ColumnConstraint {
    /// This constraint restated on `other`, a column equal to its own. A
    /// cast comparison stays put: `x::int = 5 AND x = y` says nothing of
    /// `y::int` unless `y` casts alike. `IS NULL` stays put too: with
    /// `x = y` it admits no row, so restating it would say nothing.
    fn restated_on(&self, other: ColumnBinding) -> Option<Self> {
        match &self.kind {
            ColumnConstraintKind::Comparison { .. }
            | ColumnConstraintKind::AnyOf(_)
            | ColumnConstraintKind::NullTest(NullTest::IsNotNull) => Some(Self {
                column: other,
                kind: self.kind.clone(),
            }),
            ColumnConstraintKind::CastComparison { .. }
            | ColumnConstraintKind::NullTest(NullTest::IsNull) => None,
        }
    }
}

impl RelationPredicates {
    /// The weakest claim about a table nothing could be derived for: no
    /// filter, not exact, and every column a link column.
    pub(crate) fn unknown(table: &TableMetadata) -> Self {
        Self {
            filters: Vec::new().into(),
            ranges: TableRanges::default(),
            link_columns: table
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            unrecognized: true,
            exact: false,
        }
    }
}

impl QueryBranchPredicates {
    pub fn table_references(&self) -> &[TableReference] {
        &self.table_references
    }

    pub fn joins(&self) -> &[FromJoin] {
        &self.joins
    }

    pub fn conjuncts(&self) -> &[Conjunct] {
        &self.conjuncts
    }

    pub fn table_reference_predicates(&self, slot: SlotId) -> Option<&TableReferencePredicates> {
        self.reference_predicates.get(self.reference_index(slot)?)
    }

    /// The predicates of the reference `slot` by column name, as the model
    /// projected them once; `None` for a slot the branch does not reference
    /// or whose filters the model can't project onto its columns.
    pub fn relation_predicates(&self, slot: SlotId) -> Option<&Arc<RelationPredicates>> {
        self.relation_predicates
            .get(self.reference_index(slot)?)?
            .as_ref()
    }

    /// Every reference's predicates by column name, in reference order.
    pub(super) fn relation_predicates_project(
        &self,
        bindings: &Bindings,
    ) -> Vec<Option<Arc<RelationPredicates>>> {
        self.table_references
            .iter()
            .zip(&self.reference_predicates)
            .map(|(reference, predicates)| {
                relation_predicates_project(bindings, reference.slot, predicates).map(Arc::new)
            })
            .collect()
    }

    /// The conjuncts a NULL-padded row can satisfy: each mentions a
    /// reference from above an unreduced outer join that NULL-fills it, so
    /// it never reduces that join and holds on the padding where a real
    /// partner would fail it. Population reads of a NULL-filled reference
    /// leave them out, or a preserved row another query loaded would be
    /// served without its partners (PGC-556).
    pub fn null_padded_conjuncts(&self) -> impl Iterator<Item = &Conjunct> {
        self.conjuncts.iter().filter(|conjunct| {
            self.table_references
                .iter()
                .any(|reference| self.conjunct_above_padding(conjunct, reference))
        })
    }

    /// Whether every WHERE conjunct was recognized as a constraint or an
    /// equality.
    pub fn where_recognized(&self) -> bool {
        self.conjuncts.iter().all(|conjunct| {
            conjunct.scope != ConjunctScope::Where || conjunct.form != ConjunctForm::Opaque
        })
    }

    /// Whether `conjunct` restricts the real rows of the reference `slot`:
    /// it reaches the reference, and no unreduced outer join within its
    /// reach NULL-fills it. Below such a join a conjunct can hold on the
    /// padding alone, as `WHERE r.id IS NULL` does in an anti-join.
    pub fn conjunct_filters(&self, conjunct: &Conjunct, slot: SlotId) -> bool {
        let Some(path) = self.reference_path(slot) else {
            return false;
        };
        let start = match conjunct.scope {
            ConjunctScope::Where => 0,
            ConjunctScope::On(id) => {
                let Some((position, step)) = path_step(path, id) else {
                    return false;
                };
                if !self.join(id).is_some_and(|join| join.on_reaches(step.side)) {
                    return false;
                }
                position + 1
            }
        };
        path.get(start..)
            .unwrap_or_default()
            .iter()
            .all(|step| !self.step_null_fills(step))
    }

    pub(super) fn reference_index(&self, slot: SlotId) -> Option<usize> {
        self.table_references
            .iter()
            .position(|reference| reference.slot == slot)
    }

    fn reference_path(&self, slot: SlotId) -> Option<&[JoinPathStep]> {
        self.table_references
            .get(self.reference_index(slot)?)
            .map(|reference| reference.path.as_slice())
    }

    fn join(&self, id: JoinId) -> Option<&FromJoin> {
        self.joins.get(id.index())
    }

    fn step_null_fills(&self, step: &JoinPathStep) -> bool {
        self.join(step.join)
            .is_some_and(|join| join.null_fills(step.side))
    }

    /// Marks each outer join a NULL-rejecting conjunct above it reduces to
    /// an inner join. Joins are in pre-order, so an ancestor's reduction,
    /// which decides what its ON reaches, is known before its descendants'.
    pub(super) fn joins_reduce(&mut self) {
        for index in 0..self.joins.len() {
            let Some(join) = self.joins.get(index) else {
                continue;
            };
            let null_side = join.null_side();
            let reduced = self.conjuncts.iter().any(|conjunct| {
                conjunct.form.null_rejected_slots().any(|slot| {
                    null_side.contains(&slot) && self.conjunct_reaches_above(conjunct, slot, index)
                })
            });
            if reduced && let Some(join) = self.joins.get_mut(index) {
                join.reduced = true;
            }
        }
    }

    /// Whether `conjunct` reaches `slot` from above the join at `below`:
    /// from WHERE, or from the ON of a join enclosing it.
    fn conjunct_reaches_above(&self, conjunct: &Conjunct, slot: SlotId, below: usize) -> bool {
        let ConjunctScope::On(id) = conjunct.scope else {
            return true;
        };
        let Some(path) = self.reference_path(slot) else {
            return false;
        };
        let Some(below) = path.iter().position(|step| step.join.index() == below) else {
            return false;
        };
        path_step(path, id).is_some_and(|(position, step)| {
            position < below && self.join(id).is_some_and(|join| join.on_reaches(step.side))
        })
    }

    pub(super) fn reference_predicates_derive(
        &self,
        bindings: &Bindings,
    ) -> Vec<TableReferencePredicates> {
        let filters = self.filters_derive(bindings);
        self.table_references
            .iter()
            .zip(filters)
            .map(|(reference, filters)| {
                let outer_join_role = self.outer_join_role_derive(reference);
                TableReferencePredicates {
                    filters,
                    exact: self.reference_exact(bindings, reference),
                    // A terminal reference only re-attaches to preserved rows,
                    // and whether those are in the result never depends on it.
                    link_columns: if outer_join_role == OuterJoinRole::Terminal {
                        Vec::new()
                    } else {
                        self.link_columns_derive(reference)
                    },
                    unrecognized: self.conjuncts.iter().any(|conjunct| {
                        conjunct.form == ConjunctForm::Opaque && conjunct.mentions(reference.slot)
                    }),
                    outer_join_role,
                }
            })
            .collect()
    }

    /// Each reference's constraints from the conjuncts that filter it,
    /// closed under the equalities: an equality carries a constraint to a
    /// column whose reference it filters.
    fn filters_derive(&self, bindings: &Bindings) -> Vec<Vec<ColumnConstraint>> {
        let (filters, edges) = self.filter_edges_collect();
        self.filters_close(bindings, filters, edges)
    }

    /// Each reference's directly stated filters, and the equalities that
    /// carry a constraint from one column to another, as `(from, to)`.
    fn filter_edges_collect(&self) -> (Vec<Vec<ColumnConstraint>>, Vec<FilterEdge>) {
        let mut filters = vec![Vec::new(); self.table_references.len()];
        let mut edges = Vec::new();
        for conjunct in self.conjuncts.iter().filter(|conjunct| !conjunct.external) {
            match &conjunct.form {
                ConjunctForm::Constraint(constraint) => {
                    if self.conjunct_filters(conjunct, constraint.column.slot) {
                        filter_insert(self, &mut filters, constraint.clone());
                    }
                }
                ConjunctForm::Equality(left, right) => {
                    if self.conjunct_filters(conjunct, right.slot) {
                        edges.push((*left, *right));
                    }
                    if self.conjunct_filters(conjunct, left.slot) {
                        edges.push((*right, *left));
                    }
                }
                ConjunctForm::Opaque => {}
            }
        }
        (filters, edges)
    }

    /// `filters` closed under `edges`: a constraint on an edge's `from`
    /// column is restated on its `to` column until nothing new appears. A
    /// constraint's literals are in the form its own column gives them, so
    /// it only carries to a column that compares the same way: same kind,
    /// same text order.
    fn filters_close(
        &self,
        bindings: &Bindings,
        mut filters: Vec<Vec<ColumnConstraint>>,
        edges: Vec<FilterEdge>,
    ) -> Vec<Vec<ColumnConstraint>> {
        let compare = |column: &ColumnBinding| {
            bindings
                .binding_column(column)
                .map(ColumnCompare::of_column)
        };
        let edges: Vec<FilterEdge> = edges
            .into_iter()
            .filter(|(from, to)| compare(from) == compare(to))
            .collect();
        loop {
            let carried: Vec<ColumnConstraint> = edges
                .iter()
                .flat_map(|&(from, to)| {
                    self.reference_index(from.slot)
                        .and_then(|index| filters.get(index))
                        .into_iter()
                        .flatten()
                        .filter(move |constraint| constraint.column == from)
                        .filter_map(move |constraint| constraint.restated_on(to))
                })
                .collect();
            let mut changed = false;
            for constraint in carried {
                changed |= filter_insert(self, &mut filters, constraint);
            }
            if !changed {
                return filters;
            }
        }
    }

    /// Whether population loads every row of a base table reference its
    /// filters describe: every join on its path preserves it, every WHERE
    /// conjunct is a constraint on it alone, and nothing outside the branch
    /// restricts it.
    fn reference_exact(&self, bindings: &Bindings, reference: &TableReference) -> bool {
        let slot = reference.slot;
        matches!(bindings.slot(slot), Some(TableSlot::Base { .. }))
            && reference.path.iter().all(|step| {
                self.join(step.join)
                    .is_some_and(|join| join.kind != JoinKind::Full && join.preserves(step.side))
            })
            && self.conjuncts.iter().all(|conjunct| match conjunct.scope {
                ConjunctScope::Where => {
                    matches!(&conjunct.form, ConjunctForm::Constraint(constraint)
                        if constraint.column.slot == slot)
                        && conjunct.columns.iter().all(|column| column.slot == slot)
                }
                ConjunctScope::On(_) => !(conjunct.external && conjunct.mentions(slot)),
            })
    }

    /// The reference's columns in any conjunct that mentions another
    /// reference or an enclosing SELECT, and in the ON of an outer join
    /// that preserves it, whose match a change there can alter. An
    /// uncorrelated subquery's tables don't count: its own read loads them
    /// whatever this reference's rows are.
    fn link_columns_derive(&self, reference: &TableReference) -> Vec<ColumnPosition> {
        let mut link_columns = Vec::new();
        let linked_columns = self
            .conjuncts
            .iter()
            .filter(|conjunct| self.conjunct_links(reference, conjunct))
            .flat_map(|conjunct| &conjunct.columns)
            .filter(|column| column.slot == reference.slot);
        for column in linked_columns {
            if !link_columns.contains(&column.position) {
                link_columns.push(column.position);
            }
        }
        link_columns
    }

    /// Whether a change elsewhere can alter `conjunct`'s match for the
    /// reference: it reaches outside the branch, mentions another reference
    /// or a correlated subquery's column, or is the ON of an outer join
    /// preserving the reference.
    fn conjunct_links(&self, reference: &TableReference, conjunct: &Conjunct) -> bool {
        if conjunct.external {
            return true;
        }
        let mentions_other = conjunct.columns.iter().any(|column| {
            column.slot != reference.slot
                && (conjunct.correlated || self.reference_index(column.slot).is_some())
        });
        if mentions_other {
            return true;
        }
        let ConjunctScope::On(id) = conjunct.scope else {
            return false;
        };
        path_step(&reference.path, id)
            .is_some_and(|(_, step)| self.join(id).is_some_and(|join| join.preserves(step.side)))
    }

    /// `Optional` when a conjunct above an unreduced outer join that
    /// NULL-fills the reference mentions it; the join's own ON doesn't
    /// count, an enclosing join's does. `Terminal` also needs the reference
    /// alone on its innermost NULL-filled side: a partner beside it there
    /// may never have been loaded.
    fn outer_join_role_derive(&self, reference: &TableReference) -> OuterJoinRole {
        let Some(innermost) = reference
            .path
            .iter()
            .rev()
            .find(|step| self.step_null_fills(step))
        else {
            return OuterJoinRole::Kept;
        };
        let mentioned = self
            .conjuncts
            .iter()
            .any(|conjunct| self.conjunct_above_padding(conjunct, reference));
        if mentioned || !self.reference_alone_on_side(reference, innermost) {
            return OuterJoinRole::Optional;
        }
        OuterJoinRole::Terminal
    }

    /// Whether the reference is the only source under `step`'s side.
    fn reference_alone_on_side(&self, reference: &TableReference, step: &JoinPathStep) -> bool {
        self.join(step.join).is_some_and(|join| {
            let side = match step.side {
                JoinSide::Left => &join.left,
                JoinSide::Right => &join.right,
            };
            side.as_slice() == [reference.slot]
        })
    }

    /// Whether `conjunct` mentions the reference from above an unreduced
    /// outer join that NULL-fills it: from WHERE, or from the ON of a join
    /// enclosing that one.
    fn conjunct_above_padding(&self, conjunct: &Conjunct, reference: &TableReference) -> bool {
        conjunct.mentions(reference.slot)
            && reference.path.iter().enumerate().any(|(position, step)| {
                self.step_null_fills(step)
                    && match conjunct.scope {
                        ConjunctScope::Where => true,
                        ConjunctScope::On(id) => reference
                            .path
                            .get(..position)
                            .unwrap_or_default()
                            .iter()
                            .any(|above| above.join == id),
                    }
            })
    }
}

/// An equality's carry of a constraint from one column to another.
type FilterEdge = (ColumnBinding, ColumnBinding);

/// The step through join `id`, with its position, when the path has one.
/// The reference `slot`'s predicates by column name: its filters and link
/// columns named through `bindings`, and the filters reduced to ranges.
fn relation_predicates_project(
    bindings: &Bindings,
    slot: SlotId,
    predicates: &TableReferencePredicates,
) -> Option<RelationPredicates> {
    #[cfg(feature = "proxy")]
    let mut assignment_limits = Vec::new();
    let filters = predicates
        .filters
        .iter()
        .map(|constraint| {
            let column = bindings.binding_column(&constraint.column)?;
            #[cfg(feature = "proxy")]
            assignment_limits.push((column.name.clone(), AssignmentLimit::of_column(column)));
            let name = column.name.clone();
            Some(constraint.clone().map_column(|_| name))
        })
        .collect::<Option<Vec<_>>>()?;
    let link_columns = predicates
        .link_columns
        .iter()
        .map(|&position| {
            let binding = ColumnBinding { slot, position };
            bindings
                .binding_column(&binding)
                .map(|column| column.name.clone())
        })
        .collect::<Option<Vec<_>>>()?;
    #[cfg_attr(not(feature = "proxy"), expect(unused_mut))]
    let mut ranges = TableRanges::build(&filters);
    #[cfg(feature = "proxy")]
    ranges.assignment_limits_set(|column| {
        assignment_limits
            .iter()
            .find(|(name, _)| name == column)
            .map_or(AssignmentLimit::Unknown, |(_, limit)| *limit)
    });
    Some(RelationPredicates {
        filters: filters.into(),
        ranges,
        link_columns,
        unrecognized: predicates.unrecognized,
        exact: predicates.exact,
    })
}

fn path_step(path: &[JoinPathStep], id: JoinId) -> Option<(usize, &JoinPathStep)> {
    path.iter().enumerate().find(|(_, step)| step.join == id)
}

/// Adds `constraint` to its reference's filters; whether it was new.
fn filter_insert(
    branch: &QueryBranchPredicates,
    filters: &mut [Vec<ColumnConstraint>],
    constraint: ColumnConstraint,
) -> bool {
    let Some(list) = branch
        .reference_index(constraint.column.slot)
        .and_then(|index| filters.get_mut(index))
    else {
        return false;
    };
    if list.contains(&constraint) {
        return false;
    }
    list.push(constraint);
    true
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use iddqd::BiHashMap;
    use postgres_types::Type;

    use super::*;
    use crate::catalog::{Catalog, ColumnCollation, ColumnMetadata, TableMetadata, TypeModifier};
    use crate::oid::TypeOid;
    use crate::query::ast::NodeId;
    use crate::query::ast::rope::{NodeKind, View};
    use crate::query::constraints::TableConstraint;
    use crate::query::decorrelate::query_decorrelate;
    use crate::query::predicates::query_branch_predicates_build;
    use crate::query::resolve::ResolvedQuery;

    /// Tables `a`, `b` and `c`, each `(id, x, y)` of int4.
    fn catalog() -> Catalog {
        let int_column = |name: &str, position: i16| ColumnMetadata {
            name: name.into(),
            position: ColumnPosition::from_raw(position),
            type_oid: TypeOid::from_raw(23),
            data_type: Type::INT4,
            type_name: "int4".into(),
            cache_type_name: "int4".into(),
            type_modifier: TypeModifier::NONE,
            is_primary_key: position == 1,
            collation: ColumnCollation::BYTES,
        };
        let mut tables = BiHashMap::new();
        for (oid, name) in (1001..).zip(["a", "b", "c"]) {
            tables.insert_overwrite(
                TableMetadata::for_test(
                    name,
                    oid,
                    [int_column("id", 1), int_column("x", 2), int_column("y", 3)],
                )
                .into(),
            );
        }
        tables
    }

    /// `sql` resolved, then decorrelated when it has a subquery to rewrite.
    fn resolve(sql: &str) -> ResolvedQuery {
        let bound = ResolvedQuery::parse_resolve(sql, &catalog(), &["public"]).expect("resolve");
        query_decorrelate(&bound, &HashSet::new())
            .expect("decorrelate")
            .unwrap_or(bound)
    }

    fn root_predicates(bound: &ResolvedQuery) -> QueryBranchPredicates {
        query_branch_predicates_build(bound, bound.select().expect("a SELECT"))
    }

    /// The slot a qualifier names among `branch`'s references.
    fn slot_of(bound: &ResolvedQuery, branch: &QueryBranchPredicates, name: &str) -> SlotId {
        branch
            .table_references()
            .iter()
            .map(|reference| reference.slot)
            .find(|slot| {
                bound
                    .bindings()
                    .slot(*slot)
                    .is_some_and(|table_slot| table_slot.qualifier() == name)
            })
            .unwrap_or_else(|| panic!("a reference named {name}"))
    }

    fn constraint_text(constraint: &TableConstraint) -> String {
        let column = &constraint.column;
        match &constraint.kind {
            ColumnConstraintKind::Comparison { op, value } => format!("{column} {op:?} {value:?}"),
            ColumnConstraintKind::AnyOf(values) => format!("{column} AnyOf {values:?}"),
            ColumnConstraintKind::CastComparison { cast, op, value } => {
                format!("{column}::{cast:?} {op:?} {value:?}")
            }
            ColumnConstraintKind::NullTest(test) => format!("{column} {test:?}"),
        }
    }

    /// One line per reference of the root SELECT, in FROM order.
    fn reference_lines(sql: &str) -> Vec<String> {
        reference_lines_of(&resolve(sql))
    }

    fn reference_lines_of(bound: &ResolvedQuery) -> Vec<String> {
        let branch = root_predicates(bound);
        let bindings = bound.bindings();
        branch
            .table_references()
            .iter()
            .map(|reference| {
                let slot = reference.slot;
                let relation = branch
                    .relation_predicates(slot)
                    .expect("relation predicates");
                let role = branch
                    .table_reference_predicates(slot)
                    .expect("reference predicates")
                    .outer_join_role;
                let mut filters: Vec<String> =
                    relation.filters.iter().map(constraint_text).collect();
                filters.sort();
                let mut links = relation.link_columns.clone();
                links.sort();
                let name = bindings.slot(slot).expect("slot").qualifier().to_owned();
                format!(
                    "{name} exact={} role={role:?} filters=[{}] links=[{}]",
                    relation.exact,
                    filters.join(", "),
                    links.join(", ")
                )
            })
            .collect()
    }

    fn reduced_joins(sql: &str) -> Vec<bool> {
        let bound = resolve(sql);
        root_predicates(&bound)
            .joins()
            .iter()
            .map(|join| join.reduced)
            .collect()
    }

    /// An outer join is reduced by a NULL-rejecting conjunct in WHERE or an
    /// enclosing ON, never by its own ON, and not by `IS NULL`.
    #[test]
    fn test_outer_join_reduction() {
        #[rustfmt::skip]
        let cases: &[(&str, &[bool])] = &[
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id", &[false]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND b.x = 1", &[false]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x = 1", &[true]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE a.x = 1", &[false]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x IS NULL", &[false]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x IS NOT NULL", &[true]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND b.x IS NOT NULL", &[false]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x + 1 = 2", &[false]),
            ("SELECT * FROM a RIGHT JOIN b ON b.id = a.id WHERE a.x = 1", &[true]),
            // Pre-order: the outer join first, then the nested one.
            ("SELECT * FROM a LEFT JOIN (b LEFT JOIN c ON c.id = b.id) ON b.id = a.id \
              AND c.x = 1", &[false, true]),
            ("SELECT * FROM a LEFT JOIN (b LEFT JOIN c ON c.id = b.id) ON b.id = a.id \
              WHERE c.x = 1", &[true, true]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id JOIN c ON c.x = b.x",
             &[false, true]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id, c WHERE b.y = c.y",
             &[false, true]),
        ];
        for (sql, expected) in cases {
            assert_eq!(reduced_joins(sql), *expected, "{sql}");
        }
    }

    /// Under an unreduced LEFT join, a WHERE conjunct can hold on the
    /// padding alone, so it filters the preserved side only.
    #[test]
    fn test_anti_join_where_filters_preserved_side_only() {
        let bound = resolve("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x IS NULL");
        let branch = root_predicates(&bound);
        let (a, b) = (slot_of(&bound, &branch, "a"), slot_of(&bound, &branch, "b"));
        let where_conjunct = branch
            .conjuncts()
            .iter()
            .find(|conjunct| conjunct.scope == ConjunctScope::Where)
            .expect("the WHERE conjunct");
        assert!(branch.conjunct_filters(where_conjunct, a));
        assert!(!branch.conjunct_filters(where_conjunct, b));
        let on_conjunct = branch
            .conjuncts()
            .iter()
            .find(|conjunct| matches!(conjunct.scope, ConjunctScope::On(_)))
            .expect("the ON conjunct");
        assert!(!branch.conjunct_filters(on_conjunct, a));
        assert!(branch.conjunct_filters(on_conjunct, b));
    }

    /// Each conjunct a NULL-padded row can satisfy, as its scope and the
    /// references it mentions.
    fn null_padded_lines(sql: &str) -> Vec<String> {
        let bound = resolve(sql);
        let branch = root_predicates(&bound);
        branch
            .null_padded_conjuncts()
            .map(|conjunct| {
                let mut names: Vec<&str> = conjunct
                    .columns
                    .iter()
                    .filter_map(|column| bound.bindings().slot(column.slot))
                    .map(|slot| slot.qualifier())
                    .collect();
                names.sort_unstable();
                names.dedup();
                format!("{:?} [{}]", conjunct.scope, names.join(", "))
            })
            .collect()
    }

    /// A conjunct can hold on padding when it mentions a reference from
    /// above an unreduced outer join that NULL-fills it: from WHERE or an
    /// enclosing ON, whichever side of that join it sits on. A
    /// NULL-rejecting conjunct reduces the join instead, and a join's own
    /// ON decides which partner attaches.
    #[test]
    fn test_null_padded_conjuncts() {
        #[rustfmt::skip]
        let cases: &[(&str, &[&str])] = &[
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x IS NULL", &["Where [b]"]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x IS NOT NULL", &[]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE a.x = 1", &[]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND b.x IS NULL", &[]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x + 1 = 2", &["Where [b]"]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x BETWEEN 1 AND 2", &[]),
            ("SELECT * FROM a LEFT JOIN (b LEFT JOIN c ON c.id = b.id) ON b.id = a.id WHERE c.x IS NULL",
             &["Where [c]"]),
            ("SELECT * FROM a LEFT JOIN (b LEFT JOIN c ON c.id = b.id) ON b.id = a.id AND c.x IS NULL",
             &["On(JoinId(0)) [c]"]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id LEFT JOIN c ON c.id = a.id AND b.x IS NULL",
             &["On(JoinId(0)) [b]"]),
            ("SELECT * FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.id = a.id)", &["Where [b]"]),
        ];
        for (sql, expected) in cases {
            assert_eq!(null_padded_lines(sql), *expected, "{sql}");
        }
    }

    /// Each reference's filters, exactness, link columns and role, per
    /// query: single tables, then joins, then subqueries and expressions.
    #[rustfmt::skip]
    const REFERENCE_PREDICATE_CASES: &[(&str, &[&str])] = &[
        ("SELECT * FROM a WHERE x = 1 AND y IN (2, 1)",
         &["a exact=true role=Kept filters=[x Equal Integer(1), y AnyOf [Integer(1), Integer(2)]] links=[]"]),
        ("SELECT * FROM a",
         &["a exact=true role=Kept filters=[] links=[]"]),
        // A same-reference equality describes no row set by itself.
        ("SELECT * FROM a WHERE x = y",
         &["a exact=false role=Kept filters=[] links=[]"]),
        // The literal bound of a BETWEEN holds without the other.
        ("SELECT * FROM a WHERE x BETWEEN 1 AND y",
         &["a exact=false role=Kept filters=[x GreaterThanOrEqual Integer(1)] links=[]"]),
        ("SELECT * FROM a WHERE x NOT IN (1, y, 2)",
         &["a exact=false role=Kept filters=[x NotEqual Integer(1), x NotEqual Integer(2)] links=[]"]),
        // An outer equality carries a constraint from the preserved side only.
        ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE a.id = 5",
         &["a exact=true role=Kept filters=[id Equal Integer(5)] links=[id]",
           "b exact=false role=Terminal filters=[id Equal Integer(5)] links=[]"]),
        ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND b.x = 5",
         &["a exact=true role=Kept filters=[] links=[id]",
           "b exact=false role=Terminal filters=[x Equal Integer(5)] links=[]"]),
        // A preserved-side ON literal filters nothing but is a link column.
        ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND a.x = 1",
         &["a exact=true role=Kept filters=[] links=[id, x]",
           "b exact=false role=Terminal filters=[] links=[]"]),
        // Reduced: the equality carries both ways and b is kept.
        ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.id = 5",
         &["a exact=false role=Kept filters=[id Equal Integer(5)] links=[id]",
           "b exact=false role=Kept filters=[id Equal Integer(5)] links=[id]"]),
        ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x IS NULL",
         &["a exact=false role=Kept filters=[] links=[id]",
           "b exact=false role=Optional filters=[] links=[id]"]),
        ("SELECT * FROM a RIGHT JOIN b ON b.id = a.id WHERE b.x = 1",
         &["a exact=false role=Terminal filters=[] links=[]",
           "b exact=true role=Kept filters=[x Equal Integer(1)] links=[id]"]),
        // A table referenced from an enclosing ON is optional.
        ("SELECT * FROM a LEFT JOIN b ON b.id = a.id LEFT JOIN c ON c.x = b.x",
         &["a exact=true role=Kept filters=[] links=[id]",
           "b exact=false role=Optional filters=[] links=[id, x]",
           "c exact=false role=Terminal filters=[] links=[]"]),
        // A reference beside another on a NULL-filled side is no leaf;
        // one alone on its innermost NULL-filled side is.
        ("SELECT * FROM a LEFT JOIN (b LEFT JOIN c ON c.id = b.id) ON b.id = a.id",
         &["a exact=true role=Kept filters=[] links=[id]",
           "b exact=false role=Optional filters=[] links=[id]",
           "c exact=false role=Terminal filters=[] links=[]"]),
        ("SELECT * FROM a LEFT JOIN (b JOIN c ON c.id = b.id) ON b.id = a.id",
         &["a exact=true role=Kept filters=[] links=[id]",
           "b exact=false role=Optional filters=[] links=[id]",
           "c exact=false role=Optional filters=[] links=[id]"]),
        // Expression ON and cross-table WHERE columns are link columns.
        ("SELECT * FROM a JOIN b ON b.id = a.x + 1 WHERE a.y = 1",
         &["a exact=false role=Kept filters=[y Equal Integer(1)] links=[x]",
           "b exact=false role=Kept filters=[] links=[id]"]),
        ("SELECT * FROM a JOIN b ON b.id = a.id WHERE a.x < b.y",
         &["a exact=false role=Kept filters=[] links=[id, x]",
           "b exact=false role=Kept filters=[] links=[id, y]"]),
        // A comma list is a chain of cross joins.
        ("SELECT * FROM a, b, c WHERE a.id = b.id AND b.id = c.id AND c.x = 3",
         &["a exact=false role=Kept filters=[] links=[id]",
           "b exact=false role=Kept filters=[] links=[id]",
           "c exact=false role=Kept filters=[x Equal Integer(3)] links=[id]"]),
        // An inner merged column is its left side; USING is an equality.
        ("SELECT * FROM a JOIN b USING (id) WHERE id = 1",
         &["a exact=false role=Kept filters=[id Equal Integer(1)] links=[id]",
           "b exact=false role=Kept filters=[id Equal Integer(1)] links=[id]"]),
        // An outer merged column isn't recognized yet; it reads the left side.
        ("SELECT * FROM a LEFT JOIN b USING (id) WHERE id = 1",
         &["a exact=false role=Kept filters=[] links=[id]",
           "b exact=false role=Terminal filters=[] links=[]"]),
        // A derived table is a reference but never exact.
        ("SELECT * FROM a JOIN (SELECT id FROM b WHERE x = 1) d ON d.id = a.id WHERE d.id = 2",
         &["a exact=false role=Kept filters=[id Equal Integer(2)] links=[id]",
           "d exact=false role=Kept filters=[id Equal Integer(2)] links=[id]"]),
        // An uncorrelated subquery's tables don't link: its own read
        // loads them whatever the outer rows are.
        ("SELECT * FROM a WHERE x = 1 AND y IN (SELECT b.y FROM b)",
         &["a exact=false role=Kept filters=[x Equal Integer(1)] links=[]"]),
        ("SELECT * FROM a WHERE y IN (SELECT b.y FROM b JOIN c ON c.id = b.id WHERE c.x + 1 = 2)",
         &["a exact=false role=Kept filters=[] links=[]"]),
        ("SELECT * FROM a WHERE x NOT IN (SELECT b.x FROM b)",
         &["a exact=false role=Kept filters=[] links=[]"]),
        // A terminal reference has no links, whatever its ON.
        ("SELECT * FROM a LEFT JOIN b ON b.x + 1 = a.x",
         &["a exact=true role=Kept filters=[] links=[x]",
           "b exact=false role=Terminal filters=[] links=[]"]),
        ("SELECT * FROM a LEFT JOIN b ON b.x::text = a.y::text",
         &["a exact=true role=Kept filters=[] links=[y]",
           "b exact=false role=Terminal filters=[] links=[]"]),
        // Beside a partner on the NULL-filled side, it stays optional and linked.
        ("SELECT * FROM a LEFT JOIN (b JOIN c ON c.id = b.id) ON b.x = a.x",
         &["a exact=true role=Kept filters=[] links=[x]",
           "b exact=false role=Optional filters=[] links=[id, x]",
           "c exact=false role=Optional filters=[] links=[id]"]),
        // A null test in an outer join's ON: on the nullable side it filters
        // the rows that attach and leaves the side terminal; on the
        // preserved side it decides which nullable row attaches, so its
        // column is a link column (PGC-510, PGC-533).
        ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND b.x IS NULL",
         &["a exact=true role=Kept filters=[] links=[id]",
           "b exact=false role=Terminal filters=[x IsNull] links=[]"]),
        ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND a.x IS NULL WHERE a.y = 1",
         &["a exact=true role=Kept filters=[y Equal Integer(1)] links=[id, x]",
           "b exact=false role=Terminal filters=[] links=[]"]),
        ("SELECT * FROM a RIGHT JOIN b ON b.id = a.id AND a.x IS NOT NULL",
         &["a exact=false role=Terminal filters=[x IsNotNull] links=[]",
           "b exact=true role=Kept filters=[] links=[id]"]),
        ("SELECT * FROM a JOIN b ON b.id = a.id AND b.x IS NULL WHERE a.y = 1",
         &["a exact=false role=Kept filters=[y Equal Integer(1)] links=[id]",
           "b exact=false role=Kept filters=[x IsNull] links=[id]"]),
        // A null test in WHERE is a filter like any comparison; `IS NOT
        // NULL` on the nullable side reduces the join, `IS NULL` does not.
        ("SELECT * FROM a WHERE x IS NULL",
         &["a exact=true role=Kept filters=[x IsNull] links=[]"]),
        ("SELECT * FROM a LEFT JOIN b ON b.id = a.id WHERE b.x IS NOT NULL",
         &["a exact=false role=Kept filters=[] links=[id]",
           "b exact=false role=Kept filters=[x IsNotNull] links=[id]"]),
        // `IS NOT NULL` carries over an equality; `IS NULL` admits no row
        // beside one, so it stays where it is.
        ("SELECT * FROM a JOIN b ON b.x = a.x WHERE a.x IS NOT NULL",
         &["a exact=false role=Kept filters=[x IsNotNull] links=[x]",
           "b exact=false role=Kept filters=[x IsNotNull] links=[x]"]),
        ("SELECT * FROM a JOIN b ON b.x = a.x WHERE a.x IS NULL",
         &["a exact=false role=Kept filters=[x IsNull] links=[x]",
           "b exact=false role=Kept filters=[] links=[x]"]),
    ];

    #[test]
    fn test_reference_predicates() {
        for (sql, expected) in REFERENCE_PREDICATE_CASES {
            assert_eq!(reference_lines(sql), *expected, "{sql}");
        }
    }

    /// Any predicate in a join's ON is read like a WHERE conjunct over the
    /// join's reach (PGC-534): a range on the nullable side filters it and
    /// leaves it terminal, on the preserved side it is a link column, and a
    /// cross-reference comparison is opaque with both columns linked.
    #[test]
    fn test_join_on_predicates_per_reference() {
        #[rustfmt::skip]
        let cases: &[(&str, &[&str])] = &[
            ("SELECT * FROM a JOIN b ON b.id = a.id AND b.x > 5",
             &["a exact=false role=Kept filters=[] links=[id]",
               "b exact=false role=Kept filters=[x GreaterThan Integer(5)] links=[id]"]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND b.x > 5",
             &["a exact=true role=Kept filters=[] links=[id]",
               "b exact=false role=Terminal filters=[x GreaterThan Integer(5)] links=[]"]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND b.x BETWEEN 1 AND 5",
             &["a exact=true role=Kept filters=[] links=[id]",
               "b exact=false role=Terminal filters=[x GreaterThanOrEqual Integer(1), x LessThanOrEqual Integer(5)] links=[]"]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND b.x IN (1, 2)",
             &["a exact=true role=Kept filters=[] links=[id]",
               "b exact=false role=Terminal filters=[x AnyOf [Integer(1), Integer(2)]] links=[]"]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND a.x > 5",
             &["a exact=true role=Kept filters=[] links=[id, x]",
               "b exact=false role=Terminal filters=[] links=[]"]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND a.x > b.y",
             &["a exact=true role=Kept filters=[] links=[id, x]",
               "b exact=false role=Terminal filters=[] links=[]"]),
            ("SELECT * FROM a JOIN b ON b.id = a.id AND a.x > b.y",
             &["a exact=false role=Kept filters=[] links=[id, x]",
               "b exact=false role=Kept filters=[] links=[id, y]"]),
            ("SELECT * FROM a LEFT JOIN b ON b.id = a.id AND (b.x > 5 OR b.y < 2)",
             &["a exact=true role=Kept filters=[] links=[id]",
               "b exact=false role=Terminal filters=[] links=[]"]),
        ];
        for (sql, expected) in cases {
            assert_eq!(reference_lines(sql), *expected, "{sql}");
        }

        let bound = resolve("SELECT * FROM a JOIN b ON b.id = a.id AND a.x > b.y");
        let branch = root_predicates(&bound);
        for name in ["a", "b"] {
            let relation = branch
                .relation_predicates(slot_of(&bound, &branch, name))
                .expect("relation predicates");
            assert!(
                relation.unrecognized,
                "{name} is mentioned by the opaque comparison"
            );
        }
    }

    /// A subquery that reads the outer rows links them, at any depth; one
    /// correlated only within itself doesn't.
    #[test]
    fn test_correlated_subquery_links() {
        #[rustfmt::skip]
        let cases: &[(&str, &[&str])] = &[
            ("SELECT * FROM a WHERE x IN (SELECT b.x FROM b WHERE b.y = a.y)",
             &["a exact=false role=Kept filters=[] links=[x, y]"]),
            ("SELECT * FROM a WHERE x IN (SELECT b.x FROM b WHERE b.y IN (SELECT c.y FROM c WHERE c.id = a.id))",
             &["a exact=false role=Kept filters=[] links=[id, x]"]),
            ("SELECT * FROM a WHERE x IN (SELECT b.x FROM b WHERE b.y IN (SELECT c.y FROM c WHERE c.id = b.id))",
             &["a exact=false role=Kept filters=[] links=[]"]),
        ];
        for (sql, expected) in cases {
            // Resolved without decorrelation, which would turn these into joins.
            let bound =
                ResolvedQuery::parse_resolve(sql, &catalog(), &["public"]).expect("resolve");
            assert_eq!(reference_lines_of(&bound), *expected, "{sql}");
        }
    }

    /// A reference an unreadable conjunct mentions is flagged, so CDC never
    /// takes its empty filters for no restriction.
    #[test]
    fn test_unrecognized_conjunct_flagged() {
        let bound = resolve("SELECT * FROM a JOIN b ON b.id = a.id WHERE a.x + 1 = 2 AND b.y = 3");
        let branch = root_predicates(&bound);
        let unrecognized = |name: &str| {
            branch
                .relation_predicates(slot_of(&bound, &branch, name))
                .expect("relation predicates")
                .unrecognized
        };
        assert!(unrecognized("a"));
        assert!(!unrecognized("b"));
    }

    /// A json operator is never a constraint (PGC-577): standing alone as
    /// a predicate or under a comparison, it leaves its reference
    /// unrecognized with empty filters, so CDC evaluates every change to
    /// the table on the cache PG.
    #[test]
    fn test_json_operator_conjunct_is_opaque() {
        for sql in [
            "SELECT * FROM a JOIN b ON b.id = a.id WHERE a.x @> '{\"k\": 1}'",
            "SELECT * FROM a JOIN b ON b.id = a.id WHERE a.x ->> 'k' = 'v'",
            "SELECT * FROM a JOIN b ON b.id = a.id WHERE (a.x ->> 'k')::int IN (1, 2)",
        ] {
            let bound = resolve(sql);
            let branch = root_predicates(&bound);
            let predicates = |name: &str| {
                branch
                    .relation_predicates(slot_of(&bound, &branch, name))
                    .expect("relation predicates")
            };
            assert!(predicates("a").unrecognized, "{sql}");
            assert!(predicates("a").filters.is_empty(), "{sql}");
            assert!(!predicates("a").exact, "{sql}");
            assert!(!predicates("b").unrecognized, "{sql}");
        }
    }

    /// A null test over a bare column is read as a constraint; over any
    /// other expression it is kept opaque for its columns (PGC-533).
    #[test]
    fn test_null_test_recognized_on_bare_column_only() {
        let unrecognized = |sql: &str, name: &str| {
            let bound = resolve(sql);
            let branch = root_predicates(&bound);
            branch
                .relation_predicates(slot_of(&bound, &branch, name))
                .expect("relation predicates")
                .unrecognized
        };
        let bare = "SELECT * FROM a LEFT JOIN b ON b.id = a.id AND b.x IS NULL";
        assert!(!unrecognized(bare, "a"));
        assert!(!unrecognized(bare, "b"));
        let expression = "SELECT * FROM a LEFT JOIN b ON b.id = a.id AND b.x + 1 IS NULL";
        assert!(!unrecognized(expression, "a"));
        assert!(unrecognized(expression, "b"));
    }

    /// Each reference of a self-join keeps its own filters.
    #[test]
    fn test_self_join_filters_per_reference() {
        let bound =
            resolve("SELECT * FROM a a1 JOIN a a2 ON a2.id = a1.x WHERE a1.y = 1 AND a2.y = 2");
        let branch = root_predicates(&bound);
        let filters = |name: &str| {
            let slot = slot_of(&bound, &branch, name);
            let relation = branch
                .relation_predicates(slot)
                .expect("relation predicates");
            relation
                .filters
                .iter()
                .map(constraint_text)
                .collect::<Vec<_>>()
        };
        assert_eq!(filters("a1"), ["y Equal Integer(1)"]);
        assert_eq!(filters("a2"), ["y Equal Integer(2)"]);
    }

    /// Each reference of a self-join links on its own side of the equality.
    #[test]
    fn test_self_join_link_columns_per_reference() {
        let bound = resolve("SELECT * FROM a e JOIN a m ON m.id = e.x");
        let branch = root_predicates(&bound);
        let links = |name: &str| {
            let slot = slot_of(&bound, &branch, name);
            branch
                .relation_predicates(slot)
                .expect("relation predicates")
                .link_columns
                .clone()
        };
        assert_eq!(links("e"), ["x"]);
        assert_eq!(links("m"), ["id"]);
    }

    /// The SELECTs under the root, by position.
    fn nested_select_ids(bound: &ResolvedQuery) -> Vec<NodeId> {
        bound
            .tree()
            .root()
            .node_ref()
            .subtree()
            .filter(|position| {
                matches!(position.kind(), NodeKind::Select { .. })
                    && bound.select().is_none_or(|root| root.id() != position.id())
            })
            .map(|position| position.id())
            .collect()
    }

    /// In a correlated branch, a conjunct on an enclosing SELECT's column
    /// filters nothing, and the branch's columns in it are link columns.
    #[test]
    fn test_correlated_branch_conjuncts_external() {
        let bound = ResolvedQuery::parse_resolve(
            "SELECT * FROM a WHERE EXISTS \
             (SELECT 1 FROM b WHERE b.id = a.id AND b.x = 1 AND a.y = 2)",
            &catalog(),
            &["public"],
        )
        .expect("resolve");
        let [select_id] = nested_select_ids(&bound)[..] else {
            panic!("one nested SELECT");
        };
        let select = bound.select_node(select_id).expect("the subquery SELECT");
        let branch = query_branch_predicates_build(&bound, select);
        let b = slot_of(&bound, &branch, "b");
        let external: Vec<bool> = branch.conjuncts().iter().map(|c| c.external).collect();
        assert_eq!(external, [true, false, true]);
        let relation = branch.relation_predicates(b).expect("relation predicates");
        let filters: Vec<String> = relation.filters.iter().map(constraint_text).collect();
        assert_eq!(filters, ["x Equal Integer(1)"]);
        assert_eq!(relation.link_columns, ["id"]);
        assert!(!relation.exact);
    }
}
