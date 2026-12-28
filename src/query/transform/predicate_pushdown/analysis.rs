//! What predicate pushdown moves: the candidate SELECTs, the conjuncts
//! that leave each one's WHERE, and the branches they are restated in.

use ecow::EcoString;

use crate::query::ast::rope::{
    Body, NodeKind, NodeRef, Query, Scalar, ScalarKind, Select, SelectItem, Source, Star, View,
    Where,
};
use crate::query::resolve::{
    Bindings, ColumnBinding, ColumnTarget, ResolvedQuery, SlotId, StarItem,
};

/// What a pushed predicate's column reference becomes in one branch: the
/// branch's own column node, placed again so its binding follows, or a
/// reference built for a column a star expanded to, bound once placed.
#[derive(Clone, Copy)]
pub(super) enum BranchColumn<'t> {
    Node(NodeRef<'t>),
    Star(ColumnBinding),
}

/// One branch SELECT of a derived table and what each of its output
/// positions projects.
pub(super) struct Branch<'t> {
    pub(super) select: Select<'t>,
    /// Each output position as the column it projects; `None` where the
    /// output is not a plain column.
    outputs: Vec<Option<BranchColumn<'t>>>,
}

/// A candidate SELECT and what moves out of its WHERE.
pub(super) struct Move<'t> {
    pub(super) select: Select<'t>,
    pub(super) source: Source<'t>,
    /// The derived table's output names, by position: what a pushed
    /// conjunct's columns name.
    names: Vec<Option<EcoString>>,
    pub(super) pushed: Vec<Where<'t>>,
    pub(super) remaining: Vec<Where<'t>>,
    pub(super) branches: Vec<Branch<'t>>,
}

impl<'t> Move<'t> {
    /// What `column` of a pushed conjunct becomes in `branch`.
    pub(super) fn branch_column(
        &self,
        branch: &Branch<'t>,
        column: &str,
    ) -> Option<BranchColumn<'t>> {
        let position = self
            .names
            .iter()
            .position(|name| name.as_deref() == Some(column))?;
        branch.outputs.get(position).copied().flatten()
    }
}

/// Every move of `bound`, candidates in pre-order; empty when nothing
/// moves.
pub(super) fn query_moves(bound: &ResolvedQuery) -> Vec<Move<'_>> {
    let analysis = Analysis {
        bound,
        bindings: bound.bindings(),
    };
    let mut moves = Vec::new();
    analysis.moves_collect(bound.tree().root(), &mut moves);
    moves
}

struct Analysis<'a> {
    bound: &'a ResolvedQuery,
    bindings: &'a Bindings,
}

impl<'t> Analysis<'t> {
    /// Candidates in pre-order: a query's SELECT, or each branch of its
    /// set operation.
    fn moves_collect(&self, query: Query<'t>, out: &mut Vec<Move<'t>>) {
        match query.body() {
            Body::Select(select) => out.extend(self.select_move(select)),
            Body::SetOp(set_op) => {
                self.moves_collect(set_op.left(), out);
                self.moves_collect(set_op.right(), out);
            }
            Body::Values(_) => {}
        }
    }

    /// One SELECT: its sole FROM source must be a derived table without
    /// LIMIT, and it must have a WHERE to push from.
    fn select_move(&self, select: Select<'t>) -> Option<Move<'t>> {
        let where_clause = select.where_clause()?;
        let mut from = select.from();
        let (Some(source), None) = (from.next(), from.next()) else {
            return None;
        };
        let (derived, body) = match source {
            Source::Subquery(subquery) => (subquery.id(), subquery.query()),
            Source::CteRef(cte_ref) => (cte_ref.id(), cte_ref.query()),
            Source::Table(_) | Source::Join(_) => return None,
        };
        if body.has_limit() {
            return None;
        }
        let slot = self.bindings.source(derived)?;
        let mut branches = Vec::new();
        self.branches_collect(body, &mut branches)?;
        let mut planned = Move {
            select,
            source,
            names: self.bound.output_names(body),
            pushed: Vec::new(),
            remaining: Vec::new(),
            branches,
        };
        for conjunct in where_clause.conjuncts() {
            if self.conjunct_targets(conjunct, slot) && planned.conjunct_restatable(conjunct) {
                planned.pushed.push(conjunct);
            } else {
                planned.remaining.push(conjunct);
            }
        }
        (!planned.pushed.is_empty()).then_some(planned)
    }

    /// The branch SELECTs of a derived table in pre-order; `None` when a
    /// branch can take no predicate, which keeps every conjunct outside.
    fn branches_collect(&self, query: Query<'t>, out: &mut Vec<Branch<'t>>) -> Option<()> {
        match query.body() {
            Body::Select(select) => {
                if !branch_is_safe(select) {
                    return None;
                }
                out.push(Branch {
                    select,
                    outputs: self.branch_outputs(select),
                });
                Some(())
            }
            Body::SetOp(set_op) => {
                self.branches_collect(set_op.left(), out)?;
                self.branches_collect(set_op.right(), out)
            }
            Body::Values(_) => None,
        }
    }

    /// Each output position of a branch as the column it projects, stars
    /// expanded; `None` where the output is not a plain column.
    fn branch_outputs(&self, branch: Select<'t>) -> Vec<Option<BranchColumn<'t>>> {
        let Some(items) = branch.items() else {
            return Vec::new();
        };
        let mut outputs = Vec::with_capacity(items.len());
        for item in items {
            match item {
                SelectItem::Expr(expr) => outputs.push(self.plain_column(expr.expr())),
                SelectItem::Star(star) => self.star_outputs(star, &mut outputs),
            }
        }
        outputs
    }

    /// The columns a star expanded to; a merged column is not a plain one.
    fn star_outputs(&self, star: Star<'t>, outputs: &mut Vec<Option<BranchColumn<'t>>>) {
        for item in self.bindings.star_by_id(star.id()).unwrap_or(&[]) {
            outputs.push(match item {
                StarItem::Column(binding) => Some(BranchColumn::Star(*binding)),
                StarItem::Merged(_) => None,
            });
        }
    }

    /// `expr` when it is a column reference bound to a column.
    fn plain_column(&self, expr: Scalar<'t>) -> Option<BranchColumn<'t>> {
        let ScalarKind::Column(column) = expr.kind() else {
            return None;
        };
        matches!(
            self.bindings.column_by_id(column.id()),
            Some(ColumnTarget::Column(_))
        )
        .then(|| BranchColumn::Node(column.node_ref()))
    }

    /// A conjunct can move when every column it references binds to the
    /// derived table, it references at least one, and it holds no subquery.
    fn conjunct_targets(&self, conjunct: Where<'t>, slot: SlotId) -> bool {
        let mut referenced = false;
        for position in conjunct.node_ref().subtree() {
            if let NodeKind::Column { .. } = position.kind() {
                referenced = true;
                if !matches!(
                    self.bindings.column_by_id(position.id()),
                    Some(ColumnTarget::Column(binding)) if binding.slot == slot
                ) {
                    return false;
                }
            } else if matches!(
                position.kind(),
                NodeKind::WhereSubquery { .. } | NodeKind::ScalarSubquery
            ) {
                return false;
            }
        }
        referenced
    }
}

impl<'t> Move<'t> {
    /// Whether `conjunct` can be restated against every branch: its form
    /// is one the rewrite copies, and each of its columns has a plain
    /// column behind it in each branch.
    fn conjunct_restatable(&self, conjunct: Where<'t>) -> bool {
        conjunct_is_restatable(conjunct)
            && self.branches.iter().all(|branch| {
                conjunct.node_ref().subtree().all(|position| {
                    if let NodeKind::Column { column, .. } = position.kind() {
                        self.branch_column(branch, column).is_some()
                    } else {
                        true
                    }
                })
            })
    }
}

/// The expression forms the rewrite restates: comparisons, logic and
/// multi-operand predicates over columns, literals and arrays.
fn conjunct_is_restatable(conjunct: Where<'_>) -> bool {
    conjunct.node_ref().subtree().all(|position| {
        matches!(
            position.kind(),
            NodeKind::Unary { .. }
                | NodeKind::Binary { .. }
                | NodeKind::Multi { .. }
                | NodeKind::Column { .. }
                | NodeKind::Literal(_)
                | NodeKind::Placeholder(_)
                | NodeKind::Array { .. }
        )
    })
}

/// A branch can take a predicate unless grouping, HAVING or a window
/// function in its select list would change what the predicate means.
fn branch_is_safe(branch: Select<'_>) -> bool {
    if branch.group_by().len() > 0 || branch.having().is_some() {
        return false;
    }
    branch.items().is_none_or(|mut items| {
        !items.any(|item| match item {
            SelectItem::Expr(expr) => {
                matches!(expr.expr().kind(), ScalarKind::Function(function) if function.over().is_some())
            }
            SelectItem::Star(_) => false,
        })
    })
}
