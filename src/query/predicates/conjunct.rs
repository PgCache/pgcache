//! A predicate split into AND-ed parts, each recognized as a column
//! constraint, a column equality or neither.

use std::cmp::Ordering;

use smallvec::{SmallVec, smallvec};

use super::{ColumnConstraint, ConjunctForm};
use crate::catalog::TextOrder;
use crate::query::ast::rope::{
    Binary, Column, Multi, NodeRef, Run, Scalar, ScalarKind, Unary, View, Where, WhereKind,
};
use crate::query::ast::{BinaryOp, LiteralValue, MultiOp, NodeId, UnaryOp};
use crate::query::cast::{
    Comparand, cast_target_compare, cast_target_is_coercion_supported, comparison_canonicalize,
    scalar_leaf,
};
use crate::query::constraints::{
    ColumnConstraintKind, ConstraintValue, NullTest, literal_is_incomparable,
};
use crate::query::resolve::{BoundView, ColumnBinding};
use crate::query::typed_compare::ColumnCompare;

/// One AND-ed part of a predicate: its form and the operand subtrees it
/// reads. A `BETWEEN` or `NOT IN` is several parts over shared operands.
pub(super) struct ConjunctPart<'t> {
    pub(super) form: ConjunctForm,
    pub(super) node: NodeId,
    pub(super) operands: SmallVec<[NodeRef<'t>; 2]>,
}

impl<'t> ConjunctPart<'t> {
    fn whole(form: ConjunctForm, expr: Where<'t>) -> Self {
        Self {
            form,
            node: expr.id(),
            operands: smallvec![expr.node_ref()],
        }
    }
}

/// The parts of `expr`, left to right.
pub(super) fn conjunct_parts_collect<'t>(
    bound: BoundView<'_>,
    expr: Where<'t>,
    parts: &mut Vec<ConjunctPart<'t>>,
) {
    for conjunct in expr.conjuncts() {
        match conjunct.kind() {
            WhereKind::Binary(binary) if binary.op().is_comparison() => {
                parts.push(ConjunctPart::whole(
                    comparison_form(bound, binary),
                    conjunct,
                ));
            }
            WhereKind::Multi(multi) => multi_parts_collect(bound, conjunct, multi, parts),
            WhereKind::Unary(unary) => {
                parts.push(ConjunctPart::whole(null_test_form(bound, unary), conjunct));
            }
            WhereKind::Scalar(_) | WhereKind::Binary(_) | WhereKind::Subquery(_) => {
                parts.push(ConjunctPart::whole(ConjunctForm::Opaque, conjunct));
            }
        }
    }
}

/// A WHERE operand when it is a bare column or value.
enum Operand<'t> {
    Column(Column<'t>),
    Value(Comparand<'t>),
    Other,
}

fn operand(expr: Where<'_>) -> Operand<'_> {
    match expr.kind() {
        WhereKind::Scalar(scalar) => match scalar.kind() {
            ScalarKind::Column(column) => Operand::Column(column),
            ScalarKind::Literal(literal) => Operand::Value(Comparand::Literal(literal.value())),
            ScalarKind::Placeholder(placeholder) => {
                Operand::Value(Comparand::Placeholder(placeholder.number()))
            }
            ScalarKind::Function(_)
            | ScalarKind::Case(_)
            | ScalarKind::Operator(_)
            | ScalarKind::Subquery(_)
            | ScalarKind::Array(_)
            | ScalarKind::TypeCast(_) => Operand::Other,
        },
        WhereKind::Unary(_)
        | WhereKind::Binary(_)
        | WhereKind::Multi(_)
        | WhereKind::Subquery(_) => Operand::Other,
    }
}

/// A constraint that reads no value of the column's own type: a null test,
/// or a comparison in a cast's domain.
fn column_constraint_form(
    bound: BoundView<'_>,
    column: Column<'_>,
    kind: ColumnConstraintKind,
) -> ConjunctForm {
    match bound.column_binding_at(column.id()) {
        Some(column) => ConjunctForm::Constraint(ColumnConstraint { column, kind }),
        None => ConjunctForm::Opaque,
    }
}

/// The one place a read's literal becomes its column's value, so everything
/// derived from the constraint (ranges, index keys, row matches) compares
/// values of that column and never spellings. A column with no catalog
/// entry leaves the literal opaque.
fn column_value(
    bound: BoundView<'_>,
    column: ColumnBinding,
    literal: &LiteralValue,
) -> ConstraintValue {
    match bound.bindings().binding_column(&column) {
        Some(metadata) => {
            ConstraintValue::of_column(ColumnCompare::of_column(metadata), literal.clone())
        }
        None => ConstraintValue::Opaque(literal.clone()),
    }
}

/// Whether a value comparison on the column says nothing: under a
/// nondeterministic collation unequal bytes can be equal.
fn column_values_undecidable(bound: BoundView<'_>, column: ColumnBinding) -> bool {
    bound
        .bindings()
        .binding_column(&column)
        .and_then(|metadata| ColumnCompare::of_column(metadata).collated_text_order())
        == Some(TextOrder::Nondeterministic)
}

/// `column op value` as a constraint on the column's value.
fn comparison_constraint_form(
    bound: BoundView<'_>,
    column: Column<'_>,
    op: BinaryOp,
    value: Comparand<'_>,
) -> ConjunctForm {
    match bound.column_binding_at(column.id()) {
        Some(column) if !column_values_undecidable(bound, column) => {
            ConjunctForm::Constraint(ColumnConstraint {
                column,
                kind: ColumnConstraintKind::Comparison {
                    op,
                    value: match value {
                        Comparand::Literal(literal) => column_value(bound, column, literal),
                        Comparand::Placeholder(number) => ConstraintValue::Placeholder(number),
                    },
                },
            })
        }
        Some(_) | None => ConjunctForm::Opaque,
    }
}

/// `column op value`, `column::cast op value` under a supported coercion,
/// or `column = column`.
fn comparison_form(bound: BoundView<'_>, binary: Binary<'_>) -> ConjunctForm {
    if let Some((column, target, op, value)) = comparison_canonicalize(bound, binary) {
        let Some(base) = bound.column_type_at(column.id()) else {
            return ConjunctForm::Opaque;
        };
        return match target {
            None => comparison_constraint_form(bound, column, op, value),
            Some(cast) if cast_target_is_coercion_supported(cast, base) => column_constraint_form(
                bound,
                column,
                ColumnConstraintKind::CastComparison {
                    cast: cast.clone(),
                    op,
                    value: match (value, cast_target_compare(cast)) {
                        (Comparand::Placeholder(number), _) => ConstraintValue::Placeholder(number),
                        (Comparand::Literal(literal), Some(compare)) => {
                            ConstraintValue::of_column(compare, literal.clone())
                        }
                        (Comparand::Literal(literal), None) => {
                            ConstraintValue::Raw(literal.clone())
                        }
                    },
                },
            ),
            Some(_) => ConjunctForm::Opaque,
        };
    }
    column_pair(bound, binary).map_or(ConjunctForm::Opaque, |(left, right)| {
        ConjunctForm::Equality(left, right)
    })
}

/// `column IS [NOT] NULL`; a null test over anything else is opaque.
fn null_test_form(bound: BoundView<'_>, unary: Unary<'_>) -> ConjunctForm {
    let test = match unary.op() {
        UnaryOp::IsNull => NullTest::IsNull,
        UnaryOp::IsNotNull => NullTest::IsNotNull,
        UnaryOp::Not
        | UnaryOp::IsTrue
        | UnaryOp::IsNotTrue
        | UnaryOp::IsFalse
        | UnaryOp::IsNotFalse => return ConjunctForm::Opaque,
    };
    match operand(unary.expr()) {
        Operand::Column(column) => {
            column_constraint_form(bound, column, ColumnConstraintKind::NullTest(test))
        }
        Operand::Value(_) | Operand::Other => ConjunctForm::Opaque,
    }
}

fn column_pair(bound: BoundView<'_>, binary: Binary<'_>) -> Option<(ColumnBinding, ColumnBinding)> {
    if binary.op() != BinaryOp::Equal {
        return None;
    }
    let left = scalar_leaf(bound, binary.lexpr())?;
    let right = scalar_leaf(bound, binary.rexpr())?;
    let (ScalarKind::Column(left), ScalarKind::Column(right)) = (left.kind(), right.kind()) else {
        return None;
    };
    Some((
        bound.column_binding_at(left.id())?,
        bound.column_binding_at(right.id())?,
    ))
}

fn multi_parts_collect<'t>(
    bound: BoundView<'_>,
    expr: Where<'t>,
    multi: Multi<'t>,
    parts: &mut Vec<ConjunctPart<'t>>,
) {
    let form = match multi.op() {
        MultiOp::Between | MultiOp::BetweenSymmetric => {
            return between_parts_collect(bound, expr, multi, parts);
        }
        MultiOp::NotIn => return not_in_parts_collect(bound, expr, multi, parts),
        MultiOp::In => column_and_literals(bound, multi.exprs())
            .map_or(ConjunctForm::Opaque, |(column, values)| {
                any_of_form(bound, column, values)
            }),
        // `col = ANY(<array literal>)` is `col IN (<elements>)` for set
        // membership (PGC-106); other comparisons under ANY are not.
        MultiOp::Any {
            comparison: BinaryOp::Equal,
        } => any_eq_array(bound, multi.exprs()).map_or(ConjunctForm::Opaque, |(column, values)| {
            any_of_form(bound, column, values)
        }),
        MultiOp::NotBetween
        | MultiOp::NotBetweenSymmetric
        | MultiOp::Any { .. }
        | MultiOp::All { .. } => ConjunctForm::Opaque,
    };
    parts.push(ConjunctPart::whole(form, expr));
}

fn any_of_form(
    bound: BoundView<'_>,
    column: ColumnBinding,
    values: Vec<LiteralValue>,
) -> ConjunctForm {
    if column_values_undecidable(bound, column) {
        return ConjunctForm::Opaque;
    }
    let mut values: Vec<ConstraintValue> = values
        .iter()
        .map(|literal| column_value(bound, column, literal))
        .collect();
    values.sort_by(ConstraintValue::canonical_order);
    values.dedup();
    ConjunctForm::Constraint(ColumnConstraint {
        column,
        kind: ColumnConstraintKind::AnyOf(values),
    })
}

/// `x BETWEEN low AND high` as `x >= low` and `x <= high`. A SYMMETRIC one
/// is only split once its bounds are known to be in order.
fn between_parts_collect<'t>(
    bound: BoundView<'_>,
    expr: Where<'t>,
    multi: Multi<'t>,
    parts: &mut Vec<ConjunctPart<'t>>,
) {
    let mut exprs = multi.exprs();
    let (Some(subject), Some(low), Some(high), None) =
        (exprs.next(), exprs.next(), exprs.next(), exprs.next())
    else {
        parts.push(ConjunctPart::whole(ConjunctForm::Opaque, expr));
        return;
    };
    let (low, high) = if multi.op() == MultiOp::BetweenSymmetric {
        let order = match (operand(subject), operand(low), operand(high)) {
            (
                Operand::Column(column),
                Operand::Value(Comparand::Literal(first)),
                Operand::Value(Comparand::Literal(second)),
            ) => bound.column_binding_at(column.id()).and_then(|column| {
                column_value(bound, column, first).value_order(&column_value(bound, column, second))
            }),
            _ => None,
        };
        match order {
            Some(Ordering::Greater) => (high, low),
            Some(_) => (low, high),
            None => {
                parts.push(ConjunctPart::whole(ConjunctForm::Opaque, expr));
                return;
            }
        }
    } else {
        (low, high)
    };
    for (limit, op) in [
        (low, BinaryOp::GreaterThanOrEqual),
        (high, BinaryOp::LessThanOrEqual),
    ] {
        let form = match (operand(subject), operand(limit)) {
            (Operand::Column(column), Operand::Value(value)) => {
                comparison_constraint_form(bound, column, op, value)
            }
            _ => ConjunctForm::Opaque,
        };
        parts.push(ConjunctPart {
            form,
            node: expr.id(),
            operands: smallvec![subject.node_ref(), limit.node_ref()],
        });
    }
}

/// `x NOT IN (v1, v2, ...)` as `x <> v1`, `x <> v2`, ...
fn not_in_parts_collect<'t>(
    bound: BoundView<'_>,
    expr: Where<'t>,
    multi: Multi<'t>,
    parts: &mut Vec<ConjunctPart<'t>>,
) {
    let mut exprs = multi.exprs();
    let Some(subject) = exprs.next() else {
        parts.push(ConjunctPart::whole(ConjunctForm::Opaque, expr));
        return;
    };
    for element in exprs {
        let form = match (operand(subject), operand(element)) {
            (Operand::Column(column), Operand::Value(value @ Comparand::Literal(literal)))
                if !literal_is_incomparable(literal) =>
            {
                comparison_constraint_form(bound, column, BinaryOp::NotEqual, value)
            }
            _ => ConjunctForm::Opaque,
        };
        parts.push(ConjunctPart {
            form,
            node: expr.id(),
            operands: smallvec![subject.node_ref(), element.node_ref()],
        });
    }
}

/// The subject column and the literal values after it, when the operands
/// are exactly that.
fn column_and_literals<'t>(
    bound: BoundView<'_>,
    mut exprs: Run<'t, Where<'t>>,
) -> Option<(ColumnBinding, Vec<LiteralValue>)> {
    let Some(Operand::Column(column)) = exprs.next().map(operand) else {
        return None;
    };
    let column = bound.column_binding_at(column.id())?;
    let mut values = Vec::new();
    for expr in exprs {
        let Operand::Value(Comparand::Literal(literal)) = operand(expr) else {
            return None;
        };
        if literal_is_incomparable(literal) {
            return None;
        }
        values.push(literal.clone());
    }
    Some((column, values))
}

fn any_eq_array<'t>(
    bound: BoundView<'_>,
    mut exprs: Run<'t, Where<'t>>,
) -> Option<(ColumnBinding, Vec<LiteralValue>)> {
    let (Some(first), Some(second), None) = (exprs.next(), exprs.next(), exprs.next()) else {
        return None;
    };
    let (Operand::Column(column), WhereKind::Scalar(rhs)) = (operand(first), second.kind()) else {
        return None;
    };
    let values = array_literal_values(rhs)?;
    if values.iter().any(literal_is_incomparable) {
        return None;
    }
    Some((bound.column_binding_at(column.id())?, values))
}

/// The elements of an array literal or an `ARRAY[...]` of literals.
fn array_literal_values(rhs: Scalar<'_>) -> Option<Vec<LiteralValue>> {
    match rhs.kind() {
        ScalarKind::Literal(literal) => match literal.value() {
            LiteralValue::Array(values, _) => Some(values.clone()),
            LiteralValue::String(_)
            | LiteralValue::StringWithCast(..)
            | LiteralValue::Integer(_)
            | LiteralValue::Numeric(_)
            | LiteralValue::Float(_)
            | LiteralValue::Boolean(_)
            | LiteralValue::Null
            | LiteralValue::NullWithCast(_)
            | LiteralValue::SessionTerm(_) => None,
        },
        ScalarKind::Placeholder(_) => None,
        ScalarKind::Array(array) => {
            let mut out = Vec::with_capacity(array.elements().len());
            for element in array.elements() {
                let ScalarKind::Literal(literal) = element.kind() else {
                    return None;
                };
                out.push(literal.value().clone());
            }
            Some(out)
        }
        ScalarKind::Column(_)
        | ScalarKind::Function(_)
        | ScalarKind::Case(_)
        | ScalarKind::Operator(_)
        | ScalarKind::Subquery(_)
        | ScalarKind::TypeCast(_) => None,
    }
}
