//! Row-level evaluation helpers shared by the compiled predicate and the
//! registration classifier: wire-text booleans, and whether a WHERE is one
//! the compiled predicate can decide.

use crate::query::ast::BinaryOp;
use crate::query::ast::rope::{Binary, ScalarKind, Where, WhereKind};
use crate::query::cast::{
    Comparand, cast_target_compare, cast_target_is_coercion_supported, comparison_canonicalize,
};
use crate::query::resolve::ResolvedQuery;
use crate::query::typed_compare::{ColumnCompare, literal_locally_comparable};

/// Parse a boolean as Postgres *emits* it — row values and CDC tuple text.
/// Only the canonical `t`/`f` and the spelled-out `true`/`false` occur here.
/// `None` for anything else.
///
/// Deliberately narrower than [`bool_literal_parse`](crate::query::cast::bool_literal_parse),
/// which parses boolean text a *user* wrote (`yes`/`on`/`1`/…, per Postgres
/// `boolin`). The two are separate domains, not duplicates: this one is the
/// single source of truth for wire-text spellings, shared with the
/// constraint-index row probe so the two can't drift.
pub fn bool_wire_text_parse(text: &str) -> Option<bool> {
    match text {
        "t" | "true" => Some(true),
        "f" | "false" => Some(false),
        _ => None,
    }
}

/// Whether the compiled predicate can decide `expr` against a single CDC row.
/// A shape `CompiledPredicate::compile` leaves undecided admits every row,
/// so one accepted here costs cached rows, never a missing one.
pub fn where_expr_supported(bound: &ResolvedQuery, expr: Where<'_>) -> bool {
    match expr.kind() {
        WhereKind::Scalar(scalar) => {
            matches!(
                scalar.kind(),
                ScalarKind::Column(_) | ScalarKind::Literal(_) | ScalarKind::Placeholder(_)
            )
        }
        WhereKind::Binary(binary) => match binary.op() {
            BinaryOp::And | BinaryOp::Or => {
                where_expr_supported(bound, binary.lexpr())
                    && where_expr_supported(bound, binary.rexpr())
            }
            BinaryOp::Equal
            | BinaryOp::NotEqual
            | BinaryOp::LessThan
            | BinaryOp::LessThanOrEqual
            | BinaryOp::GreaterThan
            | BinaryOp::GreaterThanOrEqual => comparison_is_simple(bound, binary),
            BinaryOp::Like
            | BinaryOp::ILike
            | BinaryOp::NotLike
            | BinaryOp::NotILike
            | BinaryOp::RegexMatch
            | BinaryOp::RegexIMatch
            | BinaryOp::NotRegexMatch
            | BinaryOp::NotRegexIMatch
            | BinaryOp::IsDistinctFrom
            | BinaryOp::IsNotDistinctFrom => false,
        },
        WhereKind::Unary(unary) => where_expr_supported(bound, unary.expr()),
        WhereKind::Multi(_) | WhereKind::Subquery(_) => false,
    }
}

/// Whether a comparison is one the compiled predicate decides locally:
/// `column op literal` (either order), through an identity cast, or through
/// a cast the typed comparator reads.
pub fn comparison_is_simple(bound: &ResolvedQuery, binary: Binary<'_>) -> bool {
    let Some((column, target, op, literal)) = comparison_canonicalize(bound.view(), binary) else {
        return false;
    };
    let Some(metadata) = bound.column_metadata_at(column.id()) else {
        return false;
    };
    // A placeholder stands for the literal a Bind supplies: what decides is
    // whether the operator is one the column's values decide.
    let comparable = |compare: ColumnCompare| match literal {
        Comparand::Literal(literal) => literal_locally_comparable(compare, literal, op),
        Comparand::Placeholder(_) => compare.op_decidable(op),
    };
    let Some(target) = target else {
        return comparable(ColumnCompare::of_column(metadata));
    };
    if !cast_target_is_coercion_supported(target, &metadata.data_type) {
        return false;
    }
    cast_target_compare(target).is_some_and(comparable)
}
