//! The nodes of a rope tree: one slice element each, in pre-order.

#![allow(clippy::wildcard_enum_match_arm)]

use ecow::EcoString;

use crate::cache::SubqueryKind;
use crate::query::ast::{
    BinaryOp, CteMaterialization, FrameExclusion, FrameMode, JoinType, LiteralValue, MultiOp,
    NullOrder, OrderDirection, ParameterNumber, ScalarOp, SetOpType, SubLinkType, UnaryOp,
};
use crate::query::cast::CastTarget;

/// One node in pre-order. `len` counts the subtree, itself included, so the
/// first child is at self + 1 and the next sibling at self + len. Nothing
/// in a node is an absolute position, which is what lets a subtree sit at
/// any offset in any tree.
#[derive(Debug, Clone, PartialEq, Hash)]
pub struct Node {
    pub len: u32,
    pub kind: NodeKind,
}

/// Whether a query has a LIMIT count, and whether its result also takes the
/// rows tied with the last one (`FETCH FIRST … WITH TIES`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum LimitCount {
    #[default]
    Absent,
    Rows,
    RowsWithTies,
}

impl LimitCount {
    pub fn is_present(self) -> bool {
        match self {
            LimitCount::Absent => false,
            LimitCount::Rows | LimitCount::RowsWithTies => true,
        }
    }
}

/// What a node is, with the counts and flags that say which children follow
/// it. Children come in the order the variant's doc lists; a count is that
/// many subtrees, a flag is one subtree when set.
#[derive(Debug, Clone, PartialEq, Hash)]
pub enum NodeKind {
    /// Children: `cte_count` × `Cte`, the body, `order_by_count` ×
    /// `OrderBy`, then the LIMIT count and offset scalars when present: a
    /// literal each in a cacheable query.
    Query {
        cte_count: u32,
        order_by_count: u32,
        limit_count: LimitCount,
        has_limit_offset: bool,
    },
    /// Children: `alias_count` × `Name`, then the query.
    Cte {
        name: EcoString,
        alias_count: u32,
        materialization: CteMaterialization,
    },
    /// Children: the select items when `item_count` is set, `from_count`
    /// sources, WHERE, `group_by_count` × `Column`, HAVING.
    Select {
        distinct: bool,
        item_count: Option<u32>,
        from_count: u32,
        has_where: bool,
        group_by_count: u32,
        has_having: bool,
    },
    /// Children: `row_count` × `ValuesRow`.
    Values {
        row_count: u32,
    },
    /// Children: `width` literals.
    ValuesRow {
        width: u32,
    },
    /// Children: the left query, the right query.
    SetOp {
        op: SetOpType,
        all: bool,
    },
    /// Children: the expression.
    OrderBy {
        direction: OrderDirection,
        null_order: NullOrder,
    },
    /// Children: the expression.
    SelectExpr {
        alias: Option<EcoString>,
    },
    Star {
        qualifier: Option<EcoString>,
    },
    /// Children: `alias_column_count` × `Name`; only with an alias. An
    /// empty `schema` or `alias` is none: an identifier is never empty, and
    /// the two `Option`s would put the node past its size budget.
    Table {
        schema: EcoString,
        name: EcoString,
        alias: EcoString,
        alias_column_count: u32,
    },
    /// Children: `alias_column_count` × `Name`, then the query.
    Subquery {
        lateral: bool,
        alias: Option<EcoString>,
        alias_column_count: u32,
        kind: SubqueryKind,
    },
    /// Children: `column_alias_count` × `Name` (the CTE's own),
    /// `alias_column_count` × `Name` (the reference's), then the query.
    CteRef {
        cte_name: EcoString,
        column_alias_count: u32,
        materialization: CteMaterialization,
        alias: Option<EcoString>,
        alias_column_count: u32,
    },
    /// Children: the left source, the right source, then `Using(n)` ×
    /// `Name` or the `On` condition.
    Join {
        join_type: JoinType,
        qual: JoinQualKind,
    },
    /// Children: `arg_count` expressions, `order_count` × `OrderBy`, the
    /// FILTER condition, the OVER window.
    Function {
        schema: Option<EcoString>,
        name: EcoString,
        arg_count: u32,
        agg_star: bool,
        agg_distinct: bool,
        order_count: u32,
        has_filter: bool,
        has_over: bool,
    },
    /// Children: `partition_count` expressions, `order_count` × `OrderBy`,
    /// the frame.
    Window {
        partition_count: u32,
        order_count: u32,
        has_frame: bool,
        ref_name: Option<EcoString>,
    },
    /// Children: the start offset, then the end offset, each when its
    /// bound has one.
    Frame {
        mode: FrameMode,
        start: FrameBoundKind,
        end: FrameBoundKind,
        exclusion: FrameExclusion,
    },
    Literal(LiteralValue),
    /// A bind placeholder (`$1`): a value the Bind supplies, known to no
    /// analysis until substitution puts a `Literal` in its place.
    Placeholder(ParameterNumber),
    Column {
        table: Option<EcoString>,
        column: EcoString,
    },
    /// Children: the operand.
    Unary {
        op: UnaryOp,
    },
    /// Children: the left operand, the right operand.
    Binary {
        op: BinaryOp,
    },
    /// Children: `count` operands, the subject first.
    Multi {
        op: MultiOp,
        count: u32,
    },
    /// Children: the query, then the test expression when flagged.
    WhereSubquery {
        sublink_type: SubLinkType,
        has_test_expr: bool,
    },
    /// A scalar operator of any family: arithmetic, the json operators.
    /// Children: the left operand, the right operand.
    Operator {
        op: ScalarOp,
    },
    /// Children: the query.
    ScalarSubquery,
    /// Children: `count` elements.
    Array {
        count: u32,
    },
    /// Children: the expression.
    TypeCast {
        target: CastTarget,
    },
    /// Children: the argument when flagged, `when_count` × `When`, the
    /// default when flagged.
    Case {
        has_arg: bool,
        when_count: u32,
        has_default: bool,
    },
    /// Children: the condition, the result.
    When,
    /// One entry of a name list: an alias column, a USING column.
    Name(EcoString),
    /// Children: the `Table`, `key_count` × `IndexKey`, `include_count` ×
    /// `Name`, `option_count` × `IndexOption`, then the `Where` predicate
    /// when flagged.
    CreateIndex {
        name: Option<EcoString>,
        method: EcoString,
        unique: bool,
        only: bool,
        nulls_not_distinct: bool,
        key_count: u32,
        include_count: u32,
        option_count: u32,
        has_where: bool,
    },
    /// Children: the key as a scalar (a `Column` for a plain column), then
    /// `collation_count` × `Name`, `opclass_count` × `Name` (qualified names
    /// as name lists), `opclass_option_count` × `IndexOption`.
    IndexKey {
        direction: OrderDirection,
        null_order: NullOrder,
        collation_count: u32,
        opclass_count: u32,
        opclass_option_count: u32,
    },
    /// A `name = value` entry of a WITH or opclass option list. Child: the
    /// value `Literal` when flagged.
    IndexOption {
        name: EcoString,
        has_value: bool,
    },
}

/// A join's qualification, with the USING column count; the columns are
/// `Name` children and an ON condition is a child.
#[derive(Debug, Clone, Copy, PartialEq, Hash)]
pub enum JoinQualKind {
    On,
    Using(u32),
    Natural,
    Cross,
}

/// A frame bound without its offset, which is a child when the bound has
/// one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FrameBoundKind {
    UnboundedPreceding,
    OffsetPreceding,
    CurrentRow,
    OffsetFollowing,
    UnboundedFollowing,
}

impl FrameBoundKind {
    pub fn has_offset(self) -> bool {
        matches!(
            self,
            FrameBoundKind::OffsetPreceding | FrameBoundKind::OffsetFollowing
        )
    }
}

impl NodeKind {
    /// How many children the kind's counts and flags declare: what a
    /// builder must emit under it for the views to read it.
    pub fn child_count(&self) -> u32 {
        let flag = u32::from;
        match self {
            NodeKind::Query {
                cte_count,
                order_by_count,
                limit_count,
                has_limit_offset,
            } => {
                cte_count
                    + 1
                    + order_by_count
                    + flag(limit_count.is_present())
                    + flag(*has_limit_offset)
            }
            NodeKind::Cte { alias_count, .. } => alias_count + 1,
            NodeKind::Select {
                item_count,
                from_count,
                has_where,
                group_by_count,
                has_having,
                ..
            } => {
                item_count.unwrap_or(0)
                    + from_count
                    + flag(*has_where)
                    + group_by_count
                    + flag(*has_having)
            }
            NodeKind::Values { row_count } => *row_count,
            NodeKind::ValuesRow { width } => *width,
            NodeKind::SetOp { .. } | NodeKind::Binary { .. } | NodeKind::Operator { .. } => 2,
            NodeKind::OrderBy { .. }
            | NodeKind::SelectExpr { .. }
            | NodeKind::Unary { .. }
            | NodeKind::ScalarSubquery
            | NodeKind::TypeCast { .. } => 1,
            NodeKind::Star { .. }
            | NodeKind::Literal(_)
            | NodeKind::Placeholder(_)
            | NodeKind::Column { .. }
            | NodeKind::Name(_) => 0,
            NodeKind::Table {
                alias_column_count, ..
            } => *alias_column_count,
            NodeKind::Subquery {
                alias_column_count, ..
            } => alias_column_count + 1,
            NodeKind::CteRef {
                column_alias_count,
                alias_column_count,
                ..
            } => column_alias_count + alias_column_count + 1,
            NodeKind::Join { qual, .. } => {
                2 + match qual {
                    JoinQualKind::On => 1,
                    JoinQualKind::Using(count) => *count,
                    JoinQualKind::Natural | JoinQualKind::Cross => 0,
                }
            }
            NodeKind::Function {
                arg_count,
                order_count,
                has_filter,
                has_over,
                ..
            } => arg_count + order_count + flag(*has_filter) + flag(*has_over),
            NodeKind::Window {
                partition_count,
                order_count,
                has_frame,
                ..
            } => partition_count + order_count + flag(*has_frame),
            NodeKind::Frame { start, end, .. } => flag(start.has_offset()) + flag(end.has_offset()),
            NodeKind::Multi { count, .. } | NodeKind::Array { count } => *count,
            NodeKind::WhereSubquery { has_test_expr, .. } => 1 + flag(*has_test_expr),
            NodeKind::Case {
                has_arg,
                when_count,
                has_default,
            } => flag(*has_arg) + when_count + flag(*has_default),
            NodeKind::When => 2,
            NodeKind::CreateIndex {
                key_count,
                include_count,
                option_count,
                has_where,
                ..
            } => 1 + key_count + include_count + option_count + flag(*has_where),
            NodeKind::IndexKey {
                collation_count,
                opclass_count,
                opclass_option_count,
                ..
            } => 1 + collation_count + opclass_count + opclass_option_count,
            NodeKind::IndexOption { has_value, .. } => flag(*has_value),
        }
    }
}
