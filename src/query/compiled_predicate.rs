//! Compiled WHERE predicate for the LocalEval CDC membership hot path (PGC-339).
//!
//! What a registered query's WHERE needs from a CDC row is constant but for
//! the row's values, so `CompiledPredicate` resolves it once at
//! registration: the column position, cast target, operator and parsed
//! literal sit in a flat node, leaving the row-value lookup and compare per
//! row. Leaves compare through `typed_compare`.

use crate::pg::protocol::ByteString;
use crate::query::ast::rope::{ScalarKind, Where, WhereKind};
use crate::query::ast::{BinaryOp, LiteralValue, NodeId, UnaryOp};
use crate::query::cast::{
    CastTarget, cast_target_compare, cast_target_is_coercion_supported, cast_target_rejects_text,
    comparison_canonicalize,
};
use crate::query::evaluate::bool_wire_text_parse;
use crate::query::resolve::ResolvedQuery;
use crate::query::typed_compare::{ColumnCompare, TypedLiteral, ValueKind};

/// The SQL values a compiled predicate may have for one row: any of true,
/// false and NULL. A leaf that reads the row has exactly one, and one that
/// cannot read it has all three. A row is dropped from a cached result when
/// true is not among them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Verdict(u8);

impl Verdict {
    const TRUE_BIT: u8 = 0b001;
    const FALSE_BIT: u8 = 0b010;
    const NULL_BIT: u8 = 0b100;

    pub const TRUE: Self = Self(Self::TRUE_BIT);
    pub const FALSE: Self = Self(Self::FALSE_BIT);
    pub const NULL: Self = Self(Self::NULL_BIT);
    /// The row, the literal or the shape is one the evaluator does not read.
    pub const UNDECIDED: Self = Self(Self::TRUE_BIT | Self::FALSE_BIT | Self::NULL_BIT);

    fn of(holds: bool) -> Self {
        if holds { Self::TRUE } else { Self::FALSE }
    }

    /// The values that are possible. None at all, which no connective
    /// yields from operands that each have one, claims nothing.
    fn of_possible(may_be_true: bool, may_be_false: bool, may_be_null: bool) -> Self {
        let bits = (u8::from(may_be_true) * Self::TRUE_BIT)
            | (u8::from(may_be_false) * Self::FALSE_BIT)
            | (u8::from(may_be_null) * Self::NULL_BIT);
        if bits == 0 {
            Self::UNDECIDED
        } else {
            Self(bits)
        }
    }

    /// Whether the row may be in the result. A row that may match is
    /// admitted: the cache database re-runs the predicate when it serves.
    pub fn admits(self) -> bool {
        self.may_be_true()
    }

    fn may_be_true(self) -> bool {
        self.0 & Self::TRUE_BIT != 0
    }

    fn may_be_false(self) -> bool {
        self.0 & Self::FALSE_BIT != 0
    }

    fn may_be_null(self) -> bool {
        self.0 & Self::NULL_BIT != 0
    }

    fn and(self, other: impl FnOnce() -> Self) -> Self {
        if self == Self::FALSE {
            return Self::FALSE;
        }
        let other = other();
        if self == Self::TRUE {
            return other;
        }
        Self::of_possible(
            self.may_be_true() && other.may_be_true(),
            self.may_be_false() || other.may_be_false(),
            (self.may_be_null() && (other.may_be_true() || other.may_be_null()))
                || (self.may_be_true() && other.may_be_null()),
        )
    }

    fn or(self, other: impl FnOnce() -> Self) -> Self {
        if self == Self::TRUE {
            return Self::TRUE;
        }
        let other = other();
        if self == Self::FALSE {
            return other;
        }
        Self::of_possible(
            self.may_be_true() || other.may_be_true(),
            self.may_be_false() && other.may_be_false(),
            (self.may_be_null() && (other.may_be_false() || other.may_be_null()))
                || (self.may_be_false() && other.may_be_null()),
        )
    }

    fn not(self) -> Self {
        Self::of_possible(self.may_be_false(), self.may_be_true(), self.may_be_null())
    }
}

/// Pre-canonicalized form of a LocalEval WHERE clause. Built once at
/// registration; evaluated per CDC row. A total mapping: a shape the
/// evaluator does not read compiles to `Const(Verdict::UNDECIDED)`.
#[derive(Debug, Clone)]
pub enum CompiledPredicate {
    And(Box<CompiledPredicate>, Box<CompiledPredicate>),
    Or(Box<CompiledPredicate>, Box<CompiledPredicate>),
    Not(Box<CompiledPredicate>),
    /// IS [NOT] NULL / IS [NOT] TRUE / IS [NOT] FALSE of the column at row
    /// position `col`. Never NULL.
    NullCheck {
        op: UnaryOp,
        col: usize,
    },
    /// The boolean column at row position `col`, standing as a predicate:
    /// its own value, NULL included.
    BooleanColumn {
        col: usize,
    },
    /// `column op literal` of a column of the row's table, canonical
    /// (column-on-LHS) form.
    Compare {
        col: usize,
        target: Option<CastTarget>,
        op: BinaryOp,
        /// The literal parsed once for the comparison against each row's
        /// text: as the column's type, or the cast's (`cast_target_compare`).
        literal: TypedLiteral,
    },
    /// The same for every row: a boolean literal's value, NULL for a
    /// comparison with NULL, or `UNDECIDED` for Like-family, Multi,
    /// Subquery, a column of another table, and any other shape or cast the
    /// evaluator does not read.
    Const(Verdict),
}

impl CompiledPredicate {
    const UNDECIDED: Self = Self::Const(Verdict::UNDECIDED);

    /// Compile a WHERE expression of `bound` for rows of `table_name`. Total —
    /// every input maps to a node.
    pub fn compile(bound: &ResolvedQuery, expr: Where<'_>, table_name: &str) -> Self {
        match expr.kind() {
            WhereKind::Binary(binary) => match binary.op() {
                BinaryOp::And => Self::And(
                    Box::new(Self::compile(bound, binary.lexpr(), table_name)),
                    Box::new(Self::compile(bound, binary.rexpr(), table_name)),
                ),
                BinaryOp::Or => Self::Or(
                    Box::new(Self::compile(bound, binary.lexpr(), table_name)),
                    Box::new(Self::compile(bound, binary.rexpr(), table_name)),
                ),
                BinaryOp::Equal
                | BinaryOp::NotEqual
                | BinaryOp::LessThan
                | BinaryOp::LessThanOrEqual
                | BinaryOp::GreaterThan
                | BinaryOp::GreaterThanOrEqual => {
                    let compare = comparison_canonicalize(bound.view(), binary).and_then(
                        |(column, target, op, value)| {
                            let value = value.literal()?;
                            match value {
                                // NULL whatever the row holds.
                                LiteralValue::Null | LiteralValue::NullWithCast(_) => {
                                    return Some(Self::Const(Verdict::NULL));
                                }
                                // Folded to its value before admission; one
                                // left standing has a value not known here.
                                LiteralValue::SessionTerm(_) => return None,
                                LiteralValue::String(_)
                                | LiteralValue::StringWithCast(..)
                                | LiteralValue::Integer(_)
                                | LiteralValue::Numeric(_)
                                | LiteralValue::Float(_)
                                | LiteralValue::Boolean(_)
                                | LiteralValue::Array(..) => {}
                            }
                            let col = column_position(bound, column.id(), table_name)?;
                            let metadata = bound.column_metadata_at(column.id())?;
                            let compare = match target {
                                Some(target) => {
                                    cast_target_is_coercion_supported(target, &metadata.data_type)
                                        .then(|| cast_target_compare(target))
                                        .flatten()?
                                }
                                None => ColumnCompare::of_column(metadata),
                            };
                            Some(Self::Compare {
                                col,
                                target: target.cloned(),
                                op,
                                literal: TypedLiteral::new(compare, value),
                            })
                        },
                    );
                    compare.unwrap_or(Self::UNDECIDED)
                }
                BinaryOp::Like
                | BinaryOp::ILike
                | BinaryOp::NotLike
                | BinaryOp::NotILike
                | BinaryOp::RegexMatch
                | BinaryOp::RegexIMatch
                | BinaryOp::NotRegexMatch
                | BinaryOp::NotRegexIMatch
                | BinaryOp::IsDistinctFrom
                | BinaryOp::IsNotDistinctFrom => Self::UNDECIDED,
            },
            WhereKind::Unary(unary) => match unary.op() {
                UnaryOp::Not => Self::Not(Box::new(Self::compile(bound, unary.expr(), table_name))),
                op @ (UnaryOp::IsNull
                | UnaryOp::IsNotNull
                | UnaryOp::IsTrue
                | UnaryOp::IsNotTrue
                | UnaryOp::IsFalse
                | UnaryOp::IsNotFalse) => operand_column_position(bound, unary.expr(), table_name)
                    .map_or(Self::UNDECIDED, |col| Self::NullCheck { op, col }),
            },
            WhereKind::Scalar(scalar) => match scalar.kind() {
                ScalarKind::Column(column) => {
                    boolean_column_position(bound, column.id(), table_name)
                        .map_or(Self::UNDECIDED, |col| Self::BooleanColumn { col })
                }
                ScalarKind::Literal(literal) => match literal.value() {
                    LiteralValue::Boolean(holds) => Self::Const(Verdict::of(*holds)),
                    LiteralValue::Null | LiteralValue::NullWithCast(_) => {
                        Self::Const(Verdict::NULL)
                    }
                    LiteralValue::String(_)
                    | LiteralValue::StringWithCast(..)
                    | LiteralValue::Integer(_)
                    | LiteralValue::Numeric(_)
                    | LiteralValue::Float(_)
                    | LiteralValue::SessionTerm(_)
                    | LiteralValue::Array(..) => Self::UNDECIDED,
                },
                ScalarKind::Placeholder(_)
                | ScalarKind::Function(_)
                | ScalarKind::TypeCast(_)
                | ScalarKind::Case(_)
                | ScalarKind::Operator(_)
                | ScalarKind::Subquery(_)
                | ScalarKind::Array(_) => Self::UNDECIDED,
            },
            WhereKind::Multi(_) | WhereKind::Subquery(_) => Self::UNDECIDED,
        }
    }

    /// What the predicate says of a single row.
    pub fn eval(&self, row_data: &[Option<ByteString>]) -> Verdict {
        match self {
            Self::And(l, r) => l.eval(row_data).and(|| r.eval(row_data)),
            Self::Or(l, r) => l.eval(row_data).or(|| r.eval(row_data)),
            Self::Not(inner) => inner.eval(row_data).not(),
            Self::NullCheck { op, col } => {
                // A row narrower than the table does not carry the column.
                let Some(value) = row_data.get(*col) else {
                    return Verdict::UNDECIDED;
                };
                let value = value.as_deref();
                match op {
                    UnaryOp::IsNull => Verdict::of(value.is_none()),
                    UnaryOp::IsNotNull => Verdict::of(value.is_some()),
                    UnaryOp::IsTrue => Verdict::of(matches!(value, Some("t" | "true"))),
                    UnaryOp::IsNotTrue => Verdict::of(!matches!(value, Some("t" | "true"))),
                    UnaryOp::IsFalse => Verdict::of(matches!(value, Some("f" | "false"))),
                    UnaryOp::IsNotFalse => Verdict::of(!matches!(value, Some("f" | "false"))),
                    // `Not` compiles to `CompiledPredicate::Not`, never NullCheck.
                    UnaryOp::Not => Verdict::UNDECIDED,
                }
            }
            Self::BooleanColumn { col } => match row_data.get(*col) {
                None => Verdict::UNDECIDED,
                Some(None) => Verdict::NULL,
                Some(Some(bytes)) => {
                    bool_wire_text_parse(bytes.as_str()).map_or(Verdict::UNDECIDED, Verdict::of)
                }
            },
            Self::Compare {
                col,
                target,
                op,
                literal,
            } => match row_data.get(*col) {
                None => Verdict::UNDECIDED,
                Some(None) => Verdict::NULL,
                Some(Some(bytes)) => {
                    let row_str = bytes.as_str();
                    // A row the cast rejects raises on origin: it is in no
                    // result, under a negation either.
                    if target
                        .as_ref()
                        .is_some_and(|target| cast_target_rejects_text(target, row_str).is_some())
                    {
                        return Verdict::NULL;
                    }
                    literal
                        .row_compare(row_str, *op)
                        .map_or(Verdict::UNDECIDED, Verdict::of)
                }
            },
            Self::Const(verdict) => *verdict,
        }
    }
}

/// Row position of the column at `id` when it belongs to `table_name`.
fn column_position(bound: &ResolvedQuery, id: NodeId, table_name: &str) -> Option<usize> {
    let table = bound.column_table_at(id)?;
    if table.name.as_str() != table_name {
        return None;
    }
    Some(bound.column_binding_at(id)?.position.index())
}

/// Row position of `expr` when it is a bare column of `table_name`: the
/// operand an IS NULL/TRUE/FALSE check reads.
fn operand_column_position(
    bound: &ResolvedQuery,
    expr: Where<'_>,
    table_name: &str,
) -> Option<usize> {
    let WhereKind::Scalar(scalar) = expr.kind() else {
        return None;
    };
    let ScalarKind::Column(column) = scalar.kind() else {
        return None;
    };
    column_position(bound, column.id(), table_name)
}

/// Row position of the column at `id` when it is a boolean of `table_name`:
/// one that stands as a predicate by itself.
fn boolean_column_position(bound: &ResolvedQuery, id: NodeId, table_name: &str) -> Option<usize> {
    let metadata = bound.column_metadata_at(id)?;
    (ValueKind::of_type(&metadata.data_type) == ValueKind::Bool)
        .then(|| column_position(bound, id, table_name))
        .flatten()
}

#[cfg(test)]
mod tests {

    use iddqd::BiHashMap;
    use postgres_types::Type;

    use super::*;
    use crate::catalog::{
        Catalog, ColumnCollation, ColumnMetadata, ColumnPosition, TableMetadata, TypeModifier,
    };
    use crate::oid::TypeOid;
    use crate::query::evaluate::where_expr_supported;
    use crate::query::resolve::ResolvedQuery;

    // ------------------------------------------------------------------
    // Row evaluation. Each predicate is parsed and bound as the writer
    // would see it, compiled for one table, and evaluated against rows of
    // that table given as wire text.
    // ------------------------------------------------------------------

    /// `test_table(id int4, name text, active bool, price float8)`,
    /// `ts_table(id int4, name text, created_at timestamp, received_at timestamptz)`,
    /// `other_table(id int4, name text)`.
    fn fixture_catalog() -> Catalog {
        let column = |name: &str, index: usize, ty: Type| ColumnMetadata {
            name: name.into(),
            position: ColumnPosition::from_index(index).expect("position"),
            type_oid: TypeOid::from_type(&ty),
            type_name: ty.name().into(),
            cache_type_name: ty.name().into(),
            type_modifier: TypeModifier::NONE,
            data_type: ty,
            is_primary_key: index == 0,
            collation: ColumnCollation::BYTES,
        };
        let table = |name: &str, oid: u32, columns: Vec<ColumnMetadata>| {
            TableMetadata::for_test(name, oid, columns)
        };
        let mut tables = BiHashMap::new();
        tables.insert_overwrite(
            table(
                "test_table",
                12345,
                vec![
                    column("id", 0, Type::INT4),
                    column("name", 1, Type::TEXT),
                    column("active", 2, Type::BOOL),
                    column("price", 3, Type::FLOAT8),
                ],
            )
            .into(),
        );
        tables.insert_overwrite(
            table(
                "ts_table",
                23456,
                vec![
                    column("id", 0, Type::INT4),
                    column("name", 1, Type::TEXT),
                    column("created_at", 2, Type::TIMESTAMP),
                    column("received_at", 3, Type::TIMESTAMPTZ),
                ],
            )
            .into(),
        );
        tables.insert_overwrite(
            table(
                "other_table",
                34567,
                vec![column("id", 0, Type::INT4), column("name", 1, Type::TEXT)],
            )
            .into(),
        );
        tables
    }

    fn fixture_bound(sql: &str) -> ResolvedQuery {
        ResolvedQuery::parse_resolve(sql, &fixture_catalog(), &["public"]).expect("resolve")
    }

    /// The WHERE of `sql` compiled for rows of `table`.
    fn compiled(sql: &str, table: &str) -> CompiledPredicate {
        let bound = fixture_bound(sql);
        let select = bound.select().expect("a SELECT");
        let where_clause = select.where_clause().expect("a WHERE");
        CompiledPredicate::compile(&bound, where_clause, table)
    }

    /// Whether the WHERE of `sql` is one the compiled predicate decides.
    fn supported(sql: &str) -> bool {
        let bound = fixture_bound(sql);
        let select = bound.select().expect("a SELECT");
        let where_clause = select.where_clause().expect("a WHERE");
        where_expr_supported(&bound, where_clause)
    }

    fn row(values: &[Option<&str>]) -> Vec<Option<ByteString>> {
        values.iter().map(|v| v.map(ByteString::from)).collect()
    }

    /// What `predicate` says of a `test_table` row `[id, name, active, price]`.
    fn verdict(predicate: &str, values: &[Option<&str>]) -> Verdict {
        compiled(
            &format!("SELECT * FROM test_table WHERE {predicate}"),
            "test_table",
        )
        .eval(&row(values))
    }

    /// What `predicate` says of a `ts_table` row
    /// `[id, name, created_at, received_at]`.
    fn ts_verdict(predicate: &str, values: &[Option<&str>]) -> Verdict {
        compiled(
            &format!("SELECT * FROM ts_table WHERE {predicate}"),
            "ts_table",
        )
        .eval(&row(values))
    }

    /// A verdict the predicate decides, as whether the row is in the
    /// result: true alone, or not true at all.
    fn decided(verdict: Verdict, predicate: &str) -> bool {
        assert!(
            verdict == Verdict::TRUE || !verdict.admits(),
            "undecided: {predicate}"
        );
        verdict.admits()
    }

    /// Whether `predicate`, which decides, matches a `test_table` row.
    fn matches(predicate: &str, values: &[Option<&str>]) -> bool {
        decided(verdict(predicate, values), predicate)
    }

    /// Whether `predicate`, which decides, matches a `ts_table` row.
    fn ts_matches(predicate: &str, values: &[Option<&str>]) -> bool {
        decided(ts_verdict(predicate, values), predicate)
    }

    const JOHN: &[Option<&str>] = &[Some("1"), Some("john"), Some("true")];

    #[test]
    fn test_comparison_cases() {
        // Rows are `[id, 'john', 'true']`, or a NULL name. A NULL satisfies
        // no comparison, one with NULL included.
        #[rustfmt::skip]
        let cases = [
            ("name = 'john'",      Some("1"),   "name = 'john'",      true),
            ("name = 'jane'",      Some("1"),   "name = 'jane'",      false),
            ("id = 123",           Some("123"), "id = 123",           true),
            ("NULL name = NULL",   None,        "name = NULL",        false),
            ("'john' = name",      Some("1"),   "'john' = name",      true),
            ("name <> 'jane'",     Some("1"),   "name <> 'jane'",     true),
            ("name <> 'john'",     Some("1"),   "name <> 'john'",     false),
            ("id 50 < 100",        Some("50"),  "id < 100",           true),
            ("id 150 < 100",       Some("150"), "id < 100",           false),
            ("id 100 <= 100",      Some("100"), "id <= 100",          true),
            ("id 50 <= 100",       Some("50"),  "id <= 100",          true),
            ("id 150 <= 100",      Some("150"), "id <= 100",          false),
            ("id 150 > 100",       Some("150"), "id > 100",           true),
            ("id 50 > 100",        Some("50"),  "id > 100",           false),
            ("id 100 >= 100",      Some("100"), "id >= 100",          true),
            ("id 150 >= 100",      Some("150"), "id >= 100",          true),
            ("id 50 >= 100",       Some("50"),  "id >= 100",          false),
            ("'john' < 'zebra'",   Some("1"),   "name < 'zebra'",     true),
            ("'john' > 'alice'",   Some("1"),   "name > 'alice'",     true),
            ("NULL name > 'test'", None,        "name > 'test'",      false),
        ];
        for (label, id, predicate, expected) in cases {
            let values = match id {
                Some(id) => [Some(id), Some("john"), Some("true")],
                None => [Some("1"), None, Some("true")],
            };
            assert_eq!(matches(predicate, &values), expected, "{label}");
        }
    }

    #[test]
    fn test_connective_cases() {
        let values = [Some("123"), Some("john"), Some("true")];
        #[rustfmt::skip]
        let cases = [
            ("AND both true",  "id = 123 AND name = 'john'", true),
            ("AND one false",  "id = 999 AND name = 'john'", false),
            ("OR one true",    "id = 999 OR name = 'john'",  true),
            ("OR both false",  "id = 999 OR name = 'jane'",  false),
            ("NOT",            "NOT (id = 999)",             true),
            ("greater than",   "id > 100",                   true),
        ];
        for (label, predicate, expected) in cases {
            assert_eq!(matches(predicate, &values), expected, "{label}");
        }
    }

    /// A shape the compiler does not read is undecided for every row, so
    /// it never drops one, under a negation either.
    #[test]
    fn test_unread_shapes_are_undecided() {
        for predicate in [
            "upper(name)",
            "name LIKE 'j%'",
            "id",
            "id IN (1, 2)",
            "NOT (name LIKE 'j%')",
            "NOT id",
            "id = $1",
            "active::text = 'true'",
        ] {
            assert_eq!(verdict(predicate, JOHN), Verdict::UNDECIDED, "{predicate}");
        }
    }

    /// A row the comparator cannot read (a year past 9999) leaves its
    /// comparison undecided. The connectives carry that as far as the
    /// other operand lets it stand, and only a decided no-match drops the
    /// row.
    #[test]
    fn test_undecided_comparison_through_connectives() {
        const UNREAD: &str = "created_at > '2024-01-01'";
        let far = [Some("1"), Some("alice"), Some("10000-01-01 00:00:00"), None];
        #[rustfmt::skip]
        let cases = [
            ("alone",                     UNREAD.to_owned(),                          Verdict::UNDECIDED),
            ("negated",                   format!("NOT ({UNREAD})"),                  Verdict::UNDECIDED),
            ("AND a match",               format!("{UNREAD} AND id = 1"),             Verdict::UNDECIDED),
            ("AND a no-match",            format!("{UNREAD} AND id = 2"),             Verdict::FALSE),
            ("a no-match AND",            format!("id = 2 AND {UNREAD}"),             Verdict::FALSE),
            ("OR a match",                format!("{UNREAD} OR id = 1"),              Verdict::TRUE),
            ("a match OR",                format!("id = 1 OR {UNREAD}"),              Verdict::TRUE),
            ("OR a no-match",             format!("{UNREAD} OR id = 2"),              Verdict::UNDECIDED),
            ("negated AND a match",       format!("NOT ({UNREAD}) AND id = 1"),       Verdict::UNDECIDED),
            ("negated OR of a no-match",  format!("NOT ({UNREAD} OR id = 2)"),        Verdict::UNDECIDED),
            ("negated OR of a match",     format!("NOT ({UNREAD} OR id = 1)"),        Verdict::FALSE),
        ];
        for (label, predicate, expected) in cases {
            let verdict = ts_verdict(&predicate, &far);
            assert_eq!(verdict, expected, "{label}");
            assert_eq!(verdict.admits(), expected != Verdict::FALSE, "{label}");
        }
    }

    /// SQL's AND, OR and NOT over one value each.
    fn sql_and(left: Option<bool>, right: Option<bool>) -> Option<bool> {
        match (left, right) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        }
    }

    fn sql_or(left: Option<bool>, right: Option<bool>) -> Option<bool> {
        sql_and(left.map(|l| !l), right.map(|r| !r)).map(|both| !both)
    }

    fn verdict_of_value(value: Option<bool>) -> Verdict {
        value.map_or(Verdict::NULL, Verdict::of)
    }

    /// The values a verdict holds.
    fn verdict_values(verdict: Verdict) -> Vec<Option<bool>> {
        [Some(true), Some(false), None]
            .into_iter()
            .filter(|value| verdict.0 & verdict_of_value(*value).0 != 0)
            .collect()
    }

    /// The verdict holding every value `combine` gives over the operands'
    /// values.
    fn verdict_over(
        left: Verdict,
        right: Verdict,
        combine: fn(Option<bool>, Option<bool>) -> Option<bool>,
    ) -> Verdict {
        let mut bits = 0;
        for l in verdict_values(left) {
            for r in verdict_values(right) {
                bits |= verdict_of_value(combine(l, r)).0;
            }
        }
        Verdict(bits)
    }

    /// A connective's verdict holds exactly the values SQL's truth table
    /// gives over its operands' values, for every pair of verdicts.
    #[test]
    fn test_verdict_connectives_follow_sql_truth_tables() {
        let verdicts: Vec<Verdict> = (1..=7).map(Verdict).collect();
        for &left in &verdicts {
            for &right in &verdicts {
                assert_eq!(
                    left.and(|| right),
                    verdict_over(left, right, sql_and),
                    "{left:?} AND {right:?}"
                );
                assert_eq!(
                    left.or(|| right),
                    verdict_over(left, right, sql_or),
                    "{left:?} OR {right:?}"
                );
            }
            let negated = verdict_over(left, Verdict::TRUE, |value, _| value.map(|v| !v));
            assert_eq!(left.not(), negated, "NOT {left:?}");
            assert_eq!(left.not().not(), left);
        }
    }

    /// A left operand that settles the connective leaves the right unread,
    /// and no value at all claims nothing.
    #[test]
    fn test_verdict_short_circuit_and_empty() {
        let unread = || -> Verdict { panic!("right operand evaluated") };
        assert_eq!(Verdict::FALSE.and(unread), Verdict::FALSE);
        assert_eq!(Verdict::TRUE.or(unread), Verdict::TRUE);
        assert_eq!(
            Verdict::of_possible(false, false, false),
            Verdict::UNDECIDED
        );
        for (verdict, admits) in [
            (Verdict::TRUE, true),
            (Verdict::FALSE, false),
            (Verdict::NULL, false),
            (Verdict::UNDECIDED, true),
        ] {
            assert_eq!(verdict.admits(), admits, "{verdict:?}");
        }
    }

    /// A NULL row value makes a comparison or a bare boolean NULL, as does
    /// a NULL literal for every row, and NULL stays NULL under a negation:
    /// the row is in no result. A row the cast rejects is in none either.
    #[test]
    fn test_null_operand_cases() {
        const UNREAD: &str = "name LIKE 'j%'";
        let null_active = [Some("1"), Some("john"), None, None];
        let false_active = [Some("1"), Some("john"), Some("f"), Some("9.5")];
        let not_a_number = [Some("1"), Some("abc"), Some("t"), Some("9.5")];
        let only_null = Verdict::NULL;
        let null_or_false = Verdict::of_possible(false, true, true);
        let null_or_true = Verdict::of_possible(true, false, true);
        #[rustfmt::skip]
        let cases = [
            ("bare column",                 "active".to_owned(),                         &null_active,  only_null),
            ("negated bare column",         "NOT active".to_owned(),                     &null_active,  only_null),
            ("comparison",                  "price < 5".to_owned(),                      &null_active,  only_null),
            ("negated comparison",          "NOT (price < 5)".to_owned(),                &null_active,  only_null),
            ("doubly negated comparison",   "NOT (NOT (price < 5))".to_owned(),          &null_active,  only_null),
            ("NULL literal, NULL row",      "price = NULL".to_owned(),                   &null_active,  only_null),
            ("NULL literal, present row",   "price = NULL".to_owned(),                   &false_active, only_null),
            ("negated NULL literal",        "NOT (price = NULL)".to_owned(),             &false_active, only_null),
            ("NULL literal under <>",       "price <> NULL".to_owned(),                  &false_active, only_null),
            ("NULL alone",                  "NULL".to_owned(),                           &false_active, only_null),
            ("NULL AND a match",            "active AND id = 1".to_owned(),              &null_active,  only_null),
            ("NULL AND a no-match",         "active AND id = 2".to_owned(),              &null_active,  Verdict::FALSE),
            ("NULL OR a match",             "active OR id = 1".to_owned(),               &null_active,  Verdict::TRUE),
            ("NULL OR a no-match",          "active OR id = 2".to_owned(),               &null_active,  only_null),
            ("IS NULL OR negated",          "active IS NULL OR NOT active".to_owned(),   &null_active,  Verdict::TRUE),
            ("IS NOT TRUE",                 "active IS NOT TRUE".to_owned(),             &null_active,  Verdict::TRUE),
            ("NULL AND unread",             format!("active AND {UNREAD}"),              &null_active,  null_or_false),
            ("negated NULL AND unread",     format!("NOT (active AND {UNREAD})"),        &null_active,  null_or_true),
            ("NULL OR unread",              format!("active OR {UNREAD}"),               &null_active,  null_or_true),
            ("negated NULL OR unread",      format!("NOT (active OR {UNREAD})"),         &null_active,  null_or_false),
            ("false AND unread, negated",   format!("NOT (active AND {UNREAD})"),        &false_active, Verdict::TRUE),
            ("cast rejects the row",        "name::int4 = 5".to_owned(),                 &not_a_number, only_null),
            ("negated, cast rejects",       "NOT (name::int4 = 5)".to_owned(),           &not_a_number, only_null),
        ];
        for (label, predicate, values, expected) in cases {
            assert_eq!(verdict(&predicate, values), expected, "{label}");
        }
    }

    /// A bare boolean column is its own predicate, true where the column
    /// is, and a boolean literal a constant.
    #[test]
    fn test_bare_boolean_operand_cases() {
        let active = |value: Option<&'static str>| [Some("1"), Some("john"), value];
        #[rustfmt::skip]
        let cases = [
            ("column of t",               "active",                Some("t"), true),
            ("column of f",               "active",                Some("f"), false),
            ("column of NULL",            "active",                None,      false),
            ("NOT column of f",           "NOT active",            Some("f"), true),
            ("NOT column of t",           "NOT active",            Some("t"), false),
            ("NOT column of NULL",        "NOT active",            None,      false),
            ("column AND a match",        "active AND id = 1",     Some("t"), true),
            ("column AND a no-match",     "active AND id = 2",     Some("t"), false),
            ("false column AND a match",  "active AND id = 1",     Some("f"), false),
            ("NOT column AND a match",    "NOT active AND id = 1", Some("f"), true),
            ("column OR a no-match",      "active OR id = 2",      Some("t"), true),
            ("true AND a match",          "true AND id = 1",       Some("t"), true),
            ("true AND a no-match",       "true AND id = 2",       Some("t"), false),
            ("false OR a match",          "false OR id = 1",       Some("t"), true),
            ("false AND a match",         "false AND id = 1",      Some("t"), false),
        ];
        for (label, predicate, value, expected) in cases {
            assert_eq!(matches(predicate, &active(value)), expected, "{label}");
        }
    }

    /// A row that does not reach a column says nothing of it.
    #[test]
    fn test_row_without_the_column_is_undecided() {
        let narrow = [Some("1"), Some("john")];
        for predicate in ["price < 5", "active IS NULL", "active", "NOT active"] {
            assert_eq!(
                verdict(predicate, &narrow),
                Verdict::UNDECIDED,
                "{predicate}"
            );
        }
        assert_eq!(verdict("id = 2 AND price < 5", &narrow), Verdict::FALSE);
    }

    /// An identity cast (`::text` on text or integer columns) reads the
    /// wire text as is; on a bool column it is not identity (`t` vs
    /// `true`) and is left to the cache database.
    #[test]
    fn test_identity_text_cast_cases() {
        #[rustfmt::skip]
        let cases = [
            ("text column matches",      "name::text = 'john'",   &[Some("1"), Some("john"), Some("true")][..],  true),
            ("text column differs",      "name::text = 'john'",   &[Some("1"), Some("alice"), Some("true")][..], false),
            ("int column matches",       "id::text = '42'",       &[Some("42"), Some("john"), Some("true")][..], true),
            ("cast on the right",        "'john' = name::text",   &[Some("1"), Some("john"), Some("true")][..],  true),
        ];
        for (label, predicate, values, expected) in cases {
            assert_eq!(matches(predicate, values), expected, "{label}");
        }
        assert!(supported(
            "SELECT * FROM test_table WHERE name::text = 'john'"
        ));
        assert!(!supported(
            "SELECT * FROM test_table WHERE active::text = 'true'"
        ));
    }

    /// `text_col::int4 op literal` compares numerically; an unparseable
    /// row is excluded, as the cast would raise in PostgreSQL.
    #[test]
    fn test_text_to_integer_coercion_cases() {
        let named = |name: &'static str| [Some("1"), Some(name), Some("true")];
        #[rustfmt::skip]
        let cases = [
            ("matches",              "name::int4 = 42",                     named("42"),                  true),
            ("differs",              "name::int4 = 99",                     named("42"),                  false),
            ("unparseable row",      "name::int4 = 42",                     named("abc"),                 false),
            ("string literal",       "name::int4 = '42'",                   named("42"),                  true),
            ("numeric inequality",   "name::int4 > 42",                     named("100"),                 true),
            ("int8 cast",            "name::int8 = 2147483647",             named("2147483647"),          true),
        ];
        for (label, predicate, values, expected) in cases {
            assert_eq!(matches(predicate, &values), expected, "{label}");
        }
        assert!(supported("SELECT * FROM test_table WHERE name::int4 = 42"));
        assert!(!supported(
            "SELECT * FROM test_table WHERE active::int4 = 1"
        ));
    }

    /// `WHERE 5 < col` evaluates as `col > 5`, on the bare and the cast
    /// paths alike.
    #[test]
    fn test_literal_first_comparison_flips() {
        let id_ten = [Some("10"), Some("john"), Some("true")];
        #[rustfmt::skip]
        let cases = [
            ("5 < id",          "5 < id",          true),
            ("5 > id",          "5 > id",          false),
            ("100 < id",        "100 < id",        false),
            ("10 >= id",        "10 >= id",        true),
        ];
        for (label, predicate, expected) in cases {
            assert_eq!(matches(predicate, &id_ten), expected, "{label}");
        }
        assert!(matches(
            "5 < name::int4",
            &[Some("1"), Some("10"), Some("true")]
        ));
    }

    #[test]
    fn test_text_to_bool_coercion_cases() {
        let named = |name: &'static str| [Some("1"), Some(name), Some("true")];
        #[rustfmt::skip]
        let cases = [
            ("matches",            "name::bool = true",   named("true"),    true),
            ("differs",            "name::bool = true",   named("false"),   false),
            ("string literal",     "name::bool = 't'",    named("true"),    true),
            ("integer literal",    "name::bool = 1",      named("true"),    true),
            ("inequality rejected", "name::bool < true",  named("true"),    false),
            ("unparseable row",    "name::bool = true",   named("garbage"), false),
        ];
        for (label, predicate, values, expected) in cases {
            assert_eq!(matches(predicate, &values), expected, "{label}");
        }
        for (stored, literal, expected) in [
            ("t", "true", true),
            ("yes", "true", true),
            ("1", "true", true),
            ("on", "true", true),
            ("f", "false", true),
            ("no", "false", true),
            ("0", "false", true),
            ("off", "false", true),
            ("t", "false", false),
            ("garbage", "true", false),
        ] {
            assert_eq!(
                matches(&format!("name::bool = {literal}"), &named(stored)),
                expected,
                "stored {stored:?} = {literal}"
            );
        }
        assert!(supported(
            "SELECT * FROM test_table WHERE name::bool = true"
        ));
    }

    /// `timestamp::date op literal` compares by calendar day, in the years
    /// and at the infinities a date holds. A row past year 9999 is not
    /// read. A timestamptz column, a spelling the date parser does not
    /// read, a non-string literal or a cast on the literal stay on PgEval.
    #[test]
    fn test_timestamp_to_date_coercion_cases() {
        let at = |created: &'static str| [Some("1"), Some("alice"), Some(created), None];
        #[rustfmt::skip]
        let cases = [
            ("same day",            "created_at::date = '2024-01-15'",        at("2024-01-15 23:45:00"), true),
            ("next day",            "created_at::date = '2024-01-16'",        at("2024-01-15 23:45:00"), false),
            ("chronological",       "created_at::date > '2024-01-31'",        at("2024-03-15 09:00:00"), true),
            ("literal first",       "'2024-01-01' < created_at::date",        at("2024-03-15 09:00:00"), true),
            ("fractional seconds",  "created_at::date = '2024-01-15'",        at("2024-01-15 23:45:00.123456"), true),
            ("literal with a time", "created_at::date = '2024-01-15 10:00'",  at("2024-01-15 23:45:00"), true),
            ("BC row is before",    "created_at::date < '0010-01-01'",        at("0044-03-15 12:00:00 BC"), true),
            ("BC row is not AD",    "created_at::date = '0044-03-15'",        at("0044-03-15 12:00:00 BC"), false),
            ("BC literal",          "created_at::date = '0044-03-15 BC'",     at("0044-03-15 12:00:00 BC"), true),
            ("infinity is after",   "created_at::date > '2024-01-01'",        at("infinity"),            true),
            ("-infinity is before", "created_at::date < '2024-01-01'",        at("-infinity"),           true),
            ("-infinity not after", "created_at::date > '2024-01-01'",        at("-infinity"),           false),
        ];
        for (label, predicate, values, expected) in cases {
            assert_eq!(ts_matches(predicate, &values), expected, "{label}");
        }
        assert_eq!(
            ts_verdict(
                "created_at::date > '2024-01-01'",
                &at("10000-01-01 00:00:00")
            ),
            Verdict::UNDECIDED
        );
        // The classifier keeps a timestamptz column's `::date` on PgEval; a
        // predicate compiled for one anyway decides nothing.
        assert_eq!(
            ts_verdict(
                "received_at::date = '2024-01-15'",
                &[
                    Some("1"),
                    Some("alice"),
                    None,
                    Some("2024-01-15 23:45:00+00")
                ]
            ),
            Verdict::UNDECIDED
        );
        #[rustfmt::skip]
        let classified = [
            ("timestamp to date",       "SELECT * FROM ts_table WHERE created_at::date = '2024-01-15'",  true),
            ("timestamptz to date",     "SELECT * FROM ts_table WHERE received_at::date = '2024-01-15'", false),
            ("non-canonical literal",   "SELECT * FROM ts_table WHERE created_at::date = '2024-1-15'",   false),
            ("non-string literal",      "SELECT * FROM ts_table WHERE created_at::date = 20240115",      false),
            // The literal's own cast stays a cast node, which the compiler
            // does not read through.
            ("cast on the literal",     "SELECT * FROM ts_table WHERE created_at::date = '2024-01-15'::date", false),
        ];
        for (label, sql, expected) in classified {
            assert_eq!(supported(sql), expected, "{label}");
        }
    }

    #[test]
    fn test_boolean_test_cases() {
        let active = |value: Option<&'static str>| [Some("1"), Some("john"), value];
        #[rustfmt::skip]
        let cases = [
            ("IS TRUE of t",          "active IS TRUE",      Some("t"), true),
            ("IS TRUE of f",          "active IS TRUE",      Some("f"), false),
            ("IS TRUE of NULL",       "active IS TRUE",      None,      false),
            ("IS FALSE of f",         "active IS FALSE",     Some("f"), true),
            ("IS FALSE of t",         "active IS FALSE",     Some("t"), false),
            ("IS NOT TRUE of f",      "active IS NOT TRUE",  Some("f"), true),
            ("IS NOT TRUE of NULL",   "active IS NOT TRUE",  None,      true),
            ("IS NOT FALSE of t",     "active IS NOT FALSE", Some("t"), true),
            ("IS NOT FALSE of NULL",  "active IS NOT FALSE", None,      true),
            ("IS NULL of NULL",       "active IS NULL",      None,      true),
            ("IS NOT NULL of t",      "active IS NOT NULL",  Some("t"), true),
        ];
        for (label, predicate, value, expected) in cases {
            assert_eq!(matches(predicate, &active(value)), expected, "{label}");
        }
    }

    #[test]
    fn test_float_comparison() {
        let priced = [Some("1"), Some("john"), Some("true"), Some("99.50")];
        assert!(matches("price < 100.0", &priced));
        assert!(matches("price > 50.0", &priced));
    }

    /// A row of one table says nothing of another table's column.
    #[test]
    fn test_cross_table_column_is_undecided() {
        let sql =
            |predicate: &str| format!("SELECT * FROM test_table, other_table WHERE {predicate}");
        for predicate in ["other_table.id = 1", "other_table.id IS NULL"] {
            assert_eq!(
                compiled(&sql(predicate), "test_table").eval(&row(JOHN)),
                Verdict::UNDECIDED,
                "{predicate}"
            );
        }
    }

    /// What the compiled predicate decides, as the registration classifier
    /// asks before choosing local evaluation.
    #[test]
    fn test_supported_cases() {
        #[rustfmt::skip]
        let cases = [
            ("bare equality",           "SELECT * FROM test_table WHERE id = 5",                                         true),
            ("nested AND/OR",           "SELECT * FROM test_table WHERE (id = 1 OR id = 2) AND name IS NOT NULL",        true),
            ("IS NULL",                 "SELECT * FROM test_table WHERE active IS NULL",                                 true),
            ("IS TRUE",                 "SELECT * FROM test_table WHERE active IS TRUE",                                 true),
            ("LIKE",                    "SELECT * FROM test_table WHERE name LIKE 'j%'",                                 false),
            ("column to column",        "SELECT * FROM test_table WHERE id = id",                                        false),
            ("IN list",                 "SELECT * FROM test_table WHERE id IN (1, 2)",                                   false),
            ("function",                "SELECT * FROM test_table WHERE upper(name)",                                    false),
            ("subquery",                "SELECT * FROM test_table WHERE EXISTS (SELECT 1 FROM other_table)",             false),
            ("AND with LIKE",           "SELECT * FROM test_table WHERE id = 1 AND name LIKE 'j%'",                      false),
        ];
        for (label, sql, expected) in cases {
            assert_eq!(supported(sql), expected, "{label}");
        }
    }
}
