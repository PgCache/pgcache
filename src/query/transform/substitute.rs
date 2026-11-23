//! Bind substitution on the rope: each `$n` literal becomes its bound value
//! and any arithmetic that then holds only literals folds to one, in one
//! copy of the tree. A tree with no placeholder and nothing to fold comes
//! back by refcount.
//!
//! The fold is decided bottom-up so nested arithmetic folds inside out, and
//! the topmost subtree that
//! folds is the one replaced; a subtree that does not fold (overflow,
//! division by zero, a non-numeric operand) is entered so what folds
//! inside it still does.

use smallvec::SmallVec;

use super::AstTransformResult;
use super::constant_fold::literal_arithmetic_fold;
use super::parameters::{
    literal_value_parameters_replace, literal_value_parameters_replace_declared,
    placeholder_row_count_literal,
};
use crate::cache::QueryParameters;
use crate::query::ast::rope::{
    NodeKind, NodeRef, Query, QueryTree, Remap, Replacement, Replacements, Scalar, ScalarKind,
    TreeBuilder, View, Where, WhereKind,
};
use crate::query::ast::{BinaryOp, LiteralValue, NodeId, ScalarOp};

/// `tree` with its placeholders bound to `parameters` and the arithmetic
/// that exposes folded.
pub fn query_tree_parameters_replace(
    tree: &QueryTree,
    parameters: &QueryParameters,
) -> AstTransformResult<QueryTree> {
    query_tree_parameters_replace_remapped(tree, parameters).map(|(tree, _)| tree)
}

/// [`query_tree_parameters_replace`] with where the kept nodes landed, for a
/// side table keyed on the base tree's positions. An unchanged tree comes
/// with the empty remap, under which every position is its own.
pub fn query_tree_parameters_replace_remapped(
    tree: &QueryTree,
    parameters: &QueryParameters,
) -> AstTransformResult<(QueryTree, Remap)> {
    let mut pass = Pass {
        parameters,
        replacements: Replacements::new(),
        row_counts: SmallVec::new(),
    };
    pass.subtree(tree.root().node_ref())?;
    if pass.replacements.is_empty() {
        return Ok((tree.clone(), Remap::default()));
    }
    let mut builder = TreeBuilder::over(tree);
    builder.copy(tree.root().node_ref(), &mut pass.replacements);
    Ok(builder.finish())
}

/// How a placeholder's integer value is typed in the tree.
#[derive(Clone, Copy, PartialEq, Eq)]
enum IntegerWidth {
    /// The width the client declared: an operand of an expression gives the
    /// expression its type (`n * $1` is `int8` under an `int8` parameter).
    Declared,
    /// A bare integer, typed by its size: where the width cannot change the
    /// result, as a comparison's operand or a row count (PGC-664).
    BySize,
}

struct Pass<'a> {
    parameters: &'a QueryParameters,
    replacements: Replacements,
    /// The LIMIT and OFFSET literals of every query entered so far.
    /// PostgreSQL types a placeholder there bigint, whatever was declared.
    row_counts: SmallVec<[NodeId; 2]>,
}

impl Pass<'_> {
    /// Every position of `root` in pre-order, a replaced subtree skipped.
    fn subtree(&mut self, root: NodeRef<'_>) -> AstTransformResult<()> {
        let end = root.end();
        let mut next = u32::try_from(root.id().index()).unwrap_or(u32::MAX);
        while next < end {
            let position = root.at_position(NodeId::from_index(next));
            if let NodeKind::Query { .. } = position.kind() {
                let query = Query::from_ref(position);
                let literals = [query.limit_count(), query.limit_offset()];
                self.row_counts
                    .extend(literals.into_iter().flatten().map(|literal| literal.id()));
            }
            if self.comparison(position)? {
                next = position.end();
                continue;
            }
            let width = if self.row_counts.contains(&position.id()) {
                IntegerWidth::BySize
            } else {
                IntegerWidth::Declared
            };
            next = match self.position(position, width)? {
                Some(replacement) => {
                    self.replacements.push(position.id(), replacement);
                    position.end()
                }
                None => next + 1,
            };
        }
        Ok(())
    }

    /// A comparison's operands, each bound by size when it is a placeholder
    /// or arithmetic that folds, and entered otherwise. `false` when
    /// `position` is no comparison.
    fn comparison(&mut self, position: NodeRef<'_>) -> AstTransformResult<bool> {
        match Where::from_ref(position).kind() {
            WhereKind::Binary(binary) if comparison_op(binary.op()) => {
                self.comparison_operand(binary.lexpr().node_ref())?;
                self.comparison_operand(binary.rexpr().node_ref())?;
            }
            WhereKind::Multi(multi) => {
                for operand in multi.exprs() {
                    self.comparison_operand(operand.node_ref())?;
                }
            }
            WhereKind::Binary(_)
            | WhereKind::Scalar(_)
            | WhereKind::Unary(_)
            | WhereKind::Subquery(_) => return Ok(false),
        }
        Ok(true)
    }

    fn comparison_operand(&mut self, operand: NodeRef<'_>) -> AstTransformResult<()> {
        match self.position(operand, IntegerWidth::BySize)? {
            Some(replacement) => {
                self.replacements.push(operand.id(), replacement);
            }
            None => self.subtree(operand)?,
        }
        Ok(())
    }

    /// What `position` becomes: a bound literal for a placeholder, one
    /// literal for arithmetic that folds, nothing otherwise.
    fn position(
        &self,
        position: NodeRef<'_>,
        width: IntegerWidth,
    ) -> AstTransformResult<Option<Replacement>> {
        let kind = position.kind();
        let folded = if let NodeKind::Literal(LiteralValue::Parameter(_)) = kind {
            self.bound(Scalar::from_ref(position), width)?
        } else if let NodeKind::Operator {
            op: ScalarOp::Arithmetic(_),
        } = kind
        {
            self.fold(Scalar::from_ref(position), width)?
        } else {
            None
        };
        Ok(folded.map(|value| Replacement::Leaf(NodeKind::Literal(value))))
    }

    /// The literal `expr` folds to: a bound placeholder, a literal as it
    /// is, or arithmetic over two such; `None` for anything else.
    fn fold(
        &self,
        expr: Scalar<'_>,
        width: IntegerWidth,
    ) -> AstTransformResult<Option<LiteralValue>> {
        Ok(match expr.kind() {
            ScalarKind::Literal(literal) => {
                if let LiteralValue::Parameter(_) = literal.value() {
                    self.bound(expr, width)?
                } else {
                    Some(literal.value().clone())
                }
            }
            ScalarKind::Operator(operator) => {
                let ScalarOp::Arithmetic(op) = operator.op() else {
                    return Ok(None);
                };
                let (Some(left), Some(right)) = (
                    self.fold(operator.left(), width)?,
                    self.fold(operator.right(), width)?,
                ) else {
                    return Ok(None);
                };
                literal_arithmetic_fold(&left, op, &right)
            }
            ScalarKind::Column(_)
            | ScalarKind::Function(_)
            | ScalarKind::Case(_)
            | ScalarKind::Subquery(_)
            | ScalarKind::Array(_)
            | ScalarKind::TypeCast(_) => None,
        })
    }

    /// The value bound to the placeholder at `expr`.
    fn bound(
        &self,
        expr: Scalar<'_>,
        width: IntegerWidth,
    ) -> AstTransformResult<Option<LiteralValue>> {
        let NodeKind::Literal(value) = expr.node_ref().kind() else {
            return Ok(None);
        };
        if let LiteralValue::Parameter(placeholder) = value
            && self.row_counts.contains(&expr.id())
        {
            return placeholder_row_count_literal(placeholder, self.parameters).map(Some);
        }
        let mut value = value.clone();
        match width {
            IntegerWidth::Declared => {
                literal_value_parameters_replace_declared(&mut value, self.parameters)?;
            }
            IntegerWidth::BySize => literal_value_parameters_replace(&mut value, self.parameters)?,
        }
        Ok(Some(value))
    }
}

/// Whether `op` compares its operands: an integer operand's width then
/// leaves the result as it is.
fn comparison_op(op: BinaryOp) -> bool {
    op.is_comparison() || matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use postgres_types::Type as PgType;

    use super::query_tree_parameters_replace;
    use crate::cache::QueryParameters;
    use crate::oid::TypeOid;
    use crate::query::ast::query_tree_parse;
    use crate::query::ast::rope::deparse::query_deparse_with;
    use crate::query::ast::rope::{Plain, QueryTree};

    fn params(values: &[Option<(&[u8], PgType)>]) -> QueryParameters {
        QueryParameters {
            values: values
                .iter()
                .map(|v| v.as_ref().map(|(bytes, _)| Bytes::copy_from_slice(bytes)))
                .collect(),
            formats: vec![0; values.len()],
            oids: values
                .iter()
                .map(|v| TypeOid::from_type(v.as_ref().map_or(&PgType::TEXT, |(_, ty)| ty)))
                .collect(),
        }
    }

    /// Values sent with no declared type, all in `format`.
    fn undeclared(values: &[Option<&[u8]>], format: i16) -> QueryParameters {
        QueryParameters {
            values: values
                .iter()
                .map(|value| value.map(Bytes::copy_from_slice))
                .collect(),
            formats: vec![format],
            oids: Vec::new(),
        }
    }

    fn substituted(sql: &str, parameters: &QueryParameters) -> String {
        let tree = query_tree_parse(sql).expect("parse");
        match query_tree_parameters_replace(&tree, parameters) {
            Ok(tree) => plain(&tree),
            Err(e) => format!("ERR {}", e.current_context()),
        }
    }

    fn plain(tree: &QueryTree) -> String {
        let mut buf = String::new();
        query_deparse_with(tree.root(), &mut Plain, &mut buf);
        buf
    }

    /// Every placeholder position and every arithmetic that folds or must
    /// not: the rendering after substitution, or the error.
    #[test]
    fn test_substitution_expectations() {
        let text = |value: &'static str| Some((value.as_bytes(), PgType::TEXT));
        let int = |value: &'static str| Some((value.as_bytes(), PgType::INT4));
        #[rustfmt::skip]
        let cases: Vec<(&str, QueryParameters, &str)> = vec![
            ("SELECT id FROM users WHERE id = $1", params(&[text("42")]), "SELECT id FROM users WHERE id = '42'"),
            ("SELECT id FROM users WHERE id = $1 AND name = $2", params(&[text("42"), text("alice")]), "SELECT id FROM users WHERE id = '42' AND name = 'alice'"),
            ("SELECT id FROM users WHERE name = $1", params(&[None]), "SELECT id FROM users WHERE name = NULL"),
            ("SELECT id FROM users WHERE id IN ($1, $2, 3)", params(&[int("1"), int("2")]), "SELECT id FROM users WHERE id IN (1, 2, 3)"),
            ("SELECT id FROM users WHERE id = $1 LIMIT $2 OFFSET $3", params(&[int("1"), int("10"), int("5")]), "SELECT id FROM users WHERE id = 1 LIMIT 10 OFFSET 5"),
            ("SELECT * FROM (VALUES (1, 'a'), (2, 'b')) v WHERE column1 = $1", params(&[int("1")]), "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) v WHERE column1 = 1"),
            ("SELECT id FROM users WHERE id = $1 % 10 + 1", params(&[int("12345")]), "SELECT id FROM users WHERE id = 6"),
            ("SELECT id FROM users WHERE id = ($1 + 2) * 3 - 4 / 2", params(&[int("1")]), "SELECT id FROM users WHERE id = 7"),
            ("SELECT id FROM users WHERE id = $1 / 0", params(&[int("7")]), "SELECT id FROM users WHERE id = (7 / 0)"),
            ("SELECT id FROM users WHERE id = (1 + 2) / 0", params(&[]), "SELECT id FROM users WHERE id = (3 / 0)"),
            ("SELECT id FROM users WHERE id = id + $1 * 2", params(&[int("3")]), "SELECT id FROM users WHERE id = (id + 6)"),
            ("SELECT id FROM users WHERE total = $1 * 1.5", params(&[int("2")]), "SELECT id FROM users WHERE total = (2 * 1.5)"),
            ("SELECT id FROM users WHERE id = 1 + 2", params(&[]), "SELECT id FROM users WHERE id = 3"),
            ("SELECT id FROM users WHERE id = $1 AND EXISTS (SELECT 1 FROM orders WHERE amount = $2 + 1)", params(&[int("1"), int("2")]), "SELECT id FROM users WHERE id = 1 AND EXISTS (SELECT 1 FROM orders WHERE amount = 3)"),
            ("SELECT count(*) FILTER (WHERE id = $1) FROM users ORDER BY $2 + 1", params(&[int("1"), int("0")]), "SELECT COUNT(*) FILTER (WHERE id = 1) FROM users ORDER BY 1 ASC"),
            ("SELECT id FROM users u JOIN orders o ON o.user_id = u.id AND o.amount > $1", params(&[int("5")]), "SELECT id FROM users u JOIN orders o ON o.user_id = u.id AND o.amount > 5"),
            ("SELECT id FROM users WHERE id = $2", params(&[text("42")]), "ERR Parameter index 1 out of bounds (have 1 parameters)"),
            ("SELECT id FROM users WHERE id = $1", params(&[Some((b"not a number", PgType::INT4))]), "ERR Invalid parameter value: invalid integer 'not a number': invalid digit found in string"),
        ];
        for (sql, parameters, expected) in cases {
            assert_eq!(substituted(sql, &parameters), expected, "{sql}");
        }
    }

    /// A LIMIT or OFFSET placeholder is a bigint by its position, in a
    /// subquery as at the root, while the same undeclared value elsewhere
    /// stays an untyped string.
    #[test]
    fn test_limit_placeholder_is_typed_by_its_position() {
        let text = |value: &'static str| Some((value.as_bytes(), PgType::TEXT));
        let eight = 8i64.to_be_bytes();
        #[rustfmt::skip]
        let cases: Vec<(&str, QueryParameters, &str)> = vec![
            ("SELECT id FROM users WHERE name = $1 LIMIT $2 OFFSET $3", undeclared(&[Some(b"7"), Some(b"1000"), Some(b"20")], 0), "SELECT id FROM users WHERE name = '7' LIMIT 1000 OFFSET 20"),
            ("SELECT id FROM users LIMIT $1 OFFSET $2", undeclared(&[None, None], 0), "SELECT id FROM users LIMIT NULL OFFSET NULL"),
            ("SELECT id FROM users LIMIT $1", undeclared(&[Some(&eight)], 1), "SELECT id FROM users LIMIT 8"),
            ("SELECT id FROM users WHERE id IN (SELECT user_id FROM orders ORDER BY amount LIMIT $1)", undeclared(&[Some(b"3")], 0), "SELECT id FROM users WHERE id IN (SELECT user_id FROM orders ORDER BY amount ASC LIMIT 3)"),
            ("SELECT id FROM users LIMIT $1", undeclared(&[Some(b"-1")], 0), "ERR Invalid parameter value: LIMIT/OFFSET value is negative"),
            ("SELECT id FROM users LIMIT $1", undeclared(&[Some(b"ten")], 0), "ERR Invalid parameter value: value in a bigint position is not a bigint"),
            ("SELECT id FROM users LIMIT $1", params(&[text("10")]), "ERR Invalid parameter value: value in a bigint position is not a bigint"),
        ];
        for (sql, parameters, expected) in cases {
            assert_eq!(substituted(sql, &parameters), expected, "{sql}");
        }
    }

    /// An `int8` that fits `int4`, and any `int2`, keeps its declared width
    /// as an expression's operand, where the width decides the expression's
    /// type; as a comparison's operand or a row count it is a bare integer
    /// (PGC-664). An `int4`, and an `int8` too large for one, are typed
    /// rightly by their size.
    #[test]
    fn test_integer_placeholder_keeps_its_width_as_an_operand() {
        let int8 = |value: &'static str| Some((value.as_bytes(), PgType::INT8));
        let int4 = |value: &'static str| Some((value.as_bytes(), PgType::INT4));
        let int2 = |value: &'static str| Some((value.as_bytes(), PgType::INT2));
        #[rustfmt::skip]
        let cases: Vec<(&str, QueryParameters, &str)> = vec![
            ("SELECT amount * $1 FROM orders WHERE id = $2", params(&[int8("2"), int8("5")]),
             "SELECT (amount * '2'::int8) FROM orders WHERE id = 5"),
            ("SELECT $1 FROM orders WHERE id = $2", params(&[int8("2"), int2("5")]),
             "SELECT '2'::int8 FROM orders WHERE id = 5"),
            ("SELECT id FROM orders WHERE amount + $1 > $2", params(&[int8("2"), int8("7")]),
             "SELECT id FROM orders WHERE (amount + '2'::int8) > 7"),
            ("SELECT amount * $1 FROM orders WHERE id IN ($2, $3)", params(&[int2("2"), int2("5"), int8("6")]),
             "SELECT (amount * '2'::int2) FROM orders WHERE id IN (5, 6)"),
            ("SELECT id FROM orders WHERE id BETWEEN $1 AND $2", params(&[int8("1"), int2("9")]),
             "SELECT id FROM orders WHERE id BETWEEN 1 AND 9"),
            ("SELECT id FROM orders WHERE id = $1 + $2", params(&[int8("2"), int8("3")]),
             "SELECT id FROM orders WHERE id = 5"),
            ("SELECT $1 + $2 FROM orders", params(&[int8("2"), int8("3")]),
             "SELECT ('2'::int8 + '3'::int8) FROM orders"),
            ("SELECT amount * $1, amount * $2 FROM orders", params(&[int8("4000000000"), int4("2")]),
             "SELECT (amount * 4000000000), (amount * 2) FROM orders"),
            ("SELECT id FROM orders ORDER BY id LIMIT $1 OFFSET ($2 - 1) * $1", params(&[int8("10"), int8("3")]),
             "SELECT id FROM orders ORDER BY id ASC LIMIT 10 OFFSET 20"),
        ];
        for (sql, parameters, expected) in cases {
            assert_eq!(substituted(sql, &parameters), expected, "{sql}");
        }
    }

    /// Nothing to substitute or fold: the tree comes back shared.
    #[test]
    fn test_unchanged_tree_is_shared() {
        let tree = query_tree_parse("SELECT id FROM users WHERE id = 1").expect("parse");
        let same = query_tree_parameters_replace(&tree, &params(&[])).expect("substitute");
        assert_eq!(same, tree);
        assert_eq!(same.chunk_count(), tree.chunk_count());
    }
}
