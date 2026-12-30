#![allow(clippy::wildcard_enum_match_arm)]

//! TypeCast target representation, identity-cast classification, and the
//! value-changing casts the typed comparator reads.
//!
//! `CastTarget` is the typed form of the canonical string produced by
//! `query::ast::convert::type_name_render`. Storing it as an enum lets the
//! evaluator, classifier, and constraint extractor share one whitelist:
//! only casts the codebase has *deliberately* taught itself to handle become
//! named variants; everything else stays `Other(_)` and is treated opaquely
//! (forwarded to origin via PgEval).
//!
//! Two whitelists drive different fast paths:
//! * `cast_target_is_identity_on` — the cast is a no-op on the column's
//!   wire-text form, so the evaluator can strip it and compare directly.
//! * `cast_target_is_coercion_supported` + `cast_target_compare` — the cast
//!   changes the value, and the typed comparator reads the row's text as
//!   the cast's type (the integers, `numeric`, `bool`, `date`), once
//!   `cast_target_rejects_text` has let the row by.

use ecow::EcoString;
use postgres_types::Type;

use crate::catalog::TextOrder;
use crate::query::ast::rope::{Binary, Column, Scalar, ScalarKind, Where, WhereKind};
use crate::query::ast::{BinaryOp, LiteralValue, ParameterNumber};
use crate::query::decimal::Decimal;
use crate::query::resolve::BoundView;
use crate::query::typed_compare::ColumnCompare;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CastTarget {
    /// `::text`
    Text,
    /// `::int4` (also written `::int` or `::integer` — pg_query canonicalizes).
    Int4,
    /// `::int8` (also written `::bigint`).
    Int8,
    /// `::bool` (also written `::boolean`).
    Bool,
    /// `::date`
    Date,
    /// `::numeric` without a modifier (also written `::decimal`).
    Numeric,
    /// Anything pgcache doesn't recognize yet. Carries the canonical text
    /// from `type_name_render` so `Deparse` is lossless.
    Other(EcoString),
}

/// Map the canonical `target_type` string (as produced by
/// `query::ast::convert::type_name_render`) into a `CastTarget`.
pub fn cast_target_from_canonical(s: &str) -> CastTarget {
    match s {
        "text" => CastTarget::Text,
        "int4" => CastTarget::Int4,
        "int8" => CastTarget::Int8,
        "bool" => CastTarget::Bool,
        "date" => CastTarget::Date,
        "numeric" => CastTarget::Numeric,
        _ => CastTarget::Other(EcoString::from(s)),
    }
}

/// Render a `CastTarget` back to its canonical text form for `Deparse`.
pub fn cast_target_deparse(target: &CastTarget) -> &str {
    match target {
        CastTarget::Text => "text",
        CastTarget::Int4 => "int4",
        CastTarget::Int8 => "int8",
        CastTarget::Bool => "bool",
        CastTarget::Date => "date",
        CastTarget::Numeric => "numeric",
        CastTarget::Other(s) => s.as_str(),
    }
}

/// Does `column::target` produce the same byte sequence as the stored
/// wire-text representation of `column`? When true, evaluator and classifier
/// can strip the cast and treat the comparison as `column op literal`.
///
/// `::text` identity covers `text` / `varchar` — trivially the same bytes.
/// An integer column's `::text` has the same bytes too, but compares as text
/// (`'9' > '10'`), so it is an identity only inside an equality against the
/// integer's own spelling ([`comparison_canonicalize`]).
///
/// `::int4` / `::int8` identity covers self-casts (`int4_col::int4` etc.) —
/// the cast is a no-op an ORM sometimes still emits.
pub fn cast_target_is_identity_on(target: &CastTarget, base: &Type) -> bool {
    match target {
        CastTarget::Text => matches!(*base, Type::TEXT | Type::VARCHAR),
        CastTarget::Int4 => matches!(*base, Type::INT4),
        CastTarget::Int8 => matches!(*base, Type::INT8),
        CastTarget::Bool => matches!(*base, Type::BOOL),
        CastTarget::Date => matches!(*base, Type::DATE),
        CastTarget::Numeric | CastTarget::Other(_) => false,
    }
}

/// Is `column::target` a value-changing cast the local evaluator reads for a
/// column whose base type is `base`, by comparing the row's text as the
/// cast's type? Used by the classifier to decide LocalEval vs PgEval
/// — non-identity casts that aren't whitelisted here must keep falling
/// through to PgEval.
///
/// Wedge: `text` / `varchar` columns into `int4` / `int8` / `bool` /
/// `numeric`; plain `timestamp` columns into `date` (timestamptz deferred —
/// needs session-TZ tracking, PGC-187).
pub fn cast_target_is_coercion_supported(target: &CastTarget, base: &Type) -> bool {
    match target {
        CastTarget::Int4 | CastTarget::Int8 | CastTarget::Bool | CastTarget::Numeric => {
            matches!(*base, Type::TEXT | Type::VARCHAR)
        }
        CastTarget::Date => matches!(*base, Type::TIMESTAMP),
        CastTarget::Text | CastTarget::Other(_) => false,
    }
}

/// How a supported cast's output compares when the typed comparator reads
/// it: a row's text cast to `numeric` is a numeric input, compared as an
/// exact decimal (PGC-179), one cast to an integer type an integer input
/// (PGC-653), one cast to `bool` a boolean input, ordered `false < true`
/// (PGC-659), and a `timestamp`'s text cast to `date` a date input, which
/// takes the date part. `None` for a cast the evaluator does not read.
pub(crate) fn cast_target_compare(target: &CastTarget) -> Option<ColumnCompare> {
    let ty = match target {
        CastTarget::Numeric => &Type::NUMERIC,
        CastTarget::Int4 => &Type::INT4,
        CastTarget::Int8 => &Type::INT8,
        CastTarget::Bool => &Type::BOOL,
        CastTarget::Date => &Type::DATE,
        CastTarget::Text | CastTarget::Other(_) => {
            return None;
        }
    };
    Some(ColumnCompare::new(ty, TextOrder::Bytes))
}

/// Why the cast of `text` to `target` would fail on origin, for the types
/// whose input rules are plain enough to apply here: the integers, `numeric`
/// without a modifier, `bool` and `uuid`. `None` for an accepted value and
/// for every other type, which is left to origin as before. A rule that has
/// widened across versions (digit underscores and `0x`/`0o`/`0b` prefixes
/// since PostgreSQL 16) is applied in its widest form, so a value accepted
/// here and rejected by an older origin only keeps the behaviour it had.
pub fn cast_target_rejects_text(target: &CastTarget, text: &str) -> Option<&'static str> {
    if let Some(bits) = cast_target_integer_bits(target) {
        let Some(value) = integer_text_parse(text) else {
            return Some("text the integer type rejects");
        };
        return (!integer_bits_contain(bits, value))
            .then_some("an integer out of range for the type");
    }
    match target {
        CastTarget::Bool => bool_literal_parse(text)
            .is_none()
            .then_some("text the boolean type rejects"),
        CastTarget::Numeric => {
            (!numeric_text_accepts(text)).then_some("text the numeric type rejects")
        }
        CastTarget::Other(name) => (name == "uuid" && uuid_hex_digits(text).is_none())
            .then_some("text the uuid type rejects"),
        CastTarget::Int4 | CastTarget::Int8 | CastTarget::Text | CastTarget::Date => None,
    }
}

/// The width in bits of the integer type `target` names, `None` for any
/// other type.
pub fn cast_target_integer_bits(target: &CastTarget) -> Option<u32> {
    match target {
        CastTarget::Int4 => Some(32),
        CastTarget::Int8 => Some(64),
        CastTarget::Other(name) => (name == "int2").then_some(16),
        CastTarget::Text | CastTarget::Bool | CastTarget::Date | CastTarget::Numeric => None,
    }
}

/// Whether `value` is in the range of a signed integer `bits` wide.
pub fn integer_bits_contain(bits: u32, value: i128) -> bool {
    let limit: i128 = 1 << (bits - 1);
    (-limit..limit).contains(&value)
}

/// The integer `text` denotes as `pg_strtoint` reads it (whitespace around,
/// a sign, decimal digits or a `0x`/`0o`/`0b` prefixed form, underscores
/// between digits), or `None` when it denotes none: the caller's "rejected".
/// Returns `Some(0)` with no digits only for text with digits, never for
/// empty text. Values beyond i128 are treated as out of range by the caller.
fn integer_text_parse(text: &str) -> Option<i128> {
    let trimmed = text.trim_matches(|c: char| c.is_ascii_whitespace() || c == '\x0b');
    let (negative, unsigned) = match trimmed.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, trimmed.strip_prefix('+').unwrap_or(trimmed)),
    };
    let (radix, digits) = radix_prefix_split(unsigned);
    let magnitude = digits_with_underscores_parse(digits, radix)?;
    Some(if negative { -magnitude } else { magnitude })
}

/// The radix a `0x`/`0o`/`0b` prefix names with the digits after it;
/// decimal, and all of `unsigned`, without one.
fn radix_prefix_split(unsigned: &str) -> (u32, &str) {
    const PREFIXES: [(&str, &str, u32); 3] = [("0x", "0X", 16), ("0o", "0O", 8), ("0b", "0B", 2)];
    PREFIXES
        .iter()
        .find_map(|(lower, upper, radix)| {
            let rest = unsigned
                .strip_prefix(lower)
                .or_else(|| unsigned.strip_prefix(upper))?;
            Some((*radix, rest))
        })
        .unwrap_or((10, unsigned))
}

/// `digits` in `radix` with single underscores between digits, as the
/// PostgreSQL 16 lexer and input functions allow; one may also follow a
/// radix prefix (`0x_2A`). `None` when empty, when an underscore trails,
/// doubles or leads a decimal, or when a character is no digit. Saturates at
/// the i128 limit, which every integer type is far inside.
fn digits_with_underscores_parse(digits: &str, radix: u32) -> Option<i128> {
    let digits = match digits.strip_prefix('_') {
        Some(rest) if radix != 10 => rest,
        Some(_) | None => digits,
    };
    if !underscores_sit_between(digits) {
        return None;
    }
    let mut value: i128 = 0;
    for c in digits.chars().filter(|c| *c != '_') {
        let digit = c.to_digit(radix)?;
        value = value
            .saturating_mul(i128::from(radix))
            .saturating_add(i128::from(digit));
    }
    Some(value)
}

/// Whether `digits` has a character at each end and no doubled underscore.
fn underscores_sit_between(digits: &str) -> bool {
    !(digits.is_empty()
        || digits.starts_with('_')
        || digits.ends_with('_')
        || digits.contains("__"))
}

/// Whether `text` is a `numeric` input: a number as [`Decimal::parse`] reads
/// one, or `NaN` and the infinities, whitespace around.
fn numeric_text_accepts(text: &str) -> bool {
    let trimmed = text.trim_matches(|c: char| c.is_ascii_whitespace() || c == '\x0b');
    let unsigned = trimmed
        .strip_prefix('-')
        .or_else(|| trimmed.strip_prefix('+'))
        .unwrap_or(trimmed);
    ["nan", "infinity", "inf"]
        .iter()
        .any(|special| unsigned.eq_ignore_ascii_case(special))
        || Decimal::parse(text).is_some()
}

/// The hex digits of `text` as `uuid_in` reads a `uuid`, lowercased: 32 of
/// them, optionally in braces, a hyphen allowed after any group of four.
/// `None` for text the type rejects.
fn uuid_hex_digits(text: &str) -> Option<[u8; 32]> {
    let inner = braces_strip(text)?;
    let mut digits = [0u8; 32];
    let mut count = 0usize;
    let mut previous_hyphen = false;
    for byte in inner.bytes() {
        if byte == b'-' {
            if previous_hyphen || !uuid_hyphen_follows(count) {
                return None;
            }
            previous_hyphen = true;
        } else if byte.is_ascii_hexdigit() {
            previous_hyphen = false;
            *digits.get_mut(count)? = byte.to_ascii_lowercase();
            count += 1;
        } else {
            return None;
        }
    }
    (count == 32 && !previous_hyphen).then_some(digits)
}

/// A `uuid` input as PostgreSQL prints the value, so every spelling of one
/// uuid is the same text: lowercase digits in groups of 8-4-4-4-12. `None`
/// for text the type rejects.
pub(crate) fn uuid_canonical_text(text: &str) -> Option<String> {
    let digits = uuid_hex_digits(text)?;
    let mut canonical = String::with_capacity(36);
    for (index, digit) in digits.into_iter().enumerate() {
        if matches!(index, 8 | 12 | 16 | 20) {
            canonical.push('-');
        }
        canonical.push(char::from(digit));
    }
    Some(canonical)
}

/// `text` without the braces around it; `None` for an opening brace that is
/// never closed.
fn braces_strip(text: &str) -> Option<&str> {
    match text.strip_prefix('{') {
        Some(rest) => rest.strip_suffix('}'),
        None => Some(text),
    }
}

/// Whether a hyphen may follow `hex_digits` digits of a uuid: after a whole
/// group of four, before the last.
fn uuid_hyphen_follows(hex_digits: usize) -> bool {
    hex_digits != 0 && hex_digits != 32 && hex_digits.is_multiple_of(4)
}

/// Parse boolean text as a *user* may have written it, by the rules of
/// Postgres `boolin`: any prefix of `true`, `false`, `yes` or `no`, `on`,
/// `of` / `off`, `1` or `0`, case-insensitive, whitespace around. `None` for
/// anything else, which Postgres rejects.
///
/// Deliberately wider than [`bool_wire_text_parse`](crate::query::evaluate::bool_wire_text_parse),
/// which parses boolean text Postgres *emits* (only `t`/`f`/`true`/`false`).
/// The two are separate domains, not duplicates.
pub fn bool_literal_parse(s: &str) -> Option<bool> {
    let trimmed = s.trim_matches(|c: char| c.is_ascii_whitespace() || c == '\x0b');
    let prefix_of = |word: &str| {
        word.get(..trimmed.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(trimmed))
    };
    match trimmed.as_bytes().first()?.to_ascii_lowercase() {
        b't' => prefix_of("true").then_some(true),
        b'f' => prefix_of("false").then_some(false),
        b'y' => prefix_of("yes").then_some(true),
        b'n' => prefix_of("no").then_some(false),
        // `o` alone is either word.
        b'o' if trimmed.eq_ignore_ascii_case("on") => Some(true),
        b'o' if trimmed.len() >= 2 => prefix_of("off").then_some(false),
        b'1' if trimmed.len() == 1 => Some(true),
        b'0' if trimmed.len() == 1 => Some(false),
        _ => None,
    }
}

/// `expr` without an identity cast: `column::text` on a text column is the
/// column itself. Any other cast, or a cast of a non-column, is kept.
pub fn identity_cast_strip<'t>(bound: BoundView<'_>, expr: Scalar<'t>) -> Scalar<'t> {
    let ScalarKind::TypeCast(cast) = expr.kind() else {
        return expr;
    };
    let inner = cast.expr();
    let ScalarKind::Column(column) = inner.kind() else {
        return expr;
    };
    match bound.column_type_at(column.id()) {
        Some(base) if cast_target_is_identity_on(cast.target(), base) => inner,
        Some(_) | None => expr,
    }
}

/// The scalar a WHERE operand holds, without an identity cast.
pub fn scalar_leaf<'t>(bound: BoundView<'_>, expr: Where<'t>) -> Option<Scalar<'t>> {
    match expr.kind() {
        WhereKind::Scalar(scalar) => Some(identity_cast_strip(bound, scalar)),
        WhereKind::Unary(_)
        | WhereKind::Binary(_)
        | WhereKind::Multi(_)
        | WhereKind::Subquery(_) => None,
    }
}

/// What a canonical comparison compares its column against.
#[derive(Debug, Clone, Copy)]
pub enum Comparand<'t> {
    Literal(&'t LiteralValue),
    /// A value the Bind supplies: unknown until then.
    Placeholder(ParameterNumber),
}

impl<'t> Comparand<'t> {
    pub fn literal(self) -> Option<&'t LiteralValue> {
        match self {
            Comparand::Literal(literal) => Some(literal),
            Comparand::Placeholder(_) => None,
        }
    }
}

pub fn comparison_canonicalize<'t>(
    bound: BoundView<'_>,
    binary: Binary<'t>,
) -> Option<(Column<'t>, Option<&'t CastTarget>, BinaryOp, Comparand<'t>)> {
    let lleaf = scalar_leaf(bound, binary.lexpr());
    let rleaf = scalar_leaf(bound, binary.rexpr());
    let column_target = |scalar: Scalar<'t>| match scalar.kind() {
        ScalarKind::Column(column) => Some((column, None)),
        ScalarKind::TypeCast(cast) => match cast.expr().kind() {
            ScalarKind::Column(column) => Some((column, Some(cast.target()))),
            ScalarKind::Function(_)
            | ScalarKind::Literal(_)
            | ScalarKind::Placeholder(_)
            | ScalarKind::Case(_)
            | ScalarKind::Operator(_)
            | ScalarKind::Subquery(_)
            | ScalarKind::Array(_)
            | ScalarKind::TypeCast(_) => None,
        },
        ScalarKind::Function(_)
        | ScalarKind::Literal(_)
        | ScalarKind::Placeholder(_)
        | ScalarKind::Case(_)
        | ScalarKind::Operator(_)
        | ScalarKind::Subquery(_)
        | ScalarKind::Array(_) => None,
    };
    let literal = |scalar: Option<Scalar<'t>>| match scalar?.kind() {
        ScalarKind::Literal(literal) => Some(Comparand::Literal(literal.value())),
        ScalarKind::Placeholder(placeholder) => Some(Comparand::Placeholder(placeholder.number())),
        ScalarKind::Column(_)
        | ScalarKind::Function(_)
        | ScalarKind::Case(_)
        | ScalarKind::Operator(_)
        | ScalarKind::Subquery(_)
        | ScalarKind::Array(_)
        | ScalarKind::TypeCast(_) => None,
    };
    let (column, target, op, value) = if let (Some(left), Some(value)) = (lleaf, literal(rleaf))
        && let Some((column, target)) = column_target(left)
    {
        (column, target, binary.op(), value)
    } else if let (Some(value), Some(right)) = (literal(lleaf), rleaf)
        && let Some((column, target)) = column_target(right)
    {
        (column, target, binary.op().op_flip()?, value)
    } else {
        return None;
    };
    let target = target.filter(|target| {
        !value.literal().is_some_and(|value| {
            integer_text_equality(bound.column_type_at(column.id()), target, op, value)
        })
    });
    Some((column, target, op, value))
}

/// Whether `integer_column::text op value` holds exactly when
/// `integer_column op value` does: an equality or inequality against the
/// spelling `::text` gives that integer. Text order (`'9' > '10'`) and any
/// other spelling (`'042'` is no integer's text) differ from the integer
/// comparison, and stay a cast.
fn integer_text_equality(
    base: Option<&Type>,
    target: &CastTarget,
    op: BinaryOp,
    value: &LiteralValue,
) -> bool {
    matches!(base, Some(&(Type::INT2 | Type::INT4 | Type::INT8)))
        && *target == CastTarget::Text
        && matches!(op, BinaryOp::Equal | BinaryOp::NotEqual)
        && matches!(value, LiteralValue::String(text)
            if text.parse::<i64>().is_ok_and(|n| n.to_string() == text.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::typed_compare::{ValueKind, typed_compare};

    fn other(name: &str) -> CastTarget {
        CastTarget::Other(EcoString::from(name))
    }

    /// The integer input rules: whitespace, sign, decimal, prefixed and
    /// underscored forms accepted; anything else and a value past the type's
    /// range rejected.
    #[test]
    fn test_cast_target_rejects_text_for_integers() {
        for accepted in [
            "42", " 42 ", "+7", "-7", "1_000", "0x1A", "0o17", "0b101", "\t9\n", "0x_1A", "0o_17",
            "-0b_101", "0X_1_a",
        ] {
            assert_eq!(
                cast_target_rejects_text(&CastTarget::Int4, accepted),
                None,
                "{accepted}"
            );
        }
        for rejected in [
            "abc", "", " ", "1.5", "1e3", "_1", "1_", "1__0", "0x", "4 2", "٤", "0x_", "0x__1A",
            "0x_1A_", "0b_2",
        ] {
            assert!(
                cast_target_rejects_text(&CastTarget::Int4, rejected).is_some(),
                "{rejected}"
            );
        }
        assert_eq!(integer_text_parse("0x_2A"), Some(42));
        assert_eq!(integer_text_parse("-0b_10_1010"), Some(-42));
        assert_eq!(
            cast_target_rejects_text(&CastTarget::Int4, "2147483647"),
            None
        );
        assert!(cast_target_rejects_text(&CastTarget::Int4, "2147483648").is_some());
        assert_eq!(
            cast_target_rejects_text(&CastTarget::Int4, "-2147483648"),
            None
        );
        assert!(cast_target_rejects_text(&CastTarget::Int4, "-2147483649").is_some());
        assert_eq!(cast_target_rejects_text(&other("int2"), "32767"), None);
        assert!(cast_target_rejects_text(&other("int2"), "32768").is_some());
        assert_eq!(
            cast_target_rejects_text(&CastTarget::Int8, "9223372036854775807"),
            None
        );
        assert!(cast_target_rejects_text(&CastTarget::Int8, "9223372036854775808").is_some());
        assert!(
            cast_target_rejects_text(
                &CastTarget::Int8,
                "99999999999999999999999999999999999999999"
            )
            .is_some()
        );
    }

    /// `target` accepts every text of `accepted` and rejects every one of
    /// `rejected`.
    fn input_rules_expect(target: &CastTarget, accepted: &[&str], rejected: &[&str]) {
        for text in accepted {
            assert_eq!(cast_target_rejects_text(target, text), None, "{text}");
        }
        for text in rejected {
            assert!(cast_target_rejects_text(target, text).is_some(), "{text}");
        }
    }

    #[test]
    fn test_cast_target_rejects_text_for_numeric() {
        input_rules_expect(
            &CastTarget::Numeric,
            &[
                "1.5",
                ".5",
                "5.",
                "-0.25",
                "1e5",
                "1.5E-3",
                "NaN",
                "-Infinity",
                "inf",
                " 7 ",
                "1_000.5",
            ],
            &["abc", "", "1.2.3", "1e", "e5", ".", "1,5", "1.5 x"],
        );
    }

    #[test]
    fn test_cast_target_rejects_text_for_bool() {
        input_rules_expect(
            &CastTarget::Bool,
            &["t", "TRUE", " yes ", "off", "0", "n"],
            &["abc", "", "2", "ja"],
        );
    }

    #[test]
    fn test_cast_target_rejects_text_for_uuid() {
        input_rules_expect(
            &other("uuid"),
            &[
                "11111111-1111-1111-1111-111111111111",
                "11111111111111111111111111111111",
                "{11111111-1111-1111-1111-111111111111}",
                "1111-1111-1111-1111-1111-1111-1111-1111",
                "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
            ],
            &[
                "ann",
                "",
                "11111111-1111-1111-1111-11111111111",
                "11111111-1111-1111-1111-1111111111111",
                "1111111-11111-1111-1111-111111111111",
                "11111111--1111-1111-1111-111111111111",
                "-11111111-1111-1111-1111-111111111111",
                "11111111-1111-1111-1111-111111111111-",
                "{11111111-1111-1111-1111-111111111111",
                " 11111111-1111-1111-1111-111111111111",
            ],
        );
    }

    /// Every type without an input rule here is left to origin.
    #[test]
    fn test_cast_target_rejects_text_leaves_other_types_to_origin() {
        for (target, text) in [
            (CastTarget::Text, "anything"),
            (CastTarget::Date, "not a date"),
            (other("numeric(10,2)"), "abc"),
            (other("timestamptz"), "abc"),
            (other("float8"), "abc"),
        ] {
            assert_eq!(
                cast_target_rejects_text(&target, text),
                None,
                "{target:?} {text}"
            );
        }
    }

    #[test]
    fn test_cast_target_from_canonical_text() {
        assert_eq!(cast_target_from_canonical("text"), CastTarget::Text);
    }

    #[test]
    fn test_cast_target_from_canonical_unknown_becomes_other() {
        let target = cast_target_from_canonical("numeric(10,2)");
        assert_eq!(target, CastTarget::Other(EcoString::from("numeric(10,2)")));
    }

    #[test]
    fn test_cast_target_deparse_roundtrip_text() {
        assert_eq!(cast_target_deparse(&CastTarget::Text), "text");
    }

    #[test]
    fn test_cast_target_deparse_roundtrip_other() {
        let raw = "varchar(100)";
        let target = cast_target_from_canonical(raw);
        assert_eq!(cast_target_deparse(&target), raw);
    }

    #[test]
    fn test_identity_text_cast_on_text_column() {
        assert!(cast_target_is_identity_on(&CastTarget::Text, &Type::TEXT));
    }

    #[test]
    fn test_identity_text_cast_on_varchar_column() {
        assert!(cast_target_is_identity_on(
            &CastTarget::Text,
            &Type::VARCHAR
        ));
    }

    /// An integer's `::text` compares as text, so it is no identity on its
    /// own; only an equality against the integer's own spelling is the
    /// integer comparison.
    #[test]
    fn test_integer_text_cast_is_identity_only_in_exact_equality() {
        let text = |s: &str| LiteralValue::String(s.into());
        for base in [Type::INT2, Type::INT4, Type::INT8] {
            assert!(!cast_target_is_identity_on(&CastTarget::Text, &base));
            let holds = |op, value: &LiteralValue| {
                integer_text_equality(Some(&base), &CastTarget::Text, op, value)
            };
            assert!(holds(BinaryOp::Equal, &text("42")));
            assert!(holds(BinaryOp::NotEqual, &text("-7")));
            assert!(!holds(BinaryOp::GreaterThan, &text("10")));
            assert!(!holds(BinaryOp::Equal, &text("042")));
            assert!(!holds(BinaryOp::Equal, &text("+42")));
            assert!(!holds(BinaryOp::Equal, &text(" 42")));
            assert!(!holds(BinaryOp::Equal, &LiteralValue::Integer(42)));
        }
        assert!(!integer_text_equality(
            Some(&Type::NUMERIC),
            &CastTarget::Text,
            BinaryOp::Equal,
            &text("42")
        ));
        assert!(!integer_text_equality(
            Some(&Type::INT4),
            &CastTarget::Int4,
            BinaryOp::Equal,
            &text("42")
        ));
    }

    #[test]
    fn test_identity_text_cast_on_numeric_column_rejected() {
        // Numeric wire-text formatting can differ from `::text` output
        // (trailing zeros, locale). Stays opaque until a later PR teaches it.
        assert!(!cast_target_is_identity_on(
            &CastTarget::Text,
            &Type::NUMERIC
        ));
    }

    #[test]
    fn test_identity_text_cast_on_float_column_rejected() {
        assert!(!cast_target_is_identity_on(
            &CastTarget::Text,
            &Type::FLOAT8
        ));
    }

    #[test]
    fn test_identity_other_target_always_rejected() {
        let target = CastTarget::Other(EcoString::from("numeric(10,2)"));
        assert!(!cast_target_is_identity_on(&target, &Type::TEXT));
        assert!(!cast_target_is_identity_on(&target, &Type::NUMERIC));
    }

    /// PGC-179: a bare `::numeric` is a named target, applied to text columns
    /// and compared as a numeric by the typed comparator; with a modifier it
    /// stays opaque.
    #[test]
    fn test_numeric_cast_target() {
        assert_eq!(cast_target_from_canonical("numeric"), CastTarget::Numeric);
        assert_eq!(cast_target_deparse(&CastTarget::Numeric), "numeric");
        for base in [&Type::TEXT, &Type::VARCHAR] {
            assert!(cast_target_is_coercion_supported(
                &CastTarget::Numeric,
                base
            ));
        }
        assert!(!cast_target_is_coercion_supported(
            &CastTarget::Numeric,
            &Type::INT4
        ));
        let compare = cast_target_compare(&CastTarget::Numeric).expect("numeric compares typed");
        assert_eq!(compare.kind(), ValueKind::Decimal);
        assert_eq!(cast_target_compare(&CastTarget::Text), None);

        let modified = cast_target_from_canonical("numeric(10,2)");
        assert!(!cast_target_is_coercion_supported(&modified, &Type::TEXT));
        assert_eq!(cast_target_compare(&modified), None);
    }

    /// An integer cast is compared as an integer by the typed comparator
    /// (PGC-653): its row text in any form the integer input accepts, against
    /// an integer, decimal or string literal. What the cast rejects on origin
    /// is told apart by `cast_target_rejects_text`.
    #[test]
    fn test_integer_cast_compares_typed() {
        for target in [CastTarget::Int4, CastTarget::Int8] {
            let compare = cast_target_compare(&target).expect("integer casts compare typed");
            assert_eq!(compare.kind(), ValueKind::Integer);
        }
        let compare = cast_target_compare(&CastTarget::Int4).expect("int4 compares typed");
        let holds = |row: &str, op, value: LiteralValue| typed_compare(compare, &value, row, op);
        for row in ["42", " 42 ", "+42", "0x2A", "4_2", "0b101010"] {
            assert_eq!(
                cast_target_rejects_text(&CastTarget::Int4, row),
                None,
                "{row:?}"
            );
            assert_eq!(
                holds(row, BinaryOp::Equal, LiteralValue::Integer(42)),
                Some(true),
                "{row:?}"
            );
        }
        assert_eq!(
            holds("42", BinaryOp::Equal, LiteralValue::Numeric("42.0".into())),
            Some(true)
        );
        assert_eq!(
            holds(
                "42",
                BinaryOp::GreaterThan,
                LiteralValue::Numeric("41.5".into())
            ),
            Some(true)
        );
        assert_eq!(
            holds("42", BinaryOp::Equal, LiteralValue::String(" 42".into())),
            Some(true)
        );
        for row in ["abc", "10.0", "3000000000", ""] {
            assert!(
                cast_target_rejects_text(&CastTarget::Int4, row).is_some(),
                "{row:?}"
            );
        }
    }

    /// A boolean cast is compared as a boolean by the typed comparator
    /// (PGC-659): its row text in any form the boolean input accepts, under
    /// equality and order (`false < true`).
    #[test]
    fn test_boolean_cast_compares_typed() {
        let compare = cast_target_compare(&CastTarget::Bool).expect("bool compares typed");
        assert_eq!(compare.kind(), ValueKind::Bool);
        let holds = |row: &str, op, value: LiteralValue| typed_compare(compare, &value, row, op);
        for row in ["true", "tru", " YES ", "on", "1"] {
            assert_eq!(cast_target_rejects_text(&CastTarget::Bool, row), None);
            assert_eq!(
                holds(row, BinaryOp::Equal, LiteralValue::Boolean(true)),
                Some(true),
                "{row:?}"
            );
            assert_eq!(
                holds(row, BinaryOp::GreaterThan, LiteralValue::Boolean(false)),
                Some(true),
                "{row:?}"
            );
        }
        assert_eq!(
            holds("of", BinaryOp::Equal, LiteralValue::String("no".into())),
            Some(true)
        );
        assert_eq!(
            holds("f", BinaryOp::GreaterThan, LiteralValue::Boolean(false)),
            Some(false)
        );
        assert!(cast_target_rejects_text(&CastTarget::Bool, "maybe").is_some());
    }

    // ---------------------------------------------------------------
    // PGC-178: int4 / int8 cast targets — canonical mapping, deparse,
    // self-identity, and the supported-cast gate.
    // ---------------------------------------------------------------

    #[test]
    fn test_cast_target_from_canonical_int4() {
        // pg_query canonicalizes INT / INTEGER / INT4 → "int4" before reaching us.
        assert_eq!(cast_target_from_canonical("int4"), CastTarget::Int4);
    }

    #[test]
    fn test_cast_target_from_canonical_int8() {
        assert_eq!(cast_target_from_canonical("int8"), CastTarget::Int8);
    }

    #[test]
    fn test_cast_target_deparse_roundtrip_int4_int8() {
        assert_eq!(cast_target_deparse(&CastTarget::Int4), "int4");
        assert_eq!(cast_target_deparse(&CastTarget::Int8), "int8");
    }

    #[test]
    fn test_identity_int4_self_cast() {
        assert!(cast_target_is_identity_on(&CastTarget::Int4, &Type::INT4));
    }

    #[test]
    fn test_identity_int8_self_cast() {
        assert!(cast_target_is_identity_on(&CastTarget::Int8, &Type::INT8));
    }

    #[test]
    fn test_identity_int4_on_int8_column_rejected() {
        // int8 → int4 narrows and can overflow; not identity even though
        // small int8 values would happen to round-trip.
        assert!(!cast_target_is_identity_on(&CastTarget::Int4, &Type::INT8));
    }

    #[test]
    fn test_identity_int4_on_text_column_rejected() {
        // text → int4 changes the value: it is compared as an integer, not
        // stripped.
        assert!(!cast_target_is_identity_on(&CastTarget::Int4, &Type::TEXT));
    }

    #[test]
    fn test_coercion_supported_int4_on_text_column() {
        assert!(cast_target_is_coercion_supported(
            &CastTarget::Int4,
            &Type::TEXT
        ));
    }

    #[test]
    fn test_coercion_supported_int8_on_varchar_column() {
        assert!(cast_target_is_coercion_supported(
            &CastTarget::Int8,
            &Type::VARCHAR
        ));
    }

    #[test]
    fn test_coercion_unsupported_int4_on_numeric_column() {
        assert!(!cast_target_is_coercion_supported(
            &CastTarget::Int4,
            &Type::NUMERIC
        ));
    }

    #[test]
    fn test_coercion_unsupported_text_target() {
        // ::text is stripped as an identity cast. The supported-cast gate
        // rejects it so the classifier doesn't route it twice.
        assert!(!cast_target_is_coercion_supported(
            &CastTarget::Text,
            &Type::TEXT
        ));
    }

    // ---------------------------------------------------------------
    // PGC-181: ::bool cast target — canonical mapping, deparse,
    // self-identity, the supported-cast gate, and text compared as a boolean.
    // ---------------------------------------------------------------

    #[test]
    fn test_cast_target_from_canonical_bool() {
        // pg_query canonicalizes both `bool` and `boolean` to "bool".
        assert_eq!(cast_target_from_canonical("bool"), CastTarget::Bool);
    }

    #[test]
    fn test_cast_target_deparse_roundtrip_bool() {
        assert_eq!(cast_target_deparse(&CastTarget::Bool), "bool");
    }

    #[test]
    fn test_identity_bool_self_cast() {
        assert!(cast_target_is_identity_on(&CastTarget::Bool, &Type::BOOL));
    }

    #[test]
    fn test_identity_bool_on_text_column_rejected() {
        // text→bool is not identity (text "t" → bool true, but text "true"
        // → bool true also — different bytes, same logical value).
        assert!(!cast_target_is_identity_on(&CastTarget::Bool, &Type::TEXT));
    }

    #[test]
    fn test_coercion_supported_bool_on_text_column() {
        assert!(cast_target_is_coercion_supported(
            &CastTarget::Bool,
            &Type::TEXT
        ));
    }

    #[test]
    fn test_coercion_supported_bool_on_varchar_column() {
        assert!(cast_target_is_coercion_supported(
            &CastTarget::Bool,
            &Type::VARCHAR
        ));
    }

    #[test]
    fn test_coercion_unsupported_bool_on_int_column() {
        // int→bool needs explicit `1/0` semantics; defer outside the wedge.
        assert!(!cast_target_is_coercion_supported(
            &CastTarget::Bool,
            &Type::INT4
        ));
    }

    /// Boolean text is read as `boolin` reads it: prefixes of the four
    /// words, `on`, `of` / `off`, a lone digit, in any case, whitespace
    /// around.
    #[test]
    fn test_bool_literal_parse_follows_boolean_input() {
        #[rustfmt::skip]
        let cases = [
            ("t", Some(true)), ("T", Some(true)), ("tr", Some(true)), ("tru", Some(true)),
            ("true", Some(true)), ("True", Some(true)), ("TRUE", Some(true)),
            ("y", Some(true)), ("ye", Some(true)), ("yes", Some(true)), ("YES", Some(true)),
            ("on", Some(true)), ("ON", Some(true)), ("1", Some(true)),
            ("f", Some(false)), ("F", Some(false)), ("fa", Some(false)), ("fals", Some(false)),
            ("false", Some(false)), ("FALSE", Some(false)),
            ("n", Some(false)), ("no", Some(false)), ("NO", Some(false)),
            ("of", Some(false)), ("off", Some(false)), ("OFF", Some(false)), ("0", Some(false)),
            ("  true  ", Some(true)), ("\tno\n", Some(false)),
            ("", None), ("   ", None), ("maybe", None), ("2", None), ("o", None),
            ("truex", None), ("trues", None), ("yess", None), ("offf", None), ("onn", None),
            ("10", None), ("01", None), ("tré", None),
        ];
        for (text, expected) in cases {
            assert_eq!(bool_literal_parse(text), expected, "{text:?}");
        }
    }

    // ---------------------------------------------------------------
    // PGC-180: ::date cast target — canonical mapping, deparse,
    // self-identity, and the cast from `timestamp`.
    //
    // `timestamptz::date` is intentionally not supported — it depends on
    // session TZ (tracked in PGC-187).
    // ---------------------------------------------------------------

    #[test]
    fn test_cast_target_from_canonical_date() {
        assert_eq!(cast_target_from_canonical("date"), CastTarget::Date);
    }

    #[test]
    fn test_cast_target_deparse_roundtrip_date() {
        assert_eq!(cast_target_deparse(&CastTarget::Date), "date");
    }

    #[test]
    fn test_identity_date_self_cast() {
        assert!(cast_target_is_identity_on(&CastTarget::Date, &Type::DATE));
    }

    #[test]
    fn test_identity_date_on_timestamp_rejected() {
        // timestamp → date narrows; not identity.
        assert!(!cast_target_is_identity_on(
            &CastTarget::Date,
            &Type::TIMESTAMP
        ));
    }

    #[test]
    fn test_coercion_supported_date_on_timestamp() {
        assert!(cast_target_is_coercion_supported(
            &CastTarget::Date,
            &Type::TIMESTAMP
        ));
    }

    #[test]
    fn test_coercion_unsupported_date_on_timestamptz() {
        // Deferred: needs session-TZ tracking (PGC-187).
        assert!(!cast_target_is_coercion_supported(
            &CastTarget::Date,
            &Type::TIMESTAMPTZ
        ));
    }

    /// A `timestamp`'s text cast to `date` is compared as a date by the
    /// typed comparator: the date part of the row's text, in the years
    /// before 1 AD and at the infinities too. A row past year 9999 is not
    /// read.
    #[test]
    fn test_date_cast_compares_typed() {
        let compare = cast_target_compare(&CastTarget::Date).expect("date compares typed");
        assert_eq!(compare.kind(), ValueKind::Date);
        let holds = |row: &str, op, value: &str| {
            typed_compare(compare, &LiteralValue::String(value.into()), row, op)
        };
        #[rustfmt::skip]
        let cases = [
            ("2024-01-15 23:45:00",        BinaryOp::Equal,       "2024-01-15", Some(true)),
            ("2024-01-15T09:00:00",        BinaryOp::Equal,       "2024-01-15", Some(true)),
            ("2024-01-15 23:45:00.123456", BinaryOp::Equal,       "2024-01-15", Some(true)),
            ("2024-01-15",                 BinaryOp::Equal,       "2024-01-15", Some(true)),
            ("2024-01-15 23:45:00",        BinaryOp::LessThan,    "2024-02-01", Some(true)),
            ("2024-03-01 00:00:00",        BinaryOp::LessThan,    "2024-02-01", Some(false)),
            ("0044-03-15 12:00:00 BC",     BinaryOp::LessThan,    "0010-01-01", Some(true)),
            ("0044-03-15 12:00:00 BC",     BinaryOp::Equal,       "0044-03-15", Some(false)),
            ("infinity",                   BinaryOp::GreaterThan, "2024-01-01", Some(true)),
            ("-infinity",                  BinaryOp::LessThan,    "2024-01-01", Some(true)),
            ("10000-01-01 00:00:00",       BinaryOp::GreaterThan, "2024-01-01", None),
            ("2024-01-15 23:45:00",        BinaryOp::Equal,       "2024-1-15",  None),
        ];
        for (row, op, value, expected) in cases {
            assert_eq!(holds(row, op, value), expected, "{row} {op:?} {value}");
            assert_eq!(cast_target_rejects_text(&CastTarget::Date, row), None);
        }
    }

    #[test]
    fn test_coercion_unsupported_date_on_text() {
        // Parsing arbitrary date text is bigger than the wedge intends to
        // handle; `::date` is read from `timestamp` columns only for now.
        assert!(!cast_target_is_coercion_supported(
            &CastTarget::Date,
            &Type::TEXT
        ));
    }
}
