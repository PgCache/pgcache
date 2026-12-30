//! Type-aware comparison of a predicate literal against a row's wire text
//! (PGC-478, PGC-287 class 2).
//!
//! The CDC fast path decides membership in Rust by comparing the literal a
//! query was registered with against the text pgoutput renders for a row.
//! That text is one fixed shape per type once the replication session's
//! `DateStyle` output is ISO; the literal is whatever the client wrote. Both
//! sides are parsed by the column's type and compared as values, so
//! `'2024-01-15 10:00'` equals the wire `2024-01-15 10:00:00` and `'10.50'`
//! equals `10.5`. A literal the parser does not handle for the type makes the
//! predicate PgEval at classification ([`literal_locally_comparable`] is the
//! single gate the classifier asks), so evaluation never meets one.
//!
//! A `timestamptz` literal without an offset is left to PgEval: class 2's
//! canonicalisation rewrites one it can read into an instant with an explicit
//! offset before any literal reaches this module.

use std::cmp::Ordering;

use jiff::civil::{Date, DateTime, Time};
use jiff::tz::TimeZone;
use jiff::{SignedDuration, Timestamp, Zoned};
use ordered_float::NotNan;
use postgres_types::{Kind, Type};

use crate::catalog::{ColumnMetadata, TextOrder};
use crate::query::ast::{BinaryOp, Deparse, LiteralValue};
use crate::query::cast::{bool_literal_parse, uuid_canonical_text};
use crate::query::decimal::Decimal;
use crate::query::literal_settings::{DateOrder, LiteralSettings};

/// How a column's values compare, derived from its type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ValueKind {
    /// `int2`, `int4`, `int8`, `oid`: exact integers.
    Integer,
    /// `numeric`: exact decimal comparison of the text.
    Decimal,
    /// `float4`: a single, widened to a double to compare, as origin widens
    /// it against a number (PGC-652).
    Float4,
    /// `float8`: a double.
    Float8,
    Bool,
    Date,
    /// `timestamp` without time zone: a civil date-time.
    Timestamp,
    /// `timestamp with time zone`: an instant.
    TimestampTz,
    /// `text`, `varchar`, `name`: bytes, as far as the column's collation
    /// lets bytes decide ([`ColumnCompare`]).
    Text,
    /// `bpchar`: bytes with trailing spaces ignored, under the same limit.
    Bpchar,
    /// `uuid`: the value's digits, however the text spells them.
    Uuid,
    /// An enum: equality on the label only.
    Enum,
    /// Anything else: the cache database decides (PgEval).
    Unsupported,
}

impl ValueKind {
    pub fn of_type(ty: &Type) -> Self {
        if let Kind::Enum(_) = ty.kind() {
            return Self::Enum;
        }
        if let Kind::Domain(base) = ty.kind() {
            return Self::of_type(base);
        }
        match *ty {
            Type::INT2 | Type::INT4 | Type::INT8 | Type::OID => Self::Integer,
            Type::NUMERIC => Self::Decimal,
            Type::FLOAT4 => Self::Float4,
            Type::FLOAT8 => Self::Float8,
            Type::BOOL => Self::Bool,
            Type::DATE => Self::Date,
            Type::TIMESTAMP => Self::Timestamp,
            Type::TIMESTAMPTZ => Self::TimestampTz,
            Type::TEXT | Type::VARCHAR | Type::NAME => Self::Text,
            Type::BPCHAR => Self::Bpchar,
            Type::UUID => Self::Uuid,
            _ => Self::Unsupported,
        }
    }

    /// The kind a literal's cast names (`'…'::timestamptz`), from the
    /// canonical type name the converter stores on the literal.
    pub(crate) fn of_cast_name(name: &str) -> Self {
        match name {
            "int2" | "int4" | "int8" | "oid" => Self::Integer,
            "numeric" => Self::Decimal,
            "float4" => Self::Float4,
            "float8" => Self::Float8,
            "bool" => Self::Bool,
            "date" => Self::Date,
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::TimestampTz,
            "text" | "varchar" | "name" => Self::Text,
            "bpchar" => Self::Bpchar,
            "uuid" => Self::Uuid,
            _ => Self::Unsupported,
        }
    }

    fn is_float(self) -> bool {
        matches!(self, Self::Float4 | Self::Float8)
    }
}

/// A column as the comparator sees it: its type's kind, and for text what
/// bytes decide under its collation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ColumnCompare {
    kind: ValueKind,
    text_order: TextOrder,
}

impl ColumnCompare {
    pub fn new(ty: &Type, text_order: TextOrder) -> Self {
        Self {
            kind: ValueKind::of_type(ty),
            text_order,
        }
    }

    pub fn of_column(column: &ColumnMetadata) -> Self {
        Self::new(&column.data_type, column.collation.text_order)
    }

    pub fn kind(self) -> ValueKind {
        self.kind
    }

    /// The column's text order when its kind compares under a collation;
    /// `None` for every other kind.
    pub fn collated_text_order(self) -> Option<TextOrder> {
        matches!(self.kind, ValueKind::Text | ValueKind::Bpchar).then_some(self.text_order)
    }

    /// Whether `op` over this column is decided by comparing parsed values:
    /// an enum's labels and linguistically collated text only tell equal
    /// from unequal, and nondeterministically collated text not even that.
    pub(crate) fn op_decidable(self, op: BinaryOp) -> bool {
        let equality = matches!(op, BinaryOp::Equal | BinaryOp::NotEqual);
        match self.kind {
            ValueKind::Unsupported => false,
            ValueKind::Enum => equality,
            ValueKind::Text | ValueKind::Bpchar => match self.text_order {
                TextOrder::Bytes => true,
                TextOrder::Linguistic => equality,
                TextOrder::Nondeterministic => false,
            },
            ValueKind::Integer
            | ValueKind::Decimal
            | ValueKind::Float4
            | ValueKind::Float8
            | ValueKind::Bool
            | ValueKind::Date
            | ValueKind::Timestamp
            | ValueKind::TimestampTz
            | ValueKind::Uuid => true,
        }
    }
}

/// What a column's declaration does to a value assigned to it beyond
/// converting it to the column's type (PGC-662). A value the limit would
/// change is not worked out here, so nothing is decided about it.
#[cfg(feature = "proxy")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssignmentLimit {
    /// The converted value is stored as it is.
    None,
    /// `numeric(p,s)`: rounded to `s` fractional digits, or to whole digits
    /// under a negative `s`.
    Scale(i32),
    /// `varchar(n)`: spaces beyond `n` characters are dropped.
    Length(usize),
    /// `timestamp(p)` and `timestamptz(p)`: rounded to `p` fractional digits
    /// of a second, six when undeclared.
    SecondPrecision(u32),
    /// Not known: a domain's base type carries a modifier the column does
    /// not, `name` truncates, or the ranges were built without the column.
    Unknown,
}

#[cfg(feature = "proxy")]
impl AssignmentLimit {
    /// The bytes PostgreSQL adds to the length and the `numeric` precision
    /// and scale it packs into a modifier.
    const MODIFIER_HEADER: i32 = 4;
    const SECOND_DIGITS: u32 = 6;

    pub fn of_column(column: &ColumnMetadata) -> Self {
        let ty = &column.data_type;
        if let Kind::Domain(_) = ty.kind() {
            return match ValueKind::of_type(ty) {
                ValueKind::Decimal
                | ValueKind::Text
                | ValueKind::Timestamp
                | ValueKind::TimestampTz => Self::Unknown,
                ValueKind::Integer
                | ValueKind::Float4
                | ValueKind::Float8
                | ValueKind::Bool
                | ValueKind::Date
                | ValueKind::Bpchar
                | ValueKind::Uuid
                | ValueKind::Enum
                | ValueKind::Unsupported => Self::None,
            };
        }
        let modifier = column.type_modifier.get();
        match *ty {
            Type::NUMERIC => modifier.map_or(Self::None, |modifier| {
                // The scale is the low 11 bits, signed since PostgreSQL 15.
                Self::Scale((((modifier - Self::MODIFIER_HEADER) & 0x7ff) ^ 1024) - 1024)
            }),
            Type::VARCHAR => modifier.map_or(Self::None, |modifier| {
                usize::try_from(modifier - Self::MODIFIER_HEADER)
                    .map_or(Self::Unknown, Self::Length)
            }),
            Type::TIMESTAMP | Type::TIMESTAMPTZ => Self::SecondPrecision(
                modifier
                    .and_then(|modifier| u32::try_from(modifier).ok())
                    .map_or(Self::SECOND_DIGITS, |digits| {
                        digits.min(Self::SECOND_DIGITS)
                    }),
            ),
            Type::NAME => Self::Unknown,
            _ => Self::None,
        }
    }

    /// Whether the column stores `value` as it is.
    fn keeps(self, value: &TypedValue) -> bool {
        match (self, value) {
            (Self::None, _) => true,
            (Self::Unknown, _) => false,
            (Self::Scale(scale), TypedValue::Decimal(decimal)) => decimal.fits_scale(scale),
            (Self::Scale(scale), TypedValue::Integer(_)) => scale >= 0,
            (Self::Length(length), TypedValue::Text(text)) => text.chars().count() <= length,
            (Self::SecondPrecision(digits), TypedValue::Timestamp(civil)) => {
                subsecond_fits(civil.subsec_nanosecond(), digits)
            }
            (Self::SecondPrecision(digits), TypedValue::TimestampTz(instant)) => {
                subsecond_fits(instant.subsec_nanosecond(), digits)
            }
            // An infinity or NaN is stored as it is or rejected.
            (Self::Scale(_) | Self::Length(_) | Self::SecondPrecision(_), _) => true,
        }
    }
}

/// Whether `nanoseconds` of a second has no digit beyond `digits` fractional
/// ones.
#[cfg(feature = "proxy")]
fn subsecond_fits(nanoseconds: i32, digits: u32) -> bool {
    nanoseconds % 10_i32.pow(9_u32.saturating_sub(digits)) == 0
}

/// A literal parsed as the value it is in its column, in one form per
/// value: `'10.50'` and `10.5` in a `numeric` column are the same
/// `ColumnValue`, as are `'a '` and `'a'` in a `char(n)` one. Constraints and
/// ranges hold these, so they compare values and never spellings.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ColumnValue {
    column: ColumnCompare,
    value: TypedValue,
}

impl std::fmt::Debug for ColumnValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.value.fmt(f)
    }
}

impl ColumnValue {
    /// `literal` as a value of `column`; `None` when it does not parse as the
    /// column's kind, or bytes do not even decide equality there (an
    /// unsupported type, nondeterministically collated text).
    pub fn parse(column: ColumnCompare, literal: &LiteralValue) -> Option<Self> {
        if !column.op_decidable(BinaryOp::Equal) {
            return None;
        }
        let value = literal_parse(column.kind, literal)?.canonical(column.kind);
        Some(Self { column, value })
    }

    /// Whether the column's values order locally (not linguistically
    /// collated text, not an enum's labels).
    pub fn orders(&self) -> bool {
        self.column.op_decidable(BinaryOp::LessThan)
    }

    /// Whether this value equals `other`, a value of a column that compares
    /// the same way; `None` across columns that do not.
    pub fn value_eq(&self, other: &Self) -> Option<bool> {
        (self.column == other.column).then(|| self.value == other.value)
    }

    /// This value against `other` in their column's order; `None` when the
    /// column has no local order or the two columns compare differently.
    pub fn value_order(&self, other: &Self) -> Option<Ordering> {
        if self.column != other.column || !self.orders() {
            return None;
        }
        self.value.cmp_same_kind(&other.value)
    }

    /// `literal`, of unknown type, read as a value of this one's column:
    /// what a write's bare literal means against a read's typed value.
    pub fn literal_parse(&self, literal: &LiteralValue) -> Option<Self> {
        Self::parse(self.column, literal)
    }

    /// `literal` as the value this one's column stores when an INSERT
    /// assigns it, which a comparison's operand is not always (PGC-662): a
    /// `float4` column rounds a number to a single, where a comparison
    /// widens the column instead. `None` where the stored value is not
    /// worked out here: a fraction assigned to an integer column, and a
    /// value `limit` would change.
    #[cfg(feature = "proxy")]
    pub fn assigned_parse(&self, literal: &LiteralValue, limit: AssignmentLimit) -> Option<Self> {
        let column = self.column;
        if column.kind == ValueKind::Float4 {
            let value = float4_assigned_parse(literal)?;
            return Some(Self { column, value });
        }
        let parsed = Self::parse(column, literal)?;
        let rounded =
            column.kind == ValueKind::Integer && !matches!(parsed.value, TypedValue::Integer(_));
        (!rounded && limit.keeps(&parsed.value)).then_some(parsed)
    }

    /// `row_text op self` for a present (non-NULL) row value; `None` when
    /// the row's text does not parse or the column leaves `op` undecided.
    pub fn row_compare(&self, row_text: &str, op: BinaryOp) -> Option<bool> {
        if !self.column.op_decidable(op) {
            return None;
        }
        let row = text_parse(self.column.kind, row_text)?;
        ordering_op_holds(row.cmp_same_kind(&self.value)?, op)
    }

    /// A total order for canonicalization only: the kind's value order, also
    /// where the column itself has none (linguistic text sorts by bytes).
    pub fn canonical_order(&self, other: &Self) -> Ordering {
        self.value
            .cmp_same_kind(&other.value)
            .unwrap_or(Ordering::Equal)
    }

    /// The constraint-index key form ([`literal_index_key`]).
    pub fn index_key(&self) -> Option<LiteralValue> {
        self.value.clone().into_index_key()
    }
}

/// Whether `ordering` satisfies comparison `op`; `None` for any other operator.
fn ordering_op_holds(ordering: Ordering, op: BinaryOp) -> Option<bool> {
    Some(match op {
        BinaryOp::Equal => ordering == Ordering::Equal,
        BinaryOp::NotEqual => ordering != Ordering::Equal,
        BinaryOp::LessThan => ordering == Ordering::Less,
        BinaryOp::LessThanOrEqual => ordering != Ordering::Greater,
        BinaryOp::GreaterThan => ordering == Ordering::Greater,
        BinaryOp::GreaterThanOrEqual => ordering != Ordering::Less,
        BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::Like
        | BinaryOp::ILike
        | BinaryOp::NotLike
        | BinaryOp::NotILike
        | BinaryOp::RegexMatch
        | BinaryOp::RegexIMatch
        | BinaryOp::NotRegexMatch
        | BinaryOp::NotRegexIMatch
        | BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom => return None,
    })
}

/// A value parsed for comparison. `Ord` within one kind only.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum TypedValue {
    Integer(i128),
    Decimal(Decimal),
    /// A finite `float4` or `float8` value as a double, zero unsigned.
    Float(NotNan<f64>),
    Bool(bool),
    Date(Date),
    Timestamp(DateTime),
    TimestampTz(Timestamp),
    Text(String),
    /// `infinity` / `-infinity` of a date-time kind, `Infinity` / `-Infinity`
    /// of a numeric one: beyond every finite value.
    Infinite {
        negative: bool,
    },
    /// Numeric `NaN`: above everything, equal only to itself, as at origin.
    NaN,
}

impl TypedValue {
    /// The one form of this value in a column of `kind`, so equal values are
    /// equal structurally: a whole number is an integer in an integer column
    /// however it was spelled (`'7.0'`), and a decimal in a `numeric` one.
    fn canonical(self, kind: ValueKind) -> Self {
        match (kind, self) {
            (ValueKind::Integer, Self::Decimal(decimal)) => match decimal.to_integer() {
                Some(n) => Self::Integer(n),
                None => Self::Decimal(decimal),
            },
            (ValueKind::Decimal, Self::Integer(n)) => Self::Decimal(Decimal::from_int(n)),
            (_, value) => value,
        }
    }

    fn cmp_same_kind(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::NaN, Self::NaN) => return Some(Ordering::Equal),
            (Self::NaN, _) => return Some(Ordering::Greater),
            (_, Self::NaN) => return Some(Ordering::Less),
            (Self::Infinite { negative: a }, Self::Infinite { negative: b }) => {
                return Some(b.cmp(a));
            }
            (Self::Infinite { negative }, _) => {
                return Some(if *negative {
                    Ordering::Less
                } else {
                    Ordering::Greater
                });
            }
            (_, Self::Infinite { negative }) => {
                return Some(if *negative {
                    Ordering::Greater
                } else {
                    Ordering::Less
                });
            }
            _ => {}
        }
        Some(match (self, other) {
            (Self::Integer(a), Self::Integer(b)) => a.cmp(b),
            (Self::Decimal(a), Self::Decimal(b)) => a.cmp(b),
            // An integer column against a fractional literal (or the
            // reverse spelling) compares as numeric, as at origin.
            (Self::Integer(a), Self::Decimal(b)) => Decimal::from_int(*a).cmp(b),
            (Self::Decimal(a), Self::Integer(b)) => a.cmp(&Decimal::from_int(*b)),
            (Self::Float(a), Self::Float(b)) => a.cmp(b),
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Date(a), Self::Date(b)) => a.cmp(b),
            (Self::Timestamp(a), Self::Timestamp(b)) => a.cmp(b),
            (Self::TimestampTz(a), Self::TimestampTz(b)) => a.cmp(b),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            _ => return None,
        })
    }
}

/// `(negative, rest)` for an optional leading sign.
fn sign_split(text: &str) -> (bool, &str) {
    if let Some(rest) = text.strip_prefix('-') {
        (true, rest)
    } else {
        (false, text.strip_prefix('+').unwrap_or(text))
    }
}

fn digits_only(text: &str) -> bool {
    text.bytes().all(|b| b.is_ascii_digit())
}

/// Whether the classifier may keep `column op literal` local: the literal
/// parses as the column's kind, and the operator is one the kind, under the
/// column's collation, decides.
pub fn literal_locally_comparable(
    column: ColumnCompare,
    literal: &LiteralValue,
    op: BinaryOp,
) -> bool {
    if !column.op_decidable(op) {
        return false;
    }
    let kind = column.kind;
    match literal {
        // NULL and session terms never match a non-null row; the evaluator
        // decides them without parsing.
        LiteralValue::Null | LiteralValue::NullWithCast(_) | LiteralValue::SessionTerm(_) => true,
        LiteralValue::Array(..) => false,
        LiteralValue::String(_)
        | LiteralValue::StringWithCast(..)
        | LiteralValue::Integer(_)
        | LiteralValue::Numeric(_)
        | LiteralValue::Float(_)
        | LiteralValue::Boolean(_) => literal_parse(kind, literal).is_some(),
    }
}

/// Compare `literal` against a row's wire text for `column`. `None` when
/// either side does not parse as the column's kind, or the column's
/// collation leaves `op` undecided (the classifier keeps both off the local
/// path; other callers take the conservative side).
pub fn typed_compare(
    column: ColumnCompare,
    literal: &LiteralValue,
    row_text: &str,
    op: BinaryOp,
) -> Option<bool> {
    TypedLiteral::new(column, literal).row_compare(row_text, op)
}

/// A comparison's literal parsed once for its column's kind, so a predicate
/// evaluated per CDC row parses only the row's text ([`Self::row_compare`]).
#[derive(Debug, Clone)]
pub struct TypedLiteral {
    column: ColumnCompare,
    parsed: LiteralParse,
}

#[derive(Debug, Clone)]
enum LiteralParse {
    /// NULL or a session term: a present row value never matches it.
    Never,
    /// A literal the comparator cannot decide for the kind.
    Undecidable,
    Value(TypedValue),
}

impl TypedLiteral {
    pub fn new(column: ColumnCompare, literal: &LiteralValue) -> Self {
        let kind = column.kind;
        let parsed = match literal {
            LiteralValue::Null | LiteralValue::NullWithCast(_) | LiteralValue::SessionTerm(_) => {
                LiteralParse::Never
            }
            LiteralValue::Array(..) => LiteralParse::Undecidable,
            LiteralValue::String(_)
            | LiteralValue::StringWithCast(..)
            | LiteralValue::Integer(_)
            | LiteralValue::Numeric(_)
            | LiteralValue::Float(_)
            | LiteralValue::Boolean(_) => {
                literal_parse(kind, literal).map_or(LiteralParse::Undecidable, LiteralParse::Value)
            }
        };
        Self { column, parsed }
    }

    /// `row_text op literal` for a present (non-NULL) row value; `None` when
    /// the comparison is undecidable (the caller picks the conservative side).
    pub fn row_compare(&self, row_text: &str, op: BinaryOp) -> Option<bool> {
        let filter = match &self.parsed {
            LiteralParse::Never => return Some(false),
            LiteralParse::Undecidable => return None,
            LiteralParse::Value(value) => value,
        };
        if !self.column.op_decidable(op) {
            return None;
        }
        let row = text_parse(self.column.kind, row_text)?;
        ordering_op_holds(row.cmp_same_kind(filter)?, op)
    }
}

/// The index-key form of a literal for a column of `kind` (PGC-478):
/// integers and decimals as numbers, days and microseconds as `Float`, text
/// normalised, bools as `Boolean`. Numbers key as `ValueKey::Num` either way,
/// so a literal and a row's wire text that mean the same value share one
/// bucket. `None` when the literal does not parse as the kind.
pub fn literal_index_key(kind: ValueKind, literal: &LiteralValue) -> Option<LiteralValue> {
    literal_parse(kind, literal).and_then(TypedValue::into_index_key)
}

/// The index-key form of a row's wire text for a column of `kind`; the same
/// mapping as [`literal_index_key`], so the point probe lands in the entry's
/// bucket.
pub fn wire_text_index_key(kind: ValueKind, text: &str) -> Option<LiteralValue> {
    text_parse(kind, text).and_then(TypedValue::into_index_key)
}

impl TypedValue {
    /// Unix epoch as a civil date, the origin of the day count key.
    const EPOCH_DATE: Date = Date::constant(1970, 1, 1);

    fn into_index_key(self) -> Option<LiteralValue> {
        let float = |x: f64| NotNan::new(x).ok().map(LiteralValue::Float);
        match self {
            // Every number keys as `Float` so an entry's literal and a row's
            // text share one `ValueKey::Num` bucket whatever their spelling;
            // past 2^53 the key is approximate, which can only over-return.
            #[allow(clippy::cast_precision_loss)]
            Self::Integer(n) => float(n as f64),
            Self::Decimal(decimal) => float(decimal.to_f64()),
            Self::Float(value) => Some(LiteralValue::Float(value)),
            Self::Bool(b) => Some(LiteralValue::Boolean(b)),
            Self::Date(date) => float(f64::from(date.since(Self::EPOCH_DATE).ok()?.get_days())),
            #[allow(clippy::cast_precision_loss)]
            Self::Timestamp(civil) => {
                let micros = civil
                    .to_zoned(TimeZone::UTC)
                    .ok()?
                    .timestamp()
                    .as_microsecond();
                float(micros as f64)
            }
            #[allow(clippy::cast_precision_loss)]
            Self::TimestampTz(instant) => float(instant.as_microsecond() as f64),
            Self::Text(text) => Some(LiteralValue::String(text.into())),
            Self::Infinite { negative } => float(if negative {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            }),
            // Above every finite key, like the positive infinity it shares a
            // bucket with; the comparator tells them apart.
            Self::NaN => float(f64::INFINITY),
        }
    }
}

/// The out-of-range words PostgreSQL prints and accepts for `kind`.
fn special_parse(kind: ValueKind, text: &str) -> Option<TypedValue> {
    let word = text.trim().to_ascii_lowercase();
    match kind {
        ValueKind::Decimal | ValueKind::Float4 | ValueKind::Float8 => match word.as_str() {
            "nan" => Some(TypedValue::NaN),
            "infinity" | "+infinity" | "inf" | "+inf" => {
                Some(TypedValue::Infinite { negative: false })
            }
            "-infinity" | "-inf" => Some(TypedValue::Infinite { negative: true }),
            _ => None,
        },
        ValueKind::Date | ValueKind::Timestamp | ValueKind::TimestampTz => match word.as_str() {
            "infinity" | "+infinity" => Some(TypedValue::Infinite { negative: false }),
            "-infinity" => Some(TypedValue::Infinite { negative: true }),
            _ => None,
        },
        ValueKind::Integer
        | ValueKind::Bool
        | ValueKind::Text
        | ValueKind::Bpchar
        | ValueKind::Uuid
        | ValueKind::Enum
        | ValueKind::Unsupported => None,
    }
}

/// The canonical spelling of a date-time literal for a column of `kind`
/// under the session's settings: ISO date, ISO date-time, or an instant with
/// an explicit `+00` offset — unambiguous under any session. `None` when the
/// text is not a spelling this parser handles (a month name, `infinity`, a
/// zone-less `timestamptz` under an unknown zone), or `kind` is not a
/// date-time kind.
pub fn literal_canonical_text(
    kind: ValueKind,
    text: &str,
    settings: &LiteralSettings,
) -> Option<String> {
    if matches!(
        kind,
        ValueKind::Date | ValueKind::Timestamp | ValueKind::TimestampTz
    ) && let Some(TypedValue::Infinite { negative }) = special_parse(kind, text)
    {
        return Some(if negative { "-infinity" } else { "infinity" }.to_owned());
    }
    match kind {
        ValueKind::Date => {
            let (date, _, _) = datetime_split_ordered(text, settings.date_order)?;
            Some(date.to_string())
        }
        ValueKind::Timestamp => {
            let (date, time, _) = datetime_split_ordered(text, settings.date_order)?;
            let civil = civil_parse(date, time)?;
            Some(civil_text(civil))
        }
        ValueKind::TimestampTz => {
            let (date, time, offset) = datetime_split_ordered(text, settings.date_order)?;
            let civil = civil_parse(date, time)?;
            let instant = match offset {
                Some(offset) => civil
                    .to_zoned(TimeZone::fixed(offset_parse(offset)?))
                    .ok()?
                    .timestamp(),
                None => civil.to_zoned(settings.zone()?).ok()?.timestamp(),
            };
            Some(format!(
                "{}+00",
                civil_text(instant.to_zoned(TimeZone::UTC).datetime())
            ))
        }
        ValueKind::Integer
        | ValueKind::Decimal
        | ValueKind::Float4
        | ValueKind::Float8
        | ValueKind::Bool
        | ValueKind::Text
        | ValueKind::Bpchar
        | ValueKind::Uuid
        | ValueKind::Enum
        | ValueKind::Unsupported => None,
    }
}

/// `YYYY-MM-DD HH:MM:SS[.ffffff]` as PostgreSQL prints a `timestamp`.
fn civil_text(civil: DateTime) -> String {
    let base = format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        civil.year(),
        civil.month(),
        civil.day(),
        civil.hour(),
        civil.minute(),
        civil.second()
    );
    let micros = civil.subsec_nanosecond() / 1000;
    if micros == 0 {
        base
    } else {
        format!("{base}.{}", format!("{micros:06}").trim_end_matches('0'))
    }
}

/// Like [`datetime_split`], also accepting a numeric date in the session's
/// field order (`01/15/2024`, `15.01.2024`, `15-01-2024`); a four-digit first
/// field is year-first whatever the order, as in PostgreSQL. The date part
/// is returned normalised to `YYYY-MM-DD`.
fn datetime_split_ordered(
    text: &str,
    order: DateOrder,
) -> Option<(Date, Option<&str>, Option<&str>)> {
    if let Some((date, time, offset)) = datetime_split(text) {
        return Some((date.parse().ok()?, time, offset));
    }
    let text = text.trim();
    let (date_text, rest) = match text.find([' ', 'T']) {
        Some(i) => text.split_at_checked(i)?,
        None => (text, ""),
    };
    let date = numeric_date_parse(date_text, order)?;
    if rest.is_empty() {
        return Some((date, None, None));
    }
    let (time, offset) = time_offset_split(rest)?;
    Some((date, time, offset))
}

/// A numeric date in the session's field order; a four-digit first field is
/// year-first whatever the order, as in PostgreSQL.
fn numeric_date_parse(date_text: &str, order: DateOrder) -> Option<Date> {
    let parts: Vec<&str> = date_text.split(['/', '.', '-']).collect();
    let [a, b, c] = parts.as_slice() else {
        return None;
    };
    if !parts.iter().all(|p| !p.is_empty() && digits_only(p)) {
        return None;
    }
    let (year, month, day) = if a.len() == 4 {
        (a, b, c)
    } else {
        match order {
            DateOrder::MonthDayYear => (c, a, b),
            DateOrder::DayMonthYear => (c, b, a),
            DateOrder::YearMonthDay => (a, b, c),
        }
    };
    Date::new(
        year_field_parse(year)?,
        month.parse().ok()?,
        day.parse().ok()?,
    )
    .ok()
}

/// A numeric year field; two digits follow PostgreSQL's rule: below 70 is
/// 20xx, else 19xx.
fn year_field_parse(field: &str) -> Option<i16> {
    let year: i16 = field.parse().ok()?;
    Some(if field.len() > 2 {
        year
    } else if year < 70 {
        2000 + year
    } else {
        1900 + year
    })
}

/// Parse a predicate literal as `kind`. A typed literal (`'…'::type`) must
/// name the same kind as the column; a float column takes either float type.
fn literal_parse(kind: ValueKind, literal: &LiteralValue) -> Option<TypedValue> {
    if kind.is_float() {
        return float_literal_parse(kind, literal);
    }
    match literal {
        LiteralValue::String(s) => text_parse(kind, s),
        LiteralValue::StringWithCast(s, cast) => (ValueKind::of_cast_name(cast) == kind)
            .then(|| text_parse(kind, s))
            .flatten(),
        LiteralValue::Integer(_)
        | LiteralValue::Numeric(_)
        | LiteralValue::Float(_)
        | LiteralValue::Boolean(_) => bare_literal_parse(kind, literal),
        LiteralValue::Null
        | LiteralValue::NullWithCast(_)
        | LiteralValue::SessionTerm(_)
        | LiteralValue::Array(..) => None,
    }
}

/// A bare number or boolean only ever meets a numeric or boolean column at
/// origin; its text parses as that kind (an integer column against a
/// fractional literal compares as numeric, as at origin).
fn bare_literal_parse(kind: ValueKind, literal: &LiteralValue) -> Option<TypedValue> {
    let numeric_kind = matches!(kind, ValueKind::Integer | ValueKind::Decimal);
    match literal {
        LiteralValue::Integer(n) if numeric_kind => Some(TypedValue::Integer(i128::from(*n))),
        LiteralValue::Boolean(b) if kind == ValueKind::Bool => Some(TypedValue::Bool(*b)),
        LiteralValue::Numeric(text) => numeric_kind.then(|| text_parse(kind, text)).flatten(),
        LiteralValue::Integer(_) | LiteralValue::Float(_) | LiteralValue::Boolean(_) => {
            let text_kind = numeric_kind || kind == ValueKind::Bool;
            text_kind
                .then(|| literal_text_parse(kind, literal))
                .flatten()
        }
        LiteralValue::String(_)
        | LiteralValue::StringWithCast(..)
        | LiteralValue::Null
        | LiteralValue::NullWithCast(_)
        | LiteralValue::SessionTerm(_)
        | LiteralValue::Array(..) => None,
    }
}

fn literal_text_parse(kind: ValueKind, literal: &LiteralValue) -> Option<TypedValue> {
    let mut text = String::new();
    literal.deparse(&mut text);
    text_parse(kind, &text)
}

/// A literal as the double origin compares a float column of `kind` with
/// (PGC-652). A number is a `float8` whatever the column's width, so a
/// `float4` column is widened to meet it; an untyped string takes the
/// column's type; a float-typed string is read as its own type. `None` where
/// the conversion fails on origin.
fn float_literal_parse(kind: ValueKind, literal: &LiteralValue) -> Option<TypedValue> {
    match literal {
        LiteralValue::String(s) => text_parse(kind, s),
        LiteralValue::StringWithCast(s, cast) => {
            let cast_kind = ValueKind::of_cast_name(cast);
            cast_kind
                .is_float()
                .then(|| text_parse(cast_kind, s))
                .flatten()
        }
        #[allow(clippy::cast_precision_loss)]
        LiteralValue::Integer(n) => float_value(*n as f64),
        LiteralValue::Numeric(text) => Decimal::parse(text)?.to_float8().and_then(float_value),
        LiteralValue::Float(value) => float_value(value.into_inner()),
        LiteralValue::Boolean(_)
        | LiteralValue::Null
        | LiteralValue::NullWithCast(_)
        | LiteralValue::SessionTerm(_)
        | LiteralValue::Array(..) => None,
    }
}

/// A literal as the single a `float4` column stores, widened: a number is
/// converted from its own type to a single. `None` where the conversion
/// fails on origin.
#[cfg(feature = "proxy")]
fn float4_assigned_parse(literal: &LiteralValue) -> Option<TypedValue> {
    let single = match literal {
        LiteralValue::String(s) => return text_parse(ValueKind::Float4, s),
        LiteralValue::StringWithCast(s, cast) => match ValueKind::of_cast_name(cast) {
            ValueKind::Float4 => return text_parse(ValueKind::Float4, s),
            ValueKind::Float8 => match text_parse(ValueKind::Float8, s)? {
                TypedValue::Float(double) => double_to_single(double.into_inner())?,
                special @ (TypedValue::Infinite { .. } | TypedValue::NaN) => return Some(special),
                TypedValue::Integer(_)
                | TypedValue::Decimal(_)
                | TypedValue::Bool(_)
                | TypedValue::Date(_)
                | TypedValue::Timestamp(_)
                | TypedValue::TimestampTz(_)
                | TypedValue::Text(_) => return None,
            },
            ValueKind::Integer | ValueKind::Decimal => Decimal::parse(s)?.to_float4()?,
            ValueKind::Bool
            | ValueKind::Date
            | ValueKind::Timestamp
            | ValueKind::TimestampTz
            | ValueKind::Text
            | ValueKind::Bpchar
            | ValueKind::Uuid
            | ValueKind::Enum
            | ValueKind::Unsupported => return None,
        },
        #[allow(clippy::cast_precision_loss)]
        LiteralValue::Integer(n) => *n as f32,
        LiteralValue::Numeric(text) => Decimal::parse(text)?.to_float4()?,
        LiteralValue::Float(value) => double_to_single(value.into_inner())?,
        LiteralValue::Boolean(_)
        | LiteralValue::Null
        | LiteralValue::NullWithCast(_)
        | LiteralValue::SessionTerm(_)
        | LiteralValue::Array(..) => return None,
    };
    float_value(f64::from(single))
}

/// A double as the single origin's `float8` to `float4` cast gives. `None`
/// where that cast fails: beyond the range, or nonzero and rounding to zero.
#[cfg(feature = "proxy")]
fn double_to_single(value: f64) -> Option<f32> {
    #[allow(clippy::cast_possible_truncation)]
    let single = value as f32;
    (single.is_finite() && (single != 0.0 || value == 0.0)).then_some(single)
}

/// A finite double with zero unsigned, so `-0` and `0` are one value.
fn float_value(value: f64) -> Option<TypedValue> {
    value
        .is_finite()
        .then(|| NotNan::new(value + 0.0).ok())
        .flatten()
        .map(TypedValue::Float)
}

/// Float input text as a double: read as a single and widened for
/// `float4`. `None` for text that is no number or that the type cannot hold
/// (beyond its range, or nonzero and too small), which origin rejects.
fn float_text_parse(kind: ValueKind, text: &str) -> Option<TypedValue> {
    let trimmed = text.trim_matches(|c: char| c.is_ascii_whitespace() || c == '\x0b');
    let value = if kind == ValueKind::Float4 {
        f64::from(trimmed.parse::<f32>().ok()?)
    } else {
        trimmed.parse::<f64>().ok()?
    };
    let mantissa = trimmed.split(['e', 'E']).next().unwrap_or(trimmed);
    if value == 0.0 && mantissa.bytes().any(|b| matches!(b, b'1'..=b'9')) {
        return None;
    }
    float_value(value)
}

/// Parse text (a literal's or a row's) as `kind`.
fn text_parse(kind: ValueKind, text: &str) -> Option<TypedValue> {
    match kind {
        ValueKind::Integer => match text.trim().parse::<i128>() {
            Ok(n) => Some(TypedValue::Integer(n)),
            // `'10.0'` against an integer column compares as numeric.
            Err(_) => Decimal::parse(text).map(TypedValue::Decimal),
        },
        ValueKind::Decimal => {
            special_parse(kind, text).or_else(|| Decimal::parse(text).map(TypedValue::Decimal))
        }
        ValueKind::Float4 | ValueKind::Float8 => {
            special_parse(kind, text).or_else(|| float_text_parse(kind, text))
        }
        ValueKind::Bool => bool_literal_parse(text).map(TypedValue::Bool),
        ValueKind::Date => {
            special_parse(kind, text).or_else(|| date_parse(text).map(TypedValue::Date))
        }
        ValueKind::Timestamp => {
            special_parse(kind, text).or_else(|| timestamp_parse(text).map(TypedValue::Timestamp))
        }
        ValueKind::TimestampTz => special_parse(kind, text)
            .or_else(|| timestamptz_parse(text).map(TypedValue::TimestampTz)),
        ValueKind::Text => Some(TypedValue::Text(text.to_owned())),
        ValueKind::Bpchar => Some(TypedValue::Text(text.trim_end_matches(' ').to_owned())),
        ValueKind::Uuid => uuid_canonical_text(text).map(TypedValue::Text),
        ValueKind::Enum => Some(TypedValue::Text(text.to_owned())),
        ValueKind::Unsupported => None,
    }
}

/// Split ISO-shaped date-time text into `(date, time, offset)` parts:
/// `YYYY-MM-DD[{ |T}HH:MM[:SS[.ffffff]]][±HH[:MM[:SS]] | Z]`. Anything else
/// (`BC`, `infinity`, month names, day-first orders) is `None`.
fn datetime_split(text: &str) -> Option<(&str, Option<&str>, Option<&str>)> {
    let text = text.trim();
    let (date, rest) = text.split_at_checked(10)?;
    if !date_shape_ok(date) {
        return None;
    }
    if rest.is_empty() {
        return Some((date, None, None));
    }
    let (time, offset) = time_offset_split(rest)?;
    Some((date, time, offset))
}

/// The `{ |T}[HH:MM[:SS[.ffffff]]][±HH[:MM[:SS]] | Z]` tail after a date as
/// `(time, offset)`; `None` for any other shape, a bare separator included.
fn time_offset_split(rest: &str) -> Option<(Option<&str>, Option<&str>)> {
    let rest = rest.strip_prefix([' ', 'T'])?;
    let (time, offset) = match rest.find(['+', '-', 'Z', 'z']) {
        Some(i) => {
            let (time, offset) = rest.split_at_checked(i)?;
            (time, Some(offset))
        }
        None => (rest, None),
    };
    let time = time.trim_end();
    if time.is_empty() && offset.is_none() {
        return None;
    }
    Some(((!time.is_empty()).then_some(time), offset))
}

fn date_shape_ok(date: &str) -> bool {
    let Ok([y0, y1, y2, y3, dash1, m0, m1, dash2, d0, d1]) = <[u8; 10]>::try_from(date.as_bytes())
    else {
        return false;
    };
    dash1 == b'-'
        && dash2 == b'-'
        && [y0, y1, y2, y3, m0, m1, d0, d1]
            .iter()
            .all(u8::is_ascii_digit)
}

/// PostgreSQL prints a year before 1 AD with a ` BC` suffix, after any
/// offset; 1 BC is year 0.
fn bc_strip(text: &str) -> (&str, bool) {
    let trimmed = text.trim_end();
    match trimmed
        .strip_suffix(" BC")
        .or_else(|| trimmed.strip_suffix(" bc"))
    {
        Some(rest) => (rest, true),
        None => (text, false),
    }
}

fn date_bc_adjust(date: Date, bc: bool) -> Option<Date> {
    if !bc {
        return Some(date);
    }
    Date::new(1 - date.year(), date.month(), date.day()).ok()
}

fn date_parse(text: &str) -> Option<Date> {
    let (text, bc) = bc_strip(text);
    let (date, _, _) = datetime_split(text)?;
    date_part_parse(date, bc)
}

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

/// `HH:MM[:SS[.fraction]]` as microseconds since midnight, within the range
/// PostgreSQL's time input takes: second 60 and hour 24 are the next minute
/// and the next day, and nothing reaches past the end of the day.
fn time_parse(time: &str) -> Option<i64> {
    let (clock, fraction) = match time.find('.') {
        Some(dot) => time.split_at_checked(dot)?,
        None => (time, ""),
    };
    let mut fields = clock.split(':');
    let hour = two_digits_parse(fields.next()?)?;
    let minute = two_digits_parse(fields.next()?)?;
    let second = fields.next().map(two_digits_parse);
    if fields.next().is_some() {
        return None;
    }
    let (second, fraction) = match (second, fraction) {
        (None, "") => (0, 0),
        (Some(second), "") => (second?, 0),
        (Some(second), fraction) => (second?, fraction_micros(fraction)?),
        // `MM:SS.fraction` at origin, which this does not read.
        (None, _) => return None,
    };
    if hour > 24 || minute > 59 || second > 60 {
        return None;
    }
    let micros = i64::from((hour * 60 + minute) * 60 + second) * MICROS_PER_SECOND + fraction;
    (micros <= MICROS_PER_DAY).then_some(micros)
}

/// `.digits` of a second in microseconds as PostgreSQL's time input rounds
/// it, `rint(strtod(fraction) * 1e6)`: the double decides a tie, which goes
/// to the even microsecond, and the result can be a whole second.
fn fraction_micros(fraction: &str) -> Option<i64> {
    let digits = fraction.strip_prefix('.')?;
    if digits.is_empty() || !digits_only(digits) {
        return None;
    }
    let seconds: f64 = fraction.parse().ok()?;
    // Within 0..=1_000_000: `seconds` is in 0..=1.
    #[allow(clippy::cast_possible_truncation)]
    Some((seconds * 1e6).round_ties_even() as i64)
}

/// `time` of day on `date`, midnight without one; a time that reaches the
/// end of its day is in the next.
fn civil_parse(date: Date, time: Option<&str>) -> Option<DateTime> {
    let midnight = date.to_datetime(Time::midnight());
    let Some(time) = time else {
        return Some(midnight);
    };
    midnight
        .checked_add(SignedDuration::from_micros(time_parse(time)?))
        .ok()
}

/// The date of ISO-shaped text's date part, in the year `bc` puts it in.
fn date_part_parse(date: &str, bc: bool) -> Option<Date> {
    date_bc_adjust(date.parse().ok()?, bc)
}

fn timestamp_parse(text: &str) -> Option<DateTime> {
    // An offset on a `timestamp without time zone` input is ignored, as
    // PostgreSQL ignores it.
    let (text, bc) = bc_strip(text);
    let (date, time, _) = datetime_split(text)?;
    civil_parse(date_part_parse(date, bc)?, time)
}

/// A `timestamptz`: an instant, so the text needs an offset or `Z`; without
/// one it is a civil time in some session's zone, which this module does not
/// know (see the module doc).
fn timestamptz_parse(text: &str) -> Option<Timestamp> {
    let (text, bc) = bc_strip(text);
    let (date, time, offset) = datetime_split(text)?;
    let civil = civil_parse(date_part_parse(date, bc)?, time)?;
    let offset = offset_parse(offset?)?;
    civil
        .to_zoned(TimeZone::fixed(offset))
        .ok()
        .map(|z: Zoned| z.timestamp())
}

/// `Z`, `±HH`, `±HHMM`, `±HH:MM`, `±HH:MM:SS` as a fixed offset.
fn offset_parse(text: &str) -> Option<jiff::tz::Offset> {
    if matches!(text, "Z" | "z") {
        return Some(jiff::tz::Offset::UTC);
    }
    let (sign, rest) = match sign_split(text) {
        (true, rest) => (-1i32, rest),
        (false, rest) if rest.len() < text.len() => (1i32, rest),
        (false, _) => return None,
    };
    let parts: Vec<&str> = match (rest.contains(':'), rest.len()) {
        (true, _) => rest.split(':').collect(),
        (false, 2) => vec![rest],
        (false, 4) => {
            let (hours, minutes) = rest.split_at_checked(2)?;
            vec![hours, minutes]
        }
        (false, _) => return None,
    };
    if parts.len() > 3 {
        return None;
    }
    let mut seconds = 0i32;
    for (part, scale) in parts.iter().zip([3600, 60, 1]) {
        seconds += two_digits_parse(part)? * scale;
    }
    jiff::tz::Offset::from_seconds(sign * seconds).ok()
}

fn two_digits_parse(part: &str) -> Option<i32> {
    (part.len() == 2 && digits_only(part))
        .then(|| part.parse().ok())
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "proxy")]
    use crate::catalog::{ColumnCollation, ColumnPosition, TypeModifier};
    #[cfg(feature = "proxy")]
    use crate::oid::TypeOid;
    use crate::query::ast::BinaryOp::{Equal, GreaterThan, LessThan, NotEqual};
    use crate::query::ast::SessionTerm;

    /// The pre-parsed literal decides exactly as the one-shot comparator for
    /// every literal shape, including the undecidable and never-matching ones.
    #[test]
    fn test_typed_literal_matches_one_shot_compare() {
        let cases: &[(Type, LiteralValue, &str, BinaryOp)] = &[
            (Type::INT4, LiteralValue::Integer(10), "10", Equal),
            (Type::INT4, LiteralValue::String("10.0".into()), "10", Equal),
            (Type::NUMERIC, LiteralValue::Integer(10), "10.50", LessThan),
            (
                Type::NUMERIC,
                LiteralValue::Float(NotNan::new(1.5).expect("finite")),
                "1.50",
                Equal,
            ),
            (Type::BOOL, LiteralValue::Boolean(true), "t", Equal),
            (Type::BOOL, LiteralValue::Integer(1), "t", Equal),
            (
                Type::TIMESTAMP,
                LiteralValue::String("2024-01-15 10:00".into()),
                "2024-01-15 10:00:00",
                Equal,
            ),
            (
                Type::TEXT,
                LiteralValue::String("b".into()),
                "a",
                GreaterThan,
            ),
            (Type::TEXT, LiteralValue::Integer(1), "1", Equal),
            (Type::INT4, LiteralValue::Null, "1", Equal),
            (
                Type::INT4,
                LiteralValue::SessionTerm(SessionTerm::CurrentUser),
                "1",
                NotEqual,
            ),
            (Type::INT4, LiteralValue::String("abc".into()), "1", Equal),
            (Type::INT4, LiteralValue::Integer(1), "1", BinaryOp::Like),
        ];
        for (ty, literal, row, op) in cases {
            assert_eq!(
                TypedLiteral::new(bytes(ty), literal).row_compare(row, *op),
                typed_compare(bytes(ty), literal, row, *op),
                "{ty:?} {literal:?} {row} {op:?}"
            );
        }
    }

    /// A column of `ty` under a byte-ordered collation.
    fn bytes(ty: &Type) -> ColumnCompare {
        ColumnCompare::new(ty, TextOrder::Bytes)
    }

    fn text(s: &str) -> LiteralValue {
        LiteralValue::String(s.into())
    }

    fn cmp(ty: &Type, literal: LiteralValue, row: &str, op: BinaryOp) -> Option<bool> {
        typed_compare(bytes(ty), &literal, row, op)
    }

    #[test]
    fn test_integer_column_parses_numeric_spellings() {
        assert_eq!(cmp(&Type::INT4, text("0042"), "42", Equal), Some(true));
        assert_eq!(
            cmp(&Type::INT8, LiteralValue::Integer(9), "10", GreaterThan),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::INT8, LiteralValue::Integer(9), "10", LessThan),
            Some(false)
        );
        assert_eq!(cmp(&Type::INT4, text("10.0"), "10", Equal), Some(true));
        assert_eq!(cmp(&Type::INT4, text("abc"), "10", Equal), None);
        assert!(!literal_locally_comparable(
            bytes(&Type::INT4),
            &text("abc"),
            Equal
        ));
    }

    #[test]
    fn test_decimal_is_exact() {
        assert_eq!(
            cmp(&Type::NUMERIC, text("10.50"), "10.5", Equal),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::NUMERIC, text("9.5"), "10", GreaterThan),
            Some(true)
        );
        assert_eq!(cmp(&Type::INT4, text("9.5"), "10", GreaterThan), Some(true));
        assert_eq!(cmp(&Type::FLOAT8, text("1e3"), "1000", Equal), Some(true));
        assert_eq!(
            cmp(
                &Type::NUMERIC,
                text("12345678901234567890.10"),
                "12345678901234567890.1",
                Equal
            ),
            Some(true)
        );
        assert_eq!(
            cmp(
                &Type::NUMERIC,
                text("12345678901234567890.1"),
                "12345678901234567890.2",
                Equal
            ),
            Some(false)
        );
        assert_eq!(cmp(&Type::NUMERIC, text("-0.0"), "0", Equal), Some(true));
        assert_eq!(cmp(&Type::NUMERIC, text("-1"), "-2", LessThan), Some(true));
    }

    /// A decimal literal compares at its exact value in a numeric or
    /// integer column, however far past a double's precision (PGC-185).
    #[test]
    fn test_decimal_literal_is_exact_in_a_numeric_column() {
        let numeric = |text: &str| LiteralValue::Numeric(text.into());
        let exact = numeric("0.10000000000000000001");
        assert_eq!(
            cmp(&Type::NUMERIC, exact.clone(), "0.1", Equal),
            Some(false)
        );
        assert_eq!(
            cmp(&Type::NUMERIC, exact, "0.10000000000000000001", Equal),
            Some(true)
        );
        assert_eq!(
            cmp(
                &Type::NUMERIC,
                numeric("12345678901234567890"),
                "12345678901234567000",
                Equal
            ),
            Some(false)
        );
        assert_eq!(
            cmp(&Type::NUMERIC, numeric("1.50"), "1.5", Equal),
            Some(true)
        );
        assert_eq!(cmp(&Type::INT4, numeric("2.0"), "2", Equal), Some(true));
        assert_eq!(
            cmp(&Type::INT4, numeric("1.5"), "2", GreaterThan),
            Some(true)
        );
        assert_eq!(cmp(&Type::BOOL, numeric("1.0"), "t", Equal), None);
        assert_eq!(cmp(&Type::TEXT, numeric("1.0"), "1.0", Equal), None);
    }

    /// In a `float8` column a literal is the double origin converts it to,
    /// so one that differs from a row only past a double's precision matches.
    #[test]
    fn test_literal_rounds_to_a_double_in_a_float8_column() {
        let numeric = |text: &str| LiteralValue::Numeric(text.into());
        let ty = &Type::FLOAT8;
        assert_eq!(
            cmp(ty, numeric("0.10000000000000000001"), "0.1", Equal),
            Some(true)
        );
        assert_eq!(
            cmp(ty, text("0.10000000000000000001"), "0.1", Equal),
            Some(true)
        );
        assert_eq!(cmp(ty, numeric("0.2"), "0.1", LessThan), Some(true));
        assert_eq!(cmp(ty, numeric("1_000.5"), "1000.5", Equal), Some(true));
        assert_eq!(cmp(ty, text("0"), "-0", Equal), Some(true));
        assert_eq!(
            cmp(
                ty,
                LiteralValue::Integer(9_007_199_254_740_993),
                "9007199254740992",
                Equal
            ),
            Some(true)
        );
        // Beyond the double range, or too small for one, the conversion
        // raises on origin.
        assert_eq!(cmp(ty, numeric("1e400"), "1", LessThan), None);
        assert_eq!(cmp(ty, numeric("1e-400"), "1", LessThan), None);
        assert_eq!(cmp(ty, text("1e-400"), "1", LessThan), None);
    }

    /// A `float4` column is widened to meet a number, a `float8` literal or
    /// a `float8` cast, and compared as a single against an untyped string
    /// or a `float4` cast (PGC-652). The stored `0.1` is the double
    /// `0.10000000149011612`.
    #[test]
    fn test_float4_column_widens_to_meet_a_double() {
        let numeric = |text: &str| LiteralValue::Numeric(text.into());
        let cast = |text: &str, ty: &str| LiteralValue::StringWithCast(text.into(), ty.into());
        let ty = &Type::FLOAT4;
        #[rustfmt::skip]
        let cases = [
            (numeric("0.1"),                          GreaterThan, true),
            (numeric("0.1"),                          Equal,       false),
            (numeric("0.10000000149011612"),          Equal,       true),
            (cast("0.1", "float8"),                   Equal,       false),
            (cast("0.1", "float8"),                   GreaterThan, true),
            (text("0.1"),                             Equal,       true),
            (cast("0.1", "float4"),                   Equal,       true),
            (LiteralValue::Float(NotNan::new(0.1).expect("finite")), GreaterThan, true),
        ];
        for (literal, op, expected) in cases {
            assert_eq!(
                cmp(ty, literal.clone(), "0.1", op),
                Some(expected),
                "0.1 {op:?} {literal:?}"
            );
        }
        // An integer past a single's precision is a double, which the
        // widened column does not reach.
        assert_eq!(
            cmp(
                ty,
                LiteralValue::Integer(16_777_217),
                "1.6777216e+07",
                Equal
            ),
            Some(false)
        );
        assert_eq!(
            cmp(ty, text("16777217"), "1.6777216e+07", Equal),
            Some(true)
        );
        // A `float4` literal against a `float8` column is the widened single.
        assert_eq!(
            cmp(&Type::FLOAT8, cast("0.1", "float4"), "0.1", Equal),
            Some(false)
        );
        assert_eq!(
            cmp(
                &Type::FLOAT8,
                cast("0.1", "float4"),
                "0.10000000149011612",
                Equal
            ),
            Some(true)
        );
        // Beyond a single's range the string does not convert on origin.
        assert_eq!(cmp(ty, text("1e39"), "0.1", LessThan), None);
        assert_eq!(cmp(ty, numeric("1e39"), "0.1", LessThan), Some(true));
    }

    /// A float column's index key is the double the comparator compares, so
    /// a literal and the row text it equals share a bucket.
    #[test]
    fn test_float_index_key_is_the_compared_double() {
        let key = |x: f64| Some(LiteralValue::Float(NotNan::new(x).expect("finite")));
        assert_eq!(
            wire_text_index_key(ValueKind::Float4, "0.1"),
            key(f64::from(0.1_f32))
        );
        assert_eq!(wire_text_index_key(ValueKind::Float8, "0.1"), key(0.1));
        assert_eq!(
            literal_index_key(ValueKind::Float4, &text("0.1")),
            key(f64::from(0.1_f32))
        );
        assert_eq!(
            literal_index_key(ValueKind::Float4, &LiteralValue::Numeric("0.1".into())),
            key(0.1)
        );
    }

    /// An inserted value is the one the column stores (PGC-662): a `float4`
    /// column rounds a number to a single, where a comparison reads the
    /// number as a double; a fraction an integer column would round is left
    /// undecided.
    #[cfg(feature = "proxy")]
    #[test]
    fn test_assigned_value_is_what_the_column_stores() {
        let column = |ty: &Type| {
            ColumnValue::parse(ColumnCompare::new(ty, TextOrder::Bytes), &text("1"))
                .expect("a value of the column")
        };
        let numeric = |s: &str| LiteralValue::Numeric(s.into());
        let cast = |s: &str, ty: &str| LiteralValue::StringWithCast(s.into(), ty.into());

        let single = column(&Type::FLOAT4);
        let stored = single.assigned_parse(&text("0.1"), AssignmentLimit::None);
        assert!(stored.is_some());
        for literal in [
            numeric("0.1"),
            cast("0.1", "float8"),
            cast("0.1", "numeric"),
            cast("0.1", "float4"),
        ] {
            assert_eq!(
                single.assigned_parse(&literal, AssignmentLimit::None),
                stored,
                "{literal:?}"
            );
        }
        assert_ne!(single.literal_parse(&numeric("0.1")), stored);
        assert_eq!(
            single.assigned_parse(&LiteralValue::Integer(16_777_217), AssignmentLimit::None),
            single.assigned_parse(&text("16777216"), AssignmentLimit::None)
        );
        assert_eq!(
            single.assigned_parse(&numeric("1e39"), AssignmentLimit::None),
            None
        );
        assert_eq!(
            single.assigned_parse(&cast("1e-50", "float8"), AssignmentLimit::None),
            None
        );

        let integer = column(&Type::INT4);
        assert_eq!(
            integer.assigned_parse(&numeric("2.0"), AssignmentLimit::None),
            integer.assigned_parse(&LiteralValue::Integer(2), AssignmentLimit::None)
        );
        assert_eq!(
            integer.assigned_parse(&numeric("2.5"), AssignmentLimit::None),
            None
        );

        let double = column(&Type::FLOAT8);
        assert_eq!(
            double.assigned_parse(&numeric("0.1"), AssignmentLimit::None),
            double.literal_parse(&numeric("0.1"))
        );
    }

    /// A declared scale, length or precision leaves a value it would change
    /// undecided, and a value within it stored as written (PGC-662).
    #[cfg(feature = "proxy")]
    #[test]
    fn test_assignment_limit_leaves_a_changed_value_undecided() {
        let column = |ty: Type, modifier: i32| ColumnMetadata {
            name: "c".into(),
            position: ColumnPosition::from_raw(1),
            type_oid: TypeOid::from_type(&ty),
            type_name: ty.name().into(),
            cache_type_name: ty.name().into(),
            data_type: ty,
            type_modifier: TypeModifier::from_raw(modifier),
            is_primary_key: false,
            collation: ColumnCollation::BYTES,
        };
        // `numeric(p,s)` packs `(p << 16 | s) + 4`, `varchar(n)` is `n + 4`.
        let numeric_10_2 = (10 << 16 | 2) + 4;
        let numeric_5_minus_2 = (5 << 16 | (-2 & 0x7ff)) + 4;
        // (column, its limit, a value stored as written, a value it changes)
        let cases = [
            (
                column(Type::NUMERIC, numeric_10_2),
                AssignmentLimit::Scale(2),
                "19.99",
                Some("1.005"),
            ),
            (
                column(Type::NUMERIC, numeric_5_minus_2),
                AssignmentLimit::Scale(-2),
                "1200",
                Some("1234"),
            ),
            (
                column(Type::NUMERIC, -1),
                AssignmentLimit::None,
                "1.005",
                None,
            ),
            (
                column(Type::VARCHAR, 3 + 4),
                AssignmentLimit::Length(3),
                "abc",
                Some("ab   "),
            ),
            (column(Type::TEXT, -1), AssignmentLimit::None, "ab   ", None),
            (
                column(Type::TIMESTAMP, 0),
                AssignmentLimit::SecondPrecision(0),
                "2024-01-01 00:00:01",
                Some("2024-01-01 00:00:00.6"),
            ),
            (
                column(Type::TIMESTAMP, -1),
                AssignmentLimit::SecondPrecision(6),
                "2024-01-01 00:00:00.123456",
                None,
            ),
            (
                column(Type::TIMESTAMPTZ, 3),
                AssignmentLimit::SecondPrecision(3),
                "2024-01-01 00:00:00.123+00",
                Some("2024-01-01 00:00:00.1234+00"),
            ),
            (
                column(Type::NAME, -1),
                AssignmentLimit::Unknown,
                "",
                Some("pg_class"),
            ),
        ];
        for (metadata, limit, kept, changed) in cases {
            let name = metadata.data_type.name().to_owned();
            assert_eq!(AssignmentLimit::of_column(&metadata), limit, "{name}");
            let read = ColumnValue::parse(ColumnCompare::of_column(&metadata), &text(kept))
                .expect("a value of the column");
            if limit != AssignmentLimit::Unknown {
                assert_eq!(
                    read.assigned_parse(&text(kept), limit),
                    Some(read.clone()),
                    "{name} {kept}"
                );
            }
            if let Some(changed) = changed {
                assert_eq!(
                    read.assigned_parse(&text(changed), limit),
                    None,
                    "{name} {changed}"
                );
            }
        }
        // Digits past the sixth are rounded on input, before any limit: the
        // column stores the rounded value.
        let timestamp = ColumnCompare::of_column(&column(Type::TIMESTAMP, -1));
        let stored = ColumnValue::parse(timestamp, &text("2024-01-01 00:00:00.123457"))
            .expect("a value of the column");
        assert_eq!(
            stored.assigned_parse(
                &text("2024-01-01 00:00:00.1234567"),
                AssignmentLimit::SecondPrecision(6)
            ),
            Some(stored)
        );
    }

    #[test]
    fn test_date_and_timestamp_spellings_compare_as_values() {
        assert_eq!(
            cmp(&Type::DATE, text("2024-01-15"), "2024-01-15", Equal),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::DATE, text("2024-01-15 10:00"), "2024-01-15", Equal),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::DATE, text("01/15/2024"), "2024-01-15", Equal),
            None
        );
        assert_eq!(
            cmp(
                &Type::TIMESTAMP,
                text("2024-01-15 10:00"),
                "2024-01-15 10:00:00",
                Equal
            ),
            Some(true)
        );
        assert_eq!(
            cmp(
                &Type::TIMESTAMP,
                text("2024-01-15T10:00:00.5"),
                "2024-01-15 10:00:00.5",
                Equal
            ),
            Some(true)
        );
        assert_eq!(
            cmp(
                &Type::TIMESTAMP,
                text("2024-01-15"),
                "2024-01-15 00:00:00",
                Equal
            ),
            Some(true)
        );
        assert_eq!(
            cmp(
                &Type::TIMESTAMP,
                text("2024-01-16"),
                "2024-01-15 23:59:59",
                GreaterThan
            ),
            Some(false)
        );
        assert_eq!(
            cmp(
                &Type::TIMESTAMP,
                text("Jan 15 2024"),
                "2024-01-15 00:00:00",
                Equal
            ),
            None
        );
    }

    #[test]
    fn test_timestamptz_compares_instants_across_offsets() {
        assert_eq!(
            cmp(
                &Type::TIMESTAMPTZ,
                text("2024-01-15 10:00:00+00"),
                "2024-01-15 05:00:00-05",
                Equal
            ),
            Some(true)
        );
        assert_eq!(
            cmp(
                &Type::TIMESTAMPTZ,
                text("2024-01-15T10:00Z"),
                "2024-01-15 15:30:00+05:30",
                Equal
            ),
            Some(true)
        );
        assert_eq!(
            cmp(
                &Type::TIMESTAMPTZ,
                text("2024-01-15 10:00:00+0530"),
                "2024-01-15 04:30:00+00",
                Equal
            ),
            Some(true)
        );
        // Zone-less literal: not an instant without the session zone, which
        // canonicalisation supplies before a literal reaches here.
        assert_eq!(
            cmp(
                &Type::TIMESTAMPTZ,
                text("2024-01-15 10:00"),
                "2024-01-15 10:00:00+00",
                Equal
            ),
            None
        );
        assert!(!literal_locally_comparable(
            bytes(&Type::TIMESTAMPTZ),
            &text("2024-01-15"),
            Equal
        ));
        // Canonicalised under Asia/Tokyo, the same literal is an instant.
        assert_eq!(
            cmp(
                &Type::TIMESTAMPTZ,
                text("2024-01-15 01:00:00+00"),
                "2024-01-15 01:00:00+00",
                Equal
            ),
            Some(true)
        );
    }

    #[test]
    fn test_typed_literal_must_match_the_column_kind() {
        let ts =
            LiteralValue::StringWithCast("2024-01-15 10:00:00+00".into(), "timestamptz".into());
        assert_eq!(
            cmp(
                &Type::TIMESTAMPTZ,
                ts.clone(),
                "2024-01-15 10:00:00+00",
                Equal
            ),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::TIMESTAMP, ts, "2024-01-15 10:00:00", Equal),
            None
        );
        // A float-typed literal makes a numeric column compare as doubles.
        let float = LiteralValue::StringWithCast("0.1".into(), "float8".into());
        assert_eq!(cmp(&Type::NUMERIC, float.clone(), "0.1", Equal), None);
        assert_eq!(cmp(&Type::FLOAT8, float, "0.1", Equal), Some(true));
    }

    #[test]
    fn test_text_family_rules() {
        assert_eq!(cmp(&Type::TEXT, text("abc"), "abc", Equal), Some(true));
        assert_eq!(
            cmp(&Type::TEXT, text("abc"), "abd", GreaterThan),
            Some(true)
        );
        assert_eq!(cmp(&Type::BPCHAR, text("abc"), "abc  ", Equal), Some(true));
        assert_eq!(
            cmp(
                &Type::UUID,
                text("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"),
                "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
                Equal
            ),
            Some(true)
        );
        assert_eq!(cmp(&Type::BOOL, text("yes"), "t", Equal), Some(true));
        assert_eq!(
            cmp(&Type::BOOL, LiteralValue::Integer(0), "f", Equal),
            Some(true)
        );
    }

    #[test]
    fn test_canonical_text_under_settings() {
        let mdy = LiteralSettings::from_texts("Asia/Tokyo", "ISO, MDY", "postgres", "Default");
        let dmy = LiteralSettings::from_texts("UTC", "ISO, DMY", "postgres", "Default");
        let canon = |kind, text: &str, s: &LiteralSettings| literal_canonical_text(kind, text, s);
        assert_eq!(
            canon(ValueKind::Date, "01/02/2024", &mdy).as_deref(),
            Some("2024-01-02")
        );
        assert_eq!(
            canon(ValueKind::Date, "01/02/2024", &dmy).as_deref(),
            Some("2024-02-01")
        );
        assert_eq!(
            canon(ValueKind::Date, "2024-01-02", &dmy).as_deref(),
            Some("2024-01-02")
        );
        assert_eq!(
            canon(ValueKind::Date, "2024/01/02", &dmy).as_deref(),
            Some("2024-01-02")
        );
        assert_eq!(canon(ValueKind::Date, "Jan 2 2024", &mdy), None);
        assert_eq!(
            canon(ValueKind::Timestamp, "2024-01-02 10:00", &mdy).as_deref(),
            Some("2024-01-02 10:00:00")
        );
        assert_eq!(
            canon(ValueKind::Timestamp, "2024-01-02T10:00:00.250", &mdy).as_deref(),
            Some("2024-01-02 10:00:00.25")
        );
        // Zone-less timestamptz: the session zone decides the instant.
        assert_eq!(
            canon(ValueKind::TimestampTz, "2024-01-02 10:00", &mdy).as_deref(),
            Some("2024-01-02 01:00:00+00")
        );
        assert_eq!(
            canon(ValueKind::TimestampTz, "2024-01-02 10:00+05:30", &dmy).as_deref(),
            Some("2024-01-02 04:30:00+00")
        );
        let unknown =
            LiteralSettings::from_texts("Nowhere/Land", "ISO, MDY", "postgres", "Default");
        assert_eq!(
            canon(ValueKind::TimestampTz, "2024-01-02 10:00", &unknown),
            None
        );
        assert_eq!(
            canon(ValueKind::TimestampTz, "2024-01-02 10:00Z", &unknown).as_deref(),
            Some("2024-01-02 10:00:00+00")
        );
        assert_eq!(canon(ValueKind::Integer, "1", &mdy), None);
    }

    /// A time of day is read as origin reads it (observed on PostgreSQL
    /// 18): digits past the sixth round as a double does, a tie to the even
    /// microsecond; second 60 and hour 24 are the next minute and day; and
    /// each carries into the date. The canonical text is what origin prints
    /// for the literal, and a row printed that way equals it.
    #[test]
    fn test_time_of_day_rounds_and_carries_as_origin() {
        let settings = LiteralSettings::default();
        #[rustfmt::skip]
        let cases = [
            ("2024-01-01 00:00:00.1234567",                       "2024-01-01 00:00:00.123457"),
            ("2024-01-01 12:00:00.1234565",                       "2024-01-01 12:00:00.123456"),
            ("2024-01-01 12:00:00.1234575",                       "2024-01-01 12:00:00.123458"),
            ("2024-01-01 12:00:00.12345650000000000000000000001", "2024-01-01 12:00:00.123456"),
            ("2024-01-01 12:00:00.0000005",                       "2024-01-01 12:00:00"),
            ("2024-01-01 12:00:00.0000015",                       "2024-01-01 12:00:00.000002"),
            ("2024-01-01 12:00:00.0000025",                       "2024-01-01 12:00:00.000002"),
            ("2024-01-01 00:00:00.9999995",                       "2024-01-01 00:00:01"),
            ("2024-01-01 12:00:59.9999995",                       "2024-01-01 12:01:00"),
            ("2024-01-01 23:59:59.9999999",                       "2024-01-02 00:00:00"),
            ("2024-02-29 23:59:59.9999996",                       "2024-03-01 00:00:00"),
            ("2024-12-31 23:59:59.9999999",                       "2025-01-01 00:00:00"),
            ("2024-01-01 12:00:60",                               "2024-01-01 12:01:00"),
            ("2024-01-01 12:00:60.5",                             "2024-01-01 12:01:00.5"),
            ("2024-01-01 23:59:60",                               "2024-01-02 00:00:00"),
            ("2024-01-01 24:00:00",                               "2024-01-02 00:00:00"),
            ("2024-01-01 24:00:00.0000001",                       "2024-01-02 00:00:00"),
        ];
        for (literal, origin) in cases {
            assert_eq!(
                literal_canonical_text(ValueKind::Timestamp, literal, &settings).as_deref(),
                Some(origin),
                "{literal}"
            );
            assert_eq!(
                cmp(&Type::TIMESTAMP, text(literal), origin, Equal),
                Some(true),
                "{literal}"
            );
            assert_eq!(
                literal_index_key(ValueKind::Timestamp, &text(literal)),
                wire_text_index_key(ValueKind::Timestamp, origin),
                "{literal}"
            );
        }
    }

    /// A time origin rejects, or reads in a way this parser does not follow
    /// (`MM:SS.fraction`, one-digit fields, an exponent), is not read at
    /// all, and neither is one whose carry leaves the supported years.
    #[test]
    fn test_time_of_day_beyond_the_parser_is_unread() {
        let settings = LiteralSettings::default();
        for literal in [
            "2024-01-01 23:59:60.5",
            "2024-01-01 24:00:00.0000009",
            "2024-01-01 24:00:01",
            "2024-01-01 25:00:00",
            "2024-01-01 12:00:61",
            "2024-01-01 12:60:00",
            "2024-01-01 12:00:00,5",
            "2024-01-01 12:00:00.",
            "2024-01-01 12:00:00.5e0",
            "2024-01-01 12:00.5",
            "2024-01-01 1:2:3",
            "2024-01-01 12:00:00:00",
            "9999-12-31 23:59:59.9999999",
        ] {
            assert_eq!(
                literal_canonical_text(ValueKind::Timestamp, literal, &settings),
                None,
                "{literal}"
            );
            assert_eq!(
                cmp(
                    &Type::TIMESTAMP,
                    text(literal),
                    "2024-01-01 12:00:00",
                    Equal
                ),
                None,
                "{literal}"
            );
        }
    }

    /// An instant rounds before its offset applies, and orders against a
    /// row by the rounded value: the row a nanosecond literal equals at
    /// origin is not above it.
    #[test]
    fn test_timestamptz_literal_rounds_to_microseconds() {
        let settings = LiteralSettings::default();
        #[rustfmt::skip]
        let cases = [
            ("2024-01-01T00:00:00.123456789Z",    "2024-01-01 00:00:00.123457+00"),
            ("2024-01-01 12:00:00.9999999+05:30", "2024-01-01 06:30:01+00"),
            ("2024-01-01 23:59:60-08",            "2024-01-02 08:00:00+00"),
        ];
        for (literal, origin) in cases {
            assert_eq!(
                literal_canonical_text(ValueKind::TimestampTz, literal, &settings).as_deref(),
                Some(origin),
                "{literal}"
            );
            assert_eq!(
                cmp(&Type::TIMESTAMPTZ, text(literal), origin, Equal),
                Some(true),
                "{literal}"
            );
            assert_eq!(
                cmp(&Type::TIMESTAMPTZ, text(literal), origin, GreaterThan),
                Some(false),
                "{literal}"
            );
        }
    }

    /// A BC date's carry runs forward in its own year: the end of 44 BC is
    /// the start of 43 BC, and the end of 1 BC the start of 1 AD.
    #[test]
    fn test_bc_time_of_day_carries_forward() {
        #[rustfmt::skip]
        let cases = [
            ("0044-12-31 24:00:00 BC", "0043-01-01 00:00:00 BC"),
            ("0001-12-31 23:59:60 BC", "0001-01-01 00:00:00"),
        ];
        for (literal, origin) in cases {
            assert_eq!(
                cmp(&Type::TIMESTAMP, text(literal), origin, Equal),
                Some(true),
                "{literal}"
            );
        }
    }

    /// Linguistically collated text tells equal from unequal by bytes and
    /// leaves order to the collation; `'a' < 'B'` there, `'a' > 'B'` in bytes.
    #[test]
    fn test_linguistic_text_decides_equality_only() {
        for ty in [Type::TEXT, Type::VARCHAR, Type::BPCHAR] {
            let column = ColumnCompare::new(&ty, TextOrder::Linguistic);
            assert_eq!(typed_compare(column, &text("B"), "a", Equal), Some(false));
            assert_eq!(typed_compare(column, &text("B"), "B", Equal), Some(true));
            assert_eq!(typed_compare(column, &text("B"), "a", NotEqual), Some(true));
            assert!(literal_locally_comparable(column, &text("B"), Equal));
            for op in [
                LessThan,
                GreaterThan,
                BinaryOp::LessThanOrEqual,
                BinaryOp::GreaterThanOrEqual,
            ] {
                assert_eq!(
                    typed_compare(column, &text("B"), "a", op),
                    None,
                    "{ty} {op:?}"
                );
                assert!(!literal_locally_comparable(column, &text("B"), op));
            }
        }
    }

    /// Under a nondeterministic collation unequal bytes can be equal, so
    /// nothing about a present value is decided locally.
    #[test]
    fn test_nondeterministic_text_decides_nothing() {
        let column = ColumnCompare::new(&Type::TEXT, TextOrder::Nondeterministic);
        for op in [Equal, NotEqual, LessThan, GreaterThan] {
            assert_eq!(typed_compare(column, &text("a"), "A", op), None, "{op:?}");
            assert!(!literal_locally_comparable(column, &text("a"), op));
        }
        assert_eq!(
            typed_compare(column, &LiteralValue::Null, "A", Equal),
            Some(false),
            "a present value never equals NULL"
        );
    }

    /// Every spelling origin accepts for a uuid (observed on PostgreSQL 18)
    /// is the value a row prints: it equals that row, orders as it, and
    /// keys as it. A spelling origin rejects is not read.
    #[test]
    fn test_uuid_spellings_are_one_value() {
        const ROW: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        const ROW_ABOVE: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12";
        for literal in [
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
            "a0eebc999c0b4ef8bb6d6bb9bd380a11",
            "{a0eebc999c0b4ef8bb6d6bb9bd380a11}",
            "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
        ] {
            assert_eq!(
                cmp(&Type::UUID, text(literal), ROW, Equal),
                Some(true),
                "{literal}"
            );
            assert_eq!(
                cmp(&Type::UUID, text(literal), ROW_ABOVE, GreaterThan),
                Some(true),
                "{literal}"
            );
            assert_eq!(
                cmp(&Type::UUID, text(literal), ROW_ABOVE, Equal),
                Some(false),
                "{literal}"
            );
            assert_eq!(
                literal_index_key(ValueKind::Uuid, &text(literal)),
                wire_text_index_key(ValueKind::Uuid, ROW),
                "{literal}"
            );
        }
        for literal in [
            " a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11 ",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
            "a0e-ebc999c0b4ef8bb6d6bb9bd380a11",
            "a0eebc99--9c0b4ef8bb6d6bb9bd380a11",
            "-a0eebc999c0b4ef8bb6d6bb9bd380a11",
            "a0eebc999c0b4ef8bb6d6bb9bd380a11-",
            "a0eebc999c0b4ef8bb6d6bb9bd380a1",
            "a0eebc999c0b4ef8bb6d6bb9bd380a111",
            "g0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "",
        ] {
            assert_eq!(
                cmp(&Type::UUID, text(literal), ROW, Equal),
                None,
                "{literal}"
            );
            assert!(
                !literal_locally_comparable(bytes(&Type::UUID), &text(literal), Equal),
                "{literal}"
            );
        }
    }

    /// Only text kinds read the collation: a uuid or a number orders the
    /// same whatever the column's text order says.
    #[test]
    fn test_text_order_only_limits_text_kinds() {
        let int = ColumnCompare::new(&Type::INT4, TextOrder::Nondeterministic);
        assert_eq!(typed_compare(int, &text("5"), "4", LessThan), Some(true));
        let uuid = ColumnCompare::new(&Type::UUID, TextOrder::Linguistic);
        assert!(literal_locally_comparable(
            uuid,
            &text("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
            LessThan
        ));
        assert_eq!(int.collated_text_order(), None);
        let name = ColumnCompare::new(&Type::TEXT, TextOrder::Bytes);
        assert_eq!(name.collated_text_order(), Some(TextOrder::Bytes));
        assert_eq!(
            typed_compare(name, &LiteralValue::String("B".into()), "a", GreaterThan),
            Some(true)
        );
    }

    #[test]
    fn test_unsupported_types_and_null_literals() {
        assert!(!literal_locally_comparable(
            bytes(&Type::JSONB),
            &text("{}"),
            Equal
        ));
        assert_eq!(cmp(&Type::JSONB, text("{}"), "{}", Equal), None);
        assert_eq!(
            cmp(&Type::INT4, LiteralValue::Null, "1", Equal),
            Some(false)
        );
        assert!(literal_locally_comparable(
            bytes(&Type::INT4),
            &LiteralValue::Null,
            Equal
        ));
        assert_eq!(
            cmp(
                &Type::INT4,
                LiteralValue::SessionTerm(SessionTerm::CurrentUser),
                "1",
                Equal
            ),
            Some(false)
        );
        assert_eq!(cmp(&Type::TEXT, text("a"), "b", NotEqual), Some(true));
    }

    /// Row text beyond the ISO shapes that the typed parsers must still
    /// order: the infinities, `NaN`, and BC dates. `None` here drops a row
    /// from a cached result it belongs to.
    #[test]
    fn test_infinite_nan_and_bc_row_text_compare() {
        let bound = text("2024-06-01 00:00+00");
        assert_eq!(
            cmp(&Type::TIMESTAMPTZ, bound.clone(), "infinity", GreaterThan),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::TIMESTAMPTZ, bound.clone(), "-infinity", LessThan),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::TIMESTAMPTZ, bound.clone(), "-infinity", GreaterThan),
            Some(false)
        );
        assert_eq!(
            cmp(
                &Type::TIMESTAMP,
                text("2024-06-01"),
                "infinity",
                GreaterThan
            ),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::DATE, text("infinity"), "infinity", Equal),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::DATE, text("2024-06-01"), "0100-01-01 BC", LessThan),
            Some(true)
        );
        assert_eq!(
            cmp(
                &Type::TIMESTAMPTZ,
                bound,
                "0100-01-01 00:00:00+00 BC",
                LessThan
            ),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::NUMERIC, text("5"), "NaN", GreaterThan),
            Some(true)
        );
        assert_eq!(cmp(&Type::NUMERIC, text("NaN"), "NaN", Equal), Some(true));
        assert_eq!(
            cmp(&Type::NUMERIC, text("5"), "Infinity", GreaterThan),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::NUMERIC, text("Infinity"), "NaN", GreaterThan),
            Some(true)
        );
        assert_eq!(
            cmp(&Type::FLOAT8, text("5"), "-Infinity", LessThan),
            Some(true)
        );
        assert!(wire_text_index_key(ValueKind::TimestampTz, "infinity").is_some());
        assert!(wire_text_index_key(ValueKind::Decimal, "NaN").is_some());
        assert_eq!(
            literal_canonical_text(ValueKind::Date, "Infinity", &LiteralSettings::default())
                .as_deref(),
            Some("infinity")
        );
    }

    /// A two-digit year follows PostgreSQL's rule: below 70 is 20xx, else 19xx.
    #[test]
    fn test_two_digit_year_expands_as_postgres() {
        let mdy = LiteralSettings::default();
        let ymd = LiteralSettings::from_texts("UTC", "ISO, YMD", "postgres", "Default");
        let canon =
            |text: &str, s: &LiteralSettings| literal_canonical_text(ValueKind::Date, text, s);
        assert_eq!(canon("01/02/24", &mdy).as_deref(), Some("2024-01-02"));
        assert_eq!(canon("01/02/70", &mdy).as_deref(), Some("1970-01-02"));
        assert_eq!(canon("24/01/02", &ymd).as_deref(), Some("2024-01-02"));
    }
}
