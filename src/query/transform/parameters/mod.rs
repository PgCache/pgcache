//! Decode extended-query Bind values for `$N` placeholders. The decoder pipeline forks on wire format: `text` for UTF-8 text
//! values (format=0), `binary` for the per-type wire formats (format=1).

mod binary;
mod replace;
mod row_count;
mod text;
#[cfg(feature = "proxy")]
mod write_parameterize;

use super::AstTransformResult;
use crate::cache::QueryParameter;
use crate::query::ast::LiteralValue;

pub(crate) use replace::literal_value_parameters_replace;
pub(crate) use row_count::{bigint_text_parse, placeholder_row_count_literal};
#[cfg(feature = "proxy")]
pub(crate) use write_parameterize::{
    delete_statement_parameterize, insert_statement_parameterize, update_statement_parameterize,
};

fn parameter_to_literal(param: &QueryParameter) -> AstTransformResult<LiteralValue> {
    match &param.value {
        None => Ok(LiteralValue::Null),
        Some(bytes) => {
            if param.format == 0 {
                text::text_parameter_to_literal(bytes, param.oid)
            } else {
                binary::binary_parameter_to_literal(bytes, param.oid)
            }
        }
    }
}

/// Whether a literal becomes a bound parameter. Only the scalar forms whose
/// bind type PG can infer from context are parameterized, and those whose
/// placeholder carries its type ([`literal_placeholder_cast`]). Everything
/// else stays inline in the shape SQL:
/// - `StringWithCast`/`Array` carry an explicit `::cast` that disambiguates their
///   type; binding them as text would drop the cast and rely on context inference,
///   which is not always sound (e.g. `'2024-01-01'::date`, `'{1,2}'::int4[]`).
/// - `Null`/`NullWithCast` have no unambiguous bind type.
/// - `Parameter` is already a placeholder.
///
/// Keeping cast/array literals inline means two queries differing only in such a
/// literal get distinct shapes — accepted minor proliferation for those rarer
/// forms in exchange for never binding a value at the wrong type.
pub(crate) fn literal_is_parameterizable(literal: &LiteralValue) -> bool {
    match literal {
        LiteralValue::String(_)
        | LiteralValue::Integer(_)
        | LiteralValue::Numeric(_)
        | LiteralValue::Float(_)
        | LiteralValue::Boolean(_) => true,
        LiteralValue::StringWithCast(_, _) => literal_placeholder_cast(literal).is_some(),
        LiteralValue::Array(_, _)
        | LiteralValue::Null
        | LiteralValue::NullWithCast(_)
        | LiteralValue::Parameter(_)
        | LiteralValue::SessionTerm(_) => false,
    }
}

/// The type a literal's placeholder is declared with in shape SQL
/// (`$N::numeric`). An untyped placeholder takes its type from what it meets;
/// these literals have one of their own at origin, whatever they meet: an
/// integer is `int4` or `int8` by its size (`float4_col = 16777217` compares
/// as doubles, `int2_col < 100000` is no `int2`; PGC-658), a decimal is
/// `numeric` (`int_col = 2.0`), a float parameter the float type it was
/// bound as (PGC-654).
pub(crate) fn literal_placeholder_cast(literal: &LiteralValue) -> Option<&str> {
    match literal {
        LiteralValue::Integer(value) => Some(integer_literal_type(*value)),
        LiteralValue::Numeric(_) => Some("numeric"),
        LiteralValue::StringWithCast(_, cast) => {
            matches!(cast.as_str(), "float4" | "float8").then_some(cast.as_str())
        }
        LiteralValue::String(_)
        | LiteralValue::Float(_)
        | LiteralValue::Boolean(_)
        | LiteralValue::Array(_, _)
        | LiteralValue::Null
        | LiteralValue::NullWithCast(_)
        | LiteralValue::Parameter(_)
        | LiteralValue::SessionTerm(_) => None,
    }
}

/// The type origin gives an integer literal: `int4` when it fits one.
fn integer_literal_type(value: i64) -> &'static str {
    if i32::try_from(value).is_ok() {
        "int4"
    } else {
        "int8"
    }
}
