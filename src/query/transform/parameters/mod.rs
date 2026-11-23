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

/// Whether a literal becomes a bound parameter: every scalar form with a
/// value. A string, a boolean and a number bind as text; one with a type of
/// its own declares it on the placeholder ([`literal_placeholder_cast`]), so
/// no value is ever bound at a type taken from context that it does not
/// have. What stays inline in the shape SQL:
/// - `Array`: its elements are rendered into one array literal.
/// - `Null`/`NullWithCast` have no unambiguous bind type.
/// - `Parameter` is already a placeholder.
pub(crate) fn literal_is_parameterizable(literal: &LiteralValue) -> bool {
    match literal {
        LiteralValue::String(_)
        | LiteralValue::StringWithCast(_, _)
        | LiteralValue::Integer(_)
        | LiteralValue::Numeric(_)
        | LiteralValue::Float(_)
        | LiteralValue::Boolean(_) => true,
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
/// `numeric` (`int_col = 2.0`), and a typed string the type it is cast to
/// (`'2024-01-01'::date`, a float or `numeric` parameter; PGC-654, PGC-660).
pub(crate) fn literal_placeholder_cast(literal: &LiteralValue) -> Option<&str> {
    match literal {
        LiteralValue::Integer(value) => Some(integer_literal_type(*value)),
        LiteralValue::Numeric(_) => Some("numeric"),
        LiteralValue::StringWithCast(_, cast) => Some(cast.as_str()),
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
