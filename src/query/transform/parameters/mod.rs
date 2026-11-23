//! Decode extended-query Bind values for `$N` placeholders. The decoder pipeline forks on wire format: `text` for UTF-8 text
//! values (format=0), `binary` for the per-type wire formats (format=1).

mod binary;
mod placeholder;
mod replace;
mod row_count;
mod text;
mod text_array;
#[cfg(feature = "proxy")]
mod write_parameterize;

use super::AstTransformResult;
use crate::cache::QueryParameter;
use crate::query::ast::LiteralValue;

pub(crate) use placeholder::{literal_is_parameterizable, literal_placeholder_cast};
pub(crate) use replace::{
    literal_value_parameters_replace, literal_value_parameters_replace_declared,
};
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
