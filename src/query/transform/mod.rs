mod constant_fold;
mod function_inline;
mod literal_canon;
mod parameters;
pub(crate) mod predicate_pushdown;
mod session_terms;
mod substitute;
#[cfg(feature = "proxy")]
mod term_eval;
mod term_fold;
mod values;

use error_set::error_set;
use rootcause::Report;

use crate::oid::TypeOid;
use crate::query::ast::ParameterNumber;

error_set! {
    AstTransformError := {
        MissingTable,
        #[display("Parameter index {index} out of bounds (have {count} parameters)")]
        ParameterOutOfBounds { index: usize, count: usize },
        #[display("Parameter {placeholder} has no bind value")]
        ParameterUnbound { placeholder: ParameterNumber },
        #[display("Invalid parameter placeholder: {placeholder}")]
        InvalidParameterPlaceholder { placeholder: String },
        #[display("Invalid UTF-8 in parameter value")]
        InvalidUtf8,
        #[display("Invalid parameter value: {message}")]
        InvalidParameterValue { message: String },
        #[display("Unsupported binary format for OID {oid}")]
        UnsupportedBinaryFormat { oid: TypeOid },
    }
}

/// Result type with location-tracking error reports for AST transform operations.
pub type AstTransformResult<T> = Result<T, Report<AstTransformError>>;

pub(crate) use constant_fold::literal_arithmetic_fold;
pub use function_inline::{
    FunctionBody, FunctionBodyError, FunctionInlineError, FunctionSource, Inlined, InlinedCall,
    TypeCasts, function_body_parse, query_tree_functions_inline,
};
pub use literal_canon::{LiteralCanonOutcome, query_literals_canonicalise};
pub(crate) use parameters::{
    bigint_text_parse, literal_is_parameterizable, literal_placeholder_cast,
    placeholder_row_count_literal,
};
#[cfg(feature = "proxy")]
pub(crate) use parameters::{
    delete_statement_parameterize, insert_statement_parameterize, placeholder_literal,
    update_statement_parameterize,
};
pub use predicate_pushdown::query_predicate_pushdown;
pub use session_terms::{
    CustomSettingValue, FoldedTerm, SessionTermContext, SessionTermError, query_tree_setting_names,
};
pub use substitute::{query_tree_parameters_replace, query_tree_parameters_replace_remapped};
#[cfg(feature = "proxy")]
pub(crate) use term_eval::{
    TermFoldError, query_tree_term_fragments_fold, query_tree_term_fragments_replace,
    query_tree_term_fragments_replace_remapped,
};
pub(crate) use term_fold::{
    query_tree_term_fragments, scalar_is_term_fragment, where_subquery_is_term_fragment,
};
pub use values::{
    BATCH_IDX_COLUMN, PgEvalTemplate, TableOccurrence, membership_batch_into,
    membership_unnest_into, membership_values_into, table_occurrence_at,
};
