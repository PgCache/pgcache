//! Function names the catalog judges without a `pg_proc` row: the parser's
//! own call forms and the stable builtins a cached SELECT list may call.

use crate::query::ast::SQL_FORM_FUNCTIONS;

/// Whether a call's schema names PostgreSQL's own functions: unqualified
/// (`pg_catalog` is searched first) or `pg_catalog` itself.
pub fn schema_is_builtin(schema: Option<&str>) -> bool {
    schema.is_none_or(|schema| schema == "pg_catalog")
}

/// Whether `name` is a form the parser spells as a function call without a
/// `pg_proc` row behind it (`coalesce`, `nullif`, ...): evaluated by the
/// executor itself, so immutable and present on every PostgreSQL.
pub fn is_sql_form(name: &str) -> bool {
    SQL_FORM_FUNCTIONS
        .iter()
        .any(|form| form.eq_ignore_ascii_case(name))
}

/// The STABLE builtins a cached SELECT list may call (PGC-589): their
/// result depends only on the clock and on the session settings the serve
/// applies (`TimeZone`, `DateStyle`, `IntervalStyle`, the `lc_*` locales),
/// so the cache database evaluates them per hit to the session's answer.
/// Every other stable builtin reads connection or server state
/// (`current_database`, `pg_backend_pid`, `has_table_privilege`, ...) that
/// the cache connection gets wrong, and a user-defined stable function
/// usually reads tables the cache holds only in part.
const SETTINGS_STABLE_FUNCTIONS: &[&str] = &[
    "now",
    "transaction_timestamp",
    "statement_timestamp",
    // `age` is left out: `age(xid)` reads the transaction counter and shares
    // the name and arity with `age(timestamptz)`.
    "date_bin",
    "date_part",
    "date_trunc",
    "extract",
    "make_timestamptz",
    "timezone",
    "to_char",
    "to_date",
    "to_number",
    "to_timestamp",
    "concat",
    "concat_ws",
    "format",
    "json_agg",
    "json_agg_strict",
    "json_object_agg",
    "json_object_agg_strict",
    "json_object_agg_unique",
    "json_object_agg_unique_strict",
    "jsonb_agg",
    "jsonb_agg_strict",
];

/// Whether `name` is one of the stable builtins a SELECT list may call.
pub(crate) fn is_settings_stable(name: &str) -> bool {
    SETTINGS_STABLE_FUNCTIONS
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(name))
}
