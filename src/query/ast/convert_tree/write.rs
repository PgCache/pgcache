//! Raw-tree write classification for read-after-write tracking (PGC-124).
//!
//! Unlike the SELECT converter, classification is total: anything the walker
//! does not recognize classifies as a connection-scoped write — the failure
//! direction is always "assume it wrote", never "assume it didn't".

use std::ffi::c_char;
use std::sync::Arc;

use ecow::EcoString;
use pg_query::pg_nodes as pg;

use super::scalar::operator_name_single;
use super::where_clause::{
    binary_op_from_str, column_ref_extract, const_value_extract, param_ref_number,
};
use crate::query::ast::LiteralValue;
use crate::query::ast::raw::{NodePtr, cast, cstr, list_is_empty, list_nodes, node_tag};
use crate::query::constraints::{ColumnConstraintKind, ConstraintValue, TableConstraint};
use crate::query::guc::Guc;
use crate::query::write::{
    CustomSettingEffect, CustomSettingEffects, DeleteStatement, INSERT_MAX_ROWS, InsertRow,
    InsertStatement, IsolationEffect, IsolationLevel, RelationRef, SessionEffect, SetAssignments,
    SettingsEffect, TransactionBoundary, UpdateStatement, WriteClass, WriteComparisons, WriteValue,
};

/// Classification of a non-SELECT root statement.
pub(super) enum NonSelectClass {
    Write(WriteClass),
    /// Provably cannot modify table data (transaction control, SET, SHOW,
    /// FETCH, ...). Kept to an explicit whitelist; everything else is a write.
    /// Carries the transaction boundary for transaction-control statements and
    /// the statement's effect on isolation-level state (PGC-387).
    ReadOnly {
        transaction: Option<TransactionBoundary>,
        isolation: IsolationEffect,
        settings: SettingsEffect,
        /// Custom settings a `SET` / `RESET` names (PGC-113).
        custom_settings: CustomSettingEffects,
    },
}

/// A read-only classification with no isolation or settings effect.
fn read_only(transaction: Option<TransactionBoundary>) -> NonSelectClass {
    NonSelectClass::ReadOnly {
        transaction,
        isolation: IsolationEffect::None,
        settings: SettingsEffect::NONE,
        custom_settings: CustomSettingEffects::new(),
    }
}

/// The custom setting a `SET` / `RESET` of an untracked name changes, with
/// the value when it is one literal the proxy can read as origin stores it.
/// `RESET`, `TO DEFAULT`, `FROM CURRENT` and multi-part values leave it to
/// a probe. A fixed setting is tracked by [`variable_set_settings_effect`];
/// every other name is kept, so a policy reading it is never inlined under
/// a value a `SET` has since changed.
unsafe fn variable_set_custom_effect(s: *const pg::VariableSetStmt) -> CustomSettingEffects {
    unsafe {
        let kind = (*s).kind;
        if kind == pg::VariableSetKind_VAR_RESET_ALL || kind == pg::VariableSetKind_VAR_SET_MULTI {
            return CustomSettingEffects::new();
        }
        let name = cstr((*s).name);
        if Guc::parse(name).is_some() {
            return CustomSettingEffects::new();
        }
        let value = if kind == pg::VariableSetKind_VAR_SET_VALUE {
            let mut args = list_nodes((*s).args);
            match (args.next(), args.next()) {
                (Some(arg), None) => set_value_text(arg),
                _ => None,
            }
        } else {
            None
        };
        let mut effects = CustomSettingEffects::new();
        effects.push(CustomSettingEffect {
            name: EcoString::from(name.to_ascii_lowercase()),
            value,
            parameter: None,
            local: (*s).is_local,
        });
        effects
    }
}

/// A `SET` value as origin stores it: a string or an integer. A float's
/// stored spelling is the statement's own, which the literal has lost, so
/// it is left to a probe.
unsafe fn set_value_text(arg: NodePtr) -> Option<EcoString> {
    unsafe {
        if node_tag(arg) != pg::NodeTag_T_A_Const {
            return None;
        }
        match const_value_extract(cast::<pg::A_Const>(arg)).ok()? {
            LiteralValue::String(value) => Some(value),
            LiteralValue::Integer(value) => Some(EcoString::from(value.to_string())),
            _ => None,
        }
    }
}

/// Which tracked settings a `SET` / `RESET` statement may change (PGC-287).
/// pg_query normalises the spelling variants (`SET TIME ZONE`, `SET NAMES`,
/// `SET SCHEMA`, `SET ROLE`, `SET SESSION AUTHORIZATION`) to the GUC name.
unsafe fn variable_set_settings_effect(s: *const pg::VariableSetStmt) -> SettingsEffect {
    unsafe {
        let kind = (*s).kind;
        if kind == pg::VariableSetKind_VAR_RESET_ALL {
            return SettingsEffect::all();
        }
        let name = cstr((*s).name);
        if kind == pg::VariableSetKind_VAR_SET_MULTI {
            // `SET SESSION CHARACTERISTICS AS TRANSACTION …` sets the session
            // transaction defaults; `SET TRANSACTION …` is block-scoped and
            // tracked by the isolation effect alone.
            return if name.eq_ignore_ascii_case("SESSION CHARACTERISTICS") {
                SettingsEffect::guc(Guc::DefaultTransactionIsolation, false)
            } else {
                SettingsEffect::NONE
            };
        }
        match Guc::parse(name) {
            Some(guc) => SettingsEffect::guc(guc, (*s).is_local),
            None => SettingsEffect::NONE,
        }
    }
}

/// The isolation level named by an `A_Const` string argument (`'read
/// committed'` and friends); `None` for anything else.
unsafe fn isolation_level_of_arg(arg: NodePtr) -> Option<IsolationLevel> {
    unsafe {
        if arg.is_null() || node_tag(arg) != pg::NodeTag_T_A_Const {
            return None;
        }
        match const_value_extract(cast::<pg::A_Const>(arg)) {
            Ok(LiteralValue::String(value)) => IsolationLevel::parse(&value),
            _ => None,
        }
    }
}

/// Scan a `DefElem` option list (`BEGIN`/`SET TRANSACTION`/`SET SESSION
/// CHARACTERISTICS`) for `transaction_isolation`. `None` when absent;
/// `Some(None)` when present but unreadable.
unsafe fn isolation_defelem_find(options: *const pg::List) -> Option<Option<IsolationLevel>> {
    unsafe {
        for node in list_nodes(options) {
            if node_tag(node) != pg::NodeTag_T_DefElem {
                continue;
            }
            let def = cast::<pg::DefElem>(node);
            if cstr((*def).defname).eq_ignore_ascii_case("transaction_isolation") {
                return Some(isolation_level_of_arg((*def).arg as NodePtr));
            }
        }
        None
    }
}

/// Which isolation state a statement sets: the open block's, or the session
/// default.
#[derive(Clone, Copy)]
enum IsolationScope {
    Transaction,
    Session,
}

impl IsolationScope {
    /// The effect of setting this scope's level to `level`; `None` is a level
    /// that cannot be read from the statement. An unreadable transaction level
    /// can only be stricter than we can prove; an unreadable session default is
    /// unknown until re-probed.
    fn effect(self, level: Option<IsolationLevel>) -> IsolationEffect {
        match (self, level) {
            (Self::Transaction, Some(level)) => IsolationEffect::Transaction(level),
            (Self::Transaction, None) => IsolationEffect::Transaction(IsolationLevel::Serializable),
            (Self::Session, Some(level)) => IsolationEffect::SessionDefault(level),
            (Self::Session, None) => IsolationEffect::SessionUnknown,
        }
    }
}

/// Isolation effect of a `BEGIN` / `START TRANSACTION` option list.
unsafe fn begin_isolation_effect(options: *const pg::List) -> IsolationEffect {
    unsafe {
        match isolation_defelem_find(options) {
            None => IsolationEffect::None,
            Some(level) => IsolationScope::Transaction.effect(level),
        }
    }
}

/// Isolation effect of a `SET` / `RESET` statement.
unsafe fn variable_set_isolation_effect(s: *const pg::VariableSetStmt) -> IsolationEffect {
    unsafe {
        let name = cstr((*s).name);
        let kind = (*s).kind;
        if kind == pg::VariableSetKind_VAR_RESET_ALL {
            return IsolationEffect::SessionUnknown;
        }
        if kind == pg::VariableSetKind_VAR_SET_MULTI {
            return set_characteristics_effect(name, (*s).args);
        }
        let Some(scope) = isolation_guc_scope(name) else {
            return IsolationEffect::None;
        };
        if kind != pg::VariableSetKind_VAR_SET_VALUE || (*s).is_local {
            // RESET, SET ... TO DEFAULT, SET FROM CURRENT, SET LOCAL: the
            // resulting value is not readable from the statement.
            return scope.effect(None);
        }
        let level = list_nodes((*s).args)
            .next()
            .and_then(|arg| isolation_level_of_arg(arg));
        scope.effect(level)
    }
}

/// `SET TRANSACTION ...` / `SET SESSION CHARACTERISTICS AS TRANSACTION ...`.
unsafe fn set_characteristics_effect(name: &str, args: *const pg::List) -> IsolationEffect {
    unsafe {
        let scope = if name.eq_ignore_ascii_case("TRANSACTION") {
            IsolationScope::Transaction
        } else if name.eq_ignore_ascii_case("SESSION CHARACTERISTICS") {
            IsolationScope::Session
        } else {
            return IsolationEffect::None;
        };
        match isolation_defelem_find(args) {
            None => IsolationEffect::None,
            Some(level) => scope.effect(level),
        }
    }
}

/// The scope an isolation GUC sets, or `None` for any other variable.
fn isolation_guc_scope(name: &str) -> Option<IsolationScope> {
    if name.eq_ignore_ascii_case("transaction_isolation") {
        Some(IsolationScope::Transaction)
    } else if name.eq_ignore_ascii_case("default_transaction_isolation") {
        Some(IsolationScope::Session)
    } else {
        None
    }
}

/// Classify a non-`SelectStmt` root statement.
pub(super) unsafe fn non_select_classify(stmt: NodePtr) -> NonSelectClass {
    use NonSelectClass::{ReadOnly, Write};
    unsafe {
        match node_tag(stmt) {
            pg::NodeTag_T_InsertStmt => Write(insert_classify(cast::<pg::InsertStmt>(stmt))),
            pg::NodeTag_T_UpdateStmt => Write(update_classify(cast::<pg::UpdateStmt>(stmt))),
            pg::NodeTag_T_DeleteStmt => Write(delete_classify(cast::<pg::DeleteStmt>(stmt))),
            pg::NodeTag_T_MergeStmt => {
                let s = cast::<pg::MergeStmt>(stmt);
                Write(dml_table_classify((*s).relation, (*s).withClause))
            }
            pg::NodeTag_T_CopyStmt => copy_classify(cast::<pg::CopyStmt>(stmt)),
            pg::NodeTag_T_TruncateStmt => Write(truncate_classify(cast::<pg::TruncateStmt>(stmt))),
            pg::NodeTag_T_TransactionStmt => {
                transaction_classify(cast::<pg::TransactionStmt>(stmt))
            }
            pg::NodeTag_T_VariableSetStmt => {
                let s = cast::<pg::VariableSetStmt>(stmt);
                ReadOnly {
                    transaction: None,
                    isolation: variable_set_isolation_effect(s),
                    settings: variable_set_settings_effect(s),
                    custom_settings: variable_set_custom_effect(s),
                }
            }
            pg::NodeTag_T_DiscardStmt => {
                let discard_all =
                    (*cast::<pg::DiscardStmt>(stmt)).target == pg::DiscardMode_DISCARD_ALL;
                ReadOnly {
                    transaction: None,
                    isolation: if discard_all {
                        IsolationEffect::SessionUnknown
                    } else {
                        IsolationEffect::None
                    },
                    settings: if discard_all {
                        SettingsEffect::all()
                    } else {
                        SettingsEffect::NONE
                    },
                    custom_settings: CustomSettingEffects::new(),
                }
            }
            pg::NodeTag_T_ExplainStmt => explain_classify(cast::<pg::ExplainStmt>(stmt)),
            pg::NodeTag_T_VariableShowStmt
            | pg::NodeTag_T_DeallocateStmt
            | pg::NodeTag_T_ClosePortalStmt
            | pg::NodeTag_T_FetchStmt
            | pg::NodeTag_T_PrepareStmt
            | pg::NodeTag_T_ListenStmt
            | pg::NodeTag_T_UnlistenStmt
            | pg::NodeTag_T_NotifyStmt => read_only(None),
            // ExecuteStmt runs a SQL-level prepared statement whose body may be
            // DML. Everything else (DDL, CALL, DO, unknown) is a potential write.
            _ => Write(WriteClass::Connection),
        }
    }
}

/// The prepared statement or cursor a root statement names. The parser has
/// already folded the name's case and cut it to an identifier's length, so
/// it compares with a protocol name byte for byte.
pub(super) unsafe fn session_effect_classify(stmt: NodePtr) -> SessionEffect {
    unsafe {
        let named = |name: *const c_char, one: fn(EcoString) -> SessionEffect| {
            if name.is_null() {
                SessionEffect::None
            } else {
                one(cstr(name).into())
            }
        };
        match node_tag(stmt) {
            pg::NodeTag_T_PrepareStmt => named(
                (*cast::<pg::PrepareStmt>(stmt)).name,
                SessionEffect::StatementPrepare,
            ),
            pg::NodeTag_T_ExecuteStmt => named(
                (*cast::<pg::ExecuteStmt>(stmt)).name,
                SessionEffect::StatementUse,
            ),
            pg::NodeTag_T_DeallocateStmt => {
                let name = (*cast::<pg::DeallocateStmt>(stmt)).name;
                if name.is_null() {
                    SessionEffect::StatementsCloseAll
                } else {
                    SessionEffect::StatementClose(cstr(name).into())
                }
            }
            pg::NodeTag_T_DiscardStmt
                if (*cast::<pg::DiscardStmt>(stmt)).target == pg::DiscardMode_DISCARD_ALL =>
            {
                SessionEffect::StatementsCloseAll
            }
            pg::NodeTag_T_FetchStmt => named(
                (*cast::<pg::FetchStmt>(stmt)).portalname,
                SessionEffect::PortalUse,
            ),
            pg::NodeTag_T_ClosePortalStmt => {
                let name = (*cast::<pg::ClosePortalStmt>(stmt)).portalname;
                if name.is_null() {
                    SessionEffect::PortalsCloseAll
                } else {
                    SessionEffect::PortalClose(cstr(name).into())
                }
            }
            // `EXPLAIN EXECUTE name`, `CREATE TABLE … AS EXECUTE name`.
            pg::NodeTag_T_ExplainStmt => {
                nested_execute_effect((*cast::<pg::ExplainStmt>(stmt)).query as NodePtr)
            }
            pg::NodeTag_T_CreateTableAsStmt => {
                nested_execute_effect((*cast::<pg::CreateTableAsStmt>(stmt)).query as NodePtr)
            }
            _ => SessionEffect::None,
        }
    }
}

/// The statement an `EXECUTE` wrapped in another statement runs.
unsafe fn nested_execute_effect(query: NodePtr) -> SessionEffect {
    unsafe {
        if query.is_null() {
            return SessionEffect::None;
        }
        match node_tag(query) {
            pg::NodeTag_T_ExecuteStmt | pg::NodeTag_T_ExplainStmt => session_effect_classify(query),
            _ => SessionEffect::None,
        }
    }
}

/// `EXPLAIN` only plans its argument; `EXPLAIN ANALYZE` executes it (PGC-374).
unsafe fn explain_classify(s: *const pg::ExplainStmt) -> NonSelectClass {
    unsafe {
        if explain_options_analyze((*s).options) {
            NonSelectClass::Write(WriteClass::Connection)
        } else {
            read_only(None)
        }
    }
}

/// Whether an `EXPLAIN` option list turns ANALYZE on. An ANALYZE option whose
/// value isn't provably false counts as on — the failure direction is "it ran".
unsafe fn explain_options_analyze(options: *const pg::List) -> bool {
    unsafe {
        list_nodes(options).any(|node| {
            node_tag(node) == pg::NodeTag_T_DefElem && {
                let def = cast::<pg::DefElem>(node);
                cstr((*def).defname).eq_ignore_ascii_case("analyze")
                    && !option_value_is_false((*def).arg as NodePtr)
            }
        })
    }
}

/// Whether an option value node is one `defGetBoolean` reads as false: the
/// integer `0` or the strings `false` / `off`. A missing value means true.
unsafe fn option_value_is_false(arg: NodePtr) -> bool {
    unsafe {
        if arg.is_null() {
            return false;
        }
        match node_tag(arg) {
            pg::NodeTag_T_Integer => (*cast::<pg::Integer>(arg)).ival == 0,
            pg::NodeTag_T_String => {
                let value = cstr((*cast::<pg::String>(arg)).sval);
                value.eq_ignore_ascii_case("false") || value.eq_ignore_ascii_case("off")
            }
            _ => false,
        }
    }
}

unsafe fn copy_classify(s: *const pg::CopyStmt) -> NonSelectClass {
    unsafe {
        if (*s).is_from {
            NonSelectClass::Write(dml_table_classify((*s).relation, std::ptr::null()))
        } else if copy_to_query_writes((*s).query as NodePtr) {
            // COPY (WITH x AS (INSERT ...) ...) TO — the query writes.
            NonSelectClass::Write(WriteClass::Connection)
        } else {
            read_only(None)
        }
    }
}

unsafe fn truncate_classify(s: *const pg::TruncateStmt) -> WriteClass {
    unsafe {
        let mut relations = list_nodes((*s).relations);
        match (relations.next(), relations.next()) {
            (Some(only), None) if node_tag(only) == pg::NodeTag_T_RangeVar => {
                table_class(cast::<pg::RangeVar>(only))
            }
            _ => WriteClass::Connection,
        }
    }
}

unsafe fn transaction_classify(s: *const pg::TransactionStmt) -> NonSelectClass {
    unsafe {
        match (*s).kind {
            pg::TransactionStmtKind_TRANS_STMT_BEGIN | pg::TransactionStmtKind_TRANS_STMT_START => {
                NonSelectClass::ReadOnly {
                    transaction: Some(TransactionBoundary::Begin),
                    isolation: begin_isolation_effect((*s).options),
                    settings: SettingsEffect::NONE,
                    custom_settings: CustomSettingEffects::new(),
                }
            }
            pg::TransactionStmtKind_TRANS_STMT_COMMIT
            | pg::TransactionStmtKind_TRANS_STMT_ROLLBACK => read_only(Some(if (*s).chain {
                TransactionBoundary::Chain
            } else {
                TransactionBoundary::End
            })),
            pg::TransactionStmtKind_TRANS_STMT_SAVEPOINT
            | pg::TransactionStmtKind_TRANS_STMT_RELEASE => read_only(None),
            pg::TransactionStmtKind_TRANS_STMT_ROLLBACK_TO => NonSelectClass::ReadOnly {
                transaction: None,
                isolation: IsolationEffect::None,
                settings: SettingsEffect::BLOCK_REVERT,
                custom_settings: CustomSettingEffects::new(),
            },
            // PREPARE TRANSACTION commits later, possibly from another
            // session — the entry must never be LSN-stamped.
            pg::TransactionStmtKind_TRANS_STMT_PREPARE => {
                NonSelectClass::Write(WriteClass::ConnectionUnstampable)
            }
            _ => NonSelectClass::Write(WriteClass::Connection),
        }
    }
}

/// Write classification for a root `SelectStmt` whose conversion failed:
/// `Some` when its WITH clause contains data-modifying CTEs (the "select"
/// writes). One DML CTE with a known relation → that table; anything murkier
/// → connection scope.
pub(super) unsafe fn select_cte_write_class(select: *const pg::SelectStmt) -> Option<WriteClass> {
    unsafe {
        let with = (*select).withClause;
        if with.is_null() {
            return None;
        }
        let mut dml_relation: Option<*const pg::RangeVar> = None;
        for cte_node in list_nodes((*with).ctes) {
            if node_tag(cte_node) != pg::NodeTag_T_CommonTableExpr {
                return Some(WriteClass::Connection);
            }
            let inner = (*cast::<pg::CommonTableExpr>(cte_node)).ctequery as NodePtr;
            if inner.is_null() {
                return Some(WriteClass::Connection);
            }
            let relation = match node_tag(inner) {
                pg::NodeTag_T_SelectStmt => continue,
                pg::NodeTag_T_InsertStmt => (*cast::<pg::InsertStmt>(inner)).relation,
                pg::NodeTag_T_UpdateStmt => (*cast::<pg::UpdateStmt>(inner)).relation,
                pg::NodeTag_T_DeleteStmt => (*cast::<pg::DeleteStmt>(inner)).relation,
                pg::NodeTag_T_MergeStmt => (*cast::<pg::MergeStmt>(inner)).relation,
                _ => return Some(WriteClass::Connection),
            };
            if relation.is_null() || dml_relation.is_some() {
                return Some(WriteClass::Connection);
            }
            dml_relation = Some(relation);
        }
        dml_relation.map(|rv| table_class(rv))
    }
}

/// Whether a WITH clause contains (or might contain) a data-modifying CTE.
unsafe fn with_clause_has_dml(with: *const pg::WithClause) -> bool {
    unsafe {
        !with.is_null()
            && list_nodes((*with).ctes).any(|cte_node| {
                if node_tag(cte_node) != pg::NodeTag_T_CommonTableExpr {
                    return true;
                }
                let inner = (*cast::<pg::CommonTableExpr>(cte_node)).ctequery as NodePtr;
                inner.is_null() || node_tag(inner) != pg::NodeTag_T_SelectStmt
            })
    }
}

/// Whether a `COPY (query) TO` query can modify table data.
unsafe fn copy_to_query_writes(query: NodePtr) -> bool {
    unsafe {
        if query.is_null() {
            return false;
        }
        match node_tag(query) {
            pg::NodeTag_T_SelectStmt => {
                with_clause_has_dml((*cast::<pg::SelectStmt>(query)).withClause)
            }
            _ => true,
        }
    }
}

/// Table-level class for an UPDATE/DELETE/MERGE/COPY-FROM target. A DML CTE
/// in the statement's WITH clause targets a *different* table, so its
/// presence widens the scope to the whole connection.
unsafe fn dml_table_classify(
    relation: *const pg::RangeVar,
    with: *const pg::WithClause,
) -> WriteClass {
    unsafe {
        if relation.is_null() || with_clause_has_dml(with) {
            return WriteClass::Connection;
        }
        table_class(relation)
    }
}

unsafe fn table_class(relation: *const pg::RangeVar) -> WriteClass {
    unsafe {
        let name = cstr((*relation).relname);
        if name.is_empty() {
            return WriteClass::Connection;
        }
        let schema = cstr((*relation).schemaname);
        WriteClass::Table(RelationRef {
            schema: (!schema.is_empty()).then(|| EcoString::from(schema)),
            name: EcoString::from(name),
        })
    }
}

/// The single table a DML statement targets, or the class to return instead:
/// connection scope for a missing relation or a data-modifying CTE (which
/// targets a *different* table), or a non-table class from [`table_class`].
unsafe fn single_table_target(
    relation: *const pg::RangeVar,
    with: *const pg::WithClause,
) -> Result<RelationRef, WriteClass> {
    unsafe {
        if relation.is_null() || with_clause_has_dml(with) {
            return Err(WriteClass::Connection);
        }
        match table_class(relation) {
            WriteClass::Table(relation_ref) => Ok(relation_ref),
            other => Err(other),
        }
    }
}

unsafe fn insert_classify(insert: *const pg::InsertStmt) -> WriteClass {
    unsafe {
        let relation_ref = match single_table_target((*insert).relation, (*insert).withClause) {
            Ok(relation_ref) => relation_ref,
            Err(class) => return class,
        };
        match insert_rows_extract(insert, &relation_ref) {
            Some(statement) => WriteClass::InsertRows(statement),
            None => WriteClass::Table(relation_ref),
        }
    }
}

/// The INSERT's literal rows, or `None` to degrade to table level.
unsafe fn insert_rows_extract(
    insert: *const pg::InsertStmt,
    relation_ref: &RelationRef,
) -> Option<Arc<InsertStatement>> {
    unsafe {
        // ON CONFLICT can touch existing rows.
        if !(*insert).onConflictClause.is_null() {
            return None;
        }
        let columns = insert_columns_extract((*insert).cols)?;
        let rows = insert_values_rows_extract((*insert).selectStmt as NodePtr, columns.len())?;
        Some(Arc::new(InsertStatement {
            relation: relation_ref.clone(),
            columns,
            rows,
        }))
    }
}

/// The INSERT's explicit column list. An omitted list needs catalog column
/// order the proxy doesn't have.
unsafe fn insert_columns_extract(cols: *const pg::List) -> Option<Vec<EcoString>> {
    unsafe {
        if list_is_empty(cols) {
            return None;
        }
        let mut columns: Vec<EcoString> = Vec::with_capacity(list_nodes(cols).len());
        for col_node in list_nodes(cols) {
            if node_tag(col_node) != pg::NodeTag_T_ResTarget {
                return None;
            }
            let res = cast::<pg::ResTarget>(col_node);
            let name = cstr((*res).name);
            // Indirection (`INSERT INTO t (a[1])`) writes part of a value.
            if name.is_empty() || !list_is_empty((*res).indirection) {
                return None;
            }
            columns.push(EcoString::from(name));
        }
        Some(columns)
    }
}

/// The VALUES rows, each `column_count` wide and at most [`INSERT_MAX_ROWS`].
/// `DEFAULT VALUES` has no select; a select without valuesLists is
/// INSERT...SELECT.
unsafe fn insert_values_rows_extract(
    select: NodePtr,
    column_count: usize,
) -> Option<Vec<InsertRow>> {
    unsafe {
        if select.is_null() || node_tag(select) != pg::NodeTag_T_SelectStmt {
            return None;
        }
        let select = cast::<pg::SelectStmt>(select);
        if list_is_empty((*select).valuesLists) {
            return None;
        }
        let row_nodes = list_nodes((*select).valuesLists);
        if row_nodes.len() > INSERT_MAX_ROWS {
            return None;
        }
        let mut rows: Vec<InsertRow> = Vec::with_capacity(row_nodes.len());
        for row_node in row_nodes {
            if node_tag(row_node) != pg::NodeTag_T_List {
                return None;
            }
            let cells = list_nodes(row_node as *const pg::List);
            if cells.len() != column_count {
                return None;
            }
            rows.push(cells.map(|cell| insert_cell_extract(cell)).collect());
        }
        Some(rows)
    }
}

/// Classify a `DELETE`. A single-table delete with a bare-column, AND-only
/// WHERE predicate becomes row-enumerable [`WriteClass::DeleteRows`] so a read
/// provably disjoint from the delete's predicate can still be served (PGC-381).
/// A DML CTE, `USING` join, missing/whole-table WHERE, or any predicate the
/// walker can't reduce degrades to table-level opaque.
unsafe fn delete_classify(s: *const pg::DeleteStmt) -> WriteClass {
    unsafe {
        let relation_ref = match single_table_target((*s).relation, (*s).withClause) {
            Ok(relation_ref) => relation_ref,
            Err(class) => return class,
        };
        // USING joins other tables into the predicate — not single-table.
        let comparisons = if list_is_empty((*s).usingClause) {
            where_comparisons_extract((*s).whereClause as NodePtr)
        } else {
            None
        };
        match comparisons {
            Some(comparisons) => WriteClass::DeleteRows(Arc::new(DeleteStatement {
                relation: relation_ref,
                comparisons,
            })),
            None => WriteClass::Table(relation_ref),
        }
    }
}

/// Classify an `UPDATE`. A single-table update with a bare-column AND-only WHERE
/// and an extractable SET list becomes row-enumerable [`WriteClass::UpdateRows`]
/// so a read disjoint from both the affected rows and their post-update image
/// can still be served (PGC-382). A DML CTE, `FROM` join, missing/whole-table
/// WHERE, or a SET target the walker can't reduce degrades to table-level opaque.
unsafe fn update_classify(s: *const pg::UpdateStmt) -> WriteClass {
    unsafe {
        let relation_ref = match single_table_target((*s).relation, (*s).withClause) {
            Ok(relation_ref) => relation_ref,
            Err(class) => return class,
        };
        match update_parts_extract(s) {
            Some((where_comparisons, set)) => WriteClass::UpdateRows(Arc::new(UpdateStatement {
                relation: relation_ref,
                where_comparisons,
                set,
            })),
            None => WriteClass::Table(relation_ref),
        }
    }
}

/// An UPDATE's WHERE comparisons and SET list, or `None` to degrade.
unsafe fn update_parts_extract(
    s: *const pg::UpdateStmt,
) -> Option<(WriteComparisons, SetAssignments)> {
    unsafe {
        // A FROM clause joins other tables into the predicate — not single-table.
        if !list_is_empty((*s).fromClause) {
            return None;
        }
        // Multi-assign / subscripted target → opaque.
        let set = update_set_extract((*s).targetList)?;
        let where_comparisons = where_comparisons_extract((*s).whereClause as NodePtr)?;
        Some((where_comparisons, set))
    }
}

/// The WHERE's comparisons, or `None` when there is no WHERE (any read of the
/// table intersects a whole-table write) or it doesn't reduce to bare-column
/// comparisons. Read straight off the raw nodes: the predicate is wanted
/// only for AND-ed `column op literal` conjuncts, so nothing is converted.
unsafe fn where_comparisons_extract(where_node: NodePtr) -> Option<WriteComparisons> {
    unsafe {
        if where_node.is_null() {
            return None;
        }
        let mut out = WriteComparisons::new();
        (where_comparisons_collect(where_node, &mut out) && !out.is_empty()).then_some(out)
    }
}

/// Extract a SET list into `(column, Option<literal>)` assignments, or `None` if
/// any target isn't a plain single-column assignment (multi-column `SET (a,b) =
/// …`, subscripted `SET a[1] = …`). A non-literal RHS keeps the column with an
/// unknown value — its post-update value is unknown (PGC-382).
unsafe fn update_set_extract(target_list: *const pg::List) -> Option<SetAssignments> {
    unsafe {
        let mut set = SetAssignments::new();
        for node in list_nodes(target_list) {
            if node_tag(node) != pg::NodeTag_T_ResTarget {
                return None;
            }
            let res = cast::<pg::ResTarget>(node);
            let name = cstr((*res).name);
            if name.is_empty() || !list_is_empty((*res).indirection) {
                return None;
            }
            set.push((
                EcoString::from(name),
                insert_cell_extract((*res).val as NodePtr),
            ));
        }
        (!set.is_empty()).then_some(set)
    }
}

/// Collect a WHERE's bare-column AND-conjunct comparisons into `out`; `false`
/// if any part isn't a single-column `col op literal` comparison (OR, NOT,
/// IN/BETWEEN, subquery, function, cast, cross-column) — the whole predicate
/// then degrades to opaque. Shared by DELETE (and UPDATE, PGC-382).
unsafe fn where_comparisons_collect(node: NodePtr, out: &mut WriteComparisons) -> bool {
    unsafe {
        match node_tag(node) {
            pg::NodeTag_T_BoolExpr => {
                let expr = cast::<pg::BoolExpr>(node);
                (*expr).boolop == pg::BoolExprType_AND_EXPR
                    && list_nodes((*expr).args).all(|arg| where_comparisons_collect(arg, out))
            }
            pg::NodeTag_T_A_Expr => {
                let expr = cast::<pg::A_Expr>(node);
                (*expr).kind == pg::A_Expr_Kind_AEXPR_OP
                    && comparison_extract(expr).is_some_and(|comparison| {
                        out.push(comparison);
                        true
                    })
            }
            _ => false,
        }
    }
}

/// `column op literal` (or `literal op column`, flipped) from a plain
/// operator expression; `None` for logical/LIKE ops or non-bare operands.
unsafe fn comparison_extract(expr: *const pg::A_Expr) -> Option<TableConstraint> {
    unsafe {
        // `op_flip` returns `None` for non-comparison ops (AND/OR/LIKE/…); the
        // flipped op also normalizes `literal op column` to `column op literal`.
        let op = binary_op_from_str(operator_name_single((*expr).name)?)?;
        let flipped = op.op_flip()?;
        let lexpr = (*expr).lexpr as NodePtr;
        let rexpr = (*expr).rexpr as NodePtr;
        if lexpr.is_null() || rexpr.is_null() {
            return None;
        }
        let (column, op, value) = match (operand_extract(lexpr)?, operand_extract(rexpr)?) {
            (Operand::Column(column), Operand::Value(value)) => (column, op, value),
            (Operand::Value(value), Operand::Column(column)) => (column, flipped, value),
            _ => return None,
        };
        Some(TableConstraint {
            column,
            kind: ColumnConstraintKind::Comparison { op, value },
        })
    }
}

/// A comparison side that is a column reference or a literal; anything else
/// (cast, function, expression, subquery) is `None`.
unsafe fn operand_extract(node: NodePtr) -> Option<Operand> {
    unsafe {
        if node_tag(node) == pg::NodeTag_T_ColumnRef {
            let (_, column) = column_ref_extract(cast::<pg::ColumnRef>(node)).ok()?;
            return Some(Operand::Column(column));
        }
        match insert_cell_extract(node) {
            WriteValue::Literal(literal) => Some(Operand::Value(ConstraintValue::Raw(literal))),
            WriteValue::Placeholder(number) => {
                Some(Operand::Value(ConstraintValue::Placeholder(number)))
            }
            WriteValue::Unknown => None,
        }
    }
}

/// One side of a write comparison, when it is bare.
enum Operand {
    Column(EcoString),
    Value(ConstraintValue),
}

/// Extract one VALUES cell. An unknown value must never read as SQL NULL,
/// which could falsely prove disjointness against a predicate.
unsafe fn insert_cell_extract(cell: NodePtr) -> WriteValue {
    unsafe {
        match node_tag(cell) {
            pg::NodeTag_T_A_Const => {
                let c = cast::<pg::A_Const>(cell);
                if (*c).isnull {
                    return WriteValue::Literal(LiteralValue::Null);
                }
                match (*c).val.node.type_ {
                    pg::NodeTag_T_Integer
                    | pg::NodeTag_T_Float
                    | pg::NodeTag_T_Boolean
                    | pg::NodeTag_T_String
                    | pg::NodeTag_T_BitString => {
                        const_value_extract(c).map_or(WriteValue::Unknown, WriteValue::Literal)
                    }
                    // An unrecognized const kind is unknown, NOT NULL.
                    _ => WriteValue::Unknown,
                }
            }
            pg::NodeTag_T_ParamRef => {
                WriteValue::Placeholder(param_ref_number(cast::<pg::ParamRef>(cell)))
            }
            // DEFAULT keyword, casts, function calls, expressions, subqueries.
            _ => WriteValue::Unknown,
        }
    }
}
