//! Tests for raw-tree write classification (`statement_convert_raw`), PGC-124.

#![allow(clippy::wildcard_enum_match_arm)]

use ecow::EcoString;

use crate::query::ast::{
    AstError, BinaryOp, LiteralValue, ParameterNumber, RawStatement, statement_convert_raw,
    statement_session_effect_raw, statements_convert_raw,
};
use crate::query::constraints::{ColumnConstraintKind, ConstraintValue, TableConstraint};
use crate::query::guc::Guc;
use crate::query::write::IsolationEffect::{SessionDefault, SessionUnknown, Transaction};
use crate::query::write::IsolationLevel::{ReadCommitted, RepeatableRead, Serializable};
use crate::query::write::{
    CustomSettingEffect, DeleteStatement, INSERT_MAX_ROWS, InsertStatement, IsolationEffect,
    RelationRef, SessionEffect, SettingsEffect, TransactionBoundary, UpdateStatement, WriteClass,
    WriteValue,
};

fn known(value: LiteralValue) -> WriteValue {
    WriteValue::Literal(value)
}

fn placeholder(number: u32) -> WriteValue {
    WriteValue::Placeholder(ParameterNumber::new(number))
}

fn comparison(column: &str, op: BinaryOp, value: LiteralValue) -> TableConstraint {
    TableConstraint {
        column: column.into(),
        kind: ColumnConstraintKind::Comparison {
            op,
            value: value.into(),
        },
    }
}

/// Classify one SQL statement through the public entry point.
fn classify(sql: &str) -> Result<RawStatement, AstError> {
    pg_query::parse_raw_scoped(sql, |tree| unsafe {
        statement_convert_raw(tree, sql.len())
    })
    .expect("parse sql")
}

fn classify_write(sql: &str) -> WriteClass {
    match classify(sql) {
        Ok(RawStatement::Write(class)) => class,
        other => panic!("expected Write for {sql:?}, got {other:?}"),
    }
}

fn insert_rows(sql: &str) -> std::sync::Arc<InsertStatement> {
    match classify_write(sql) {
        WriteClass::InsertRows(insert) => insert,
        other => panic!("expected InsertRows for {sql:?}, got {other:?}"),
    }
}

fn table_name(class: &WriteClass) -> &RelationRef {
    match class {
        WriteClass::Table(rel) => rel,
        other => panic!("expected Table, got {other:?}"),
    }
}

fn assert_read_only(sql: &str) {
    assert!(
        matches!(classify(sql), Ok(RawStatement::ReadOnlyUtility { .. })),
        "expected ReadOnlyUtility for {sql:?}"
    );
}

fn transaction_of(sql: &str) -> Option<TransactionBoundary> {
    match classify(sql) {
        Ok(RawStatement::ReadOnlyUtility { transaction, .. }) => transaction,
        other => panic!("expected ReadOnlyUtility for {sql:?}, got {other:?}"),
    }
}

fn isolation_of(sql: &str) -> IsolationEffect {
    match classify(sql) {
        Ok(RawStatement::ReadOnlyUtility { isolation, .. }) => isolation,
        other => panic!("expected ReadOnlyUtility for {sql:?}, got {other:?}"),
    }
}

fn settings_of(sql: &str) -> SettingsEffect {
    match classify(sql) {
        Ok(RawStatement::ReadOnlyUtility { settings, .. }) => settings,
        other => panic!("expected ReadOnlyUtility for {sql:?}, got {other:?}"),
    }
}

/// PGC-287: `SET` / `RESET` / `DISCARD` report which tracked settings they
/// may change, and whether the change is block-scoped.
#[test]
fn test_settings_effect_of_set_statements() {
    assert_eq!(
        settings_of("SET search_path TO myapp, public"),
        SettingsEffect::guc(Guc::SearchPath, false)
    );
    assert_eq!(
        settings_of("SET LOCAL search_path = myapp"),
        SettingsEffect::guc(Guc::SearchPath, true)
    );
    assert_eq!(
        settings_of("SET SESSION TimeZone = 'UTC'"),
        SettingsEffect::guc(Guc::TimeZone, false)
    );
    assert_eq!(
        settings_of("SET TIME ZONE 'Europe/Paris'"),
        SettingsEffect::guc(Guc::TimeZone, false)
    );
    assert_eq!(
        settings_of("SET NAMES 'UTF8'"),
        SettingsEffect::guc(Guc::ClientEncoding, false)
    );
    assert_eq!(
        settings_of("SET SCHEMA 'myapp'"),
        SettingsEffect::guc(Guc::SearchPath, false)
    );
    assert_eq!(
        settings_of("SET ROLE reader"),
        SettingsEffect::guc(Guc::Role, false)
    );
    assert_eq!(
        settings_of("SET SESSION AUTHORIZATION alice"),
        SettingsEffect::guc(Guc::SessionAuthorization, false)
    );
    assert_eq!(
        settings_of("SET search_path TO DEFAULT"),
        SettingsEffect::guc(Guc::SearchPath, false)
    );
    assert_eq!(
        settings_of("RESET timezone"),
        SettingsEffect::guc(Guc::TimeZone, false)
    );
    assert_eq!(
        settings_of("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
        SettingsEffect::guc(Guc::DefaultTransactionIsolation, false)
    );
    // Block-scoped isolation is the isolation effect's business.
    assert_eq!(
        settings_of("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
        SettingsEffect::NONE
    );
    assert_eq!(settings_of("SET work_mem = '64MB'"), SettingsEffect::NONE);
}

#[test]
fn test_settings_effect_of_reset_all_and_discard() {
    assert_eq!(settings_of("RESET ALL"), SettingsEffect::all());
    assert_eq!(settings_of("DISCARD ALL"), SettingsEffect::all());
    assert_eq!(settings_of("DISCARD TEMP"), SettingsEffect::NONE);
    assert_eq!(settings_of("DISCARD PLANS"), SettingsEffect::NONE);
    assert_eq!(settings_of("BEGIN"), SettingsEffect::NONE);
    assert_eq!(settings_of("COMMIT"), SettingsEffect::NONE);
    assert_eq!(
        settings_of("ROLLBACK TO SAVEPOINT sp"),
        SettingsEffect::BLOCK_REVERT
    );
    assert_eq!(settings_of("SAVEPOINT sp"), SettingsEffect::NONE);
}

#[test]
fn test_settings_effect_union_scopes() {
    let local = SettingsEffect::guc(Guc::TimeZone, true);
    let session = SettingsEffect::guc(Guc::Role, false);
    assert!(local.union(local).local);
    assert!(!local.union(session).local);
    assert_eq!(SettingsEffect::NONE.union(local), local);
    assert!(local.union(SettingsEffect::all()).all);
}

/// PGC-387: transaction-control and SET statements report their effect on the
/// tracked isolation level.
#[test]
fn test_isolation_effect_transaction_scoped() {
    assert_eq!(isolation_of("BEGIN"), IsolationEffect::None);
    assert_eq!(isolation_of("START TRANSACTION"), IsolationEffect::None);
    assert_eq!(
        isolation_of("BEGIN ISOLATION LEVEL REPEATABLE READ"),
        Transaction(RepeatableRead)
    );
    assert_eq!(
        isolation_of("START TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY"),
        Transaction(Serializable)
    );
    assert_eq!(
        isolation_of("BEGIN ISOLATION LEVEL READ COMMITTED"),
        Transaction(ReadCommitted)
    );
    assert_eq!(
        isolation_of("BEGIN ISOLATION LEVEL READ UNCOMMITTED"),
        Transaction(ReadCommitted)
    );
    assert_eq!(
        isolation_of("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"),
        Transaction(RepeatableRead)
    );
    assert_eq!(
        isolation_of("SET TRANSACTION READ ONLY"),
        IsolationEffect::None
    );
    assert_eq!(
        isolation_of("SET transaction_isolation = 'serializable'"),
        Transaction(Serializable)
    );
    // An unreadable transaction-level value can only be stricter than provable.
    assert_eq!(
        isolation_of("SET transaction_isolation TO DEFAULT"),
        Transaction(Serializable)
    );
}

#[test]
fn test_isolation_effect_session_scoped() {
    assert_eq!(
        isolation_of("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
        SessionDefault(Serializable)
    );
    assert_eq!(
        isolation_of("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"),
        IsolationEffect::None
    );
    assert_eq!(
        isolation_of("SET default_transaction_isolation = 'repeatable read'"),
        SessionDefault(RepeatableRead)
    );
    assert_eq!(
        isolation_of("SET SESSION default_transaction_isolation TO 'read committed'"),
        SessionDefault(ReadCommitted)
    );
    assert_eq!(
        isolation_of("SET Default_Transaction_Isolation = 'Serializable'"),
        SessionDefault(Serializable)
    );
    assert_eq!(
        isolation_of("SET LOCAL default_transaction_isolation = 'serializable'"),
        SessionUnknown
    );
    assert_eq!(
        isolation_of("SET default_transaction_isolation TO DEFAULT"),
        SessionUnknown
    );
    assert_eq!(
        isolation_of("SET default_transaction_isolation = 'bogus'"),
        SessionUnknown
    );
    assert_eq!(
        isolation_of("RESET default_transaction_isolation"),
        SessionUnknown
    );
    assert_eq!(isolation_of("RESET ALL"), SessionUnknown);
    assert_eq!(isolation_of("DISCARD ALL"), SessionUnknown);
    assert_eq!(isolation_of("DISCARD PLANS"), IsolationEffect::None);
    assert_eq!(isolation_of("SET work_mem = '1MB'"), IsolationEffect::None);
    assert_eq!(isolation_of("RESET work_mem"), IsolationEffect::None);
    assert_eq!(isolation_of("COMMIT"), IsolationEffect::None);
}

#[test]
fn test_transaction_boundaries_classified() {
    assert_eq!(transaction_of("BEGIN"), Some(TransactionBoundary::Begin));
    assert_eq!(
        transaction_of("START TRANSACTION"),
        Some(TransactionBoundary::Begin)
    );
    assert_eq!(transaction_of("COMMIT"), Some(TransactionBoundary::End));
    assert_eq!(transaction_of("END"), Some(TransactionBoundary::End));
    assert_eq!(transaction_of("ROLLBACK"), Some(TransactionBoundary::End));
    assert_eq!(transaction_of("ABORT"), Some(TransactionBoundary::End));
    assert_eq!(
        transaction_of("COMMIT AND CHAIN"),
        Some(TransactionBoundary::Chain)
    );
    assert_eq!(
        transaction_of("ROLLBACK AND CHAIN"),
        Some(TransactionBoundary::Chain)
    );
    // Savepoint operations leave the transaction state unchanged.
    assert_eq!(transaction_of("SAVEPOINT s"), None);
    assert_eq!(transaction_of("RELEASE SAVEPOINT s"), None);
    assert_eq!(transaction_of("ROLLBACK TO SAVEPOINT s"), None);
    // Non-transaction utilities carry no boundary.
    assert_eq!(transaction_of("SHOW search_path"), None);
}

// ---------- INSERT row extraction ----------

#[test]
fn test_insert_values_extracts_rows() {
    let insert = insert_rows("INSERT INTO t (a, b) VALUES (1, 'x')");
    assert_eq!(insert.relation.name, "t");
    assert_eq!(insert.relation.schema, None);
    assert_eq!(
        insert.columns,
        vec![EcoString::from("a"), EcoString::from("b")]
    );
    assert_eq!(insert.rows.len(), 1);
    assert_eq!(
        insert.rows[0].as_slice(),
        &[
            known(LiteralValue::Integer(1)),
            known(LiteralValue::String("x".into()))
        ]
    );
}

#[test]
fn test_insert_schema_qualified() {
    let insert = insert_rows("INSERT INTO sales.orders (id) VALUES (7)");
    assert_eq!(insert.relation.schema.as_deref(), Some("sales"));
    assert_eq!(insert.relation.name, "orders");
}

#[test]
fn test_insert_multi_row_and_default_cell() {
    let insert = insert_rows("INSERT INTO t (a, b) VALUES (1, 'x'), (2, DEFAULT)");
    assert_eq!(insert.rows.len(), 2);
    assert_eq!(insert.rows[1][0], known(LiteralValue::Integer(2)));
    // DEFAULT is unknown, not NULL.
    assert_eq!(insert.rows[1][1], WriteValue::Unknown);
}

#[test]
fn test_insert_null_and_negative_literals() {
    let insert = insert_rows("INSERT INTO t (a, b) VALUES (NULL, -5)");
    assert_eq!(insert.rows[0][0], known(LiteralValue::Null));
    assert_eq!(insert.rows[0][1], known(LiteralValue::Integer(-5)));
}

#[test]
fn test_insert_parameter_cells() {
    let insert = insert_rows("INSERT INTO t (a, b) VALUES ($1, $2)");
    assert_eq!(insert.rows[0].as_slice(), &[placeholder(1), placeholder(2)]);
}

#[test]
fn test_write_placeholders_are_their_own_values() {
    let delete = delete_rows("DELETE FROM t WHERE id = $1 AND kind = 'x'");
    assert_eq!(
        delete.comparisons.as_slice(),
        &[
            TableConstraint {
                column: "id".into(),
                kind: ColumnConstraintKind::Comparison {
                    op: BinaryOp::Equal,
                    value: ConstraintValue::Placeholder(ParameterNumber::new(1)),
                },
            },
            comparison("kind", BinaryOp::Equal, LiteralValue::String("x".into())),
        ]
    );
    let update = update_rows("UPDATE t SET v = $2, w = 1 WHERE $1 < id");
    assert_eq!(
        update.where_comparisons.as_slice(),
        &[TableConstraint {
            column: "id".into(),
            kind: ColumnConstraintKind::Comparison {
                op: BinaryOp::GreaterThan,
                value: ConstraintValue::Placeholder(ParameterNumber::new(1)),
            },
        }]
    );
    assert_eq!(
        update.set.as_slice(),
        &[
            (EcoString::from("v"), placeholder(2)),
            (EcoString::from("w"), known(LiteralValue::Integer(1))),
        ]
    );
}

#[test]
fn test_insert_unknown_cells_are_none() {
    // Casts, expressions, and function calls are unknown values — never NULL.
    let insert = insert_rows("INSERT INTO t (a, b, c) VALUES ('2024-01-01'::date, 1 + 2, now())");
    assert_eq!(
        insert.rows[0].as_slice(),
        &[
            WriteValue::Unknown,
            WriteValue::Unknown,
            WriteValue::Unknown
        ]
    );
}

#[test]
fn test_insert_returning_stays_row_level() {
    let insert = insert_rows("INSERT INTO t (a) VALUES (1) RETURNING a");
    assert_eq!(insert.rows.len(), 1);
}

// ---------- INSERT degradation ladder ----------

#[test]
fn test_insert_degrades_to_table() {
    for sql in [
        // Omitted column list: needs catalog column order.
        "INSERT INTO t VALUES (1, 2)",
        // ON CONFLICT can touch existing rows.
        "INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING",
        "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 2",
        // Not row-enumerable.
        "INSERT INTO t (a) SELECT b FROM s",
        "INSERT INTO t DEFAULT VALUES",
        // Indirection writes part of a value.
        "INSERT INTO t (a[1]) VALUES (1)",
        // SELECT-only CTE feeding INSERT...SELECT.
        "WITH src AS (SELECT 1 AS b) INSERT INTO t (a) SELECT b FROM src",
    ] {
        assert_eq!(table_name(&classify_write(sql)).name, "t", "for {sql:?}");
    }
}

#[test]
fn test_insert_row_cap_degrades_to_table() {
    let rows: Vec<String> = (0..=INSERT_MAX_ROWS).map(|i| format!("({i})")).collect();
    let sql = format!("INSERT INTO t (a) VALUES {}", rows.join(", "));
    assert_eq!(table_name(&classify_write(&sql)).name, "t");

    let at_cap: Vec<String> = (0..INSERT_MAX_ROWS).map(|i| format!("({i})")).collect();
    let sql = format!("INSERT INTO t (a) VALUES {}", at_cap.join(", "));
    assert_eq!(insert_rows(&sql).rows.len(), INSERT_MAX_ROWS);
}

#[test]
fn test_insert_with_dml_cte_is_connection_scope() {
    // The CTE writes a different table than the INSERT target.
    let sql = "WITH moved AS (DELETE FROM src RETURNING a) INSERT INTO t (a) SELECT a FROM moved";
    assert!(matches!(classify_write(sql), WriteClass::Connection));
}

// ---------- Other DML ----------

#[test]
fn test_merge_is_table_scope() {
    let sql = "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN UPDATE SET b = s.b";
    assert_eq!(table_name(&classify_write(sql)).name, "t");
}

// ---------- UPDATE predicate + SET extraction (PGC-382) ----------

fn update_rows(sql: &str) -> std::sync::Arc<UpdateStatement> {
    match classify_write(sql) {
        WriteClass::UpdateRows(update) => update,
        other => panic!("expected UpdateRows for {sql:?}, got {other:?}"),
    }
}

#[test]
fn test_update_extracts_where_and_set() {
    let upd = update_rows("UPDATE t SET status = 'done', qty = 5 WHERE id = 5");
    assert_eq!(upd.relation.name, "t");
    assert_eq!(
        upd.where_comparisons.as_slice(),
        &[comparison("id", BinaryOp::Equal, LiteralValue::Integer(5))]
    );
    assert_eq!(
        upd.set.as_slice(),
        &[
            (
                EcoString::from("status"),
                known(LiteralValue::String("done".into()))
            ),
            (EcoString::from("qty"), known(LiteralValue::Integer(5))),
        ]
    );
}

#[test]
fn test_update_non_literal_set_is_unknown() {
    // An expression or column RHS: the post-update value is unknown.
    let upd = update_rows("UPDATE t SET v = v + 1, w = other WHERE id = 5");
    assert_eq!(
        upd.set.as_slice(),
        &[
            (EcoString::from("v"), WriteValue::Unknown),
            (EcoString::from("w"), WriteValue::Unknown),
        ]
    );
}

#[test]
fn test_update_non_extractable_is_table() {
    // No WHERE (whole table), FROM join, OR predicate → table-level opaque.
    for sql in [
        "UPDATE t SET a = 1",
        "UPDATE t SET a = 1 FROM s WHERE t.x = s.y",
        "UPDATE t SET a = 1 WHERE b = 1 OR c = 2",
    ] {
        assert_eq!(table_name(&classify_write(sql)).name, "t", "for {sql:?}");
    }
}

// ---------- DELETE predicate extraction (PGC-381) ----------

fn delete_rows(sql: &str) -> std::sync::Arc<DeleteStatement> {
    match classify_write(sql) {
        WriteClass::DeleteRows(delete) => delete,
        other => panic!("expected DeleteRows for {sql:?}, got {other:?}"),
    }
}

#[test]
fn test_delete_extracts_bare_column_predicate() {
    let del = delete_rows("DELETE FROM t WHERE id = 5 AND qty > 10");
    assert_eq!(del.relation.name, "t");
    assert_eq!(
        del.comparisons.as_slice(),
        &[
            comparison("id", BinaryOp::Equal, LiteralValue::Integer(5)),
            comparison("qty", BinaryOp::GreaterThan, LiteralValue::Integer(10)),
        ]
    );
}

#[test]
fn test_delete_flips_literal_op_column() {
    // `5 = id` normalizes to `id = 5`.
    let del = delete_rows("DELETE FROM t WHERE 5 = id");
    assert_eq!(
        del.comparisons.as_slice(),
        &[comparison("id", BinaryOp::Equal, LiteralValue::Integer(5))]
    );
}

#[test]
fn test_delete_non_extractable_predicate_is_table() {
    // OR, whole-table (no WHERE), function, cross-column, subquery, USING join →
    // table-level opaque, as before.
    for sql in [
        "DELETE FROM t WHERE a = 1 OR b = 2",
        "DELETE FROM t",
        "DELETE FROM t WHERE lower(a) = 'x'",
        "DELETE FROM t WHERE a = b",
        "DELETE FROM t WHERE id IN (SELECT id FROM s)",
        "DELETE FROM t USING s WHERE t.a = s.a",
        "DELETE FROM t WHERE id BETWEEN 1 AND 5",
    ] {
        assert_eq!(table_name(&classify_write(sql)).name, "t", "for {sql:?}");
    }
}

#[test]
fn test_delete_with_dml_cte_is_connection_scope() {
    let sql = "WITH x AS (INSERT INTO other (a) VALUES (1) RETURNING a) DELETE FROM t WHERE a = 1";
    assert!(matches!(classify_write(sql), WriteClass::Connection));
}

#[test]
fn test_update_with_dml_cte_is_connection_scope() {
    let sql = "WITH x AS (INSERT INTO other (a) VALUES (1) RETURNING a) UPDATE t SET a = 1";
    assert!(matches!(classify_write(sql), WriteClass::Connection));
}

#[test]
fn test_copy_classification() {
    assert_eq!(table_name(&classify_write("COPY t FROM STDIN")).name, "t");
    assert_read_only("COPY t TO STDOUT");
    assert_read_only("COPY (SELECT * FROM t) TO STDOUT");
}

#[test]
fn test_truncate_classification() {
    assert_eq!(table_name(&classify_write("TRUNCATE t")).name, "t");
    assert!(matches!(
        classify_write("TRUNCATE a, b"),
        WriteClass::Connection
    ));
}

// ---------- Transaction control and utilities ----------

#[test]
fn test_transaction_control_is_read_only() {
    for sql in [
        "BEGIN",
        "START TRANSACTION",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT sp",
        "RELEASE SAVEPOINT sp",
        "ROLLBACK TO SAVEPOINT sp",
    ] {
        assert_read_only(sql);
    }
}

#[test]
fn test_session_utilities_are_read_only() {
    for sql in [
        "SET search_path TO public",
        "SHOW search_path",
        "DISCARD ALL",
        "DEALLOCATE p",
        "CLOSE c",
        "FETCH ALL FROM c",
        "PREPARE p AS SELECT 1",
        "LISTEN chan",
        "UNLISTEN chan",
        "NOTIFY chan",
    ] {
        assert_read_only(sql);
    }
}

#[test]
fn test_two_phase_commit_classification() {
    // PREPARE TRANSACTION commits later — the entry must never be LSN-stamped.
    assert!(matches!(
        classify_write("PREPARE TRANSACTION 'gid'"),
        WriteClass::ConnectionUnstampable
    ));
    assert!(matches!(
        classify_write("COMMIT PREPARED 'gid'"),
        WriteClass::Connection
    ));
    assert!(matches!(
        classify_write("ROLLBACK PREPARED 'gid'"),
        WriteClass::Connection
    ));
}

#[test]
fn test_opaque_statements_are_connection_scope() {
    for sql in [
        // EXECUTE runs a prepared statement whose body may be DML.
        "EXECUTE p",
        "CALL do_things()",
        "DO $$ BEGIN NULL; END $$",
        "CREATE TABLE t (a int)",
        "ALTER TABLE t ADD COLUMN b int",
        "VACUUM t",
    ] {
        assert!(
            matches!(classify_write(sql), WriteClass::Connection),
            "for {sql:?}"
        );
    }
}

/// PGC-374: `EXPLAIN ANALYZE` executes its argument, so it is a write of
/// unknown scope. Any ANALYZE option not provably off counts as on.
#[test]
fn test_explain_analyze_is_connection_scope() {
    for sql in [
        "EXPLAIN ANALYZE INSERT INTO t (a) VALUES (1)",
        "EXPLAIN ANALYZE SELECT 1",
        "EXPLAIN (ANALYZE) DELETE FROM t",
        "EXPLAIN (ANALYZE, BUFFERS) UPDATE t SET a = 1",
        "EXPLAIN (analyze true) INSERT INTO t (a) VALUES (1)",
        "EXPLAIN (ANALYZE on) INSERT INTO t (a) VALUES (1)",
        "EXPLAIN (ANALYZE 1) INSERT INTO t (a) VALUES (1)",
        "EXPLAIN (BUFFERS, ANALYZE) EXECUTE p",
    ] {
        assert!(
            matches!(classify_write(sql), WriteClass::Connection),
            "for {sql:?}"
        );
    }
}

/// PGC-374: a plain `EXPLAIN` only plans its argument, even a DML one.
#[test]
fn test_explain_without_analyze_is_read_only() {
    for sql in [
        "EXPLAIN SELECT 1",
        "EXPLAIN INSERT INTO t (a) VALUES (1)",
        "EXPLAIN (VERBOSE, FORMAT JSON) DELETE FROM t",
        "EXPLAIN (ANALYZE false) INSERT INTO t (a) VALUES (1)",
        "EXPLAIN (ANALYZE off) UPDATE t SET a = 1",
        "EXPLAIN (ANALYZE 0) INSERT INTO t (a) VALUES (1)",
        "EXPLAIN EXECUTE p",
    ] {
        assert_read_only(sql);
    }
}

#[test]
fn test_multi_statement_errors() {
    assert!(matches!(
        classify("INSERT INTO t (a) VALUES (1); INSERT INTO t (a) VALUES (2)"),
        Err(AstError::MultipleStatements)
    ));
}

/// PGC-631: each statement of a text of several is classified as it is
/// alone, over the bytes of the text it spans.
#[test]
fn test_batch_statements_classify_in_order_with_their_spans() {
    let sql = "SET LOCAL app.tenant = '2' ;\n INSERT INTO t (a) VALUES (1); SELECT a FROM t";
    let statements = pg_query::parse_raw_scoped(sql, |tree| unsafe {
        statements_convert_raw(tree, sql.len())
    })
    .expect("parse sql");
    let texts: Vec<&str> = statements
        .iter()
        .map(|statement| {
            sql.get(statement.span.clone())
                .expect("span inside the text")
                .trim()
        })
        .collect();
    assert_eq!(
        texts,
        [
            "SET LOCAL app.tenant = '2'",
            "INSERT INTO t (a) VALUES (1)",
            "SELECT a FROM t"
        ]
    );
    let [setting, insert, select] = statements.as_slice() else {
        panic!("expected three statements, got {statements:?}");
    };
    assert!(matches!(
        &setting.statement,
        Ok(RawStatement::ReadOnlyUtility { custom_settings, .. }) if custom_settings.len() == 1
    ));
    assert!(matches!(
        &insert.statement,
        Ok(RawStatement::Write(WriteClass::InsertRows(_)))
    ));
    assert!(matches!(
        &select.statement,
        Ok(RawStatement::Select {
            converted: Ok(_),
            cte_write: None
        })
    ));

    for sql in ["", ";", "-- nothing"] {
        let statements = pg_query::parse_raw_scoped(sql, |tree| unsafe {
            statements_convert_raw(tree, sql.len())
        })
        .expect("parse sql");
        assert!(statements.is_empty(), "for {sql:?}");
    }
}

// ---------- SELECT roots ----------

#[test]
fn test_plain_select_has_no_write_class() {
    match classify("SELECT * FROM t WHERE a = 1") {
        Ok(RawStatement::Select {
            converted: Ok(_),
            cte_write: None,
        }) => {}
        other => panic!("expected converted Select, got {other:?}"),
    }
}

#[test]
fn test_select_with_dml_cte_is_a_write() {
    let sql = "WITH x AS (INSERT INTO t (a) VALUES (1) RETURNING a) SELECT * FROM x";
    match classify(sql) {
        Ok(RawStatement::Select {
            converted: Err(_),
            cte_write: Some(WriteClass::Table(rel)),
        }) => assert_eq!(rel.name, "t"),
        other => panic!("expected DML-CTE write, got {other:?}"),
    }
}

#[test]
fn test_select_with_two_dml_ctes_is_connection_scope() {
    let sql = "WITH x AS (INSERT INTO t (a) VALUES (1) RETURNING a), \
               y AS (DELETE FROM u RETURNING b) SELECT 1";
    match classify(sql) {
        Ok(RawStatement::Select {
            converted: Err(_),
            cte_write: Some(WriteClass::Connection),
        }) => {}
        other => panic!("expected connection-scope write, got {other:?}"),
    }
}

#[test]
fn test_unconvertible_select_with_select_ctes_is_not_a_write() {
    // WITH RECURSIVE fails conversion, but its CTEs are pure SELECTs.
    let sql = "WITH RECURSIVE r AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT * FROM r";
    match classify(sql) {
        Ok(RawStatement::Select {
            converted: Err(_),
            cte_write: None,
        }) => {}
        other => panic!("expected non-write failed Select, got {other:?}"),
    }
}

// ---------- Custom settings (PGC-113) ----------

fn custom_settings_of(sql: &str) -> Vec<CustomSettingEffect> {
    match classify(sql) {
        Ok(RawStatement::ReadOnlyUtility {
            custom_settings, ..
        }) => custom_settings.into_vec(),
        other => panic!("expected ReadOnlyUtility for {sql:?}, got {other:?}"),
    }
}

/// A `SET` of a dotted name carries the literal it sets, scoped; `RESET`,
/// `TO DEFAULT` and values the proxy cannot read as origin stores them
/// leave the value to a probe. Fixed settings are not custom.
#[test]
fn test_custom_setting_effects_of_set_and_reset() {
    let effect = |name: &str, value: Option<&str>, local: bool| CustomSettingEffect {
        name: name.into(),
        value: value.map(Into::into),
        parameter: None,
        local,
    };
    #[rustfmt::skip]
    let cases = [
        ("SET app.tenant = '7'", vec![effect("app.tenant", Some("7"), false)]),
        ("SET LOCAL app.tenant TO 8", vec![effect("app.tenant", Some("8"), true)]),
        ("SET App.Tenant = on", vec![effect("app.tenant", Some("on"), false)]),
        ("SET app.ratio = 1.50", vec![effect("app.ratio", None, false)]),
        ("SET app.list = a, b", vec![effect("app.list", None, false)]),
        ("RESET app.tenant", vec![effect("app.tenant", None, false)]),
        ("SET app.tenant TO DEFAULT", vec![effect("app.tenant", None, false)]),
        ("SET timezone = 'UTC'", vec![]),
        // An untracked built-in name is kept like a custom one: a policy may
        // read it, and its tracked value must not survive the SET.
        ("SET application_name = 'x'", vec![effect("application_name", Some("x"), false)]),
        ("RESET ALL", vec![]),
        ("DISCARD ALL", vec![]),
    ];
    for (sql, expected) in cases {
        assert_eq!(custom_settings_of(sql), expected, "{sql}");
    }
}

/// PGC-473: the prepared statement or cursor a statement names, with the
/// name as origin reads it.
#[test]
fn test_session_effect_of_statements_that_name_statements_and_portals() {
    use SessionEffect::{
        None, PortalClose, PortalUse, PortalsCloseAll, StatementClose, StatementPrepare,
        StatementUse, StatementsCloseAll,
    };
    #[rustfmt::skip]
    let cases = [
        ("PREPARE s1 AS SELECT 1", StatementPrepare("s1".into())),
        ("PREPARE s1 (int) AS SELECT $1", StatementPrepare("s1".into())),
        ("EXECUTE s1", StatementUse("s1".into())),
        ("EXECUTE s1(1, 'a')", StatementUse("s1".into())),
        ("EXPLAIN EXECUTE s1(1)", StatementUse("s1".into())),
        ("EXPLAIN (ANALYZE) EXECUTE s1(1)", StatementUse("s1".into())),
        ("CREATE TABLE t AS EXECUTE s1(1)", StatementUse("s1".into())),
        ("CREATE TEMP TABLE t AS EXECUTE s1(1) WITH NO DATA", StatementUse("s1".into())),
        ("DEALLOCATE s1", StatementClose("s1".into())),
        ("DEALLOCATE PREPARE s1", StatementClose("s1".into())),
        ("DEALLOCATE ALL", StatementsCloseAll),
        ("DEALLOCATE PREPARE ALL", StatementsCloseAll),
        ("DISCARD ALL", StatementsCloseAll),
        ("FETCH 1 FROM c1", PortalUse("c1".into())),
        ("FETCH BACKWARD ALL IN c1", PortalUse("c1".into())),
        ("MOVE NEXT FROM c1", PortalUse("c1".into())),
        ("CLOSE c1", PortalClose("c1".into())),
        ("CLOSE ALL", PortalsCloseAll),
        // The name as origin reads it: folded unless quoted.
        ("DEALLOCATE S1", StatementClose("s1".into())),
        ("DEALLOCATE \"S1\"", StatementClose("S1".into())),
        ("DEALLOCATE \"all\"", StatementClose("all".into())),
        ("CLOSE \"C 1\"", PortalClose("C 1".into())),
        ("DISCARD PLANS", None),
        ("DISCARD TEMP", None),
        ("EXPLAIN SELECT 1", None),
        ("CREATE TABLE t AS SELECT 1", None),
        ("SELECT 1", None),
        ("DECLARE c1 CURSOR FOR SELECT 1", None),
        ("DEALLOCATE s1; DEALLOCATE s2", None),
    ];
    for (sql, expected) in cases {
        let effect =
            pg_query::parse_raw_scoped(sql, |tree| unsafe { statement_session_effect_raw(tree) })
                .expect("parse sql");
        assert_eq!(effect, expected, "{sql}");
    }
}
