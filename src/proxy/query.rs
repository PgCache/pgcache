use std::sync::Arc;

use ecow::EcoString;
use smallvec::SmallVec;
use tokio_util::bytes::BytesMut;
use tracing::debug;

use super::ParseError;
use super::cacheability_memo::{CacheabilityCache, SqlTextHash};
use super::explain::{ExplainSpec, explain_spec_extract};
use crate::{
    cache::query::{
        CacheableQuery, DigestedQuery, query_tree_has_user_function,
        query_tree_has_volatile_function_except,
    },
    catalog::{FunctionCatalog, schema_is_builtin},
    query::ast::rope::{
        Body, Function, NodeKind, NodeRef, QueryTree, Scalar, Select, SelectItem, View,
    },
    query::ast::{
        AstError, LiteralValue, NodeId, RawBatchStatement, RawStatement, statement_convert_raw,
        statement_session_effect_raw, statements_convert_raw,
    },
    query::guc::Guc,
    query::write::{
        CustomSettingEffect, CustomSettingEffects, IsolationEffect, SessionEffect, SettingsEffect,
        StatementEffects, WriteClass,
    },
};

/// The select-list expressions origin evaluates once whenever it runs the
/// statement: those of a `SELECT` with nothing that can leave it without a
/// row (no FROM, WHERE, GROUP BY, HAVING, LIMIT, OFFSET, CTE or set
/// operation). An expression nested in one of them may be skipped (a `CASE`
/// branch, a `COALESCE` argument), as may any expression elsewhere.
fn select_items_certain(tree: &QueryTree) -> SmallVec<[NodeId; 4]> {
    let query = tree.root();
    let Body::Select(select) = query.body() else {
        return SmallVec::new();
    };
    let conditional = query.ctes().len() > 0 || query.has_limit() || select_row_conditional(select);
    if conditional {
        return SmallVec::new();
    }
    select
        .items()
        .into_iter()
        .flatten()
        .filter_map(|item| match item {
            SelectItem::Expr(item) => Some(item.expr().id()),
            SelectItem::Star(_) => None,
        })
        .collect()
}

/// Whether a clause of `select` can leave it without a row.
fn select_row_conditional(select: Select<'_>) -> bool {
    select.from().len() > 0
        || select.where_clause().is_some()
        || select.group_by().len() > 0
        || select.having().is_some()
}

/// The settings effect of the `set_config` calls in a converted statement:
/// each call with a literal name touches that setting (an untracked name is
/// a custom setting), scoped by a literal `is_local`; a bound or computed
/// `is_local` leaves the value unknown and lasting, the probe deciding. A
/// custom setting's value is read off the call (a literal, or a parameter
/// resolved at Execute) only where origin is certain to evaluate it
/// (PGC-695): a call it skips sets nothing and reports no error. A call
/// whose name is not a literal, or a `set_config` of another schema (a
/// user's function the text scan matched), may change anything. The caller
/// only asks when the text mentions `set_config`, so finding no call means
/// it hides somewhere the converter does not model and the answer is
/// likewise everything.
fn set_config_calls_scan(tree: &QueryTree) -> SetConfigScan {
    let certain = select_items_certain(tree);
    let calls = tree.root().node_ref().subtree().filter(|position| {
        matches!(position.kind(), NodeKind::Function { name, .. } if name.eq_ignore_ascii_case("set_config"))
    });
    let mut settings = SettingsEffect::NONE;
    let mut custom = CustomSettingEffects::new();
    let mut found = false;
    for position in calls {
        found = true;
        let Some(call) = set_config_call_effect(position, certain.contains(&position.id())) else {
            return SetConfigScan::unknown();
        };
        match call {
            SetConfigCall::Tracked(effect) => settings = settings.union(effect),
            SetConfigCall::Custom(effect) => custom.push(effect),
        }
    }
    if !found {
        return SetConfigScan::unknown();
    }
    // Every call named its setting: the isolation default is touched only
    // when one of them names it.
    let isolation = if settings.touches(Guc::DefaultTransactionIsolation) {
        IsolationEffect::SessionUnknown
    } else {
        IsolationEffect::None
    };
    SetConfigScan {
        isolation,
        settings,
        custom,
        tracked: true,
    }
}

/// What one `set_config` call sets.
enum SetConfigCall {
    Tracked(SettingsEffect),
    Custom(CustomSettingEffect),
}

/// What the `set_config` call at `position` sets; `None` when it may change
/// anything. `certain` is whether origin is certain to evaluate the call.
fn set_config_call_effect(position: NodeRef<'_>, certain: bool) -> Option<SetConfigCall> {
    let NodeKind::Function { schema, .. } = position.kind() else {
        return None;
    };
    if !schema_is_builtin(schema.as_deref()) {
        return None;
    }
    let mut args = Function::from_ref(position).args();
    let Some(LiteralValue::String(name)) = args.next().and_then(|arg| arg.literal()) else {
        return None;
    };
    let value = args.next();
    let local = match args.next().and_then(|arg| arg.literal()) {
        Some(LiteralValue::Boolean(local)) => Some(*local),
        _ => None,
    };
    Some(match Guc::parse(name.as_str()) {
        Some(guc) => SetConfigCall::Tracked(SettingsEffect::guc(guc, local.unwrap_or(false))),
        None => {
            // Without a literal `is_local` the scope is unknown, and so is
            // the setting.
            let value = value.filter(|_| local.is_some() && certain);
            SetConfigCall::Custom(custom_setting_effect(name, value, local.unwrap_or(false)))
        }
    })
}

/// A `set_config` of the custom setting `name` to `value`, when the value
/// is one the proxy may read off the call.
fn custom_setting_effect(
    name: &EcoString,
    value: Option<Scalar<'_>>,
    local: bool,
) -> CustomSettingEffect {
    let parameter = value.and_then(|value| value.placeholder());
    let value = match value.and_then(|value| value.literal()) {
        Some(LiteralValue::String(value)) => Some(value.clone()),
        _ => None,
    };
    CustomSettingEffect {
        name: name.to_ascii_lowercase(),
        value,
        parameter,
        local,
    }
}

/// What a statement's `set_config` calls may do to the session: the
/// isolation default, the tracked settings and the custom settings they
/// name, and whether every call named its setting by a literal (`tracked`);
/// otherwise anything may have changed.
struct SetConfigScan {
    isolation: IsolationEffect,
    settings: SettingsEffect,
    custom: CustomSettingEffects,
    /// Such a call is then no write: it changes no table.
    tracked: bool,
}

impl SetConfigScan {
    /// `set_config` can hide in any forwarded statement (a SELECT, a DO
    /// block, a CALL); a text scan is the conservative catch-all, and a
    /// false positive only costs a re-probe. A converted SELECT narrows it
    /// to the settings its calls name (PGC-287).
    fn of_statement(sql: &str, select: Option<&QueryTree>) -> Self {
        if !sql_mentions_set_config(sql) {
            return Self {
                isolation: IsolationEffect::None,
                settings: SettingsEffect::NONE,
                custom: CustomSettingEffects::new(),
                tracked: false,
            };
        }
        select.map_or_else(Self::unknown, set_config_calls_scan)
    }

    fn unknown() -> Self {
        Self {
            isolation: IsolationEffect::SessionUnknown,
            settings: SettingsEffect::all(),
            custom: CustomSettingEffects::new(),
            tracked: false,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum ForwardReason {
    UnsupportedStatement,
    UncacheableSelect,
    Invalid,
}

/// Map an AST conversion failure to its forward reason (metric bucket).
fn ast_error_forward_reason(ast_error: &AstError) -> ForwardReason {
    match ast_error {
        AstError::UnsupportedStatement { .. } => {
            // Not a SELECT statement (INSERT, UPDATE, DELETE, DDL, etc.)
            ForwardReason::UnsupportedStatement
        }
        AstError::UnsupportedSelectFeature { .. }
        | AstError::UnsupportedFeature { .. }
        | AstError::UnsupportedJoinType
        | AstError::UnsupportedSubLinkType { .. }
        | AstError::WhereParseError(_) => {
            debug!(%ast_error, "forwarding query: AST conversion failed");
            ForwardReason::UncacheableSelect
        }
        AstError::MultipleStatements
        | AstError::MissingStatement
        | AstError::ParseError { .. }
        | AstError::InvalidTableRef => {
            debug!(%ast_error, "forwarding query: invalid");
            ForwardReason::Invalid
        }
    }
}

/// Verdict from [`analyze`]. Cloned cheaply from the memo on a hit (`CacheCheck`
/// and `Explain` are `Arc`s; `Forward` is `Copy`).
#[derive(Clone)]
pub(super) enum Action {
    /// A forwarded statement, with everything it does to the connection's
    /// tracked state (write log, isolation, block boundary).
    Forward(ForwardReason, StatementEffects),
    /// A forwarded text of several statements, or of none, with what each
    /// does in the order origin runs them (PGC-631).
    ForwardBatch(Arc<[StatementEffects]>),
    CacheCheck(DigestedQuery),
    /// `SELECT pgcache_explain(...)` — route to the cache to explain a cached
    /// query's cache-side plan rather than forward to origin (PGC-345).
    Explain(Arc<ExplainSpec>),
}

#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub(super) async fn handle_query(
    data: &BytesMut,
    cacheability_cache: &mut CacheabilityCache,
    function_catalog: &Arc<FunctionCatalog>,
) -> Result<Action, ParseError> {
    let query = query_sql_extract(data).ok_or(ParseError::InvalidUtf8)?;
    analyze(query, cacheability_cache, function_catalog)
}

/// Whether the statement text contains a `set_config` call (case-insensitive),
/// which can change any GUC — including the isolation default — from inside a
/// query.
fn sql_mentions_set_config(sql: &str) -> bool {
    const NEEDLE: &[u8] = b"set_config";
    sql.as_bytes()
        .windows(NEEDLE.len())
        .any(|window| window.eq_ignore_ascii_case(NEEDLE))
}

/// Extract the SQL text from a simple-query (`Q`) frame: tag (1) + length (4) +
/// the null-terminated query string. Returns `None` on a malformed frame or
/// non-UTF-8 body.
pub(super) fn query_sql_extract(data: &BytesMut) -> Option<&str> {
    let len_bytes: [u8; 4] = data.get(1..5).and_then(|s| s.try_into().ok())?;
    let msg_len = u32::from_be_bytes(len_bytes) as usize;
    data.get(5..msg_len).and_then(|b| str::from_utf8(b).ok())
}

/// Cacheability analysis for a SQL string, memoized on a hash of the text. On a
/// hit the parse/convert/classify work is skipped entirely. Shared by the
/// simple-query and extended (Parse) paths.
///
/// Two tiers. The per-connection LRU is the hot path and needs no
/// synchronization. On a miss the shared [`CacheabilityStore`] is consulted,
/// which costs a sharded-map lookup and an `Arc` clone rather than a
/// re-analysis; only a miss in both tiers parses. The verdict is interned there
/// so every connection shares one payload.
pub(super) fn analyze(
    sql: &str,
    cacheability_cache: &mut CacheabilityCache,
    function_catalog: &Arc<FunctionCatalog>,
) -> Result<Action, ParseError> {
    cacheability_cache.catalog_reconcile(function_catalog);
    cacheability_cache.epoch_reconcile();

    let key = SqlTextHash::of(sql);
    if let Some(action) = cacheability_cache.lookup(key) {
        return Ok(action);
    }

    // Build the tree straight off the raw parse tree, skipping the protobuf
    // serialize/decode round-trip (PGC-192). This is the only parse/convert; the
    // explain interception, cacheability classification, and write
    // classification (PGC-124) all read this one pass.
    let parsed = pg_query::parse_raw_scoped(sql, |tree| unsafe {
        match statement_convert_raw(tree, sql.len()) {
            Err(AstError::MultipleStatements) => {
                Parsed::Batch(statements_convert_raw(tree, sql.len()))
            }
            converted => Parsed::One(converted, statement_session_effect_raw(tree)),
        }
    })?;
    let action = match parsed {
        Parsed::One(converted, session) => {
            statement_action(sql, converted, session, function_catalog)
        }
        Parsed::Batch(statements) => batch_action(sql, statements, function_catalog),
    };

    // Don't memoize writes: DML text is almost always unique (fresh literals
    // per statement), so a write entry would rarely be re-hit, and its class
    // can carry a per-statement payload (INSERT rows). Interning them would
    // grow the per-connection memo and the shared store with data they never
    // serve. Reads intern as before.
    let writes = match &action {
        Action::Forward(_, effects) => effects.write.is_some(),
        Action::ForwardBatch(effects) => effects.iter().any(|effects| effects.write.is_some()),
        Action::CacheCheck(_) | Action::Explain(_) => false,
    };
    if writes {
        return Ok(action);
    }
    Ok(cacheability_cache.intern(key, action))
}

/// What the parse made of a statement text.
enum Parsed {
    One(Result<RawStatement, AstError>, SessionEffect),
    /// Several statements, or none.
    Batch(Vec<RawBatchStatement>),
}

/// The verdict for a text of several statements. Origin runs them as one
/// request, so the text is forwarded whole; what it leaves behind is what
/// each statement would leave sent alone, in order, a read the cache would
/// have served alone leaving nothing (PGC-631). A prepared statement or
/// cursor a statement names is not followed (ADR-075).
fn batch_action(
    sql: &str,
    statements: Vec<RawBatchStatement>,
    function_catalog: &Arc<FunctionCatalog>,
) -> Action {
    debug!("forwarding query: several statements");
    let effects: Vec<StatementEffects> = statements
        .into_iter()
        .map(|statement| {
            let text = sql.get(statement.span).unwrap_or(sql);
            let action = statement_action(
                text,
                statement.statement,
                SessionEffect::None,
                function_catalog,
            );
            match action {
                Action::Forward(_, effects) => effects,
                Action::CacheCheck(_) | Action::Explain(_) | Action::ForwardBatch(_) => {
                    StatementEffects::default()
                }
            }
        })
        .collect();
    Action::ForwardBatch(effects.into())
}

/// The verdict for one statement: `sql` is its text, `converted` what the
/// converter made of it and `session` the prepared statement or cursor it
/// names.
fn statement_action(
    sql: &str,
    converted: Result<RawStatement, AstError>,
    session: SessionEffect,
    function_catalog: &Arc<FunctionCatalog>,
) -> Action {
    let select = if let Ok(RawStatement::Select {
        converted: Ok(query),
        ..
    }) = &converted
    {
        Some(query)
    } else {
        None
    };
    let scan = SetConfigScan::of_statement(sql, select);
    let isolation = scan.isolation;
    let mut action = match converted {
        Ok(RawStatement::Select {
            converted: Ok(query),
            ..
        }) => select_action(&query, &scan, function_catalog),
        Ok(RawStatement::Select {
            converted: Err(ast_error),
            cte_write,
        }) => {
            // A data-modifying CTE: the "select" writes. Without one there
            // is no converted tree to scan for volatile (writing) functions,
            // and a partial raw-tree scan would be unsound in exactly the
            // way it is meant to prevent — so the failure direction is
            // "assume it wrote", the same policy as a parse failure
            // (PGC-449). Conversion failures are rare, exotic SELECTs;
            // the converted-but-uncacheable arm keeps the precise scan.
            let class = cte_write.unwrap_or(WriteClass::Connection);
            Action::Forward(
                ast_error_forward_reason(&ast_error),
                write_effects(class, isolation),
            )
        }
        Ok(RawStatement::Write(class)) => Action::Forward(
            ForwardReason::UnsupportedStatement,
            write_effects(class, isolation),
        ),
        Ok(RawStatement::ReadOnlyUtility {
            transaction,
            isolation: statement_isolation,
            settings,
            custom_settings,
        }) => Action::Forward(
            ForwardReason::UnsupportedStatement,
            // Only a whitelisted utility carries a parsed effect; the
            // set_config scan still applies (a SET can't call it, so this is
            // just the general rule).
            StatementEffects::read_only(isolation_or(statement_isolation, isolation), transaction)
                .with_settings(settings)
                .with_custom_settings(custom_settings),
        ),
        Err(ast_error) => Action::Forward(
            ast_error_forward_reason(&ast_error),
            StatementEffects::read_only(isolation, None),
        ),
    };
    if let Action::Forward(_, effects) = &mut action {
        effects.settings = effects.settings.union(scan.settings);
        effects.custom_settings.extend(scan.custom);
        effects.session = session;
    }
    action
}

/// `statement` unless the statement states no isolation effect.
fn isolation_or(statement: IsolationEffect, scanned: IsolationEffect) -> IsolationEffect {
    if statement == IsolationEffect::None {
        scanned
    } else {
        statement
    }
}

/// The effects of a write. One the proxy cannot attribute to tables (CALL,
/// DO, a user's volatile function, DDL) may run code that changes the
/// session's settings or role, and nothing in the statement text says so.
fn write_effects(class: WriteClass, isolation: IsolationEffect) -> StatementEffects {
    let unattributed = matches!(class, WriteClass::Connection);
    let mut effects = StatementEffects::write(class, isolation);
    if unattributed {
        effects.settings = SettingsEffect::all();
        effects.isolation = isolation_or(effects.isolation, IsolationEffect::SessionUnknown);
    }
    effects
}

/// The verdict for a SELECT the converter took.
fn select_action(
    query: &QueryTree,
    scan: &SetConfigScan,
    function_catalog: &Arc<FunctionCatalog>,
) -> Action {
    // `SELECT pgcache_explain(...)` is intercepted before cacheability
    // classification (it would otherwise be an uncacheable unknown
    // function) and routed to the cache to explain a cached plan.
    if let Some(spec) = explain_spec_extract(query) {
        return Action::Explain(Arc::new(spec));
    }
    match CacheableQuery::classify(query, function_catalog.as_ref()) {
        Ok(cacheable_query) => Action::CacheCheck(DigestedQuery::new(cacheable_query)),
        Err(cacheability_error) => {
            debug!(%cacheability_error, "uncacheable SELECT");
            Action::Forward(
                ForwardReason::UncacheableSelect,
                uncacheable_select_effects(query, scan, function_catalog),
            )
        }
    }
}

/// A volatile (or unknown) function anywhere in the query can modify the
/// database, so an uncacheable SELECT carrying one is a potential write
/// (PGC-124). Scanned only once the query is known uncacheable — the
/// cacheable path never pays for it.
fn uncacheable_select_effects(
    query: &QueryTree,
    scan: &SetConfigScan,
    function_catalog: &Arc<FunctionCatalog>,
) -> StatementEffects {
    let exempt = scan.tracked.then_some("set_config");
    if !query_tree_has_volatile_function_except(query, function_catalog, exempt) {
        return StatementEffects::read_only(scan.isolation, None);
    }
    // Volatile calls that are all PostgreSQL's own (`now()`, `nextval()`)
    // run no user code.
    if query_tree_has_user_function(query, function_catalog) {
        write_effects(WriteClass::Connection, scan.isolation)
    } else {
        StatementEffects::write(WriteClass::Connection, scan.isolation)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::wildcard_enum_match_arm)]

    use std::sync::Arc;

    use super::*;
    use crate::catalog::FunctionVolatility;
    use crate::proxy::cacheability_memo::CACHEABILITY_MEMO_CAPACITY;
    use crate::proxy::cacheability_store::CacheabilityStore;
    use crate::query::ast::ParameterNumber;
    use crate::query::write::TransactionBoundary;

    fn empty_catalog() -> Arc<FunctionCatalog> {
        Arc::new(FunctionCatalog::default())
    }

    /// Two connections analyzing the same text must share one interned payload.
    /// This is the defect behind GitHub issue #4: previously each connection
    /// called `Arc::new` on its own analysis, so N connections retained N ASTs.
    #[test]
    fn test_repeat_text_across_connections_interns_once() {
        let store = Arc::new(CacheabilityStore::new());
        let fv = empty_catalog();
        let sql = "SELECT a FROM t WHERE id = 1";

        let mut first = CacheabilityCache::new(Arc::clone(&store));
        let mut second = CacheabilityCache::new(Arc::clone(&store));

        let a = analyze(sql, &mut first, &fv).expect("analyze on the first connection");
        let b = analyze(sql, &mut second, &fv).expect("analyze on the second connection");

        let (Action::CacheCheck(a), Action::CacheCheck(b)) = (a, b) else {
            panic!("expected a cacheable verdict for a plain SELECT");
        };
        assert!(
            Arc::ptr_eq(a.cacheable(), b.cacheable()),
            "both connections must share one interned payload"
        );
    }

    /// Distinct texts must not accumulate past the per-connection bound, and
    /// what falls out must be released so the store can reclaim it. Without a
    /// bound a pooled connection accumulates every text it ever sees.
    #[test]
    fn test_memo_is_bounded_and_releases_on_eviction() {
        let store = Arc::new(CacheabilityStore::new());
        let fv = empty_catalog();
        let mut memo = CacheabilityCache::new(Arc::clone(&store));

        let overshoot = CACHEABILITY_MEMO_CAPACITY.get() * 2;
        for i in 0..overshoot {
            let sql = format!("SELECT a FROM t WHERE id = {i}");
            analyze(&sql, &mut memo, &fv).expect("analyze a distinct literal");
        }

        assert_eq!(
            memo.entry_count(),
            CACHEABILITY_MEMO_CAPACITY.get(),
            "per-connection memo must stay at its cap"
        );
        assert_eq!(
            store.len(),
            CACHEABILITY_MEMO_CAPACITY.get(),
            "evicted texts must be released, not retained by the store"
        );
    }

    /// Closing a connection releases everything it held, so nothing survives a
    /// connection's lifetime unless another connection still wants it.
    #[test]
    fn test_connection_close_reclaims_its_entries() {
        let store = Arc::new(CacheabilityStore::new());
        let fv = empty_catalog();

        let mut memo = CacheabilityCache::new(Arc::clone(&store));
        analyze("SELECT a FROM t WHERE id = 1", &mut memo, &fv).expect("analyze");
        analyze("SELECT a FROM t WHERE id = 2", &mut memo, &fv).expect("analyze");
        assert_eq!(store.len(), 2);

        drop(memo);
        assert_eq!(
            store.len(),
            0,
            "closing the connection reclaims its entries"
        );
    }

    /// A text two connections share survives one of them closing.
    #[test]
    fn test_shared_entry_survives_one_connection_closing() {
        let store = Arc::new(CacheabilityStore::new());
        let fv = empty_catalog();
        let sql = "SELECT a FROM t WHERE id = 1";

        let mut first = CacheabilityCache::new(Arc::clone(&store));
        let mut second = CacheabilityCache::new(Arc::clone(&store));
        analyze(sql, &mut first, &fv).expect("analyze");
        analyze(sql, &mut second, &fv).expect("analyze");

        drop(first);
        assert_eq!(store.len(), 1, "the other connection still references it");
        drop(second);
        assert_eq!(store.len(), 0);
    }

    /// A pressure drop must actually free: clearing the store alone frees
    /// nothing while connections still hold handles, so connections drain on
    /// the epoch move.
    #[test]
    fn test_pressure_drop_drains_connection_memos() {
        let store = Arc::new(CacheabilityStore::new());
        let fv = empty_catalog();
        let mut memo = CacheabilityCache::new(Arc::clone(&store));
        analyze("SELECT a FROM t WHERE id = 1", &mut memo, &fv).expect("analyze");

        store.pressure_observed(true);
        assert_eq!(store.len(), 0, "store cleared");
        assert_eq!(memo.entry_count(), 1, "connection has not noticed yet");

        // Next query on that connection reconciles the epoch and drains.
        analyze("SELECT a FROM t WHERE id = 2", &mut memo, &fv).expect("analyze");
        assert_eq!(memo.entry_count(), 1, "drained, then re-populated with one");
        assert_eq!(store.len(), 1);
    }

    /// A catalog change drops the interned verdicts once for the process: the
    /// first connection to bring the new catalog clears the store, the others
    /// find it noted and keep what has been re-interned since.
    #[test]
    fn test_catalog_change_drops_verdicts_once() {
        let store = Arc::new(CacheabilityStore::new());
        let first_catalog = empty_catalog();
        let mut first = CacheabilityCache::new(Arc::clone(&store));
        let mut second = CacheabilityCache::new(Arc::clone(&store));
        analyze("SELECT a FROM t WHERE id = 1", &mut first, &first_catalog).expect("analyze");
        analyze("SELECT a FROM t WHERE id = 2", &mut second, &first_catalog).expect("analyze");
        assert_eq!(store.len(), 2);

        let second_catalog = empty_catalog();
        analyze("SELECT a FROM t WHERE id = 1", &mut first, &second_catalog).expect("analyze");
        assert_eq!(store.len(), 1, "dropped, then one re-interned");
        analyze("SELECT a FROM t WHERE id = 2", &mut second, &second_catalog).expect("analyze");
        assert_eq!(store.len(), 2, "the second connection does not drop again");

        let mut fresh = CacheabilityCache::new(Arc::clone(&store));
        analyze("SELECT a FROM t WHERE id = 3", &mut fresh, &second_catalog).expect("analyze");
        assert_eq!(
            store.len(),
            3,
            "a new connection on the current catalog keeps the store"
        );
    }

    fn analyze_fresh(sql: &str, fv: &Arc<FunctionCatalog>) -> Action {
        let store = Arc::new(CacheabilityStore::new());
        analyze(sql, &mut CacheabilityCache::new(store), fv).expect("analyze sql")
    }

    #[test]
    fn test_analyze_dml_classifies_as_write() {
        let fv = empty_catalog();
        match analyze_fresh("INSERT INTO t (a) VALUES (1)", &fv) {
            Action::Forward(
                ForwardReason::UnsupportedStatement,
                StatementEffects {
                    write: Some(WriteClass::InsertRows(_)),
                    ..
                },
            ) => {}
            other => panic!(
                "expected InsertRows write, got {:?}",
                discriminant_name(&other)
            ),
        }
        // No WHERE → whole-table opaque.
        match analyze_fresh("UPDATE t SET a = 1", &fv) {
            Action::Forward(
                ForwardReason::UnsupportedStatement,
                StatementEffects {
                    write: Some(WriteClass::Table(_)),
                    ..
                },
            ) => {}
            other => panic!("expected Table write, got {:?}", discriminant_name(&other)),
        }
        match analyze_fresh("UPDATE t SET a = 1 WHERE id = 2", &fv) {
            Action::Forward(
                ForwardReason::UnsupportedStatement,
                StatementEffects {
                    write: Some(WriteClass::UpdateRows(_)),
                    ..
                },
            ) => {}
            other => panic!(
                "expected UpdateRows write, got {:?}",
                discriminant_name(&other)
            ),
        }
        match analyze_fresh("DELETE FROM t WHERE id = 1", &fv) {
            Action::Forward(
                ForwardReason::UnsupportedStatement,
                StatementEffects {
                    write: Some(WriteClass::DeleteRows(_)),
                    ..
                },
            ) => {}
            other => panic!(
                "expected DeleteRows write, got {:?}",
                discriminant_name(&other)
            ),
        }
    }

    fn settings_of(sql: &str) -> SettingsEffect {
        match analyze_fresh(sql, &now_catalog()) {
            Action::Forward(_, effects) => effects.settings,
            _ => panic!("expected a forward for {sql:?}"),
        }
    }

    /// A catalog knowing `now()` as the volatile builtin it is.
    fn now_catalog() -> Arc<FunctionCatalog> {
        Arc::new(FunctionCatalog::test_builtins([(
            "now",
            FunctionVolatility::Volatile,
        )]))
    }

    /// PGC-287: a literal `set_config` names the setting it changes and its
    /// scope; anything less certain may change every tracked setting.
    #[test]
    fn test_analyze_settings_effect_of_set_config() {
        #[rustfmt::skip]
        let cases = [
            ("SELECT set_config('timezone', 'UTC', true)", SettingsEffect::guc(Guc::TimeZone, true)),
            ("SELECT set_config('search_path', 'a', false), set_config('role', 'r', false)",
             SettingsEffect::guc(Guc::SearchPath, false).union(SettingsEffect::guc(Guc::Role, false))),
            // Untracked names are no effect; a non-literal name may be anything.
            ("SELECT set_config('request.jwt.claims', '{}', true)", SettingsEffect::NONE),
            ("SELECT set_config($1, 'x', false)", SettingsEffect::all()),
            ("SELECT app.set_config('timezone', 'x', false)", SettingsEffect::all()),
            // Hidden from the converter: the text scan's answer stands.
            ("DO $$ BEGIN PERFORM SET_CONFIG('x', 'y', false); END $$", SettingsEffect::all()),
            ("SELECT now()", SettingsEffect::NONE),
            ("SET LOCAL search_path = a", SettingsEffect::guc(Guc::SearchPath, true)),
        ];
        for (sql, expected) in cases {
            assert_eq!(settings_of(sql), expected, "{sql}");
        }
        assert!(StatementEffects::unknown().settings.all);
    }

    fn custom_settings_of(sql: &str) -> Vec<CustomSettingEffect> {
        match analyze_fresh(sql, &empty_catalog()) {
            Action::Forward(_, effects) => effects.custom_settings.into_vec(),
            _ => panic!("expected a forward for {sql:?}"),
        }
    }

    /// PGC-113: a literal `set_config` of a dotted name carries the custom
    /// setting and its value when that is a literal; a `SET` of one likewise.
    #[test]
    fn test_analyze_custom_setting_effects() {
        let effect = |name: &str, value: Option<&str>, local: bool| CustomSettingEffect {
            name: name.into(),
            value: value.map(Into::into),
            parameter: None,
            local,
        };
        let bound = CustomSettingEffect {
            name: "app.tenant".into(),
            value: None,
            parameter: Some(ParameterNumber::new(1)),
            local: false,
        };
        #[rustfmt::skip]
        let cases = [
            ("SELECT set_config('request.jwt.claims', '{}', true)", vec![effect("request.jwt.claims", Some("{}"), true)]),
            ("SELECT set_config('app.tenant', $1, false)", vec![bound]),
            ("SELECT pg_catalog.set_config('app.tenant', '7', false)", vec![effect("app.tenant", Some("7"), false)]),
            // A bound `is_local` leaves the value unknown and lasting.
            ("SELECT set_config('app.tenant', '7', $1)", vec![effect("app.tenant", None, false)]),
            // A user's `set_config` is no settings call the proxy tracks.
            ("SELECT app.set_config('app.tenant', '7', true)", vec![]),
            ("SELECT set_config('timezone', 'UTC', true)", vec![]),
            ("SET app.tenant = '7'", vec![effect("app.tenant", Some("7"), false)]),
            ("SELECT now()", vec![]),
        ];
        for (sql, expected) in cases {
            assert_eq!(custom_settings_of(sql), expected, "{sql}");
        }
    }

    /// PGC-695: a `set_config` value is read off the call only where origin
    /// is certain to evaluate it, as a select-list item of a `SELECT` that
    /// always yields its row. Anywhere else the setting is named without a
    /// value, for the probe to read.
    #[test]
    fn test_analyze_set_config_value_only_where_the_call_must_run() {
        let call = "set_config('app.tenant', '7', false)";
        let stated = |sql: &str| {
            custom_settings_of(sql)
                .into_iter()
                .map(|effect| {
                    (
                        effect.value.is_some() || effect.parameter.is_some(),
                        effect.local,
                    )
                })
                .collect::<Vec<_>>()
        };
        let certain = [
            format!("SELECT {call}"),
            format!("SELECT {call} AS tenant, 1"),
            format!("SELECT DISTINCT {call} ORDER BY 1"),
            "SELECT set_config('app.tenant', $1, false)".to_owned(),
            format!("SELECT {call}, 1/(SELECT 0)"),
        ];
        for sql in certain {
            assert_eq!(stated(&sql), vec![(true, false)], "{sql}");
        }
        let skippable = [
            format!("SELECT {call} WHERE false"),
            format!("SELECT {call} FROM t WHERE id = 99"),
            format!("SELECT {call} FROM t"),
            format!("SELECT {call} LIMIT 0"),
            format!("SELECT {call} OFFSET 1"),
            format!("SELECT {call} HAVING false"),
            format!("SELECT CASE WHEN false THEN {call} END"),
            format!("SELECT coalesce('x', {call})"),
            format!("SELECT ({call})::text"),
            format!("SELECT (SELECT {call})"),
            format!("WITH x AS (SELECT {call}) SELECT 1"),
            format!("WITH x AS (SELECT 1) SELECT {call}"),
            format!("SELECT {call} UNION ALL SELECT 'x'"),
            "SELECT set_config('app.tenant', $1, false) WHERE false".to_owned(),
        ];
        for sql in skippable {
            assert_eq!(stated(&sql), vec![(false, false)], "{sql}");
        }
        assert_eq!(
            stated("SELECT set_config('app.tenant', '7', true) FROM t WHERE id = 99"),
            vec![(false, true)],
            "the scope is still the call's"
        );
        // Each call by its own position.
        assert_eq!(
            stated(&format!(
                "SELECT {call}, coalesce('x', set_config('app.region', 'eu', true))"
            )),
            vec![(true, false), (false, true)]
        );
    }

    #[test]
    fn test_analyze_isolation_effects() {
        // (sql, the forward's reason, write class and isolation effect)
        #[rustfmt::skip]
        let cases = [
            ("SELECT set_config('default_transaction_isolation', 'serializable', false)",
             "UncacheableSelect write=None isolation=SessionUnknown"),
            ("SELECT set_config('app.tenant', '7', true)",
             "UncacheableSelect write=None isolation=None"),
            ("SELECT app.set_config('app.tenant', '7', true)",
             "UncacheableSelect write=Some(Connection) isolation=SessionUnknown"),
            ("DO $$ BEGIN PERFORM SET_CONFIG('x', 'y', false); END $$",
             "UnsupportedStatement write=Some(Connection) isolation=SessionUnknown"),
            ("BEGIN ISOLATION LEVEL SERIALIZABLE",
             "UnsupportedStatement write=None isolation=Transaction(Serializable)"),
            ("SET search_path TO public",
             "UnsupportedStatement write=None isolation=None"),
            ("SELECT * FROM t WHERE id = 1", "CacheCheck"),
        ];
        for (sql, expected) in cases {
            assert_eq!(
                action_described(&analyze_fresh(sql, &empty_catalog())),
                expected,
                "{sql}"
            );
        }
    }

    #[test]
    fn test_analyze_txn_control_is_plain_forward() {
        let fv = empty_catalog();
        for sql in ["BEGIN", "COMMIT", "SET search_path TO public"] {
            assert!(
                matches!(
                    analyze_fresh(sql, &fv),
                    Action::Forward(ForwardReason::UnsupportedStatement, _)
                ),
                "for {sql:?}"
            );
        }
    }

    #[test]
    fn test_analyze_volatile_where_function_is_a_write() {
        // Unknown and volatile functions in WHERE can modify the database;
        // stable ones cannot (PGC-124).
        let fv = Arc::new(FunctionCatalog::test_builtins([
            ("f_volatile", FunctionVolatility::Volatile),
            ("f_stable", FunctionVolatility::Stable),
        ]));

        for sql in [
            "SELECT * FROM t WHERE f_volatile(a) = 1",
            "SELECT * FROM t WHERE f_unknown(a) = 1",
        ] {
            assert!(
                matches!(
                    analyze_fresh(sql, &fv),
                    Action::Forward(
                        ForwardReason::UncacheableSelect,
                        StatementEffects {
                            write: Some(WriteClass::Connection),
                            ..
                        }
                    )
                ),
                "for {sql:?}"
            );
        }
        assert!(matches!(
            analyze_fresh("SELECT * FROM t WHERE f_stable(a) = 1", &fv),
            Action::Forward(
                ForwardReason::UncacheableSelect,
                StatementEffects { write: None, .. }
            )
        ));
    }

    /// A LIMIT pgcache cannot serve still converts, so the statement is a
    /// plain uncacheable read and not an assumed write (PGC-640, PGC-643);
    /// a volatile call inside the LIMIT is still found.
    #[test]
    fn test_analyze_unsupported_limit_is_a_read() {
        let fv = Arc::new(FunctionCatalog::test_builtins([(
            "f_volatile",
            FunctionVolatility::Volatile,
        )]));
        for sql in [
            "SELECT * FROM t LIMIT $1 + 1",
            "SELECT * FROM t LIMIT $1::int OFFSET ($2 - 1) * $1",
            "SELECT * FROM t LIMIT 2.5",
            "SELECT * FROM t ORDER BY a FETCH FIRST 2 ROWS WITH TIES",
        ] {
            assert!(
                matches!(
                    analyze_fresh(sql, &fv),
                    Action::Forward(
                        ForwardReason::UncacheableSelect,
                        StatementEffects { write: None, .. }
                    )
                ),
                "for {sql:?}"
            );
        }
        assert!(matches!(
            analyze_fresh("SELECT * FROM t LIMIT f_volatile(1)", &fv),
            Action::Forward(
                ForwardReason::UncacheableSelect,
                StatementEffects {
                    write: Some(WriteClass::Connection),
                    ..
                }
            )
        ));
        assert!(matches!(
            analyze_fresh("SELECT * FROM t LIMIT ALL", &fv),
            Action::CacheCheck(_)
        ));
    }

    #[test]
    fn test_analyze_volatile_nested_in_stable_is_a_write() {
        // A volatile nested inside a stable function still executes and can
        // modify the DB. The cacheability check short-circuits on the outer
        // stable, so write detection must walk the whole tree independently.
        let fv = Arc::new(FunctionCatalog::test_builtins([
            ("f_volatile", FunctionVolatility::Volatile),
            ("f_stable", FunctionVolatility::Stable),
        ]));

        assert!(
            matches!(
                analyze_fresh("SELECT * FROM t WHERE f_stable(f_volatile(a)) = 1", &fv),
                Action::Forward(
                    ForwardReason::UncacheableSelect,
                    StatementEffects {
                        write: Some(WriteClass::Connection),
                        ..
                    }
                )
            ),
            "stable wrapping volatile must be a write"
        );
        // Stable wrapping stable is still just a read.
        assert!(matches!(
            analyze_fresh("SELECT * FROM t WHERE f_stable(f_stable(a)) = 1", &fv),
            Action::Forward(
                ForwardReason::UncacheableSelect,
                StatementEffects { write: None, .. }
            )
        ));
    }

    fn batch_effects(sql: &str, fv: &Arc<FunctionCatalog>) -> Arc<[StatementEffects]> {
        match analyze_fresh(sql, fv) {
            Action::ForwardBatch(effects) => effects,
            other => panic!(
                "expected a batch for {sql:?}, got {}",
                action_described(&other)
            ),
        }
    }

    fn custom_local(name: &str, value: &str) -> CustomSettingEffect {
        CustomSettingEffect {
            name: name.into(),
            value: Some(value.into()),
            parameter: None,
            local: true,
        }
    }

    /// The session setup and reset texts clients send as one request.
    #[test]
    fn test_analyze_batch_effects_of_session_setup_texts() {
        let fv = now_catalog();

        // Drizzle's Supabase RLS setup, sent inside a block.
        let effects = batch_effects(
            "select set_config('request.jwt.claims', '{\"sub\":\"ann\"}', true); \
             select set_config('request.jwt.claim.sub', 'ann', true); \
             set local role authenticated",
            &fv,
        );
        assert_eq!(effects.len(), 3);
        for statement in effects.iter() {
            assert!(statement.write.is_none());
            assert_eq!(statement.isolation, IsolationEffect::None);
            assert!(statement.transaction.is_none());
        }
        assert_eq!(
            effects[0].custom_settings.as_slice(),
            &[custom_local("request.jwt.claims", "{\"sub\":\"ann\"}")]
        );
        assert_eq!(
            effects[1].custom_settings.as_slice(),
            &[custom_local("request.jwt.claim.sub", "ann")]
        );
        assert_eq!(effects[2].settings, SettingsEffect::guc(Guc::Role, true));
        assert!(effects[2].custom_settings.is_empty());

        // Npgsql's connection reset: the one write is its advisory-lock call.
        let effects = batch_effects(
            "SET SESSION AUTHORIZATION DEFAULT;RESET ALL;CLOSE ALL;UNLISTEN *;\
             SELECT pg_advisory_unlock_all();DISCARD SEQUENCES;DISCARD TEMP",
            &Arc::new(FunctionCatalog::test_builtins([(
                "pg_advisory_unlock_all",
                FunctionVolatility::Volatile,
            )])),
        );
        assert_eq!(effects.len(), 7);
        assert!(effects[0].settings.touches(Guc::SessionAuthorization));
        assert!(effects[1].settings.all, "RESET ALL");
        assert!(matches!(effects[4].write, Some(WriteClass::Connection)));
        assert!(
            !effects[4].settings.all,
            "a volatile builtin runs no user code"
        );
    }

    /// PGC-631: a text of several statements leaves what each statement
    /// leaves sent alone, in order, and no connection-scoped write of its
    /// own.
    #[test]
    fn test_analyze_batch_effects_follow_each_statement() {
        let fv = now_catalog();

        // A write keeps its own table scope.
        let effects = batch_effects(
            "SET LOCAL app.tenant = '2'; INSERT INTO t (a) VALUES (1)",
            &fv,
        );
        assert_eq!(
            effects[0].custom_settings.as_slice(),
            &[custom_local("app.tenant", "2")]
        );
        assert!(matches!(effects[1].write, Some(WriteClass::InsertRows(_))));

        // A statement the analysis cannot follow keeps its own unknown
        // effect, and a `set_config` it mentions is not read into the others.
        let effects = batch_effects(
            "SELECT set_config($1, 'x', false); SET LOCAL ROLE bob; CALL login(2)",
            &fv,
        );
        assert!(effects[0].settings.all);
        assert_eq!(effects[0].isolation, IsolationEffect::SessionUnknown);
        assert_eq!(effects[1].settings, SettingsEffect::guc(Guc::Role, true));
        assert_eq!(effects[1].isolation, IsolationEffect::None);
        assert!(matches!(effects[2].write, Some(WriteClass::Connection)));
        assert!(effects[2].settings.all);

        // Reads the cache would serve alone leave nothing.
        let effects = batch_effects(
            "SELECT a FROM t WHERE id = 1; SELECT a FROM t WHERE id = 2",
            &fv,
        );
        assert_eq!(effects.len(), 2);
        for statement in effects.iter() {
            assert!(statement.write.is_none());
            assert_eq!(statement.settings, SettingsEffect::NONE);
        }

        // A block the text opens with its first statement holds the rest.
        let effects = batch_effects("BEGIN; SET LOCAL app.tenant = '2'", &fv);
        assert_eq!(effects[0].transaction, Some(TransactionBoundary::Begin));
        assert_eq!(
            effects[1].custom_settings.as_slice(),
            &[custom_local("app.tenant", "2")]
        );

        // A text with no statement in it does nothing.
        for sql in ["", ";", "  -- nothing\n"] {
            assert!(batch_effects(sql, &fv).is_empty(), "for {sql:?}");
        }
    }

    /// Transaction control inside a text is one of its statements: the
    /// connection follows the transaction the statements share (PGC-697), so
    /// the text is read statement by statement like any other.
    #[test]
    fn test_analyze_batch_keeps_the_transaction_control_inside_it() {
        let fv = now_catalog();
        let cases: [(&str, &[Option<TransactionBoundary>]); 6] = [
            (
                "SET app.tenant = '2'; ROLLBACK",
                &[None, Some(TransactionBoundary::End)],
            ),
            (
                "SET LOCAL app.tenant = '2'; BEGIN",
                &[None, Some(TransactionBoundary::Begin)],
            ),
            (
                "SET app.tenant = '2'; BEGIN",
                &[None, Some(TransactionBoundary::Begin)],
            ),
            (
                "BEGIN; SET LOCAL app.tenant = '2'; COMMIT",
                &[
                    Some(TransactionBoundary::Begin),
                    None,
                    Some(TransactionBoundary::End),
                ],
            ),
            (
                "COMMIT; BEGIN",
                &[
                    Some(TransactionBoundary::End),
                    Some(TransactionBoundary::Begin),
                ],
            ),
            (
                "SELECT 1; COMMIT AND CHAIN",
                &[None, Some(TransactionBoundary::Chain)],
            ),
        ];
        for (sql, boundaries) in cases {
            let effects = batch_effects(sql, &fv);
            let found: Vec<_> = effects.iter().map(|effects| effects.transaction).collect();
            assert_eq!(found, boundaries, "for {sql:?}");
            assert!(
                effects.iter().all(|effects| !effects.settings.all),
                "for {sql:?}: no statement is unknown"
            );
        }
        let effects = batch_effects("SET LOCAL app.tenant = '2'; BEGIN", &fv);
        assert_eq!(
            effects[0].custom_settings.as_slice(),
            &[custom_local("app.tenant", "2")]
        );
    }

    #[test]
    fn test_writes_are_not_memoized() {
        let fv = empty_catalog();
        let mut cache = CacheabilityCache::new(Arc::new(CacheabilityStore::new()));
        // (sql, its action, memo entries afterwards): a write is classified
        // but left out of the memo (DML text is ~unique and its class can
        // carry a row payload); a read verdict is memoized as before.
        let cases = [
            ("INSERT INTO t (a) VALUES (1)", "ForwardWrite", 0),
            ("SELECT 1; INSERT INTO t (a) VALUES (1)", "ForwardBatch", 0),
            ("SELECT * FROM t WHERE a = 1", "CacheCheck", 1),
            ("SET LOCAL ROLE bob; SELECT 1", "ForwardBatch", 2),
        ];
        for (sql, expected, memoized) in cases {
            let action = analyze(sql, &mut cache, &fv).expect("analyze");
            assert_eq!(
                (discriminant_name(&action), cache.entry_count()),
                (expected, memoized),
                "{sql}"
            );
        }
    }

    /// A forward's reason and effects, or the other actions' names.
    fn action_described(action: &Action) -> String {
        match action {
            Action::Forward(reason, effects) => format!(
                "{reason:?} write={:?} isolation={:?}",
                effects.write, effects.isolation
            ),
            other => discriminant_name(other).to_owned(),
        }
    }

    fn discriminant_name(action: &Action) -> &'static str {
        match action {
            Action::Forward(_, StatementEffects { write: None, .. }) => "Forward",
            Action::Forward(_, StatementEffects { write: Some(_), .. }) => "ForwardWrite",
            Action::ForwardBatch(_) => "ForwardBatch",
            Action::CacheCheck(_) => "CacheCheck",
            Action::Explain(_) => "Explain",
        }
    }

    /// A write the proxy cannot attribute to tables may run code that changes
    /// the session's settings or role, so it leaves every tracked setting to
    /// the probe: a volatile function, `DO`, `CALL`, DDL. A table-scoped
    /// write does not.
    #[test]
    fn test_analyze_connection_writes_leave_every_setting_unknown() {
        let fv = now_catalog();
        for sql in [
            "SELECT app_login(2)",
            "SELECT app.login(2)",
            "SELECT now(), app_login(2)",
            "DO $$ BEGIN PERFORM become('bob'); END $$",
            "CALL login(2)",
            "CREATE TABLE t (id int)",
        ] {
            let Action::Forward(_, effects) = analyze_fresh(sql, &fv) else {
                panic!("{sql:?} is forwarded");
            };
            assert!(
                matches!(effects.write, Some(WriteClass::Connection)),
                "for {sql:?}"
            );
            assert!(effects.settings.all, "for {sql:?}");
            assert!(effects.settings.touches(Guc::Role), "for {sql:?}");
            assert_eq!(
                effects.isolation,
                IsolationEffect::SessionUnknown,
                "for {sql:?}"
            );
        }
        let Action::Forward(_, effects) = analyze_fresh("INSERT INTO t (a) VALUES (1)", &fv) else {
            panic!("a write is forwarded");
        };
        assert!(effects.write.is_some());
        assert!(!effects.settings.all, "a table-scoped write");
        let Action::Forward(_, effects) = analyze_fresh("SELECT now()", &fv) else {
            panic!("a volatile builtin is forwarded");
        };
        assert!(matches!(effects.write, Some(WriteClass::Connection)));
        assert!(
            !effects.settings.all,
            "a volatile builtin runs no user code"
        );
    }
}
