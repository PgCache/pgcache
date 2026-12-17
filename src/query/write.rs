//! Write-statement classification for per-connection read-after-write
//! tracking (PGC-124). Produced at cacheability-analysis time by
//! [`ast::statement_convert_raw`](crate::query::ast::statement_convert_raw);
//! consumed by the proxy's per-connection write log.

use std::sync::Arc;

use ecow::EcoString;
use smallvec::SmallVec;

use crate::query::ast::{LiteralValue, ParameterNumber};
use crate::query::constraints::TableConstraint;
use crate::query::guc::{Guc, GucSet};

/// Classification-time cap on extracted `INSERT ... VALUES` rows: a larger
/// statement degrades to [`WriteClass::Table`] rather than pay per-cell
/// extraction — which runs during query analysis for every deployment, read-
/// after-write enabled or not, and again per Bind on the extended path.
/// Accumulation across statements is capped separately (and much higher) in
/// the write log's column-major aggregate — see `INSERT_MERGED_ROWS_CAP`.
pub const INSERT_MAX_ROWS: usize = 64;

/// Effect of a transaction-control statement on the session's
/// explicit-transaction state. Savepoint operations (SAVEPOINT, RELEASE,
/// ROLLBACK TO) leave the state unchanged and carry no boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionBoundary {
    Begin,
    End,
    /// `COMMIT AND CHAIN` / `ROLLBACK AND CHAIN`: the block ends and the
    /// next one opens with the same characteristics.
    Chain,
}

/// Transaction isolation levels as they matter to in-transaction cache
/// serving (PGC-387). `READ UNCOMMITTED` folds into `ReadCommitted`, which is
/// how PostgreSQL treats it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationLevel {
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

impl IsolationLevel {
    /// Parse a level as PostgreSQL spells it in `SHOW` output, `SET` values
    /// and `ISOLATION LEVEL` clauses (case-insensitive, whitespace-normalized).
    pub fn parse(value: &str) -> Option<Self> {
        let mut words = value.split_whitespace().map(str::to_ascii_lowercase);
        let first = words.next()?;
        let second = words.next();
        if words.next().is_some() {
            return None;
        }
        match (first.as_str(), second.as_deref()) {
            ("read", Some("committed" | "uncommitted")) => Some(Self::ReadCommitted),
            ("repeatable", Some("read")) => Some(Self::RepeatableRead),
            ("serializable", None) => Some(Self::Serializable),
            _ => None,
        }
    }
}

/// How a forwarded statement changes the session's isolation-level state, as
/// tracked by the proxy for in-transaction cache serving (PGC-387). Produced at
/// cacheability-analysis time (memoized per statement text).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationEffect {
    /// No effect on isolation state.
    #[default]
    None,
    /// Sets the level of the current (or, for `BEGIN`, the starting)
    /// transaction: `BEGIN/START TRANSACTION ... ISOLATION LEVEL`,
    /// `SET TRANSACTION ISOLATION LEVEL`, `SET transaction_isolation`.
    Transaction(IsolationLevel),
    /// Sets the session default: `SET [SESSION] default_transaction_isolation`,
    /// `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL`.
    SessionDefault(IsolationLevel),
    /// The session default is no longer known: `RESET`, `RESET ALL`,
    /// `DISCARD ALL`, `SET ... TO DEFAULT`, `SET LOCAL`, a `set_config()` call,
    /// or a level the parser couldn't read.
    SessionUnknown,
}

/// Which tracked session settings a forwarded statement may change (PGC-287).
/// Produced by the analyzer and applied by the connection's session-settings
/// state when the statement is forwarded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SettingsEffect {
    /// Settings the statement names: `SET x`, `RESET x`, `set_config('x', …)`.
    pub touched: GucSet,
    /// Every tracked setting may have changed: `RESET ALL`, `DISCARD ALL`, a
    /// `set_config` whose name is not a literal, or an unclassifiable statement.
    pub all: bool,
    /// Transaction-scoped (`SET LOCAL`, `set_config(…, true)`): the change
    /// reverts when the block ends.
    pub local: bool,
    /// `ROLLBACK TO SAVEPOINT`: any setting changed inside the open block may
    /// have reverted to its value at the savepoint.
    pub block_revert: bool,
}

impl SettingsEffect {
    pub const NONE: SettingsEffect = SettingsEffect {
        touched: GucSet::EMPTY,
        all: false,
        local: false,
        block_revert: false,
    };

    pub const BLOCK_REVERT: SettingsEffect = SettingsEffect {
        block_revert: true,
        ..SettingsEffect::NONE
    };

    pub const fn guc(guc: Guc, local: bool) -> Self {
        SettingsEffect {
            touched: GucSet::single(guc),
            all: false,
            local,
            block_revert: false,
        }
    }

    pub const fn all() -> Self {
        SettingsEffect {
            touched: GucSet::all(),
            all: true,
            local: false,
            block_revert: false,
        }
    }

    /// Whether the statement may change `guc`.
    pub fn touches(&self, guc: Guc) -> bool {
        self.all || self.touched.contains(guc)
    }

    /// Whether the statement leaves every tracked value as it was: it names
    /// no setting, or it is block-scoped outside a block, which changes
    /// nothing at origin (a warning).
    pub fn inert_at(&self, in_block: bool) -> bool {
        self.is_none() || (self.local && !in_block)
    }

    pub const fn is_none(self) -> bool {
        self.touched.is_empty() && !self.all
    }

    /// Both effects at once. Session scope wins over transaction scope: a
    /// session-scoped change inside a block marks the block too.
    pub const fn union(self, other: Self) -> Self {
        SettingsEffect {
            touched: self.touched.union(other.touched),
            all: self.all || other.all,
            local: match (self.is_none(), other.is_none()) {
                (true, _) => other.local,
                (_, true) => self.local,
                (false, false) => self.local && other.local,
            },
            block_revert: self.block_revert || other.block_revert,
        }
    }
}

/// A custom (dotted) setting a forwarded statement changes (PGC-113):
/// `SET app.tenant = '7'`, `set_config('app.tenant', '7', true)`, `RESET
/// app.tenant`. Named settings have no fixed set, so each carries its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomSettingEffect {
    pub name: EcoString,
    /// The value the statement sets, when it is a literal the proxy can
    /// read; `None` (`RESET`, `TO DEFAULT`, a computed value) leaves the
    /// setting unknown until a probe samples it.
    pub value: Option<EcoString>,
    /// The `$n` placeholder the value arrives in, when it is a bind
    /// parameter: resolved from the portal at Execute (PGC-580), so a
    /// request that sets its claims by parameter needs no probe.
    pub parameter: Option<ParameterNumber>,
    /// Transaction-scoped: the change reverts when the block ends.
    pub local: bool,
}

/// The custom settings one statement changes; almost always none or one.
pub type CustomSettingEffects = SmallVec<[CustomSettingEffect; 1]>;

/// What a statement does to the session's prepared statements and portals.
/// SQL names them from the namespace the protocol's Parse and Bind fill, so
/// the proxy's account of the session has to follow both.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum SessionEffect {
    #[default]
    None,
    /// `PREPARE name`: origin may hold a statement of that name afterwards.
    StatementPrepare(EcoString),
    /// `EXECUTE name`, also under `EXPLAIN` and `CREATE TABLE AS`.
    StatementUse(EcoString),
    /// `DEALLOCATE name`.
    StatementClose(EcoString),
    /// `DEALLOCATE ALL`, `DISCARD ALL`.
    StatementsCloseAll,
    /// `FETCH` or `MOVE` on the cursor of that name.
    PortalUse(EcoString),
    /// `CLOSE name`.
    PortalClose(EcoString),
    /// `CLOSE ALL`.
    PortalsCloseAll,
}

/// Everything a forwarded statement does to the proxy's per-connection state,
/// bundled so every forward path (simple query, extended Sync, extended Flush,
/// forward-without-cache-decision) applies it the same way.
#[derive(Debug, Clone, Default)]
pub struct StatementEffects {
    /// Write classification for the read-after-write log (PGC-124); `None` =
    /// provably read-only.
    pub write: Option<WriteClass>,
    /// Effect on the session's isolation-level state (PGC-387).
    pub isolation: IsolationEffect,
    /// Transaction-control boundary, for block-scoped isolation bookkeeping.
    pub transaction: Option<TransactionBoundary>,
    /// Tracked session settings the statement may change (PGC-287).
    pub settings: SettingsEffect,
    /// Custom settings the statement changes (PGC-113).
    pub custom_settings: CustomSettingEffects,
    /// Prepared statements and portals the statement names (PGC-473).
    pub session: SessionEffect,
}

impl StatementEffects {
    pub fn read_only(isolation: IsolationEffect, transaction: Option<TransactionBoundary>) -> Self {
        Self {
            write: None,
            isolation,
            transaction,
            settings: SettingsEffect::NONE,
            custom_settings: SmallVec::new(),
            session: SessionEffect::None,
        }
    }

    pub fn write(class: WriteClass, isolation: IsolationEffect) -> Self {
        Self {
            write: Some(class),
            isolation,
            transaction: None,
            settings: SettingsEffect::NONE,
            custom_settings: SmallVec::new(),
            session: SessionEffect::None,
        }
    }

    pub fn with_settings(mut self, settings: SettingsEffect) -> Self {
        self.settings = self.settings.union(settings);
        self
    }

    pub fn with_custom_settings(mut self, custom_settings: CustomSettingEffects) -> Self {
        self.custom_settings.extend(custom_settings);
        self
    }

    pub fn with_session(mut self, session: SessionEffect) -> Self {
        self.session = session;
        self
    }

    /// A statement the proxy could not classify (parse failure, unresolvable
    /// extended-protocol portal): assume a connection-scoped write and a
    /// changed isolation default. Every fallback widens, never misses.
    pub fn unknown() -> Self {
        Self {
            write: Some(WriteClass::Connection),
            isolation: IsolationEffect::SessionUnknown,
            transaction: None,
            settings: SettingsEffect::all(),
            custom_settings: SmallVec::new(),
            session: SessionEffect::None,
        }
    }
}

/// A table reference as written in a DML statement. Never schema-resolved —
/// the proxy has no catalog knowledge, so consumers must treat an unqualified
/// name conservatively (same-name ⇒ possibly the same table).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RelationRef {
    pub schema: Option<EcoString>,
    pub name: EcoString,
}

/// How much the classifier could prove about a statement that may modify
/// table data. Every fallback degrades toward a *wider* scope (more
/// conservative reads later), never toward missing a write.
#[derive(Debug, Clone)]
pub enum WriteClass {
    /// `INSERT ... VALUES` with an explicit column list and extractable rows.
    InsertRows(Arc<InsertStatement>),
    /// `DELETE` from a single table with an extractable bare-column WHERE
    /// predicate (PGC-381). A read whose predicate is provably disjoint from the
    /// delete's can still be served — a delete only shrinks the result set.
    DeleteRows(Arc<DeleteStatement>),
    /// `UPDATE` of a single table with an extractable bare-column WHERE and SET
    /// list (PGC-382). Served only if the read is disjoint from both the WHERE
    /// (no matched row) and the post-update image (no row grows into the read).
    UpdateRows(Arc<UpdateStatement>),
    /// Target relation known, effect not row-enumerable (MERGE, degraded
    /// INSERT/DELETE/UPDATE forms, COPY FROM, TRUNCATE).
    Table(RelationRef),
    /// Scope unknown: DDL, CALL, DO, EXECUTE, EXPLAIN ANALYZE, several
    /// statements with transaction control among them, or anything
    /// unrecognized.
    Connection,
    /// `PREPARE TRANSACTION`: the commit happens later, possibly from another
    /// session, so a commit-LSN bound sampled at this statement's
    /// ReadyForQuery would under-bound it. The write-log entry must never be
    /// LSN-stamped; it clears only at connection close.
    ConnectionUnstampable,
}

impl WriteClass {
    /// The target relation of a table-scoped write; `None` for the
    /// connection-scoped classes.
    pub fn relation(&self) -> Option<&RelationRef> {
        match self {
            WriteClass::InsertRows(insert) => Some(&insert.relation),
            WriteClass::DeleteRows(delete) => Some(&delete.relation),
            WriteClass::UpdateRows(update) => Some(&update.relation),
            WriteClass::Table(relation) => Some(relation),
            WriteClass::Connection | WriteClass::ConnectionUnstampable => None,
        }
    }
}

/// What a write puts in a column: one VALUES cell or one SET value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteValue {
    /// Not a literal (DEFAULT, a cast, an expression, a subquery, a column
    /// reference): a value that can never prove disjointness.
    Unknown,
    Literal(LiteralValue),
    /// A value the Bind supplies, unknown until it is put in.
    Placeholder(ParameterNumber),
}

impl WriteValue {
    /// The value when it is known.
    pub fn literal(&self) -> Option<&LiteralValue> {
        match self {
            WriteValue::Literal(literal) => Some(literal),
            WriteValue::Unknown | WriteValue::Placeholder(_) => None,
        }
    }
}

/// One VALUES row, positionally aligned with [`InsertStatement::columns`].
pub type InsertRow = SmallVec<[WriteValue; 4]>;

/// An extracted `INSERT ... VALUES` statement.
#[derive(Debug)]
pub struct InsertStatement {
    pub relation: RelationRef,
    /// Explicit target column names, in statement order.
    pub columns: Vec<EcoString>,
    pub rows: Vec<InsertRow>,
}

/// An extracted single-table `DELETE` with a bare-column WHERE predicate.
/// `comparisons` are AND-ed `column op literal` conjuncts (PGC-381);
/// a predicate-less DELETE never produces this (it classifies as `Table`).
#[derive(Debug)]
pub struct DeleteStatement {
    pub relation: RelationRef,
    pub comparisons: WriteComparisons,
}

/// A write's bare-column WHERE conjuncts; inline for the one- or two-column
/// keys most writes name, since the statement lives only until the write
/// log folds it.
pub type WriteComparisons = SmallVec<[TableConstraint; 2]>;

/// An UPDATE's SET list, inline for a handful of columns.
pub type SetAssignments = SmallVec<[SetAssignment; 4]>;

/// One `SET column = value` assignment. Without a known value the
/// post-update value of the column is unknown (PGC-382).
pub type SetAssignment = (EcoString, WriteValue);

/// An extracted single-table `UPDATE` with a bare-column WHERE predicate and a
/// SET list. Both are needed to bound the affected rows and their post-update
/// image; a predicate-less UPDATE never produces this (it classifies as `Table`).
#[derive(Debug)]
pub struct UpdateStatement {
    pub relation: RelationRef,
    pub where_comparisons: WriteComparisons,
    pub set: SetAssignments,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_isolation_level_parse() {
        assert_eq!(
            IsolationLevel::parse("read committed"),
            Some(IsolationLevel::ReadCommitted)
        );
        assert_eq!(
            IsolationLevel::parse("READ  Uncommitted"),
            Some(IsolationLevel::ReadCommitted)
        );
        assert_eq!(
            IsolationLevel::parse(" repeatable read "),
            Some(IsolationLevel::RepeatableRead)
        );
        assert_eq!(
            IsolationLevel::parse("Serializable"),
            Some(IsolationLevel::Serializable)
        );
        assert_eq!(IsolationLevel::parse(""), None);
        assert_eq!(IsolationLevel::parse("read"), None);
        assert_eq!(IsolationLevel::parse("serializable read"), None);
        assert_eq!(IsolationLevel::parse("snapshot"), None);
    }
}
