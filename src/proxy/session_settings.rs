//! Per-connection tracking of the session settings that can change what a
//! cached query means (PGC-287): their values as the proxy knows them, in
//! session and transaction-block scope, and the views dispatch reads from
//! them (the resolved search_path, the isolation default).
//!
//! Values arrive three ways. Origin reports some settings by `ParameterStatus`
//! on every change; once a setting has been reported this way, statements that
//! touch it are not tracked (origin will say). The rest are sampled by one
//! probe (`SELECT current_setting(…)` over every tracked setting, one column
//! each in [`Guc::ALL`] order) whenever something is unknown; the probe's own
//! `ReadyForQuery` status says whether the sample is the session's value or
//! the open block's. In between, the analyzer's [`SettingsEffect`] of each
//! forwarded statement marks what it may have changed, in which scope. A
//! custom setting's value is also read off the statement that sets it, when
//! the statement carries one: taken on the statement's word, and given back
//! to the probe if origin answers with an error (PGC-695).

use std::collections::BTreeMap;
use std::sync::Arc;

use ecow::EcoString;
use tracing::debug;

use crate::cache::output_settings::OutputSettings;
use crate::pg::protocol::backend::TransactionStatus;
use crate::proxy::search_path::SearchPath;
use crate::query::guc::Guc;
use crate::query::keying_settings::KeyingSettings;
use crate::query::literal_settings::LiteralSettings;
use crate::query::transform::{CustomSettingValue, SessionTermContext};
use crate::query::write::{CustomSettingEffect, IsolationLevel, SettingsEffect};

/// A setting's value as the proxy knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SettingValue {
    Unknown,
    Known(EcoString),
    /// A session value read off a statement as it was forwarded (PGC-695).
    /// It holds unless origin rolls that statement back, so an error from
    /// origin sends it back to a probe; `Known` is what origin itself said.
    Stated(EcoString),
    /// A custom setting the session never set (PGC-113): origin errors on
    /// its name, or reads NULL with `missing_ok`. Never a fixed setting's.
    Unset,
}

impl SettingValue {
    /// The value, whether origin gave it or a statement did.
    fn known(&self) -> Option<&str> {
        match self {
            Self::Known(value) | Self::Stated(value) => Some(value),
            Self::Unknown | Self::Unset => None,
        }
    }

    /// The value a probe column holds: NULL is an unset custom setting.
    fn sampled(column: &Option<EcoString>) -> Self {
        match column {
            Some(value) => Self::Known(value.clone()),
            None => Self::Unset,
        }
    }
}

#[derive(Debug, Clone)]
struct SettingState {
    /// The session value: what reads see outside a block, and inside one
    /// unless `block` overrides it.
    session: SettingValue,
    /// The mutation sequence at which `session` last became unknown. A probe
    /// injected before that point sampled origin before the mutation ran, so
    /// its value must not fill this.
    session_since: u64,
    /// `Some` while the open block may hold a different value (`SET LOCAL`,
    /// any `SET` inside the block). Dropped when the block ends.
    block: Option<SettingValue>,
    /// As `session_since`, for `block`.
    block_since: u64,
    /// A statement touched this setting inside the open block, so a
    /// `ROLLBACK TO SAVEPOINT` may have reverted the block value.
    touched_in_block: bool,
    /// Origin reports this setting by `ParameterStatus` on every change.
    reported: bool,
    /// Whether the setting has a block value to track: an in-block sample is
    /// meaningful and a block-scoped change is visible to reads
    /// ([`Guc::block_sample_valid`]).
    block_sample_valid: bool,
}

/// The scope of a statement's change to a setting, and where it runs.
#[derive(Debug, Clone, Copy)]
struct SettingScope {
    /// Transaction-scoped: `SET LOCAL`, `set_config(…, true)`.
    local: bool,
    in_block: bool,
}

/// Which of a setting's values a change lands on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScopeLanding {
    /// A block-scoped change outside a block changes no value.
    Nowhere,
    Block,
    /// A session-scoped change inside a block: a rollback would undo it.
    BlockAndSession,
    Session,
}

impl SettingScope {
    fn landing(self) -> ScopeLanding {
        match (self.local, self.in_block) {
            (true, false) => ScopeLanding::Nowhere,
            (true, true) => ScopeLanding::Block,
            (false, true) => ScopeLanding::BlockAndSession,
            (false, false) => ScopeLanding::Session,
        }
    }
}

impl SettingState {
    fn for_guc(guc: Guc) -> Self {
        Self {
            session: SettingValue::Unknown,
            session_since: 0,
            block: None,
            block_since: 0,
            touched_in_block: false,
            reported: false,
            block_sample_valid: guc.block_sample_valid(),
        }
    }

    /// A custom setting first seen at mutation `seq`: unknown until a probe
    /// samples it or a statement sets it to a literal. Inside a block that
    /// may have changed it unseen since `block_unread`, the block value is
    /// unknown as well, so an in-block sample is not taken for the session's.
    fn for_custom(seq: u64, block_unread: Option<u64>) -> Self {
        let mut state = Self {
            session: SettingValue::Unknown,
            session_since: seq,
            block: None,
            block_since: seq,
            touched_in_block: false,
            reported: false,
            block_sample_valid: true,
        };
        if let Some(since) = block_unread {
            state.block_unknown_mark(since);
        }
        state
    }

    /// A statement set this setting to a value the proxy read off it. A
    /// block-scoped value is the block's; a session-scoped one made inside
    /// a block is also the block's, while the session value is left to a
    /// probe after the block, since a rollback would undo it. A block value
    /// is not doubted: an error fails the block, which then serves nothing
    /// until its end drops the value.
    fn value_set(&mut self, value: EcoString, scope: SettingScope, seq: u64) {
        if scope.local {
            self.placeholder_define(seq);
        }
        match scope.landing() {
            ScopeLanding::Nowhere => {}
            ScopeLanding::Block => self.block_value_set(value, seq),
            ScopeLanding::BlockAndSession => {
                self.block_value_set(value, seq);
                self.session_unknown_mark(seq);
            }
            ScopeLanding::Session => self.session = SettingValue::Stated(value),
        }
    }

    fn block_value_set(&mut self, value: EcoString, seq: u64) {
        self.block = Some(SettingValue::Known(value));
        self.block_since = seq;
        self.touched_in_block = true;
    }

    fn session_unknown_mark(&mut self, seq: u64) {
        self.session = SettingValue::Unknown;
        self.session_since = seq;
    }

    /// A block-scoped change defines a custom setting the session had no
    /// value for: origin reads it as the empty string from then on, after the
    /// block too, not as absent. The probe samples it rather than assume so.
    fn placeholder_define(&mut self, seq: u64) {
        if self.session.known().is_none() {
            self.session_unknown_mark(seq);
        }
    }

    /// No block value to track means nothing to mark: a block-scoped change
    /// is invisible to reads, a session-scoped one is confirmed after the
    /// block.
    fn block_unknown_mark(&mut self, seq: u64) {
        if !self.block_sample_valid {
            return;
        }
        self.block = Some(SettingValue::Unknown);
        self.block_since = seq;
        self.touched_in_block = true;
    }

    /// How a forwarded statement's change to this setting lands: a reported
    /// setting is left to origin's `ParameterStatus`; otherwise the block
    /// mark (a block-scoped change, or any change inside a block), the
    /// session mark (a session-scoped change), or both.
    fn effect_mark(&mut self, scope: SettingScope, seq: u64) {
        if self.reported {
            return;
        }
        if scope.local {
            self.placeholder_define(seq);
        }
        match scope.landing() {
            ScopeLanding::Nowhere => {}
            ScopeLanding::Block => self.block_unknown_mark(seq),
            ScopeLanding::BlockAndSession => {
                self.block_unknown_mark(seq);
                self.session_unknown_mark(seq);
            }
            ScopeLanding::Session => self.session_unknown_mark(seq),
        }
    }

    /// Fill the session value from a sample taken at `seq`, if it was
    /// unknown since before then.
    fn session_fill(&mut self, value: &SettingValue, seq: u64) {
        if self.session == SettingValue::Unknown && self.session_since <= seq {
            self.session = value.clone();
        }
    }

    /// A sample taken with no block open. A block mark made after the probe
    /// was injected belongs to a block the sample predates, so it stays.
    fn idle_sample_apply(&mut self, value: &SettingValue, seq: u64) {
        if self.block_since <= seq {
            self.block = None;
        }
        self.session_fill(value, seq);
    }

    /// A sample taken inside a block: it fills the block override when one
    /// is marked unknown, else the session value the block inherits. Nothing
    /// for a setting whose in-block sample is meaningless.
    fn block_sample_apply(&mut self, value: &SettingValue, seq: u64) {
        if !self.block_sample_valid {
            return;
        }
        match &self.block {
            Some(SettingValue::Unknown) if self.block_since <= seq => {
                self.block = Some(value.clone());
            }
            Some(_) => {}
            None => self.session_fill(value, seq),
        }
    }

    /// Apply a probe sample under the status its `ReadyForQuery` carried.
    fn sample_apply(&mut self, value: &SettingValue, in_block: bool, seq: u64) {
        if in_block {
            self.block_sample_apply(value, seq);
        } else {
            self.idle_sample_apply(value, seq);
        }
    }

    /// Whether this setting carries block state marked no later than
    /// mutation `through` (any, for `None`).
    fn block_marked_through(&self, through: Option<u64>) -> bool {
        (self.block.is_some() || self.touched_in_block)
            && through.is_none_or(|through| self.block_since <= through)
    }

    /// The value in force for a read in the given scope.
    fn effective(&self, in_block: bool) -> &SettingValue {
        match (&self.block, in_block) {
            (Some(block), true) => block,
            _ => &self.session,
        }
    }

    /// Whether a probe would learn something at this scope: an unknown block
    /// override, or an unknown session value a block does not hide.
    fn unknown_at(&self, in_block: bool) -> bool {
        match (&self.block, in_block) {
            (Some(block), true) => *block == SettingValue::Unknown,
            (Some(_), false) | (None, _) => self.session == SettingValue::Unknown,
        }
    }
}

/// The resolved search_path dispatch keys on (ADR-006).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SearchPathState {
    /// No authoritative value yet.
    Unknown,
    /// Resolved, `$user` expanded, shared: dispatching a cache query clones
    /// the `Arc` instead of collecting a fresh `Vec` per query.
    Resolved(Arc<[EcoString]>),
    /// The path lists `pg_catalog` after another schema. Only then can a user
    /// function, type or operator with a builtin's exact signature shadow the
    /// builtin on origin, while the cache DB (which has no user objects) would
    /// run the builtin. Cacheable queries forward until the path changes.
    BuiltinsShadowed,
}

/// `pg_catalog` is searched first unless listed explicitly, in which case it
/// is searched at its listed position.
fn builtins_shadowed(resolved: &[EcoString]) -> bool {
    resolved
        .iter()
        .position(|schema| schema == "pg_catalog")
        .is_some_and(|index| index > 0)
}

impl SearchPathState {
    /// Build the resolved state from a parsed search_path, expanding `$user`
    /// to the effective user name.
    pub(crate) fn resolved(search_path: &SearchPath, user: Option<&str>) -> Self {
        let resolved: Arc<[EcoString]> = search_path.resolve(user).map(EcoString::from).collect();
        if builtins_shadowed(&resolved) {
            debug!("search_path lists pg_catalog after another schema; cacheable queries forward");
            return Self::BuiltinsShadowed;
        }
        Self::Resolved(resolved)
    }

    /// The resolved search_path, if available.
    pub(crate) fn resolve(&self) -> Option<Arc<[EcoString]>> {
        match self {
            Self::Unknown | Self::BuiltinsShadowed => None,
            Self::Resolved(search_path) => Some(Arc::clone(search_path)),
        }
    }
}

/// The session's `default_transaction_isolation` as the proxy knows it
/// (ADR-054).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IsolationState {
    Unknown,
    Known(IsolationLevel),
}

/// Why a cacheable read cannot be keyed right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SettingsForwardReason {
    /// Some tracked setting has no known value at the read's scope.
    SettingUnknown(Guc),
    /// The effective search_path lists `pg_catalog` after another schema.
    BuiltinsShadowed,
    /// A setting changes how origin parses the statement itself, so the
    /// proxy's parse (and the cache's) would not match origin's.
    ParsingIncompatible(Guc),
}

impl SettingsForwardReason {
    pub(crate) fn describe(self) -> &'static str {
        match self {
            Self::SettingUnknown(Guc::SearchPath) => "search_path unknown",
            Self::SettingUnknown(_) => "session setting unknown",
            Self::BuiltinsShadowed => "search_path lists pg_catalog after another schema",
            Self::ParsingIncompatible(_) => "session setting changes statement parsing",
        }
    }
}

/// Settings whose non-default value changes what a statement means in a way
/// the proxy's parser does not model: `standard_conforming_strings` off
/// (pg_query parses as if on), `transform_null_equals` on (`= NULL` becomes
/// `IS NULL`), `array_nulls` off (`'NULL'` array elements are strings), a
/// non-zero `gin_fuzzy_search_limit` (GIN results become a random sample) and
/// a `client_encoding` other than UTF-8 (the proxy decodes statements and
/// parameters only as UTF-8).
fn parsing_incompatible(guc: Guc, value: &str) -> bool {
    let is = |expected: &str| value.trim().eq_ignore_ascii_case(expected);
    match guc {
        Guc::StandardConformingStrings | Guc::ArrayNulls => !is("on"),
        Guc::TransformNullEquals => is("on"),
        Guc::GinFuzzySearchLimit => !is("0"),
        Guc::ClientEncoding => !is("UTF8"),
        Guc::SearchPath
        | Guc::TimeZone
        | Guc::DateStyle
        | Guc::IntervalStyle
        | Guc::BackslashQuote
        | Guc::DefaultTextSearchConfig
        | Guc::TimezoneAbbreviations
        | Guc::ExtraFloatDigits
        | Guc::ByteaOutput
        | Guc::LcMonetary
        | Guc::LcNumeric
        | Guc::LcTime
        | Guc::XmlBinary
        | Guc::XmlOption
        | Guc::Role
        | Guc::SessionAuthorization
        | Guc::RowSecurity
        | Guc::DefaultTransactionIsolation => false,
    }
}

/// Every tracked setting of one client session, plus the views derived from
/// them. Pure: the connection applies protocol events to it and reads back.
#[derive(Debug, Clone)]
pub(crate) struct SessionSettings {
    states: [SettingState; Guc::ALL.len()],
    /// The user from the startup message, the fallback for `$user` until
    /// `session_authorization` and `role` are known.
    startup_user: Option<EcoString>,
    /// Counts mutations that mark values unknown. A probe carries the value at
    /// its injection so its sample fills only values unknown since before it.
    mutation_seq: u64,
    search_path: SearchPathState,
    /// The path a write's unqualified target resolves along: the resolved
    /// path, unless a `$user` on it expanded through a fallback (`role` or
    /// `session_authorization` unknown after a forwarded `SET`) and so may
    /// name the wrong user's schema; `None` then, meaning any schema.
    write_search_path: Option<Arc<[EcoString]>>,
    isolation: IsolationState,
    /// The read-scope views for a read outside a block and for one inside,
    /// rebuilt only when a value changes ([`Self::views_rederive`]) so a read
    /// costs two `Arc` clones, not a settings parse and eleven string clones.
    idle: ScopeViews,
    block: ScopeViews,
    /// The custom (dotted) settings this connection tracks (PGC-113): the
    /// ones its statements set and the ones the policies of the relations it
    /// reads depend on. Ordered, so the probe's columns and a read's context
    /// come out the same for the same names.
    custom: BTreeMap<EcoString, SettingState>,
    /// The custom names the in-flight settings probe samples, in column order
    /// after the fixed settings.
    probe_custom_names: Vec<EcoString>,
    /// The mutation at which the open block last changed settings the proxy
    /// could not name (it opened unseen, or a statement in it may have set
    /// any): a custom setting first tracked inside it may hold a block value.
    block_unread_since: Option<u64>,
}

/// What a read at one scope dispatches with, derived from the values in
/// force there.
#[derive(Debug, Clone)]
struct ScopeViews {
    keying: Result<Arc<KeyingSettings>, SettingsForwardReason>,
    label: Arc<KeyingSettings>,
    output: Arc<OutputSettings>,
    /// The role in force: `role` unless `none`, else `session_authorization`,
    /// else the startup user; empty while unknown (`keying` then forwards).
    role: EcoString,
}

impl ScopeViews {
    fn unknown() -> Self {
        let label = Arc::new(KeyingSettings {
            search_path: Arc::from([]),
            literals: LiteralSettings::default(),
            rls: None,
            term_values: Vec::new(),
        });
        Self {
            keying: Err(SettingsForwardReason::SettingUnknown(Guc::SearchPath)),
            label,
            output: Arc::new(OutputSettings::default()),
            role: EcoString::new(),
        }
    }
}

impl SessionSettings {
    pub(crate) fn new() -> Self {
        let mut settings = Self {
            states: Guc::ALL.map(SettingState::for_guc),
            startup_user: None,
            mutation_seq: 0,
            search_path: SearchPathState::Unknown,
            write_search_path: None,
            isolation: IsolationState::Unknown,
            idle: ScopeViews::unknown(),
            block: ScopeViews::unknown(),
            custom: BTreeMap::new(),
            probe_custom_names: Vec::new(),
            block_unread_since: None,
        };
        settings.views_rederive();
        settings
    }

    fn scope(&self, in_block: bool) -> &ScopeViews {
        if in_block { &self.block } else { &self.idle }
    }

    /// The sequence a probe injected now should carry.
    pub(crate) fn probe_seq(&self) -> u64 {
        self.mutation_seq
    }

    // A discriminant is always below `Guc::ALL.len()` (pinned by a test in
    // `query::guc`), so these cannot go out of bounds.
    #[expect(clippy::indexing_slicing)]
    fn state(&self, guc: Guc) -> &SettingState {
        &self.states[guc as usize]
    }

    #[expect(clippy::indexing_slicing)]
    fn state_mut(&mut self, guc: Guc) -> &mut SettingState {
        &mut self.states[guc as usize]
    }

    /// The effective search_path view (the open block's if it has one).
    pub(crate) fn search_path(&self) -> &SearchPathState {
        &self.search_path
    }

    /// The session's isolation default.
    pub(crate) fn isolation(&self) -> IsolationState {
        self.isolation
    }

    /// The value in force for a read at this scope.
    pub(crate) fn effective(&self, guc: Guc, in_block: bool) -> &SettingValue {
        self.state(guc).effective(in_block)
    }

    /// The settings a cacheable read is keyed under, or why it forwards:
    /// every tracked setting must be known at the read's scope, and the path
    /// must not shadow builtins.
    pub(crate) fn serve_keying(
        &self,
        in_block: bool,
    ) -> Result<Arc<KeyingSettings>, SettingsForwardReason> {
        self.scope(in_block).keying.clone()
    }

    /// Keying settings for a key that is only a label (telemetry, a batch
    /// context): an unknown search_path reads as empty rather than forwarding.
    pub(crate) fn keying_label(&self, in_block: bool) -> Arc<KeyingSettings> {
        Arc::clone(&self.scope(in_block).label)
    }

    /// The rendering settings in force for a read at this scope. The caller
    /// has checked [`Self::serve_keying`], so every value is known; an
    /// unknown one (explain's path, which does not check) renders as empty.
    pub(crate) fn output_settings(&self, in_block: bool) -> Arc<OutputSettings> {
        Arc::clone(&self.scope(in_block).output)
    }

    /// The role whose privileges a read at this scope runs under at origin
    /// (PGC-463). The caller has checked [`Self::serve_keying`], so it is
    /// known; empty otherwise.
    pub(crate) fn effective_role(&self, in_block: bool) -> EcoString {
        self.scope(in_block).role.clone()
    }

    /// The resolved search_path an unqualified write's target is resolved
    /// along (PGC-542); `None` while it is unknown, or while `$user` on it
    /// cannot be expanded for certain, when origin could resolve the name in
    /// any schema.
    pub(crate) fn search_path_resolved(&self) -> Option<Arc<[EcoString]>> {
        self.write_search_path.clone()
    }

    fn scope_views_build(&self, in_block: bool) -> ScopeViews {
        let literals = self.literal_settings(in_block);
        ScopeViews {
            keying: self.serve_search_path(in_block).map(|search_path| {
                Arc::new(KeyingSettings {
                    search_path,
                    literals: literals.clone(),
                    rls: None,
                    term_values: Vec::new(),
                })
            }),
            label: Arc::new(KeyingSettings {
                search_path: self.search_path.resolve().unwrap_or_else(|| Arc::from([])),
                literals,
                rls: None,
                term_values: Vec::new(),
            }),
            output: Arc::new(self.output_settings_build(in_block)),
            role: self
                .role_in_force(in_block)
                .map(EcoString::from)
                .unwrap_or_default(),
        }
    }

    fn serve_search_path(&self, in_block: bool) -> Result<Arc<[EcoString]>, SettingsForwardReason> {
        if let Some(guc) = Guc::ALL
            .into_iter()
            .filter(|guc| guc.gates_reads())
            .find(|guc| self.effective(*guc, in_block) == &SettingValue::Unknown)
        {
            return Err(SettingsForwardReason::SettingUnknown(guc));
        }
        if let Some(guc) = [
            Guc::StandardConformingStrings,
            Guc::TransformNullEquals,
            Guc::ArrayNulls,
            Guc::GinFuzzySearchLimit,
            Guc::ClientEncoding,
        ]
        .into_iter()
        .find(|guc| {
            self.effective(*guc, in_block)
                .known()
                .is_some_and(|value| parsing_incompatible(*guc, value))
        }) {
            return Err(SettingsForwardReason::ParsingIncompatible(guc));
        }
        match &self.search_path {
            SearchPathState::Resolved(path) => Ok(Arc::clone(path)),
            SearchPathState::BuiltinsShadowed => Err(SettingsForwardReason::BuiltinsShadowed),
            SearchPathState::Unknown => Err(SettingsForwardReason::SettingUnknown(Guc::SearchPath)),
        }
    }

    fn output_settings_build(&self, in_block: bool) -> OutputSettings {
        OutputSettings::from_values(|guc| {
            self.effective(guc, in_block)
                .known()
                .map(EcoString::from)
                .unwrap_or_default()
        })
    }

    /// The literal-semantics settings in force for a read at this scope; the
    /// caller has checked [`Self::serve_keying`], so every value is known.
    fn literal_settings(&self, in_block: bool) -> LiteralSettings {
        let value = |guc: Guc| self.effective(guc, in_block).known().unwrap_or_default();
        LiteralSettings::from_texts(
            value(Guc::TimeZone),
            value(Guc::DateStyle),
            value(Guc::IntervalStyle),
            value(Guc::TimezoneAbbreviations),
        )
    }

    /// Whether a probe at this scope would learn a value. Inside a block,
    /// settings whose in-block sample is meaningless are not waited on.
    pub(crate) fn probe_needed(&self, in_block: bool) -> bool {
        Guc::ALL.into_iter().any(|guc| {
            (!in_block || guc.block_sample_valid()) && self.state(guc).unknown_at(in_block)
        }) || self.custom.values().any(|state| state.unknown_at(in_block))
    }

    /// The settings probe's text when the connection tracks custom settings:
    /// the fixed columns, then one `current_setting(name, true)` per custom
    /// name, whose order is kept for the reply. `None` means the fixed probe
    /// serves as it is.
    pub(crate) fn probe_sql(&mut self) -> Option<String> {
        if self.custom.is_empty() {
            self.probe_custom_names.clear();
            return None;
        }
        let mut sql = String::with_capacity(SETTINGS_PROBE_SQL.len() + 48 * self.custom.len());
        sql.push_str(SETTINGS_PROBE_SQL);
        self.probe_custom_names.clear();
        for name in self.custom.keys() {
            sql.push_str(",current_setting('");
            sql.push_str(&name.replace("'", "''"));
            sql.push_str("',true)");
            self.probe_custom_names.push(name.clone());
        }
        Some(sql)
    }

    /// Track `names` from now on (the settings the policies of a relation
    /// being read depend on): one not yet tracked is unknown until probed.
    pub(crate) fn custom_require(&mut self, names: &[EcoString]) {
        let (seq, block_unread) = (self.mutation_seq, self.block_unread_since);
        for name in names {
            self.custom
                .entry(name.clone())
                .or_insert_with(|| SettingState::for_custom(seq, block_unread));
        }
    }

    /// The session values a read's terms take at this scope: the roles in
    /// force and each of the `names` settings as known, unset, or not yet
    /// sampled. The policies of a secured relation are inlined under them
    /// (PGC-113) and a client query's own fragments fold under them
    /// (PGC-580).
    pub(crate) fn session_term_context(
        &self,
        names: &[EcoString],
        in_block: bool,
    ) -> SessionTermContext {
        let custom = |name: &EcoString| match self.custom.get(name).map(|s| s.effective(in_block)) {
            Some(SettingValue::Known(value) | SettingValue::Stated(value)) => {
                CustomSettingValue::Known(value.clone())
            }
            Some(SettingValue::Unset) => CustomSettingValue::Unset,
            Some(SettingValue::Unknown) | None => CustomSettingValue::Unknown,
        };
        SessionTermContext {
            current_user: self.role_in_force(in_block).map(EcoString::from),
            session_user: self
                .effective(Guc::SessionAuthorization, in_block)
                .known()
                .or(self.startup_user.as_deref())
                .map(EcoString::from),
            settings: names
                .iter()
                .map(|name| (name.clone(), custom(name)))
                .collect(),
        }
    }

    /// `row_security` at this scope as on/off; `None` while unknown.
    pub(crate) fn row_security(&self, in_block: bool) -> Option<bool> {
        self.effective(Guc::RowSecurity, in_block)
            .known()
            .map(|value| value.trim().eq_ignore_ascii_case("on"))
    }

    /// Forwarded statements changed custom settings (`SET app.x`,
    /// `set_config('app.x', …)`, `RESET app.x`). A value the statement carries
    /// is taken at once; anything else is unknown until probed. A block-scoped change
    /// outside a block changes no value, but defines the setting all the same.
    pub(crate) fn custom_effects_apply(&mut self, effects: &[CustomSettingEffect], in_block: bool) {
        self.mutation_seq += 1;
        let (seq, block_unread) = (self.mutation_seq, self.block_unread_since);
        for effect in effects {
            let state = self
                .custom
                .entry(effect.name.clone())
                .or_insert_with(|| SettingState::for_custom(seq, block_unread));
            let scope = SettingScope {
                local: effect.local,
                in_block,
            };
            match &effect.value {
                Some(value) => state.value_set(value.clone(), scope, seq),
                None => state.effect_mark(scope, seq),
            }
        }
    }

    /// The startup message's user: the `$user` fallback.
    pub(crate) fn startup_user_set(&mut self, user: Option<&str>) {
        self.startup_user = user.map(EcoString::from);
        self.views_rederive();
    }

    /// Origin reported a setting's current value. The session value is final
    /// (origin re-reports a reverting `SET LOCAL` at block end), and from now
    /// on statements touching it are left to origin.
    pub(crate) fn parameter_status(&mut self, guc: Guc, value: &str) {
        let state = self.state_mut(guc);
        state.session = SettingValue::Known(value.into());
        state.block = None;
        state.reported = true;
        self.views_rederive();
    }

    /// A statement that may change settings was forwarded. `in_block` is
    /// whether it lands inside a block (open, or a forwarded `BEGIN` not yet
    /// acknowledged).
    pub(crate) fn effect_apply(&mut self, effect: SettingsEffect, in_block: bool) {
        let inert = effect.inert_at(in_block);
        if inert && !effect.block_revert {
            return;
        }
        self.mutation_seq += 1;
        let seq = self.mutation_seq;
        if effect.block_revert {
            self.block_touched_revert(seq);
        }
        if !inert {
            let scope = SettingScope {
                local: effect.local,
                in_block,
            };
            self.settings_mark(effect, scope, seq);
        }
        self.views_rederive();
    }

    /// Mark every setting `effect` touches as changed unseen.
    fn settings_mark(&mut self, effect: SettingsEffect, scope: SettingScope, seq: u64) {
        for guc in Guc::ALL.into_iter().filter(|guc| effect.touches(*guc)) {
            self.state_mut(guc).effect_mark(scope, seq);
        }
        if !effect.all {
            return;
        }
        for state in self.custom.values_mut() {
            state.effect_mark(scope, seq);
        }
        if scope.in_block {
            self.block_unread_since = Some(seq);
        }
    }

    /// A `ROLLBACK TO SAVEPOINT` may have reverted every block value a
    /// statement touched inside the block.
    fn block_touched_revert(&mut self, seq: u64) {
        for state in self.states.iter_mut().chain(self.custom.values_mut()) {
            if state.touched_in_block {
                state.block_unknown_mark(seq);
            }
        }
    }

    /// Mark the session value of one setting unknown (an isolation effect
    /// the analyzer could not read).
    pub(crate) fn session_unknown_mark(&mut self, guc: Guc) {
        self.mutation_seq += 1;
        let seq = self.mutation_seq;
        self.state_mut(guc).session_unknown_mark(seq);
        self.views_rederive();
    }

    /// The session isolation default as a parsed `SET` established it.
    pub(crate) fn isolation_known_set(&mut self, level: IsolationLevel) {
        self.state_mut(Guc::DefaultTransactionIsolation).session =
            SettingValue::Stated(isolation_setting_text(level).into());
        self.views_rederive();
    }

    /// Origin answered a request with an error. Outside a block that rolls
    /// back every statement of the request, a `SET` among them included, so
    /// each session value a statement stated is read again by a probe.
    pub(crate) fn stated_values_revoke(&mut self) {
        let stated = |state: &SettingState| matches!(state.session, SettingValue::Stated(_));
        if !self.states.iter().chain(self.custom.values()).any(stated) {
            return;
        }
        self.mutation_seq += 1;
        let seq = self.mutation_seq;
        for state in self.states.iter_mut().chain(self.custom.values_mut()) {
            if stated(state) {
                state.session_unknown_mark(seq);
            }
        }
        self.views_rederive();
    }

    /// Blocks ended: their values are gone, and session values were already
    /// marked unknown by any session-scoped change made inside them. A value
    /// marked after mutation `through` belongs to a block that was opened
    /// behind those and stays; `None` drops every one.
    pub(crate) fn block_values_drop(&mut self, through: Option<u64>) {
        if self
            .block_unread_since
            .is_some_and(|since| through.is_none_or(|through| since <= through))
        {
            self.block_unread_since = None;
        }
        let mut dropped = false;
        for state in self.states.iter_mut().chain(self.custom.values_mut()) {
            if state.block_marked_through(through) {
                state.block = None;
                state.touched_in_block = false;
                dropped = true;
            }
        }
        if dropped {
            self.views_rederive();
        }
    }

    /// The block the values marked up to mutation `through` were set in may
    /// have ended, with another open in its place: what is in force now is
    /// for an in-block probe to read.
    pub(crate) fn block_values_unknown_mark(&mut self, through: u64) {
        let mut marked = false;
        for state in self.states.iter_mut().chain(self.custom.values_mut()) {
            if state.block.is_some() && state.block_marked_through(Some(through)) {
                state.block = Some(SettingValue::Unknown);
                marked = true;
            }
        }
        if marked {
            self.views_rederive();
        }
    }

    /// A block opened behind statements the proxy could not read: any
    /// setting may hold a value of the block's own, for an in-block probe to
    /// read. A reported setting is left to origin's `ParameterStatus`.
    pub(crate) fn block_values_all_unknown_mark(&mut self) {
        self.mutation_seq += 1;
        let seq = self.mutation_seq;
        self.block_unread_since = Some(seq);
        for state in self.states.iter_mut().chain(self.custom.values_mut()) {
            if !state.reported {
                state.block_unknown_mark(seq);
            }
        }
        self.views_rederive();
    }

    /// Apply a settings probe's row (one column per [`Guc::ALL`] entry) under
    /// the status its `ReadyForQuery` carried. `seq` is the sequence the probe
    /// was injected at: it fills only values that were unknown since before
    /// then, never a known value and never one a later statement marked
    /// (the sample predates that statement on origin).
    pub(crate) fn probe_apply(
        &mut self,
        columns: &[Option<EcoString>],
        status: TransactionStatus,
        seq: u64,
    ) {
        if status == TransactionStatus::Failed {
            debug!("settings probe answered in a failed block, discarding");
            return;
        }
        let in_block = status == TransactionStatus::InTransaction;
        for (guc, column) in Guc::ALL.into_iter().zip(columns) {
            // A fixed setting is never NULL; an unreadable column stays unknown.
            let Some(value) = column else {
                continue;
            };
            self.state_mut(guc)
                .sample_apply(&SettingValue::Known(value.clone()), in_block, seq);
        }
        let custom_columns = columns.get(Guc::ALL.len()..).unwrap_or_default();
        for (name, column) in self.probe_custom_names.iter().zip(custom_columns) {
            if let Some(state) = self.custom.get_mut(name) {
                state.sample_apply(&SettingValue::sampled(column), in_block, seq);
            }
        }
        self.views_rederive();
    }

    /// The user `$user` expands to: the current role when one is set, else the
    /// session authorization, else the startup user. Each at the value in
    /// force: the open block's override when it has one.
    fn user_for_search_path(&self) -> Option<&str> {
        self.role_in_force(true)
    }

    /// Whether [`Self::user_for_search_path`] is settled, rather than a
    /// fallback past an unknown `role` or `session_authorization`.
    fn user_for_search_path_known(&self) -> bool {
        let known = |guc: Guc| self.effective(guc, true).known();
        match known(Guc::Role) {
            Some(role) if !role.eq_ignore_ascii_case("none") => true,
            Some(_) => known(Guc::SessionAuthorization).is_some(),
            None => false,
        }
    }

    /// The role origin runs a statement as at this scope: the current role
    /// when one is set, else the session authorization, else the startup user.
    fn role_in_force(&self, in_block: bool) -> Option<&str> {
        let known = |guc: Guc| self.effective(guc, in_block).known();
        if let Some(role) = known(Guc::Role)
            && !role.eq_ignore_ascii_case("none")
        {
            return Some(role);
        }
        known(Guc::SessionAuthorization).or(self.startup_user.as_deref())
    }

    fn views_rederive(&mut self) {
        let in_block_value = self.state(Guc::SearchPath).block.as_ref();
        let effective = in_block_value.unwrap_or(&self.state(Guc::SearchPath).session);
        let (search_path, write_search_path) = match effective {
            SettingValue::Known(value) | SettingValue::Stated(value) => {
                let parsed = SearchPath::parse(value);
                let state = SearchPathState::resolved(&parsed, self.user_for_search_path());
                let user_certain =
                    !parsed.session_user_listed() || self.user_for_search_path_known();
                let write = user_certain.then(|| state.resolve()).flatten();
                (state, write)
            }
            SettingValue::Unknown | SettingValue::Unset => (SearchPathState::Unknown, None),
        };
        if search_path != self.search_path {
            self.search_path = search_path;
        }
        self.write_search_path = write_search_path;
        self.isolation = match self.state(Guc::DefaultTransactionIsolation).session.known() {
            Some(value) => match IsolationLevel::parse(value) {
                Some(level) => IsolationState::Known(level),
                None => IsolationState::Unknown,
            },
            None => IsolationState::Unknown,
        };
        self.idle = self.scope_views_build(false);
        self.block = self.scope_views_build(true);
    }
}

/// The level as `SHOW default_transaction_isolation` prints it.
fn isolation_setting_text(level: IsolationLevel) -> &'static str {
    match level {
        IsolationLevel::ReadCommitted => "read committed",
        IsolationLevel::RepeatableRead => "repeatable read",
        IsolationLevel::Serializable => "serializable",
    }
}

/// The settings probe: one `current_setting` column per [`Guc::ALL`] entry,
/// in order. `missing_ok` so an unset custom setting yields NULL rather than
/// an error. A literal so it is a `&'static str` for [`ProbeQuery`]; the unit
/// test pins it to the enum.
pub(crate) const SETTINGS_PROBE_SQL: &str = "SELECT current_setting('search_path',true),current_setting('timezone',true),current_setting('datestyle',true),current_setting('intervalstyle',true),current_setting('standard_conforming_strings',true),current_setting('backslash_quote',true),current_setting('transform_null_equals',true),current_setting('array_nulls',true),current_setting('default_text_search_config',true),current_setting('gin_fuzzy_search_limit',true),current_setting('timezone_abbreviations',true),current_setting('extra_float_digits',true),current_setting('bytea_output',true),current_setting('client_encoding',true),current_setting('lc_monetary',true),current_setting('lc_numeric',true),current_setting('lc_time',true),current_setting('xmlbinary',true),current_setting('xmloption',true),current_setting('role',true),current_setting('session_authorization',true),current_setting('row_security',true),current_setting('default_transaction_isolation',true)";

#[cfg(test)]
mod tests {
    #![allow(clippy::wildcard_enum_match_arm)]

    use super::*;
    use crate::query::guc::GucSet;

    fn all_known(status: TransactionStatus) -> SessionSettings {
        let mut settings = SessionSettings::new();
        settings.startup_user_set(Some("alice"));
        settings.probe_apply(&sample("public"), status, settings.probe_seq());
        settings
    }

    /// A forwarded statement that touches no setting (every plain write)
    /// leaves the views and the probe sequence alone.
    #[test]
    fn test_inert_effect_leaves_views_and_sequence_untouched() {
        let mut settings = all_known(TransactionStatus::Idle);
        let keying = settings.serve_keying(false).expect("every setting known");
        let seq = settings.probe_seq();
        settings.effect_apply(SettingsEffect::default(), false);
        assert!(Arc::ptr_eq(
            &keying,
            &settings.serve_keying(false).expect("every setting known")
        ));
        assert_eq!(settings.probe_seq(), seq);
    }

    /// A read dispatches with the views built at the last change: the same
    /// `Arc`s until a value changes, fresh ones reflecting the change after.
    #[test]
    fn test_scope_views_are_shared_until_a_value_changes() {
        let mut settings = all_known(TransactionStatus::Idle);
        let keying = settings.serve_keying(false).expect("every setting known");
        let output = settings.output_settings(false);
        assert!(Arc::ptr_eq(
            &keying,
            &settings.serve_keying(false).expect("every setting known")
        ));
        assert!(Arc::ptr_eq(&output, &settings.output_settings(false)));

        settings.parameter_status(Guc::TimeZone, "Asia/Tokyo");
        let changed = settings.serve_keying(false).expect("every setting known");
        assert!(!Arc::ptr_eq(&keying, &changed));
        assert_eq!(changed.literals.timezone, "Asia/Tokyo");
        assert_ne!(settings.output_settings(false).profile(), output.profile());
    }

    /// A probe row with `search_path` set and every other setting a plain value.
    fn sample(search_path: &str) -> Vec<Option<EcoString>> {
        Guc::ALL
            .into_iter()
            .map(|guc| match guc {
                Guc::SearchPath => Some(search_path.into()),
                Guc::Role => Some("none".into()),
                Guc::SessionAuthorization => Some("alice".into()),
                Guc::DefaultTransactionIsolation => Some("read committed".into()),
                Guc::StandardConformingStrings | Guc::ArrayNulls => Some("on".into()),
                Guc::TransformNullEquals => Some("off".into()),
                Guc::GinFuzzySearchLimit => Some("0".into()),
                Guc::ClientEncoding => Some("UTF8".into()),
                _ => Some("x".into()),
            })
            .collect()
    }

    fn resolved(settings: &SessionSettings) -> Vec<String> {
        settings
            .search_path()
            .resolve()
            .expect("resolved search_path")
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    #[test]
    fn test_probe_sql_matches_guc_order() {
        let columns: Vec<String> = Guc::ALL
            .into_iter()
            .map(|guc| format!("current_setting('{}',true)", guc.name()))
            .collect();
        assert_eq!(SETTINGS_PROBE_SQL, format!("SELECT {}", columns.join(",")));
    }

    /// The value of the one custom setting `name` a read is keyed on.
    fn custom_value(
        settings: &SessionSettings,
        name: &EcoString,
        in_block: bool,
    ) -> CustomSettingValue {
        let context = settings.session_term_context(std::slice::from_ref(name), in_block);
        let [(setting, value)] = &context.settings[..] else {
            panic!("one setting, got {:?}", context.settings);
        };
        assert_eq!(setting, name);
        value.clone()
    }

    /// A tracked custom setting (PGC-113): required by a read, it is unknown
    /// until the probe samples it, whose NULL is "unset"; a literal `SET`
    /// makes it known without a probe; `SET LOCAL` scopes it to the block.
    #[test]
    fn test_custom_settings_are_probed_set_and_scoped() {
        let tenant = EcoString::from("app.tenant");
        let mut settings = all_known(TransactionStatus::Idle);
        assert!(!settings.probe_needed(false));
        settings.custom_require(std::slice::from_ref(&tenant));
        assert!(
            settings.probe_needed(false),
            "a required setting is unknown"
        );
        assert_eq!(
            custom_value(&settings, &tenant, false),
            CustomSettingValue::Unknown
        );
        let sql = settings.probe_sql().expect("custom columns");
        assert!(sql.starts_with(SETTINGS_PROBE_SQL), "{sql}");
        assert!(
            sql.ends_with(",current_setting('app.tenant',true)"),
            "{sql}"
        );

        let mut columns = sample("public");
        columns.push(None);
        settings.probe_apply(&columns, TransactionStatus::Idle, settings.probe_seq());
        assert!(!settings.probe_needed(false));
        assert_eq!(
            custom_value(&settings, &tenant, false),
            CustomSettingValue::Unset
        );

        let set = |value: &str, local: bool| CustomSettingEffect {
            name: tenant.clone(),
            value: Some(value.into()),
            parameter: None,
            local,
        };
        settings.custom_effects_apply(&[set("7", false)], false);
        assert!(
            !settings.probe_needed(false),
            "a literal SET needs no probe"
        );
        let context = settings.session_term_context(std::slice::from_ref(&tenant), false);
        assert_eq!(
            context.settings,
            vec![(tenant.clone(), CustomSettingValue::Known("7".into()))]
        );
        assert_eq!(context.current_user.as_deref(), Some("alice"));

        settings.custom_effects_apply(&[set("8", true)], true);
        assert_eq!(
            custom_value(&settings, &tenant, true),
            CustomSettingValue::Known("8".into()),
            "the block's value"
        );
        assert_eq!(
            custom_value(&settings, &tenant, false),
            CustomSettingValue::Known("7".into()),
            "the session's value outside the block"
        );
        settings.block_values_drop(None);
        assert_eq!(
            custom_value(&settings, &tenant, true),
            CustomSettingValue::Known("7".into())
        );
    }

    /// `RESET` leaves a custom setting's value to a probe, and `RESET ALL`
    /// every custom setting's.
    #[test]
    fn test_custom_setting_reset_is_left_to_a_probe() {
        let tenant = EcoString::from("app.tenant");
        let mut settings = all_known(TransactionStatus::Idle);
        settings.custom_require(std::slice::from_ref(&tenant));
        let mut columns = sample("public");
        columns.push(None);
        settings.probe_apply(&columns, TransactionStatus::Idle, settings.probe_seq());
        let effect = |value: Option<&str>| CustomSettingEffect {
            name: tenant.clone(),
            value: value.map(EcoString::from),
            parameter: None,
            local: false,
        };
        settings.custom_effects_apply(&[effect(Some("7"))], false);
        assert!(!settings.probe_needed(false));

        settings.custom_effects_apply(&[effect(None)], false);
        assert!(settings.probe_needed(false));
        settings.probe_apply(&columns, TransactionStatus::Idle, settings.probe_seq());
        settings.custom_effects_apply(&[effect(Some("9"))], false);
        settings.effect_apply(SettingsEffect::all(), false);
        assert!(settings.probe_needed(false));
        assert_eq!(
            custom_value(&settings, &tenant, false),
            CustomSettingValue::Unknown
        );
    }

    #[test]
    fn test_new_connection_forwards_until_probed() {
        let mut settings = SessionSettings::new();
        assert!(settings.probe_needed(false));
        assert_eq!(
            settings.serve_search_path(false),
            Err(SettingsForwardReason::SettingUnknown(Guc::SearchPath))
        );
        settings.probe_apply(
            &sample("public"),
            TransactionStatus::Idle,
            settings.probe_seq(),
        );
        assert!(!settings.probe_needed(false));
        assert_eq!(resolved(&settings), vec!["public"]);
        assert_eq!(
            settings.isolation(),
            IsolationState::Known(IsolationLevel::ReadCommitted)
        );
    }

    #[test]
    fn test_parameter_status_sets_and_marks_reported() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.parameter_status(Guc::SearchPath, r#""$user", public"#);
        assert_eq!(resolved(&settings), vec!["alice", "public"]);
        // Reported: a later SET is left to origin, nothing becomes unknown.
        settings.effect_apply(SettingsEffect::guc(Guc::SearchPath, false), false);
        assert!(!settings.probe_needed(false));
        assert_eq!(resolved(&settings), vec!["alice", "public"]);
    }

    #[test]
    fn test_set_marks_unknown_and_probe_restores() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.effect_apply(SettingsEffect::guc(Guc::SearchPath, false), false);
        assert!(settings.probe_needed(false));
        assert_eq!(settings.search_path(), &SearchPathState::Unknown);
        assert_eq!(
            settings.serve_search_path(false),
            Err(SettingsForwardReason::SettingUnknown(Guc::SearchPath))
        );
        settings.probe_apply(
            &sample("myapp, public"),
            TransactionStatus::Idle,
            settings.probe_seq(),
        );
        assert_eq!(resolved(&settings), vec!["myapp", "public"]);
    }

    #[test]
    fn test_set_local_scopes_to_block_and_reverts_at_exit() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.effect_apply(SettingsEffect::guc(Guc::SearchPath, true), true);
        // Session value untouched; the block needs a probe.
        assert!(settings.probe_needed(true));
        assert!(!settings.probe_needed(false));
        settings.probe_apply(
            &sample("blockschema"),
            TransactionStatus::InTransaction,
            settings.probe_seq(),
        );
        assert_eq!(resolved(&settings), vec!["blockschema"]);
        assert!(settings.serve_search_path(true).is_ok());
        settings.block_values_drop(None);
        assert_eq!(resolved(&settings), vec!["public"]);
        assert!(!settings.probe_needed(false));
    }

    #[test]
    fn test_set_inside_block_marks_both_scopes() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.effect_apply(SettingsEffect::guc(Guc::TimeZone, false), true);
        assert!(settings.probe_needed(true));
        settings.probe_apply(
            &sample("public"),
            TransactionStatus::InTransaction,
            settings.probe_seq(),
        );
        assert!(!settings.probe_needed(true));
        // Commit or rollback: the session value is still unknown until a
        // probe outside the block says.
        settings.block_values_drop(None);
        assert!(settings.probe_needed(false));
        assert_eq!(
            settings.serve_search_path(false),
            Err(SettingsForwardReason::SettingUnknown(Guc::TimeZone))
        );
        settings.probe_apply(
            &sample("public"),
            TransactionStatus::Idle,
            settings.probe_seq(),
        );
        assert!(!settings.probe_needed(false));
    }

    #[test]
    fn test_untouched_block_needs_no_probe_at_exit() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.block_values_drop(None);
        assert!(!settings.probe_needed(false));
        assert!(settings.serve_search_path(false).is_ok());
    }

    #[test]
    fn test_rollback_to_savepoint_reverts_touched_block_values() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.effect_apply(SettingsEffect::guc(Guc::TimeZone, true), true);
        settings.probe_apply(
            &sample("public"),
            TransactionStatus::InTransaction,
            settings.probe_seq(),
        );
        assert!(!settings.probe_needed(true));
        settings.effect_apply(SettingsEffect::BLOCK_REVERT, true);
        assert!(settings.probe_needed(true));
        assert_eq!(
            settings.effective(Guc::TimeZone, true),
            &SettingValue::Unknown
        );
        assert_eq!(
            settings.effective(Guc::SearchPath, true),
            &SettingValue::Known("public".into())
        );
    }

    #[test]
    fn test_isolation_default_not_sampled_inside_a_block() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.session_unknown_mark(Guc::DefaultTransactionIsolation);
        assert!(!settings.probe_needed(true), "cannot be learned in a block");
        assert!(settings.probe_needed(false));
        // It never gates a read: the block's level is fixed at BEGIN.
        assert!(settings.serve_search_path(true).is_ok());
        assert!(settings.serve_search_path(false).is_ok());
        // A block-scoped change to it is invisible to reads.
        settings.effect_apply(
            SettingsEffect::guc(Guc::DefaultTransactionIsolation, true),
            true,
        );
        assert!(!settings.probe_needed(true));
        settings.probe_apply(
            &sample("public"),
            TransactionStatus::InTransaction,
            settings.probe_seq(),
        );
        assert_eq!(settings.isolation(), IsolationState::Unknown);
        settings.probe_apply(
            &sample("public"),
            TransactionStatus::Idle,
            settings.probe_seq(),
        );
        assert_eq!(
            settings.isolation(),
            IsolationState::Known(IsolationLevel::ReadCommitted)
        );
        settings.isolation_known_set(IsolationLevel::Serializable);
        assert_eq!(
            settings.isolation(),
            IsolationState::Known(IsolationLevel::Serializable)
        );
    }

    /// A probe injected before a later SET sampled origin before that SET ran:
    /// its value must not fill what the SET marked unknown.
    #[test]
    fn test_probe_fills_only_values_unknown_since_before_it() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.effect_apply(SettingsEffect::guc(Guc::ExtraFloatDigits, false), false);
        let probe_seq = settings.probe_seq();
        settings.effect_apply(SettingsEffect::guc(Guc::ByteaOutput, false), false);
        let mut row = sample("public");
        row[Guc::ByteaOutput as usize] = Some("hex".into());
        settings.probe_apply(&row, TransactionStatus::Idle, probe_seq);
        assert_eq!(
            settings.effective(Guc::ExtraFloatDigits, false),
            &SettingValue::Known("x".into())
        );
        assert_eq!(
            settings.effective(Guc::ByteaOutput, false),
            &SettingValue::Unknown
        );
        assert!(settings.probe_needed(false));
        let mut row = sample("public");
        row[Guc::ByteaOutput as usize] = Some("escape".into());
        settings.probe_apply(&row, TransactionStatus::Idle, settings.probe_seq());
        assert_eq!(
            settings.effective(Guc::ByteaOutput, false),
            &SettingValue::Known("escape".into())
        );
    }

    /// Settings that change parsing forward the session while set.
    #[test]
    fn test_parsing_incompatible_settings_forward() {
        let mut settings = all_known(TransactionStatus::Idle);
        assert!(settings.serve_search_path(false).is_ok());
        for (guc, bad, good) in [
            (Guc::StandardConformingStrings, "off", "on"),
            (Guc::TransformNullEquals, "on", "off"),
            (Guc::ArrayNulls, "off", "on"),
            (Guc::GinFuzzySearchLimit, "100", "0"),
            (Guc::ClientEncoding, "LATIN1", "UTF8"),
        ] {
            settings.effect_apply(SettingsEffect::guc(guc, false), false);
            let mut row = sample("public");
            row[guc as usize] = Some(bad.into());
            settings.probe_apply(&row, TransactionStatus::Idle, settings.probe_seq());
            assert_eq!(
                settings.serve_search_path(false),
                Err(SettingsForwardReason::ParsingIncompatible(guc)),
                "{guc}={bad}"
            );
            settings.effect_apply(SettingsEffect::guc(guc, false), false);
            let mut row = sample("public");
            row[guc as usize] = Some(good.into());
            settings.probe_apply(&row, TransactionStatus::Idle, settings.probe_seq());
            assert!(settings.serve_search_path(false).is_ok(), "{guc}={good}");
        }
    }

    #[test]
    fn test_failed_block_sample_is_discarded() {
        let mut settings = SessionSettings::new();
        settings.probe_apply(
            &sample("public"),
            TransactionStatus::Failed,
            settings.probe_seq(),
        );
        assert!(settings.probe_needed(false));
    }

    #[test]
    fn test_role_drives_user_expansion() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.parameter_status(Guc::SearchPath, "$user, public");
        assert_eq!(resolved(&settings), vec!["alice", "public"]);
        // `SET ROLE bob`: the role is unknown until the probe says.
        settings.effect_apply(SettingsEffect::guc(Guc::Role, false), false);
        let mut row = sample("$user, public");
        row[Guc::Role as usize] = Some("bob".into());
        settings.probe_apply(&row, TransactionStatus::Idle, settings.probe_seq());
        assert_eq!(resolved(&settings), vec!["bob", "public"]);
    }

    fn resolved_write(settings: &SessionSettings) -> Option<Vec<String>> {
        settings
            .search_path_resolved()
            .map(|path| path.iter().map(ToString::to_string).collect())
    }

    /// `$user` on the path expands through the role in force, which a
    /// forwarded `SET ROLE` or `SET SESSION AUTHORIZATION` leaves unknown
    /// until the probe lands. The path a write resolves along is withheld
    /// meanwhile: the stale expansion could name the wrong user's schema.
    #[test]
    fn test_write_path_withheld_while_user_expansion_is_stale() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.parameter_status(Guc::SearchPath, "$user, public");
        assert_eq!(
            resolved_write(&settings),
            Some(vec!["alice".into(), "public".into()])
        );
        settings.effect_apply(SettingsEffect::guc(Guc::SessionAuthorization, false), false);
        assert_eq!(
            resolved_write(&settings),
            None,
            "session_authorization unknown, role none"
        );
        settings.probe_apply(
            &sample("$user, public"),
            TransactionStatus::Idle,
            settings.probe_seq(),
        );
        assert_eq!(
            resolved_write(&settings),
            Some(vec!["alice".into(), "public".into()])
        );
        settings.effect_apply(SettingsEffect::guc(Guc::Role, false), false);
        assert_eq!(resolved_write(&settings), None, "role unknown");
        let mut row = sample("$user, public");
        row[Guc::Role as usize] = Some("bob".into());
        settings.probe_apply(&row, TransactionStatus::Idle, settings.probe_seq());
        assert_eq!(
            resolved_write(&settings),
            Some(vec!["bob".into(), "public".into()])
        );
        // A path without `$user` does not depend on the user at all.
        settings.parameter_status(Guc::SearchPath, "public");
        settings.effect_apply(SettingsEffect::guc(Guc::Role, false), false);
        assert_eq!(resolved_write(&settings), Some(vec!["public".into()]));
    }

    #[test]
    fn test_pg_catalog_after_schema_forwards() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.effect_apply(SettingsEffect::guc(Guc::SearchPath, false), false);
        settings.probe_apply(
            &sample("myschema, pg_catalog"),
            TransactionStatus::Idle,
            settings.probe_seq(),
        );
        assert_eq!(settings.search_path(), &SearchPathState::BuiltinsShadowed);
        assert_eq!(
            settings.serve_search_path(false),
            Err(SettingsForwardReason::BuiltinsShadowed)
        );
        assert!(!settings.probe_needed(false), "the value is known");
        settings.effect_apply(SettingsEffect::guc(Guc::SearchPath, false), false);
        settings.probe_apply(
            &sample("pg_catalog, myschema"),
            TransactionStatus::Idle,
            settings.probe_seq(),
        );
        assert_eq!(resolved(&settings), vec!["pg_catalog", "myschema"]);
    }

    #[test]
    fn test_reset_all_marks_every_unreported_setting() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.parameter_status(Guc::ClientEncoding, "UTF8");
        settings.effect_apply(SettingsEffect::all(), false);
        assert_eq!(
            settings.effective(Guc::ClientEncoding, false),
            &SettingValue::Known("UTF8".into())
        );
        assert_eq!(
            settings.effective(Guc::TimeZone, false),
            &SettingValue::Unknown
        );
        let _ = GucSet::EMPTY;
    }

    /// An idle sample answers a probe injected before a `SET LOCAL` was
    /// forwarded: it says nothing about the block the `SET LOCAL` opened, so
    /// the block mark stays.
    #[test]
    fn test_idle_sample_keeps_a_block_mark_made_after_injection() {
        let mut settings = all_known(TransactionStatus::Idle);
        let seq = settings.probe_seq();
        settings.effect_apply(SettingsEffect::guc(Guc::ByteaOutput, true), true);
        settings.probe_apply(&sample("public"), TransactionStatus::Idle, seq);
        assert!(
            settings.probe_needed(true),
            "the block value is still unknown"
        );
        assert_eq!(
            settings.effective(Guc::ByteaOutput, true),
            &SettingValue::Unknown
        );
    }

    /// `SET LOCAL` outside a block changes nothing at origin (a warning), so
    /// it must not leave a block mark that no probe would ever clear.
    #[test]
    fn test_local_set_outside_a_block_changes_nothing() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.effect_apply(SettingsEffect::guc(Guc::SearchPath, true), false);
        assert_eq!(resolved(&settings), vec!["public"]);
        assert!(!settings.probe_needed(false));
        assert!(settings.serve_search_path(false).is_ok());
    }

    /// `$user` follows the role in force for the read: a `SET LOCAL ROLE`
    /// inside the block, once the in-block probe has read it.
    #[test]
    fn test_user_expands_from_the_block_role() {
        let mut settings = SessionSettings::new();
        settings.startup_user_set(Some("alice"));
        let path = r#""$user", public"#;
        settings.probe_apply(&sample(path), TransactionStatus::Idle, settings.probe_seq());
        assert_eq!(resolved(&settings), vec!["alice", "public"]);
        settings.effect_apply(SettingsEffect::guc(Guc::Role, true), true);
        assert!(settings.probe_needed(true));
        let mut row = sample(path);
        row[Guc::Role as usize] = Some("bob".into());
        settings.probe_apply(&row, TransactionStatus::InTransaction, settings.probe_seq());
        assert_eq!(resolved(&settings), vec!["bob", "public"]);
        settings.block_values_drop(None);
        assert_eq!(resolved(&settings), vec!["alice", "public"]);
    }

    /// A block-scoped set of a custom setting the session had no value for
    /// defines it: after the block, and after a `SET LOCAL` outside one,
    /// origin reads the empty string where it read NULL, so the session value
    /// is left to a probe. A session value already known is not touched.
    #[test]
    fn test_local_set_of_an_absent_custom_setting_is_probed_after() {
        let tenant = EcoString::from("app.tenant");
        let absent = |settings: &mut SessionSettings| {
            settings.custom_require(std::slice::from_ref(&tenant));
            let mut columns = sample("public");
            columns.push(None);
            settings.probe_sql();
            settings.probe_apply(&columns, TransactionStatus::Idle, settings.probe_seq());
        };
        let value_at = |settings: &SessionSettings, in_block: bool| {
            settings
                .session_term_context(std::slice::from_ref(&tenant), in_block)
                .settings
                .remove(0)
                .1
        };
        let set_local = CustomSettingEffect {
            name: tenant.clone(),
            value: Some("acme".into()),
            parameter: None,
            local: true,
        };

        let mut settings = all_known(TransactionStatus::Idle);
        absent(&mut settings);
        assert_eq!(value_at(&settings, false), CustomSettingValue::Unset);
        settings.custom_effects_apply(std::slice::from_ref(&set_local), true);
        assert_eq!(
            value_at(&settings, true),
            CustomSettingValue::Known("acme".into())
        );
        settings.block_values_drop(None);
        assert_eq!(value_at(&settings, false), CustomSettingValue::Unknown);
        assert!(settings.probe_needed(false));
        let mut columns = sample("public");
        columns.push(Some("".into()));
        settings.probe_apply(&columns, TransactionStatus::Idle, settings.probe_seq());
        assert_eq!(
            value_at(&settings, false),
            CustomSettingValue::Known("".into())
        );

        let mut settings = all_known(TransactionStatus::Idle);
        absent(&mut settings);
        settings.custom_effects_apply(std::slice::from_ref(&set_local), false);
        assert_eq!(
            value_at(&settings, false),
            CustomSettingValue::Unknown,
            "outside a block"
        );
        assert!(settings.probe_needed(false));

        let mut settings = all_known(TransactionStatus::Idle);
        settings.custom_effects_apply(
            &[CustomSettingEffect {
                name: tenant.clone(),
                value: Some("7".into()),
                parameter: None,
                local: false,
            }],
            false,
        );
        settings.custom_effects_apply(std::slice::from_ref(&set_local), true);
        settings.block_values_drop(None);
        assert_eq!(
            value_at(&settings, false),
            CustomSettingValue::Known("7".into()),
            "a known session value stays"
        );
        assert!(!settings.probe_needed(false));
    }

    /// (PGC-695) A session value read off a statement is given up when
    /// origin answers with an error, which may have rolled the statement
    /// back: a probe injected after the error reads it again, and one
    /// injected before does not fill it. A value origin gave stays.
    #[test]
    fn test_stated_session_value_is_read_again_after_an_error() {
        let tenant = EcoString::from("app.tenant");
        let region = EcoString::from("app.region");
        let value_at = |settings: &SessionSettings, name: &EcoString| {
            settings
                .session_term_context(std::slice::from_ref(name), false)
                .settings
                .remove(0)
                .1
        };
        let mut settings = all_known(TransactionStatus::Idle);
        settings.custom_require(std::slice::from_ref(&region));
        let mut columns = sample("public");
        columns.push(Some("eu".into()));
        settings.probe_sql();
        settings.probe_apply(&columns, TransactionStatus::Idle, settings.probe_seq());

        let before = settings.probe_seq();
        settings.custom_effects_apply(
            &[CustomSettingEffect {
                name: tenant.clone(),
                value: Some("2".into()),
                parameter: None,
                local: false,
            }],
            false,
        );
        settings.isolation_known_set(IsolationLevel::Serializable);
        assert_eq!(
            value_at(&settings, &tenant),
            CustomSettingValue::Known("2".into())
        );
        assert!(!settings.probe_needed(false));

        settings.stated_values_revoke();
        assert_eq!(value_at(&settings, &tenant), CustomSettingValue::Unknown);
        assert_eq!(settings.isolation(), IsolationState::Unknown);
        assert_eq!(
            value_at(&settings, &region),
            CustomSettingValue::Known("eu".into()),
            "origin's own value stays"
        );
        assert!(settings.probe_needed(false));

        let mut columns = sample("public");
        columns.extend([Some("eu".into()), Some("1".into())]);
        settings.probe_sql();
        settings.probe_apply(&columns, TransactionStatus::Idle, before);
        assert_eq!(
            value_at(&settings, &tenant),
            CustomSettingValue::Unknown,
            "a sample taken before the error"
        );
        settings.probe_apply(&columns, TransactionStatus::Idle, settings.probe_seq());
        assert_eq!(
            value_at(&settings, &tenant),
            CustomSettingValue::Known("1".into())
        );
        assert_eq!(
            settings.isolation(),
            IsolationState::Known(IsolationLevel::ReadCommitted)
        );

        // Nothing stated: an error changes nothing and costs no probe.
        let seq = settings.probe_seq();
        settings.stated_values_revoke();
        assert_eq!(settings.probe_seq(), seq);
        assert!(!settings.probe_needed(false));
    }

    /// (PGC-695) A block value read off a statement is not given up by an
    /// error: the failed block serves nothing, and its end drops the value.
    #[test]
    fn test_block_value_outlasts_an_error() {
        let tenant = EcoString::from("app.tenant");
        let set = |value: &str, local: bool| CustomSettingEffect {
            name: tenant.clone(),
            value: Some(value.into()),
            parameter: None,
            local,
        };
        let mut settings = all_known(TransactionStatus::Idle);
        settings.custom_effects_apply(&[set("1", false)], false);
        settings.custom_effects_apply(&[set("2", true)], true);
        settings.stated_values_revoke();
        assert_eq!(
            settings
                .session_term_context(std::slice::from_ref(&tenant), true)
                .settings,
            vec![(tenant.clone(), CustomSettingValue::Known("2".into()))]
        );
        assert!(!settings.probe_needed(true));
        assert!(
            settings.probe_needed(false),
            "the session value is read again"
        );
    }

    /// (PGC-691) A block value forwarded behind a block-opening statement is
    /// the next block's: the end of the block before it leaves it alone.
    #[test]
    fn test_block_value_marked_behind_an_opening_outlasts_the_block_before_it() {
        let tenant = EcoString::from("app.tenant");
        let set_local = |value: &str| CustomSettingEffect {
            name: tenant.clone(),
            value: Some(value.into()),
            parameter: None,
            local: true,
        };
        let in_block = |settings: &SessionSettings| {
            settings
                .session_term_context(std::slice::from_ref(&tenant), true)
                .settings
        };
        let mut settings = all_known(TransactionStatus::Idle);
        settings.custom_effects_apply(
            &[CustomSettingEffect {
                local: false,
                ..set_local("7")
            }],
            false,
        );

        settings.custom_effects_apply(&[set_local("8")], true);
        let opening = settings.probe_seq();
        settings.block_values_drop(Some(opening));
        assert_eq!(
            in_block(&settings),
            vec![(tenant.clone(), CustomSettingValue::Known("7".into()))],
            "the ended block's value is gone"
        );

        settings.custom_effects_apply(&[set_local("8")], true);
        let opening = settings.probe_seq();
        settings.custom_effects_apply(&[set_local("9")], true);
        settings.block_values_drop(Some(opening));
        assert_eq!(
            in_block(&settings),
            vec![(tenant.clone(), CustomSettingValue::Known("9".into()))],
            "the next block's value stays"
        );
        settings.block_values_drop(None);
        assert_eq!(
            in_block(&settings),
            vec![(tenant.clone(), CustomSettingValue::Known("7".into()))]
        );
    }

    /// (PGC-691) Block values of a block that may have ended are read again
    /// by an in-block probe; one marked behind the opening is left known.
    #[test]
    fn test_block_values_of_a_block_that_may_have_ended_are_read_again() {
        let tenant = EcoString::from("app.tenant");
        let mut settings = all_known(TransactionStatus::Idle);
        settings.effect_apply(SettingsEffect::guc(Guc::SearchPath, true), true);
        settings.probe_apply(
            &sample("blockschema"),
            TransactionStatus::InTransaction,
            settings.probe_seq(),
        );
        assert_eq!(resolved(&settings), vec!["blockschema"]);

        let opening = settings.probe_seq();
        settings.custom_effects_apply(
            &[CustomSettingEffect {
                name: tenant.clone(),
                value: Some("9".into()),
                parameter: None,
                local: true,
            }],
            true,
        );
        settings.block_values_unknown_mark(opening);
        assert!(settings.probe_needed(true), "the path is read again");
        assert_eq!(
            settings
                .session_term_context(std::slice::from_ref(&tenant), true)
                .settings,
            vec![(tenant.clone(), CustomSettingValue::Known("9".into()))]
        );

        let mut columns = sample("public");
        columns.push(Some("9".into()));
        let _ = settings.probe_sql();
        settings.probe_apply(
            &columns,
            TransactionStatus::InTransaction,
            settings.probe_seq(),
        );
        assert!(!settings.probe_needed(true));
        assert_eq!(resolved(&settings), vec!["public"]);
    }

    /// (PGC-697) A change made in a request's own transaction is applied
    /// again as the block's once a `BEGIN` of that request opens it: marked
    /// behind the opening it is the block's value, and the session value it
    /// stated waits on how the block ends.
    #[test]
    fn test_change_applied_again_behind_an_opening_is_the_blocks() {
        let tenant = EcoString::from("app.tenant");
        let value_at = |settings: &SessionSettings, in_block: bool| {
            settings
                .session_term_context(std::slice::from_ref(&tenant), in_block)
                .settings
                .remove(0)
                .1
        };
        let set = |local: bool| CustomSettingEffect {
            name: tenant.clone(),
            value: Some("2".into()),
            parameter: None,
            local,
        };
        for local in [true, false] {
            let mut settings = all_known(TransactionStatus::Idle);
            settings.custom_effects_apply(
                &[CustomSettingEffect {
                    value: Some("1".into()),
                    ..set(false)
                }],
                false,
            );
            settings.custom_effects_apply(&[set(local)], false);
            let opening = settings.probe_seq();
            settings.custom_effects_apply(&[set(local)], true);
            settings.block_values_drop(Some(opening));
            assert_eq!(
                value_at(&settings, true),
                CustomSettingValue::Known("2".into()),
                "local {local}: the block opens with the value"
            );
            settings.block_values_drop(None);
            let after = if local {
                CustomSettingValue::Known("1".into())
            } else {
                CustomSettingValue::Unknown
            };
            assert_eq!(value_at(&settings, false), after, "local {local}");
        }
    }

    /// (PGC-697) In a block no statement the proxy read opened, a sample is
    /// the block's value, never the session's: the text that opened it may
    /// have set the value for the transaction ahead of its `BEGIN`.
    #[test]
    fn test_block_opened_unseen_keeps_its_samples_to_itself() {
        let mut settings = all_known(TransactionStatus::Idle);
        settings.effect_apply(SettingsEffect::all(), false);
        settings.block_values_all_unknown_mark();
        assert!(settings.probe_needed(true));
        settings.probe_apply(
            &sample("blockschema"),
            TransactionStatus::InTransaction,
            settings.probe_seq(),
        );
        assert!(!settings.probe_needed(true));
        assert_eq!(resolved(&settings), vec!["blockschema"]);

        settings.block_values_drop(None);
        assert!(
            settings.probe_needed(false),
            "the session values are read after the block"
        );
        settings.probe_apply(
            &sample("public"),
            TransactionStatus::Idle,
            settings.probe_seq(),
        );
        assert_eq!(resolved(&settings), vec!["public"]);
    }

    /// (PGC-697) A custom setting first tracked inside a block that changed
    /// settings the proxy could not name (opened unseen, or behind a
    /// statement that may set any) may hold a value of the block's: its
    /// sample there is not the session's, and is gone with the block.
    #[test]
    fn test_custom_setting_first_tracked_in_an_unread_block_is_the_blocks() {
        let tenant = EcoString::from("app.tenant");
        let value_at = |settings: &SessionSettings, in_block: bool| {
            settings
                .session_term_context(std::slice::from_ref(&tenant), in_block)
                .settings
                .into_iter()
                .next()
                .map(|(_, value)| value)
        };
        let unseen: fn(&mut SessionSettings) = |settings| settings.block_values_all_unknown_mark();
        let any_set: fn(&mut SessionSettings) =
            |settings| settings.effect_apply(SettingsEffect::all(), true);
        for (label, block_unread) in [("opened unseen", unseen), ("any setting set", any_set)] {
            let mut settings = all_known(TransactionStatus::Idle);
            block_unread(&mut settings);
            settings.custom_require(std::slice::from_ref(&tenant));
            let _ = settings.probe_sql();
            let mut columns = sample("public");
            columns.push(Some("2".into()));
            settings.probe_apply(
                &columns,
                TransactionStatus::InTransaction,
                settings.probe_seq(),
            );
            assert_eq!(
                value_at(&settings, true),
                Some(CustomSettingValue::Known("2".into())),
                "{label}"
            );

            settings.block_values_drop(None);
            assert_eq!(
                value_at(&settings, false),
                Some(CustomSettingValue::Unknown),
                "{label}: the session value is read after the block"
            );

            // The next block is one the proxy reads: a setting first tracked
            // in it has only the session's value.
            let region = EcoString::from("app.region");
            settings.custom_require(std::slice::from_ref(&region));
            let _ = settings.probe_sql();
            let mut columns = sample("public");
            columns.extend([Some("eu".into()), Some("2".into())]);
            settings.probe_apply(
                &columns,
                TransactionStatus::InTransaction,
                settings.probe_seq(),
            );
            settings.block_values_drop(None);
            let after = settings.session_term_context(std::slice::from_ref(&region), false);
            assert_eq!(
                after.settings,
                vec![(region, CustomSettingValue::Known("eu".into()))],
                "{label}"
            );
        }
    }
}
