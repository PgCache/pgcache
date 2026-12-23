use std::num::NonZeroU32;
use std::sync::Arc;

use tokio_util::bytes::{BufMut, Bytes, BytesMut};
use tracing::{debug, trace};

use super::ConnectionState;
use super::describe_cache::describe_cache_get;
use super::extended_buffer::{
    AwaitedDescribe, CacheCandidate, ExecuteEntry, ExecuteSnapshot, ExtendedBuffer, OriginFrames,
    buffer_effects,
};
use super::plan::ForwardEnd;
use super::session::{Portal, Statement, StatementId, StatementState};
use crate::cache::QueryParameters;
use crate::cache::messages::{DescribeReply, PipelineDescribe, PortalRun, StatementDescription};
use crate::pg::protocol::backend::TransactionStatus;
use crate::pg::protocol::encode::CLOSE_COMPLETE_MSG;
use crate::pg::protocol::extended::{
    ParsedBindMessage, ParsedCloseMessage, parse_bind_message, parse_close_message,
    parse_describe_message, parse_execute_message, parse_parse_message,
};
use crate::pg::protocol::session::StatementType;
use crate::proxy::query::{Action, ForwardReason, analyze};
use crate::query::ast::LiteralValue;
use crate::query::transform::{
    delete_statement_parameterize, insert_statement_parameterize, placeholder_literal,
    update_statement_parameterize,
};
use crate::query::write::{
    CustomSettingEffect, CustomSettingEffects, SessionEffect, StatementEffects, WriteClass,
};

/// What Parse-time analysis decided about a statement.
struct StatementAnalysis {
    sql_type: StatementType,
    /// What forwarding an Execute of it does to the connection's tracked
    /// state.
    effects: StatementEffects,
}

/// Resolve a parameterized INSERT's `$N` cells against a portal's bind values so
/// it keeps row-level precision (PGC-370). Any other class passes through. On a
/// substitution failure (out-of-bounds, undecodable, or missing OIDs) the INSERT
/// degrades to table-conservative rather than trusting an unsubstituted cell.
fn write_class_bind(class: &WriteClass, portal: &Portal, stmt: &Statement) -> WriteClass {
    // Substitute `$n` bind values into row-enumerable write predicates so the
    // read-after-write gate reasons about concrete values (PGC-370/386). A
    // substitution error (out-of-range index, undecodable value) degrades the
    // write to table-level: a partially-bound predicate must never be trusted.
    // Non-row writes carry nothing to substitute, so params are built lazily.
    let parameters = || QueryParameters {
        values: portal.parameter_values.clone(),
        formats: portal.parameter_formats.clone(),
        oids: stmt.parameter_oids.clone(),
    };
    match class {
        WriteClass::InsertRows(insert) => {
            match insert_statement_parameterize(insert, &parameters()) {
                Ok(substituted) => WriteClass::InsertRows(Arc::new(substituted)),
                Err(_) => WriteClass::Table(insert.relation.clone()),
            }
        }
        WriteClass::DeleteRows(delete) => {
            match delete_statement_parameterize(delete, &parameters()) {
                Ok(substituted) => WriteClass::DeleteRows(Arc::new(substituted)),
                Err(_) => WriteClass::Table(delete.relation.clone()),
            }
        }
        WriteClass::UpdateRows(update) => {
            match update_statement_parameterize(update, &parameters()) {
                Ok(substituted) => WriteClass::UpdateRows(Arc::new(substituted)),
                Err(_) => WriteClass::Table(update.relation.clone()),
            }
        }
        WriteClass::Table(_) | WriteClass::Connection | WriteClass::ConnectionUnstampable => {
            class.clone()
        }
    }
}

/// Resolve a `set_config` value that arrives as a bind parameter against the
/// portal (PGC-580), so the setting is known without a probe. A value that
/// does not decode to text stays unknown, and the probe samples it.
fn custom_settings_bind(
    effects: &CustomSettingEffects,
    portal: &Portal,
    stmt: &Statement,
) -> CustomSettingEffects {
    if effects.iter().all(|effect| effect.parameter.is_none()) {
        return effects.clone();
    }
    let parameters = QueryParameters {
        values: portal.parameter_values.clone(),
        formats: portal.parameter_formats.clone(),
        oids: stmt.parameter_oids.clone(),
    };
    effects
        .iter()
        .map(|effect| {
            let Some(placeholder) = effect.parameter else {
                return effect.clone();
            };
            let value = match placeholder_literal(placeholder, &parameters) {
                Ok(LiteralValue::String(value)) => Some(value),
                Ok(_) | Err(_) => None,
            };
            CustomSettingEffect {
                name: effect.name.clone(),
                value,
                parameter: None,
                local: effect.local,
            }
        })
        .collect()
}

impl ConnectionState {
    /// Flush any buffered extended protocol messages to origin.
    pub(super) fn extended_buffer_flush_to_origin(&mut self) {
        // A Flush forwards the whole buffer, including sealed Executes — apply
        // their effects before the buffer is consumed.
        if let Some(effects) = self.extended.buffer_peek().map(buffer_effects) {
            for entry_effects in effects {
                self.forwarded_effects_apply(&entry_effects);
            }
        }
        if let Some(buffer) = self.extended.buffer_take() {
            if buffer.unnamed_missing {
                self.origin_unnamed_release();
            }
            let frames = self.buffer_frames_build(buffer, &[]);
            self.origin_frames_write(frames, None);
        }
    }

    /// The unit's frames and `terminator` as one write to origin. What
    /// origin lacks goes just ahead of the first client frame that uses it:
    /// if origin refuses it, the frames before that one are still answered.
    fn buffer_frames_build(
        &mut self,
        mut buffer: ExtendedBuffer,
        terminator: &[u8],
    ) -> OriginFrames {
        let mut frames = OriginFrames::new(buffer.awaited_take());
        let mut bytes = buffer.bytes_concat();
        bytes.extend_from_slice(terminator);
        let mut rest = bytes.freeze();
        let mut written = 0;
        let mut client_frames_to = |frames: &mut OriginFrames, at: usize| {
            let cut = at.saturating_sub(written).min(rest.len());
            if cut > 0 {
                frames.client_frames(rest.split_to(cut));
                written += cut;
            }
        };
        let mut portals = std::mem::take(&mut buffer.portal_needs)
            .into_iter()
            .filter(|portal| portal.bring.is_some())
            .peekable();
        for need in std::mem::take(&mut buffer.needs) {
            while let Some(portal) = portals.next_if(|portal| portal.at < need.at) {
                client_frames_to(&mut frames, portal.at);
                self.origin_portal_ensure(&mut frames, portal);
            }
            if self.origin_statement_lacked(need.statement) {
                client_frames_to(&mut frames, need.at);
                self.origin_statement_ensure(&mut frames, need.statement);
            }
        }
        for portal in portals {
            client_frames_to(&mut frames, portal.at);
            self.origin_portal_ensure(&mut frames, portal);
        }
        if !rest.is_empty() {
            frames.client_frames(rest);
        }
        frames
    }

    /// Forward a frame the proxy could not read, behind whatever is
    /// buffered ahead of it: origin is the one to refuse it.
    pub(super) fn unreadable_frame_forward(&mut self, frame: Bytes) {
        self.deferred_close_completes_flush();
        self.extended_buffer_flush_to_origin();
        self.origin_frames_write(OriginFrames::client(frame), None);
    }

    /// Forward the unit's frames to origin, ended as `end` says. Records
    /// metrics for any Execute among them.
    pub(super) fn extended_buffer_forward_to_origin(
        &mut self,
        buffer: ExtendedBuffer,
        end: ForwardEnd<'_>,
    ) {
        if let Some(first) = buffer.entries.first() {
            self.forward_metrics_record(first);
        }
        for entry_effects in buffer_effects(&buffer) {
            self.forwarded_effects_apply(&entry_effects);
        }

        if buffer.unnamed_missing {
            self.origin_unnamed_release();
        }
        let terminator = match end {
            ForwardEnd::Client(terminator) => terminator,
            ForwardEnd::ProxySync => &[],
        };
        let mut frames = self.buffer_frames_build(buffer, terminator);
        if matches!(end, ForwardEnd::ProxySync) {
            frames.proxy_sync();
        }
        self.telemetry.origin_forward(None);
        self.origin_frames_write(frames, None);
    }

    /// Count a forwarded batch by its first Execute.
    fn forward_metrics_record(&self, first: &ExecuteEntry) {
        let m = crate::metrics::handles();
        m.query.uncacheable.increment(1);
        // A cacheable read in a failed block forwards so origin reports the
        // aborted-transaction error.
        if first.candidate.is_some() && self.transaction_status == TransactionStatus::Failed {
            m.txn.forward_failed.increment(1);
        }
        let statement = first
            .portal_name
            .as_deref()
            .and_then(|portal_name| self.portal_statement(portal_name));
        match statement.map(|(_, stmt)| &stmt.sql_type) {
            Some(StatementType::NonSelect) => m.query.unsupported.increment(1),
            Some(StatementType::ParseError) => m.query.invalid.increment(1),
            Some(StatementType::Cacheable(_) | StatementType::UncacheableSelect) | None => {}
        }
    }

    /// The portal named `portal_name` and the prepared statement it binds.
    fn portal_statement(&self, portal_name: &str) -> Option<(&Portal, &Statement)> {
        self.session.portal_statement(portal_name)
    }

    /// A Parse: analyze cacheability, propose the statement, buffer bytes.
    /// The parsed SQL is a refcounted view into the frame.
    pub(super) fn parse_frame_handle(&mut self, data: Bytes) {
        let Ok(parsed) = parse_parse_message(&data) else {
            self.unreadable_frame_forward(data);
            return;
        };
        let analysis = self.statement_analyze(&parsed.sql);
        // Origin refuses a Parse under a name that is taken, which it can
        // only do while it holds the statement that has the name.
        let taken = (!parsed.statement_name.is_empty())
            .then(|| self.session.statement_bound(&parsed.statement_name))
            .flatten();
        debug!("parsed statement received {}", parsed.statement_name);
        if analysis.effects.session != SessionEffect::None {
            self.session_effect_needs_add(&analysis.effects.session);
        }
        let statement = self.session.parse_receive(Statement::new(
            parsed.statement_name,
            parsed.sql,
            parsed.parameter_oids,
            analysis.sql_type,
            analysis.effects,
            data.clone(),
        ));

        let buffer = self.extended.buffer_get_or_create();
        if let Some(taken) = taken {
            buffer.need_add(taken);
        }
        let seg = &mut buffer.pending;
        if seg.has_parse {
            seg.dirty = true;
        }
        seg.has_parse = true;
        seg.parses.push(statement);
        seg.bytes.push(data);
        trace!("net: Parse buffered");
    }

    /// Cacheability analysis is memoized in `cacheability_cache` (shared with
    /// the simple-query path); a hit skips the parse/convert/classify entirely.
    /// The statement's effects, settings changes included, are memoized with
    /// the verdict.
    fn statement_analyze(&mut self, sql: &str) -> StatementAnalysis {
        let analyzed = analyze(
            sql,
            &mut self.cacheability_cache,
            &self.function_catalog.load(),
        );
        let (sql_type, effects) = match analyzed {
            Ok(Action::CacheCheck(ast)) => {
                (StatementType::Cacheable(ast), StatementEffects::default())
            }
            // `pgcache_explain(...)` is only intercepted on the simple-query
            // path; over the extended protocol it forwards to origin (which has
            // no such function), preserving pre-PGC-345 behavior.
            Ok(Action::Explain(_)) => (
                StatementType::UncacheableSelect,
                StatementEffects::default(),
            ),
            Ok(Action::Forward(ForwardReason::UncacheableSelect, effects)) => {
                (StatementType::UncacheableSelect, effects)
            }
            Ok(Action::Forward(
                ForwardReason::UnsupportedStatement | ForwardReason::Invalid,
                effects,
            )) => (StatementType::NonSelect, effects),
            // Origin refuses to prepare several statements; a text of none
            // is prepared, and rare enough to share the answer.
            Ok(Action::ForwardBatch(_)) => (StatementType::NonSelect, StatementEffects::unknown()),
            // pg_query failed but origin may still parse it (parser version
            // skew): any Execute of this statement could be a write, so record
            // conservatively at connection scope — the same failure direction
            // as the simple path (PGC-448).
            Err(_) => (StatementType::ParseError, StatementEffects::unknown()),
        };
        StatementAnalysis { sql_type, effects }
    }

    /// A Bind: bind the portal, buffer bytes.
    pub(super) fn bind_frame_handle(&mut self, data: Bytes) {
        if let Ok(parsed) = parse_bind_message(&data) {
            let unnamed = parsed.statement_name.is_empty();
            let statement = self.session.statement_resolve(&parsed.statement_name);
            let portal_name = parsed.portal_name.clone();
            // Origin refuses a Bind of a named portal that exists. One the
            // cache served is brought there first and stays as it is.
            let taken = self
                .session
                .portal(&portal_name)
                .filter(|_| !portal_name.is_empty())
                .map(|portal| portal.local_only);
            let portal_taken = taken.is_some();
            let bring = (taken == Some(true))
                .then(|| self.portal_bring(&portal_name))
                .flatten();
            if taken != Some(true) {
                self.portal_bind(parsed, statement, data.clone());
            }
            let needed = statement.and_then(|statement| self.statement_needed(statement));
            let session = statement
                .and_then(|statement| self.session.statement(statement))
                .map(|stmt| &stmt.effects.session)
                .filter(|session| **session != SessionEffect::None)
                .cloned();
            if let Some(session) = session {
                self.session_effect_needs_add(&session);
            }

            let buffer = self.extended.buffer_get_or_create();
            buffer.unnamed_missing |= unnamed && statement.is_none();
            if portal_taken {
                buffer.forward_only = true;
                buffer.portal_use(&portal_name, bring);
            }
            buffer.pending.bind_portal = Some(portal_name);
            if let Some(needed) = needed {
                buffer.need_add(needed);
            }
            let seg = &mut buffer.pending;
            if seg.has_bind {
                seg.dirty = true;
            }
            seg.has_bind = true;
            seg.bytes.push(data);
            trace!("net: Bind buffered");
            return;
        }
        self.unreadable_frame_forward(data);
    }

    /// Bind the portal a Bind names to `statement`, the statement it means.
    fn portal_bind(
        &mut self,
        parsed: ParsedBindMessage,
        statement: Option<StatementId>,
        bind_frame: Bytes,
    ) {
        let Some(statement) = statement else {
            // Origin refuses the Bind; whatever the name was bound to is not
            // what a later Execute runs.
            self.session.portal_close(&parsed.portal_name);
            return;
        };
        self.session.portal_bind(
            parsed.portal_name,
            Portal {
                statement,
                bind_frame,
                local_only: false,
                stored: None,
                parameter_values: parsed.parameter_values,
                parameter_formats: parsed.parameter_formats,
                result_formats: parsed.result_formats,
            },
        );
    }

    /// `statement`, unless its Parse is among the frames being gathered.
    pub(super) fn statement_needed(&self, statement: StatementId) -> Option<StatementId> {
        let received = self
            .session
            .statement(statement)
            .is_some_and(|stmt| stmt.state() == StatementState::Received);
        (!received).then_some(statement)
    }

    /// An Execute: seal the frames since the last one into an entry, with
    /// what serving or forwarding it needs.
    pub(super) fn execute_frame_handle(&mut self, data: Bytes) {
        let parsed = parse_execute_message(&data).ok();
        // PostgreSQL runs a portal to its end for a row limit of 0 or less.
        let execute_max_rows = parsed
            .as_ref()
            .and_then(|parsed| u32::try_from(parsed.max_rows).ok())
            .and_then(NonZeroU32::new);
        let portal_name = parsed.map(|parsed| parsed.portal_name);

        // Snapshot the cache candidate now, while the portal/statement still
        // reflect this execute's Bind/Parse (a later execute may rebind the
        // same — usually unnamed — portal). The current segment's Describe
        // decides whether the statement's stored description is required.
        let describe = self
            .extended
            .buffer
            .as_ref()
            .map_or(PipelineDescribe::None, |b| b.pending.describe);
        let portal_run = execute_max_rows.map_or(PortalRun::Whole, PortalRun::Limit);
        let candidate = portal_name.as_deref().and_then(|portal_name| {
            self.execute_cache_candidate(portal_name, describe, portal_run)
        });
        let snapshot = ExecuteSnapshot {
            candidate,
            effects: self.execute_effects(portal_name.as_deref()),
            portal_name,
        };
        let bring = snapshot
            .portal_name
            .as_deref()
            .and_then(|portal_name| self.portal_bring_read(portal_name));
        let session = (snapshot.effects.session != SessionEffect::None)
            .then(|| snapshot.effects.session.clone());
        if let Some(session) = &session {
            self.session_effect_needs_add(session);
        }
        let buffer = self.extended.buffer_get_or_create();
        if let Some(portal_name) = &snapshot.portal_name {
            buffer.portal_use(portal_name, bring);
        }
        buffer.pending_seal(data, snapshot);
        if let Some(session) = &session {
            self.session_effect_apply(session);
        }
        trace!("net: Execute buffered");
    }

    /// Snapshot the effects of the statement an Execute targets, with this
    /// execute's own bind values substituted into a row-enumerable write —
    /// captured now for the same reason as `execute_cache_candidate`: a later
    /// execute in the batch may rebind the portal, and the write log must never
    /// alias one execute's values onto another (PGC-445). An unresolvable
    /// portal/statement (or an unparseable Execute) could be anything, so it
    /// snapshots the conservative unknown effects.
    fn execute_effects(&self, portal_name: Option<&str>) -> StatementEffects {
        let Some((portal, stmt)) = portal_name.and_then(|p| self.portal_statement(p)) else {
            return StatementEffects::unknown();
        };
        StatementEffects {
            write: stmt
                .effects
                .write
                .as_ref()
                .map(|class| write_class_bind(class, portal, stmt)),
            isolation: stmt.effects.isolation,
            transaction: stmt.effects.transaction,
            settings: stmt.effects.settings,
            custom_settings: custom_settings_bind(&stmt.effects.custom_settings, portal, stmt),
            session: stmt.effects.session.clone(),
        }
    }

    /// Snapshot a cacheable-query candidate for the portal an Execute targets,
    /// or a Bind that no frame of its unit runs.
    /// Returns None when the portal/statement doesn't resolve to a cacheable
    /// SELECT bound with result formats origin serves (and, for Describe('S'),
    /// origin's description of the statement). Global cache gating is checked
    /// separately at Sync.
    pub(super) fn execute_cache_candidate(
        &mut self,
        portal_name: &str,
        describe: PipelineDescribe,
        portal_run: PortalRun,
    ) -> Option<CacheCandidate> {
        let portal = self.session.portal(portal_name)?;
        // Origin fails the Execute of a portal bound with a code that is
        // neither text nor binary.
        if !portal.result_formats.codes_supported() {
            trace!("result format code is neither text nor binary");
            return None;
        }
        // Origin refuses a Bind whose parameter format codes are neither
        // none, one for all, nor one per parameter.
        let formats = portal.parameter_formats.len();
        if formats > 1 && formats != portal.parameter_values.len() {
            trace!("parameter format codes do not match the parameters");
            return None;
        }
        let statement = portal.statement;
        let stmt = self.session.statement_mut(statement)?;

        let cacheable_query = match &stmt.sql_type {
            StatementType::Cacheable(query) => query.clone(),
            StatementType::NonSelect
            | StatementType::UncacheableSelect
            | StatementType::ParseError => return None,
        };

        let describe = match describe {
            PipelineDescribe::None => DescribeReply::None,
            PipelineDescribe::Portal => DescribeReply::Portal,
            PipelineDescribe::Statement { before_bind } => {
                // A statement parsed again since origin described its text
                // (the unnamed one, in every batch) holds no description.
                if stmt.parameter_description.is_none() {
                    describe_cache_get(&mut self.describe_cache, stmt)?
                        .described
                        .statement_apply(stmt);
                }
                DescribeReply::Statement {
                    description: StatementDescription {
                        parameter_description: stmt.parameter_description.clone()?,
                        row_description: stmt.row_description.clone()?,
                    },
                    before_bind,
                }
            }
        };

        let oids = stmt.parameter_oids.clone();
        let portal = self.session.portal(portal_name)?;
        Some(CacheCandidate {
            cacheable_query,
            parameters: QueryParameters {
                values: portal.parameter_values.clone(),
                formats: portal.parameter_formats.clone(),
                oids,
            },
            result_formats: portal.result_formats.clone(),
            describe,
            statement,
            portal_run,
        })
    }

    /// Handle Describe message — buffer bytes and track describe metadata.
    pub(super) fn describe_frame_handle(&mut self, data: Bytes) {
        if let Ok(parsed) = parse_describe_message(&data) {
            let statement = (parsed.describe_type == b'S')
                .then(|| self.session.statement_resolve(&parsed.name))
                .flatten();
            let needed = statement.and_then(|statement| self.statement_needed(statement));
            let stmt = statement.and_then(|statement| self.session.statement(statement));
            let awaited = AwaitedDescribe {
                statement,
                parse_bytes: stmt.map(|stmt| stmt.parse_frame.clone()),
                cacheable: stmt
                    .is_some_and(|stmt| matches!(stmt.sql_type, StatementType::Cacheable(_))),
                parameter_description: None,
            };

            let unnamed_missing =
                parsed.describe_type == b'S' && parsed.name.is_empty() && statement.is_none();
            let bring = (parsed.describe_type == b'P')
                .then(|| self.portal_bring(&parsed.name))
                .flatten();
            let buffer = self.extended.buffer_get_or_create();
            buffer.unnamed_missing |= unnamed_missing;
            if parsed.describe_type == b'P' {
                buffer.portal_described = true;
                buffer.portal_use(&parsed.name, bring);
            }
            if let Some(needed) = needed {
                buffer.need_add(needed);
            }
            let seg = &mut buffer.pending;
            if seg.describe != PipelineDescribe::None {
                seg.dirty = true;
            }

            match parsed.describe_type {
                b'S' => {
                    seg.describe = PipelineDescribe::Statement {
                        before_bind: !seg.has_bind,
                    };
                    seg.describes.push(awaited);
                }
                b'P' => {
                    seg.describe = PipelineDescribe::Portal;
                }
                _ => {}
            }

            seg.bytes.push(data);
            trace!("net: Describe buffered");
            return;
        }
        self.unreadable_frame_forward(data);
    }

    /// Emit any deferred `CloseComplete`s (PGC-234: locally-handled Closes of
    /// statements the origin never prepared) as one ordered synth slot, so they
    /// keep their place ahead of whatever origin/cache response follows. Returns
    /// the count flushed.
    pub(super) fn deferred_close_completes_flush(&mut self) -> u32 {
        let n = self.extended.deferred_close_completes;
        if n == 1 {
            self.extended.deferred_close_completes = 0;
            self.egress
                .synth_push(Bytes::from_static(CLOSE_COMPLETE_MSG));
        } else if n > 1 {
            self.extended.deferred_close_completes = 0;
            let mut out = BytesMut::with_capacity(CLOSE_COMPLETE_MSG.len() * n as usize);
            for _ in 0..n {
                out.put_slice(CLOSE_COMPLETE_MSG);
            }
            self.egress.synth_push(out.freeze());
        }
        n
    }

    /// A Close. One of a statement origin does not hold is answered locally
    /// — see [`Self::close_locally_handled`]. Any other is origin's to
    /// answer, and takes the rest of the unit there with it.
    pub(super) fn close_frame_handle(&mut self, data: Bytes) {
        let parsed = parse_close_message(&data).ok();
        if let Some(parsed) = &parsed
            && self.close_locally_handled(parsed)
        {
            self.session.statement_close(&parsed.name, false);
            self.extended.deferred_close_completes += 1;
            crate::metrics::handles().conn.close_local.increment(1);
            return;
        }
        // A statement goes when origin answers the Close.
        if let Some(parsed) = &parsed
            && parsed.close_type == b'P'
        {
            self.session.portal_close(&parsed.name);
        }
        let buffer = self.extended.buffer_get_or_create();
        buffer.forward_only = true;
        buffer.pending.bytes.push(data);
    }

    /// Whether a Close can be answered locally (PGC-234): a statement
    /// origin does not hold, with no Parse of its name on the way there —
    /// forwarding the Close (and its paired Sync) would be a useless
    /// round-trip, so the
    /// `CloseComplete` is deferred to the unit's end. Only ahead of every
    /// other frame of the unit (`buffer` absent), and not while origin holds
    /// part of this group, so deferred completions can't reorder ahead of it.
    fn close_locally_handled(&self, parsed: &ParsedCloseMessage) -> bool {
        let group_local = self.extended.buffer.is_none() && self.exchanges.at_rest();
        if parsed.close_type != b'S' || !group_local {
            return false;
        }
        let name = parsed.name.as_str();
        let bound = self.session.statement_bound(name);
        bound == self.session.statement_resolve(name)
            && bound
                .and_then(|statement| self.session.statement(statement))
                .is_some_and(|stmt| stmt.state() == StatementState::Absent)
    }
}
