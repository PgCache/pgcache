//! Origin probes: queries the proxy injects on a connection's origin socket
//! for its own bookkeeping, whose responses are swallowed rather than relayed.
//!
//! Five probes exist — the session-settings sample (PGC-287: one
//! `current_setting` column per tracked setting, covering the pre-PG18
//! search_path discovery of ADR-006 and the isolation default of ADR-054),
//! `SHOW transaction_isolation` for a block whose level is unknown (ADR-054),
//! `SELECT pg_current_wal_insert_lsn()` (ADR-048), and the snapshot and WAL
//! position either side of the Bind of a portal origin holds for the rows
//! past those the cache stored (ADR-077). Each is an exchange of
//! its own on the origin socket, so its reply is recognised by position
//! however many client requests are in flight around it (see
//! `proxy::exchange`). A probe is injected at an origin `ReadyForQuery`,
//! client-visible or a probe's own, once origin has answered every client
//! request written so far: one still in flight can change what origin does
//! with a probe behind it (a `COPY ... FROM STDIN` has origin read the probe
//! as copy data; a failure inside a block has it refused). A client request
//! may still arrive behind a probe. A cached read does not wait long for
//! one: the client is not read past a queued cache slot, so the last
//! `ReadyForQuery` ahead of it has nothing behind it.
//!
//! Outside a block a probe is a simple Query. Inside one it is an
//! extended-protocol group on a statement and a portal of the proxy's own: a
//! simple Query there would replace the unnamed portal the client may still
//! be reading, and drop an unnamed statement that a block failing later
//! leaves no way to prepare again. The settings probe runs inside blocks too
//! — a `SET LOCAL` value is what an in-block read must honour — and its own
//! `ReadyForQuery` status scopes the sample. The commit-LSN probe must not
//! run inside a block and is skipped while one is open or a forwarded `BEGIN`
//! is unacknowledged; its status is the final check.

use std::sync::LazyLock;

use ecow::EcoString;
use postgres_types::PgLsn;
use tokio_util::bytes::Bytes;
use tracing::debug;

use super::{ConnectionState, PortalProbe};
use crate::cache::portal_proof::OriginRead;
use crate::pg::protocol::{
    backend::{PgBackendMessage, PgBackendMessageType, TransactionStatus, data_row_columns},
    frontend::ProbeQuery,
};
use crate::pg::{Lsn, OriginSnapshot};
use crate::proxy::exchange::{ProbeKind, ProbeResult};
use crate::proxy::session_settings::SETTINGS_PROBE_SQL;

const SETTINGS_PROBE: ProbeQuery = ProbeQuery::new(SETTINGS_PROBE_SQL);
const WAL_INSERT_LSN_PROBE: ProbeQuery = ProbeQuery::new("SELECT pg_current_wal_insert_lsn()");
const SNAPSHOT_PROBE: ProbeQuery = ProbeQuery::new("SELECT pg_current_snapshot()");
/// `SHOW`, not `current_setting`: a `SELECT` would take the block's snapshot
/// and so refuse a `SET TRANSACTION` the client has yet to send.
const BLOCK_ISOLATION_PROBE: ProbeQuery = ProbeQuery::new("SHOW transaction_isolation");

/// The commit-LSN probe, encoded once: it follows every forwarded write.
static WAL_INSERT_LSN_PROBE_MESSAGE: LazyLock<Bytes> =
    LazyLock::new(|| WAL_INSERT_LSN_PROBE.message_bytes());

impl ConnectionState {
    /// Inject every probe the connection's state calls for. Run after each
    /// origin `ReadyForQuery`. Skipped while origin holds an open
    /// extended-protocol group (a simple Query would end the group, and a
    /// failed one discards it unanswered) and while a client request is
    /// unanswered: its `ReadyForQuery` runs the pass again.
    pub(super) fn probes_inject(&mut self) {
        if !self.exchanges.at_rest() || self.exchanges.client_replies_pending() {
            return;
        }
        if self.settings_probe_wanted() {
            debug!("session settings unknown, probing");
            let seq = self.session_settings.probe_seq();
            // The fixed probe unless the connection tracks custom settings,
            // whose columns follow the fixed ones (PGC-113).
            let custom = self
                .session_settings
                .probe_sql()
                .and_then(ProbeQuery::dynamic);
            self.probe_query_send(
                ProbeKind::SessionSettings { seq },
                custom.as_ref().unwrap_or(&SETTINGS_PROBE),
            );
            crate::metrics::handles().conn.settings_probes.increment(1);
        }
        if self.block_isolation_probe_wanted() {
            debug!("block isolation level unknown, probing");
            self.probe_query_send(ProbeKind::BlockIsolation, &BLOCK_ISOLATION_PROBE);
        }
        self.commit_lsn_probe_inject();
    }

    /// A cached read of the client's is next in line inside a block that has
    /// no snapshot. On origin that read would take it, so a settings probe
    /// held for one goes out now. Returns whether the read waits for a probe.
    pub(super) fn held_probe_release(&mut self) -> bool {
        if self.block_snapshot.taken()
            || !self.in_transaction()
            || !self.egress.cache_dispatch_ready()
        {
            return false;
        }
        self.block_snapshot.client_read_apply();
        self.probes_inject();
        self.read_probe_pending()
    }

    /// Whether a settings probe would learn something now and none is in
    /// flight. A failed block rejects the probe like any statement, and its
    /// sample would be discarded: wait for the block to end. In a block that
    /// has no snapshot yet the probe's `SELECT` would take it, ahead of the
    /// client's first query: wait for that query.
    fn settings_probe_wanted(&self) -> bool {
        if self.transaction_status == TransactionStatus::Failed {
            return false;
        }
        if self.forwarding_into_block() && !self.block_snapshot.taken() {
            return false;
        }
        if !self
            .session_settings
            .probe_needed(self.forwarding_into_block())
        {
            return false;
        }
        !self
            .exchanges
            .probe_pending(ProbeKind::SessionSettings { seq: 0 })
    }

    /// Maintain the read-after-write log (ADR-048): drop writes the CDC
    /// watermark has passed, then bound the still-unstamped writes with a
    /// commit-LSN probe. The probe runs after every write forwarded before it,
    /// so its LSN bounds exactly the writes recorded through `stamp_seq`; a
    /// write forwarded later has a higher sequence and is left for the next
    /// probe. Never injected into a block, where those writes are uncommitted.
    fn commit_lsn_probe_inject(&mut self) {
        if self.write_log.is_empty() {
            return;
        }
        // Read the watermark through the current dispatch so a cache restart
        // never surfaces a stale-high value.
        if let Some(watermark) = self.dispatch_handle.settled_lsn() {
            self.write_log.purge(watermark);
        }
        if self.forwarding_into_block()
            || self
                .exchanges
                .probe_pending(ProbeKind::CommitLsn { stamp_seq: 0 })
        {
            return;
        }
        if let Some(stamp_seq) = self.write_log.stamp_seq() {
            self.probe_send(
                ProbeKind::CommitLsn { stamp_seq },
                WAL_INSERT_LSN_PROBE_MESSAGE.clone(),
            );
            crate::metrics::handles().raw.probes.increment(1);
        }
    }

    /// Write the snapshot probe that goes ahead of the Bind of `portal`,
    /// which origin is to hold for the rows past those the cache stored.
    pub(super) fn portal_probe_begin(&mut self, portal: EcoString) {
        self.portal_probe = Some(PortalProbe {
            portal,
            before: None,
        });
        self.probe_query_send(ProbeKind::PortalSnapshot, &SNAPSHOT_PROBE);
    }

    /// Write the WAL position probe that goes behind that Bind.
    pub(super) fn portal_probe_end(&mut self) {
        self.probe_query_send(ProbeKind::PortalLsn, &WAL_INSERT_LSN_PROBE);
    }

    /// Both probes around a portal's Bind are answered: record what they
    /// read with the stored rows. A probe origin refused, or a portal gone
    /// since, leaves the portal to origin.
    fn portal_probe_settle(&mut self, after: Option<Lsn>) {
        let Some(probe) = self.portal_probe.take() else {
            return;
        };
        let read = probe
            .before
            .zip(after)
            .map(|(before, after)| OriginRead { before, after });
        if !self.session.portal_origin_read(&probe.portal, read) {
            debug!("portal probes unanswered; origin answers the portal");
            self.session.portal_sent(&probe.portal);
        }
    }

    /// Whether a probe in flight decides how a queued cached read is keyed
    /// or whether it may be served at all: the read waits for its reply.
    pub(super) fn read_probe_pending(&self) -> bool {
        self.exchanges
            .probe_pending(ProbeKind::SessionSettings { seq: 0 })
            || self.exchanges.probe_pending(ProbeKind::BlockIsolation)
    }

    /// Write a probe to origin in the form that fits where it lands: a simple
    /// Query outside a block, the group on the proxy's own statement and
    /// portal inside one.
    fn probe_query_send(&mut self, kind: ProbeKind, probe: &ProbeQuery) {
        if self.forwarding_into_block() {
            self.exchanges.probe_push(kind);
            self.origin_write_buf
                .push_back(probe.extended_message_bytes());
        } else {
            self.probe_send(kind, probe.message_bytes());
        }
    }

    /// Write a simple Query of the proxy's own to origin. Like any simple
    /// Query it drops origin's unnamed statement.
    pub(super) fn probe_send(&mut self, kind: ProbeKind, message: Bytes) {
        self.exchanges.probe_push(kind);
        self.session.origin_simple_query();
        self.origin_write_buf.push_back(message);
    }

    /// Consume one origin message that belongs to the probe origin is
    /// answering. Its `ReadyForQuery` completes the probe and runs
    /// another injection pass.
    #[expect(clippy::wildcard_enum_match_arm)]
    pub(super) fn probe_message_handle(&mut self, msg: &PgBackendMessage) {
        match msg.message_type {
            PgBackendMessageType::DataRows => {
                if let Some(columns) = data_row_columns(&msg.data) {
                    self.exchanges
                        .probe_row(columns.iter().map(|c| c.map(Into::into)).collect());
                }
            }
            PgBackendMessageType::ReadyForQuery => {
                let status = TransactionStatus::from_ready_for_query(&msg.data);
                if let Some(result) = self.exchanges.probe_complete() {
                    self.probe_apply(result, status);
                }
                self.probes_inject();
            }
            _ => {}
        }
    }

    /// Apply a completed probe. An unreadable value leaves the state as it
    /// was (unknown means forward; the next `ReadyForQuery` re-probes) rather
    /// than looping.
    fn probe_apply(&mut self, result: ProbeResult, status: TransactionStatus) {
        match (result.kind, result.row) {
            (ProbeKind::SessionSettings { seq }, Some(columns)) => {
                debug!(?status, "received session settings sample");
                self.session_settings_update(|settings| {
                    settings.probe_apply(&columns, status, seq);
                });
            }
            (ProbeKind::CommitLsn { stamp_seq }, Some(columns)) => {
                if status != TransactionStatus::Idle {
                    debug!("commit-LSN probe answered inside a block, discarding");
                    return;
                }
                if let Some(Some(value)) = columns.first()
                    && let Ok(lsn) = value.parse::<PgLsn>()
                {
                    self.write_log.stamp(stamp_seq, Lsn::from(lsn));
                }
            }
            (ProbeKind::BlockIsolation, row) => self.block_isolation_sample_apply(row, status),
            (ProbeKind::UnnamedRelease, _) => {}
            (ProbeKind::PortalSnapshot, row) => {
                let snapshot = row
                    .as_ref()
                    .and_then(|columns| columns.first()?.as_deref())
                    .and_then(OriginSnapshot::text_parse);
                if let Some(probe) = &mut self.portal_probe {
                    probe.before = snapshot;
                }
            }
            (ProbeKind::PortalLsn, row) => {
                let after = row
                    .as_ref()
                    .and_then(|columns| columns.first()?.as_deref())
                    .and_then(|value| value.parse::<PgLsn>().ok())
                    .map(Lsn::from);
                self.portal_probe_settle(after);
            }
            (kind, None) => debug!(?kind, "probe returned no row"),
        }
    }
}
