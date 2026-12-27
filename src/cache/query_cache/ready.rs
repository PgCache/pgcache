//! Answering a read from a Ready entry: the gates a hit passes, and how
//! many rows of the result the read needs and its serve keeps (ADR-077).

use std::sync::Arc;

use ecow::EcoString;
use tracing::debug;

use super::dispatch::DispatchTarget;
use super::serve::ServeEntry;
use super::{CacheDispatch, QueryRequest};
use crate::cache::messages::QueryCommand;
use crate::cache::privileges::PrivilegeCheck;
use crate::cache::query::{RowLimit, limit_is_sufficient};
use crate::cache::types::CachedQueryView;
use crate::cache::{CacheResult, reference_settings};
use crate::query::Fingerprint;
use crate::query::resolve::PrivilegeNeeds;
use crate::settings::{CachePolicy, DynamicConfig};

/// Kept reads of an entry's first rows left to origin before one asks for
/// the result whole: what admits a query, for the same reason. The cost of
/// loading it is worth paying for a read seen that often.
fn growth_threshold(cfg: &DynamicConfig) -> u32 {
    match cfg.cache_policy {
        CachePolicy::Fifo => 1,
        CachePolicy::Clock => cfg.admission_threshold.max(1),
    }
}

/// What a Ready entry does with a read.
enum ReadyRoute {
    /// The cache answers; `kept_rows` as [`CacheDispatch::kept_rows`] gives
    /// them.
    Serve { kept_rows: Option<u64> },
    /// Origin answers.
    Forward,
}

impl CacheDispatch {
    /// Serve a Ready query from the cache.
    pub(super) async fn ready_hit(
        &self,
        target: &DispatchTarget,
        entry: Option<&CachedQueryView>,
        mut msg: QueryRequest,
    ) -> CacheResult<()> {
        let fingerprint = target.fingerprint;
        let Some((entry, serving)) = entry.and_then(|entry| Some((entry, entry.serving.as_ref()?)))
        else {
            // The writer writes Ready with its serving; serve from origin
            // rather than guess if not.
            debug_assert!(false, "Ready entry without a serving {fingerprint}");
            debug!("ready entry without a serving, forwarding {fingerprint}");
            return msg.forward();
        };
        // A literal the writer could not canonicalise means what the
        // reference settings make of it; a session on other settings would
        // read different rows from origin.
        if serving.reference_only && msg.keying.literals != reference_settings::current().literals {
            crate::metrics::handles()
                .cache
                .reference_only_forward_total
                .increment(1);
            return msg.forward();
        }
        if !self.privilege_gate(&msg.effective_role, &serving.read_facts.privilege_needs) {
            return msg.forward();
        }
        let ReadyRoute::Serve { kept_rows } = self.ready_route(fingerprint, entry, &msg) else {
            self.metrics_miss_record(fingerprint);
            return msg.forward();
        };
        msg.kept_rows = kept_rows;
        self.metrics_hit_record(fingerprint);
        self.clock_reference_set(target.input.cache_policy, &fingerprint);
        let entry = ServeEntry {
            fingerprint,
            bound: Arc::clone(&serving.bound),
            serve_shape: Arc::clone(&serving.serve_shape),
            generation: entry.generation,
        };
        self.hit_serve(entry, msg, target.input.rows_needed).await
    }

    /// Whether the cache answers the read of `msg` from the Ready `entry`.
    /// A read whose portal outlives it is left to origin when the entry
    /// cannot answer every Execute the portal may get.
    fn ready_route(
        &self,
        fingerprint: Fingerprint,
        entry: &CachedQueryView,
        msg: &QueryRequest,
    ) -> ReadyRoute {
        // The entry may be another registration than the one the rows
        // needed were worked out against.
        let kept_rows = self.kept_rows(msg, Some(entry));
        if !msg.portal_keep() {
            return ReadyRoute::Serve { kept_rows };
        }
        // A result that outgrew the row cap is not stored whole again for
        // the reads the mark counts: one that can keep its first rows does,
        // the others go to origin.
        let marked = self.over_cap_marked(entry, msg.limit)
            && self.state_view.over_cap_forward_take(fingerprint);
        if kept_rows.is_some() {
            return ReadyRoute::Serve { kept_rows };
        }
        if marked {
            crate::metrics::handles()
                .cache
                .portal_snapshot_forward_over_cap
                .increment(1);
            return ReadyRoute::Forward;
        }
        let whole = entry
            .serving
            .as_ref()
            .is_some_and(|serving| limit_is_sufficient(serving.max_limit, msg.rows_needed()));
        if whole {
            ReadyRoute::Serve { kept_rows }
        } else {
            ReadyRoute::Forward
        }
    }

    /// Whether the entry's result outgrew the portal row cap and a result
    /// under `limit` can.
    fn over_cap_marked(&self, entry: &CachedQueryView, limit: RowLimit) -> bool {
        entry.over_cap_forwards > 0 && self.over_cap_possible(limit)
    }

    /// Whether a result under `limit` can outgrow the portal row cap. Queries
    /// that differ only in LIMIT share an entry, so one that cannot must not
    /// follow the entry's over-cap forwards.
    fn over_cap_possible(&self, limit: RowLimit) -> bool {
        limit
            .count
            .is_none_or(|count| count > self.state_view.portal_snapshots.max_rows)
    }

    /// Whether `role` may be served a read needing `needs` (PGC-463). A
    /// missing verdict forwards the read and asks the writer to look it up;
    /// a denied one forwards it to origin's own error.
    pub(super) fn privilege_gate(&self, role: &EcoString, needs: &PrivilegeNeeds) -> bool {
        let m = crate::metrics::handles();
        match self.state_view.privileges.check(role, needs) {
            PrivilegeCheck::Allowed => true,
            PrivilegeCheck::Denied => {
                m.query.privilege_forward_denied.increment(1);
                false
            }
            PrivilegeCheck::Pending(lookup) => {
                m.query.privilege_forward_pending.increment(1);
                if !lookup.is_empty()
                    && self
                        .query_tx
                        .send(QueryCommand::PrivilegeResolve(lookup))
                        .is_err()
                {
                    debug!("privilege lookup channel closed; forwarding");
                }
                false
            }
        }
    }

    /// Rows of the query's result the read of `msg` needs of `entry`. A read
    /// whose serve keeps the first rows needs those, until the entry's kept
    /// reads have been left to origin often enough: then it needs the
    /// result whole, up to the portal row cap, and an entry short of that
    /// is repopulated (ADR-077).
    pub(super) fn rows_needed_route(
        &self,
        msg: &QueryRequest,
        entry: Option<&CachedQueryView>,
        cfg: &DynamicConfig,
    ) -> Option<u64> {
        let Some(kept) = self.kept_rows(msg, entry) else {
            return msg.rows_needed();
        };
        let votes = entry.map_or(0, |entry| entry.growth_votes);
        if votes >= growth_threshold(cfg) && !self.state_view.throttled() {
            msg.rows_needed_kept(self.state_view.portal_snapshots.max_rows)
        } else {
            msg.rows_needed_kept(kept)
        }
    }

    /// Rows the serve of `msg` keeps of a longer result, leaving the rest
    /// to origin (ADR-077). `None` keeps the whole result: the cache holds
    /// it, within the portal row cap, and needs nothing of origin. A serve
    /// keeps the first rows only of a result the entry holds part of, or
    /// one that outgrew the row cap; the proxy can bind the portal on
    /// origin, and the query's order is total, so its first rows are the
    /// same rows there.
    fn kept_rows(&self, msg: &QueryRequest, entry: Option<&CachedQueryView>) -> Option<u64> {
        let entry = entry?;
        let serving = entry.serving.as_ref()?;
        if !serving.read_facts.order_total {
            return None;
        }
        let kept = self.kept_rows_offered(msg)?;
        let whole = limit_is_sufficient(serving.max_limit, msg.rows_needed());
        let over_cap = self.over_cap_marked(entry, msg.limit);
        (!whole || over_cap).then_some(kept)
    }

    /// Rows the serve of `msg` would keep of a longer result if the query's
    /// order is total.
    pub(super) fn kept_rows_offered(&self, msg: &QueryRequest) -> Option<u64> {
        let pipeline = msg.pipeline.as_ref()?;
        if !pipeline.rest_on_origin || !msg.portal_keep() {
            return None;
        }
        self.state_view
            .portal_snapshots
            .kept_rows(pipeline.portal_run)
    }
}
