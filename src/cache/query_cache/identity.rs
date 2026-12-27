//! Which cached query a request is: its session key, and the fingerprint
//! the key resolves to.

use std::sync::Arc;

use tokio::sync::oneshot;
use tracing::{debug, trace};

use super::{CacheDispatch, QueryRequest};
use crate::cache::messages::{QueryCommand, ResolveRequest, ResolveResult};
use crate::cache::query::SubstitutedQuery;
use crate::cache::refusals::Refusal;
use crate::query::keying_settings::KeyingSettings;
use crate::query::{Fingerprint, SessionKey};
use crate::settings::{DynamicConfig, TableVerdict};

impl CacheDispatch {
    /// The fingerprint the alias map has for a session key; `None` is an
    /// alias miss.
    pub(super) fn fingerprint_for_key(&self, key: SessionKey) -> Option<Fingerprint> {
        self.state_view
            .aliases
            .get(&key)
            .map(|alias| alias.fingerprint)
    }

    /// Ask the writer which fingerprint a session key resolves to under the
    /// request's keying settings. One round trip per (query, settings) pair
    /// process wide: the writer records the alias, so later requests find it
    /// in `fingerprint_for_key`. `None` when the query does not resolve
    /// (forward).
    pub(super) async fn session_key_resolve(
        &self,
        session_key: SessionKey,
        cacheable_query: SubstitutedQuery,
        keying: &Arc<KeyingSettings>,
    ) -> Option<Fingerprint> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let request = ResolveRequest {
            session_key,
            cacheable_query,
            keying: Arc::clone(keying),
            reply_tx,
        };
        if self.query_tx.send(QueryCommand::Resolve(request)).is_err() {
            debug!("resolve channel closed; forwarding query to origin");
            return None;
        }
        match reply_rx.await {
            Ok(ResolveResult::Resolved(fingerprint)) => Some(fingerprint),
            Ok(ResolveResult::Unresolvable) => {
                debug!("session key {session_key} did not resolve; forwarding");
                None
            }
            Err(_) => {
                debug!("resolve reply dropped; forwarding query to origin");
                None
            }
        }
    }

    /// A refusal the writer remembered for a table this read names
    /// (ADR-074): the read forwards without asking the writer again.
    fn read_refusal(&self, msg: &QueryRequest) -> Option<Refusal> {
        let role = msg
            .keying
            .rls
            .as_ref()
            .and_then(|rls| rls.current_user.as_deref());
        self.state_view.refusals.find(
            msg.query.tree().table_names(),
            &msg.keying.search_path,
            role,
        )
    }

    /// The identity of an admissible request, with the session key it was
    /// found under: through the alias map, or — once per (query, keying
    /// settings) pair — by asking the writer to resolve the query. `None`
    /// forwards: a table the table filter refuses, a table the writer
    /// refused before, a brand-new pair under throttle (before resolving,
    /// as a brand-new entry would), or a query that does not resolve.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub(super) async fn identity_resolve(
        &self,
        msg: &QueryRequest,
        cfg: &DynamicConfig,
    ) -> Option<(SessionKey, Fingerprint)> {
        let tables = msg.query.tree().table_names();
        match cfg.table_filter.references_verdict(tables) {
            TableVerdict::Cacheable => {}
            TableVerdict::NotAllowed => {
                crate::metrics::handles()
                    .query
                    .allowlist_skipped
                    .increment(1);
                return None;
            }
            TableVerdict::Excluded => {
                crate::metrics::handles()
                    .query
                    .excluded_skipped
                    .increment(1);
                return None;
            }
        }
        let session_key = msg
            .session_key
            .unwrap_or_else(|| msg.query.session_key(&msg.keying));
        if let Some(fingerprint) = self.fingerprint_for_key(session_key) {
            return Some((session_key, fingerprint));
        }
        if let Some(refusal) = self.read_refusal(msg) {
            trace!("session key {session_key} names a refused table: {refusal:?}");
            refusal.forward_count();
            return None;
        }
        if self.state_view.throttled() {
            crate::metrics::handles()
                .cache
                .registration_throttled_total
                .increment(1);
            return None;
        }
        let Ok(cacheable_query) = msg.query.substituted() else {
            debug!("session key {session_key} has a placeholder no value binds; forwarding");
            return None;
        };
        let fingerprint = self
            .session_key_resolve(session_key, cacheable_query, &msg.keying)
            .await?;
        Some((session_key, fingerprint))
    }
}
