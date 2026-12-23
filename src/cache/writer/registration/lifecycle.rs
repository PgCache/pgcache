//! Lifecycle transitions of a registered query: readmission after CDC
//! invalidation, re-population on a limit bump, and Ready after a merge.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing::{debug, instrument, trace};

use super::{PopulationTarget, WriterRegistration};
use crate::cache::CacheResult;
use crate::cache::coalesce_queue::fetch_stage_ewma_update;
use crate::cache::messages::{PopulationMerge, SubsumptionResult};
use crate::cache::types::{QueryServing, ServingAt};
use crate::cache::writer::core::WriterCore;
use crate::cache::writer::subsumption::subsumed_ready_mark;
use crate::oid::Oid;
use crate::query::Fingerprint;
use crate::timing::{duration_to_ns_u64, duration_to_us_u64};

/// Whether a readmission is deferred (PGC-553): the waiting a population
/// started now is expected to do — behind the population queue and behind
/// the merge queue's head — exceeds how long the query's last Ready period
/// lasted, so it would be invalidated again before it landed and would only
/// hold staging. Waiting, not the population itself: on an idle pipeline
/// every query readmits. A query never invalidated has no horizon and admits.
pub(super) fn readmission_deferred(
    expected_wait: Duration,
    last_lifetime: Option<Duration>,
) -> bool {
    last_lifetime.is_some_and(|lifetime| expected_wait > lifetime)
}

/// Set the `has_limit` bit on the query's update queries and its join
/// parent entry, re-deriving what depends on it there. Limited queries are
/// ineligible subsumption parents.
fn update_queries_limit_set(
    core: &mut WriterCore,
    fingerprint: Fingerprint,
    relation_oids: &[Oid],
    has_limit: bool,
) {
    for oid in relation_oids {
        if let Some(mut queries) = core.cache.update_queries.get_mut(*oid) {
            queries.has_limit_set(fingerprint, has_limit);
        }
    }
    core.cache
        .join_subsumers
        .has_limit_set(fingerprint, has_limit);
}

impl WriterRegistration {
    /// Fast readmission for a CDC-invalidated query.
    /// Reuses existing metadata (relation_oids, resolved, update_queries) and,
    /// unless a Ready parent covers the query, dispatches population work
    /// without re-resolving tables.
    pub(super) async fn query_readmit(
        &mut self,
        core: &mut WriterCore,
        fingerprint: Fingerprint,
        started_at: Instant,
    ) -> CacheResult<SubsumptionResult> {
        let last_lifetime = core
            .cache
            .cached_queries
            .get1(&fingerprint)
            .and_then(|cached| cached.last_lifetime);
        let head_age = core.merges.head_age();
        let population_wait = core.state_view.population_pool.expected_wait();
        let expected_wait = population_wait + head_age;
        if readmission_deferred(expected_wait, last_lifetime) {
            debug!(
                "readmission deferred: expected wait {expected_wait:?} (population \
                 {population_wait:?}, merge head {head_age:?}) outwaits last lifetime \
                 {last_lifetime:?} {fingerprint}"
            );
            crate::metrics::handles()
                .state
                .readmissions_deferred
                .increment(1);
            core.state_invalidated_restore(fingerprint);
            return Ok(SubsumptionResult::NotSubsumed);
        }
        debug!(
            "readmitting query (expected wait {expected_wait:?}, last lifetime \
             {last_lifetime:?}) {fingerprint}"
        );
        crate::metrics::handles().state.readmissions.increment(1);
        if let Some(mut m) = core.state_view.metrics.get_mut(&fingerprint) {
            m.readmission_count += 1;
        }

        // Checked while the entry is still flagged invalidated, so the parent
        // readiness gate never picks the query as its own parent.
        let (cover, pending_parent) = core
            .cache
            .cached_queries
            .get1(&fingerprint)
            .map(|cached| {
                let join = cached.bound.predicates().join_region();
                let cover = self.subsumption_check(core, fingerprint, &cached.bound, join);
                let pending = cover.is_none().then(|| {
                    self.subsumption_pending_parent(core, fingerprint, &cached.bound, join)
                });
                (cover, pending.flatten())
            })
            .unwrap_or((None, None));

        // Extract data before remove/reinsert (generation is key2). A query
        // evicted while its readmit was queued takes no generation.
        let Some(mut cached) = core.cache.cached_queries.remove1(fingerprint) else {
            return Ok(SubsumptionResult::NotSubsumed);
        };
        // A pinned invalidation leaves the entry its generation, and a
        // repeated readmit finds the one the first took.
        let new_generation = core.cache.generation_replace(cached.generation);
        // The population ahead reads under the cap again, and may reach it.
        if cached.whole {
            cached.whole = false;
            update_queries_limit_set(core, fingerprint, &cached.relation_oids, true);
        }

        let at = ServingAt {
            generation: new_generation,
            serving: Arc::new(QueryServing {
                bound: Arc::clone(&cached.bound),
                read_facts: Arc::clone(&cached.read_facts),
                serve_shape: Arc::clone(&cached.serve_shape),
                max_limit: cached.max_limit,
                reference_only: cached.reference_only,
            }),
        };

        core.population_staged_drop(fingerprint, cached.generation);
        cached.generation = new_generation;
        cached.invalidated = false;
        cached.cached_bytes = 0;
        cached.registration_started_at = Some(started_at);
        cached.waiting_on = None;
        let population = Arc::clone(&cached.population);
        // Refcount unchanged — readmit reuses the existing relation_oids set.
        core.cache.cached_queries.insert_overwrite(cached);

        core.state_loading_transition(fingerprint, &at);

        let max_limit = at.serving.max_limit;
        if let Some(cover) = cover {
            let result = subsumed_ready_mark(core, fingerprint, at, cover).await;
            if matches!(result, SubsumptionResult::Subsumed { .. }) {
                crate::metrics::handles()
                    .state
                    .readmission_subsumptions
                    .increment(1);
                trace!("readmission subsumed for query {fingerprint}");
                return Ok(result);
            }
        }

        if let Some(parent) = pending_parent {
            core.query_park(fingerprint, parent);
            return Ok(SubsumptionResult::NotSubsumed);
        }
        self.population_start(
            core,
            PopulationTarget {
                fingerprint,
                generation: new_generation,
                population: &population,
                max_limit,
            },
        )?;
        trace!("readmission population queued for query {fingerprint}");
        Ok(SubsumptionResult::NotSubsumed)
    }

    /// Mark a query as ready after its population `merge` applied.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub(super) fn query_ready_mark(&self, core: &mut WriterCore, merge: &PopulationMerge) {
        let fingerprint = merge.fingerprint;
        trace!("query_ready_mark {fingerprint}");
        let update_info = core
            .cache
            .cached_queries
            .get1_mut(fingerprint)
            .map(|mut query| {
                query.cached_bytes = merge.cached_bytes;
                query.whole = merge.whole;
                let started_at = query.registration_started_at.take();
                let at = ServingAt {
                    generation: query.generation,
                    serving: Arc::new(QueryServing {
                        bound: Arc::clone(&query.bound),
                        read_facts: Arc::clone(&query.read_facts),
                        serve_shape: Arc::clone(&query.serve_shape),
                        max_limit: query.limit_served(),
                        reference_only: query.reference_only,
                    }),
                };
                let unlimited = merge.whole.then(|| query.relation_oids.clone());
                (at, started_at, unlimited)
            });
        let Some((at, started_at, unlimited)) = update_info else {
            return;
        };
        // A cap that cut nothing left the rows a population with no cap
        // loads, so the entry need not be invalidated as a limited one is.
        if let Some(relation_oids) = unlimited {
            update_queries_limit_set(core, fingerprint, &relation_oids, false);
        }

        // Record registration latency metric
        let population_duration_us = started_at.map(|s| {
            let latency = s.elapsed();
            crate::metrics::handles()
                .reg
                .registration_latency
                .record(latency.as_secs_f64());
            duration_to_us_u64(latency)
        });

        // Record per-query population metrics
        if let Some(mut m) = core.state_view.metrics.get_mut(&fingerprint) {
            m.population_count += 1;
            m.population_row_count = merge.row_count;
            m.cached_since_ns =
                NonZeroU64::new(duration_to_ns_u64(core.state_view.started_at.elapsed()));
            m.last_population_duration_us = population_duration_us.and_then(NonZeroU64::new);
            m.population_fetch_stage_ewma_ms = Some(fetch_stage_ewma_update(
                m.population_fetch_stage_ewma_ms,
                merge.fetch_stage_ms,
            ));
        }

        core.state_ready_transition(fingerprint, at);

        // One unit of drained registration work, for the adaptive-gate
        // drain-rate (capacity) estimate (PGC-277).
        core.state_view.reg_gate.completed_inc();

        trace!(
            "cached query ready, cached_bytes={} rows={} {fingerprint}",
            merge.cached_bytes, merge.row_count
        );
    }

    /// Finalize a population: mark the query Ready and bootstrap any pinned MV.
    ///
    /// Eviction is NOT done here: it runs on the 1s writer tick (`eviction_run`,
    /// statvfs-driven). A per-Ready `SELECT pgcache_total_size()` round-trip
    /// (O(#cache tables)) serialized the single-threaded writer and backed up the
    /// population-merge queue under high-cardinality registration (PGC-276).
    /// Deferring to the tick keeps Ready handling off the cache DB; eviction is
    /// best-effort and the reserve headroom absorbs up to one tick of growth.
    pub(super) fn query_ready_finalize(&self, core: &mut WriterCore, merge: &PopulationMerge) {
        self.query_ready_mark(core, merge);
        core.mv_pinned_bootstrap(merge.fingerprint);
    }

    /// Handle a limit bump: re-populate with a higher limit.
    ///
    /// Bumps the generation number, updates max_limit, and re-populates.
    /// During re-population the query state goes to Loading.
    #[instrument(skip_all)]
    pub(super) async fn limit_bump_handle(
        &mut self,
        core: &mut WriterCore,
        fingerprint: Fingerprint,
        new_max_limit: Option<u64>,
    ) -> CacheResult<()> {
        let Some(cached_query) = core.cache.cached_queries.get1(&fingerprint) else {
            // Gone before the bump ran. No drain needed here: the only path that
            // removes a fingerprint while it could hold parked waiters
            // (cache_query_cdc_invalidate / cache_query_evict) already drained
            // them via waiters_fail before removal. Relied-upon invariant — keep
            // it true if new removal paths are added.
            trace!("limit bump: query {fingerprint} not found, skipping");
            return Ok(());
        };

        // A larger max_limit means the existing MV (sized for the old max_limit)
        // is short of rows. Flip Fresh → Dirty before any other mutation so
        // dispatches fall through while the new population runs.
        core.mv_dirty_mark(fingerprint);

        // Collect data needed before mutating
        let bound = Arc::clone(&cached_query.bound);
        let read_facts = Arc::clone(&cached_query.read_facts);
        let population = Arc::clone(&cached_query.population);
        let serve_shape = Arc::clone(&cached_query.serve_shape);
        let reference_only = cached_query.reference_only;
        let relation_oids = cached_query.relation_oids.clone();
        let old_generation = cached_query.generation;

        let new_generation = core.cache.generation_replace(old_generation);
        core.population_staged_drop(fingerprint, old_generation);

        // Update cached query — must remove and reinsert because generation is key2
        if let Some(mut cached) = core.cache.cached_queries.remove1(fingerprint) {
            cached.generation = new_generation;
            cached.max_limit = new_max_limit;
            cached.whole = false;
            cached.registration_started_at = Some(Instant::now());
            core.cache.cached_queries.insert_overwrite(cached);
        }

        update_queries_limit_set(core, fingerprint, &relation_oids, new_max_limit.is_some());

        let at = ServingAt {
            generation: new_generation,
            serving: Arc::new(QueryServing {
                bound,
                read_facts,
                serve_shape,
                max_limit: new_max_limit,
                reference_only,
            }),
        };
        core.state_loading_transition(fingerprint, &at);

        self.population_start(
            core,
            PopulationTarget {
                fingerprint,
                generation: new_generation,
                population: &population,
                max_limit: new_max_limit,
            },
        )?;
        trace!("limit bump population queued for query {fingerprint}");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    /// The expected wait outlasts the query's last Ready period: its
    /// population would be invalidated before it landed.
    #[test]
    fn test_readmission_deferred_when_expected_wait_outlasts_last_lifetime() {
        assert!(readmission_deferred(3 * SECOND, Some(SECOND)));
    }

    /// Within the horizon the readmission goes ahead; equal is not over.
    #[test]
    fn test_readmission_admitted_within_last_lifetime() {
        assert!(!readmission_deferred(SECOND, Some(3 * SECOND)));
        assert!(!readmission_deferred(SECOND, Some(SECOND)));
        assert!(!readmission_deferred(Duration::ZERO, Some(Duration::ZERO)));
    }

    /// Never invalidated before: no horizon, and an empty queue defers nothing.
    #[test]
    fn test_readmission_admitted_without_history_or_queue() {
        assert!(!readmission_deferred(3 * SECOND, None));
        assert!(!readmission_deferred(Duration::ZERO, Some(SECOND)));
    }
}
