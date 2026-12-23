use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread;

use arc_swap::ArcSwap;
use tokio::runtime::Handle;
use tokio::sync::mpsc::{Receiver, UnboundedReceiver, unbounded_channel};
use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, instrument};

use super::cdc_driver::cdc_run;
use super::collation_probe::collation_probe;
use super::cpu_monitor::cpu_monitor;
use super::database_locale::DatabaseLocale;
use super::memory_monitor::{CountCapEstimator, memory_monitor, shared_buffers_bytes_query};
use super::population_pool::population_pool_controller;
use super::reg_gate::reg_gate_controller;
use super::reset::cache_database_reset;
use super::serve_pool::{serve_loop, serve_pool_bounds, serve_pool_controller};
use crate::cache::cdc::CdcProcessorHandles;
use crate::cache::messages::WriterNotify;
use crate::cache::portal_snapshot::{PortalSnapshots, portal_snapshot_reaper};
use crate::cache::query_cache::CacheDispatch;
use crate::cache::reference_settings::{self, ReferenceSettings};
use crate::cache::types::{CacheStateView, StreamRelations};
use crate::cache::writer::{WriterChannels, WriterShared, writer_run};
use crate::cache::{
    CacheDispatchPublisher, CacheError, CacheResult, MapIntoReport, PinnedQuery, ReportExt,
    StatusRequest,
};
use crate::catalog::SharedFunctionCatalog;
use crate::pg;
use crate::pg::cdc::{PgCdcError, replication_provision};
use crate::result::error_chain_format;
use crate::settings::Settings;

/// Build one generation of the cache subsystem.
///
/// Writer and CDC are dedicated `current_thread` threads (mutation
/// serialization point + replication consumer, reached only via `Send`
/// channels). The serve loop and coalesce-drain run as tasks on the shared
/// multi-thread runtime (`handle`) alongside the connection tasks, so the
/// connection ↔ serve handoffs are intra-runtime run-queue pushes instead of
/// cross-runtime eventfd wakeups.
///
/// `cache_cancel` is owned by [`cache_supervise`](super::cache_supervise); any
/// fatal failure in this generation cancels it, which tears down the writer/cdc
/// threads and the runtime tasks. The returned scoped join handles let the
/// supervisor reap the dead generation before building the next one. On
/// partial-spawn failure the already-spawned threads are cancelled and joined
/// before returning `Err`.
#[instrument(skip_all)]
#[allow(clippy::too_many_arguments)]
pub(super) fn cache_setup<'scope, 'env: 'scope, 'settings: 'scope>(
    scope: &'scope thread::Scope<'scope, 'env>,
    settings: &'settings Settings,
    handle: Handle,
    pinned: &[PinnedQuery],
    function_catalog: SharedFunctionCatalog,
    cache_cancel: CancellationToken,
    status_rx: Receiver<StatusRequest>,
    dispatch_publisher: CacheDispatchPublisher,
) -> CacheResult<Vec<thread::ScopedJoinHandle<'scope, CacheResult<()>>>> {
    // Provision replication per generation: idempotent for the slot (created only
    // if missing) and recreating the publication empty. On a restart this rebuilds
    // a slot the origin lost, so the CDC thread can resume rather than zombie; if
    // the origin is unreachable, this fails and the supervisor backs off and
    // retries instead of bringing up a generation with dead CDC.
    handle
        .block_on(replication_provision(settings))
        .map_err(|r| {
            // The context is collapsed below; the cause is only known here.
            error!(
                "provisioning replication on origin failed: {}",
                error_chain_format(r.current_context()),
            );
            r.context_transform(|error| match error {
                PgCdcError::SchemaSignal { defect } => CacheError::SchemaSignal { defect },
                PgCdcError::IoError(_) | PgCdcError::PgError(_) => CacheError::CdcFailure,
            })
        })
        .attach_loc("provisioning replication on origin")?;

    // One origin session reads what setup needs from origin: the database
    // locale the cache database is created under (PGC-587, text served from
    // cache has to sort as origin sorts it) and the literal-semantics settings
    // every pgcache session is pinned to (origin's defaults for the role
    // pgcache connects as, PGC-287 class 2).
    let origin_facts: CacheResult<(Client, DatabaseLocale, ReferenceSettings)> =
        handle.block_on(async {
            let client = pg::connect(&settings.origin, "reference settings")
                .await
                .map_into_report::<CacheError>()?;
            let locale = DatabaseLocale::probe(&client)
                .await
                .attach_loc("reading origin's database locale")?;
            let reference = ReferenceSettings::probe(&client)
                .await
                .attach_loc("reading the reference session settings from origin")?;
            Ok((client, locale, reference))
        });
    let (origin_client, origin_locale, reference) =
        origin_facts.attach_loc("reading origin's locale and reference settings")?;
    info!("origin database locale: {}", origin_locale.describe());
    let database_text_order = origin_locale.text_order();

    cache_database_reset(settings, &origin_locale).attach_loc("resetting cache database")?;

    let cache_check: CacheResult<()> = handle.block_on(async {
        let cache_client = pg::connect(&settings.cache, "reference locales")
            .await
            .map_into_report::<CacheError>()?;
        reference.locales_check(&cache_client).await?;
        // Same collation name on both sides is not the same order: the
        // host's libc or ICU build decides, so sort a sample and compare.
        let cache_locale = DatabaseLocale::probe(&cache_client)
            .await
            .attach_loc("reading the cache database locale")?;
        collation_probe(&origin_client, &cache_client, &origin_locale, &cache_locale)
            .await
            .attach_loc("comparing text ordering between origin and the cache database")
    });
    cache_check.attach_loc("checking the cache database against origin's locale")?;
    drop(origin_client);
    info!(
        "reference session settings: TimeZone={} DateStyle=ISO,{} IntervalStyle={} \
         lc_monetary={} lc_numeric={} lc_time={}",
        reference.timezone,
        reference.literals.date_order.as_str(),
        reference.intervalstyle,
        reference.locales[0],
        reference.locales[1],
        reference.locales[2]
    );
    reference_settings::install(reference);

    let (release_tx, release_rx) = unbounded_channel();
    let state_view = Arc::new(CacheStateView::new(
        settings.dynamic.clone(),
        PortalSnapshots::new(settings.portal_snapshot_max_rows, release_tx),
    )?);
    let stream_relations: StreamRelations =
        Arc::new(ArcSwap::from_pointee(std::collections::HashSet::new()));

    let (query_tx, query_rx) = unbounded_channel();
    let (cdc_cmd_tx, cdc_cmd_rx) = unbounded_channel();
    let (notify_tx, notify_rx) = unbounded_channel::<WriterNotify>();
    let (serve_tx, serve_rx) = unbounded_channel();

    // CDC-liveness flag: set by the CDC thread, read inline by every dispatch.
    let cdc_connected = Arc::new(AtomicBool::new(true));

    // Lets the writer prompt the CDC thread for an immediate keepalive when a
    // populated query is gated on the apply watermark (PGC-250 Slice B).
    let watermark_nudge = Arc::new(tokio::sync::Notify::new());

    // Writer thread (owns Cache, serializes all mutations). Gets a child of the
    // subsystem cancel so a subsystem teardown propagates to it.
    let settings_writer = settings.clone();
    let state_view_writer = Arc::clone(&state_view);
    let stream_relations_writer = Arc::clone(&stream_relations);
    let cancel_writer = cache_cancel.child_token();
    let watermark_nudge_writer = Arc::clone(&watermark_nudge);
    let shared_runtime_writer = handle.clone();
    let writer_handle = thread::Builder::new()
        .name("cache writer".to_owned())
        .spawn_scoped(scope, move || {
            let channels = WriterChannels {
                query_rx,
                cdc_rx: cdc_cmd_rx,
                status_rx,
                cancel: cancel_writer,
            };
            let shared = WriterShared {
                state_view: state_view_writer,
                stream_relations: stream_relations_writer,
                notify_tx,
                watermark_nudge: watermark_nudge_writer,
                runtime: shared_runtime_writer,
                function_catalog,
                database_text_order,
            };
            let result = writer_run(&settings_writer, channels, shared);
            if let Err(ref e) = result {
                error!(
                    "writer thread exiting with error: {}",
                    error_chain_format(e.current_context()),
                );
            }
            result
        })
        .map_into_report::<CacheError>()
        .attach_loc("spawning writer thread")?;

    // CDC thread (sends CdcCommand to writer, sets the cdc_connected flag).
    // Holds the subsystem cancel (not a child) so a fatal CDC error tears down
    // the whole cache subsystem.
    let cdc_handles = CdcProcessorHandles {
        cdc_tx: cdc_cmd_tx,
        stream_relations: Arc::clone(&stream_relations),
        watermark_nudge: Arc::clone(&watermark_nudge),
        received_lsn: Arc::clone(&state_view.received_lsn),
        keepalives: Arc::clone(&state_view.keepalives),
    };
    let cancel_cdc = cache_cancel.clone();
    let cdc_connected_cdc = Arc::clone(&cdc_connected);
    let keepalives_cdc = Arc::clone(&state_view.keepalives);
    let cdc_handle = match thread::Builder::new()
        .name("cdc worker".to_owned())
        .spawn_scoped(scope, move || {
            let result = cdc_run(settings, cdc_handles, cancel_cdc, cdc_connected_cdc);
            // No answer comes to a first page still waiting on the stream.
            keepalives_cdc.close();
            if let Err(ref e) = result {
                error!(
                    "cdc thread exiting with error: {}",
                    error_chain_format(e.current_context()),
                );
            }
            result
        }) {
        Ok(h) => h,
        Err(e) => {
            // Writer is already up; tear it down and reap before bailing.
            cache_cancel.cancel();
            let _ = writer_handle.join();
            return Err(e)
                .map_into_report::<CacheError>()
                .attach_loc("spawning CDC thread");
        }
    };

    // Remaining fallible setup; on error, tear down both threads and reap.
    let dispatch = match handle.block_on(async {
        let dispatch = CacheDispatch::new(
            settings,
            query_tx,
            serve_tx,
            Arc::clone(&state_view),
            cdc_connected,
            watermark_nudge,
        )
        .await
        .attach_loc("creating query cache")?;
        dispatch
            .pinned_queries_register(pinned)
            .await
            .attach_loc("registering pinned queries")?;
        Ok(dispatch)
    }) {
        Ok(dispatch) => dispatch,
        Err(e) => {
            cache_cancel.cancel();
            let _ = writer_handle.join();
            let _ = cdc_handle.join();
            return Err(e);
        }
    };

    // Publish the cache for connection tasks to dispatch against inline.
    dispatch_publisher.publish(dispatch.clone());

    // Worker dispatcher serves cache queries (spread across runtime threads);
    // the coalesce-drain task dispatches coalesced waiters when the writer
    // reports a query Ready/Failed. There is no central dispatcher.
    handle.spawn(serve_loop(
        settings.clone(),
        serve_rx,
        cache_cancel.clone(),
        Arc::clone(&state_view),
    ));
    let shared_buffers = handle.block_on(shared_buffers_bytes_query(settings));
    // The monitor uses pool size only as its full-pool-recycled threshold
    // (PGC-251 re-measurement trigger); the elastic max is the conservative-
    // correct value for that semantics (ADR-053).
    let (_, serve_pool_max) = serve_pool_bounds(settings.num_workers);
    handle.spawn(memory_monitor(
        Arc::clone(&state_view),
        settings.dynamic.clone(),
        CountCapEstimator::new(shared_buffers, serve_pool_max),
        cache_cancel.clone(),
    ));
    handle.spawn(cpu_monitor(Arc::clone(&state_view), cache_cancel.clone()));
    handle.spawn(portal_snapshot_reaper(
        settings.cache.clone(),
        release_rx,
        cache_cancel.clone(),
    ));
    handle.spawn(serve_pool_controller(
        Arc::clone(&state_view),
        settings.num_workers,
        cache_cancel.clone(),
    ));
    handle.spawn(reg_gate_controller(
        Arc::clone(&state_view),
        cache_cancel.clone(),
    ));
    handle.spawn(population_pool_controller(
        Arc::clone(&state_view),
        settings.population_workers_min,
        settings.population_workers_max,
        cache_cancel.clone(),
    ));
    handle.spawn(coalesce_drain(
        dispatch,
        notify_rx,
        cache_cancel,
        dispatch_publisher,
    ));

    Ok(vec![writer_handle, cdc_handle])
}

/// Cold task that drains coalesced waiters when the writer reports a query
/// `Ready`/`Failed`. Off the dispatch hot path. Fires on every population
/// completion and on every invalidation/eviction (the latter can be per
/// CDC-event under churn), so a `Failed` for a fingerprint with no parked
/// waiters is a cheap no-op drain. Retracts the published cache on exit.
async fn coalesce_drain(
    dispatch: CacheDispatch,
    mut notify_rx: UnboundedReceiver<WriterNotify>,
    cancel: CancellationToken,
    dispatch_publisher: CacheDispatchPublisher,
) {
    debug!("coalesce drain loop");
    // Forward coalesced waiters whose population has exceeded the forward
    // deadline (PGC-335). 50 ms granularity keeps the sweep cheap while
    // bounding the slop on each waiter's deadline.
    let mut deadline_sweep = tokio::time::interval(std::time::Duration::from_millis(50));
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                debug!("coalesce drain shutdown signal received");
                break;
            }
            _ = deadline_sweep.tick() => {
                dispatch.waiting_drain_expired();
            }
            notify = notify_rx.recv() => {
                match notify {
                    Some(WriterNotify::Ready { fingerprint, at }) => {
                        dispatch.waiting_drain_ready(fingerprint, at);
                    }
                    Some(WriterNotify::Failed { fingerprint }) => {
                        dispatch.waiting_drain_failed(fingerprint);
                    }
                    None => {
                        error!("writer notify channel closed");
                        cancel.cancel();
                        break;
                    }
                }
            }
        }
    }

    debug!("coalesce drain loop exiting");
    dispatch_publisher.clear();
}
