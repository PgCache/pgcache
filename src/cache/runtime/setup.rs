use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread;

use arc_swap::ArcSwap;
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::sync::mpsc::{Receiver, UnboundedReceiver, UnboundedSender, unbounded_channel};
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
use crate::cache::messages::{QueryCommand, WriterNotify};
use crate::cache::portal_snapshot::{PortalSnapshots, SnapshotRelease, portal_snapshot_reaper};
use crate::cache::query_cache::{CacheDispatch, ServeJob};
use crate::cache::reference_settings::{self, ReferenceSettings};
use crate::cache::types::{CacheStateView, StreamRelations};
use crate::cache::writer::{WriterChannels, WriterShared, writer_run};
use crate::cache::{
    CacheDispatchPublisher, CacheError, CacheResult, MapIntoReport, PinnedQuery, ReportExt,
    StatusRequest,
};
use crate::catalog::{SharedFunctionCatalog, TextOrder};
use crate::pg;
use crate::pg::cdc::{PgCdcError, replication_provision};
use crate::result::error_chain_format;
use crate::settings::Settings;

/// A dedicated thread of one cache generation.
pub(super) type GenerationThread<'scope> = thread::ScopedJoinHandle<'scope, CacheResult<()>>;

/// What one generation of the cache subsystem is built from.
pub(super) struct CacheSetup<'settings, 'pinned> {
    pub(super) settings: &'settings Settings,
    pub(super) handle: Handle,
    pub(super) pinned: &'pinned [PinnedQuery],
    pub(super) function_catalog: SharedFunctionCatalog,
    pub(super) cache_cancel: CancellationToken,
    pub(super) status_rx: Receiver<StatusRequest>,
    pub(super) dispatch_publisher: CacheDispatchPublisher,
}

/// What setup reads from origin over one session.
struct OriginFacts {
    client: Client,
    locale: DatabaseLocale,
    reference: ReferenceSettings,
}

/// What the CDC thread runs with.
struct CdcWorker {
    handles: CdcProcessorHandles,
    cancel: CancellationToken,
    connected: Arc<AtomicBool>,
}

/// What the writer thread is given from outside the generation's wiring.
struct WriterInputs {
    function_catalog: SharedFunctionCatalog,
    status_rx: Receiver<StatusRequest>,
    database_text_order: TextOrder,
}

/// What the dispatch is created over.
struct DispatchParts {
    query_tx: UnboundedSender<QueryCommand>,
    serve_tx: UnboundedSender<ServeJob>,
    state_view: Arc<CacheStateView>,
    cdc_connected: Arc<AtomicBool>,
    watermark_nudge: Arc<Notify>,
}

/// One generation's shared state and channel ends, by the piece that owns
/// them.
struct GenerationParts {
    writer_channels: WriterChannels,
    writer_shared: WriterShared,
    cdc: CdcWorker,
    dispatch: DispatchParts,
    tasks: RuntimeTasks,
    notify_rx: UnboundedReceiver<WriterNotify>,
}

/// What the generation's runtime tasks are spawned with.
struct RuntimeTasks {
    state_view: Arc<CacheStateView>,
    cancel: CancellationToken,
    serve_rx: UnboundedReceiver<ServeJob>,
    release_rx: UnboundedReceiver<SnapshotRelease>,
}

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
pub(super) fn cache_setup<'scope, 'env: 'scope, 'settings: 'scope>(
    scope: &'scope thread::Scope<'scope, 'env>,
    setup: CacheSetup<'settings, '_>,
) -> CacheResult<Vec<GenerationThread<'scope>>> {
    let CacheSetup {
        settings,
        handle,
        pinned,
        function_catalog,
        cache_cancel,
        status_rx,
        dispatch_publisher,
    } = setup;
    replication_provision_run(settings, &handle)?;
    let origin = origin_facts_read(settings, &handle)?;
    info!("origin database locale: {}", origin.locale.describe());
    let database_text_order = origin.locale.text_order();
    cache_database_reset(settings, &origin.locale).attach_loc("resetting cache database")?;
    let reference = cache_database_check(settings, &handle, origin)?;
    reference_install(reference);

    let writer = WriterInputs {
        function_catalog,
        status_rx,
        database_text_order,
    };
    let parts = generation_parts_build(settings, &handle, &cache_cancel, writer)?;

    let writer_handle =
        writer_thread_spawn(scope, settings, parts.writer_channels, parts.writer_shared)?;
    let cdc_handle = match cdc_thread_spawn(scope, settings, parts.cdc) {
        Ok(h) => h,
        Err(e) => {
            // Writer is already up; tear it down and reap before bailing.
            cache_cancel.cancel();
            let _ = writer_handle.join();
            return Err(e);
        }
    };

    // Remaining fallible setup; on error, tear down both threads and reap.
    let dispatch = match handle.block_on(dispatch_start(settings, pinned, parts.dispatch)) {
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

    runtime_tasks_spawn(settings, &handle, parts.tasks);
    handle.spawn(coalesce_drain(
        dispatch,
        parts.notify_rx,
        cache_cancel,
        dispatch_publisher,
    ));

    Ok(vec![writer_handle, cdc_handle])
}

/// Create the generation's shared state and channels, and hand each end to
/// the piece that owns it.
fn generation_parts_build(
    settings: &Settings,
    handle: &Handle,
    cache_cancel: &CancellationToken,
    writer: WriterInputs,
) -> CacheResult<GenerationParts> {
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
    let watermark_nudge = Arc::new(Notify::new());

    Ok(GenerationParts {
        // Owns Cache, serializes all mutations. Gets a child of the subsystem
        // cancel so a subsystem teardown propagates to it.
        writer_channels: WriterChannels {
            query_rx,
            cdc_rx: cdc_cmd_rx,
            status_rx: writer.status_rx,
            cancel: cache_cancel.child_token(),
        },
        writer_shared: WriterShared {
            state_view: Arc::clone(&state_view),
            stream_relations: Arc::clone(&stream_relations),
            notify_tx,
            watermark_nudge: Arc::clone(&watermark_nudge),
            runtime: handle.clone(),
            function_catalog: writer.function_catalog,
            database_text_order: writer.database_text_order,
        },
        // Sends CdcCommand to the writer and sets the cdc_connected flag.
        // Holds the subsystem cancel (not a child) so a fatal CDC error tears
        // down the whole cache subsystem.
        cdc: CdcWorker {
            handles: CdcProcessorHandles {
                cdc_tx: cdc_cmd_tx,
                stream_relations,
                watermark_nudge: Arc::clone(&watermark_nudge),
                received_lsn: Arc::clone(&state_view.received_lsn),
                keepalives: Arc::clone(&state_view.keepalives),
            },
            cancel: cache_cancel.clone(),
            connected: Arc::clone(&cdc_connected),
        },
        dispatch: DispatchParts {
            query_tx,
            serve_tx,
            state_view: Arc::clone(&state_view),
            cdc_connected,
            watermark_nudge,
        },
        tasks: RuntimeTasks {
            state_view,
            cancel: cache_cancel.clone(),
            serve_rx,
            release_rx,
        },
        notify_rx,
    })
}

async fn dispatch_start(
    settings: &Settings,
    pinned: &[PinnedQuery],
    parts: DispatchParts,
) -> CacheResult<CacheDispatch> {
    let dispatch = CacheDispatch::new(
        settings,
        parts.query_tx,
        parts.serve_tx,
        parts.state_view,
        parts.cdc_connected,
        parts.watermark_nudge,
    )
    .await
    .attach_loc("creating query cache")?;
    dispatch
        .pinned_queries_register(pinned)
        .await
        .attach_loc("registering pinned queries")?;
    Ok(dispatch)
}

/// Provision replication per generation: idempotent for the slot (created only
/// if missing) and recreating the publication empty. On a restart this rebuilds
/// a slot the origin lost, so the CDC thread can resume rather than zombie; if
/// the origin is unreachable, this fails and the supervisor backs off and
/// retries instead of bringing up a generation with dead CDC.
fn replication_provision_run(settings: &Settings, handle: &Handle) -> CacheResult<()> {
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
        .attach_loc("provisioning replication on origin")
}

/// One origin session reads what setup needs from origin: the database
/// locale the cache database is created under (PGC-587, text served from
/// cache has to sort as origin sorts it) and the literal-semantics settings
/// every pgcache session is pinned to (origin's defaults for the role
/// pgcache connects as, PGC-287 class 2).
fn origin_facts_read(settings: &Settings, handle: &Handle) -> CacheResult<OriginFacts> {
    let origin_facts: CacheResult<OriginFacts> = handle.block_on(async {
        let client = pg::connect(&settings.origin, "reference settings")
            .await
            .map_into_report::<CacheError>()?;
        let locale = DatabaseLocale::probe(&client)
            .await
            .attach_loc("reading origin's database locale")?;
        let reference = ReferenceSettings::probe(&client)
            .await
            .attach_loc("reading the reference session settings from origin")?;
        Ok(OriginFacts {
            client,
            locale,
            reference,
        })
    });
    origin_facts.attach_loc("reading origin's locale and reference settings")
}

/// Check the freshly created cache database against origin's locale, and
/// hand back the reference settings once it agrees.
fn cache_database_check(
    settings: &Settings,
    handle: &Handle,
    origin: OriginFacts,
) -> CacheResult<ReferenceSettings> {
    let OriginFacts {
        client: origin_client,
        locale: origin_locale,
        reference,
    } = origin;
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
    Ok(reference)
}

fn reference_install(reference: ReferenceSettings) {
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
}

fn writer_thread_spawn<'scope>(
    scope: &'scope thread::Scope<'scope, '_>,
    settings: &Settings,
    channels: WriterChannels,
    shared: WriterShared,
) -> CacheResult<GenerationThread<'scope>> {
    let settings = settings.clone();
    thread::Builder::new()
        .name("cache writer".to_owned())
        .spawn_scoped(scope, move || {
            let result = writer_run(&settings, channels, shared);
            if let Err(ref e) = result {
                error!(
                    "writer thread exiting with error: {}",
                    error_chain_format(e.current_context()),
                );
            }
            result
        })
        .map_into_report::<CacheError>()
        .attach_loc("spawning writer thread")
}

fn cdc_thread_spawn<'scope, 'settings: 'scope>(
    scope: &'scope thread::Scope<'scope, '_>,
    settings: &'settings Settings,
    worker: CdcWorker,
) -> CacheResult<GenerationThread<'scope>> {
    let CdcWorker {
        handles,
        cancel,
        connected,
    } = worker;
    let keepalives = Arc::clone(&handles.keepalives);
    thread::Builder::new()
        .name("cdc worker".to_owned())
        .spawn_scoped(scope, move || {
            let result = cdc_run(settings, handles, cancel, connected);
            // No answer comes to a first page still waiting on the stream.
            keepalives.close();
            if let Err(ref e) = result {
                error!(
                    "cdc thread exiting with error: {}",
                    error_chain_format(e.current_context()),
                );
            }
            result
        })
        .map_into_report::<CacheError>()
        .attach_loc("spawning CDC thread")
}

/// Spawn the generation's tasks on the shared runtime: the worker dispatcher
/// serving cache queries (spread across runtime threads), the monitors and
/// the pool controllers. There is no central dispatcher.
fn runtime_tasks_spawn(settings: &Settings, handle: &Handle, tasks: RuntimeTasks) {
    let RuntimeTasks {
        state_view,
        cancel,
        serve_rx,
        release_rx,
    } = tasks;
    handle.spawn(serve_loop(
        settings.clone(),
        serve_rx,
        cancel.clone(),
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
        cancel.clone(),
    ));
    handle.spawn(cpu_monitor(Arc::clone(&state_view), cancel.clone()));
    handle.spawn(portal_snapshot_reaper(
        settings.cache.clone(),
        release_rx,
        cancel.clone(),
    ));
    handle.spawn(serve_pool_controller(
        Arc::clone(&state_view),
        settings.num_workers,
        cancel.clone(),
    ));
    handle.spawn(reg_gate_controller(Arc::clone(&state_view), cancel.clone()));
    handle.spawn(population_pool_controller(
        state_view,
        settings.population_workers_min,
        settings.population_workers_max,
        cancel,
    ));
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
