//! Running one serve job on its pooled connection and replying to the
//! connection task that sent it.

use std::time::Instant;

use tokio_postgres::error::SqlState;
use tokio_util::bytes::BytesMut;
use tracing::{debug, error, warn};

use super::serve_pool::ConnectionGuard;
use crate::cache::CacheError;
use crate::cache::explain::handle_explain_request;
use crate::cache::messages::{CacheOutcome, CacheReply, slices_concat};
use crate::cache::query_cache::{PageJob, ServeJob, ServeRequest};
use crate::cache::reply::ReplySender;
use crate::cache::serve::{
    CoalescedOutcome, KeptOutcome, PageOutcome, handle_cached_query, handle_kept_query,
    handle_page_request,
};
use crate::cache::types::CacheStateView;
use crate::proxy::ClientSocket;
use crate::query::Fingerprint;
use crate::result::error_chain_format;
use crate::timing::{QueryTiming, duration_to_us_u64};

/// Run `job` on the guarded connection and reply to its connection task.
pub(super) async fn serve_job_run(
    guard: ConnectionGuard,
    job: ServeJob,
    state_view: &CacheStateView,
) {
    match job {
        ServeJob::Query(request) => query_job_handle(guard, request, state_view).await,
        ServeJob::Explain(job) => handle_explain_request(guard, job, state_view).await,
        ServeJob::Page(job) => page_job_handle(guard, job).await,
    }
}

/// Serve a query from the cache and reply, for the primary client and any
/// coalesced clients.
async fn query_job_handle(
    guard: ConnectionGuard,
    mut msg: ServeRequest,
    state_view: &CacheStateView,
) {
    debug!("cache serve task spawn");
    msg.timing.worker_start_at = Some(Instant::now());
    if msg.portal_keep {
        kept_request_handle(guard, msg, state_view).await;
    } else {
        hit_request_handle(guard, msg, state_view).await;
    }
    debug!("cache serve task done");
}

/// Serve a cache hit and reply.
async fn hit_request_handle(
    guard: ConnectionGuard,
    mut msg: ServeRequest,
    state_view: &CacheStateView,
) {
    let outcome = match handle_cached_query(guard, &mut msg, state_view).await {
        Ok((bytes_served, coalesced_outcomes)) => {
            // Record directly in the shared view (no extra hop).
            serve_metrics_record(
                state_view,
                msg.fingerprint,
                worker_latency_us(&msg.timing),
                bytes_served as u64,
            );
            coalesced_replies_send(coalesced_outcomes);
            CacheOutcome::Complete(Some(msg.timing))
        }
        Err(e) => hit_error_outcome(e.current_context(), &mut msg),
    };
    reply_send(msg.reply_tx, msg.client_socket, outcome);
}

/// Reply to each coalesced client, returning its leased socket.
fn coalesced_replies_send(outcomes: Vec<CoalescedOutcome>) {
    for outcome in outcomes {
        let (reply_tx, socket, outcome) = match outcome {
            CoalescedOutcome::Complete(client) => {
                let outcome = CacheOutcome::Complete(Some(client.timing));
                (client.reply_tx, client.client_socket, outcome)
            }
            CoalescedOutcome::Failed(client) => {
                let outcome = CacheOutcome::Error(client.data);
                (client.reply_tx, client.client_socket, outcome)
            }
        };
        let _ = reply_tx.send(CacheReply { socket, outcome });
    }
}

/// What the primary client is told of a hit serve that failed.
fn hit_error_outcome(error: &CacheError, msg: &mut ServeRequest) -> CacheOutcome {
    if matches!(error, CacheError::ServeAbandonedInBlock) {
        return CacheOutcome::Abandon;
    }
    // 42P01 is the expected eviction-window race; other SQLSTATEs are bugs.
    let undefined_table = matches!(
        error,
        CacheError::CacheServerError { sqlstate }
            if *sqlstate == SqlState::UNDEFINED_TABLE
    );
    if undefined_table {
        debug!("cache hit fell through to origin (table dropped during eviction)");
    } else {
        error!("handle_cached_query failed: {}", error_chain_format(error));
    }
    // Coalesced clients already received Error replies inside the serve path
    CacheOutcome::Error(request_forward_bytes(msg))
}

/// Serve a row-limited Execute inside a block, keeping what its portal's
/// later Executes read (ADR-076), and reply.
async fn kept_request_handle(
    guard: ConnectionGuard,
    mut msg: ServeRequest,
    state_view: &CacheStateView,
) {
    let served = handle_kept_query(guard, &mut msg, state_view).await;
    let outcome = match served {
        Ok(KeptOutcome::Served(stored)) => {
            serve_metrics_record(
                state_view,
                msg.fingerprint,
                worker_latency_us(&msg.timing),
                0,
            );
            CacheOutcome::Kept(stored, Some(msg.timing))
        }
        Ok(KeptOutcome::Prefix(stored)) => {
            CacheOutcome::Prefix(stored, request_forward_bytes(&mut msg), msg.timing)
        }
        Ok(KeptOutcome::Forward) => {
            CacheOutcome::Forward(request_forward_bytes(&mut msg), msg.timing)
        }
        Err(e) if matches!(e.current_context(), CacheError::ServeAbandonedInBlock) => {
            CacheOutcome::Abandon
        }
        Err(e) => {
            debug!(
                "row-limited serve in a block fell through to origin: {}",
                error_chain_format(e.current_context())
            );
            CacheOutcome::Error(request_forward_bytes(&mut msg))
        }
    };
    reply_send(msg.reply_tx, msg.client_socket, outcome);
}

/// What a request sends to origin when the cache does not answer it.
fn request_forward_bytes(msg: &mut ServeRequest) -> BytesMut {
    msg.forward_bytes
        .take()
        .map_or_else(|| msg.data.split_off(0), |slices| slices_concat(&slices))
}

/// Answer frames on stored portals from their snapshots, and reply. A
/// failure has sent the client an error; the connection closes.
async fn page_job_handle(guard: ConnectionGuard, mut job: PageJob) {
    let outcome = match handle_page_request(guard, &mut job).await {
        Ok(PageOutcome::Read) => CacheOutcome::Complete(Some(job.timing)),
        Ok(PageOutcome::Unread) => CacheOutcome::Unproven,
        Err(e) => {
            warn!(
                "stored portal page read failed; closing the connection: {}",
                error_chain_format(e.current_context())
            );
            CacheOutcome::Abandon
        }
    };
    reply_send(job.reply_tx, job.client_socket, outcome);
}

/// Hand the primary client's socket back to its connection task with the
/// serve's outcome.
fn reply_send(reply_tx: ReplySender<CacheReply>, socket: ClientSocket, outcome: CacheOutcome) {
    if reply_tx.send(CacheReply { socket, outcome }).is_err() {
        error!("failed to send reply: no receiver");
    }
}

/// Microseconds since the serve task took the request.
fn worker_latency_us(timing: &QueryTiming) -> u64 {
    timing
        .worker_start_at
        .map(|s| duration_to_us_u64(s.elapsed()))
        .unwrap_or(0)
}

/// Record serve-reported metrics (cache-hit latency, bytes served).
fn serve_metrics_record(
    state_view: &CacheStateView,
    fingerprint: Fingerprint,
    latency_us: u64,
    bytes_served: u64,
) {
    if let Some(mut m) = state_view.metrics.get_mut(&fingerprint) {
        m.total_bytes_served += bytes_served;
        m.cache_hit_latency.saturating_record(latency_us);
    }
}
