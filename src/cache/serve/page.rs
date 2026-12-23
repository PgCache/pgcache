//! Frames on stored portals answered from their snapshots (ADR-076): every
//! page of the run is read in one pipeline under the client's current
//! settings, and written between the replies the proxy made, in the order
//! the client sent the frames. A failure cannot fall back to origin, which
//! never held these portals: the client gets an error and the connection
//! closes. A page of a portal origin holds too (ADR-077) that fails with
//! nothing sent is handed back for origin to answer.

use std::time::Duration;

use tokio::sync::mpsc::{Sender, UnboundedSender};
use tracing::debug;

use super::pipeline_frames::{ClientWriter, PipelineFrames};
use crate::cache::portal_snapshot::PagePart;
use crate::cache::query_cache::PageJob;
use crate::cache::runtime::serve_pool::ConnectionGuard;
use crate::cache::{CacheError, CacheResult};
use crate::pg::cache_connection::CacheConnection;
use crate::pg::protocol::backend::{PgBackendMessageType, data_rows_prefix};
use crate::pg::protocol::frontend_encode::INT8_OID;
use crate::result::error_chain_format;

/// Bound on reading a run's pages; each is an indexed range read.
const PAGE_SERVE_TIMEOUT: Duration = Duration::from_secs(60);

/// What became of a page job.
pub(crate) enum PageOutcome {
    Read,
    /// The page could not be read and nothing was sent: origin, which
    /// holds the portal too, answers.
    Unread,
}

/// Answer `job` on `conn`. On failure the client has been sent an error,
/// unless origin can answer and nothing had been sent.
pub(crate) async fn handle_page_request(
    conn: CacheConnection,
    return_tx: Sender<CacheConnection>,
    replenish_tx: UnboundedSender<()>,
    job: &mut PageJob,
) -> CacheResult<PageOutcome> {
    let mut guard = ConnectionGuard::new(conn, return_tx, replenish_tx);
    let mut sent = false;
    let served = match guard.conn.as_mut() {
        Some(conn) => tokio::time::timeout(PAGE_SERVE_TIMEOUT, page_serve(conn, job, &mut sent))
            .await
            .unwrap_or_else(|_| Err(CacheError::Write.into())),
        None => Err(CacheError::NoConnection.into()),
    };
    match served {
        Ok(()) => {
            guard.release().await?;
            crate::metrics::handles()
                .cache
                .portal_snapshot_pages
                .increment(1);
            Ok(PageOutcome::Read)
        }
        Err(e) => {
            guard.poisoned = true;
            if job.origin_answers && !sent {
                debug!(
                    "stored portal page read failed; origin answers: {}",
                    error_chain_format(e.current_context())
                );
                return Ok(PageOutcome::Unread);
            }
            ClientWriter::new(&mut job.client_socket, &mut sent)
                .error_send()
                .await;
            Err(e)
        }
    }
}

async fn page_serve(
    conn: &mut CacheConnection,
    job: &mut PageJob,
    sent: &mut bool,
) -> CacheResult<()> {
    conn.pipeline_clear();
    let (sent_setout, _) = conn.output_settings_append(&job.output_settings)?;
    for part in &job.parts {
        let PagePart::Rows(rows) = part else {
            continue;
        };
        let mut portal_id = itoa::Buffer::new();
        let mut after = itoa::Buffer::new();
        let mut count = itoa::Buffer::new();
        conn.unnamed_statement_append(
            &rows.snapshot.table().page_sql(),
            &[],
            &[INT8_OID, INT8_OID, INT8_OID],
            &[
                Some(portal_id.format(rows.snapshot.portal_id())),
                Some(after.format(rows.after)),
                Some(count.format(rows.count)),
            ],
            &rows.result_formats,
        )?;
    }
    conn.pipeline_send().await?;

    let mut frames = PipelineFrames::default();
    let mut statement = usize::from(sent_setout);
    let mut client = ClientWriter::new(&mut job.client_socket, sent);
    for part in &job.parts {
        let rows = match part {
            PagePart::Bytes(bytes) => {
                client.push(bytes.clone());
                continue;
            }
            PagePart::Rows(rows) => rows,
        };
        let mut read = 0;
        loop {
            let Some((at, frame)) = frames.next(conn).await? else {
                return Err(CacheError::InvalidMessage.into());
            };
            if at < statement {
                continue;
            }
            if frame.message_type == PgBackendMessageType::DataRows {
                read += data_rows_prefix(&frame.data, u64::MAX).rows;
                client.push(frame.data);
                client.flush().await?;
            } else if frame.message_type == PgBackendMessageType::CommandComplete {
                break;
            }
        }
        // Fewer rows than the record counts: the snapshot is gone, as a
        // cache restart leaves it.
        if read != rows.count {
            return Err(CacheError::InvalidMessage.into());
        }
        client.push(rows.end.clone());
        statement += 1;
    }
    frames.drain(conn).await?;
    client.flush().await
}
