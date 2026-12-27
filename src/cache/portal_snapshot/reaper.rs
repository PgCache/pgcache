//! The task that deletes a stored result once its portal is gone.

use std::collections::HashMap;
use std::sync::Arc;

use ecow::EcoString;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio_postgres::{Client, Config, NoTls};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use super::{RELEASE_BATCH_MAX, SnapshotRelease, SnapshotTable};
use crate::settings::PgSettings;

/// Delete released results in batches, until `cancel`.
pub(crate) async fn portal_snapshot_reaper(
    cache: PgSettings,
    mut release_rx: UnboundedReceiver<SnapshotRelease>,
    cancel: CancellationToken,
) {
    let mut reaper = Reaper {
        cache,
        client: None,
    };
    let mut batch = Vec::with_capacity(RELEASE_BATCH_MAX);
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            count = release_rx.recv_many(&mut batch, RELEASE_BATCH_MAX) => {
                if count == 0 {
                    return;
                }
            }
        }
        for (table, portal_ids) in releases_by_table(&mut batch) {
            reaper.delete(&table, &portal_ids).await;
        }
    }
}

/// The portals `batch` released, by the table their rows are in. Each
/// table's reference is kept until its delete has run: a table with a
/// delete to come is not idle.
fn releases_by_table(
    batch: &mut Vec<SnapshotRelease>,
) -> impl Iterator<Item = (Arc<SnapshotTable>, Vec<i64>)> {
    let mut by_table: HashMap<EcoString, (Arc<SnapshotTable>, Vec<i64>)> = HashMap::new();
    for release in batch.drain(..) {
        let Ok(portal_id) = i64::try_from(release.portal_id) else {
            continue;
        };
        by_table
            .entry(release.table.name.clone())
            .or_insert_with(|| (release.table, Vec::new()))
            .1
            .push(portal_id);
    }
    by_table.into_values()
}

/// The reaper's connection to the cache database, made when a delete first
/// needs it and again after one fails.
struct Reaper {
    cache: PgSettings,
    client: Option<Client>,
}

impl Reaper {
    /// Delete the rows of `portal_ids` from `table`.
    async fn delete(&mut self, table: &SnapshotTable, portal_ids: &[i64]) {
        if self.client.is_none() {
            self.client = reaper_connect(&self.cache).await;
        }
        let Some(connected) = &self.client else {
            return;
        };
        let delete = format!("DELETE FROM {} WHERE portal_id = ANY($1)", table.name);
        if let Err(e) = connected.execute(&delete, &[&portal_ids]).await {
            // The table goes with the cache database at the next restart.
            debug!("portal snapshot delete failed: {e}");
            self.client = None;
        }
    }
}

async fn reaper_connect(cache: &PgSettings) -> Option<Client> {
    let connected = Config::new()
        .host(&cache.host)
        .port(cache.port)
        .user(&cache.user)
        .dbname(&cache.database)
        .application_name("pgcache portal snapshot reaper")
        .connect(NoTls)
        .await;
    match connected {
        Ok((client, connection)) => {
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    debug!("portal snapshot reaper connection closed: {e}");
                }
            });
            Some(client)
        }
        Err(e) => {
            debug!("portal snapshot reaper could not connect: {e}");
            None
        }
    }
}
