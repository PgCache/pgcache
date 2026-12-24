//! Row-limited results kept in the cache database for the pages after the
//! first (ADR-076): the tables they live in, the record the proxy keeps of
//! each, and the task that deletes a result once its portal is gone.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use ecow::{EcoString, eco_format};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_postgres::{Client, Config, NoTls};
use tokio_util::bytes::Bytes;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::cache::generation::Generation;
use crate::cache::messages::PortalRun;
use crate::cache::portal_proof::{OriginRead, ReadStamp};
use crate::pg::protocol::session::ResultFormats;
use crate::query::Fingerprint;
use crate::settings::PgSettings;

/// Process-wide, so no id is used twice across cache restarts: a portal from
/// before one can never read rows stored after it.
static PORTAL_ID_NEXT: AtomicU64 = AtomicU64::new(1);

/// Most portal ids deleted by one statement.
const RELEASE_BATCH_MAX: usize = 1024;

/// Reads of a query forwarded after its result outgrew the row cap, before
/// one tries to store it again.
pub(crate) const OVER_CAP_FORWARDS: u8 = 64;

/// Pages of its first Execute's row limit a serve keeps of a result it
/// leaves the rest of to origin.
const KEPT_PAGES: u64 = 4;

/// Rows kept of such a result when no frame of the Bind's unit ran it.
const KEPT_ROWS_UNPAGED: u64 = 1000;

/// One result column's type: its type OID and type modifier.
pub(crate) type ColumnType = (u32, i32);

/// The column types of a RowDescription, in order; `None` if it is
/// malformed.
pub(crate) fn row_description_column_types(data: &[u8]) -> Option<Vec<ColumnType>> {
    let count = u16::from_be_bytes(data.get(5..7)?.try_into().ok()?);
    let mut types = Vec::with_capacity(usize::from(count));
    let mut at = 7usize;
    for _ in 0..count {
        at += data.get(at..)?.iter().position(|byte| *byte == 0)? + 1;
        // Table OID (4) and column number (2) precede the type.
        let type_oid = u32::from_be_bytes(data.get(at + 6..at + 10)?.try_into().ok()?);
        // Then the type's length (2), its modifier (4) and the format (2).
        let type_modifier = i32::from_be_bytes(data.get(at + 12..at + 16)?.try_into().ok()?);
        types.push((type_oid, type_modifier));
        at += 18;
    }
    Some(types)
}

/// The key a result's table is found under: its column types, hashed.
fn row_type_key(types: &[ColumnType]) -> u64 {
    let mut hasher = std::hash::DefaultHasher::new();
    types.hash(&mut hasher);
    hasher.finish()
}

/// The schema-qualified name of the table under `key`.
fn table_name(key: u64) -> EcoString {
    eco_format!("pgcache_mv.p_{key:016x}")
}

/// A table holding stored results of one row type.
#[derive(Debug)]
pub(crate) struct SnapshotTable {
    /// Schema-qualified, ready to put in SQL.
    pub(crate) name: EcoString,
    pub(crate) column_types: Box<[ColumnType]>,
}

impl SnapshotTable {
    /// The name of the index on portal id and row number, in the table's
    /// schema.
    pub(crate) fn index_name(&self) -> EcoString {
        let table = self.name.rsplit('.').next().unwrap_or_default();
        eco_format!("{table}_portal")
    }

    /// The read of a page: rows of portal `$1` after row number `$2`, at
    /// most `$3` of them, in order.
    pub(crate) fn page_sql(&self) -> String {
        let mut sql = String::from("SELECT ");
        for column in 1..=self.column_types.len() {
            if column > 1 {
                sql.push_str(", ");
            }
            let _ = write!(sql, "c{column}");
        }
        let _ = write!(
            sql,
            " FROM {} WHERE portal_id = $1 AND rn > $2 ORDER BY rn LIMIT $3",
            self.name
        );
        sql
    }
}

enum TableState {
    Creating,
    Ready(Arc<SnapshotTable>),
    /// Its creation failed; the next use after a drop of idle tables, or
    /// the cache database's next recreation, retries.
    Failed,
    /// No portal has rows in it and it is being dropped.
    Dropping,
}

/// Whether a result of some row type can be stored now.
pub(crate) enum TableClaim {
    Ready(Arc<SnapshotTable>),
    /// The caller creates the table.
    Create(TableCreation),
    /// Another serve is creating it, or it is being dropped.
    Pending,
    Failed,
    /// A table of another row type has the same key.
    Collision,
}

/// The right to create a table, held by the one serve that does. Dropped
/// without [`TableCreation::ready`], the table is marked failed.
pub(crate) struct TableCreation {
    snapshots: Arc<PortalSnapshots>,
    key: u64,
    table: Option<Arc<SnapshotTable>>,
}

impl TableCreation {
    /// The table to create.
    pub(crate) fn table(&self) -> Option<&Arc<SnapshotTable>> {
        self.table.as_ref()
    }

    /// The table exists.
    pub(crate) fn ready(mut self) -> Option<Arc<SnapshotTable>> {
        let table = self.table.take()?;
        self.snapshots
            .tables
            .insert(self.key, TableState::Ready(Arc::clone(&table)));
        crate::metrics::handles()
            .cache
            .portal_snapshot_tables
            .increment(1.0);
        Some(table)
    }
}

impl Drop for TableCreation {
    fn drop(&mut self) {
        if self.table.is_some() {
            self.snapshots.tables.insert(self.key, TableState::Failed);
        }
    }
}

/// One table held out of use while it is dropped.
struct IdleTable {
    key: u64,
    name: EcoString,
    /// The table, when it was ready; `None` when its creation had failed.
    ready: Option<Arc<SnapshotTable>>,
}

/// The tables no portal has rows in, held out of use while they are
/// dropped. Dropped without [`IdleTables::dropped`], each goes back to the
/// state it had.
pub(crate) struct IdleTables {
    snapshots: Arc<PortalSnapshots>,
    tables: Vec<IdleTable>,
}

impl IdleTables {
    pub(crate) fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    /// The tables' names, schema-qualified.
    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        self.tables.iter().map(|table| table.name.as_str())
    }

    /// The tables are gone: their next use creates them. Returns how many
    /// there were, not counting those whose creation had failed.
    pub(crate) fn dropped(mut self) -> usize {
        let gauge = &crate::metrics::handles().cache.portal_snapshot_tables;
        let mut existed = 0;
        for table in self.tables.drain(..) {
            self.snapshots.tables.remove(&table.key);
            if table.ready.is_some() {
                gauge.decrement(1.0);
                existed += 1;
            }
        }
        existed
    }
}

impl Drop for IdleTables {
    fn drop(&mut self) {
        for table in self.tables.drain(..) {
            let state = table.ready.map_or(TableState::Failed, TableState::Ready);
            self.snapshots.tables.insert(table.key, state);
        }
    }
}

/// A portal id whose rows are to be deleted.
pub(crate) struct SnapshotRelease {
    table: Arc<SnapshotTable>,
    portal_id: u64,
}

/// The snapshot tables of one cache generation, and where released results
/// go to be deleted.
pub(crate) struct PortalSnapshots {
    tables: DashMap<u64, TableState>,
    /// Most rows one result may store; 0 stores none.
    pub(crate) max_rows: u64,
    release_tx: UnboundedSender<SnapshotRelease>,
}

impl std::fmt::Debug for PortalSnapshots {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PortalSnapshots")
            .field("tables", &self.tables.len())
            .field("max_rows", &self.max_rows)
            .finish()
    }
}

impl PortalSnapshots {
    pub(crate) fn new(max_rows: u64, release_tx: UnboundedSender<SnapshotRelease>) -> Self {
        crate::metrics::handles()
            .cache
            .portal_snapshot_tables
            .set(0.0);
        Self {
            tables: DashMap::new(),
            max_rows,
            release_tx,
        }
    }

    /// Rows a serve keeps of a result it leaves the rest of to origin
    /// (ADR-077); `None` when that is less than the portal's first page.
    pub(crate) fn kept_rows(&self, run: PortalRun) -> Option<u64> {
        let (rows, page) = match run {
            PortalRun::Limit(max_rows) => {
                let page = u64::from(max_rows.get());
                (page.saturating_mul(KEPT_PAGES), page)
            }
            PortalRun::Store | PortalRun::Whole => (KEPT_ROWS_UNPAGED, 1),
        };
        // Origin skips the kept rows a client has read with one Execute,
        // whose row limit is an `i32`.
        let rows = rows
            .min(self.max_rows)
            .min(u64::from(i32::MAX.unsigned_abs()));
        (rows >= page).then_some(rows)
    }

    /// Find or claim the table for results of `column_types`.
    pub(crate) fn table_claim(self: &Arc<Self>, column_types: &[ColumnType]) -> TableClaim {
        let key = row_type_key(column_types);
        match self.tables.entry(key) {
            Entry::Occupied(entry) => match entry.get() {
                TableState::Ready(table) if *table.column_types == *column_types => {
                    TableClaim::Ready(Arc::clone(table))
                }
                TableState::Ready(_) => TableClaim::Collision,
                TableState::Creating | TableState::Dropping => TableClaim::Pending,
                TableState::Failed => TableClaim::Failed,
            },
            Entry::Vacant(entry) => {
                entry.insert(TableState::Creating);
                TableClaim::Create(TableCreation {
                    snapshots: Arc::clone(self),
                    key,
                    table: Some(Arc::new(SnapshotTable {
                        name: table_name(key),
                        column_types: column_types.into(),
                    })),
                })
            }
        }
    }

    /// Take out of use every table no portal has rows in, and every one
    /// whose creation failed, to be dropped.
    pub(crate) fn idle_take(self: &Arc<Self>) -> IdleTables {
        let mut tables = Vec::new();
        for mut entry in self.tables.iter_mut() {
            let ready = match entry.value() {
                // Every portal with rows in a table, every queued delete and
                // every serve about to store holds a reference to it, and a
                // claim takes one under this lock: with the registry's the
                // only one, nothing needs the table.
                TableState::Ready(table) if Arc::strong_count(table) == 1 => {
                    Some(Arc::clone(table))
                }
                TableState::Failed => None,
                TableState::Ready(_) | TableState::Creating | TableState::Dropping => continue,
            };
            let key = *entry.key();
            *entry.value_mut() = TableState::Dropping;
            tables.push(IdleTable {
                key,
                name: table_name(key),
                ready,
            });
        }
        IdleTables {
            snapshots: Arc::clone(self),
            tables,
        }
    }

    /// A new portal's rows in `table`, deleted once the last handle on them
    /// is dropped.
    pub(crate) fn snapshot_open(&self, table: Arc<SnapshotTable>) -> PortalSnapshot {
        PortalSnapshot {
            table,
            portal_id: PORTAL_ID_NEXT.fetch_add(1, Ordering::Relaxed),
            release_tx: self.release_tx.clone(),
        }
    }
}

/// One portal's rows in a snapshot table, deleted when dropped.
#[derive(Debug)]
pub struct PortalSnapshot {
    table: Arc<SnapshotTable>,
    portal_id: u64,
    release_tx: UnboundedSender<SnapshotRelease>,
}

impl PortalSnapshot {
    pub(crate) fn table(&self) -> &SnapshotTable {
        &self.table
    }

    pub(crate) fn portal_id(&self) -> u64 {
        self.portal_id
    }
}

impl Drop for PortalSnapshot {
    fn drop(&mut self) {
        // After a cache restart nothing receives: the table went with the
        // database.
        let _ = self.release_tx.send(SnapshotRelease {
            table: Arc::clone(&self.table),
            portal_id: self.portal_id,
        });
    }
}

/// What the proxy keeps of a portal whose first Execute had a row limit
/// inside a transaction block, to answer the portal's later frames.
#[derive(Debug)]
pub struct StoredPortal {
    /// The portal's RowDescription, under its result formats.
    pub row_description: Bytes,
    /// How many rows are stored: the whole result, or its first rows when
    /// `origin` is set.
    pub rows: u64,
    /// How many of them the client has been sent.
    pub position: u64,
    /// Where the rows not yet sent are; `None` once there are none.
    pub snapshot: Option<Arc<PortalSnapshot>>,
    /// The result is longer than the stored rows, and origin holds the
    /// portal for the rest (ADR-077).
    pub origin: Option<OriginRest>,
}

/// The cache entry a stored portal's rows were read from, as it stood then.
#[derive(Debug, Clone, Copy)]
pub struct KeptQuery {
    pub(crate) fingerprint: Fingerprint,
    pub(crate) generation: Generation,
}

/// Origin's portal over a result the cache stored the first rows of.
#[derive(Debug)]
pub struct OriginRest {
    pub query: KeptQuery,
    /// What the serve noted before it read the stored rows.
    pub stamp: ReadStamp,
    /// What origin reported around its Bind, once it has.
    pub read: Option<OriginRead>,
    /// The stored rows are known to be the first rows of origin's portal.
    pub proven: bool,
}

/// The rows one Execute of a stored portal takes.
#[derive(Debug)]
pub struct PortalTake {
    /// Rows already sent before this Execute.
    pub after: u64,
    pub count: u64,
    /// PostgreSQL ends an Execute that returned its whole row limit with
    /// PortalSuspended, whether or not rows remain.
    pub suspended: bool,
    /// Where the rows are, when there are any.
    pub snapshot: Option<Arc<PortalSnapshot>>,
}

impl StoredPortal {
    /// Whether the stored rows answer an Execute with row limit `max_rows`:
    /// always when they are the whole result, else while the Execute ends
    /// within them.
    pub fn answers(&self, max_rows: i32) -> bool {
        if self.origin.is_none() {
            return true;
        }
        u64::try_from(max_rows)
            .ok()
            .filter(|limit| *limit > 0)
            .is_some_and(|limit| self.position.saturating_add(limit) <= self.rows)
    }

    /// Take the rows an Execute with row limit `max_rows` returns (0 or
    /// less for every row left), and drop the snapshot once none are left.
    pub fn execute_take(&mut self, max_rows: i32) -> PortalTake {
        let left = self.rows.saturating_sub(self.position);
        let limit = u64::try_from(max_rows).ok().filter(|limit| *limit > 0);
        let count = limit.map_or(left, |limit| limit.min(left));
        let take = PortalTake {
            after: self.position,
            count,
            suspended: limit == Some(count),
            snapshot: self.snapshot.clone().filter(|_| count > 0),
        };
        self.position += count;
        if self.position >= self.rows {
            self.snapshot = None;
        }
        take
    }
}

/// One part of the answer to frames on stored portals, in the client's order.
pub enum PagePart {
    /// A reply the proxy made: a RowDescription, a CloseComplete, the end
    /// of an Execute with no rows to read, a ReadyForQuery.
    Bytes(Bytes),
    /// Rows to read from a snapshot, then the Execute's end.
    Rows(PageRows),
}

/// The rows one Execute of a stored portal reads.
pub struct PageRows {
    /// Held until the read is done, so a release cannot delete the rows
    /// first.
    pub snapshot: Arc<PortalSnapshot>,
    pub after: u64,
    pub count: u64,
    pub result_formats: ResultFormats,
    /// PortalSuspended, or the CommandComplete for `count` rows.
    pub end: Bytes,
}

/// Delete released results in batches, until `cancel`.
pub(crate) async fn portal_snapshot_reaper(
    cache: PgSettings,
    mut release_rx: UnboundedReceiver<SnapshotRelease>,
    cancel: CancellationToken,
) {
    let mut client: Option<Client> = None;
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
        // Each table's reference is kept until its delete has run: a table
        // with a delete to come is not idle.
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
        for (table, portal_ids) in by_table.into_values() {
            if client.is_none() {
                client = reaper_connect(&cache).await;
            }
            let Some(connected) = &client else {
                continue;
            };
            let delete = format!("DELETE FROM {} WHERE portal_id = ANY($1)", table.name);
            if let Err(e) = connected.execute(&delete, &[&portal_ids]).await {
                // The table goes with the cache database at the next restart.
                debug!("portal snapshot delete failed: {e}");
                client = None;
            }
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

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use tokio::sync::mpsc::unbounded_channel;

    use super::*;

    /// A RowDescription of fields `(name, type OID, type modifier)`.
    fn row_description(fields: &[(&str, u32, i32)]) -> Vec<u8> {
        let mut body = u16::try_from(fields.len())
            .expect("field count fits")
            .to_be_bytes()
            .to_vec();
        for (name, type_oid, type_modifier) in fields {
            body.extend_from_slice(name.as_bytes());
            body.push(0);
            body.extend_from_slice(&7u32.to_be_bytes());
            body.extend_from_slice(&1i16.to_be_bytes());
            body.extend_from_slice(&type_oid.to_be_bytes());
            body.extend_from_slice(&(-1i16).to_be_bytes());
            body.extend_from_slice(&type_modifier.to_be_bytes());
            body.extend_from_slice(&0i16.to_be_bytes());
        }
        let mut frame = vec![b'T'];
        frame.extend_from_slice(
            &u32::try_from(body.len() + 4)
                .expect("frame length fits")
                .to_be_bytes(),
        );
        frame.extend_from_slice(&body);
        frame
    }

    #[test]
    fn test_row_description_column_types_reads_each_field() {
        let frame = row_description(&[("id", 23, -1), ("price", 1700, 655_366), ("", 25, -1)]);
        assert_eq!(
            row_description_column_types(&frame),
            Some(vec![(23, -1), (1700, 655_366), (25, -1)])
        );
        assert_eq!(
            row_description_column_types(&row_description(&[])),
            Some(vec![])
        );
        assert_eq!(
            row_description_column_types(&frame[..frame.len() - 3]),
            None
        );
    }

    fn stored(rows: u64, position: u64) -> StoredPortal {
        StoredPortal {
            row_description: Bytes::new(),
            rows,
            position,
            snapshot: None,
            origin: None,
        }
    }

    /// A result origin holds the rest of is answered from the stored rows
    /// only by an Execute that ends within them.
    #[test]
    fn test_answers_within_the_stored_rows_of_a_longer_result() {
        let mut portal = stored(8, 0);
        assert!(portal.answers(0), "the whole result is stored");
        assert!(portal.answers(100));

        portal.origin = Some(OriginRest {
            query: KeptQuery {
                fingerprint: Fingerprint::from_raw(1),
                generation: Generation::from_raw(1),
            },
            stamp: ReadStamp::empty(),
            read: None,
            proven: true,
        });
        assert!(portal.answers(8));
        assert!(!portal.answers(9));
        assert!(
            !portal.answers(0),
            "an Execute for every row runs past them"
        );
        portal.position = 6;
        assert!(portal.answers(2));
        assert!(!portal.answers(3));
        portal.position = 8;
        assert!(!portal.answers(1));
    }

    #[test]
    fn test_kept_rows_are_four_pages_within_the_row_cap() {
        let (release_tx, _release_rx) = unbounded_channel();
        let snapshots = PortalSnapshots::new(500, release_tx);
        let limit = |rows: u32| PortalRun::Limit(NonZeroU32::new(rows).expect("row limit"));
        assert_eq!(snapshots.kept_rows(limit(10)), Some(40));
        assert_eq!(snapshots.kept_rows(limit(125)), Some(500));
        assert_eq!(snapshots.kept_rows(limit(500)), Some(500));
        assert_eq!(snapshots.kept_rows(limit(501)), None, "less than a page");
        assert_eq!(snapshots.kept_rows(PortalRun::Store), Some(500));

        let (release_tx, _release_rx) = unbounded_channel();
        let snapshots = PortalSnapshots::new(100_000, release_tx);
        assert_eq!(snapshots.kept_rows(PortalRun::Store), Some(1000));

        let (release_tx, _release_rx) = unbounded_channel();
        let snapshots = PortalSnapshots::new(0, release_tx);
        assert_eq!(snapshots.kept_rows(limit(10)), None);
        assert_eq!(snapshots.kept_rows(PortalRun::Store), None);
    }

    fn take_parts(portal: &mut StoredPortal, max_rows: i32) -> (u64, u64, bool) {
        let take = portal.execute_take(max_rows);
        (take.after, take.count, take.suspended)
    }

    #[test]
    fn test_execute_take_suspends_when_it_returns_the_whole_limit() {
        let mut portal = stored(5, 2);
        assert_eq!(take_parts(&mut portal, 2), (2, 2, true));
        // One row left: fewer than the limit, so the portal completes.
        assert_eq!(take_parts(&mut portal, 2), (4, 1, false));
        assert_eq!(take_parts(&mut portal, 2), (5, 0, false));
    }

    #[test]
    fn test_execute_take_without_a_limit_runs_to_the_end() {
        let mut portal = stored(5, 1);
        assert_eq!(take_parts(&mut portal, 0), (1, 4, false));
        let mut portal = stored(5, 1);
        assert_eq!(portal.execute_take(-3).count, 4);
        // A limit equal to the rows left still suspends.
        let mut portal = stored(5, 1);
        assert!(portal.execute_take(4).suspended);
    }

    #[test]
    fn test_execute_take_drops_the_snapshot_once_every_row_is_taken() {
        let (release_tx, mut release_rx) = unbounded_channel();
        let snapshots = Arc::new(PortalSnapshots::new(10, release_tx));
        let TableClaim::Create(creation) = snapshots.table_claim(&[(23, -1)]) else {
            panic!("expected to create the table");
        };
        let table = creation.ready().expect("table ready");
        let mut portal = StoredPortal {
            row_description: Bytes::new(),
            rows: 3,
            position: 1,
            snapshot: Some(Arc::new(snapshots.snapshot_open(table))),
            origin: None,
        };
        drop(portal.execute_take(1));
        assert!(portal.snapshot.is_some());
        assert!(release_rx.try_recv().is_err());
        // The last rows' take holds the snapshot until their read is done.
        let take = portal.execute_take(1);
        assert!(portal.snapshot.is_none());
        assert!(take.snapshot.is_some());
        assert!(release_rx.try_recv().is_err());
        drop(take);
        assert!(release_rx.try_recv().is_ok());
    }

    #[test]
    fn test_page_sql_reads_the_columns_in_order() {
        let table = SnapshotTable {
            name: "pgcache_mv.p_00000000000000ff".into(),
            column_types: [(23, -1), (25, -1)].into(),
        };
        assert_eq!(
            table.page_sql(),
            "SELECT c1, c2 FROM pgcache_mv.p_00000000000000ff \
             WHERE portal_id = $1 AND rn > $2 ORDER BY rn LIMIT $3"
        );
        assert_eq!(table.index_name(), "p_00000000000000ff_portal");
        let empty = SnapshotTable {
            name: "pgcache_mv.p_1".into(),
            column_types: [].into(),
        };
        assert!(empty.page_sql().starts_with("SELECT  FROM"));
    }

    #[test]
    fn test_table_claim_goes_to_one_creator() {
        let (release_tx, _release_rx) = unbounded_channel();
        let snapshots = Arc::new(PortalSnapshots::new(10, release_tx));
        let types = [(23, -1), (25, -1)];
        let TableClaim::Create(creation) = snapshots.table_claim(&types) else {
            panic!("expected to create the table");
        };
        assert!(matches!(snapshots.table_claim(&types), TableClaim::Pending));
        let name = creation.table().map(|table| table.name.clone());
        creation.ready();
        let TableClaim::Ready(table) = snapshots.table_claim(&types) else {
            panic!("expected the table to be ready");
        };
        assert_eq!(Some(table.name.clone()), name);

        let other = [(25, -1)];
        let TableClaim::Create(creation) = snapshots.table_claim(&other) else {
            panic!("expected to create the table");
        };
        drop(creation);
        assert!(matches!(snapshots.table_claim(&other), TableClaim::Failed));
    }

    fn table_ready(snapshots: &Arc<PortalSnapshots>, types: &[ColumnType]) -> Arc<SnapshotTable> {
        let TableClaim::Create(creation) = snapshots.table_claim(types) else {
            panic!("expected to create the table");
        };
        creation.ready().expect("table ready")
    }

    #[test]
    fn test_idle_take_takes_a_table_no_portal_has_rows_in() {
        let (release_tx, _release_rx) = unbounded_channel();
        let snapshots = Arc::new(PortalSnapshots::new(10, release_tx));
        let types = [(23, -1)];
        let name = table_ready(&snapshots, &types).name.clone();

        let idle = snapshots.idle_take();
        assert_eq!(idle.names().collect::<Vec<_>>(), [name.as_str()]);
        assert!(matches!(snapshots.table_claim(&types), TableClaim::Pending));

        assert_eq!(idle.dropped(), 1);
        assert!(matches!(
            snapshots.table_claim(&types),
            TableClaim::Create(_)
        ));
    }

    #[test]
    fn test_idle_take_leaves_a_table_with_rows_to_read_or_delete() {
        let (release_tx, mut release_rx) = unbounded_channel();
        let snapshots = Arc::new(PortalSnapshots::new(10, release_tx));
        let types = [(23, -1)];
        let portal = snapshots.snapshot_open(table_ready(&snapshots, &types));

        assert!(snapshots.idle_take().is_empty(), "a portal has rows in it");

        drop(portal);
        assert!(snapshots.idle_take().is_empty(), "its delete is queued");

        let release = release_rx.try_recv().expect("queued delete");
        assert!(snapshots.idle_take().is_empty(), "its delete has not run");

        drop(release);
        assert!(!snapshots.idle_take().is_empty());
    }

    #[test]
    fn test_idle_take_leaves_a_table_a_serve_has_claimed() {
        let (release_tx, _release_rx) = unbounded_channel();
        let snapshots = Arc::new(PortalSnapshots::new(10, release_tx));
        let types = [(23, -1)];
        drop(table_ready(&snapshots, &types));
        let TableClaim::Ready(claimed) = snapshots.table_claim(&types) else {
            panic!("expected the table to be ready");
        };

        assert!(snapshots.idle_take().is_empty());

        drop(claimed);
        assert!(!snapshots.idle_take().is_empty());
    }

    #[test]
    fn test_idle_tables_not_dropped_go_back_to_the_state_they_had() {
        let (release_tx, _release_rx) = unbounded_channel();
        let snapshots = Arc::new(PortalSnapshots::new(10, release_tx));
        let ready = [(23, -1)];
        drop(table_ready(&snapshots, &ready));
        let failed = [(25, -1)];
        let TableClaim::Create(creation) = snapshots.table_claim(&failed) else {
            panic!("expected to create the table");
        };
        drop(creation);

        let idle = snapshots.idle_take();
        assert_eq!(idle.names().count(), 2);
        drop(idle);

        assert!(matches!(
            snapshots.table_claim(&ready),
            TableClaim::Ready(_)
        ));
        assert!(matches!(snapshots.table_claim(&failed), TableClaim::Failed));
    }

    #[test]
    fn test_idle_take_clears_a_failed_creation_for_another_try() {
        let (release_tx, _release_rx) = unbounded_channel();
        let snapshots = Arc::new(PortalSnapshots::new(10, release_tx));
        let types = [(25, -1)];
        let TableClaim::Create(creation) = snapshots.table_claim(&types) else {
            panic!("expected to create the table");
        };
        drop(creation);

        assert_eq!(snapshots.idle_take().dropped(), 0, "no table existed");
        assert!(matches!(
            snapshots.table_claim(&types),
            TableClaim::Create(_)
        ));
    }
}
