//! The record the proxy keeps of a stored portal, and what each Execute on
//! it takes.

use std::sync::Arc;

use tokio_util::bytes::Bytes;

use super::PortalSnapshot;
use crate::cache::generation::Generation;
use crate::cache::portal_proof::{OriginRead, ReadStamp};
use crate::pg::protocol::session::ResultFormats;
use crate::query::Fingerprint;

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

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;
    use crate::cache::portal_snapshot::{PortalSnapshots, TableClaim};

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
}
