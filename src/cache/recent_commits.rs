//! The origin commits the CDC stream delivered last, kept so a read can tell
//! whether an origin snapshot sees every commit the cache had applied.
//!
//! A commit reaches the stream once its WAL record is flushed, and becomes
//! visible to origin's snapshots a moment later, or much later while the
//! commit waits for a synchronous standby. In between the cache can hold a
//! change an origin snapshot does not show (ADR-035). A transaction a
//! snapshot lists as in progress is either running or in that gap, and only
//! what the stream delivered tells the two apart.

use std::collections::VecDeque;
use std::sync::Mutex;

use crate::pg::{Lsn, OriginSnapshot};

/// Commits kept with their positions.
const RING_CAPACITY: usize = 1024;

/// Xids below the newest delivered whose delivery is remembered.
const WINDOW: u32 = 1 << 20;

/// Most xids from a snapshot's xmax up to the newest delivered that a check
/// walks. More have been assigned since the snapshot than a prompt check
/// meets.
const AHEAD_MAX: u32 = 4096;

/// Shared between the writer, which records, and the serve workers.
#[derive(Debug)]
pub(crate) struct RecentCommits {
    inner: Mutex<Commits>,
}

#[derive(Debug)]
struct Commits {
    /// The last commits delivered, oldest first, positions ascending.
    ring: VecDeque<(u32, Lsn)>,
    /// One bit per xid of the window that ends at `high`, at the xid's
    /// offset modulo the window: set once its commit is delivered.
    delivered: Box<[u64]>,
    /// The newest xid delivered, in xid order.
    high: Option<u32>,
}

/// What the stream has said of a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Delivery {
    /// No commit of it was delivered.
    None,
    Committed,
    /// It is older than the window remembers.
    Forgotten,
}

/// How far `xid` is behind `high` in xid order, `None` when it is ahead.
fn xid_behind(high: u32, xid: u32) -> Option<u32> {
    let distance = high.wrapping_sub(xid);
    (distance < 1 << 31).then_some(distance)
}

fn xid_low(full: u64) -> u32 {
    u32::try_from(full & u64::from(u32::MAX)).unwrap_or_default()
}

impl Commits {
    fn bit(xid: u32) -> (usize, u64) {
        let offset = xid % WINDOW;
        let word = usize::try_from(offset / 64).unwrap_or_default();
        (word, 1u64 << (offset % 64))
    }

    fn bit_set(&mut self, xid: u32, on: bool) {
        let (word, mask) = Self::bit(xid);
        if let Some(bits) = self.delivered.get_mut(word) {
            if on {
                *bits |= mask;
            } else {
                *bits &= !mask;
            }
        }
    }

    /// Move the window's end to `xid`, forgetting the xids that leave it.
    fn high_advance(&mut self, high: u32, xid: u32) {
        let advance = xid.wrapping_sub(high);
        if advance >= WINDOW {
            self.delivered.fill(0);
        } else {
            for step in 1..=advance {
                self.bit_set(high.wrapping_add(step), false);
            }
        }
        self.high = Some(xid);
    }

    fn record(&mut self, xid: u32, lsn: Lsn) {
        let high = match self.high {
            Some(high) if xid_behind(high, xid).is_some() => high,
            Some(high) => {
                self.high_advance(high, xid);
                xid
            }
            None => {
                self.high = Some(xid);
                xid
            }
        };
        if xid_behind(high, xid).is_some_and(|distance| distance < WINDOW) {
            self.bit_set(xid, true);
        }
        if self.ring.len() == RING_CAPACITY {
            self.ring.pop_front();
        }
        self.ring.push_back((xid, lsn));
    }

    fn delivery(&self, xid: u32) -> Delivery {
        let Some(distance) = self.high.and_then(|high| xid_behind(high, xid)) else {
            return Delivery::None;
        };
        if distance >= WINDOW {
            return Delivery::Forgotten;
        }
        let (word, mask) = Self::bit(xid);
        match self.delivered.get(word) {
            Some(bits) if bits & mask != 0 => Delivery::Committed,
            Some(_) | None => Delivery::None,
        }
    }

    /// Whether `xid`'s commit is known to sit after `through`.
    fn committed_after(&self, xid: u32, through: Lsn) -> bool {
        self.ring
            .iter()
            .rev()
            .take_while(|(_, lsn)| *lsn > through)
            .any(|(delivered, _)| *delivered == xid)
    }

    /// Whether a snapshot that does not see `xid` may miss a commit at or
    /// before `through`.
    fn unseen(&self, xid: u32, through: Lsn) -> bool {
        match self.delivery(xid) {
            Delivery::None => false,
            Delivery::Committed => !self.committed_after(xid, through),
            Delivery::Forgotten => true,
        }
    }
}

impl RecentCommits {
    pub(crate) fn new() -> Self {
        let words = usize::try_from(WINDOW / 64).unwrap_or_default();
        Self {
            inner: Mutex::new(Commits {
                ring: VecDeque::with_capacity(RING_CAPACITY),
                delivered: vec![0; words].into_boxed_slice(),
                high: None,
            }),
        }
    }

    fn commits(&self) -> std::sync::MutexGuard<'_, Commits> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Record the commit of `xid` at `lsn`. Writer only, in stream order and
    /// before the cache commits the change.
    pub(crate) fn record(&self, xid: u32, lsn: Lsn) {
        self.commits().record(xid, lsn);
    }

    /// The position of the last commit recorded.
    pub(crate) fn last_lsn(&self) -> Lsn {
        self.commits()
            .ring
            .back()
            .map_or(Lsn::from_raw(0), |(_, lsn)| *lsn)
    }

    /// Whether `snapshot` sees every commit recorded at or before `through`.
    /// `false` when it cannot be told.
    pub(crate) fn visible_through(&self, through: Lsn, snapshot: &OriginSnapshot) -> bool {
        let commits = self.commits();
        if snapshot
            .in_progress()
            .iter()
            .any(|full| commits.unseen(xid_low(*full), through))
        {
            return false;
        }
        let xmax = xid_low(snapshot.xmax());
        match commits.high.and_then(|high| xid_behind(high, xmax)) {
            None => true,
            Some(span) if span >= AHEAD_MAX => false,
            Some(span) => (0..=span).all(|step| !commits.unseen(xmax.wrapping_add(step), through)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lsn(value: u64) -> Lsn {
        Lsn::from_raw(value)
    }

    fn snapshot(xmin: u64, xmax: u64, xip: &[u64]) -> OriginSnapshot {
        OriginSnapshot::new(xmin, xmax, xip.to_vec())
    }

    /// With nothing delivered, or nothing at or before the position, any
    /// snapshot sees it all.
    #[test]
    fn test_visible_through_with_nothing_to_see() {
        let commits = RecentCommits::new();
        assert_eq!(commits.last_lsn(), lsn(0));
        assert!(commits.visible_through(lsn(0), &snapshot(100, 100, &[])));

        commits.record(100, lsn(10));
        assert_eq!(commits.last_lsn(), lsn(10));
        assert!(
            commits.visible_through(lsn(5), &snapshot(100, 100, &[])),
            "the commit sits after the position"
        );
    }

    /// A commit at or before the position must be visible: below xmax and not
    /// in progress.
    #[test]
    fn test_visible_through_follows_the_snapshot() {
        let commits = RecentCommits::new();
        commits.record(100, lsn(10));
        commits.record(102, lsn(20));
        commits.record(101, lsn(30));

        assert!(commits.visible_through(lsn(30), &snapshot(103, 103, &[])));
        assert!(
            !commits.visible_through(lsn(30), &snapshot(101, 103, &[101])),
            "delivered, and the snapshot still lists it"
        );
        assert!(
            commits.visible_through(lsn(20), &snapshot(101, 103, &[101])),
            "its commit sits after the position"
        );
        assert!(
            !commits.visible_through(lsn(30), &snapshot(102, 102, &[])),
            "delivered, at the snapshot's xmax"
        );
        assert!(
            commits.visible_through(lsn(10), &snapshot(101, 101, &[])),
            "the commits from xmax up sit after the position"
        );
    }

    /// A transaction the snapshot lists that never committed is running, and
    /// hides nothing, however old it is within the window.
    #[test]
    fn test_visible_through_ignores_a_running_transaction() {
        let commits = RecentCommits::new();
        for xid in 200..300 {
            commits.record(xid, lsn(u64::from(xid)));
        }
        assert!(commits.visible_through(lsn(299), &snapshot(150, 300, &[150])));
    }

    /// A commit that has left the ring has no position: one the snapshot
    /// does not see fails the check.
    #[test]
    fn test_visible_through_refuses_a_commit_the_ring_dropped() {
        let commits = RecentCommits::new();
        commits.record(50, lsn(1));
        let ring = u32::try_from(RING_CAPACITY).expect("ring capacity fits");
        for step in 0..ring {
            commits.record(100 + step, lsn(u64::from(100 + step)));
        }
        let last = lsn(u64::from(99 + ring));
        assert!(!commits.visible_through(last, &snapshot(50, 100 + u64::from(ring), &[50])));
    }

    /// A listed transaction older than the window may have committed unseen.
    #[test]
    fn test_visible_through_refuses_what_the_window_forgot() {
        let commits = RecentCommits::new();
        commits.record(10, lsn(1));
        commits.record(10 + WINDOW, lsn(2));
        let xmax = u64::from(10 + WINDOW) + 1;
        assert!(!commits.visible_through(lsn(2), &snapshot(5, xmax, &[5])));
        assert!(commits.visible_through(lsn(2), &snapshot(11, xmax, &[11])));
    }

    /// A bit set for an xid that left the window is cleared before the slot
    /// stands for a newer one.
    #[test]
    fn test_window_forgets_the_xids_it_passes() {
        let commits = RecentCommits::new();
        commits.record(7, lsn(1));
        commits.record(7 + WINDOW + 3, lsn(2));
        let reused = u64::from(7 + WINDOW);
        let xmax = u64::from(7 + WINDOW + 3) + 1;
        assert!(
            commits.visible_through(lsn(2), &snapshot(reused, xmax, &[reused])),
            "the slot xid 7 used reads as not delivered"
        );
    }

    /// A snapshot far behind the newest delivery is not walked.
    #[test]
    fn test_visible_through_refuses_a_stale_snapshot() {
        let commits = RecentCommits::new();
        commits.record(100, lsn(1));
        commits.record(100 + AHEAD_MAX + 5, lsn(2));
        assert!(!commits.visible_through(lsn(0), &snapshot(100, 100, &[])));
    }

    /// Xids are compared in xid order across the 32-bit wrap.
    #[test]
    fn test_visible_through_across_the_xid_wrap() {
        let commits = RecentCommits::new();
        commits.record(u32::MAX - 1, lsn(1));
        commits.record(2, lsn(2));
        let epoch = 1u64 << 32;
        assert!(commits.visible_through(lsn(2), &snapshot(epoch + 3, epoch + 3, &[])));
        assert!(
            !commits.visible_through(lsn(2), &snapshot(epoch - 2, epoch + 3, &[epoch - 2])),
            "the commit before the wrap is listed"
        );
        assert!(
            !commits.visible_through(lsn(2), &snapshot(epoch + 2, epoch + 2, &[])),
            "the commit after the wrap is at xmax"
        );
    }
}
