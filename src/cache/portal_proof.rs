//! Whether rows a serve kept are the first rows of a portal origin holds
//! over the same query (ADR-077).
//!
//! The serve reads the cache, then the proxy binds the portal on origin.
//! The two hold the same result when the cache applied no change to the
//! query's relations between the commits origin's snapshot sees and the
//! serve's read. Two halves, both from what the CDC stream delivered:
//!
//! * nothing origin's portal sees is missing from the kept rows: the stream
//!   is applied through origin's WAL position after its Bind, and the
//!   relations' versions have not moved since before the serve read;
//! * nothing in the kept rows is missing from origin's portal: a snapshot
//!   origin took before its Bind sees every commit the stream had delivered
//!   when the serve read.

use std::sync::atomic::Ordering;

use crate::cache::memo::SlotKey;
use crate::cache::types::CacheStateView;
use crate::oid::Oid;
use crate::pg::{Lsn, OriginSnapshot};

/// What a serve notes before it reads the cache.
#[derive(Debug, Clone)]
pub struct ReadStamp {
    relations: Box<[(SlotKey, u64)]>,
    /// The last commit the stream had delivered.
    commits_through: Lsn,
}

/// What the proxy learns from origin around the portal's Bind.
#[derive(Debug, Clone)]
pub struct OriginRead {
    /// A snapshot taken before the Bind.
    pub(crate) before: OriginSnapshot,
    /// The WAL insert position after it.
    pub(crate) after: Lsn,
}

/// Whether the kept rows are the first rows of origin's portal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadVerdict {
    Same,
    /// A change sits between the two reads, or it cannot be told.
    Differs,
    /// The stream is not yet applied through origin's position.
    Unsettled,
}

impl ReadStamp {
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self {
            relations: Box::new([]),
            commits_through: Lsn::from_raw(0),
        }
    }

    /// Stamp the versions of `relation_oids`, then the last commit
    /// delivered: the writer records a commit before it brackets the
    /// relations the commit touches, so every commit applied under the
    /// stamped versions is at or before the stamped position. `None` while
    /// a change to one of the relations is being applied.
    pub(crate) fn take(state_view: &CacheStateView, relation_oids: &[Oid]) -> Option<Self> {
        let slots: Vec<SlotKey> = relation_oids
            .iter()
            .map(|oid| SlotKey::Relation(*oid))
            .collect();
        let relations = state_view.memo.slots_stamp(&slots)?;
        Some(Self {
            relations,
            commits_through: state_view.recent_commits.last_lsn(),
        })
    }

    pub(crate) fn verify(&self, state_view: &CacheStateView, origin: &OriginRead) -> ReadVerdict {
        // Read the watermark first: versions unchanged after it reached
        // origin's position were unchanged while every commit up to there
        // was applied.
        if state_view.settled_lsn.load(Ordering::Relaxed) < origin.after.get() {
            return ReadVerdict::Unsettled;
        }
        if !state_view.memo.slots_valid(&self.relations) {
            return ReadVerdict::Differs;
        }
        if !state_view
            .recent_commits
            .visible_through(self.commits_through, &origin.before)
        {
            return ReadVerdict::Differs;
        }
        ReadVerdict::Same
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;
    use crate::cache::portal_snapshot::PortalSnapshots;
    use crate::settings::DynamicConfigHandle;

    const TABLE: u32 = 1001;
    const OTHER: u32 = 1002;

    fn state_view() -> CacheStateView {
        let (release_tx, _release_rx) = unbounded_channel();
        CacheStateView::new(
            DynamicConfigHandle::test_default(),
            PortalSnapshots::new(10, release_tx),
        )
        .expect("state view")
    }

    fn stamp(state_view: &CacheStateView) -> ReadStamp {
        ReadStamp::take(state_view, &[Oid::from_raw(TABLE)]).expect("stable versions")
    }

    /// The writer's order for one applied commit: record it, bracket the
    /// relation, move the watermark.
    fn commit_apply(state_view: &CacheStateView, relation: u32, xid: u32, lsn: u64) {
        let slot = SlotKey::Relation(Oid::from_raw(relation));
        state_view.recent_commits.record(xid, Lsn::from_raw(lsn));
        state_view.memo.slot_dirty_begin(slot);
        state_view.memo.slot_dirty_end(slot);
        state_view.settled_lsn.store(lsn, Ordering::Relaxed);
    }

    fn origin(xmax: u64, in_progress: &[u64], after: u64) -> OriginRead {
        OriginRead {
            before: OriginSnapshot::new(xmax, xmax, in_progress.to_vec()),
            after: Lsn::from_raw(after),
        }
    }

    #[test]
    fn test_verify_waits_for_the_stream_to_reach_origin_position() {
        let state_view = state_view();
        commit_apply(&state_view, TABLE, 700, 100);
        let stamp = stamp(&state_view);
        let origin = origin(701, &[], 150);
        assert_eq!(stamp.verify(&state_view, &origin), ReadVerdict::Unsettled);
        state_view.settled_lsn.store(150, Ordering::Relaxed);
        assert_eq!(stamp.verify(&state_view, &origin), ReadVerdict::Same);
    }

    /// A change applied to the query's relation after the stamp may be one
    /// origin's portal sees and the stored rows lack.
    #[test]
    fn test_verify_fails_on_a_change_to_a_stamped_relation() {
        let state_view = state_view();
        commit_apply(&state_view, TABLE, 700, 100);
        let stamp = stamp(&state_view);
        commit_apply(&state_view, TABLE, 701, 120);
        assert_eq!(
            stamp.verify(&state_view, &origin(702, &[], 120)),
            ReadVerdict::Differs
        );
    }

    #[test]
    fn test_verify_ignores_a_change_to_another_relation() {
        let state_view = state_view();
        commit_apply(&state_view, TABLE, 700, 100);
        let stamp = stamp(&state_view);
        commit_apply(&state_view, OTHER, 701, 120);
        // Origin's snapshot does not see the later commit either way.
        assert_eq!(
            stamp.verify(&state_view, &origin(701, &[], 120)),
            ReadVerdict::Same
        );
        assert_eq!(
            stamp.verify(&state_view, &origin(702, &[701], 120)),
            ReadVerdict::Same
        );
    }

    /// A commit the cache had applied when the serve read, which origin's
    /// snapshot still lists as in progress, is in the stored rows and not
    /// in origin's portal.
    #[test]
    fn test_verify_fails_on_a_commit_origin_snapshot_does_not_see() {
        let state_view = state_view();
        commit_apply(&state_view, TABLE, 700, 100);
        let stamp = stamp(&state_view);
        assert_eq!(
            stamp.verify(&state_view, &origin(701, &[700], 100)),
            ReadVerdict::Differs
        );
        assert_eq!(
            stamp.verify(&state_view, &origin(700, &[], 100)),
            ReadVerdict::Differs,
            "an xid at or past the snapshot's xmax"
        );
        // A transaction still running, of which nothing was delivered.
        assert_eq!(
            stamp.verify(&state_view, &origin(701, &[650], 100)),
            ReadVerdict::Same
        );
    }

    #[test]
    fn test_take_refuses_while_a_change_is_being_applied() {
        let state_view = state_view();
        let slot = SlotKey::Relation(Oid::from_raw(TABLE));
        state_view.memo.slot_dirty_begin(slot);
        assert!(ReadStamp::take(&state_view, &[Oid::from_raw(TABLE)]).is_none());
        assert!(ReadStamp::take(&state_view, &[Oid::from_raw(OTHER)]).is_some());
        state_view.memo.slot_dirty_end(slot);
        assert!(ReadStamp::take(&state_view, &[Oid::from_raw(TABLE)]).is_some());
    }
}
