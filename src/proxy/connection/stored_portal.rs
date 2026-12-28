//! Frames on portals whose results the cache stored (ADR-076).
//!
//! Origin never held such a portal, so its Executes and Describes are the
//! proxy's to answer, in the client's order: those at the head of a unit
//! once origin owes nothing, from the stored record and the snapshot. A
//! unit that reaches one behind frames for origin is split there: the
//! frames ahead go to origin ending in a Flush of the proxy's own, and the
//! rest waits for their replies, so an error among them skips the stored
//! portal's frames as origin would skip them.
//!
//! A portal whose first rows the cache stored is origin's too (ADR-077).
//! The stored rows answer its Executes that end within them, the first
//! only once the rows are known to be origin's; any other Execute, and its
//! Close, go to origin, which first skips the rows the client has.

use ecow::EcoString;
use smallvec::SmallVec;
use tokio_util::bytes::{Bytes, BytesMut};
use tracing::trace;

use super::ConnectionState;
use super::cache_batch::{CacheSlot, PageOrigin, PageSlot};
use super::extended_buffer::{FLUSH_MESSAGE, OriginFrames};
use super::unit::{PortalUse, UnitEnd, frame_portal_use, frames_stored_use};
use crate::cache::PageProof;
use crate::cache::portal_snapshot::{PagePart, PageRows};
use crate::pg::protocol::backend::TransactionStatus;
use crate::pg::protocol::encode::{
    CLOSE_COMPLETE_MSG, PORTAL_SUSPENDED_MSG, command_complete_tag_encode,
};
use crate::pg::protocol::extended::parse_execute_message;
use crate::proxy::ProxyMode;

/// What the proxy does with the rest of a unit after its frames on stored
/// portals.
pub(super) enum StoredPlan {
    /// Plan the unit as any other.
    Plan(UnitEnd),
    /// The unit is answered, or held until what is ahead of it is.
    Taken,
}

/// The frames at a unit's head that stored rows answer.
#[derive(Default)]
struct StoredRun {
    /// How many frames.
    len: usize,
    parts: Vec<PagePart>,
    /// The one portal the frames name, when origin holds it too and rows
    /// are to be read: how far the client had read it, and what tells
    /// whether its rows are origin's, for its first page.
    origin: Option<(EcoString, u64, Option<PageProof>)>,
}

/// The CommandComplete of a read that returned `rows` rows.
fn select_complete(rows: u64) -> Bytes {
    let mut frame = BytesMut::new();
    // A tag this short always encodes.
    let _ = command_complete_tag_encode(&format!("SELECT {rows}"), &mut frame);
    frame.freeze()
}

impl ConnectionState {
    /// Answer the unit's frames on stored portals that the proxy must answer
    /// first. In a failed block they go to origin like any portal only the
    /// proxy holds, and origin refuses them.
    pub(super) fn unit_stored_plan(&mut self, mut end: UnitEnd) -> StoredPlan {
        loop {
            let Some(at) = self.unit_stored_use() else {
                return StoredPlan::Plan(end);
            };
            if at > 0 {
                self.unit_stored_split(at, end);
                return StoredPlan::Taken;
            }
            match self.stored_run_answer(end) {
                Some(rest_end) => end = rest_end,
                None => return StoredPlan::Taken,
            }
        }
    }

    /// Where the unit's first frame on a stored portal that the proxy
    /// answers sits. None in a failed block: origin refuses the frames.
    fn unit_stored_use(&self) -> Option<usize> {
        let answers = self.transaction_status != TransactionStatus::Failed
            && self.session.portal_stored_any();
        if !answers {
            return None;
        }
        frames_stored_use(
            self.extended.unit.frames.iter().map(|frame| &frame[..]),
            |name, frame| self.stored_frame_answerable(name, frame),
        )
    }

    /// Send the frames ahead of the first one on a stored portal to origin
    /// with a Flush of the proxy's own, and hold the rest until origin has
    /// answered them.
    fn unit_stored_split(&mut self, at: usize, end: UnitEnd) {
        trace!("net: unit split ahead of a stored portal's frame");
        let rest: SmallVec<[Bytes; 6]> = self.extended.unit.frames.drain(at..).collect();
        self.unit_walk();
        self.unit_flush(Bytes::from_static(&FLUSH_MESSAGE));
        self.extended.unit.frames = rest;
        self.extended.held = Some(end);
        self.proxy_mode = ProxyMode::OriginSettle;
    }

    /// Answer the run of Executes, Describes and Closes of stored portals
    /// at the unit's head. Returns the unit's end when the rest is to be
    /// planned now; `None` when the unit is done, or held until the pages
    /// are sent.
    fn stored_run_answer(&mut self, end: UnitEnd) -> Option<UnitEnd> {
        self.deferred_close_completes_flush();
        let mut frames = std::mem::take(&mut self.extended.unit.frames);
        let StoredRun { len, parts, origin } = self.stored_run_build(&frames);
        let rest: SmallVec<[Bytes; 6]> = frames.drain(len..).collect();
        trace!("net: {len} frames on stored portals answered from the cache");

        if let Some((portal, position, proof)) = origin {
            // Origin answers the run if the page is not read, so the
            // unit's end waits for the page.
            self.egress.cache_push(CacheSlot::Page(PageSlot {
                parts,
                origin: Some(Box::new(PageOrigin {
                    portal,
                    position,
                    frames,
                    proof,
                })),
            }));
            self.proxy_mode = ProxyMode::OriginDrain;
            self.extended.unit.frames = rest;
            self.extended.held = Some(end);
            return None;
        }

        match end {
            UnitEnd::Sync(sync) if rest.is_empty() => {
                self.stored_parts_push(parts);
                if self.local_ready_possible() {
                    self.local_ready_push();
                } else {
                    // Origin holds the group open: its ReadyForQuery ends it.
                    self.origin_frames_write(OriginFrames::client(sync), None);
                }
                None
            }
            UnitEnd::Flush(_) if rest.is_empty() => {
                self.stored_parts_push(parts);
                None
            }
            end @ (UnitEnd::Sync(_) | UnitEnd::Flush(_) | UnitEnd::Query(_)) => {
                let pages = self.stored_parts_push(parts);
                self.extended.unit.frames = rest;
                if pages {
                    self.extended.held = Some(end);
                    return None;
                }
                Some(end)
            }
        }
    }

    /// Answer the frames at the head of `frames` that stored rows answer.
    /// The first page of a portal origin holds too is a run of that
    /// portal's frames alone, ended by the page's Execute.
    fn stored_run_build(&mut self, frames: &[Bytes]) -> StoredRun {
        let mut run = StoredRun::default();
        // The portal the run's frames name while they name one alone, and
        // how far the client had read it.
        let mut sole: Option<(&str, u64)> = None;
        let mut proof = None;
        for frame in frames {
            let Some((name, position)) = self.stored_frame_position(frame) else {
                break;
            };
            let same = sole.is_some_and(|(portal, _)| portal == name);
            let first = self.stored_first_page_proof(name, frame);
            let other_first_page = first.is_some() && run.len > 0 && !same;
            if other_first_page {
                break;
            }
            sole = match run.len {
                0 => Some((name, position)),
                _ => sole.filter(|_| same),
            };
            run.parts.extend(self.stored_frame_answer(frame));
            run.len += 1;
            if first.is_some() {
                proof = first;
                break;
            }
        }
        run.origin = self.stored_run_origin(&run.parts, sole, proof);
        run
    }

    /// The stored portal `frame` names, when the proxy answers the frame,
    /// and how far the client has read it.
    fn stored_frame_position<'f>(&self, frame: &'f [u8]) -> Option<(&'f str, u64)> {
        let name = self
            .stored_frame_named(frame)
            .filter(|name| self.stored_frame_answerable(name, frame))?;
        Some((name, self.session.portal_stored(name)?.position))
    }

    /// The portal a run reads rows of, when its frames name that one alone
    /// and origin holds it too.
    fn stored_run_origin(
        &self,
        parts: &[PagePart],
        sole: Option<(&str, u64)>,
        proof: Option<PageProof>,
    ) -> Option<(EcoString, u64, Option<PageProof>)> {
        let pages = parts.iter().any(|part| matches!(part, PagePart::Rows(_)));
        let (name, position) = sole.filter(|_| pages)?;
        let held = self.session.portal_stored(name)?.origin.is_some();
        held.then(|| (name.into(), position, proof))
    }

    /// Whether the proxy answers `frame` on the stored portal `name`. Of a
    /// portal origin holds too it answers a Describe, and an Execute that
    /// ends within the stored rows.
    fn stored_frame_answerable(&self, name: &str, frame: &[u8]) -> bool {
        let Some(stored) = self.session.portal_stored(name) else {
            return false;
        };
        let Some(rest) = &stored.origin else {
            return true;
        };
        match frame.first() {
            Some(b'D') => true,
            Some(b'E') => {
                let max_rows = parse_execute_message(frame).map_or(0, |parsed| parsed.max_rows);
                rest.read.is_some() && stored.answers(max_rows)
            }
            _ => false,
        }
    }

    /// What tells whether the stored rows of the portal `name` are
    /// origin's, when `frame` is the first Execute of them.
    fn stored_first_page_proof(&self, name: &str, frame: &[u8]) -> Option<PageProof> {
        if frame.first() != Some(&b'E') {
            return None;
        }
        let rest = self.session.portal_stored(name)?.origin.as_ref()?;
        if rest.proven {
            return None;
        }
        Some(PageProof {
            query: rest.query,
            stamp: rest.stamp.clone(),
            read: rest.read.clone()?,
        })
    }

    /// The stored portal an Execute, a portal Describe or a portal Close
    /// names.
    fn stored_frame_named<'f>(&self, frame: &'f [u8]) -> Option<&'f str> {
        let (PortalUse::Uses(name) | PortalUse::Closes(name)) = frame_portal_use(frame)? else {
            return None;
        };
        self.session.portal_stored(name).map(|_| name)
    }

    /// The answer to an Execute, a Describe or a Close of a stored portal.
    /// An Execute's rows leave the record as it reads them; a page already
    /// queued keeps the snapshot it reads past a Close.
    fn stored_frame_answer(&mut self, frame: &[u8]) -> Option<PagePart> {
        let name = self.stored_frame_named(frame)?;
        match frame.first() {
            Some(b'D') => {
                let stored = self.session.portal_stored(name)?;
                return Some(PagePart::Bytes(stored.row_description.clone()));
            }
            Some(b'C') => {
                self.session.portal_close(name);
                return Some(PagePart::Bytes(Bytes::from_static(CLOSE_COMPLETE_MSG)));
            }
            _ => {}
        }
        let max_rows = parse_execute_message(frame).map_or(0, |parsed| parsed.max_rows);
        let (stored, result_formats) = self.session.portal_stored_mut(name)?;
        let take = stored.execute_take(max_rows);
        let end = if take.suspended {
            Bytes::from_static(PORTAL_SUSPENDED_MSG)
        } else {
            select_complete(take.count)
        };
        Some(match take.snapshot {
            Some(snapshot) => PagePart::Rows(PageRows {
                snapshot,
                after: take.after,
                count: take.count,
                result_formats: result_formats.clone(),
                end,
            }),
            None => PagePart::Bytes(end),
        })
    }

    /// Queue `parts` for the client: a page request for the cache when
    /// rows are to be read, else the proxy's own replies. Returns whether a
    /// page request was queued.
    fn stored_parts_push(&mut self, parts: Vec<PagePart>) -> bool {
        if parts.iter().any(|part| matches!(part, PagePart::Rows(_))) {
            self.egress.cache_push(CacheSlot::Page(PageSlot {
                parts,
                origin: None,
            }));
            self.proxy_mode = ProxyMode::OriginDrain;
            return true;
        }
        for part in parts {
            if let PagePart::Bytes(bytes) = part {
                self.egress.synth_push(bytes);
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_select_complete_reports_the_row_count() {
        assert_eq!(&select_complete(12)[..], b"C\0\0\0\x0eSELECT 12\0");
    }
}
