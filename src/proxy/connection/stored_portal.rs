//! Frames on portals whose results the cache stored (ADR-076).
//!
//! Origin never held such a portal, so its Executes and Describes are the
//! proxy's to answer, in the client's order: those at the head of a unit
//! once origin owes nothing, from the stored record and the snapshot. A
//! unit that reaches one behind frames for origin is split there: the
//! frames ahead go to origin ending in a Flush of the proxy's own, and the
//! rest waits for their replies, so an error among them skips the stored
//! portal's frames as origin would skip them.

use smallvec::SmallVec;
use tokio_util::bytes::{Bytes, BytesMut};
use tracing::trace;

use super::ConnectionState;
use super::cache_batch::CacheSlot;
use super::extended_buffer::{FLUSH_MESSAGE, OriginFrames};
use super::unit::{PortalUse, UnitEnd, frame_portal_use, frames_stored_use};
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
            if self.transaction_status == TransactionStatus::Failed
                || !self.session.portal_stored_any()
            {
                return StoredPlan::Plan(end);
            }
            let at = frames_stored_use(
                self.extended.unit.frames.iter().map(|frame| &frame[..]),
                |name| self.session.portal_stored(name).is_some(),
            );
            match at {
                None => return StoredPlan::Plan(end),
                Some(0) => match self.stored_run_answer(end) {
                    Some(rest_end) => end = rest_end,
                    None => return StoredPlan::Taken,
                },
                Some(at) => {
                    self.unit_stored_split(at, end);
                    return StoredPlan::Taken;
                }
            }
        }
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
        let run = frames
            .iter()
            .take_while(|frame| self.stored_frame_named(frame).is_some())
            .count();
        let rest: SmallVec<[Bytes; 6]> = frames.drain(run..).collect();
        let mut parts = Vec::with_capacity(run);
        for frame in &frames {
            if let Some(part) = self.stored_frame_answer(frame) {
                parts.push(part);
            }
        }
        trace!("net: {run} frames on stored portals answered from the cache");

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
            self.egress.cache_push(CacheSlot::Page(parts));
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
