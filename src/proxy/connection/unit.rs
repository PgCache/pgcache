//! The client's extended-protocol frames between two flush points.
//!
//! Origin owes nothing until a Flush or a Sync, so the proxy does not decide
//! anything either until the client reaches one: frames accumulate here as
//! they arrive, and the whole unit is read and planned at its end.

use smallvec::SmallVec;
use tokio_util::bytes::Bytes;

use super::ConnectionState;
use super::session::Portal;
use crate::pg::protocol::frontend::PgFrontendMessage;

/// The frames gathered since the client's last flush point, in arrival order.
#[derive(Default)]
pub(super) struct Unit {
    pub(super) frames: SmallVec<[Bytes; 6]>,
}

/// What ends a unit.
pub(super) enum UnitEnd {
    Sync(Bytes),
    Flush(Bytes),
    /// A simple Query, which also ends the group the frames belong to.
    Query(PgFrontendMessage),
}

/// How a frame refers to a statement name.
enum NameUse<'a> {
    /// A Parse: frames behind it mean the statement it proposes.
    Proposes(&'a str),
    /// A Bind or a statement Describe.
    Uses(&'a str),
}

fn cstring(bytes: &[u8]) -> Option<(&str, &[u8])> {
    let end = bytes.iter().position(|byte| *byte == 0)?;
    let (text, rest) = bytes.split_at(end);
    Some((std::str::from_utf8(text).ok()?, rest.get(1..)?))
}

/// The statement name `frame` proposes or uses, if it has one to read.
fn frame_name_use(frame: &[u8]) -> Option<NameUse<'_>> {
    let (tag, rest) = frame.split_first()?;
    let body = rest.get(4..)?;
    match tag {
        b'P' => Some(NameUse::Proposes(cstring(body)?.0)),
        b'B' => {
            let (_portal, rest) = cstring(body)?;
            Some(NameUse::Uses(cstring(rest)?.0))
        }
        b'D' => match body.split_first()? {
            (b'S', name) => Some(NameUse::Uses(cstring(name)?.0)),
            _ => None,
        },
        _ => None,
    }
}

/// How a frame refers to a portal name.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PortalUse<'a> {
    Binds(&'a str),
    Closes(&'a str),
    /// A portal Describe or an Execute.
    Uses(&'a str),
}

/// The portal name `frame` binds, closes or uses, if it has one to read.
pub(super) fn frame_portal_use(frame: &[u8]) -> Option<PortalUse<'_>> {
    let (tag, rest) = frame.split_first()?;
    let body = rest.get(4..)?;
    match tag {
        b'B' => Some(PortalUse::Binds(cstring(body)?.0)),
        b'E' => Some(PortalUse::Uses(cstring(body)?.0)),
        b'D' => match body.split_first()? {
            (b'P', name) => Some(PortalUse::Uses(cstring(name)?.0)),
            _ => None,
        },
        b'C' => match body.split_first()? {
            (b'P', name) => Some(PortalUse::Closes(cstring(name)?.0)),
            _ => None,
        },
        _ => None,
    }
}

/// Whether reading `frames` brings a portal onto origin, `local` saying
/// which names the cache ran. Behind the frames' own Bind or Close a name
/// means what that left.
fn frames_portal_bring<'a>(
    frames: impl IntoIterator<Item = &'a [u8]>,
    local: impl Fn(&str) -> bool,
) -> bool {
    let mut settled: SmallVec<[&str; 2]> = SmallVec::new();
    for frame in frames {
        let (name, brings) = match frame_portal_use(frame) {
            // Origin refuses a Bind of a named portal that exists, so one
            // the cache ran goes there first. The unnamed one is replaced.
            Some(PortalUse::Binds(name)) => (name, !name.is_empty()),
            Some(PortalUse::Uses(name)) => (name, true),
            Some(PortalUse::Closes(name)) => (name, false),
            None => continue,
        };
        if settled.contains(&name) {
            continue;
        }
        if brings && local(name) {
            return true;
        }
        settled.push(name);
    }
    false
}

/// Where `frames` first use a portal the cache stored, `stored` saying
/// which frames on which names the stored rows answer. Behind the frames'
/// own Bind or Close a name means what that left.
pub(super) fn frames_stored_use<'a>(
    frames: impl IntoIterator<Item = &'a [u8]>,
    stored: impl Fn(&str, &[u8]) -> bool,
) -> Option<usize> {
    let mut settled: SmallVec<[&str; 2]> = SmallVec::new();
    for (at, frame) in frames.into_iter().enumerate() {
        match frame_portal_use(frame) {
            Some(PortalUse::Uses(name)) if !settled.contains(&name) && stored(name, frame) => {
                return Some(at);
            }
            Some(PortalUse::Binds(name) | PortalUse::Closes(name)) => settled.push(name),
            Some(PortalUse::Uses(_)) | None => {}
        }
    }
    None
}

impl ConnectionState {
    /// Whether what the unit names is origin's to settle: a statement whose
    /// Parse or Close is unanswered, a portal the proxy answers for, which
    /// a reply still on its way may show origin's transaction dropped, or
    /// any portal while the probes around a Bind are unanswered.
    pub(super) fn unit_speculative(&self) -> bool {
        self.portal_probe.is_some() || self.unit_statement_in_flight() || self.unit_portal_local()
    }

    /// Whether the unit uses a portal the cache ran: it would be brought
    /// onto origin, where it lives only if the transaction it was bound in
    /// is still open when the unit's frames arrive.
    fn unit_portal_local(&self) -> bool {
        self.session.portal_local_any()
            && frames_portal_bring(
                self.extended.unit.frames.iter().map(|frame| &frame[..]),
                |name| {
                    self.session
                        .portal(name)
                        .is_some_and(Portal::proxy_answered)
                },
            )
    }

    /// Whether the unit names a statement whose Parse or Close, sent in an
    /// earlier unit, origin has not answered: which statement the name
    /// means, if any, and whether origin holds it, is not known until it
    /// does.
    fn unit_statement_in_flight(&self) -> bool {
        if !self.session.names_in_flight() {
            return false;
        }
        let mut proposed: SmallVec<[&str; 2]> = SmallVec::new();
        for frame in &self.extended.unit.frames {
            let name = match frame_name_use(frame) {
                Some(NameUse::Proposes(name)) => {
                    proposed.push(name);
                    name
                }
                // Behind the unit's own Parse the name means that statement.
                Some(NameUse::Uses(name)) if !proposed.contains(&name) => name,
                Some(NameUse::Uses(_)) | None => continue,
            };
            if self.session.name_in_flight(name) {
                return true;
            }
        }
        false
    }

    /// Read the unit's frames in order against the session: statements
    /// proposed, portals bound, each Execute sealed with what it needs to be
    /// served or forwarded.
    pub(super) fn unit_walk(&mut self) {
        let frames = std::mem::take(&mut self.extended.unit.frames);
        for frame in frames {
            match frame.first() {
                Some(b'P') => self.parse_frame_handle(frame),
                Some(b'B') => self.bind_frame_handle(frame),
                Some(b'D') => self.describe_frame_handle(frame),
                Some(b'E') => self.execute_frame_handle(frame),
                Some(b'C') => self.close_frame_handle(frame),
                _ => self.unreadable_frame_forward(frame),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let len = u32::try_from(body.len() + 4).expect("frame length fits");
        let mut frame = vec![tag];
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(body);
        frame
    }

    #[test]
    fn test_frame_name_use_reads_each_frame_kind() {
        let parse = frame(b'P', b"s1\0select 1\0\0\0");
        assert!(matches!(
            frame_name_use(&parse),
            Some(NameUse::Proposes("s1"))
        ));
        let bind = frame(b'B', b"p1\0s2\0\0\0\0\0\0\0");
        assert!(matches!(frame_name_use(&bind), Some(NameUse::Uses("s2"))));
        let describe = frame(b'D', b"S\0");
        assert!(matches!(frame_name_use(&describe), Some(NameUse::Uses(""))));
        let describe_portal = frame(b'D', b"Pp1\0");
        assert!(frame_name_use(&describe_portal).is_none());
        let execute = frame(b'E', b"\0\0\0\0\0");
        assert!(frame_name_use(&execute).is_none());
        // A frame cut short names nothing.
        assert!(frame_name_use(b"B\0\0\0\x08p1").is_none());
    }

    #[test]
    fn test_frame_portal_use_reads_each_frame_kind() {
        let bind = frame(b'B', b"p1\0s2\0\0\0\0\0\0\0");
        assert_eq!(frame_portal_use(&bind), Some(PortalUse::Binds("p1")));
        let execute = frame(b'E', b"p1\0\0\0\0\0");
        assert_eq!(frame_portal_use(&execute), Some(PortalUse::Uses("p1")));
        let execute_unnamed = frame(b'E', b"\0\0\0\0\0");
        assert_eq!(
            frame_portal_use(&execute_unnamed),
            Some(PortalUse::Uses(""))
        );
        let describe_portal = frame(b'D', b"Pp1\0");
        assert_eq!(
            frame_portal_use(&describe_portal),
            Some(PortalUse::Uses("p1"))
        );
        let close_portal = frame(b'C', b"Pp1\0");
        assert_eq!(
            frame_portal_use(&close_portal),
            Some(PortalUse::Closes("p1"))
        );
        // A statement's Describe, Close and Parse name no portal.
        assert!(frame_portal_use(&frame(b'D', b"Ss1\0")).is_none());
        assert!(frame_portal_use(&frame(b'C', b"Ss1\0")).is_none());
        assert!(frame_portal_use(&frame(b'P', b"s1\0select 1\0\0\0")).is_none());
        // A frame cut short names nothing.
        assert!(frame_portal_use(b"E\0\0\0\x08p1").is_none());
    }

    fn brings(frames: &[Vec<u8>], local: &[&str]) -> bool {
        frames_portal_bring(frames.iter().map(Vec::as_slice), |name| {
            local.contains(&name)
        })
    }

    #[test]
    fn test_frames_stored_use_finds_the_first_use_of_a_stored_portal() {
        let named = |tag: u8, kind: &[u8], portal: &str| {
            let mut body = kind.to_vec();
            body.extend_from_slice(portal.as_bytes());
            body.extend_from_slice(b"\0\0\0\0\0");
            frame(tag, &body)
        };
        let bind = |portal: &str| {
            let mut body = portal.as_bytes().to_vec();
            body.extend_from_slice(b"\0s1\0\0\0\0\0\0\0");
            frame(b'B', &body)
        };
        let parse = frame(b'P', b"s1\0select 1\0\0\0");
        let stored_use = |frames: &[Vec<u8>]| {
            frames_stored_use(frames.iter().map(Vec::as_slice), |name, _| name == "p1")
        };

        assert_eq!(stored_use(&[named(b'E', b"", "p1")]), Some(0));
        assert_eq!(stored_use(&[parse, named(b'D', b"P", "p1")]), Some(1));
        assert_eq!(stored_use(&[named(b'E', b"", "p2")]), None);
        // Behind its own Bind or Close the name is another portal.
        assert_eq!(stored_use(&[bind("p1"), named(b'E', b"", "p1")]), None);
        assert_eq!(
            stored_use(&[named(b'C', b"P", "p1"), named(b'E', b"", "p1")]),
            None
        );
    }

    #[test]
    fn test_unit_brings_a_portal_the_cache_ran_that_it_uses() {
        let bind = |portal: &str| {
            let mut body = portal.as_bytes().to_vec();
            body.extend_from_slice(b"\0s1\0\0\0\0\0\0\0");
            frame(b'B', &body)
        };
        let named = |tag: u8, kind: &[u8], portal: &str| {
            let mut body = kind.to_vec();
            body.extend_from_slice(portal.as_bytes());
            body.extend_from_slice(b"\0\0\0\0\0");
            frame(tag, &body)
        };
        let execute = |portal: &str| named(b'E', b"", portal);
        let describe = |portal: &str| named(b'D', b"P", portal);
        let close = |portal: &str| named(b'C', b"P", portal);

        assert!(brings(&[execute("p1")], &["p1"]));
        assert!(brings(&[describe("p1")], &["p1"]));
        assert!(brings(&[execute("")], &[""]));
        // Origin refuses the Bind unless the portal is there to be found.
        assert!(brings(&[bind("p1"), execute("p1")], &["p1"]));

        // A portal origin holds, or one the session does not, is origin's.
        assert!(!brings(&[execute("p1")], &["p2"]));
        // The unnamed portal is replaced by a Bind, and a closed one is gone.
        assert!(!brings(&[bind(""), execute("")], &[""]));
        assert!(!brings(&[close("p1"), bind("p1"), execute("p1")], &["p1"]));
        assert!(!brings(&[close("p1")], &["p1"]));
        // Another portal's Bind settles nothing for this one.
        assert!(brings(&[bind(""), execute(""), execute("p1")], &["p1"]));
    }
}
