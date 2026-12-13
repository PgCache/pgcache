//! The client's extended-protocol frames between two flush points.
//!
//! Origin owes nothing until a Flush or a Sync, so the proxy does not decide
//! anything either until the client reaches one: frames accumulate here as
//! they arrive, and the whole unit is read and planned at its end.

use smallvec::SmallVec;
use tokio_util::bytes::Bytes;

use super::ConnectionState;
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

impl ConnectionState {
    /// Whether the unit names a statement whose Parse or Close, sent in an
    /// earlier unit, origin has not answered: which statement the name
    /// means, if any, and whether origin holds it, is not known until it
    /// does.
    pub(super) fn unit_speculative(&self) -> bool {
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
}
