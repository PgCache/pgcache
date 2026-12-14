//! Whether origin's open transaction has taken its snapshot (PGC-686).
//!
//! PostgreSQL takes a transaction's snapshot at its first optimizable
//! statement, and from then on refuses `SET TRANSACTION ISOLATION LEVEL`; at
//! REPEATABLE READ and above every later statement reads through it. A
//! `SELECT` the proxy injects ahead of the block's first query would take it
//! in the client's place, so the settings probe waits for this mark.
//!
//! The mark is set by a query of the client's own: one origin has completed,
//! read off its `CommandComplete` tag, or a cached read about to be served,
//! which on origin would have taken the snapshot at that point. Only a tag
//! that proves a snapshot counts; one the proxy does not list leaves the mark
//! alone, so what is not known holds the probe instead of risking the
//! snapshot.

/// Bytes of a backend message ahead of its body: the type and the length.
const MESSAGE_HEADER_LEN: usize = 5;

/// The open transaction's snapshot, as far as origin's replies show it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum BlockSnapshot {
    /// The client has run no query in this transaction that is known to
    /// take one.
    #[default]
    Unseen,
    /// The client has: the snapshot is, or on origin would be, its own.
    Taken,
}

impl BlockSnapshot {
    /// Fold in a `CommandComplete` message from origin.
    pub(super) fn command_complete_apply(&mut self, message: &[u8]) {
        let body = message.get(MESSAGE_HEADER_LEN..).unwrap_or_default();
        let tag = body.split(|byte| *byte == 0).next().unwrap_or_default();
        let verb = tag.split(|byte| *byte == b' ').next().unwrap_or_default();
        match verb {
            b"SELECT" | b"INSERT" | b"UPDATE" | b"DELETE" | b"MERGE" | b"COPY" => {
                *self = Self::Taken;
            }
            // ROLLBACK is also the tag of ROLLBACK TO SAVEPOINT, which keeps
            // the snapshot: clearing there only holds the probe longer.
            b"BEGIN" | b"COMMIT" | b"ROLLBACK" => *self = Self::Unseen,
            _ if tag == b"START TRANSACTION" || tag == b"PREPARE TRANSACTION" => {
                *self = Self::Unseen;
            }
            _ => {}
        }
    }

    /// A cached read of the client's is about to be answered in the block.
    pub(super) fn client_read_apply(&mut self) {
        *self = Self::Taken;
    }

    /// The transaction ended: origin reported the connection idle.
    pub(super) fn clear(&mut self) {
        *self = Self::Unseen;
    }

    pub(super) fn taken(self) -> bool {
        self == Self::Taken
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command_complete(tag: &str) -> Vec<u8> {
        let mut message = vec![b'C'];
        let len = u32::try_from(tag.len() + 5).expect("tag length fits a frame");
        message.extend_from_slice(&len.to_be_bytes());
        message.extend_from_slice(tag.as_bytes());
        message.push(0);
        message
    }

    fn after(tags: &[&str]) -> BlockSnapshot {
        let mut snapshot = BlockSnapshot::default();
        for tag in tags {
            snapshot.command_complete_apply(&command_complete(tag));
        }
        snapshot
    }

    #[test]
    fn test_statement_that_reads_or_writes_rows_takes_the_snapshot() {
        for tag in [
            "SELECT 1",
            "INSERT 0 1",
            "UPDATE 0",
            "DELETE 3",
            "MERGE 2",
            "COPY 5",
        ] {
            assert_eq!(after(&["BEGIN", tag]), BlockSnapshot::Taken, "{tag}");
        }
    }

    #[test]
    fn test_statement_not_listed_leaves_the_mark_as_it_is() {
        for tag in [
            "SET",
            "RESET",
            "SHOW",
            "SAVEPOINT",
            "RELEASE",
            "LOCK TABLE",
            "PREPARE",
            "EXPLAIN",
            "CALL",
            "FETCH 1",
            "SELECTED",
            "",
        ] {
            assert_eq!(after(&[tag]), BlockSnapshot::Unseen, "{tag}");
            assert_eq!(after(&["SELECT 1", tag]), BlockSnapshot::Taken, "{tag}");
        }
    }

    #[test]
    fn test_transaction_boundary_clears_the_mark() {
        for tag in [
            "BEGIN",
            "START TRANSACTION",
            "COMMIT",
            "ROLLBACK",
            "PREPARE TRANSACTION",
        ] {
            assert_eq!(after(&["SELECT 1", tag]), BlockSnapshot::Unseen, "{tag}");
        }
        assert_eq!(
            after(&["SELECT 1", "COMMIT", "BEGIN", "UPDATE 1"]),
            BlockSnapshot::Taken
        );
    }

    #[test]
    fn test_cached_read_of_the_client_sets_the_mark_until_the_next_boundary() {
        let mut snapshot = after(&["BEGIN"]);
        snapshot.client_read_apply();
        assert_eq!(snapshot, BlockSnapshot::Taken);
        snapshot.command_complete_apply(&command_complete("COMMIT"));
        assert_eq!(snapshot, BlockSnapshot::Unseen);
    }

    #[test]
    fn test_message_cut_short_changes_nothing() {
        let mut snapshot = BlockSnapshot::Taken;
        snapshot.command_complete_apply(b"C");
        assert_eq!(snapshot, BlockSnapshot::Taken);
    }
}
