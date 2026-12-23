//! Keepalives a reader of the settled watermark asks origin's sender for,
//! and the answers the writer has handled (ADR-077).
//!
//! The watermark only moves when the stream delivers something. A reader
//! that finds origin ahead of it cannot tell WAL the sender has yet to
//! report from WAL origin has yet to flush; the sender's answer to a
//! requested keepalive tells them apart. A reader takes a ticket, nudges
//! the stream, and waits until an answer to a request sent no earlier than
//! its ticket has gone through the writer: every change the sender had
//! delivered by then is applied, and the watermark is where the sender
//! stood.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::sync::Notify;
use tokio::sync::futures::Notified;

#[derive(Debug, Default)]
pub(crate) struct KeepaliveExchange {
    /// Tickets taken.
    requested: AtomicU64,
    /// The highest ticket a keepalive the writer handled answers.
    answered: AtomicU64,
    /// The stream's thread has exited: no answer comes.
    closed: AtomicBool,
    wake: Notify,
}

impl KeepaliveExchange {
    /// Take a ticket: an answer to it is one the sender gives from now on.
    pub(crate) fn request(&self) -> u64 {
        self.requested.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// The last ticket taken: what a request the stream sends now answers.
    pub(crate) fn requested(&self) -> u64 {
        self.requested.load(Ordering::Relaxed)
    }

    /// The writer handled a keepalive that answers tickets up to `ticket`.
    pub(crate) fn answer(&self, ticket: u64) {
        self.answered.fetch_max(ticket, Ordering::Relaxed);
        self.wake.notify_waiters();
    }

    pub(crate) fn answered(&self) -> u64 {
        self.answered.load(Ordering::Relaxed)
    }

    /// Wake every waiter to look again: the stream dropped.
    pub(crate) fn wake(&self) {
        self.wake.notify_waiters();
    }

    /// The stream's thread exited: wake every waiter, for good.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
        self.wake.notify_waiters();
    }

    pub(crate) fn closed(&self) -> bool {
        self.closed.load(Ordering::Relaxed)
    }

    /// Resolves at the next answer or wake.
    pub(crate) fn woken(&self) -> Notified<'_> {
        self.wake.notified()
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::task::Poll;

    use futures_util::poll;

    use super::*;

    #[test]
    fn test_an_answer_covers_the_tickets_taken_before_its_request() {
        let exchange = KeepaliveExchange::default();
        let first = exchange.request();
        let second = exchange.request();
        assert!(first < second);
        assert_eq!(exchange.requested(), second);
        exchange.answer(first);
        assert!(exchange.answered() >= first);
        assert!(exchange.answered() < second);
        exchange.answer(second);
        exchange.answer(first);
        assert_eq!(exchange.answered(), second, "answers never go back");
    }

    #[tokio::test]
    async fn test_an_answer_wakes_a_waiter_armed_before_it() {
        let exchange = KeepaliveExchange::default();
        let mut woken = pin!(exchange.woken());
        woken.as_mut().enable();
        assert!(matches!(poll!(woken.as_mut()), Poll::Pending));
        exchange.answer(exchange.request());
        assert!(matches!(poll!(woken.as_mut()), Poll::Ready(())));
    }
}
