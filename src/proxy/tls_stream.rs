//! Generic TLS stream types for both client and origin connections.
//!
//! This module provides stream abstractions that support:
//! - Borrowed splits with `.writable()` for select loops
//! - TLS encryption/decryption via rustls
//!
//! The key insight is that `.writable()` checks TCP-level writability, which
//! works the same for both plain and TLS connections - it's about the underlying
//! socket being ready to accept data.

mod read;
mod write;

use std::borrow::BorrowMut;
use std::io;
use std::ops::DerefMut;
use std::sync::Arc;

use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf, ReadHalf, WriteHalf};

use crate::tls::SharedTlsState;
use read::{StagedCiphertext, TlsRead, TlsReader};
use write::{TlsWrite, TlsWriter};

/// Trait abstracting over rustls ServerConnection and ClientConnection.
///
/// Both connection types provide the same operations for TLS I/O, but don't
/// share a common trait in rustls. This trait allows generic code to work
/// with either connection type.
pub trait TlsConnectionOps: Send + 'static {
    /// Read decrypted plaintext from the TLS connection.
    fn reader_read(&mut self, buf: &mut [u8]) -> io::Result<usize>;

    /// Write plaintext to be encrypted by the TLS connection.
    fn writer_write_all(&mut self, buf: &[u8]) -> io::Result<()>;

    /// Read ciphertext from an external source into the TLS engine.
    fn read_tls<R: std::io::Read>(&mut self, rd: &mut R) -> io::Result<usize>;

    /// Write ciphertext from the TLS engine to an external sink.
    fn write_tls<W: std::io::Write>(&mut self, wr: &mut W) -> io::Result<usize>;

    /// Process received ciphertext into plaintext.
    fn process_new_packets(&mut self) -> Result<(), rustls::Error>;

    /// Queue a TLS close_notify alert.
    fn send_close_notify(&mut self);
}

/// Both rustls connection types deref to the same `ConnectionCommon`, so every
/// method body is identical; only the impl header differs.
macro_rules! tls_connection_ops_impl {
    ($conn:ty) => {
        impl TlsConnectionOps for $conn {
            fn reader_read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                std::io::Read::read(&mut self.reader(), buf)
            }

            fn writer_write_all(&mut self, buf: &[u8]) -> io::Result<()> {
                std::io::Write::write_all(&mut self.writer(), buf)
            }

            fn read_tls<R: std::io::Read>(&mut self, rd: &mut R) -> io::Result<usize> {
                self.deref_mut().read_tls(rd)
            }

            fn write_tls<W: std::io::Write>(&mut self, wr: &mut W) -> io::Result<usize> {
                self.deref_mut().write_tls(wr)
            }

            fn process_new_packets(&mut self) -> Result<(), rustls::Error> {
                self.deref_mut().process_new_packets().map(drop)
            }

            fn send_close_notify(&mut self) {
                self.deref_mut().send_close_notify();
            }
        }
    };
}

tls_connection_ops_impl!(rustls::ServerConnection);
tls_connection_ops_impl!(rustls::ClientConnection);

/// Generic stream supporting both plain TCP and TLS-encrypted connections.
///
/// For TLS connections, the TCP stream and TLS state are stored separately
/// to allow borrowed splits where both halves can access the TLS state.
pub(super) struct TlsStream<T: TlsConnectionOps> {
    tcp: TcpStream,
    /// The TLS side of an encrypted connection; `None` for plain TCP.
    tls: Option<(SharedTlsState<T>, StagedCiphertext)>,
}

impl<T: TlsConnectionOps> TlsStream<T> {
    /// Create a plain TCP stream.
    pub(super) fn plain(tcp: TcpStream) -> Self {
        Self { tcp, tls: None }
    }

    /// Create a TLS stream with existing TLS state.
    pub(super) fn tls(tcp: TcpStream, tls_state: SharedTlsState<T>) -> Self {
        Self {
            tcp,
            tls: Some((tls_state, StagedCiphertext::default())),
        }
    }

    /// Split into borrowed read and write halves.
    ///
    /// The write half has `.writable()` which delegates to the underlying TCP stream.
    /// Both halves share the TLS state for encrypted connections.
    pub(super) fn split(&mut self) -> (TlsReadHalf<'_, T>, TlsWriteHalf<'_, T>) {
        let tls = self
            .tls
            .as_mut()
            .map(|(tls_state, staged)| (Arc::clone(tls_state), staged));
        let (read, write) = self.tcp.split();
        halves(read, write, tls)
    }

    /// Consume the stream into **owned** read and write halves that share one
    /// reactor registration. Unlike [`Self::split`], the halves are `'static`
    /// and `Send`, so the write half can be moved to another task (e.g. leased
    /// to the cache worker). Both halves share the TLS state.
    pub(super) fn into_split(self) -> (OwnedTlsReadHalf<T>, OwnedTlsWriteHalf<T>) {
        let (read, write) = self.tcp.into_split();
        halves(read, write, self.tls)
    }
}

/// Borrowed read half (from [`TlsStream::split`]).
pub(super) type TlsReadHalf<'a, T> = TlsRead<ReadHalf<'a>, T, &'a mut StagedCiphertext>;

/// Owned read half (from [`TlsStream::into_split`]). It borrows nothing, so it
/// can outlive the original stream value and be stored in a `FramedRead`.
pub(super) type OwnedTlsReadHalf<T> = TlsRead<OwnedReadHalf, T, StagedCiphertext>;

/// Borrowed write half (from [`TlsStream::split`]).
pub(super) type TlsWriteHalf<'a, T> = TlsWrite<WriteHalf<'a>, T>;

/// Owned write half (from [`TlsStream::into_split`]). It borrows nothing, so it
/// can be moved to another task (leased to the cache worker). This is the
/// concrete type behind `ClientSocket`.
pub(super) type OwnedTlsWriteHalf<T> = TlsWrite<OwnedWriteHalf, T>;

/// Wrap a split TCP stream's halves, sharing the TLS state between them when
/// the connection is encrypted. The stream's staged ciphertext goes with the
/// read half, lent to a borrowed one and moved into an owned one, so a split
/// never starts with an empty stage while bytes are still staged.
fn halves<R, W, T: TlsConnectionOps, S: BorrowMut<StagedCiphertext>>(
    read: R,
    write: W,
    tls: Option<(SharedTlsState<T>, S)>,
) -> (TlsRead<R, T, S>, TlsWrite<W, T>) {
    match tls {
        None => (TlsRead::Plain(read), TlsWrite::Plain(write)),
        Some((tls_state, staged)) => (
            TlsRead::Tls {
                tcp: read,
                reader: TlsReader::new(Arc::clone(&tls_state), staged),
            },
            TlsWrite::Tls {
                tcp: write,
                writer: TlsWriter::new(tls_state),
            },
        ),
    }
}
