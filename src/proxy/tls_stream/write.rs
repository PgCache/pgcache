//! The write half of a [`TlsStream`](super::TlsStream): plaintext
//! encrypted once and written to TCP under backpressure.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::AsyncWrite;
use tokio::net::tcp::{OwnedWriteHalf, WriteHalf};

use super::TlsConnectionOps;
use crate::tls::SharedTlsState;

/// Ciphertext that was encrypted but not yet fully written to TCP.
///
/// When `poll_write` returns `Pending` or achieves only a partial write,
/// the already-encrypted ciphertext must be retained. Re-encrypting the same
/// plaintext would advance the TLS sequence number, causing the peer to fail
/// decryption due to an AEAD nonce mismatch.
struct PendingWrite {
    ciphertext: Vec<u8>,
    /// Number of ciphertext bytes already written to TCP.
    offset: usize,
    /// Original plaintext length, returned to the caller on completion.
    plaintext_len: usize,
}

/// A TCP write half whose writability can be awaited — the backpressure gate
/// for select loops. Both tokio write halves have it; this names it for the
/// generic [`TlsWrite`].
pub trait TcpWritable {
    fn writable(&self) -> impl Future<Output = io::Result<()>> + Send + '_;
}

impl TcpWritable for WriteHalf<'_> {
    fn writable(&self) -> impl Future<Output = io::Result<()>> + Send + '_ {
        WriteHalf::writable(self)
    }
}

impl TcpWritable for OwnedWriteHalf {
    fn writable(&self) -> impl Future<Output = io::Result<()>> + Send + '_ {
        OwnedWriteHalf::writable(self)
    }
}

/// The TLS side of a write half: the shared TLS state, and ciphertext from a
/// write the TCP socket hasn't fully taken yet.
pub struct TlsWriter<T: TlsConnectionOps> {
    tls_state: SharedTlsState<T>,
    pending: Option<PendingWrite>,
}

/// Write half of a [`TlsStream`](super::TlsStream), over a borrowed or owned TCP write half.
/// Its `.writable()` delegates to the underlying TCP stream, providing proper
/// backpressure handling in select loops.
pub enum TlsWrite<W, T: TlsConnectionOps> {
    Plain(W),
    Tls { tcp: W, writer: TlsWriter<T> },
}

impl<W: TcpWritable, T: TlsConnectionOps> TlsWrite<W, T> {
    /// Wait for the underlying TCP socket to be writable.
    ///
    /// This delegates to the TCP stream's `.writable()` method, which properly
    /// integrates with tokio's reactor for efficient backpressure handling.
    pub async fn writable(&self) -> io::Result<()> {
        match self {
            TlsWrite::Plain(tcp) | TlsWrite::Tls { tcp, .. } => tcp.writable().await,
        }
    }
}

impl<W: AsyncWrite + Unpin, T: TlsConnectionOps> AsyncWrite for TlsWrite<W, T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            TlsWrite::Plain(tcp) => Pin::new(tcp).poll_write(cx, buf),
            TlsWrite::Tls { tcp, writer } => writer.poll_write(Pin::new(tcp), cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            TlsWrite::Plain(tcp) | TlsWrite::Tls { tcp, .. } => Pin::new(tcp).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            TlsWrite::Plain(tcp) => Pin::new(tcp).poll_shutdown(cx),
            TlsWrite::Tls { tcp, writer } => writer.poll_shutdown(Pin::new(tcp), cx),
        }
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            TlsWrite::Plain(tcp) => Pin::new(tcp).poll_write_vectored(cx, bufs),
            TlsWrite::Tls { tcp, writer } => {
                // TLS cannot vectored-write; write the first non-empty slice.
                let buf = bufs.iter().find(|b| !b.is_empty()).map_or(&[][..], |b| b);
                writer.poll_write(Pin::new(tcp), cx, buf)
            }
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            TlsWrite::Plain(tcp) => tcp.is_write_vectored(),
            TlsWrite::Tls { .. } => false,
        }
    }
}

impl<W, T: TlsConnectionOps> std::fmt::Debug for TlsWrite<W, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TlsWrite::Plain(_) => f.write_str("TlsWrite::Plain"),
            TlsWrite::Tls { .. } => f.write_str("TlsWrite::Tls"),
        }
    }
}

impl<T: TlsConnectionOps> TlsWriter<T> {
    pub(super) fn new(tls_state: SharedTlsState<T>) -> Self {
        Self {
            tls_state,
            pending: None,
        }
    }

    /// Encrypt plaintext and write ciphertext to a TCP stream.
    ///
    /// The `pending` buffer ensures that ciphertext is never lost. Encrypting
    /// plaintext advances the TLS write sequence number irreversibly — if the
    /// TCP write returns `Pending` or is partial, re-encrypting the same
    /// plaintext on retry would produce a record with the wrong sequence
    /// number, causing the peer to fail AEAD decryption.
    fn poll_write<W: AsyncWrite>(
        &mut self,
        tcp: Pin<&mut W>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        // If we have buffered ciphertext from a previous attempt, retry that
        // without re-encrypting.
        let mut pw = match self.pending.take() {
            Some(pw) => pw,
            None => self.encrypt(buf)?,
        };

        match pw.ciphertext.get(pw.offset..) {
            None | Some(&[]) => Poll::Ready(Ok(pw.plaintext_len)),
            Some(remaining) => match tcp.poll_write(cx, remaining) {
                Poll::Ready(Ok(n)) => {
                    pw.offset += n;
                    if pw.offset >= pw.ciphertext.len() {
                        Poll::Ready(Ok(pw.plaintext_len))
                    } else {
                        // Partial write — save progress and register for wakeup.
                        cx.waker().wake_by_ref();
                        self.pending = Some(pw);
                        Poll::Pending
                    }
                }
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Pending => {
                    self.pending = Some(pw);
                    Poll::Pending
                }
            },
        }
    }

    /// Encrypt `buf` into a fresh ciphertext write.
    fn encrypt(&self, buf: &[u8]) -> io::Result<PendingWrite> {
        let mut tls = self
            .tls_state
            .lock()
            .map_err(|_| io::Error::other("TLS state lock poisoned"))?;
        tls.writer_write_all(buf)?;
        let mut cipher_buf = Vec::with_capacity(buf.len() + 64);
        tls.write_tls(&mut cipher_buf)?;
        Ok(PendingWrite {
            ciphertext: cipher_buf,
            offset: 0,
            plaintext_len: buf.len(),
        })
    }

    /// Send TLS close_notify and shutdown the TCP stream.
    fn poll_shutdown<W: AsyncWrite>(
        &self,
        mut tcp: Pin<&mut W>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let ciphertext = {
            let mut tls = self
                .tls_state
                .lock()
                .map_err(|_| io::Error::other("TLS state lock poisoned"))?;
            tls.send_close_notify();
            let mut buf = Vec::with_capacity(64);
            let _ = tls.write_tls(&mut buf);
            buf
        };

        if !ciphertext.is_empty() {
            let _ = tcp.as_mut().poll_write(cx, &ciphertext);
        }

        tcp.poll_shutdown(cx)
    }
}
