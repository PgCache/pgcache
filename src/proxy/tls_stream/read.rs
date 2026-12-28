//! The read half of a [`TlsStream`](super::TlsStream): decrypted plaintext
//! out of ciphertext staged from TCP.

use std::borrow::BorrowMut;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, ReadBuf};
use tracing::{debug, trace};

use super::TlsConnectionOps;
use crate::tls::SharedTlsState;

/// Read half of a [`TlsStream`](super::TlsStream), over a borrowed or owned
/// TCP read half; `S` is the stream's [`StagedCiphertext`], borrowed or owned
/// alike.
pub enum TlsRead<R, T: TlsConnectionOps, S> {
    Plain(R),
    Tls { tcp: R, reader: TlsReader<T, S> },
}

/// The TLS side of a read half: the shared TLS state, and the stream's
/// staged ciphertext.
pub struct TlsReader<T: TlsConnectionOps, S> {
    tls_state: SharedTlsState<T>,
    staged: S,
}

/// Bytes of one TCP read.
const STAGE_LEN: usize = 16 * 1024;

/// Ciphertext read from TCP and not yet handed to the TLS engine. It outlives
/// one `poll_read`: the engine refuses ciphertext while more than 16 KiB of
/// decrypted plaintext is unread (rustls's received-plaintext limit), so a
/// segment is fed only as fast as the caller drains plaintext, and the rest
/// waits here for the next poll. The buffer is allocated on the first read.
#[derive(Default)]
pub struct StagedCiphertext {
    buf: Option<Box<[u8; STAGE_LEN]>>,
    consumed: usize,
    filled: usize,
}

impl StagedCiphertext {
    fn unconsumed(&self) -> &[u8] {
        self.buf
            .as_deref()
            .and_then(|buf| buf.get(self.consumed..self.filled))
            .unwrap_or_default()
    }

    fn clear(&mut self) {
        self.consumed = 0;
        self.filled = 0;
    }

    fn buffer(&mut self) -> &mut [u8] {
        &mut self.buf.get_or_insert_with(|| Box::new([0; STAGE_LEN]))[..]
    }

    /// The buffer now holds `filled` bytes of a fresh TCP read.
    fn fill(&mut self, filled: usize) {
        self.consumed = 0;
        self.filled = filled;
    }

    /// Hand the staged ciphertext to the engine, as much as it takes.
    fn feed<T: TlsConnectionOps>(&mut self, tls_state: &SharedTlsState<T>) -> io::Result<Feed> {
        let remaining = self.unconsumed();
        if remaining.is_empty() {
            return Ok(Feed::Empty);
        }
        let n = tls_ciphertext_feed(tls_state, remaining)?;
        if n == 0 {
            self.clear();
            return Ok(Feed::Refused);
        }
        self.consumed += n;
        Ok(Feed::Fed)
    }
}

/// What feeding the staged ciphertext to the engine did.
enum Feed {
    /// Nothing was staged.
    Empty,
    Fed,
    /// The engine takes nothing after close_notify.
    Refused,
}

impl<R, T, S> AsyncRead for TlsRead<R, T, S>
where
    R: AsyncRead + Unpin,
    T: TlsConnectionOps,
    S: BorrowMut<StagedCiphertext> + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            TlsRead::Plain(tcp) => Pin::new(tcp).poll_read(cx, buf),
            TlsRead::Tls { tcp, reader } => reader.poll_read(tcp, cx, buf),
        }
    }
}

impl<T: TlsConnectionOps, S: BorrowMut<StagedCiphertext>> TlsReader<T, S> {
    pub(super) fn new(tls_state: SharedTlsState<T>, staged: S) -> Self {
        Self { tls_state, staged }
    }

    /// Poll TLS read: take decrypted plaintext; failing that, feed staged
    /// ciphertext to the engine; failing that, read ciphertext from TCP.
    ///
    /// Plaintext is drained before any ciphertext is fed, so the engine's
    /// unread-plaintext limit is never reached; ciphertext the caller's buffer
    /// could not absorb stays staged for the next poll instead of being lost.
    /// A close_notify from the peer is EOF, whatever follows it on the wire.
    fn poll_read<R: AsyncRead + Unpin>(
        &mut self,
        tcp: &mut R,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let staged = self.staged.borrow_mut();
        loop {
            match tls_plaintext_take(&self.tls_state, buf)? {
                Plaintext::Taken => return Poll::Ready(Ok(())),
                Plaintext::Closed => {
                    staged.clear();
                    return Poll::Ready(Ok(()));
                }
                Plaintext::None => {}
            }
            match staged.feed(&self.tls_state)? {
                Feed::Fed => continue,
                Feed::Refused => return Poll::Ready(Ok(())),
                Feed::Empty => {}
            }
            // Zero bytes is EOF.
            let filled = ready!(tcp_ciphertext_read(tcp, cx, staged.buffer()))?;
            staged.fill(filled);
            if filled == 0 {
                return Poll::Ready(Ok(()));
            }
        }
    }
}

/// Read the next ciphertext from TCP into `tcp_buf`; returns the bytes read.
fn tcp_ciphertext_read<R: AsyncRead + Unpin>(
    tcp: &mut R,
    cx: &mut Context<'_>,
    tcp_buf: &mut [u8],
) -> Poll<io::Result<usize>> {
    let mut read_buf = ReadBuf::new(tcp_buf);
    ready!(Pin::new(tcp).poll_read(cx, &mut read_buf))?;
    let filled = read_buf.filled().len();
    trace!("tls: tcp read {filled} bytes");
    Poll::Ready(Ok(filled))
}

/// Hand received ciphertext to rustls and decrypt it; returns the bytes
/// consumed.
fn tls_ciphertext_feed<T: TlsConnectionOps>(
    tls_state: &SharedTlsState<T>,
    ciphertext: &[u8],
) -> io::Result<usize> {
    let mut tls = tls_state
        .lock()
        .map_err(|_| io::Error::other("TLS state lock poisoned"))?;
    let mut cursor = std::io::Cursor::new(ciphertext);
    let n = tls.read_tls(&mut cursor)?;
    trace!("tls: read_tls consumed {n}/{} bytes", ciphertext.len());
    if let Err(e) = tls.process_new_packets() {
        debug!("tls: process_new_packets failed after consuming {n} bytes: {e}");
        return Err(io::Error::new(io::ErrorKind::InvalidData, e));
    }
    Ok(n)
}

/// What a plaintext take found.
enum Plaintext {
    Taken,
    /// Nothing pending yet.
    None,
    /// The peer's close_notify has been processed and nothing is left.
    Closed,
}

/// Move any decrypted plaintext into `buf`, which must have room.
fn tls_plaintext_take<T: TlsConnectionOps>(
    tls_state: &SharedTlsState<T>,
    buf: &mut ReadBuf<'_>,
) -> io::Result<Plaintext> {
    let mut tls = tls_state
        .lock()
        .map_err(|_| io::Error::other("TLS state lock poisoned"))?;
    match tls.reader_read(buf.initialize_unfilled()) {
        Ok(0) => Ok(Plaintext::Closed),
        Ok(n) => {
            buf.advance(n);
            Ok(Plaintext::Taken)
        }
        Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => Ok(Plaintext::None),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::io::Write;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
    use rustls::{ClientConnection, DigitallySignedStruct, ServerConnection, SignatureScheme};
    use tokio::io::AsyncReadExt;

    use super::*;
    use crate::proxy::tls_stream::halves;

    /// rustls's `DEFAULT_RECEIVED_PLAINTEXT_LIMIT`: `read_tls` refuses more
    /// ciphertext while more than this much decrypted plaintext is unread.
    const PLAINTEXT_LIMIT: usize = 16 * 1024;
    /// How much ciphertext rustls pulls from the reader per `read_tls` call.
    const READ_SIZE: usize = 4096;
    /// The largest TLS record payload.
    const MAX_RECORD: usize = 16 * 1024;
    /// Where the wire is cut into two TCP reads: the first record's tail
    /// lands in the second segment together with every small record.
    const SEGMENT: usize = 16 * 1024;

    /// A TLS engine with rustls's buffering rules and a trivial record format:
    /// a two-byte big-endian length followed by the plaintext payload.
    #[derive(Default)]
    struct FakeTls {
        deframer: Vec<u8>,
        plaintext: VecDeque<u8>,
    }

    impl TlsConnectionOps for FakeTls {
        fn reader_read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.plaintext.is_empty() {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            let n = buf.len().min(self.plaintext.len());
            for (dst, src) in buf.iter_mut().zip(self.plaintext.drain(..n)) {
                *dst = src;
            }
            Ok(n)
        }

        fn writer_write_all(&mut self, _buf: &[u8]) -> io::Result<()> {
            unreachable!("read-only fake")
        }

        fn read_tls<R: std::io::Read>(&mut self, rd: &mut R) -> io::Result<usize> {
            if self.plaintext.len() > PLAINTEXT_LIMIT {
                return Err(io::Error::other("received plaintext buffer full"));
            }
            let mut chunk = [0u8; READ_SIZE];
            let n = rd.read(&mut chunk)?;
            self.deframer.extend_from_slice(&chunk[..n]);
            Ok(n)
        }

        fn write_tls<W: std::io::Write>(&mut self, _wr: &mut W) -> io::Result<usize> {
            Ok(0)
        }

        fn process_new_packets(&mut self) -> Result<(), rustls::Error> {
            while let Some(header) = self.deframer.get(..2) {
                let len = usize::from(u16::from_be_bytes([header[0], header[1]]));
                if self.deframer.len() < 2 + len {
                    break;
                }
                let record: Vec<u8> = self.deframer.drain(..2 + len).collect();
                self.plaintext.extend(&record[2..]);
            }
            Ok(())
        }

        fn send_close_notify(&mut self) {}
    }

    /// One maximum-size payload followed by a hundred small ones: decrypted
    /// together they exceed the unread-plaintext limit.
    fn payloads() -> Vec<Vec<u8>> {
        let mut payloads: Vec<Vec<u8>> = vec![(0u8..251).cycle().take(MAX_RECORD).collect()];
        payloads.extend((0..100u8).map(|i| vec![i; 100]));
        payloads
    }

    fn fake_record(payload: &[u8]) -> Vec<u8> {
        let len = u16::try_from(payload.len()).expect("record fits u16");
        let mut out = len.to_be_bytes().to_vec();
        out.extend_from_slice(payload);
        out
    }

    /// Cut the wire into the two TCP reads the scenario needs.
    fn segments(mut wire: Vec<u8>) -> VecDeque<Vec<u8>> {
        let tail = wire.split_off(SEGMENT.min(wire.len()));
        VecDeque::from([wire, tail])
    }

    /// A socket that yields each scripted chunk on one read, then EOF, or
    /// stays open (pending forever) when `hold_open` is set.
    struct ScriptedTcp {
        chunks: VecDeque<Vec<u8>>,
        hold_open: bool,
    }

    impl AsyncRead for ScriptedTcp {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let Some(mut chunk) = self.chunks.pop_front() else {
                return if self.hold_open {
                    Poll::Pending
                } else {
                    Poll::Ready(Ok(()))
                };
            };
            let n = chunk.len().min(buf.remaining());
            buf.put_slice(&chunk[..n]);
            if n < chunk.len() {
                chunk.drain(..n);
                self.chunks.push_front(chunk);
            }
            Poll::Ready(Ok(()))
        }
    }

    /// Everything the read half yields before EOF, read `read_buf_len` bytes
    /// at a time.
    async fn plaintext_through<T: TlsConnectionOps>(
        engine: T,
        tcp: ScriptedTcp,
        read_buf_len: usize,
    ) -> Vec<u8> {
        let tls_state: SharedTlsState<T> = Arc::new(Mutex::new(engine));
        let (mut read, _write) = halves(
            tcp,
            tokio::io::empty(),
            Some((tls_state, StagedCiphertext::default())),
        );
        let mut out = Vec::new();
        let mut buf = vec![0u8; read_buf_len];
        let all = async {
            loop {
                let n = read.read(&mut buf).await.expect("plaintext read");
                if n == 0 {
                    break;
                }
                out.extend_from_slice(&buf[..n]);
            }
        };
        tokio::time::timeout(Duration::from_secs(5), all)
            .await
            .expect("EOF within the timeout");
        out
    }

    fn fake_wire(payloads: &[Vec<u8>]) -> Vec<u8> {
        payloads.iter().flat_map(|p| fake_record(p)).collect()
    }

    #[tokio::test]
    async fn test_tls_read_segment_exceeding_plaintext_limit_framed_buffer() {
        let payloads = payloads();
        let tcp = ScriptedTcp {
            chunks: segments(fake_wire(&payloads)),
            hold_open: false,
        };
        assert_eq!(
            plaintext_through(FakeTls::default(), tcp, 8192).await,
            payloads.concat()
        );
    }

    #[tokio::test]
    async fn test_tls_read_segment_exceeding_plaintext_limit_small_buffer() {
        let payloads = payloads();
        let tcp = ScriptedTcp {
            chunks: segments(fake_wire(&payloads)),
            hold_open: false,
        };
        assert_eq!(
            plaintext_through(FakeTls::default(), tcp, 100).await,
            payloads.concat()
        );
    }

    // ---- the real engine -------------------------------------------------

    /// Accepts any server certificate: the test owns both ends.
    #[derive(Debug)]
    struct AnyServer;

    impl ServerCertVerifier for AnyServer {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            rustls::crypto::aws_lc_rs::default_provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }

    /// A handshaken client/server pair over the repository's test certificate.
    fn connected_pair() -> (ClientConnection, ServerConnection) {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/certs");
        let certs: Vec<CertificateDer<'static>> =
            rustls_pemfile::certs(&mut std::io::BufReader::new(
                std::fs::File::open(format!("{dir}/server.crt")).expect("open server.crt"),
            ))
            .collect::<Result<_, _>>()
            .expect("parse server.crt");
        let key: PrivateKeyDer<'static> =
            rustls_pemfile::private_key(&mut std::io::BufReader::new(
                std::fs::File::open(format!("{dir}/server.key")).expect("open server.key"),
            ))
            .expect("parse server.key")
            .expect("a private key in server.key");
        let server_config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .expect("server config");
        let client_config = rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AnyServer))
            .with_no_client_auth();
        let mut client = ClientConnection::new(
            Arc::new(client_config),
            ServerName::try_from("localhost").expect("server name"),
        )
        .expect("client connection");
        let mut server = ServerConnection::new(Arc::new(server_config)).expect("server connection");
        while client.is_handshaking() || server.is_handshaking() {
            shuttle(&mut client, &mut server);
            shuttle(&mut server, &mut client);
        }
        (client, server)
    }

    /// Move whatever `from` wants to send into `to` and process it.
    fn shuttle<A, B>(from: &mut A, to: &mut B)
    where
        A: TlsConnectionOps,
        B: TlsConnectionOps,
    {
        let mut wire = Vec::new();
        while from.write_tls(&mut wire).expect("write_tls") > 0 {}
        // Feed exactly the wire: a zero-byte read would mark EOF on `to`.
        let mut cursor = std::io::Cursor::new(&wire[..]);
        let wire_len = u64::try_from(wire.len()).expect("wire length fits u64");
        while cursor.position() < wire_len {
            to.read_tls(&mut cursor).expect("read_tls");
        }
        to.process_new_packets().expect("process_new_packets");
    }

    /// Ciphertext for `payloads` as the client sends them, one record each.
    fn client_wire(client: &mut ClientConnection, payloads: &[Vec<u8>]) -> Vec<u8> {
        let mut wire = Vec::new();
        for payload in payloads {
            client.writer().write_all(payload).expect("write payload");
            while client.write_tls(&mut wire).expect("write_tls") > 0 {}
        }
        wire
    }

    #[tokio::test]
    async fn test_tls_read_real_engine_segment_exceeding_plaintext_limit() {
        let (mut client, server) = connected_pair();
        let payloads = payloads();
        let tcp = ScriptedTcp {
            chunks: segments(client_wire(&mut client, &payloads)),
            hold_open: false,
        };
        assert_eq!(plaintext_through(server, tcp, 100).await, payloads.concat());
    }

    /// close_notify ends the stream even when bytes trail it on the wire and
    /// the socket stays open.
    #[tokio::test]
    async fn test_tls_read_real_engine_close_notify_is_eof() {
        let (mut client, server) = connected_pair();
        let payloads = payloads();
        let mut wire = client_wire(&mut client, &payloads);
        client.send_close_notify();
        while client.write_tls(&mut wire).expect("write_tls") > 0 {}
        wire.extend_from_slice(&[0xAA; 300]);
        let tcp = ScriptedTcp {
            chunks: segments(wire),
            hold_open: true,
        };
        assert_eq!(plaintext_through(server, tcp, 100).await, payloads.concat());
    }
}
