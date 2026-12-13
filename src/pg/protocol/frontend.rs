use std::borrow::Cow;
use tokio_util::bytes::Bytes;

use phf::phf_map;
use tokio_util::{
    bytes::{Buf, BufMut, BytesMut},
    codec::Decoder,
};

#[cfg(test)]
use super::ProtocolResult;
use super::{PgConnectionState, PgMessage, PgMessageType, ProtocolError, message_length};

#[derive(Debug, Clone, Copy)]
pub(crate) enum PgFrontendMessageType {
    Startup,
    CancelRequest,
    SslRequest,
    PasswordMessageFamily,

    Query,

    FunctionCall,

    Parse,
    Close,
    Bind,
    Describe,
    Execute,
    Flush,
    Sync,

    Terminate,

    CopyData,
    CopyFail,
    CopyDone,
}

impl PgMessageType for PgFrontendMessageType {}

pub(crate) type PgFrontendMessage = PgMessage<PgFrontendMessageType>;

const FRONTEND_MESSAGE_TYPE_MAP: phf::Map<u8, PgFrontendMessageType> = phf_map! {
    b'B' => PgFrontendMessageType::Bind,
    b'C' => PgFrontendMessageType::Close,
    b'd' => PgFrontendMessageType::CopyData,
    b'c' => PgFrontendMessageType::CopyDone,
    b'f' => PgFrontendMessageType::CopyFail,
    b'D' => PgFrontendMessageType::Describe,
    b'E' => PgFrontendMessageType::Execute,
    b'H' => PgFrontendMessageType::Flush,
    b'F' => PgFrontendMessageType::FunctionCall,
    b'p' => PgFrontendMessageType::PasswordMessageFamily,
    b'P' => PgFrontendMessageType::Parse,
    b'Q' => PgFrontendMessageType::Query,
    b'S' => PgFrontendMessageType::Sync,
    b'X' => PgFrontendMessageType::Terminate,

};

#[derive(Debug, Default)]
pub(crate) struct PgFrontendMessageCodec {
    pub state: PgConnectionState,
}

/// Extract a parameter value from a startup message by key.
///
/// The startup message format is:
/// - 4 bytes: message length
/// - 4 bytes: protocol version (3.0)
/// - Null-terminated key-value pairs until empty key
///
/// Returns `Some(&str)` if the key is found, `None` otherwise.
pub(crate) fn startup_message_parameter<'a>(data: &'a [u8], key: &str) -> Option<&'a str> {
    // Skip length (4 bytes) and protocol version (4 bytes)
    let params = data.get(8..)?;

    let mut parts = params.split(|&b| b == 0);

    loop {
        let k = parts.next()?;
        if k.is_empty() {
            return None; // End of parameters
        }
        let v = parts.next()?;

        if k == key.as_bytes() {
            return std::str::from_utf8(v).ok();
        }
    }
}

/// A constant query pgcache injects into an origin session. Its length is
/// checked at compile time, so building its message cannot fail.
pub(crate) struct ProbeQuery {
    sql: Cow<'static, str>,
    message_len: i32,
}

impl ProbeQuery {
    const MAX_LEN: usize = 1024;

    pub(crate) const fn new(sql: &'static str) -> Self {
        assert!(sql.len() <= Self::MAX_LEN, "probe query too long");
        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)] // bounded above
        let message_len = (4 + sql.len() + 1) as i32;
        Self {
            sql: Cow::Borrowed(sql),
            message_len,
        }
    }

    /// A probe built at runtime (the settings probe with the connection's
    /// custom setting columns, PGC-113); `None` for a text too long to frame.
    pub(crate) fn dynamic(sql: String) -> Option<Self> {
        let message_len = message_length(4 + sql.len() + 1).ok()?;
        Some(Self {
            sql: Cow::Owned(sql),
            message_len,
        })
    }

    pub(crate) fn message(&self) -> BytesMut {
        simple_query_message_encode(self.sql.as_bytes(), self.message_len)
    }

    /// The encoded message as shared bytes: encode a constant probe once and
    /// send clones.
    pub(crate) fn message_bytes(&self) -> Bytes {
        self.message().freeze()
    }

    /// The probe as an extended-protocol group on a statement and a portal
    /// of the proxy's own, ended by a Sync. Unlike a simple Query it leaves
    /// the session's unnamed statement and unnamed portal alone.
    pub(crate) fn extended_message_bytes(&self) -> Bytes {
        let name = PROBE_NAME.as_bytes();
        let sql = self.sql.as_bytes();
        let mut buf = BytesMut::with_capacity(sql.len() + 7 * name.len() + 72);
        // A probe that failed after its Parse left the statement behind.
        named_close_put(&mut buf, b'S', name);
        frame_header_put(&mut buf, b'P', name.len() + sql.len() + 4);
        buf.put_slice(name);
        buf.put_u8(0);
        buf.put_slice(sql);
        buf.put_u8(0);
        buf.put_u16(0);
        frame_header_put(&mut buf, b'B', 2 * name.len() + 8);
        buf.put_slice(name);
        buf.put_u8(0);
        buf.put_slice(name);
        buf.put_u8(0);
        buf.put_u16(0);
        buf.put_u16(0);
        buf.put_u16(0);
        frame_header_put(&mut buf, b'E', name.len() + 5);
        buf.put_slice(name);
        buf.put_u8(0);
        buf.put_u32(0);
        // A named portal lasts to the end of the block: the next probe binds
        // the same name.
        named_close_put(&mut buf, b'P', name);
        named_close_put(&mut buf, b'S', name);
        frame_header_put(&mut buf, b'S', 0);
        buf.freeze()
    }
}

/// The statement and the portal a probe sent through the extended protocol
/// runs on.
const PROBE_NAME: &str = "_pgcache_probe";

/// A frame's tag and length, for a body of `body_len` bytes.
fn frame_header_put(buf: &mut BytesMut, tag: u8, body_len: usize) {
    buf.put_u8(tag);
    buf.put_u32(u32::try_from(body_len + 4).unwrap_or(u32::MAX));
}

/// A Close of the statement (`S`) or portal (`P`) called `name`.
fn named_close_put(buf: &mut BytesMut, kind: u8, name: &[u8]) {
    frame_header_put(buf, b'C', name.len() + 2);
    buf.put_u8(kind);
    buf.put_slice(name);
    buf.put_u8(0);
}

/// Build a simple query message for sending to the backend.
///
/// Message format: 'Q' | int32 len | string query (null-terminated)
#[cfg(test)]
pub(crate) fn simple_query_message_build(query: &str) -> ProtocolResult<BytesMut> {
    // Length includes: 4 bytes for length field + query bytes + 1 null terminator
    let len = message_length(4 + query.len() + 1)?;
    Ok(simple_query_message_encode(query.as_bytes(), len))
}

fn simple_query_message_encode(query_bytes: &[u8], len: i32) -> BytesMut {
    let mut buf = BytesMut::with_capacity(1 + 4 + query_bytes.len() + 1);
    buf.extend_from_slice(b"Q");
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(query_bytes);
    buf.extend_from_slice(&[0]);
    buf
}

impl Decoder for PgFrontendMessageCodec {
    type Item = PgFrontendMessage;
    type Error = ProtocolError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if !buf.has_remaining() {
            return Ok(None);
        }

        match self.state {
            PgConnectionState::Startup => {
                // multiple messages types can be received:
                // * SSLRequest
                // * StartupMessage
                // * CancelRequest
                // * ssl handshake
                //
                // they all start with a 4 byte message length (except ssl handshake)

                const CODE_STARTUP: [i16; 2] = [3, 0];
                const CODE_CANCEL_REQUEST: [i16; 2] = [1234, 5678];
                const CODE_SSL_REQUEST: [i16; 2] = [1234, 5679];

                const MIN_MESSAGE_LEN: usize = 8;
                if buf.remaining() < MIN_MESSAGE_LEN {
                    return Ok(None);
                }
                let msg_len = usize::try_from(buf.as_ref().get_i32())
                    .map_err(|_| ProtocolError::InvalidStartupFrame)?;
                if buf.remaining() < msg_len {
                    return Ok(None);
                }

                let (_, mut code_slice) = buf.split_at(4);
                let (_, mut minor_slice) = code_slice.split_at(2);
                let code = [code_slice.get_i16(), minor_slice.get_i16()];

                match code {
                    CODE_STARTUP => {
                        //validate message ends with double nulls
                        let (_, mut end_slice) = buf.split_at(msg_len - 2);
                        let end = end_slice.get_i16();
                        if end != 0 {
                            return Err(ProtocolError::InvalidStartupFrame);
                        }

                        self.state = PgConnectionState::Query;
                        Ok(Some(PgFrontendMessage {
                            message_type: PgFrontendMessageType::Startup,
                            data: buf.split_to(msg_len),
                        }))
                    }
                    CODE_CANCEL_REQUEST => Ok(Some(PgFrontendMessage {
                        message_type: PgFrontendMessageType::CancelRequest,
                        data: buf.split_to(msg_len),
                    })),
                    CODE_SSL_REQUEST => Ok(Some(PgFrontendMessage {
                        message_type: PgFrontendMessageType::SslRequest,
                        data: buf.split_to(msg_len),
                    })),
                    _ => Err(ProtocolError::InvalidProtocolVersion {
                        major: code[0],
                        minor: code[1],
                    }),
                }
            }
            PgConnectionState::Authentication | PgConnectionState::Query => {
                let Some(&first_byte) = buf.first() else {
                    return Ok(None);
                };

                let Some(msg_type) = FRONTEND_MESSAGE_TYPE_MAP.get(&first_byte) else {
                    return Err(ProtocolError::UnrecognizedMessageType {
                        tag: first_byte.escape_ascii().to_string(),
                    });
                };

                const MIN_MESSAGE_LEN: usize = 5;
                if buf.remaining() < MIN_MESSAGE_LEN {
                    return Ok(None);
                }

                let (_, mut len_slice) = buf.split_at(1);
                let msg_len = usize::try_from(len_slice.get_i32()).map_err(|_| {
                    ProtocolError::IoError(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "negative frontend message length",
                    ))
                })? + 1;
                if buf.remaining() < msg_len {
                    return Ok(None);
                }

                Ok(Some(PgFrontendMessage {
                    message_type: *msg_type,
                    data: buf.split_to(msg_len),
                }))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_probe_query_message_matches_simple_query_build() {
        const PROBE: ProbeQuery = ProbeQuery::new("SHOW search_path;");
        assert_eq!(
            PROBE.message(),
            simple_query_message_build("SHOW search_path;").expect("build simple query")
        );
    }

    #[test]
    fn test_probe_extended_message_is_one_group_on_the_probes_own_names() {
        const PROBE: ProbeQuery = ProbeQuery::new("SHOW x");
        let frames: [(u8, &[u8]); 7] = [
            (b'C', b"S_pgcache_probe\0"),
            (b'P', b"_pgcache_probe\0SHOW x\0\0\0"),
            (b'B', b"_pgcache_probe\0_pgcache_probe\0\0\0\0\0\0\0"),
            (b'E', b"_pgcache_probe\0\0\0\0\0"),
            (b'C', b"P_pgcache_probe\0"),
            (b'C', b"S_pgcache_probe\0"),
            (b'S', b""),
        ];
        let mut expected = BytesMut::new();
        for (tag, body) in frames {
            expected.put_u8(tag);
            expected.put_u32(u32::try_from(body.len() + 4).expect("frame length"));
            expected.put_slice(body);
        }
        assert_eq!(PROBE.extended_message_bytes(), expected.freeze());
    }

    #[test]
    fn test_message_length_rejects_lengths_beyond_i32() {
        let max = usize::try_from(i32::MAX).expect("i32::MAX as usize");
        assert_eq!(message_length(max).expect("max length fits"), i32::MAX);
        assert!(message_length(max + 1).is_err());
    }
}
