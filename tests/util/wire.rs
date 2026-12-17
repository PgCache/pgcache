//! A minimal raw wire-protocol client for assertions tokio-postgres hides —
//! the transaction-status byte of every `ReadyForQuery`, and pipelining
//! several simple `Query` messages before reading any response.

use std::io::Error;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// One backend message: its tag byte and body (excluding the length field).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WireMessage {
    pub tag: u8,
    pub body: Vec<u8>,
}

/// The responses to one simple query: every message up to and including its
/// `ReadyForQuery`.
#[derive(Debug, Clone)]
pub(crate) struct WireResponse {
    pub messages: Vec<WireMessage>,
}

impl WireResponse {
    /// The transaction status byte of the terminating `ReadyForQuery`.
    pub(crate) fn ready_status(&self) -> u8 {
        self.messages
            .last()
            .and_then(|m| m.body.first().copied())
            .unwrap_or(0)
    }

    pub(crate) fn data_row_count(&self) -> usize {
        self.messages.iter().filter(|m| m.tag == b'D').count()
    }

    /// The command tags of every `CommandComplete`, in order.
    pub(crate) fn command_tags(&self) -> Vec<String> {
        self.messages
            .iter()
            .filter(|m| m.tag == b'C')
            .map(|m| {
                String::from_utf8_lossy(m.body.strip_suffix(&[0]).unwrap_or(&m.body)).into_owned()
            })
            .collect()
    }

    /// The first column of the first `DataRow` as text, if any.
    pub(crate) fn first_value(&self) -> Option<String> {
        let row = self.messages.iter().find(|m| m.tag == b'D')?;
        // Body: column count (2) | per column: length (4) | bytes.
        let len = i32::from_be_bytes(row.body.get(2..6)?.try_into().ok()?);
        let len = usize::try_from(len).ok()?;
        let value = row.body.get(6..6 + len)?;
        Some(String::from_utf8_lossy(value).into_owned())
    }

    /// The first column of every `DataRow` as text, in order; `None` for a
    /// NULL.
    pub(crate) fn first_column_values(&self) -> Vec<Option<String>> {
        self.messages
            .iter()
            .filter(|m| m.tag == b'D')
            .map(|row| {
                let len = i32::from_be_bytes(row.body.get(2..6)?.try_into().ok()?);
                let len = usize::try_from(len).ok()?;
                let value = row.body.get(6..6 + len)?;
                Some(String::from_utf8_lossy(value).into_owned())
            })
            .collect()
    }

    /// The tag of every message, in order.
    pub(crate) fn tags(&self) -> Vec<char> {
        self.messages.iter().map(|m| char::from(m.tag)).collect()
    }

    /// The body of every `DataRow`, in order.
    pub(crate) fn data_rows(&self) -> Vec<&[u8]> {
        self.messages
            .iter()
            .filter(|m| m.tag == b'D')
            .map(|m| m.body.as_slice())
            .collect()
    }

    /// The format code of each field of the first `RowDescription`, if any.
    pub(crate) fn row_description_formats(&self) -> Option<Vec<i16>> {
        let description = self.messages.iter().find(|m| m.tag == b'T')?;
        let count = u16::from_be_bytes(description.body.get(..2)?.try_into().ok()?);
        let mut rest = description.body.get(2..)?;
        let mut formats = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            // Field: name, NUL, then 18 fixed bytes ending in the format code.
            let name_len = rest.iter().position(|b| *b == 0)?;
            let fixed = rest.get(name_len + 1..name_len + 19)?;
            formats.push(i16::from_be_bytes(fixed.get(16..)?.try_into().ok()?));
            rest = rest.get(name_len + 19..)?;
        }
        Some(formats)
    }

    /// The SQLSTATE of the first `ErrorResponse`, if any.
    pub(crate) fn error_sqlstate(&self) -> Option<String> {
        let err = self.messages.iter().find(|m| m.tag == b'E')?;
        err.body
            .split(|b| *b == 0)
            .find(|field| field.first() == Some(&b'C'))
            .and_then(|field| field.get(1..))
            .map(|code| String::from_utf8_lossy(code).into_owned())
    }
}

pub(crate) struct WireClient {
    stream: TcpStream,
}

impl WireClient {
    /// Connect to the proxy on `port` as `postgres` / `origin_test` (trust
    /// auth) and consume the startup exchange through the first `ReadyForQuery`.
    pub(crate) async fn connect(port: u16) -> Result<Self, Error> {
        let (client, _) = Self::connect_pipelined(port, None).await?;
        Ok(client)
    }

    /// Connect like [`Self::connect`], but when `first_query` is given, write
    /// the `StartupMessage` and that simple `Query` in one flush, before
    /// reading anything back — a client that does not wait for the startup
    /// `ReadyForQuery` (legal under trust auth). Returns the client and, if a
    /// query was sent, its full response.
    pub(crate) async fn connect_pipelined(
        port: u16,
        first_query: Option<&str>,
    ) -> Result<(Self, Option<WireResponse>), Error> {
        let stream = TcpStream::connect(("127.0.0.1", port)).await?;
        let mut client = Self { stream };
        let mut bytes = startup_message_build()?;
        if let Some(sql) = first_query {
            bytes.extend_from_slice(&query_message_build(sql)?);
        }
        client.stream.write_all(&bytes).await?;
        client.stream.flush().await?;
        let startup = client.response_read().await?;
        if let Some(auth) = startup.messages.iter().find(|m| m.tag == b'R')
            && auth.body.get(..4) != Some(&[0, 0, 0, 0])
        {
            return Err(Error::other("wire client needs trust authentication"));
        }
        let response = match first_query {
            Some(_) => Some(client.response_read().await?),
            None => None,
        };
        Ok((client, response))
    }

    /// Send one simple `Query` message without waiting for its response.
    pub(crate) async fn query_send(&mut self, sql: &str) -> Result<(), Error> {
        self.stream.write_all(&query_message_build(sql)?).await?;
        self.stream.flush().await
    }

    /// Read messages through the next `ReadyForQuery`.
    pub(crate) async fn response_read(&mut self) -> Result<WireResponse, Error> {
        let mut messages = Vec::new();
        loop {
            let message = self.message_read().await?;
            let last = message.tag == b'Z';
            messages.push(message);
            if last {
                return Ok(WireResponse { messages });
            }
        }
    }

    /// Run `sql` through the extended protocol with text-format parameters
    /// of declared types, on the unnamed statement and portal, and read its
    /// full response. tokio-postgres binds in binary and describes every
    /// statement; this is how a test binds text under a type the client
    /// declares.
    pub(crate) async fn extended_query_text(
        &mut self,
        sql: &str,
        parameters: &[(u32, &str)],
    ) -> Result<WireResponse, Error> {
        let oids: Vec<u32> = parameters.iter().map(|(oid, _)| *oid).collect();
        let values: Vec<&[u8]> = parameters
            .iter()
            .map(|(_, value)| value.as_bytes())
            .collect();
        // No format codes: every parameter and result column is text.
        self.messages_send(&[
            parse_message_build("", sql, &oids)?,
            bind_message_build("", &[], &values, &[])?,
            execute_message_build()?,
            sync_message_build()?,
        ])
        .await
    }

    /// Write `messages` in one flush and read through the next
    /// `ReadyForQuery`: one extended-protocol batch ending in a `Sync`.
    pub(crate) async fn messages_send(
        &mut self,
        messages: &[Vec<u8>],
    ) -> Result<WireResponse, Error> {
        self.stream.write_all(&messages.concat()).await?;
        self.stream.flush().await?;
        self.response_read().await
    }

    /// Write `messages` in one flush without reading anything back.
    pub(crate) async fn messages_write(&mut self, messages: &[Vec<u8>]) -> Result<(), Error> {
        self.stream.write_all(&messages.concat()).await?;
        self.stream.flush().await
    }

    /// Read the reply to a statement Describe sent ahead of a `Flush`: every
    /// message through the `RowDescription`, `NoData` or `ErrorResponse` that
    /// ends it. No `ReadyForQuery` follows a `Flush`.
    pub(crate) async fn describe_reply_read(&mut self) -> Result<WireResponse, Error> {
        let mut messages = Vec::new();
        loop {
            let message = self.message_read().await?;
            let last = matches!(message.tag, b'T' | b'n' | b'E');
            messages.push(message);
            if last {
                return Ok(WireResponse { messages });
            }
        }
    }

    /// Read one backend message.
    pub(crate) async fn message_read(&mut self) -> Result<WireMessage, Error> {
        let mut header = [0u8; 5];
        self.stream.read_exact(&mut header).await?;
        let tag = header[0];
        let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        self.stream.read_exact(&mut body).await?;
        Ok(WireMessage { tag, body })
    }

    /// Send one simple query and read its full response.
    pub(crate) async fn query(&mut self, sql: &str) -> Result<WireResponse, Error> {
        self.query_send(sql).await?;
        self.response_read().await
    }
}

/// A `StartupMessage` for `postgres` / `origin_test` (protocol 3.0).
fn startup_message_build() -> Result<Vec<u8>, Error> {
    let mut body = Vec::new();
    body.extend_from_slice(&196_608u32.to_be_bytes());
    for (k, v) in [("user", "postgres"), ("database", "origin_test")] {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let len = u32::try_from(body.len() + 4).map_err(Error::other)?;
    let mut out = len.to_be_bytes().to_vec();
    out.extend_from_slice(&body);
    Ok(out)
}

/// A simple `Query` message carrying `sql`.
pub(crate) fn query_message_build(sql: &str) -> Result<Vec<u8>, Error> {
    let len = u32::try_from(sql.len() + 5).map_err(Error::other)?;
    let mut out = Vec::with_capacity(sql.len() + 6);
    out.push(b'Q');
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(sql.as_bytes());
    out.push(0);
    Ok(out)
}

/// A simple `Query` message whose text is `bytes`, which need not be UTF-8.
pub(crate) fn query_bytes_message_build(bytes: &[u8]) -> Result<Vec<u8>, Error> {
    let len = u32::try_from(bytes.len() + 5).map_err(Error::other)?;
    let mut out = Vec::with_capacity(bytes.len() + 6);
    out.push(b'Q');
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
    out.push(0);
    Ok(out)
}

/// A frontend message: `tag`, the length word (counting itself), `body`.
fn frontend_message_build(tag: u8, body: &[u8]) -> Result<Vec<u8>, Error> {
    let len = u32::try_from(body.len() + 4).map_err(Error::other)?;
    let mut out = Vec::with_capacity(body.len() + 5);
    out.push(tag);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(body);
    Ok(out)
}

/// A `Parse` of `sql` as `statement` (empty for the unnamed one), declaring
/// `parameter_oids`.
pub(crate) fn parse_message_build(
    statement: &str,
    sql: &str,
    parameter_oids: &[u32],
) -> Result<Vec<u8>, Error> {
    let count = u16::try_from(parameter_oids.len()).map_err(Error::other)?;
    let mut body = Vec::new();
    body.extend_from_slice(statement.as_bytes());
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    body.extend_from_slice(&count.to_be_bytes());
    for oid in parameter_oids {
        body.extend_from_slice(&oid.to_be_bytes());
    }
    frontend_message_build(b'P', &body)
}

/// A `Bind` of `statement` to the unnamed portal. The format codes go on the
/// wire as given: none asks for text, one applies to every parameter or
/// column, otherwise one each.
pub(crate) fn bind_message_build(
    statement: &str,
    parameter_formats: &[i16],
    parameter_values: &[&[u8]],
    result_formats: &[i16],
) -> Result<Vec<u8>, Error> {
    bind_portal_message_build(
        "",
        statement,
        parameter_formats,
        parameter_values,
        result_formats,
    )
}

/// A `Bind` of `statement` to the portal called `portal`.
pub(crate) fn bind_portal_message_build(
    portal: &str,
    statement: &str,
    parameter_formats: &[i16],
    parameter_values: &[&[u8]],
    result_formats: &[i16],
) -> Result<Vec<u8>, Error> {
    let mut body = portal.as_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(statement.as_bytes());
    body.push(0);
    format_codes_write(&mut body, parameter_formats)?;
    let value_count = u16::try_from(parameter_values.len()).map_err(Error::other)?;
    body.extend_from_slice(&value_count.to_be_bytes());
    for value in parameter_values {
        let len = u32::try_from(value.len()).map_err(Error::other)?;
        body.extend_from_slice(&len.to_be_bytes());
        body.extend_from_slice(value);
    }
    format_codes_write(&mut body, result_formats)?;
    frontend_message_build(b'B', &body)
}

/// A count and that many format codes.
fn format_codes_write(body: &mut Vec<u8>, formats: &[i16]) -> Result<(), Error> {
    let count = u16::try_from(formats.len()).map_err(Error::other)?;
    body.extend_from_slice(&count.to_be_bytes());
    for format in formats {
        body.extend_from_slice(&format.to_be_bytes());
    }
    Ok(())
}

/// A `Describe` of the statement (`b'S'`) or portal (`b'P'`) called `name`.
pub(crate) fn describe_message_build(target: u8, name: &str) -> Result<Vec<u8>, Error> {
    let mut body = vec![target];
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    frontend_message_build(b'D', &body)
}

/// A `Close` of the statement (`b'S'`) or portal (`b'P'`) called `name`.
pub(crate) fn close_message_build(target: u8, name: &str) -> Result<Vec<u8>, Error> {
    let mut body = vec![target];
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    frontend_message_build(b'C', &body)
}

/// An `Execute` of the unnamed portal with no row limit.
pub(crate) fn execute_message_build() -> Result<Vec<u8>, Error> {
    execute_portal_message_build("", 0)
}

/// An `Execute` of the portal called `portal` for at most `max_rows` rows
/// (0 for all of them).
pub(crate) fn execute_portal_message_build(portal: &str, max_rows: u32) -> Result<Vec<u8>, Error> {
    let mut body = portal.as_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(&max_rows.to_be_bytes());
    frontend_message_build(b'E', &body)
}

pub(crate) fn sync_message_build() -> Result<Vec<u8>, Error> {
    frontend_message_build(b'S', &[])
}

pub(crate) fn flush_message_build() -> Result<Vec<u8>, Error> {
    frontend_message_build(b'H', &[])
}
