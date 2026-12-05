//! The messages of PostgreSQL's frontend/backend protocol, version 3: reading what clients send
//! and writing what the server answers.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::{PgError, Severity};

/// The largest message a client may send, as PostgreSQL's limit of 1 GiB.
pub(crate) const MAX_MESSAGE_BYTES: usize = 1 << 30;

/// The largest startup packet, as PostgreSQL's limit.
const MAX_STARTUP_BYTES: usize = 10_000;

const PROTOCOL_3: u32 = 3;
const SSL_REQUEST: u32 = 80_877_103;
const GSSENC_REQUEST: u32 = 80_877_104;
const CANCEL_REQUEST: u32 = 80_877_102;

/// The first packet of a connection.
#[derive(Debug)]
pub(crate) enum Startup {
    SslRequest,
    GssEncRequest,
    Cancel {
        pid: i32,
        secret: Vec<u8>,
    },
    /// A StartupMessage, which opens a session.
    Connect {
        minor: u16,
        params: Vec<(String, String)>,
    },
}

/// Reads the first packet of a connection; `None` if the client closed it before sending one.
pub(crate) async fn read_startup<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<Startup>, PgError> {
    let mut len = [0u8; 4];
    match reader.read_exact(&mut len).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(len) as usize;
    if !(8..=MAX_STARTUP_BYTES).contains(&len) {
        return Err(PgError::protocol("invalid length of startup packet"));
    }
    let mut body = vec![0u8; len - 4];
    reader.read_exact(&mut body).await?;
    parse_startup(Bytes::from(body)).map(Some)
}

/// The startup packet `body`, after its length.
pub(crate) fn parse_startup(mut body: Bytes) -> Result<Startup, PgError> {
    let code = body.get_u32();
    match code {
        SSL_REQUEST => Ok(Startup::SslRequest),
        GSSENC_REQUEST => Ok(Startup::GssEncRequest),
        CANCEL_REQUEST => {
            if body.remaining() < 8 {
                return Err(PgError::protocol("invalid cancel request"));
            }
            let pid = body.get_i32();
            Ok(Startup::Cancel {
                pid,
                secret: body.to_vec(),
            })
        }
        code if code >> 16 == PROTOCOL_3 => {
            let mut params = Vec::new();
            loop {
                let name = read_cstr(&mut body)?;
                if name.is_empty() {
                    break;
                }
                let value = read_cstr(&mut body)?;
                params.push((name, value));
            }
            Ok(Startup::Connect {
                minor: (code & 0xffff) as u16,
                params,
            })
        }
        code => Err(PgError::fatal(
            crate::error::code::FEATURE_NOT_SUPPORTED,
            format!(
                "unsupported frontend protocol {}.{}: server supports 3.0",
                code >> 16,
                code & 0xffff
            ),
        )),
    }
}

fn read_cstr(body: &mut Bytes) -> Result<String, PgError> {
    let end = body
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| PgError::protocol("a string in a message lacks its terminator"))?;
    let s = String::from_utf8(body.split_to(end).to_vec())
        .map_err(|_| PgError::protocol("a string in a message is not UTF-8"))?;
    body.advance(1);
    Ok(s)
}

fn get_i16(body: &mut Bytes) -> Result<i16, PgError> {
    if body.remaining() < 2 {
        return Err(PgError::protocol("message too short"));
    }
    Ok(body.get_i16())
}

fn get_i32(body: &mut Bytes) -> Result<i32, PgError> {
    if body.remaining() < 4 {
        return Err(PgError::protocol("message too short"));
    }
    Ok(body.get_i32())
}

/// A message from a client after startup.
#[derive(Debug)]
pub(crate) enum Frontend {
    Query(String),
    Parse {
        name: String,
        query: String,
        types: Vec<u32>,
    },
    Bind {
        portal: String,
        statement: String,
        param_formats: Vec<i16>,
        params: Vec<Option<Bytes>>,
        result_formats: Vec<i16>,
    },
    Describe {
        portal: bool,
        name: String,
    },
    Execute {
        portal: String,
        max_rows: i32,
    },
    Close {
        portal: bool,
        name: String,
    },
    Sync,
    Flush,
    Terminate,
    /// A password or SASL message after authentication, which is a protocol violation.
    Password,
    /// COPY's messages, which the server ignores as PostgreSQL does outside COPY.
    CopyData,
    CopyDone,
    CopyFail,
    FunctionCall,
}

/// Reads a message's type and body; `None` if the client closed the connection.
pub(crate) async fn read_message<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<(u8, Bytes)>, PgError> {
    let mut head = [0u8; 5];
    match reader.read_exact(&mut head).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    if !(4..=MAX_MESSAGE_BYTES).contains(&len) {
        return Err(PgError::protocol("invalid message length"));
    }
    let mut body = BytesMut::zeroed(len - 4);
    reader.read_exact(&mut body).await?;
    Ok(Some((head[0], body.freeze())))
}

/// The message of type `tag` with `body`.
pub(crate) fn parse_frontend(tag: u8, mut body: Bytes) -> Result<Frontend, PgError> {
    Ok(match tag {
        b'Q' => Frontend::Query(read_cstr(&mut body)?),
        b'P' => {
            let name = read_cstr(&mut body)?;
            let query = read_cstr(&mut body)?;
            let count = get_i16(&mut body)?;
            let mut types = Vec::with_capacity(count.max(0) as usize);
            for _ in 0..count {
                types.push(get_i32(&mut body)? as u32);
            }
            Frontend::Parse { name, query, types }
        }
        b'B' => {
            let portal = read_cstr(&mut body)?;
            let statement = read_cstr(&mut body)?;
            let count = get_i16(&mut body)?;
            let mut param_formats = Vec::with_capacity(count.max(0) as usize);
            for _ in 0..count {
                param_formats.push(get_i16(&mut body)?);
            }
            let count = get_i16(&mut body)?;
            let mut params = Vec::with_capacity(count.max(0) as usize);
            for _ in 0..count {
                let len = get_i32(&mut body)?;
                if len < 0 {
                    params.push(None);
                } else {
                    let len = len as usize;
                    if body.remaining() < len {
                        return Err(PgError::protocol("a parameter is longer than its message"));
                    }
                    params.push(Some(body.split_to(len)));
                }
            }
            let count = get_i16(&mut body)?;
            let mut result_formats = Vec::with_capacity(count.max(0) as usize);
            for _ in 0..count {
                result_formats.push(get_i16(&mut body)?);
            }
            Frontend::Bind {
                portal,
                statement,
                param_formats,
                params,
                result_formats,
            }
        }
        b'D' | b'C' => {
            if body.remaining() < 1 {
                return Err(PgError::protocol("message too short"));
            }
            let kind = body.get_u8();
            let portal = match kind {
                b'P' => true,
                b'S' => false,
                _ => return Err(PgError::protocol("invalid Describe or Close kind")),
            };
            let name = read_cstr(&mut body)?;
            if tag == b'D' {
                Frontend::Describe { portal, name }
            } else {
                Frontend::Close { portal, name }
            }
        }
        b'E' => {
            let portal = read_cstr(&mut body)?;
            let max_rows = get_i32(&mut body)?;
            Frontend::Execute { portal, max_rows }
        }
        b'S' => Frontend::Sync,
        b'H' => Frontend::Flush,
        b'X' => Frontend::Terminate,
        b'p' => Frontend::Password,
        b'd' => Frontend::CopyData,
        b'c' => Frontend::CopyDone,
        b'f' => Frontend::CopyFail,
        b'F' => Frontend::FunctionCall,
        tag => {
            return Err(PgError::protocol(format!(
                "invalid frontend message type {}",
                char::from(tag).escape_default()
            )));
        }
    })
}

/// A field of a `RowDescription`.
#[derive(Clone, Debug)]
pub(crate) struct FieldDescription {
    pub name: String,
    pub table_oid: u32,
    pub column: i16,
    pub type_oid: u32,
    pub type_len: i16,
    pub type_modifier: i32,
    pub format: i16,
}

/// The messages the server has yet to send, written as they are made and sent by
/// [`Output::flush`].
#[derive(Default)]
pub(crate) struct Output {
    pub buf: BytesMut,
}

impl Output {
    /// Starts a message of type `tag`, whose length [`Output::end`] fills in.
    fn begin(&mut self, tag: u8) -> usize {
        self.buf.put_u8(tag);
        let at = self.buf.len();
        self.buf.put_i32(0);
        at
    }

    fn end(&mut self, at: usize) {
        let len = (self.buf.len() - at) as i32;
        self.buf[at..at + 4].copy_from_slice(&len.to_be_bytes());
    }

    fn put_cstr(&mut self, s: &str) {
        // A string with a NUL in it would end early; PostgreSQL never sends one.
        self.buf.put_slice(s.replace('\0', "").as_bytes());
        self.buf.put_u8(0);
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn authentication(&mut self, code: i32, data: &[u8]) {
        let at = self.begin(b'R');
        self.buf.put_i32(code);
        self.buf.put_slice(data);
        self.end(at);
    }

    pub fn authentication_sasl(&mut self, mechanisms: &[&str]) {
        let at = self.begin(b'R');
        self.buf.put_i32(10);
        for mechanism in mechanisms {
            self.put_cstr(mechanism);
        }
        self.buf.put_u8(0);
        self.end(at);
    }

    pub fn parameter_status(&mut self, name: &str, value: &str) {
        let at = self.begin(b'S');
        self.put_cstr(name);
        self.put_cstr(value);
        self.end(at);
    }

    pub fn backend_key_data(&mut self, pid: i32, secret: i32) {
        let at = self.begin(b'K');
        self.buf.put_i32(pid);
        self.buf.put_i32(secret);
        self.end(at);
    }

    pub fn negotiate_protocol_version(&mut self, minor: i32, options: &[String]) {
        let at = self.begin(b'v');
        self.buf.put_i32(minor);
        self.buf.put_i32(options.len() as i32);
        for option in options {
            self.put_cstr(option);
        }
        self.end(at);
    }

    pub fn ready_for_query(&mut self, status: u8) {
        let at = self.begin(b'Z');
        self.buf.put_u8(status);
        self.end(at);
    }

    pub fn row_description(&mut self, fields: &[FieldDescription]) {
        let at = self.begin(b'T');
        self.buf.put_i16(fields.len() as i16);
        for field in fields {
            self.put_cstr(&field.name);
            self.buf.put_u32(field.table_oid);
            self.buf.put_i16(field.column);
            self.buf.put_u32(field.type_oid);
            self.buf.put_i16(field.type_len);
            self.buf.put_i32(field.type_modifier);
            self.buf.put_i16(field.format);
        }
        self.end(at);
    }

    /// Starts a `DataRow` of `columns` values, which the caller appends with
    /// [`Output::put_value`] or [`Output::put_null`] before [`Output::end_data_row`].
    pub fn begin_data_row(&mut self, columns: usize) -> usize {
        let at = self.begin(b'D');
        self.buf.put_i16(columns as i16);
        at
    }

    pub fn end_data_row(&mut self, at: usize) {
        self.end(at);
    }

    pub fn put_null(&mut self) {
        self.buf.put_i32(-1);
    }

    /// Starts a value, which the caller writes into `buf` before [`Output::end_value`].
    pub fn begin_value(&mut self) -> usize {
        let at = self.buf.len();
        self.buf.put_i32(0);
        at
    }

    pub fn end_value(&mut self, at: usize) {
        let len = (self.buf.len() - at - 4) as i32;
        self.buf[at..at + 4].copy_from_slice(&len.to_be_bytes());
    }

    pub fn command_complete(&mut self, tag: &str) {
        let at = self.begin(b'C');
        self.put_cstr(tag);
        self.end(at);
    }

    pub fn empty_query_response(&mut self) {
        let at = self.begin(b'I');
        self.end(at);
    }

    pub fn error(&mut self, error: &PgError) {
        let tag = match error.severity {
            Severity::Error | Severity::Fatal => b'E',
            Severity::Warning | Severity::Notice => b'N',
        };
        let at = self.begin(tag);
        let severity = error.severity.as_str();
        self.buf.put_u8(b'S');
        self.put_cstr(severity);
        self.buf.put_u8(b'V');
        self.put_cstr(severity);
        self.buf.put_u8(b'C');
        self.put_cstr(error.code);
        self.buf.put_u8(b'M');
        self.put_cstr(&error.message);
        if let Some(detail) = &error.detail {
            self.buf.put_u8(b'D');
            self.put_cstr(detail);
        }
        if let Some(hint) = &error.hint {
            self.buf.put_u8(b'H');
            self.put_cstr(hint);
        }
        self.buf.put_u8(0);
        self.end(at);
    }

    pub fn parse_complete(&mut self) {
        let at = self.begin(b'1');
        self.end(at);
    }

    pub fn bind_complete(&mut self) {
        let at = self.begin(b'2');
        self.end(at);
    }

    pub fn close_complete(&mut self) {
        let at = self.begin(b'3');
        self.end(at);
    }

    pub fn no_data(&mut self) {
        let at = self.begin(b'n');
        self.end(at);
    }

    pub fn portal_suspended(&mut self) {
        let at = self.begin(b's');
        self.end(at);
    }

    pub fn parameter_description(&mut self, types: &[u32]) {
        let at = self.begin(b't');
        self.buf.put_i16(types.len() as i16);
        for oid in types {
            self.buf.put_u32(*oid);
        }
        self.end(at);
    }

    /// Sends what has been written.
    pub async fn flush<W: AsyncWrite + Unpin>(&mut self, writer: &mut W) -> std::io::Result<()> {
        if !self.buf.is_empty() {
            writer.write_all(&self.buf).await?;
            self.buf.clear();
        }
        writer.flush().await
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn a_bind_message_reads_its_parameters_and_formats() {
        let mut body = BytesMut::new();
        body.put_slice(b"p\0s\0");
        body.put_i16(1);
        body.put_i16(1);
        body.put_i16(2);
        body.put_i32(4);
        body.put_i32(7);
        body.put_i32(-1);
        body.put_i16(0);
        let Frontend::Bind {
            portal,
            statement,
            param_formats,
            params,
            result_formats,
        } = parse_frontend(b'B', body.freeze()).unwrap()
        else {
            panic!("not a Bind");
        };
        assert_eq!((portal.as_str(), statement.as_str()), ("p", "s"));
        assert_eq!(param_formats, vec![1]);
        assert_eq!(params, vec![Some(Bytes::from_static(&[0, 0, 0, 7])), None]);
        assert!(result_formats.is_empty());
    }

    #[test]
    fn messages_carry_their_lengths() {
        let mut out = Output::default();
        out.command_complete("SELECT 1");
        assert_eq!(&out.buf[..], b"C\0\0\0\x0dSELECT 1\0");
        let mut out = Output::default();
        let row = out.begin_data_row(1);
        let value = out.begin_value();
        out.buf.put_slice(b"42");
        out.end_value(value);
        out.end_data_row(row);
        assert_eq!(&out.buf[..], b"D\0\0\0\x0c\0\x01\0\0\0\x0242");
    }

    #[test]
    fn a_startup_packet_reads_its_parameters() {
        let mut body = BytesMut::new();
        body.put_u32(196_608);
        body.put_slice(b"user\0me\0database\0db\0\0");
        let Startup::Connect { minor, params } = parse_startup(body.freeze()).unwrap() else {
            panic!("not a startup packet");
        };
        assert_eq!(minor, 0);
        assert_eq!(
            params,
            vec![
                ("user".to_string(), "me".to_string()),
                ("database".to_string(), "db".to_string())
            ]
        );
    }
}
