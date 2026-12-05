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

/// A count of what follows in a message, which the protocol sends as an unsigned 16-bit number.
fn get_count(body: &mut Bytes) -> Result<usize, PgError> {
    if body.remaining() < 2 {
        return Err(PgError::protocol("message too short"));
    }
    Ok(usize::from(body.get_u16()))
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

/// The length of a message of type `tag` whose length field says `len`, if it is one a client may
/// send: within [`MAX_MESSAGE_BYTES`], and exactly 4 for a message that has no body.
pub(crate) fn check_length(tag: u8, len: usize) -> Result<(), PgError> {
    let valid = match tag {
        b'S' | b'H' | b'X' | b'c' => len == 4,
        // A kind and a name of at least its terminator.
        b'D' | b'C' => (6..=MAX_MESSAGE_BYTES).contains(&len),
        _ => (4..=MAX_MESSAGE_BYTES).contains(&len),
    };
    if valid {
        Ok(())
    } else {
        Err(PgError::protocol(format!(
            "invalid length {len} of a message of type {}",
            char::from(tag).escape_default()
        )))
    }
}

/// Reads a message's type and body; `None` if the client closed the connection. The body is
/// read as it arrives, so a length that the client does not follow with its bytes holds no
/// memory.
#[cfg(test)]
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
    check_length(head[0], len)?;
    let mut body = BytesMut::new();
    read_body(reader, &mut body, len - 4, |_| Ok(())).await?;
    Ok(Some((head[0], body.freeze())))
}

/// How much of a body is read at once.
const READ_CHUNK: usize = 64 * 1024;

/// Reads `len` bytes into `body` as they arrive, calling `account` with the size of each part
/// before reading it, which may refuse it.
pub(crate) async fn read_body<R: AsyncRead + Unpin>(
    reader: &mut R,
    body: &mut BytesMut,
    len: usize,
    mut account: impl FnMut(usize) -> Result<(), PgError>,
) -> Result<(), PgError> {
    while body.len() < len {
        let part = (len - body.len()).min(READ_CHUNK);
        account(part)?;
        body.reserve(part);
        let mut limited = (&mut *reader).take(part as u64);
        let mut read = 0;
        while read < part {
            let n = limited.read_buf(body).await?;
            if n == 0 {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
            read += n;
        }
    }
    Ok(())
}

/// The message of type `tag` with `body`, which it must use to its end.
pub(crate) fn parse_frontend(tag: u8, mut body: Bytes) -> Result<Frontend, PgError> {
    let message = match tag {
        b'Q' => Frontend::Query(read_cstr(&mut body)?),
        b'P' => {
            let name = read_cstr(&mut body)?;
            let query = read_cstr(&mut body)?;
            let count = get_count(&mut body)?;
            let mut types = Vec::with_capacity(count.min(body.remaining() / 4));
            for _ in 0..count {
                types.push(get_i32(&mut body)? as u32);
            }
            Frontend::Parse { name, query, types }
        }
        b'B' => {
            let portal = read_cstr(&mut body)?;
            let statement = read_cstr(&mut body)?;
            let count = get_count(&mut body)?;
            let mut param_formats = Vec::with_capacity(count.min(body.remaining() / 2));
            for _ in 0..count {
                param_formats.push(get_i16(&mut body)?);
            }
            let count = get_count(&mut body)?;
            let mut params = Vec::with_capacity(count.min(body.remaining() / 4));
            for _ in 0..count {
                let len = get_i32(&mut body)?;
                if len == -1 {
                    params.push(None);
                } else if len < 0 {
                    return Err(PgError::protocol(format!(
                        "invalid length {len} of a parameter value"
                    )));
                } else {
                    let len = len as usize;
                    if body.remaining() < len {
                        return Err(PgError::protocol("a parameter is longer than its message"));
                    }
                    params.push(Some(body.split_to(len)));
                }
            }
            let count = get_count(&mut body)?;
            let mut result_formats = Vec::with_capacity(count.min(body.remaining() / 2));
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
        b'c' => Frontend::CopyDone,
        // Messages whose bodies the endpoint does not read.
        b'p' => return Ok(Frontend::Password),
        b'd' => return Ok(Frontend::CopyData),
        b'f' => return Ok(Frontend::CopyFail),
        b'F' => return Ok(Frontend::FunctionCall),
        tag => {
            return Err(PgError::protocol(format!(
                "invalid frontend message type {}",
                char::from(tag).escape_default()
            )));
        }
    };
    if body.has_remaining() {
        return Err(PgError::protocol(format!(
            "invalid message format: {} bytes after the end of a message of type {}",
            body.remaining(),
            char::from(tag).escape_default()
        )));
    }
    Ok(message)
}

/// The count of `columns` as a `RowDescription` and a `DataRow` write it, or an error if it is
/// more than their 16-bit field holds.
pub(crate) fn check_columns(columns: usize) -> Result<i16, PgError> {
    i16::try_from(columns).map_err(|_| {
        PgError::new(
            crate::error::code::PROGRAM_LIMIT_EXCEEDED,
            format!(
                "a result has {columns} columns, more than the {} that PostgreSQL's protocol can describe",
                i16::MAX
            ),
        )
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

    /// Tells the client the newest protocol the server speaks, `3.minor`, and the protocol
    /// options it does not know.
    pub fn negotiate_protocol_version(&mut self, minor: u16, options: &[String]) {
        let at = self.begin(b'v');
        self.buf.put_u32(PROTOCOL_3 << 16 | u32::from(minor));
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

    pub fn row_description(&mut self, fields: &[FieldDescription]) -> Result<(), PgError> {
        let count = check_columns(fields.len())?;
        let at = self.begin(b'T');
        self.buf.put_i16(count);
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
        Ok(())
    }

    /// Starts a `DataRow` of `columns` values, which the caller appends with
    /// [`Output::put_value`] or [`Output::put_null`] before [`Output::end_data_row`].
    /// The count of `columns`, which [`check_columns`] must have accepted.
    pub fn begin_data_row(&mut self, columns: usize) -> usize {
        let at = self.begin(b'D');
        self.buf.put_i16(i16::try_from(columns).unwrap_or(i16::MAX));
        at
    }

    /// Ends the `DataRow` started at `at`, or takes it back if it is longer than a message may
    /// be, which fails: its length would not fit its field, and the client would read the rest
    /// of the row as messages.
    pub fn end_data_row(&mut self, at: usize) -> Result<(), PgError> {
        self.end_data_row_within(at, MAX_MESSAGE_BYTES)
    }

    fn end_data_row_within(&mut self, at: usize, max: usize) -> Result<(), PgError> {
        let len = self.buf.len() - at;
        if len > max {
            self.abandon_data_row(at);
            return Err(PgError::new(
                crate::error::code::PROGRAM_LIMIT_EXCEEDED,
                format!("a row of the result takes {len} bytes, more than the {max} a message may"),
            ));
        }
        self.end(at);
        Ok(())
    }

    /// Takes back a `DataRow` that [`Output::begin_data_row`] started at `at`, which could not
    /// be finished.
    pub fn abandon_data_row(&mut self, at: usize) {
        self.buf.truncate(at - 1);
    }

    /// Starts a value, which the caller writes into `buf` before [`Output::end_value`].
    #[cfg(test)]
    pub fn begin_value(&mut self) -> usize {
        let at = self.buf.len();
        self.buf.put_i32(0);
        at
    }

    #[cfg(test)]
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
        self.buf.put_u16(types.len() as u16);
        for oid in types {
            self.buf.put_u32(*oid);
        }
        self.end(at);
    }

    /// Sends what has been written. What was sent leaves the buffer as it goes, so a flush
    /// that is cancelled partway resumes where it stopped and never sends a byte twice.
    pub async fn flush<W: AsyncWrite + Unpin>(&mut self, writer: &mut W) -> std::io::Result<()> {
        while !self.buf.is_empty() {
            writer.write_all_buf(&mut self.buf).await?;
        }
        writer.flush().await
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use std::time::Duration;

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
        out.end_data_row(row).unwrap();
        assert_eq!(&out.buf[..], b"D\0\0\0\x0c\0\x01\0\0\0\x0242");
    }

    #[test]
    fn a_result_too_wide_or_a_row_too_long_for_a_message_is_refused() {
        assert_eq!(check_columns(32_767).unwrap(), i16::MAX);
        let error = check_columns(32_768).unwrap_err();
        assert_eq!(error.code, crate::error::code::PROGRAM_LIMIT_EXCEEDED);
        let mut out = Output::default();
        let fields = vec![
            FieldDescription {
                name: "c".to_string(),
                table_oid: 0,
                column: 0,
                type_oid: 25,
                type_len: -1,
                type_modifier: -1,
                format: 0,
            };
            40_000
        ];
        assert!(out.row_description(&fields).is_err());
        assert!(out.buf.is_empty());
        out.command_complete("SELECT 1");
        let before = out.buf.clone();
        let row = out.begin_data_row(1);
        out.buf.put_slice(&[0; 100]);
        let error = out.end_data_row_within(row, 100).unwrap_err();
        assert_eq!(error.code, crate::error::code::PROGRAM_LIMIT_EXCEEDED);
        assert_eq!(out.buf, before);
    }

    fn bind_body(params: &[i32], result_formats: &[i16]) -> BytesMut {
        let mut body = BytesMut::new();
        body.put_slice(b"\0\0");
        body.put_u16(0);
        body.put_u16(params.len() as u16);
        for len in params {
            body.put_i32(*len);
            body.put_slice(&vec![b'x'; (*len).max(0) as usize]);
        }
        body.put_u16(result_formats.len() as u16);
        for format in result_formats {
            body.put_i16(*format);
        }
        body
    }

    #[test]
    fn a_bind_message_counts_past_32767_parameters() {
        let body = bind_body(&vec![-1; 32_768], &[]);
        let Frontend::Bind { params, .. } = parse_frontend(b'B', body.freeze()).unwrap() else {
            panic!("not a Bind");
        };
        assert_eq!(params.len(), 32_768);
        assert!(params.iter().all(Option::is_none));
    }

    #[test]
    fn a_negative_parameter_length_other_than_null_is_refused() {
        let error = parse_frontend(b'B', bind_body(&[-2], &[]).freeze()).unwrap_err();
        assert_eq!(
            (error.severity, error.code),
            (Severity::Fatal, crate::error::code::PROTOCOL_VIOLATION)
        );
    }

    #[test]
    fn a_message_must_end_where_its_length_says() {
        let mut body = bind_body(&[1], &[0]);
        body.put_u8(0);
        assert!(parse_frontend(b'B', body.freeze()).is_err());
        assert!(parse_frontend(b'E', Bytes::from_static(b"\0\0\0\0\0\0")).is_err());
        assert!(check_length(b'S', 5).is_err());
        assert!(check_length(b'S', 4).is_ok());
        assert!(check_length(b'D', 5).is_err());
        assert!(check_length(b'Q', MAX_MESSAGE_BYTES + 1).is_err());
    }

    #[test]
    fn a_parse_message_counts_its_types_unsigned() {
        let mut body = BytesMut::new();
        body.put_slice(b"\0SELECT 1\0");
        body.put_u16(40_000);
        for _ in 0..40_000 {
            body.put_u32(23);
        }
        let Frontend::Parse { types, .. } = parse_frontend(b'P', body.freeze()).unwrap() else {
            panic!("not a Parse");
        };
        assert_eq!(types.len(), 40_000);
    }

    #[test]
    fn negotiation_names_protocol_3_0() {
        let mut out = Output::default();
        out.negotiate_protocol_version(0, &["_pq_.x".to_string()]);
        assert_eq!(&out.buf[..1], b"v");
        assert_eq!(&out.buf[5..9], &196_608u32.to_be_bytes());
        assert_eq!(&out.buf[9..13], &1u32.to_be_bytes());
    }

    #[test]
    fn an_abandoned_data_row_leaves_whole_messages() {
        let mut out = Output::default();
        out.command_complete("SELECT 1");
        let before = out.buf.clone();
        let row = out.begin_data_row(2);
        let value = out.begin_value();
        out.buf.put_slice(b"42");
        out.end_value(value);
        out.abandon_data_row(row);
        assert_eq!(out.buf, before);
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn a_cancelled_flush_never_sends_a_byte_twice() {
        runtime().block_on(async {
            let (mut writer, mut reader) = tokio::io::duplex(8);
            let mut out = Output::default();
            out.buf.put_slice(b"abcdefghijklmnop");
            let flushed =
                tokio::time::timeout(Duration::from_millis(50), out.flush(&mut writer)).await;
            assert!(flushed.is_err(), "the flush should wait for the reader");
            out.buf.put_slice(b"error");
            let read = tokio::spawn(async move {
                let mut all = Vec::new();
                reader.read_to_end(&mut all).await.unwrap();
                all
            });
            out.flush(&mut writer).await.unwrap();
            drop(writer);
            assert_eq!(read.await.unwrap(), b"abcdefghijklmnoperror");
        });
    }

    #[test]
    fn a_long_declared_message_is_read_as_its_bytes_arrive() {
        runtime().block_on(async {
            let mut input = Vec::new();
            input.push(b'Q');
            input.extend_from_slice(&(MAX_MESSAGE_BYTES as u32).to_be_bytes());
            input.extend_from_slice(b"SELECT 1\0");
            let mut accounted = 0;
            let mut reader = &input[5..];
            let mut body = BytesMut::new();
            let result = read_body(&mut reader, &mut body, MAX_MESSAGE_BYTES - 4, |part| {
                accounted += part;
                Ok(())
            })
            .await;
            assert!(result.is_err(), "the message ends early");
            assert!(body.capacity() <= 2 * READ_CHUNK, "{}", body.capacity());
            assert_eq!(accounted, READ_CHUNK);
            let mut reader = &input[..];
            assert!(read_message(&mut reader).await.is_err());
        });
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
