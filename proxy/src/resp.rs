//! Binary-safe RESP2 + RESP3 frame AST, incremental streaming decoder (multibulk + inline),
//! and wire encoder.

use bytes::{Buf, BufMut, BytesMut};
use thiserror::Error;

/// Maximum nesting depth allowed when decoding RESP frames to prevent stack exhaustion.
const MAX_NESTING_DEPTH: usize = 64;
/// Maximum bulk string payload size (512 MiB, matching ValKey's proto-max-bulk-len).
const MAX_BULK_LEN: usize = 512 * 1024 * 1024;

/// Errors returned while decoding or inspecting RESP frames.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RespError {
    #[error("invalid RESP prefix byte: 0x{0:02x}")]
    InvalidPrefix(u8),
    #[error("invalid integer in RESP frame: {0}")]
    InvalidInteger(String),
    #[error("invalid float in RESP frame: {0}")]
    InvalidFloat(String),
    #[error("invalid boolean in RESP frame: {0}")]
    InvalidBoolean(String),
    #[error("invalid length in RESP frame: {0}")]
    InvalidLength(i64),
    #[error("invalid inline command syntax: {0}")]
    InvalidInline(String),
    #[error("RESP protocol error: {0}")]
    Protocol(String),
    #[error("invalid command frame: {0}")]
    InvalidCommand(String),
    #[error("maximum RESP nesting depth exceeded")]
    MaxDepthExceeded,
}

/// Complete binary-safe RESP2 + RESP3 value AST.
#[derive(Debug, Clone, PartialEq)]
pub enum RespValue {
    /// RESP2/3 Simple String (`+<bytes>\r\n`).
    SimpleString(Vec<u8>),
    /// RESP2/3 Simple Error (`-<bytes>\r\n`).
    Error(Vec<u8>),
    /// RESP2/3 Integer (`:<i64>\r\n`).
    Integer(i64),
    /// RESP2/3 Bulk String (`$<len>\r\n<bytes>\r\n`).
    BulkString(Vec<u8>),
    /// RESP2 Bulk Null (`$-1\r\n`) or RESP3 Null (`_\r\n`).
    Null,
    /// RESP2/3 Array (`*<len>\r\n...`).
    Array(Vec<RespValue>),
    /// RESP2 Null Array (`*-1\r\n`).
    NullArray,
    /// RESP3 Boolean (`#t\r\n` or `#f\r\n`).
    Boolean(bool),
    /// RESP3 Double (`,<f64>\r\n`).
    Double(f64),
    /// RESP3 BigNumber (`(<digits>\r\n`).
    BigNumber(Vec<u8>),
    /// RESP3 Bulk Error (`!<len>\r\n<bytes>\r\n`).
    BulkError(Vec<u8>),
    /// RESP3 Verbatim String (`=<len>\r\n<3-byte-fmt>:<data>\r\n`).
    VerbatimString { format: [u8; 3], data: Vec<u8> },
    /// RESP3 Map (`%<pairs>\r\n<k><v>...`).
    Map(Vec<(RespValue, RespValue)>),
    /// RESP3 Set (`~<len>\r\n...`).
    Set(Vec<RespValue>),
    /// RESP3 Attribute (`|<pairs>\r\n<k><v>...<data>`).
    Attribute {
        attrs: Vec<(RespValue, RespValue)>,
        data: Box<RespValue>,
    },
    /// RESP3 Push (`><len>\r\n...`).
    Push(Vec<RespValue>),
}

impl RespValue {
    /// Convenience helper for an `+OK` simple string.
    pub fn ok() -> Self {
        Self::SimpleString(b"OK".to_vec())
    }

    /// Convenience helper for an error frame (`-<msg>`).
    pub fn err(msg: impl Into<Vec<u8>>) -> Self {
        Self::Error(msg.into())
    }

    /// Extract raw bytes if this value is a string-like variant.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            RespValue::BulkString(b)
            | RespValue::SimpleString(b)
            | RespValue::Error(b)
            | RespValue::BulkError(b)
            | RespValue::BigNumber(b) => Some(b.as_slice()),
            RespValue::VerbatimString { data, .. } => Some(data.as_slice()),
            _ => None,
        }
    }

    /// Check if this value is an error (`Error` or `BulkError`).
    pub fn is_error(&self) -> bool {
        matches!(self, RespValue::Error(_) | RespValue::BulkError(_))
    }
}

/// Internal parse outcome distinguishing incomplete buffer from protocol error.
enum ParseStatus<T> {
    Complete(T, usize),
    Incomplete,
}

/// Incrementally decode one RESP2/RESP3 frame or inline command from `buf`.
///
/// If the buffer does not yet contain a complete frame, `buf` is left untouched and `Ok(None)`
/// is returned. Once a complete frame is parsed, its bytes are consumed from `buf`.
pub fn decode_frame(buf: &mut BytesMut) -> Result<Option<RespValue>, RespError> {
    // Skip leading empty inline lines (`\r\n` or `\n`) that Redis/ValKey clients may send.
    while !buf.is_empty() {
        if buf.starts_with(b"\r\n") {
            buf.advance(2);
        } else if buf[0] == b'\n' {
            buf.advance(1);
        } else {
            break;
        }
    }

    if buf.is_empty() {
        return Ok(None);
    }

    let first = buf[0];
    let parsed = if is_resp_prefix(first) {
        parse_value(&buf[..], 0, 0)?
    } else {
        parse_inline(&buf[..])?
    };

    match parsed {
        ParseStatus::Complete(val, consumed) => {
            buf.advance(consumed);
            Ok(Some(val))
        }
        ParseStatus::Incomplete => Ok(None),
    }
}

/// Decode one RESP2/RESP3 frame from upstream (does not allow inline commands).
pub fn decode_resp_frame(buf: &mut BytesMut) -> Result<Option<RespValue>, RespError> {
    if buf.is_empty() {
        return Ok(None);
    }
    match parse_value(&buf[..], 0, 0)? {
        ParseStatus::Complete(val, consumed) => {
            buf.advance(consumed);
            Ok(Some(val))
        }
        ParseStatus::Incomplete => Ok(None),
    }
}

fn is_resp_prefix(b: u8) -> bool {
    matches!(
        b,
        b'+' | b'-'
            | b':'
            | b'$'
            | b'*'
            | b'_'
            | b'#'
            | b','
            | b'('
            | b'!'
            | b'='
            | b'%'
            | b'~'
            | b'|'
            | b'>'
    )
}

/// Find `\r\n` starting from `start`. Returns `(line_end_index, next_pos_after_crlf)`.
fn find_crlf(data: &[u8], start: usize) -> Option<(usize, usize)> {
    let slice = &data[start..];
    for i in 0..slice.len().saturating_sub(1) {
        if slice[i] == b'\r' && slice[i + 1] == b'\n' {
            return Some((start + i, start + i + 2));
        }
    }
    None
}

fn parse_i64(bytes: &[u8]) -> Result<i64, RespError> {
    let s = std::str::from_utf8(bytes)
        .map_err(|_| RespError::InvalidInteger(String::from_utf8_lossy(bytes).into_owned()))?;
    s.parse::<i64>()
        .map_err(|_| RespError::InvalidInteger(s.to_string()))
}

fn parse_value(
    data: &[u8],
    pos: usize,
    depth: usize,
) -> Result<ParseStatus<RespValue>, RespError> {
    if depth > MAX_NESTING_DEPTH {
        return Err(RespError::MaxDepthExceeded);
    }
    if pos >= data.len() {
        return Ok(ParseStatus::Incomplete);
    }

    let prefix = data[pos];
    let body_start = pos + 1;

    match prefix {
        b'+' => {
            let Some((end, next)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            Ok(ParseStatus::Complete(
                RespValue::SimpleString(data[body_start..end].to_vec()),
                next,
            ))
        }
        b'-' => {
            let Some((end, next)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            Ok(ParseStatus::Complete(
                RespValue::Error(data[body_start..end].to_vec()),
                next,
            ))
        }
        b':' => {
            let Some((end, next)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            let n = parse_i64(&data[body_start..end])?;
            Ok(ParseStatus::Complete(RespValue::Integer(n), next))
        }
        b'$' => {
            let Some((end, next)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            let len = parse_i64(&data[body_start..end])?;
            if len == -1 {
                return Ok(ParseStatus::Complete(RespValue::Null, next));
            }
            if len < -1 {
                return Err(RespError::InvalidLength(len));
            }
            let len = len as usize;
            if len > MAX_BULK_LEN {
                return Err(RespError::InvalidLength(len as i64));
            }
            let payload_end = next
                .checked_add(len)
                .and_then(|v| v.checked_add(2))
                .ok_or(RespError::InvalidLength(len as i64))?;
            if data.len() < payload_end {
                return Ok(ParseStatus::Incomplete);
            }
            if data[next + len] != b'\r' || data[next + len + 1] != b'\n' {
                return Err(RespError::Protocol(
                    "bulk string missing trailing CRLF".into(),
                ));
            }
            Ok(ParseStatus::Complete(
                RespValue::BulkString(data[next..next + len].to_vec()),
                payload_end,
            ))
        }
        b'!' => {
            let Some((end, next)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            let len = parse_i64(&data[body_start..end])?;
            if len < 0 || (len as usize) > MAX_BULK_LEN {
                return Err(RespError::InvalidLength(len));
            }
            let len = len as usize;
            let payload_end = next
                .checked_add(len)
                .and_then(|v| v.checked_add(2))
                .ok_or(RespError::InvalidLength(len as i64))?;
            if data.len() < payload_end {
                return Ok(ParseStatus::Incomplete);
            }
            if data[next + len] != b'\r' || data[next + len + 1] != b'\n' {
                return Err(RespError::Protocol(
                    "bulk error missing trailing CRLF".into(),
                ));
            }
            Ok(ParseStatus::Complete(
                RespValue::BulkError(data[next..next + len].to_vec()),
                payload_end,
            ))
        }
        b'=' => {
            let Some((end, next)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            let len = parse_i64(&data[body_start..end])?;
            if len < 4 || (len as usize) > MAX_BULK_LEN {
                return Err(RespError::InvalidLength(len));
            }
            let len = len as usize;
            let payload_end = next
                .checked_add(len)
                .and_then(|v| v.checked_add(2))
                .ok_or(RespError::InvalidLength(len as i64))?;
            if data.len() < payload_end {
                return Ok(ParseStatus::Incomplete);
            }
            if data[next + len] != b'\r' || data[next + len + 1] != b'\n' {
                return Err(RespError::Protocol(
                    "verbatim string missing trailing CRLF".into(),
                ));
            }
            let payload = &data[next..next + len];
            if payload[3] != b':' {
                return Err(RespError::Protocol(
                    "verbatim string missing ':' after 3-byte format".into(),
                ));
            }
            let format = [payload[0], payload[1], payload[2]];
            Ok(ParseStatus::Complete(
                RespValue::VerbatimString {
                    format,
                    data: payload[4..].to_vec(),
                },
                payload_end,
            ))
        }
        b'*' => {
            let Some((end, mut cur)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            let len = parse_i64(&data[body_start..end])?;
            if len == -1 {
                return Ok(ParseStatus::Complete(RespValue::NullArray, cur));
            }
            if len < -1 {
                return Err(RespError::InvalidLength(len));
            }
            let len = len as usize;
            let mut items = Vec::with_capacity(len.min(1024));
            for _ in 0..len {
                match parse_value(data, cur, depth + 1)? {
                    ParseStatus::Complete(v, next_cur) => {
                        items.push(v);
                        cur = next_cur;
                    }
                    ParseStatus::Incomplete => return Ok(ParseStatus::Incomplete),
                }
            }
            Ok(ParseStatus::Complete(RespValue::Array(items), cur))
        }
        b'_' => {
            let Some((end, next)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            if end != body_start {
                return Err(RespError::Protocol(
                    "RESP3 null must have empty payload".into(),
                ));
            }
            Ok(ParseStatus::Complete(RespValue::Null, next))
        }
        b'#' => {
            let Some((end, next)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            match &data[body_start..end] {
                b"t" => Ok(ParseStatus::Complete(RespValue::Boolean(true), next)),
                b"f" => Ok(ParseStatus::Complete(RespValue::Boolean(false), next)),
                other => Err(RespError::InvalidBoolean(
                    String::from_utf8_lossy(other).into_owned(),
                )),
            }
        }
        b',' => {
            let Some((end, next)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            let s = std::str::from_utf8(&data[body_start..end]).map_err(|_| {
                RespError::InvalidFloat(
                    String::from_utf8_lossy(&data[body_start..end]).into_owned(),
                )
            })?;
            let f = match s {
                "inf" | "+inf" => f64::INFINITY,
                "-inf" => f64::NEG_INFINITY,
                "nan" | "-nan" | "+nan" => f64::NAN,
                _ => s
                    .parse::<f64>()
                    .map_err(|_| RespError::InvalidFloat(s.to_string()))?,
            };
            Ok(ParseStatus::Complete(RespValue::Double(f), next))
        }
        b'(' => {
            let Some((end, next)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            Ok(ParseStatus::Complete(
                RespValue::BigNumber(data[body_start..end].to_vec()),
                next,
            ))
        }
        b'%' => {
            let Some((end, mut cur)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            let len = parse_i64(&data[body_start..end])?;
            if len < 0 {
                return Err(RespError::InvalidLength(len));
            }
            let len = len as usize;
            let mut pairs = Vec::with_capacity(len.min(1024));
            for _ in 0..len {
                let k = match parse_value(data, cur, depth + 1)? {
                    ParseStatus::Complete(v, next_cur) => {
                        cur = next_cur;
                        v
                    }
                    ParseStatus::Incomplete => return Ok(ParseStatus::Incomplete),
                };
                let v = match parse_value(data, cur, depth + 1)? {
                    ParseStatus::Complete(v, next_cur) => {
                        cur = next_cur;
                        v
                    }
                    ParseStatus::Incomplete => return Ok(ParseStatus::Incomplete),
                };
                pairs.push((k, v));
            }
            Ok(ParseStatus::Complete(RespValue::Map(pairs), cur))
        }
        b'~' => {
            let Some((end, mut cur)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            let len = parse_i64(&data[body_start..end])?;
            if len < 0 {
                return Err(RespError::InvalidLength(len));
            }
            let len = len as usize;
            let mut items = Vec::with_capacity(len.min(1024));
            for _ in 0..len {
                match parse_value(data, cur, depth + 1)? {
                    ParseStatus::Complete(v, next_cur) => {
                        items.push(v);
                        cur = next_cur;
                    }
                    ParseStatus::Incomplete => return Ok(ParseStatus::Incomplete),
                }
            }
            Ok(ParseStatus::Complete(RespValue::Set(items), cur))
        }
        b'|' => {
            let Some((end, mut cur)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            let len = parse_i64(&data[body_start..end])?;
            if len < 0 {
                return Err(RespError::InvalidLength(len));
            }
            let len = len as usize;
            let mut attrs = Vec::with_capacity(len.min(256));
            for _ in 0..len {
                let k = match parse_value(data, cur, depth + 1)? {
                    ParseStatus::Complete(v, next_cur) => {
                        cur = next_cur;
                        v
                    }
                    ParseStatus::Incomplete => return Ok(ParseStatus::Incomplete),
                };
                let v = match parse_value(data, cur, depth + 1)? {
                    ParseStatus::Complete(v, next_cur) => {
                        cur = next_cur;
                        v
                    }
                    ParseStatus::Incomplete => return Ok(ParseStatus::Incomplete),
                };
                attrs.push((k, v));
            }
            let inner = match parse_value(data, cur, depth + 1)? {
                ParseStatus::Complete(v, next_cur) => {
                    cur = next_cur;
                    v
                }
                ParseStatus::Incomplete => return Ok(ParseStatus::Incomplete),
            };
            Ok(ParseStatus::Complete(
                RespValue::Attribute {
                    attrs,
                    data: Box::new(inner),
                },
                cur,
            ))
        }
        b'>' => {
            let Some((end, mut cur)) = find_crlf(data, body_start) else {
                return Ok(ParseStatus::Incomplete);
            };
            let len = parse_i64(&data[body_start..end])?;
            if len < 0 {
                return Err(RespError::InvalidLength(len));
            }
            let len = len as usize;
            let mut items = Vec::with_capacity(len.min(1024));
            for _ in 0..len {
                match parse_value(data, cur, depth + 1)? {
                    ParseStatus::Complete(v, next_cur) => {
                        items.push(v);
                        cur = next_cur;
                    }
                    ParseStatus::Incomplete => return Ok(ParseStatus::Incomplete),
                }
            }
            Ok(ParseStatus::Complete(RespValue::Push(items), cur))
        }
        other => Err(RespError::InvalidPrefix(other)),
    }
}

/// Parse an inline Redis command line (`PING\r\n`, `SET "a b" 'c'\r\n`).
fn parse_inline(data: &[u8]) -> Result<ParseStatus<RespValue>, RespError> {
    let Some(nl_pos) = data.iter().position(|&b| b == b'\n') else {
        return Ok(ParseStatus::Incomplete);
    };
    let line_end = if nl_pos > 0 && data[nl_pos - 1] == b'\r' {
        nl_pos - 1
    } else {
        nl_pos
    };
    let line = &data[..line_end];
    let tokens = split_inline_args(line)?;
    let arr = tokens.into_iter().map(RespValue::BulkString).collect();
    Ok(ParseStatus::Complete(RespValue::Array(arr), nl_pos + 1))
}

fn split_inline_args(line: &[u8]) -> Result<Vec<Vec<u8>>, RespError> {
    let mut args = Vec::new();
    let mut i = 0;
    let len = line.len();

    while i < len {
        while i < len && (line[i] == b' ' || line[i] == b'\t') {
            i += 1;
        }
        if i >= len {
            break;
        }

        let mut token = Vec::new();
        if line[i] == b'"' {
            i += 1;
            let mut closed = false;
            while i < len {
                match line[i] {
                    b'"' => {
                        i += 1;
                        closed = true;
                        break;
                    }
                    b'\\' => {
                        i += 1;
                        if i >= len {
                            return Err(RespError::InvalidInline(
                                "unterminated escape in double-quoted token".into(),
                            ));
                        }
                        match line[i] {
                            b'n' => {
                                token.push(b'\n');
                                i += 1;
                            }
                            b'r' => {
                                token.push(b'\r');
                                i += 1;
                            }
                            b't' => {
                                token.push(b'\t');
                                i += 1;
                            }
                            b'b' => {
                                token.push(0x08);
                                i += 1;
                            }
                            b'a' => {
                                token.push(0x07);
                                i += 1;
                            }
                            b'x' if i + 2 < len => {
                                if let (Some(hi), Some(lo)) =
                                    (hex_val(line[i + 1]), hex_val(line[i + 2]))
                                {
                                    token.push((hi << 4) | lo);
                                    i += 3;
                                } else {
                                    token.push(b'x');
                                    i += 1;
                                }
                            }
                            other => {
                                token.push(other);
                                i += 1;
                            }
                        }
                    }
                    other => {
                        token.push(other);
                        i += 1;
                    }
                }
            }
            if !closed {
                return Err(RespError::InvalidInline("unclosed double quote".into()));
            }
            if i < len && line[i] != b' ' && line[i] != b'\t' {
                return Err(RespError::InvalidInline(
                    "missing whitespace after closing quote".into(),
                ));
            }
        } else if line[i] == b'\'' {
            i += 1;
            let mut closed = false;
            while i < len {
                if line[i] == b'\'' {
                    i += 1;
                    closed = true;
                    break;
                } else if line[i] == b'\\' && i + 1 < len && line[i + 1] == b'\'' {
                    token.push(b'\'');
                    i += 2;
                } else {
                    token.push(line[i]);
                    i += 1;
                }
            }
            if !closed {
                return Err(RespError::InvalidInline("unclosed single quote".into()));
            }
            if i < len && line[i] != b' ' && line[i] != b'\t' {
                return Err(RespError::InvalidInline(
                    "missing whitespace after closing quote".into(),
                ));
            }
        } else {
            while i < len && line[i] != b' ' && line[i] != b'\t' {
                token.push(line[i]);
                i += 1;
            }
        }
        args.push(token);
    }

    Ok(args)
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Encode a `RespValue` into `buf` (uses RESP2 `$-1\r\n` for `Null` for universal compatibility).
pub fn encode_frame(value: &RespValue, buf: &mut BytesMut) {
    encode_frame_with_protocol(value, buf, false);
}

/// Encode a `RespValue` into `buf`, emitting RESP3 `_\r\n` for `Null` when `resp3 == true`.
pub fn encode_frame_with_protocol(value: &RespValue, buf: &mut BytesMut, resp3: bool) {
    match value {
        RespValue::SimpleString(s) => {
            buf.put_u8(b'+');
            buf.extend_from_slice(s);
            buf.extend_from_slice(b"\r\n");
        }
        RespValue::Error(e) => {
            buf.put_u8(b'-');
            buf.extend_from_slice(e);
            buf.extend_from_slice(b"\r\n");
        }
        RespValue::Integer(n) => {
            buf.put_u8(b':');
            buf.extend_from_slice(n.to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
        }
        RespValue::BulkString(b) => {
            buf.put_u8(b'$');
            buf.extend_from_slice(b.len().to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
            buf.extend_from_slice(b);
            buf.extend_from_slice(b"\r\n");
        }
        RespValue::Null => {
            if resp3 {
                buf.extend_from_slice(b"_\r\n");
            } else {
                buf.extend_from_slice(b"$-1\r\n");
            }
        }
        RespValue::Array(items) => {
            buf.put_u8(b'*');
            buf.extend_from_slice(items.len().to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
            for item in items {
                encode_frame_with_protocol(item, buf, resp3);
            }
        }
        RespValue::NullArray => {
            if resp3 {
                buf.extend_from_slice(b"_\r\n");
            } else {
                buf.extend_from_slice(b"*-1\r\n");
            }
        }
        RespValue::Boolean(b) => {
            buf.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" });
        }
        RespValue::Double(f) => {
            buf.put_u8(b',');
            if f.is_nan() {
                buf.extend_from_slice(b"nan");
            } else if *f == f64::INFINITY {
                buf.extend_from_slice(b"inf");
            } else if *f == f64::NEG_INFINITY {
                buf.extend_from_slice(b"-inf");
            } else {
                buf.extend_from_slice(f.to_string().as_bytes());
            }
            buf.extend_from_slice(b"\r\n");
        }
        RespValue::BigNumber(b) => {
            buf.put_u8(b'(');
            buf.extend_from_slice(b);
            buf.extend_from_slice(b"\r\n");
        }
        RespValue::BulkError(e) => {
            buf.put_u8(b'!');
            buf.extend_from_slice(e.len().to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
            buf.extend_from_slice(e);
            buf.extend_from_slice(b"\r\n");
        }
        RespValue::VerbatimString { format, data } => {
            let total_len = 4 + data.len();
            buf.put_u8(b'=');
            buf.extend_from_slice(total_len.to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
            buf.extend_from_slice(format);
            buf.put_u8(b':');
            buf.extend_from_slice(data);
            buf.extend_from_slice(b"\r\n");
        }
        RespValue::Map(pairs) => {
            buf.put_u8(b'%');
            buf.extend_from_slice(pairs.len().to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
            for (k, v) in pairs {
                encode_frame_with_protocol(k, buf, resp3);
                encode_frame_with_protocol(v, buf, resp3);
            }
        }
        RespValue::Set(items) => {
            buf.put_u8(b'~');
            buf.extend_from_slice(items.len().to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
            for item in items {
                encode_frame_with_protocol(item, buf, resp3);
            }
        }
        RespValue::Attribute { attrs, data } => {
            buf.put_u8(b'|');
            buf.extend_from_slice(attrs.len().to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
            for (k, v) in attrs {
                encode_frame_with_protocol(k, buf, resp3);
                encode_frame_with_protocol(v, buf, resp3);
            }
            encode_frame_with_protocol(data, buf, resp3);
        }
        RespValue::Push(items) => {
            buf.put_u8(b'>');
            buf.extend_from_slice(items.len().to_string().as_bytes());
            buf.extend_from_slice(b"\r\n");
            for item in items {
                encode_frame_with_protocol(item, buf, resp3);
            }
        }
    }
}

/// Encode raw command arguments directly as a RESP multibulk array.
pub fn encode_command(args: &[Vec<u8>], buf: &mut BytesMut) {
    buf.put_u8(b'*');
    buf.extend_from_slice(args.len().to_string().as_bytes());
    buf.extend_from_slice(b"\r\n");
    for arg in args {
        buf.put_u8(b'$');
        buf.extend_from_slice(arg.len().to_string().as_bytes());
        buf.extend_from_slice(b"\r\n");
        buf.extend_from_slice(arg);
        buf.extend_from_slice(b"\r\n");
    }
}

/// Extract command arguments from a decoded RESP command frame.
pub fn extract_command_args(frame: &RespValue) -> Result<Vec<Vec<u8>>, RespError> {
    match frame {
        RespValue::Array(items) => {
            if items.is_empty() {
                return Err(RespError::InvalidCommand("empty command array".into()));
            }
            let mut args = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    RespValue::BulkString(b) | RespValue::SimpleString(b) => args.push(b.clone()),
                    RespValue::Integer(n) => args.push(n.to_string().into_bytes()),
                    RespValue::VerbatimString { data, .. } => args.push(data.clone()),
                    other => {
                        return Err(RespError::InvalidCommand(format!(
                            "unexpected argument type in command array: {other:?}"
                        )));
                    }
                }
            }
            Ok(args)
        }
        other => Err(RespError::InvalidCommand(format!(
            "command frame must be an Array, got {other:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_all_resp2_and_resp3_types() {
        let cases = vec![
            RespValue::SimpleString(b"OK".to_vec()),
            RespValue::Error(b"ERR something failed".to_vec()),
            RespValue::Integer(-42),
            RespValue::BulkString(b"binary\x00\xff\r\ndata".to_vec()),
            RespValue::Null,
            RespValue::NullArray,
            RespValue::Array(vec![
                RespValue::BulkString(b"SET".to_vec()),
                RespValue::BulkString(b"k".to_vec()),
                RespValue::BulkString(b"v".to_vec()),
            ]),
            RespValue::Boolean(true),
            RespValue::Boolean(false),
            RespValue::Double(3.14159),
            RespValue::Double(f64::INFINITY),
            RespValue::Double(f64::NEG_INFINITY),
            RespValue::BigNumber(b"3492890328409238509324850943850943825024385".to_vec()),
            RespValue::BulkError(b"SYNTAX invalid syntax".to_vec()),
            RespValue::VerbatimString {
                format: *b"txt",
                data: b"Some string".to_vec(),
            },
            RespValue::Map(vec![
                (RespValue::BulkString(b"k1".to_vec()), RespValue::Integer(1)),
                (
                    RespValue::BulkString(b"k2".to_vec()),
                    RespValue::Boolean(true),
                ),
            ]),
            RespValue::Set(vec![
                RespValue::BulkString(b"a".to_vec()),
                RespValue::BulkString(b"b".to_vec()),
            ]),
            RespValue::Attribute {
                attrs: vec![(
                    RespValue::SimpleString(b"ttl".to_vec()),
                    RespValue::Integer(120),
                )],
                data: Box::new(RespValue::BulkString(b"val".to_vec())),
            },
            RespValue::Push(vec![
                RespValue::BulkString(b"message".to_vec()),
                RespValue::BulkString(b"ch".to_vec()),
                RespValue::BulkString(b"payload".to_vec()),
            ]),
        ];

        for val in cases {
            let mut buf = BytesMut::new();
            encode_frame(&val, &mut buf);
            let decoded = decode_frame(&mut buf).unwrap().unwrap();
            assert_eq!(decoded, val);
            assert!(buf.is_empty());
        }
    }

    #[test]
    fn incremental_partial_reads_preserve_buffer() {
        let frame = RespValue::Attribute {
            attrs: vec![(
                RespValue::BulkString(b"meta".to_vec()),
                RespValue::Integer(7),
            )],
            data: Box::new(RespValue::Map(vec![(
                RespValue::BulkString(b"stream".to_vec()),
                RespValue::Array(vec![RespValue::BulkString(b"\x00\xfe\xff".to_vec())]),
            )])),
        };
        let mut full = BytesMut::new();
        encode_frame(&frame, &mut full);

        let mut incoming = BytesMut::new();
        for (idx, &byte) in full.iter().enumerate() {
            incoming.put_u8(byte);
            let res = decode_frame(&mut incoming).unwrap();
            if idx + 1 < full.len() {
                assert!(res.is_none(), "expected Incomplete at byte {idx}");
            } else {
                assert_eq!(res, Some(frame.clone()));
                assert!(incoming.is_empty());
            }
        }
    }

    #[test]
    fn inline_commands_and_quotes() {
        let mut buf = BytesMut::from(&b"PING\r\nSET \"hello world\" 'it\\'s ok'\r\n"[..]);
        let f1 = decode_frame(&mut buf).unwrap().unwrap();
        assert_eq!(extract_command_args(&f1).unwrap(), vec![b"PING".to_vec()]);
        let f2 = decode_frame(&mut buf).unwrap().unwrap();
        assert_eq!(
            extract_command_args(&f2).unwrap(),
            vec![
                b"SET".to_vec(),
                b"hello world".to_vec(),
                b"it's ok".to_vec()
            ]
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn resp3_null_and_nan_decode() {
        let mut buf = BytesMut::from(&b"_\r\n,nan\r\n"[..]);
        assert_eq!(decode_frame(&mut buf).unwrap(), Some(RespValue::Null));
        match decode_frame(&mut buf).unwrap() {
            Some(RespValue::Double(f)) => assert!(f.is_nan()),
            other => panic!("expected NaN double, got {other:?}"),
        }
    }
}
