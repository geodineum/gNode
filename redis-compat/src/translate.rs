//! Shared binary-safe translation bridge between `::redis` (`Value`, `Cmd`, `Pipeline`, `Msg`)
//! and `gnode_proxy` (`RespValue`, `rewrite_command`, `transform_reply`, `filter_pubsub_frame`).

use bytes::BytesMut;
use num_bigint::BigInt;

use ::redis::{ErrorKind, PushKind, RedisError, RedisResult, Value, VerbatimFormat};

use gnode_proxy::resp::{decode_frame, encode_command, extract_command_args, RespValue};
use gnode_proxy::rewrite::{
    filter_pubsub_frame, transform_reply, NamespacePolicy, ReplyTransform,
};

/// Convert a `::redis::Value` into a binary-safe `gnode_proxy::resp::RespValue`.
pub fn redis_value_to_resp(val: Value) -> RespValue {
    match val {
        Value::Nil => RespValue::Null,
        Value::Int(i) => RespValue::Integer(i),
        Value::BulkString(b) => RespValue::BulkString(b),
        Value::Array(items) => {
            RespValue::Array(items.into_iter().map(redis_value_to_resp).collect())
        }
        Value::SimpleString(s) => RespValue::SimpleString(s.into_bytes()),
        Value::Okay => RespValue::SimpleString(b"OK".to_vec()),
        Value::Map(pairs) => RespValue::Map(
            pairs
                .into_iter()
                .map(|(k, v)| (redis_value_to_resp(k), redis_value_to_resp(v)))
                .collect(),
        ),
        Value::Attribute { data, attributes } => RespValue::Attribute {
            attrs: attributes
                .into_iter()
                .map(|(k, v)| (redis_value_to_resp(k), redis_value_to_resp(v)))
                .collect(),
            data: Box::new(redis_value_to_resp(*data)),
        },
        Value::Set(items) => RespValue::Set(items.into_iter().map(redis_value_to_resp).collect()),
        Value::Double(f) => RespValue::Double(f),
        Value::Boolean(b) => RespValue::Boolean(b),
        Value::VerbatimString { format, text } => {
            let fmt_str = format.to_string();
            let b = fmt_str.as_bytes();
            let fmt_bytes = [
                b.first().copied().unwrap_or(b't'),
                b.get(1).copied().unwrap_or(b'x'),
                b.get(2).copied().unwrap_or(b't'),
            ];
            RespValue::VerbatimString {
                format: fmt_bytes,
                data: text.into_bytes(),
            }
        }
        Value::BigNumber(n) => RespValue::BigNumber(n.to_string().into_bytes()),
        Value::Push { kind, data } => {
            let mut items = Vec::with_capacity(data.len() + 1);
            items.push(RespValue::BulkString(kind.to_string().into_bytes()));
            items.extend(data.into_iter().map(redis_value_to_resp));
            RespValue::Push(items)
        }
        Value::ServerError(err) => {
            let msg = match err.details() {
                Some(d) => format!("{} {}", err.code(), d),
                None => err.code().to_string(),
            };
            RespValue::Error(msg.into_bytes())
        }
    }
}

/// Convert a `gnode_proxy::resp::RespValue` back into a `::redis::Value`.
pub fn resp_to_redis_value(val: RespValue) -> RedisResult<Value> {
    match val {
        RespValue::Null | RespValue::NullArray => Ok(Value::Nil),
        RespValue::Integer(i) => Ok(Value::Int(i)),
        RespValue::BulkString(b) => Ok(Value::BulkString(b)),
        RespValue::SimpleString(b) => {
            if b == b"OK" {
                Ok(Value::Okay)
            } else {
                Ok(Value::SimpleString(String::from_utf8_lossy(&b).into_owned()))
            }
        }
        RespValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(resp_to_redis_value(item)?);
            }
            Ok(Value::Array(out))
        }
        RespValue::Boolean(b) => Ok(Value::Boolean(b)),
        RespValue::Double(f) => Ok(Value::Double(f)),
        RespValue::BigNumber(b) => {
            let n = BigInt::parse_bytes(&b, 10).ok_or_else(|| {
                RedisError::from((
                    ErrorKind::ParseError,
                    "Invalid RESP3 BigNumber",
                    String::from_utf8_lossy(&b).into_owned(),
                ))
            })?;
            Ok(Value::BigNumber(n))
        }
        RespValue::Map(pairs) => {
            let mut out = Vec::with_capacity(pairs.len());
            for (k, v) in pairs {
                out.push((resp_to_redis_value(k)?, resp_to_redis_value(v)?));
            }
            Ok(Value::Map(out))
        }
        RespValue::Set(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(resp_to_redis_value(item)?);
            }
            Ok(Value::Set(out))
        }
        RespValue::Attribute { attrs, data } => {
            let mut out_attrs = Vec::with_capacity(attrs.len());
            for (k, v) in attrs {
                out_attrs.push((resp_to_redis_value(k)?, resp_to_redis_value(v)?));
            }
            Ok(Value::Attribute {
                data: Box::new(resp_to_redis_value(*data)?),
                attributes: out_attrs,
            })
        }
        RespValue::VerbatimString { format, data } => {
            let fmt = match &format {
                b"txt" => VerbatimFormat::Text,
                b"mkd" => VerbatimFormat::Markdown,
                other => VerbatimFormat::Unknown(String::from_utf8_lossy(other).into_owned()),
            };
            Ok(Value::VerbatimString {
                format: fmt,
                text: String::from_utf8_lossy(&data).into_owned(),
            })
        }
        RespValue::Push(items) => {
            let mut iter = items.into_iter();
            let kind = match iter.next() {
                Some(k) => parse_push_kind(k.as_bytes().unwrap_or_default()),
                None => PushKind::Other(String::new()),
            };
            let mut data = Vec::new();
            for item in iter {
                data.push(resp_to_redis_value(item)?);
            }
            Ok(Value::Push { kind, data })
        }
        RespValue::Error(e) | RespValue::BulkError(e) => {
            let mut raw = Vec::with_capacity(e.len() + 3);
            raw.push(b'-');
            raw.extend_from_slice(&e);
            raw.extend_from_slice(b"\r\n");
            ::redis::parse_redis_value(&raw)
        }
    }
}

fn parse_push_kind(bytes: &[u8]) -> PushKind {
    match String::from_utf8_lossy(bytes).to_ascii_lowercase().as_str() {
        "message" => PushKind::Message,
        "pmessage" => PushKind::PMessage,
        "smessage" => PushKind::SMessage,
        "subscribe" => PushKind::Subscribe,
        "psubscribe" => PushKind::PSubscribe,
        "ssubscribe" => PushKind::SSubscribe,
        "unsubscribe" => PushKind::Unsubscribe,
        "punsubscribe" => PushKind::PUnsubscribe,
        "sunsubscribe" => PushKind::SUnsubscribe,
        "invalidate" => PushKind::Invalidate,
        "disconnection" => PushKind::Disconnection,
        other => PushKind::Other(other.to_string()),
    }
}

/// Construct a `::redis::RedisError` for a command refused by `gnode-proxy::rewrite`.
pub fn refusal_error(msg: impl Into<String>) -> RedisError {
    let msg = msg.into();
    if msg.starts_with("WRONGPASS") {
        RedisError::from((
            ErrorKind::AuthenticationFailed,
            "Authentication refused by gnode-redis",
            msg,
        ))
    } else {
        RedisError::from((
            ErrorKind::ResponseError,
            "Command refused by gnode-redis namespace policy",
            msg,
        ))
    }
}

/// Parse one or more packed RESP command frames (e.g., from `Cmd::get_packed_command()` or
/// `Pipeline::get_packed_pipeline()`) into raw argument vectors.
pub fn parse_packed_commands(bytes: &[u8]) -> RedisResult<Vec<Vec<Vec<u8>>>> {
    let mut buf = BytesMut::from(bytes);
    let mut commands = Vec::new();
    while !buf.is_empty() {
        let Some(frame) = decode_frame(&mut buf).map_err(|e| {
            RedisError::from((
                ErrorKind::ParseError,
                "Failed to decode packed RESP command",
                e.to_string(),
            ))
        })?
        else {
            return Err(RedisError::from((
                ErrorKind::ParseError,
                "Incomplete packed RESP command",
            )));
        };
        let args = extract_command_args(&frame).map_err(|e| {
            RedisError::from((
                ErrorKind::ParseError,
                "Invalid packed RESP command frame",
                e.to_string(),
            ))
        })?;
        commands.push(args);
    }
    Ok(commands)
}

/// Build a binary-safe `::redis::Cmd` from raw argument byte vectors.
pub fn args_to_cmd(args: &[Vec<u8>]) -> ::redis::Cmd {
    let mut cmd = ::redis::Cmd::new();
    for arg in args {
        cmd.arg(arg.as_slice());
    }
    cmd
}

/// Encode raw argument byte vectors into packed RESP multibulk bytes.
pub fn args_to_packed(args: &[Vec<u8>]) -> Vec<u8> {
    let mut buf = BytesMut::new();
    encode_command(args, &mut buf);
    buf.to_vec()
}

/// Apply `ReplyTransform` to a `::redis::Value`, bypassing conversion when `ReplyTransform::None`.
pub fn transform_redis_value(
    val: Value,
    transform: ReplyTransform,
    policy: &NamespacePolicy,
) -> RedisResult<Value> {
    if matches!(transform, ReplyTransform::None) {
        return Ok(val);
    }
    let resp = redis_value_to_resp(val);
    let transformed = transform_reply(resp, transform, policy);
    resp_to_redis_value(transformed)
}

/// Filter and strip tenant prefix from an authentic `::redis::Msg`, reconstructing it via
/// `Msg::from_owned_value`. Returns `None` for any foreign channel or foreign `__keyevent@0__:` payload.
pub fn filter_and_strip_msg(msg: ::redis::Msg, policy: &NamespacePolicy) -> Option<::redis::Msg> {
    let channel: Vec<u8> = msg.get_channel().ok()?;
    let payload: Vec<u8> = msg.get_payload_bytes().to_vec();

    let frame = if msg.from_pattern() {
        let pattern: Vec<u8> = msg.get_pattern().ok()?;
        RespValue::Array(vec![
            RespValue::BulkString(b"pmessage".to_vec()),
            RespValue::BulkString(pattern),
            RespValue::BulkString(channel),
            RespValue::BulkString(payload),
        ])
    } else {
        RespValue::Array(vec![
            RespValue::BulkString(b"message".to_vec()),
            RespValue::BulkString(channel),
            RespValue::BulkString(payload),
        ])
    };

    let filtered = filter_pubsub_frame(frame, policy)?;
    let redis_val = resp_to_redis_value(filtered).ok()?;
    ::redis::Msg::from_owned_value(redis_val)
}

/// Case-insensitive ASCII equality helper.
pub fn eq_ascii_ci(a: &[u8], upper_b: &[u8]) -> bool {
    a.len() == upper_b.len()
        && a.iter()
            .zip(upper_b.iter())
            .all(|(&x, &y)| x.to_ascii_uppercase() == y)
}

/// Detect an atomic `Pipeline::atomic()` frame sequence (`MULTI`, inner..., `EXEC`).
pub fn is_atomic_pipeline(frames: &[Vec<Vec<u8>>], offset: usize, count: usize) -> bool {
    frames.len() >= 2
        && eq_ascii_ci(&frames[0][0], b"MULTI")
        && eq_ascii_ci(&frames[frames.len() - 1][0], b"EXEC")
        && offset == frames.len() - 1
        && count == 1
}

/// Parse a `SCAN` response `[cursor, [keys...]]` and return `(next_cursor, raw_tenant_keys)`.
pub fn extract_scan_page(
    val: Value,
    policy: &NamespacePolicy,
) -> RedisResult<(Vec<u8>, Vec<Vec<u8>>)> {
    let Value::Array(mut parts) = val else {
        return Err(RedisError::from((
            ErrorKind::ResponseError,
            "Unexpected SCAN response type",
        )));
    };
    if parts.len() != 2 {
        return Err(RedisError::from((
            ErrorKind::ResponseError,
            "Unexpected SCAN response length",
        )));
    }
    let keys_val = parts.pop().unwrap();
    let cursor_val = parts.pop().unwrap();
    let cursor = match cursor_val {
        Value::BulkString(b) => b,
        Value::SimpleString(s) => s.into_bytes(),
        Value::Int(i) => i.to_string().into_bytes(),
        _ => {
            return Err(RedisError::from((
                ErrorKind::ResponseError,
                "Unexpected SCAN cursor type",
            )));
        }
    };
    let mut keys = Vec::new();
    if let Value::Array(items) = keys_val {
        for item in items {
            let raw = match item {
                Value::BulkString(b) => b,
                Value::SimpleString(s) => s.into_bytes(),
                _ => continue,
            };
            if policy.strip_key(&raw).is_some() {
                keys.push(raw);
            }
        }
    }
    Ok((cursor, keys))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_redis_value_and_resp_value() {
        let cases = vec![
            Value::Nil,
            Value::Int(42),
            Value::Okay,
            Value::SimpleString("PONG".into()),
            Value::BulkString(vec![0, 1, 255, b'x']),
            Value::Boolean(true),
            Value::Double(2.5),
            Value::Array(vec![Value::Int(1), Value::BulkString(b"a".to_vec())]),
            Value::Map(vec![(
                Value::BulkString(b"k".to_vec()),
                Value::BulkString(b"v".to_vec()),
            )]),
            Value::Set(vec![Value::Int(7)]),
        ];

        for v in cases {
            let r = redis_value_to_resp(v.clone());
            let back = resp_to_redis_value(r).unwrap();
            assert_eq!(back, v);
        }
    }

    #[test]
    fn filter_and_strip_msg_drops_foreign_and_strips_own() {
        let pol = NamespacePolicy::new("app1").unwrap();

        let own = ::redis::Msg::from_owned_value(Value::Array(vec![
            Value::BulkString(b"message".to_vec()),
            Value::BulkString(b"{app1}:updates".to_vec()),
            Value::BulkString(b"payload".to_vec()),
        ]))
        .unwrap();
        let stripped = filter_and_strip_msg(own, &pol).unwrap();
        assert_eq!(stripped.get_channel_name(), "updates");
        assert_eq!(stripped.get_payload::<String>().unwrap(), "payload");

        let foreign = ::redis::Msg::from_owned_value(Value::Array(vec![
            Value::BulkString(b"message".to_vec()),
            Value::BulkString(b"{app2}:updates".to_vec()),
            Value::BulkString(b"secret".to_vec()),
        ]))
        .unwrap();
        assert!(filter_and_strip_msg(foreign, &pol).is_none());

        let foreign_ke = ::redis::Msg::from_owned_value(Value::Array(vec![
            Value::BulkString(b"message".to_vec()),
            Value::BulkString(b"__keyevent@0__:set".to_vec()),
            Value::BulkString(b"{app2}:secret".to_vec()),
        ]))
        .unwrap();
        assert!(filter_and_strip_msg(foreign_ke, &pol).is_none());

        let own_ke = ::redis::Msg::from_owned_value(Value::Array(vec![
            Value::BulkString(b"message".to_vec()),
            Value::BulkString(b"__keyevent@0__:set".to_vec()),
            Value::BulkString(b"{app1}:sess:1".to_vec()),
        ]))
        .unwrap();
        let stripped_ke = filter_and_strip_msg(own_ke, &pol).unwrap();
        assert_eq!(stripped_ke.get_channel_name(), "__keyevent@0__:set");
        assert_eq!(stripped_ke.get_payload::<String>().unwrap(), "sess:1");
    }
}
