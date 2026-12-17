//! Namespace policy, command key/channel rewriting, reply stripping, and Pub/Sub frame filtering.
//!
//! Single source of truth used by both `gnode-proxy` (wire proxy) and `gnode-redis` (Rust drop-in).

use crate::resp::RespValue;
use crate::spec::{lookup_command, EmulatedKind, KeySpec, ReplyMode};

/// Keyspace notification channel prefix for database 0.
pub const KEYSPACE_PREFIX: &[u8] = b"__keyspace@0__:";
/// Keyevent notification channel prefix for database 0.
pub const KEYEVENT_PREFIX: &[u8] = b"__keyevent@0__:";

/// Tenant identity and prefix policy for a single constellation service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespacePolicy {
    pub service_id: String,
    /// Raw byte prefix `{<service_id>}:`.
    pub prefix: Vec<u8>,
    /// ValKey ACL username `gnode_client_<service_id>`.
    pub acl_user: String,
}

impl NamespacePolicy {
    /// Construct and validate a `NamespacePolicy` for `service_id`.
    ///
    /// Rejects empty IDs or characters that could break hash-tag framing or glob patterns
    /// (`{`, `}`, `*`, `?`, `[`, `]`, `:`, whitespace, non-ASCII).
    pub fn new(service_id: impl Into<String>) -> Result<Self, String> {
        let service_id = service_id.into();
        if service_id.is_empty() {
            return Err("service_id must not be empty".to_string());
        }
        if !service_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(format!(
                "invalid service_id '{service_id}': only ASCII [A-Za-z0-9._-] permitted"
            ));
        }
        let prefix = format!("{{{service_id}}}:").into_bytes();
        let acl_user = format!("gnode_client_{service_id}");
        Ok(Self {
            service_id,
            prefix,
            acl_user,
        })
    }

    /// Prefix a raw key or pattern with `{<service_id>}:`.
    pub fn prefix_key(&self, key: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.prefix.len() + key.len());
        out.extend_from_slice(&self.prefix);
        out.extend_from_slice(key);
        out
    }

    /// Strip `{<service_id>}:` from a key. Returns `None` for any foreign key.
    pub fn strip_key<'a>(&self, key: &'a [u8]) -> Option<&'a [u8]> {
        key.strip_prefix(self.prefix.as_slice())
    }

    /// Prefix a Pub/Sub channel or pattern, handling `__keyspace@0__:` and `__keyevent@0__:`.
    pub fn prefix_channel(&self, channel: &[u8]) -> Vec<u8> {
        if let Some(rest) = channel.strip_prefix(KEYSPACE_PREFIX) {
            let mut out = Vec::with_capacity(KEYSPACE_PREFIX.len() + self.prefix.len() + rest.len());
            out.extend_from_slice(KEYSPACE_PREFIX);
            out.extend_from_slice(&self.prefix);
            out.extend_from_slice(rest);
            out
        } else if channel.starts_with(KEYEVENT_PREFIX) {
            // Pass __keyevent@0__:<event> through; receive-side payload filter drops foreign keys.
            channel.to_vec()
        } else {
            self.prefix_key(channel)
        }
    }

    /// Strip tenant prefix from a Pub/Sub channel or pattern. Returns `None` for any foreign channel.
    pub fn strip_channel(&self, channel: &[u8]) -> Option<Vec<u8>> {
        if let Some(rest) = channel.strip_prefix(KEYSPACE_PREFIX) {
            let stripped = self.strip_key(rest)?;
            let mut out = Vec::with_capacity(KEYSPACE_PREFIX.len() + stripped.len());
            out.extend_from_slice(KEYSPACE_PREFIX);
            out.extend_from_slice(stripped);
            Some(out)
        } else if channel.starts_with(KEYEVENT_PREFIX) {
            Some(channel.to_vec())
        } else {
            self.strip_key(channel).map(|s| s.to_vec())
        }
    }
}

/// Emulated tenant-scoped operations executed via upstream `SCAN`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmulatedOp {
    Keys { pattern: Vec<u8> },
    DbSize,
    FlushDb,
    RandomKey,
}

/// Reply post-processing required for a forwarded command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyTransform {
    None,
    /// Strip `{<id>}:` from index 0 of an array reply (`BLPOP`, `BRPOP`, `BZPOP*`, `LMPOP`, `ZMPOP`, `BLMPOP`, `BZMPOP`).
    StripFirst,
    /// Strip `{<id>}:` and drop foreign keys from `[cursor, [keys...]]` (`SCAN`).
    StripScan,
    /// Strip `{<id>}:` and drop foreign stream entries from RESP2 Array or RESP3 Map (`XREAD`, `XREADGROUP`).
    StripStreamRead,
    /// Strip channel/pattern from a Pub/Sub reply frame.
    StripPubSub,
    /// Apply queued transforms element-wise to an `EXEC` reply array.
    MultiExec(Vec<ReplyTransform>),
}

/// Action returned by [`rewrite_command`].
#[derive(Debug, Clone, PartialEq)]
pub enum RewriteAction {
    /// Forward rewritten arguments upstream and apply `reply_transform` to the response.
    Forward {
        args: Vec<Vec<u8>>,
        reply_transform: ReplyTransform,
    },
    /// Emulate the command strictly over `{<id>}:*` via `SCAN`.
    Emulate(EmulatedOp),
    /// Return a reply locally without touching upstream (e.g., `SELECT 0`).
    LocalReply(RespValue),
    /// Forward an `AUTH` or `HELLO ... AUTH` command whose username was rewritten to `gnode_client_<id>`.
    AuthRewrite { args: Vec<Vec<u8>> },
    /// Refuse the command with a Redis error string (without leading `-`).
    Refuse(String),
}

fn eq_ascii_ci(a: &[u8], upper_b: &[u8]) -> bool {
    a.len() == upper_b.len()
        && a.iter()
            .zip(upper_b.iter())
            .all(|(&x, &y)| x.to_ascii_uppercase() == y)
}

fn cmd_name_lossy(args: &[Vec<u8>]) -> String {
    args.first()
        .map(|b| String::from_utf8_lossy(b).to_ascii_uppercase())
        .unwrap_or_default()
}

fn reply_mode_to_transform(mode: ReplyMode) -> ReplyTransform {
    match mode {
        ReplyMode::PassThrough => ReplyTransform::None,
        ReplyMode::StripFirstKey => ReplyTransform::StripFirst,
        ReplyMode::StripScan => ReplyTransform::StripScan,
        ReplyMode::StripStreamRead => ReplyTransform::StripStreamRead,
        ReplyMode::StripPubSub => ReplyTransform::StripPubSub,
    }
}

/// Rewrite a client command according to `policy` and whether the connection is inside `MULTI`.
pub fn rewrite_command(
    args: &[Vec<u8>],
    policy: &NamespacePolicy,
    in_multi: bool,
) -> RewriteAction {
    let spec = lookup_command(args);
    let reply_transform = reply_mode_to_transform(spec.reply_mode);
    let cmd_name = cmd_name_lossy(args);

    match spec.key_spec {
        KeySpec::Denied(reason) => {
            RewriteAction::Refuse(format!("ERR command '{cmd_name}' refused: {reason}"))
        }

        KeySpec::KeyFree => RewriteAction::Forward {
            args: args.to_vec(),
            reply_transform,
        },

        KeySpec::Select => {
            if args.len() != 2 {
                return RewriteAction::Refuse(
                    "ERR wrong number of arguments for 'select' command".into(),
                );
            }
            if args[1] == b"0" {
                if in_multi {
                    RewriteAction::Forward {
                        args: args.to_vec(),
                        reply_transform: ReplyTransform::None,
                    }
                } else {
                    RewriteAction::LocalReply(RespValue::ok())
                }
            } else {
                RewriteAction::Refuse(
                    "ERR SELECT to non-zero database is forbidden; namespace lives in db 0".into(),
                )
            }
        }

        KeySpec::Auth => rewrite_auth(args, policy),

        KeySpec::Hello => rewrite_hello(args, policy),

        KeySpec::SingleKey => {
            if args.len() < 2 {
                return RewriteAction::Refuse(format!(
                    "ERR wrong number of arguments for '{cmd_name}' command"
                ));
            }
            let mut out = args.to_vec();
            out[1] = policy.prefix_key(&out[1]);
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::SubcommandKey => {
            if args.len() < 3 {
                return RewriteAction::Refuse(format!(
                    "ERR wrong number of arguments for '{cmd_name}' command"
                ));
            }
            let mut out = args.to_vec();
            out[2] = policy.prefix_key(&out[2]);
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::TwoKeys => {
            if args.len() < 3 {
                return RewriteAction::Refuse(format!(
                    "ERR wrong number of arguments for '{cmd_name}' command"
                ));
            }
            let mut out = args.to_vec();
            out[1] = policy.prefix_key(&out[1]);
            out[2] = policy.prefix_key(&out[2]);
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::AllFrom(start) => {
            if args.len() <= start {
                return RewriteAction::Refuse(format!(
                    "ERR wrong number of arguments for '{cmd_name}' command"
                ));
            }
            let mut out = args.to_vec();
            for item in out.iter_mut().skip(start) {
                *item = policy.prefix_key(item);
            }
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::PairsFrom(start) => {
            if args.len() <= start || !(args.len() - start).is_multiple_of(2) {
                return RewriteAction::Refuse(format!(
                    "ERR wrong number of arguments for '{cmd_name}' command"
                ));
            }
            let mut out = args.to_vec();
            let mut i = start;
            while i < out.len() {
                out[i] = policy.prefix_key(&out[i]);
                i += 2;
            }
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::AllExceptLast => {
            if args.len() < 3 {
                return RewriteAction::Refuse(format!(
                    "ERR wrong number of arguments for '{cmd_name}' command"
                ));
            }
            let mut out = args.to_vec();
            let last = out.len() - 1;
            for item in &mut out[1..last] {
                *item = policy.prefix_key(item);
            }
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::NumKeysAt {
            dest_index,
            numkeys_index,
        } => {
            if args.len() <= numkeys_index {
                return RewriteAction::Refuse(format!(
                    "ERR wrong number of arguments for '{cmd_name}' command"
                ));
            }
            let numkeys = match std::str::from_utf8(&args[numkeys_index])
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
            {
                Some(n) if n >= 0 => n as usize,
                _ => {
                    return RewriteAction::Refuse(format!(
                        "ERR invalid numkeys in '{cmd_name}' command"
                    ));
                }
            };
            let keys_start = numkeys_index + 1;
            let Some(keys_end) = keys_start.checked_add(numkeys) else {
                return RewriteAction::Refuse(format!(
                    "ERR numkeys overflow in '{cmd_name}' command"
                ));
            };
            if keys_end > args.len() {
                return RewriteAction::Refuse(format!(
                    "ERR numkeys ({numkeys}) exceeds argument count in '{cmd_name}' command"
                ));
            }

            let mut out = args.to_vec();
            if let Some(d) = dest_index {
                out[d] = policy.prefix_key(&out[d]);
            }
            for item in &mut out[keys_start..keys_end] {
                *item = policy.prefix_key(item);
            }
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::StreamsKeyword => {
            let Some(streams_pos) = args
                .iter()
                .enumerate()
                .skip(1)
                .find(|(_, a)| eq_ascii_ci(a, b"STREAMS"))
                .map(|(idx, _)| idx)
            else {
                return RewriteAction::Refuse(format!(
                    "ERR missing STREAMS keyword in '{cmd_name}' command"
                ));
            };
            let rest = args.len().saturating_sub(streams_pos + 1);
            if rest == 0 || !rest.is_multiple_of(2) {
                return RewriteAction::Refuse(format!(
                    "ERR unbalanced STREAMS keys and IDs in '{cmd_name}' command"
                ));
            }
            let half = rest / 2;
            let mut out = args.to_vec();
            for item in &mut out[streams_pos + 1..streams_pos + 1 + half] {
                *item = policy.prefix_key(item);
            }
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::GeoRadius => {
            if args.len() < 2 {
                return RewriteAction::Refuse(format!(
                    "ERR wrong number of arguments for '{cmd_name}' command"
                ));
            }
            let mut out = args.to_vec();
            out[1] = policy.prefix_key(&out[1]);
            let mut i = 2;
            while i < out.len() {
                if eq_ascii_ci(&out[i], b"STORE") || eq_ascii_ci(&out[i], b"STOREDIST") {
                    if i + 1 >= out.len() {
                        return RewriteAction::Refuse(format!(
                            "ERR missing destination key after STORE/STOREDIST in '{cmd_name}'"
                        ));
                    }
                    out[i + 1] = policy.prefix_key(&out[i + 1]);
                    i += 2;
                } else {
                    i += 1;
                }
            }
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::SortGuarded => {
            if args.len() < 2 {
                return RewriteAction::Refuse(format!(
                    "ERR wrong number of arguments for '{cmd_name}' command"
                ));
            }
            let mut out = args.to_vec();
            // Refuse if BY or GET is present anywhere in options
            let mut i = 2;
            while i < out.len() {
                if eq_ascii_ci(&out[i], b"BY") || eq_ascii_ci(&out[i], b"GET") {
                    return RewriteAction::Refuse(format!(
                        "ERR '{cmd_name}' with BY or GET patterns is forbidden by gnode-proxy"
                    ));
                }
                if eq_ascii_ci(&out[i], b"STORE") {
                    if i + 1 >= out.len() {
                        return RewriteAction::Refuse(format!(
                            "ERR missing destination key after STORE in '{cmd_name}'"
                        ));
                    }
                    out[i + 1] = policy.prefix_key(&out[i + 1]);
                    i += 2;
                } else if eq_ascii_ci(&out[i], b"LIMIT") {
                    i += 3;
                } else {
                    i += 1;
                }
            }
            out[1] = policy.prefix_key(&out[1]);
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::SingleChannel => {
            if args.len() < 3 {
                return RewriteAction::Refuse(format!(
                    "ERR wrong number of arguments for '{cmd_name}' command"
                ));
            }
            let mut out = args.to_vec();
            out[1] = policy.prefix_channel(&out[1]);
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::AllChannelsFrom1 | KeySpec::AllPatternsFrom1 => {
            let mut out = args.to_vec();
            for item in out.iter_mut().skip(1) {
                *item = policy.prefix_channel(item);
            }
            RewriteAction::Forward {
                args: out,
                reply_transform,
            }
        }

        KeySpec::Scan => {
            if args.len() < 2 {
                return RewriteAction::Refuse(
                    "ERR wrong number of arguments for 'scan' command".into(),
                );
            }
            let mut out = args.to_vec();
            let mut found_match = false;
            let mut i = 2;
            while i < out.len() {
                if eq_ascii_ci(&out[i], b"MATCH") {
                    if i + 1 >= out.len() {
                        return RewriteAction::Refuse("ERR syntax error in SCAN MATCH".into());
                    }
                    out[i + 1] = policy.prefix_key(&out[i + 1]);
                    found_match = true;
                    i += 2;
                } else if eq_ascii_ci(&out[i], b"COUNT") || eq_ascii_ci(&out[i], b"TYPE") {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if !found_match {
                out.push(b"MATCH".to_vec());
                out.push(policy.prefix_key(b"*"));
            }
            RewriteAction::Forward {
                args: out,
                reply_transform: ReplyTransform::StripScan,
            }
        }

        KeySpec::Emulated(kind) => {
            if in_multi {
                return RewriteAction::Refuse(format!(
                    "ERR {cmd_name} cannot be emulated inside MULTI/EXEC"
                ));
            }
            match kind {
                EmulatedKind::Keys => {
                    if args.len() != 2 {
                        return RewriteAction::Refuse(
                            "ERR wrong number of arguments for 'keys' command".into(),
                        );
                    }
                    RewriteAction::Emulate(EmulatedOp::Keys {
                        pattern: args[1].clone(),
                    })
                }
                EmulatedKind::DbSize => {
                    if args.len() != 1 {
                        return RewriteAction::Refuse(
                            "ERR wrong number of arguments for 'dbsize' command".into(),
                        );
                    }
                    RewriteAction::Emulate(EmulatedOp::DbSize)
                }
                EmulatedKind::FlushDb => {
                    if args.len() > 2 {
                        return RewriteAction::Refuse(
                            "ERR wrong number of arguments for 'flushdb' command".into(),
                        );
                    }
                    if args.len() == 2
                        && !eq_ascii_ci(&args[1], b"ASYNC")
                        && !eq_ascii_ci(&args[1], b"SYNC")
                    {
                        return RewriteAction::Refuse("ERR syntax error in FLUSHDB".into());
                    }
                    RewriteAction::Emulate(EmulatedOp::FlushDb)
                }
                EmulatedKind::RandomKey => {
                    if args.len() != 1 {
                        return RewriteAction::Refuse(
                            "ERR wrong number of arguments for 'randomkey' command".into(),
                        );
                    }
                    RewriteAction::Emulate(EmulatedOp::RandomKey)
                }
            }
        }
    }
}

fn rewrite_auth(args: &[Vec<u8>], policy: &NamespacePolicy) -> RewriteAction {
    match args.len() {
        2 => {
            // AUTH <pw> -> AUTH gnode_client_<id> <pw>
            RewriteAction::AuthRewrite {
                args: vec![
                    b"AUTH".to_vec(),
                    policy.acl_user.as_bytes().to_vec(),
                    args[1].clone(),
                ],
            }
        }
        3 => {
            let user = &args[1];
            if eq_ascii_ci(user, b"DEFAULT") || user.as_slice() == policy.acl_user.as_bytes() {
                RewriteAction::AuthRewrite {
                    args: vec![
                        b"AUTH".to_vec(),
                        policy.acl_user.as_bytes().to_vec(),
                        args[2].clone(),
                    ],
                }
            } else {
                RewriteAction::Refuse(
                    "WRONGPASS invalid username-password pair or user is disabled.".into(),
                )
            }
        }
        _ => RewriteAction::Refuse("ERR wrong number of arguments for 'auth' command".into()),
    }
}

fn rewrite_hello(args: &[Vec<u8>], policy: &NamespacePolicy) -> RewriteAction {
    let mut out = args.to_vec();
    let mut had_auth = false;
    let mut i = 2; // index 1 is optional protover
    while i < out.len() {
        if eq_ascii_ci(&out[i], b"AUTH") {
            if i + 2 >= out.len() {
                return RewriteAction::Refuse("ERR syntax error in HELLO AUTH option".into());
            }
            let user = &out[i + 1];
            if eq_ascii_ci(user, b"DEFAULT") || user.as_slice() == policy.acl_user.as_bytes() {
                out[i + 1] = policy.acl_user.as_bytes().to_vec();
                had_auth = true;
            } else {
                return RewriteAction::Refuse(
                    "WRONGPASS invalid username-password pair or user is disabled.".into(),
                );
            }
            i += 3;
        } else if eq_ascii_ci(&out[i], b"SETNAME") {
            i += 2;
        } else {
            i += 1;
        }
    }

    if had_auth {
        RewriteAction::AuthRewrite { args: out }
    } else {
        RewriteAction::Forward {
            args: out,
            reply_transform: ReplyTransform::None,
        }
    }
}

/// Strip tenant prefixes and drop any foreign keys/channels from a command reply.
pub fn transform_reply(
    reply: RespValue,
    transform: ReplyTransform,
    policy: &NamespacePolicy,
) -> RespValue {
    // Unwrap RESP3 Attribute frames transparently
    if let RespValue::Attribute { attrs, data } = reply {
        return RespValue::Attribute {
            attrs,
            data: Box::new(transform_reply(*data, transform, policy)),
        };
    }

    match transform {
        ReplyTransform::None => reply,

        ReplyTransform::StripFirst => match reply {
            RespValue::Array(mut items) => {
                if items.is_empty() {
                    return RespValue::Array(items);
                }
                let stripped = match &items[0] {
                    RespValue::BulkString(b) | RespValue::SimpleString(b) => {
                        policy.strip_key(b).map(|s| s.to_vec())
                    }
                    _ => None,
                };
                match stripped {
                    Some(s) => {
                        items[0] = RespValue::BulkString(s);
                        RespValue::Array(items)
                    }
                    None => RespValue::Null,
                }
            }
            other => other,
        },

        ReplyTransform::StripScan => match reply {
            RespValue::Array(mut items) if items.len() == 2 => {
                let keys_val = items.pop().unwrap();
                let cursor = items.pop().unwrap();
                let filtered = match keys_val {
                    RespValue::Array(keys) => RespValue::Array(
                        keys.into_iter()
                            .filter_map(|k| match k {
                                RespValue::BulkString(b) => policy
                                    .strip_key(&b)
                                    .map(|s| RespValue::BulkString(s.to_vec())),
                                RespValue::SimpleString(b) => policy
                                    .strip_key(&b)
                                    .map(|s| RespValue::BulkString(s.to_vec())),
                                _ => None,
                            })
                            .collect(),
                    ),
                    other => other,
                };
                RespValue::Array(vec![cursor, filtered])
            }
            other => other,
        },

        ReplyTransform::StripStreamRead => match reply {
            // RESP2: Array of [stream_name, entries]
            RespValue::Array(streams) => {
                let filtered: Vec<RespValue> = streams
                    .into_iter()
                    .filter_map(|entry| match entry {
                        RespValue::Array(mut pair) if pair.len() == 2 => {
                            let stripped = match &pair[0] {
                                RespValue::BulkString(b) | RespValue::SimpleString(b) => {
                                    policy.strip_key(b).map(|s| s.to_vec())
                                }
                                _ => None,
                            }?;
                            pair[0] = RespValue::BulkString(stripped);
                            Some(RespValue::Array(pair))
                        }
                        _ => None,
                    })
                    .collect();
                RespValue::Array(filtered)
            }
            // RESP3: Map of (stream_name => entries)
            RespValue::Map(pairs) => {
                let filtered: Vec<(RespValue, RespValue)> = pairs
                    .into_iter()
                    .filter_map(|(k, v)| {
                        let stripped = match &k {
                            RespValue::BulkString(b) | RespValue::SimpleString(b) => {
                                policy.strip_key(b).map(|s| s.to_vec())
                            }
                            _ => None,
                        }?;
                        Some((RespValue::BulkString(stripped), v))
                    })
                    .collect();
                RespValue::Map(filtered)
            }
            other => other,
        },

        ReplyTransform::StripPubSub => filter_pubsub_frame(reply, policy).unwrap_or(RespValue::Null),

        ReplyTransform::MultiExec(transforms) => match reply {
            RespValue::Array(items) => {
                let mut t_iter = transforms.into_iter();
                let out = items
                    .into_iter()
                    .map(|item| {
                        let t = t_iter.next().unwrap_or(ReplyTransform::None);
                        transform_reply(item, t, policy)
                    })
                    .collect();
                RespValue::Array(out)
            }
            other => other,
        },
    }
}

/// Filter and strip tenant prefixes from a RESP2 (`Array`) or RESP3 (`Push`) Pub/Sub frame.
///
/// Returns `None` if the frame belongs to a foreign tenant (must be silently dropped).
pub fn filter_pubsub_frame(frame: RespValue, policy: &NamespacePolicy) -> Option<RespValue> {
    if let RespValue::Attribute { attrs, data } = frame {
        let filtered = filter_pubsub_frame(*data, policy)?;
        return Some(RespValue::Attribute {
            attrs,
            data: Box::new(filtered),
        });
    }

    let (is_push, mut items) = match frame {
        RespValue::Array(items) => (false, items),
        RespValue::Push(items) => (true, items),
        other => return Some(other),
    };

    if items.is_empty() {
        return Some(wrap_pubsub(is_push, items));
    }

    let kind_lower = match items[0].as_bytes() {
        Some(b) => String::from_utf8_lossy(b).to_ascii_lowercase(),
        None => return Some(wrap_pubsub(is_push, items)),
    };

    match kind_lower.as_str() {
        "subscribe" | "unsubscribe" | "psubscribe" | "punsubscribe" | "ssubscribe"
        | "sunsubscribe" => {
            if items.len() < 3 {
                return Some(wrap_pubsub(is_push, items));
            }
            match &items[1] {
                RespValue::Null => {}
                RespValue::BulkString(ch) | RespValue::SimpleString(ch) => {
                    let stripped = policy.strip_channel(ch)?;
                    items[1] = RespValue::BulkString(stripped);
                }
                _ => return None,
            }
            Some(wrap_pubsub(is_push, items))
        }

        "message" | "smessage" => {
            if items.len() < 3 {
                return None;
            }
            let ch_bytes = items[1].as_bytes()?.to_vec();
            if ch_bytes.starts_with(KEYEVENT_PREFIX) {
                // Keyevent payload is the raw key name — MUST start with `{<id>}:`!
                let payload_bytes = items[2].as_bytes()?;
                let stripped_key = policy.strip_key(payload_bytes)?.to_vec();
                items[2] = RespValue::BulkString(stripped_key);
                Some(wrap_pubsub(is_push, items))
            } else {
                let stripped_ch = policy.strip_channel(&ch_bytes)?;
                items[1] = RespValue::BulkString(stripped_ch);
                Some(wrap_pubsub(is_push, items))
            }
        }

        "pmessage" => {
            if items.len() < 4 {
                return None;
            }
            let pat_bytes = items[1].as_bytes()?.to_vec();
            let ch_bytes = items[2].as_bytes()?.to_vec();
            let stripped_pat = policy.strip_channel(&pat_bytes)?;
            items[1] = RespValue::BulkString(stripped_pat);

            if ch_bytes.starts_with(KEYEVENT_PREFIX) {
                let payload_bytes = items[3].as_bytes()?;
                let stripped_key = policy.strip_key(payload_bytes)?.to_vec();
                items[3] = RespValue::BulkString(stripped_key);
                Some(wrap_pubsub(is_push, items))
            } else {
                let stripped_ch = policy.strip_channel(&ch_bytes)?;
                items[2] = RespValue::BulkString(stripped_ch);
                Some(wrap_pubsub(is_push, items))
            }
        }

        _ => Some(wrap_pubsub(is_push, items)),
    }
}

fn wrap_pubsub(is_push: bool, items: Vec<RespValue>) -> RespValue {
    if is_push {
        RespValue::Push(items)
    } else {
        RespValue::Array(items)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pol() -> NamespacePolicy {
        NamespacePolicy::new("app1").unwrap()
    }

    fn cmd(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|s| s.as_bytes().to_vec()).collect()
    }

    fn as_strings(args: &[Vec<u8>]) -> Vec<String> {
        args.iter()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect()
    }

    #[test]
    fn service_id_validation_rejects_injection() {
        assert!(NamespacePolicy::new("").is_err());
        assert!(NamespacePolicy::new("bad*id").is_err());
        assert!(NamespacePolicy::new("{app1}").is_err());
        assert!(NamespacePolicy::new("app:1").is_err());
        assert!(NamespacePolicy::new("app-1_prod.v2").is_ok());
    }

    #[test]
    fn rewrites_all_major_command_shapes() {
        let p = pol();

        // Single key
        let RewriteAction::Forward { args, .. } = rewrite_command(&cmd(&["GET", "foo"]), &p, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(as_strings(&args), vec!["GET", "{app1}:foo"]);

        // Two keys
        let RewriteAction::Forward { args, .. } =
            rewrite_command(&cmd(&["RENAME", "a", "b"]), &p, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(as_strings(&args), vec!["RENAME", "{app1}:a", "{app1}:b"]);

        // MSET pairs
        let RewriteAction::Forward { args, .. } =
            rewrite_command(&cmd(&["MSET", "k1", "v1", "k2", "v2"]), &p, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(
            as_strings(&args),
            vec!["MSET", "{app1}:k1", "v1", "{app1}:k2", "v2"]
        );

        // BITOP (keys from index 2)
        let RewriteAction::Forward { args, .. } =
            rewrite_command(&cmd(&["BITOP", "AND", "dst", "s1", "s2"]), &p, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(
            as_strings(&args),
            vec!["BITOP", "AND", "{app1}:dst", "{app1}:s1", "{app1}:s2"]
        );

        // BLPOP keeps timeout intact
        let RewriteAction::Forward {
            args,
            reply_transform,
        } = rewrite_command(&cmd(&["BLPOP", "q1", "q2", "5"]), &p, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(as_strings(&args), vec!["BLPOP", "{app1}:q1", "{app1}:q2", "5"]);
        assert_eq!(reply_transform, ReplyTransform::StripFirst);

        // ZUNIONSTORE dest@1 + numkeys@2
        let RewriteAction::Forward { args, .. } = rewrite_command(
            &cmd(&["ZUNIONSTORE", "out", "2", "z1", "z2", "WEIGHTS", "1", "2"]),
            &p,
            false,
        ) else {
            panic!("expected Forward");
        };
        assert_eq!(
            as_strings(&args),
            vec![
                "ZUNIONSTORE",
                "{app1}:out",
                "2",
                "{app1}:z1",
                "{app1}:z2",
                "WEIGHTS",
                "1",
                "2"
            ]
        );

        // EVAL numkeys@2, ARGV untouched
        let RewriteAction::Forward { args, .. } = rewrite_command(
            &cmd(&["EVAL", "return redis.call('GET', KEYS[1])", "2", "k1", "k2", "arg1"]),
            &p,
            false,
        ) else {
            panic!("expected Forward");
        };
        assert_eq!(
            as_strings(&args),
            vec![
                "EVAL",
                "return redis.call('GET', KEYS[1])",
                "2",
                "{app1}:k1",
                "{app1}:k2",
                "arg1"
            ]
        );

        // XREADGROUP STREAMS splits keys and IDs
        let RewriteAction::Forward {
            args,
            reply_transform,
        } = rewrite_command(
            &cmd(&[
                "XREADGROUP",
                "GROUP",
                "g1",
                "c1",
                "COUNT",
                "2",
                "STREAMS",
                "s1",
                "s2",
                ">",
                "0-0",
            ]),
            &p,
            false,
        ) else {
            panic!("expected Forward");
        };
        assert_eq!(
            as_strings(&args),
            vec![
                "XREADGROUP",
                "GROUP",
                "g1",
                "c1",
                "COUNT",
                "2",
                "STREAMS",
                "{app1}:s1",
                "{app1}:s2",
                ">",
                "0-0"
            ]
        );
        assert_eq!(reply_transform, ReplyTransform::StripStreamRead);

        // GEORADIUS with STORE
        let RewriteAction::Forward { args, .. } = rewrite_command(
            &cmd(&[
                "GEORADIUS",
                "cities",
                "15",
                "37",
                "200",
                "km",
                "STORE",
                "nearby",
            ]),
            &p,
            false,
        ) else {
            panic!("expected Forward");
        };
        assert_eq!(
            as_strings(&args),
            vec![
                "GEORADIUS",
                "{app1}:cities",
                "15",
                "37",
                "200",
                "km",
                "STORE",
                "{app1}:nearby"
            ]
        );
    }

    #[test]
    fn sort_plain_vs_sort_by_get() {
        let p = pol();
        let RewriteAction::Forward { args, .. } =
            rewrite_command(&cmd(&["SORT", "mylist", "DESC", "STORE", "dest"]), &p, false)
        else {
            panic!("expected plain SORT to succeed");
        };
        assert_eq!(
            as_strings(&args),
            vec!["SORT", "{app1}:mylist", "DESC", "STORE", "{app1}:dest"]
        );

        assert!(matches!(
            rewrite_command(&cmd(&["SORT", "mylist", "BY", "weight_*"]), &p, false),
            RewriteAction::Refuse(_)
        ));
        assert!(matches!(
            rewrite_command(&cmd(&["SORT", "mylist", "GET", "obj_*"]), &p, false),
            RewriteAction::Refuse(_)
        ));
    }

    #[test]
    fn auth_hello_select_and_emulated_in_multi() {
        let p = pol();
        assert_eq!(
            rewrite_command(&cmd(&["AUTH", "secret"]), &p, false),
            RewriteAction::AuthRewrite {
                args: cmd(&["AUTH", "gnode_client_app1", "secret"])
            }
        );
        assert_eq!(
            rewrite_command(&cmd(&["AUTH", "default", "secret"]), &p, false),
            RewriteAction::AuthRewrite {
                args: cmd(&["AUTH", "gnode_client_app1", "secret"])
            }
        );
        assert!(matches!(
            rewrite_command(&cmd(&["AUTH", "gnode_client_app2", "secret"]), &p, false),
            RewriteAction::Refuse(msg) if msg.starts_with("WRONGPASS")
        ));

        assert_eq!(
            rewrite_command(&cmd(&["HELLO", "3", "AUTH", "default", "secret"]), &p, false),
            RewriteAction::AuthRewrite {
                args: cmd(&["HELLO", "3", "AUTH", "gnode_client_app1", "secret"])
            }
        );
        assert!(matches!(
            rewrite_command(&cmd(&["HELLO", "3", "AUTH", "other", "secret"]), &p, false),
            RewriteAction::Refuse(msg) if msg.starts_with("WRONGPASS")
        ));

        assert_eq!(
            rewrite_command(&cmd(&["SELECT", "0"]), &p, false),
            RewriteAction::LocalReply(RespValue::ok())
        );
        assert!(matches!(
            rewrite_command(&cmd(&["SELECT", "1"]), &p, false),
            RewriteAction::Refuse(_)
        ));

        // Emulated ops allowed outside MULTI, refused inside MULTI
        assert_eq!(
            rewrite_command(&cmd(&["FLUSHDB"]), &p, false),
            RewriteAction::Emulate(EmulatedOp::FlushDb)
        );
        assert!(matches!(
            rewrite_command(&cmd(&["FLUSHDB"]), &p, true),
            RewriteAction::Refuse(_)
        ));
        assert!(matches!(
            rewrite_command(&cmd(&["DBSIZE"]), &p, true),
            RewriteAction::Refuse(_)
        ));
        assert!(matches!(
            rewrite_command(&cmd(&["RANDOMKEY"]), &p, true),
            RewriteAction::Refuse(_)
        ));
        assert!(matches!(
            rewrite_command(&cmd(&["KEYS", "*"]), &p, true),
            RewriteAction::Refuse(_)
        ));
    }

    #[test]
    fn scan_and_reply_transforms_drop_foreign_keys() {
        let p = pol();

        let RewriteAction::Forward { args, .. } = rewrite_command(&cmd(&["SCAN", "0"]), &p, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(as_strings(&args), vec!["SCAN", "0", "MATCH", "{app1}:*"]);

        let RewriteAction::Forward { args, .. } =
            rewrite_command(&cmd(&["SCAN", "5", "MATCH", "sess:*", "COUNT", "50"]), &p, false)
        else {
            panic!("expected Forward");
        };
        assert_eq!(
            as_strings(&args),
            vec!["SCAN", "5", "MATCH", "{app1}:sess:*", "COUNT", "50"]
        );

        let raw_scan = RespValue::Array(vec![
            RespValue::BulkString(b"0".to_vec()),
            RespValue::Array(vec![
                RespValue::BulkString(b"{app1}:k1".to_vec()),
                RespValue::BulkString(b"{app2}:secret".to_vec()),
                RespValue::BulkString(b"bare_key".to_vec()),
                RespValue::BulkString(b"{app1}:k2".to_vec()),
            ]),
        ]);
        let transformed = transform_reply(raw_scan, ReplyTransform::StripScan, &p);
        assert_eq!(
            transformed,
            RespValue::Array(vec![
                RespValue::BulkString(b"0".to_vec()),
                RespValue::Array(vec![
                    RespValue::BulkString(b"k1".to_vec()),
                    RespValue::BulkString(b"k2".to_vec()),
                ]),
            ])
        );

        // RESP3 Map XREAD reply
        let resp3_xread = RespValue::Map(vec![
            (
                RespValue::BulkString(b"{app1}:events".to_vec()),
                RespValue::Array(vec![]),
            ),
            (
                RespValue::BulkString(b"{app2}:events".to_vec()),
                RespValue::Array(vec![]),
            ),
        ]);
        assert_eq!(
            transform_reply(resp3_xread, ReplyTransform::StripStreamRead, &p),
            RespValue::Map(vec![(
                RespValue::BulkString(b"events".to_vec()),
                RespValue::Array(vec![]),
            )])
        );
    }

    #[test]
    fn pubsub_filtering_handles_channels_keyspace_and_keyevent() {
        let p = pol();

        // Rewrite keyspace and keyevent channels
        assert_eq!(
            p.prefix_channel(b"__keyspace@0__:mykey"),
            b"__keyspace@0__:{app1}:mykey"
        );
        assert_eq!(
            p.prefix_channel(b"__keyevent@0__:set"),
            b"__keyevent@0__:set"
        );

        // Tenant message stripped
        let msg = RespValue::Push(vec![
            RespValue::BulkString(b"message".to_vec()),
            RespValue::BulkString(b"{app1}:updates".to_vec()),
            RespValue::BulkString(b"hello".to_vec()),
        ]);
        assert_eq!(
            filter_pubsub_frame(msg, &p),
            Some(RespValue::Push(vec![
                RespValue::BulkString(b"message".to_vec()),
                RespValue::BulkString(b"updates".to_vec()),
                RespValue::BulkString(b"hello".to_vec()),
            ]))
        );

        // Foreign message dropped
        let foreign = RespValue::Array(vec![
            RespValue::BulkString(b"message".to_vec()),
            RespValue::BulkString(b"{app2}:updates".to_vec()),
            RespValue::BulkString(b"secret".to_vec()),
        ]);
        assert_eq!(filter_pubsub_frame(foreign, &p), None);

        // Keyevent own payload stripped, foreign payload dropped
        let own_ke = RespValue::Array(vec![
            RespValue::BulkString(b"message".to_vec()),
            RespValue::BulkString(b"__keyevent@0__:set".to_vec()),
            RespValue::BulkString(b"{app1}:session:1".to_vec()),
        ]);
        assert_eq!(
            filter_pubsub_frame(own_ke, &p),
            Some(RespValue::Array(vec![
                RespValue::BulkString(b"message".to_vec()),
                RespValue::BulkString(b"__keyevent@0__:set".to_vec()),
                RespValue::BulkString(b"session:1".to_vec()),
            ]))
        );

        let foreign_ke = RespValue::Array(vec![
            RespValue::BulkString(b"message".to_vec()),
            RespValue::BulkString(b"__keyevent@0__:set".to_vec()),
            RespValue::BulkString(b"{app2}:secret".to_vec()),
        ]);
        assert_eq!(filter_pubsub_frame(foreign_ke, &p), None);
    }
}
