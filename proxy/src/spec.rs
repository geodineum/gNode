//! Exhaustive zero-network static ValKey 8.0 command key-specification table and fail-closed
//! deny list.
//!
//! Security invariant: any command not explicitly recognized in this table (or carrying an
//! unsupported subcommand / incomplete key spec) returns `CommandSpec::Denied` and is NEVER
//! forwarded half-rewritten to upstream ValKey.

/// Emulated tenant-scoped operations (Founder D5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmulatedKind {
    Keys,
    DbSize,
    FlushDb,
    RandomKey,
}

/// Reply-rewriting strategy for forwarded commands whose replies embed key or channel names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyMode {
    /// Reply contains no key/channel names that need stripping.
    PassThrough,
    /// Reply is `[key, ...]` or `Null`/`NullArray` (`BLPOP`, `BRPOP`, `BZPOP*`, `LMPOP`, `ZMPOP`, `BLMPOP`, `BZMPOP`).
    StripFirstKey,
    /// Reply is `[cursor, [key1, key2, ...]]` (`SCAN`).
    StripScan,
    /// Reply is RESP2 `[[stream, entries], ...]` or RESP3 `{stream: entries, ...}` (`XREAD`, `XREADGROUP`).
    StripStreamRead,
    /// Reply is a Pub/Sub subscribe/unsubscribe frame.
    StripPubSub,
}

/// Static key-position specification for a ValKey 8.0 command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySpec {
    /// Single key at argument index 1 (`GET`, `SET`, `HSET`, `ZADD`, `XADD`, ...).
    SingleKey,
    /// Subcommand at index 1, single key at index 2 (`OBJECT ENCODING`, `MEMORY USAGE`, `XGROUP`, `XINFO`).
    SubcommandKey,
    /// Exactly two keys at indices 1 and 2 (`RENAME`, `COPY`, `LMOVE`, `BLMOVE`, `GEOSEARCHSTORE`, ...).
    TwoKeys,
    /// Every argument starting at `start` is a key (`DEL`, `MGET`, `SUNION`, `BITOP` with `start = 2`).
    AllFrom(usize),
    /// Every 2nd argument starting at `start` is a key (`MSET`, `MSETNX` with `start = 1`).
    PairsFrom(usize),
    /// Every argument from index 1 through `args.len() - 2` is a key; final arg is timeout (`BLPOP`, `BRPOP`, `BZPOP*`).
    AllExceptLast,
    /// `numkeys`-prefixed key list with optional destination key (`ZUNION`, `ZUNIONSTORE`, `EVAL`, `FCALL`, `LMPOP`, `BLMPOP`, ...).
    NumKeysAt {
        dest_index: Option<usize>,
        numkeys_index: usize,
    },
    /// `STREAMS <k1> [k2 ...] <id1> [id2 ...]` keyword-delimited (`XREAD`, `XREADGROUP`).
    StreamsKeyword,
    /// Key at index 1 plus optional `STORE <dest>` / `STOREDIST <dest>` (`GEORADIUS*`).
    GeoRadius,
    /// Key at index 1 plus optional `STORE <dest>`; REFUSED if `BY` or `GET` present (`SORT`, `SORT_RO`).
    SortGuarded,
    /// Single Pub/Sub channel at index 1 (`PUBLISH`, `SPUBLISH`).
    SingleChannel,
    /// Pub/Sub channels from index 1..end (`SUBSCRIBE`, `UNSUBSCRIBE`, `SSUBSCRIBE`, `SUNSUBSCRIBE`).
    AllChannelsFrom1,
    /// Pub/Sub patterns from index 1..end (`PSUBSCRIBE`, `PUNSUBSCRIBE`).
    AllPatternsFrom1,
    /// `SCAN <cursor> [MATCH <pat>] [COUNT <n>] [TYPE <t>]`.
    Scan,
    /// Emulated strictly over `{<id>}:*` via `SCAN`.
    Emulated(EmulatedKind),
    /// Safe key-free command (`PING`, `ECHO`, `MULTI`, `EXEC`, `TIME`, `INFO`, `CLIENT ID`, `SCRIPT LOAD`, ...).
    KeyFree,
    /// `AUTH` handshake command (rewritten to `gnode_client_<id>`).
    Auth,
    /// `HELLO` handshake command (rewrites `AUTH default` if present).
    Hello,
    /// `SELECT <db>` (only `0` permitted).
    Select,
    /// Explicitly denied or unknown command (fail-closed).
    Denied(&'static str),
}

/// Complete specification lookup result for a command invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandSpec {
    pub key_spec: KeySpec,
    pub reply_mode: ReplyMode,
}

impl CommandSpec {
    const fn new(key_spec: KeySpec, reply_mode: ReplyMode) -> Self {
        Self {
            key_spec,
            reply_mode,
        }
    }

    const fn pass(key_spec: KeySpec) -> Self {
        Self::new(key_spec, ReplyMode::PassThrough)
    }

    const fn denied(reason: &'static str) -> Self {
        Self::new(KeySpec::Denied(reason), ReplyMode::PassThrough)
    }
}

/// Uppercase an ASCII command or subcommand token into a stack-allocated uppercase `String`.
fn upper_ascii(bytes: &[u8]) -> Option<String> {
    if !bytes.is_ascii() {
        return None;
    }
    let mut s = String::with_capacity(bytes.len());
    for &b in bytes {
        s.push((b as char).to_ascii_uppercase());
    }
    Some(s)
}

/// Look up the static ValKey 8.0 key-spec for a command and its arguments.
///
/// Unknown commands and disallowed subcommands always resolve to `KeySpec::Denied`.
pub fn lookup_command(args: &[Vec<u8>]) -> CommandSpec {
    let Some(first) = args.first() else {
        return CommandSpec::denied("empty command");
    };
    let Some(cmd) = upper_ascii(first) else {
        return CommandSpec::denied("non-ASCII command name");
    };

    match cmd.as_str() {
        // ------------------------------------------------------------------
        // Explicit deny list (dangerous / admin / cluster / cross-db)
        // ------------------------------------------------------------------
        "FLUSHALL" => CommandSpec::denied("FLUSHALL is forbidden on shared constellation ValKey"),
        "SWAPDB" => CommandSpec::denied("SWAPDB is forbidden on shared constellation ValKey"),
        "MOVE" => CommandSpec::denied("MOVE across databases is forbidden"),
        "MIGRATE" => CommandSpec::denied("MIGRATE is forbidden"),
        "MONITOR" => CommandSpec::denied("MONITOR leaks cross-tenant commands and is forbidden"),
        "CONFIG" => CommandSpec::denied("CONFIG is an admin command and is forbidden"),
        "DEBUG" => CommandSpec::denied("DEBUG is forbidden"),
        "ACL" => CommandSpec::denied("ACL management is forbidden"),
        "MODULE" => CommandSpec::denied("MODULE management is forbidden"),
        "CLUSTER" => CommandSpec::denied("CLUSTER commands are forbidden"),
        "REPLICAOF" | "SLAVEOF" => CommandSpec::denied("replication commands are forbidden"),
        "SHUTDOWN" => CommandSpec::denied("SHUTDOWN is forbidden"),
        "SAVE" | "BGSAVE" | "BGREWRITEAOF" | "LASTSAVE" => {
            CommandSpec::denied("persistence admin commands are forbidden")
        }
        "SYNC" | "PSYNC" | "REPLCONF" | "FAILOVER" => {
            CommandSpec::denied("replication protocol commands are forbidden")
        }
        "FUNCTION" => CommandSpec::denied("FUNCTION management is forbidden (only FCALL/FCALL_RO allowed)"),
        "SLOWLOG" | "LATENCY" | "LOLWUT" | "RESTORE-ASKING" | "READONLY" | "READWRITE"
        | "ASKING" | "WAIT" | "WAITAOF" | "PFDEBUG" | "PFSELFTEST" => {
            CommandSpec::denied("administrative or unsafe command is forbidden")
        }

        // ------------------------------------------------------------------
        // Subcommand-dispatched commands
        // ------------------------------------------------------------------
        "OBJECT" => {
            let sub = args.get(1).and_then(|b| upper_ascii(b));
            match sub.as_deref() {
                Some("ENCODING" | "FREQ" | "IDLETIME" | "REFCOUNT") => {
                    CommandSpec::pass(KeySpec::SubcommandKey)
                }
                _ => CommandSpec::denied("OBJECT subcommand is not permitted"),
            }
        }
        "MEMORY" => {
            let sub = args.get(1).and_then(|b| upper_ascii(b));
            match sub.as_deref() {
                Some("USAGE") => CommandSpec::pass(KeySpec::SubcommandKey),
                _ => CommandSpec::denied("MEMORY subcommand is not permitted"),
            }
        }
        "XGROUP" => {
            let sub = args.get(1).and_then(|b| upper_ascii(b));
            match sub.as_deref() {
                Some("CREATE" | "SETID" | "DESTROY" | "CREATECONSUMER" | "DELCONSUMER") => {
                    CommandSpec::pass(KeySpec::SubcommandKey)
                }
                _ => CommandSpec::denied("XGROUP subcommand is not permitted"),
            }
        }
        "XINFO" => {
            let sub = args.get(1).and_then(|b| upper_ascii(b));
            match sub.as_deref() {
                Some("STREAM" | "GROUPS" | "CONSUMERS") => {
                    CommandSpec::pass(KeySpec::SubcommandKey)
                }
                _ => CommandSpec::denied("XINFO subcommand is not permitted"),
            }
        }
        "CLIENT" => {
            let sub = args.get(1).and_then(|b| upper_ascii(b));
            match sub.as_deref() {
                Some("ID" | "GETNAME" | "SETNAME" | "SETINFO") => {
                    CommandSpec::pass(KeySpec::KeyFree)
                }
                _ => CommandSpec::denied(
                    "CLIENT subcommand is forbidden (only ID, GETNAME, SETNAME, SETINFO allowed)",
                ),
            }
        }
        "SCRIPT" => {
            let sub = args.get(1).and_then(|b| upper_ascii(b));
            match sub.as_deref() {
                Some("LOAD" | "EXISTS") => CommandSpec::pass(KeySpec::KeyFree),
                _ => CommandSpec::denied(
                    "SCRIPT subcommand is forbidden (only LOAD and EXISTS allowed)",
                ),
            }
        }

        // ------------------------------------------------------------------
        // Connection, transaction & auth/handshake
        // ------------------------------------------------------------------
        "AUTH" => CommandSpec::pass(KeySpec::Auth),
        "HELLO" => CommandSpec::pass(KeySpec::Hello),
        "SELECT" => CommandSpec::pass(KeySpec::Select),
        "PING" | "ECHO" | "QUIT" | "RESET" | "MULTI" | "EXEC" | "DISCARD" | "UNWATCH"
        | "TIME" | "INFO" => CommandSpec::pass(KeySpec::KeyFree),

        // ------------------------------------------------------------------
        // Emulated tenant-scoped commands (Founder D5) + SCAN
        // ------------------------------------------------------------------
        "SCAN" => CommandSpec::new(KeySpec::Scan, ReplyMode::StripScan),
        "KEYS" => CommandSpec::pass(KeySpec::Emulated(EmulatedKind::Keys)),
        "DBSIZE" => CommandSpec::pass(KeySpec::Emulated(EmulatedKind::DbSize)),
        "FLUSHDB" => CommandSpec::pass(KeySpec::Emulated(EmulatedKind::FlushDb)),
        "RANDOMKEY" => CommandSpec::pass(KeySpec::Emulated(EmulatedKind::RandomKey)),

        // ------------------------------------------------------------------
        // Pub/Sub
        // ------------------------------------------------------------------
        "PUBLISH" | "SPUBLISH" => CommandSpec::pass(KeySpec::SingleChannel),
        "SUBSCRIBE" | "UNSUBSCRIBE" | "SSUBSCRIBE" | "SUNSUBSCRIBE" => {
            CommandSpec::new(KeySpec::AllChannelsFrom1, ReplyMode::StripPubSub)
        }
        "PSUBSCRIBE" | "PUNSUBSCRIBE" => {
            CommandSpec::new(KeySpec::AllPatternsFrom1, ReplyMode::StripPubSub)
        }

        // ------------------------------------------------------------------
        // Single key at index 1
        // ------------------------------------------------------------------
        // Strings
        "GET" | "SET" | "GETDEL" | "GETEX" | "GETSET" | "SETEX" | "PSETEX" | "SETNX"
        | "APPEND" | "STRLEN" | "INCR" | "INCRBY" | "INCRBYFLOAT" | "DECR" | "DECRBY"
        | "SETRANGE" | "GETRANGE" | "SUBSTR"
        // Generic single-key
        | "TTL" | "PTTL" | "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" | "EXPIRETIME"
        | "PEXPIRETIME" | "PERSIST" | "TYPE" | "DUMP" | "RESTORE"
        // Hashes
        | "HSET" | "HSETNX" | "HGET" | "HMSET" | "HMGET" | "HDEL" | "HEXISTS" | "HLEN"
        | "HKEYS" | "HVALS" | "HGETALL" | "HINCRBY" | "HINCRBYFLOAT" | "HSTRLEN"
        | "HRANDFIELD" | "HSCAN" | "HEXPIRE" | "HPEXPIRE" | "HEXPIREAT" | "HPEXPIREAT"
        | "HEXPIRETIME" | "HPEXPIRETIME" | "HTTL" | "HPTTL" | "HPERSIST" | "HGETDEL"
        | "HGETEX" | "HSETEX"
        // Lists (single-key)
        | "LPUSH" | "LPUSHX" | "RPUSH" | "RPUSHX" | "LPOP" | "RPOP" | "LLEN" | "LRANGE"
        | "LINDEX" | "LSET" | "LREM" | "LTRIM" | "LINSERT" | "LPOS"
        // Sets (single-key)
        | "SADD" | "SREM" | "SMEMBERS" | "SISMEMBER" | "SMISMEMBER" | "SCARD" | "SPOP"
        | "SRANDMEMBER" | "SSCAN"
        // Sorted sets (single-key)
        | "ZADD" | "ZREM" | "ZSCORE" | "ZMSCORE" | "ZRANK" | "ZREVRANK" | "ZINCRBY"
        | "ZCARD" | "ZCOUNT" | "ZLEXCOUNT" | "ZRANGE" | "ZREVRANGE" | "ZRANGEBYSCORE"
        | "ZREVRANGEBYSCORE" | "ZRANGEBYLEX" | "ZREVRANGEBYLEX" | "ZREMRANGEBYRANK"
        | "ZREMRANGEBYSCORE" | "ZREMRANGEBYLEX" | "ZPOPMIN" | "ZPOPMAX" | "ZRANDMEMBER"
        | "ZSCAN"
        // Bitmaps
        | "SETBIT" | "GETBIT" | "BITCOUNT" | "BITPOS" | "BITFIELD" | "BITFIELD_RO"
        // HyperLogLog
        | "PFADD"
        // Geospatial (single-key)
        | "GEOADD" | "GEODIST" | "GEOHASH" | "GEOPOS" | "GEOSEARCH"
        // Streams (single-key)
        | "XADD" | "XLEN" | "XRANGE" | "XREVRANGE" | "XTRIM" | "XDEL" | "XACK" | "XCLAIM"
        | "XAUTOCLAIM" | "XPENDING" => CommandSpec::pass(KeySpec::SingleKey),

        // ------------------------------------------------------------------
        // Two keys at indices 1 and 2
        // ------------------------------------------------------------------
        "RENAME" | "RENAMENX" | "COPY" | "SMOVE" | "LMOVE" | "BLMOVE" | "RPOPLPUSH"
        | "BRPOPLPUSH" | "LCS" | "GEOSEARCHSTORE" | "ZRANGESTORE" => {
            CommandSpec::pass(KeySpec::TwoKeys)
        }

        // ------------------------------------------------------------------
        // All args from index 1 (or 2 for BITOP)
        // ------------------------------------------------------------------
        "DEL" | "UNLINK" | "EXISTS" | "MGET" | "TOUCH" | "WATCH" | "PFCOUNT" | "PFMERGE"
        | "SUNION" | "SUNIONSTORE" | "SINTER" | "SINTERSTORE" | "SDIFF" | "SDIFFSTORE" => {
            CommandSpec::pass(KeySpec::AllFrom(1))
        }
        "BITOP" => CommandSpec::pass(KeySpec::AllFrom(2)),

        // ------------------------------------------------------------------
        // Key-value pairs from index 1
        // ------------------------------------------------------------------
        "MSET" | "MSETNX" => CommandSpec::pass(KeySpec::PairsFrom(1)),

        // ------------------------------------------------------------------
        // All args except trailing timeout
        // ------------------------------------------------------------------
        "BLPOP" | "BRPOP" | "BZPOPMIN" | "BZPOPMAX" => {
            CommandSpec::new(KeySpec::AllExceptLast, ReplyMode::StripFirstKey)
        }

        // ------------------------------------------------------------------
        // numkeys-prefixed commands
        // ------------------------------------------------------------------
        "ZUNION" | "ZINTER" | "ZDIFF" | "ZINTERCARD" | "SINTERCARD" => {
            CommandSpec::pass(KeySpec::NumKeysAt {
                dest_index: None,
                numkeys_index: 1,
            })
        }
        "LMPOP" | "ZMPOP" => CommandSpec::new(
            KeySpec::NumKeysAt {
                dest_index: None,
                numkeys_index: 1,
            },
            ReplyMode::StripFirstKey,
        ),
        "ZUNIONSTORE" | "ZINTERSTORE" | "ZDIFFSTORE" => CommandSpec::pass(KeySpec::NumKeysAt {
            dest_index: Some(1),
            numkeys_index: 2,
        }),
        "BLMPOP" | "BZMPOP" => CommandSpec::new(
            KeySpec::NumKeysAt {
                dest_index: None,
                numkeys_index: 2,
            },
            ReplyMode::StripFirstKey,
        ),
        "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO" | "FCALL" | "FCALL_RO" => {
            CommandSpec::pass(KeySpec::NumKeysAt {
                dest_index: None,
                numkeys_index: 2,
            })
        }

        // ------------------------------------------------------------------
        // Streams keyword-delimited
        // ------------------------------------------------------------------
        "XREAD" | "XREADGROUP" => {
            CommandSpec::new(KeySpec::StreamsKeyword, ReplyMode::StripStreamRead)
        }

        // ------------------------------------------------------------------
        // GeoRadius with optional STORE / STOREDIST
        // ------------------------------------------------------------------
        "GEORADIUS" | "GEORADIUSBYMEMBER" | "GEORADIUS_RO" | "GEORADIUSBYMEMBER_RO" => {
            CommandSpec::pass(KeySpec::GeoRadius)
        }

        // ------------------------------------------------------------------
        // SORT / SORT_RO guarded against BY/GET
        // ------------------------------------------------------------------
        "SORT" | "SORT_RO" => CommandSpec::pass(KeySpec::SortGuarded),

        // ------------------------------------------------------------------
        // Fail-closed default deny on any unknown command
        // ------------------------------------------------------------------
        _ => CommandSpec::denied("unknown or unsupported command (fail-closed)"),
    }
}

/// Returns true if the command enters Pub/Sub subscription mode.
pub fn is_subscribe_command(args: &[Vec<u8>]) -> bool {
    let Some(first) = args.first() else {
        return false;
    };
    matches!(
        upper_ascii(first).as_deref(),
        Some("SUBSCRIBE" | "PSUBSCRIBE" | "SSUBSCRIBE")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|s| s.as_bytes().to_vec()).collect()
    }

    #[test]
    fn covers_all_key_spec_categories() {
        assert_eq!(lookup_command(&cmd(&["get", "k"])).key_spec, KeySpec::SingleKey);
        assert_eq!(
            lookup_command(&cmd(&["OBJECT", "ENCODING", "k"])).key_spec,
            KeySpec::SubcommandKey
        );
        assert_eq!(
            lookup_command(&cmd(&["MEMORY", "USAGE", "k"])).key_spec,
            KeySpec::SubcommandKey
        );
        assert_eq!(
            lookup_command(&cmd(&["XGROUP", "CREATE", "s", "g", "$"])).key_spec,
            KeySpec::SubcommandKey
        );
        assert_eq!(
            lookup_command(&cmd(&["RENAME", "a", "b"])).key_spec,
            KeySpec::TwoKeys
        );
        assert_eq!(
            lookup_command(&cmd(&["MGET", "a", "b"])).key_spec,
            KeySpec::AllFrom(1)
        );
        assert_eq!(
            lookup_command(&cmd(&["BITOP", "AND", "dst", "k1", "k2"])).key_spec,
            KeySpec::AllFrom(2)
        );
        assert_eq!(
            lookup_command(&cmd(&["MSET", "a", "1", "b", "2"])).key_spec,
            KeySpec::PairsFrom(1)
        );
        let blpop = lookup_command(&cmd(&["BLPOP", "q1", "q2", "5"]));
        assert_eq!(blpop.key_spec, KeySpec::AllExceptLast);
        assert_eq!(blpop.reply_mode, ReplyMode::StripFirstKey);

        assert_eq!(
            lookup_command(&cmd(&["ZUNIONSTORE", "dst", "2", "a", "b"])).key_spec,
            KeySpec::NumKeysAt {
                dest_index: Some(1),
                numkeys_index: 2
            }
        );
        assert_eq!(
            lookup_command(&cmd(&["EVAL", "return 1", "1", "k"])).key_spec,
            KeySpec::NumKeysAt {
                dest_index: None,
                numkeys_index: 2
            }
        );
        let xread = lookup_command(&cmd(&["XREAD", "STREAMS", "s1", "0"]));
        assert_eq!(xread.key_spec, KeySpec::StreamsKeyword);
        assert_eq!(xread.reply_mode, ReplyMode::StripStreamRead);
    }

    #[test]
    fn deny_list_and_fail_closed_unknown() {
        for denied in [
            &["FLUSHALL"][..],
            &["SWAPDB", "0", "1"],
            &["MOVE", "k", "1"],
            &["MIGRATE", "127.0.0.1", "6379", "k", "0", "100"],
            &["MONITOR"],
            &["CONFIG", "GET", "*"],
            &["DEBUG", "SEGFAULT"],
            &["ACL", "LIST"],
            &["MODULE", "LIST"],
            &["CLUSTER", "INFO"],
            &["REPLICAOF", "NO", "ONE"],
            &["SLAVEOF", "NO", "ONE"],
            &["SHUTDOWN"],
            &["SAVE"],
            &["BGSAVE"],
            &["BGREWRITEAOF"],
            &["SYNC"],
            &["PSYNC", "?", "-1"],
            &["FUNCTION", "LOAD", "x"],
            &["SCRIPT", "FLUSH"],
            &["SCRIPT", "KILL"],
            &["CLIENT", "KILL", "ID", "1"],
            &["CLIENT", "LIST"],
            &["CLIENT", "TRACKING", "ON"],
            &["CLIENT", "REPLY", "OFF"],
            &["MEMORY", "DOCTOR"],
            &["OBJECT", "HELP"],
            &["TOTALLY_UNKNOWN_CMD", "foo"],
        ] {
            assert!(
                matches!(lookup_command(&cmd(denied)).key_spec, KeySpec::Denied(_)),
                "expected {:?} to be denied",
                denied
            );
        }
    }
}
