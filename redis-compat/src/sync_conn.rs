//! Synchronous `Client`, `Connection`, `PubSub`, `ConnectionLike`, `PubSubCommands`, and `r2d2`
//! drop-in implementations wrapping `::redis`.

use std::collections::HashSet;
use std::time::Duration;

use rand::Rng;

use ::redis::{
    ConnectionInfo, ConnectionLike, ControlFlow, ErrorKind, IntoConnectionInfo, Msg,
    PubSubCommands, RedisError, RedisResult, ToRedisArgs, Value,
};

use gnode_proxy::config::resolve_constellation_config;
use gnode_proxy::rewrite::{
    rewrite_command, EmulatedOp, NamespacePolicy, ReplyTransform, RewriteAction,
};

use crate::translate::{
    args_to_packed, eq_ascii_ci, extract_scan_page, filter_and_strip_msg, is_atomic_pipeline,
    parse_packed_commands, refusal_error, resp_to_redis_value, transform_redis_value,
};

const FLUSH_BATCH_SIZE: usize = 500;

/// Drop-in replacement for `redis::Client` scoped to a single Geodineum service namespace `{<id>}:*`.
#[derive(Debug, Clone)]
pub struct Client {
    pub(crate) inner: ::redis::Client,
    pub(crate) policy: NamespacePolicy,
}

impl Client {
    /// Open a client using standard `redis::Client::open` parameters, reading the tenant service ID
    /// from `GNODE_SERVICE_ID` (or `GNODE_PROXY_SERVICE_ID`).
    pub fn open<T: IntoConnectionInfo>(params: T) -> RedisResult<Self> {
        let service_id = std::env::var("GNODE_SERVICE_ID")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                std::env::var("GNODE_PROXY_SERVICE_ID")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .ok_or_else(|| {
                RedisError::from((
                    ErrorKind::InvalidClientConfig,
                    "GNODE_SERVICE_ID or GNODE_PROXY_SERVICE_ID must be set when using gnode-redis Client::open (or use Client::open_for_service / Client::from_constellation)",
                ))
            })?;
        Self::open_for_service(params, service_id)
    }

    /// Open a client with an explicit Geodineum `service_id`.
    pub fn open_for_service<T: IntoConnectionInfo>(
        params: T,
        service_id: impl AsRef<str>,
    ) -> RedisResult<Self> {
        let policy = NamespacePolicy::new(service_id.as_ref()).map_err(|e| {
            RedisError::from((ErrorKind::InvalidClientConfig, "Invalid service_id", e))
        })?;
        let info = params.into_connection_info()?;
        if info.redis.db != 0 {
            return Err(RedisError::from((
                ErrorKind::InvalidClientConfig,
                "Non-zero Redis database is forbidden in Constellation namespace mode; use db 0",
            )));
        }
        let inner = ::redis::Client::open(info)?;
        Ok(Self { inner, policy })
    }

    /// Zero-URL auto-connect to the local Geodineum Constellation ValKey using `bootstrap.env`
    /// and the 6-step credential resolution (`VALKEY_PASSWORD` → ... → `valkey_client_<id>.password`).
    pub fn from_constellation(service_id: impl AsRef<str>) -> RedisResult<Self> {
        let cfg = resolve_constellation_config(service_id.as_ref()).map_err(|e| {
            RedisError::from((
                ErrorKind::InvalidClientConfig,
                "Failed to resolve Constellation configuration",
                e.to_string(),
            ))
        })?;
        let url = cfg.redis_url();
        Self::open_for_service(url, &cfg.policy.service_id)
    }

    /// Return the configured Constellation service ID.
    pub fn service_id(&self) -> &str {
        &self.policy.service_id
    }

    /// Return the underlying namespace policy.
    pub fn namespace_policy(&self) -> &NamespacePolicy {
        &self.policy
    }

    /// Return a reference to the underlying `ConnectionInfo`.
    pub fn get_connection_info(&self) -> &ConnectionInfo {
        self.inner.get_connection_info()
    }

    /// Open a synchronous namespace-translating connection.
    pub fn get_connection(&self) -> RedisResult<Connection> {
        let inner = self.inner.get_connection()?;
        Ok(Connection::new(inner, self.policy.clone()))
    }

    /// Open a synchronous namespace-translating connection with a connect timeout.
    pub fn get_connection_with_timeout(&self, timeout: Duration) -> RedisResult<Connection> {
        let inner = self.inner.get_connection_with_timeout(timeout)?;
        Ok(Connection::new(inner, self.policy.clone()))
    }

    /// Open an async multiplexed connection.
    #[cfg(feature = "tokio-comp")]
    pub async fn get_multiplexed_async_connection(
        &self,
    ) -> RedisResult<crate::aio::MultiplexedConnection> {
        let inner = self.inner.get_multiplexed_async_connection().await?;
        Ok(crate::aio::MultiplexedConnection::new(
            inner,
            self.policy.clone(),
        ))
    }

    /// Open an async multiplexed connection with custom config.
    #[cfg(feature = "tokio-comp")]
    pub async fn get_multiplexed_async_connection_with_config(
        &self,
        config: &::redis::AsyncConnectionConfig,
    ) -> RedisResult<crate::aio::MultiplexedConnection> {
        let inner = self
            .inner
            .get_multiplexed_async_connection_with_config(config)
            .await?;
        Ok(crate::aio::MultiplexedConnection::new(
            inner,
            self.policy.clone(),
        ))
    }

    /// Open a Tokio multiplexed connection.
    #[cfg(feature = "tokio-comp")]
    pub async fn get_multiplexed_tokio_connection(
        &self,
    ) -> RedisResult<crate::aio::MultiplexedConnection> {
        let inner = self.inner.get_multiplexed_tokio_connection().await?;
        Ok(crate::aio::MultiplexedConnection::new(
            inner,
            self.policy.clone(),
        ))
    }

    /// Open an async Pub/Sub connection with automatic channel/pattern scoping and filtering.
    #[cfg(feature = "tokio-comp")]
    pub async fn get_async_pubsub(&self) -> RedisResult<crate::aio::PubSub> {
        let inner = self.inner.get_async_pubsub().await?;
        Ok(crate::aio::PubSub::new(inner, self.policy.clone()))
    }

    /// Open a reconnecting async `ConnectionManager`.
    #[cfg(feature = "connection-manager")]
    pub async fn get_connection_manager(&self) -> RedisResult<crate::aio::ConnectionManager> {
        let inner = self.inner.get_connection_manager().await?;
        Ok(crate::aio::ConnectionManager::new_inner(
            inner,
            self.policy.clone(),
        ))
    }

    /// Open a reconnecting async `ConnectionManager` with custom backoff/timeout config.
    #[cfg(feature = "connection-manager")]
    pub async fn get_connection_manager_with_config(
        &self,
        config: ::redis::aio::ConnectionManagerConfig,
    ) -> RedisResult<crate::aio::ConnectionManager> {
        let inner = self
            .inner
            .get_connection_manager_with_config(config)
            .await?;
        Ok(crate::aio::ConnectionManager::new_inner(
            inner,
            self.policy.clone(),
        ))
    }
}

impl ConnectionLike for Client {
    fn req_packed_command(&mut self, cmd: &[u8]) -> RedisResult<Value> {
        self.get_connection()?.req_packed_command(cmd)
    }

    fn req_packed_commands(
        &mut self,
        cmd: &[u8],
        offset: usize,
        count: usize,
    ) -> RedisResult<Vec<Value>> {
        self.get_connection()?
            .req_packed_commands(cmd, offset, count)
    }

    fn get_db(&self) -> i64 {
        0
    }

    fn check_connection(&mut self) -> bool {
        if let Ok(mut conn) = self.get_connection() {
            conn.check_connection()
        } else {
            false
        }
    }

    fn is_open(&self) -> bool {
        if let Ok(conn) = self.get_connection() {
            conn.is_open()
        } else {
            false
        }
    }
}

#[cfg(feature = "r2d2")]
impl ::r2d2::ManageConnection for Client {
    type Connection = Connection;
    type Error = RedisError;

    fn connect(&self) -> Result<Self::Connection, Self::Error> {
        self.get_connection()
    }

    fn is_valid(&self, conn: &mut Self::Connection) -> Result<(), Self::Error> {
        if conn.check_connection() {
            Ok(())
        } else {
            Err(RedisError::from(std::io::Error::from(
                std::io::ErrorKind::BrokenPipe,
            )))
        }
    }

    fn has_broken(&self, conn: &mut Self::Connection) -> bool {
        !conn.is_open()
    }
}

/// Drop-in replacement for `redis::Connection` performing in-process `{<id>}:*` translation.
pub struct Connection {
    inner: ::redis::Connection,
    policy: NamespacePolicy,
    in_multi: bool,
    multi_transforms: Vec<ReplyTransform>,
}

impl Connection {
    pub(crate) fn new(inner: ::redis::Connection, policy: NamespacePolicy) -> Self {
        Self {
            inner,
            policy,
            in_multi: false,
            multi_transforms: Vec::new(),
        }
    }

    /// Return the tenant namespace policy.
    pub fn namespace_policy(&self) -> &NamespacePolicy {
        &self.policy
    }

    /// Set the write timeout for the underlying connection.
    pub fn set_write_timeout(&self, dur: Option<Duration>) -> RedisResult<()> {
        self.inner.set_write_timeout(dur)
    }

    /// Set the read timeout for the underlying connection.
    pub fn set_read_timeout(&self, dur: Option<Duration>) -> RedisResult<()> {
        self.inner.set_read_timeout(dur)
    }

    /// Enter synchronous Pub/Sub mode with automatic channel/pattern prefixing and filtering.
    pub fn as_pubsub(&mut self) -> PubSub<'_> {
        PubSub {
            inner: self.inner.as_pubsub(),
            policy: self.policy.clone(),
        }
    }

    fn execute_single_args(&mut self, args: &[Vec<u8>]) -> RedisResult<Value> {
        match rewrite_command(args, &self.policy, self.in_multi) {
            RewriteAction::Refuse(msg) => Err(refusal_error(msg)),
            RewriteAction::LocalReply(val) => resp_to_redis_value(val),
            RewriteAction::Emulate(op) => emulate_sync(op, &self.policy, &mut self.inner),
            RewriteAction::AuthRewrite { args: rewritten } => {
                let packed = args_to_packed(&rewritten);
                self.inner.req_packed_command(&packed)
            }
            RewriteAction::Forward {
                args: rewritten,
                reply_transform,
            } => {
                let packed = args_to_packed(&rewritten);
                let reply = self.inner.req_packed_command(&packed)?;

                if eq_ascii_ci(&rewritten[0], b"MULTI") {
                    self.in_multi = true;
                    self.multi_transforms.clear();
                    Ok(reply)
                } else if eq_ascii_ci(&rewritten[0], b"EXEC") {
                    let transforms = std::mem::take(&mut self.multi_transforms);
                    self.in_multi = false;
                    transform_redis_value(reply, ReplyTransform::MultiExec(transforms), &self.policy)
                } else if eq_ascii_ci(&rewritten[0], b"DISCARD")
                    || eq_ascii_ci(&rewritten[0], b"RESET")
                {
                    self.multi_transforms.clear();
                    self.in_multi = false;
                    Ok(reply)
                } else if self.in_multi {
                    if matches!(&reply, Value::SimpleString(s) if s == "QUEUED") {
                        self.multi_transforms.push(reply_transform);
                    }
                    Ok(reply)
                } else {
                    transform_redis_value(reply, reply_transform, &self.policy)
                }
            }
        }
    }
}

impl ConnectionLike for Connection {
    fn req_packed_command(&mut self, cmd: &[u8]) -> RedisResult<Value> {
        let mut frames = parse_packed_commands(cmd)?;
        if frames.len() != 1 {
            return Err(RedisError::from((
                ErrorKind::ParseError,
                "Expected a single command frame in req_packed_command",
            )));
        }
        let args = frames.pop().unwrap();
        self.execute_single_args(&args)
    }

    fn req_packed_commands(
        &mut self,
        cmd: &[u8],
        offset: usize,
        count: usize,
    ) -> RedisResult<Vec<Value>> {
        let frames = parse_packed_commands(cmd)?;
        if frames.is_empty() {
            return Ok(Vec::new());
        }

        // Fast & faithful path for Pipeline::atomic() (MULTI ... EXEC)
        if is_atomic_pipeline(&frames, offset, count) {
            let inner_frames = &frames[1..frames.len() - 1];
            let mut packed_out = Vec::new();
            packed_out.extend_from_slice(&args_to_packed(&frames[0])); // MULTI
            let mut inner_transforms = Vec::with_capacity(inner_frames.len());

            for f in inner_frames {
                match rewrite_command(f, &self.policy, true) {
                    RewriteAction::Refuse(msg) => return Err(refusal_error(msg)),
                    RewriteAction::Emulate(_) => {
                        return Err(refusal_error(
                            "ERR emulated command cannot run inside atomic MULTI/EXEC pipeline",
                        ));
                    }
                    RewriteAction::LocalReply(_) => {
                        return Err(refusal_error(
                            "ERR local-only command cannot run inside atomic MULTI/EXEC pipeline",
                        ));
                    }
                    RewriteAction::AuthRewrite { args } => {
                        packed_out.extend_from_slice(&args_to_packed(&args));
                        inner_transforms.push(ReplyTransform::None);
                    }
                    RewriteAction::Forward {
                        args,
                        reply_transform,
                    } => {
                        packed_out.extend_from_slice(&args_to_packed(&args));
                        inner_transforms.push(reply_transform);
                    }
                }
            }
            packed_out.extend_from_slice(&args_to_packed(&frames[frames.len() - 1])); // EXEC

            let mut res = self.inner.req_packed_commands(&packed_out, offset, count)?;
            if let Some(exec_val) = res.pop() {
                let transformed = transform_redis_value(
                    exec_val,
                    ReplyTransform::MultiExec(inner_transforms),
                    &self.policy,
                )?;
                return Ok(vec![transformed]);
            }
            return Ok(res);
        }

        // Non-atomic pipeline: validate all commands upfront, then batch contiguous forwards
        let mut actions = Vec::with_capacity(frames.len());
        let mut has_non_forward = false;
        for f in &frames {
            let action = rewrite_command(f, &self.policy, self.in_multi);
            match &action {
                RewriteAction::Refuse(msg) => return Err(refusal_error(msg.clone())),
                RewriteAction::Emulate(_) | RewriteAction::LocalReply(_) => {
                    has_non_forward = true;
                }
                RewriteAction::Forward { args, .. } => {
                    if eq_ascii_ci(&args[0], b"MULTI")
                        || eq_ascii_ci(&args[0], b"EXEC")
                        || eq_ascii_ci(&args[0], b"DISCARD")
                        || eq_ascii_ci(&args[0], b"RESET")
                    {
                        has_non_forward = true;
                    }
                }
                RewriteAction::AuthRewrite { .. } => {}
            }
            actions.push(action);
        }

        if !has_non_forward && !self.in_multi {
            let mut packed_out = Vec::new();
            let mut transforms = Vec::with_capacity(actions.len());
            for action in actions {
                match action {
                    RewriteAction::Forward {
                        args,
                        reply_transform,
                    } => {
                        packed_out.extend_from_slice(&args_to_packed(&args));
                        transforms.push(reply_transform);
                    }
                    RewriteAction::AuthRewrite { args } => {
                        packed_out.extend_from_slice(&args_to_packed(&args));
                        transforms.push(ReplyTransform::None);
                    }
                    _ => unreachable!(),
                }
            }
            let raw_replies = self.inner.req_packed_commands(&packed_out, offset, count)?;
            let mut out = Vec::with_capacity(raw_replies.len());
            for (idx, val) in raw_replies.into_iter().enumerate() {
                let t = transforms
                    .get(offset + idx)
                    .cloned()
                    .unwrap_or(ReplyTransform::None);
                out.push(transform_redis_value(val, t, &self.policy)?);
            }
            return Ok(out);
        }

        // Mixed pipeline (contains emulated commands, local replies, or manual MULTI/EXEC)
        let mut all_replies = Vec::with_capacity(frames.len());
        for f in &frames {
            all_replies.push(self.execute_single_args(f)?);
        }
        let end = (offset + count).min(all_replies.len());
        let start = offset.min(end);
        Ok(all_replies.drain(start..end).collect())
    }

    fn get_db(&self) -> i64 {
        0
    }

    fn check_connection(&mut self) -> bool {
        self.inner.check_connection()
    }

    fn is_open(&self) -> bool {
        self.inner.is_open()
    }
}

impl PubSubCommands for Connection {
    fn subscribe<C, F, U>(&mut self, channels: C, mut func: F) -> RedisResult<U>
    where
        F: FnMut(Msg) -> ControlFlow<U>,
        C: ToRedisArgs,
    {
        let mut pubsub = self.as_pubsub();
        pubsub.subscribe(channels)?;
        loop {
            let msg = pubsub.get_message()?;
            if let ControlFlow::Break(val) = func(msg) {
                return Ok(val);
            }
        }
    }

    fn psubscribe<P, F, U>(&mut self, pchannels: P, mut func: F) -> RedisResult<U>
    where
        F: FnMut(Msg) -> ControlFlow<U>,
        P: ToRedisArgs,
    {
        let mut pubsub = self.as_pubsub();
        pubsub.psubscribe(pchannels)?;
        loop {
            let msg = pubsub.get_message()?;
            if let ControlFlow::Break(val) = func(msg) {
                return Ok(val);
            }
        }
    }
}

/// Drop-in replacement for `redis::PubSub<'a>` scoping channels/patterns and filtering incoming messages.
pub struct PubSub<'a> {
    inner: ::redis::PubSub<'a>,
    policy: NamespacePolicy,
}

impl<'a> PubSub<'a> {
    pub fn subscribe<T: ToRedisArgs>(&mut self, channel: T) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel
            .to_redis_args()
            .into_iter()
            .map(|c| self.policy.prefix_channel(&c))
            .collect();
        self.inner.subscribe(&prefixed)
    }

    pub fn psubscribe<T: ToRedisArgs>(&mut self, pchannel: T) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = pchannel
            .to_redis_args()
            .into_iter()
            .map(|p| self.policy.prefix_channel(&p))
            .collect();
        self.inner.psubscribe(&prefixed)
    }

    pub fn unsubscribe<T: ToRedisArgs>(&mut self, channel: T) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel
            .to_redis_args()
            .into_iter()
            .map(|c| self.policy.prefix_channel(&c))
            .collect();
        self.inner.unsubscribe(&prefixed)
    }

    pub fn punsubscribe<T: ToRedisArgs>(&mut self, pchannel: T) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = pchannel
            .to_redis_args()
            .into_iter()
            .map(|p| self.policy.prefix_channel(&p))
            .collect();
        self.inner.punsubscribe(&prefixed)
    }

    /// Block until the next tenant-scoped message arrives, stripping `{<id>}:` and silently
    /// dropping any foreign message or foreign `__keyevent@0__:` payload.
    pub fn get_message(&mut self) -> RedisResult<Msg> {
        loop {
            let raw = self.inner.get_message()?;
            if let Some(msg) = filter_and_strip_msg(raw, &self.policy) {
                return Ok(msg);
            }
        }
    }

    pub fn set_read_timeout(&self, dur: Option<Duration>) -> RedisResult<()> {
        self.inner.set_read_timeout(dur)
    }
}

/// Emulate `KEYS`, `DBSIZE`, `FLUSHDB`, `RANDOMKEY` strictly over `{<id>}:*` via `SCAN`.
fn emulate_sync(
    op: EmulatedOp,
    policy: &NamespacePolicy,
    inner: &mut ::redis::Connection,
) -> RedisResult<Value> {
    let full_pattern = match &op {
        EmulatedOp::Keys { pattern } => policy.prefix_key(pattern),
        EmulatedOp::DbSize | EmulatedOp::FlushDb | EmulatedOp::RandomKey => {
            policy.prefix_key(b"*")
        }
    };

    let raw_keys = scan_all_sync(&full_pattern, policy, inner)?;

    match op {
        EmulatedOp::Keys { .. } => {
            let stripped = raw_keys
                .into_iter()
                .filter_map(|k| policy.strip_key(&k).map(|s| Value::BulkString(s.to_vec())))
                .collect();
            Ok(Value::Array(stripped))
        }
        EmulatedOp::DbSize => Ok(Value::Int(raw_keys.len() as i64)),
        EmulatedOp::RandomKey => {
            if raw_keys.is_empty() {
                return Ok(Value::Nil);
            }
            let idx = rand::thread_rng().gen_range(0..raw_keys.len());
            Ok(policy
                .strip_key(&raw_keys[idx])
                .map(|s| Value::BulkString(s.to_vec()))
                .unwrap_or(Value::Nil))
        }
        EmulatedOp::FlushDb => {
            for chunk in raw_keys.chunks(FLUSH_BATCH_SIZE) {
                let mut unlink = Vec::with_capacity(chunk.len() + 1);
                unlink.push(b"UNLINK".to_vec());
                unlink.extend(chunk.iter().cloned());
                let packed = args_to_packed(&unlink);
                if inner.req_packed_command(&packed).is_err() {
                    let mut del = Vec::with_capacity(chunk.len() + 1);
                    del.push(b"DEL".to_vec());
                    del.extend(chunk.iter().cloned());
                    inner.req_packed_command(&args_to_packed(&del))?;
                }
            }
            Ok(Value::Okay)
        }
    }
}

fn scan_all_sync(
    full_pattern: &[u8],
    policy: &NamespacePolicy,
    inner: &mut ::redis::Connection,
) -> RedisResult<Vec<Vec<u8>>> {
    let mut cursor = b"0".to_vec();
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    let mut ordered: Vec<Vec<u8>> = Vec::new();

    loop {
        let scan_args = vec![
            b"SCAN".to_vec(),
            cursor,
            b"MATCH".to_vec(),
            full_pattern.to_vec(),
            b"COUNT".to_vec(),
            b"1000".to_vec(),
        ];
        let val = inner.req_packed_command(&args_to_packed(&scan_args))?;
        let (next_cursor, page) = extract_scan_page(val, policy)?;
        for key in page {
            if seen.insert(key.clone()) {
                ordered.push(key);
            }
        }
        cursor = next_cursor;
        if cursor == b"0" {
            break;
        }
    }

    Ok(ordered)
}
