//! Asynchronous `aio::MultiplexedConnection`, `aio::ConnectionManager`, and `aio::PubSub`
//! drop-in implementations wrapping `::redis::aio`.

use std::collections::HashSet;
use std::time::Duration;

use futures_util::{FutureExt, Stream, StreamExt};
use rand::Rng;

use ::redis::aio::ConnectionLike;
use ::redis::{
    Cmd, ErrorKind, Msg, Pipeline, RedisError, RedisFuture, RedisResult, ToRedisArgs, Value,
};

use gnode_proxy::rewrite::{
    rewrite_command, EmulatedOp, NamespacePolicy, ReplyTransform, RewriteAction,
};

use crate::translate::{
    args_to_cmd, extract_scan_page, filter_and_strip_msg, is_atomic_pipeline,
    parse_packed_commands, refusal_error, resp_to_redis_value, transform_redis_value,
};

const FLUSH_BATCH_SIZE: usize = 500;

/// Drop-in replacement for `redis::aio::MultiplexedConnection` with in-process `{<id>}:*` translation.
#[derive(Clone)]
pub struct MultiplexedConnection {
    inner: ::redis::aio::MultiplexedConnection,
    policy: NamespacePolicy,
}

impl MultiplexedConnection {
    pub(crate) fn new(
        inner: ::redis::aio::MultiplexedConnection,
        policy: NamespacePolicy,
    ) -> Self {
        Self { inner, policy }
    }

    pub fn namespace_policy(&self) -> &NamespacePolicy {
        &self.policy
    }

    pub fn set_response_timeout(&mut self, timeout: Duration) {
        self.inner.set_response_timeout(timeout);
    }

    pub async fn send_packed_command(&mut self, cmd: &Cmd) -> RedisResult<Value> {
        exec_single_async(&mut self.inner, cmd, &self.policy).await
    }

    pub async fn send_packed_commands(
        &mut self,
        cmd: &Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisResult<Vec<Value>> {
        exec_pipeline_async(&mut self.inner, cmd, offset, count, &self.policy).await
    }

    pub async fn subscribe(&mut self, channel_name: impl ToRedisArgs) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel_name
            .to_redis_args()
            .into_iter()
            .map(|c| self.policy.prefix_channel(&c))
            .collect();
        self.inner.subscribe(&prefixed).await
    }

    pub async fn unsubscribe(&mut self, channel_name: impl ToRedisArgs) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel_name
            .to_redis_args()
            .into_iter()
            .map(|c| self.policy.prefix_channel(&c))
            .collect();
        self.inner.unsubscribe(&prefixed).await
    }

    pub async fn psubscribe(&mut self, channel_pattern: impl ToRedisArgs) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel_pattern
            .to_redis_args()
            .into_iter()
            .map(|p| self.policy.prefix_channel(&p))
            .collect();
        self.inner.psubscribe(&prefixed).await
    }

    pub async fn punsubscribe(&mut self, channel_pattern: impl ToRedisArgs) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel_pattern
            .to_redis_args()
            .into_iter()
            .map(|p| self.policy.prefix_channel(&p))
            .collect();
        self.inner.punsubscribe(&prefixed).await
    }
}

impl ConnectionLike for MultiplexedConnection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        exec_single_async(&mut self.inner, cmd, &self.policy).boxed()
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        exec_pipeline_async(&mut self.inner, cmd, offset, count, &self.policy).boxed()
    }

    fn get_db(&self) -> i64 {
        0
    }
}

/// Drop-in replacement for `redis::aio::ConnectionManager` with in-process `{<id>}:*` translation.
#[cfg(feature = "connection-manager")]
#[derive(Clone)]
pub struct ConnectionManager {
    inner: ::redis::aio::ConnectionManager,
    policy: NamespacePolicy,
}

#[cfg(feature = "connection-manager")]
impl ConnectionManager {
    pub(crate) fn new_inner(
        inner: ::redis::aio::ConnectionManager,
        policy: NamespacePolicy,
    ) -> Self {
        Self { inner, policy }
    }

    /// Construct a new reconnecting `ConnectionManager` from a `gnode_redis::Client`.
    pub async fn new(client: crate::Client) -> RedisResult<Self> {
        let inner = ::redis::aio::ConnectionManager::new(client.inner).await?;
        Ok(Self {
            inner,
            policy: client.policy,
        })
    }

    /// Construct a new reconnecting `ConnectionManager` with custom config.
    pub async fn new_with_config(
        client: crate::Client,
        config: ::redis::aio::ConnectionManagerConfig,
    ) -> RedisResult<Self> {
        let inner = ::redis::aio::ConnectionManager::new_with_config(client.inner, config).await?;
        Ok(Self {
            inner,
            policy: client.policy,
        })
    }

    pub fn namespace_policy(&self) -> &NamespacePolicy {
        &self.policy
    }

    pub async fn send_packed_command(&mut self, cmd: &Cmd) -> RedisResult<Value> {
        exec_single_async(&mut self.inner, cmd, &self.policy).await
    }

    pub async fn send_packed_commands(
        &mut self,
        cmd: &Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisResult<Vec<Value>> {
        exec_pipeline_async(&mut self.inner, cmd, offset, count, &self.policy).await
    }

    pub async fn subscribe(&mut self, channel_name: impl ToRedisArgs) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel_name
            .to_redis_args()
            .into_iter()
            .map(|c| self.policy.prefix_channel(&c))
            .collect();
        self.inner.subscribe(&prefixed).await
    }

    pub async fn unsubscribe(&mut self, channel_name: impl ToRedisArgs) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel_name
            .to_redis_args()
            .into_iter()
            .map(|c| self.policy.prefix_channel(&c))
            .collect();
        self.inner.unsubscribe(&prefixed).await
    }

    pub async fn psubscribe(&mut self, channel_pattern: impl ToRedisArgs) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel_pattern
            .to_redis_args()
            .into_iter()
            .map(|p| self.policy.prefix_channel(&p))
            .collect();
        self.inner.psubscribe(&prefixed).await
    }

    pub async fn punsubscribe(&mut self, channel_pattern: impl ToRedisArgs) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel_pattern
            .to_redis_args()
            .into_iter()
            .map(|p| self.policy.prefix_channel(&p))
            .collect();
        self.inner.punsubscribe(&prefixed).await
    }
}

#[cfg(feature = "connection-manager")]
impl ConnectionLike for ConnectionManager {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        exec_single_async(&mut self.inner, cmd, &self.policy).boxed()
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        exec_pipeline_async(&mut self.inner, cmd, offset, count, &self.policy).boxed()
    }

    fn get_db(&self) -> i64 {
        0
    }
}

/// Drop-in replacement for `redis::aio::PubSub` scoping channels/patterns and filtering incoming messages.
pub struct PubSub {
    inner: ::redis::aio::PubSub,
    policy: NamespacePolicy,
}

impl PubSub {
    pub(crate) fn new(inner: ::redis::aio::PubSub, policy: NamespacePolicy) -> Self {
        Self { inner, policy }
    }

    pub async fn subscribe<T: ToRedisArgs>(&mut self, channel: T) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel
            .to_redis_args()
            .into_iter()
            .map(|c| self.policy.prefix_channel(&c))
            .collect();
        self.inner.subscribe(&prefixed).await
    }

    pub async fn psubscribe<T: ToRedisArgs>(&mut self, pchannel: T) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = pchannel
            .to_redis_args()
            .into_iter()
            .map(|p| self.policy.prefix_channel(&p))
            .collect();
        self.inner.psubscribe(&prefixed).await
    }

    pub async fn unsubscribe<T: ToRedisArgs>(&mut self, channel: T) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = channel
            .to_redis_args()
            .into_iter()
            .map(|c| self.policy.prefix_channel(&c))
            .collect();
        self.inner.unsubscribe(&prefixed).await
    }

    pub async fn punsubscribe<T: ToRedisArgs>(&mut self, pchannel: T) -> RedisResult<()> {
        let prefixed: Vec<Vec<u8>> = pchannel
            .to_redis_args()
            .into_iter()
            .map(|p| self.policy.prefix_channel(&p))
            .collect();
        self.inner.punsubscribe(&prefixed).await
    }

    /// Return an async `Stream` of tenant-scoped `Msg`s (prefixes stripped, foreign frames dropped).
    pub fn on_message(&mut self) -> impl Stream<Item = Msg> + '_ {
        let policy = self.policy.clone();
        self.inner
            .on_message()
            .filter_map(move |msg| std::future::ready(filter_and_strip_msg(msg, &policy)))
    }

    /// Consume `PubSub` and return an owned async `Stream` of tenant-scoped `Msg`s.
    pub fn into_on_message(self) -> impl Stream<Item = Msg> {
        let policy = self.policy;
        self.inner
            .into_on_message()
            .filter_map(move |msg| std::future::ready(filter_and_strip_msg(msg, &policy)))
    }
}

async fn exec_single_async<C: ConnectionLike + Send>(
    inner: &mut C,
    cmd: &Cmd,
    policy: &NamespacePolicy,
) -> RedisResult<Value> {
    // Parse packed bytes so private `Cmd::cursor` (SCAN/HSCAN/SSCAN/ZSCAN) is preserved!
    let packed = cmd.get_packed_command();
    let mut frames = parse_packed_commands(&packed)?;
    if frames.len() != 1 {
        return Err(RedisError::from((
            ErrorKind::ParseError,
            "Expected a single command frame in async req_packed_command",
        )));
    }
    let args = frames.pop().unwrap();
    exec_single_args_async(inner, &args, policy).await
}

async fn exec_single_args_async<C: ConnectionLike + Send>(
    inner: &mut C,
    args: &[Vec<u8>],
    policy: &NamespacePolicy,
) -> RedisResult<Value> {
    match rewrite_command(args, policy, false) {
        RewriteAction::Refuse(msg) => Err(refusal_error(msg)),
        RewriteAction::LocalReply(val) => resp_to_redis_value(val),
        RewriteAction::Emulate(op) => emulate_async(op, policy, inner).await,
        RewriteAction::AuthRewrite { args: rewritten } => {
            let cmd = args_to_cmd(&rewritten);
            inner.req_packed_command(&cmd).await
        }
        RewriteAction::Forward {
            args: rewritten,
            reply_transform,
        } => {
            let cmd = args_to_cmd(&rewritten);
            let reply = inner.req_packed_command(&cmd).await?;
            transform_redis_value(reply, reply_transform, policy)
        }
    }
}

async fn exec_pipeline_async<C: ConnectionLike + Send>(
    inner: &mut C,
    pipe: &Pipeline,
    offset: usize,
    count: usize,
    policy: &NamespacePolicy,
) -> RedisResult<Vec<Value>> {
    // Parse packed pipeline bytes so private `Pipeline::transaction_mode` is detected accurately!
    let packed = pipe.get_packed_pipeline();
    let frames = parse_packed_commands(&packed)?;
    if frames.is_empty() {
        return Ok(Vec::new());
    }

    // Atomic pipeline (`pipe.atomic()` -> MULTI ... EXEC)
    if is_atomic_pipeline(&frames, offset, count) {
        let inner_frames = &frames[1..frames.len() - 1];
        let mut rewritten_pipe = Pipeline::with_capacity(inner_frames.len());
        rewritten_pipe.atomic();
        let mut inner_transforms = Vec::with_capacity(inner_frames.len());

        for f in inner_frames {
            match rewrite_command(f, policy, true) {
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
                    rewritten_pipe.add_command(args_to_cmd(&args));
                    inner_transforms.push(ReplyTransform::None);
                }
                RewriteAction::Forward {
                    args,
                    reply_transform,
                } => {
                    rewritten_pipe.add_command(args_to_cmd(&args));
                    inner_transforms.push(reply_transform);
                }
            }
        }

        let mut res = inner
            .req_packed_commands(&rewritten_pipe, offset, count)
            .await?;
        if let Some(exec_val) = res.pop() {
            let transformed = transform_redis_value(
                exec_val,
                ReplyTransform::MultiExec(inner_transforms),
                policy,
            )?;
            return Ok(vec![transformed]);
        }
        return Ok(res);
    }

    // Non-atomic pipeline: validate upfront
    let mut actions = Vec::with_capacity(frames.len());
    let mut has_non_forward = false;
    for f in &frames {
        let action = rewrite_command(f, policy, false);
        match &action {
            RewriteAction::Refuse(msg) => return Err(refusal_error(msg.clone())),
            RewriteAction::Emulate(_) | RewriteAction::LocalReply(_) => {
                has_non_forward = true;
            }
            RewriteAction::Forward { .. } | RewriteAction::AuthRewrite { .. } => {}
        }
        actions.push(action);
    }

    if !has_non_forward {
        let mut rewritten_pipe = Pipeline::with_capacity(actions.len());
        let mut transforms = Vec::with_capacity(actions.len());
        for action in actions {
            match action {
                RewriteAction::Forward {
                    args,
                    reply_transform,
                } => {
                    rewritten_pipe.add_command(args_to_cmd(&args));
                    transforms.push(reply_transform);
                }
                RewriteAction::AuthRewrite { args } => {
                    rewritten_pipe.add_command(args_to_cmd(&args));
                    transforms.push(ReplyTransform::None);
                }
                _ => unreachable!(),
            }
        }
        let raw_replies = inner
            .req_packed_commands(&rewritten_pipe, offset, count)
            .await?;
        let mut out = Vec::with_capacity(raw_replies.len());
        for (idx, val) in raw_replies.into_iter().enumerate() {
            let t = transforms
                .get(offset + idx)
                .cloned()
                .unwrap_or(ReplyTransform::None);
            out.push(transform_redis_value(val, t, policy)?);
        }
        return Ok(out);
    }

    // Mixed pipeline with emulated or local-only commands
    let mut all_replies = Vec::with_capacity(frames.len());
    for f in &frames {
        all_replies.push(exec_single_args_async(inner, f, policy).await?);
    }
    let end = (offset + count).min(all_replies.len());
    let start = offset.min(end);
    Ok(all_replies.drain(start..end).collect())
}

async fn emulate_async<C: ConnectionLike + Send>(
    op: EmulatedOp,
    policy: &NamespacePolicy,
    inner: &mut C,
) -> RedisResult<Value> {
    let full_pattern = match &op {
        EmulatedOp::Keys { pattern } => policy.prefix_key(pattern),
        EmulatedOp::DbSize | EmulatedOp::FlushDb | EmulatedOp::RandomKey => {
            policy.prefix_key(b"*")
        }
    };

    let raw_keys = scan_all_async(&full_pattern, policy, inner).await?;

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
                let cmd = args_to_cmd(&unlink);
                if inner.req_packed_command(&cmd).await.is_err() {
                    let mut del = Vec::with_capacity(chunk.len() + 1);
                    del.push(b"DEL".to_vec());
                    del.extend(chunk.iter().cloned());
                    let del_cmd = args_to_cmd(&del);
                    inner.req_packed_command(&del_cmd).await?;
                }
            }
            Ok(Value::Okay)
        }
    }
}

async fn scan_all_async<C: ConnectionLike + Send>(
    full_pattern: &[u8],
    policy: &NamespacePolicy,
    inner: &mut C,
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
        let cmd = args_to_cmd(&scan_args);
        let val = inner.req_packed_command(&cmd).await?;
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
