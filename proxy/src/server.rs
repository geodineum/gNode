//! 1:1 Tokio RESP2/RESP3 proxy server supporting TCP+AUTH pass-through and Unix socket (`0660`).

use std::collections::HashSet;
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::BytesMut;
use rand::Rng;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
#[cfg(unix)]
use tokio::net::UnixListener;
use tracing::{debug, info, warn};

use crate::config::{ListenAddr, ProxyConfig};
use crate::resp::{
    decode_frame, decode_resp_frame, encode_command, encode_frame_with_protocol,
    extract_command_args, RespError, RespValue,
};
use crate::rewrite::{
    filter_pubsub_frame, rewrite_command, transform_reply, EmulatedOp, NamespacePolicy,
    ReplyTransform, RewriteAction,
};
use crate::spec::is_subscribe_command;

const SCAN_COUNT: &[u8] = b"1000";
const FLUSH_BATCH_SIZE: usize = 500;

#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("RESP protocol error: {0}")]
    Resp(#[from] RespError),
    #[error("upstream authentication failed: {0}")]
    UpstreamAuth(String),
    #[error("unix sockets are not supported on this platform")]
    UnixUnsupported,
}

enum Listener {
    Tcp {
        listener: TcpListener,
        local_addr: SocketAddr,
    },
    #[cfg(unix)]
    Unix {
        listener: UnixListener,
        path: PathBuf,
    },
}

/// Bound `gnode-proxy` server ready to accept client connections.
pub struct ProxyServer {
    config: Arc<ProxyConfig>,
    listener: Listener,
}

impl ProxyServer {
    /// Bind the configured TCP or Unix domain socket listener.
    pub async fn bind(config: ProxyConfig) -> Result<Self, ProxyError> {
        let listener = match &config.listen {
            ListenAddr::Tcp(addr) => {
                let tcp = TcpListener::bind(addr).await?;
                let local_addr = tcp.local_addr()?;
                info!(
                    service_id = %config.policy.service_id,
                    listen = %local_addr,
                    upstream = %format!("{}:{}", config.upstream_host, config.upstream_port),
                    "gnode-proxy listening (TCP + AUTH pass-through)"
                );
                Listener::Tcp {
                    listener: tcp,
                    local_addr,
                }
            }
            ListenAddr::Unix(path) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    if let Some(parent) = path.parent() {
                        if !parent.as_os_str().is_empty() {
                            std::fs::create_dir_all(parent)?;
                        }
                    }
                    if path.exists() {
                        let _ = std::fs::remove_file(path);
                    }
                    let unix = UnixListener::bind(path)?;
                    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660))?;
                    info!(
                        service_id = %config.policy.service_id,
                        listen = %path.display(),
                        upstream = %format!("{}:{}", config.upstream_host, config.upstream_port),
                        "gnode-proxy listening (Unix socket 0660)"
                    );
                    Listener::Unix {
                        listener: unix,
                        path: path.clone(),
                    }
                }
                #[cfg(not(unix))]
                {
                    let _ = path;
                    return Err(ProxyError::UnixUnsupported);
                }
            }
        };

        Ok(Self {
            config: Arc::new(config),
            listener,
        })
    }

    /// Return the bound TCP socket address if listening on TCP.
    pub fn local_tcp_addr(&self) -> Option<SocketAddr> {
        match &self.listener {
            Listener::Tcp { local_addr, .. } => Some(*local_addr),
            #[cfg(unix)]
            Listener::Unix { .. } => None,
        }
    }

    /// Return the bound Unix socket path if listening on a Unix domain socket.
    pub fn local_unix_path(&self) -> Option<&Path> {
        match &self.listener {
            Listener::Tcp { .. } => None,
            #[cfg(unix)]
            Listener::Unix { path, .. } => Some(path.as_path()),
        }
    }

    /// Accept and serve connections until `shutdown` resolves.
    pub async fn run_until<F>(self, shutdown: F) -> Result<(), ProxyError>
    where
        F: Future<Output = ()>,
    {
        tokio::pin!(shutdown);
        loop {
            match &self.listener {
                Listener::Tcp { listener, .. } => {
                    tokio::select! {
                        _ = &mut shutdown => {
                            info!("gnode-proxy shutting down");
                            return Ok(());
                        }
                        res = listener.accept() => {
                            let (stream, peer) = res?;
                            let _ = stream.set_nodelay(true);
                            let cfg = Arc::clone(&self.config);
                            tokio::spawn(async move {
                                debug!(%peer, "accepted TCP client");
                                if let Err(e) = handle_connection(stream, cfg).await {
                                    debug!(%peer, error = %e, "TCP connection ended");
                                }
                            });
                        }
                    }
                }
                #[cfg(unix)]
                Listener::Unix { listener, path } => {
                    tokio::select! {
                        _ = &mut shutdown => {
                            info!("gnode-proxy shutting down");
                            let _ = std::fs::remove_file(path);
                            return Ok(());
                        }
                        res = listener.accept() => {
                            let (stream, _) = res?;
                            let cfg = Arc::clone(&self.config);
                            tokio::spawn(async move {
                                debug!("accepted Unix socket client");
                                if let Err(e) = handle_connection(stream, cfg).await {
                                    debug!(error = %e, "Unix connection ended");
                                }
                            });
                        }
                    }
                }
            }
        }
    }
}

async fn handle_connection<C>(mut client: C, config: Arc<ProxyConfig>) -> Result<(), ProxyError>
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut upstream = TcpStream::connect((config.upstream_host.as_str(), config.upstream_port)).await?;
    let _ = upstream.set_nodelay(true);

    let mut client_buf = BytesMut::with_capacity(8192);
    let mut upstream_buf = BytesMut::with_capacity(8192);
    let mut write_buf = BytesMut::with_capacity(8192);

    // Unix socket mode: auto-authenticate upstream as gnode_client_<id> on accept.
    if let Some(pw) = config.upstream_password() {
        let auth_cmd = vec![
            b"AUTH".to_vec(),
            config.policy.acl_user.as_bytes().to_vec(),
            pw.as_bytes().to_vec(),
        ];
        send_command(&mut upstream, &auth_cmd, &mut write_buf).await?;
        let reply = read_upstream_frame(&mut upstream, &mut upstream_buf)
            .await?
            .ok_or_else(|| ProxyError::UpstreamAuth("upstream closed during AUTH".into()))?;
        if reply.is_error() {
            let msg = String::from_utf8_lossy(reply.as_bytes().unwrap_or(b"AUTH failed")).into_owned();
            warn!(service_id = %config.policy.service_id, "upstream auto-AUTH failed");
            return Err(ProxyError::UpstreamAuth(msg));
        }
    }

    let policy = &config.policy;
    let mut in_multi = false;
    let mut multi_transforms: Vec<ReplyTransform> = Vec::new();
    let mut resp3 = false;

    loop {
        let Some(frame) = read_client_frame(&mut client, &mut client_buf).await? else {
            return Ok(());
        };

        let args = match extract_command_args(&frame) {
            Ok(a) => a,
            Err(e) => {
                send_reply(
                    &mut client,
                    &RespValue::err(format!("ERR {e}")),
                    resp3,
                    &mut write_buf,
                )
                .await?;
                continue;
            }
        };

        let cmd_upper = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();

        match rewrite_command(&args, policy, in_multi) {
            RewriteAction::Refuse(msg) => {
                send_reply(&mut client, &RespValue::err(msg), resp3, &mut write_buf).await?;
            }

            RewriteAction::LocalReply(val) => {
                send_reply(&mut client, &val, resp3, &mut write_buf).await?;
            }

            RewriteAction::Emulate(op) => {
                let reply = emulate_op(op, policy, &mut upstream, &mut upstream_buf, &mut write_buf).await?;
                send_reply(&mut client, &reply, resp3, &mut write_buf).await?;
            }

            RewriteAction::AuthRewrite { args: rewritten } => {
                let wants_resp3 =
                    cmd_upper == "HELLO" && rewritten.get(1).map(|v| v.as_slice()) == Some(b"3");
                let wants_resp2 =
                    cmd_upper == "HELLO" && rewritten.get(1).map(|v| v.as_slice()) == Some(b"2");
                send_command(&mut upstream, &rewritten, &mut write_buf).await?;
                let Some(reply) = read_upstream_frame(&mut upstream, &mut upstream_buf).await?
                else {
                    return Ok(());
                };
                if !reply.is_error() {
                    if wants_resp3 {
                        resp3 = true;
                    } else if wants_resp2 {
                        resp3 = false;
                    }
                }
                send_reply(&mut client, &reply, resp3, &mut write_buf).await?;
            }

            RewriteAction::Forward {
                args: rewritten,
                reply_transform,
            } => {
                if !in_multi && is_subscribe_command(&rewritten) {
                    send_command(&mut upstream, &rewritten, &mut write_buf).await?;
                    let keep_open = run_pubsub_loop(
                        &mut client,
                        &mut upstream,
                        &mut client_buf,
                        &mut upstream_buf,
                        &mut write_buf,
                        policy,
                        &mut resp3,
                    )
                    .await?;
                    if !keep_open {
                        return Ok(());
                    }
                    continue;
                }

                send_command(&mut upstream, &rewritten, &mut write_buf).await?;
                let Some(reply) = read_upstream_frame(&mut upstream, &mut upstream_buf).await?
                else {
                    return Ok(());
                };

                match cmd_upper.as_str() {
                    "MULTI" => {
                        if !reply.is_error() {
                            in_multi = true;
                            multi_transforms.clear();
                        }
                        send_reply(&mut client, &reply, resp3, &mut write_buf).await?;
                    }
                    "EXEC" => {
                        let transforms = std::mem::take(&mut multi_transforms);
                        in_multi = false;
                        let out =
                            transform_reply(reply, ReplyTransform::MultiExec(transforms), policy);
                        send_reply(&mut client, &out, resp3, &mut write_buf).await?;
                    }
                    "DISCARD" => {
                        multi_transforms.clear();
                        in_multi = false;
                        send_reply(&mut client, &reply, resp3, &mut write_buf).await?;
                    }
                    "RESET" => {
                        multi_transforms.clear();
                        in_multi = false;
                        resp3 = false;
                        send_reply(&mut client, &reply, resp3, &mut write_buf).await?;
                    }
                    "QUIT" => {
                        send_reply(&mut client, &reply, resp3, &mut write_buf).await?;
                        return Ok(());
                    }
                    _ if in_multi => {
                        if reply == RespValue::SimpleString(b"QUEUED".to_vec()) {
                            multi_transforms.push(reply_transform);
                        }
                        send_reply(&mut client, &reply, resp3, &mut write_buf).await?;
                    }
                    _ => {
                        if cmd_upper == "HELLO" && !reply.is_error() {
                            if rewritten.get(1).map(|v| v.as_slice()) == Some(b"3") {
                                resp3 = true;
                            } else if rewritten.get(1).map(|v| v.as_slice()) == Some(b"2") {
                                resp3 = false;
                            }
                        }
                        let out = transform_reply(reply, reply_transform, policy);
                        send_reply(&mut client, &out, resp3, &mut write_buf).await?;
                    }
                }
            }
        }
    }
}

/// Bidirectional Pub/Sub streaming loop with receive-side frame filtering.
/// Returns `Ok(true)` if the client cleanly exited Pub/Sub mode (`active_subs == 0` or `RESET`),
/// or `Ok(false)` if either side closed the connection.
async fn run_pubsub_loop<C>(
    client: &mut C,
    upstream: &mut TcpStream,
    client_buf: &mut BytesMut,
    upstream_buf: &mut BytesMut,
    write_buf: &mut BytesMut,
    policy: &NamespacePolicy,
    resp3: &mut bool,
) -> Result<bool, ProxyError>
where
    C: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        // 1. Drain any already-buffered upstream frames first
        while let Some(frame) = decode_resp_frame(upstream_buf)? {
            let is_reset = matches!(&frame, RespValue::SimpleString(s) if s == b"RESET");
            let exit_mode = is_reset || check_pubsub_exit(&frame);
            if is_reset {
                *resp3 = false;
            }
            if let Some(filtered) = filter_pubsub_frame(frame, policy) {
                send_reply(client, &filtered, *resp3, write_buf).await?;
            }
            if exit_mode {
                return Ok(true);
            }
        }

        // 2. Drain any already-buffered client frames
        while let Some(frame) = decode_frame(client_buf)? {
            if !forward_pubsub_client_frame(frame, client, upstream, write_buf, policy, *resp3).await?
            {
                return Ok(false);
            }
        }

        // 3. Concurrently wait for either client commands or upstream Pub/Sub pushes
        tokio::select! {
            res = upstream.read_buf(upstream_buf) => {
                let n = res?;
                if n == 0 {
                    return Ok(false);
                }
                while let Some(frame) = decode_resp_frame(upstream_buf)? {
                    let is_reset = matches!(&frame, RespValue::SimpleString(s) if s == b"RESET");
                    let exit_mode = is_reset || check_pubsub_exit(&frame);
                    if is_reset {
                        *resp3 = false;
                    }
                    if let Some(filtered) = filter_pubsub_frame(frame, policy) {
                        send_reply(client, &filtered, *resp3, write_buf).await?;
                    }
                    if exit_mode {
                        return Ok(true);
                    }
                }
            }
            res = client.read_buf(client_buf) => {
                let n = res?;
                if n == 0 {
                    return Ok(false);
                }
                while let Some(frame) = decode_frame(client_buf)? {
                    if !forward_pubsub_client_frame(frame, client, upstream, write_buf, policy, *resp3).await? {
                        return Ok(false);
                    }
                }
            }
        }
    }
}

/// Returns `true` if `frame` indicates that active subscriptions dropped to 0 (exit Pub/Sub mode).
fn check_pubsub_exit(frame: &RespValue) -> bool {
    let items = match frame {
        RespValue::Array(items) | RespValue::Push(items) => items,
        RespValue::SimpleString(s) if s == b"RESET" => return true,
        _ => return false,
    };
    if items.len() < 3 {
        return false;
    }
    let Some(kind) = items[0].as_bytes() else {
        return false;
    };
    let kind_lower = String::from_utf8_lossy(kind).to_ascii_lowercase();
    if matches!(
        kind_lower.as_str(),
        "unsubscribe" | "punsubscribe" | "sunsubscribe"
    ) {
        return matches!(items[2], RespValue::Integer(0));
    }
    false
}

async fn forward_pubsub_client_frame<C>(
    frame: RespValue,
    client: &mut C,
    upstream: &mut TcpStream,
    write_buf: &mut BytesMut,
    policy: &NamespacePolicy,
    resp3: bool,
) -> Result<bool, ProxyError>
where
    C: AsyncRead + AsyncWrite + Unpin,
{
    let args = match extract_command_args(&frame) {
        Ok(a) => a,
        Err(e) => {
            send_reply(client, &RespValue::err(format!("ERR {e}")), resp3, write_buf).await?;
            return Ok(true);
        }
    };
    let cmd_upper = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    match rewrite_command(&args, policy, false) {
        RewriteAction::Forward { args: rewritten, .. } => {
            send_command(upstream, &rewritten, write_buf).await?;
            if cmd_upper == "QUIT" {
                return Ok(false);
            }
        }
        RewriteAction::Refuse(msg) => {
            send_reply(client, &RespValue::err(msg), resp3, write_buf).await?;
        }
        RewriteAction::LocalReply(val) => {
            send_reply(client, &val, resp3, write_buf).await?;
        }
        RewriteAction::AuthRewrite { args: rewritten } => {
            send_command(upstream, &rewritten, write_buf).await?;
        }
        RewriteAction::Emulate(_) => {
            send_reply(
                client,
                &RespValue::err("ERR command not allowed in subscribed state"),
                resp3,
                write_buf,
            )
            .await?;
        }
    }
    Ok(true)
}

/// Emulate `KEYS`, `DBSIZE`, `FLUSHDB`, or `RANDOMKEY` strictly over `{<id>}:*` via `SCAN`.
async fn emulate_op(
    op: EmulatedOp,
    policy: &NamespacePolicy,
    upstream: &mut TcpStream,
    upstream_buf: &mut BytesMut,
    write_buf: &mut BytesMut,
) -> Result<RespValue, ProxyError> {
    let pattern = match &op {
        EmulatedOp::Keys { pattern } => policy.prefix_key(pattern),
        EmulatedOp::DbSize | EmulatedOp::FlushDb | EmulatedOp::RandomKey => {
            policy.prefix_key(b"*")
        }
    };

    let raw_keys = match scan_all_tenant_keys(&pattern, policy, upstream, upstream_buf, write_buf)
        .await?
    {
        Ok(keys) => keys,
        Err(err_reply) => return Ok(err_reply),
    };

    match op {
        EmulatedOp::Keys { .. } => {
            let stripped = raw_keys
                .into_iter()
                .filter_map(|k| policy.strip_key(&k).map(|s| RespValue::BulkString(s.to_vec())))
                .collect();
            Ok(RespValue::Array(stripped))
        }
        EmulatedOp::DbSize => Ok(RespValue::Integer(raw_keys.len() as i64)),
        EmulatedOp::RandomKey => {
            if raw_keys.is_empty() {
                return Ok(RespValue::Null);
            }
            let idx = rand::thread_rng().gen_range(0..raw_keys.len());
            let picked = policy
                .strip_key(&raw_keys[idx])
                .map(|s| RespValue::BulkString(s.to_vec()))
                .unwrap_or(RespValue::Null);
            Ok(picked)
        }
        EmulatedOp::FlushDb => {
            for chunk in raw_keys.chunks(FLUSH_BATCH_SIZE) {
                let mut unlink_args = Vec::with_capacity(chunk.len() + 1);
                unlink_args.push(b"UNLINK".to_vec());
                unlink_args.extend(chunk.iter().cloned());
                send_command(upstream, &unlink_args, write_buf).await?;
                let Some(reply) = read_upstream_frame(upstream, upstream_buf).await? else {
                    return Ok(RespValue::err("ERR upstream closed during FLUSHDB"));
                };
                if reply.is_error() {
                    // Fallback to DEL if ACL permits DEL but not UNLINK
                    let mut del_args = Vec::with_capacity(chunk.len() + 1);
                    del_args.push(b"DEL".to_vec());
                    del_args.extend(chunk.iter().cloned());
                    send_command(upstream, &del_args, write_buf).await?;
                    let Some(del_reply) = read_upstream_frame(upstream, upstream_buf).await? else {
                        return Ok(RespValue::err("ERR upstream closed during FLUSHDB"));
                    };
                    if del_reply.is_error() {
                        return Ok(del_reply);
                    }
                }
            }
            Ok(RespValue::ok())
        }
    }
}

/// Run `SCAN <cursor> MATCH <pattern> COUNT 1000` to cursor `0`, returning deduplicated raw
/// keys strictly matching `policy.prefix`.
async fn scan_all_tenant_keys(
    full_pattern: &[u8],
    policy: &NamespacePolicy,
    upstream: &mut TcpStream,
    upstream_buf: &mut BytesMut,
    write_buf: &mut BytesMut,
) -> Result<Result<Vec<Vec<u8>>, RespValue>, ProxyError> {
    let mut cursor = b"0".to_vec();
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    let mut ordered: Vec<Vec<u8>> = Vec::new();

    loop {
        let scan_cmd = vec![
            b"SCAN".to_vec(),
            cursor.clone(),
            b"MATCH".to_vec(),
            full_pattern.to_vec(),
            b"COUNT".to_vec(),
            SCAN_COUNT.to_vec(),
        ];
        send_command(upstream, &scan_cmd, write_buf).await?;
        let Some(reply) = read_upstream_frame(upstream, upstream_buf).await? else {
            return Ok(Err(RespValue::err("ERR upstream closed during SCAN")));
        };
        if reply.is_error() {
            return Ok(Err(reply));
        }

        let RespValue::Array(mut parts) = reply else {
            return Ok(Err(RespValue::err("ERR unexpected SCAN response shape")));
        };
        if parts.len() != 2 {
            return Ok(Err(RespValue::err("ERR unexpected SCAN response length")));
        }

        let keys_part = parts.pop().unwrap();
        let next_cursor_val = parts.pop().unwrap();
        let Some(next_cursor) = next_cursor_val.as_bytes() else {
            return Ok(Err(RespValue::err("ERR invalid SCAN cursor")));
        };
        cursor = next_cursor.to_vec();

        if let RespValue::Array(keys) = keys_part {
            for k in keys {
                if let Some(raw) = k.as_bytes() {
                    // Defense-in-depth: strictly enforce tenant prefix even if server returned foreign names
                    if policy.strip_key(raw).is_some() && seen.insert(raw.to_vec()) {
                        ordered.push(raw.to_vec());
                    }
                }
            }
        }

        if cursor == b"0" {
            break;
        }
    }

    Ok(Ok(ordered))
}

async fn read_client_frame<C: AsyncRead + Unpin>(
    client: &mut C,
    buf: &mut BytesMut,
) -> Result<Option<RespValue>, ProxyError> {
    loop {
        if let Some(frame) = decode_frame(buf)? {
            return Ok(Some(frame));
        }
        let n = client.read_buf(buf).await?;
        if n == 0 {
            return Ok(None);
        }
    }
}

async fn read_upstream_frame(
    upstream: &mut TcpStream,
    buf: &mut BytesMut,
) -> Result<Option<RespValue>, ProxyError> {
    loop {
        if let Some(frame) = decode_resp_frame(buf)? {
            return Ok(Some(frame));
        }
        let n = upstream.read_buf(buf).await?;
        if n == 0 {
            return Ok(None);
        }
    }
}

async fn send_command(
    upstream: &mut TcpStream,
    args: &[Vec<u8>],
    write_buf: &mut BytesMut,
) -> Result<(), ProxyError> {
    write_buf.clear();
    encode_command(args, write_buf);
    upstream.write_all(write_buf).await?;
    Ok(())
}

async fn send_reply<C: AsyncWrite + Unpin>(
    client: &mut C,
    reply: &RespValue,
    resp3: bool,
    write_buf: &mut BytesMut,
) -> Result<(), ProxyError> {
    write_buf.clear();
    encode_frame_with_protocol(reply, write_buf, resp3);
    client.write_all(write_buf).await?;
    Ok(())
}
