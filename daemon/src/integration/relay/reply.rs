//! Delivery of a SERVICE's reply to a relayed command.
//!
//! The relay had a hole at exactly one point: the way home for a command the
//! daemon forwarded but did not execute.
//!
//! The daemon writes `{site}:res:{request_id}` for every command IT runs
//! (`command_processor`, via `response_key::plan`). A relayed command is run by
//! the target SERVICE — Geodine's pipeline runner, gFlow's stream consumer —
//! and that service cannot write the origin's res key: the origin lives in a
//! foreign keyspace its ACL refuses by design (SERVICE_ONBOARDING §0). So the
//! reply had no carrier. `RelayTracker::match_response` was written for this and
//! never wired to a caller; the origin polled `{origin}:res:{id}` until timeout.
//!
//! The carrier is this module. A service answers on its OWN stream with the
//! ordinary response shape plus the `_rr` it was given:
//!
//! ```text
//! XADD {gflow}:gnode:unified:production *
//!      t r  ri <request_id>  st ok  r <json result>
//!      ss gflow  sn <node>  ts <ms>
//!      _rr {gschedule}:gnode:unified:production
//! ```
//!
//! and the daemon — already reading that stream — turns it into the keyed reply
//! the origin is polling for. Own-namespace write by the service, cross-namespace
//! write by the daemon, which is the only actor entitled to make it.
//!
//! **Res key only, deliberately.** The daemon does not also XADD the response
//! onto the origin's stream. `SERVICE_ONBOARDING` §5 defines the reply contract
//! as "poll `{yoursite}:res:<uuid>`", every audited caller polls exactly that,
//! and a `SET` is idempotent — which matters because two consumer groups
//! (`gnode-daemon` and `gnode-workers`) read the same stream and may both
//! deliver. A duplicated XADD would be two entries; a duplicated SET is one key.

use log::{debug, info, warn};
use redis::Connection;
use std::collections::HashMap;

/// How long a carried-home reply survives.
///
/// Deliberately longer than `response_key::RESPONSE_TTL_SECS` (10s), which is
/// sized for a client polling in a tight loop right after it sent the command.
/// A relayed reply is awaited by a SERVICE on its own cadence — gFlow settles
/// inference on an executor tick measured in tens of seconds, and an inference
/// reply can arrive minutes after the request. At 10s those answers expire
/// between arriving and being read, which looks exactly like the daemon never
/// delivering them. Still ephemeral, still a rendezvous, just one that outlives
/// a slow poller. Correlation ids are UUIDs, so a long-lived key cannot be
/// picked up by a later request.
const RELAYED_REPLY_TTL_SECS: usize = 300;
/// A relayed command may run most of a day (gFlow's CPU inference; a node may declare a longer
/// max_duration), so an unanswered command's grant waits a week. Once its one answer is carried home the
/// grant is gone (`deliver_service_reply`): it used to stay a week after every relay, letting the target
/// answer the same id again every time the 300 s duplicate marker lapsed.
const REPLY_GRANT_TTL_SECS: u64 = 604_800;
const MAX_CORRELATION_ID: usize = 128;

/// Give a forwarded command the ORIGIN's correlation id.
///
/// Parsing an inbound command puts the STREAM ENTRY id in `.id` — which is what
/// XACK and dedupe need — and the caller's own id in `.request_id`. Serializing
/// writes `.id` back out as the `id` field. That is right for a command the
/// daemon executes itself and wrong for one it forwards, because the target
/// echoes whatever `id` it was handed, and that echo is what the reply ends up
/// keyed on.
///
/// Measured on node-alpha: gFlow dispatched `e2e-1786102712236`, Geodine ran the
/// inference and answered `1786102712245-0` — gFlow's own stream entry id. The
/// reply landed on `{gflow}:res:1786102712245-0` while gFlow polled
/// `{gflow}:res:e2e-1786102712236` until it gave up. The work was done and the
/// answer was correct; only its name was lost. For a six-hour CPU generation
/// that is an expensive way to fail.
///
/// `_request_id` in the params survives the hop untouched, so a target COULD
/// dig it out — gFlow's own consumer does exactly that. But requiring every
/// callee to know that trick is a contract nobody wrote down. The daemon owns
/// the hop, so the daemon carries the id.
///
/// No `request_id` (a fire-and-forget command) leaves `.id` alone: a stream
/// entry id is a poor correlation key but it is better than an empty one.
/// A command on a stream the daemon reads that belongs to someone else: bound
/// elsewhere (`_rt`, the relay forwards it) or already relayed here for the
/// service that owns this stream (`_rr`). The daemon answers neither, whether or
/// not it has a handler — its reply would be the first on the origin's res key,
/// which the service's ACL cannot overwrite.
pub fn addressed_to_another_party(cmd: &crate::integration::processor::resp3_protocol::OptimizedCommand) -> bool {
    cmd.relay_target.is_some() || cmd.relay_reply_to.is_some()
}

/// A relay that goes nowhere (refused, no such target, resolution error) is
/// still a reply the origin is polling for, on the same key a success would use.
/// Without it a refusal reads as a timeout.
pub fn key_relay_verdict(
    conn: &mut Connection,
    cmd: &crate::integration::processor::resp3_protocol::OptimizedCommand,
    response: &crate::daemon::Response,
    fallback_site: &str,
) -> bool {
    let command = cmd.to_command();
    let Some(plan) = crate::integration::response_key::plan(&command, fallback_site, response) else {
        return false;
    };
    match plan.command().query::<Option<String>>(conn) {
        Ok(_) => {
            info!("Relay verdict keyed at {} (status={})", plan.key, response.status);
            true
        }
        Err(e) => {
            warn!("Failed to key relay verdict at {}: {e}", plan.key);
            false
        }
    }
}

/// Routing metadata produced by `GNODE_TOPO_ROUTE` for durable receipt auditing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoutingMeta {
    pub placement: Option<String>,
    pub rr_counter: Option<u64>,
}

impl RoutingMeta {
    pub fn new(placement: &str, rr_counter: Option<u64>) -> Self {
        Self {
            placement: if placement.is_empty() {
                None
            } else {
                Some(placement.to_string())
            },
            rr_counter,
        }
    }
}

/// Deterministic JSON payload committed into `bh` (`body_hash`) for relay
/// dispatch receipts so routing metadata (`placement`, `rr_counter`, target)
/// is cryptographically bound under the `hybrid-ed25519-mldsa65` signature
/// without altering `v=1` `canonical_bytes()`.
pub fn dispatch_body_json(
    target_site: &str,
    target_entity: &str,
    target_stream: &str,
    placement: Option<&str>,
    rr_counter: Option<u64>,
) -> String {
    serde_json::json!({
        "placement": placement,
        "rr_counter": rr_counter,
        "target_entity": target_entity,
        "target_site": target_site,
        "target_stream": target_stream,
    })
    .to_string()
}

/// Key a relay verdict (`Deny` / `NotFound` / `Error`) on `{origin}:res:{id}`
/// AND emit a signed Hybrid PQ receipt (`st="refused"` or `"failed"`) to
/// `{origin}:gnode:receipts:{env}`. Replaces the legacy `t=r` stream XADD.
pub fn key_relay_verdict_with_receipt(
    conn: &mut Connection,
    cmd: &crate::integration::processor::resp3_protocol::OptimizedCommand,
    response: &crate::daemon::Response,
    fallback_site: &str,
    stream_key: &str,
    receipt_status: &str,
) -> bool {
    key_relay_verdict_with_routing_receipt(
        conn,
        cmd,
        response,
        fallback_site,
        stream_key,
        receipt_status,
        None,
    )
}

/// Like [`key_relay_verdict_with_receipt`], additionally stamping optional
/// `placement` and `rr_counter` from `GNODE_TOPO_ROUTE` so `CAN_REACH` denials
/// after `:rr:<service>` was incremented leave zero counter gaps on the
/// receipt stream.
pub fn key_relay_verdict_with_routing_receipt(
    conn: &mut Connection,
    cmd: &crate::integration::processor::resp3_protocol::OptimizedCommand,
    response: &crate::daemon::Response,
    fallback_site: &str,
    stream_key: &str,
    receipt_status: &str,
    routing: Option<&RoutingMeta>,
) -> bool {
    let command = cmd.to_command();
    let Some(plan) = crate::integration::response_key::plan(&command, fallback_site, response) else {
        return false;
    };
    let keyed = match plan.command().query::<Option<String>>(conn) {
        Ok(_) => {
            info!(
                "Relay verdict keyed at {} (status={}, receipt_status={})",
                plan.key, response.status, receipt_status
            );
            true
        }
        Err(e) => {
            warn!("Failed to key relay verdict at {}: {e}", plan.key);
            false
        }
    };

    let key_site = if command.site_id.is_empty() {
        fallback_site
    } else {
        &command.site_id
    };
    let now = crate::integration::receipt::now_ms();
    let env = crate::config::env_of_stream_key(stream_key)
        .or_else(|| crate::integration::receipt::env_from_stream_key(stream_key))
        .map(String::from)
        .or_else(|| crate::integration::receipt::receipt_context().map(|c| c.environment.clone()));
    let placement = routing.and_then(|m| m.placement.clone());
    let rr_counter = routing.and_then(|m| m.rr_counter);
    if let (Some(env), Some(receipt)) = (
        env,
        crate::integration::receipt::signed_response_receipt_with_routing(
            &plan.request_id,
            &command.command,
            receipt_status,
            response.error.clone(),
            key_site,
            &plan.key,
            &plan.json,
            now,
            placement,
            rr_counter,
        ),
    ) {
        match crate::integration::receipt::emit_receipt(conn, &receipt, &env, now) {
            Ok(id) => crate::integration::receipt::log_first_emission(
                &crate::integration::receipt::receipt_stream_key(key_site, &env),
                &id,
            ),
            Err(e) => warn!("relay verdict receipt emit failed for {}: {}", plan.request_id, e),
        }
    }

    keyed
}

/// Emit a signed Hybrid PQ routing/dispatch receipt to `{origin_site}:gnode:receipts:{env}`.
///
/// Commits `placement`, `rr_counter`, `target_site`, `target_entity`, and
/// `target_stream` into `bh = body_hash(&dispatch_json)` so routing metadata is
/// cryptographically bound under the `hybrid-ed25519-mldsa65` signature without
/// altering `v=1` `canonical_bytes()`. Sets `bref = format!("{target_stream}:{forward_entry_id}")`
/// and `st = "relayed"` on XADD success, or `bref = target_stream` and `st = "failed"`
/// on XADD error.
#[allow(clippy::too_many_arguments)]
pub fn emit_relay_dispatch_receipt(
    conn: &mut Connection,
    correlation_id: &str,
    command: &str,
    origin_site: &str,
    origin_stream: &str,
    target_site: &str,
    target_entity: &str,
    target_stream: &str,
    forward_entry_id: Option<&str>,
    routing: Option<&RoutingMeta>,
    error: Option<String>,
) -> Option<String> {
    let env = crate::config::env_of_stream_key(origin_stream)
        .or_else(|| crate::integration::receipt::env_from_stream_key(origin_stream))
        .map(String::from)
        .or_else(|| crate::integration::receipt::receipt_context().map(|c| c.environment.clone()))?;
    let placement = routing.and_then(|m| m.placement.clone());
    let rr_counter = routing.and_then(|m| m.rr_counter);
    let dispatch_json = dispatch_body_json(
        target_site,
        target_entity,
        target_stream,
        placement.as_deref(),
        rr_counter,
    );
    let (status, bref) = match forward_entry_id {
        Some(eid) if !eid.is_empty() => ("relayed", format!("{target_stream}:{eid}")),
        _ => ("failed", target_stream.to_string()),
    };
    let now = crate::integration::receipt::now_ms();
    let receipt = crate::integration::receipt::signed_response_receipt_with_routing(
        correlation_id,
        command,
        status,
        error,
        origin_site,
        &bref,
        &dispatch_json,
        now,
        placement,
        rr_counter,
    )?;
    match crate::integration::receipt::emit_receipt(conn, &receipt, &env, now) {
        Ok(id) => {
            crate::integration::receipt::log_first_emission(
                &crate::integration::receipt::receipt_stream_key(origin_site, &env),
                &id,
            );
            Some(id)
        }
        Err(e) => {
            warn!("relay dispatch receipt emit failed for {}: {}", correlation_id, e);
            None
        }
    }
}

pub fn carry_correlation_id(forwarded: &mut crate::integration::processor::resp3_protocol::OptimizedCommand) {
    if let Some(rid) = forwarded.request_id.clone().filter(|s| !s.is_empty()) {
        forwarded.id = rid;
    }
}

/// The forward names its origin from what the daemon read, never from what the
/// caller wrote: `_rr` is the stream the command came from and `ss` that stream's
/// site. A target scoping its answer by either is scoping by an authenticated value.
pub fn stamp_origin(forwarded: &mut crate::integration::processor::resp3_protocol::OptimizedCommand, read_from: &str, site: &str) {
    forwarded.relay_reply_to = Some(read_from.to_string());
    forwarded.source_site = site.to_string();
}

/// The site a relayed reply belongs to, read off the reply-to stream key.
///
/// `_rr` is a stream key the daemon itself set when forwarding
/// (`{gschedule}:gnode:unified:production`), so the hash tag is the origin site.
/// Returns None for anything not shaped like a tagged stream key rather than
/// guessing — a wrong site here would write the reply to a key no one reads,
/// which is indistinguishable from the bug this module exists to fix.
pub fn origin_site_from_reply_stream(reply_stream: &str) -> Option<&str> {
    let rest = reply_stream.strip_prefix('{')?;
    let (site, tail) = rest.split_once('}')?;
    if site.is_empty() || !tail.starts_with(':') {
        return None;
    }
    Some(site)
}

/// Build the reply body. Identical in shape to `response_key::response_json`,
/// because a poller must not be able to tell which lane answered it.
///
/// `r` arrives as a JSON string on the wire. Parsed back where possible so the
/// result nests as a real value; a non-JSON payload passes through as a string
/// rather than being dropped.
fn reply_json(request_id: &str, status: &str, result: Option<&String>, error: Option<&String>) -> String {
    let result_value = match result {
        Some(raw) => serde_json::from_str::<serde_json::Value>(raw)
            .unwrap_or_else(|_| serde_json::Value::String(raw.clone())),
        None => serde_json::Value::Null,
    };
    serde_json::json!({
        "id": request_id,
        "status": status,
        "result": result_value,
        "error": error,
        "timestamp": crate::integration::processor::stream_utils::current_timestamp(),
    })
    .to_string()
}

/// True when these fields are a service reply that needs carrying home.
///
/// `_rr` marks it as relayed. The rest is discriminating a reply from the
/// relayed COMMAND that shares the stream and the field — forwarding that as a
/// reply would answer the origin with an echo of its own request.
///
/// There are TWO response spellings live in this estate and both have to pass:
///
///   - the daemon's own: `t=r`, status in `st`
///   - Geodine's runner: no `t` at all, status in `status`
///     (`writeResponse` XADDs the handler's array verbatim)
///
/// So "is a response" cannot be `t == "r"` alone — that predicate silently
/// ignores every Geodine reply, which is most of the relayed traffic. The test
/// used here is the one both gFlow's client and Geodine's runner already use to
/// tell the two apart on a shared stream: a non-empty command field means
/// command, a status field means response.
pub fn is_relayed_service_reply(fields: &HashMap<String, String>) -> bool {
    let relayed = fields.get("_rr").is_some_and(|s| !s.is_empty());
    if !relayed {
        return false;
    }

    let msg_type = fields.get("t").map(String::as_str).unwrap_or("");
    if msg_type == "c" || msg_type == "bc" {
        return false;
    }

    // Geodine's discriminator, and the reason its own runner does not read its
    // requests back as answers: a non-empty command field IS a command.
    let carries_command = ["c", "cmd", "command"]
        .iter()
        .any(|k| fields.get(*k).is_some_and(|v| !v.is_empty()));
    if carries_command {
        return false;
    }

    msg_type == "r"
        || msg_type == "br"
        || fields.contains_key("st")
        || fields.contains_key("status")
}

/// A grant lives under its origin, so one party's chosen id cannot touch another's in-flight relay.
fn reply_grant_key(origin_stream: &str, correlation_id: &str) -> Option<String> {
    let origin = crate::config::site_of_stream_key(origin_stream)?;
    if correlation_id.is_empty() || correlation_id.len() > MAX_CORRELATION_ID {
        return None;
    }
    Some(format!("{{{}}}:gnode:relay:grant:{}:{}", crate::daemon::GNodeDaemon::get_topology_namespace(), origin, correlation_id))
}

/// A relayed command is on its way: its target, and only its target, may answer to `origin_stream`.
pub fn grant_reply(conn: &mut Connection, correlation_id: &str, target_site: &str, origin_stream: &str) {
    let Some(key) = reply_grant_key(origin_stream, correlation_id) else { return };
    let _: redis::RedisResult<()> = redis::cmd("SET").arg(key)
        .arg(format!("{target_site}\n{origin_stream}")).arg("EX").arg(REPLY_GRANT_TTL_SECS).query(conn);
}

/// `_rr` is written by whoever wrote the entry: a reply is carried home only for a command the
/// daemon itself forwarded to this stream's owner, to this origin. The grant's key when it is.
fn reply_was_asked_for(conn: &mut Connection, read_from: &str, fields: &HashMap<String, String>, reply_stream: &str) -> Option<String> {
    let id = fields.get("ri").or_else(|| fields.get("id")).map(String::as_str).filter(|s| !s.is_empty())?;
    let replier = crate::config::site_of_stream_key(read_from)?;
    let key = reply_grant_key(reply_stream, id)?;
    let grant: Option<String> = redis::cmd("GET").arg(&key).query(conn).unwrap_or(None);
    grant_matches(grant.as_deref(), replier, reply_stream).then_some(key)
}

/// The grant was used: its one answer is home. Deleted only after delivery and only by its rightful
/// replier, so another party naming the same id cannot burn it before the real answer arrives.
fn spend_grant(conn: &mut Connection, key: &str) {
    let _: redis::RedisResult<i64> = redis::cmd("DEL").arg(key).query(conn);
}

fn grant_matches(grant: Option<&str>, replier: &str, reply_stream: &str) -> bool {
    grant.and_then(|g| g.split_once('\n')).is_some_and(|(target, origin)| target == replier && origin == reply_stream)
}

/// Write a service's reply to the origin's polling key.
///
/// Best-effort and never fatal: a reply that cannot be delivered leaves the
/// origin to time out, which is the behaviour before this module existed. It
/// must not take down the stream loop that found it.
///
/// Returns true when a key was written.
pub fn deliver_service_reply(
    conn: &mut Connection,
    read_from: &str,
    fields: &HashMap<String, String>,
    debug_mode: bool,
) -> bool {
    let reply_stream = match fields.get("_rr") {
        Some(s) if !s.is_empty() => s,
        _ => return false,
    };
    let Some(grant) = reply_was_asked_for(conn, read_from, fields, reply_stream) else {
        if already_delivered(conn, reply_stream, fields) {
            // The other consumer group read the same reply and carried it home first.
            debug!("Reply on {read_from} for {reply_stream} was already carried home");
        } else {
            warn!("Refused a reply on {read_from} naming {reply_stream}: this daemon sent that party no such command, or it was answered already");
        }
        return false;
    };

    let site = match origin_site_from_reply_stream(reply_stream) {
        Some(s) => s,
        None => {
            warn!("Relayed reply carries an unparseable _rr ({reply_stream}) — cannot address the origin");
            return false;
        }
    };

    // `ri` is where a response carries its correlation id (resp3_protocol).
    // `id` is the fallback for a service that put it at the top level; the
    // empty-string filter is the same one response_key::resolve needs, for the
    // same reason — `{site}:res:` would be one key shared by every reply.
    let request_id = fields
        .get("ri")
        .or_else(|| fields.get("id"))
        .map(String::as_str)
        .filter(|s| !s.is_empty());

    let request_id = match request_id {
        Some(id) => id,
        None => {
            warn!("Relayed reply for {site} carries no request id (ri/id) — nothing to key the reply on");
            return false;
        }
    };

    // Both spellings again, on every field: `st`/`r`/`e` from the daemon's
    // encoding, `status`/`result`/`error` from a service writing plain JSON.
    let status = fields
        .get("st")
        .or_else(|| fields.get("status"))
        .map(String::as_str)
        .unwrap_or("ok");
    let result = fields.get("r").or_else(|| fields.get("result"));
    let error = fields.get("e").or_else(|| fields.get("error"));

    let body = reply_json(request_id, status, result, error);
    let key = format!("{{{site}}}:res:{request_id}");

    let keyed = match redis::cmd("SET")
        .arg(&key)
        .arg(&body)
        .arg("EX")
        .arg(RELAYED_REPLY_TTL_SECS)
        .query::<()>(conn)
    {
        Ok(()) => {
            info!("Delivered relayed service reply to {key} (status={status})");
            true
        }
        Err(e) => {
            warn!("Failed to deliver relayed service reply to {key}: {e}");
            if debug_mode {
                debug!("Undelivered reply body: {body}");
            }
            false
        }
    };

    let forwarded = forward_to_origin_stream(conn, reply_stream, site, request_id, fields, debug_mode);
    if keyed || forwarded {
        spend_grant(conn, &grant);
    }

    keyed
}

/// The duplicate marker `forward_to_origin_stream` leaves for 300 s: the reply was carried home.
fn already_delivered(conn: &mut Connection, reply_stream: &str, fields: &HashMap<String, String>) -> bool {
    let id = fields.get("ri").or_else(|| fields.get("id")).map(String::as_str).filter(|s| !s.is_empty());
    let (Some(site), Some(id)) = (origin_site_from_reply_stream(reply_stream), id) else { return false };
    redis::cmd("EXISTS").arg(format!("{{{site}}}:res:{id}:fwd")).query::<i64>(conn).unwrap_or(0) == 1
}

/// Put the reply on the origin's unified stream as well — the durable half.
///
/// The keyed reply above is a rendezvous: it expires, and it is only read if
/// the origin is up and polling when it lands. That is fine for a command that
/// answers in milliseconds and wrong for one that answers in hours. gFlow
/// dispatches CPU inference that can run most of a day, gets restarted by its
/// own deploy trigger on any `engine/**` change, and would simply lose an
/// answer that arrived during the restart — hours of compute, silently gone.
///
/// The unified stream is never trimmed, so an entry there is recoverable on any
/// later tick. This is not a new pattern: it is exactly how gFlow recovers
/// today by scanning Geodine's stream (`docs/ASYNC-CORRELATION.md`, a 24h
/// window read forward from the oldest pending lease). Moving gFlow onto its
/// own identity takes that scan away — it will no longer hold the credential
/// that reads Geodine's keyspace — so the same durability has to arrive in its
/// OWN namespace instead. This is that.
///
/// Best-effort: a failed forward leaves the keyed reply, which is what existed
/// before. Never fatal to the stream loop.
fn forward_to_origin_stream(
    conn: &mut Connection,
    reply_stream: &str,
    site: &str,
    request_id: &str,
    fields: &HashMap<String, String>,
    debug_mode: bool,
) -> bool {
    // Exactly-once, cheaply. Both consumer groups (`gnode-daemon` and
    // `gnode-workers`) read every entry, so both reach this function for the
    // same reply. A duplicated SET is one key; a duplicated XADD is two stream
    // entries the origin has to reconcile. NX on a marker beside the reply
    // makes the first caller win and the second do nothing.
    let marker = format!("{{{site}}}:res:{request_id}:fwd");
    let claimed: Option<String> = redis::cmd("SET")
        .arg(&marker)
        .arg("1")
        .arg("NX")
        .arg("EX")
        .arg(RELAYED_REPLY_TTL_SECS)
        .query(conn)
        .unwrap_or(None);
    if claimed.is_none() {
        if debug_mode {
            debug!("Reply {request_id} already forwarded to {reply_stream} — skipping duplicate");
        }
        return true;
    }

    // `_rr` MUST NOT survive the hop. The daemon reads the origin's stream too;
    // an entry there still carrying `_rr` looks like another relayed reply and
    // gets forwarded again, to the same stream, forever. `_rf` replaces it as
    // an inert breadcrumb saying where this came from.
    let mut pairs: Vec<(String, String)> = fields
        .iter()
        .filter(|(k, _)| k.as_str() != "_rr")
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    pairs.push(("_rf".to_string(), reply_stream.to_string()));

    match redis::cmd("XADD")
        .arg(reply_stream)
        .arg("*")
        .arg(&pairs)
        .query::<String>(conn)
    {
        Ok(msg_id) => {
            info!("Forwarded relayed reply {request_id} to {reply_stream} ({msg_id})");
            true
        }
        Err(e) => {
            // Release the claim: the reply was not actually forwarded, so the
            // other group should be allowed to try rather than inheriting a
            // marker that says the job is done.
            let _ = redis::cmd("DEL").arg(&marker).query::<i64>(conn);
            warn!("Failed to forward relayed reply {request_id} to {reply_stream}: {e}");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_reply_needs_the_grant_its_command_left_behind() {
        let g = Some("geodine\n{gflow}:gnode:unified:production");
        assert!(super::grant_matches(g, "geodine", "{gflow}:gnode:unified:production"));
        assert!(!super::grant_matches(g, "evil", "{gflow}:gnode:unified:production"), "another party answering");
        assert!(!super::grant_matches(g, "geodine", "{victim}:gnode:comms:production"), "the right party, another destination");
        assert!(!super::grant_matches(None, "geodine", "{gflow}:gnode:unified:production"), "a command never sent");
    }

    use super::*;

    fn party(extra: &[(&str, &str)]) -> crate::integration::processor::resp3_protocol::OptimizedCommand {
        let mut f: HashMap<String, String> = HashMap::new();
        f.insert("t".into(), "c".into());
        f.insert("c".into(), "ping".into());
        f.insert("id".into(), "req-1".into());
        for (k, v) in extra { f.insert((*k).into(), (*v).into()); }
        crate::integration::processor::resp3_protocol::OptimizedCommand::from_resp3_fields("1-0".into(), f).unwrap()
    }

    #[test]
    fn the_forward_overwrites_a_caller_supplied_origin() {
        let mut c = party(&[("ss", "victim_com"), ("_rr", "{victim_com}:gnode:unified:production")]);
        stamp_origin(&mut c, "{caller_com}:gnode:unified:production", "caller_com");
        assert_eq!(c.relay_reply_to.as_deref(), Some("{caller_com}:gnode:unified:production"));
        assert_eq!(c.source_site, "caller_com");
        assert_eq!(origin_site_from_reply_stream(c.relay_reply_to.as_deref().unwrap()), Some("caller_com"));
    }

    #[test]
    fn a_plain_command_is_ours() {
        assert!(!addressed_to_another_party(&party(&[])));
    }

    #[test]
    fn a_command_bound_elsewhere_is_not_ours_even_with_a_handler() {
        assert!(addressed_to_another_party(&party(&[("_rt", "geodine")])));
    }

    #[test]
    fn a_command_relayed_here_for_the_owning_service_is_not_ours() {
        assert!(addressed_to_another_party(&party(&[("_rr", "{gflow}:gnode:unified:production")])));
    }

    fn fields(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    use crate::integration::processor::resp3_protocol::OptimizedCommand;

    /// The real round trip: what a client wrote, what parsing produced, what
    /// forwarding serializes. This is the regression that cost a live inference
    /// run — assert the whole chain, not just the helper.
    #[test]
    fn forwarded_command_carries_the_callers_id_not_the_stream_entry_id() {
        let stream_entry_id = "1786102712245-0";
        let caller_id = "e2e-1786102712236";

        let wire: HashMap<String, String> = fields(&[
            ("t", "c"),
            ("id", caller_id),
            ("c", "infer"),
            ("p", r#"{"prompt":"hi","_request_id":"e2e-1786102712236"}"#),
            ("ss", "gflow"),
            ("_rt", "geodine"),
        ]);

        let mut cmd = OptimizedCommand::from_resp3_fields(stream_entry_id.to_string(), wire)
            .expect("parses");

        // Parsing splits the two ids — this is the behaviour the bug hid behind.
        assert_eq!(cmd.id, stream_entry_id, "struct id is the stream entry id");
        assert_eq!(cmd.request_id.as_deref(), Some(caller_id), "caller id lands in request_id");

        // Without the carry, serializing hands the target our stream entry id.
        let before = cmd.to_resp3_fields();
        assert_eq!(before.get("id").map(String::as_str), Some(stream_entry_id));

        carry_correlation_id(&mut cmd);

        let after = cmd.to_resp3_fields();
        assert_eq!(
            after.get("id").map(String::as_str),
            Some(caller_id),
            "the target must be handed the ORIGIN's correlation id"
        );
    }

    /// A command with no correlation id of its own must not end up with an
    /// empty one — a stream entry id is a poor key, an empty key is a shared one.
    #[test]
    fn carry_is_a_no_op_without_a_request_id() {
        let mut cmd = OptimizedCommand::from_resp3_fields(
            "1786102712245-0".to_string(),
            fields(&[("t", "c"), ("c", "ping"), ("ss", "gflow")]),
        ).expect("parses");

        let before = cmd.id.clone();
        carry_correlation_id(&mut cmd);
        assert_eq!(cmd.id, before);
        assert!(!cmd.id.is_empty());
    }

    #[test]
    fn origin_site_parses_from_tagged_stream_key() {
        assert_eq!(
            origin_site_from_reply_stream("{gschedule}:gnode:unified:production"),
            Some("gschedule")
        );
        assert_eq!(
            origin_site_from_reply_stream("{nierto_com}:gnode:unified:testing"),
            Some("nierto_com")
        );
    }

    /// An untagged key is a DIFFERENT key. Guessing a site from one would write
    /// the reply somewhere nobody polls — the silent failure this module fixes.
    #[test]
    fn origin_site_refuses_untagged_or_malformed() {
        assert_eq!(origin_site_from_reply_stream("gschedule:gnode:unified:production"), None);
        assert_eq!(origin_site_from_reply_stream("{}:gnode:unified:production"), None);
        assert_eq!(origin_site_from_reply_stream("{gschedule}"), None);
        assert_eq!(origin_site_from_reply_stream(""), None);
    }

    #[test]
    fn recognises_a_relayed_reply() {
        assert!(is_relayed_service_reply(&fields(&[
            ("t", "r"),
            ("_rr", "{gschedule}:gnode:unified:production"),
        ])));
    }

    /// The relayed command itself carries `_rr` too. Treating it as a reply
    /// would answer the origin with an echo of its own request.
    #[test]
    fn a_relayed_command_is_not_a_reply() {
        assert!(!is_relayed_service_reply(&fields(&[
            ("t", "c"),
            ("c", "start_workflow"),
            ("_rr", "{gschedule}:gnode:unified:production"),
        ])));
    }

    /// Geodine's runner writes no `t` at all — `writeResponse` XADDs the
    /// handler's array verbatim, so the reply is identified by `status`.
    /// Requiring `t=r` here would ignore most of the relayed traffic in the
    /// estate while every test still passed.
    #[test]
    fn recognises_geodines_untyped_reply() {
        assert!(is_relayed_service_reply(&fields(&[
            ("id", "cid-9"),
            ("status", "ok"),
            ("result", r#"{"text":"hello"}"#),
            ("_rr", "{gflow}:gnode:unified:production"),
        ])));
    }

    /// ...and its REQUEST, which shares that stream and carries no `t` either,
    /// must not be mistaken for one. `cmd` non-empty is the discriminator both
    /// gFlow's client and Geodine's runner already use.
    #[test]
    fn geodines_untyped_request_is_not_a_reply() {
        assert!(!is_relayed_service_reply(&fields(&[
            ("id", "cid-9"),
            ("cmd", "infer"),
            ("params", r#"{"prompt":"hi"}"#),
            ("_rr", "{gflow}:gnode:unified:production"),
        ])));
    }

    /// A service that answers in the plain spelling must have every field
    /// picked up, not just the status.
    #[test]
    fn reply_body_reads_the_plain_spelling() {
        let f = fields(&[
            ("id", "cid-10"),
            ("status", "error"),
            ("error", "pipeline unavailable"),
            ("_rr", "{gflow}:gnode:unified:production"),
        ]);
        let status = f.get("st").or_else(|| f.get("status")).map(String::as_str).unwrap_or("ok");
        let body = reply_json("cid-10", status, f.get("r").or_else(|| f.get("result")),
                              f.get("e").or_else(|| f.get("error")));
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["status"], "error");
        assert_eq!(v["error"], "pipeline unavailable");
    }

    /// The forward strips `_rr` and leaves `_rf`. If that ever regresses, the
    /// entry we just wrote to the origin's stream reads as another relayed
    /// reply on the next pass and is forwarded to the same stream again —
    /// an unbounded loop on a stream that is never trimmed.
    #[test]
    fn a_forwarded_reply_cannot_be_forwarded_again() {
        assert!(!is_relayed_service_reply(&fields(&[
            ("t", "r"),
            ("ri", "cid-1"),
            ("st", "ok"),
            ("_rf", "{gschedule}:gnode:unified:production"),
        ])));
    }

    #[test]
    fn a_local_reply_is_not_relayed() {
        assert!(!is_relayed_service_reply(&fields(&[("t", "r"), ("st", "ok")])));
        assert!(!is_relayed_service_reply(&fields(&[("t", "r"), ("_rr", "")])));
    }

    #[test]
    fn reply_body_nests_a_json_result() {
        let body = reply_json(
            "cid-1",
            "ok",
            Some(&r#"{"instance_id":"abc","status":"active"}"#.to_string()),
            None,
        );
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["status"], "ok");
        assert_eq!(v["id"], "cid-1");
        assert_eq!(v["result"]["instance_id"], "abc");
        assert!(v["error"].is_null());
    }

    /// A service that answers with a bare string must not have its reply
    /// swallowed by a parse failure.
    #[test]
    fn reply_body_passes_through_a_non_json_result() {
        let body = reply_json("cid-2", "ok", Some(&"plain text".to_string()), None);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["result"], "plain text");
    }

    #[test]
    fn reply_body_carries_an_error() {
        let body = reply_json("cid-3", "error", None, Some(&"no published version".to_string()));
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["status"], "error");
        assert_eq!(v["error"], "no published version");
        assert!(v["result"].is_null());
    }
}
