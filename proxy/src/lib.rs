//! `gnode-proxy` — Unified ValKey RESP2/RESP3 namespace translator and proxy server.
//!
//! This crate serves two roles in Geodineum's Option D architecture:
//! 1. **Shared translation core** (`resp`, `spec`, `rewrite`, `config`): single source of truth
//!    for binary-safe RESP2/RESP3 framing, fail-closed ValKey 8.0 command key specifications,
//!    `{service_id}:` key/channel rewriting, reply stripping, Pub/Sub filtering, and
//!    Constellation `bootstrap.env` / credential resolution. Consumed both by the `gnode-proxy`
//!    daemon binary and by the in-process Rust `gnode-redis` drop-in crate.
//! 2. **Language-agnostic RESP proxy server** (`server` + `gnode-proxy` binary): 1:1 Tokio
//!    TCP+AUTH pass-through and Unix domain socket (`0660`) proxy allowing unmodified Redis/ValKey
//!    applications in any language to join a Geodineum Constellation under strict ACL isolation.

pub mod config;
pub mod resp;
pub mod rewrite;
pub mod server;
pub mod spec;
