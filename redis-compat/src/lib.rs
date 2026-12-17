//! `gnode-redis` — Zero-change Rust `redis 0.26.1` drop-in crate for Geodineum Constellations.
//!
//! Swap your `Cargo.toml` dependency:
//! ```toml
//! redis = { package = "gnode-redis", path = "../gNode/redis-compat", features = ["tokio-comp", "connection-manager"] }
//! ```
//! Every standard `redis::Client`, `redis::Connection`, `redis::Commands`, `redis::AsyncCommands`,
//! `redis::cmd(...)`, `redis::pipe()`, `redis::pipe().atomic()`, `SCAN` iterator, `PubSub`,
//! `MultiplexedConnection`, `ConnectionManager`, and `r2d2` call executes in-process with zero
//! extra network hops, translating keys/channels strictly into `{<service_id>}:*` via the shared
//! `gnode-proxy` translation core.

// Re-export the entire upstream `redis 0.26.1` API surface (traits, types, errors, macros, etc.)
pub use ::redis::*;

// Re-export namespace policy for callers that inspect it directly.
pub use gnode_proxy::rewrite::NamespacePolicy;

pub mod translate;
mod sync_conn;

#[cfg(feature = "aio")]
mod async_conn;

// Shadow the top-level connection types so existing `redis::Client`, `redis::Connection`,
// and `redis::PubSub` code binds automatically to the namespace-translating wrappers.
pub use sync_conn::{Client, Connection, PubSub};

/// Shadowed async module re-exporting `::redis::aio::*` with namespace-translating
/// `MultiplexedConnection`, `ConnectionManager`, and `PubSub`.
#[cfg(feature = "aio")]
pub mod aio {
    pub use ::redis::aio::*;

    pub use crate::async_conn::{MultiplexedConnection, PubSub};

    #[cfg(feature = "connection-manager")]
    pub use crate::async_conn::ConnectionManager;
}
