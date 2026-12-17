//! `gnode-proxy` CLI binary — per-service RESP2/RESP3 namespace translator for Constellation ValKey.

use std::path::PathBuf;

use clap::Parser;
use tracing::error;
use tracing_subscriber::EnvFilter;

use gnode_proxy::config::{
    resolve_password, BootstrapEnv, ConfigError, ListenAddr, ProxyConfig, DEFAULT_BOOTSTRAP_FILE,
};
use gnode_proxy::server::ProxyServer;

#[derive(Debug, Parser)]
#[command(
    name = "gnode-proxy",
    version,
    about = "Geodineum Constellation ValKey RESP2/RESP3 namespace-translating proxy"
)]
struct Cli {
    /// Registered Constellation service ID (scopes keys to {<service_id>}:* and ACL user gnode_client_<service_id>).
    #[arg(long, env = "PROXY_SERVICE_ID")]
    service_id: String,

    /// Listen endpoint: tcp:<ip:port> (default 127.0.0.1:6379) or unix:/path/to.sock.
    #[arg(long, env = "PROXY_LISTEN", default_value = "tcp:127.0.0.1:6379")]
    listen: String,

    /// Path to Geodineum bootstrap.env file.
    #[arg(long, env = "GEODINEUM_BOOTSTRAP_FILE", default_value = DEFAULT_BOOTSTRAP_FILE)]
    bootstrap: PathBuf,

    /// Optional explicit password file path (used ONLY in Unix socket mode).
    #[arg(long, env = "VALKEY_PASSWORD_FILE")]
    password_file: Option<PathBuf>,

    /// Optional upstream host:port override (useful for local testing without bootstrap.env).
    #[arg(long, env = "PROXY_UPSTREAM")]
    upstream: Option<String>,
}

fn build_config(cli: Cli) -> Result<ProxyConfig, ConfigError> {
    let listen = ListenAddr::parse(&cli.listen)?;
    let dev_mode = std::env::var("GEODINEUM_BOOTSTRAP_DEV")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);

    let (upstream_host, upstream_port, creds_path) = if let Some(ref up) = cli.upstream {
        let (h, p) = up
            .rsplit_once(':')
            .ok_or_else(|| ConfigError::InvalidPort(up.clone()))?;
        let port = p
            .parse::<u16>()
            .map_err(|_| ConfigError::InvalidPort(p.to_string()))?;
        (
            h.to_string(),
            port,
            PathBuf::from(gnode_proxy::config::DEFAULT_CREDS_PATH),
        )
    } else {
        let env = BootstrapEnv::load(&cli.bootstrap, dev_mode)?;
        (env.valkey_host, env.valkey_port, env.valkey_creds_path)
    };

    match listen {
        ListenAddr::Tcp(addr) => {
            // Security invariant: TCP+AUTH pass-through mode holds ZERO secrets.
            ProxyConfig::tcp_passthrough(cli.service_id, addr, upstream_host, upstream_port)
        }
        ListenAddr::Unix(path) => {
            let password = if let Some(ref pw_file) = cli.password_file {
                let raw = std::fs::read_to_string(pw_file).map_err(|source| {
                    ConfigError::PasswordFileRead {
                        path: pw_file.clone(),
                        source,
                    }
                })?;
                let trimmed = raw.trim().to_string();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed)
                }
            } else {
                resolve_password(&cli.service_id, &creds_path)
            };

            if password.is_none() {
                return Err(ConfigError::MissingPassword(cli.service_id));
            }
            ProxyConfig::unix_socket(cli.service_id, path, upstream_host, upstream_port, password)
        }
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let config = match build_config(cli) {
        Ok(c) => c,
        Err(e) => {
            error!(error = %e, "configuration error");
            std::process::exit(2);
        }
    };

    let server = match ProxyServer::bind(config).await {
        Ok(s) => s,
        Err(e) => {
            error!(error = %e, "failed to bind proxy listener");
            std::process::exit(1);
        }
    };

    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    if let Err(e) = server.run_until(shutdown).await {
        error!(error = %e, "proxy exited with error");
        std::process::exit(1);
    }
}
