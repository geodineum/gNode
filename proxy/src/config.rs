//! Constellation `bootstrap.env` loader, 6-step credential resolution, and proxy configuration.
//!
//! Credentials are kept private and redacted in all `Debug` and log outputs.

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use thiserror::Error;

use crate::rewrite::NamespacePolicy;

/// Default bootstrap file path in a Geodineum Constellation.
pub const DEFAULT_BOOTSTRAP_FILE: &str = "/etc/geodineum/bootstrap.env";
/// Default credentials directory in a Geodineum Constellation.
pub const DEFAULT_CREDS_PATH: &str = "/etc/geodineum/credentials";
/// Default ValKey host.
pub const DEFAULT_VALKEY_HOST: &str = "127.0.0.1";
/// Default Constellation ValKey port.
pub const DEFAULT_VALKEY_PORT: u16 = 47445;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("invalid service_id: {0}")]
    InvalidServiceId(String),
    #[error("invalid listen address '{0}': expected tcp:<ip:port> or unix:<path>")]
    InvalidListenAddr(String),
    #[error("failed to read bootstrap file '{path}': {source}")]
    BootstrapRead {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("insecure bootstrap file '{path}': {reason} (set GEODINEUM_BOOTSTRAP_DEV=1 to bypass in dev)")]
    BootstrapInsecure { path: PathBuf, reason: String },
    #[error("invalid port value '{0}'")]
    InvalidPort(String),
    #[error("missing upstream password for unix socket mode (service '{0}')")]
    MissingPassword(String),
    #[error("failed to read password file '{path}': {source}")]
    PasswordFileRead {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

/// Parsed values from a Geodineum `bootstrap.env` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapEnv {
    pub valkey_host: String,
    pub valkey_port: u16,
    pub valkey_creds_path: PathBuf,
    pub valkey_tls: bool,
    pub raw: HashMap<String, String>,
}

impl Default for BootstrapEnv {
    fn default() -> Self {
        Self {
            valkey_host: DEFAULT_VALKEY_HOST.to_string(),
            valkey_port: DEFAULT_VALKEY_PORT,
            valkey_creds_path: PathBuf::from(DEFAULT_CREDS_PATH),
            valkey_tls: false,
            raw: HashMap::new(),
        }
    }
}

impl BootstrapEnv {
    /// Load and validate `bootstrap.env` from `path`.
    ///
    /// Unless `dev_mode == true` (from `GEODINEUM_BOOTSTRAP_DEV=1`), verifies on Unix that
    /// the file is owned by root (uid 0) and has mode `0600` or `0640`.
    pub fn load(path: &Path, dev_mode: bool) -> Result<Self, ConfigError> {
        #[cfg(unix)]
        if !dev_mode {
            use std::os::unix::fs::MetadataExt;
            let meta = std::fs::metadata(path).map_err(|source| ConfigError::BootstrapRead {
                path: path.to_path_buf(),
                source,
            })?;
            let uid = meta.uid();
            let mode = meta.mode() & 0o777;
            if uid != 0 {
                return Err(ConfigError::BootstrapInsecure {
                    path: path.to_path_buf(),
                    reason: format!("expected uid 0 (root), got uid {uid}"),
                });
            }
            if mode != 0o600 && mode != 0o640 {
                return Err(ConfigError::BootstrapInsecure {
                    path: path.to_path_buf(),
                    reason: format!("expected mode 0600 or 0640, got {mode:04o}"),
                });
            }
        }

        let content = std::fs::read_to_string(path).map_err(|source| ConfigError::BootstrapRead {
            path: path.to_path_buf(),
            source,
        })?;
        Self::parse(&content)
    }

    /// Parse `KEY=VALUE` lines from `bootstrap.env` content.
    pub fn parse(content: &str) -> Result<Self, ConfigError> {
        let mut map = HashMap::new();
        for raw_line in content.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let line = line.strip_prefix("export ").map(str::trim).unwrap_or(line);
            let Some((k, v)) = line.split_once('=') else {
                continue;
            };
            let key = k.trim();
            if key.is_empty() {
                continue;
            }
            let val = strip_quotes(v.trim());
            map.insert(key.to_string(), val);
        }

        let valkey_host = map
            .get("VALKEY_HOST")
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or_else(|| DEFAULT_VALKEY_HOST.to_string());

        let valkey_port = match map.get("VALKEY_PORT").filter(|s| !s.is_empty()) {
            Some(p) => p
                .parse::<u16>()
                .map_err(|_| ConfigError::InvalidPort(p.clone()))?,
            None => DEFAULT_VALKEY_PORT,
        };

        let valkey_creds_path = map
            .get("VALKEY_CREDS_PATH")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_CREDS_PATH));

        let valkey_tls = map
            .get("VALKEY_TLS")
            .map(|v| is_truthy(v))
            .unwrap_or(false);

        Ok(Self {
            valkey_host,
            valkey_port,
            valkey_creds_path,
            valkey_tls,
            raw: map,
        })
    }
}

fn strip_quotes(v: &str) -> String {
    if v.len() >= 2
        && ((v.starts_with('"') && v.ends_with('"')) || (v.starts_with('\'') && v.ends_with('\'')))
    {
        v[1..v.len() - 1].to_string()
    } else {
        v.to_string()
    }
}

fn is_truthy(v: &str) -> bool {
    matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
}

fn non_empty(val: Option<String>) -> Option<String> {
    val.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

/// Resolve the ValKey password for `service_id` using the exact 6-step precedence matching
/// `gNode-ClientRS/src/auth.rs`:
/// 1. `VALKEY_PASSWORD`
/// 2. `VALKEY_PASSWORD_FILE`
/// 3. `GNODE_REDIS_AUTH`
/// 4. `GNODE_REDIS_AUTH_FILE`
/// 5. `<creds_path>/valkey_client_<service_id>.password`
/// 6. `<creds_path>/valkey.password`
pub fn resolve_password(service_id: &str, creds_path: &Path) -> Option<String> {
    resolve_password_with(
        service_id,
        creds_path,
        |k| std::env::var(k).ok(),
        |p| std::fs::read_to_string(p).ok(),
    )
}

/// Deterministic testable version of [`resolve_password`].
pub fn resolve_password_with<E, F>(
    service_id: &str,
    creds_path: &Path,
    env_var: E,
    read_file: F,
) -> Option<String>
where
    E: Fn(&str) -> Option<String>,
    F: Fn(&Path) -> Option<String>,
{
    // 1. VALKEY_PASSWORD
    if let Some(pw) = non_empty(env_var("VALKEY_PASSWORD")) {
        return Some(pw);
    }
    // 2. VALKEY_PASSWORD_FILE
    if let Some(path) = non_empty(env_var("VALKEY_PASSWORD_FILE")) {
        if let Some(pw) = non_empty(read_file(Path::new(&path))) {
            return Some(pw);
        }
    }
    // 3. GNODE_REDIS_AUTH
    if let Some(pw) = non_empty(env_var("GNODE_REDIS_AUTH")) {
        return Some(pw);
    }
    // 4. GNODE_REDIS_AUTH_FILE
    if let Some(path) = non_empty(env_var("GNODE_REDIS_AUTH_FILE")) {
        if let Some(pw) = non_empty(read_file(Path::new(&path))) {
            return Some(pw);
        }
    }
    // 5. <creds_path>/valkey_client_<service_id>.password
    let svc_cred = creds_path.join(format!("valkey_client_{service_id}.password"));
    if let Some(pw) = non_empty(read_file(&svc_cred)) {
        return Some(pw);
    }
    // 6. <creds_path>/valkey.password
    let global_cred = creds_path.join("valkey.password");
    non_empty(read_file(&global_cred))
}

/// Listener endpoint for `gnode-proxy`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListenAddr {
    /// Loopback TCP + AUTH pass-through (proxy holds zero secrets).
    Tcp(SocketAddr),
    /// Unix domain socket (`0660`, proxy auto-auths upstream on accept).
    Unix(PathBuf),
}

impl ListenAddr {
    /// Parse `"tcp:127.0.0.1:6379"`, `"127.0.0.1:6379"`, or `"unix:/run/geodineum/proxy/app.sock"`.
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        let s = raw.trim();
        if let Some(path) = s.strip_prefix("unix:") {
            if path.is_empty() {
                return Err(ConfigError::InvalidListenAddr(raw.to_string()));
            }
            return Ok(Self::Unix(PathBuf::from(path)));
        }
        let addr_str = s.strip_prefix("tcp:").unwrap_or(s);
        let addr: SocketAddr = addr_str
            .parse()
            .map_err(|_| ConfigError::InvalidListenAddr(raw.to_string()))?;
        Ok(Self::Tcp(addr))
    }

    pub fn is_unix(&self) -> bool {
        matches!(self, Self::Unix(_))
    }
}

/// Runtime configuration for `gnode-proxy`.
#[derive(Clone, PartialEq, Eq)]
pub struct ProxyConfig {
    pub policy: NamespacePolicy,
    pub listen: ListenAddr,
    pub upstream_host: String,
    pub upstream_port: u16,
    /// Only set in Unix socket mode (auto-auth upstream); ALWAYS `None` in TCP+AUTH pass-through mode.
    upstream_password: Option<String>,
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyConfig")
            .field("service_id", &self.policy.service_id)
            .field("acl_user", &self.policy.acl_user)
            .field("listen", &self.listen)
            .field("upstream_host", &self.upstream_host)
            .field("upstream_port", &self.upstream_port)
            .field(
                "upstream_password",
                &self.upstream_password.as_ref().map(|_| "***"),
            )
            .finish()
    }
}

impl ProxyConfig {
    /// Build a TCP+AUTH pass-through config (holds zero secrets).
    pub fn tcp_passthrough(
        service_id: impl Into<String>,
        listen: SocketAddr,
        upstream_host: impl Into<String>,
        upstream_port: u16,
    ) -> Result<Self, ConfigError> {
        let policy = NamespacePolicy::new(service_id).map_err(ConfigError::InvalidServiceId)?;
        Ok(Self {
            policy,
            listen: ListenAddr::Tcp(listen),
            upstream_host: upstream_host.into(),
            upstream_port,
            upstream_password: None,
        })
    }

    /// Build a Unix domain socket config with auto-auth password.
    pub fn unix_socket(
        service_id: impl Into<String>,
        socket_path: impl Into<PathBuf>,
        upstream_host: impl Into<String>,
        upstream_port: u16,
        upstream_password: Option<String>,
    ) -> Result<Self, ConfigError> {
        let policy = NamespacePolicy::new(service_id).map_err(ConfigError::InvalidServiceId)?;
        Ok(Self {
            policy,
            listen: ListenAddr::Unix(socket_path.into()),
            upstream_host: upstream_host.into(),
            upstream_port,
            upstream_password: non_empty(upstream_password),
        })
    }

    /// Access the upstream password (present only in Unix socket mode).
    pub fn upstream_password(&self) -> Option<&str> {
        self.upstream_password.as_deref()
    }
}

/// Resolved direct Constellation client configuration (used by `gnode-redis::Client::from_constellation`).
#[derive(Clone, PartialEq, Eq)]
pub struct ConstellationClientConfig {
    pub policy: NamespacePolicy,
    pub host: String,
    pub port: u16,
    pub use_tls: bool,
    password: Option<String>,
}

impl fmt::Debug for ConstellationClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConstellationClientConfig")
            .field("service_id", &self.policy.service_id)
            .field("acl_user", &self.policy.acl_user)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("use_tls", &self.use_tls)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .finish()
    }
}

impl ConstellationClientConfig {
    /// Build a URL-encoded `redis://` or `rediss://` URL authenticated as `gnode_client_<id>`.
    pub fn redis_url(&self) -> String {
        let scheme = if self.use_tls { "rediss" } else { "redis" };
        match &self.password {
            Some(pw) => format!(
                "{scheme}://{}:{}@{}:{}/0",
                urlencoding::encode(&self.policy.acl_user),
                urlencoding::encode(pw),
                self.host,
                self.port
            ),
            None => format!("{scheme}://{}:{}/0", self.host, self.port),
        }
    }

    /// Build a log-safe URL with the password redacted as `***`.
    pub fn redacted_url(&self) -> String {
        let scheme = if self.use_tls { "rediss" } else { "redis" };
        match &self.password {
            Some(_) => format!(
                "{scheme}://{}:***@{}:{}/0",
                self.policy.acl_user, self.host, self.port
            ),
            None => format!("{scheme}://{}:{}/0", self.host, self.port),
        }
    }

    pub fn has_password(&self) -> bool {
        self.password.is_some()
    }
}

/// Resolve upstream host, port, TLS flag, and 6-step password for a Constellation service
/// from `GEODINEUM_BOOTSTRAP_FILE` (or `/etc/geodineum/bootstrap.env`) and environment overrides.
pub fn resolve_constellation_config(
    service_id: &str,
) -> Result<ConstellationClientConfig, ConfigError> {
    let policy = NamespacePolicy::new(service_id).map_err(ConfigError::InvalidServiceId)?;
    let dev_mode = std::env::var("GEODINEUM_BOOTSTRAP_DEV")
        .map(|v| is_truthy(&v))
        .unwrap_or(false);

    let bootstrap_path = std::env::var("GEODINEUM_BOOTSTRAP_FILE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);

    let bootstrap = match bootstrap_path {
        Some(path) => BootstrapEnv::load(&path, dev_mode)?,
        None => {
            let default_path = Path::new(DEFAULT_BOOTSTRAP_FILE);
            if default_path.exists() {
                BootstrapEnv::load(default_path, dev_mode)?
            } else {
                BootstrapEnv::default()
            }
        }
    };

    let host = non_empty(std::env::var("VALKEY_HOST").ok()).unwrap_or(bootstrap.valkey_host);
    let port = match non_empty(std::env::var("VALKEY_PORT").ok()) {
        Some(p) => p
            .parse::<u16>()
            .map_err(|_| ConfigError::InvalidPort(p))?,
        None => bootstrap.valkey_port,
    };
    let use_tls = match non_empty(std::env::var("VALKEY_TLS").ok()) {
        Some(v) => is_truthy(&v),
        None => bootstrap.valkey_tls,
    };

    let password = resolve_password(&policy.service_id, &bootstrap.valkey_creds_path);

    Ok(ConstellationClientConfig {
        policy,
        host,
        port,
        use_tls,
        password,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn debug_and_redacted_url_never_leak_secrets() {
        let secret = "s3cr3t@p:w#!";
        let proxy_cfg = ProxyConfig::unix_socket(
            "app1",
            "/tmp/app1.sock",
            "127.0.0.1",
            47445,
            Some(secret.to_string()),
        )
        .unwrap();
        let dbg = format!("{proxy_cfg:?}");
        assert!(!dbg.contains(secret));
        assert!(dbg.contains("***"));

        let client_cfg = ConstellationClientConfig {
            policy: NamespacePolicy::new("app1").unwrap(),
            host: "127.0.0.1".into(),
            port: 47445,
            use_tls: false,
            password: Some(secret.into()),
        };
        let cdbg = format!("{client_cfg:?}");
        assert!(!cdbg.contains(secret));
        assert!(cdbg.contains("***"));
        assert_eq!(
            client_cfg.redacted_url(),
            "redis://gnode_client_app1:***@127.0.0.1:47445/0"
        );
        assert!(client_cfg.redis_url().contains("%40"));
    }

    #[test]
    fn six_step_password_resolution_precedence() {
        let creds = Path::new("/etc/geodineum/credentials");
        let mut envs: HashMap<&str, String> = HashMap::new();
        let mut files: HashMap<String, String> = HashMap::new();
        files.insert(
            "/etc/geodineum/credentials/valkey.password".into(),
            "global-pw\n".into(),
        );

        let resolve = |e: &HashMap<&str, String>, f: &HashMap<String, String>| {
            resolve_password_with(
                "app1",
                creds,
                |k| e.get(k).cloned(),
                |p| f.get(p.to_str().unwrap_or("")).cloned(),
            )
        };

        assert_eq!(resolve(&envs, &files).as_deref(), Some("global-pw"));

        files.insert(
            "/etc/geodineum/credentials/valkey_client_app1.password".into(),
            "svc-pw\n".into(),
        );
        assert_eq!(resolve(&envs, &files).as_deref(), Some("svc-pw"));

        files.insert("/tmp/gnode.pw".into(), "gnode-file-pw\n".into());
        envs.insert("GNODE_REDIS_AUTH_FILE", "/tmp/gnode.pw".into());
        assert_eq!(resolve(&envs, &files).as_deref(), Some("gnode-file-pw"));

        envs.insert("GNODE_REDIS_AUTH", "gnode-env-pw".into());
        assert_eq!(resolve(&envs, &files).as_deref(), Some("gnode-env-pw"));

        files.insert("/tmp/valkey.pw".into(), "valkey-file-pw\n".into());
        envs.insert("VALKEY_PASSWORD_FILE", "/tmp/valkey.pw".into());
        assert_eq!(resolve(&envs, &files).as_deref(), Some("valkey-file-pw"));

        envs.insert("VALKEY_PASSWORD", "valkey-env-pw".into());
        assert_eq!(resolve(&envs, &files).as_deref(), Some("valkey-env-pw"));
    }

    #[test]
    fn bootstrap_env_strict_mode_and_dev_mode() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bootstrap.env");
        std::fs::write(
            &path,
            "# comment\nVALKEY_HOST=127.0.0.1\nVALKEY_PORT=47499\nVALKEY_CREDS_PATH=/tmp/creds\n",
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();

        // Non-root / bad mode rejected when dev_mode == false
        assert!(matches!(
            BootstrapEnv::load(&path, false),
            Err(ConfigError::BootstrapInsecure { .. })
        ));

        // Succeeds in dev_mode == true
        let env = BootstrapEnv::load(&path, true).unwrap();
        assert_eq!(env.valkey_host, "127.0.0.1");
        assert_eq!(env.valkey_port, 47499);
        assert_eq!(env.valkey_creds_path, PathBuf::from("/tmp/creds"));
    }
}
