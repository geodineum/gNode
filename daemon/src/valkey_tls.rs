//! Native ValKey TLS (`rediss://`) configuration & validation for `gNode`.
//!
//! Enables encrypted ValKey transport even outside a WireGuard mesh:
//! - `VALKEY_TLS=true|1`: switches connection scheme from `redis://` to `rediss://`.
//! - `VALKEY_TLS_CA_FILE`: path to PEM CA bundle (validated & exported via `SSL_CERT_FILE`
//!   so OpenSSL/`native-tls` verifies the ValKey server against your private CA).
//! - `VALKEY_TLS_CERT_FILE` + `VALKEY_TLS_KEY_FILE`: optional client certificate & key
//!   PEM paths (validated as a matched pair when supplied).
//! - `VALKEY_TLS_INSECURE=true|1`: appends `#insecure` ONLY for explicit local dev
//!   self-signed testing (never enabled by default).

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ValKeyTlsConfig {
    pub enabled: bool,
    pub ca_file: Option<PathBuf>,
    pub cert_file: Option<PathBuf>,
    pub key_file: Option<PathBuf>,
    pub insecure: bool,
}

fn env_bool(name: &str) -> bool {
    std::env::var(name)
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
}

impl ValKeyTlsConfig {
    /// Load TLS configuration from standard `VALKEY_TLS*` environment variables.
    pub fn from_env() -> Self {
        let ca_file = env_path("VALKEY_TLS_CA_FILE");
        let cert_file = env_path("VALKEY_TLS_CERT_FILE");
        let key_file = env_path("VALKEY_TLS_KEY_FILE");
        let enabled = env_bool("VALKEY_TLS")
            || ca_file.is_some()
            || cert_file.is_some()
            || key_file.is_some();
        Self {
            enabled,
            ca_file,
            cert_file,
            key_file,
            insecure: env_bool("VALKEY_TLS_INSECURE"),
        }
    }

    /// Validate PEM file readability and cert/key pairing before dialing ValKey.
    pub fn validate(&self) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        if let Some(ca) = &self.ca_file {
            let text = std::fs::read_to_string(ca)
                .map_err(|e| format!("VALKEY_TLS_CA_FILE unreadable ({}): {}", ca.display(), e))?;
            if !text.contains("BEGIN CERTIFICATE") {
                return Err(format!(
                    "VALKEY_TLS_CA_FILE ({}) does not contain a PEM certificate",
                    ca.display()
                ));
            }
        }
        match (&self.cert_file, &self.key_file) {
            (Some(cert), Some(key)) => {
                let c = std::fs::read_to_string(cert).map_err(|e| {
                    format!("VALKEY_TLS_CERT_FILE unreadable ({}): {}", cert.display(), e)
                })?;
                if !c.contains("BEGIN CERTIFICATE") {
                    return Err(format!(
                        "VALKEY_TLS_CERT_FILE ({}) does not contain a PEM certificate",
                        cert.display()
                    ));
                }
                let k = std::fs::read_to_string(key).map_err(|e| {
                    format!("VALKEY_TLS_KEY_FILE unreadable ({}): {}", key.display(), e)
                })?;
                if !k.contains("BEGIN") || !k.contains("PRIVATE KEY") {
                    return Err(format!(
                        "VALKEY_TLS_KEY_FILE ({}) does not contain a PEM private key",
                        key.display()
                    ));
                }
            }
            (Some(_), None) | (None, Some(_)) => {
                return Err(
                    "VALKEY_TLS_CERT_FILE and VALKEY_TLS_KEY_FILE must both be set for mTLS".into(),
                );
            }
            (None, None) => {}
        }
        Ok(())
    }

    /// Apply CA bundle path to OpenSSL/`native-tls` environment when configured.
    pub fn apply_process_trust_store(&self) -> Result<(), String> {
        self.validate()?;
        if self.enabled {
            if let Some(ca) = &self.ca_file {
                std::env::set_var("SSL_CERT_FILE", ca);
            }
        }
        Ok(())
    }

    /// Build the canonical `redis://` or `rediss://` connection URL.
    pub fn build_url(
        &self,
        host: &str,
        port: &str,
        user: Option<&str>,
        password: &str,
    ) -> String {
        let scheme = if self.enabled { "rediss" } else { "redis" };
        let base = if password.is_empty() {
            format!("{}://{}:{}", scheme, host, port)
        } else {
            let encoded_password = urlencoding::encode(password);
            if let Some(username) = user {
                let encoded_username = urlencoding::encode(username);
                format!(
                    "{}://{}:{}@{}:{}",
                    scheme, encoded_username, encoded_password, host, port
                )
            } else {
                format!("{}://:{}@{}:{}", scheme, encoded_password, host, port)
            }
        };
        if self.enabled && self.insecure {
            format!("{}/#insecure", base)
        } else {
            base
        }
    }

    /// Telemetry summary for `security_status`.
    pub fn posture_summary(&self) -> Value {
        if !self.enabled {
            return json!({
                "enabled": false,
                "mode": "wireguard_or_loopback_plaintext",
                "scheme": "redis://",
                "mtls_configured": false
            });
        }
        json!({
            "enabled": true,
            "mode": if self.cert_file.is_some() { "mtls" } else { "tls" },
            "scheme": "rediss://",
            "custom_ca": self.ca_file.is_some(),
            "mtls_configured": self.cert_file.is_some() && self.key_file.is_some(),
            "insecure_skip_verify": self.insecure
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_redis_and_rediss_urls_and_redacts_cleanly() {
        let plain = ValKeyTlsConfig::default();
        let u_plain = plain.build_url("10.66.0.1", "47445", Some("gnode_daemon"), "s3/cr=et");
        assert!(u_plain.starts_with("redis://gnode_daemon:"));
        assert!(!crate::config::redact_url(&u_plain).contains("s3"));

        let tls = ValKeyTlsConfig {
            enabled: true,
            ca_file: None,
            cert_file: None,
            key_file: None,
            insecure: false,
        };
        let u_tls = tls.build_url("10.66.0.1", "47445", Some("gnode_daemon"), "secret!");
        assert!(u_tls.starts_with("rediss://gnode_daemon:"));
        assert!(!u_tls.ends_with("#insecure"));
        assert!(!crate::config::redact_url(&u_tls).contains("secret"));

        let tls_dev = ValKeyTlsConfig {
            enabled: true,
            insecure: true,
            ..Default::default()
        };
        assert!(tls_dev
            .build_url("127.0.0.1", "47445", None, "")
            .ends_with("/#insecure"));
    }

    #[test]
    fn validates_pem_files_and_rejects_half_mtls_pair() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca.pem");
        let cert = dir.path().join("client.crt");
        let key = dir.path().join("client.key");
        std::fs::write(&ca, "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n").unwrap();
        std::fs::write(&cert, "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n").unwrap();
        std::fs::write(&key, "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----\n").unwrap();

        let valid = ValKeyTlsConfig {
            enabled: true,
            ca_file: Some(ca.clone()),
            cert_file: Some(cert.clone()),
            key_file: Some(key),
            insecure: false,
        };
        assert!(valid.validate().is_ok());

        // Missing key file in mTLS pair must fail closed
        let half = ValKeyTlsConfig {
            enabled: true,
            ca_file: Some(ca),
            cert_file: Some(cert),
            key_file: None,
            insecure: false,
        };
        assert!(half.validate().is_err());
    }
}
