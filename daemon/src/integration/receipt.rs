//! Response receipts — durable, observer-consumable records of command outcomes.
//!
//! A receipt is the second of the three response-delivery channels (see
//! CONTRACTS/receipt-stream.md in the Geodineum repo):
//!   * immediate reply  → keyed rendezvous `{ss}:res:{id}`, ephemeral
//!   * durable receipt  → THIS module, `{ss}:gnode:receipts:{env}`, retained weeks
//!   * command delivery → the unified stream, unchanged
//!
//! A receipt is METADATA + a REFERENCE, never the body: status, timing,
//! command, correlation, lineage, plus `body_ref` (where the full result lives)
//! and `body_hash` (a content-anomaly signal without reading the body). It
//! generalises two receipts already live in production — COMMS delivery receipts
//! and gFlow run receipts — so the schema below is deliberately a superset of
//! both, with gFlow-specific fields optional.
//!
//! Principle 4 of the contract is "provenance replaces secrecy": a receipt in
//! the shared commons is trustworthy only because it is SIGNED. Each node holds
//! its own signing key (`load_or_generate_signer`; the private key never leaves
//! the node) and publishes only the pubkey to the topology registry, where
//! verifiers resolve a receipt's `signer` fingerprint. Live emission goes
//! through [`ReceiptContext`] — set once at daemon startup — and the
//! `signed_response_receipt` builder, which refuses to produce an unsigned
//! receipt: no context or a signing failure means no receipt, never an
//! unverifiable one on a shared stream.
//!
//! Strict post-quantum policy: standalone `ed25519` receipts are retired and
//! rejected fail-closed. Allowed schemes are `hybrid-ed25519-mldsa65` (default),
//! `ml-dsa-65`, and `hmac-sha3-256`. Legacy `ed25519:<64-hex>` keyfiles on disk
//! are automatically upgraded in place to `hybrid-ed25519-mldsa65:<128-hex>`
//! (preserving the Ed25519 seed in bytes `[..32]`).

use redis::Connection;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io;
use std::path::Path;

/// Canonical error returned whenever standalone `ed25519` is requested or presented.
pub const ERR_STANDALONE_ED25519_RETIRED: &str =
    "standalone ed25519 receipts are retired; hybrid-ed25519-mldsa65 or PQ required";

/// The longest a receipt stays on the stream. gFlow workflows carry deadlines "measured in
/// weeks"; COMMS keeps its delivery status 30 days. 30 days covers both.
pub const RECEIPT_RETENTION_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// What STORE has written leaves the stream at this age: today's and yesterday's receipts are
/// read here (COMMS's morning summary), with a day to spare. STORE keeps them for years.
pub const RECEIPT_HOT_MS: u64 = 3 * 24 * 60 * 60 * 1000;

/// STORE reads each stream in a group per adapter and acknowledges an entry only once it is written.
const STORE_GROUP_PREFIX: &str = "geodineum-store:";

/// STORE's groups on a stream are asked at most this often; in between the last answer is used.
const STORE_MARK_TTL_MS: u64 = 60_000;

/// Current receipt schema version. Bump on any wire-field change.
pub const RECEIPT_SCHEMA_VERSION: u32 = 1;

/// A response receipt. Core fields are always present; gFlow/inference-specific
/// fields are optional and populated only by producers that have them.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Receipt {
    /// The request this is a receipt for — the universal join across reply,
    /// receipt, and body. (gFlow's `correlation_id`, COMMS's stream entry id.)
    pub correlation_id: String,
    /// The command / action this receipt is for.
    pub command: String,
    /// `ok` | `failed` | `refused` | `relayed`.
    pub status: String,
    /// Failure reason when `status != ok`.
    pub error: Option<String>,
    /// Producing site and node.
    pub site: String,
    pub node: String,
    /// Completion timestamp, ms since epoch.
    pub ts_ms: u64,
    /// Where the full result lives (e.g. the `{ss}:res:{id}` reply key). The
    /// receipt never inlines the body.
    pub body_ref: String,
    /// Hex sha256 of the result body — a content-anomaly signal (deterministic
    /// inference ⇒ a hash mismatch is a real anomaly) that needs no body read.
    pub body_hash: String,

    // ── lineage (optional — for flows/chains, e.g. gFlow) ──
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow_id: Option<String>,

    // ── operational extras (optional) ──
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rr_counter: Option<u64>,

    // ── signature envelope ──
    /// Schema version.
    pub v: u32,
    /// Signature ALGORITHM id (e.g. `ed25519`). Named on the wire and folded
    /// into the signed bytes so the scheme is swappable and un-downgradeable —
    /// a future post-quantum signature (ML-DSA / Dilithium) is another `alg`,
    /// not a schema break. Empty ⇒ unsigned.
    pub alg: String,
    /// Signature over `canonical_bytes()`, hex. Empty ⇒ unsigned.
    pub sig: String,
    /// Signer id — a fingerprint of the producing node's public key. Empty ⇒
    /// unsigned. Verifiers resolve this to the node's published pubkey.
    pub signer: String,
}

impl Receipt {
    /// Minimal receipt for a command response. Optional fields default to None;
    /// producers with lineage/timing/model fill them in afterward.
    #[allow(clippy::too_many_arguments)]
    pub fn for_response(
        correlation_id: impl Into<String>,
        command: impl Into<String>,
        status: impl Into<String>,
        error: Option<String>,
        site: impl Into<String>,
        node: impl Into<String>,
        ts_ms: u64,
        body_ref: impl Into<String>,
        body: &str,
    ) -> Self {
        Receipt {
            correlation_id: correlation_id.into(),
            command: command.into(),
            status: status.into(),
            error,
            site: site.into(),
            node: node.into(),
            ts_ms,
            body_ref: body_ref.into(),
            body_hash: body_hash(body),
            parent_id: None,
            flow_id: None,
            wait_ms: None,
            work_ms: None,
            model: None,
            placement: None,
            rr_counter: None,
            v: RECEIPT_SCHEMA_VERSION,
            alg: String::new(),
            sig: String::new(),
            signer: String::new(),
        }
    }

    /// Sign this receipt with a node's signer. Sets `alg`, `sig`, `signer`.
    /// `alg` is part of `canonical_bytes()`, so the scheme cannot be silently
    /// downgraded by an attacker without invalidating the signature.
    pub fn sign(&mut self, signer: &NodeSigner) -> Result<(), String> {
        if signer.alg_id() == crate::pq_crypto::ALG_ED25519 {
            return Err(ERR_STANDALONE_ED25519_RETIRED.to_string());
        }
        // alg must be set BEFORE canonical_bytes so it is covered by the sig.
        self.alg = signer.alg_id().to_string();
        let sig = signer.sign(&self.canonical_bytes())?;
        self.sig = hex(&sig);
        self.signer = signer.signer_id();
        Ok(())
    }

    /// Verify this receipt's signature against a producer's public key bytes,
    /// returning an explicit reason on failure. Standalone `ed25519` receipts
    /// are rejected fail-closed.
    pub fn verify_strict(&self, pubkey: &[u8]) -> Result<(), String> {
        if self.alg == crate::pq_crypto::ALG_ED25519 {
            return Err(ERR_STANDALONE_ED25519_RETIRED.to_string());
        }
        if self.alg.is_empty() || self.sig.is_empty() {
            return Err("receipt is unsigned (missing alg or sig)".to_string());
        }
        let sig_bytes = unhex(&self.sig)
            .ok_or_else(|| "receipt signature is not valid hex".to_string())?;
        verify_raw_signature(&self.alg, pubkey, &self.canonical_bytes(), &sig_bytes)
    }

    /// Verify this receipt's signature against a producer's public key bytes.
    /// Resolves the receipt's declared `alg` to a PQ/hybrid/symmetric scheme;
    /// standalone `ed25519`, unknown, or empty `alg` fails closed.
    pub fn verify(&self, pubkey: &[u8]) -> bool {
        self.verify_strict(pubkey).is_ok()
    }

    /// The exact bytes a signature covers: every field EXCEPT `sig`/`signer`,
    /// in a fixed order, so signing and verification agree byte-for-byte. This
    /// is defined now so signing is purely additive later.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        // Deliberately explicit + ordered, not serde (whose field order/format
        // could drift). Anything a verifier must trust goes here.
        let mut s = String::new();
        s.push_str(&format!("v={}\n", self.v));
        s.push_str(&format!("alg={}\n", self.alg));
        s.push_str(&format!("cid={}\n", self.correlation_id));
        s.push_str(&format!("cmd={}\n", self.command));
        s.push_str(&format!("st={}\n", self.status));
        s.push_str(&format!("e={}\n", self.error.as_deref().unwrap_or("")));
        s.push_str(&format!("ss={}\n", self.site));
        s.push_str(&format!("sn={}\n", self.node));
        s.push_str(&format!("ts={}\n", self.ts_ms));
        s.push_str(&format!("bref={}\n", self.body_ref));
        s.push_str(&format!("bh={}\n", self.body_hash));
        s.push_str(&format!("pid={}\n", self.parent_id.as_deref().unwrap_or("")));
        s.push_str(&format!("fid={}\n", self.flow_id.as_deref().unwrap_or("")));
        s.into_bytes()
    }

    /// Wire fields for XADD. Short names, consistent with the command schema.
    pub fn to_fields(&self) -> Vec<(String, String)> {
        let mut f = vec![
            ("v".to_string(), self.v.to_string()),
            ("cid".to_string(), self.correlation_id.clone()),
            ("cmd".to_string(), self.command.clone()),
            ("st".to_string(), self.status.clone()),
            ("ss".to_string(), self.site.clone()),
            ("sn".to_string(), self.node.clone()),
            ("ts".to_string(), self.ts_ms.to_string()),
            ("bref".to_string(), self.body_ref.clone()),
            ("bh".to_string(), self.body_hash.clone()),
        ];
        if let Some(e) = &self.error { f.push(("e".to_string(), e.clone())); }
        if let Some(p) = &self.parent_id { f.push(("pid".to_string(), p.clone())); }
        if let Some(fl) = &self.flow_id { f.push(("fid".to_string(), fl.clone())); }
        if let Some(w) = self.wait_ms { f.push(("wait_ms".to_string(), w.to_string())); }
        if let Some(w) = self.work_ms { f.push(("work_ms".to_string(), w.to_string())); }
        if let Some(m) = &self.model { f.push(("model".to_string(), m.clone())); }
        if let Some(p) = &self.placement { f.push(("placement".to_string(), p.clone())); }
        if let Some(c) = self.rr_counter { f.push(("rr_counter".to_string(), c.to_string())); }
        if !self.alg.is_empty() { f.push(("alg".to_string(), self.alg.clone())); }
        if !self.sig.is_empty() { f.push(("sig".to_string(), self.sig.clone())); }
        if !self.signer.is_empty() { f.push(("signer".to_string(), self.signer.clone())); }
        f
    }
}

// ─────────────────────────── signature adapter ─────────────────────────────
// Interface/adapter over crypto schemes, byte-oriented so the receipt, wire
// format, and key files stay algorithm-agnostic. Ed25519 today; a post-quantum
// signature (ML-DSA / Dilithium) is a new impl + a resolver arm, no schema
// change. NOTE: Kyber is a KEM, not a signature scheme — the successor here is a
// PQ *signature*.

/// A signature scheme, defined over raw bytes (keys and signatures differ
/// wildly in size between schemes, so nothing typed leaks past this boundary).
pub trait SignatureScheme: Send + Sync {
    /// Wire id, e.g. `ed25519`. Folded into the signed bytes.
    fn alg_id(&self) -> &'static str;
    /// Generate a keypair: (private_bytes, public_bytes).
    fn generate(&self) -> (Vec<u8>, Vec<u8>);
    /// Public key bytes derived from a private key.
    fn public_from_private(&self, private_bytes: &[u8]) -> Result<Vec<u8>, String>;
    /// Sign a message with a private key.
    fn sign(&self, private_bytes: &[u8], msg: &[u8]) -> Result<Vec<u8>, String>;
    /// Verify a signature against a public key. Fails closed on any malformed input.
    fn verify(&self, public_bytes: &[u8], msg: &[u8], sig: &[u8]) -> bool;
}

/// Resolve an algorithm id to its scheme. The single place algorithms are
/// registered — add a variant here to add a scheme.
///
/// Supported schemes (strict PQ / symmetric policy — standalone `ed25519` retired):
/// - `hybrid-ed25519-mldsa65` (default — BOTH Ed25519 strict + NIST FIPS 204 ML-DSA-65)
/// - `ml-dsa-65` (pure NIST FIPS 204 / CRYSTALS-Dilithium Level 3)
/// - `hmac-sha3-256` (symmetric keyed MAC fallback — no public-key assumption)
pub fn scheme_for(alg_id: &str) -> Option<Box<dyn SignatureScheme>> {
    match alg_id {
        "ml-dsa-65" => Some(Box::new(MlDsa65Scheme)),
        "hybrid-ed25519-mldsa65" => Some(Box::new(HybridEd25519MlDsa65Scheme)),
        "hmac-sha3-256" => Some(Box::new(HmacSha3_256Scheme)),
        _ => None,
    }
}

/// Verify raw canonical bytes under `alg` against `pubkey` and `sig`, returning
/// an explicit error on failure. Rejects standalone `ed25519` fail-closed.
pub fn verify_raw_signature(
    alg: &str,
    pubkey: &[u8],
    msg: &[u8],
    sig: &[u8],
) -> Result<(), String> {
    if alg == crate::pq_crypto::ALG_ED25519 {
        return Err(ERR_STANDALONE_ED25519_RETIRED.to_string());
    }
    if alg.is_empty() {
        return Err("missing receipt algorithm".to_string());
    }
    let scheme = scheme_for(alg)
        .ok_or_else(|| format!("unsupported receipt algorithm '{}'", alg))?;
    if scheme.verify(pubkey, msg, sig) {
        Ok(())
    } else {
        Err(format!("invalid {} signature", alg))
    }
}

/// Resolve the configured scheme for newly generated node signers.
/// Overridable via `GNODE_RECEIPT_ALG` (`hybrid-ed25519-mldsa65` [default],
/// `ml-dsa-65`, `hmac-sha3-256`). Explicitly refuses `ed25519` or unknown values.
pub fn default_scheme() -> Result<Box<dyn SignatureScheme>, String> {
    match std::env::var("GNODE_RECEIPT_ALG") {
        Ok(raw) => {
            let alg = raw.trim();
            if alg.is_empty() {
                return Ok(Box::new(HybridEd25519MlDsa65Scheme));
            }
            if alg == crate::pq_crypto::ALG_ED25519 {
                return Err(format!(
                    "GNODE_RECEIPT_ALG=ed25519 refused: {}",
                    ERR_STANDALONE_ED25519_RETIRED
                ));
            }
            scheme_for(alg).ok_or_else(|| {
                format!(
                    "unsupported GNODE_RECEIPT_ALG='{}'; allowed: hybrid-ed25519-mldsa65, ml-dsa-65, hmac-sha3-256",
                    alg
                )
            })
        }
        Err(_) => Ok(Box::new(HybridEd25519MlDsa65Scheme)),
    }
}

/// NIST FIPS 204 ML-DSA-65 (CRYSTALS-Dilithium Level 3) post-quantum signature adapter.
pub struct MlDsa65Scheme;

impl SignatureScheme for MlDsa65Scheme {
    fn alg_id(&self) -> &'static str { crate::pq_crypto::ALG_MLDSA65 }

    fn generate(&self) -> (Vec<u8>, Vec<u8>) {
        let (seed, pk) = crate::pq_crypto::mldsa65_generate();
        (seed.to_vec(), pk)
    }

    fn public_from_private(&self, private_bytes: &[u8]) -> Result<Vec<u8>, String> {
        let seed: [u8; 32] = private_bytes
            .try_into()
            .map_err(|_| "ml-dsa-65 private seed must be 32 bytes".to_string())?;
        Ok(crate::pq_crypto::mldsa65_public_from_seed(&seed))
    }

    fn sign(&self, private_bytes: &[u8], msg: &[u8]) -> Result<Vec<u8>, String> {
        let seed: [u8; 32] = private_bytes
            .try_into()
            .map_err(|_| "ml-dsa-65 private seed must be 32 bytes".to_string())?;
        crate::pq_crypto::mldsa65_sign(&seed, msg)
    }

    fn verify(&self, public_bytes: &[u8], msg: &[u8], sig: &[u8]) -> bool {
        crate::pq_crypto::mldsa65_verify(public_bytes, msg, sig)
    }
}

/// Composite Hybrid Ed25519 + ML-DSA-65 adapter (BOTH must verify).
pub struct HybridEd25519MlDsa65Scheme;

impl SignatureScheme for HybridEd25519MlDsa65Scheme {
    fn alg_id(&self) -> &'static str { crate::pq_crypto::ALG_HYBRID_ED25519_MLDSA65 }

    fn generate(&self) -> (Vec<u8>, Vec<u8>) {
        let (seed, pk) = crate::pq_crypto::hybrid_generate();
        (seed.to_vec(), pk)
    }

    fn public_from_private(&self, private_bytes: &[u8]) -> Result<Vec<u8>, String> {
        let seed: [u8; 64] = private_bytes
            .try_into()
            .map_err(|_| "hybrid-ed25519-mldsa65 private seed must be 64 bytes".to_string())?;
        Ok(crate::pq_crypto::hybrid_public_from_seed(&seed))
    }

    fn sign(&self, private_bytes: &[u8], msg: &[u8]) -> Result<Vec<u8>, String> {
        let seed: [u8; 64] = private_bytes
            .try_into()
            .map_err(|_| "hybrid-ed25519-mldsa65 private seed must be 64 bytes".to_string())?;
        crate::pq_crypto::hybrid_sign(&seed, msg)
    }

    fn verify(&self, public_bytes: &[u8], msg: &[u8], sig: &[u8]) -> bool {
        crate::pq_crypto::hybrid_verify(public_bytes, msg, sig)
    }
}

/// Pure symmetric HMAC-SHA3-256 fallback (immune even to a hypothetical public-key collapse).
/// Note: For symmetric MAC verification, `public_bytes` passed to `verify` is the shared 32-byte key.
pub struct HmacSha3_256Scheme;

impl SignatureScheme for HmacSha3_256Scheme {
    fn alg_id(&self) -> &'static str { crate::pq_crypto::ALG_HMAC_SHA3_256 }

    fn generate(&self) -> (Vec<u8>, Vec<u8>) {
        use rand::RngCore;
        let mut key = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut key);
        // Never publish the symmetric secret as a "public key"; expose its SHA3-256 key-id hash.
        let mut h = sha3::Sha3_256::new();
        use sha3::Digest as _;
        h.update(b"gnode-hmac-keyid-v1|");
        h.update(key);
        (key.to_vec(), h.finalize().to_vec())
    }

    fn public_from_private(&self, private_bytes: &[u8]) -> Result<Vec<u8>, String> {
        if private_bytes.len() < 32 {
            return Err("hmac-sha3-256 key must be at least 32 bytes".to_string());
        }
        use sha3::Digest as _;
        let mut h = sha3::Sha3_256::new();
        h.update(b"gnode-hmac-keyid-v1|");
        h.update(private_bytes);
        Ok(h.finalize().to_vec())
    }

    fn sign(&self, private_bytes: &[u8], msg: &[u8]) -> Result<Vec<u8>, String> {
        if private_bytes.len() < 32 {
            return Err("hmac-sha3-256 key must be at least 32 bytes".to_string());
        }
        Ok(crate::pq_crypto::hmac_sha3_256(private_bytes, msg).to_vec())
    }

    fn verify(&self, shared_key_bytes: &[u8], msg: &[u8], sig: &[u8]) -> bool {
        crate::pq_crypto::hmac_sha3_256_verify(shared_key_bytes, msg, sig)
    }
}

/// A node's signing identity: an algorithm + its private key material. The
/// private key never leaves the node — the master/topology only ever holds the
/// published public key.
pub struct NodeSigner {
    scheme: Box<dyn SignatureScheme>,
    private_bytes: Vec<u8>,
    public_bytes: Vec<u8>,
}

impl NodeSigner {
    /// Construct a deterministic `hybrid-ed25519-mldsa65` signer from a 64-byte seed
    /// (`ed25519_seed[32] || mldsa65_seed[32]`).
    pub fn from_hybrid_seed(seed: [u8; 64]) -> Self {
        let public_bytes = crate::pq_crypto::hybrid_public_from_seed(&seed);
        Self {
            scheme: Box::new(HybridEd25519MlDsa65Scheme),
            private_bytes: seed.to_vec(),
            public_bytes,
        }
    }

    pub fn alg_id(&self) -> &'static str { self.scheme.alg_id() }
    pub fn public_bytes(&self) -> &[u8] { &self.public_bytes }
    pub fn public_hex(&self) -> String { hex(&self.public_bytes) }
    pub fn registry_value(&self) -> String {
        format!("{}:{}", self.alg_id(), self.public_hex())
    }
    pub fn sign(&self, msg: &[u8]) -> Result<Vec<u8>, String> {
        self.scheme.sign(&self.private_bytes, msg)
    }
    /// Short fingerprint of the public key (first 8 bytes of its sha256, hex) —
    /// the `signer` value verifiers resolve to the published pubkey.
    pub fn signer_id(&self) -> String {
        let mut h = Sha256::new();
        h.update(&self.public_bytes);
        hex(&h.finalize()[..8])
    }
}

/// Atomically write a receipt signing keyfile with mode `0600` (write temp file
/// in the same directory, fsync, rename).
pub fn write_keyfile_atomic(path: &Path, alg_id: &str, private_bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;

    if let Some(dir) = path.parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir)?;
        }
    }

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let base = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("receipt_signing.key");
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp_path = parent.join(format!(".{}.tmp.{}.{}", base, std::process::id(), nanos));

    let payload = format!("{}:{}\n", alg_id, hex(private_bytes));

    let write_res = (|| -> io::Result<()> {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp_path)?;
        f.write_all(payload.as_bytes())?;
        f.sync_all()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))?;
        }
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_res
}

/// Load an existing receipt signing keyfile from disk. If the file contains a
/// legacy `ed25519:<64-hex>` key, automatically upgrade it to
/// `hybrid-ed25519-mldsa65:<128-hex>` (preserving the Ed25519 seed in `[..32]`)
/// via an atomic `0600` rewrite and log an INFO upgrade line.
pub fn load_existing_signer(path: &Path) -> io::Result<NodeSigner> {
    let contents = std::fs::read_to_string(path)?;
    let line = contents.trim();
    if let Some((alg, hexkey)) = line.split_once(':') {
        if alg == crate::pq_crypto::ALG_ED25519 {
            let raw = unhex(hexkey).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("corrupt legacy ed25519 signing key hex at {}", path.display()),
                )
            })?;
            let ed_seed: [u8; 32] = raw.try_into().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("legacy ed25519 signing key at {} must be 32 bytes (64 hex)", path.display()),
                )
            })?;
            let hybrid_seed =
                crate::pq_crypto::hybrid_seed_from_ed25519(&ed_seed, b"gnode-receipt-mldsa65");
            let signer = NodeSigner::from_hybrid_seed(hybrid_seed);
            write_keyfile_atomic(path, signer.alg_id(), &hybrid_seed)?;
            log::info!(
                "Auto-upgraded legacy ed25519 receipt signing key at {} to {} (signer_id={})",
                path.display(),
                signer.alg_id(),
                signer.signer_id()
            );
            return Ok(signer);
        }

        if let (Some(scheme), Some(priv_bytes)) = (scheme_for(alg), unhex(hexkey)) {
            let public_bytes = scheme
                .public_from_private(&priv_bytes)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            return Ok(NodeSigner {
                scheme,
                private_bytes: priv_bytes,
                public_bytes,
            });
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("unrecognised or corrupt signing key at {}", path.display()),
    ))
}

/// Generate a fresh `hybrid-ed25519-mldsa65` receipt signing key and atomically
/// persist it `0600` to `path`. Used by `gnode-daemon receipt-keygen`.
pub fn generate_hybrid_signer_file(path: &Path) -> io::Result<NodeSigner> {
    let scheme: Box<dyn SignatureScheme> = Box::new(HybridEd25519MlDsa65Scheme);
    let (private_bytes, public_bytes) = scheme.generate();
    write_keyfile_atomic(path, scheme.alg_id(), &private_bytes)?;
    Ok(NodeSigner {
        scheme,
        private_bytes,
        public_bytes,
    })
}

/// Load this node's signer from disk, generating and persisting a keypair on
/// first use. The private key is written atomically `0600`; only the node holds it.
///
/// File format: one line `<alg>:<private_hex>`.
/// - Refuses `GNODE_RECEIPT_ALG=ed25519` loudly with an error.
/// - Auto-upgrades any legacy `ed25519:<64-hex>` keyfile on disk to
///   `hybrid-ed25519-mldsa65:<128-hex>` (preserving the Ed25519 seed in `[..32]`).
pub fn load_or_generate_signer(path: &Path) -> io::Result<NodeSigner> {
    // Validate GNODE_RECEIPT_ALG upfront so misconfiguration (e.g. `ed25519`)
    // fails loudly even if a keyfile already exists.
    let scheme = default_scheme().map_err(|e| {
        log::error!("{}", e);
        io::Error::new(io::ErrorKind::InvalidInput, e)
    })?;

    match load_existing_signer(path) {
        Ok(signer) => Ok(signer),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let (private_bytes, public_bytes) = scheme.generate();
            write_keyfile_atomic(path, scheme.alg_id(), &private_bytes)?;
            Ok(NodeSigner {
                scheme,
                private_bytes,
                public_bytes,
            })
        }
        Err(e) => Err(e),
    }
}

/// Default path for this node's receipt signing key. The daemon's own
/// component dir is gnode-owned (writable by the daemon), unlike the credential
/// dir (root:geodineum-creds, not gnode-writable). Overridable via
/// `GNODE_RECEIPT_KEY_FILE`.
pub fn default_signer_path() -> std::path::PathBuf {
    if let Ok(p) = std::env::var("GNODE_RECEIPT_KEY_FILE") {
        return std::path::PathBuf::from(p);
    }
    std::path::PathBuf::from("/etc/geodineum/components/gnode-daemon/receipt_signing.key")
}

/// The shared registry of node receipt pubkeys. Placed in the topology
/// namespace's gnode bus — a PUBLIC key, safe in the commons, resolvable by any
/// verifier (gFlow, dashboard). Field = signer_id (the fingerprint a
/// receipt carries); value = `<alg>:<pubkey_hex>`.
pub fn pubkey_registry_key(topology_ns: &str) -> String {
    format!("{{{}}}:gnode:receipt_pubkeys", topology_ns)
}

/// Publish this node's receipt public key so verifiers can resolve its
/// `signer_id`. Additive and idempotent — republishing the same key is a no-op.
pub fn publish_pubkey(
    conn: &mut Connection,
    signer: &NodeSigner,
    topology_ns: &str,
) -> redis::RedisResult<()> {
    let registry = pubkey_registry_key(topology_ns);
    let value = format!("{}:{}", signer.alg_id(), hex(signer.public_bytes()));
    let _: i64 = redis::cmd("HSET")
        .arg(&registry)
        .arg(signer.signer_id())
        .arg(&value)
        .query(conn)?;
    Ok(())
}

/// Verifier helper: resolve a receipt's `signer` id to `(alg, pubkey_bytes)`.
/// A receipt then verifies via `receipt.verify(&pubkey)` after checking its
/// `alg` matches. Returns None if the signer is unknown or the entry malformed.
pub fn resolve_pubkey(
    conn: &mut Connection,
    topology_ns: &str,
    signer_id: &str,
) -> Option<(String, Vec<u8>)> {
    let registry = pubkey_registry_key(topology_ns);
    let v: Option<String> = redis::cmd("HGET")
        .arg(&registry)
        .arg(signer_id)
        .query(conn)
        .ok()?;
    let v = v?;
    let (alg, hexkey) = v.split_once(':')?;
    Some((alg.to_string(), unhex(hexkey)?))
}

/// Lowercase hex encode.
pub fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes { s.push_str(&format!("{:02x}", b)); }
    s
}

/// Decode lowercase/uppercase hex; None on any non-hex or odd length.
pub fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) { return None; }
    (0..s.len()).step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}

/// The receipt stream key for a site + environment. Hash-tagged, and placed
/// under `{site}:gnode:*` so the existing per-site dashboard ACL grants read
/// access (the property COMMS relies on today for its status hash).
pub fn receipt_stream_key(site: &str, environment: &str) -> String {
    format!("{{{}}}:gnode:receipts:{}", site, environment)
}

/// Hex sha256 of a body — the content-anomaly signal.
pub fn body_hash(body: &str) -> String {
    let mut h = Sha256::new();
    h.update(body.as_bytes());
    let digest = h.finalize();
    let mut out = String::with_capacity(64);
    for b in digest.iter() {
        out.push_str(&format!("{:02x}", b));
    }
    out
}

/// Emit a receipt to the site's receipt stream, then trim by age (MINID).
///
/// Additive and non-destructive: this does not touch the reply key or the
/// command stream. Trim uses MINID (by age), never MAXLEN (by count) — the
/// resource is bytes over weeks, not a message count.
pub fn emit_receipt(
    conn: &mut Connection,
    receipt: &Receipt,
    environment: &str,
    now_ms: u64,
) -> redis::RedisResult<String> {
    let key = receipt_stream_key(&receipt.site, environment);
    let fields = receipt.to_fields();

    let id: String = {
        let mut cmd = redis::cmd("XADD");
        cmd.arg(&key).arg("*");
        for (k, v) in &fields {
            cmd.arg(k).arg(v);
        }
        cmd.query(conn)?
    };

    let mark = match cached_mark(&key, now_ms) {
        Some(m) => m,
        None => {
            let m = store_mark_sync(conn, &key);
            remember_mark(&key, now_ms, m)
        }
    };
    let (ms, seq) = trim_cutoff(now_ms, mark);
    let _: redis::RedisResult<i64> = redis::cmd("XTRIM")
        .arg(&key)
        .arg("MINID")
        .arg("~")
        .arg(format!("{ms}-{seq}"))
        .query(conn);

    Ok(id)
}

/// Async twin of [`emit_receipt`] for the Concurrent lane's multiplexed connection.
pub async fn emit_receipt_async(
    conn: &mut redis::aio::MultiplexedConnection,
    receipt: &Receipt,
    environment: &str,
    now_ms: u64,
) -> redis::RedisResult<String> {
    let key = receipt_stream_key(&receipt.site, environment);
    let fields = receipt.to_fields();

    let id: String = {
        let mut cmd = redis::cmd("XADD");
        cmd.arg(&key).arg("*");
        for (k, v) in &fields {
            cmd.arg(k).arg(v);
        }
        cmd.query_async(conn).await?
    };

    let mark = match cached_mark(&key, now_ms) {
        Some(m) => m,
        None => {
            let m = store_mark_async(conn, &key).await;
            remember_mark(&key, now_ms, m)
        }
    };
    let (ms, seq) = trim_cutoff(now_ms, mark);
    let _: redis::RedisResult<i64> = redis::cmd("XTRIM")
        .arg(&key)
        .arg("MINID")
        .arg("~")
        .arg(format!("{ms}-{seq}"))
        .query_async(conn)
        .await;

    Ok(id)
}

/// A stream entry id as (ms, seq); one that does not parse reads as 0-0, which trims nothing.
fn parse_stream_id(id: &str) -> (u64, u64) {
    let mut it = id.splitn(2, '-');
    let ms = it.next().and_then(|v| v.parse().ok());
    let seq = it.next().map(|v| v.parse().ok()).unwrap_or(Some(0));
    match (ms, seq) {
        (Some(ms), Some(seq)) => (ms, seq),
        _ => (0, 0),
    }
}

/// Where a receipt stream is trimmed (XTRIM MINID). `store`: the first id STORE has not yet
/// written, over all its groups on the stream, or None when it has no group there. What STORE
/// has written goes once it is RECEIPT_HOT_MS old; nothing stays past RECEIPT_RETENTION_MS.
pub fn trim_cutoff(now_ms: u64, store: Option<(u64, u64)>) -> (u64, u64) {
    let ceiling = (now_ms.saturating_sub(RECEIPT_RETENTION_MS), 0);
    match store {
        None => ceiling,
        Some(written) => written.min((now_ms.saturating_sub(RECEIPT_HOT_MS), 0)).max(ceiling),
    }
}

fn bulk(v: &redis::Value) -> Option<String> {
    match v {
        redis::Value::BulkString(b) => Some(String::from_utf8_lossy(b).into_owned()),
        redis::Value::SimpleString(s) => Some(s.clone()),
        _ => None,
    }
}

/// From an XINFO GROUPS reply, per STORE group: its name, pending count and last delivered id.
fn store_groups(reply: &[redis::Value]) -> Vec<(String, i64, (u64, u64))> {
    let mut out = Vec::new();
    for g in reply {
        let redis::Value::Array(kv) = g else { continue };
        let (mut name, mut pending, mut last) = (None, None, None);
        for pair in kv.chunks(2) {
            let [k, v] = pair else { continue };
            match bulk(k).as_deref() {
                Some("name") => name = bulk(v),
                Some("pending") => pending = if let redis::Value::Int(n) = v { Some(*n) } else { None },
                Some("last-delivered-id") => last = bulk(v).map(|s| parse_stream_id(&s)),
                _ => {}
            }
        }
        if let (Some(name), Some(pending), Some(last)) = (name, pending, last) {
            if name.starts_with(STORE_GROUP_PREFIX) {
                out.push((name, pending, last));
            }
        }
    }
    out
}

/// The oldest pending id from an XPENDING summary reply ([count, smallest, greatest, consumers]).
fn oldest_pending(reply: &redis::Value) -> Option<(u64, u64)> {
    let redis::Value::Array(items) = reply else { return None };
    items.get(1).and_then(bulk).map(|s| parse_stream_id(&s))
}

/// The first id not written yet, over STORE's groups: a group's oldest pending entry, or else its
/// last delivered one (written, kept to be safe). Some(None): STORE has no group on the stream.
/// None: the groups could not be read, so nothing is known.
pub fn store_mark_sync(conn: &mut Connection, key: &str) -> Option<Option<(u64, u64)>> {
    let reply: Vec<redis::Value> = redis::cmd("XINFO").arg("GROUPS").arg(key).query(conn).ok()?;
    let mut mark: Option<(u64, u64)> = None;
    for (name, pending, last) in store_groups(&reply) {
        let at = if pending > 0 {
            let p: redis::Value = redis::cmd("XPENDING").arg(key).arg(&name).query(conn).ok()?;
            oldest_pending(&p)?
        } else {
            last
        };
        mark = Some(mark.map_or(at, |m| m.min(at)));
    }
    Some(mark)
}

async fn store_mark_async(conn: &mut redis::aio::MultiplexedConnection, key: &str) -> Option<Option<(u64, u64)>> {
    let reply: Vec<redis::Value> = redis::cmd("XINFO").arg("GROUPS").arg(key).query_async(conn).await.ok()?;
    let mut mark: Option<(u64, u64)> = None;
    for (name, pending, last) in store_groups(&reply) {
        let at = if pending > 0 {
            let p: redis::Value = redis::cmd("XPENDING").arg(key).arg(&name).query_async(conn).await.ok()?;
            oldest_pending(&p)?
        } else {
            last
        };
        mark = Some(mark.map_or(at, |m| m.min(at)));
    }
    Some(mark)
}

/// Per stream: when STORE's groups were asked, what they answered, and when a missing STORE was last said.
type MarkCache = std::collections::HashMap<String, (u64, Option<(u64, u64)>, u64)>;

fn mark_cache() -> &'static std::sync::Mutex<MarkCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<MarkCache>> = std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(MarkCache::new()))
}

fn cached_mark(key: &str, now_ms: u64) -> Option<Option<(u64, u64)>> {
    let cache = mark_cache().lock().ok()?;
    cache.get(key).filter(|(at, _, _)| now_ms.saturating_sub(*at) < STORE_MARK_TTL_MS).map(|(_, m, _)| *m)
}

fn remember_mark(key: &str, now_ms: u64, asked: Option<Option<(u64, u64)>>) -> Option<(u64, u64)> {
    let mark = asked.flatten();
    if let Ok(mut cache) = mark_cache().lock() {
        let said = cache.get(key).map(|(_, _, s)| *s).unwrap_or(0);
        let say = asked == Some(None) && now_ms.saturating_sub(said) >= 24 * 60 * 60 * 1000;
        if say {
            log::warn!("{key}: no STORE group has these receipts; they stay here {} days and are not kept beyond", RECEIPT_RETENTION_MS / 86_400_000);
        }
        cache.insert(key.to_string(), (now_ms, mark, if say { now_ms } else { said }));
    }
    mark
}

// ───────────────────────────── emission context ─────────────────────────────

/// The daemon-wide emission identity: this node's signer plus the identity and
/// default environment receipts carry. Set once at startup, read by every
/// response path (the Concurrent lane's spawned tasks included, hence the static).
pub struct ReceiptContext {
    pub signer: NodeSigner,
    pub node_id: String,
    /// Fallback environment when one cannot be parsed from a stream key.
    pub environment: String,
}

static RECEIPT_CONTEXT: std::sync::OnceLock<ReceiptContext> = std::sync::OnceLock::new();

/// Install the emission context. Idempotent; the first caller wins.
pub fn init_receipt_context(signer: NodeSigner, node_id: String, environment: String) {
    let _ = RECEIPT_CONTEXT.set(ReceiptContext { signer, node_id, environment });
}

/// The emission context, if the daemon initialized one. None ⇒ no receipts
/// (single-shot tools, tests, or a node whose signer failed to load).
pub fn receipt_context() -> Option<&'static ReceiptContext> {
    RECEIPT_CONTEXT.get()
}

/// The environment segment of a unified command stream key
/// (`{site}:gnode:unified:{env}`); None for any other shape.
pub fn env_from_stream_key(stream_key: &str) -> Option<&str> {
    stream_key
        .rsplit_once(":unified:")
        .map(|(_, env)| env)
        .filter(|e| !e.is_empty())
}

/// Build and SIGN a response receipt from the emission context. Returns None —
/// emit nothing — when no context is installed or signing fails: an unsigned
/// receipt never enters the shared stream. `response_status` is the reply's
/// wire status (`ok`, `refused`, and `relayed` pass through; anything else
/// records as `failed`).
#[allow(clippy::too_many_arguments)]
pub fn signed_response_receipt(
    correlation_id: &str,
    command: &str,
    response_status: &str,
    error: Option<String>,
    site: &str,
    body_ref: &str,
    body_json: &str,
    now_ms: u64,
) -> Option<Receipt> {
    signed_response_receipt_with_routing(
        correlation_id,
        command,
        response_status,
        error,
        site,
        body_ref,
        body_json,
        now_ms,
        None,
        None,
    )
}

/// Build and SIGN a response/routing receipt from the emission context,
/// attaching optional `placement` and monotonic `:rr:<service>` `rr_counter`
/// operational fields. Signs using the node's strict Hybrid PQ signer
/// (`hybrid-ed25519-mldsa65` by default; standalone `ed25519` refused).
#[allow(clippy::too_many_arguments)]
pub fn signed_response_receipt_with_routing(
    correlation_id: &str,
    command: &str,
    response_status: &str,
    error: Option<String>,
    site: &str,
    body_ref: &str,
    body_json: &str,
    now_ms: u64,
    placement: Option<String>,
    rr_counter: Option<u64>,
) -> Option<Receipt> {
    let ctx = receipt_context()?;
    let status = match response_status {
        "ok" => "ok",
        "refused" => "refused",
        "relayed" => "relayed",
        _ => "failed",
    };
    let mut receipt = Receipt::for_response(
        correlation_id,
        command,
        status,
        error,
        site,
        ctx.node_id.as_str(),
        now_ms,
        body_ref,
        body_json,
    );
    receipt.placement = placement.filter(|p| !p.is_empty());
    receipt.rr_counter = rr_counter;
    if let Err(e) = receipt.sign(&ctx.signer) {
        log::warn!("receipt signing failed for {} — receipt suppressed: {}", correlation_id, e);
        return None;
    }
    Some(receipt)
}

/// One-time emission proof: the first receipt a daemon process emits is logged
/// at info so live wiring is verifiable from the journal alone (per-request
/// logging stays off).
pub fn log_first_emission(stream_key: &str, entry_id: &str) {
    static FIRST: std::sync::Once = std::sync::Once::new();
    FIRST.call_once(|| {
        log::info!("First receipt emitted to {} (id {})", stream_key, entry_id);
    });
}

/// Milliseconds since the epoch.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    const DAY: u64 = 86_400_000;

    #[test]
    fn trim_keeps_what_store_has_not_written_and_drops_the_rest_after_three_days() {
        let now = 100 * DAY;
        // STORE written up to just now: three days stay.
        assert_eq!(trim_cutoff(now, Some((now - 1000, 0))), (now - 3 * DAY, 0));
        // STORE five days behind: everything it lacks stays.
        assert_eq!(trim_cutoff(now, Some((now - 5 * DAY, 7))), (now - 5 * DAY, 7));
        // STORE forty days behind, or absent: the 30-day ceiling, as before.
        assert_eq!(trim_cutoff(now, Some((now - 40 * DAY, 0))), (now - 30 * DAY, 0));
        assert_eq!(trim_cutoff(now, None), (now - 30 * DAY, 0));
        // A group created but never read (0-0) holds everything up to the ceiling.
        assert_eq!(trim_cutoff(now, Some((0, 0))), (now - 30 * DAY, 0));
    }

    #[test]
    fn stream_ids_parse_and_a_bad_one_trims_nothing() {
        assert_eq!(parse_stream_id("1798351408000-3"), (1798351408000, 3));
        assert_eq!(parse_stream_id("1798351408000"), (1798351408000, 0));
        assert_eq!(parse_stream_id("x-1"), (0, 0));
        assert_eq!(parse_stream_id("5-y"), (0, 0));
    }

    #[test]
    fn only_store_groups_count_and_their_marks_are_read() {
        use redis::Value::{Array, BulkString, Int};
        let b = |s: &str| BulkString(s.as_bytes().to_vec());
        let reply = vec![
            Array(vec![b("name"), b("geodineum-store:pg"), b("consumers"), Int(1), b("pending"), Int(0), b("last-delivered-id"), b("500-2")]),
            Array(vec![b("name"), b("observer"), b("consumers"), Int(1), b("pending"), Int(0), b("last-delivered-id"), b("1-0")]),
            Array(vec![b("name"), b("geodineum-store:sq"), b("consumers"), Int(1), b("pending"), Int(3), b("last-delivered-id"), b("900-0")]),
        ];
        let g = store_groups(&reply);
        assert_eq!(g, vec![("geodineum-store:pg".to_string(), 0, (500, 2)), ("geodineum-store:sq".to_string(), 3, (900, 0))]);
        assert_eq!(oldest_pending(&Array(vec![Int(3), b("450-1"), b("899-0"), Array(vec![])])), Some((450, 1)));
        assert_eq!(oldest_pending(&Array(vec![Int(0), redis::Value::Nil, redis::Value::Nil, redis::Value::Nil])), None);
    }

    // Serialize tests that read or mutate GNODE_RECEIPT_ALG.
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn test_env_from_stream_key() {
        assert_eq!(
            env_from_stream_key("{nierto_com}:gnode:unified:production"),
            Some("production")
        );
        assert_eq!(env_from_stream_key("{nierto_com}:gnode:unified:"), None);
        assert_eq!(env_from_stream_key("{geodineum}:gnode:broadcast"), None);
    }

    #[test]
    fn test_stream_key_hash_tagged_under_gnode() {
        assert_eq!(
            receipt_stream_key("nierto_com", "production"),
            "{nierto_com}:gnode:receipts:production"
        );
    }

    #[test]
    fn test_body_hash_is_deterministic_sha256() {
        // sha256("") known vector
        assert_eq!(
            body_hash(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(body_hash("abc"), body_hash("abc"));
        assert_ne!(body_hash("abc"), body_hash("abd"));
    }

    #[test]
    fn test_for_response_populates_core_and_hashes_body() {
        let r = Receipt::for_response(
            "req-1", "get_node_info", "ok", None,
            "nierto_com", "master", 1_700_000_000_000,
            "{nierto_com}:res:req-1", "{\"result\":42}",
        );
        assert_eq!(r.correlation_id, "req-1");
        assert_eq!(r.status, "ok");
        assert_eq!(r.v, RECEIPT_SCHEMA_VERSION);
        assert!(r.sig.is_empty(), "unsigned in v1");
        assert_eq!(r.body_hash, body_hash("{\"result\":42}"));
    }

    #[test]
    fn test_signature_is_pinned_for_cross_language_verifiers() {
        // Pinned against tests/receipt-vectors.json — the SHARED fixture, not a
        // literal private to this file. Byte-identical copies live in gNode and
        // gNode-ClientRS (and downstream verifiers) so independent implementations
        // never drift silently.
        //
        // Both RFC 8032 Ed25519 and NIST FIPS 204 ML-DSA-65 (hedged=false /
        // sign_deterministic with empty context b"") are 100% deterministic:
        // a fixed 64-byte seed (07*32 || 08*32) over fixed canonical bytes has
        // exactly one bit-identical public key (3968 hex) and signature (6746 hex).
        let raw = include_str!("../../tests/receipt-vectors.json");
        let v: serde_json::Value = serde_json::from_str(raw).expect("valid receipt-vectors.json");

        let hyb = &v["hybrid_ed25519_mldsa65"];
        let seed_hex = hyb["signer_key"]["seed_hex"].as_str().expect("seed_hex");
        let expected_pub_hex = hyb["signer_key"]["public_hex"].as_str().expect("public_hex");
        let expected_signer_id = hyb["signer_key"]["signer_id"].as_str().expect("signer_id");
        let expected_canonical = hyb["canonical_bytes_utf8"].as_str().expect("canonical_bytes_utf8");
        let expected_sig_hex = hyb["signature_hex"].as_str().expect("signature_hex");

        assert_eq!(seed_hex.len(), 128, "hybrid seed must be 64 bytes (128 hex)");
        assert_eq!(expected_pub_hex.len(), 3968, "hybrid pubkey must be 1984 bytes (3968 hex)");
        assert_eq!(expected_signer_id.len(), 16, "signer_id must be 8 bytes (16 hex)");
        assert_eq!(expected_sig_hex.len(), 6746, "hybrid sig must be 3373 bytes (6746 hex)");

        let seed_bytes: [u8; 64] = unhex(seed_hex)
            .expect("valid seed hex")
            .try_into()
            .expect("64-byte hybrid seed");
        let signer = NodeSigner::from_hybrid_seed(seed_bytes);

        let mut r = Receipt::for_response(
            "req-1", "cmd", "ok", None, "site", "node", 42, "ref", "body",
        );
        r.sign(&signer).unwrap();

        assert_eq!(r.alg, "hybrid-ed25519-mldsa65");
        assert_eq!(signer.public_hex(), expected_pub_hex, "hybrid public key derivation drifted");
        assert_eq!(r.signer, expected_signer_id, "signer fingerprint drifted");
        assert_eq!(
            String::from_utf8(r.canonical_bytes()).unwrap(),
            expected_canonical,
            "canonical bytes drifted from shared vectors"
        );
        assert_eq!(r.sig, expected_sig_hex, "hybrid signature drifted from shared vectors");
        assert!(r.verify(signer.public_bytes()), "golden hybrid receipt must verify");
        assert!(r.verify_strict(signer.public_bytes()).is_ok());

        // Flip 1 bit in Ed25519 half (first 64 bytes of signature) -> MUST fail
        let mut sig_bytes = unhex(&r.sig).unwrap();
        sig_bytes[0] ^= 0x01;
        let mut bad_ed = r.clone();
        bad_ed.sig = hex(&sig_bytes);
        assert!(!bad_ed.verify(signer.public_bytes()), "Ed25519 bit-flip must fail verification");

        // Flip 1 bit in ML-DSA-65 half (bytes 64..3373 of signature) -> MUST fail
        let mut sig_bytes = unhex(&r.sig).unwrap();
        sig_bytes[crate::pq_crypto::ED25519_SIG_LEN + 7] ^= 0x80;
        let mut bad_pq = r.clone();
        bad_pq.sig = hex(&sig_bytes);
        assert!(!bad_pq.verify(signer.public_bytes()), "ML-DSA-65 bit-flip must fail verification");

        // Standalone ed25519 test case in vectors MUST be rejected fail-closed
        let rej = &v["rejected_standalone_ed25519"];
        let rej_pk = unhex(rej["signer_key"]["public_hex"].as_str().unwrap()).unwrap();
        let mut rej_r = Receipt::for_response(
            "req-1", "cmd", "ok", None, "site", "node", 42, "ref", "body",
        );
        rej_r.alg = rej["alg"].as_str().unwrap().to_string();
        rej_r.sig = rej["signature_hex"].as_str().unwrap().to_string();
        rej_r.signer = rej["signer_key"]["signer_id"].as_str().unwrap().to_string();
        assert!(!rej_r.verify(&rej_pk), "standalone ed25519 receipt must be rejected");
        let err = rej_r.verify_strict(&rej_pk).unwrap_err();
        assert_eq!(err, rej["expected_error"].as_str().unwrap());
    }

    #[test]
    fn test_canonical_bytes_are_pinned() {
        let mut r = Receipt::for_response(
            "req-1", "cmd", "ok", None, "site", "node", 42, "ref", "body",
        );
        r.alg = "hybrid-ed25519-mldsa65".to_string();
        assert_eq!(
            String::from_utf8(r.canonical_bytes()).unwrap(),
            "v=1\n\
             alg=hybrid-ed25519-mldsa65\n\
             cid=req-1\n\
             cmd=cmd\n\
             st=ok\n\
             e=\n\
             ss=site\n\
             sn=node\n\
             ts=42\n\
             bref=ref\n\
             bh=230d8358dc8e8890b4c58deeb62912ee2f20357ae92a5cc861b98e68fe31acb5\n\
             pid=\n\
             fid=\n"
        );

        // Absent optionals sign as the EMPTY STRING, not as an omitted line.
        r.error = Some("boom".to_string());
        r.parent_id = Some("p1".to_string());
        r.flow_id = Some("f1".to_string());
        let signed = String::from_utf8(r.canonical_bytes()).unwrap();
        assert!(signed.contains("e=boom\n"));
        assert!(signed.contains("pid=p1\n"));
        assert!(signed.contains("fid=f1\n"));
    }

    #[test]
    fn test_to_fields_omits_empty_optionals() {
        let r = Receipt::for_response(
            "req-1", "cmd", "ok", None, "s", "n", 1, "ref", "body",
        );
        let fields = r.to_fields();
        let keys: Vec<&str> = fields.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>();
        assert!(keys.contains(&"cid"));
        assert!(keys.contains(&"st"));
        assert!(!keys.contains(&"e"), "no error field when error is None");
        assert!(!keys.contains(&"sig"), "no sig field when unsigned");
    }

    #[test]
    fn test_canonical_bytes_stable_and_excludes_sig() {
        let mut r = Receipt::for_response(
            "req-1", "cmd", "ok", None, "s", "n", 1, "ref", "body",
        );
        let before = r.canonical_bytes();
        r.sig = "deadbeef".to_string();
        r.signer = "key1".to_string();
        assert_eq!(before, r.canonical_bytes());
    }

    #[test]
    fn test_sign_then_verify_roundtrip() {
        let scheme = HybridEd25519MlDsa65Scheme;
        let (priv_b, pub_b) = scheme.generate();
        let signer = NodeSigner {
            scheme: Box::new(HybridEd25519MlDsa65Scheme),
            private_bytes: priv_b,
            public_bytes: pub_b.clone(),
        };
        let mut r = Receipt::for_response(
            "req-1", "get_node_info", "ok", None, "nierto_com", "master",
            1_700_000_000_000, "{nierto_com}:res:req-1", "{\"r\":1}",
        );
        r.sign(&signer).unwrap();
        assert_eq!(r.alg, "hybrid-ed25519-mldsa65");
        assert!(!r.sig.is_empty() && !r.signer.is_empty());
        assert!(r.verify(&pub_b), "valid hybrid signature must verify");
    }

    #[test]
    fn test_verify_fails_on_tamper_and_wrong_key() {
        let scheme = HybridEd25519MlDsa65Scheme;
        let (priv_b, pub_b) = scheme.generate();
        let (_, other_pub) = scheme.generate();
        let signer = NodeSigner {
            scheme: Box::new(HybridEd25519MlDsa65Scheme),
            private_bytes: priv_b,
            public_bytes: pub_b.clone(),
        };
        let mut r = Receipt::for_response(
            "req-1", "cmd", "ok", None, "s", "n", 1, "ref", "body",
        );
        r.sign(&signer).unwrap();
        assert!(r.verify(&pub_b));
        // wrong key
        assert!(!r.verify(&other_pub));
        // tamper the covered content
        let mut tampered = r.clone();
        tampered.status = "failed".to_string();
        assert!(!tampered.verify(&pub_b), "tampering must break verification");
        // downgrade the alg
        let mut downgraded = r.clone();
        downgraded.alg = "bogus".to_string();
        assert!(!downgraded.verify(&pub_b), "unknown alg fails closed");
        // downgrade to standalone ed25519
        let mut ed_downgraded = r.clone();
        ed_downgraded.alg = "ed25519".to_string();
        assert_eq!(
            ed_downgraded.verify_strict(&pub_b).unwrap_err(),
            ERR_STANDALONE_ED25519_RETIRED
        );
    }

    #[test]
    fn test_standalone_ed25519_rejected_fail_closed() {
        assert!(scheme_for("ed25519").is_none());
        let err = verify_raw_signature("ed25519", &[0u8; 32], b"msg", &[0u8; 64]).unwrap_err();
        assert_eq!(err, ERR_STANDALONE_ED25519_RETIRED);
    }

    #[test]
    fn test_gnode_receipt_alg_ed25519_refused_loudly() {
        let _guard = ENV_LOCK.lock().unwrap();
        let prev = std::env::var("GNODE_RECEIPT_ALG").ok();
        std::env::set_var("GNODE_RECEIPT_ALG", "ed25519");
        let err = default_scheme().err().expect("ed25519 must be refused");
        assert!(err.contains("ed25519"), "unexpected error: {}", err);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("receipt_signing.key");
        let load_err = load_or_generate_signer(&path).err().expect("load_or_generate_signer must refuse ed25519");
        assert_eq!(load_err.kind(), io::ErrorKind::InvalidInput);
        assert!(!path.exists(), "must not create a keyfile when GNODE_RECEIPT_ALG=ed25519");

        match prev {
            Some(v) => std::env::set_var("GNODE_RECEIPT_ALG", v),
            None => std::env::remove_var("GNODE_RECEIPT_ALG"),
        }
    }

    #[test]
    fn test_legacy_ed25519_keyfile_auto_upgrades_to_hybrid() {
        let _guard = ENV_LOCK.lock().unwrap();
        let prev = std::env::var("GNODE_RECEIPT_ALG").ok();
        std::env::remove_var("GNODE_RECEIPT_ALG");

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("receipt_signing.key");
        let ed_seed = [0x07u8; 32];
        std::fs::write(&path, format!("ed25519:{}\n", hex(&ed_seed))).unwrap();

        let upgraded = load_or_generate_signer(&path).expect("auto-upgrade must succeed");
        assert_eq!(upgraded.alg_id(), "hybrid-ed25519-mldsa65");

        let expected_seed =
            crate::pq_crypto::hybrid_seed_from_ed25519(&ed_seed, b"gnode-receipt-mldsa65");
        let expected_signer = NodeSigner::from_hybrid_seed(expected_seed);
        assert_eq!(upgraded.public_bytes(), expected_signer.public_bytes());
        assert_eq!(upgraded.signer_id(), expected_signer.signer_id());

        // Check keyfile was atomically rewritten on disk as 0600 hybrid-ed25519-mldsa65:<128-hex>
        let disk = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            disk.trim(),
            format!("hybrid-ed25519-mldsa65:{}", hex(&expected_seed))
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "upgraded keyfile must be 0600");
        }

        // Reloading returns identical signer and signs/verifies cleanly
        let reloaded = load_or_generate_signer(&path).unwrap();
        assert_eq!(reloaded.signer_id(), upgraded.signer_id());
        let mut r = Receipt::for_response("req", "cmd", "ok", None, "s", "n", 1, "ref", "b");
        r.sign(&upgraded).unwrap();
        assert_eq!(r.alg, "hybrid-ed25519-mldsa65");
        assert!(r.verify(reloaded.public_bytes()));

        if let Some(v) = prev {
            std::env::set_var("GNODE_RECEIPT_ALG", v);
        }
    }

    #[test]
    fn test_unsigned_receipt_does_not_verify() {
        let r = Receipt::for_response("req-1", "cmd", "ok", None, "s", "n", 1, "ref", "body");
        assert!(r.alg.is_empty() && r.sig.is_empty());
        assert!(!r.verify(&[0u8; 32]), "an unsigned receipt never verifies");
    }

    #[test]
    fn test_pubkey_registry_key_shape() {
        assert_eq!(
            pubkey_registry_key("geodineum"),
            "{geodineum}:gnode:receipt_pubkeys"
        );
    }

    #[test]
    fn test_signer_id_is_pubkey_fingerprint() {
        let (priv_b, pub_b) = HybridEd25519MlDsa65Scheme.generate();
        let s = NodeSigner {
            scheme: Box::new(HybridEd25519MlDsa65Scheme),
            private_bytes: priv_b,
            public_bytes: pub_b.clone(),
        };
        // 8 bytes → 16 hex chars, and stable for the same key.
        assert_eq!(s.signer_id().len(), 16);
        let s2 = NodeSigner {
            scheme: Box::new(HybridEd25519MlDsa65Scheme),
            private_bytes: s.private_bytes.clone(),
            public_bytes: pub_b,
        };
        assert_eq!(s.signer_id(), s2.signer_id());
    }

    #[test]
    fn test_load_or_generate_roundtrips_from_disk() {
        let _guard = ENV_LOCK.lock().unwrap();
        let prev = std::env::var("GNODE_RECEIPT_ALG").ok();
        std::env::remove_var("GNODE_RECEIPT_ALG");

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("receipt_signing.key");
        let s1 = load_or_generate_signer(&path).unwrap();
        assert_eq!(s1.alg_id(), "hybrid-ed25519-mldsa65");
        let s2 = load_or_generate_signer(&path).unwrap(); // loads, does not regenerate
        assert_eq!(s1.signer_id(), s2.signer_id());
        assert_eq!(s1.public_bytes(), s2.public_bytes());
        let mut r = Receipt::for_response("req", "cmd", "ok", None, "s", "n", 1, "ref", "b");
        r.sign(&s1).unwrap();
        assert!(r.verify(s2.public_bytes()));

        if let Some(v) = prev {
            std::env::set_var("GNODE_RECEIPT_ALG", v);
        }
    }

    #[test]
    fn test_hex_roundtrip() {
        assert_eq!(hex(&[0xde, 0xad, 0xbe, 0xef]), "deadbeef");
        assert_eq!(unhex("deadbeef"), Some(vec![0xde, 0xad, 0xbe, 0xef]));
        assert_eq!(unhex("xyz"), None);
        assert_eq!(unhex("abc"), None); // odd length
    }

    #[test]
    fn test_error_appears_in_fields_and_canonical() {
        let r = Receipt::for_response(
            "req-1", "cmd", "failed", Some("boom".to_string()),
            "s", "n", 1, "ref", "body",
        );
        let f = r.to_fields();
        assert!(f.iter().any(|(k, v)| k == "e" && v == "boom"));
        let canon = String::from_utf8(r.canonical_bytes()).unwrap();
        assert!(canon.contains("e=boom\n"));
    }

    #[test]
    fn test_pq_mldsa65_hybrid_and_hmac_receipt_roundtrips() {
        // 1. Pure ML-DSA-65 (FIPS 204)
        let pq_scheme = MlDsa65Scheme;
        let (priv_b, pub_b) = pq_scheme.generate();
        let signer = NodeSigner {
            scheme: Box::new(MlDsa65Scheme),
            private_bytes: priv_b,
            public_bytes: pub_b.clone(),
        };
        let mut r = Receipt::for_response("req-pq", "geometric_discover", "ok", None, "geodineum", "aesir", 100, "ref", "body");
        r.sign(&signer).unwrap();
        assert_eq!(r.alg, "ml-dsa-65");
        assert!(r.verify(&pub_b));
        let mut tampered = r.clone();
        tampered.command = "evil".to_string();
        assert!(!tampered.verify(&pub_b));

        // 2. Hybrid Ed25519 + ML-DSA-65 (default for new nodes)
        let hyb_scheme = HybridEd25519MlDsa65Scheme;
        let (h_priv, h_pub) = hyb_scheme.generate();
        let h_signer = NodeSigner {
            scheme: Box::new(HybridEd25519MlDsa65Scheme),
            private_bytes: h_priv,
            public_bytes: h_pub.clone(),
        };
        let mut hr = Receipt::for_response("req-hyb", "stratified_discover", "ok", None, "geodineum", "aesir", 101, "ref", "body");
        hr.sign(&h_signer).unwrap();
        assert_eq!(hr.alg, "hybrid-ed25519-mldsa65");
        assert!(hr.verify(&h_pub));

        // 3. Pure symmetric HMAC-SHA3-256 fallback (survives public-key collapse)
        let mac_key = vec![0x99u8; 32];
        let mac_pub = HmacSha3_256Scheme.public_from_private(&mac_key).unwrap();
        let mac_signer = NodeSigner {
            scheme: Box::new(HmacSha3_256Scheme),
            private_bytes: mac_key.clone(),
            public_bytes: mac_pub,
        };
        let mut mr = Receipt::for_response("req-mac", "ping", "ok", None, "geodineum", "aesir", 102, "ref", "body");
        mr.sign(&mac_signer).unwrap();
        assert_eq!(mr.alg, "hmac-sha3-256");
        assert!(mr.verify(&mac_key));
        assert!(!mr.verify(&[0x11u8; 32]));
    }

    #[test]
    fn test_routing_fields_emit_omit_and_preserve_canonical_bytes_and_hybrid_sig() {
        // Without routing metadata: placement and rr_counter are omitted on the wire.
        let mut plain = Receipt::for_response(
            "req-1", "cmd", "ok", None, "site", "node", 42, "ref", "body",
        );
        let plain_fields = plain.to_fields();
        assert!(!plain_fields.iter().any(|(k, _)| k == "placement"));
        assert!(!plain_fields.iter().any(|(k, _)| k == "rr_counter"));

        // With routing metadata: canonical_bytes() and golden vector signature are bit-identical!
        let raw = include_str!("../../tests/receipt-vectors.json");
        let v: serde_json::Value = serde_json::from_str(raw).expect("valid receipt-vectors.json");
        let hyb = &v["hybrid_ed25519_mldsa65"];
        let seed_bytes: [u8; 64] = unhex(hyb["signer_key"]["seed_hex"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let signer = NodeSigner::from_hybrid_seed(seed_bytes);

        let mut with_routing = plain.clone();
        with_routing.placement = Some("gflow@node-alpha".to_string());
        with_routing.rr_counter = Some(7);

        plain.sign(&signer).unwrap();
        with_routing.sign(&signer).unwrap();

        assert_eq!(
            plain.canonical_bytes(),
            with_routing.canonical_bytes(),
            "operational routing fields must never alter v=1 canonical_bytes()"
        );
        assert_eq!(
            with_routing.sig,
            hyb["signature_hex"].as_str().unwrap(),
            "golden hybrid signature must remain bit-identical"
        );
        assert!(with_routing.verify(signer.public_bytes()));

        let rf = with_routing.to_fields();
        assert!(rf.iter().any(|(k, val)| k == "placement" && val == "gflow@node-alpha"));
        assert!(rf.iter().any(|(k, val)| k == "rr_counter" && val == "7"));

        // Relayed dispatch receipt with deterministic dispatch_json bound into bh:
        let dispatch_json = crate::integration::relay::reply::dispatch_body_json(
            "gflow",
            "gflow",
            "{gflow}:gnode:unified:production:node-alpha",
            Some("gflow@node-alpha"),
            Some(1),
        );
        let mut relayed = Receipt::for_response(
            "req-relay-1",
            "run",
            "relayed",
            None,
            "nierto_com",
            "node-alpha",
            1_700_000_000_000,
            "{gflow}:gnode:unified:production:node-alpha:1700000000000-0",
            &dispatch_json,
        );
        relayed.placement = Some("gflow@node-alpha".to_string());
        relayed.rr_counter = Some(1);
        relayed.sign(&signer).unwrap();

        assert_eq!(relayed.alg, "hybrid-ed25519-mldsa65");
        assert_eq!(relayed.status, "relayed");
        assert!(relayed.verify(signer.public_bytes()));
        assert!(relayed.verify_strict(signer.public_bytes()).is_ok());

        // Tampering the committed dispatch body hash breaks verification.
        let mut tampered = relayed.clone();
        tampered.body_hash = body_hash(
            &crate::integration::relay::reply::dispatch_body_json(
                "gflow",
                "gflow",
                "{gflow}:gnode:unified:production:node-beta",
                Some("gflow@node-beta"),
                Some(1),
            ),
        );
        assert!(!tampered.verify(signer.public_bytes()));
    }
}
