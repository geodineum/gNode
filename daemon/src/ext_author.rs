// Authorized signers for verified extensions (versioned rotatable keyset).
//
// Matching private keys are held offline by the project author and are never
// committed. Supporting a keyset with `key_id` + lifecycle status enables
// zero-downtime key rotation (add new key Active -> re-sign extensions ->
// mark old key Deprecated with sunset -> mark Revoked) and seamless migration
// to hybrid Ed25519 + NIST FIPS 204 ML-DSA-65 (`extension.pq.sig`).
//
// NOTE: This file is `include!`d by build.rs; top-level inner doc comments
// (`//!`) and external crate imports break that inclusion. Keep pure Rust types.

/// Lifecycle state of an author signing key entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorKeyStatus {
    /// Current primary/accepted signing key.
    Active,
    /// Accepted during a rotation grace window until `sunset_epoch_s` (if set).
    Deprecated { sunset_epoch_s: Option<u64> },
    /// Permanently rejected even if a valid cryptographic signature matches.
    Revoked,
}

/// One versioned author signing identity (Ed25519 + optional ML-DSA-65 PQ pubkey).
#[derive(Debug, Clone, Copy)]
pub struct AuthorKeyEntry {
    pub key_id: &'static str,
    pub ed25519_pubkey: [u8; 32],
    /// Optional 1,952-byte NIST FIPS 204 ML-DSA-65 public key for hybrid verification.
    pub mldsa65_pubkey: Option<&'static [u8]>,
    pub status: AuthorKeyStatus,
}

/// Primary Ed25519 public key (32 bytes, raw) — kept for backward compatibility.
///
/// Fingerprint (sha256-16): `2ff9966fcad06b6d`.
pub const AUTHOR_PUBKEY: [u8; 32] = [
    0xf5, 0x64, 0xac, 0x05, 0x93, 0x9c, 0x1f, 0x55,
    0xc4, 0xfd, 0x75, 0x98, 0x3c, 0xd8, 0x05, 0x7d,
    0x52, 0x2f, 0x94, 0x18, 0x81, 0x1d, 0x14, 0x96,
    0x88, 0xbf, 0xc5, 0xce, 0x87, 0xf9, 0x9a, 0x29,
];

/// Optional NIST FIPS 204 ML-DSA-65 author public key (1,952 bytes) for the primary key.
pub const AUTHOR_MLDSA65_PUBKEY: Option<&'static [u8]> = None;

/// Versioned author keyset checked by `ext_verify` and `ext_supervisor`.
/// To rotate keys with zero downtime: append a new `Active` entry, re-sign
/// extensions with `gnode-daemon sign-worker`, then mark the old entry `Deprecated`.
pub const AUTHOR_KEYSET: &[AuthorKeyEntry] = &[AuthorKeyEntry {
    key_id: "2ff9966fcad06b6d",
    ed25519_pubkey: AUTHOR_PUBKEY,
    mldsa65_pubkey: AUTHOR_MLDSA65_PUBKEY,
    status: AuthorKeyStatus::Active,
}];
