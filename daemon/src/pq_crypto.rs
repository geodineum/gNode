//! Post-Quantum Cryptography Primitives for `gNode`.
//!
//! Provides NIST-standardized post-quantum signatures, key encapsulation,
//! hybrid classical+PQ composition, and a pure symmetric MAC fallback:
//!
//! 1. **ML-DSA-65 (NIST FIPS 204 / CRYSTALS-Dilithium Level 3)**:
//!    - 32-byte seed → 1,952-byte public key, 3,309-byte signature.
//!    - Quantum-resistant digital signatures against Shor's algorithm.
//! 2. **Hybrid `Ed25519 + ML-DSA-65` (`hybrid-ed25519-mldsa65`)**:
//!    - 64-byte private seed (`ed25519_seed[32] || mldsa65_seed[32]`)
//!    - 1,984-byte public key (`ed25519_pk[32] || mldsa65_pk[1952]`)
//!    - 3,373-byte signature (`ed25519_sig[64] || mldsa65_sig[3309]`)
//!    - BOTH components must verify — secure if *either* classical Ed25519 OR
//!      lattice ML-DSA-65 remains unbroken.
//! 3. **ML-KEM-768 (NIST FIPS 203 / CRYSTALS-Kyber Level 3)**:
//!    - 64-byte seed → 1,184-byte encapsulation key, 1,088-byte ciphertext,
//!      32-byte shared secret.
//!    - Used for quantum-resistant key encapsulation and authenticated session
//!      key sealing (`seal_envelope` / `open_envelope`) across the shared ValKey bus.
//! 4. **HMAC-SHA3-256 (`hmac-sha3-256`)**:
//!    - Pure symmetric keyed MAC (32-byte key → 32-byte tag).
//!    - Information-theoretic / symmetric fallback immune even to a hypothetical
//!      collapse of all public-key (factoring, discrete-log, and lattice) problems.

use ed25519_dalek::{Signature as EdSignature, Signer as EdSigner, SigningKey as EdSigningKey, VerifyingKey as EdVerifyingKey};
use ml_dsa::{
    EncodedSignature as MlDsaEncodedSig, EncodedVerifyingKey as MlDsaEncodedVk, Keypair as MlDsaKeypair,
    MlDsa65, Signature as MlDsaSig, SigningKey as MlDsaSigningKey, VerifyingKey as MlDsaVerifyingKey,
};
use ml_kem::{
    kem::{Decapsulate, Encapsulate, KeyExport},
    Ciphertext as MlKemCiphertext, DecapsulationKey as MlKemDk, EncapsulationKey as MlKemEk,
    MlKem768,
};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha3::{Digest, Sha3_256};

/// Algorithm wire identifiers (folded into signed transcripts to prevent downgrade).
pub const ALG_ED25519: &str = "ed25519";
pub const ALG_MLDSA65: &str = "ml-dsa-65";
pub const ALG_HYBRID_ED25519_MLDSA65: &str = "hybrid-ed25519-mldsa65";
pub const ALG_HMAC_SHA3_256: &str = "hmac-sha3-256";
pub const ALG_MLKEM768: &str = "ml-kem-768";

pub const ED25519_SEED_LEN: usize = 32;
pub const ED25519_PK_LEN: usize = 32;
pub const ED25519_SIG_LEN: usize = 64;

pub const MLDSA65_SEED_LEN: usize = 32;
pub const MLDSA65_PK_LEN: usize = 1952;
pub const MLDSA65_SIG_LEN: usize = 3309;

pub const HYBRID_SEED_LEN: usize = ED25519_SEED_LEN + MLDSA65_SEED_LEN; // 64
pub const HYBRID_PK_LEN: usize = ED25519_PK_LEN + MLDSA65_PK_LEN;       // 1984
pub const HYBRID_SIG_LEN: usize = ED25519_SIG_LEN + MLDSA65_SIG_LEN;    // 3373

pub const MLKEM768_SEED_LEN: usize = 64;
pub const MLKEM768_EK_LEN: usize = 1184;
pub const MLKEM768_CT_LEN: usize = 1088;
pub const MLKEM768_SS_LEN: usize = 32;

const SHA3_256_BLOCK_LEN: usize = 136; // Keccak rate for SHA3-256

/// Constant-time byte slice equality check.
#[inline]
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// SHA3-256 hex fingerprint (first 8 bytes = 16 lowercase hex chars).
pub fn fingerprint_sha3_16(bytes: &[u8]) -> String {
    let mut h = Sha3_256::new();
    h.update(bytes);
    let out = h.finalize();
    hex::encode(&out[..8])
}

/// Pure RFC 2104 HMAC-SHA3-256 (32-byte tag).
pub fn hmac_sha3_256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; SHA3_256_BLOCK_LEN];
    if key.len() > SHA3_256_BLOCK_LEN {
        let digest = Sha3_256::digest(key);
        k_block[..32].copy_from_slice(&digest);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; SHA3_256_BLOCK_LEN];
    let mut opad = [0x5cu8; SHA3_256_BLOCK_LEN];
    for i in 0..SHA3_256_BLOCK_LEN {
        ipad[i] ^= k_block[i];
        opad[i] ^= k_block[i];
    }

    let mut inner = Sha3_256::new();
    inner.update(ipad);
    inner.update(msg);
    let inner_hash = inner.finalize();

    let mut outer = Sha3_256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let out = outer.finalize();
    let mut tag = [0u8; 32];
    tag.copy_from_slice(&out);
    tag
}

/// Verify an HMAC-SHA3-256 tag in constant time.
pub fn hmac_sha3_256_verify(key: &[u8], msg: &[u8], tag: &[u8]) -> bool {
    if key.len() < 32 || tag.len() != 32 {
        return false;
    }
    let expected = hmac_sha3_256(key, msg);
    ct_eq(&expected, tag)
}

// ─────────────────────────── ML-DSA-65 (FIPS 204) ──────────────────────────

/// Generate a fresh random 32-byte ML-DSA-65 seed and its 1,952-byte public key.
pub fn mldsa65_generate() -> ([u8; MLDSA65_SEED_LEN], Vec<u8>) {
    let mut seed = [0u8; MLDSA65_SEED_LEN];
    rand::rngs::OsRng.fill_bytes(&mut seed);
    let pk = mldsa65_public_from_seed(&seed);
    (seed, pk)
}

/// Deterministically derive the 1,952-byte ML-DSA-65 public key from a 32-byte seed.
pub fn mldsa65_public_from_seed(seed: &[u8; MLDSA65_SEED_LEN]) -> Vec<u8> {
    let sk = MlDsaSigningKey::<MlDsa65>::from_seed(&(*seed).into());
    sk.verifying_key().encode().to_vec()
}

/// Deterministically derive a domain-separated 32-byte ML-DSA-65 seed from a master 32-byte seed.
pub fn derive_mldsa65_seed(master_seed: &[u8; 32], domain: &[u8]) -> [u8; 32] {
    let mut h = Sha3_256::new();
    h.update(b"gnode-pq-seed-v1|");
    h.update(domain);
    h.update(b"|");
    h.update(master_seed);
    let out = h.finalize();
    let mut seed = [0u8; 32];
    seed.copy_from_slice(&out);
    seed
}

/// Sign `msg` deterministically with ML-DSA-65 (FIPS 204, empty context).
pub fn mldsa65_sign(seed: &[u8; MLDSA65_SEED_LEN], msg: &[u8]) -> Result<Vec<u8>, String> {
    let sk = MlDsaSigningKey::<MlDsa65>::from_seed(&(*seed).into());
    let sig = sk
        .expanded_key()
        .sign_deterministic(msg, b"")
        .map_err(|e| format!("ml-dsa-65 sign failed: {}", e))?;
    Ok(sig.encode().to_vec())
}

/// Verify an ML-DSA-65 signature (1,952-byte pubkey, 3,309-byte sig). Fails closed.
pub fn mldsa65_verify(public_bytes: &[u8], msg: &[u8], sig_bytes: &[u8]) -> bool {
    if public_bytes.len() != MLDSA65_PK_LEN || sig_bytes.len() != MLDSA65_SIG_LEN {
        return false;
    }
    let enc_vk: MlDsaEncodedVk<MlDsa65> = match public_bytes.try_into() {
        Ok(v) => v,
        Err(_) => return false,
    };
    let vk = MlDsaVerifyingKey::<MlDsa65>::decode(&enc_vk);
    let enc_sig: MlDsaEncodedSig<MlDsa65> = match sig_bytes.try_into() {
        Ok(s) => s,
        Err(_) => return false,
    };
    let Some(sig) = MlDsaSig::<MlDsa65>::decode(&enc_sig) else {
        return false;
    };
    vk.verify_with_context(msg, b"", &sig)
}

// ───────────────────── Hybrid Ed25519 + ML-DSA-65 ──────────────────────────

/// Generate a fresh 64-byte hybrid seed (`ed25519_seed[32] || mldsa65_seed[32]`)
/// and 1,984-byte hybrid public key (`ed25519_pk[32] || mldsa65_pk[1952]`).
pub fn hybrid_generate() -> ([u8; HYBRID_SEED_LEN], Vec<u8>) {
    let mut seed = [0u8; HYBRID_SEED_LEN];
    rand::rngs::OsRng.fill_bytes(&mut seed);
    let pk = hybrid_public_from_seed(&seed);
    (seed, pk)
}

/// Derive a 64-byte hybrid seed from an existing 32-byte Ed25519 seed (keeps
/// Ed25519 identity identical while deterministically adding ML-DSA-65).
pub fn hybrid_seed_from_ed25519(ed_seed: &[u8; 32], domain: &[u8]) -> [u8; HYBRID_SEED_LEN] {
    let pq_seed = derive_mldsa65_seed(ed_seed, domain);
    let mut combined = [0u8; HYBRID_SEED_LEN];
    combined[..32].copy_from_slice(ed_seed);
    combined[32..].copy_from_slice(&pq_seed);
    combined
}

/// Derive the 1,984-byte hybrid public key from a 64-byte hybrid seed.
pub fn hybrid_public_from_seed(seed: &[u8; HYBRID_SEED_LEN]) -> Vec<u8> {
    let ed_seed: [u8; 32] = seed[..32].try_into().expect("slice len 32");
    let pq_seed: [u8; 32] = seed[32..].try_into().expect("slice len 32");
    let ed_pk = EdSigningKey::from_bytes(&ed_seed).verifying_key().to_bytes();
    let pq_pk = mldsa65_public_from_seed(&pq_seed);
    let mut out = Vec::with_capacity(HYBRID_PK_LEN);
    out.extend_from_slice(&ed_pk);
    out.extend_from_slice(&pq_pk);
    out
}

/// Sign `msg` with BOTH Ed25519 and ML-DSA-65 (3,373 bytes total).
pub fn hybrid_sign(seed: &[u8; HYBRID_SEED_LEN], msg: &[u8]) -> Result<Vec<u8>, String> {
    let ed_seed: [u8; 32] = seed[..32].try_into().expect("slice len 32");
    let pq_seed: [u8; 32] = seed[32..].try_into().expect("slice len 32");
    let ed_sig = EdSigningKey::from_bytes(&ed_seed).sign(msg).to_bytes();
    let pq_sig = mldsa65_sign(&pq_seed, msg)?;
    let mut out = Vec::with_capacity(HYBRID_SIG_LEN);
    out.extend_from_slice(&ed_sig);
    out.extend_from_slice(&pq_sig);
    Ok(out)
}

/// Verify BOTH Ed25519 (strict RFC 8032) AND ML-DSA-65 signatures. Fails closed if EITHER fails.
pub fn hybrid_verify(public_bytes: &[u8], msg: &[u8], sig_bytes: &[u8]) -> bool {
    if public_bytes.len() != HYBRID_PK_LEN || sig_bytes.len() != HYBRID_SIG_LEN {
        return false;
    }
    let ed_pk_arr: [u8; 32] = match public_bytes[..32].try_into() {
        Ok(v) => v,
        Err(_) => return false,
    };
    let ed_vk = match EdVerifyingKey::from_bytes(&ed_pk_arr) {
        Ok(v) => v,
        Err(_) => return false,
    };
    let ed_sig_arr: [u8; 64] = match sig_bytes[..64].try_into() {
        Ok(v) => v,
        Err(_) => return false,
    };
    let ed_ok = ed_vk
        .verify_strict(msg, &EdSignature::from_bytes(&ed_sig_arr))
        .is_ok();
    if !ed_ok {
        return false;
    }
    mldsa65_verify(&public_bytes[32..], msg, &sig_bytes[64..])
}

// ─────────────────────────── ML-KEM-768 (FIPS 203) ─────────────────────────

/// Generate a fresh 64-byte ML-KEM-768 decapsulation seed and 1,184-byte encapsulation key.
pub fn mlkem768_generate() -> ([u8; MLKEM768_SEED_LEN], Vec<u8>) {
    let mut seed = [0u8; MLKEM768_SEED_LEN];
    rand::rngs::OsRng.fill_bytes(&mut seed);
    let ek = mlkem768_encapsulation_key_from_seed(&seed);
    (seed, ek)
}

/// Derive the 1,184-byte ML-KEM-768 encapsulation (public) key from a 64-byte seed.
pub fn mlkem768_encapsulation_key_from_seed(seed: &[u8; MLKEM768_SEED_LEN]) -> Vec<u8> {
    let dk = MlKemDk::<MlKem768>::from_seed((*seed).into());
    dk.encapsulation_key().to_bytes().to_vec()
}

/// Encapsulate a fresh 32-byte shared secret to `ek_bytes` (1,184 bytes),
/// returning `(ciphertext[1088], shared_secret[32])`.
pub fn mlkem768_encapsulate(ek_bytes: &[u8]) -> Result<(Vec<u8>, [u8; MLKEM768_SS_LEN]), String> {
    if ek_bytes.len() != MLKEM768_EK_LEN {
        return Err(format!(
            "ml-kem-768 encapsulation key must be {} bytes, got {}",
            MLKEM768_EK_LEN,
            ek_bytes.len()
        ));
    }
    let ek_arr = ek_bytes
        .try_into()
        .map_err(|_| "invalid ml-kem-768 encapsulation key size".to_string())?;
    let ek = MlKemEk::<MlKem768>::new(&ek_arr)
        .map_err(|e| format!("invalid ml-kem-768 encapsulation key: {:?}", e))?;
    let (ct, ss) = ek.encapsulate();
    let mut ss_arr = [0u8; MLKEM768_SS_LEN];
    ss_arr.copy_from_slice(ss.as_slice());
    Ok((ct.to_vec(), ss_arr))
}

/// Decapsulate a 1,088-byte ML-KEM-768 ciphertext using the 64-byte seed.
pub fn mlkem768_decapsulate(
    seed: &[u8; MLKEM768_SEED_LEN],
    ct_bytes: &[u8],
) -> Result<[u8; MLKEM768_SS_LEN], String> {
    if ct_bytes.len() != MLKEM768_CT_LEN {
        return Err(format!(
            "ml-kem-768 ciphertext must be {} bytes, got {}",
            MLKEM768_CT_LEN,
            ct_bytes.len()
        ));
    }
    let dk = MlKemDk::<MlKem768>::from_seed((*seed).into());
    let ct: MlKemCiphertext<MlKem768> = ct_bytes
        .try_into()
        .map_err(|_| "invalid ml-kem-768 ciphertext size".to_string())?;
    let ss = dk.decapsulate(&ct);
    let mut ss_arr = [0u8; MLKEM768_SS_LEN];
    ss_arr.copy_from_slice(ss.as_slice());
    Ok(ss_arr)
}

/// Post-quantum authenticated sealed envelope (ML-KEM-768 + SHA3-256 CTR stream +
/// encrypt-then-MAC HMAC-SHA3-256 over AAD + ciphertext).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PqSealedEnvelope {
    pub alg: String,
    pub kem_ciphertext_hex: String,
    pub nonce_hex: String,
    pub ciphertext_hex: String,
    pub mac_hex: String,
}

fn sha3_keystream_xor(enc_key: &[u8; 32], nonce: &[u8; 24], input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len());
    let mut counter: u64 = 0;
    for chunk in input.chunks(32) {
        let mut h = Sha3_256::new();
        h.update(b"gnode-pq-stream-v1|");
        h.update(enc_key);
        h.update(nonce);
        h.update(counter.to_be_bytes());
        let block = h.finalize();
        for (i, &b) in chunk.iter().enumerate() {
            out.push(b ^ block[i]);
        }
        counter = counter.wrapping_add(1);
    }
    out
}

fn derive_envelope_keys(shared_secret: &[u8; 32], nonce: &[u8; 24], aad: &[u8]) -> ([u8; 32], [u8; 32]) {
    let mut h_enc = Sha3_256::new();
    h_enc.update(b"gnode-pq-kdf-enc-v1|");
    h_enc.update(shared_secret);
    h_enc.update(nonce);
    h_enc.update(aad);
    let mut enc_key = [0u8; 32];
    enc_key.copy_from_slice(&h_enc.finalize());

    let mut h_mac = Sha3_256::new();
    h_mac.update(b"gnode-pq-kdf-mac-v1|");
    h_mac.update(shared_secret);
    h_mac.update(nonce);
    h_mac.update(aad);
    let mut mac_key = [0u8; 32];
    mac_key.copy_from_slice(&h_mac.finalize());

    (enc_key, mac_key)
}

/// Seal `plaintext` to a recipient's ML-KEM-768 encapsulation key with authenticated
/// associated data (`aad`) using encrypt-then-MAC (SHA3-256 CTR + HMAC-SHA3-256).
pub fn seal_envelope(
    recipient_ek: &[u8],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<PqSealedEnvelope, String> {
    let (kem_ct, ss) = mlkem768_encapsulate(recipient_ek)?;
    let mut nonce = [0u8; 24];
    rand::rngs::OsRng.fill_bytes(&mut nonce);

    let (enc_key, mac_key) = derive_envelope_keys(&ss, &nonce, aad);
    let ciphertext = sha3_keystream_xor(&enc_key, &nonce, plaintext);

    let mut mac_input = Vec::with_capacity(aad.len() + kem_ct.len() + nonce.len() + ciphertext.len() + 24);
    mac_input.extend_from_slice(b"gnode-pq-env-v1|");
    mac_input.extend_from_slice(&(aad.len() as u64).to_be_bytes());
    mac_input.extend_from_slice(aad);
    mac_input.extend_from_slice(&kem_ct);
    mac_input.extend_from_slice(&nonce);
    mac_input.extend_from_slice(&ciphertext);
    let mac = hmac_sha3_256(&mac_key, &mac_input);

    Ok(PqSealedEnvelope {
        alg: format!("{}+sha3-256-etm", ALG_MLKEM768),
        kem_ciphertext_hex: hex::encode(&kem_ct),
        nonce_hex: hex::encode(nonce),
        ciphertext_hex: hex::encode(&ciphertext),
        mac_hex: hex::encode(mac),
    })
}

/// Open and authenticate a [`PqSealedEnvelope`] with the recipient's 64-byte ML-KEM-768 seed.
pub fn open_envelope(
    recipient_seed: &[u8; MLKEM768_SEED_LEN],
    aad: &[u8],
    env: &PqSealedEnvelope,
) -> Result<Vec<u8>, String> {
    let kem_ct = hex::decode(&env.kem_ciphertext_hex)
        .map_err(|e| format!("invalid kem_ciphertext_hex: {}", e))?;
    let nonce_vec =
        hex::decode(&env.nonce_hex).map_err(|e| format!("invalid nonce_hex: {}", e))?;
    let nonce: [u8; 24] = nonce_vec
        .try_into()
        .map_err(|_| "nonce must be 24 bytes".to_string())?;
    let ciphertext = hex::decode(&env.ciphertext_hex)
        .map_err(|e| format!("invalid ciphertext_hex: {}", e))?;
    let mac = hex::decode(&env.mac_hex).map_err(|e| format!("invalid mac_hex: {}", e))?;

    let ss = mlkem768_decapsulate(recipient_seed, &kem_ct)?;
    let (enc_key, mac_key) = derive_envelope_keys(&ss, &nonce, aad);

    let mut mac_input = Vec::with_capacity(aad.len() + kem_ct.len() + nonce.len() + ciphertext.len() + 24);
    mac_input.extend_from_slice(b"gnode-pq-env-v1|");
    mac_input.extend_from_slice(&(aad.len() as u64).to_be_bytes());
    mac_input.extend_from_slice(aad);
    mac_input.extend_from_slice(&kem_ct);
    mac_input.extend_from_slice(&nonce);
    mac_input.extend_from_slice(&ciphertext);

    if !hmac_sha3_256_verify(&mac_key, &mac_input, &mac) {
        return Err("PQ envelope authentication failed (MAC mismatch or tampered AAD/ciphertext)".into());
    }

    Ok(sha3_keystream_xor(&enc_key, &nonce, &ciphertext))
}

/// Authenticated encrypted direct-channel frame (byte-identical to `gNode-ClientRS`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PqChannelFrame {
    pub alg: String,
    pub channel_id: String,
    pub seq: u64,
    pub nonce_hex: String,
    pub ciphertext_hex: String,
    pub mac_hex: String,
}

/// Seal a direct-channel payload under a 32-byte ML-KEM-768 derived session key.
/// AAD binds `(channel_id, seq)` to prevent replay and cross-channel splice attacks.
pub fn seal_channel_payload(
    session_key: &[u8; 32],
    channel_id: &str,
    seq: u64,
    plaintext: &[u8],
) -> PqChannelFrame {
    let aad = format!("gnode-direct-channel-v1|{}|{}", channel_id, seq);
    let mut nonce = [0u8; 24];
    rand::rngs::OsRng.fill_bytes(&mut nonce);

    let (enc_key, mac_key) = derive_envelope_keys(session_key, &nonce, aad.as_bytes());
    let ciphertext = sha3_keystream_xor(&enc_key, &nonce, plaintext);

    let mut mac_input = Vec::with_capacity(aad.len() + nonce.len() + ciphertext.len() + 24);
    mac_input.extend_from_slice(b"gnode-pq-env-v1|");
    mac_input.extend_from_slice(&(aad.len() as u64).to_be_bytes());
    mac_input.extend_from_slice(aad.as_bytes());
    mac_input.extend_from_slice(&nonce);
    mac_input.extend_from_slice(&ciphertext);
    let mac = hmac_sha3_256(&mac_key, &mac_input);

    PqChannelFrame {
        alg: "sha3-256-etm".to_string(),
        channel_id: channel_id.to_string(),
        seq,
        nonce_hex: hex::encode(nonce),
        ciphertext_hex: hex::encode(ciphertext),
        mac_hex: hex::encode(mac),
    }
}

/// Open and authenticate a [`PqChannelFrame`], enforcing exact `channel_id` and `expected_seq`.
pub fn open_channel_payload(
    session_key: &[u8; 32],
    channel_id: &str,
    expected_seq: u64,
    frame: &PqChannelFrame,
) -> Result<Vec<u8>, String> {
    if frame.channel_id != channel_id || frame.seq != expected_seq {
        return Err(format!(
            "direct channel frame mismatch (expected {}/{}, got {}/{})",
            channel_id, expected_seq, frame.channel_id, frame.seq
        ));
    }
    let nonce_vec =
        hex::decode(&frame.nonce_hex).map_err(|e| format!("invalid nonce_hex: {}", e))?;
    let nonce: [u8; 24] = nonce_vec
        .try_into()
        .map_err(|_| "nonce must be 24 bytes".to_string())?;
    let ciphertext = hex::decode(&frame.ciphertext_hex)
        .map_err(|e| format!("invalid ciphertext_hex: {}", e))?;
    let mac = hex::decode(&frame.mac_hex).map_err(|e| format!("invalid mac_hex: {}", e))?;

    let aad = format!("gnode-direct-channel-v1|{}|{}", channel_id, expected_seq);
    let (enc_key, mac_key) = derive_envelope_keys(session_key, &nonce, aad.as_bytes());

    let mut mac_input = Vec::with_capacity(aad.len() + nonce.len() + ciphertext.len() + 24);
    mac_input.extend_from_slice(b"gnode-pq-env-v1|");
    mac_input.extend_from_slice(&(aad.len() as u64).to_be_bytes());
    mac_input.extend_from_slice(aad.as_bytes());
    mac_input.extend_from_slice(&nonce);
    mac_input.extend_from_slice(&ciphertext);

    if !hmac_sha3_256_verify(&mac_key, &mac_input, &mac) {
        return Err("direct channel frame MAC authentication failed".into());
    }
    Ok(sha3_keystream_xor(&enc_key, &nonce, &ciphertext))
}

/// Perform a 1-RTT ML-KEM-768 direct-channel session key handshake:
/// generates a fresh 32-byte random channel session key and seals it to the caller's
/// (and optionally target's) ML-KEM-768 encapsulation key with channel-bound AAD.
/// Plaintext session key material NEVER leaves RAM or enters ValKey.
pub fn direct_channel_pq_handshake(
    channel_id: &str,
    source_site: &str,
    target_site: &str,
    environment: &str,
    caller_ek_hex: &str,
    target_ek_hex: Option<&str>,
) -> Result<serde_json::Value, String> {
    let caller_ek = hex::decode(caller_ek_hex.trim())
        .map_err(|e| format!("invalid pq_encapsulation_key_hex: {}", e))?;
    let mut session_key = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut session_key);

    let aad = format!(
        "gnode-direct-channel-v1|{}|{}|{}|{}",
        channel_id, source_site, target_site, environment
    );
    let sealed_caller = seal_envelope(&caller_ek, aad.as_bytes(), &session_key)?;
    let sealed_target = match target_ek_hex {
        Some(t_hex) if !t_hex.trim().is_empty() => {
            let t_ek = hex::decode(t_hex.trim())
                .map_err(|e| format!("invalid target_pq_encapsulation_key_hex: {}", e))?;
            Some(seal_envelope(&t_ek, aad.as_bytes(), &session_key)?)
        }
        _ => None,
    };

    // Fingerprint of the session key (SHA3-256-16) for correlation without leaking key bytes.
    let key_id = fingerprint_sha3_16(&session_key);
    Ok(serde_json::json!({
        "alg": format!("{}+sha3-256-etm", ALG_MLKEM768),
        "key_id": key_id,
        "aad": aad,
        "sealed_for_caller": sealed_caller,
        "sealed_for_target": sealed_target,
    }))
}

/// Runtime crypto posture snapshot exposed by `security_status`.
pub fn pq_posture_summary() -> serde_json::Value {
    serde_json::json!({
        "signature_algorithms": [
            ALG_HYBRID_ED25519_MLDSA65,
            ALG_MLDSA65,
            ALG_HMAC_SHA3_256
        ],
        "retired_signature_algorithms": [
            ALG_ED25519
        ],
        "recommended_signature": ALG_HYBRID_ED25519_MLDSA65,
        "kem_algorithm": ALG_MLKEM768,
        "hash_algorithm": "sha3-256",
        "symmetric_mac_fallback": ALG_HMAC_SHA3_256,
        "standards": {
            "signatures": "NIST FIPS 204 (ML-DSA-65 / Dilithium3) + Hybrid RFC 8032 Ed25519 (standalone Ed25519 retired)",
            "kem": "NIST FIPS 203 (ML-KEM-768 / Kyber768)",
            "symmetric_p_eq_np_fallback": "RFC 2104 HMAC-SHA3-256 (pre-shared symmetric key)"
        },
        "key_sizes_bytes": {
            "mldsa65_pubkey": MLDSA65_PK_LEN,
            "mldsa65_signature": MLDSA65_SIG_LEN,
            "hybrid_pubkey": HYBRID_PK_LEN,
            "hybrid_signature": HYBRID_SIG_LEN,
            "mlkem768_encapsulation_key": MLKEM768_EK_LEN,
            "mlkem768_ciphertext": MLKEM768_CT_LEN
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mldsa65_sign_verify_and_tamper_rejection() {
        let (seed, pk) = mldsa65_generate();
        assert_eq!(pk.len(), MLDSA65_PK_LEN);
        let msg = b"gnode-constellation-receipt-v1";
        let sig = mldsa65_sign(&seed, msg).unwrap();
        assert_eq!(sig.len(), MLDSA65_SIG_LEN);
        assert!(mldsa65_verify(&pk, msg, &sig));
        assert!(!mldsa65_verify(&pk, b"tampered", &sig));
        let mut bad_sig = sig.clone();
        bad_sig[0] ^= 0x01;
        assert!(!mldsa65_verify(&pk, msg, &bad_sig));
    }

    #[test]
    fn hybrid_ed25519_mldsa65_requires_both_signatures() {
        let (seed, pk) = hybrid_generate();
        assert_eq!(pk.len(), HYBRID_PK_LEN);
        let msg = b"hybrid-pq-proof";
        let sig = hybrid_sign(&seed, msg).unwrap();
        assert_eq!(sig.len(), HYBRID_SIG_LEN);
        assert!(hybrid_verify(&pk, msg, &sig));

        // Flip a bit in Ed25519 half -> must reject
        let mut bad_ed = sig.clone();
        bad_ed[10] ^= 0x80;
        assert!(!hybrid_verify(&pk, msg, &bad_ed));

        // Flip a bit in ML-DSA-65 half -> must reject
        let mut bad_pq = sig.clone();
        bad_pq[100] ^= 0x01;
        assert!(!hybrid_verify(&pk, msg, &bad_pq));
    }

    #[test]
    fn mlkem768_encap_decap_and_authenticated_envelope() {
        let (seed, ek) = mlkem768_generate();
        assert_eq!(ek.len(), MLKEM768_EK_LEN);
        let (ct, ss_sender) = mlkem768_encapsulate(&ek).unwrap();
        assert_eq!(ct.len(), MLKEM768_CT_LEN);
        let ss_receiver = mlkem768_decapsulate(&seed, &ct).unwrap();
        assert_eq!(ss_sender, ss_receiver);

        let aad = b"channel:aesir->squad:v1";
        let secret = b"ephemeral-session-key-material-32bytes!";
        let env = seal_envelope(&ek, aad, secret).unwrap();
        let opened = open_envelope(&seed, aad, &env).unwrap();
        assert_eq!(opened, secret);

        // Tampered AAD must fail authentication
        assert!(open_envelope(&seed, b"wrong-aad", &env).is_err());
    }

    #[test]
    fn direct_channel_pq_handshake_and_frame_encryption_roundtrip() {
        let (caller_seed, caller_ek) = mlkem768_generate();
        let (target_seed, target_ek) = mlkem768_generate();

        let hs = direct_channel_pq_handshake(
            "ch_pq_01",
            "site_a",
            "site_b",
            "production",
            &hex::encode(&caller_ek),
            Some(&hex::encode(&target_ek)),
        )
        .unwrap();
        let aad = hs["aad"].as_str().unwrap().as_bytes();
        let env_caller: PqSealedEnvelope =
            serde_json::from_value(hs["sealed_for_caller"].clone()).unwrap();
        let env_target: PqSealedEnvelope =
            serde_json::from_value(hs["sealed_for_target"].clone()).unwrap();

        let k_caller = open_envelope(&caller_seed, aad, &env_caller).unwrap();
        let k_target = open_envelope(&target_seed, aad, &env_target).unwrap();
        assert_eq!(k_caller.len(), 32);
        assert_eq!(k_caller, k_target, "both endpoints must derive identical 32-byte session key");

        let sk: [u8; 32] = k_caller.try_into().unwrap();
        let frame = seal_channel_payload(&sk, "ch_pq_01", 7, b"top-secret-stream-payload");
        let plain = open_channel_payload(&sk, "ch_pq_01", 7, &frame).unwrap();
        assert_eq!(plain, b"top-secret-stream-payload");

        // Replay / wrong seq / wrong channel must fail closed
        assert!(open_channel_payload(&sk, "ch_pq_01", 8, &frame).is_err());
        assert!(open_channel_payload(&sk, "ch_other", 7, &frame).is_err());
    }

    #[test]
    fn hmac_sha3_256_round_trip_and_short_key_rejection() {
        let key = [0x42u8; 32];
        let tag = hmac_sha3_256(&key, b"symmetric-fallback");
        assert!(hmac_sha3_256_verify(&key, b"symmetric-fallback", &tag));
        assert!(!hmac_sha3_256_verify(&key, b"other", &tag));
        assert!(!hmac_sha3_256_verify(&[1u8; 16], b"symmetric-fallback", &tag));
    }
}
