//! End-to-end adversarial isolation tests for gNode's Out-of-Process
//! Ed25519-Verified Extension Supervisor (`ext_supervisor` + `ext_verify` v2).
//!
//! Spawns the real compiled `gnode-ext-worker-ref` binary under kernel
//! `/usr/bin/prlimit` ceilings + `env_clear()` and proves:
//! 1. Strict Ed25519 signature verification (rejects forged sig, tampered
//!    binary, tampered manifest, wrong key, symlinked binary, core shadowing).
//! 2. Zero credential leakage (`env_clear()` hides all parent secrets).
//! 3. Crash isolation (`SIGABRT`) + automatic clean restart with new PID.
//! 4. Memory bomb (`256 MiB` allocation under `64 MiB` `RLIMIT_AS`) kills ONLY
//!    the worker; daemon remains healthy and serves the next call immediately.
//! 5. Hung worker (`30s` sleep under `250ms` timeout) is `SIGKILL`'d promptly.
//! 6. Oversized output (`256 KiB` under `16 KiB` cap) is rejected safely.
//! 7. Per-extension circuit breaker opens after N consecutive crashes and
//!    recovers cleanly after cooldown.
//! 8. Both `persistent` and `oneshot` isolation modes work end-to-end.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use ed25519_dalek::SigningKey;
use gnode::daemon::Command;
use gnode::ext_supervisor::ExtensionSupervisor;
use gnode::ext_verify::{sign_worker_extension, verify_extension_with_key};
use gnode::integration::tenant_guard;
use serde_json::json;

fn ref_worker_binary() -> PathBuf {
    let p = PathBuf::from(env!("CARGO_BIN_EXE_gnode-ext-worker-ref"));
    assert!(p.is_file(), "reference worker binary missing at {:?}", p);
    p
}

fn make_cmd(id: &str, command: &str, site_id: &str, parameters: serde_json::Value) -> Command {
    Command {
        id: id.to_string(),
        command: command.to_string(),
        parameters,
        site_id: site_id.to_string(),
        node_id: "node-alpha".to_string(),
        timestamp: 0.0,
    }
}

fn build_signed_ext(
    root: &Path,
    name: &str,
    mode: &str,
    commands: &[&str],
    limits_yaml: &str,
    signing_seed: &[u8; 32],
) -> PathBuf {
    let ext_dir = root.join(name);
    let bin_dir = ext_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let dst_bin = bin_dir.join("worker");
    std::fs::copy(ref_worker_binary(), &dst_bin).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dst_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let cmds_yaml: String = commands
        .iter()
        .map(|c| format!("  - {}\n", c))
        .collect();
    let manifest = format!(
        "name: {name}\n\
         version: \"1.0.0\"\n\
         description: \"Adversarial test worker\"\n\
         worker_binary: bin/worker\n\
         worker_mode: {mode}\n\
         commands:\n\
         {cmds_yaml}\
         limits:\n\
         {limits_yaml}\
         enabled: true\n"
    );
    std::fs::write(ext_dir.join("extension.yaml"), manifest).unwrap();
    let sig = sign_worker_extension(&ext_dir, signing_seed).unwrap();
    std::fs::write(ext_dir.join("extension.sig"), sig).unwrap();
    ext_dir
}

#[test]
fn ed25519_verification_rejects_tampering_symlinks_and_core_shadowing() {
    let tmp = tempfile::tempdir().unwrap();
    let seed = [0x33u8; 32];
    let pubkey = SigningKey::from_bytes(&seed).verifying_key().to_bytes();
    let wrong_pubkey = SigningKey::from_bytes(&[0x44u8; 32])
        .verifying_key()
        .to_bytes();

    let ext_dir = build_signed_ext(
        tmp.path(),
        "demo_ext",
        "persistent",
        &["ext_echo"],
        "  max_memory_mb: 64\n  timeout_ms: 1000\n",
        &seed,
    );

    // 1. Valid signature passes `verify_extension_with_key`
    assert_eq!(
        verify_extension_with_key(&ext_dir, &pubkey).unwrap(),
        "demo_ext"
    );
    // Wrong public key fails strictly
    assert!(verify_extension_with_key(&ext_dir, &wrong_pubkey).is_err());

    // 2. Core command shadowing (including camelCase spelling) is refused by supervisor
    let mut reserved = HashSet::new();
    reserved.insert("ping".to_string());
    reserved.insert("register_service".to_string());
    let shadow_ext = build_signed_ext(
        tmp.path(),
        "shadow_ext",
        "persistent",
        &["ping"],
        "  max_memory_mb: 64\n",
        &seed,
    );
    let sup = ExtensionSupervisor::with_pubkey_ephemeral(pubkey).unwrap();
    let err = sup.load_extension_dir(&shadow_ext, &reserved).unwrap_err();
    assert!(
        err.contains("shadow reserved core command"),
        "unexpected error: {}",
        err
    );
    let camel_shadow = build_signed_ext(
        tmp.path(),
        "camel_shadow",
        "persistent",
        &["registerService"],
        "  max_memory_mb: 64\n",
        &seed,
    );
    let camel_err = sup.load_extension_dir(&camel_shadow, &reserved).unwrap_err();
    assert!(
        camel_err.contains("shadow reserved core command"),
        "camelCase shadowing must be refused, got: {}",
        camel_err
    );

    // 3. Flip 1 bit in signature -> rejected
    let sig_path = ext_dir.join("extension.sig");
    let mut sig = std::fs::read(&sig_path).unwrap();
    sig[0] ^= 0x01;
    std::fs::write(&sig_path, &sig).unwrap();
    assert!(sup.load_extension_dir(&ext_dir, &reserved).is_err());
    // Restore valid sig
    sig[0] ^= 0x01;
    std::fs::write(&sig_path, &sig).unwrap();

    // 4. Flip 1 byte in worker binary after signing -> rejected
    let bin_path = ext_dir.join("bin/worker");
    let orig_bin = std::fs::read(&bin_path).unwrap();
    let mut tampered = orig_bin.clone();
    tampered.push(0x00);
    std::fs::write(&bin_path, &tampered).unwrap();
    assert!(sup.load_extension_dir(&ext_dir, &reserved).is_err());
    std::fs::write(&bin_path, &orig_bin).unwrap();

    // 5. Modify extension.yaml after signing -> rejected
    let mf_path = ext_dir.join("extension.yaml");
    let orig_mf = std::fs::read(&mf_path).unwrap();
    std::fs::write(&mf_path, format!("{}# tampered\n", String::from_utf8_lossy(&orig_mf))).unwrap();
    assert!(sup.load_extension_dir(&ext_dir, &reserved).is_err());
    std::fs::write(&mf_path, &orig_mf).unwrap();

    // 6. Symlinked worker binary -> refused even before hashing
    #[cfg(unix)]
    {
        let sym_dir = tmp.path().join("sym_ext");
        std::fs::create_dir_all(sym_dir.join("bin")).unwrap();
        std::os::unix::fs::symlink(ref_worker_binary(), sym_dir.join("bin/worker")).unwrap();
        std::fs::write(sym_dir.join("extension.yaml"), &orig_mf).unwrap();
        std::fs::write(sym_dir.join("extension.sig"), &sig).unwrap();
        let sym_err = sup.load_extension_dir(&sym_dir, &reserved).unwrap_err();
        assert!(sym_err.contains("symlink"), "expected symlink error, got: {}", sym_err);
    }

    // 7. Tenant guard blocks `extension_supervisor_status` across all spellings
    for spelling in [
        "extension_supervisor_status",
        "EXTENSION_SUPERVISOR_STATUS",
        "extensionSupervisorStatus",
    ] {
        assert!(
            tenant_guard::refusal("site_a", spelling, &json!({})).is_some(),
            "tenant must be refused {}",
            spelling
        );
    }
}

#[test]
fn persistent_worker_isolates_crashes_oom_hangs_oversized_output_and_secrets() {
    let tmp = tempfile::tempdir().unwrap();
    let seed = [0x55u8; 32];
    let pubkey = SigningKey::from_bytes(&seed).verifying_key().to_bytes();

    let ext_dir = build_signed_ext(
        tmp.path(),
        "isolated_persist",
        "persistent",
        &[
            "ext_echo",
            "ext_env_probe",
            "ext_error",
            "ext_crash_abort",
            "ext_oom_bomb",
            "ext_hang",
            "ext_oversized_output",
        ],
        "  max_memory_mb: 64\n  max_cpu_secs: 2\n  timeout_ms: 250\n  max_output_bytes: 16384\n  max_fds: 16\n",
        &seed,
    );

    let sup = ExtensionSupervisor::with_pubkey(tmp.path().join("stage"), pubkey)
        .unwrap()
        .with_circuit_policy(5, Duration::from_millis(200));
    let reserved = HashSet::new();
    let tokens = sup.load_extension_dir(&ext_dir, &reserved).unwrap();
    assert!(tokens.contains(&"ext_echo".to_string()));
    assert!(tokens.contains(&"EXT_ECHO".to_string()));

    // 1. Healthy persistent echo + same PID across calls
    let r1 = sup
        .dispatch(&make_cmd("c1", "ext_echo", "site_a", json!({"n": 1})), "site_a")
        .unwrap();
    assert_eq!(r1.status, "ok", "echo failed: {:?}", r1.error);
    let pid1 = r1.result.as_ref().unwrap()["pid"].as_u64().unwrap();
    let r2 = sup
        .dispatch(&make_cmd("c2", "EXT_ECHO", "site_a", json!({"n": 2})), "site_a")
        .unwrap();
    assert_eq!(r2.status, "ok");
    assert_eq!(
        r2.result.as_ref().unwrap()["pid"].as_u64().unwrap(),
        pid1,
        "persistent worker should reuse same OS process while healthy"
    );

    // 2. Zero environment secret leakage (only GNODE_EXT_NAME and GNODE_EXT_PROTOCOL visible)
    let env_res = sup
        .dispatch(&make_cmd("c3", "ext_env_probe", "site_a", json!({})), "site_a")
        .unwrap();
    assert_eq!(env_res.status, "ok");
    let keys: Vec<String> = env_res.result.as_ref().unwrap()["env_keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        keys,
        vec![
            "GNODE_EXT_NAME".to_string(),
            "GNODE_EXT_PROTOCOL".to_string()
        ],
        "worker must receive ZERO parent environment variables"
    );

    // 3. Logical error keeps worker alive (same PID, zero crashes)
    let err_res = sup
        .dispatch(&make_cmd("c4", "ext_error", "site_a", json!({})), "site_a")
        .unwrap();
    assert_ne!(err_res.status, "ok");
    let r_after_err = sup
        .dispatch(&make_cmd("c5", "ext_echo", "site_a", json!({})), "site_a")
        .unwrap();
    assert_eq!(r_after_err.status, "ok");
    assert_eq!(r_after_err.result.as_ref().unwrap()["pid"].as_u64().unwrap(), pid1);

    // 4. Hard crash (`SIGABRT`) kills ONLY worker -> daemon survives & restarts with new PID
    let crash_res = sup
        .dispatch(&make_cmd("c6", "ext_crash_abort", "site_a", json!({})), "site_a")
        .unwrap();
    assert_ne!(crash_res.status, "ok");
    let r_after_crash = sup
        .dispatch(&make_cmd("c7", "ext_echo", "site_a", json!({})), "site_a")
        .unwrap();
    assert_eq!(r_after_crash.status, "ok");
    let pid2 = r_after_crash.result.as_ref().unwrap()["pid"].as_u64().unwrap();
    assert_ne!(pid2, pid1, "crashed worker must be replaced by a fresh process");

    // 5. 256 MiB OOM bomb under 64 MiB `prlimit --as` -> kernel kills ONLY worker
    let oom_res = sup
        .dispatch(&make_cmd("c8", "ext_oom_bomb", "site_a", json!({})), "site_a")
        .unwrap();
    assert_ne!(oom_res.status, "ok", "OOM bomb must fail inside 64 MiB worker");
    let r_after_oom = sup
        .dispatch(&make_cmd("c9", "ext_echo", "site_a", json!({})), "site_a")
        .unwrap();
    assert_eq!(r_after_oom.status, "ok", "daemon must recover immediately after worker OOM");

    // 6. 30-second hang under 250ms timeout -> killed cleanly in < 1.5s
    let t0 = Instant::now();
    let hang_res = sup
        .dispatch(&make_cmd("c10", "ext_hang", "site_a", json!({})), "site_a")
        .unwrap();
    let elapsed = t0.elapsed();
    assert_ne!(hang_res.status, "ok");
    assert!(
        hang_res.error.as_deref().unwrap_or("").contains("timeout"),
        "expected timeout error, got: {:?}",
        hang_res.error
    );
    assert!(
        elapsed < Duration::from_millis(1500),
        "hung worker should be SIGKILL'd promptly, took {:?}",
        elapsed
    );

    // 7. Oversized 256 KiB output under 16 KiB cap -> rejected & worker reset
    let big_res = sup
        .dispatch(
            &make_cmd("c11", "ext_oversized_output", "site_a", json!({})),
            "site_a",
        )
        .unwrap();
    assert_ne!(big_res.status, "ok");
    assert!(
        big_res.error.as_deref().unwrap_or("").contains("byte limit"),
        "expected output limit error, got: {:?}",
        big_res.error
    );

    // Final healthy check + telemetry verification
    let final_ok = sup
        .dispatch(&make_cmd("c12", "ext_echo", "site_a", json!({"ok": true})), "site_a")
        .unwrap();
    assert_eq!(final_ok.status, "ok");
    let st = sup.status();
    let ext_st = &st["extensions"][0];
    assert_eq!(ext_st["name"], "isolated_persist");
    assert_eq!(ext_st["state"], "healthy");
    assert!(ext_st["crashes"].as_u64().unwrap() >= 3);
    assert_eq!(ext_st["timeouts"].as_u64().unwrap(), 1);
}

#[test]
fn oneshot_mode_and_circuit_breaker_prevent_crash_loop_dos() {
    let tmp = tempfile::tempdir().unwrap();
    let seed = [0x66u8; 32];
    let pubkey = SigningKey::from_bytes(&seed).verifying_key().to_bytes();

    let ext_dir = build_signed_ext(
        tmp.path(),
        "isolated_oneshot",
        "oneshot",
        &["ext_echo", "ext_crash_abort"],
        "  max_memory_mb: 64\n  timeout_ms: 500\n",
        &seed,
    );

    let sup = ExtensionSupervisor::with_pubkey(tmp.path().join("stage"), pubkey)
        .unwrap()
        .with_circuit_policy(2, Duration::from_millis(150));
    sup.load_extension_dir(&ext_dir, &HashSet::new()).unwrap();

    // Oneshot spawns a fresh process per call -> distinct PIDs
    let a = sup
        .dispatch(&make_cmd("o1", "ext_echo", "site_b", json!({})), "site_b")
        .unwrap();
    let b = sup
        .dispatch(&make_cmd("o2", "ext_echo", "site_b", json!({})), "site_b")
        .unwrap();
    assert_eq!(a.status, "ok");
    assert_eq!(b.status, "ok");
    assert_ne!(
        a.result.as_ref().unwrap()["pid"].as_u64().unwrap(),
        b.result.as_ref().unwrap()["pid"].as_u64().unwrap(),
        "oneshot mode must spawn a fresh OS process for every request"
    );

    // 2 consecutive crashes trip the circuit breaker (threshold = 2)
    assert_ne!(
        sup.dispatch(&make_cmd("o3", "ext_crash_abort", "site_b", json!({})), "site_b")
            .unwrap()
            .status,
        "ok"
    );
    assert_ne!(
        sup.dispatch(&make_cmd("o4", "ext_crash_abort", "site_b", json!({})), "site_b")
            .unwrap()
            .status,
        "ok"
    );

    // Next call fails fast with circuit_open without spawning a worker
    let open = sup
        .dispatch(&make_cmd("o5", "ext_echo", "site_b", json!({})), "site_b")
        .unwrap();
    assert_ne!(open.status, "ok");
    assert!(
        open.error
            .as_deref()
            .unwrap_or("")
            .contains("circuit breaker is open"),
        "expected open circuit breaker, got: {:?}",
        open.error
    );
    assert_eq!(sup.status()["extensions"][0]["state"], "circuit_open");

    // After cooldown elapses, half-open recovery probe succeeds and closes the circuit
    std::thread::sleep(Duration::from_millis(180));
    let recovered = sup
        .dispatch(&make_cmd("o6", "ext_echo", "site_b", json!({})), "site_b")
        .unwrap();
    assert_eq!(recovered.status, "ok", "expected recovery after cooldown: {:?}", recovered.error);
    assert_eq!(sup.status()["extensions"][0]["state"], "healthy");

    // Oneshot max_concurrent=1 rejects concurrent overflow cleanly
    let conc_dir = build_signed_ext(
        tmp.path(),
        "conc_oneshot",
        "oneshot",
        &["ext_hang", "ext_echo"],
        "  max_memory_mb: 64\n  timeout_ms: 250\n  max_concurrent: 1\n",
        &seed,
    );
    let sup2 = std::sync::Arc::new(
        ExtensionSupervisor::with_pubkey_ephemeral(pubkey)
            .unwrap()
            .with_circuit_policy(5, Duration::from_secs(1)),
    );
    sup2.load_extension_dir(&conc_dir, &HashSet::new()).unwrap();
    let sup2_bg = std::sync::Arc::clone(&sup2);
    let t = std::thread::spawn(move || {
        sup2_bg
            .dispatch(&make_cmd("h1", "ext_hang", "site_b", json!({})), "site_b")
            .unwrap()
    });
    std::thread::sleep(Duration::from_millis(40));
    let overflow = sup2
        .dispatch(&make_cmd("h2", "ext_echo", "site_b", json!({})), "site_b")
        .unwrap();
    let _ = t.join();
    // Either h2 timed out waiting for the 1 concurrency slot, or succeeded right after h1 was killed;
    // when it fails under contention, the message must be the concurrency limit error.
    if overflow.status != "ok" {
        assert!(
            overflow
                .error
                .as_deref()
                .unwrap_or("")
                .contains("concurrency limit"),
            "unexpected overflow error: {:?}",
            overflow.error
        );
    }
}

#[test]
fn pq_hybrid_extension_verification_and_standalone_cms_worker_out_of_process() {
    use gnode::ext_verify::{sign_worker_extension, sign_worker_extension_pq, verify_worker_extension_hybrid};
    use gnode::pq_crypto::mldsa65_generate;

    let tmp = tempfile::tempdir().unwrap();
    let ed_seed = [0x91u8; 32];
    let ed_pk = SigningKey::from_bytes(&ed_seed).verifying_key().to_bytes();
    let (pq_seed, pq_pk) = mldsa65_generate();

    // 1. Verify hybrid Ed25519 + ML-DSA-65 signing & tamper rejection on a v2 worker extension
    let ext_dir = build_signed_ext(
        tmp.path(),
        "pq_verified_ext",
        "persistent",
        &["ext_echo"],
        "  max_memory_mb: 64\n  timeout_ms: 500\n",
        &ed_seed,
    );
    // Missing extension.pq.sig must fail closed
    assert!(verify_worker_extension_hybrid(&ext_dir, &ed_pk, &pq_pk).is_err());

    let pq_sig = sign_worker_extension_pq(&ext_dir, &pq_seed).unwrap();
    std::fs::write(ext_dir.join("extension.pq.sig"), &pq_sig).unwrap();
    let verified = verify_worker_extension_hybrid(&ext_dir, &ed_pk, &pq_pk).unwrap();
    assert_eq!(verified.name, "pq_verified_ext");

    // Tampering 1 byte of PQ sig must fail closed
    let mut bad_pq = pq_sig.clone();
    bad_pq[42] ^= 0xFF;
    std::fs::write(ext_dir.join("extension.pq.sig"), &bad_pq).unwrap();
    assert!(verify_worker_extension_hybrid(&ext_dir, &ed_pk, &pq_pk).is_err());

    // 2. If standalone gnode-cms-worker release binary is built in sibling pro/gNode/gNode-CMS/worker,
    //    load & run Tera rendering + format detection strictly out-of-process from Tera-free gNode!
    let cms_bin = std::path::Path::new("/home/august/gh/pro/gNode/gNode-CMS/worker/target/release/gnode-cms-worker");
    if cms_bin.is_file() {
        let cms_dir = tmp.path().join("cms_standalone");
        std::fs::create_dir_all(cms_dir.join("bin")).unwrap();
        let dst_bin = cms_dir.join("bin/gnode-cms-worker");
        std::fs::copy(cms_bin, &dst_bin).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dst_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let manifest = r#"format_version: 2
name: cms_standalone
version: "2.0.0"
description: "Standalone out-of-process Tera + CSS/JS CMS worker"
worker_binary: bin/gnode-cms-worker
worker_mode: persistent
enabled: true
commands:
  - render_string
  - detect_format
  - convert_format
limits:
  max_memory_mb: 256
  max_cpu_secs: 5
  timeout_ms: 2000
  max_output_bytes: 1048576
"#;
        std::fs::write(cms_dir.join("extension.yaml"), manifest).unwrap();
        let sig = sign_worker_extension(&cms_dir, &ed_seed).unwrap();
        std::fs::write(cms_dir.join("extension.sig"), sig).unwrap();
        let cms_pq = sign_worker_extension_pq(&cms_dir, &pq_seed).unwrap();
        std::fs::write(cms_dir.join("extension.pq.sig"), cms_pq).unwrap();

        assert!(verify_worker_extension_hybrid(&cms_dir, &ed_pk, &pq_pk).is_ok());

        let sup = ExtensionSupervisor::with_pubkey(tmp.path().join("stage_cms"), ed_pk).unwrap();
        sup.load_extension_dir(&cms_dir, &HashSet::new()).unwrap();

        // Tera render_string runs strictly out-of-process with autoescape
        let rendered = sup
            .dispatch(
                &make_cmd(
                    "cms1",
                    "render_string",
                    "site_a",
                    json!({
                        "template": "Hello {{ name }}!",
                        "variables": { "name": "<Geodineum>" }
                    }),
                ),
                "site_a",
            )
            .unwrap();
        assert_eq!(rendered.status, "ok", "render_string failed: {:?}", rendered.error);
        let html = rendered.result.as_ref().unwrap()["html"].as_str().unwrap();
        assert!(html.contains("&lt;Geodineum&gt;"), "autoescape expected, got: {}", html);

        // get_env must be blocked inside standalone worker
        let blocked = sup
            .dispatch(
                &make_cmd(
                    "cms2",
                    "render_string",
                    "site_a",
                    json!({ "template": "{{ get_env(name='PATH') }}" }),
                ),
                "site_a",
            )
            .unwrap();
        assert_ne!(blocked.status, "ok", "get_env must be refused inside CMS worker");
    }
}

#[test]
fn versioned_author_keyset_rotation_sunset_revocation_and_standalone_money_worker() {
    use gnode::ext_author::{AuthorKeyEntry, AuthorKeyStatus};
    use gnode::ext_verify::{
        sign_worker_extension, sign_worker_extension_pq, verify_worker_extension_with_keyset,
    };
    use gnode::pq_crypto::mldsa65_generate;

    let tmp = tempfile::tempdir().unwrap();
    let old_seed = [0x11u8; 32];
    let old_pk = SigningKey::from_bytes(&old_seed).verifying_key().to_bytes();
    let new_seed = [0x22u8; 32];
    let new_pk = SigningKey::from_bytes(&new_seed).verifying_key().to_bytes();
    let (new_pq_seed, new_pq_pk) = mldsa65_generate();
    let rev_seed = [0x33u8; 32];
    let rev_pk = SigningKey::from_bytes(&rev_seed).verifying_key().to_bytes();

    // Leak into 'static for test keyset slice (tiny test-only 1952B allocation).
    let new_pq_pk_static: &'static [u8] = Box::leak(new_pq_pk.into_boxed_slice());

    let keyset = [
        AuthorKeyEntry {
            key_id: "key-old",
            ed25519_pubkey: old_pk,
            mldsa65_pubkey: None,
            status: AuthorKeyStatus::Deprecated {
                sunset_epoch_s: Some(2_000),
            },
        },
        AuthorKeyEntry {
            key_id: "key-new-pq",
            ed25519_pubkey: new_pk,
            mldsa65_pubkey: Some(new_pq_pk_static),
            status: AuthorKeyStatus::Active,
        },
        AuthorKeyEntry {
            key_id: "key-revoked",
            ed25519_pubkey: rev_pk,
            mldsa65_pubkey: None,
            status: AuthorKeyStatus::Revoked,
        },
    ];

    // 1. Old key passes before sunset (t=1500), fails at/after sunset (t=2000)
    let old_ext = build_signed_ext(
        tmp.path(),
        "rot_old",
        "persistent",
        &["ext_echo"],
        "  max_memory_mb: 64\n  timeout_ms: 500\n",
        &old_seed,
    );
    assert!(verify_worker_extension_with_keyset(&old_ext, &keyset, 1_500, false).is_ok());
    assert!(verify_worker_extension_with_keyset(&old_ext, &keyset, 2_000, false).is_err());

    // 2. Revoked key always fails closed
    let rev_ext = build_signed_ext(
        tmp.path(),
        "rot_revoked",
        "persistent",
        &["ext_echo"],
        "  max_memory_mb: 64\n  timeout_ms: 500\n",
        &rev_seed,
    );
    assert!(verify_worker_extension_with_keyset(&rev_ext, &keyset, 1_500, false).is_err());

    // 3. New key with require_pq=true fails without extension.pq.sig, passes once signed
    let new_ext = build_signed_ext(
        tmp.path(),
        "rot_new_pq",
        "persistent",
        &["ext_echo"],
        "  max_memory_mb: 64\n  timeout_ms: 500\n",
        &new_seed,
    );
    assert!(verify_worker_extension_with_keyset(&new_ext, &keyset, 2_500, true).is_err());
    let pq_sig = sign_worker_extension_pq(&new_ext, &new_pq_seed).unwrap();
    std::fs::write(new_ext.join("extension.pq.sig"), pq_sig).unwrap();
    assert!(verify_worker_extension_with_keyset(&new_ext, &keyset, 2_500, true).is_ok());

    // 4. If standalone gnode-money-worker binary is present, run live exact Q64.64 money_sum out-of-process!
    let money_bin = std::path::Path::new("/home/august/gh/pro/gNode/gNode-MONEY/worker/target/release/gnode-money-worker");
    if money_bin.is_file() {
        let mdir = tmp.path().join("money_standalone");
        std::fs::create_dir_all(mdir.join("bin")).unwrap();
        let dst = mdir.join("bin/gnode-money-worker");
        std::fs::copy(money_bin, &dst).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let manifest = r#"format_version: 2
name: money_standalone
version: "2.0.0"
description: "Standalone out-of-process g_math 0.8.0 money worker"
worker_binary: bin/gnode-money-worker
worker_mode: persistent
enabled: true
commands:
  - money_parse
  - money_sum
  - money_lines
  - money_allocate
limits:
  max_memory_mb: 128
  max_cpu_secs: 5
  timeout_ms: 2000
  max_output_bytes: 1048576
"#;
        std::fs::write(mdir.join("extension.yaml"), manifest).unwrap();
        let sig = sign_worker_extension(&mdir, &new_seed).unwrap();
        std::fs::write(mdir.join("extension.sig"), sig).unwrap();
        let pq_sig = sign_worker_extension_pq(&mdir, &new_pq_seed).unwrap();
        std::fs::write(mdir.join("extension.pq.sig"), pq_sig).unwrap();

        assert!(verify_worker_extension_with_keyset(&mdir, &keyset, 2_500, true).is_ok());
        let sup = ExtensionSupervisor::with_pubkey(tmp.path().join("stage_money"), new_pk).unwrap();
        sup.load_extension_dir(&mdir, &HashSet::new()).unwrap();

        let sum = sup
            .dispatch(
                &make_cmd(
                    "m1",
                    "money_sum",
                    "pearlforming_com",
                    json!({ "values": ["12.34", "0.66", "100.00"], "currency": "EUR" }),
                ),
                "pearlforming_com",
            )
            .unwrap();
        assert_eq!(sum.status, "ok", "money_sum failed: {:?}", sum.error);
        let res = sum.result.unwrap();
        let total = res
            .get("sum")
            .or_else(|| res.get("total"))
            .or_else(|| res.get("formatted"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        assert_eq!(total, "113.00", "exact decimal sum expected, got: {}", res);
    }
}
