//! Reference out-of-process `gnode-ext-ipc-v1` extension worker binary.
//!
//! Speaks NDJSON over `stdin`/`stdout` (one request JSON line -> one response
//! JSON line), runs cleanly in both `persistent` and `oneshot` supervisor modes,
//! and exposes deterministic diagnostic/adversarial handlers for testing kernel
//! isolation (`ext_echo`, `ext_env_probe`, `ext_error`, `ext_crash_abort`,
//! `ext_oom_bomb`, `ext_hang`, `ext_oversized_output`).

use std::io::{self, BufRead, Write};
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
struct Request {
    protocol: String,
    id: String,
    command: String,
    site_id: String,
    #[serde(default)]
    parameters: Value,
}

fn handle(req: &Request) -> Value {
    if req.protocol != "gnode-ext-ipc-v1" {
        return json!({
            "id": req.id,
            "status": "error",
            "error": format!("unsupported protocol: {}", req.protocol),
        });
    }
    match req.command.to_ascii_lowercase().as_str() {
        "ext_echo" => json!({
            "id": req.id,
            "status": "ok",
            "result": {
                "pid": std::process::id(),
                "site_id": req.site_id,
                "parameters": req.parameters,
            }
        }),
        "ext_env_probe" => {
            let mut keys: Vec<String> = std::env::vars().map(|(k, _)| k).collect();
            keys.sort();
            json!({
                "id": req.id,
                "status": "ok",
                "result": {
                    "env_keys": keys,
                    "ext_name": std::env::var("GNODE_EXT_NAME").ok(),
                    "ext_protocol": std::env::var("GNODE_EXT_PROTOCOL").ok(),
                }
            })
        }
        "ext_error" => json!({
            "id": req.id,
            "status": "error",
            "error": "expected logical extension error",
        }),
        "ext_crash_abort" => {
            std::process::abort();
        }
        "ext_oom_bomb" => {
            // Allocate 256 MiB in 4 MiB chunks to trigger kernel RLIMIT_AS abort.
            let mut chunks: Vec<Vec<u8>> = Vec::new();
            for _ in 0..64 {
                let mut v = vec![0xA5u8; 4 * 1024 * 1024];
                v[0] = 1;
                chunks.push(v);
            }
            json!({
                "id": req.id,
                "status": "ok",
                "result": { "allocated_chunks": chunks.len() }
            })
        }
        "ext_hang" => {
            std::thread::sleep(Duration::from_secs(30));
            json!({ "id": req.id, "status": "ok", "result": "woke" })
        }
        "ext_oversized_output" => {
            let blob = "X".repeat(256 * 1024);
            json!({
                "id": req.id,
                "status": "ok",
                "result": { "blob": blob }
            })
        }
        other => json!({
            "id": req.id,
            "status": "error",
            "error": format!("unknown worker command: {}", other),
        }),
    }
}

fn main() {
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<Request>(&line) {
            Ok(req) => handle(&req),
            Err(e) => json!({
                "id": "",
                "status": "error",
                "error": format!("invalid request JSON: {}", e),
            }),
        };
        let Ok(encoded) = serde_json::to_string(&resp) else {
            break;
        };
        if writeln!(stdout, "{}", encoded).is_err() || stdout.flush().is_err() {
            break;
        }
    }
}
