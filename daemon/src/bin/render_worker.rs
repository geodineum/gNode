//! Isolated OS-process Tera template render worker for `gNode`.
//!
//! Spawned by `template_renderer::run_isolated_render` under kernel resource
//! limits (`prlimit --as=... --stack=... --cpu=... --nofile=...`) and a clean
//! environment (`env_clear()`).
//!
//! Security properties:
//! - Runs outside `gnode-daemon`'s address space: a recursive Tera macro stack
//!   overflow (`SIGSEGV`) or memory bomb (`RLIMIT_AS` OOM) terminates ONLY
//!   this short-lived child process; the daemon stays alive at ~25 MB RSS.
//! - Receives ONLY the requesting tenant's template closure on `stdin` — no
//!   other tenant's templates, no ValKey credentials, no sockets, no files.
//! - Enforces `get_env` removal, capped `range()` steps, and hard output cap.

use std::collections::HashMap;
use std::io::{self, Read, Write};

use serde::Deserialize;
use tera::{Context, Tera};

const MAX_STDIN_BYTES: u64 = 4 * 1024 * 1024;
const MAX_RANGE_STEPS: i64 = 10_000;

#[derive(Deserialize)]
struct RenderRequest {
    templates: HashMap<String, String>,
    template_id: String,
    variables: serde_json::Value,
    max_output_bytes: usize,
}

fn disable_dangerous_builtins(tera: &mut Tera) {
    tera.register_function(
        "get_env",
        |_: &HashMap<String, tera::Value>| -> tera::Result<tera::Value> {
            Err(tera::Error::msg("get_env is not available in templates"))
        },
    );
    tera.register_function(
        "range",
        |args: &HashMap<String, tera::Value>| -> tera::Result<tera::Value> {
            let end = args
                .get("end")
                .and_then(|v| v.as_i64())
                .ok_or_else(|| tera::Error::msg("range() requires an integer `end` argument"))?;
            let start = args.get("start").and_then(|v| v.as_i64()).unwrap_or(0);
            let step = args.get("step_by").and_then(|v| v.as_i64()).unwrap_or(1);
            if step <= 0 {
                return Err(tera::Error::msg("range() `step_by` must be > 0"));
            }
            if end <= start {
                return Ok(tera::Value::Array(Vec::new()));
            }
            let span = end.saturating_sub(start);
            let count = (span - 1) / step + 1;
            if count > MAX_RANGE_STEPS {
                return Err(tera::Error::msg(format!(
                    "range() step count {} exceeds limit {}",
                    count, MAX_RANGE_STEPS
                )));
            }
            let mut out = Vec::with_capacity(count as usize);
            let mut cur = start;
            while cur < end {
                out.push(tera::Value::from(cur));
                cur = match cur.checked_add(step) {
                    Some(next) => next,
                    None => break,
                };
            }
            Ok(tera::Value::Array(out))
        },
    );
}

fn run() -> Result<String, (&'static str, String)> {
    let mut raw = Vec::new();
    io::stdin()
        .take(MAX_STDIN_BYTES + 1)
        .read_to_end(&mut raw)
        .map_err(|e| ("io", format!("failed to read worker stdin: {}", e)))?;
    if raw.len() as u64 > MAX_STDIN_BYTES {
        return Err(("limit", "render worker input exceeds limit".to_string()));
    }

    let req: RenderRequest = serde_json::from_slice(&raw)
        .map_err(|e| ("syntax", format!("invalid render worker request: {}", e)))?;

    let context = Context::from_serialize(&req.variables)
        .map_err(|e| ("syntax", format!("Failed to build template context: {}", e)))?;

    let mut tera = Tera::default();
    disable_dangerous_builtins(&mut tera);
    tera.autoescape_on(vec![".html", ".htm", ".xml"]);

    let mut pairs: Vec<(&str, &str)> = req
        .templates
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    // Deterministic registration order for reproducible error reporting.
    pairs.sort_by_key(|(k, _)| *k);

    tera.add_raw_templates(pairs)
        .map_err(|e| ("syntax", format!("Failed to parse template: {}", e)))?;

    let rendered = tera.render(&req.template_id, &context).map_err(|e| {
        let msg = e.to_string();
        if msg.contains("variable") && msg.contains("not found") {
            ("undef", msg)
        } else if msg.contains("recursion") {
            ("limit", msg)
        } else {
            ("syntax", msg)
        }
    })?;

    if rendered.len() > req.max_output_bytes {
        return Err((
            "limit",
            format!(
                "render output size {} exceeds {} byte limit",
                rendered.len(),
                req.max_output_bytes
            ),
        ));
    }

    Ok(rendered)
}

fn main() {
    match run() {
        Ok(html) => {
            if io::stdout().write_all(html.as_bytes()).is_err() {
                std::process::exit(3);
            }
        }
        Err((kind, msg)) => {
            let _ = writeln!(io::stderr(), "{}:{}", kind, msg);
            std::process::exit(2);
        }
    }
}
