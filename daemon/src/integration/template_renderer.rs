//! Template Rendering Module
//!
//! This module provides runtime template registration and rendering using the Tera template engine.
//! Template include-dependencies are tracked in a dedicated daemon-local graph (`TEMPLATE_DEPS`)
//! for circular-include detection and transitive cache invalidation.
//!
//! # Architecture
//!
//! - **Tera Engine Singleton**: Thread-safe singleton using `lazy_static!` and `Arc<RwLock<Tera>>`
//! - **Dependency Graph**: `TEMPLATE_DEPS` maps `template_id -> [included template_ids]`
//! - **Cycle Detection**: `template_include_cycle()` rejects circular includes at registration
//! - **Security**: Auto-escaping enabled by default, sandboxed execution (no file access)
//!
//! # Design note
//!
//! This dependency graph is LOCAL cache-management state, deliberately decoupled from the
//! service-discovery topology: templates are not service-topology entities, and template
//! rendering carries no dependency on the (retired) in-memory `GeometricTopology`.
//!
//! # Example
//!
//! ```rust,ignore
//! use gnode::integration::template_renderer::{register_template, render_template};
//! use serde_json::json;
//!
//! // Register a template (automatically tracked in topology)
//! register_template("greeting", "<h1>Hello {{ name }}!</h1>", &config)?;
//!
//! // Render with variables
//! let output = render_template("greeting", &json!({"name": "World"}), &config)?;
//! // Output: "<h1>Hello World!</h1>"
//! ```

use lazy_static::lazy_static;
use regex::Regex;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::{Command as ProcessCommand, Stdio};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};
use tera::Tera;

/// Maximum template render time (P4AF001 fix)
const RENDER_TIMEOUT_SECS: u64 = 5;
/// Maximum ad-hoc `render_string` execution time (audit #6: prevents tenant DoS)
const RENDER_STRING_TIMEOUT_MS: u64 = 500;
/// Maximum template source size accepted by `render_string` / registration (256 KiB)
const MAX_RENDER_STRING_TEMPLATE_BYTES: usize = 256 * 1024;
/// Maximum serialized variables size accepted by template renders (1 MiB)
const MAX_RENDER_STRING_VARS_BYTES: usize = 1024 * 1024;
/// Maximum rendered HTML output size accepted from any template render (4 MiB)
const MAX_RENDER_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
/// Maximum aggregate template closure size sent to a render worker (2 MiB)
const MAX_TEMPLATE_CLOSURE_BYTES: usize = 2 * 1024 * 1024;
/// Maximum steps permitted in Tera's `range()` helper per call
const MAX_RANGE_STEPS: i64 = 10_000;
/// Maximum nested `{% for %}` loop depth permitted in tenant templates
const MAX_AD_HOC_FOR_DEPTH: usize = 2;
/// Maximum concurrent in-flight isolated render worker processes
const MAX_CONCURRENT_AD_HOC_RENDERS: usize = 8;
/// Separator between `site_id` and template ID in internal Tera/dependency keys.
/// Because `|` is forbidden in `site_id`, `{site}|{bare}` is mathematically
/// injective even when `site_id` ends with `_` (e.g. `"foo_|bar"` vs `"foo|_bar"`).
pub const TEMPLATE_KEY_SEP: &str = "|";
/// Kernel resource ceilings enforced via `prlimit` on each `gnode-render-worker`.
const WORKER_RLIMIT_AS: &str = "67108864"; // 64 MiB virtual address space
const WORKER_RLIMIT_STACK: &str = "2097152"; // 2 MiB stack
const WORKER_RLIMIT_CPU: &str = "2"; // 2 seconds CPU time
const WORKER_RLIMIT_NOFILE: &str = "16"; // 16 file descriptors
const WORKER_RLIMIT_CORE: &str = "0"; // disable core dumps on intentional abort
const WORKER_STDERR_CAP: u64 = 8192;

lazy_static! {
    static ref AD_HOC_RENDER_SLOTS: (Mutex<usize>, Condvar) = (Mutex::new(0), Condvar::new());
}

struct AdHocRenderSlot;

impl AdHocRenderSlot {
    fn acquire(deadline: Instant) -> Result<Self, TemplateError> {
        let (lock, cvar) = &*AD_HOC_RENDER_SLOTS;
        let mut in_flight = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *in_flight >= MAX_CONCURRENT_AD_HOC_RENDERS {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return Err(TemplateError::ExecutionLimit(format!(
                    "render_string concurrency budget ({}) exhausted",
                    MAX_CONCURRENT_AD_HOC_RENDERS
                )));
            };
            let (guard, timeout) = cvar
                .wait_timeout(in_flight, remaining)
                .unwrap_or_else(|e| e.into_inner());
            in_flight = guard;
            if timeout.timed_out() && *in_flight >= MAX_CONCURRENT_AD_HOC_RENDERS {
                return Err(TemplateError::ExecutionLimit(format!(
                    "render_string concurrency budget ({}) exhausted",
                    MAX_CONCURRENT_AD_HOC_RENDERS
                )));
            }
        }
        *in_flight += 1;
        Ok(AdHocRenderSlot)
    }
}

impl Drop for AdHocRenderSlot {
    fn drop(&mut self) {
        let (lock, cvar) = &*AD_HOC_RENDER_SLOTS;
        let mut in_flight = lock.lock().unwrap_or_else(|e| e.into_inner());
        *in_flight = in_flight.saturating_sub(1);
        cvar.notify_one();
    }
}

use crate::config::GNodeSettings;
use crate::integration::connection_manager::with_connection;
use crate::integration::error_handlings::{IntegrationError, IntegrationResult, IntegrationErrorKind};

/// Errors specific to template rendering operations
#[derive(Debug, Clone)]
pub enum TemplateError {
    /// Template not found in registry or ValKey
    NotFound(String),
    /// Template syntax error (invalid Tera syntax)
    SyntaxError(String),
    /// Variable undefined in context
    UndefinedVariable(String),
    /// Rendering timeout or recursion limit exceeded
    ExecutionLimit(String),
    /// Failed to compile template
    CompilationFailed(String),
    /// Failed to register template
    RegistrationFailed(String),
    /// Failed to retrieve template from ValKey
    StorageError(String),
    /// Invalid template ID or content
    ValidationError(String),
    /// Circular dependency detected
    CyclicDependency(String),
}

impl std::fmt::Display for TemplateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TemplateError::NotFound(id) => write!(f, "Template not found: {}", id),
            TemplateError::SyntaxError(msg) => write!(f, "Template syntax error: {}", msg),
            TemplateError::UndefinedVariable(var) => write!(f, "Undefined variable: {}", var),
            TemplateError::ExecutionLimit(msg) => write!(f, "Execution limit exceeded: {}", msg),
            TemplateError::CompilationFailed(msg) => write!(f, "Template compilation failed: {}", msg),
            TemplateError::RegistrationFailed(msg) => write!(f, "Template registration failed: {}", msg),
            TemplateError::StorageError(msg) => write!(f, "Storage error: {}", msg),
            TemplateError::ValidationError(msg) => write!(f, "Validation error: {}", msg),
            TemplateError::CyclicDependency(msg) => write!(f, "Cyclic dependency: {}", msg),
        }
    }
}

impl std::error::Error for TemplateError {}

impl From<TemplateError> for IntegrationError {
    fn from(err: TemplateError) -> Self {
        IntegrationError::new(IntegrationErrorKind::ScriptExecution, err.to_string())
    }
}

impl From<crate::GeometricError> for TemplateError {
    fn from(err: crate::GeometricError) -> Self {
        match err {
            crate::GeometricError::InvalidState(msg) if msg.contains("Circular dependency") => {
                TemplateError::CyclicDependency(msg)
            }
            _ => TemplateError::RegistrationFailed(err.to_string()),
        }
    }
}

/// Templates come from tenants: block `get_env` (daemon secrets) and cap
/// `range()` iterations so a tenant template cannot spin CPU/RAM indefinitely.
fn no_environment(tera: &mut Tera) {
    tera.register_function("get_env", |_: &std::collections::HashMap<String, tera::Value>| -> tera::Result<tera::Value> {
        Err(tera::Error::msg("get_env is not available in templates"))
    });
    tera.register_function("range", |args: &std::collections::HashMap<String, tera::Value>| -> tera::Result<tera::Value> {
        let start = args.get("start").and_then(|v| v.as_i64()).unwrap_or(0);
        let end = args
            .get("end")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| tera::Error::msg("range() requires an integer `end` argument"))?;
        let step_by = args.get("step_by").and_then(|v| v.as_i64()).unwrap_or(1);
        if step_by <= 0 {
            return Err(tera::Error::msg("range() `step_by` must be > 0"));
        }
        if end <= start {
            return Ok(tera::Value::Array(Vec::new()));
        }
        let span = end.saturating_sub(start);
        let count = (span - 1) / step_by + 1;
        if count > MAX_RANGE_STEPS {
            return Err(tera::Error::msg(format!(
                "range() length {} exceeds maximum allowed {}",
                count, MAX_RANGE_STEPS
            )));
        }
        let mut out = Vec::with_capacity(count as usize);
        let mut cur = start;
        while cur < end {
            out.push(tera::Value::from(cur));
            cur = cur.saturating_add(step_by);
        }
        Ok(tera::Value::Array(out))
    });
}

/// Measure maximum `{% for %}` nesting depth in a template string.
fn max_for_loop_depth(template: &str) -> usize {
    lazy_static! {
        static ref FOR_TAG: Regex = Regex::new(r"\{%[-+]?\s*(for|endfor)\b").unwrap();
    }
    let mut depth = 0usize;
    let mut max_depth = 0usize;
    for cap in FOR_TAG.captures_iter(template) {
        if &cap[1] == "for" {
            depth += 1;
            max_depth = max_depth.max(depth);
        } else {
            depth = depth.saturating_sub(1);
        }
    }
    max_depth
}

/// Detect direct or mutual recursive Tera macro definitions (`{% macro a() %}{{ self::a() }}{% endmacro %}`).
///
/// Serves as fast static defense-in-depth in front of the OS-process isolated
/// `gnode-render-worker` (`RLIMIT_STACK=2 MiB`).
fn has_recursive_macro(template: &str) -> bool {
    lazy_static! {
        static ref MACRO_TAG: Regex = Regex::new(
            r"\{%[-+]?\s*(?:(macro)\s+([A-Za-z_][A-Za-z0-9_]*)\b|(endmacro)\b)"
        )
        .unwrap();
        static ref MACRO_CALL: Regex = Regex::new(r"::\s*([A-Za-z_][A-Za-z0-9_]*)\s*\(").unwrap();
    }

    let mut macro_spans: Vec<(String, usize, usize)> = Vec::new();
    let mut current: Option<(String, usize)> = None;

    for cap in MACRO_TAG.captures_iter(template) {
        let m = cap.get(0).unwrap();
        if cap.get(1).is_some() {
            let name = cap[2].to_string();
            current = Some((name, m.end()));
        } else if cap.get(3).is_some() {
            if let Some((name, body_start)) = current.take() {
                macro_spans.push((name, body_start, m.start()));
            }
        }
    }
    if let Some((name, body_start)) = current.take() {
        macro_spans.push((name, body_start, template.len()));
    }

    if macro_spans.is_empty() {
        return false;
    }

    let mut edges: HashMap<&str, Vec<String>> = HashMap::new();
    for (name, start, end) in &macro_spans {
        let body = &template[*start..*end];
        let callees: Vec<String> = MACRO_CALL
            .captures_iter(body)
            .map(|c| c[1].to_string())
            .collect();
        edges.entry(name.as_str()).or_default().extend(callees);
    }

    // Standard 3-color DFS cycle detection across defined macros.
    let mut state: HashMap<&str, u8> = HashMap::new();
    fn dfs<'a>(
        node: &'a str,
        edges: &HashMap<&'a str, Vec<String>>,
        state: &mut HashMap<&'a str, u8>,
    ) -> bool {
        state.insert(node, 1);
        if let Some(callees) = edges.get(node) {
            for callee in callees {
                if let Some((&target, _)) = edges.get_key_value(callee.as_str()) {
                    match state.get(target).copied().unwrap_or(0) {
                        1 => return true,
                        0 => {
                            if dfs(target, edges, state) {
                                return true;
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        state.insert(node, 2);
        false
    }

    for &name in edges.keys() {
        if state.get(name).copied().unwrap_or(0) == 0 && dfs(name, &edges, &mut state) {
            return true;
        }
    }
    false
}

/// Measure maximum delimiter/expression nesting (`(`, `[`, `{`) in a template
/// so a crafted payload with thousands of nested expressions cannot overflow
/// Tera's recursive-descent parser stack before entering the isolated worker.
fn max_expr_nesting_depth(template: &str) -> usize {
    let mut depth = 0usize;
    let mut max_depth = 0usize;
    for b in template.bytes() {
        match b {
            b'(' | b'[' => {
                depth += 1;
                max_depth = max_depth.max(depth);
            }
            b')' | b']' => {
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
    }
    max_depth
}

/// Apply uniform static DoS guards to both registered and ad-hoc templates.
fn validate_template_safety(content: &str) -> Result<(), TemplateError> {
    if content.len() > MAX_RENDER_STRING_TEMPLATE_BYTES {
        return Err(TemplateError::ExecutionLimit(format!(
            "template size {} exceeds {} byte limit",
            content.len(),
            MAX_RENDER_STRING_TEMPLATE_BYTES
        )));
    }
    let for_depth = max_for_loop_depth(content);
    if for_depth > MAX_AD_HOC_FOR_DEPTH {
        return Err(TemplateError::ExecutionLimit(format!(
            "template nested loop depth {} exceeds limit {}",
            for_depth, MAX_AD_HOC_FOR_DEPTH
        )));
    }
    let expr_depth = max_expr_nesting_depth(content);
    if expr_depth > 32 {
        return Err(TemplateError::ExecutionLimit(format!(
            "template expression nesting depth {} exceeds limit 32",
            expr_depth
        )));
    }
    if has_recursive_macro(content) {
        return Err(TemplateError::ExecutionLimit(
            "recursive Tera macro definition is not permitted".to_string(),
        ));
    }
    Ok(())
}

/// Enforce the serialized variables payload cap uniformly across all render paths.
fn validate_variables_size(variables: &Value) -> Result<(), TemplateError> {
    let vars_len = serde_json::to_string(variables).map(|s| s.len()).unwrap_or(0);
    if vars_len > MAX_RENDER_STRING_VARS_BYTES {
        return Err(TemplateError::ExecutionLimit(format!(
            "template variables size {} exceeds {} byte limit",
            vars_len, MAX_RENDER_STRING_VARS_BYTES
        )));
    }
    Ok(())
}

// Thread-safe singleton Tera engine instance (used for compile-time syntax validation)
lazy_static! {
    static ref TERA_ENGINE: Arc<RwLock<Tera>> = {
        let mut tera = Tera::default();
        no_environment(&mut tera);
        tera.autoescape_on(vec![".html", ".htm", ".xml"]);
        Arc::new(RwLock::new(tera))
    };
}

// Daemon-local template include-graph: `template_id -> [included/extended/imported template_ids]`.
// Drives circular-include detection at registration, transitive cache invalidation,
// and per-tenant closure extraction for isolated OS-process rendering.
lazy_static! {
    static ref TEMPLATE_DEPS: RwLock<HashMap<String, Vec<String>>> = RwLock::new(HashMap::new());
    static ref TEMPLATE_SOURCES: RwLock<HashMap<String, String>> = RwLock::new(HashMap::new());
}

/// Locate the `gnode-render-worker` binary without ever falling back to in-process execution.
fn find_render_worker_binary() -> Result<PathBuf, TemplateError> {
    if let Some(p) = std::env::var_os("GNODE_RENDER_WORKER_BIN") {
        let pb = PathBuf::from(p);
        if pb.is_file() {
            return Ok(pb);
        }
    }
    if let Some(p) = std::env::var_os("CARGO_BIN_EXE_gnode-render-worker") {
        let pb = PathBuf::from(p);
        if pb.is_file() {
            return Ok(pb);
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            let sibling = dir.join("gnode-render-worker");
            if sibling.is_file() {
                return Ok(sibling);
            }
            // During `cargo test`, test binaries live in `target/<profile>/deps/`,
            // while binaries live in `target/<profile>/`.
            if let Some(parent) = dir.parent() {
                let up = parent.join("gnode-render-worker");
                if up.is_file() {
                    return Ok(up);
                }
            }
        }
    }
    Err(TemplateError::ExecutionLimit(
        "gnode-render-worker binary not found (build --bin gnode-render-worker or set GNODE_RENDER_WORKER_BIN)"
            .to_string(),
    ))
}

/// Execute a Tera render inside an isolated short-lived `gnode-render-worker`
/// OS process bounded by kernel `prlimit` ceilings (`RLIMIT_AS`, `RLIMIT_STACK`,
/// `RLIMIT_CPU`, `RLIMIT_NOFILE`, `RLIMIT_CORE=0`), `env_clear()`, and a hard
/// `SIGKILL` wall-clock timeout.
fn run_isolated_render(
    templates: HashMap<String, String>,
    template_id: &str,
    variables: &Value,
    timeout: Duration,
    max_output_bytes: usize,
) -> IntegrationResult<String> {
    let payload = serde_json::json!({
        "templates": templates,
        "template_id": template_id,
        "variables": variables,
        "max_output_bytes": max_output_bytes,
    });
    let payload_bytes = serde_json::to_vec(&payload).map_err(|e| {
        IntegrationError::new(
            IntegrationErrorKind::ScriptExecution,
            format!("Failed to serialize render worker request: {}", e),
        )
    })?;
    let worker_bin = find_render_worker_binary().map_err(IntegrationError::from)?;
    let deadline = Instant::now() + timeout;

    let execute = move || -> IntegrationResult<String> {
        let _slot = AdHocRenderSlot::acquire(deadline).map_err(IntegrationError::from)?;

        let mut cmd = if std::path::Path::new("/usr/bin/prlimit").is_file() {
            let mut c = ProcessCommand::new("/usr/bin/prlimit");
            c.args([
                &format!("--as={}", WORKER_RLIMIT_AS),
                &format!("--stack={}", WORKER_RLIMIT_STACK),
                &format!("--cpu={}", WORKER_RLIMIT_CPU),
                &format!("--nofile={}", WORKER_RLIMIT_NOFILE),
                &format!("--core={}", WORKER_RLIMIT_CORE),
                "--",
            ]);
            c.arg(&worker_bin);
            c
        } else {
            ProcessCommand::new(&worker_bin)
        };

        cmd.env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = cmd.spawn().map_err(|e| {
            TemplateError::ExecutionLimit(format!("failed to spawn render worker: {}", e))
        })?;

        let mut stdin = child.stdin.take();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        let writer = thread::spawn(move || {
            if let Some(mut s) = stdin.take() {
                let _ = s.write_all(&payload_bytes);
                let _ = s.flush();
            }
        });

        let out_cap = (max_output_bytes as u64).saturating_add(1);
        let stdout_reader = thread::spawn(move || -> Vec<u8> {
            let mut buf = Vec::new();
            if let Some(s) = stdout {
                let _ = s.take(out_cap).read_to_end(&mut buf);
            }
            buf
        });

        let stderr_reader = thread::spawn(move || -> Vec<u8> {
            let mut buf = Vec::new();
            if let Some(s) = stderr {
                let _ = s.take(WORKER_STDERR_CAP).read_to_end(&mut buf);
            }
            buf
        });

        let mut timed_out = false;
        let status = loop {
            match child.try_wait() {
                Ok(Some(st)) => break Some(st),
                Ok(None) => {
                    if Instant::now() >= deadline {
                        timed_out = true;
                        let _ = child.kill();
                        let _ = child.wait();
                        break None;
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
            }
        };

        let _ = writer.join();
        let out_bytes = stdout_reader.join().unwrap_or_default();
        let err_bytes = stderr_reader.join().unwrap_or_default();

        if timed_out {
            return Err(TemplateError::ExecutionLimit(format!(
                "template render exceeded {}ms execution budget (worker terminated)",
                timeout.as_millis()
            ))
            .into());
        }

        match status {
            Some(st) if st.success() => {
                if out_bytes.len() > max_output_bytes {
                    return Err(TemplateError::ExecutionLimit(format!(
                        "template output size {} exceeds {} byte limit",
                        out_bytes.len(),
                        max_output_bytes
                    ))
                    .into());
                }
                String::from_utf8(out_bytes).map_err(|e| {
                    TemplateError::SyntaxError(format!("render worker produced invalid UTF-8: {}", e))
                        .into()
                })
            }
            Some(st) if st.code() == Some(2) => {
                let err_text = String::from_utf8_lossy(&err_bytes).trim().to_string();
                let (kind, msg) = err_text.split_once(':').unwrap_or(("syntax", err_text.as_str()));
                let te = match kind {
                    "undef" => TemplateError::UndefinedVariable(msg.to_string()),
                    "limit" => TemplateError::ExecutionLimit(msg.to_string()),
                    _ => TemplateError::SyntaxError(msg.to_string()),
                };
                Err(te.into())
            }
            Some(st) => {
                let detail = match st.code() {
                    Some(c) => format!("exit code {}", c),
                    None => "signal termination (resource or recursion limit)".to_string(),
                };
                Err(TemplateError::ExecutionLimit(format!(
                    "template render worker aborted: {}",
                    detail
                ))
                .into())
            }
            None => Err(TemplateError::ExecutionLimit(
                "template render worker failed to complete".to_string(),
            )
            .into()),
        }
    };

    match tokio::runtime::Handle::try_current() {
        Ok(h) if matches!(h.runtime_flavor(), tokio::runtime::RuntimeFlavor::MultiThread) => {
            tokio::task::block_in_place(execute)
        }
        _ => execute(),
    }
}

/// Collect `scoped_root` and its transitive dependencies from `TEMPLATE_SOURCES`
/// so only the requesting tenant's template closure enters the isolated worker.
fn collect_template_closure(scoped_root: &str) -> Result<HashMap<String, String>, TemplateError> {
    let graph = TEMPLATE_DEPS
        .read()
        .map_err(|e| TemplateError::StorageError(format!("Failed to acquire template-deps lock: {}", e)))?;
    let sources = TEMPLATE_SOURCES
        .read()
        .map_err(|e| TemplateError::StorageError(format!("Failed to acquire template-sources lock: {}", e)))?;

    let mut closure = HashMap::new();
    let mut stack = vec![scoped_root.to_string()];
    let mut total_bytes = 0usize;

    while let Some(key) = stack.pop() {
        if closure.contains_key(&key) {
            continue;
        }
        if let Some(src) = sources.get(&key) {
            total_bytes = total_bytes.saturating_add(src.len());
            if total_bytes > MAX_TEMPLATE_CLOSURE_BYTES {
                return Err(TemplateError::ExecutionLimit(format!(
                    "template closure exceeds {} byte limit",
                    MAX_TEMPLATE_CLOSURE_BYTES
                )));
            }
            closure.insert(key.clone(), src.clone());
        } else if key == scoped_root {
            return Err(TemplateError::NotFound(scoped_root.to_string()));
        }
        if let Some(deps) = graph.get(&key) {
            for dep in deps {
                if !closure.contains_key(dep) {
                    stack.push(dep.clone());
                }
            }
        }
    }

    Ok(closure)
}

/// Return true if making `id` include `new_deps` would create a circular
/// include — i.e. some dependency already (transitively) includes `id`.
fn template_include_cycle(
    graph: &HashMap<String, Vec<String>>,
    id: &str,
    new_deps: &[String],
) -> bool {
    let mut stack: Vec<&str> = new_deps.iter().map(String::as_str).collect();
    let mut seen: HashSet<&str> = HashSet::new();
    while let Some(node) = stack.pop() {
        if node == id {
            return true;
        }
        if !seen.insert(node) {
            continue;
        }
        if let Some(children) = graph.get(node) {
            stack.extend(children.iter().map(String::as_str));
        }
    }
    false
}

/// Convert template ID to service ID for topology registration
///
/// # Arguments
///
/// * `template_id` - Template identifier
///
/// # Returns
///
/// Service ID with "template:" namespace prefix
#[cfg(test)]
#[inline]
fn to_service_id(template_id: &str) -> String {
    format!("template:{}", template_id)
}

/// Convert service ID back to template ID
///
/// # Arguments
///
/// * `service_id` - Service identifier
///
/// # Returns
///
/// Template ID without namespace prefix, or None if not a template service
#[cfg(test)]
#[inline]
fn from_service_id(service_id: &str) -> Option<&str> {
    service_id.strip_prefix("template:")
}

/// Extract partial template names from `{% include 'name' %}` directives
fn extract_includes(content: &str) -> Vec<String> {
    lazy_static! {
        static ref INCLUDE_PATTERN: Regex = Regex::new(
            r#"\{%[-+]?\s*include\s+['"]([^'"]+)['"]\s*[-+]?%\}"#
        ).unwrap();
    }

    INCLUDE_PATTERN
        .captures_iter(content)
        .filter_map(|cap| cap.get(1).map(|m| m.as_str().to_owned()))
        .collect()
}

/// Extract all referenced template names (`include`, `extends`, `import`) so
/// `TEMPLATE_DEPS` and isolated worker closures carry complete dependency graphs.
fn extract_template_refs(content: &str) -> Vec<String> {
    lazy_static! {
        static ref REF_PATTERN: Regex = Regex::new(
            r#"\{%[-+]?\s*(?:include|extends|import)\s+['"]([^'"]+)['"]"#
        ).unwrap();
    }

    REF_PATTERN
        .captures_iter(content)
        .filter_map(|cap| cap.get(1).map(|m| m.as_str().to_owned()))
        .collect()
}

/// Extract geometric capabilities from template content for 8D capability space
///
/// Analyzes template content to produce an 8-dimensional capability vector:
/// 1. html: Always 1.0 (type identifier for HTML templates)
/// 2. complexity: LOC / 100, capped at 1.0 (normalized complexity metric)
/// 3. interactivity: 0.0-1.0 based on forms, inputs, scripts
/// 4. data_density: Variables per 100 chars (dynamic content ratio)
/// 5. reusability: Include count / 5 (component reuse metric)
/// 6. cacheability: 1 - (data_density * interactivity) (cache-friendliness)
/// 7. semantic_layout: Structural HTML5 elements / 5 (semantic richness)
/// 8. render_cost: Default 0.5, can be learned from historical metrics
///
/// # Arguments
///
/// * `content` - Template content to analyze
///
/// # Returns
///
/// HashMap with 8 capability dimensions as f64 values (0.0-1.0 range)
///
/// # Example
///
/// ```rust,ignore
/// let caps = extract_template_capabilities("<form><input name='email'></form>");
/// // caps["html"] = 1.0
/// // caps["complexity"] = ~0.01 (short template)
/// // caps["interactivity"] = 0.7 (has form)
/// // caps["data_density"] = 0.0 (no variables)
/// ```
// Retained for future capability-based template placement; unused since
// templates are no longer registered as service-topology entities.
#[allow(dead_code)]
fn extract_template_capabilities(content: &str) -> HashMap<String, f64> {
    // 1. HTML type identifier (always 1.0 for HTML templates)
    let html = 1.0;

    // 2. Complexity: LOC / 100, capped at 1.0
    let lines = content.lines().count() as f64;
    let complexity = (lines / 100.0).min(1.0);

    // 3. Interactivity: Forms, inputs, scripts presence
    let has_forms = content.contains("<form") || content.contains("<input");
    let has_script = content.contains("<script") || content.contains("{{");
    let interactivity = match (has_forms, has_script) {
        (true, true) => 1.0,   // Highly interactive (forms + dynamic content)
        (true, false) => 0.7,  // Forms without dynamic content
        (false, true) => 0.5,  // Dynamic content without forms
        (false, false) => 0.1, // Static content
    };

    // 4. Data density: Variables per 100 chars (dynamic content ratio)
    let var_count = content.matches("{{").count() as f64;
    let char_count = content.len() as f64;
    let data_density = if char_count > 0.0 {
        ((var_count / char_count) * 100.0).min(1.0)
    } else {
        0.0
    };

    // 5. Reusability: Include count / 5 (component reuse metric)
    let include_count = content.matches("{% include").count() as f64;
    let reusability = (include_count / 5.0).min(1.0);

    // 6. Cacheability: Inverse of dynamic content (1 - data_density * interactivity)
    let cacheability = 1.0 - (data_density * interactivity);

    // 7. Semantic layout: Structural HTML5 elements count / 5
    let structural_tags = ["<nav", "<header", "<main", "<aside", "<footer"];
    let structural_count = structural_tags.iter()
        .filter(|tag| content.contains(*tag))
        .count() as f64;
    let semantic_layout = (structural_count / 5.0).min(1.0);

    // 8. Render cost: Default medium cost (0.5), can be learned from historical metrics
    let render_cost = 0.5;

    // Build capability HashMap
    HashMap::from([
        ("html".to_string(), html),
        ("complexity".to_string(), complexity),
        ("interactivity".to_string(), interactivity),
        ("data_density".to_string(), data_density),
        ("reusability".to_string(), reusability),
        ("cacheability".to_string(), cacheability),
        ("semantic_layout".to_string(), semantic_layout),
        ("render_cost".to_string(), render_cost),
    ])
}

/// Validate template ID format
fn validate_template_id(id: &str) -> Result<(), TemplateError> {
    if id.is_empty() {
        return Err(TemplateError::ValidationError("Template ID cannot be empty".to_string()));
    }

    if id.contains('/') || id.contains('\\') {
        return Err(TemplateError::ValidationError(
            "Template ID cannot contain path separators".to_string()
        ));
    }

    if id.contains('\0') {
        return Err(TemplateError::ValidationError(
            "Template ID cannot contain null bytes".to_string()
        ));
    }

    // Prevent collision with service ID namespace
    if id.starts_with("template:") {
        return Err(TemplateError::ValidationError(
            "Template ID cannot start with 'template:' (reserved namespace)".to_string()
        ));
    }

    Ok(())
}

/// Validate and normalize `site_id` for per-site template isolation.
///
/// Empty `site_id` maps to `"default"` for legacy/internal callers.
/// Rejects `|` (the injective internal separator between site and template ID),
/// `"__"` (legacy separator), and path/key delimiters so two sites can never
/// collide on the same Tera key — even when a site ID ends with `_`.
fn normalize_site_id(site_id: &str) -> Result<&str, TemplateError> {
    if site_id.is_empty() {
        return Ok("default");
    }
    if site_id.contains(TEMPLATE_KEY_SEP)
        || site_id.contains("__")
        || site_id.contains('/')
        || site_id.contains('\\')
        || site_id.contains('\0')
        || site_id.contains(':')
        || site_id.contains('{')
        || site_id.contains('}')
        || site_id.chars().any(char::is_whitespace)
    {
        return Err(TemplateError::ValidationError(format!(
            "Invalid site_id for template scoping: {:?}",
            site_id
        )));
    }
    Ok(site_id)
}

/// Strip a leading `{site}|` prefix if `tenant_guard::own_templates` already
/// stamped it, so guard-level scoping and CMS-handler-level `*_for_site` scoping
/// compose idempotently without double-prefixing keys.
fn strip_same_site_prefix<'a>(site: &str, id: &'a str) -> &'a str {
    id.strip_prefix(site)
        .and_then(|rest| rest.strip_prefix(TEMPLATE_KEY_SEP))
        .filter(|bare| !bare.is_empty())
        .unwrap_or(id)
}

/// Internal Tera & dependency-graph key for a template owned by `site_id`.
///
/// Because `site_id` cannot contain `|`, the first `|` uniquely separates
/// `site_id` from `bare`, preventing collisions such as `("foo_", "bar")` vs
/// `("foo", "_bar")`.
pub fn scoped_template_key(site_id: &str, id: &str) -> Result<String, TemplateError> {
    let site = normalize_site_id(site_id)?;
    let bare = strip_same_site_prefix(site, id);
    validate_template_id(bare)?;
    Ok(format!("{}{}{}", site, TEMPLATE_KEY_SEP, bare))
}

/// Hash-tagged ValKey key for a template owned by `site_id`.
pub fn valkey_template_key(site_id: &str, id: &str) -> Result<String, TemplateError> {
    let site = normalize_site_id(site_id)?;
    let bare = strip_same_site_prefix(site, id);
    validate_template_id(bare)?;
    Ok(format!("{{{}}}:template:{}", site, bare))
}

/// Return true if any `include`, `extends`, or `import` tag in `content` does not
/// start with a single quoted literal (e.g. Tera's list form `{% include ["a", "b"] %}`
/// or a variable), which would bypass per-site include rewriting.
pub fn names_a_template_otherwise(content: &str) -> bool {
    lazy_static! {
        static ref TAG_PATTERN: Regex = Regex::new(
            r"\{%[-+]?\s*(?:include|extends|import)\b\s*(.?)"
        ).unwrap();
    }
    TAG_PATTERN
        .captures_iter(content)
        .any(|c| !matches!(&c[1], "\"" | "'"))
}

/// Rewrite every `{% include|extends|import 'name' %}` directive in `content` so it
/// resolves inside `site_id`'s own Tera namespace (`{site_id}|{name}`).
pub fn rewrite_site_includes(site_id: &str, content: &str) -> Result<String, TemplateError> {
    let site = normalize_site_id(site_id)?;
    if names_a_template_otherwise(content) {
        return Err(TemplateError::ValidationError(
            "Templates may only include, extend, or import a single quoted template name".to_string(),
        ));
    }
    lazy_static! {
        static ref NAMED_INCLUDE: Regex = Regex::new(
            r#"(\{%[-+]?\s*(?:include|extends|import)\s+)(["'])([^"']+)["']"#
        ).unwrap();
    }
    // Validate every referenced template ID before rewriting
    for cap in NAMED_INCLUDE.captures_iter(content) {
        validate_template_id(strip_same_site_prefix(site, &cap[3]))?;
    }
    Ok(NAMED_INCLUDE
        .replace_all(content, |c: &regex::Captures| {
            let bare = strip_same_site_prefix(site, &c[3]);
            format!("{}{}{}{}{}{}", &c[1], &c[2], site, TEMPLATE_KEY_SEP, bare, &c[2])
        })
        .into_owned())
}

/// Register a template in the in-memory Tera engine, `TEMPLATE_SOURCES`, and `TEMPLATE_DEPS`
/// graph for `site_id` (without touching ValKey). Returns `(scoped_key, clean_partials)`.
fn register_template_in_memory_for_site(
    site_id: &str,
    id: &str,
    content: &str,
) -> IntegrationResult<(String, Vec<String>)> {
    validate_template_safety(content).map_err(IntegrationError::from)?;
    let scoped_id = scoped_template_key(site_id, id).map_err(IntegrationError::from)?;
    let rewritten = rewrite_site_includes(site_id, content).map_err(IntegrationError::from)?;

    // Extract clean unprefixed partial names for callers, and all scoped refs for TEMPLATE_DEPS
    let partials = extract_includes(content);
    let refs = extract_template_refs(content);
    let scoped_deps: Vec<String> = refs
        .iter()
        .map(|p| scoped_template_key(site_id, p))
        .collect::<Result<Vec<_>, _>>()
        .map_err(IntegrationError::from)?;

    // Check for circular includes before adding to Tera
    {
        let graph = TEMPLATE_DEPS.read().map_err(|e| {
            IntegrationError::new(
                IntegrationErrorKind::ScriptExecution,
                format!("Failed to acquire template-deps lock: {}", e),
            )
        })?;
        if template_include_cycle(&graph, &scoped_id, &scoped_deps) {
            return Err(TemplateError::CompilationFailed(format!(
                "Template '{}' introduces a circular include dependency",
                id
            ))
            .into());
        }
    }

    // Register template in Tera engine (syntax validation happens here)
    {
        let mut tera = TERA_ENGINE.write().map_err(|e| {
            IntegrationError::new(
                IntegrationErrorKind::ScriptExecution,
                format!("Failed to acquire Tera write lock: {}", e),
            )
        })?;

        tera.add_raw_template(&scoped_id, &rewritten).map_err(|e| {
            TemplateError::CompilationFailed(format!("Template '{}' compilation failed: {}", id, e))
        })?;
    }

    // Record dependencies in TEMPLATE_DEPS (re-checking cycle under write lock)
    {
        let mut graph = TEMPLATE_DEPS.write().map_err(|e| {
            IntegrationError::new(
                IntegrationErrorKind::ScriptExecution,
                format!("Failed to acquire template-deps lock: {}", e),
            )
        })?;
        if template_include_cycle(&graph, &scoped_id, &scoped_deps) {
            if let Ok(mut tera) = TERA_ENGINE.write() {
                tera.templates.remove(&scoped_id);
            }
            return Err(TemplateError::CompilationFailed(format!(
                "Template '{}' introduces a circular include dependency",
                id
            ))
            .into());
        }
        graph.insert(scoped_id.clone(), scoped_deps);
    }

    // Retain rewritten source for isolated OS-process rendering
    {
        let mut sources = TEMPLATE_SOURCES.write().map_err(|e| {
            IntegrationError::new(
                IntegrationErrorKind::ScriptExecution,
                format!("Failed to acquire template-sources lock: {}", e),
            )
        })?;
        sources.insert(scoped_id.clone(), rewritten);
    }

    Ok((scoped_id, partials))
}

/// Register a template scoped to `site_id` in Tera, ValKey (`{site_id}:template:{id}`),
/// and `TEMPLATE_DEPS`.
///
/// Two sites registering the same `id` (e.g. `"homepage"`) get completely independent
/// entries in Tera, ValKey, and the include dependency graph.
pub fn register_template_for_site(
    site_id: &str,
    id: &str,
    content: &str,
    _config: &GNodeSettings,
) -> IntegrationResult<Vec<String>> {
    let (scoped_id, partials) = register_template_in_memory_for_site(site_id, id, content)?;

    // Store original template content in ValKey under the site's hash tag
    let template_key = valkey_template_key(site_id, id).map_err(IntegrationError::from)?;
    let metadata_key = format!("{}:meta", template_key);

    let persist_res = with_connection(|conn| {
        redis::cmd("SET")
            .arg(&template_key)
            .arg(content)
            .query::<()>(conn)
            .map_err(|e| {
                IntegrationError::new(
                    IntegrationErrorKind::ScriptExecution,
                    format!("Failed to store template in ValKey: {}", e),
                )
            })?;

        let metadata = serde_json::json!({
            "site_id": normalize_site_id(site_id).unwrap_or("default"),
            "template_id": id,
            "dependencies": partials,
            "timestamp": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            "size": content.len(),
        });

        redis::cmd("SET")
            .arg(&metadata_key)
            .arg(metadata.to_string())
            .query::<()>(conn)
            .map_err(|e| {
                IntegrationError::new(
                    IntegrationErrorKind::ScriptExecution,
                    format!("Failed to store template metadata: {}", e),
                )
            })?;

        Ok(())
    });

    if let Err(e) = persist_res {
        if let Ok(mut tera) = TERA_ENGINE.write() {
            tera.templates.remove(&scoped_id);
        }
        if let Ok(mut graph) = TEMPLATE_DEPS.write() {
            graph.remove(&scoped_id);
        }
        if let Ok(mut sources) = TEMPLATE_SOURCES.write() {
            sources.remove(&scoped_id);
        }
        return Err(e);
    }

    Ok(partials)
}

/// Register a template under the `"default"` site namespace (legacy compatibility wrapper).
pub fn register_template(
    id: &str,
    content: &str,
    config: &GNodeSettings,
) -> IntegrationResult<Vec<String>> {
    register_template_for_site("default", id, content, config)
}

/// Render an already-registered Tera template (`scoped_id`) inside the
/// process-isolated `gnode-render-worker` with hard kernel memory/stack/CPU
/// limits and a 5-second wall-clock `SIGKILL` timeout.
fn render_registered_template_with_timeout(
    scoped_id: &str,
    _display_id: &str,
    variables: &Value,
) -> IntegrationResult<String> {
    validate_variables_size(variables).map_err(IntegrationError::from)?;
    let closure = collect_template_closure(scoped_id).map_err(IntegrationError::from)?;
    run_isolated_render(
        closure,
        scoped_id,
        variables,
        Duration::from_secs(RENDER_TIMEOUT_SECS),
        MAX_RENDER_OUTPUT_BYTES,
    )
}

/// Render a template registered for `site_id` with variable substitution.
///
/// Looks up `site_id`'s template in Tera first, falling back to ValKey (`{site_id}:template:{id}`)
/// on cache miss. Never reads or renders another site's template.
pub fn render_template_for_site(
    site_id: &str,
    id: &str,
    variables: &Value,
    _config: &GNodeSettings,
) -> IntegrationResult<String> {
    let scoped_id = scoped_template_key(site_id, id).map_err(IntegrationError::from)?;

    let template_exists = {
        let tera = TERA_ENGINE.read().map_err(|e| {
            IntegrationError::new(
                IntegrationErrorKind::ScriptExecution,
                format!("Failed to acquire Tera read lock: {}", e),
            )
        })?;
        tera.templates.contains_key(&scoped_id)
    };

    if !template_exists {
        // Hydrate root template and any missing transitive includes/extends/imports
        // from ValKey (supports cold daemon restarts cleanly).
        let mut to_load = vec![id.to_string()];
        let mut loaded = HashSet::new();
        while let Some(cur_id) = to_load.pop() {
            let cur_scoped = scoped_template_key(site_id, &cur_id).map_err(IntegrationError::from)?;
            if !loaded.insert(cur_scoped.clone()) {
                continue;
            }
            let already_present = TEMPLATE_SOURCES
                .read()
                .map(|s| s.contains_key(&cur_scoped))
                .unwrap_or(false);
            if already_present {
                continue;
            }
            let template_key = valkey_template_key(site_id, &cur_id).map_err(IntegrationError::from)?;
            let content: Option<String> = with_connection(|conn| {
                redis::cmd("GET")
                    .arg(&template_key)
                    .query(conn)
                    .map_err(|e| {
                        IntegrationError::new(
                            IntegrationErrorKind::ScriptExecution,
                            format!("Failed to retrieve template from ValKey: {}", e),
                        )
                    })
            })?;
            match content {
                Some(content) => {
                    let refs = extract_template_refs(&content);
                    register_template_in_memory_for_site(site_id, &cur_id, &content)?;
                    for r in refs {
                        to_load.push(r);
                    }
                }
                None if cur_scoped == scoped_id => {
                    return Err(TemplateError::NotFound(id.to_string()).into());
                }
                None => {}
            }
        }
    }

    render_registered_template_with_timeout(&scoped_id, id, variables)
}

/// Render a template from the `"default"` site namespace (legacy compatibility wrapper).
pub fn render_template(
    id: &str,
    variables: &Value,
    config: &GNodeSettings,
) -> IntegrationResult<String> {
    render_template_for_site("default", id, variables, config)
}

/// Render a template string directly without registration
///
/// Useful for one-off rendering where template doesn't need to be stored.
///
/// # Example
///
/// ```rust,ignore
/// let output = render_string(
///     "Hello {{ name }}!",
///     &json!({"name": "World"})
/// )?;
/// ```
pub fn render_string(template: &str, variables: &Value) -> IntegrationResult<String> {
    validate_template_safety(template).map_err(IntegrationError::from)?;
    validate_variables_size(variables).map_err(IntegrationError::from)?;

    // Use `.html` extension so Tera auto-escaping is always active (P2DF003 fix).
    let temp_id = "__temp__.html";
    let mut templates = HashMap::with_capacity(1);
    templates.insert(temp_id.to_string(), template.to_string());

    run_isolated_render(
        templates,
        temp_id,
        variables,
        Duration::from_millis(RENDER_STRING_TIMEOUT_MS),
        MAX_RENDER_OUTPUT_BYTES,
    )
}

/// Delete a template for `site_id` from Tera engine, `TEMPLATE_DEPS`, and ValKey.
pub fn delete_template_for_site(
    site_id: &str,
    id: &str,
    _config: &GNodeSettings,
) -> IntegrationResult<()> {
    let scoped_id = scoped_template_key(site_id, id).map_err(IntegrationError::from)?;

    {
        let mut tera = TERA_ENGINE.write().map_err(|e| {
            IntegrationError::new(
                IntegrationErrorKind::ScriptExecution,
                format!("Failed to acquire Tera write lock: {}", e),
            )
        })?;
        tera.templates.remove(&scoped_id);
    }
    if let Ok(mut graph) = TEMPLATE_DEPS.write() {
        graph.remove(&scoped_id);
    }
    if let Ok(mut sources) = TEMPLATE_SOURCES.write() {
        sources.remove(&scoped_id);
    }

    let template_key = valkey_template_key(site_id, id).map_err(IntegrationError::from)?;
    let metadata_key = format!("{}:meta", template_key);

    with_connection(|conn| {
        redis::cmd("DEL")
            .arg(&[&template_key, &metadata_key])
            .query::<()>(conn)
            .map_err(|e| {
                IntegrationError::new(
                    IntegrationErrorKind::ScriptExecution,
                    format!("Failed to delete template from ValKey: {}", e),
                )
            })
    })?;

    Ok(())
}

/// Delete a template from the `"default"` site namespace (legacy compatibility wrapper).
pub fn delete_template(id: &str, config: &GNodeSettings) -> IntegrationResult<()> {
    delete_template_for_site("default", id, config)
}

/// Compute and remove from Tera all templates in `site_id` that transitively depend on `template_id`.
/// Returns `(scoped_keys, clean_template_ids)`.
fn invalidate_in_memory_for_site(
    site_id: &str,
    template_id: &str,
) -> IntegrationResult<(Vec<String>, Vec<String>)> {
    let site = normalize_site_id(site_id).map_err(IntegrationError::from)?;
    let scoped_root = scoped_template_key(site, template_id).map_err(IntegrationError::from)?;
    let prefix = format!("{}{}", site, TEMPLATE_KEY_SEP);

    let graph = TEMPLATE_DEPS.read().map_err(|e| {
        IntegrationError::new(
            IntegrationErrorKind::ScriptExecution,
            format!("Failed to acquire template-deps lock: {}", e),
        )
    })?;

    let mut reverse_deps: HashMap<String, Vec<String>> = HashMap::new();
    for (tmpl_id, deps) in graph.iter() {
        if !tmpl_id.starts_with(&prefix) {
            continue;
        }
        for dep_template_id in deps {
            reverse_deps
                .entry(dep_template_id.clone())
                .or_default()
                .push(tmpl_id.clone());
        }
    }

    let mut invalidated_scoped = Vec::new();
    let mut visited = HashSet::new();

    fn dfs_dependents(
        template_id: &str,
        reverse_deps: &HashMap<String, Vec<String>>,
        visited: &mut HashSet<String>,
        result: &mut Vec<String>,
    ) {
        if !visited.insert(template_id.to_string()) {
            return;
        }
        result.push(template_id.to_string());
        if let Some(dependents) = reverse_deps.get(template_id) {
            for dependent in dependents {
                dfs_dependents(dependent, reverse_deps, visited, result);
            }
        }
    }

    dfs_dependents(&scoped_root, &reverse_deps, &mut visited, &mut invalidated_scoped);
    drop(graph);

    if let Ok(mut tera) = TERA_ENGINE.write() {
        for scoped in &invalidated_scoped {
            tera.templates.remove(scoped);
        }
    }
    if let Ok(mut sources) = TEMPLATE_SOURCES.write() {
        for scoped in &invalidated_scoped {
            sources.remove(scoped);
        }
    }

    let clean: Vec<String> = invalidated_scoped
        .iter()
        .map(|s| s.strip_prefix(&prefix).unwrap_or(s).to_string())
        .collect();

    Ok((invalidated_scoped, clean))
}

/// Invalidate a template and all templates within `site_id` that transitively depend on it.
/// Never touches another site's templates or cache.
pub fn invalidate_template_for_site(
    site_id: &str,
    template_id: &str,
    _config: &GNodeSettings,
) -> IntegrationResult<Vec<String>> {
    let (_scoped, clean) = invalidate_in_memory_for_site(site_id, template_id)?;

    for id in &clean {
        let cache_key = format!(
            "{}:output",
            valkey_template_key(site_id, id).map_err(IntegrationError::from)?
        );
        with_connection(|conn| {
            redis::cmd("DEL").arg(&cache_key).query::<()>(conn).ok();
            Ok(())
        })?;
    }

    Ok(clean)
}

/// Invalidate a template in the `"default"` site namespace (legacy compatibility wrapper).
pub fn invalidate_template(template_id: &str, config: &GNodeSettings) -> IntegrationResult<Vec<String>> {
    invalidate_template_for_site("default", template_id, config)
}

/// List all registered templates for `site_id` (uses SCAN instead of KEYS).
pub fn list_templates_for_site(site_id: &str, _config: &GNodeSettings) -> IntegrationResult<Vec<String>> {
    let site = normalize_site_id(site_id).map_err(IntegrationError::from)?;
    let prefix = format!("{{{}}}:template:", site);
    let pattern = format!("{}*", prefix);

    with_connection(|conn| {
        let mut template_ids = Vec::new();
        let mut cursor: u64 = 0;

        loop {
            let (next_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(100)
                .query(conn)
                .map_err(|e| {
                    IntegrationError::new(
                        IntegrationErrorKind::ScriptExecution,
                        format!("Failed to scan templates: {}", e),
                    )
                })?;

            for key in keys {
                if !key.ends_with(":meta") && !key.ends_with(":output") {
                    if let Some(id) = key.strip_prefix(&prefix) {
                        template_ids.push(id.to_string());
                    }
                }
            }

            cursor = next_cursor;
            if cursor == 0 {
                break;
            }
        }

        Ok(template_ids)
    })
}

/// List all registered templates in the `"default"` site namespace (legacy compatibility wrapper).
pub fn list_templates(config: &GNodeSettings) -> IntegrationResult<Vec<String>> {
    list_templates_for_site("default", config)
}

/// Get template metadata for `site_id`.
pub fn get_template_metadata_for_site(
    site_id: &str,
    id: &str,
    _config: &GNodeSettings,
) -> IntegrationResult<Value> {
    let metadata_key = format!(
        "{}:meta",
        valkey_template_key(site_id, id).map_err(IntegrationError::from)?
    );

    with_connection(|conn| {
        let metadata_str: Option<String> = redis::cmd("GET")
            .arg(&metadata_key)
            .query(conn)
            .map_err(|e| {
                IntegrationError::new(
                    IntegrationErrorKind::ScriptExecution,
                    format!("Failed to get template metadata: {}", e),
                )
            })?;

        match metadata_str {
            Some(json_str) => serde_json::from_str(&json_str).map_err(|e| {
                IntegrationError::new(
                    IntegrationErrorKind::ScriptExecution,
                    format!("Failed to parse metadata JSON: {}", e),
                )
            }),
            None => Err(TemplateError::NotFound(id.to_string()).into()),
        }
    })
}

/// Get template metadata from the `"default"` site namespace (legacy compatibility wrapper).
pub fn get_template_metadata(id: &str, config: &GNodeSettings) -> IntegrationResult<Value> {
    get_template_metadata_for_site("default", id, config)
}

/// Get direct include dependencies for a template owned by `site_id` (clean unprefixed IDs).
pub fn get_template_dependencies_for_site(
    site_id: &str,
    template_id: &str,
) -> IntegrationResult<Vec<String>> {
    let site = normalize_site_id(site_id).map_err(IntegrationError::from)?;
    let scoped_id = scoped_template_key(site, template_id).map_err(IntegrationError::from)?;
    let prefix = format!("{}{}", site, TEMPLATE_KEY_SEP);

    let graph = TEMPLATE_DEPS.read().map_err(|e| {
        IntegrationError::new(
            IntegrationErrorKind::ScriptExecution,
            format!("Failed to acquire template-deps lock: {}", e),
        )
    })?;

    let deps = graph
        .get(&scoped_id)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|s| s.strip_prefix(&prefix).unwrap_or(&s).to_string())
        .collect();

    Ok(deps)
}

/// Get dependencies for a template in the `"default"` site namespace (legacy compatibility wrapper).
pub fn get_template_dependencies(template_id: &str) -> IntegrationResult<Vec<String>> {
    get_template_dependencies_for_site("default", template_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_to_service_id() {
        assert_eq!(to_service_id("my_template"), "template:my_template");
    }

    #[test]
    fn test_from_service_id() {
        assert_eq!(from_service_id("template:my_template"), Some("my_template"));
        assert_eq!(from_service_id("other:service"), None);
    }

    #[test]
    fn test_extract_includes_single() {
        let template = "<html>{% include 'header' %}<body>content</body></html>";
        let includes = extract_includes(template);
        assert_eq!(includes, vec!["header"]);
    }

    #[test]
    fn test_extract_includes_multiple() {
        let template = r#"
            {% include 'header' %}
            <main>{% include "sidebar" %}</main>
            {% include 'footer' %}
        "#;
        let includes = extract_includes(template);
        assert_eq!(includes, vec!["header", "sidebar", "footer"]);
    }

    #[test]
    fn test_extract_includes_none() {
        let template = "<html><body>{{ content }}</body></html>";
        let includes = extract_includes(template);
        assert!(includes.is_empty());
    }

    #[test]
    fn test_validate_template_id_valid() {
        assert!(validate_template_id("my_template").is_ok());
        assert!(validate_template_id("template-123").is_ok());
        assert!(validate_template_id("template.html").is_ok());
    }

    #[test]
    fn test_validate_template_id_invalid() {
        assert!(validate_template_id("").is_err());
        assert!(validate_template_id("path/to/template").is_err());
        assert!(validate_template_id("path\\to\\template").is_err());
        assert!(validate_template_id("template\0null").is_err());
        assert!(validate_template_id("template:reserved").is_err());
    }

    #[test]
    fn test_render_string_basic() {
        let output = render_string("Hello {{ name }}!", &json!({"name": "World"}));
        assert!(output.is_ok());
        assert_eq!(output.unwrap(), "Hello World!");
    }

    #[test]
    fn test_render_string_auto_escape() {
        let output = render_string(
            "Content: {{ html }}",
            &json!({"html": "<script>alert('xss')</script>"})
        );
        assert!(output.is_ok());
        let result = output.unwrap();
        // P2DF003 fix: render_string now uses .html extension for reliable auto-escaping
        // HTML special chars should be escaped to prevent XSS
        assert!(result.contains("&lt;script&gt;"), "Expected HTML-escaped output, got: {}", result);
        assert!(!result.contains("<script>"), "XSS vulnerability: unescaped script tag found");
    }

    #[test]
    fn test_render_string_filters() {
        let output = render_string(
            "{{ name | upper }}",
            &json!({"name": "alice"})
        );
        assert!(output.is_ok());
        assert_eq!(output.unwrap(), "ALICE");
    }

    #[test]
    fn test_render_string_undefined_variable() {
        let output = render_string("Hello {{ undefined }}!", &json!({}));
        assert!(output.is_err());
    }

    #[test]
    fn test_render_string_syntax_error() {
        let output = render_string("Hello {{ name !", &json!({"name": "World"}));
        assert!(output.is_err());
    }

    #[test]
    fn test_render_string_conditionals() {
        let output = render_string(
            "{% if admin %}Admin{% else %}User{% endif %}",
            &json!({"admin": true})
        );
        assert!(output.is_ok());
        assert_eq!(output.unwrap(), "Admin");
    }

    #[test]
    fn test_render_string_loops() {
        let output = render_string(
            "{% for item in items %}{{ item }},{% endfor %}",
            &json!({"items": ["a", "b", "c"]})
        );
        assert!(output.is_ok());
        assert_eq!(output.unwrap(), "a,b,c,");
    }

    #[test]
    fn test_render_string_nested_variables() {
        let output = render_string(
            "{{ user.name }} - {{ user.email }}",
            &json!({"user": {"name": "Alice", "email": "alice@example.com"}})
        );
        assert!(output.is_ok());
        assert_eq!(output.unwrap(), "Alice - alice@example.com");
    }

    #[test]
    fn test_render_string_unicode() {
        let output = render_string(
            "Hello {{ name }}!",
            &json!({"name": "世界"})
        );
        assert!(output.is_ok());
        assert_eq!(output.unwrap(), "Hello 世界!");
    }

    #[test]
    fn test_render_string_empty_template() {
        let output = render_string("", &json!({}));
        assert!(output.is_ok());
        assert_eq!(output.unwrap(), "");
    }

    #[test]
    fn test_render_string_whitespace_control() {
        let output = render_string(
            "  {{- name -}}  ",
            &json!({"name": "test"})
        );
        assert!(output.is_ok());
        assert_eq!(output.unwrap(), "test");
    }

    #[test]
    fn test_render_string_budget_rejects_abuse() {
        // 1. Oversized template rejected immediately
        let huge = "a".repeat(MAX_RENDER_STRING_TEMPLATE_BYTES + 1);
        assert!(render_string(&huge, &json!({})).is_err());

        // 2. Oversized range() rejected immediately
        let big_range = "{% for i in range(end=1000000) %}x{% endfor %}";
        assert!(render_string(big_range, &json!({})).is_err());

        // 3. Deeply nested loops (depth > 2) rejected immediately
        let nested = "{% for i in range(end=10) %}{% for j in range(end=10) %}{% for k in range(end=10) %}x{% endfor %}{% endfor %}{% endfor %}";
        assert!(render_string(nested, &json!({})).is_err());

        // 4. Normal 2-level small loop still works
        let ok = "{% for i in range(end=3) %}{% for j in range(end=2) %}{{ i }}{{ j }},{% endfor %}{% endfor %}";
        assert_eq!(render_string(ok, &json!({})).unwrap(), "00,01,10,11,20,21,");
    }

    #[test]
    fn test_template_error_display() {
        let err = TemplateError::NotFound("test".to_string());
        assert_eq!(err.to_string(), "Template not found: test");

        let err = TemplateError::SyntaxError("invalid syntax".to_string());
        assert_eq!(err.to_string(), "Template syntax error: invalid syntax");
    }

    #[test]
    fn test_template_error_conversion() {
        let err = TemplateError::NotFound("test".to_string());
        let integration_err: IntegrationError = err.into();
        assert!(integration_err.to_string().contains("Template not found"));
    }

    #[test]
    fn two_sites_with_same_template_id_are_isolated() {
        // Both site_a and site_b register a "header" partial and a "homepage" template
        // using the exact same template IDs. Neither may see or overwrite the other's.
        let (_, deps_a_hdr) = register_template_in_memory_for_site(
            "site_a",
            "header",
            "<header>Site A Header</header>",
        )
        .expect("register site_a header");
        assert!(deps_a_hdr.is_empty());

        let (_, deps_b_hdr) = register_template_in_memory_for_site(
            "site_b",
            "header",
            "<header>Site B Header</header>",
        )
        .expect("register site_b header");
        assert!(deps_b_hdr.is_empty());

        let (scoped_a, deps_a) = register_template_in_memory_for_site(
            "site_a",
            "homepage",
            "{% include 'header' %}<main>A: {{ title }}</main>",
        )
        .expect("register site_a homepage");
        assert_eq!(deps_a, vec!["header"]);

        let (scoped_b, deps_b) = register_template_in_memory_for_site(
            "site_b",
            "homepage",
            "{% include 'header' %}<main>B: {{ title }}</main>",
        )
        .expect("register site_b homepage");
        assert_eq!(deps_b, vec!["header"]);

        let html_a = render_registered_template_with_timeout(
            &scoped_a,
            "homepage",
            &json!({"title": "Alpha"}),
        )
        .expect("render site_a homepage");
        let html_b = render_registered_template_with_timeout(
            &scoped_b,
            "homepage",
            &json!({"title": "Beta"}),
        )
        .expect("render site_b homepage");

        assert_eq!(html_a, "<header>Site A Header</header><main>A: Alpha</main>");
        assert_eq!(html_b, "<header>Site B Header</header><main>B: Beta</main>");

        // Overwriting site_b's "homepage" leaves site_a's "homepage" untouched
        register_template_in_memory_for_site(
            "site_b",
            "homepage",
            "<main>B v2: {{ title }}</main>",
        )
        .expect("overwrite site_b homepage");

        let html_a_after = render_registered_template_with_timeout(
            &scoped_a,
            "homepage",
            &json!({"title": "Alpha"}),
        )
        .expect("render site_a after site_b overwrite");
        assert_eq!(html_a_after, "<header>Site A Header</header><main>A: Alpha</main>");

        let html_b_after = render_registered_template_with_timeout(
            &scoped_b,
            "homepage",
            &json!({"title": "Beta"}),
        )
        .expect("render site_b after overwrite");
        assert_eq!(html_b_after, "<main>B v2: Beta</main>");

        // site_a cannot sneak into site_b's template via list-form or variable include
        for evil in [
            r#"{% include ["site_b__header"] %}"#,
            "{%- include [ 'header' ] %}",
            "{% include var %}",
            r#"{% extends ["site_b__homepage"] %}"#,
        ] {
            assert!(
                register_template_in_memory_for_site("site_a", "evil", evil).is_err(),
                "expected refusal for {}",
                evil
            );
        }

        // site_a trying to include "site_b__header" as a literal resolves to "site_a__site_b__header" (not found)
        let (scoped_cross, _) = register_template_in_memory_for_site(
            "site_a",
            "cross_probe",
            "{% include 'site_b__header' %}",
        )
        .expect("syntax valid");
        assert!(
            render_registered_template_with_timeout(&scoped_cross, "cross_probe", &json!({})).is_err(),
            "site_a must not be able to render site_b's header"
        );
    }

    #[test]
    fn site_scoped_invalidation_only_touches_own_site() {
        register_template_in_memory_for_site("iso_a", "part", "A-part").unwrap();
        register_template_in_memory_for_site("iso_a", "page", "{% include 'part' %}").unwrap();
        register_template_in_memory_for_site("iso_b", "part", "B-part").unwrap();
        register_template_in_memory_for_site("iso_b", "page", "{% include 'part' %}").unwrap();

        let (_, invalidated) = invalidate_in_memory_for_site("iso_a", "part").unwrap();
        assert!(invalidated.contains(&"part".to_string()));
        assert!(invalidated.contains(&"page".to_string()));

        // iso_a templates were evicted from Tera, iso_b templates are still present and renderable
        let tera = TERA_ENGINE.read().unwrap();
        assert!(!tera.templates.contains_key("iso_a|part"));
        assert!(!tera.templates.contains_key("iso_a|page"));
        assert!(tera.templates.contains_key("iso_b|part"));
        assert!(tera.templates.contains_key("iso_b|page"));
        drop(tera);

        let html_b = render_registered_template_with_timeout("iso_b|page", "page", &json!({}))
            .expect("iso_b page still renders");
        assert_eq!(html_b, "B-part");
    }

    #[test]
    fn site_scoped_keys_and_validation() {
        assert_eq!(scoped_template_key("site_a", "homepage").unwrap(), "site_a|homepage");
        assert_eq!(valkey_template_key("site_a", "homepage").unwrap(), "{site_a}:template:homepage");
        assert_eq!(scoped_template_key("", "homepage").unwrap(), "default|homepage");
        // Idempotent when tenant_guard::own_templates has already stamped `{site}|`
        assert_eq!(scoped_template_key("site_a", "site_a|homepage").unwrap(), "site_a|homepage");
        assert_eq!(valkey_template_key("site_a", "site_a|homepage").unwrap(), "{site_a}:template:homepage");
        assert_eq!(
            rewrite_site_includes("site_a", r#"{% include "site_a|header" %}"#).unwrap(),
            r#"{% include "site_a|header" %}"#
        );
        // Another site's prefix is NOT stripped — still scoped under site_a
        assert_eq!(scoped_template_key("site_a", "site_b|homepage").unwrap(), "site_a|site_b|homepage");
        // Round-2 regression: site IDs ending with `_` never collide with leading `_` template IDs
        let k1 = scoped_template_key("foo_", "bar").unwrap();
        let k2 = scoped_template_key("foo", "_bar").unwrap();
        assert_ne!(k1, k2, "site IDs ending in `_` must not collide");
        assert_eq!(k1, "foo_|bar");
        assert_eq!(k2, "foo|_bar");
        assert!(scoped_template_key("bad|site", "homepage").is_err());
        assert!(scoped_template_key("bad__site", "homepage").is_err());
        assert!(scoped_template_key("bad:site", "homepage").is_err());
    }

    #[test]
    fn round2_recursive_macro_and_memory_bomb_do_not_crash_or_bloat_daemon() {
        // 1. Round-2 High #2: 73-byte recursive Tera macro (direct & mutual)
        let direct_rec = "{% macro a() %}{{ self::a() }}{% endmacro %}{{ self::a() }}";
        assert!(render_string(direct_rec, &json!({})).is_err());
        assert!(register_template_in_memory_for_site("dos_a", "rec", direct_rec).is_err());

        let mutual_rec =
            "{% macro a() %}{{ self::b() }}{% endmacro %}{% macro b() %}{{ self::a() }}{% endmacro %}{{ self::a() }}";
        assert!(render_string(mutual_rec, &json!({})).is_err());
        assert!(register_template_in_memory_for_site("dos_a", "mrec", mutual_rec).is_err());

        // Also test the worker directly bypassing static check: kernel RLIMIT_STACK
        // must kill ONLY the child process and return a clean ExecutionLimit error!
        let mut raw_rec = HashMap::new();
        raw_rec.insert("evil.html".to_string(), direct_rec.to_string());
        let res = run_isolated_render(
            raw_rec,
            "evil.html",
            &json!({}),
            Duration::from_millis(1000),
            MAX_RENDER_OUTPUT_BYTES,
        );
        assert!(res.is_err(), "worker must catch raw recursive macro without crashing parent");

        // 2. Round-2 High #3: quadratic string-doubling memory bomb (would allocate 555 MB in-process)
        let mem_bomb = "{% set s = 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA' %}{% for i in range(end=24) %}{% set_global s = s ~ s %}{% endfor %}{{ s }}";
        let bomb_res = render_string(mem_bomb, &json!({}));
        assert!(bomb_res.is_err(), "memory bomb must be killed by worker RLIMIT_AS/timeout");

        // Also via registered site template path
        let (scoped_bomb, _) =
            register_template_in_memory_for_site("dos_b", "bomb", mem_bomb).expect("valid syntax");
        let reg_bomb_res =
            render_registered_template_with_timeout(&scoped_bomb, "bomb", &json!({}));
        assert!(reg_bomb_res.is_err(), "registered template bomb must also be killed");

        // 3. Subsequent normal render succeeds cleanly right after both attacks
        let ok = render_string("Alive: {{ x }}", &json!({"x": 42})).expect("daemon still healthy");
        assert_eq!(ok, "Alive: 42");
    }
}
