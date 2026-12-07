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
use std::sync::{Arc, Condvar, Mutex, RwLock, mpsc};
use std::time::{Duration, Instant};
use std::thread;
use tera::{Context, Tera};

/// Maximum template render time (P4AF001 fix)
const RENDER_TIMEOUT_SECS: u64 = 5;
/// Maximum ad-hoc `render_string` execution time (audit #6: prevents tenant DoS)
const RENDER_STRING_TIMEOUT_MS: u64 = 500;
/// Maximum template source size accepted by `render_string` (256 KiB)
const MAX_RENDER_STRING_TEMPLATE_BYTES: usize = 256 * 1024;
/// Maximum serialized variables size accepted by `render_string` (1 MiB)
const MAX_RENDER_STRING_VARS_BYTES: usize = 1024 * 1024;
/// Maximum rendered HTML output size accepted from `render_string` (4 MiB)
const MAX_RENDER_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
/// Maximum steps permitted in Tera's `range()` helper per call
const MAX_RANGE_STEPS: i64 = 10_000;
/// Maximum nested `{% for %}` loop depth permitted in ad-hoc `render_string`
const MAX_AD_HOC_FOR_DEPTH: usize = 2;
/// Maximum concurrent in-flight `render_string` worker threads
const MAX_CONCURRENT_AD_HOC_RENDERS: usize = 8;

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

// Thread-safe singleton Tera engine instance
lazy_static! {
    static ref TERA_ENGINE: Arc<RwLock<Tera>> = {
        let mut tera = Tera::default();
        no_environment(&mut tera);
        tera.autoescape_on(vec![".html", ".htm", ".xml"]);
        Arc::new(RwLock::new(tera))
    };
}

// Daemon-local template include-graph: `template_id -> [included template_ids]`.
// Drives circular-include detection at registration and transitive cache
// invalidation. This is LOCAL cache-management state, NOT authoritative service
// topology — it was previously piggy-backed on the in-memory GeometricTopology,
// and now lives here so template rendering carries no dependency on that struct
// (which the stateless-registration migration retires).
lazy_static! {
    static ref TEMPLATE_DEPS: RwLock<HashMap<String, Vec<String>>> = RwLock::new(HashMap::new());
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
            r#"\{%\s*include\s+['"]([^'"]+)['"]\s*%\}"#
        ).unwrap();
    }

    INCLUDE_PATTERN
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
/// Rejects `"__"` (the internal separator between site and template ID) and
/// path/key delimiters so two sites can never collide on the same Tera key.
fn normalize_site_id(site_id: &str) -> Result<&str, TemplateError> {
    if site_id.is_empty() {
        return Ok("default");
    }
    if site_id.contains("__")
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

/// Strip a leading `{site}__` prefix if `tenant_guard::own_templates` already
/// stamped it, so guard-level scoping and CMS-handler-level `*_for_site` scoping
/// compose idempotently without double-prefixing keys.
fn strip_same_site_prefix<'a>(site: &str, id: &'a str) -> &'a str {
    id.strip_prefix(site)
        .and_then(|rest| rest.strip_prefix("__"))
        .filter(|bare| !bare.is_empty())
        .unwrap_or(id)
}

/// Internal Tera & dependency-graph key for a template owned by `site_id`.
pub fn scoped_template_key(site_id: &str, id: &str) -> Result<String, TemplateError> {
    let site = normalize_site_id(site_id)?;
    let bare = strip_same_site_prefix(site, id);
    validate_template_id(bare)?;
    Ok(format!("{}__{}", site, bare))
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
/// resolves inside `site_id`'s own Tera namespace (`{site_id}__{name}`).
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
            format!("{}{}{}__{}{}", &c[1], &c[2], site, bare, &c[2])
        })
        .into_owned())
}

/// Register a template in the in-memory Tera engine and `TEMPLATE_DEPS` graph for `site_id`
/// (without touching ValKey). Returns `(scoped_key, clean_partials)`.
fn register_template_in_memory_for_site(
    site_id: &str,
    id: &str,
    content: &str,
) -> IntegrationResult<(String, Vec<String>)> {
    let scoped_id = scoped_template_key(site_id, id).map_err(IntegrationError::from)?;
    let rewritten = rewrite_site_includes(site_id, content).map_err(IntegrationError::from)?;

    // Extract clean unprefixed partial names for callers, and scoped names for TEMPLATE_DEPS
    let partials = extract_includes(content);
    let scoped_partials: Vec<String> = partials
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
        if template_include_cycle(&graph, &scoped_id, &scoped_partials) {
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
        if template_include_cycle(&graph, &scoped_id, &scoped_partials) {
            if let Ok(mut tera) = TERA_ENGINE.write() {
                tera.templates.remove(&scoped_id);
            }
            return Err(TemplateError::CompilationFailed(format!(
                "Template '{}' introduces a circular include dependency",
                id
            ))
            .into());
        }
        graph.insert(scoped_id.clone(), scoped_partials);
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

/// Render an already-registered Tera template (`scoped_id`) with the 5-second timeout.
fn render_registered_template_with_timeout(
    scoped_id: &str,
    display_id: &str,
    variables: &Value,
) -> IntegrationResult<String> {
    let context = Context::from_serialize(variables).map_err(|e| {
        IntegrationError::new(
            IntegrationErrorKind::ScriptExecution,
            format!("Failed to build template context: {}", e),
        )
    })?;

    let template_key = scoped_id.to_string();
    let (tx, rx) = mpsc::channel();

    thread::spawn(move || {
        let result = TERA_ENGINE
            .read()
            .map_err(|e| TemplateError::SyntaxError(format!("Failed to acquire Tera read lock: {}", e)))
            .and_then(|tera| {
                tera.render(&template_key, &context).map_err(|e| {
                    let error_msg = e.to_string();
                    if error_msg.contains("variable") && error_msg.contains("not found") {
                        TemplateError::UndefinedVariable(error_msg)
                    } else if error_msg.contains("recursion") {
                        TemplateError::ExecutionLimit(error_msg)
                    } else {
                        TemplateError::SyntaxError(error_msg)
                    }
                })
            });
        let _ = tx.send(result);
    });

    let wait = || rx.recv_timeout(Duration::from_secs(RENDER_TIMEOUT_SECS));
    let recv_res = match tokio::runtime::Handle::try_current() {
        Ok(h) if matches!(h.runtime_flavor(), tokio::runtime::RuntimeFlavor::MultiThread) => {
            tokio::task::block_in_place(wait)
        }
        _ => wait(),
    };
    match recv_res {
        Ok(result) => result.map_err(IntegrationError::from),
        Err(mpsc::RecvTimeoutError::Timeout) => Err(TemplateError::ExecutionLimit(format!(
            "Template '{}' rendering exceeded {}s timeout",
            display_id, RENDER_TIMEOUT_SECS
        ))
        .into()),
        Err(mpsc::RecvTimeoutError::Disconnected) => Err(TemplateError::ExecutionLimit(
            "Template rendering thread panicked".to_string(),
        )
        .into()),
    }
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
        let template_key = valkey_template_key(site_id, id).map_err(IntegrationError::from)?;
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
                register_template_in_memory_for_site(site_id, id, &content)?;
            }
            None => {
                return Err(TemplateError::NotFound(id.to_string()).into());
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
    if template.len() > MAX_RENDER_STRING_TEMPLATE_BYTES {
        return Err(TemplateError::ExecutionLimit(format!(
            "render_string template size {} exceeds {} byte limit",
            template.len(),
            MAX_RENDER_STRING_TEMPLATE_BYTES
        ))
        .into());
    }
    let vars_len = serde_json::to_string(variables).map(|s| s.len()).unwrap_or(0);
    if vars_len > MAX_RENDER_STRING_VARS_BYTES {
        return Err(TemplateError::ExecutionLimit(format!(
            "render_string variables size {} exceeds {} byte limit",
            vars_len, MAX_RENDER_STRING_VARS_BYTES
        ))
        .into());
    }
    let for_depth = max_for_loop_depth(template);
    if for_depth > MAX_AD_HOC_FOR_DEPTH {
        return Err(TemplateError::ExecutionLimit(format!(
            "render_string nested loop depth {} exceeds limit {}",
            for_depth, MAX_AD_HOC_FOR_DEPTH
        ))
        .into());
    }

    let deadline = Instant::now() + Duration::from_millis(RENDER_STRING_TIMEOUT_MS);
    let template_owned = template.to_string();
    let context = Context::from_serialize(variables).map_err(|e| {
        IntegrationError::new(
            IntegrationErrorKind::ScriptExecution,
            format!("Failed to build template context: {}", e),
        )
    })?;

    // If invoked from inside the Tokio multi-threaded Concurrent lane, move
    // both the slot wait and the render wait off the Tokio worker via
    // `block_in_place` so other tenants' commands (e.g. `ping`) never starve.
    let run_budgeted = move || -> IntegrationResult<String> {
        let slot = AdHocRenderSlot::acquire(deadline).map_err(IntegrationError::from)?;
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let _slot = slot;
            let mut tera = Tera::default();
            no_environment(&mut tera);
            tera.autoescape_on(vec![".html", ".htm", ".xml"]);

            // Use .html extension to ensure auto-escaping (P2DF003 fix)
            let temp_id = "__temp__.html";
            let res = tera
                .add_raw_template(temp_id, &template_owned)
                .map_err(|e| TemplateError::SyntaxError(format!("Failed to parse template: {}", e)))
                .and_then(|()| {
                    tera.render(temp_id, &context)
                        .map_err(|e| TemplateError::SyntaxError(e.to_string()))
                })
                .and_then(|out| {
                    if out.len() > MAX_RENDER_OUTPUT_BYTES {
                        Err(TemplateError::ExecutionLimit(format!(
                            "render_string output size {} exceeds {} byte limit",
                            out.len(),
                            MAX_RENDER_OUTPUT_BYTES
                        )))
                    } else {
                        Ok(out)
                    }
                });
            let _ = tx.send(res);
        });

        let remaining = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or(Duration::ZERO);
        match rx.recv_timeout(remaining) {
            Ok(result) => result.map_err(IntegrationError::from),
            Err(mpsc::RecvTimeoutError::Timeout) => Err(TemplateError::ExecutionLimit(format!(
                "render_string exceeded {}ms execution budget",
                RENDER_STRING_TIMEOUT_MS
            ))
            .into()),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(TemplateError::ExecutionLimit(
                "render_string worker panicked".to_string(),
            )
            .into()),
        }
    };

    match tokio::runtime::Handle::try_current() {
        Ok(h) if matches!(h.runtime_flavor(), tokio::runtime::RuntimeFlavor::MultiThread) => {
            tokio::task::block_in_place(run_budgeted)
        }
        _ => run_budgeted(),
    }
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
    let prefix = format!("{}__", site);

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
    let prefix = format!("{}__", site);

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
        assert!(!tera.templates.contains_key("iso_a__part"));
        assert!(!tera.templates.contains_key("iso_a__page"));
        assert!(tera.templates.contains_key("iso_b__part"));
        assert!(tera.templates.contains_key("iso_b__page"));
        drop(tera);

        let html_b = render_registered_template_with_timeout("iso_b__page", "page", &json!({}))
            .expect("iso_b page still renders");
        assert_eq!(html_b, "B-part");
    }

    #[test]
    fn site_scoped_keys_and_validation() {
        assert_eq!(scoped_template_key("site_a", "homepage").unwrap(), "site_a__homepage");
        assert_eq!(valkey_template_key("site_a", "homepage").unwrap(), "{site_a}:template:homepage");
        assert_eq!(scoped_template_key("", "homepage").unwrap(), "default__homepage");
        // Idempotent when tenant_guard::own_templates has already stamped `{site}__`
        assert_eq!(scoped_template_key("site_a", "site_a__homepage").unwrap(), "site_a__homepage");
        assert_eq!(valkey_template_key("site_a", "site_a__homepage").unwrap(), "{site_a}:template:homepage");
        assert_eq!(
            rewrite_site_includes("site_a", r#"{% include "site_a__header" %}"#).unwrap(),
            r#"{% include "site_a__header" %}"#
        );
        // Another site's prefix is NOT stripped — still scoped under site_a
        assert_eq!(scoped_template_key("site_a", "site_b__homepage").unwrap(), "site_a__site_b__homepage");
        assert!(scoped_template_key("bad__site", "homepage").is_err());
        assert!(scoped_template_key("bad:site", "homepage").is_err());
    }
}
