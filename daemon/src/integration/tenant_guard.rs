//! Who a command is from, and what a tenant may do to the shared topology.
//!
//! The caller is the stream a command was read from: a site's credential can write only its own
//! tag, while `ss` is whatever the caller wrote. A served constellation's own tag belongs to the
//! daemon and the operator's tools (clients only read it), and is not limited here.

use crate::daemon::Command;
use crate::integration::handlers::types::CommandResult;
use log::warn;
use serde_json::Value;

// Rules name commands in their canonical spelling (see `canonical`): the dispatcher accepts every spelling a
// handler registers, so a rule keyed on one spelling let the others through (`TOPO_DELETE`, `REGISTER_FORMAT`).
const REGISTER: [&str; 1] = ["register_service"];
const DEREGISTER: [&str; 1] = ["deregister_service"];
const EDGE_WRITE: [&str; 2] = ["topology_edge_add", "topology_edge_remove"];
const TOPOLOGY_SELF_SCOPED: [&str; 2] = ["topology_deps", "topology_dependents"];
const CHANNEL_OPERATOR: [&str; 6] = ["channel_open", "direct_provision", "channel_info", "channel_list", "direct_info", "direct_list"];
const OPERATOR_ORCHESTRATION: [&str; 8] = [
    "constellation_status",
    "topology_checkpoint",
    "topology_what_if",
    "topology_blast_radius",
    "extension_supervisor_status",
    "custom_topo_create",
    "custom_topo_drop",
    "custom_topo_checkpoint",
];
const STREAM_READ: [&str; 4] = ["stream_info", "stream_group_info", "stream_consumer_info", "stream_pending"];
const DISCOVER_ENDPOINTS: [&str; 2] = ["discover_with_endpoints", "service_endpoints"];

fn text<'a>(p: &'a Value, k: &str) -> &'a str { p.get(k).and_then(Value::as_str).unwrap_or("") }

/// The one spelling a rule is written in: lower case, a camelCase capital starting a new `_` word.
/// `registerService`, `REGISTER_SERVICE` and `register_service` are one command to the guard.
pub fn canonical(command: &str) -> String {
    let mut out = String::with_capacity(command.len() + 4);
    let mut after_lower = false;
    for ch in command.chars() {
        if ch.is_ascii_uppercase() {
            if after_lower {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
            after_lower = false;
        } else {
            out.push(ch);
            after_lower = ch.is_ascii_lowercase() || ch.is_ascii_digit();
        }
    }
    out
}

/// Why `tenant` may not run this command, if it may not. Pure, so a test can read every rule.
pub fn refusal(tenant: &str, command: &str, p: &Value) -> Option<String> {
    let canon = canonical(command);
    let c = canon.as_str();
    if REGISTER.contains(&c) {
        let id = text(p, "id");
        if id != tenant {
            return Some(format!("{} may register only itself, not {:?}: other services register through the operator's manifest", tenant, id));
        }
        // A provider or a placement receives other tenants' relayed work: those come from the manifest.
        if !matches!(text(p, "shape"), "" | "site" | "web" | "3.1" | "app" | "headless" | "3.2") {
            return Some(format!("{} may not register as a {}", tenant, text(p, "shape")));
        }
        for k in ["constellation", "holds", "peers", "on"] {
            if p.get(k).is_some_and(|v| !v.is_null() && v != &Value::Array(vec![])) {
                return Some(format!("{} may not declare {}: routing facts come from the operator's manifest", tenant, k));
            }
        }
    } else if DEREGISTER.contains(&c) {
        let id = p.get("service_id").or_else(|| p.get("id")).and_then(Value::as_str).unwrap_or("");
        if id != tenant {
            return Some(format!("{} may deregister only itself, not {:?}", tenant, id));
        }
    } else if EDGE_WRITE.contains(&c) {
        if text(p, "from") != tenant {
            return Some(format!("{} may change only its own edges, not those of {:?}", tenant, text(p, "from")));
        }
    } else if TOPOLOGY_SELF_SCOPED.contains(&c) {
        if !text(p, "constellation").is_empty() {
            return Some(format!("{} may not query another constellation with {}", tenant, command));
        }
        if text(p, "id") != tenant {
            return Some(format!("{} may run {} only for itself, not {:?}", tenant, command, text(p, "id")));
        }
    } else if c == "topology_cycle_check" {
        if !text(p, "constellation").is_empty() {
            return Some(format!("{} may not query another constellation with {}", tenant, command));
        }
        let from = text(p, "from");
        let to = text(p, "to");
        if from.is_empty() || to.is_empty() {
            return Some(format!("{} may not run whole-graph {}: estate load ordering belongs to the operator", tenant, command));
        }
        if from != tenant {
            return Some(format!("{} may cycle-check only its own edges, not those of {:?}", tenant, from));
        }
    } else if c == "topology_unmet_requires" {
        if !text(p, "constellation").is_empty() {
            return Some(format!("{} may not query another constellation with {}", tenant, command));
        }
        let id = text(p, "id");
        if id.is_empty() {
            return Some(format!("{} may not run whole-constellation {}: estate audit belongs to the operator", tenant, command));
        }
        if id != tenant {
            return Some(format!("{} may inspect unmet_requires only for itself, not {:?}", tenant, id));
        }
    } else if CHANNEL_OPERATOR.contains(&c) {
        return Some(format!("{} may not open or list channels: channels are provisioned by the operator", tenant));
    } else if OPERATOR_ORCHESTRATION.contains(&c) {
        return Some(format!("{} may not run {}: estate orchestration belongs to the operator", tenant, command));
    } else if STREAM_READ.contains(&c) {
        let stream = text(p, "stream");
        if crate::config::site_of_stream_key(stream) != Some(tenant) {
            return Some(format!("{} may read only its own streams, not {:?}", tenant, stream));
        }
    } else if DISCOVER_ENDPOINTS.contains(&c) {
        if let Some(reg) = p.get("endpoint_registry").and_then(Value::as_str) {
            if crate::config::site_of_stream_key(reg) != Some(tenant) {
                return Some(format!("{} may read only its own endpoint registry, not {:?}", tenant, reg));
            }
        }
    } else if c == "register_format" || c == "rf" {
        return Some(format!("{} may not register a format: formats are shared, and the operator's", tenant));
    } else if c.starts_with("topo_") || c.starts_with("registry_") || c.starts_with("cross_") {
        return Some(format!("{} may not use {}: named topologies are shared, and the operator's", tenant, command));
    }
    None
}

/// The tenant a stream belongs to; None for a served constellation's own stream or an untagged one.
pub fn tenant_of_stream(stream_key: &str) -> Option<&str> {
    let tag = crate::config::site_of_stream_key(stream_key).filter(|t| !t.is_empty())?;
    if crate::constellation::served().iter().any(|c| c.name == tag) {
        return None;
    }
    Some(tag)
}

/// Name the caller by its stream and apply the rules. The refusal, if any, is the command's answer.
pub fn apply(stream_key: &str, command: &mut Command) -> Option<CommandResult> {
    let tenant = tenant_of_stream(stream_key)?;
    if command.site_id != tenant {
        if !command.site_id.is_empty() {
            warn!("Command {} on {}'s stream names site {:?}: answered as {}", command.command, tenant, command.site_id, tenant);
        }
        command.site_id = tenant.to_string();
    }
    if let Some(why) = refusal(tenant, &command.command, &command.parameters) {
        warn!("Refused: {}", why);
        return Some(CommandResult::error(why));
    }
    if let Some(why) = own_templates(tenant, command) {
        warn!("Refused: {}", why);
        return Some(CommandResult::error(why));
    }
    None
}

const TEMPLATE_COMMANDS: [&str; 5] = [
    "template_fragment",
    "render_template",
    "serve_fragment",
    "delete_template",
    "invalidate_template",
];

/// Separator between `{tenant}` and bare template ID (cannot appear in site IDs or template IDs).
pub const TEMPLATE_KEY_SEP: &str = "|";

fn owned_template_name(tenant: &str, id: &str) -> String {
    format!("{}{}{}", tenant, TEMPLATE_KEY_SEP, id)
}

/// Pure regex helper (zero Tera dependency): returns true if any `include`, `extends`,
/// or `import` tag does not start with a single quoted literal template name.
fn names_a_template_otherwise(content: &str) -> bool {
    lazy_static::lazy_static! {
        static ref TAG_PATTERN: regex::Regex = regex::Regex::new(
            r"\{%[-+]?\s*(?:include|extends|import)\b\s*(.?)"
        ).unwrap();
    }
    TAG_PATTERN
        .captures_iter(content)
        .any(|c| !matches!(&c[1], "\"" | "'"))
}

/// Pure regex helper (zero Tera dependency): rewrite every literal
/// `{% include|extends|import 'name' %}` directive into `{tenant}|{name}`.
fn rewrite_site_includes(tenant: &str, content: &str) -> Result<String, String> {
    if tenant.is_empty() || tenant.contains('|') || tenant.contains("__") {
        return Err(format!("invalid tenant id {:?}", tenant));
    }
    if names_a_template_otherwise(content) {
        return Err(
            "Templates may only include, extend, or import a single quoted template name"
                .to_string(),
        );
    }
    lazy_static::lazy_static! {
        static ref NAMED_INCLUDE: regex::Regex = regex::Regex::new(
            r#"(\{%[-+]?\s*(?:include|extends|import)\s+)(["'])([^"']+)["']"#
        ).unwrap();
    }
    let prefix = format!("{}{}", tenant, TEMPLATE_KEY_SEP);
    for cap in NAMED_INCLUDE.captures_iter(content) {
        let bare = cap[3].strip_prefix(&prefix).unwrap_or(&cap[3]);
        if bare.is_empty() || bare.contains('|') || bare.contains("__") || bare.contains("..") {
            return Err(format!("invalid included template name {:?}", &cap[3]));
        }
    }
    Ok(NAMED_INCLUDE
        .replace_all(content, |c: &regex::Captures| {
            let bare = c[3].strip_prefix(&prefix).unwrap_or(&c[3]);
            format!("{}{}{}{}{}{}", &c[1], &c[2], tenant, TEMPLATE_KEY_SEP, bare, &c[2])
        })
        .into_owned())
}

/// Scope every tenant's template IDs and literal `include`/`extends`/`import`
/// targets with `{tenant}|` at the daemon guard boundary.
///
/// This guarantees cross-tenant template isolation for both out-of-process
/// `gnode-cms-worker` and legacy compiled-in CMS handlers, with zero `tera`
/// crate dependency in base `gNode`.
fn own_templates(tenant: &str, command: &mut Command) -> Option<String> {
    if !TEMPLATE_COMMANDS.contains(&canonical(&command.command).as_str()) {
        return None;
    }
    let p = command.parameters.as_object_mut()?;
    if let Some(id) = p.get("template_id").and_then(Value::as_str).map(str::to_string) {
        if id.contains('|') || id.contains("__") {
            return Some(format!(
                "{} may not use '|' or '__' in template_id {:?}",
                tenant, id
            ));
        }
        p.insert("template_id".into(), Value::String(owned_template_name(tenant, &id)));
    }
    if let Some(content) = p.get("content").and_then(Value::as_str).map(str::to_string) {
        if names_a_template_otherwise(&content) {
            return Some(format!("{} may name a template only as one quoted name", tenant));
        }
        match rewrite_site_includes(tenant, &content) {
            Ok(rewritten) => {
                p.insert("content".into(), Value::String(rewritten));
            }
            Err(e) => {
                return Some(format!("{} invalid template include: {}", tenant, e));
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn refused(c: &str, p: Value) -> bool { refusal("site_a", c, &p).is_some() }

    #[test]
    fn a_tenant_registers_only_itself_and_never_routing_facts() {
        assert!(!refused("register_service", json!({"id": "site_a", "shape": "site", "axes": {}})));
        assert!(!refused("register_service", json!({"id": "site_a", "holds": [], "constellation": null})));
        for alias in ["register_service", "registerService", "REGISTER_SERVICE"] {
            assert!(refused(alias, json!({"id": "site_b"})), "{alias} took another id");
        }
        assert!(refused("register_service", json!({})));
        for shape in ["node", "1", "component", "2"] {
            assert!(refused("register_service", json!({"id": "site_a", "shape": shape})));
        }
        for shape in ["daemon", "service", "3.3"] {
            assert!(refused("register_service", json!({"id": "site_a", "shape": shape})), "a tenant as a provider receives others' relayed work");
        }
        assert!(refused("register_service", json!({"id": "site_a", "shape": "site", "on": "node-alpha"})));
        for extra in [json!({"holds": ["x"]}), json!({"peers": ["x"]}), json!({"constellation": "acme"})] {
            let mut p = json!({"id": "site_a"});
            p.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            assert!(refused("register_service", p));
        }
    }

    #[test]
    fn a_tenant_deregisters_only_itself() {
        assert!(!refused("deregister_service", json!({"service_id": "site_a"})));
        assert!(!refused("deregister_service", json!({"id": "site_a"})));
        for alias in ["deregister_service", "deregisterService", "DEREGISTER_SERVICE"] {
            assert!(refused(alias, json!({"service_id": "site_b"})));
            assert!(refused(alias, json!({"id": "node-alpha"})));
        }
        assert!(refused("deregister_service", json!({})));
    }

    #[test]
    fn edges_and_channels() {
        assert!(!refused("topology_edge_add", json!({"from": "site_a", "to": "gCore"})));
        assert!(refused("topology_edge_add", json!({"from": "gCore", "to": "site_a"})));
        assert!(refused("topology_edge_remove", json!({"from": "site_b", "to": "gCore"})));
        assert!(!refused("topology_edge_list", json!({"id": "site_b"})));
        assert!(refused("channel_open", json!({"target_site": "site_b"})));
        assert!(refused("direct_provision", json!({"target_site": "site_b"})));
        assert!(refused("channel_list", json!({})));
    }

    #[test]
    fn a_tenant_reads_only_its_own_streams_and_no_shared_topology() {
        assert!(!refused("stream_info", json!({"stream": "{site_a}:gnode:unified:production"})));
        for s in ["{site_b}:gnode:unified:production", "{geodineum}:gnode:health", ""] {
            assert!(refused("stream_pending", json!({"stream": s})), "{s}");
        }
        assert!(refused("stream_info", json!({})));
        assert!(!refused("discover_with_endpoints", json!({"endpoint_registry": "{site_a}:gnode:endpoints"})));
        assert!(refused("discover_with_endpoints", json!({"endpoint_registry": "{site_b}:gnode:endpoints"})));
        for c in ["topo_create", "topo_delete", "topo_map_entity", "registry_get", "cross_union"] {
            assert!(refused(c, json!({"name": "x"})));
        }
    }

    #[test]
    fn a_rule_holds_for_every_spelling_of_its_command() {
        assert_eq!(canonical("registerService"), "register_service");
        assert_eq!(canonical("REGISTER_SERVICE"), "register_service");
        assert_eq!(canonical("TOPO_DELETE"), "topo_delete");
        assert_eq!(canonical("topoMapEntity"), "topo_map_entity");
        for c in ["TOPO_DELETE", "TOPO_CREATE", "TOPO_MAP_ENTITY", "topoDelete", "REGISTRY_GET", "registryRemove", "CROSS_UNION"] {
            assert!(refused(c, json!({"name": "deps", "confirm": "CONFIRM"})), "{c}");
        }
        for c in ["REGISTER_FORMAT", "registerFormat", "CHANNEL_OPEN", "directProvision"] {
            assert!(refused(c, json!({})), "{c}");
        }
        assert!(refused("STREAM_PENDING", json!({"stream": "{site_b}:gnode:unified:production"})));
        assert!(refused("DISCOVER_WITH_ENDPOINTS", json!({"endpoint_registry": "{site_b}:gnode:endpoints"})));
        assert!(refused("serviceEndpoints", json!({"endpoint_registry": "{site_b}:gnode:endpoints"})));
        assert!(refused("TOPOLOGY_EDGE_ADD", json!({"from": "gCore", "to": "site_a"})));
        assert!(!refused("TOPOLOGY_STATUS", json!({})));
        let c = Command { id: "1".into(), command: "TEMPLATE_FRAGMENT".into(),
            parameters: json!({"template_id": "t", "content": r#"{% include ["site_b__home"] %}"#}),
            site_id: "site_a".into(), node_id: "n".into(), timestamp: 0.0 };
        for spelling in ["TEMPLATE_FRAGMENT", "templateFragment", "renderTemplate"] {
            let mut e = Command { command: spelling.into(), ..c.clone() };
            assert!(apply("{site_a}:gnode:unified:production", &mut e).is_some(), "{spelling}");
        }
    }

    #[test]
    fn every_token_the_daemon_accepts_meets_the_rule_of_its_command() {
        // The dispatcher's own inventory, signed extensions included when they are compiled in: whatever
        // spelling a handler registers, a guarded command is refused in it.
        let registry = crate::integration::command_handler::CommandHandlerRegistry::new();
        let inventory = registry.command_inventory();
        let tokens: Vec<&str> = inventory["tokens"].as_array().expect("tokens").iter().filter_map(Value::as_str).collect();
        assert!(tokens.contains(&"REGISTER_SERVICE"), "the inventory is the dispatcher's");
        let hostile = json!({"id": "site_b", "service_id": "site_b", "from": "site_b", "name": "deps", "confirm": "CONFIRM",
            "stream": "{site_b}:gnode:unified:production", "endpoint_registry": "{site_b}:gnode:endpoints"});
        let guarded = |c: &str| REGISTER.contains(&c) || DEREGISTER.contains(&c) || EDGE_WRITE.contains(&c)
            || TOPOLOGY_SELF_SCOPED.contains(&c) || c == "topology_cycle_check" || c == "topology_unmet_requires"
            || CHANNEL_OPERATOR.contains(&c) || OPERATOR_ORCHESTRATION.contains(&c)
            || STREAM_READ.contains(&c) || DISCOVER_ENDPOINTS.contains(&c)
            || c == "register_format" || c == "rf" || c.starts_with("topo_") || c.starts_with("registry_") || c.starts_with("cross_");
        for t in &tokens {
            if guarded(&canonical(t)) {
                assert!(refused(t, hostile.clone()), "{t} is accepted by the dispatcher and passed the guard");
            }
        }
    }

    #[test]
    fn everything_else_passes_untouched() {
        for c in ["ping", "money_sum", "template_fragment", "discover_with_endpoints", "topology_status"] {
            assert!(!refused(c, json!({"id": "site_b"})));
        }
    }

    #[test]
    fn a_sites_templates_carry_its_name_includes_too() {
        // Guard scopes template_id and literal include/extends/import targets to the
        // daemon-stamped tenant so even signed legacy CMS handlers cannot cross tenants.
        let mut c = Command { id: "1".into(), command: "template_fragment".into(),
            parameters: json!({"template_id": "home", "content": r#"{% include "head" %}{%- extends 'base' %}{{ x }}"#}),
            site_id: "spoofed".into(), node_id: "n".into(), timestamp: 0.0 };
        assert!(apply("{site_a}:gnode:unified:production", &mut c).is_none());
        assert_eq!(c.site_id, "site_a");
        assert_eq!(c.parameters["template_id"], "site_a|home");
        assert_eq!(c.parameters["content"], r#"{% include "site_a|head" %}{%- extends 'site_a|base' %}{{ x }}"#);
        let mut r = Command { command: "render_template".into(), parameters: json!({"template_id": "home"}), ..c.clone() };
        assert!(apply("{site_b}:gnode:unified:production", &mut r).is_none());
        assert_eq!(r.site_id, "site_b");
        assert_eq!(r.parameters["template_id"], "site_b|home");
        // Cross-tenant namespace spoofing via `|` or legacy `__` is refused outright.
        for bad_id in ["site_a|home", "site_a__home"] {
            let mut spoof = Command { command: "render_template".into(), parameters: json!({"template_id": bad_id}), ..c.clone() };
            assert!(apply("{site_b}:gnode:unified:production", &mut spoof).is_some(), "{bad_id}");
        }
        for evil in [r#"{% include ["site_b|home"] %}"#, "{%- include [ 'x' ] %}", "{%include x%}", "{% extends [\"x\"] %}"] {
            let mut e = Command { command: "template_fragment".into(), parameters: json!({"template_id": "t", "content": evil}), ..c.clone() };
            assert!(apply("{site_a}:gnode:unified:production", &mut e).is_some(), "{evil}");
        }
    }

    #[test]
    fn the_caller_is_the_stream_not_what_it_wrote() {
        let mut c = Command { id: "1".into(), command: "deregister_service".into(), parameters: json!({"service_id": "site_b"}),
            site_id: "site_b".into(), node_id: "n".into(), timestamp: 0.0 };
        assert!(apply("{site_a}:gnode:unified:production", &mut c).is_some(), "writing ss = the victim must not pass");
        assert_eq!(c.site_id, "site_a");
        let mut own = Command { parameters: json!({"service_id": "site_a"}), ..c.clone() };
        assert!(apply("{site_a}:gnode:unified:production", &mut own).is_none());
        assert_eq!(tenant_of_stream("no-tag"), None);
    }

    #[test]
    fn dependency_reasoning_verbs_are_scoped_to_self_and_whole_graph_is_operator_only() {
        // Blast radius is always operator-only (reveals other tenants' sites on nodes/providers)
        for alias in ["topology_blast_radius", "TOPOLOGY_BLAST_RADIUS", "topologyBlastRadius"] {
            assert!(refused(alias, json!({"id": "site_a"})), "{alias} must refuse even self for tenant");
            assert!(refused(alias, json!({"id": "node-alpha"})), "{alias}");
        }
        // deps / dependents: self allowed, other entities & foreign constellations refused
        for cmd in ["topology_deps", "TOPOLOGY_DEPS", "topology_dependents", "TOPOLOGY_DEPENDENTS"] {
            assert!(!refused(cmd, json!({"id": "site_a"})), "{cmd} self allowed");
            assert!(refused(cmd, json!({"id": "site_b"})), "{cmd} other tenant refused");
            assert!(refused(cmd, json!({"id": "gCore"})), "{cmd} shared component refused");
            assert!(refused(cmd, json!({})), "{cmd} missing id refused");
            assert!(refused(cmd, json!({"id": "site_a", "constellation": "acme"})), "{cmd} foreign constellation refused");
        }
        // cycle_check: whole-graph refused, pair from self allowed, pair from other refused
        for cmd in ["topology_cycle_check", "TOPOLOGY_CYCLE_CHECK"] {
            assert!(refused(cmd, json!({})), "{cmd} whole-graph refused for tenant");
            assert!(refused(cmd, json!({"from": "site_b", "to": "gCore"})), "{cmd} other from refused");
            assert!(refused(cmd, json!({"from": "site_a"})), "{cmd} missing to refused");
            assert!(!refused(cmd, json!({"from": "site_a", "to": "gCore"})), "{cmd} self edge check allowed");
            assert!(refused(cmd, json!({"from": "site_a", "to": "gCore", "constellation": "acme"})), "{cmd} foreign constellation refused");
        }
        // unmet_requires: whole-constellation refused, self allowed, other refused
        for cmd in ["topology_unmet_requires", "TOPOLOGY_UNMET_REQUIRES"] {
            assert!(refused(cmd, json!({})), "{cmd} whole-constellation refused for tenant");
            assert!(refused(cmd, json!({"id": "site_b"})), "{cmd} other tenant refused");
            assert!(!refused(cmd, json!({"id": "site_a"})), "{cmd} self audit allowed");
            assert!(refused(cmd, json!({"id": "site_a", "constellation": "acme"})), "{cmd} foreign constellation refused");
        }
    }
}
