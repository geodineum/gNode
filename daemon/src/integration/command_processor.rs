// Command Processor Module for gNode
//
// This module provides a consolidated, standardized approach to command processing
// in the gNode daemon. It handles command parsing, execution, and response sending,
// eliminating duplication across multiple modules.
//
// The command processor addresses several key challenges:
// 1. Unifies parsing logic from multiple sources
// 2. Provides a consistent pipeline for processing commands
// 3. Standardizes error handling and response generation
// 4. Eliminates redundant code paths across the codebase
// 5. Ensures consistent behavior regardless of the source of commands

use log::{debug, warn, info};
use redis::{Connection, Commands};
use serde_json::Value;
use std::collections::HashMap;
use regex::Regex;
use crate::integration::CommandHandlerRegistry;
use crate::daemon::LogLevel;
use crate::integration::OptimizedCommand;
use crate::integration::command_handler::unknown_command_error;
use crate::daemon::Response;
use crate::integration::error_handlings::log_error;

use crate::daemon::Command;

use crate::integration::error_handlings::{IntegrationResult, stream_processing_error};
use crate::utils::{get_field, get_field_opt};

// Commit 1.5.a (GN-D2.02): per-message size cap for tenant-submitted JSON
// arriving via ValKey stream bodies. XADD stream MAXLEN bounds total messages
// but NOT per-message nesting / payload size, so a malicious tenant could pin
// a worker thread parsing a deeply nested or huge `parameters` blob and break
// multi-tenant isolation. serde_json's default recursion limit (128) already
// caps depth; this helper adds the missing size check before the parse.
const MAX_PARAMS_BYTES: usize = 64 * 1024;

/// Parse tenant-submitted JSON with a per-message size cap enforced before
/// deserialization. Returns `Err(String)` with a short reason on size or
/// parse failure; callers translate that to their existing log-and-fallback
/// idiom (Value::Null, empty object, etc.).
fn parse_params_safely(s: &str) -> Result<Value, String> {
    if s.len() > MAX_PARAMS_BYTES {
        return Err(format!(
            "payload {} bytes exceeds per-message cap {} bytes",
            s.len(),
            MAX_PARAMS_BYTES
        ));
    }
    serde_json::from_str(s).map_err(|e| e.to_string())
}

// Pre-XADD validate: every emission to the unified stream is checked
// against the published `unified_command` contract before the XADD hits
// ValKey. Fails loud by design — never emit an off-contract message.
// Contract is loaded once at first use; subsequent calls hit the OnceLock
// fast path.
use std::sync::OnceLock;

static UNIFIED_CONTRACT: OnceLock<Option<crate::geodineum_schema::StreamContract>> = OnceLock::new();

/// Resolve the gNode schemas dir the same way daemon.rs:run() does — env var
/// with a compile-time CARGO_MANIFEST_DIR fallback. Keeps the two sides in
/// sync without a cross-module coupling.
fn unified_command_contract() -> Option<&'static crate::geodineum_schema::StreamContract> {
    UNIFIED_CONTRACT
        .get_or_init(|| {
            let schemas_dir = std::env::var("GNODE_SCHEMAS_DIR").unwrap_or_else(|_| {
                concat!(env!("CARGO_MANIFEST_DIR"), "/../config/schemas").to_string()
            });
            let contracts = crate::geodineum_schema::load_contracts(std::path::Path::new(&schemas_dir));
            contracts
                .into_iter()
                .find(|c| c.name == "unified_command")
        })
        .as_ref()
}

/// Convert (key, value) pairs into the HashMap shape validate() expects and
/// run validation against the cached contract. Returns Ok(()) when the
/// contract is unavailable (dev-box without GNODE_SCHEMAS_DIR) — the daemon
/// startup path already fail-fasts on missing schemas dir, so this is only
/// reachable in unit tests.
fn validate_pre_xadd(
    field_pairs: &[(String, String)],
    site: &str,
) -> Result<(), String> {
    let Some(contract) = unified_command_contract() else {
        debug!("pre-XADD validate: unified_command contract not loaded; skipping at {}", site);
        return Ok(());
    };
    let fields: HashMap<String, String> = field_pairs
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let errors = crate::geodineum_schema::validate(contract, &fields);
    if errors.is_empty() {
        return Ok(());
    }
    let summary = errors
        .iter()
        .map(|e| format!("{}: {}", e.field, e.reason))
        .collect::<Vec<_>>()
        .join("; ");
    Err(format!("unified_command validate failed at {}: {}", site, summary))
}

// Re-export Command for compatibility with modules that
// were previously using format_handler::Command
pub use crate::daemon::Command as FormatCommand;

/// Simple Response format for command processing results
#[derive(Debug, Clone)]
pub struct FormatResponse {
    /// Status of the command execution ("ok" or "error")
    pub status: String,
    
    /// Result data (if successful)
    pub result: Option<Value>,
    
    /// Error message (if failed)
    pub error: Option<String>,
}

impl FormatResponse {
    /// Create a success response with any value
    pub fn success<T: Into<Value>>(result: T) -> Self {
        Self {
            status: "ok".to_string(),
            result: Some(result.into()),
            error: None,
        }
    }
    
    /// Create an error response with a message
    pub fn error(message: &str) -> Self {
        Self {
            status: "error".to_string(),
            result: None,
            error: Some(message.to_string()),
        }
    }
}

/// Process a command and send a response
  ///
  /// This function provides a standardized pipeline for processing commands and
  /// sending responses. It handles error recovery, batch operations, and provides
  /// consistent logging.
  ///
  /// # Arguments
  ///
  /// * `connection` - Redis connection
  /// * `topology` - Shared geometric topology
  /// * `command` - Command to process
  /// * `response_stream` - Stream to send the response to
  /// * `site_id` - Site identifier for namespacing
  /// * `debug_mode` - Whether debug mode is enabled
  ///
  /// # Returns
  ///
  /// * `IntegrationResult<String>` - Message ID of the response or error
  pub fn process_command(
    connection: &mut Connection,
    command: &Command,
    response_stream: &str,
    site_id: &str,
    debug_mode: bool
) -> IntegrationResult<String> {
    // Per-site rate limit (GN-D2.03). Rejection short-circuits before any
    // expensive work — topology read, FCALL, format dispatch — so a
    // flooding tenant can't monopolize this worker. Empty site_id (system
    // commands) bypasses the limit by design; see ratelimit.rs.
    crate::integration::ratelimit::try_acquire(site_id)?;

    // Log command processing
    if debug_mode {
        debug!("Processing command: {} (ID: {})", command.command, command.id);
    }

    // Special handling for format-related commands
    let is_format_command = matches!(command.command.as_str(),
        "register_format" | "list_formats" | "detect_format" | "convert_format" |
        "lf" | "df" | "cf" | "rf"
    );

    if is_format_command && debug_mode {
        debug!("Processing format-related command: {}", command.command);

        // Verify format processor accessibility (CMS extension)
        {
            use crate::daemon::GNodeDaemon;
            if let Some(_processor) = GNodeDaemon::get_format_processor_ref() {
                debug!("Format processor is accessible for command: {}", command.command);
            } else {
                debug!("Format processor not yet initialized");
            }
        }
    }

    // Use the unified stream implementation from command_handler
    crate::integration::command_handler::process_command_unified_stream(
        connection,
        command,
        response_stream, // We reuse the response_stream as the unified stream key
        site_id,
        debug_mode
    )
}


// Duplicate functions have been moved up to prevent name collisions

/// Parse a command from script format (flattened field-value pairs)
///
/// This function takes a vector of field-value pairs and extracts a command from them.
/// It's specifically designed for the format returned by ValKey functions and Lua scripts.
///
/// # Arguments
///
/// * `fields` - Vector of field-value pairs from the script
///
/// # Returns
///
/// * `Option<Command>` - The parsed command or None if parsing failed
pub fn parse_command_from_script_format(fields: Vec<(String, String)>) -> Option<Command> {
    if fields.is_empty() {
        return None;
    }

    // Process fields in pairs
    let mut field_map = HashMap::new();

    // If fields are already in key-value pairs
    for (key, value) in &fields {
        field_map.insert(key.clone(), value.clone());
    }

    // Resolve fields through the central canonical alias lists so this
    // parser, the RESP3 parser, and the key-based compute reader all
    // accept identical wire formats. See utils::field_names for the
    // single source of truth.
    use crate::utils::field_names;
    let command_id     = get_field(&field_map, field_names::ID);
    let command_name   = get_field(&field_map, field_names::CMD);
    let parameters_str = get_field(&field_map, field_names::PARAMS);
    let site_id        = get_field(&field_map, field_names::SOURCE_SITE);
    let node_id        = get_field(&field_map, field_names::SOURCE_NODE);
    let timestamp: f64 = get_field_opt(&field_map, field_names::TIMESTAMP)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    
    // Parse parameters JSON with size cap (GN-D2.02)
    let parameters_value = match parse_params_safely(&parameters_str) {
        Ok(v) => v,
        Err(e) => {
            warn!("Failed to parse parameters '{}': {}", parameters_str, e);
            serde_json::Value::Object(serde_json::Map::new())
        },
    };
    
    // Create command if we have required fields
    if !command_id.is_empty() && !command_name.is_empty() {
        let command = Command {
            id: command_id,
            command: command_name,
            parameters: parameters_value,
            site_id,
            node_id,
            timestamp,
        };
        
        Some(command)
    } else {
        None
    }
}

/// Parse a response from script read operation
///
/// Format: [["message_id", ["key1", "value1", "key2", "value2", ...]], ...]
///
/// # Arguments
///
/// * `json_str` - JSON string to parse
///
/// # Returns
///
/// * `Result<Vec<Command>, serde_json::Error>` - Parsed commands or error
pub fn parse_script_read_response(json_str: &str) -> serde_json::Result<Vec<Command>> {
    // Parse the JSON string
    let entries: Vec<Vec<Value>> = serde_json::from_str(json_str)?;
    let mut commands = Vec::new();
    
    // Process each message entry
    for entry in entries {
        if entry.len() == 2 {
            let _id = entry[0].as_str().unwrap_or("").to_string();
            
            // Get the fields array
            if let Some(fields) = entry[1].as_array() {
                // Process fields in pairs (key, value)
                let mut command_data = HashMap::new();
                let mut i = 0;
                
                while i + 1 < fields.len() {
                    let key = fields[i].as_str().unwrap_or("").to_string();
                    let value = fields[i+1].as_str().unwrap_or("").to_string();
                    command_data.insert(key, value);
                    i += 2;
                }
                
                // Resolve fields via central canonical lists so this parser
                // accepts the same wire format as parse_command_from_script_format
                // and the RESP3/key-based readers. See utils::field_names.
                use crate::utils::field_names;
                let command_id      = get_field(&command_data, field_names::ID);
                let command_name    = get_field(&command_data, field_names::CMD);
                let parameters_json = get_field(&command_data, field_names::PARAMS);
                let site_id         = get_field(&command_data, field_names::SOURCE_SITE);
                let node_id         = get_field(&command_data, field_names::SOURCE_NODE);
                let timestamp: f64  = get_field_opt(&command_data, field_names::TIMESTAMP)
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                
                // Parse parameters JSON with size cap (GN-D2.02)
                let parameters = match parse_params_safely(&parameters_json) {
                    Ok(v) => v,
                    Err(e) => {
                        debug!("Failed to parse parameters JSON: {}", e);
                        Value::Null
                    },
                };

                // Create command object
                let command = Command {
                    id: command_id,
                    command: command_name,
                    parameters,
                    site_id,
                    node_id,
                    timestamp,
                };
                
                commands.push(command);
            }
        }
    }
    
    Ok(commands)
}


/// Parse a response from script group read operation
///
/// Format: [["stream_name", [["message_id", ["key1", "value1", ...]], ...]], ...]
///
/// # Arguments
///
/// * `json_str` - JSON string to parse
///
/// # Returns
///
/// * `Result<HashMap<String, Vec<Command>>, serde_json::Error>` - Parsed commands by stream or error
pub fn parse_script_group_read_response(json_str: &str) -> serde_json::Result<HashMap<String, Vec<Command>>> {
    // Handle empty or nil responses from ValKey function
    if json_str.trim().is_empty() || json_str.trim() == "false" || json_str.trim() == "nil" || json_str.trim() == "[]" {
        return Ok(HashMap::new());
    }
    
    // Check if the response might be a RESP3 format response
    let resp3_patterns = [
        "bulk(bulk(string-data", 
        "RESP3_FORMAT",
        "int(",
        ">> RESP3_FORMAT"
    ];
    for pattern in resp3_patterns {
        if json_str.contains(pattern) {
            debug!("Detected RESP3 format response with pattern '{}' - using enhanced RESP3 parser", pattern);
            
            match parse_script_read_response(json_str) {
                Ok(commands) => {
                    let mut result = HashMap::new();
                    result.insert("default".to_string(), commands);
                    return Ok(result);
                },
                Err(e) => return Err(e),
            }
        }
    }
    
    // Check if the response is a valid JSON array
    if !json_str.trim().starts_with('[') {
        // Direct format from ValKey (not JSON-wrapped) - convert it to a proper stream entry format
        // This is mainly for compatibility with direct XREADGROUP results that weren't JSON encoded
        let mut result = HashMap::new();
        // Extract any messages that look like commands
        let command_pattern = r#"id"#;
        if json_str.contains(command_pattern) {
            // Crude parsing as fallback - look for command patterns in the text
            // This is not ideal but provides a fallback for direct ValKey responses
            let commands = Vec::new();
            if let Some(stream_name) = json_str.lines().next() {
                result.insert(stream_name.trim().to_string(), commands);
            }
        }
        return Ok(result);
    }
    
    // Standard parsing path - parse as JSON array
    let stream_entries: Vec<Vec<Value>> = match serde_json::from_str(json_str) {
        Ok(entries) => entries,
        Err(e) => {
            // Try to handle boolean/nil values wrapped as strings
            if json_str.trim() == "\"false\"" || json_str.trim() == "\"nil\"" {
                return Ok(HashMap::new());
            }
            
            // Try an alternative parsing approach for quote-escaped JSON
            if json_str.contains("\\\"") {
                // Try to unescape the JSON string
                let unescaped = json_str.replace("\\\"", "\"").replace("\\\\", "\\");
                match serde_json::from_str(&unescaped) {
                    Ok(entries) => entries,
                    Err(_) => return Err(e), // If that fails too, return the original error
                }
            } else {
                return Err(e);
            }
        }
    };
    
    let mut result = HashMap::new();
    
    // Process each stream entry
    for stream_entry in stream_entries {
        if stream_entry.len() == 2 {
            let stream_name = stream_entry[0].as_str().unwrap_or("").to_string();
            debug!("Processing stream: {}", stream_name);
            
            // Get the messages array
            if let Some(messages) = stream_entry[1].as_array() {
                let mut commands = Vec::new();
                debug!("Found {} messages in stream {}", messages.len(), stream_name);
                
                // Process each message
                for (msg_idx, message) in messages.iter().enumerate() {
                    debug!("Processing message {}/{} in stream {}", msg_idx+1, messages.len(), stream_name);
                    if let Some(msg_entry) = message.as_array() {
                        if msg_entry.len() == 2 {
                            let msg_id = msg_entry[0].as_str().unwrap_or("").to_string();
                            debug!("Message ID: {}", msg_id);
                            
                            // Get the fields array
                            if let Some(fields) = msg_entry[1].as_array() {
                                // Process fields in pairs (key, value)
                                let mut command_data = HashMap::new();
                                let mut i = 0;
                                debug!("Processing {} field pairs", fields.len() / 2);
                                
                                while i + 1 < fields.len() {
                                    let key = fields[i].as_str().unwrap_or("").to_string();
                                    let value = fields[i+1].as_str().unwrap_or("").to_string();
                                    command_data.insert(key, value);
                                    i += 2;
                                }
                                
                                // Extract command fields from the map (short-form preferred)
                                let command_id = get_field(&command_data, &["id", "request_id"]);
                                let command_name = get_field(&command_data, &["cmd", "c", "command"]);
                                let parameters_json = get_field(&command_data, &["params", "p", "parameters"]);
                                let site_id = get_field(&command_data, &["st", "site_id"]);
                                let node_id = get_field(&command_data, &["n", "node_id"]);
                                let timestamp: f64 = get_field_opt(&command_data, &["ts", "t", "timestamp"])
                                    .map(|s| s.parse().unwrap_or(0.0))
                                    .unwrap_or(0.0);

                                // Parse parameters JSON with size cap (GN-D2.02)
                                let parameters = match parse_params_safely(&parameters_json) {
                                    Ok(v) => v,
                                    Err(e) => {
                                        debug!("Failed to parse parameters JSON: {}", e);
                                        Value::Null
                                    },
                                };

                                // Create command object
                                let command = Command {
                                    id: command_id,
                                    command: command_name,
                                    parameters,
                                    site_id,
                                    node_id,
                                    timestamp,
                                };
                                
                                commands.push(command);
                            }
                        }
                    }
                }
                
                // Add commands for this stream
                result.insert(stream_name, commands);
            }
        }
    }
    
    Ok(result)
}

/// Parse script JSON response (combination of other parsing methods)
///
/// This is a convenience function that tries multiple parsing methods in sequence.
///
/// # Arguments
///
/// * `json_str` - JSON string to parse
///
/// # Returns
///
/// * `Vec<Command>` - Parsed commands
pub fn parse_script_json_response(json_str: &str) -> Vec<Command> {
    // First check if the data is empty or not valid JSON
    if json_str.trim().is_empty() || !json_str.trim().starts_with('[') {
        // Check if this might be a RESP3 format response
        if json_str.contains("bulk(") || json_str.contains("string-data") {
            debug!("Detected possible RESP3 format in parse_script_json_response");
            
            // Try RESP3 parser
            if let Ok(stream_commands) = parse_script_read_response(json_str) {
                return stream_commands;
            }
        }
        
        return Vec::new();
    }
    
    // First try regular read response format
    if let Ok(commands) = parse_script_read_response(json_str) {
        if !commands.is_empty() {
            return commands;
        }
    }
    
    // If unsuccessful or empty, try group read response format
    if let Ok(stream_commands) = parse_script_group_read_response(json_str) {
        let mut all_commands = Vec::new();
        for commands in stream_commands.values() {
            all_commands.extend(commands.clone());
        }
        if !all_commands.is_empty() {
            return all_commands;
        }
    }
    
    // If all previous attempts failed, return empty vector
    Vec::new()
}

/// Parse RESP3 protocol formatted responses from ValKey
/// 
/// This function extracts stream names, message IDs, and field-value pairs to build Command objects
/// from the RESP3 protocol format used by ValKey.
///
/// # Arguments
///
/// * `resp3_str` - RESP3 formatted string
///
/// # Returns
///
/// * `Result<HashMap<String, Vec<Command>>, serde_json::Error>` - Parsed commands by stream or error
/// 
/// Parse RESP3 stream response into structured commands.
/// Uses regex for reliable RESP3 field extraction.
pub fn parse_resp3_stream_response(resp3_str: &str) -> serde_json::Result<HashMap<String, Vec<Command>>> {
    // Check for integer responses - these are probably RESP3 numeric values
    if resp3_str.contains("int(") {
        debug!("Detected numeric RESP3 response: {}", resp3_str);
        // For integer responses, parse the integer value for better diagnostics
        if let Some(int_value) = resp3_str.find("int(").map(|idx| {
            // Extract the value between "int(" and ")"
            let start = idx + 4; // Skip "int("
            if let Some(end) = resp3_str[start..].find(')') {
                resp3_str[start..start+end].trim().to_string()
            } else {
                "0".to_string() // Default if no closing parenthesis
            }
        }) {
            debug!("RESP3 integer value: {}", int_value);
        }
        // Return an empty result for integer responses
        return Ok(HashMap::new());
    }
    
    // Check for RESP3_FORMAT = numeric value pattern
    if resp3_str.contains(">> RESP3_FORMAT = ") && !resp3_str.contains("[") {
        debug!("Detected RESP3_FORMAT with numeric value: {}", resp3_str);
        // Extract the numeric value after the marker
        if let Some(value_start) = resp3_str.find(">> RESP3_FORMAT = ").map(|idx| idx + ">> RESP3_FORMAT = ".len()) {
            let value_str = &resp3_str[value_start..].trim();
            debug!("Extracted numeric value from RESP3_FORMAT: {}", value_str);
        }
        // Return an empty result for numeric responses
        return Ok(HashMap::new());
    }
    
    // Check for RESP3_FORMAT marker
    if resp3_str.contains("RESP3_FORMAT") || resp3_str.contains(">> RESP3_FORMAT") {
        debug!("Detected special RESP3_FORMAT marker, attempting special parsing");
        
        // Check for the specific format pattern with array [["stream_name", [[...]]]]
        if resp3_str.contains(">> RESP3_FORMAT = [[") {
            debug!("Detected specialized array format with RESP3_FORMAT marker");
            
            // Extract the JSON array part after the marker
            if let Some(json_start) = resp3_str.find(">> RESP3_FORMAT = ") {
                let json_str = &resp3_str[json_start + ">> RESP3_FORMAT = ".len()..];
                
                // Try to parse as a standard JSON array
                if let Ok(json_value) = serde_json::from_str::<serde_json::Value>(json_str) {
                    debug!("Successfully extracted JSON array from RESP3 response");
                    
                    // Enhanced parsing for RESP3 batch responses
                    if let Some(outer_array) = json_value.as_array() {
                        let mut stream_commands = HashMap::new();
                        
                        // Process each stream entry (there's typically only one)
                        for stream_entry in outer_array {
                            if let Some(stream_array) = stream_entry.as_array() {
                                // The stream array format should be [stream_name, messages]
                                if stream_array.len() >= 2 {
                                    // Extract stream name
                                    let stream_name = match stream_array[0].as_str() {
                                        Some(name) => name.to_string(),
                                        None => {
                                            debug!("Invalid stream name format in RESP3 response");
                                            continue;
                                        }
                                    };
                                    
                                    // The messages array is the second element of the stream array
                                    if let Some(messages_array) = stream_array[1].as_array() {
                                        // Create collection for commands from this stream
                                        let mut commands = Vec::new();
                                        
                                        // Process each message entry
                                        for (idx, message) in messages_array.iter().enumerate() {
                                            // Message format should be [message_id, fields]
                                            if let Some(msg_array) = message.as_array() {
                                                if msg_array.len() >= 2 {
                                                    // Get the message ID (this is the XADD ID)
                                                    let msg_id = match msg_array[0].as_str() {
                                                        Some(id) => id.to_string(),
                                                        None => {
                                                            debug!("Invalid message ID format at index {}", idx);
                                                            continue;
                                                        }
                                                    };
                                                    
                                                    // Get the fields array for this message
                                                    if let Some(fields) = msg_array[1].as_array() {
                                                        // Process field/value pairs
                                                        let mut command_data = HashMap::new();
                                                        let mut i = 0;
                                                        
                                                        // Process fields in pairs
                                                        while i + 1 < fields.len() {
                                                            // Extract field name
                                                            let key = match fields[i].as_str() {
                                                                Some(k) => k.to_string(),
                                                                None => {
                                                                    debug!("Invalid field key at index {}", i);
                                                                    i += 2;
                                                                    continue;
                                                                }
                                                            };
                                                            
                                                            // Extract field value
                                                            let value = match fields[i+1].as_str() {
                                                                Some(v) => v.to_string(),
                                                                None => {
                                                                    debug!("Invalid field value at index {}", i+1);
                                                                    i += 2;
                                                                    continue;
                                                                }
                                                            };
                                                            
                                                            // Store the field-value pair
                                                            command_data.insert(key, value);
                                                            i += 2;
                                                        }
                                                        
                                                        // Extract command fields
                                                        let command_id = command_data.get("id").cloned().unwrap_or_default();
                                                        let command_name = command_data.get("command").cloned().unwrap_or_default();
                                                        let parameters_json = command_data.get("parameters").cloned().unwrap_or_default();
                                                        let site_id = command_data.get("site_id").cloned().unwrap_or_default();
                                                        let node_id = command_data.get("node_id").cloned().unwrap_or_default();
                                                        let timestamp: f64 = command_data.get("timestamp")
                                                            .map(|s| s.parse().unwrap_or(0.0))
                                                            .unwrap_or(0.0);
                                                        
                                                        // Parse parameters JSON with size cap (GN-D2.02)
                                                        let parameters = match parse_params_safely(&parameters_json) {
                                                            Ok(v) => v,
                                                            Err(e) => {
                                                                debug!("Failed to parse parameters JSON: {}", e);
                                                                Value::Null
                                                            },
                                                        };
                                                        
                                                        // Create command if we have required fields
                                                        if !command_id.is_empty() && !command_name.is_empty() {
                                                            // Store both IDs for proper processing
                                                            // command_id - The logical ID of the command (for correlation/tracking)
                                                            // msg_id - The physical stream message ID (for ACKing)
                                                            
                                                            // Create a mutable copy of parameters to add the original command_id
                                                            let mut enhanced_params = parameters.clone();
                                                            
                                                            // Add original command_id as a parameter for response correlation
                                                            if let Some(obj) = enhanced_params.as_object_mut() {
                                                                obj.insert("command_id".to_string(), 
                                                                          serde_json::Value::String(command_id.clone()));
                                                            }
                                                            
                                                            let command = Command {
                                                                id: msg_id.clone(),  // CRITICAL FIX: Use the stream message ID for ACK
                                                                command: command_name,
                                                                parameters: enhanced_params,  // Use enhanced parameters with command_id
                                                                site_id,
                                                                node_id,
                                                                timestamp,
                                                            };
                                                            
                                                            commands.push(command);
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        
                                        // Store commands for this stream
                                        if !commands.is_empty() {
                                            stream_commands.insert(stream_name, commands);
                                        }
                                    }
                                }
                            }
                        }
                        
                        // Return parsed commands if we found any
                        if !stream_commands.is_empty() {
                            return Ok(stream_commands);
                        }
                    }
                    
                    // Fallback - try to parse this array using the standard GROUP_READ parser
                    if let Ok(stream_commands) = parse_script_group_read_response(json_str) {
                        if !stream_commands.is_empty() {
                            return Ok(stream_commands);
                        }
                    }
                }
            }
        }
    }
    
    // Fall back to regex-based RESP3 parsing
    let mut result = HashMap::new();
    
    // Regex to match stream names in RESP3 format: string-data('stream_name')
    static STREAM_RE: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| {
        Regex::new(r"bulk\(\d+\)\(\s*string-data\('([^']*)'\)").unwrap()
    });
    let stream_re = &*STREAM_RE;
    
    // Find all stream names
    for stream_cap in stream_re.captures_iter(resp3_str) {
        let stream_name = stream_cap[1].to_string();
        debug!("Processing stream: {}", stream_name);
        
        // Extract the section for this stream
        if let Some(stream_section_start) = resp3_str.find(&format!("string-data('{}')", stream_name)) {
            let stream_section = &resp3_str[stream_section_start..];
            
            // Regex to find message IDs in this stream section
            static MSG_ID_RE: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| {
                Regex::new(r"string-data\('(\d+-\d+)'\)").unwrap()
            });
            let msg_id_re = &*MSG_ID_RE;
            let mut commands = Vec::new();
            
            // Process each message in the stream
            for msg_cap in msg_id_re.captures_iter(stream_section) {
                let msg_id = msg_cap[1].to_string();
                debug!("Found message ID: {}", msg_id);
                
                // Find the message data section that follows this ID
                if let Some(msg_data_start) = stream_section.find(&format!("string-data('{}')", msg_id)) {
                    let msg_data_section = &stream_section[msg_data_start..];
                    
                    // Extract the bulk array that contains field-value pairs
                    if let Some(bulk_start) = msg_data_section.find("bulk(") {
                        // Find the first bulk array after the message ID
                        let fields_section = &msg_data_section[bulk_start..];
                        
                        // Extract fields and values
                        let fields = crate::integration::processor::stream_utils::extract_message_fields(fields_section);
                        
                        // Extract command fields
                        let command_id = fields.get("id").cloned().unwrap_or_default();
                        let command_name = fields.get("command").cloned().unwrap_or_default();
                        let parameters_json = fields.get("parameters").cloned().unwrap_or_default();
                        let site_id = fields.get("site_id").cloned().unwrap_or_default();
                        let node_id = fields.get("node_id").cloned().unwrap_or_default();
                        let timestamp: f64 = fields.get("timestamp")
                            .map(|s| s.parse().unwrap_or(0.0))
                            .unwrap_or(0.0);
                        
                        // Parse parameters JSON with size cap (GN-D2.02)
                        let parameters = match parse_params_safely(&parameters_json) {
                            Ok(v) => v,
                            Err(e) => {
                                warn!("Failed to parse parameters JSON: {}", e);
                                Value::Null
                            },
                        };
                        
                        // Create command object if we have the required fields
                        if !command_id.is_empty() && !command_name.is_empty() {
                            debug!("Creating command: id={}, command={}", command_id, command_name);
                            
                            let command = Command {
                                id: command_id.clone(),
                                command: command_name,
                                parameters,
                                site_id,
                                node_id,
                                timestamp,
                            };
                            
                            commands.push(command);
                            debug!("Successfully parsed command from RESP3 format: {}", command_id);
                        }
                    }
                }
            }
            
            // Add commands for this stream if we found any
            if !commands.is_empty() {
                result.insert(stream_name, commands);
            }
        }
    }
    
    Ok(result)
}

/// Publish one observation of this node's own command handling.
///
/// Best-effort and bounded: a capped stream, one XADD, and a failure is not the
/// command's problem. The wire format lives in the sampler, which the concurrent
/// lane publishes through too.
fn publish_node_observation(conn: &mut Connection, command: &str, elapsed_ms: u64, ok: bool) {
    if let Some(cmd) = crate::integration::sampler::node_observation_cmd(command, elapsed_ms, ok) {
        let _: Result<String, redis::RedisError> = cmd.query(conn);
    }
}

/// Process a batch of commands (PREFERRED METHOD)
///
/// This function is the PREFERRED and RECOMMENDED way to process commands in the gNode system.
/// It provides optimal performance, reliability, and consistency for command processing.
/// All new code should use this function instead of individual command processing methods.
///
/// Key advantages:
/// - Batched processing (fewer round-trips than individual processing)
/// - Reduced network overhead with single batch response
/// - Better error handling and recovery
/// - Consistent logging and metrics
/// - Lower memory usage
/// - Proper stream consumer group integration
///
/// This function processes multiple commands in a batch, executing handlers
/// and sending a single batch response to the unified stream.
///
/// # Arguments
///
/// * `conn` - Redis connection
/// * `topology` - Shared geometric topology
/// * `stream_key` - Unified stream key
/// * `commands` - Commands to process
/// * `registry` - Command handler registry
/// * `site_id` - Site identifier for namespacing
/// * `source_node` - Source node identifier
/// * `debug_mode` - Whether debug mode is enabled
/// * `debug_level` - Debug level for conditional logging
///
/// # Returns
///
/// * `IntegrationResult<usize>` - Number of processed commands or error
///
/// # Performance Metrics
/// - Metric: command_batch_size - Number of commands in the batch
/// - Metric: command_batch_processing_time_ms - Time taken to process the batch
/// - Metric: command_batch_success_count - Number of successfully processed commands
#[allow(clippy::too_many_arguments)]
pub fn process_command_batch(
    conn: &mut Connection,
    stream_key: &str,
    commands: &[(String, OptimizedCommand)],
    registry: &CommandHandlerRegistry,
    site_id: &str,
    _source_node: &str,
    debug_mode: bool,
    debug_level: LogLevel
) -> IntegrationResult<usize> {
    if commands.is_empty() {
        return Ok(0);
    }

    // Start metrics collection
    let _start_time = std::time::Instant::now();
    let batch_size = commands.len();

    if debug_level >= LogLevel::Info {
        debug!("Processing batch of {} commands", batch_size);
    }

    // Log metrics for monitoring
    debug!("METRIC command_batch_size={}", batch_size);
    
    let mut processed_count = 0;
    let mut message_ids = Vec::new();
    let mut batch_commands = Vec::new();
    let mut regular_commands = Vec::new();
    
    // Step 1: Categorize commands into batch and regular
    for (msg_id, optimized) in commands {
        // Add all message IDs for acknowledgment regardless of type
        message_ids.push(msg_id.clone());

        if optimized.message_type == "bc" {
            // Add to batch commands for separate processing
            batch_commands.push((msg_id.clone(), optimized.clone()));
        } else {
            // Add to regular commands
            regular_commands.push((msg_id.clone(), optimized.clone()));
        }
    }
    
    // Step 2: Process batch commands if any
    if !batch_commands.is_empty() {
        if debug_level >= LogLevel::Info {
            info!("Processing {} batch command(s)", batch_commands.len());
        }
        
        // Process each batch command and its contained messages
        for (_, batch_cmd) in &batch_commands {
            // Get the messages array from the batch command
            if let Some(batch_messages) = &batch_cmd.messages {
                if debug_level >= LogLevel::Info {
                    info!("Processing {} messages in batch command", batch_messages.len());
                }
                
                // Process each message in the batch
                for (idx, batch_msg) in batch_messages.iter().enumerate() {
                    if debug_level >= LogLevel::Info {
                        info!("Processing batch sub-command {}/{}: {}", 
                              idx + 1, batch_messages.len(), batch_msg.command);
                    }
                    
                    // Convert to standard command
                    let mut sub_command = Command::from_optimized(batch_msg);
                    
                    // Skip empty commands to avoid logging errors
                    if sub_command.command.trim().is_empty() {
                        continue;
                    }
                    
                    // Get handler for command
                    let refused = crate::integration::tenant_guard::apply(stream_key, &mut sub_command);
                    let handler_opt = registry.get_handler(&sub_command.command);
                    
                    // Execute handler
                    let result = match handler_opt {
                        _ if refused.is_some() => refused.unwrap(),
                        Some(handler) => {
                            if debug_level >= LogLevel::Info {
                                info!("Found registered handler for batch sub-command: {}", sub_command.command);
                            }
                            // Call handler with proper arguments
                            handler(&sub_command, conn, crate::integration::tenant_guard::tenant_of_stream(stream_key).unwrap_or(site_id), debug_mode)
                        },
                        None => {
                            unknown_command_error(&sub_command.command)
                        }
                    };
                    
                    // Convert result to response and write keyed reply + signed PQ receipt
                    let response = result.to_response(&sub_command.id);
                    let _ = crate::integration::response_key::deliver_local_response(
                        conn,
                        &sub_command,
                        &response,
                        stream_key,
                        site_id,
                        debug_mode,
                    );
                    processed_count += 1;
                }
            } else {
                // Fallback: If messages array is missing from the 'messages' field
                if let Some(m_field) = batch_cmd.to_resp3_fields().get("m") {
                    // Try to parse from the raw m field
                    if let Ok(msg_array) = serde_json::from_str::<Vec<Vec<String>>>(m_field) {
                        if debug_level >= LogLevel::Info {
                            info!("Extracted {} commands from message array", msg_array.len());
                        }
                        
                        for (idx, msg_parts) in msg_array.iter().enumerate() {
                            if msg_parts.len() >= 3 {
                                // Extract command and params
                                let _cmd_type = &msg_parts[0];
                                let cmd_name = &msg_parts[1];
                                let cmd_params = &msg_parts[2];
                                
                                if debug_level >= LogLevel::Info {
                                    info!("Processing batch sub-command {}/{} from raw array: {}", 
                                        idx + 1, msg_array.len(), cmd_name);
                                }
                                
                                // Create a command
                                let mut sub_command = Command {
                                    id: format!("{}-{}", batch_cmd.id, idx),
                                    command: cmd_name.clone(),
                                    parameters: parse_params_safely(cmd_params).unwrap_or_else(|_| serde_json::json!({})),
                                    site_id: batch_cmd.source_site.clone(),
                                    node_id: batch_cmd.source_node.clone(),
                                    timestamp: (batch_cmd.timestamp as f64) / 1000.0
                                };
                                
                                // Skip empty commands to avoid logging errors
                                if sub_command.command.trim().is_empty() {
                                    continue;
                                }
                                
                                // Get handler for command
                                let refused = crate::integration::tenant_guard::apply(stream_key, &mut sub_command);
                                let handler_opt = registry.get_handler(&sub_command.command);
                                
                                // Execute handler
                                let result = match handler_opt {
                                    _ if refused.is_some() => refused.unwrap(),
                                    Some(handler) => {
                                        if debug_level >= LogLevel::Info {
                                            info!("Found registered handler for raw batch command: {}", sub_command.command);
                                        }
                                        // Call handler with proper arguments
                                        handler(&sub_command, conn, crate::integration::tenant_guard::tenant_of_stream(stream_key).unwrap_or(site_id), debug_mode)
                                    },
                                    None => {
                                        unknown_command_error(&sub_command.command)
                                    }
                                };
                                
                                // Convert result to response and write keyed reply + signed PQ receipt
                                let response = result.to_response(&sub_command.id);
                                let _ = crate::integration::response_key::deliver_local_response(
                                    conn,
                                    &sub_command,
                                    &response,
                                    stream_key,
                                    site_id,
                                    debug_mode,
                                );
                                processed_count += 1;
                            }
                        }
                    }
                }
            }
        }
    }
    
    // Step 3: Process regular (non-batch) commands
    if !regular_commands.is_empty() {
        if debug_level >= LogLevel::Info {
            debug!("Processing {} regular command(s)", regular_commands.len());
        }
        
        for (_, command_obj) in &regular_commands {
            // Convert to standard command
            let mut command = Command::from_optimized(command_obj);

            // Skip empty commands to avoid logging errors
            if command.command.trim().is_empty() {
                continue;
            }

            // Addressed to another party: the relay forwards `_rt`, the owning
            // service answers `_rr`. Nothing here is ours, handler or not — our
            // reply would reach the origin's res key first, and the service
            // cannot overwrite it (foreign keyspace). Only the "no relay
            // metadata" command runs.
            if crate::integration::relay::reply::addressed_to_another_party(command_obj) {
                if debug_level >= LogLevel::Info {
                    debug!(
                        "Command '{}' carries relay metadata (_rt={:?}, _rr={:?}) — leaving it for the owning service",
                        command.command, command_obj.relay_target, command_obj.relay_reply_to
                    );
                }
                continue;
            }

            let refused = crate::integration::tenant_guard::apply(stream_key, &mut command);

            if debug_level >= LogLevel::Info {
                debug!("Processing regular command: {} (ID: {})", command.command, command.id);
            }
            
            // Lane lookup — every command declares its execution lane
            // via CommandDescriptor.lane, wired into
            // actual routing:
            //   Lane::Concurrent    — if an async handler exists AND the
            //                   Concurrent-lane runtime is initialized, hand
            //                   the command off to tokio::spawn and
            //                   move on immediately. Response gets
            //                   written by the spawned task.
            //   Lane::Ordered — keep the synchronous inline call as
            //                   before; ordering preserved across the
            //                   batch.
            //   Fallback      — if Concurrent-lane runtime isn't initialized
            //                   (tests, single-shot tools), or if no
            //                   async handler is registered, fall
            //                   through to the synchronous path.
            let lane = registry.get_lane(&command.command);
            let async_available = registry.has_async(&command.command);
            if debug_level >= LogLevel::Info {
                debug!(
                    "Dispatching {} (lane={:?}, async_available={}, concurrent_lane_initialized={})",
                    command.command,
                    lane,
                    async_available,
                    crate::integration::concurrent_lane::is_initialized()
                );
            }

            // Concurrent-lane spawn — fire-and-forget. The spawned task
            // writes its own response to the polling key; nothing more
            // to do here. Increment counter and skip to next message.
            if refused.is_none()
                && matches!(lane, crate::integration::handlers::types::Lane::Concurrent)
                && async_available
                && crate::integration::concurrent_lane::is_initialized()
            {
                let cmd_owned = command.clone();
                let site_owned = crate::integration::tenant_guard::tenant_of_stream(stream_key).unwrap_or(site_id).to_string();
                let env_owned = crate::integration::receipt::env_from_stream_key(stream_key)
                    .map(String::from);
                let spawned = crate::integration::concurrent_lane::try_spawn_concurrent(
                    crate::integration::concurrent_lane::dispatch(
                        cmd_owned,
                        site_owned,
                        env_owned,
                        debug_mode,
                    ),
                );
                if spawned {
                    processed_count += 1;
                    continue;
                }
                // try_spawn_concurrent returned false (race: runtime dropped
                // between is_initialized() and the spawn). Fall through
                // to the synchronous path as a safety net.
            }

            // Synchronous (Ordered lane, or Concurrent fallback) dispatch.
            // Lane::Ordered enforces per-command socket timeouts and a per-tenant
            // bulkhead so a stalled handler never starves other tenants.
            let handler_opt = registry.get_handler(&command.command);
            let started = std::time::Instant::now();
            let effective_site = crate::integration::tenant_guard::tenant_of_stream(stream_key).unwrap_or(site_id);
            let result = match (refused, handler_opt) {
                (Some(no), _) => no,
                (None, Some(handler)) => {
                    if debug_level >= LogLevel::Info {
                        info!("Found registered handler for command: {}", command.command);
                    }
                    if matches!(lane, crate::integration::handlers::types::Lane::Ordered) {
                        crate::integration::ordered_lane::execute_ordered(
                            *handler,
                            &command,
                            conn,
                            effective_site,
                            debug_mode,
                        )
                    } else {
                        handler(&command, conn, effective_site, debug_mode)
                    }
                },
                (None, None) => {
                    unknown_command_error(&command.command)
                }
            };
            // The daemon executing a command IS the provider for that work, so the
            // observation names this NODE, and its load lands on the node entity's
            // aggregate_load — which is what "route to the least busy node" asks.
            // Relay observations cover service entities; this covers the traffic
            // this estate actually has, which is commands the daemon runs itself.
            publish_node_observation(conn, &command.command, started.elapsed().as_millis() as u64,
                                     result.status != "error");
            
            // Convert result to response
            let response = result.to_response(&command.id);

            // Write keyed polling reply `{site}:res:{request_id}` + signed PQ
            // receipt on `{site}:gnode:receipts:{env}`. Legacy `t=r`/`t=br`
            // stream writes (old Step 4) have been retired under T-D.
            if let Ok(Some(ref response_key)) = crate::integration::response_key::deliver_local_response(
                conn,
                &command,
                &response,
                stream_key,
                site_id,
                debug_mode,
            ) {
                if debug_level >= LogLevel::Info {
                    debug!("Wrote response to polling key: {}", response_key);
                }
            }

            processed_count += 1;
        }
    }
    
    // Acknowledge processed messages
    if !message_ids.is_empty() {
        match crate::integration::consumer_groups::acknowledge_messages(
            conn,
            stream_key,
            "gnode-daemon",
            &message_ids,
            site_id,
            debug_mode
        ) {
            Ok(ack_count) => {
                if debug_level >= LogLevel::Debug {
                    debug!("Acknowledged {} messages", ack_count);
                }
            },
            Err(e) => {
                warn!("Failed to acknowledge messages: {}", e);
            }
        }
    }
    
    Ok(processed_count)
}

/// Send a command to the unified stream
///
/// This function encodes a command to RESP3 format and adds it to the unified stream.
///
/// # Arguments
///
/// * `conn` - Redis connection
/// * `command` - Command to send
/// * `stream_key` - Unified stream key
/// * `site_id` - Site identifier for namespacing
/// * `debug_mode` - Whether debug mode is enabled
///
/// # Returns
///
/// * `IntegrationResult<String>` - Message ID or error
pub fn send_command(
    conn: &mut Connection,
    command: &Command,
    stream_key: &str,
    _site_id: &str,
    debug_mode: bool
) -> IntegrationResult<String> {
    if debug_mode {
        debug!("Sending command {} to unified stream {}", command.command, stream_key);
    }
    
    // Convert command to OptimizedCommand
    let optimized = command.to_optimized();
    
    // Convert to field map
    let fields = optimized.to_resp3_fields();
    
    // Build field pairs for XADD
    let mut field_pairs = Vec::new();
    for (key, value) in fields {
        field_pairs.push((key, value));
    }

    // Pre-XADD validate. This is the command-emission path (t=c); shape
    // drift here would corrupt the bidirectional stream. Fail-loud.
    if let Err(msg) = validate_pre_xadd(&field_pairs, "send_command") {
        let err = stream_processing_error(msg);
        log_error(&err, "pre-XADD validate (send_command)");
        return Err(err);
    }

    // Add command to stream
    match conn.xadd(stream_key, "*", &field_pairs) {
        Ok(msg_id) => {
            if debug_mode {
                debug!("Command sent successfully with ID: {}", msg_id);
            }
            Ok(msg_id)
        },
        Err(e) => {
            let error = stream_processing_error(format!("Failed to send command: {}", e));
            log_error(&error, "sending command to unified stream");
            Err(error)
        }
    }
}

/// Send a response to the unified stream (with explicit source/destination)
///
/// This function encodes a response to RESP3 format and adds it to the unified stream.
/// It allows specifying the source and destination for the response.
///
/// # Arguments
///
/// * `conn` - Redis connection
/// * `response` - Response to send
/// * `stream_key` - Unified stream key
/// * `source_site` - Source site identifier
/// * `source_node` - Source node identifier
/// * `dest_site` - Destination site identifier
/// * `dest_node` - Destination node identifier
/// * `site_id` - Site identifier for namespacing
/// * `debug_mode` - Whether debug mode is enabled
///
/// # Returns
///
/// * `IntegrationResult<String>` - Message ID or error
#[allow(clippy::too_many_arguments)]
pub fn send_response_with_routing(
    conn: &mut Connection,
    response: &Response,
    stream_key: &str,
    source_site: &str,
    source_node: &str,
    dest_site: &str,
    dest_node: &str,
    _site_id: &str,
    debug_mode: bool
) -> IntegrationResult<String> {
    if debug_mode {
        debug!("Sending response for command {} to unified stream {}", 
            response.id, stream_key);
    }
    
    // Convert response to OptimizedCommand
    let mut optimized = response.to_optimized(source_site, source_node, dest_site, dest_node);
    
    // Explicitly ensure message type is set to 'r' for responses
    optimized.message_type = "r".to_string();
    
    // Convert to field map
    let fields = optimized.to_resp3_fields();
    
    // Build field pairs for XADD
    let mut field_pairs = Vec::new();
    for (key, value) in fields {
        field_pairs.push((key, value));
    }

    // Pre-XADD validate (Commit 0.5.d). Response-with-routing path; fail-loud.
    if let Err(msg) = validate_pre_xadd(&field_pairs, "send_response_with_routing") {
        let err = stream_processing_error(msg);
        log_error(&err, "pre-XADD validate (send_response_with_routing)");
        return Err(err);
    }

    // Add response to stream
    match conn.xadd(stream_key, "*", &field_pairs) {
        Ok(msg_id) => {
            if debug_mode {
                debug!("Response sent successfully with ID: {}", msg_id);
            }
            Ok(msg_id)
        },
        Err(e) => {
            let error = stream_processing_error(format!("Failed to send response: {}", e));
            log_error(&error, "sending response to unified stream");
            Err(error)
        }
    }
}
