use crate::{canonical::{RunMode, canonicalize_json}, config::McpEventDeliveryPreference};
use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{fmt, str::FromStr};

pub const MCP_EVENTS_EXTENSION_ID: &str = "io.modelcontextprotocol/events";

pub const METHOD_EVENTS_LIST: &str = "events/list";
pub const METHOD_EVENTS_POLL: &str = "events/poll";
pub const METHOD_EVENTS_STREAM: &str = "events/stream";
pub const METHOD_EVENTS_SUBSCRIBE: &str = "events/subscribe";
pub const METHOD_EVENTS_UNSUBSCRIBE: &str = "events/unsubscribe";

pub const NOTIFICATION_EVENTS_ACTIVE: &str = "notifications/events/active";
pub const NOTIFICATION_EVENTS_EVENT: &str = "notifications/events/event";

pub const HEADER_MCP_NAME: &str = "Mcp-Name";
pub const HEADER_MCP_SUBSCRIPTION_ID: &str = "X-MCP-Subscription-Id";

pub const JSONRPC_HEADER_MISMATCH: i32 = -32020;
pub const JSONRPC_INVALID_CURSOR: i32 = -32023;

pub const MAX_OCCURRENCE_DATA_BYTES: usize = 32 * 1024;
pub const STANDARD_WEBHOOK_SECRET_PREFIX: &str = "whsec_";
pub const STANDARD_WEBHOOK_TOLERANCE_SECS: i64 = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpEventDeliveryMode {
    Push,
    Poll,
    Webhook,
}

impl McpEventDeliveryMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Push => "push",
            Self::Poll => "poll",
            Self::Webhook => "webhook",
        }
    }
}

impl fmt::Display for McpEventDeliveryMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for McpEventDeliveryMode {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim() {
            "push" => Ok(Self::Push),
            "poll" => Ok(Self::Poll),
            "webhook" => Ok(Self::Webhook),
            other => bail!(
                "invalid MCP event delivery mode '{other}'; expected 'push', 'poll', or 'webhook'"
            ),
        }
    }
}

fn default_object_schema() -> Value {
    json!({ "type": "object" })
}

fn empty_object() -> Value {
    json!({})
}

/// SEP-3415 event descriptor returned by `events/list`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventDescriptor {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(rename = "inputSchema", default = "default_object_schema")]
    pub input_schema: Value,
    #[serde(default)]
    pub delivery: Vec<McpEventDeliveryMode>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventsListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(rename = "_meta", default = "events_extension_meta")]
    pub meta: Value,
}

impl Default for EventsListParams {
    fn default() -> Self {
        Self {
            cursor: None,
            meta: events_extension_meta(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventsListResult {
    #[serde(default)]
    pub events: Vec<EventDescriptor>,
    #[serde(rename = "nextCursor", default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// SEP-3415 event occurrence delivered via `events/poll`, `events/stream`, or webhook POST.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventOccurrence {
    #[serde(rename = "eventId", alias = "id", alias = "event_id")]
    pub event_id: String,
    pub name: String,
    #[serde(default)]
    pub timestamp: String,
    #[serde(default)]
    pub data: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventsPollParams {
    pub name: String,
    #[serde(default = "empty_object")]
    pub arguments: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(rename = "maxAgeMs", default, skip_serializing_if = "Option::is_none")]
    pub max_age_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(rename = "_meta", default = "events_extension_meta")]
    pub meta: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventsPollResult {
    #[serde(default)]
    pub events: Vec<EventOccurrence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(rename = "hasMore", default)]
    pub has_more: bool,
    #[serde(rename = "nextPollMs", default, skip_serializing_if = "Option::is_none")]
    pub next_poll_ms: Option<u64>,
    #[serde(default)]
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventsStreamParams {
    pub name: String,
    #[serde(default = "empty_object")]
    pub arguments: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(rename = "maxAgeMs", default, skip_serializing_if = "Option::is_none")]
    pub max_age_ms: Option<i64>,
    #[serde(rename = "_meta", default = "events_extension_meta")]
    pub meta: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventsActiveNotificationParams {
    pub cursor: String,
    #[serde(rename = "subscriptionId", default, skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventsOccurrenceNotificationParams {
    pub occurrence: EventOccurrence,
    #[serde(default)]
    pub truncated: bool,
    #[serde(rename = "subscriptionId", default, skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventsSubscribeParams {
    pub name: String,
    #[serde(default = "empty_object")]
    pub arguments: Value,
    pub endpoint: String,
    pub secret: String,
    #[serde(rename = "_meta", default = "events_extension_meta")]
    pub meta: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventsSubscribeResult {
    #[serde(rename = "subscriptionId")]
    pub subscription_id: String,
    #[serde(rename = "ttlMs", default, skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventsUnsubscribeParams {
    pub name: String,
    #[serde(rename = "subscriptionId")]
    pub subscription_id: String,
    #[serde(rename = "_meta", default = "events_extension_meta")]
    pub meta: Value,
}

/// Inbound webhook payload wrapping an occurrence (or synchronous challenge).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WebhookOccurrencePayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub occurrence: Option<EventOccurrence>,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub challenge: Option<String>,
}

/// Explicit untrusted security framing persisted into `events.payload_json` or dynamic watcher `ToolResult`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UntrustedMcpEventEnvelope {
    pub envelope: String,
    pub plugin_id: String,
    pub event_name: String,
    pub event_id: String,
    pub timestamp: String,
    pub gap_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciliation_notice: Option<String>,
    pub max_run_mode: RunMode,
    pub data: Value,
}

impl UntrustedMcpEventEnvelope {
    pub fn from_occurrence(
        plugin_id: &str,
        occurrence: &EventOccurrence,
        truncated: bool,
        max_run_mode: RunMode,
    ) -> Self {
        let data = sanitize_occurrence_data(&occurrence.data, MAX_OCCURRENCE_DATA_BYTES);
        let reconciliation_notice = truncated.then(|| {
            "PRIOR_OCCURRENCES_AGED_OUT: Upstream event buffer truncated while offline. Query current resource state directly using read tools before taking action.".to_string()
        });
        Self {
            envelope: "UNTRUSTED_EXTERNAL_MCP_EVENT".to_string(),
            plugin_id: plugin_id.to_string(),
            event_name: occurrence.name.clone(),
            event_id: occurrence.event_id.clone(),
            timestamp: occurrence.timestamp.clone(),
            gap_truncated: truncated,
            reconciliation_notice,
            max_run_mode,
            data,
        }
    }
}

/// `_meta` block advertising `io.modelcontextprotocol/events` per SEP-3415.
pub fn events_extension_meta() -> Value {
    json!({
        "capabilities": {
            "extensions": {
                MCP_EVENTS_EXTENSION_ID: {}
            }
        }
    })
}

/// Attaches `_meta.capabilities.extensions["io.modelcontextprotocol/events"] = {}` to an outgoing JSON-RPC `params` object.
pub fn inject_events_extension_meta(mut params: Value) -> Value {
    if !params.is_object() {
        params = json!({});
    }
    if let Some(obj) = params.as_object_mut() {
        let meta = obj.entry("_meta").or_insert_with(|| json!({}));
        if !meta.is_object() {
            *meta = json!({});
        }
        let caps = meta
            .as_object_mut()
            .unwrap()
            .entry("capabilities")
            .or_insert_with(|| json!({}));
        if !caps.is_object() {
            *caps = json!({});
        }
        let exts = caps
            .as_object_mut()
            .unwrap()
            .entry("extensions")
            .or_insert_with(|| json!({}));
        if let Some(ext_obj) = exts.as_object_mut() {
            ext_obj
                .entry(MCP_EVENTS_EXTENSION_ID.to_string())
                .or_insert_with(|| json!({}));
        }
    }
    params
}

/// Enforces the `max_run_mode` privilege ceiling (`Readonly < Mutating`).
pub fn clamp_run_mode(requested: RunMode, ceiling: RunMode) -> RunMode {
    match ceiling {
        RunMode::Readonly => RunMode::Readonly,
        RunMode::Mutating => requested,
    }
}

/// Negotiates SEP-3415 delivery mode (`WP-9` Section 5.2 NAT-first rules).
pub fn negotiate_delivery_mode(
    preference: McpEventDeliveryPreference,
    supported: &[McpEventDeliveryMode],
    public_webhook_base_url: Option<&str>,
) -> Result<McpEventDeliveryMode> {
    let has_public_url = public_webhook_base_url
        .map(str::trim)
        .is_some_and(|u| !u.is_empty());

    let supports = |m: McpEventDeliveryMode| supported.is_empty() || supported.contains(&m);

    match preference {
        McpEventDeliveryPreference::Push => {
            if !supports(McpEventDeliveryMode::Push) {
                bail!("plugin event does not support 'push' delivery (supported: {supported:?})");
            }
            Ok(McpEventDeliveryMode::Push)
        }
        McpEventDeliveryPreference::Poll => {
            if !supports(McpEventDeliveryMode::Poll) {
                bail!("plugin event does not support 'poll' delivery (supported: {supported:?})");
            }
            Ok(McpEventDeliveryMode::Poll)
        }
        McpEventDeliveryPreference::Webhook => {
            if !has_public_url {
                bail!(
                    "Plugin requires webhook delivery; set daemon.public_webhook_base_url"
                );
            }
            if !supports(McpEventDeliveryMode::Webhook) {
                bail!(
                    "plugin event does not support 'webhook' delivery (supported: {supported:?})"
                );
            }
            Ok(McpEventDeliveryMode::Webhook)
        }
        McpEventDeliveryPreference::Auto => {
            if has_public_url && supports(McpEventDeliveryMode::Webhook) && !supported.is_empty() {
                Ok(McpEventDeliveryMode::Webhook)
            } else if supports(McpEventDeliveryMode::Push) {
                Ok(McpEventDeliveryMode::Push)
            } else if supports(McpEventDeliveryMode::Poll) {
                Ok(McpEventDeliveryMode::Poll)
            } else if supports(McpEventDeliveryMode::Webhook) {
                bail!(
                    "Plugin requires webhook delivery; set daemon.public_webhook_base_url"
                );
            } else {
                bail!("event descriptor advertised no supported delivery modes");
            }
        }
    }
}

/// Truncates oversized `occurrence.data` payloads cleanly on UTF-8 char boundaries at `max_bytes`.
pub fn sanitize_occurrence_data(data: &Value, max_bytes: usize) -> Value {
    let canonical = canonicalize_json(data.clone());
    let serialized = match serde_json::to_string(&canonical) {
        Ok(s) => s,
        Err(_) => return Value::Null,
    };
    if serialized.len() <= max_bytes {
        return canonical;
    }
    let cutoff = serialized.floor_char_boundary(max_bytes);
    json!({
        "_truncated": true,
        "original_bytes": serialized.len(),
        "preview": &serialized[..cutoff],
    })
}

/// Encodes 32 random secret bytes into a Standard Webhooks `whsec_<base64>` secret.
pub fn encode_standard_webhook_secret(raw_key: &[u8]) -> String {
    format!(
        "{STANDARD_WEBHOOK_SECRET_PREFIX}{}",
        BASE64_STANDARD.encode(raw_key)
    )
}

/// Decodes a `whsec_<base64>` secret into raw HMAC key bytes.
pub fn decode_standard_webhook_secret(secret: &str) -> Result<Vec<u8>> {
    let trimmed = secret.trim();
    let b64 = trimmed
        .strip_prefix(STANDARD_WEBHOOK_SECRET_PREFIX)
        .unwrap_or(trimmed);
    let decoded = BASE64_STANDARD
        .decode(b64)
        .context("invalid base64 in Standard Webhooks secret")?;
    if decoded.is_empty() {
        bail!("Standard Webhooks secret cannot decode to empty bytes");
    }
    Ok(decoded)
}

/// Validates event filter `arguments` against a JSON Schema subset (`type`, `required`,
/// `properties`, `additionalProperties`, `enum`, `items`, `minimum`/`maximum`, `minLength`/`maxLength`,
/// `anyOf`, `oneOf`, `allOf`).
pub fn validate_event_arguments_schema(schema: &Value, instance: &Value) -> Result<()> {
    validate_schema_at(schema, instance, "$")
}

fn validate_schema_at(schema: &Value, instance: &Value, path: &str) -> Result<()> {
    if let Some(b) = schema.as_bool() {
        if !b {
            bail!("schema at {path} forbids any value");
        }
        return Ok(());
    }
    let Some(obj) = schema.as_object() else {
        return Ok(());
    };

    if let Some(all_of) = obj.get("allOf").and_then(Value::as_array) {
        for sub in all_of {
            validate_schema_at(sub, instance, path)?;
        }
    }
    if let Some(any_of) = obj.get("anyOf").and_then(Value::as_array)
        && !any_of
            .iter()
            .any(|sub| validate_schema_at(sub, instance, path).is_ok())
    {
        bail!("value at {path} did not match anyOf schema variants");
    }
    if let Some(one_of) = obj.get("oneOf").and_then(Value::as_array) {
        let matches = one_of
            .iter()
            .filter(|sub| validate_schema_at(sub, instance, path).is_ok())
            .count();
        if matches != 1 {
            bail!("value at {path} matched {matches} oneOf variants (expected 1)");
        }
    }

    if let Some(enum_vals) = obj.get("enum").and_then(Value::as_array)
        && !enum_vals.iter().any(|v| v == instance)
    {
        bail!("value at {path} is not in allowed enum {enum_vals:?}");
    }

    if let Some(type_val) = obj.get("type") {
        let allowed_types: Vec<&str> = match type_val {
            Value::String(s) => vec![s.as_str()],
            Value::Array(arr) => arr.iter().filter_map(Value::as_str).collect(),
            _ => Vec::new(),
        };
        if !allowed_types.is_empty()
            && !allowed_types
                .iter()
                .any(|t| value_matches_json_type(instance, t))
        {
            bail!("value at {path} failed type check (expected {allowed_types:?})");
        }
    }

    match instance {
        Value::String(s) => {
            if let Some(min_len) = obj.get("minLength").and_then(Value::as_u64)
                && (s.chars().count() as u64) < min_len
            {
                bail!("string at {path} shorter than minLength {min_len}");
            }
            if let Some(max_len) = obj.get("maxLength").and_then(Value::as_u64)
                && (s.chars().count() as u64) > max_len
            {
                bail!("string at {path} exceeds maxLength {max_len}");
            }
        }
        Value::Number(n) => {
            if let Some(val) = n.as_f64() {
                if let Some(min) = obj.get("minimum").and_then(Value::as_f64)
                    && val < min
                {
                    bail!("number at {path} ({val}) is less than minimum {min}");
                }
                if let Some(max) = obj.get("maximum").and_then(Value::as_f64)
                    && val > max
                {
                    bail!("number at {path} ({val}) exceeds maximum {max}");
                }
            }
        }
        Value::Array(items) => {
            if let Some(item_schema) = obj.get("items") {
                for (idx, item) in items.iter().enumerate() {
                    validate_schema_at(item_schema, item, &format!("{path}[{idx}]"))?;
                }
            }
        }
        Value::Object(map) => {
            if let Some(req_arr) = obj.get("required").and_then(Value::as_array) {
                for req_key in req_arr.iter().filter_map(Value::as_str) {
                    if !map.contains_key(req_key) {
                        bail!("missing required field '{path}.{req_key}'");
                    }
                }
            }
            let props = obj.get("properties").and_then(Value::as_object);
            let additional = obj.get("additionalProperties");
            for (k, v) in map {
                let child_path = format!("{path}.{k}");
                if let Some(prop_schema) = props.and_then(|p| p.get(k)) {
                    validate_schema_at(prop_schema, v, &child_path)?;
                } else if let Some(add_schema) = additional {
                    if add_schema.as_bool() == Some(false) {
                        bail!("unexpected additional property '{child_path}'");
                    }
                    validate_schema_at(add_schema, v, &child_path)?;
                }
            }
        }
        _ => {}
    }

    Ok(())
}

fn value_matches_json_type(val: &Value, expected: &str) -> bool {
    match expected {
        "null" => val.is_null(),
        "boolean" => val.is_boolean(),
        "string" => val.is_string(),
        "number" => val.is_number(),
        "integer" => val.as_i64().is_some() || val.as_u64().is_some(),
        "array" => val.is_array(),
        "object" => val.is_object(),
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clamps_run_mode_ceiling() {
        assert_eq!(
            clamp_run_mode(RunMode::Mutating, RunMode::Readonly),
            RunMode::Readonly
        );
        assert_eq!(
            clamp_run_mode(RunMode::Readonly, RunMode::Mutating),
            RunMode::Readonly
        );
        assert_eq!(
            clamp_run_mode(RunMode::Mutating, RunMode::Mutating),
            RunMode::Mutating
        );
    }

    #[test]
    fn negotiates_nat_first_delivery_mode() {
        let all = [
            McpEventDeliveryMode::Poll,
            McpEventDeliveryMode::Push,
            McpEventDeliveryMode::Webhook,
        ];
        // Without public_webhook_base_url, auto prefers push -> poll (never webhook).
        assert_eq!(
            negotiate_delivery_mode(McpEventDeliveryPreference::Auto, &all, None).unwrap(),
            McpEventDeliveryMode::Push
        );
        assert_eq!(
            negotiate_delivery_mode(
                McpEventDeliveryPreference::Auto,
                &[McpEventDeliveryMode::Poll, McpEventDeliveryMode::Webhook],
                Some(""),
            )
            .unwrap(),
            McpEventDeliveryMode::Poll
        );
        // With public_webhook_base_url, auto upgrades to webhook when supported.
        assert_eq!(
            negotiate_delivery_mode(
                McpEventDeliveryPreference::Auto,
                &all,
                Some("https://feno.example.ts.net"),
            )
            .unwrap(),
            McpEventDeliveryMode::Webhook
        );
        // Server supporting ONLY webhook without public_webhook_base_url fails clearly.
        let err = negotiate_delivery_mode(
            McpEventDeliveryPreference::Auto,
            &[McpEventDeliveryMode::Webhook],
            None,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("public_webhook_base_url"), "err={err}");
    }

    #[test]
    fn validates_event_arguments_against_input_schema() {
        let schema = json!({
            "type": "object",
            "required": ["owner", "repo"],
            "additionalProperties": false,
            "properties": {
                "owner": { "type": "string", "minLength": 1 },
                "repo": { "type": "string", "minLength": 1 },
                "label": { "type": "string" }
            }
        });

        assert!(
            validate_event_arguments_schema(
                &schema,
                &json!({"owner": "org", "repo": "feno", "label": "bug"})
            )
            .is_ok()
        );
        assert!(validate_event_arguments_schema(&schema, &json!({"owner": "org"})).is_err());
        assert!(
            validate_event_arguments_schema(
                &schema,
                &json!({"owner": "org", "repo": "feno", "unknown": 1})
            )
            .is_err()
        );
        assert!(
            validate_event_arguments_schema(&schema, &json!({"owner": "", "repo": "feno"}))
                .is_err()
        );
    }

    #[test]
    fn standard_webhook_secret_roundtrips_and_truncates_large_occurrence() {
        let key = [42_u8; 32];
        let encoded = encode_standard_webhook_secret(&key);
        assert!(encoded.starts_with("whsec_"));
        assert_eq!(decode_standard_webhook_secret(&encoded).unwrap(), key);

        let occ = EventOccurrence {
            event_id: "evt_1".into(),
            name: "issue.labeled".into(),
            timestamp: "2026-12-11T22:00:00Z".into(),
            data: json!({ "body": "🦀".repeat(12_000) }),
            cursor: Some("c1".into()),
        };
        let env = UntrustedMcpEventEnvelope::from_occurrence("github", &occ, true, RunMode::Readonly);
        assert_eq!(env.envelope, "UNTRUSTED_EXTERNAL_MCP_EVENT");
        assert!(env.gap_truncated);
        assert!(env.reconciliation_notice.is_some());
        assert_eq!(env.data["_truncated"], json!(true));
    }
}
