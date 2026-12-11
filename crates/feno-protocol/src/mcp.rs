use crate::canonical::{ToolSpec, canonicalize_json};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fmt;

pub const MCP_PROTOCOL_VERSION: &str = "2026-07-28";
pub const DEFAULT_TOOLS_TTL_MS: u64 = 3_600_000;

pub const JSONRPC_PARSE_ERROR: i32 = -32700;
pub const JSONRPC_INVALID_REQUEST: i32 = -32600;
pub const JSONRPC_METHOD_NOT_FOUND: i32 = -32601;
pub const JSONRPC_INVALID_PARAMS: i32 = -32602;
pub const JSONRPC_INTERNAL_ERROR: i32 = -32603;
pub const JSONRPC_REQUEST_CANCELLED: i32 = -32800;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum JsonRpcId {
    String(String),
    Number(i64),
}

impl fmt::Display for JsonRpcId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::String(s) => f.write_str(s),
            Self::Number(n) => write!(f, "{n}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpMeta {
    #[serde(rename = "protocolVersion")]
    pub protocol_version: String,
}

impl Default for McpMeta {
    fn default() -> Self {
        Self {
            protocol_version: MCP_PROTOCOL_VERSION.to_string(),
        }
    }
}

/// Stateless MCP JSON-RPC 2.0 request or notification (`id == None`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<JsonRpcId>,
    pub method: String,
    #[serde(default = "empty_object")]
    pub params: Value,
}

fn empty_object() -> Value {
    json!({})
}

impl JsonRpcRequest {
    pub fn new_request(id: JsonRpcId, method: impl Into<String>, mut params: Value) -> Self {
        ensure_protocol_meta(&mut params);
        Self {
            jsonrpc: "2.0".to_string(),
            id: Some(id),
            method: method.into(),
            params,
        }
    }

    pub fn new_ping(id: JsonRpcId) -> Self {
        Self::new_request(id, "ping", json!({}))
    }

    pub fn new_tools_list(id: JsonRpcId) -> Self {
        Self::new_request(id, "tools/list", json!({}))
    }

    pub fn new_tools_call(
        id: JsonRpcId,
        name: impl Into<String>,
        arguments: Value,
        call_id: Option<String>,
    ) -> Self {
        let params = serde_json::to_value(ToolCallParams {
            meta: McpMeta::default(),
            name: name.into(),
            arguments,
            call_id,
        })
        .expect("ToolCallParams serializable");
        Self::new_request(id, "tools/call", params)
    }

    pub fn new_cancel_notification(request_id: JsonRpcId, reason: Option<String>) -> Self {
        let params = serde_json::to_value(CancelledNotificationParams {
            meta: McpMeta::default(),
            request_id,
            reason,
        })
        .expect("CancelledNotificationParams serializable");
        Self {
            jsonrpc: "2.0".to_string(),
            id: None,
            method: "notifications/cancelled".to_string(),
            params,
        }
    }
}

fn ensure_protocol_meta(params: &mut Value) {
    if !params.is_object() {
        *params = json!({});
    }
    if let Some(obj) = params.as_object_mut() {
        obj.entry("_meta")
            .or_insert_with(|| json!({ "protocolVersion": MCP_PROTOCOL_VERSION }));
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: JsonRpcId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    pub fn ok<T: Serialize>(id: JsonRpcId, payload: &T) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: Some(serde_json::to_value(payload).expect("response payload serializable")),
            error: None,
        }
    }

    pub fn err(id: JsonRpcId, code: i32, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data: None,
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PingResult {
    pub ok: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpToolInfo {
    pub name: String,
    pub description: String,
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
    #[serde(default)]
    pub mutating: bool,
}

impl From<McpToolInfo> for ToolSpec {
    fn from(info: McpToolInfo) -> Self {
        Self {
            name: info.name,
            description: info.description,
            json_schema: canonicalize_json(info.input_schema),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolsListResult {
    pub tools: Vec<McpToolInfo>,
    #[serde(rename = "ttlMs")]
    pub ttl_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCallParams {
    #[serde(rename = "_meta", default)]
    pub meta: McpMeta,
    pub name: String,
    #[serde(default = "empty_object")]
    pub arguments: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpContentItem {
    #[serde(rename = "type")]
    pub kind: String,
    pub text: String,
}

impl McpContentItem {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            kind: "text".to_string(),
            text: text.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallResult {
    pub content: Vec<McpContentItem>,
    #[serde(rename = "isError", default)]
    pub is_error: bool,
    #[serde(rename = "artifactPath", default, skip_serializing_if = "Option::is_none")]
    pub artifact_path: Option<String>,
}

impl ToolCallResult {
    pub fn ok_text(text: impl Into<String>, artifact_path: Option<String>) -> Self {
        Self {
            content: vec![McpContentItem::text(text)],
            is_error: false,
            artifact_path,
        }
    }

    pub fn err_text(text: impl Into<String>, artifact_path: Option<String>) -> Self {
        Self {
            content: vec![McpContentItem::text(text)],
            is_error: true,
            artifact_path,
        }
    }

    pub fn combined_text(&self) -> String {
        self.content
            .iter()
            .map(|c| c.text.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelledNotificationParams {
    #[serde(rename = "_meta", default)]
    pub meta: McpMeta,
    #[serde(rename = "requestId")]
    pub request_id: JsonRpcId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_requests_carry_stateless_protocol_version() {
        let req = JsonRpcRequest::new_tools_call(
            JsonRpcId::String("req-42".into()),
            "fs.read_range",
            json!({"path": "README.md", "start_line": 1, "end_line": 20}),
            Some("call-42".into()),
        );
        let line = serde_json::to_string(&req).unwrap();
        assert!(!line.contains('\n'));
        assert!(line.contains("\"protocolVersion\":\"2026-07-28\""));

        let decoded: JsonRpcRequest = serde_json::from_str(&line).unwrap();
        let params: ToolCallParams = serde_json::from_value(decoded.params).unwrap();
        assert_eq!(params.meta.protocol_version, MCP_PROTOCOL_VERSION);
        assert_eq!(params.name, "fs.read_range");
    }

    #[test]
    fn cancel_notification_omits_id() {
        let notif = JsonRpcRequest::new_cancel_notification(
            JsonRpcId::Number(7),
            Some("user cancelled".into()),
        );
        let raw = serde_json::to_string(&notif).unwrap();
        assert!(!raw.contains("\"id\""));
        assert!(raw.contains("\"notifications/cancelled\""));
    }
}
