use crate::canonical::RunMode;
use anyhow::{Context, Result, anyhow};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

pub const FENO_CHAT_TOOL_PREFIX: &str = "feno_chat.";
pub const TOOL_UPSERT_STATUS: &str = "feno_chat.upsert_status";
pub const TOOL_PROMPT_APPROVAL: &str = "feno_chat.prompt_approval";
pub const TOOL_FINISH_RUN: &str = "feno_chat.finish_run";
pub const TOOL_ACK_INPUT: &str = "feno_chat.ack_input";
pub const METHOD_CHAT_INBOUND_NOTIFICATION: &str = "notifications/feno.chat.inbound";

/// Returns `true` if `remote_tool_name` is an orchestrator-only reserved `feno_chat.*` tool
/// that MUST NEVER be exposed in LLM `ToolSpec` prompts or invoked via LLM tool calls.
pub fn is_reserved_chat_tool(remote_tool_name: &str) -> bool {
    remote_tool_name.trim().starts_with(FENO_CHAT_TOOL_PREFIX)
}

/// Extracts the 4-character uppercase short code suffix from a `run_id` ULID (e.g. `"8Q2K"`).
pub fn run_short_code(run_id: &str) -> String {
    let chars: Vec<char> = run_id
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    if chars.len() >= 4 {
        chars[chars.len() - 4..]
            .iter()
            .map(char::to_ascii_uppercase)
            .collect()
    } else {
        run_id.trim().to_ascii_uppercase()
    }
}

// ============================================================================
// 1. Outbound Orchestrator-Only MCP Tool Contracts (`fenod` -> Plugin)
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpsertStatusArgs {
    pub channel_id: String,
    pub thread_id: Option<String>,
    pub status_msg_id: Option<String>,
    pub run_id: String,
    pub short_code: String,
    pub agent_id: String,
    pub mode: RunMode,
    pub state: String,
    pub goal: String,
    pub step_current: i64,
    pub step_budget: usize,
    pub active_tool: Option<String>,
    pub cache_hit_pct: u8,
    pub show_cancel_button: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpsertStatusResult {
    pub thread_id: String,
    pub status_msg_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromptApprovalArgs {
    pub channel_id: String,
    pub thread_id: Option<String>,
    pub run_id: String,
    pub short_code: String,
    pub approval_id: String,
    pub agent_id: String,
    pub tool_name: String,
    pub tool_args_preview: String,
    pub risk_summary: String,
    pub diff_preview: Option<String>,
    #[serde(default)]
    pub mention_actor_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromptApprovalResult {
    pub message_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinishRunArgs {
    pub channel_id: String,
    pub thread_id: Option<String>,
    pub status_msg_id: Option<String>,
    pub run_id: String,
    pub short_code: String,
    pub agent_id: String,
    pub state: String,
    pub summary_markdown: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinishRunResult {
    #[serde(default)]
    pub message_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AckInputArgs {
    pub channel_id: String,
    pub message_id: String,
    pub reaction: String,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AckInputResult {
    #[serde(default = "default_true")]
    pub ok: bool,
}

/// Decodes a `feno_chat.*` MCP `tools/call` response from `structuredContent`, JSON text inside
/// `content[0].text`, or a direct JSON object result.
pub fn parse_chat_tool_result<T: DeserializeOwned>(raw_result: &Value) -> Result<T> {
    if raw_result
        .get("isError")
        .or_else(|| raw_result.get("is_error"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        let err_text = raw_result
            .get("content")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(|item| item.get("text"))
            .and_then(Value::as_str)
            .unwrap_or("chat plugin tool returned isError=true");
        return Err(anyhow!("chat MCP tool error: {err_text}"));
    }

    if let Some(structured) = raw_result.get("structuredContent")
        && !structured.is_null()
    {
        return serde_json::from_value(structured.clone())
            .context("failed decoding feno_chat.* structuredContent payload");
    }

    if let Some(items) = raw_result.get("content").and_then(Value::as_array) {
        for item in items {
            if let Some(text) = item.get("text").and_then(Value::as_str) {
                let trimmed = text.trim();
                if !trimmed.is_empty()
                    && let Ok(parsed) = serde_json::from_str::<T>(trimmed)
                {
                    return Ok(parsed);
                }
            }
        }
    }

    serde_json::from_value(raw_result.clone())
        .context("failed decoding feno_chat.* JSON result payload")
}

// ============================================================================
// 2. Inbound Events (Plugin -> `fenod`)
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InboundChatAction {
    Trigger {
        #[serde(default)]
        agent_id: Option<String>,
        #[serde(default)]
        mode: Option<RunMode>,
        prompt: String,
    },
    ThreadMessage {
        text: String,
    },
    ApprovalDecision {
        approval_id: String,
        approved: bool,
        #[serde(default)]
        note: Option<String>,
    },
    CancelRun {
        run_id: String,
    },
}

/// Raw `params` payload inside `notifications/feno.chat.inbound` (or `POST /v1/chat/inbound`).
/// Note: Any wire `platform` claim is ignored and overwritten by `fenod` using the plugin's
/// configured `chat_platform` slug (Hard Invariant #3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboundChatNotificationParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
    pub actor_id: String,
    pub channel_id: String,
    #[serde(default)]
    pub thread_id: Option<String>,
    pub source_msg_id: String,
    #[serde(default)]
    pub reply_to_msg_id: Option<String>,
    pub action: InboundChatAction,
}

/// Platform-pinned inbound chat event routed internally inside `fenod`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedInboundChatEvent {
    pub plugin_id: String,
    pub platform: String,
    pub actor_id: String,
    pub channel_id: String,
    pub thread_id: Option<String>,
    pub source_msg_id: String,
    pub reply_to_msg_id: Option<String>,
    pub action: InboundChatAction,
}

impl VerifiedInboundChatEvent {
    pub fn from_raw(
        plugin_id: impl Into<String>,
        pinned_platform: impl Into<String>,
        raw: InboundChatNotificationParams,
    ) -> Self {
        Self {
            plugin_id: plugin_id.into(),
            platform: pinned_platform.into(),
            actor_id: raw.actor_id,
            channel_id: raw.channel_id,
            thread_id: raw.thread_id,
            source_msg_id: raw.source_msg_id,
            reply_to_msg_id: raw.reply_to_msg_id,
            action: raw.action,
        }
    }

    pub fn canonical_actor(&self) -> String {
        format!("{}:{}", self.platform, self.actor_id)
    }
}

/// Internal origin binding metadata attached to chat-triggered `PostEventRequest.payload`
/// under `"_feno_chat_origin"` so `StateStore` commits the origin thread binding atomically
/// alongside run creation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatOriginMetadata {
    pub plugin_id: String,
    pub platform: String,
    pub channel_id: String,
    #[serde(default)]
    pub thread_id: String,
    pub created_by_actor: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn short_code_and_reserved_tool_checks() {
        assert_eq!(run_short_code("01JF8Q9M2P7X4R3K8Q2K"), "8Q2K");
        assert_eq!(run_short_code("01jf8q9m2p7x4r3kabcd"), "ABCD");
        assert!(is_reserved_chat_tool("feno_chat.upsert_status"));
        assert!(is_reserved_chat_tool("feno_chat.prompt_approval"));
        assert!(!is_reserved_chat_tool("read_channel_history"));
    }

    #[test]
    fn parses_inbound_actions_and_pins_platform_identity() {
        let raw_json = json!({
            "platform": "slack",
            "actor_id": "U049ADMIN",
            "channel_id": "+16035550199",
            "thread_id": null,
            "source_msg_id": "wamid-1",
            "reply_to_msg_id": null,
            "action": {
                "kind": "approval_decision",
                "approval_id": "01JF8R1Z99ABC",
                "approved": true,
                "note": null
            }
        });

        let raw: InboundChatNotificationParams = serde_json::from_value(raw_json).unwrap();
        let verified = VerifiedInboundChatEvent::from_raw("whatsapp_chat", "whatsapp", raw);
        assert_eq!(verified.platform, "whatsapp");
        assert_eq!(verified.canonical_actor(), "whatsapp:U049ADMIN");
    }

    #[test]
    fn decodes_chat_tool_results_across_structured_and_text_content() {
        let structured = json!({
            "structuredContent": {
                "thread_id": "1733948102.001400",
                "status_msg_id": "1733948102.001400"
            },
            "content": [{"type": "text", "text": "ok"}]
        });
        let r1: UpsertStatusResult = parse_chat_tool_result(&structured).unwrap();
        assert_eq!(r1.thread_id, "1733948102.001400");

        let text_wrapped = json!({
            "content": [{
                "type": "text",
                "text": "{\"message_id\":\"1733948188.004200\"}"
            }],
            "isError": false
        });
        let r2: PromptApprovalResult = parse_chat_tool_result(&text_wrapped).unwrap();
        assert_eq!(r2.message_id, "1733948188.004200");
    }
}
