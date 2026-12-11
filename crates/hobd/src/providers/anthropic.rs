use crate::ModelProvider;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use hob_protocol::{
    ContentBlock, ContextPayload, ModelOutput, Role, StopReason, TokenUsage, canonicalize_json,
    canonicalize_tool_specs,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// Anthropic Messages API (`/v1/messages`) adapter with 3 explicit `cache_control` breakpoints
/// and strict consecutive same-role turn coalescing.
#[derive(Clone)]
pub struct AnthropicProvider {
    client: Client,
    base_url: String,
    api_key: String,
    model: String,
    max_context: i64,
    explicit_cache: bool,
    extra_headers: BTreeMap<String, String>,
}

impl AnthropicProvider {
    pub fn new(
        client: Client,
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        model: impl Into<String>,
        max_context: i64,
        explicit_cache: bool,
        extra_headers: BTreeMap<String, String>,
    ) -> Self {
        Self {
            client,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            api_key: api_key.into(),
            model: model.into(),
            max_context,
            explicit_cache,
            extra_headers,
        }
    }
}

#[async_trait]
impl ModelProvider for AnthropicProvider {
    fn model_id(&self) -> &str {
        &self.model
    }

    fn max_context_tokens(&self) -> i64 {
        self.max_context
    }

    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        if self.api_key.trim().is_empty() {
            bail!("Anthropic API key is empty");
        }

        let sorted_tools = canonicalize_tool_specs(payload.tools.iter().cloned());
        let total_tools = sorted_tools.len();
        let tools: Vec<Value> = sorted_tools
            .iter()
            .enumerate()
            .map(|(idx, t)| {
                let mut tool_obj = json!({
                    "name": t.name,
                    "description": t.description,
                    "input_schema": t.json_schema,
                });
                // Breakpoint 1: Final tool definition
                if self.explicit_cache && idx + 1 == total_tools {
                    tool_obj["cache_control"] = json!({ "type": "ephemeral" });
                }
                tool_obj
            })
            .collect();

        // Breakpoint 2: Block A (Static system instructions + deterministic Repository Map)
        let mut static_sys_block = json!({
            "type": "text",
            "text": format!("{}\n\n# Repository Map\n{}", payload.system_instructions, payload.repo_map),
        });
        // Breakpoint 3: Block B (Semi-static Active Goal & Pinned Agent Notes)
        let mut goal_sys_block = json!({
            "type": "text",
            "text": format!("# Active Goal & Notes\n{}", payload.active_goal_and_notes),
        });
        if self.explicit_cache {
            static_sys_block["cache_control"] = json!({ "type": "ephemeral" });
            goal_sys_block["cache_control"] = json!({ "type": "ephemeral" });
        }

        // Serialize turns and coalesce consecutive turns sharing the same Role (`PLAN.md` 2.4 fix)
        // so `[COMPACTION (User)]` followed by `[User]` never triggers Anthropic's alternating-role error.
        let mut coalesced: Vec<(&'static str, Vec<Value>)> =
            Vec::with_capacity(payload.turns.len());

        for turn in &payload.turns {
            let role = match turn.role {
                Role::User => "user",
                Role::Assistant => "assistant",
            };
            let mut content: Vec<Value> = turn
                .blocks
                .iter()
                .filter_map(|b| match b {
                    ContentBlock::Text { text } if !text.is_empty() => {
                        Some(json!({ "type": "text", "text": text }))
                    }
                    ContentBlock::Reasoning {
                        text,
                        signature: Some(sig),
                    } => Some(json!({
                        "type": "thinking",
                        "thinking": text,
                        "signature": sig,
                    })),
                    ContentBlock::ToolUse { id, name, input } => Some(json!({
                        "type": "tool_use",
                        "id": id,
                        "name": name,
                        "input": canonicalize_json(input.clone()),
                    })),
                    ContentBlock::ToolResult {
                        tool_use_id,
                        content,
                        is_error,
                    } => Some(json!({
                        "type": "tool_result",
                        "tool_use_id": tool_use_id,
                        "content": content,
                        "is_error": is_error,
                    })),
                    _ => None,
                })
                .collect();

            if content.is_empty() {
                continue;
            }

            if let Some((last_role, last_blocks)) = coalesced.last_mut()
                && *last_role == role
            {
                last_blocks.append(&mut content);
                continue;
            }
            coalesced.push((role, content));
        }

        let messages: Vec<Value> = coalesced
            .into_iter()
            .map(|(role, mut blocks)| {
                // Anthropic requires `tool_result` blocks to precede `text` blocks inside any `user` message.
                if role == "user"
                    && blocks
                        .iter()
                        .any(|b| b["type"].as_str() == Some("tool_result"))
                {
                    let (tool_results, others): (Vec<Value>, Vec<Value>) = blocks
                        .into_iter()
                        .partition(|b| b["type"].as_str() == Some("tool_result"));
                    blocks = tool_results;
                    blocks.extend(others);
                }
                json!({
                    "role": role,
                    "content": blocks,
                })
            })
            .collect();

        let mut body = json!({
            "model": self.model,
            "system": [static_sys_block, goal_sys_block],
            "messages": messages,
            "max_tokens": payload.max_output_tokens,
            "temperature": payload.temperature,
        });
        if !tools.is_empty() {
            body["tools"] = Value::Array(tools);
        }

        let mut req = self
            .client
            .post(format!("{}/messages", self.base_url))
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", "2023-06-01");

        for (header_name, header_val) in &self.extra_headers {
            req = req.header(header_name, header_val);
        }

        let http_resp = req
            .json(&body)
            .send()
            .await
            .context("Anthropic HTTP request transport failure")?;
        let status = http_resp.status();
        if !status.is_success() {
            let err_body = http_resp.text().await.unwrap_or_default();
            bail!("Anthropic HTTP error {status}: {err_body}");
        }
        let resp: Value = http_resp
            .json()
            .await
            .context("invalid JSON response from Anthropic provider")?;

        let mut blocks = Vec::new();
        if let Some(arr) = resp["content"].as_array() {
            for item in arr {
                match item["type"].as_str().unwrap_or_default() {
                    "thinking" => blocks.push(ContentBlock::Reasoning {
                        text: item["thinking"].as_str().unwrap_or_default().to_string(),
                        signature: item["signature"].as_str().map(String::from),
                    }),
                    "text" => {
                        let text = item["text"].as_str().unwrap_or_default();
                        if !text.is_empty() {
                            blocks.push(ContentBlock::Text {
                                text: text.to_string(),
                            });
                        }
                    }
                    "tool_use" => blocks.push(ContentBlock::ToolUse {
                        id: item["id"].as_str().unwrap_or_default().to_string(),
                        name: item["name"].as_str().unwrap_or_default().to_string(),
                        input: item["input"].clone(),
                    }),
                    _ => {}
                }
            }
        }

        let has_tools = blocks
            .iter()
            .any(|b| matches!(b, ContentBlock::ToolUse { .. }));
        let stop_reason = match resp["stop_reason"].as_str().unwrap_or("end_turn") {
            "tool_use" => StopReason::ToolUse,
            "max_tokens" => StopReason::MaxTokens,
            _ if has_tools => StopReason::ToolUse,
            _ => StopReason::EndTurn,
        };

        let uncached_in = resp["usage"]["input_tokens"].as_i64().unwrap_or(0);
        let cache_create = resp["usage"]["cache_creation_input_tokens"]
            .as_i64()
            .unwrap_or(0);
        let cache_read = resp["usage"]["cache_read_input_tokens"]
            .as_i64()
            .unwrap_or(0);

        Ok(ModelOutput {
            model_id: self.model.clone(),
            blocks,
            stop_reason,
            usage: TokenUsage {
                prompt_tokens: uncached_in + cache_create + cache_read,
                cached_tokens: cache_read,
                completion_tokens: resp["usage"]["output_tokens"].as_i64().unwrap_or(0),
            },
        })
    }
}
