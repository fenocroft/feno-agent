use crate::types::*;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use reqwest::Client;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Semaphore;

#[async_trait]
pub trait ModelProvider: Send + Sync {
    fn model_id(&self) -> &str;
    fn max_context_tokens(&self) -> i64;
    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput>;
}

/// Enforces per-provider max_concurrency so local GPU endpoints are never hammered into OOM.
pub struct SemaphoreProvider {
    inner: Arc<dyn ModelProvider>,
    semaphore: Arc<Semaphore>,
}

impl SemaphoreProvider {
    pub fn new(inner: Arc<dyn ModelProvider>, semaphore: Arc<Semaphore>) -> Self {
        Self { inner, semaphore }
    }
}

#[async_trait]
impl ModelProvider for SemaphoreProvider {
    fn model_id(&self) -> &str {
        self.inner.model_id()
    }

    fn max_context_tokens(&self) -> i64 {
        self.inner.max_context_tokens()
    }

    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        let _permit = self.semaphore.acquire().await.context("provider semaphore closed")?;
        self.inner.complete(payload).await
    }
}

// ============================================================================
// 1. OpenAI & Local vLLM / Ollama / llama.cpp Adapter (/v1/chat/completions)
// ============================================================================

pub struct OpenAiCompatibleProvider {
    client: Client,
    base_url: String,
    api_key: Option<String>,
    model: String,
    max_context: i64,
    prompt_cache_key: Option<String>,
}

impl OpenAiCompatibleProvider {
    pub fn new(
        client: Client,
        base_url: impl Into<String>,
        api_key: Option<String>,
        model: impl Into<String>,
        max_context: i64,
        prompt_cache_key: Option<String>,
    ) -> Self {
        Self {
            client,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            api_key,
            model: model.into(),
            max_context,
            prompt_cache_key,
        }
    }
}

#[async_trait]
impl ModelProvider for OpenAiCompatibleProvider {
    fn model_id(&self) -> &str {
        &self.model
    }

    fn max_context_tokens(&self) -> i64 {
        self.max_context
    }

    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        let mut messages = Vec::with_capacity(payload.turns.len() + 2);

        messages.push(json!({
            "role": "system",
            "content": format!(
                "{}\n\n# Repository Map\n{}\n\n# Active Goal & Notes\n{}",
                payload.system_instructions,
                payload.repo_map,
                payload.active_goal_and_notes
            )
        }));

        for turn in &payload.turns {
            match turn.role {
                Role::User => {
                    let mut text_parts = Vec::new();
                    for block in &turn.blocks {
                        match block {
                            ContentBlock::ToolResult { tool_use_id, content, .. } => {
                                messages.push(json!({
                                    "role": "tool",
                                    "tool_call_id": tool_use_id,
                                    "content": content,
                                }));
                            }
                            ContentBlock::Text { text } => text_parts.push(text.as_str()),
                            _ => {}
                        }
                    }
                    if !text_parts.is_empty() {
                        messages.push(json!({
                            "role": "user",
                            "content": text_parts.join("\n"),
                        }));
                    }
                }
                Role::Assistant => {
                    let mut text_buf = String::new();
                    let mut tool_calls = Vec::new();
                    for block in &turn.blocks {
                        match block {
                            ContentBlock::Text { text } => text_buf.push_str(text),
                            ContentBlock::ToolUse { id, name, input } => {
                                tool_calls.push(json!({
                                    "id": id,
                                    "type": "function",
                                    "function": {
                                        "name": name,
                                        "arguments": serde_json::to_string(input)?,
                                    }
                                }));
                            }
                            _ => {}
                        }
                    }
                    let mut msg = json!({ "role": "assistant" });
                    if !text_buf.is_empty() {
                        msg["content"] = Value::String(text_buf);
                    }
                    if !tool_calls.is_empty() {
                        msg["tool_calls"] = Value::Array(tool_calls);
                    }
                    messages.push(msg);
                }
            }
        }

        let tools: Vec<Value> = payload
            .tools
            .iter()
            .map(|t| {
                json!({
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": t.json_schema,
                    }
                })
            })
            .collect();

        let mut body = json!({
            "model": self.model,
            "messages": messages,
            "temperature": payload.temperature,
            "max_tokens": payload.max_output_tokens,
        });
        if !tools.is_empty() {
            body["tools"] = Value::Array(tools);
            body["tool_choice"] = json!("auto");
        }
        if let Some(cache_key) = &self.prompt_cache_key {
            body["prompt_cache_key"] = json!(cache_key);
        }

        let mut req = self
            .client
            .post(format!("{}/chat/completions", self.base_url))
            .json(&body);
        if let Some(key) = &self.api_key.as_ref().filter(|k| !k.is_empty()) {
            req = req.bearer_auth(key);
        }

        let resp: Value = req
            .send()
            .await?
            .error_for_status()
            .context("OpenAI/vLLM HTTP error")?
            .json()
            .await?;

        let choice = &resp["choices"][0];
        let msg = &choice["message"];
        let mut blocks = Vec::new();

        if let Some(reasoning) = msg["reasoning_content"].as_str() {
            if !reasoning.is_empty() {
                blocks.push(ContentBlock::Reasoning {
                    text: reasoning.to_string(),
                    signature: None,
                });
            }
        }
        if let Some(text) = msg["content"].as_str() {
            if !text.is_empty() {
                blocks.push(ContentBlock::Text {
                    text: text.to_string(),
                });
            }
        }
        if let Some(calls) = msg["tool_calls"].as_array() {
            for call in calls {
                let raw_args = call["function"]["arguments"].as_str().unwrap_or("{}");
                let parsed_args: Value = serde_json::from_str(raw_args)
                    .unwrap_or_else(|_| json!({ "_raw": raw_args }));
                blocks.push(ContentBlock::ToolUse {
                    id: call["id"].as_str().unwrap_or_default().to_string(),
                    name: call["function"]["name"].as_str().unwrap_or_default().to_string(),
                    input: parsed_args,
                });
            }
        }

        let finish = choice["finish_reason"].as_str().unwrap_or("stop");
        let has_tools = blocks.iter().any(|b| matches!(b, ContentBlock::ToolUse { .. }));
        let stop_reason = if finish == "tool_calls" || has_tools {
            StopReason::ToolUse
        } else if finish == "length" {
            StopReason::MaxTokens
        } else {
            StopReason::EndTurn
        };

        let usage = TokenUsage {
            prompt_tokens: resp["usage"]["prompt_tokens"].as_i64().unwrap_or(0),
            cached_tokens: resp["usage"]["prompt_tokens_details"]["cached_tokens"]
                .as_i64()
                .unwrap_or(0),
            completion_tokens: resp["usage"]["completion_tokens"].as_i64().unwrap_or(0),
        };

        Ok(ModelOutput {
            model_id: self.model.clone(),
            blocks,
            stop_reason,
            usage,
        })
    }
}

// ============================================================================
// 2. Anthropic Messages API Adapter (/v1/messages)
// ============================================================================

pub struct AnthropicProvider {
    client: Client,
    base_url: String,
    api_key: String,
    model: String,
    max_context: i64,
    explicit_cache: bool,
}

impl AnthropicProvider {
    pub fn new(
        client: Client,
        base_url: impl Into<String>,
        api_key: String,
        model: impl Into<String>,
        max_context: i64,
        explicit_cache: bool,
    ) -> Self {
        Self {
            client,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            api_key,
            model: model.into(),
            max_context,
            explicit_cache,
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
        if self.api_key.is_empty() {
            bail!("Anthropic API key is empty");
        }

        let total_tools = payload.tools.len();
        let tools: Vec<Value> = payload
            .tools
            .iter()
            .enumerate()
            .map(|(idx, t)| {
                let mut tool_obj = json!({
                    "name": t.name,
                    "description": t.description,
                    "input_schema": t.json_schema,
                });
                if self.explicit_cache && idx + 1 == total_tools {
                    tool_obj["cache_control"] = json!({ "type": "ephemeral" });
                }
                tool_obj
            })
            .collect();

        let mut static_sys_block = json!({
            "type": "text",
            "text": format!("{}\n\n# Repository Map\n{}", payload.system_instructions, payload.repo_map),
        });
        let mut goal_sys_block = json!({
            "type": "text",
            "text": format!("# Active Goal & Notes\n{}", payload.active_goal_and_notes),
        });
        if self.explicit_cache {
            static_sys_block["cache_control"] = json!({ "type": "ephemeral" });
            goal_sys_block["cache_control"] = json!({ "type": "ephemeral" });
        }

        let mut messages = Vec::with_capacity(payload.turns.len());
        for turn in &payload.turns {
            let role = match turn.role {
                Role::User => "user",
                Role::Assistant => "assistant",
            };
            let content: Vec<Value> = turn
                .blocks
                .iter()
                .filter_map(|b| match b {
                    ContentBlock::Text { text } if !text.is_empty() => {
                        Some(json!({ "type": "text", "text": text }))
                    }
                    ContentBlock::Reasoning { text, signature: Some(sig) } => Some(json!({
                        "type": "thinking",
                        "thinking": text,
                        "signature": sig,
                    })),
                    ContentBlock::ToolUse { id, name, input } => Some(json!({
                        "type": "tool_use",
                        "id": id,
                        "name": name,
                        "input": input,
                    })),
                    ContentBlock::ToolResult { tool_use_id, content, is_error } => Some(json!({
                        "type": "tool_result",
                        "tool_use_id": tool_use_id,
                        "content": content,
                        "is_error": is_error,
                    })),
                    _ => None,
                })
                .collect();

            if !content.is_empty() {
                messages.push(json!({ "role": role, "content": content }));
            }
        }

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

        let resp: Value = self
            .client
            .post(format!("{}/messages", self.base_url))
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", "2023-06-01")
            .json(&body)
            .send()
            .await?
            .error_for_status()
            .context("Anthropic HTTP error")?
            .json()
            .await?;

        let mut blocks = Vec::new();
        if let Some(arr) = resp["content"].as_array() {
            for item in arr {
                match item["type"].as_str().unwrap_or_default() {
                    "thinking" => blocks.push(ContentBlock::Reasoning {
                        text: item["thinking"].as_str().unwrap_or_default().to_string(),
                        signature: item["signature"].as_str().map(String::from),
                    }),
                    "text" => blocks.push(ContentBlock::Text {
                        text: item["text"].as_str().unwrap_or_default().to_string(),
                    }),
                    "tool_use" => blocks.push(ContentBlock::ToolUse {
                        id: item["id"].as_str().unwrap_or_default().to_string(),
                        name: item["name"].as_str().unwrap_or_default().to_string(),
                        input: item["input"].clone(),
                    }),
                    _ => {}
                }
            }
        }

        let stop_reason = match resp["stop_reason"].as_str().unwrap_or("end_turn") {
            "tool_use" => StopReason::ToolUse,
            "max_tokens" => StopReason::MaxTokens,
            _ => StopReason::EndTurn,
        };

        let uncached_in = resp["usage"]["input_tokens"].as_i64().unwrap_or(0);
        let cache_create = resp["usage"]["cache_creation_input_tokens"].as_i64().unwrap_or(0);
        let cache_read = resp["usage"]["cache_read_input_tokens"].as_i64().unwrap_or(0);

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
