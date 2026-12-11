use crate::ModelProvider;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use hob_protocol::{
    ContentBlock, ContextPayload, ModelOutput, ProviderProtocol, Role, StopReason, TokenUsage,
    canonicalize_json, canonicalize_tool_specs,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// OpenAI & OpenAI-compatible HTTP inference adapter supporting both:
/// - `ProviderProtocol::OpenaiChat` (`POST {base_url}/chat/completions` — OpenAI, vLLM, Ollama, llama.cpp)
/// - `ProviderProtocol::OpenaiResponses` (`POST {base_url}/responses` — OpenAI Responses API)
#[derive(Clone)]
pub struct OpenAiProvider {
    client: Client,
    protocol: ProviderProtocol,
    base_url: String,
    api_key: Option<String>,
    model: String,
    max_context: i64,
    extra_headers: BTreeMap<String, String>,
    default_prompt_cache_key: Option<String>,
}

pub type OpenAiCompatibleProvider = OpenAiProvider;
pub type OpenAiChatProvider = OpenAiProvider;
pub type OpenAiResponsesProvider = OpenAiProvider;

impl OpenAiProvider {
    pub fn new(
        client: Client,
        protocol: ProviderProtocol,
        base_url: impl Into<String>,
        api_key: Option<String>,
        model: impl Into<String>,
        max_context: i64,
        extra_headers: BTreeMap<String, String>,
    ) -> Result<Self> {
        if !matches!(
            protocol,
            ProviderProtocol::OpenaiChat | ProviderProtocol::OpenaiResponses
        ) {
            bail!("OpenAiProvider requires openai_chat or openai_responses protocol");
        }
        Ok(Self {
            client,
            protocol,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            api_key: api_key.filter(|k| !k.trim().is_empty()),
            model: model.into(),
            max_context,
            extra_headers,
            default_prompt_cache_key: None,
        })
    }

    pub fn new_chat(
        client: Client,
        base_url: impl Into<String>,
        api_key: Option<String>,
        model: impl Into<String>,
        max_context: i64,
        extra_headers: BTreeMap<String, String>,
    ) -> Self {
        Self {
            client,
            protocol: ProviderProtocol::OpenaiChat,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            api_key: api_key.filter(|k| !k.trim().is_empty()),
            model: model.into(),
            max_context,
            extra_headers,
            default_prompt_cache_key: None,
        }
    }

    pub fn new_responses(
        client: Client,
        base_url: impl Into<String>,
        api_key: Option<String>,
        model: impl Into<String>,
        max_context: i64,
        extra_headers: BTreeMap<String, String>,
    ) -> Self {
        Self {
            client,
            protocol: ProviderProtocol::OpenaiResponses,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            api_key: api_key.filter(|k| !k.trim().is_empty()),
            model: model.into(),
            max_context,
            extra_headers,
            default_prompt_cache_key: None,
        }
    }

    pub fn with_default_prompt_cache_key(mut self, key: Option<String>) -> Self {
        self.default_prompt_cache_key = key.filter(|k| !k.is_empty());
        self
    }

    fn effective_cache_key<'a>(&'a self, payload: &'a ContextPayload) -> Option<&'a str> {
        payload
            .prompt_cache_key
            .as_deref()
            .filter(|k| !k.is_empty())
            .or(self.default_prompt_cache_key.as_deref())
    }

    fn build_system_prompt(payload: &ContextPayload) -> String {
        format!(
            "{}\n\n# Repository Map\n{}\n\n# Active Goal & Notes\n{}",
            payload.system_instructions, payload.repo_map, payload.active_goal_and_notes
        )
    }

    async fn send_json(&self, url: String, body: &Value) -> Result<Value> {
        let mut req = self.client.post(url).json(body);
        if let Some(key) = &self.api_key {
            req = req.bearer_auth(key);
        }
        for (header_name, header_val) in &self.extra_headers {
            req = req.header(header_name, header_val);
        }

        let resp = req
            .send()
            .await
            .context("OpenAI HTTP request transport failure")?;
        let status = resp.status();
        if !status.is_success() {
            let err_body = resp.text().await.unwrap_or_default();
            bail!("OpenAI HTTP error {status}: {err_body}");
        }
        resp.json().await.context("invalid JSON response from OpenAI provider")
    }

    async fn complete_chat(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        let mut messages = Vec::with_capacity(payload.turns.len() + 2);
        messages.push(json!({
            "role": "system",
            "content": Self::build_system_prompt(payload),
        }));

        for turn in &payload.turns {
            match turn.role {
                Role::User => {
                    let mut text_parts = Vec::new();
                    for block in &turn.blocks {
                        match block {
                            ContentBlock::ToolResult {
                                tool_use_id,
                                content,
                                ..
                            } => {
                                messages.push(json!({
                                    "role": "tool",
                                    "tool_call_id": tool_use_id,
                                    "content": content,
                                }));
                            }
                            ContentBlock::Text { text } if !text.is_empty() => {
                                text_parts.push(text.as_str());
                            }
                            _ => {}
                        }
                    }
                    if !text_parts.is_empty() {
                        let joined = text_parts.join("\n\n");
                        // Merge adjacent pure `user` text messages cleanly
                        let merged = if let Some(last) = messages.last_mut() {
                            if last["role"].as_str() == Some("user") {
                                if let Some(prev) = last["content"].as_str() {
                                    last["content"] = Value::String(format!("{prev}\n\n{joined}"));
                                    true
                                } else {
                                    false
                                }
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if !merged {
                            messages.push(json!({
                                "role": "user",
                                "content": joined,
                            }));
                        }
                    }
                }
                Role::Assistant => {
                    let mut text_parts = Vec::new();
                    let mut tool_calls = Vec::new();
                    for block in &turn.blocks {
                        match block {
                            ContentBlock::Text { text } if !text.is_empty() => {
                                text_parts.push(text.as_str());
                            }
                            ContentBlock::ToolUse { id, name, input } => {
                                let canonical_input = canonicalize_json(input.clone());
                                tool_calls.push(json!({
                                    "id": id,
                                    "type": "function",
                                    "function": {
                                        "name": name,
                                        "arguments": serde_json::to_string(&canonical_input)?,
                                    }
                                }));
                            }
                            _ => {}
                        }
                    }
                    if !text_parts.is_empty() || !tool_calls.is_empty() {
                        let mut msg = json!({ "role": "assistant" });
                        if !text_parts.is_empty() {
                            msg["content"] = Value::String(text_parts.join("\n"));
                        } else {
                            msg["content"] = Value::Null;
                        }
                        if !tool_calls.is_empty() {
                            msg["tool_calls"] = Value::Array(tool_calls);
                        }
                        messages.push(msg);
                    }
                }
            }
        }

        let sorted_tools = canonicalize_tool_specs(payload.tools.iter().cloned());
        let tools: Vec<Value> = sorted_tools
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
        if let Some(cache_key) = self.effective_cache_key(payload) {
            body["prompt_cache_key"] = json!(cache_key);
        }

        let resp = self
            .send_json(format!("{}/chat/completions", self.base_url), &body)
            .await?;

        let choice = &resp["choices"][0];
        let msg = &choice["message"];
        let mut blocks = Vec::new();

        for reasoning_field in ["reasoning_content", "reasoning"] {
            if let Some(reasoning) = msg[reasoning_field].as_str()
                && !reasoning.is_empty()
            {
                blocks.push(ContentBlock::Reasoning {
                    text: reasoning.to_string(),
                    signature: None,
                });
                break;
            }
        }

        if let Some(text) = msg["content"].as_str() {
            if !text.is_empty() {
                blocks.push(ContentBlock::Text {
                    text: text.to_string(),
                });
            }
        } else if let Some(parts) = msg["content"].as_array() {
            for part in parts {
                if let Some(text) = part["text"].as_str()
                    && !text.is_empty()
                {
                    blocks.push(ContentBlock::Text {
                        text: text.to_string(),
                    });
                }
            }
        }

        if let Some(calls) = msg["tool_calls"].as_array() {
            for call in calls {
                let raw_args = call["function"]["arguments"].as_str().unwrap_or("{}");
                let parsed_args: Value = serde_json::from_str(raw_args)
                    .unwrap_or_else(|_| json!({ "_raw": raw_args }));
                blocks.push(ContentBlock::ToolUse {
                    id: call["id"].as_str().unwrap_or_default().to_string(),
                    name: call["function"]["name"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string(),
                    input: parsed_args,
                });
            }
        }

        let finish = choice["finish_reason"].as_str().unwrap_or("stop");
        let has_tools = blocks
            .iter()
            .any(|b| matches!(b, ContentBlock::ToolUse { .. }));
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

    async fn complete_responses(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        let mut input_items: Vec<Value> = Vec::with_capacity(payload.turns.len() * 2);

        for turn in &payload.turns {
            match turn.role {
                Role::User => {
                    let mut text_parts = Vec::new();
                    for block in &turn.blocks {
                        match block {
                            ContentBlock::ToolResult {
                                tool_use_id,
                                content,
                                ..
                            } => {
                                input_items.push(json!({
                                    "type": "function_call_output",
                                    "call_id": tool_use_id,
                                    "output": content,
                                }));
                            }
                            ContentBlock::Text { text } if !text.is_empty() => {
                                text_parts.push(json!({
                                    "type": "input_text",
                                    "text": text,
                                }));
                            }
                            _ => {}
                        }
                    }
                    if !text_parts.is_empty() {
                        input_items.push(json!({
                            "type": "message",
                            "role": "user",
                            "content": text_parts,
                        }));
                    }
                }
                Role::Assistant => {
                    let mut text_parts = Vec::new();
                    let mut call_items = Vec::new();
                    for block in &turn.blocks {
                        match block {
                            ContentBlock::Text { text } if !text.is_empty() => {
                                text_parts.push(json!({
                                    "type": "output_text",
                                    "text": text,
                                }));
                            }
                            ContentBlock::ToolUse { id, name, input } => {
                                let canonical_input = canonicalize_json(input.clone());
                                call_items.push(json!({
                                    "type": "function_call",
                                    "call_id": id,
                                    "name": name,
                                    "arguments": serde_json::to_string(&canonical_input)?,
                                }));
                            }
                            _ => {}
                        }
                    }
                    if !text_parts.is_empty() {
                        input_items.push(json!({
                            "type": "message",
                            "role": "assistant",
                            "content": text_parts,
                        }));
                    }
                    input_items.extend(call_items);
                }
            }
        }

        let sorted_tools = canonicalize_tool_specs(payload.tools.iter().cloned());
        let tools: Vec<Value> = sorted_tools
            .iter()
            .map(|t| {
                json!({
                    "type": "function",
                    "name": t.name,
                    "description": t.description,
                    "parameters": t.json_schema,
                })
            })
            .collect();

        let mut body = json!({
            "model": self.model,
            "instructions": Self::build_system_prompt(payload),
            "input": input_items,
            "temperature": payload.temperature,
            "max_output_tokens": payload.max_output_tokens,
        });
        if !tools.is_empty() {
            body["tools"] = Value::Array(tools);
            body["tool_choice"] = json!("auto");
        }
        if let Some(cache_key) = self.effective_cache_key(payload) {
            body["prompt_cache_key"] = json!(cache_key);
        }

        let resp = self
            .send_json(format!("{}/responses", self.base_url), &body)
            .await?;

        let mut blocks = Vec::new();
        if let Some(output_arr) = resp["output"].as_array() {
            for item in output_arr {
                match item["type"].as_str().unwrap_or_default() {
                    "reasoning" => {
                        let mut parts = Vec::new();
                        for arr_field in ["summary", "content"] {
                            if let Some(arr) = item[arr_field].as_array() {
                                for sub in arr {
                                    if let Some(t) = sub["text"].as_str()
                                        && !t.is_empty()
                                    {
                                        parts.push(t);
                                    }
                                }
                            }
                        }
                        let signature = item["encrypted_content"].as_str().map(String::from);
                        if !parts.is_empty() || signature.is_some() {
                            blocks.push(ContentBlock::Reasoning {
                                text: parts.join("\n"),
                                signature,
                            });
                        }
                    }
                    "message" => {
                        if let Some(content_arr) = item["content"].as_array() {
                            for part in content_arr {
                                if matches!(
                                    part["type"].as_str(),
                                    Some("output_text") | Some("text")
                                ) && let Some(text) = part["text"].as_str()
                                    && !text.is_empty()
                                {
                                    blocks.push(ContentBlock::Text {
                                        text: text.to_string(),
                                    });
                                }
                            }
                        }
                    }
                    "function_call" => {
                        let call_id = item["call_id"]
                            .as_str()
                            .or_else(|| item["id"].as_str())
                            .unwrap_or_default()
                            .to_string();
                        let name = item["name"].as_str().unwrap_or_default().to_string();
                        let raw_args = item["arguments"].as_str().unwrap_or("{}");
                        let parsed_args: Value = serde_json::from_str(raw_args)
                            .unwrap_or_else(|_| json!({ "_raw": raw_args }));
                        blocks.push(ContentBlock::ToolUse {
                            id: call_id,
                            name,
                            input: parsed_args,
                        });
                    }
                    _ => {}
                }
            }
        } else if let Some(top_text) = resp["output_text"].as_str()
            && !top_text.is_empty()
        {
            blocks.push(ContentBlock::Text {
                text: top_text.to_string(),
            });
        }

        let has_tools = blocks
            .iter()
            .any(|b| matches!(b, ContentBlock::ToolUse { .. }));
        let is_incomplete_max = resp["status"].as_str() == Some("incomplete")
            && resp["incomplete_details"]["reason"].as_str() == Some("max_output_tokens");

        let stop_reason = if has_tools {
            StopReason::ToolUse
        } else if is_incomplete_max {
            StopReason::MaxTokens
        } else {
            StopReason::EndTurn
        };

        let usage = TokenUsage {
            prompt_tokens: resp["usage"]["input_tokens"].as_i64().unwrap_or(0),
            cached_tokens: resp["usage"]["input_tokens_details"]["cached_tokens"]
                .as_i64()
                .unwrap_or(0),
            completion_tokens: resp["usage"]["output_tokens"].as_i64().unwrap_or(0),
        };

        Ok(ModelOutput {
            model_id: self.model.clone(),
            blocks,
            stop_reason,
            usage,
        })
    }
}

#[async_trait]
impl ModelProvider for OpenAiProvider {
    fn model_id(&self) -> &str {
        &self.model
    }

    fn max_context_tokens(&self) -> i64 {
        self.max_context
    }

    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        match self.protocol {
            ProviderProtocol::OpenaiChat => self.complete_chat(payload).await,
            ProviderProtocol::OpenaiResponses => self.complete_responses(payload).await,
            ProviderProtocol::AnthropicMessages => {
                bail!("OpenAiProvider cannot execute anthropic_messages protocol")
            }
        }
    }
}
