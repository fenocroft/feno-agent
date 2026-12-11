use super::{
    SseFrameReader, ToolWireNameMap, emit_output_deltas, encode_wire_tool_name,
    response_is_event_stream,
};
use crate::{ModelProvider, StreamDeltaCallback};
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use feno_protocol::{
    ContentBlock, ContextPayload, DeltaKind, ModelOutput, Role, StopReason, TokenUsage,
    canonicalize_json, canonicalize_tool_specs,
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
    pub(crate) fn build_request_body(&self, payload: &ContextPayload, stream: bool) -> Value {
        let sorted_tools = canonicalize_tool_specs(payload.tools.iter().cloned());
        let total_tools = sorted_tools.len();
        let tools: Vec<Value> = sorted_tools
            .iter()
            .enumerate()
            .map(|(idx, t)| {
                let mut tool_obj = json!({
                    "name": encode_wire_tool_name(&t.name),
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
                        "name": encode_wire_tool_name(name),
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
        if stream {
            body["stream"] = json!(true);
        }
        body
    }

    async fn send_response(&self, body: &Value) -> Result<reqwest::Response> {
        if self.api_key.trim().is_empty() {
            bail!("Anthropic API key is empty");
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
            .json(body)
            .send()
            .await
            .context("Anthropic HTTP request transport failure")?;
        let status = http_resp.status();
        if !status.is_success() {
            let err_body = http_resp.text().await.unwrap_or_default();
            bail!("Anthropic HTTP error {status}: {err_body}");
        }
        Ok(http_resp)
    }

    fn parse_json_response(&self, resp: &Value, name_map: &ToolWireNameMap) -> ModelOutput {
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
                    "tool_use" => {
                        let raw_name = item["name"].as_str().unwrap_or_default();
                        blocks.push(ContentBlock::ToolUse {
                            id: item["id"].as_str().unwrap_or_default().to_string(),
                            name: name_map.decode(raw_name),
                            input: item["input"].clone(),
                        });
                    }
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

        ModelOutput {
            model_id: self.model.clone(),
            blocks,
            stop_reason,
            usage: TokenUsage {
                prompt_tokens: uncached_in + cache_create + cache_read,
                cached_tokens: cache_read,
                completion_tokens: resp["usage"]["output_tokens"].as_i64().unwrap_or(0),
            },
        }
    }

    async fn stream_messages(
        &self,
        payload: &ContextPayload,
        cb: StreamDeltaCallback,
    ) -> Result<ModelOutput> {
        let name_map = ToolWireNameMap::new(&payload.tools);
        let body = self.build_request_body(payload, true);
        let http_resp = self.send_response(&body).await?;

        if !response_is_event_stream(&http_resp) {
            let resp: Value = http_resp
                .json()
                .await
                .context("invalid JSON response from Anthropic provider")?;
            let out = self.parse_json_response(&resp, &name_map);
            emit_output_deltas(&out, &cb);
            return Ok(out);
        }

        enum AnthropicBlockAccum {
            Thinking {
                thinking: String,
                signature: String,
                has_signature: bool,
            },
            Text {
                text: String,
            },
            ToolUse {
                id: String,
                name: String,
                seed_input: Option<Value>,
                partial_json: String,
            },
        }

        let mut reader = SseFrameReader::from_response(http_resp);
        let mut blocks_by_idx: BTreeMap<usize, AnthropicBlockAccum> = BTreeMap::new();
        let mut uncached_in: i64 = 0;
        let mut cache_create: i64 = 0;
        let mut cache_read: i64 = 0;
        let mut output_tokens: i64 = 0;
        let mut stop_reason_raw: Option<String> = None;

        while let Some(ev) = reader.next_event().await? {
            let trimmed = ev.data.trim();
            if trimmed.is_empty() || trimmed == "[DONE]" {
                if trimmed == "[DONE]" {
                    break;
                }
                continue;
            }

            let data_json: Value = serde_json::from_str(&ev.data)
                .context("invalid JSON in Anthropic Messages SSE event")?;
            let event_type = ev
                .event
                .as_deref()
                .or_else(|| data_json["type"].as_str())
                .unwrap_or_default();

            match event_type {
                "ping" => {}
                "error" => {
                    bail!("Anthropic stream error: {}", ev.data);
                }
                "message_start" => {
                    let usage = &data_json["message"]["usage"];
                    if let Some(v) = usage["input_tokens"].as_i64() {
                        uncached_in = v;
                    }
                    if let Some(v) = usage["cache_creation_input_tokens"].as_i64() {
                        cache_create = v;
                    }
                    if let Some(v) = usage["cache_read_input_tokens"].as_i64() {
                        cache_read = v;
                    }
                    if let Some(v) = usage["output_tokens"].as_i64() {
                        output_tokens = v;
                    }
                }
                "content_block_start" => {
                    let idx = data_json["index"].as_u64().unwrap_or(0) as usize;
                    let cb_obj = &data_json["content_block"];
                    match cb_obj["type"].as_str().unwrap_or_default() {
                        "thinking" => {
                            let initial_thinking =
                                cb_obj["thinking"].as_str().unwrap_or_default().to_string();
                            if !initial_thinking.is_empty() {
                                cb(DeltaKind::Reasoning, &initial_thinking);
                            }
                            let (signature, has_signature) = match cb_obj["signature"].as_str() {
                                Some(s) if !s.is_empty() => (s.to_string(), true),
                                _ => (String::new(), false),
                            };
                            blocks_by_idx.insert(
                                idx,
                                AnthropicBlockAccum::Thinking {
                                    thinking: initial_thinking,
                                    signature,
                                    has_signature,
                                },
                            );
                        }
                        "text" => {
                            let initial_text =
                                cb_obj["text"].as_str().unwrap_or_default().to_string();
                            if !initial_text.is_empty() {
                                cb(DeltaKind::Text, &initial_text);
                            }
                            blocks_by_idx.insert(
                                idx,
                                AnthropicBlockAccum::Text { text: initial_text },
                            );
                        }
                        "tool_use" => {
                            let id = cb_obj["id"].as_str().unwrap_or_default().to_string();
                            let name = cb_obj["name"].as_str().unwrap_or_default().to_string();
                            if !name.is_empty() {
                                let decoded = name_map.decode(&name);
                                cb(DeltaKind::ToolCall, &decoded);
                            }
                            let seed_input = cb_obj
                                .get("input")
                                .filter(|v| v.as_object().is_some_and(|o| !o.is_empty()))
                                .cloned();
                            blocks_by_idx.insert(
                                idx,
                                AnthropicBlockAccum::ToolUse {
                                    id,
                                    name,
                                    seed_input,
                                    partial_json: String::new(),
                                },
                            );
                        }
                        _ => {}
                    }
                }
                "content_block_delta" => {
                    let idx = data_json["index"].as_u64().unwrap_or(0) as usize;
                    let delta = &data_json["delta"];
                    match delta["type"].as_str().unwrap_or_default() {
                        "thinking_delta" => {
                            if let Some(chunk) = delta["thinking"].as_str()
                                && !chunk.is_empty()
                            {
                                let entry = blocks_by_idx.entry(idx).or_insert_with(|| {
                                    AnthropicBlockAccum::Thinking {
                                        thinking: String::new(),
                                        signature: String::new(),
                                        has_signature: false,
                                    }
                                });
                                if let AnthropicBlockAccum::Thinking { thinking, .. } = entry {
                                    thinking.push_str(chunk);
                                    cb(DeltaKind::Reasoning, chunk);
                                }
                            }
                        }
                        "signature_delta" => {
                            if let Some(sig_part) = delta["signature"].as_str()
                                && !sig_part.is_empty()
                            {
                                let entry = blocks_by_idx.entry(idx).or_insert_with(|| {
                                    AnthropicBlockAccum::Thinking {
                                        thinking: String::new(),
                                        signature: String::new(),
                                        has_signature: false,
                                    }
                                });
                                if let AnthropicBlockAccum::Thinking {
                                    signature,
                                    has_signature,
                                    ..
                                } = entry
                                {
                                    signature.push_str(sig_part);
                                    *has_signature = true;
                                }
                            }
                        }
                        "text_delta" => {
                            if let Some(chunk) = delta["text"].as_str()
                                && !chunk.is_empty()
                            {
                                let entry = blocks_by_idx.entry(idx).or_insert_with(|| {
                                    AnthropicBlockAccum::Text {
                                        text: String::new(),
                                    }
                                });
                                if let AnthropicBlockAccum::Text { text } = entry {
                                    text.push_str(chunk);
                                    cb(DeltaKind::Text, chunk);
                                }
                            }
                        }
                        "input_json_delta" => {
                            if let Some(pj) = delta["partial_json"].as_str()
                                && !pj.is_empty()
                            {
                                let entry = blocks_by_idx.entry(idx).or_insert_with(|| {
                                    AnthropicBlockAccum::ToolUse {
                                        id: String::new(),
                                        name: String::new(),
                                        seed_input: None,
                                        partial_json: String::new(),
                                    }
                                });
                                if let AnthropicBlockAccum::ToolUse { partial_json, .. } = entry {
                                    partial_json.push_str(pj);
                                }
                            }
                        }
                        _ => {}
                    }
                }
                "content_block_stop" => {}
                "message_delta" => {
                    if let Some(sr) = data_json["delta"]["stop_reason"].as_str()
                        && !sr.is_empty()
                    {
                        stop_reason_raw = Some(sr.to_string());
                    }
                    let usage = &data_json["usage"];
                    if let Some(v) = usage["input_tokens"].as_i64() {
                        uncached_in = v;
                    }
                    if let Some(v) = usage["cache_creation_input_tokens"].as_i64() {
                        cache_create = v;
                    }
                    if let Some(v) = usage["cache_read_input_tokens"].as_i64() {
                        cache_read = v;
                    }
                    if let Some(v) = usage["output_tokens"].as_i64() {
                        output_tokens = v;
                    }
                }
                "message_stop" => {
                    break;
                }
                _ => {}
            }
        }

        let mut blocks = Vec::with_capacity(blocks_by_idx.len());
        for (_, accum) in blocks_by_idx {
            match accum {
                AnthropicBlockAccum::Thinking {
                    thinking,
                    signature,
                    has_signature,
                } => {
                    blocks.push(ContentBlock::Reasoning {
                        text: thinking,
                        signature: if has_signature { Some(signature) } else { None },
                    });
                }
                AnthropicBlockAccum::Text { text } => {
                    if !text.is_empty() {
                        blocks.push(ContentBlock::Text { text });
                    }
                }
                AnthropicBlockAccum::ToolUse {
                    id,
                    name,
                    seed_input,
                    partial_json,
                } => {
                    let input = if !partial_json.trim().is_empty() {
                        serde_json::from_str(&partial_json)
                            .unwrap_or_else(|_| json!({ "_raw": partial_json }))
                    } else if let Some(seed) = seed_input {
                        seed
                    } else {
                        json!({})
                    };
                    blocks.push(ContentBlock::ToolUse {
                        id,
                        name: name_map.decode(&name),
                        input,
                    });
                }
            }
        }

        let has_tools = blocks
            .iter()
            .any(|b| matches!(b, ContentBlock::ToolUse { .. }));
        let stop_reason = match stop_reason_raw.as_deref().unwrap_or("end_turn") {
            "tool_use" => StopReason::ToolUse,
            "max_tokens" => StopReason::MaxTokens,
            _ if has_tools => StopReason::ToolUse,
            _ => StopReason::EndTurn,
        };

        Ok(ModelOutput {
            model_id: self.model.clone(),
            blocks,
            stop_reason,
            usage: TokenUsage {
                prompt_tokens: uncached_in + cache_create + cache_read,
                cached_tokens: cache_read,
                completion_tokens: output_tokens,
            },
        })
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
        let name_map = ToolWireNameMap::new(&payload.tools);
        let body = self.build_request_body(payload, false);
        let http_resp = self.send_response(&body).await?;
        let resp: Value = http_resp
            .json()
            .await
            .context("invalid JSON response from Anthropic provider")?;
        Ok(self.parse_json_response(&resp, &name_map))
    }

    async fn complete_streaming(
        &self,
        payload: &ContextPayload,
        on_delta: Option<StreamDeltaCallback>,
    ) -> Result<ModelOutput> {
        let Some(cb) = on_delta else {
            return self.complete(payload).await;
        };
        self.stream_messages(payload, cb).await
    }
}
