use super::{
    SseFrameReader, ToolWireNameMap, emit_output_deltas, encode_wire_tool_name,
    response_is_event_stream,
};
use crate::{ModelProvider, StreamDeltaCallback};
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use feno_protocol::{
    ContentBlock, ContextPayload, DeltaKind, ModelOutput, ProviderProtocol, Role, StopReason,
    TokenUsage, canonicalize_json, canonicalize_tool_specs,
};
use reqwest::{Client, StatusCode};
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

    async fn try_send_response(
        &self,
        url: &str,
        body: &Value,
    ) -> Result<std::result::Result<reqwest::Response, (StatusCode, String)>> {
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
            return Ok(Err((status, err_body)));
        }
        Ok(Ok(resp))
    }

    async fn send_response(&self, url: &str, body: &Value) -> Result<reqwest::Response> {
        match self.try_send_response(url, body).await? {
            Ok(resp) => Ok(resp),
            Err((status, err_body)) => bail!("OpenAI HTTP error {status}: {err_body}"),
        }
    }

    async fn send_json(&self, url: String, body: &Value) -> Result<Value> {
        let resp = self.send_response(&url, body).await?;
        resp.json()
            .await
            .context("invalid JSON response from OpenAI provider")
    }

    fn parse_tool_arguments(raw_args: &str) -> Value {
        if raw_args.trim().is_empty() {
            json!({})
        } else {
            serde_json::from_str(raw_args).unwrap_or_else(|_| json!({ "_raw": raw_args }))
        }
    }

    pub(crate) fn build_chat_body(&self, payload: &ContextPayload, stream: bool) -> Result<Value> {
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
                                        "name": encode_wire_tool_name(name),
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
                        "name": encode_wire_tool_name(&t.name),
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
        if stream {
            body["stream"] = json!(true);
            body["stream_options"] = json!({ "include_usage": true });
        }

        Ok(body)
    }

    fn parse_chat_response(&self, resp: &Value, name_map: &ToolWireNameMap) -> ModelOutput {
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
                let parsed_args = Self::parse_tool_arguments(raw_args);
                let raw_name = call["function"]["name"].as_str().unwrap_or_default();
                blocks.push(ContentBlock::ToolUse {
                    id: call["id"].as_str().unwrap_or_default().to_string(),
                    name: name_map.decode(raw_name),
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

        ModelOutput {
            model_id: self.model.clone(),
            blocks,
            stop_reason,
            usage,
        }
    }

    async fn complete_chat(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        let name_map = ToolWireNameMap::new(&payload.tools);
        let body = self.build_chat_body(payload, false)?;
        let resp = self
            .send_json(format!("{}/chat/completions", self.base_url), &body)
            .await?;
        Ok(self.parse_chat_response(&resp, &name_map))
    }

    async fn complete_chat_streaming(
        &self,
        payload: &ContextPayload,
        cb: StreamDeltaCallback,
    ) -> Result<ModelOutput> {
        let name_map = ToolWireNameMap::new(&payload.tools);
        let body = self.build_chat_body(payload, true)?;
        let url = format!("{}/chat/completions", self.base_url);
        let http_resp = match self.try_send_response(&url, &body).await? {
            Ok(resp) => resp,
            Err((StatusCode::BAD_REQUEST, err_body)) if err_body.contains("stream_options") => {
                let mut retry_body = body;
                if let Some(obj) = retry_body.as_object_mut() {
                    obj.remove("stream_options");
                }
                self.send_response(&url, &retry_body).await?
            }
            Err((status, err_body)) => {
                bail!("OpenAI HTTP error {status}: {err_body}");
            }
        };

        if !response_is_event_stream(&http_resp) {
            let resp: Value = http_resp
                .json()
                .await
                .context("invalid JSON response from OpenAI provider")?;
            let out = self.parse_chat_response(&resp, &name_map);
            emit_output_deltas(&out, &cb);
            return Ok(out);
        }

        #[derive(Default)]
        struct ChatToolCallAccum {
            id: String,
            name: String,
            arguments: String,
            emitted_name: bool,
        }

        let mut reader = SseFrameReader::from_response(http_resp);
        let mut reasoning_buf = String::new();
        let mut text_buf = String::new();
        let mut tool_calls: BTreeMap<usize, ChatToolCallAccum> = BTreeMap::new();
        let mut finish_reason: Option<String> = None;
        let mut usage = TokenUsage::default();

        while let Some(ev) = reader.next_event().await? {
            let trimmed = ev.data.trim();
            if trimmed.is_empty() {
                continue;
            }
            if trimmed == "[DONE]" {
                break;
            }

            let chunk: Value = serde_json::from_str(&ev.data)
                .context("invalid JSON in OpenAI chat completions SSE chunk")?;

            if chunk["usage"].is_object() {
                if let Some(pt) = chunk["usage"]["prompt_tokens"].as_i64() {
                    usage.prompt_tokens = pt;
                }
                if let Some(ct) = chunk["usage"]["prompt_tokens_details"]["cached_tokens"].as_i64()
                {
                    usage.cached_tokens = ct;
                }
                if let Some(ot) = chunk["usage"]["completion_tokens"].as_i64() {
                    usage.completion_tokens = ot;
                }
            }

            if let Some(choice) = chunk["choices"].as_array().and_then(|arr| arr.first()) {
                if let Some(fr) = choice["finish_reason"].as_str()
                    && !fr.is_empty()
                {
                    finish_reason = Some(fr.to_string());
                }

                let delta = &choice["delta"];

                for reasoning_field in ["reasoning_content", "reasoning"] {
                    if let Some(r_delta) = delta[reasoning_field].as_str()
                        && !r_delta.is_empty()
                    {
                        reasoning_buf.push_str(r_delta);
                        cb(DeltaKind::Reasoning, r_delta);
                        break;
                    }
                }

                if let Some(c_delta) = delta["content"].as_str() {
                    if !c_delta.is_empty() {
                        text_buf.push_str(c_delta);
                        cb(DeltaKind::Text, c_delta);
                    }
                } else if let Some(parts) = delta["content"].as_array() {
                    for part in parts {
                        if let Some(c_delta) = part["text"].as_str()
                            && !c_delta.is_empty()
                        {
                            text_buf.push_str(c_delta);
                            cb(DeltaKind::Text, c_delta);
                        }
                    }
                }

                if let Some(tc_arr) = delta["tool_calls"].as_array() {
                    for tc in tc_arr {
                        let idx = tc["index"].as_u64().unwrap_or(0) as usize;
                        let entry = tool_calls.entry(idx).or_default();

                        if let Some(id) = tc["id"].as_str()
                            && !id.is_empty()
                        {
                            entry.id = id.to_string();
                        }

                        if let Some(func) = tc.get("function") {
                            if let Some(name_part) = func["name"].as_str()
                                && !name_part.is_empty()
                            {
                                entry.name.push_str(name_part);
                                if !entry.emitted_name {
                                    entry.emitted_name = true;
                                    let decoded = name_map.decode(&entry.name);
                                    cb(DeltaKind::ToolCall, &decoded);
                                }
                            }
                            if let Some(arg_part) = func["arguments"].as_str()
                                && !arg_part.is_empty()
                            {
                                entry.arguments.push_str(arg_part);
                            }
                        }
                    }
                }
            }
        }

        let mut blocks = Vec::new();
        if !reasoning_buf.is_empty() {
            blocks.push(ContentBlock::Reasoning {
                text: reasoning_buf,
                signature: None,
            });
        }
        if !text_buf.is_empty() {
            blocks.push(ContentBlock::Text { text: text_buf });
        }
        for (_, tc) in tool_calls {
            let parsed_args = Self::parse_tool_arguments(&tc.arguments);
            blocks.push(ContentBlock::ToolUse {
                id: tc.id,
                name: name_map.decode(&tc.name),
                input: parsed_args,
            });
        }

        let finish = finish_reason.as_deref().unwrap_or("stop");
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

        Ok(ModelOutput {
            model_id: self.model.clone(),
            blocks,
            stop_reason,
            usage,
        })
    }

    pub(crate) fn build_responses_body(
        &self,
        payload: &ContextPayload,
        stream: bool,
    ) -> Result<Value> {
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
                                    "name": encode_wire_tool_name(name),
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
                    "name": encode_wire_tool_name(&t.name),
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
        if stream {
            body["stream"] = json!(true);
        }

        Ok(body)
    }

    fn parse_responses_response(&self, resp: &Value, name_map: &ToolWireNameMap) -> ModelOutput {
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
                        let raw_name = item["name"].as_str().unwrap_or_default();
                        let raw_args = item["arguments"].as_str().unwrap_or("{}");
                        let parsed_args = Self::parse_tool_arguments(raw_args);
                        blocks.push(ContentBlock::ToolUse {
                            id: call_id,
                            name: name_map.decode(raw_name),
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

        ModelOutput {
            model_id: self.model.clone(),
            blocks,
            stop_reason,
            usage,
        }
    }

    async fn complete_responses(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        let name_map = ToolWireNameMap::new(&payload.tools);
        let body = self.build_responses_body(payload, false)?;
        let resp = self
            .send_json(format!("{}/responses", self.base_url), &body)
            .await?;
        Ok(self.parse_responses_response(&resp, &name_map))
    }

    async fn complete_responses_streaming(
        &self,
        payload: &ContextPayload,
        cb: StreamDeltaCallback,
    ) -> Result<ModelOutput> {
        let name_map = ToolWireNameMap::new(&payload.tools);
        let body = self.build_responses_body(payload, true)?;
        let url = format!("{}/responses", self.base_url);
        let http_resp = self.send_response(&url, &body).await?;

        if !response_is_event_stream(&http_resp) {
            let resp: Value = http_resp
                .json()
                .await
                .context("invalid JSON response from OpenAI provider")?;
            let out = self.parse_responses_response(&resp, &name_map);
            emit_output_deltas(&out, &cb);
            return Ok(out);
        }

        #[derive(Default)]
        struct ResponsesFuncCallAccum {
            item_id: String,
            call_id: String,
            name: String,
            arguments: String,
            emitted_name: bool,
        }

        let mut reader = SseFrameReader::from_response(http_resp);
        let mut reasoning_buf = String::new();
        let mut reasoning_signature: Option<String> = None;
        let mut text_buf = String::new();
        let mut func_calls: Vec<ResponsesFuncCallAccum> = Vec::new();
        let mut output_idx_to_fc: BTreeMap<usize, usize> = BTreeMap::new();
        let mut completed_response: Option<Value> = None;

        while let Some(ev) = reader.next_event().await? {
            let trimmed = ev.data.trim();
            if trimmed.is_empty() {
                continue;
            }
            if trimmed == "[DONE]" {
                break;
            }

            let data_json: Value = serde_json::from_str(&ev.data)
                .context("invalid JSON in OpenAI Responses SSE event")?;
            let event_type = ev
                .event
                .as_deref()
                .or_else(|| data_json["type"].as_str())
                .unwrap_or_default();

            match event_type {
                "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                    if let Some(delta) = data_json["delta"].as_str()
                        && !delta.is_empty()
                    {
                        reasoning_buf.push_str(delta);
                        cb(DeltaKind::Reasoning, delta);
                    }
                }
                "response.output_text.delta" => {
                    if let Some(delta) = data_json["delta"].as_str()
                        && !delta.is_empty()
                    {
                        text_buf.push_str(delta);
                        cb(DeltaKind::Text, delta);
                    }
                }
                "response.output_item.added" => {
                    let item = &data_json["item"];
                    match item["type"].as_str().unwrap_or_default() {
                        "function_call" => {
                            let item_id = item["id"].as_str().unwrap_or_default().to_string();
                            let call_id = item["call_id"]
                                .as_str()
                                .or_else(|| item["id"].as_str())
                                .unwrap_or_default()
                                .to_string();
                            let name = item["name"].as_str().unwrap_or_default().to_string();
                            let initial_args =
                                item["arguments"].as_str().unwrap_or_default().to_string();
                            let emitted_name = if !name.is_empty() {
                                let decoded = name_map.decode(&name);
                                cb(DeltaKind::ToolCall, &decoded);
                                true
                            } else {
                                false
                            };
                            let pos = func_calls.len();
                            func_calls.push(ResponsesFuncCallAccum {
                                item_id,
                                call_id,
                                name,
                                arguments: initial_args,
                                emitted_name,
                            });
                            if let Some(out_idx) = data_json["output_index"].as_u64() {
                                output_idx_to_fc.insert(out_idx as usize, pos);
                            }
                        }
                        "reasoning" => {
                            if let Some(enc) = item["encrypted_content"].as_str() {
                                reasoning_signature = Some(enc.to_string());
                            }
                        }
                        _ => {}
                    }
                }
                "response.function_call_arguments.delta" => {
                    if let Some(delta) = data_json["delta"].as_str()
                        && !delta.is_empty()
                    {
                        let target_pos = data_json["output_index"]
                            .as_u64()
                            .and_then(|idx| output_idx_to_fc.get(&(idx as usize)).copied())
                            .or_else(|| {
                                data_json["item_id"].as_str().and_then(|id| {
                                    func_calls
                                        .iter()
                                        .position(|fc| !fc.item_id.is_empty() && fc.item_id == id)
                                })
                            })
                            .or_else(|| {
                                data_json["call_id"].as_str().and_then(|cid| {
                                    func_calls
                                        .iter()
                                        .position(|fc| !fc.call_id.is_empty() && fc.call_id == cid)
                                })
                            })
                            .or_else(|| func_calls.len().checked_sub(1));

                        if let Some(pos) = target_pos {
                            func_calls[pos].arguments.push_str(delta);
                        } else {
                            let mut fc = ResponsesFuncCallAccum::default();
                            if let Some(id) = data_json["item_id"].as_str() {
                                fc.item_id = id.to_string();
                            }
                            if let Some(cid) = data_json["call_id"].as_str() {
                                fc.call_id = cid.to_string();
                            }
                            fc.arguments.push_str(delta);
                            let pos = func_calls.len();
                            func_calls.push(fc);
                            if let Some(out_idx) = data_json["output_index"].as_u64() {
                                output_idx_to_fc.insert(out_idx as usize, pos);
                            }
                        }
                    }
                }
                "response.function_call_arguments.done" => {
                    if let Some(full_args) = data_json["arguments"].as_str()
                        && !full_args.is_empty()
                    {
                        let target_pos = data_json["output_index"]
                            .as_u64()
                            .and_then(|idx| output_idx_to_fc.get(&(idx as usize)).copied())
                            .or_else(|| {
                                data_json["item_id"].as_str().and_then(|id| {
                                    func_calls
                                        .iter()
                                        .position(|fc| !fc.item_id.is_empty() && fc.item_id == id)
                                })
                            })
                            .or_else(|| func_calls.len().checked_sub(1));
                        if let Some(pos) = target_pos
                            && func_calls[pos].arguments.is_empty()
                        {
                            func_calls[pos].arguments = full_args.to_string();
                        }
                    }
                }
                "response.output_item.done" => {
                    let item = &data_json["item"];
                    match item["type"].as_str().unwrap_or_default() {
                        "function_call" => {
                            let target_pos = data_json["output_index"]
                                .as_u64()
                                .and_then(|idx| output_idx_to_fc.get(&(idx as usize)).copied())
                                .or_else(|| {
                                    item["id"].as_str().and_then(|id| {
                                        func_calls.iter().position(|fc| {
                                            !fc.item_id.is_empty() && fc.item_id == id
                                        })
                                    })
                                });
                            if let Some(pos) = target_pos {
                                let fc = &mut func_calls[pos];
                                if fc.call_id.is_empty()
                                    && let Some(cid) =
                                        item["call_id"].as_str().or_else(|| item["id"].as_str())
                                {
                                    fc.call_id = cid.to_string();
                                }
                                if fc.name.is_empty()
                                    && let Some(name) = item["name"].as_str()
                                    && !name.is_empty()
                                {
                                    fc.name = name.to_string();
                                }
                                if !fc.emitted_name && !fc.name.is_empty() {
                                    fc.emitted_name = true;
                                    let decoded = name_map.decode(&fc.name);
                                    cb(DeltaKind::ToolCall, &decoded);
                                }
                                if fc.arguments.is_empty()
                                    && let Some(args) = item["arguments"].as_str()
                                {
                                    fc.arguments = args.to_string();
                                }
                            }
                        }
                        "reasoning" => {
                            if let Some(enc) = item["encrypted_content"].as_str() {
                                reasoning_signature = Some(enc.to_string());
                            }
                        }
                        _ => {}
                    }
                }
                "response.completed" | "response.done" | "response.incomplete" => {
                    let resp_val = if data_json["response"].is_object() {
                        data_json["response"].clone()
                    } else {
                        data_json
                    };
                    completed_response = Some(resp_val);
                }
                "error" | "response.failed" => {
                    bail!("OpenAI Responses stream error: {}", ev.data);
                }
                _ => {}
            }
        }

        let assemble_streamed_blocks = |reasoning: String,
                                        sig: Option<String>,
                                        text: String,
                                        calls: Vec<ResponsesFuncCallAccum>|
         -> Vec<ContentBlock> {
            let mut blocks = Vec::new();
            if !reasoning.is_empty() || sig.is_some() {
                blocks.push(ContentBlock::Reasoning {
                    text: reasoning,
                    signature: sig,
                });
            }
            if !text.is_empty() {
                blocks.push(ContentBlock::Text { text });
            }
            for fc in calls {
                let id = if !fc.call_id.is_empty() {
                    fc.call_id
                } else {
                    fc.item_id
                };
                blocks.push(ContentBlock::ToolUse {
                    id,
                    name: name_map.decode(&fc.name),
                    input: Self::parse_tool_arguments(&fc.arguments),
                });
            }
            blocks
        };

        if let Some(resp_val) = completed_response {
            let mut out = self.parse_responses_response(&resp_val, &name_map);
            if out.blocks.is_empty() {
                out.blocks = assemble_streamed_blocks(
                    reasoning_buf,
                    reasoning_signature,
                    text_buf,
                    func_calls,
                );
                let has_tools = out
                    .blocks
                    .iter()
                    .any(|b| matches!(b, ContentBlock::ToolUse { .. }));
                if has_tools {
                    out.stop_reason = StopReason::ToolUse;
                }
            } else {
                // Backfill streamed reasoning/text/arguments if omitted in final `response.output`.
                if !reasoning_buf.is_empty() {
                    let mut filled = false;
                    for b in &mut out.blocks {
                        if let ContentBlock::Reasoning { text, signature } = b {
                            if text.is_empty() {
                                *text = reasoning_buf.clone();
                            }
                            if signature.is_none() && reasoning_signature.is_some() {
                                *signature = reasoning_signature.clone();
                            }
                            filled = true;
                            break;
                        }
                    }
                    if !filled {
                        out.blocks.insert(
                            0,
                            ContentBlock::Reasoning {
                                text: reasoning_buf,
                                signature: reasoning_signature,
                            },
                        );
                    }
                }
                if !text_buf.is_empty()
                    && !out
                        .blocks
                        .iter()
                        .any(|b| matches!(b, ContentBlock::Text { .. }))
                {
                    let insert_pos = out
                        .blocks
                        .iter()
                        .position(|b| matches!(b, ContentBlock::ToolUse { .. }))
                        .unwrap_or(out.blocks.len());
                    out.blocks
                        .insert(insert_pos, ContentBlock::Text { text: text_buf });
                }
                for b in &mut out.blocks {
                    if let ContentBlock::ToolUse { id, input, .. } = b
                        && input.as_object().is_some_and(|o| o.is_empty())
                        && let Some(fc) = func_calls.iter().find(|fc| {
                            (!fc.call_id.is_empty() && fc.call_id == *id)
                                || (!fc.item_id.is_empty() && fc.item_id == *id)
                        })
                        && !fc.arguments.trim().is_empty()
                    {
                        *input = Self::parse_tool_arguments(&fc.arguments);
                    }
                }
            }
            Ok(out)
        } else {
            let blocks = assemble_streamed_blocks(
                reasoning_buf,
                reasoning_signature,
                text_buf,
                func_calls,
            );
            let has_tools = blocks
                .iter()
                .any(|b| matches!(b, ContentBlock::ToolUse { .. }));
            let stop_reason = if has_tools {
                StopReason::ToolUse
            } else {
                StopReason::EndTurn
            };
            Ok(ModelOutput {
                model_id: self.model.clone(),
                blocks,
                stop_reason,
                usage: TokenUsage::default(),
            })
        }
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
            ProviderProtocol::AnthropicMessages | ProviderProtocol::Acp => {
                bail!("OpenAiProvider cannot execute {:?} protocol", self.protocol)
            }
        }
    }

    async fn complete_streaming(
        &self,
        payload: &ContextPayload,
        on_delta: Option<StreamDeltaCallback>,
    ) -> Result<ModelOutput> {
        let Some(cb) = on_delta else {
            return self.complete(payload).await;
        };
        match self.protocol {
            ProviderProtocol::OpenaiChat => self.complete_chat_streaming(payload, cb).await,
            ProviderProtocol::OpenaiResponses => {
                self.complete_responses_streaming(payload, cb).await
            }
            ProviderProtocol::AnthropicMessages | ProviderProtocol::Acp => {
                bail!("OpenAiProvider cannot execute {:?} protocol", self.protocol)
            }
        }
    }
}
