pub mod acp;
pub mod anthropic;
pub mod discovery;
pub mod openai;

pub use crate::ModelProvider;
pub use acp::{AcpProvider, probe_acp_provider};
pub use anthropic::AnthropicProvider;
pub use discovery::ModelDiscoveryCache;
pub use openai::{
    OpenAiChatProvider, OpenAiCompatibleProvider, OpenAiProvider, OpenAiResponsesProvider,
};

use crate::StreamDeltaCallback;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use feno_protocol::{
    ContentBlock, ContextPayload, DeltaKind, FenoConfig, ModelOutput, ProviderProtocol, ToolSpec,
    canonicalize_tool_specs,
};
use reqwest::Client;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};
use tokio::sync::Semaphore;

/// Validates that a provider wire tool name strictly satisfies OpenAI & Anthropic's
/// `^[a-zA-Z0-9_-]{1,64}$` constraint.
pub fn is_valid_wire_tool_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Deterministically encodes a canonical `feno` tool name (e.g. `fs.read_range`,
/// `mcp.linear.get_issue`) into a provider-safe `^[a-zA-Z0-9_-]{1,64}$` wire tool name.
///
/// - Every `.` is replaced with `"__"`, and any byte outside `[a-zA-Z0-9_-]` is sanitized to `'_'`
///   (an empty input returns `"_tool"`).
/// - Names `<= 64` bytes are returned directly.
/// - Names `> 64` bytes are deterministically shortened to `format!("{}_{}", &encoded[..55], hash8)`
///   (64 ASCII chars total), where `hash8` is the first 8 lowercase hex chars of `SHA-256(canonical)`.
pub fn encode_wire_tool_name(canonical: &str) -> String {
    if canonical.is_empty() {
        return "_tool".to_string();
    }
    let mut encoded = String::with_capacity(canonical.len() + 4);
    for b in canonical.bytes() {
        if b == b'.' {
            encoded.push_str("__");
        } else if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
            encoded.push(b as char);
        } else {
            encoded.push('_');
        }
    }
    if encoded.len() <= 64 {
        return encoded;
    }
    let digest_hex = hex::encode(Sha256::digest(canonical.as_bytes()));
    let hash8 = &digest_hex[..8];
    format!("{}_{}", &encoded[..55], hash8)
}

/// Lossless lookup table mapping encoded `^[a-zA-Z0-9_-]{1,64}$` wire tool names back to their
/// exact canonical `ToolSpec.name` values (including `>64`-char SHA-256-shortened names and
/// remote MCP tools whose original names already contained `__`).
#[derive(Debug, Clone, Default)]
pub struct ToolWireNameMap {
    wire_to_canonical: BTreeMap<String, String>,
}

impl ToolWireNameMap {
    pub fn new(tools: &[ToolSpec]) -> Self {
        let mut wire_to_canonical = BTreeMap::new();
        for spec in tools {
            wire_to_canonical.insert(encode_wire_tool_name(&spec.name), spec.name.clone());
        }
        Self { wire_to_canonical }
    }

    pub fn decode(&self, wire_or_canonical: &str) -> String {
        if let Some(canonical) = self.wire_to_canonical.get(wire_or_canonical) {
            return canonical.clone();
        }
        if wire_or_canonical.contains('.') {
            return wire_or_canonical.to_string();
        }
        wire_or_canonical.replace("__", ".")
    }
}

/// Single framed Server-Sent Event (`event:` + joined `data:` lines).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SseEvent {
    pub event: Option<String>,
    pub data: String,
}

/// Incremental byte-stream SSE line/frame parser supporting arbitrary UTF-8 multi-byte splits,
/// `\r\n` / `\n` / `\r` chunk boundaries, `: comment` keep-alives, `event: <name>`, and
/// multi-line `data: ...` payloads.
pub(crate) struct SseFrameReader<S> {
    stream: S,
    buf: Vec<u8>,
    eof: bool,
    first_line: bool,
    pending_event: Option<String>,
    pending_data: Vec<String>,
}

impl<S> SseFrameReader<S> {
    pub(crate) fn new(stream: S) -> Self {
        Self {
            stream,
            buf: Vec::with_capacity(4096),
            eof: false,
            first_line: true,
            pending_event: None,
            pending_data: Vec::new(),
        }
    }

    fn pop_line(&mut self) -> Option<Vec<u8>> {
        for i in 0..self.buf.len() {
            match self.buf[i] {
                b'\n' => {
                    let line_end = if i > 0 && self.buf[i - 1] == b'\r' {
                        i - 1
                    } else {
                        i
                    };
                    let line = self.buf[..line_end].to_vec();
                    self.buf.drain(..=i);
                    return Some(line);
                }
                b'\r' => {
                    if i + 1 < self.buf.len() {
                        let drain_end = if self.buf[i + 1] == b'\n' { i + 1 } else { i };
                        let line = self.buf[..i].to_vec();
                        self.buf.drain(..=drain_end);
                        return Some(line);
                    } else if self.eof {
                        let line = self.buf[..i].to_vec();
                        self.buf.drain(..=i);
                        return Some(line);
                    } else {
                        // Wait for next chunk in case `\n` immediately follows `\r`.
                        return None;
                    }
                }
                _ => {}
            }
        }
        if self.eof && !self.buf.is_empty() {
            return Some(std::mem::take(&mut self.buf));
        }
        None
    }

    fn process_line(&mut self, raw_line: &[u8]) -> Option<SseEvent> {
        let decoded = String::from_utf8_lossy(raw_line);
        let line: &str = if self.first_line {
            self.first_line = false;
            decoded.strip_prefix('\u{feff}').unwrap_or(&decoded)
        } else {
            &decoded
        };

        if line.is_empty() {
            if self.pending_data.is_empty() {
                self.pending_event = None;
                return None;
            }
            let data = self.pending_data.join("\n");
            self.pending_data.clear();
            let event = self.pending_event.take();
            return Some(SseEvent { event, data });
        }

        if line.starts_with(':') {
            return None;
        }

        let (field, val) = match line.split_once(':') {
            Some((f, rest)) => (f, rest.strip_prefix(' ').unwrap_or(rest)),
            None => (line, ""),
        };

        match field {
            "event" => {
                self.pending_event = Some(val.to_string());
            }
            "data" => {
                self.pending_data.push(val.to_string());
            }
            _ => {}
        }
        None
    }
}

impl SseFrameReader<futures_util::stream::BoxStream<'static, reqwest::Result<Bytes>>> {
    pub(crate) fn from_response(resp: reqwest::Response) -> Self {
        Self::new(resp.bytes_stream().boxed())
    }
}

impl<S, E> SseFrameReader<S>
where
    S: Stream<Item = std::result::Result<Bytes, E>> + Unpin,
    E: std::error::Error + Send + Sync + 'static,
{
    pub(crate) async fn next_event(&mut self) -> Result<Option<SseEvent>> {
        loop {
            if let Some(line_bytes) = self.pop_line() {
                if let Some(ev) = self.process_line(&line_bytes) {
                    return Ok(Some(ev));
                }
                continue;
            }
            if self.eof {
                if !self.pending_data.is_empty() {
                    let data = self.pending_data.join("\n");
                    self.pending_data.clear();
                    let event = self.pending_event.take();
                    return Ok(Some(SseEvent { event, data }));
                }
                return Ok(None);
            }
            match self.stream.next().await {
                Some(Ok(chunk)) => {
                    if !chunk.is_empty() {
                        self.buf.extend_from_slice(&chunk);
                    }
                }
                Some(Err(err)) => {
                    return Err(anyhow::Error::new(err).context("SSE byte stream read error"));
                }
                None => {
                    self.eof = true;
                }
            }
        }
    }
}

pub(crate) fn response_is_event_stream(resp: &reqwest::Response) -> bool {
    resp.headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"))
}

pub(crate) fn emit_output_deltas(out: &ModelOutput, cb: &StreamDeltaCallback) {
    for block in &out.blocks {
        match block {
            ContentBlock::Reasoning { text, .. } if !text.is_empty() => {
                cb(DeltaKind::Reasoning, text);
            }
            ContentBlock::Text { text } if !text.is_empty() => {
                cb(DeltaKind::Text, text);
            }
            ContentBlock::ToolUse { name, .. } => {
                cb(DeltaKind::ToolCall, name);
            }
            _ => {}
        }
    }
}

/// Wraps a `ModelProvider` in a shared per-provider `tokio::sync::Semaphore` (`max_concurrency`)
/// so local vLLM/Ollama/llama.cpp GPUs and rate-limited cloud APIs are never overloaded.
pub struct SemaphoreProvider {
    inner: Arc<dyn ModelProvider>,
    semaphore: Arc<Semaphore>,
}

impl SemaphoreProvider {
    pub fn new(inner: Arc<dyn ModelProvider>, semaphore: Arc<Semaphore>) -> Self {
        Self { inner, semaphore }
    }

    pub fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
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

    fn as_acp_provider(&self) -> Option<&crate::providers::acp::AcpProvider> {
        self.inner.as_acp_provider()
    }

    async fn acquire_concurrency_permit(&self) -> Result<Option<tokio::sync::OwnedSemaphorePermit>> {
        let permit = Arc::clone(&self.semaphore)
            .acquire_owned()
            .await
            .context("provider concurrency semaphore closed")?;
        Ok(Some(permit))
    }

    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        let _permit = self
            .semaphore
            .acquire()
            .await
            .context("provider concurrency semaphore closed")?;
        self.inner.complete(payload).await
    }

    async fn complete_streaming(
        &self,
        payload: &ContextPayload,
        on_delta: Option<StreamDeltaCallback>,
    ) -> Result<ModelOutput> {
        let _permit = self
            .semaphore
            .acquire()
            .await
            .context("provider concurrency semaphore closed")?;
        self.inner.complete_streaming(payload, on_delta).await
    }
}

/// Deterministic SHA-256 hex digest over canonicalized sorted tool schemas, system instructions,
/// and the repository structural map.
pub fn compute_static_prefix_sha(
    system_instructions: &str,
    repomap_text: &str,
    tools: &[ToolSpec],
) -> String {
    let sorted_tools = canonicalize_tool_specs(tools.iter().cloned());
    let tools_json = serde_json::to_vec(&sorted_tools).unwrap_or_default();

    let mut hasher = Sha256::new();
    hasher.update(&tools_json);
    hasher.update(b"\0");
    hasher.update(system_instructions.as_bytes());
    hasher.update(b"\0");
    hasher.update(repomap_text.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn format_prompt_cache_key(agent_id: &str, static_prefix_sha: &str) -> String {
    format!("feno:{agent_id}:{static_prefix_sha}")
}

/// Builds a map from `[models.<profile>]` name -> `Arc<dyn ModelProvider>`, ensuring all model
/// profiles referencing the same `[providers.<name>]` share a single `Arc<tokio::sync::Semaphore>`.
pub fn build_provider_registry(
    cfg: &FenoConfig,
    client: Client,
) -> Result<HashMap<String, Arc<dyn ModelProvider>>> {
    build_provider_registry_with_secrets(cfg, client, &std::collections::BTreeMap::new())
}

/// Same as `build_provider_registry`, resolving each provider's `api_key_env` from `secrets`
/// (`secrets.env`) first before falling back to process environment variables.
pub fn build_provider_registry_with_secrets(
    cfg: &FenoConfig,
    client: Client,
    secrets: &std::collections::BTreeMap<String, String>,
) -> Result<HashMap<String, Arc<dyn ModelProvider>>> {
    let mut provider_semaphores: HashMap<String, Arc<Semaphore>> =
        HashMap::with_capacity(cfg.providers.len());
    for (prov_name, prov_cfg) in &cfg.providers {
        if prov_cfg.max_concurrency == 0 {
            bail!("provider '{prov_name}' max_concurrency must be >= 1");
        }
        provider_semaphores.insert(
            prov_name.clone(),
            Arc::new(Semaphore::new(prov_cfg.max_concurrency)),
        );
    }

    let mut registry: HashMap<String, Arc<dyn ModelProvider>> =
        HashMap::with_capacity(cfg.models.len());

    for (profile_name, model_cfg) in &cfg.models {
        let prov_cfg = cfg.providers.get(&model_cfg.provider).with_context(|| {
            format!(
                "model profile '{profile_name}' references unknown provider '{}'",
                model_cfg.provider
            )
        })?;
        let sem = provider_semaphores
            .get(&model_cfg.provider)
            .expect("semaphore initialized for every provider")
            .clone();

        let api_key = crate::mcp_host::secrets::resolve_value(secrets, &prov_cfg.api_key_env);

        let inner: Arc<dyn ModelProvider> = match prov_cfg.protocol {
            ProviderProtocol::OpenaiChat => Arc::new(OpenAiProvider::new_chat(
                client.clone(),
                &prov_cfg.base_url,
                api_key,
                &model_cfg.model,
                model_cfg.max_context_tokens,
                prov_cfg.extra_headers.clone(),
            )),
            ProviderProtocol::OpenaiResponses => Arc::new(OpenAiProvider::new_responses(
                client.clone(),
                &prov_cfg.base_url,
                api_key,
                &model_cfg.model,
                model_cfg.max_context_tokens,
                prov_cfg.extra_headers.clone(),
            )),
            ProviderProtocol::AnthropicMessages => Arc::new(AnthropicProvider::new(
                client.clone(),
                &prov_cfg.base_url,
                api_key.unwrap_or_default(),
                &model_cfg.model,
                model_cfg.max_context_tokens,
                prov_cfg.enable_explicit_cache_breakpoints,
                prov_cfg.extra_headers.clone(),
            )),
            ProviderProtocol::Acp => {
                let acp_cfg = prov_cfg.acp.clone().ok_or_else(|| {
                    anyhow::anyhow!(
                        "provider '{}' uses protocol = 'acp' but is missing [providers.{}.acp]",
                        model_cfg.provider,
                        model_cfg.provider
                    )
                })?;
                Arc::new(AcpProvider::new(
                    acp_cfg,
                    &prov_cfg.base_url,
                    api_key,
                    secrets.clone(),
                    prov_cfg.extra_headers.clone(),
                    &model_cfg.model,
                    model_cfg.max_context_tokens,
                    client.clone(),
                ))
            }
        };

        registry.insert(
            profile_name.clone(),
            Arc::new(SemaphoreProvider::new(inner, sem)),
        );
    }

    Ok(registry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use feno_protocol::{
        CanonicalTurn, ContentBlock, DaemonConfig, ModelProfileConfig, ProviderConfig, Role,
        StopReason,
    };
    use serde_json::{Value, json};
    use std::{
        collections::BTreeMap,
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };
    use wiremock::{
        Mock, MockServer, Request, Respond, ResponseTemplate,
        matchers::{header, method, path},
    };

    fn sample_tools_unsorted() -> Vec<ToolSpec> {
        vec![
            ToolSpec {
                name: "shell.exec".into(),
                description: "Run shell".into(),
                json_schema: json!({"required": ["cmd"], "properties": {"cmd": {"type": "string"}}, "type": "object"}),
            },
            ToolSpec {
                name: "fs.read_range".into(),
                description: "Read file".into(),
                json_schema: json!({"type": "object", "properties": {"path": {"type": "string"}}}),
            },
        ]
    }

    #[test]
    fn static_prefix_sha_is_invariant_to_tool_and_schema_key_order() {
        let tools_a = sample_tools_unsorted();
        let tools_b = vec![
            ToolSpec {
                name: "fs.read_range".into(),
                description: "Read file".into(),
                json_schema: json!({"properties": {"path": {"type": "string"}}, "type": "object"}),
            },
            ToolSpec {
                name: "shell.exec".into(),
                description: "Run shell".into(),
                json_schema: json!({"type": "object", "properties": {"cmd": {"type": "string"}}, "required": ["cmd"]}),
            },
        ];

        let sha_a = compute_static_prefix_sha("sys", "repomap", &tools_a);
        let sha_b = compute_static_prefix_sha("sys", "repomap", &tools_b);
        assert_eq!(sha_a, sha_b);
        assert_eq!(
            format_prompt_cache_key("core-maintainer", &sha_a),
            format!("feno:core-maintainer:{sha_a}")
        );
    }

    #[tokio::test]
    async fn anthropic_provider_emits_three_cache_breakpoints_and_coalesces_consecutive_user_turns()
    {
        let server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .and(header("x-api-key", "sk-ant-test"))
            .and(header("anthropic-version", "2023-06-01"))
            .and(header("x-custom-feno", "sprite"))
            .respond_with(|req: &Request| {
                let body: Value = serde_json::from_slice(&req.body).unwrap();

                // 1. Tools sorted alphabetically and wire-encoded (`^[a-zA-Z0-9_-]{1,64}$`); ONLY final tool carries cache_control
                let tools = body["tools"].as_array().unwrap();
                assert_eq!(tools.len(), 2);
                assert_eq!(tools[0]["name"], "fs__read_range");
                assert!(tools[0].get("cache_control").is_none());
                assert_eq!(tools[1]["name"], "shell__exec");
                assert_eq!(tools[1]["cache_control"], json!({"type": "ephemeral"}));

                // 2 & 3. Both system blocks (Block A & Block B) carry cache_control
                let system = body["system"].as_array().unwrap();
                assert_eq!(system.len(), 2);
                assert_eq!(system[0]["cache_control"], json!({"type": "ephemeral"}));
                assert!(system[0]["text"].as_str().unwrap().contains("# Repository Map"));
                assert_eq!(system[1]["cache_control"], json!({"type": "ephemeral"}));
                assert!(system[1]["text"].as_str().unwrap().contains("# Active Goal & Notes"));

                // Consecutive User turns ([COMPACTION (User)] + [User]) MUST coalesce into ONE user message!
                let messages = body["messages"].as_array().unwrap();
                assert_eq!(messages.len(), 3);
                assert_eq!(messages[0]["role"], "user");
                assert_eq!(messages[0]["content"].as_array().unwrap().len(), 2);
                assert_eq!(
                    messages[0]["content"][0]["text"],
                    "## Prior Execution Checkpoint Summary\n- Did step 1"
                );
                assert_eq!(messages[0]["content"][1]["text"], "Now check src/store.rs");
                assert_eq!(messages[1]["role"], "assistant");
                assert_eq!(messages[1]["content"][0]["name"], "fs__read_range");
                assert_eq!(messages[2]["role"], "user");
                assert_eq!(messages[2]["content"][0]["type"], "tool_result");
                assert_eq!(messages[2]["content"][1]["type"], "text");

                ResponseTemplate::new(200).set_body_json(json!({
                    "id": "msg_123",
                    "type": "message",
                    "role": "assistant",
                    "content": [
                        {
                            "type": "thinking",
                            "thinking": "Inspecting lines 1..20",
                            "signature": "sig_abc"
                        },
                        {
                            "type": "tool_use",
                            "id": "toolu_01",
                            "name": "fs__read_range",
                            "input": {"path": "src/store.rs"}
                        }
                    ],
                    "stop_reason": "tool_use",
                    "usage": {
                        "input_tokens": 50,
                        "cache_creation_input_tokens": 100,
                        "cache_read_input_tokens": 1200,
                        "output_tokens": 45
                    }
                }))
            })
            .mount(&server)
            .await;

        let mut extra = BTreeMap::new();
        extra.insert("x-custom-feno".into(), "sprite".into());

        let provider = AnthropicProvider::new(
            Client::new(),
            format!("{}/v1", server.uri()),
            "sk-ant-test",
            "claude-sonnet-4-5",
            200_000,
            true,
            extra,
        );

        let payload = ContextPayload {
            system_instructions: "You are a careful maintainer.".into(),
            repo_map: "src/store.rs:\n  1: pub struct StateStore".into(),
            active_goal_and_notes: "Audit WAL compaction".into(),
            tools: sample_tools_unsorted(),
            turns: vec![
                CanonicalTurn::user_text("## Prior Execution Checkpoint Summary\n- Did step 1"),
                CanonicalTurn::user_text("Now check src/store.rs"),
                CanonicalTurn {
                    role: Role::Assistant,
                    blocks: vec![ContentBlock::ToolUse {
                        id: "toolu_prev".into(),
                        name: "fs.read_range".into(),
                        input: json!({"path": "README.md"}),
                    }],
                },
                CanonicalTurn {
                    role: Role::User,
                    blocks: vec![
                        ContentBlock::Text {
                            text: "[USER STEERING (cli)]: Keep it brief".into(),
                        },
                        ContentBlock::ToolResult {
                            tool_use_id: "toolu_prev".into(),
                            content: "# feno".into(),
                            is_error: false,
                        },
                    ],
                },
            ],
            max_output_tokens: 4096,
            temperature: 0.0,
            prompt_cache_key: None,
        };

        let out = provider.complete(&payload).await.unwrap();
        assert_eq!(out.stop_reason, StopReason::ToolUse);
        assert_eq!(out.usage.prompt_tokens, 1350);
        assert_eq!(out.usage.cached_tokens, 1200);
        assert_eq!(out.usage.completion_tokens, 45);
        assert_eq!(out.blocks.len(), 2);
        assert!(matches!(
            &out.blocks[0],
            ContentBlock::Reasoning { signature: Some(sig), .. } if sig == "sig_abc"
        ));
        assert!(matches!(
            &out.blocks[1],
            ContentBlock::ToolUse { id, name, .. } if id == "toolu_01" && name == "fs.read_range"
        ));
    }

    #[tokio::test]
    async fn openai_chat_and_responses_protocols_serialize_tools_and_cache_key() {
        let server = MockServer::start().await;

        // 1. Mock /v1/chat/completions (local vLLM with no Authorization header + prompt_cache_key)
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(header("x-vllm-tenant", "homelab"))
            .respond_with(|req: &Request| {
                assert!(
                    !req.headers.contains_key("authorization"),
                    "local endpoint without api_key must omit Authorization header"
                );
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                assert_eq!(body["prompt_cache_key"], "feno:agent1:deadbeef");
                assert_eq!(body["tools"][0]["function"]["name"], "fs__read_range");
                assert_eq!(body["tools"][1]["function"]["name"], "shell__exec");
                assert_eq!(
                    body["messages"][2]["tool_calls"][0]["function"]["name"],
                    "shell__exec"
                );

                ResponseTemplate::new(200).set_body_json(json!({
                    "choices": [{
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "reasoning_content": "Need directory listing",
                            "content": null,
                            "tool_calls": [{
                                "id": "call_chat_1",
                                "type": "function",
                                "function": {
                                    "name": "shell__exec",
                                    "arguments": "{\"cmd\":\"cargo test\"}"
                                }
                            }]
                        }
                    }],
                    "usage": {
                        "prompt_tokens": 400,
                        "prompt_tokens_details": { "cached_tokens": 320 },
                        "completion_tokens": 30
                    }
                }))
            })
            .mount(&server)
            .await;

        // 2. Mock /v1/responses (OpenAI Responses API)
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .and(header("authorization", "Bearer sk-oai-test"))
            .respond_with(|req: &Request| {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                assert_eq!(body["prompt_cache_key"], "feno:agent1:deadbeef");
                assert!(body["instructions"].as_str().unwrap().contains("# Repository Map"));
                assert_eq!(body["tools"][0]["name"], "fs__read_range");
                let input = body["input"].as_array().unwrap();
                assert_eq!(input[0]["type"], "message");
                assert_eq!(input[1]["type"], "function_call");
                assert_eq!(input[1]["name"], "shell__exec");
                assert_eq!(input[2]["type"], "function_call_output");

                ResponseTemplate::new(200).set_body_json(json!({
                    "id": "resp_01",
                    "status": "completed",
                    "output": [
                        {
                            "type": "reasoning",
                            "summary": [{"type": "summary_text", "text": "Verified output"}]
                        },
                        {
                            "type": "function_call",
                            "call_id": "call_resp_2",
                            "name": "fs__read_range",
                            "arguments": "{\"path\":\"Cargo.toml\"}"
                        }
                    ],
                    "usage": {
                        "input_tokens": 500,
                        "input_tokens_details": { "cached_tokens": 450 },
                        "output_tokens": 25
                    }
                }))
            })
            .mount(&server)
            .await;

        let mut extra = BTreeMap::new();
        extra.insert("x-vllm-tenant".into(), "homelab".into());

        let chat_provider = OpenAiProvider::new_chat(
            Client::new(),
            format!("{}/v1", server.uri()),
            None,
            "Qwen3-30B-A3B",
            32_768,
            extra,
        );

        let payload = ContextPayload {
            system_instructions: "System".into(),
            repo_map: "Cargo.toml".into(),
            active_goal_and_notes: "Goal".into(),
            tools: sample_tools_unsorted(),
            turns: vec![
                CanonicalTurn::user_text("Run tests"),
                CanonicalTurn {
                    role: Role::Assistant,
                    blocks: vec![ContentBlock::ToolUse {
                        id: "c0".into(),
                        name: "shell.exec".into(),
                        input: json!({"cmd": "ls"}),
                    }],
                },
                CanonicalTurn {
                    role: Role::User,
                    blocks: vec![ContentBlock::ToolResult {
                        tool_use_id: "c0".into(),
                        content: "Cargo.toml".into(),
                        is_error: false,
                    }],
                },
            ],
            max_output_tokens: 1024,
            temperature: 0.0,
            prompt_cache_key: Some("feno:agent1:deadbeef".into()),
        };

        let chat_out = chat_provider.complete(&payload).await.unwrap();
        assert_eq!(chat_out.stop_reason, StopReason::ToolUse);
        assert_eq!(chat_out.usage.cached_tokens, 320);
        assert_eq!(chat_out.blocks.len(), 2);
        assert!(matches!(
            &chat_out.blocks[1],
            ContentBlock::ToolUse { id, name, .. } if id == "call_chat_1" && name == "shell.exec"
        ));

        let resp_provider = OpenAiProvider::new_responses(
            Client::new(),
            format!("{}/v1", server.uri()),
            Some("sk-oai-test".into()),
            "gpt-5-codex",
            200_000,
            BTreeMap::new(),
        );
        let resp_out = resp_provider.complete(&payload).await.unwrap();
        assert_eq!(resp_out.stop_reason, StopReason::ToolUse);
        assert_eq!(resp_out.usage.prompt_tokens, 500);
        assert_eq!(resp_out.usage.cached_tokens, 450);
        assert!(matches!(
            &resp_out.blocks[1],
            ContentBlock::ToolUse { id, name, .. } if id == "call_resp_2" && name == "fs.read_range"
        ));
    }

    struct ConcurrencyProbeResponder {
        in_flight: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
    }

    impl Respond for ConcurrencyProbeResponder {
        fn respond(&self, _request: &Request) -> ResponseTemplate {
            let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(cur, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(35));
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{
                    "finish_reason": "stop",
                    "message": { "role": "assistant", "content": "ok" }
                }],
                "usage": { "prompt_tokens": 10, "completion_tokens": 2 }
            }))
        }
    }

    #[tokio::test]
    async fn semaphore_provider_shares_concurrency_cap_across_profiles_on_same_provider() {
        let server = MockServer::start().await;
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));

        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ConcurrencyProbeResponder {
                in_flight: in_flight.clone(),
                peak: peak.clone(),
            })
            .mount(&server)
            .await;

        let mut providers = BTreeMap::new();
        providers.insert(
            "local_vllm".into(),
            ProviderConfig {
                protocol: ProviderProtocol::OpenaiChat,
                base_url: format!("{}/v1", server.uri()),
                api_key_env: String::new(),
                max_concurrency: 2,
                extra_headers: BTreeMap::new(),
                enable_explicit_cache_breakpoints: false,
                acp: None,
            },
        );

        let mut models = BTreeMap::new();
        models.insert(
            "gate_profile".into(),
            ModelProfileConfig {
                provider: "local_vllm".into(),
                model: "Qwen3-30B-A3B".into(),
                max_context_tokens: 32_768,
                max_output_tokens: 128,
                temperature: 0.0,
                compaction_trigger_ratio: 0.75,
            },
        );
        models.insert(
            "worker_profile".into(),
            ModelProfileConfig {
                provider: "local_vllm".into(),
                model: "Qwen3-30B-A3B".into(),
                max_context_tokens: 32_768,
                max_output_tokens: 4096,
                temperature: 0.0,
                compaction_trigger_ratio: 0.75,
            },
        );

        let cfg = FenoConfig {
            daemon: DaemonConfig {
                state_db: "/tmp/opencode/unused.db".into(),
                mirror_dir: "/tmp/opencode/mirrors".into(),
                worktree_dir: "/tmp/opencode/worktrees".into(),
                socket_dir: "/tmp/opencode/feno".into(),
                control_unix_socket: "/tmp/opencode/feno/control.sock".into(),
                control_tcp_bind: None,
                control_bearer_token_env: None,
                webhook_secret_env: None,
                public_webhook_base_url: None,
                routines_dir: None,
            },
            providers,
            models,
            mcp_plugins: BTreeMap::new(),
            chat: Default::default(),
            agents: Vec::new(),
        };

        let registry = build_provider_registry(&cfg, Client::new()).unwrap();
        let gate = registry.get("gate_profile").unwrap().clone();
        let worker = registry.get("worker_profile").unwrap().clone();

        let payload = Arc::new(ContextPayload {
            system_instructions: "sys".into(),
            repo_map: String::new(),
            active_goal_and_notes: String::new(),
            tools: Vec::new(),
            turns: vec![CanonicalTurn::user_text("ping")],
            max_output_tokens: 32,
            temperature: 0.0,
            prompt_cache_key: None,
        });

        let mut tasks = Vec::new();
        for idx in 0..6 {
            let prov = if idx % 2 == 0 {
                gate.clone()
            } else {
                worker.clone()
            };
            let p = payload.clone();
            tasks.push(tokio::spawn(async move {
                prov.complete(&p).await.unwrap();
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }

        let observed_peak = peak.load(Ordering::SeqCst);
        assert!(
            observed_peak <= 2,
            "shared provider semaphore capped at 2, but peak concurrency reached {observed_peak}"
        );
    }

    #[tokio::test]
    async fn sse_frame_reader_handles_utf8_and_crlf_chunk_splits_comments_and_multiline_data() {
        let raw = concat!(
            ": keep-alive comment\r\n",
            "event: custom_ev\r\n",
            "data: line1 🦀\r\n",
            "data: line2 — ok\r\n",
            "\r\n",
            ": another comment\n",
            "data: {\"delta\":\" \"}\n\n",
            "data: [DONE]\r\n\r\n"
        )
        .as_bytes();

        // Split deliberately inside 4-byte UTF-8 emoji `🦀` and right between `\r` and `\n`.
        let mut chunks: Vec<std::result::Result<Bytes, std::io::Error>> = Vec::new();
        let mut idx = 0;
        for step in [3, 7, 19, 1, 1, 2, 11, 1, 5, 13, 1, 1, 100] {
            if idx >= raw.len() {
                break;
            }
            let end = (idx + step).min(raw.len());
            chunks.push(Ok(Bytes::copy_from_slice(&raw[idx..end])));
            idx = end;
        }
        if idx < raw.len() {
            chunks.push(Ok(Bytes::copy_from_slice(&raw[idx..])));
        }

        let stream = futures_util::stream::iter(chunks);
        let mut reader = SseFrameReader::new(stream);

        let ev1 = reader.next_event().await.unwrap().unwrap();
        assert_eq!(ev1.event.as_deref(), Some("custom_ev"));
        assert_eq!(ev1.data, "line1 🦀\nline2 — ok");

        let ev2 = reader.next_event().await.unwrap().unwrap();
        assert_eq!(ev2.event, None);
        assert_eq!(ev2.data, "{\"delta\":\" \"}");

        let ev3 = reader.next_event().await.unwrap().unwrap();
        assert_eq!(ev3.event, None);
        assert_eq!(ev3.data, "[DONE]");

        assert!(reader.next_event().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn openai_chat_streaming_emits_incremental_deltas_and_reassembles_fragmented_tool_calls()
    {
        let server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(|req: &Request| {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                assert_eq!(body["stream"], json!(true));
                assert_eq!(body["stream_options"], json!({"include_usage": true}));

                let sse = concat!(
                    ": router ping\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"reasoning_content\":\"Checking \"}}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"workspace...\"}}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Running \"}}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"tests now.\"}}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_stream_1\",\"type\":\"function\",\"function\":{\"name\":\"shell__exec\",\"arguments\":\"{\\\"cmd\\\":\"}}]}}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"cargo \"}}]}}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"test\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
                    "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":640,\"prompt_tokens_details\":{\"cached_tokens\":512},\"completion_tokens\":48}}\n\n",
                    "data: [DONE]\n\n"
                );
                ResponseTemplate::new(200)
                    .set_body_raw(sse.as_bytes().to_vec(), "text/event-stream; charset=utf-8")
            })
            .mount(&server)
            .await;

        let provider = OpenAiProvider::new_chat(
            Client::new(),
            format!("{}/v1", server.uri()),
            Some("sk-test".into()),
            "Qwen3-Coder",
            32_768,
            BTreeMap::new(),
        );

        let payload = ContextPayload {
            system_instructions: "sys".into(),
            repo_map: "src/lib.rs".into(),
            active_goal_and_notes: "goal".into(),
            tools: sample_tools_unsorted(),
            turns: vec![CanonicalTurn::user_text("Run cargo test")],
            max_output_tokens: 1024,
            temperature: 0.0,
            prompt_cache_key: None,
        };

        let deltas: Arc<std::sync::Mutex<Vec<(DeltaKind, String)>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let deltas_cb = deltas.clone();
        let cb: crate::StreamDeltaCallback = Arc::new(move |kind, chunk| {
            deltas_cb.lock().unwrap().push((kind, chunk.to_string()));
        });

        let out = provider
            .complete_streaming(&payload, Some(cb))
            .await
            .unwrap();

        let recorded = deltas.lock().unwrap().clone();
        assert_eq!(
            recorded,
            vec![
                (DeltaKind::Reasoning, "Checking ".into()),
                (DeltaKind::Reasoning, "workspace...".into()),
                (DeltaKind::Text, "Running ".into()),
                (DeltaKind::Text, "tests now.".into()),
                (DeltaKind::ToolCall, "shell.exec".into()),
            ]
        );

        assert_eq!(out.stop_reason, StopReason::ToolUse);
        assert_eq!(out.usage.prompt_tokens, 640);
        assert_eq!(out.usage.cached_tokens, 512);
        assert_eq!(out.usage.completion_tokens, 48);
        assert_eq!(
            out.blocks,
            vec![
                ContentBlock::Reasoning {
                    text: "Checking workspace...".into(),
                    signature: None,
                },
                ContentBlock::Text {
                    text: "Running tests now.".into(),
                },
                ContentBlock::ToolUse {
                    id: "call_stream_1".into(),
                    name: "shell.exec".into(),
                    input: json!({"cmd": "cargo test"}),
                },
            ]
        );
    }

    #[tokio::test]
    async fn openai_responses_streaming_handles_text_function_call_deltas_and_completed_usage() {
        let server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .respond_with(|req: &Request| {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                assert_eq!(body["stream"], json!(true));

                let sse = concat!(
                    "event: response.reasoning_summary_text.delta\r\n",
                    "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"Plan: \"}\r\n\r\n",
                    "event: response.reasoning_summary_text.delta\r\n",
                    "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"inspect Cargo.toml\"}\r\n\r\n",
                    "event: response.output_text.delta\r\n",
                    "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Reading \"}\r\n\r\n",
                    "event: response.output_text.delta\r\n",
                    "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Cargo.toml\"}\r\n\r\n",
                    "event: response.output_item.added\r\n",
                    "data: {\"type\":\"response.output_item.added\",\"output_index\":2,\"item\":{\"id\":\"fc_01\",\"type\":\"function_call\",\"call_id\":\"call_resp_stream_1\",\"name\":\"fs__read_range\",\"arguments\":\"\"}}\r\n\r\n",
                    "event: response.function_call_arguments.delta\r\n",
                    "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_01\",\"output_index\":2,\"delta\":\"{\\\"path\\\":\"}\r\n\r\n",
                    "event: response.function_call_arguments.delta\r\n",
                    "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_01\",\"output_index\":2,\"delta\":\"\\\"Cargo.toml\\\"}\"}\r\n\r\n",
                    "event: response.completed\r\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_stream_1\",\"status\":\"completed\",\"output\":[{\"type\":\"reasoning\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"Plan: inspect Cargo.toml\"}],\"encrypted_content\":\"enc_sig_99\"},{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"Reading Cargo.toml\"}]},{\"type\":\"function_call\",\"id\":\"fc_01\",\"call_id\":\"call_resp_stream_1\",\"name\":\"fs__read_range\",\"arguments\":\"{\\\"path\\\":\\\"Cargo.toml\\\"}\"}],\"usage\":{\"input_tokens\":900,\"input_tokens_details\":{\"cached_tokens\":768},\"output_tokens\":55}}}\r\n\r\n"
                );
                ResponseTemplate::new(200)
                    .set_body_raw(sse.as_bytes().to_vec(), "text/event-stream")
            })
            .mount(&server)
            .await;

        let provider = OpenAiProvider::new_responses(
            Client::new(),
            format!("{}/v1", server.uri()),
            Some("sk-oai-test".into()),
            "gpt-5-codex",
            200_000,
            BTreeMap::new(),
        );

        let payload = ContextPayload {
            system_instructions: "sys".into(),
            repo_map: "Cargo.toml".into(),
            active_goal_and_notes: "goal".into(),
            tools: sample_tools_unsorted(),
            turns: vec![CanonicalTurn::user_text("Read Cargo.toml")],
            max_output_tokens: 1024,
            temperature: 0.0,
            prompt_cache_key: Some("feno:agent1:abc".into()),
        };

        let deltas: Arc<std::sync::Mutex<Vec<(DeltaKind, String)>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let deltas_cb = deltas.clone();
        let cb: crate::StreamDeltaCallback = Arc::new(move |kind, chunk| {
            deltas_cb.lock().unwrap().push((kind, chunk.to_string()));
        });

        let out = provider
            .complete_streaming(&payload, Some(cb))
            .await
            .unwrap();

        let recorded = deltas.lock().unwrap().clone();
        assert_eq!(
            recorded,
            vec![
                (DeltaKind::Reasoning, "Plan: ".into()),
                (DeltaKind::Reasoning, "inspect Cargo.toml".into()),
                (DeltaKind::Text, "Reading ".into()),
                (DeltaKind::Text, "Cargo.toml".into()),
                (DeltaKind::ToolCall, "fs.read_range".into()),
            ]
        );

        assert_eq!(out.stop_reason, StopReason::ToolUse);
        assert_eq!(out.usage.prompt_tokens, 900);
        assert_eq!(out.usage.cached_tokens, 768);
        assert_eq!(out.usage.completion_tokens, 55);
        assert_eq!(
            out.blocks,
            vec![
                ContentBlock::Reasoning {
                    text: "Plan: inspect Cargo.toml".into(),
                    signature: Some("enc_sig_99".into()),
                },
                ContentBlock::Text {
                    text: "Reading Cargo.toml".into(),
                },
                ContentBlock::ToolUse {
                    id: "call_resp_stream_1".into(),
                    name: "fs.read_range".into(),
                    input: json!({"path": "Cargo.toml"}),
                },
            ]
        );
    }

    #[tokio::test]
    async fn anthropic_streaming_handles_thinking_signature_text_tool_json_and_json_fallback() {
        let server = MockServer::start().await;

        // 1. Real `text/event-stream` SSE endpoint
        Mock::given(method("POST"))
            .and(path("/sse/v1/messages"))
            .and(header("x-api-key", "sk-ant-stream"))
            .respond_with(|req: &Request| {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                assert_eq!(body["stream"], json!(true));
                // Verify all 3 cache breakpoints and consecutive user turn coalescing remain intact
                let tools = body["tools"].as_array().unwrap();
                assert!(tools[0].get("cache_control").is_none());
                assert_eq!(tools[1]["cache_control"], json!({"type": "ephemeral"}));
                let system = body["system"].as_array().unwrap();
                assert_eq!(system[0]["cache_control"], json!({"type": "ephemeral"}));
                assert_eq!(system[1]["cache_control"], json!({"type": "ephemeral"}));
                let messages = body["messages"].as_array().unwrap();
                assert_eq!(messages.len(), 1);
                assert_eq!(messages[0]["content"].as_array().unwrap().len(), 2);

                let sse = concat!(
                    "event: message_start\n",
                    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_s1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":40,\"cache_creation_input_tokens\":160,\"cache_read_input_tokens\":1800,\"output_tokens\":1}}}\n\n",
                    "event: ping\n",
                    "data: {\"type\":\"ping\"}\n\n",
                    "event: content_block_start\n",
                    "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
                    "event: content_block_delta\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Analyzing \"}}\n\n",
                    "event: content_block_delta\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"store.rs\"}}\n\n",
                    "event: content_block_delta\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig_part1_\"}}\n\n",
                    "event: content_block_delta\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"part2\"}}\n\n",
                    "event: content_block_stop\n",
                    "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                    "event: content_block_start\n",
                    "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                    "event: content_block_delta\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"Let me \"}}\n\n",
                    "event: content_block_delta\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"open it.\"}}\n\n",
                    "event: content_block_stop\n",
                    "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
                    "event: content_block_start\n",
                    "data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_s1\",\"name\":\"fs__read_range\",\"input\":{}}}\n\n",
                    "event: content_block_delta\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\": \"}}\n\n",
                    "event: content_block_delta\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\\\"src/store.rs\\\"}\"}}\n\n",
                    "event: content_block_stop\n",
                    "data: {\"type\":\"content_block_stop\",\"index\":2}\n\n",
                    "event: content_block_start\n",
                    "data: {\"type\":\"content_block_start\",\"index\":3,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_s2\",\"name\":\"shell__exec\",\"input\":{}}}\n\n",
                    "event: content_block_stop\n",
                    "data: {\"type\":\"content_block_stop\",\"index\":3}\n\n",
                    "event: message_delta\n",
                    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":77}}\n\n",
                    "event: message_stop\n",
                    "data: {\"type\":\"message_stop\"}\n\n"
                );
                ResponseTemplate::new(200)
                    .set_body_raw(sse.as_bytes().to_vec(), "text/event-stream")
            })
            .mount(&server)
            .await;

        // 2. Non-streaming `application/json` mock stub even when `"stream": true` is sent
        Mock::given(method("POST"))
            .and(path("/json-fallback/v1/messages"))
            .respond_with(|req: &Request| {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                assert_eq!(body["stream"], json!(true));

                ResponseTemplate::new(200).set_body_json(json!({
                    "id": "msg_fb",
                    "type": "message",
                    "role": "assistant",
                    "content": [
                        {
                            "type": "thinking",
                            "thinking": "Fallback thinking",
                            "signature": "sig_fb"
                        },
                        {
                            "type": "text",
                            "text": "Fallback answer"
                        },
                        {
                            "type": "tool_use",
                            "id": "toolu_fb",
                            "name": "fs.read_range",
                            "input": {"path": "README.md"}
                        }
                    ],
                    "stop_reason": "tool_use",
                    "usage": {
                        "input_tokens": 10,
                        "cache_creation_input_tokens": 20,
                        "cache_read_input_tokens": 300,
                        "output_tokens": 15
                    }
                }))
            })
            .mount(&server)
            .await;

        let payload = ContextPayload {
            system_instructions: "Maintainer".into(),
            repo_map: "src/store.rs".into(),
            active_goal_and_notes: "Audit".into(),
            tools: sample_tools_unsorted(),
            turns: vec![
                CanonicalTurn::user_text("Compaction summary"),
                CanonicalTurn::user_text("Inspect store.rs"),
            ],
            max_output_tokens: 4096,
            temperature: 0.0,
            prompt_cache_key: None,
        };

        let sse_provider = SemaphoreProvider::new(
            Arc::new(AnthropicProvider::new(
                Client::new(),
                format!("{}/sse/v1", server.uri()),
                "sk-ant-stream",
                "claude-sonnet-4-5",
                200_000,
                true,
                BTreeMap::new(),
            )),
            Arc::new(Semaphore::new(1)),
        );

        let deltas: Arc<std::sync::Mutex<Vec<(DeltaKind, String)>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let deltas_cb = deltas.clone();
        let cb: crate::StreamDeltaCallback = Arc::new(move |kind, chunk| {
            deltas_cb.lock().unwrap().push((kind, chunk.to_string()));
        });

        let out = sse_provider
            .complete_streaming(&payload, Some(cb))
            .await
            .unwrap();
        assert_eq!(sse_provider.available_permits(), 1);

        assert_eq!(
            deltas.lock().unwrap().clone(),
            vec![
                (DeltaKind::Reasoning, "Analyzing ".into()),
                (DeltaKind::Reasoning, "store.rs".into()),
                (DeltaKind::Text, "Let me ".into()),
                (DeltaKind::Text, "open it.".into()),
                (DeltaKind::ToolCall, "fs.read_range".into()),
                (DeltaKind::ToolCall, "shell.exec".into()),
            ]
        );

        assert_eq!(out.stop_reason, StopReason::ToolUse);
        assert_eq!(out.usage.prompt_tokens, 2000);
        assert_eq!(out.usage.cached_tokens, 1800);
        assert_eq!(out.usage.completion_tokens, 77);
        assert_eq!(
            out.blocks,
            vec![
                ContentBlock::Reasoning {
                    text: "Analyzing store.rs".into(),
                    signature: Some("sig_part1_part2".into()),
                },
                ContentBlock::Text {
                    text: "Let me open it.".into(),
                },
                ContentBlock::ToolUse {
                    id: "toolu_s1".into(),
                    name: "fs.read_range".into(),
                    input: json!({"path": "src/store.rs"}),
                },
                ContentBlock::ToolUse {
                    id: "toolu_s2".into(),
                    name: "shell.exec".into(),
                    input: json!({}),
                },
            ]
        );

        // Verify fallback when mock returns `application/json`
        let fb_provider = AnthropicProvider::new(
            Client::new(),
            format!("{}/json-fallback/v1", server.uri()),
            "sk-ant-stream",
            "claude-sonnet-4-5",
            200_000,
            true,
            BTreeMap::new(),
        );
        let fb_deltas: Arc<std::sync::Mutex<Vec<(DeltaKind, String)>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let fb_deltas_cb = fb_deltas.clone();
        let fb_cb: crate::StreamDeltaCallback = Arc::new(move |kind, chunk| {
            fb_deltas_cb.lock().unwrap().push((kind, chunk.to_string()));
        });

        let fb_out = fb_provider
            .complete_streaming(&payload, Some(fb_cb))
            .await
            .unwrap();
        assert_eq!(
            fb_deltas.lock().unwrap().clone(),
            vec![
                (DeltaKind::Reasoning, "Fallback thinking".into()),
                (DeltaKind::Text, "Fallback answer".into()),
                (DeltaKind::ToolCall, "fs.read_range".into()),
            ]
        );
        assert_eq!(fb_out.usage.prompt_tokens, 330);
        assert_eq!(fb_out.usage.cached_tokens, 300);
        assert_eq!(fb_out.usage.completion_tokens, 15);
    }

    #[tokio::test]
    async fn wire_name_and_cache_stability_test() {
        let canonical_standard = "mcp.linear.get_issue";
        let canonical_double_underscore = "mcp.linear.get__team_issues";
        let canonical_long =
            "mcp.enterprise_jira.transition_workflow_issue_with_custom_fields_and_audit_log";

        let wire_standard = encode_wire_tool_name(canonical_standard);
        let wire_double_underscore = encode_wire_tool_name(canonical_double_underscore);
        let wire_long = encode_wire_tool_name(canonical_long);

        assert_eq!(wire_standard, "mcp__linear__get_issue");
        assert!(is_valid_wire_tool_name(&wire_standard));

        assert_eq!(wire_double_underscore, "mcp__linear__get__team_issues");
        assert!(is_valid_wire_tool_name(&wire_double_underscore));

        assert_eq!(wire_long.len(), 64);
        assert!(is_valid_wire_tool_name(&wire_long));
        assert!(wire_long.starts_with(
            "mcp__enterprise_jira__transition_workflow_issue_with_cu_"
        ));

        // Edge cases on validator, encoder, and fallback decoder
        assert_eq!(encode_wire_tool_name(""), "_tool");
        assert!(is_valid_wire_tool_name(&encode_wire_tool_name("")));
        assert!(is_valid_wire_tool_name(&encode_wire_tool_name(
            "mcp.weird/server:v1.run tool!"
        )));
        assert!(!is_valid_wire_tool_name(""));
        assert!(!is_valid_wire_tool_name("mcp.linear.get_issue"));
        assert!(!is_valid_wire_tool_name(&"a".repeat(65)));
        assert!(!is_valid_wire_tool_name("bad/name"));

        let base_tools = vec![
            ToolSpec {
                name: canonical_long.into(),
                description: "Transition Jira workflow with custom fields".into(),
                json_schema: json!({
                    "required": ["issue_key", "transition_id"],
                    "type": "object",
                    "properties": {
                        "transition_id": {"type": "string"},
                        "issue_key": {"type": "string"},
                        "audit": {"properties": {"actor": {"type": "string"}, "reason": {"type": "string"}}, "type": "object"}
                    }
                }),
            },
            ToolSpec {
                name: "fs.read_range".into(),
                description: "Read lines from file".into(),
                json_schema: json!({
                    "properties": {"end": {"type": "integer"}, "path": {"type": "string"}, "start": {"type": "integer"}},
                    "required": ["path"],
                    "type": "object"
                }),
            },
            ToolSpec {
                name: canonical_double_underscore.into(),
                description: "Get Linear team issues (remote __ tool)".into(),
                json_schema: json!({
                    "type": "object",
                    "properties": {"team_key": {"type": "string"}},
                    "required": ["team_key"]
                }),
            },
            ToolSpec {
                name: canonical_standard.into(),
                description: "Get a Linear issue by identifier".into(),
                json_schema: json!({
                    "properties": {"id": {"type": "string"}},
                    "type": "object",
                    "required": ["id"]
                }),
            },
            ToolSpec {
                name: "git.remote.push_branch".into(),
                description: "Push branch to remote".into(),
                json_schema: json!({
                    "required": ["branch"],
                    "properties": {"branch": {"type": "string"}},
                    "type": "object"
                }),
            },
        ];

        let map = ToolWireNameMap::new(&base_tools);
        assert_eq!(map.decode(&wire_standard), canonical_standard);
        assert_eq!(
            map.decode(&wire_double_underscore),
            canonical_double_underscore
        );
        assert_eq!(map.decode(&wire_long), canonical_long);
        assert_eq!(map.decode("fs.read_range"), "fs.read_range");
        assert_eq!(map.decode("unknown__fallback"), "unknown.fallback");

        // 1 & 2. Full HTTP round-trip (non-streaming + streaming + historical ToolUse turns)
        // across OpenAI Chat, OpenAI Responses, and Anthropic Messages.
        let server = MockServer::start().await;
        let expected_long_wire = wire_long.clone();
        let expected_du_wire = wire_double_underscore.clone();

        // OpenAI Chat (`/chat/completions`) non-streaming & streaming endpoints
        {
            let lw = expected_long_wire.clone();
            let dw = expected_du_wire.clone();
            Mock::given(method("POST"))
                .and(path("/chat-json/v1/chat/completions"))
                .respond_with(move |req: &Request| {
                    let body: Value = serde_json::from_slice(&req.body).unwrap();
                    let tools = body["tools"].as_array().unwrap();
                    let wire_names: Vec<&str> = tools
                        .iter()
                        .map(|t| t["function"]["name"].as_str().unwrap())
                        .collect();
                    for wn in &wire_names {
                        assert!(is_valid_wire_tool_name(wn), "invalid wire tool name: {wn}");
                    }
                    assert!(wire_names.contains(&"mcp__linear__get_issue"));
                    assert!(wire_names.contains(&dw.as_str()));
                    assert!(wire_names.contains(&lw.as_str()));

                    // Multi-turn history assistant tool_calls MUST also use encoded wire names!
                    let hist_calls = body["messages"][2]["tool_calls"].as_array().unwrap();
                    assert_eq!(hist_calls[0]["function"]["name"], "mcp__linear__get_issue");
                    assert_eq!(hist_calls[1]["function"]["name"], lw);
                    assert_eq!(hist_calls[2]["function"]["name"], dw);

                    ResponseTemplate::new(200).set_body_json(json!({
                        "choices": [{
                            "finish_reason": "tool_calls",
                            "message": {
                                "role": "assistant",
                                "content": null,
                                "tool_calls": [
                                    {
                                        "id": "c1",
                                        "type": "function",
                                        "function": { "name": "mcp__linear__get_issue", "arguments": "{\"id\":\"LIN-42\"}" }
                                    },
                                    {
                                        "id": "c2",
                                        "type": "function",
                                        "function": { "name": lw, "arguments": "{\"issue_key\":\"JIRA-9\",\"transition_id\":\"31\"}" }
                                    },
                                    {
                                        "id": "c3",
                                        "type": "function",
                                        "function": { "name": dw, "arguments": "{\"team_key\":\"ENG\"}" }
                                    }
                                ]
                            }
                        }],
                        "usage": { "prompt_tokens": 100, "completion_tokens": 20 }
                    }))
                })
                .mount(&server)
                .await;
        }
        {
            let lw = expected_long_wire.clone();
            let dw = expected_du_wire.clone();
            Mock::given(method("POST"))
                .and(path("/chat-sse/v1/chat/completions"))
                .respond_with(move |req: &Request| {
                    let body: Value = serde_json::from_slice(&req.body).unwrap();
                    assert_eq!(body["stream"], json!(true));
                    let hist_calls = body["messages"][2]["tool_calls"].as_array().unwrap();
                    assert_eq!(hist_calls[0]["function"]["name"], "mcp__linear__get_issue");
                    assert_eq!(hist_calls[1]["function"]["name"], lw);
                    assert_eq!(hist_calls[2]["function"]["name"], dw);

                    let sse = format!(
                        concat!(
                            "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"tool_calls\":[{{\"index\":0,\"id\":\"cs1\",\"type\":\"function\",\"function\":{{\"name\":\"mcp__linear__get_issue\",\"arguments\":\"{{\\\"id\\\":\\\"LIN-42\\\"}}\"}}}}]}}}}]}}\n\n",
                            "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"tool_calls\":[{{\"index\":1,\"id\":\"cs2\",\"type\":\"function\",\"function\":{{\"name\":\"{lw}\",\"arguments\":\"{{\\\"issue_key\\\":\\\"JIRA-9\\\",\\\"transition_id\\\":\\\"31\\\"}}\"}}}}]}}}}]}}\n\n",
                            "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"tool_calls\":[{{\"index\":2,\"id\":\"cs3\",\"type\":\"function\",\"function\":{{\"name\":\"{dw}\",\"arguments\":\"{{\\\"team_key\\\":\\\"ENG\\\"}}\"}}}}]}},\"finish_reason\":\"tool_calls\"}}]}}\n\n",
                            "data: [DONE]\n\n"
                        ),
                        lw = lw,
                        dw = dw
                    );
                    ResponseTemplate::new(200)
                        .set_body_raw(sse.into_bytes(), "text/event-stream")
                })
                .mount(&server)
                .await;
        }

        // OpenAI Responses (`/responses`) non-streaming & streaming endpoints
        {
            let lw = expected_long_wire.clone();
            let dw = expected_du_wire.clone();
            Mock::given(method("POST"))
                .and(path("/resp-json/v1/responses"))
                .respond_with(move |req: &Request| {
                    let body: Value = serde_json::from_slice(&req.body).unwrap();
                    let tools = body["tools"].as_array().unwrap();
                    let wire_names: Vec<&str> =
                        tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
                    for wn in &wire_names {
                        assert!(is_valid_wire_tool_name(wn), "invalid wire tool name: {wn}");
                    }
                    assert!(wire_names.contains(&"mcp__linear__get_issue"));
                    assert!(wire_names.contains(&dw.as_str()));
                    assert!(wire_names.contains(&lw.as_str()));

                    let input = body["input"].as_array().unwrap();
                    assert_eq!(input[1]["type"], "function_call");
                    assert_eq!(input[1]["name"], "mcp__linear__get_issue");
                    assert_eq!(input[2]["name"], lw);
                    assert_eq!(input[3]["name"], dw);

                    ResponseTemplate::new(200).set_body_json(json!({
                        "id": "resp_w1",
                        "status": "completed",
                        "output": [
                            { "type": "function_call", "call_id": "r1", "name": "mcp__linear__get_issue", "arguments": "{\"id\":\"LIN-42\"}" },
                            { "type": "function_call", "call_id": "r2", "name": lw, "arguments": "{\"issue_key\":\"JIRA-9\",\"transition_id\":\"31\"}" },
                            { "type": "function_call", "call_id": "r3", "name": dw, "arguments": "{\"team_key\":\"ENG\"}" }
                        ],
                        "usage": { "input_tokens": 120, "output_tokens": 30 }
                    }))
                })
                .mount(&server)
                .await;
        }
        {
            let lw = expected_long_wire.clone();
            let dw = expected_du_wire.clone();
            Mock::given(method("POST"))
                .and(path("/resp-sse/v1/responses"))
                .respond_with(move |req: &Request| {
                    let body: Value = serde_json::from_slice(&req.body).unwrap();
                    assert_eq!(body["stream"], json!(true));
                    let input = body["input"].as_array().unwrap();
                    assert_eq!(input[1]["name"], "mcp__linear__get_issue");
                    assert_eq!(input[2]["name"], lw);
                    assert_eq!(input[3]["name"], dw);

                    let sse = format!(
                        concat!(
                            "event: response.output_item.added\n",
                            "data: {{\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{{\"id\":\"i1\",\"type\":\"function_call\",\"call_id\":\"rs1\",\"name\":\"mcp__linear__get_issue\",\"arguments\":\"{{\\\"id\\\":\\\"LIN-42\\\"}}\"}}}}\n\n",
                            "event: response.output_item.added\n",
                            "data: {{\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{{\"id\":\"i2\",\"type\":\"function_call\",\"call_id\":\"rs2\",\"name\":\"{lw}\",\"arguments\":\"{{\\\"issue_key\\\":\\\"JIRA-9\\\",\\\"transition_id\\\":\\\"31\\\"}}\"}}}}\n\n",
                            "event: response.output_item.added\n",
                            "data: {{\"type\":\"response.output_item.added\",\"output_index\":2,\"item\":{{\"id\":\"i3\",\"type\":\"function_call\",\"call_id\":\"rs3\",\"name\":\"{dw}\",\"arguments\":\"{{\\\"team_key\\\":\\\"ENG\\\"}}\"}}}}\n\n",
                            "event: response.completed\n",
                            "data: {{\"type\":\"response.completed\",\"response\":{{\"id\":\"resp_s\",\"status\":\"completed\",\"output\":[{{\"type\":\"function_call\",\"id\":\"i1\",\"call_id\":\"rs1\",\"name\":\"mcp__linear__get_issue\",\"arguments\":\"{{\\\"id\\\":\\\"LIN-42\\\"}}\"}},{{\"type\":\"function_call\",\"id\":\"i2\",\"call_id\":\"rs2\",\"name\":\"{lw}\",\"arguments\":\"{{\\\"issue_key\\\":\\\"JIRA-9\\\",\\\"transition_id\\\":\\\"31\\\"}}\"}},{{\"type\":\"function_call\",\"id\":\"i3\",\"call_id\":\"rs3\",\"name\":\"{dw}\",\"arguments\":\"{{\\\"team_key\\\":\\\"ENG\\\"}}\"}}],\"usage\":{{\"input_tokens\":120,\"output_tokens\":30}}}}}}\n\n"
                        ),
                        lw = lw,
                        dw = dw
                    );
                    ResponseTemplate::new(200)
                        .set_body_raw(sse.into_bytes(), "text/event-stream")
                })
                .mount(&server)
                .await;
        }

        // Anthropic Messages (`/messages`) non-streaming & streaming endpoints
        {
            let lw = expected_long_wire.clone();
            let dw = expected_du_wire.clone();
            Mock::given(method("POST"))
                .and(path("/ant-json/v1/messages"))
                .respond_with(move |req: &Request| {
                    let body: Value = serde_json::from_slice(&req.body).unwrap();
                    let tools = body["tools"].as_array().unwrap();
                    let wire_names: Vec<&str> =
                        tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
                    for wn in &wire_names {
                        assert!(is_valid_wire_tool_name(wn), "invalid wire tool name: {wn}");
                    }
                    assert!(wire_names.contains(&"mcp__linear__get_issue"));
                    assert!(wire_names.contains(&dw.as_str()));
                    assert!(wire_names.contains(&lw.as_str()));

                    let assistant_blocks = body["messages"][1]["content"].as_array().unwrap();
                    assert_eq!(assistant_blocks[0]["name"], "mcp__linear__get_issue");
                    assert_eq!(assistant_blocks[1]["name"], lw);
                    assert_eq!(assistant_blocks[2]["name"], dw);

                    ResponseTemplate::new(200).set_body_json(json!({
                        "id": "msg_w1",
                        "type": "message",
                        "role": "assistant",
                        "content": [
                            { "type": "tool_use", "id": "a1", "name": "mcp__linear__get_issue", "input": {"id": "LIN-42"} },
                            { "type": "tool_use", "id": "a2", "name": lw, "input": {"issue_key": "JIRA-9", "transition_id": "31"} },
                            { "type": "tool_use", "id": "a3", "name": dw, "input": {"team_key": "ENG"} }
                        ],
                        "stop_reason": "tool_use",
                        "usage": { "input_tokens": 80, "output_tokens": 25 }
                    }))
                })
                .mount(&server)
                .await;
        }
        {
            let lw = expected_long_wire.clone();
            let dw = expected_du_wire.clone();
            Mock::given(method("POST"))
                .and(path("/ant-sse/v1/messages"))
                .respond_with(move |req: &Request| {
                    let body: Value = serde_json::from_slice(&req.body).unwrap();
                    assert_eq!(body["stream"], json!(true));
                    let assistant_blocks = body["messages"][1]["content"].as_array().unwrap();
                    assert_eq!(assistant_blocks[0]["name"], "mcp__linear__get_issue");
                    assert_eq!(assistant_blocks[1]["name"], lw);
                    assert_eq!(assistant_blocks[2]["name"], dw);

                    let sse = format!(
                        concat!(
                            "event: message_start\n",
                            "data: {{\"type\":\"message_start\",\"message\":{{\"id\":\"ms1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{{\"input_tokens\":80,\"output_tokens\":1}}}}}}\n\n",
                            "event: content_block_start\n",
                            "data: {{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{{\"type\":\"tool_use\",\"id\":\"as1\",\"name\":\"mcp__linear__get_issue\",\"input\":{{}}}}}}\n\n",
                            "event: content_block_delta\n",
                            "data: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"input_json_delta\",\"partial_json\":\"{{\\\"id\\\":\\\"LIN-42\\\"}}\"}}}}\n\n",
                            "event: content_block_stop\n",
                            "data: {{\"type\":\"content_block_stop\",\"index\":0}}\n\n",
                            "event: content_block_start\n",
                            "data: {{\"type\":\"content_block_start\",\"index\":1,\"content_block\":{{\"type\":\"tool_use\",\"id\":\"as2\",\"name\":\"{lw}\",\"input\":{{}}}}}}\n\n",
                            "event: content_block_delta\n",
                            "data: {{\"type\":\"content_block_delta\",\"index\":1,\"delta\":{{\"type\":\"input_json_delta\",\"partial_json\":\"{{\\\"issue_key\\\":\\\"JIRA-9\\\",\\\"transition_id\\\":\\\"31\\\"}}\"}}}}\n\n",
                            "event: content_block_stop\n",
                            "data: {{\"type\":\"content_block_stop\",\"index\":1}}\n\n",
                            "event: content_block_start\n",
                            "data: {{\"type\":\"content_block_start\",\"index\":2,\"content_block\":{{\"type\":\"tool_use\",\"id\":\"as3\",\"name\":\"{dw}\",\"input\":{{}}}}}}\n\n",
                            "event: content_block_delta\n",
                            "data: {{\"type\":\"content_block_delta\",\"index\":2,\"delta\":{{\"type\":\"input_json_delta\",\"partial_json\":\"{{\\\"team_key\\\":\\\"ENG\\\"}}\"}}}}\n\n",
                            "event: content_block_stop\n",
                            "data: {{\"type\":\"content_block_stop\",\"index\":2}}\n\n",
                            "event: message_delta\n",
                            "data: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"tool_use\"}},\"usage\":{{\"output_tokens\":25}}}}\n\n",
                            "event: message_stop\n",
                            "data: {{\"type\":\"message_stop\"}}\n\n"
                        ),
                        lw = lw,
                        dw = dw
                    );
                    ResponseTemplate::new(200)
                        .set_body_raw(sse.into_bytes(), "text/event-stream")
                })
                .mount(&server)
                .await;
        }

        let payload = ContextPayload {
            system_instructions: "Host MCP integration test".into(),
            repo_map: "src/lib.rs".into(),
            active_goal_and_notes: "Check Linear and Jira issues".into(),
            tools: base_tools.clone(),
            turns: vec![
                CanonicalTurn::user_text("Sync issue state"),
                CanonicalTurn {
                    role: Role::Assistant,
                    blocks: vec![
                        ContentBlock::ToolUse {
                            id: "prev_1".into(),
                            name: canonical_standard.into(),
                            input: json!({"id": "LIN-1"}),
                        },
                        ContentBlock::ToolUse {
                            id: "prev_2".into(),
                            name: canonical_long.into(),
                            input: json!({"transition_id": "10", "issue_key": "JIRA-1"}),
                        },
                        ContentBlock::ToolUse {
                            id: "prev_3".into(),
                            name: canonical_double_underscore.into(),
                            input: json!({"team_key": "CORE"}),
                        },
                    ],
                },
                CanonicalTurn {
                    role: Role::User,
                    blocks: vec![
                        ContentBlock::ToolResult {
                            tool_use_id: "prev_1".into(),
                            content: "ok".into(),
                            is_error: false,
                        },
                        ContentBlock::ToolResult {
                            tool_use_id: "prev_2".into(),
                            content: "ok".into(),
                            is_error: false,
                        },
                        ContentBlock::ToolResult {
                            tool_use_id: "prev_3".into(),
                            content: "ok".into(),
                            is_error: false,
                        },
                    ],
                },
            ],
            max_output_tokens: 1024,
            temperature: 0.0,
            prompt_cache_key: Some("feno:test:wire".into()),
        };

        let expected_canonical_names = vec![
            canonical_standard.to_string(),
            canonical_long.to_string(),
            canonical_double_underscore.to_string(),
        ];

        let extract_tool_names = |out: &ModelOutput| -> Vec<String> {
            out.blocks
                .iter()
                .filter_map(|b| match b {
                    ContentBlock::ToolUse { name, .. } => Some(name.clone()),
                    _ => None,
                })
                .collect()
        };

        struct ProviderPair {
            label: &'static str,
            non_stream: Arc<dyn ModelProvider>,
            stream: Arc<dyn ModelProvider>,
        }

        // Verify non-streaming & streaming across all 3 protocols!
        let providers_to_test = vec![
            ProviderPair {
                label: "openai_chat",
                non_stream: Arc::new(OpenAiProvider::new_chat(
                    Client::new(),
                    format!("{}/chat-json/v1", server.uri()),
                    Some("sk-test".into()),
                    "gpt-4.1",
                    128_000,
                    BTreeMap::new(),
                )),
                stream: Arc::new(OpenAiProvider::new_chat(
                    Client::new(),
                    format!("{}/chat-sse/v1", server.uri()),
                    Some("sk-test".into()),
                    "gpt-4.1",
                    128_000,
                    BTreeMap::new(),
                )),
            },
            ProviderPair {
                label: "openai_responses",
                non_stream: Arc::new(OpenAiProvider::new_responses(
                    Client::new(),
                    format!("{}/resp-json/v1", server.uri()),
                    Some("sk-test".into()),
                    "gpt-5-codex",
                    200_000,
                    BTreeMap::new(),
                )),
                stream: Arc::new(OpenAiProvider::new_responses(
                    Client::new(),
                    format!("{}/resp-sse/v1", server.uri()),
                    Some("sk-test".into()),
                    "gpt-5-codex",
                    200_000,
                    BTreeMap::new(),
                )),
            },
            ProviderPair {
                label: "anthropic_messages",
                non_stream: Arc::new(AnthropicProvider::new(
                    Client::new(),
                    format!("{}/ant-json/v1", server.uri()),
                    "sk-ant-test",
                    "claude-sonnet-4-5",
                    200_000,
                    true,
                    BTreeMap::new(),
                )),
                stream: Arc::new(AnthropicProvider::new(
                    Client::new(),
                    format!("{}/ant-sse/v1", server.uri()),
                    "sk-ant-test",
                    "claude-sonnet-4-5",
                    200_000,
                    true,
                    BTreeMap::new(),
                )),
            },
        ];

        for pair in providers_to_test {
            let label = pair.label;
            let out_json = pair.non_stream.complete(&payload).await.unwrap();
            assert_eq!(
                extract_tool_names(&out_json),
                expected_canonical_names,
                "{label} non-streaming failed lossless round-trip"
            );

            let stream_deltas: Arc<std::sync::Mutex<Vec<(DeltaKind, String)>>> =
                Arc::new(std::sync::Mutex::new(Vec::new()));
            let deltas_clone = stream_deltas.clone();
            let cb: crate::StreamDeltaCallback = Arc::new(move |kind, chunk| {
                deltas_clone
                    .lock()
                    .unwrap()
                    .push((kind, chunk.to_string()));
            });
            let out_sse = pair
                .stream
                .complete_streaming(&payload, Some(cb))
                .await
                .unwrap();
            assert_eq!(
                extract_tool_names(&out_sse),
                expected_canonical_names,
                "{label} streaming blocks failed lossless round-trip"
            );
            let live_tool_deltas: Vec<String> = stream_deltas
                .lock()
                .unwrap()
                .iter()
                .filter(|(k, _)| *k == DeltaKind::ToolCall)
                .map(|(_, v)| v.clone())
                .collect();
            assert_eq!(
                live_tool_deltas, expected_canonical_names,
                "{label} live streaming DeltaKind::ToolCall must emit decoded canonical names"
            );
        }

        // 3. Verify 50 deterministic shuffled permutations of `tools/list` produce BIT-IDENTICAL
        // JSON bytes across `canonicalize_tool_specs`, OpenAI Chat, OpenAI Responses, and Anthropic Messages!
        let chat_serializer = OpenAiProvider::new_chat(
            Client::new(),
            "http://127.0.0.1:9/v1",
            None,
            "gpt-4.1",
            128_000,
            BTreeMap::new(),
        );
        let resp_serializer = OpenAiProvider::new_responses(
            Client::new(),
            "http://127.0.0.1:9/v1",
            None,
            "gpt-5-codex",
            200_000,
            BTreeMap::new(),
        );
        let ant_serializer = AnthropicProvider::new(
            Client::new(),
            "http://127.0.0.1:9/v1",
            "sk-ant",
            "claude-sonnet-4-5",
            200_000,
            true,
            BTreeMap::new(),
        );

        let baseline_canonical_bytes =
            serde_json::to_vec(&canonicalize_tool_specs(base_tools.clone())).unwrap();
        let baseline_sha = compute_static_prefix_sha("sys", "repomap", &base_tools);
        let baseline_chat_bytes =
            serde_json::to_vec(&chat_serializer.build_chat_body(&payload, false).unwrap()).unwrap();
        let baseline_resp_bytes = serde_json::to_vec(
            &resp_serializer
                .build_responses_body(&payload, false)
                .unwrap(),
        )
        .unwrap();
        let baseline_ant_bytes =
            serde_json::to_vec(&ant_serializer.build_request_body(&payload, false)).unwrap();

        let mut rng_state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next_rand = || -> usize {
            rng_state ^= rng_state << 13;
            rng_state ^= rng_state >> 7;
            rng_state ^= rng_state << 17;
            rng_state as usize
        };

        for perm_idx in 0..50 {
            let mut shuffled = base_tools.clone();
            // Deterministic Fisher-Yates shuffle over tool specs
            for i in (1..shuffled.len()).rev() {
                let j = next_rand() % (i + 1);
                shuffled.swap(i, j);
            }
            // Also scramble top-level JSON schema object key insertion order on odd/even indices
            for (k, spec) in shuffled.iter_mut().enumerate() {
                if let Some(obj) = spec.json_schema.as_object() {
                    let mut entries: Vec<(String, Value)> =
                        obj.iter().map(|(key, val)| (key.clone(), val.clone())).collect();
                    if (perm_idx + k) % 2 == 1 {
                        entries.reverse();
                    }
                    let mut rebuilt = serde_json::Map::new();
                    for (key, val) in entries {
                        rebuilt.insert(key, val);
                    }
                    spec.json_schema = Value::Object(rebuilt);
                }
            }

            let mut perm_payload = payload.clone();
            perm_payload.tools = shuffled.clone();

            let perm_canonical_bytes =
                serde_json::to_vec(&canonicalize_tool_specs(shuffled.clone())).unwrap();
            assert_eq!(
                perm_canonical_bytes, baseline_canonical_bytes,
                "canonicalize_tool_specs bytes differed on permutation {perm_idx}"
            );

            let perm_sha = compute_static_prefix_sha("sys", "repomap", &shuffled);
            assert_eq!(
                perm_sha, baseline_sha,
                "static prefix SHA differed on permutation {perm_idx}"
            );

            let perm_chat_bytes = serde_json::to_vec(
                &chat_serializer
                    .build_chat_body(&perm_payload, false)
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                perm_chat_bytes, baseline_chat_bytes,
                "OpenAI Chat outbound JSON bytes differed on permutation {perm_idx}"
            );

            let perm_resp_bytes = serde_json::to_vec(
                &resp_serializer
                    .build_responses_body(&perm_payload, false)
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                perm_resp_bytes, baseline_resp_bytes,
                "OpenAI Responses outbound JSON bytes differed on permutation {perm_idx}"
            );

            let perm_ant_bytes =
                serde_json::to_vec(&ant_serializer.build_request_body(&perm_payload, false))
                    .unwrap();
            assert_eq!(
                perm_ant_bytes, baseline_ant_bytes,
                "Anthropic Messages outbound JSON bytes differed on permutation {perm_idx}"
            );
        }
    }
}
