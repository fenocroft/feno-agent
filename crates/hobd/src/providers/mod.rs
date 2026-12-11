pub mod anthropic;
pub mod openai;

pub use crate::ModelProvider;
pub use anthropic::AnthropicProvider;
pub use openai::{
    OpenAiChatProvider, OpenAiCompatibleProvider, OpenAiProvider, OpenAiResponsesProvider,
};

use crate::StreamDeltaCallback;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use hob_protocol::{
    ContentBlock, ContextPayload, DeltaKind, HobConfig, ModelOutput, ProviderProtocol, ToolSpec,
    canonicalize_tool_specs,
};
use reqwest::Client;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Semaphore;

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
    format!("hob:{agent_id}:{static_prefix_sha}")
}

/// Builds a map from `[models.<profile>]` name -> `Arc<dyn ModelProvider>`, ensuring all model
/// profiles referencing the same `[providers.<name>]` share a single `Arc<tokio::sync::Semaphore>`.
pub fn build_provider_registry(
    cfg: &HobConfig,
    client: Client,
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

        let api_key = if prov_cfg.api_key_env.trim().is_empty() {
            None
        } else {
            std::env::var(prov_cfg.api_key_env.trim())
                .ok()
                .filter(|v| !v.is_empty())
        };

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
    use hob_protocol::{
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
            format!("hob:core-maintainer:{sha_a}")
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
            .and(header("x-custom-hob", "sprite"))
            .respond_with(|req: &Request| {
                let body: Value = serde_json::from_slice(&req.body).unwrap();

                // 1. Tools sorted alphabetically; ONLY final tool carries cache_control
                let tools = body["tools"].as_array().unwrap();
                assert_eq!(tools.len(), 2);
                assert_eq!(tools[0]["name"], "fs.read_range");
                assert!(tools[0].get("cache_control").is_none());
                assert_eq!(tools[1]["name"], "shell.exec");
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
                            "name": "fs.read_range",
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
        extra.insert("x-custom-hob".into(), "sprite".into());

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
                            content: "# hob".into(),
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
                assert_eq!(body["prompt_cache_key"], "hob:agent1:deadbeef");
                assert_eq!(body["tools"][0]["function"]["name"], "fs.read_range");
                assert_eq!(body["tools"][1]["function"]["name"], "shell.exec");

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
                                    "name": "shell.exec",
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
                assert_eq!(body["prompt_cache_key"], "hob:agent1:deadbeef");
                assert!(body["instructions"].as_str().unwrap().contains("# Repository Map"));
                assert_eq!(body["tools"][0]["name"], "fs.read_range");
                let input = body["input"].as_array().unwrap();
                assert_eq!(input[0]["type"], "message");
                assert_eq!(input[1]["type"], "function_call");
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
                            "name": "fs.read_range",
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
            prompt_cache_key: Some("hob:agent1:deadbeef".into()),
        };

        let chat_out = chat_provider.complete(&payload).await.unwrap();
        assert_eq!(chat_out.stop_reason, StopReason::ToolUse);
        assert_eq!(chat_out.usage.cached_tokens, 320);
        assert_eq!(chat_out.blocks.len(), 2);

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

        let cfg = HobConfig {
            daemon: DaemonConfig {
                state_db: "/tmp/opencode/unused.db".into(),
                mirror_dir: "/tmp/opencode/mirrors".into(),
                worktree_dir: "/tmp/opencode/worktrees".into(),
                socket_dir: "/tmp/opencode/hob".into(),
                control_unix_socket: "/tmp/opencode/hob/control.sock".into(),
                control_tcp_bind: None,
                control_bearer_token_env: None,
                webhook_secret_env: None,
            },
            providers,
            models,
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
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_stream_1\",\"type\":\"function\",\"function\":{\"name\":\"shell.exec\",\"arguments\":\"{\\\"cmd\\\":\"}}]}}]}\n\n",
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
                    "data: {\"type\":\"response.output_item.added\",\"output_index\":2,\"item\":{\"id\":\"fc_01\",\"type\":\"function_call\",\"call_id\":\"call_resp_stream_1\",\"name\":\"fs.read_range\",\"arguments\":\"\"}}\r\n\r\n",
                    "event: response.function_call_arguments.delta\r\n",
                    "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_01\",\"output_index\":2,\"delta\":\"{\\\"path\\\":\"}\r\n\r\n",
                    "event: response.function_call_arguments.delta\r\n",
                    "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_01\",\"output_index\":2,\"delta\":\"\\\"Cargo.toml\\\"}\"}\r\n\r\n",
                    "event: response.completed\r\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_stream_1\",\"status\":\"completed\",\"output\":[{\"type\":\"reasoning\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"Plan: inspect Cargo.toml\"}],\"encrypted_content\":\"enc_sig_99\"},{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"Reading Cargo.toml\"}]},{\"type\":\"function_call\",\"id\":\"fc_01\",\"call_id\":\"call_resp_stream_1\",\"name\":\"fs.read_range\",\"arguments\":\"{\\\"path\\\":\\\"Cargo.toml\\\"}\"}],\"usage\":{\"input_tokens\":900,\"input_tokens_details\":{\"cached_tokens\":768},\"output_tokens\":55}}}\r\n\r\n"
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
            prompt_cache_key: Some("hob:agent1:abc".into()),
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
                    "data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_s1\",\"name\":\"fs.read_range\",\"input\":{}}}\n\n",
                    "event: content_block_delta\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\": \"}}\n\n",
                    "event: content_block_delta\n",
                    "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\\\"src/store.rs\\\"}\"}}\n\n",
                    "event: content_block_stop\n",
                    "data: {\"type\":\"content_block_stop\",\"index\":2}\n\n",
                    "event: content_block_start\n",
                    "data: {\"type\":\"content_block_start\",\"index\":3,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_s2\",\"name\":\"shell.exec\",\"input\":{}}}\n\n",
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
}
