pub mod anthropic;
pub mod openai;

pub use crate::ModelProvider;
pub use anthropic::AnthropicProvider;
pub use openai::{
    OpenAiChatProvider, OpenAiCompatibleProvider, OpenAiProvider, OpenAiResponsesProvider,
};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use hob_protocol::{
    ContextPayload, HobConfig, ModelOutput, ProviderProtocol, ToolSpec, canonicalize_tool_specs,
};
use reqwest::Client;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Semaphore;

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
}
