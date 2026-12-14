pub mod mcp_events;
pub mod schedulers;
pub mod webhooks;

use crate::{ModelProvider, routines::RoutineEngine, store::StateStore};
use anyhow::{Context, Result, anyhow, bail};
use feno_protocol::{
    AgentConfig, CanonicalTurn, ChatOriginMetadata, ContentBlock, ContextPayload, FenoConfig,
    PostEventRequest, PostEventResponse, RunMode, TriageVerdict, clamp_run_mode, expand_path,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock},
};
use thiserror::Error;
use tokio::sync::Notify;
use tracing::{info, warn};

const TRIAGE_SYSTEM_PROMPT: &str = "\
You are the Triage Gate for `fenod`, an always-on background software engineering agent daemon.
Inspect the incoming event and decide whether the agent should wake up to act on it.
Respond ONLY with a single JSON object matching this exact schema (no markdown fences, no commentary):
{\"wake\": boolean, \"mode\": \"mutating\" | \"readonly\", \"goal\": \"concise 1-sentence goal\", \"reason\": \"short justification\"}
Use \"readonly\" for inspection, review, or audit tasks; use \"mutating\" only when code changes, memory updates, branch pushes, or PRs are warranted.";

#[derive(Debug, Error)]
pub enum IngressError {
    #[error("unknown agent '{0}'")]
    UnknownAgent(String),
    #[error("{0:#}")]
    Internal(#[from] anyhow::Error),
}

#[derive(Clone)]
struct AgentIngressSlot {
    config: AgentConfig,
    system_context_hint: String,
    gate_model: Arc<dyn ModelProvider>,
}

struct IngressSnapshot {
    agents: HashMap<String, AgentIngressSlot>,
    agent_order: Vec<String>,
    daemon_webhook_secret_env: Option<String>,
}

pub struct IngressEngine {
    store: StateStore,
    snapshot: StdRwLock<IngressSnapshot>,
    routine_engine: StdMutex<Option<Arc<RoutineEngine>>>,
    wake_signal: Arc<Notify>,
}

impl IngressEngine {
    fn build_slots(
        agents: &[AgentConfig],
        gate_models: &HashMap<String, Arc<dyn ModelProvider>>,
    ) -> Result<(HashMap<String, AgentIngressSlot>, Vec<String>)> {
        let mut slots = HashMap::with_capacity(agents.len());
        let mut agent_order = Vec::with_capacity(agents.len());
        for agent in agents {
            let gate = gate_models.get(&agent.id).cloned().ok_or_else(|| {
                anyhow!("missing gate_model provider for agent '{}'", agent.id)
            })?;
            let prompt_path = expand_path(&agent.system_prompt_file);
            let system_context_hint = std::fs::read_to_string(&prompt_path)
                .ok()
                .map(|s| s.chars().take(1024).collect::<String>())
                .unwrap_or_default();

            agent_order.push(agent.id.clone());
            slots.insert(
                agent.id.clone(),
                AgentIngressSlot {
                    config: agent.clone(),
                    system_context_hint,
                    gate_model: gate,
                },
            );
        }
        Ok((slots, agent_order))
    }

    pub fn new(
        store: StateStore,
        agents: &[AgentConfig],
        gate_models: HashMap<String, Arc<dyn ModelProvider>>,
        wake_signal: Arc<Notify>,
    ) -> Result<Self> {
        let (slots, agent_order) = Self::build_slots(agents, &gate_models)?;
        Ok(Self {
            store,
            snapshot: StdRwLock::new(IngressSnapshot {
                agents: slots,
                agent_order,
                daemon_webhook_secret_env: None,
            }),
            routine_engine: StdMutex::new(None),
            wake_signal,
        })
    }

    pub fn reload_config(
        &self,
        cfg: &FenoConfig,
        providers: &HashMap<String, Arc<dyn ModelProvider>>,
    ) -> Result<()> {
        let mut gate_models = HashMap::with_capacity(cfg.agents.len());
        for agent in &cfg.agents {
            let prov = providers.get(&agent.gate_model).cloned().ok_or_else(|| {
                anyhow!(
                    "agent '{}' gate_model '{}' missing from provider registry",
                    agent.id,
                    agent.gate_model
                )
            })?;
            gate_models.insert(agent.id.clone(), prov);
        }
        let (slots, agent_order) = Self::build_slots(&cfg.agents, &gate_models)?;
        let daemon_webhook_secret_env = cfg
            .daemon
            .webhook_secret_env
            .as_ref()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        *self.snapshot.write().unwrap() = IngressSnapshot {
            agents: slots,
            agent_order,
            daemon_webhook_secret_env,
        };
        Ok(())
    }

    pub fn from_config(
        store: StateStore,
        cfg: &FenoConfig,
        providers: &HashMap<String, Arc<dyn ModelProvider>>,
        wake_signal: Arc<Notify>,
    ) -> Result<Self> {
        let mut gate_models = HashMap::with_capacity(cfg.agents.len());
        for agent in &cfg.agents {
            let prov = providers.get(&agent.gate_model).cloned().ok_or_else(|| {
                anyhow!(
                    "agent '{}' gate_model '{}' missing from provider registry",
                    agent.id,
                    agent.gate_model
                )
            })?;
            gate_models.insert(agent.id.clone(), prov);
        }
        Ok(Self::new(store, &cfg.agents, gate_models, wake_signal)?
            .with_daemon_webhook_secret_env(cfg.daemon.webhook_secret_env.clone()))
    }

    pub fn with_daemon_webhook_secret_env(self, env_var: Option<String>) -> Self {
        self.snapshot.write().unwrap().daemon_webhook_secret_env = env_var
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        self
    }

    pub fn daemon_webhook_secret_env(&self) -> Option<String> {
        self.snapshot
            .read()
            .unwrap()
            .daemon_webhook_secret_env
            .clone()
    }

    pub fn attach_routine_engine(&self, engine: Arc<RoutineEngine>) {
        *self
            .routine_engine
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(engine);
    }

    pub fn routine_engine(&self) -> Option<Arc<RoutineEngine>> {
        self.routine_engine
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Attempts to route a newly committed `PENDING` event directly to `RoutineEngine` (if one or
    /// more `ACTIVE` routines match its trigger) before falling back to background `gate_model` triage.
    pub async fn try_route_event_to_routines(&self, event_id: &str) -> Result<bool> {
        let Some(routine_engine) = self.routine_engine() else {
            return Ok(false);
        };
        let Some(ev) = self.store.get_event(event_id).await? else {
            return Ok(false);
        };
        if ev.triage_status != "PENDING" {
            return Ok(false);
        }
        let payload: Value =
            serde_json::from_str(&ev.payload_json).unwrap_or(Value::String(ev.payload_json));
        routine_engine
            .on_inbound_event(&ev.id, &ev.agent_id, &ev.source, &payload, ev.created_at)
            .await
    }

    pub fn agent_config(&self, agent_id: &str) -> Option<AgentConfig> {
        self.snapshot
            .read()
            .unwrap()
            .agents
            .get(agent_id)
            .map(|slot| slot.config.clone())
    }

    pub fn agent_configs(&self) -> std::vec::IntoIter<AgentConfig> {
        let guard = self.snapshot.read().unwrap();
        let list: Vec<AgentConfig> = guard
            .agent_order
            .iter()
            .filter_map(|id| guard.agents.get(id).map(|slot| slot.config.clone()))
            .collect();
        list.into_iter()
    }

    pub async fn ingest_event(
        &self,
        req: PostEventRequest,
    ) -> std::result::Result<PostEventResponse, IngressError> {
        self.ingest_event_with_origin(req, false).await
    }

    pub(crate) async fn ingest_event_with_origin(
        &self,
        req: PostEventRequest,
        trusted_origin: bool,
    ) -> std::result::Result<PostEventResponse, IngressError> {
        let slot = self
            .snapshot
            .read()
            .unwrap()
            .agents
            .get(&req.agent_id)
            .cloned()
            .ok_or_else(|| IngressError::UnknownAgent(req.agent_id.clone()))?;

        let source = if req.source.trim().is_empty() {
            "external".to_string()
        } else {
            req.source.trim().to_string()
        };

        let dedupe_key = req
            .dedupe_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("manual:{source}:{}", ulid::Ulid::new()));

        let payload_json =
            serde_json::to_string(&req.payload).context("failed serializing event payload")?;

        let (event_id, deduplicated) = self
            .store
            .insert_event_with_origin(
                &req.agent_id,
                &source,
                &dedupe_key,
                &payload_json,
                trusted_origin,
            )
            .await?;

        if deduplicated {
            return Ok(PostEventResponse {
                event_id,
                deduplicated: true,
                run_id: None,
            });
        }

        // Fast-path: Direct CLI/API trigger with explicit RunMode bypasses the Triage Gate.
        if let Some(requested_mode) = req.mode {
            let mode = enforce_event_mode_ceiling(&source, &req.payload, requested_mode);
            self.store
                .mark_event_triaged(
                    &event_id,
                    "ACCEPTED",
                    Some(mode),
                    "direct trigger with explicit mode",
                )
                .await?;

            let (goal_summary, repo_id, initial_prompt) =
                build_run_seed(&slot.config, &source, req.goal.as_deref(), &req.payload, None);
            let chat_origin = extract_chat_origin(&req.payload);

            let run_id = self
                .store
                .create_run_with_initial_turn_and_chat_origin(
                    &req.agent_id,
                    Some(&event_id),
                    mode,
                    &goal_summary,
                    repo_id.as_deref(),
                    &initial_prompt,
                    chat_origin.as_ref(),
                )
                .await?;

            info!(
                event_id = %event_id,
                run_id = %run_id,
                agent_id = %req.agent_id,
                mode = %mode,
                "Accepted direct trigger event and queued run"
            );
            self.wake_signal.notify_waiters();

            return Ok(PostEventResponse {
                event_id,
                deduplicated: false,
                run_id: Some(run_id),
            });
        }

        // Background Triage Gate path (`req.mode == None`).
        let run_id = self
            .triage_stored_event(
                &slot,
                &event_id,
                &source,
                req.goal.as_deref(),
                &req.payload,
            )
            .await?;

        Ok(PostEventResponse {
            event_id,
            deduplicated: false,
            run_id,
        })
    }

    /// Re-runs triage on any `PENDING` events left in SQLite from before a daemon crash.
    pub async fn recover_pending_events(&self) -> Result<usize> {
        let pending = self.store.list_pending_events(None, 100).await?;
        let mut processed = 0;
        for ev in pending {
            let Some(slot) = self.snapshot.read().unwrap().agents.get(&ev.agent_id).cloned() else {
                warn!(
                    event_id = %ev.id,
                    agent_id = %ev.agent_id,
                    "Skipping pending event for unconfigured agent"
                );
                continue;
            };
            let payload: Value =
                serde_json::from_str(&ev.payload_json).unwrap_or(Value::String(ev.payload_json));
            if let Err(err) = self
                .triage_stored_event(&slot, &ev.id, &ev.source, None, &payload)
                .await
            {
                warn!(event_id = %ev.id, error = ?err, "Failed recovering pending triage event");
            } else {
                processed += 1;
            }
        }
        Ok(processed)
    }

    /// Triages a single `PENDING` event by `event_id` (used by `McpEventSupervisor` after
    /// atomically committing an `events` row + `mcp_event_subscriptions.cursor` watermark).
    pub async fn triage_event_by_id(&self, event_id: &str) -> Result<Option<String>> {
        let Some(ev) = self.store.get_event(event_id).await? else {
            return Ok(None);
        };
        if ev.triage_status != "PENDING" {
            return Ok(None);
        }
        let Some(slot) = self.snapshot.read().unwrap().agents.get(&ev.agent_id).cloned() else {
            warn!(
                event_id = %ev.id,
                agent_id = %ev.agent_id,
                "Skipping pending event for unconfigured agent"
            );
            return Ok(None);
        };
        let payload: Value =
            serde_json::from_str(&ev.payload_json).unwrap_or(Value::String(ev.payload_json));
        self.triage_stored_event(&slot, &ev.id, &ev.source, None, &payload)
            .await
    }

    async fn triage_stored_event(
        &self,
        slot: &AgentIngressSlot,
        event_id: &str,
        source: &str,
        explicit_goal: Option<&str>,
        payload: &Value,
    ) -> Result<Option<String>> {
        if let Some(routine_engine) = self.routine_engine() {
            let created_at = self
                .store
                .get_event(event_id)
                .await?
                .map(|e| e.created_at)
                .unwrap_or_else(StateStore::now_ms);
            if routine_engine
                .on_inbound_event(event_id, &slot.config.id, source, payload, created_at)
                .await?
            {
                return Ok(None);
            }
        }

        let mut event_prompt = format!("Agent ID: {}\nEvent Source: {}\n", slot.config.id, source);
        if !slot.system_context_hint.trim().is_empty() {
            event_prompt.push_str("Agent Role Hint:\n");
            event_prompt.push_str(slot.system_context_hint.trim());
            event_prompt.push('\n');
        }
        if let Some(g) = explicit_goal.filter(|s| !s.trim().is_empty()) {
            event_prompt.push_str(&format!("Suggested Goal: {g}\n"));
        }
        event_prompt.push_str("Event Payload JSON:\n");
        event_prompt.push_str(
            &serde_json::to_string_pretty(payload).unwrap_or_else(|_| payload.to_string()),
        );

        let triage_ctx = ContextPayload {
            system_instructions: TRIAGE_SYSTEM_PROMPT.to_string(),
            repo_map: String::new(),
            active_goal_and_notes: String::new(),
            tools: Vec::new(),
            turns: vec![CanonicalTurn::user_text(event_prompt)],
            max_output_tokens: 128,
            temperature: 0.0,
            prompt_cache_key: None,
        };

        let output = slot
            .gate_model
            .complete(&triage_ctx)
            .await
            .with_context(|| {
                format!(
                    "gate_model failed triaging event '{event_id}' for agent '{}'",
                    slot.config.id
                )
            })?;

        let raw_text = output
            .blocks
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");

        let mut verdict = parse_triage_verdict(&raw_text).with_context(|| {
            format!("failed parsing TriageVerdict JSON from gate_model output: {raw_text}")
        })?;

        if !verdict.wake {
            let reason = if verdict.reason.trim().is_empty() {
                "dropped by triage gate"
            } else {
                verdict.reason.trim()
            };
            self.store
                .mark_event_triaged(event_id, "DROPPED", None, reason)
                .await?;
            info!(
                event_id = %event_id,
                agent_id = %slot.config.id,
                source = %source,
                reason = %reason,
                "Triage gate dropped event"
            );
            return Ok(None);
        }

        // WP-9 Hard Invariant #3: Enforce `max_run_mode` privilege ceiling on untrusted MCP events.
        verdict.mode = enforce_event_mode_ceiling(source, payload, verdict.mode);

        let reason = if verdict.reason.trim().is_empty() {
            "accepted by triage gate"
        } else {
            verdict.reason.trim()
        };
        self.store
            .mark_event_triaged(event_id, "ACCEPTED", Some(verdict.mode), reason)
            .await?;

        let (goal_summary, repo_id, initial_prompt) =
            build_run_seed(&slot.config, source, explicit_goal, payload, Some(&verdict));
        let chat_origin = extract_chat_origin(payload);

        let run_id = self
            .store
            .create_run_with_initial_turn_and_chat_origin(
                &slot.config.id,
                Some(event_id),
                verdict.mode,
                &goal_summary,
                repo_id.as_deref(),
                &initial_prompt,
                chat_origin.as_ref(),
            )
            .await?;

        info!(
            event_id = %event_id,
            run_id = %run_id,
            agent_id = %slot.config.id,
            mode = %verdict.mode,
            goal = %goal_summary,
            "Triage gate accepted event and queued run"
        );
        self.wake_signal.notify_waiters();

        Ok(Some(run_id))
    }
}

fn enforce_event_mode_ceiling(source: &str, payload: &Value, requested: RunMode) -> RunMode {
    if source == "mcp_event" {
        let ceiling = payload
            .get("max_run_mode")
            .and_then(|v| serde_json::from_value::<RunMode>(v.clone()).ok())
            .unwrap_or(RunMode::Readonly);
        clamp_run_mode(requested, ceiling)
    } else {
        requested
    }
}

/// Parses strict JSON `TriageVerdict`, stripping optional Markdown ```json ... ``` code fences.
pub fn parse_triage_verdict(raw: &str) -> Result<TriageVerdict> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("gate_model returned empty triage output");
    }

    let stripped = strip_markdown_fences(trimmed);
    if let Ok(verdict) = serde_json::from_str::<TriageVerdict>(stripped) {
        return Ok(verdict);
    }

    if let (Some(start), Some(end)) = (stripped.find('{'), stripped.rfind('}'))
        && start < end
        && let Ok(verdict) = serde_json::from_str::<TriageVerdict>(&stripped[start..=end])
    {
        return Ok(verdict);
    }

    bail!("invalid TriageVerdict JSON: {trimmed}")
}

fn strip_markdown_fences(s: &str) -> &str {
    let t = s.trim();
    if let Some(after_open) = t.strip_prefix("```") {
        let body = match after_open.find('\n') {
            Some(nl) => &after_open[nl + 1..],
            None => after_open,
        };
        let without_close = body.trim_end();
        let without_close = without_close
            .strip_suffix("```")
            .unwrap_or(without_close);
        return without_close.trim();
    }
    t
}

fn extract_chat_origin(payload: &Value) -> Option<ChatOriginMetadata> {
    payload
        .get("_feno_chat_origin")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
}

fn build_run_seed(
    agent: &AgentConfig,
    source: &str,
    explicit_goal: Option<&str>,
    payload: &Value,
    verdict: Option<&TriageVerdict>,
) -> (String, Option<String>, String) {
    let payload_prompt = payload
        .get("prompt")
        .and_then(Value::as_str)
        .or_else(|| payload.get("message").and_then(Value::as_str))
        .or_else(|| payload.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let goal_summary = explicit_goal
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            verdict
                .map(|v| v.goal.trim())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .or_else(|| {
            payload_prompt.map(|p| {
                let first_line = p.lines().next().unwrap_or(p).trim();
                let mut summary: String = first_line.chars().take(120).collect();
                if first_line.chars().count() > 120 {
                    summary.push('…');
                }
                summary
            })
        })
        .unwrap_or_else(|| format!("{source} task for {}", agent.id));

    let repo_id = payload
        .get("repo_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| agent.repos.first().map(|r| r.id.clone()));

    let initial_prompt = if let Some(p) = payload_prompt {
        p.to_string()
    } else {
        let mode_label = verdict.map(|v| v.mode).unwrap_or(RunMode::Readonly);
        format!(
            "Event Trigger ({source}, mode={mode_label})\nGoal: {goal_summary}\nPayload:\n{}",
            serde_json::to_string_pretty(payload).unwrap_or_else(|_| payload.to_string())
        )
    };

    (goal_summary, repo_id, initial_prompt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use feno_protocol::{
        CroftConfig, CroftKind, ModelOutput, NetworkMode, PolicyConfig, StopReason, TokenUsage,
    };
    use serde_json::json;
    use std::sync::Mutex;

    struct StubGateModel {
        responses: Mutex<Vec<String>>,
        calls: Mutex<Vec<ContextPayload>>,
    }

    impl StubGateModel {
        fn new(responses: Vec<&str>) -> Self {
            Self {
                responses: Mutex::new(responses.into_iter().rev().map(str::to_string).collect()),
                calls: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl ModelProvider for StubGateModel {
        fn model_id(&self) -> &str {
            "gate-qwen"
        }

        fn max_context_tokens(&self) -> i64 {
            32_768
        }

        async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput> {
            self.calls.lock().unwrap().push(payload.clone());
            let text = self
                .responses
                .lock()
                .unwrap()
                .pop()
                .unwrap_or_else(|| "{\"wake\":false,\"reason\":\"default\"}".into());
            Ok(ModelOutput {
                model_id: "gate-qwen".into(),
                blocks: vec![ContentBlock::Text { text }],
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage::default(),
            })
        }
    }

    fn test_agent() -> AgentConfig {
        AgentConfig {
            id: "core-maintainer".into(),
            system_prompt_file: "/tmp/nonexistent-prompt.md".into(),
            gate_model: "local".into(),
            worker_model: "local".into(),
            compactor_model: None,
            escalation_model: None,
            escalation_failure_threshold: 3,
            heartbeat_interval: "20m".into(),
            max_steps_per_wake: 25,
            lease_ms: 60_000,
            watch_dirs: vec![],
            croft: CroftConfig {
                kind: CroftKind::Podman,
                oci_runtime: None,
                image: "localhost/feno-croft:latest".into(),
                cpus: 2,
                memory_mb: 2048,
                max_ephemeral_workers: 2,
                network_mode: NetworkMode::None,
                allowed_domains: vec![],
            },
            repos: vec![],
            mcp: vec![],
            mcp_events: vec![],
            routines: vec![],
            skills: feno_protocol::skills::default_skills(),
            allow_repo_skills: true,
            memory: Default::default(),
            chat: Default::default(),
            policy: PolicyConfig {
                autonomous: vec!["fs.*".into()],
                require_approval: vec![],
                deny: vec![],
                approval_ttl_ms: 60_000,
                notify_webhooks: vec![],
            },
        }
    }

    #[test]
    fn parses_triage_verdict_plain_and_fenced() {
        let plain = parse_triage_verdict(
            r#"{"wake": true, "mode": "mutating", "goal": "Fix CI", "reason": "main broke"}"#,
        )
        .unwrap();
        assert!(plain.wake);
        assert_eq!(plain.mode, RunMode::Mutating);
        assert_eq!(plain.goal, "Fix CI");

        let fenced = parse_triage_verdict(
            "```json\n{\"wake\": false, \"reason\": \"no new commits\"}\n```",
        )
        .unwrap();
        assert!(!fenced.wake);
        assert_eq!(fenced.mode, RunMode::Readonly);
        assert_eq!(fenced.reason, "no new commits");
    }

    #[tokio::test]
    async fn ingress_deduplicates_fast_paths_direct_triggers_and_triages_background_events() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        store
            .upsert_agent(
                "core-maintainer",
                "core-maintainer",
                CroftKind::Podman,
                None,
                None,
            )
            .await
            .unwrap();

        let gate = Arc::new(StubGateModel::new(vec![
            "```json\n{\"wake\": false, \"reason\": \"routine idle heartbeat\"}\n```",
            "{\"wake\": true, \"mode\": \"readonly\", \"goal\": \"Audit new commit\", \"reason\": \"HEAD advanced\"}",
        ]));
        let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
        gate_map.insert("core-maintainer".into(), gate.clone());

        let wake = Arc::new(Notify::new());
        let engine =
            IngressEngine::new(store.clone(), &[test_agent()], gate_map, wake.clone()).unwrap();

        // 1. Direct trigger bypasses gate_model completely
        let direct = engine
            .ingest_event(PostEventRequest {
                agent_id: "core-maintainer".into(),
                source: "cli".into(),
                dedupe_key: Some("cli-trig-1".into()),
                mode: Some(RunMode::Mutating),
                goal: None,
                payload: json!({"prompt": "Refactor error types in src/lib.rs"}),
            })
            .await
            .unwrap();
        assert!(!direct.deduplicated);
        let direct_run_id = direct.run_id.expect("direct trigger creates run immediately");
        assert_eq!(gate.calls.lock().unwrap().len(), 0);

        let run_summary = store.get_run_summary(&direct_run_id).await.unwrap().unwrap();
        assert_eq!(run_summary.state, "QUEUED");
        assert_eq!(run_summary.mode, "mutating");

        // Duplicate dedupe_key returns early without creating another run
        let dup = engine
            .ingest_event(PostEventRequest {
                agent_id: "core-maintainer".into(),
                source: "cli".into(),
                dedupe_key: Some("cli-trig-1".into()),
                mode: Some(RunMode::Mutating),
                goal: None,
                payload: json!({"prompt": "Refactor error types in src/lib.rs"}),
            })
            .await
            .unwrap();
        assert!(dup.deduplicated);
        assert!(dup.run_id.is_none());

        // 2. Background event dropped by triage gate
        let dropped = engine
            .ingest_event(PostEventRequest {
                agent_id: "core-maintainer".into(),
                source: "heartbeat".into(),
                dedupe_key: Some("hb-1".into()),
                mode: None,
                goal: None,
                payload: json!({"tick": 1}),
            })
            .await
            .unwrap();
        assert!(!dropped.deduplicated);
        assert!(dropped.run_id.is_none());
        let ev_dropped = store.get_event(&dropped.event_id).await.unwrap().unwrap();
        assert_eq!(ev_dropped.triage_status, "DROPPED");

        // Verify gate_model request contract: max_output_tokens = 128, temperature = 0.0, tools = []
        {
            let calls = gate.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].max_output_tokens, 128);
            assert_eq!(calls[0].temperature, 0.0);
            assert!(calls[0].tools.is_empty());
        }

        // 3. Background event accepted by triage gate
        let accepted = engine
            .ingest_event(PostEventRequest {
                agent_id: "core-maintainer".into(),
                source: "git_poll".into(),
                dedupe_key: Some("git:core-maintainer:repo:abc123".into()),
                mode: None,
                goal: None,
                payload: json!({"head_sha": "abc123"}),
            })
            .await
            .unwrap();
        let triaged_run_id = accepted.run_id.expect("wake=true creates run");
        let triaged_run = store.get_run_summary(&triaged_run_id).await.unwrap().unwrap();
        assert_eq!(triaged_run.mode, "readonly");
        assert_eq!(triaged_run.goal_summary, "Audit new commit");
    }
}
