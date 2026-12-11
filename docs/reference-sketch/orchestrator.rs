use crate::{providers::ModelProvider, store::*, types::*};
use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;
use std::{sync::Arc, time::{Duration, Instant}};
use tokio::sync::Notify;
use tracing::{error, info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyDecision {
    Autonomous,
    RequireApproval,
    Deny,
}

pub trait PolicyEvaluator: Send + Sync {
    fn evaluate(&self, tool_name: &str, args: &Value) -> (PolicyDecision, String);
}

#[async_trait]
pub trait ToolRouter: Send + Sync {
    fn tool_specs(&self, run_mode: &str) -> Vec<ToolSpec>;
    async fn dispatch(
        &self,
        agent_id: &str,
        run_mode: &str,
        tool_name: &str,
        args: &Value,
    ) -> Result<String>;
}

pub struct AgentRuntimeConfig {
    pub system_instructions: String,
    pub max_steps_per_wake: usize,
    pub lease_ms: i64,
    pub compaction_ratio: f64,
    pub escalation_failure_threshold: u32,
}

pub struct Orchestrator {
    store: StateStore,
    worker_model: Arc<dyn ModelProvider>,
    compactor_model: Arc<dyn ModelProvider>,
    escalation_model: Option<Arc<dyn ModelProvider>>,
    tools: Arc<dyn ToolRouter>,
    policy: Arc<dyn PolicyEvaluator>,
    wake_signal: Arc<Notify>,
    cfg: AgentRuntimeConfig,
}

impl Orchestrator {
    pub async fn serve_forever(&self) -> Result<()> {
        loop {
            match self.store.claim_next_run(self.cfg.lease_ms).await? {
                Some(run) => {
                    info!(run_id = %run.id, agent = %run.agent_id, mode = %run.mode, "Feno claimed run");
                    if let Err(err) = self.execute_run(&run).await {
                        error!(run_id = %run.id, error = ?err, "Run failed; marking FAILED");
                        let _ = self.store.transition_run_state(&run.id, "FAILED").await;
                    }
                }
                None => {
                    tokio::select! {
                        _ = self.wake_signal.notified() => {}
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                    }
                }
            }
        }
    }

    async fn execute_run(&self, run: &ActiveRun) -> Result<()> {
        let mut consecutive_tool_errors: u32 = 0;
        let mut last_prompt_tokens = run.last_prompt_tokens;
        let repo_map = self.load_repo_map_snapshot(&run.agent_id).await?;
        let allowed_tools = self.tools.tool_specs(&run.mode);

        for step_idx in 0..self.cfg.max_steps_per_wake {
            self.store.renew_lease(&run.id, self.cfg.lease_ms).await?;

            let provider: &Arc<dyn ModelProvider> =
                match (&self.escalation_model, consecutive_tool_errors) {
                    (Some(esc), errs) if errs >= self.cfg.escalation_failure_threshold => {
                        warn!(
                            run_id = %run.id,
                            errs,
                            event = "boggart_escalation",
                            "Escalating turn to frontier provider"
                        );
                        esc
                    }
                    _ => &self.worker_model,
                };

            let budget_limit =
                (provider.max_context_tokens() as f64 * self.cfg.compaction_ratio) as i64;
            if last_prompt_tokens > budget_limit {
                self.compact_context(&run.id).await?;
            }

            let (max_seq, mut turns) = self.store.load_active_turns(&run.id).await?;
            let pending_calls = Self::extract_unanswered_tool_calls(&turns);

            let (assistant_seq, tool_calls) = if !pending_calls.is_empty() {
                (max_seq, pending_calls)
            } else {
                let payload = ContextPayload {
                    system_instructions: self.cfg.system_instructions.clone(),
                    repo_map: repo_map.clone(),
                    active_goal_and_notes: run.goal_summary.clone(),
                    tools: allowed_tools.clone(),
                    turns: turns.clone(),
                    max_output_tokens: 4096,
                    temperature: 0.0,
                };

                let t0 = Instant::now();
                let output = provider.complete(&payload).await?;
                last_prompt_tokens = output.usage.prompt_tokens;

                let assistant_turn = CanonicalTurn {
                    role: Role::Assistant,
                    blocks: output.blocks.clone(),
                };

                let seq = self
                    .store
                    .append_step_with_steering(
                        &run.id,
                        "MODEL_TURN",
                        &format!("model:{}:{}:{}", run.id, max_seq + 1, step_idx),
                        Some(&output.model_id),
                        assistant_turn.clone(),
                        Some(&output.usage),
                        t0.elapsed().as_millis() as i64,
                        false,
                    )
                    .await?;

                turns.push(assistant_turn);

                if output.stop_reason != StopReason::ToolUse {
                    self.store.transition_run_state(&run.id, "COMPLETED").await?;
                    return Ok(());
                }

                (seq, Self::extract_unanswered_tool_calls(&turns))
            };

            // Check house-rule approvals before executing any mutating side effects
            for (call_id, name, args) in &tool_calls {
                let (decision, reason) = self.policy.evaluate(name, args);
                if decision == PolicyDecision::RequireApproval {
                    match self
                        .store
                        .get_approval_decision(&run.id, assistant_seq, call_id)
                        .await?
                    {
                        None => {
                            self.store
                                .park_for_approval(
                                    &run.id,
                                    assistant_seq,
                                    call_id,
                                    name,
                                    args,
                                    &reason,
                                    86_400_000,
                                )
                                .await?;
                            return Ok(());
                        }
                        Some((state, _)) if state == "PENDING" => return Ok(()),
                        _ => {}
                    }
                }
            }

            let idempotency_key = format!("tool_results:{}:{}", run.id, assistant_seq);
            if self.store.find_step_by_idempotency(&idempotency_key).await?.is_some() {
                continue;
            }

            let t0 = Instant::now();
            let mut result_blocks = Vec::with_capacity(tool_calls.len());
            let mut turn_had_error = false;

            for (call_id, name, args) in tool_calls {
                let (decision, reason) = self.policy.evaluate(&name, &args);
                if decision == PolicyDecision::Deny {
                    turn_had_error = true;
                    result_blocks.push(ContentBlock::ToolResult {
                        tool_use_id: call_id,
                        content: format!("POLICY_DENIED: {reason}"),
                        is_error: true,
                    });
                    continue;
                }

                if decision == PolicyDecision::RequireApproval {
                    if let Some((state, note)) = self
                        .store
                        .get_approval_decision(&run.id, assistant_seq, &call_id)
                        .await?
                    {
                        if state != "APPROVED" {
                            turn_had_error = true;
                            let feedback = note.unwrap_or_else(|| "Action rejected by user".into());
                            result_blocks.push(ContentBlock::ToolResult {
                                tool_use_id: call_id,
                                content: format!("USER_DENIED_ACTION: {feedback}"),
                                is_error: true,
                            });
                            continue;
                        }
                    }
                }

                match self.tools.dispatch(&run.agent_id, &run.mode, &name, &args).await {
                    Ok(stdout) => result_blocks.push(ContentBlock::ToolResult {
                        tool_use_id: call_id,
                        content: stdout,
                        is_error: false,
                    }),
                    Err(err) => {
                        turn_had_error = true;
                        result_blocks.push(ContentBlock::ToolResult {
                            tool_use_id: call_id,
                            content: format!("TOOL_EXEC_ERROR: {err:#}"),
                            is_error: true,
                        });
                    }
                }
            }

            if turn_had_error {
                consecutive_tool_errors += 1;
            } else {
                consecutive_tool_errors = 0;
            }

            let result_turn = CanonicalTurn {
                role: Role::User,
                blocks: result_blocks,
            };

            self.store
                .append_step_with_steering(
                    &run.id,
                    "TOOL_RESULT",
                    &idempotency_key,
                    None,
                    result_turn,
                    None,
                    t0.elapsed().as_millis() as i64,
                    true, // Drains unconsumed run_steering messages into this User turn
                )
                .await?;
        }

        self.store.transition_run_state(&run.id, "SLEEPING").await?;
        Ok(())
    }

    fn extract_unanswered_tool_calls(turns: &[CanonicalTurn]) -> Vec<(String, String, Value)> {
        let Some(last) = turns.last() else {
            return Vec::new();
        };
        if last.role != Role::Assistant {
            return Vec::new();
        }
        last.blocks
            .iter()
            .filter_map(|b| match b {
                ContentBlock::ToolUse { id, name, input } => {
                    Some((id.clone(), name.clone(), input.clone()))
                }
                _ => None,
            })
            .collect()
    }

    async fn compact_context(&self, run_id: &str) -> Result<()> {
        let (max_seq, turns) = self.store.load_active_turns(run_id).await?;
        if turns.len() <= 6 {
            return Ok(());
        }

        let split_idx = turns.len() - 4;
        let mut summary_turns = turns[..split_idx].to_vec();
        summary_turns.push(CanonicalTurn {
            role: Role::User,
            blocks: vec![ContentBlock::Text {
                text: "Summarize completed actions, modified file paths, key findings, and remaining blockers into concise bullet points.".into(),
            }],
        });

        let summary_out = self
            .compactor_model
            .complete(&ContextPayload {
                system_instructions: "You create lossless technical execution checkpoints.".into(),
                repo_map: String::new(),
                active_goal_and_notes: String::new(),
                tools: Vec::new(),
                turns: summary_turns,
                max_output_tokens: 1024,
                temperature: 0.0,
            })
            .await?;

        let summary_text = summary_out
            .blocks
            .into_iter()
            .filter_map(|b| match b {
                ContentBlock::Text { text } => Some(text),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");

        let cutoff_seq = max_seq - 4;
        self.store
            .compact_older_steps(run_id, cutoff_seq, &summary_text)
            .await?;
        Ok(())
    }

    async fn load_repo_map_snapshot(&self, _agent_id: &str) -> Result<String> {
        Ok(String::new())
    }
}
