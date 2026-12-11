use crate::onboarding::{DoctorReport, InitReport};
use feno_protocol::{
    ApprovalDecisionResponse, ApprovalItem, CancelRunResponse, ContentBlock, DeltaKind,
    HealthResponse, ListApprovalsResponse, ListRunsResponse, PostEventResponse, Role,
    RunDetailResponse, RunStepDto, RunStreamEvent, RunSummary, SteerResponse,
};
use std::{collections::HashMap, fmt::Write as _};

const MAX_PREVIEW_LINES: usize = 30;
const MAX_PREVIEW_CHARS: usize = 1600;

pub fn format_duration_ms(ms: u64) -> String {
    let total_secs = ms / 1000;
    let rem_ms = ms % 1000;
    let hours = total_secs / 3600;
    let mins = (total_secs % 3600) / 60;
    let secs = total_secs % 60;

    if hours > 0 {
        format!("{hours}h {mins:02}m {secs:02}s")
    } else if mins > 0 {
        format!("{mins}m {secs:02}s")
    } else if total_secs > 0 {
        format!("{secs}.{rem_ms:03}s")
    } else {
        format!("{ms}ms")
    }
}

pub fn kv_cache_hit_pct(prompt_tokens: i64, cached_tokens: i64) -> f64 {
    if prompt_tokens <= 0 || cached_tokens <= 0 {
        return 0.0;
    }
    ((cached_tokens as f64 / prompt_tokens as f64) * 100.0).clamp(0.0, 100.0)
}

pub fn format_health(resp: &HealthResponse) -> String {
    let wal_label = if resp.wal_ok { "ok" } else { "DEGRADED" };
    format!(
        "status:                   {}\n\
         uptime:                   {} ({} ms)\n\
         sqlite_wal:               {}\n\
         active_primary_crofts:   {}\n\
         active_ephemeral_crofts: {}\n\
         running_runs:             {}\n",
        resp.status,
        format_duration_ms(resp.uptime_ms),
        resp.uptime_ms,
        wal_label,
        resp.active_primary_crofts,
        resp.active_ephemeral_crofts,
        resp.running_runs,
    )
}

pub fn format_post_event(resp: &PostEventResponse) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "event_id: {}", resp.event_id);
    if let Some(run_id) = resp.run_id.as_deref() {
        let _ = writeln!(out, "run_id:   {run_id}");
    } else {
        let _ = writeln!(out, "run_id:   (pending triage)");
    }
    if resp.deduplicated {
        let _ = writeln!(out, "note:     deduplicated existing event");
    }
    out
}

pub fn format_runs_list(resp: &ListRunsResponse) -> String {
    if resp.runs.is_empty() {
        return "No runs found.\n".to_string();
    }

    let mut out = String::new();
    let _ = writeln!(
        out,
        "{:<26}  {:<16}  {:<8}  {:<16}  {:>5}  {:<22}  {:>8}  GOAL",
        "RUN ID", "AGENT", "MODE", "STATE", "STEPS", "TOKENS (IN/CACHE/OUT)", "KV-HIT%",
    );
    let _ = writeln!(out, "{}", "-".repeat(120));

    for run in &resp.runs {
        let _ = writeln!(out, "{}", format_run_row(run));
    }

    if let Some(cursor) = resp.next_cursor.as_deref() {
        let _ = writeln!(out, "\nnext_cursor: {cursor}");
    }

    out
}

fn format_run_row(run: &RunSummary) -> String {
    let pct = kv_cache_hit_pct(run.prompt_tokens, run.cached_tokens);
    let tokens_col = format!(
        "{}/{}/{}",
        run.prompt_tokens, run.cached_tokens, run.completion_tokens
    );
    let goal = truncate_single_line(&run.goal_summary, 48);
    format!(
        "{:<26}  {:<16}  {:<8}  {:<16}  {:>5}  {:<22}  {:>7.1}%  {}",
        run.id, run.agent_id, run.mode, run.state, run.step_count, tokens_col, pct, goal,
    )
}

pub fn format_run_detail(resp: &RunDetailResponse) -> String {
    let r = &resp.run;
    let ratio_pct = if resp.cache_hit_ratio > 1.0 {
        resp.cache_hit_ratio.clamp(0.0, 100.0)
    } else if resp.cache_hit_ratio > 0.0 {
        (resp.cache_hit_ratio * 100.0).clamp(0.0, 100.0)
    } else {
        kv_cache_hit_pct(r.prompt_tokens, r.cached_tokens)
    };

    let mut out = String::new();
    let _ = writeln!(out, "run_id:            {}", r.id);
    let _ = writeln!(out, "agent_id:          {}", r.agent_id);
    let _ = writeln!(out, "mode:              {}", r.mode);
    let _ = writeln!(out, "state:             {}", r.state);
    let _ = writeln!(out, "goal:              {}", r.goal_summary);
    if let Some(ev_id) = r.trigger_event_id.as_deref() {
        let _ = writeln!(out, "trigger_event_id:  {ev_id}");
    }
    if let Some(repo) = r.repo_id.as_deref() {
        let _ = writeln!(out, "repo_id:           {repo}");
    }
    if let Some(branch) = r.worktree_branch.as_deref() {
        let _ = writeln!(out, "worktree_branch:   {branch}");
    }
    if let Some(sha) = r.worktree_head_sha.as_deref() {
        let _ = writeln!(out, "worktree_head_sha: {sha}");
    }
    let _ = writeln!(out, "steps:             {}", r.step_count);
    let _ = writeln!(
        out,
        "tokens:            prompt={} cached={} completion={} (kv-cache {:.1}%)",
        r.prompt_tokens, r.cached_tokens, r.completion_tokens, ratio_pct,
    );

    if !resp.pending_approvals.is_empty() {
        let _ = writeln!(
            out,
            "\npending_approvals ({}):",
            resp.pending_approvals.len()
        );
        for item in &resp.pending_approvals {
            let _ = write!(out, "{}", format_approval_banner(item));
        }
    }

    out
}

pub fn format_cancel_run(resp: &CancelRunResponse) -> String {
    format!("run_id: {}\nstate:  {}\n", resp.run_id, resp.state)
}

pub fn format_steer(resp: &SteerResponse) -> String {
    format!(
        "steering_id: {}\nrun_state:   {}\n",
        resp.steering_id, resp.run_state
    )
}

pub fn format_approvals_list(resp: &ListApprovalsResponse) -> String {
    if resp.approvals.is_empty() {
        return "No pending approvals.\n".to_string();
    }

    let mut out = String::new();
    let _ = writeln!(out, "Pending approvals ({}):", resp.approvals.len());
    for item in &resp.approvals {
        let _ = write!(out, "{}", format_approval_banner(item));
    }
    out
}

pub fn format_approval_decision(resp: &ApprovalDecisionResponse) -> String {
    format!(
        "approval_id: {}\ndecision:    {}\nrun_id:      {}\nrun_state:   {}\n",
        resp.approval_id, resp.decision, resp.run_id, resp.run_state,
    )
}

pub fn format_init_report(report: &InitReport) -> String {
    let mut out = String::new();
    for path in &report.created {
        let _ = writeln!(out, "[CREATED] {path}");
    }
    for path in &report.skipped {
        let _ = writeln!(
            out,
            "[SKIPPED] {path} (already exists; pass --force to overwrite)"
        );
    }
    let _ = writeln!(
        out,
        "summary:  created={} skipped={}",
        report.created.len(),
        report.skipped.len()
    );
    out
}

pub fn format_doctor_report(report: &DoctorReport) -> String {
    let mut out = String::new();
    let mut ok_count = 0usize;
    let mut warn_count = 0usize;
    let mut fail_count = 0usize;

    for check in &report.checks {
        let badge = match check.status.as_str() {
            "ok" => {
                ok_count += 1;
                "[OK]  "
            }
            "warn" => {
                warn_count += 1;
                "[WARN]"
            }
            _ => {
                fail_count += 1;
                "[FAIL]"
            }
        };
        let _ = writeln!(out, "{badge} {:<13} {}", check.name, check.detail);
    }

    let overall = if report.ok { "PASS" } else { "FAIL" };
    let _ = writeln!(
        out,
        "result: {overall} (ok={ok_count}, warn={warn_count}, fail={fail_count})"
    );
    out
}

#[derive(Debug, Default, Clone, Copy)]
struct StreamedDeltaFlags {
    reasoning: bool,
    text: bool,
}

/// Stateful human-mode formatter for `feno logs [-f]` that smoothly renders incremental
/// `RunStreamEvent::ModelDelta` chunks and avoids re-dumping already-streamed reasoning/text
/// walls once the corresponding `RunStreamEvent::StepCommitted` frame arrives.
#[derive(Debug, Default)]
pub struct LogStreamFormatter {
    active_delta: Option<(i64, DeltaKind)>,
    at_line_start: bool,
    streamed_steps: HashMap<i64, StreamedDeltaFlags>,
}

impl LogStreamFormatter {
    pub fn new() -> Self {
        Self {
            active_delta: None,
            at_line_start: true,
            streamed_steps: HashMap::new(),
        }
    }

    pub fn format_event(&mut self, event: &RunStreamEvent) -> String {
        if let RunStreamEvent::ModelDelta {
            step_seq,
            kind,
            delta,
            ..
        } = event
        {
            if delta.is_empty() {
                return String::new();
            }

            let entry = self.streamed_steps.entry(*step_seq).or_default();
            match kind {
                DeltaKind::Reasoning => entry.reasoning = true,
                DeltaKind::Text => entry.text = true,
                DeltaKind::ToolCall => {}
            }

            let mut out = String::new();
            match self.active_delta {
                Some((prev_seq, prev_kind)) if prev_seq == *step_seq && prev_kind == *kind => {
                    if *kind == DeltaKind::ToolCall {
                        let _ = write!(out, ", {}", delta.trim());
                    } else {
                        out.push_str(delta);
                    }
                }
                _ => {
                    if !self.at_line_start {
                        out.push('\n');
                    }
                    let header = match kind {
                        DeltaKind::Reasoning => "  [streaming reasoning] ",
                        DeltaKind::Text => "  [streaming] ",
                        DeltaKind::ToolCall => "  [streaming tool_call] ",
                    };
                    out.push_str(header);
                    if *kind == DeltaKind::ToolCall {
                        out.push_str(delta.trim());
                    } else {
                        out.push_str(delta);
                    }
                    self.active_delta = Some((*step_seq, *kind));
                }
            }

            self.at_line_start = out.ends_with('\n');
            return out;
        }

        let mut out = String::new();
        if self.active_delta.take().is_some() && !self.at_line_start {
            out.push('\n');
            self.at_line_start = true;
        }

        match event {
            RunStreamEvent::StepCommitted {
                step,
                prompt_tokens,
                cached_tokens,
                completion_tokens,
            } => {
                if let Some(flags) = self.streamed_steps.remove(&step.seq) {
                    out.push_str(&format_step_committed_inner(
                        step,
                        *prompt_tokens,
                        *cached_tokens,
                        *completion_tokens,
                        Some(flags),
                    ));
                } else {
                    out.push_str(&format_step_committed_inner(
                        step,
                        *prompt_tokens,
                        *cached_tokens,
                        *completion_tokens,
                        None,
                    ));
                }
            }
            _ => {
                out.push_str(&format_stream_event(event));
            }
        }

        self.at_line_start = out.is_empty() || out.ends_with('\n');
        out
    }

    /// Ensures a trailing newline is emitted if the stream closes mid-delta.
    pub fn finish(&mut self) -> &'static str {
        if self.active_delta.take().is_some() && !self.at_line_start {
            self.at_line_start = true;
            "\n"
        } else {
            ""
        }
    }
}

pub fn format_approval_banner(item: &ApprovalItem) -> String {
    let mut out = String::new();
    let args_json = serde_json::to_string(&item.tool_args).unwrap_or_else(|_| "{}".to_string());
    let _ = writeln!(out, "============================================================");
    let _ = writeln!(out, "APPROVAL REQUIRED: {}", item.id);
    let _ = writeln!(out, "  run_id:       {}", item.run_id);
    if let Some(agent) = item.agent_id.as_deref() {
        let _ = writeln!(out, "  agent_id:     {agent}");
    }
    let _ = writeln!(
        out,
        "  tool:         {} (call_id={}, step=#{})",
        item.tool_name, item.tool_use_id, item.step_seq
    );
    let _ = writeln!(out, "  risk_summary: {}", item.risk_summary);
    let _ = writeln!(
        out,
        "  args:         {}",
        truncate_single_line(&args_json, 240)
    );
    let _ = writeln!(out, "  expires_at:   {}", item.expires_at);
    if let Some(diff) = item.diff_preview.as_deref()
        && !diff.trim().is_empty()
    {
        let _ = writeln!(out, "  diff_preview:");
        let _ = write!(out, "{}", indent_block(&truncate_multiline(diff), "    "));
    }
    let _ = writeln!(out, "  actions:");
    let _ = writeln!(out, "    feno approve {}", item.id);
    let _ = writeln!(out, "    feno deny {} --note \"<reason>\"", item.id);
    let _ = writeln!(out, "============================================================");
    out
}

fn format_step_committed_inner(
    step: &RunStepDto,
    prompt_tokens: i64,
    cached_tokens: i64,
    completion_tokens: i64,
    already_streamed: Option<StreamedDeltaFlags>,
) -> String {
    let mut out = String::new();
    let role_label = match step.turn.role {
        Role::User => "user",
        Role::Assistant => "assistant",
    };

    let mut meta = Vec::new();
    if already_streamed.is_some() {
        meta.push("committed".to_string());
    }
    if let Some(model) = step.model_id.as_deref() {
        meta.push(format!("model={model}"));
    }
    if let Some(ms) = step.duration_ms {
        meta.push(format!("{ms}ms"));
    }
    if prompt_tokens > 0 || completion_tokens > 0 || cached_tokens > 0 {
        let pct = kv_cache_hit_pct(prompt_tokens, cached_tokens);
        meta.push(format!(
            "tokens=in:{prompt_tokens}/cached:{cached_tokens}({pct:.1}% kv-cache)/out:{completion_tokens}"
        ));
    }

    if meta.is_empty() {
        let _ = writeln!(out, "[step #{}] {} ({})", step.seq, step.kind, role_label);
    } else {
        let _ = writeln!(
            out,
            "[step #{}] {} ({}) [{}]",
            step.seq,
            step.kind,
            role_label,
            meta.join(", ")
        );
    }

    let skip_reasoning = already_streamed.is_some_and(|f| f.reasoning);
    let skip_text = already_streamed.is_some_and(|f| f.text);

    for block in &step.turn.blocks {
        match block {
            ContentBlock::Reasoning { text, .. } => {
                if !skip_reasoning {
                    let _ = writeln!(out, "  [reasoning]");
                    let _ = write!(out, "{}", indent_block(&truncate_multiline(text), "    "));
                }
            }
            ContentBlock::Text { text } => {
                if text.starts_with("[USER STEERING]:") {
                    let _ = writeln!(out, "  [steering] {}", text.trim());
                } else if !skip_text {
                    let _ = write!(out, "{}", indent_block(text, "  "));
                }
            }
            ContentBlock::ToolUse { id, name, input } => {
                let args = serde_json::to_string(input).unwrap_or_else(|_| "{}".to_string());
                let _ = writeln!(
                    out,
                    "  [tool_call] {} (id={}) args={}",
                    name,
                    id,
                    truncate_single_line(&args, 300)
                );
            }
            ContentBlock::ToolResult {
                tool_use_id,
                content,
                is_error,
            } => {
                let status = if *is_error { "ERROR" } else { "ok" };
                let _ = writeln!(out, "  [tool_result] id={tool_use_id} status={status}");
                if !content.trim().is_empty() {
                    let _ = write!(
                        out,
                        "{}",
                        indent_block(&truncate_multiline(content), "    ")
                    );
                }
            }
        }
    }

    out
}

pub fn format_stream_event(event: &RunStreamEvent) -> String {
    match event {
        RunStreamEvent::StepCommitted {
            step,
            prompt_tokens,
            cached_tokens,
            completion_tokens,
        } => format_step_committed_inner(
            step,
            *prompt_tokens,
            *cached_tokens,
            *completion_tokens,
            None,
        ),
        RunStreamEvent::ModelDelta { delta, .. } => delta.clone(),
        RunStreamEvent::ApprovalRequested { approval } => format_approval_banner(approval),
        RunStreamEvent::SteeringQueued {
            steering_id,
            author,
            message,
            ..
        } => {
            format!("[steering] queued (id={steering_id}, author={author}): {message}\n")
        }
        RunStreamEvent::StateChanged { run_id, state, .. } => {
            let mut out = format!("[state] run {run_id} -> {state}\n");
            if state == "WAITING_APPROVAL" {
                let _ = writeln!(
                    out,
                    "  run parked awaiting approval: run `feno approvals` or `feno approve <approval_id>` / `feno deny <approval_id> --note \"<reason>\"`"
                );
            }
            out
        }
    }
}

fn truncate_single_line(s: &str, max_chars: usize) -> String {
    let single = s.replace(['\r', '\n'], " ");
    let char_count = single.chars().count();
    if char_count <= max_chars {
        return single;
    }
    let keep = max_chars.saturating_sub(3);
    let prefix: String = single.chars().take(keep).collect();
    format!("{prefix}...")
}

fn truncate_multiline(s: &str) -> String {
    let mut out = String::new();
    let mut total_chars = 0usize;
    let lines: Vec<&str> = s.lines().collect();
    let total_lines = lines.len();

    for (idx, line) in lines.iter().enumerate() {
        if idx >= MAX_PREVIEW_LINES {
            let remaining = total_lines - idx;
            let _ = writeln!(out, "... [{remaining} more lines truncated]");
            return out;
        }

        let line_chars = line.chars().count();
        if total_chars + line_chars > MAX_PREVIEW_CHARS {
            let budget = MAX_PREVIEW_CHARS.saturating_sub(total_chars);
            let slice: String = line.chars().take(budget).collect();
            let _ = writeln!(out, "{slice}... [truncated]");
            return out;
        }

        let _ = writeln!(out, "{line}");
        total_chars += line_chars + 1;
    }

    out
}

fn indent_block(text: &str, prefix: &str) -> String {
    if text.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    for line in text.lines() {
        if line.is_empty() {
            let _ = writeln!(out);
        } else {
            let _ = writeln!(out, "{prefix}{line}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use feno_protocol::{CanonicalTurn, RunStepDto};
    use serde_json::json;

    #[test]
    fn computes_kv_cache_percentage_cleanly() {
        assert_eq!(kv_cache_hit_pct(0, 0), 0.0);
        assert!((kv_cache_hit_pct(1000, 825) - 82.5).abs() < 1e-6);
    }

    #[test]
    fn formats_step_committed_and_approval_banner() {
        let step_ev = RunStreamEvent::StepCommitted {
            step: RunStepDto {
                run_id: "01JRUN".into(),
                seq: 2,
                kind: "ASSISTANT".into(),
                model_id: Some("sonnet".into()),
                turn: CanonicalTurn {
                    role: Role::Assistant,
                    blocks: vec![
                        ContentBlock::Reasoning {
                            text: "Checking repository status".into(),
                            signature: None,
                        },
                        ContentBlock::ToolUse {
                            id: "call_1".into(),
                            name: "git.remote.push_branch".into(),
                            input: json!({"branch": "fix/bug"}),
                        },
                    ],
                },
                duration_ms: Some(310),
                created_at: 100,
            },
            prompt_tokens: 2000,
            cached_tokens: 1500,
            completion_tokens: 120,
        };

        let rendered = format_stream_event(&step_ev);
        assert!(rendered.contains("[step #2] ASSISTANT (assistant)"));
        assert!(rendered.contains("75.0% kv-cache"));
        assert!(rendered.contains("[reasoning]"));
        assert!(rendered.contains("[tool_call] git.remote.push_branch"));

        let approval = ApprovalItem {
            id: "01JAPP123".into(),
            run_id: "01JRUN".into(),
            agent_id: Some("coder".into()),
            step_seq: 2,
            tool_use_id: "call_1".into(),
            tool_name: "git.remote.push_branch".into(),
            tool_args: json!({"branch": "fix/bug"}),
            risk_summary: "Pushes branch fix/bug to origin".into(),
            decision: "PENDING".into(),
            decision_note: None,
            decided_by: None,
            decided_at: None,
            expires_at: 99999,
            diff_preview: Some("+fn fixed() {}\n".into()),
        };

        let banner = format_stream_event(&RunStreamEvent::ApprovalRequested { approval });
        assert!(banner.contains("APPROVAL REQUIRED: 01JAPP123"));
        assert!(banner.contains("feno approve 01JAPP123"));
        assert!(banner.contains("feno deny 01JAPP123 --note \"<reason>\""));
        assert!(banner.contains("+fn fixed() {}"));
    }

    #[test]
    fn log_stream_formatter_streams_deltas_and_commits_without_duplicating_text() {
        let mut fmt = LogStreamFormatter::new();
        let mut buf = String::new();

        for ev in [
            RunStreamEvent::ModelDelta {
                run_id: "run_1".into(),
                step_seq: 1,
                kind: DeltaKind::Reasoning,
                delta: "Analyzing ".into(),
            },
            RunStreamEvent::ModelDelta {
                run_id: "run_1".into(),
                step_seq: 1,
                kind: DeltaKind::Reasoning,
                delta: "patch.".into(),
            },
            RunStreamEvent::ModelDelta {
                run_id: "run_1".into(),
                step_seq: 1,
                kind: DeltaKind::Text,
                delta: "Hello ".into(),
            },
            RunStreamEvent::ModelDelta {
                run_id: "run_1".into(),
                step_seq: 1,
                kind: DeltaKind::Text,
                delta: "world!".into(),
            },
            RunStreamEvent::ModelDelta {
                run_id: "run_1".into(),
                step_seq: 1,
                kind: DeltaKind::ToolCall,
                delta: "fs.read_file".into(),
            },
            RunStreamEvent::StepCommitted {
                step: RunStepDto {
                    run_id: "run_1".into(),
                    seq: 1,
                    kind: "ASSISTANT".into(),
                    model_id: Some("sonnet".into()),
                    turn: CanonicalTurn {
                        role: Role::Assistant,
                        blocks: vec![
                            ContentBlock::Reasoning {
                                text: "Analyzing patch.".into(),
                                signature: None,
                            },
                            ContentBlock::Text {
                                text: "Hello world!".into(),
                            },
                            ContentBlock::ToolUse {
                                id: "c1".into(),
                                name: "fs.read_file".into(),
                                input: json!({"path": "README.md"}),
                            },
                        ],
                    },
                    duration_ms: Some(180),
                    created_at: 10,
                },
                prompt_tokens: 1000,
                cached_tokens: 800,
                completion_tokens: 45,
            },
        ] {
            buf.push_str(&fmt.format_event(&ev));
        }
        buf.push_str(fmt.finish());

        assert!(buf.contains("  [streaming reasoning] Analyzing patch.\n"));
        assert!(buf.contains("  [streaming] Hello world!\n"));
        assert!(buf.contains("  [streaming tool_call] fs.read_file\n"));
        assert!(buf.contains("[step #1] ASSISTANT (assistant) [committed, model=sonnet"));
        assert!(buf.contains("  [tool_call] fs.read_file (id=c1) args={\"path\":\"README.md\"}"));
        // Ensure neither the reasoning nor the text body was dumped a second time on StepCommitted.
        assert_eq!(buf.matches("Analyzing patch.").count(), 1);
        assert_eq!(buf.matches("Hello world!").count(), 1);
    }
}
