use hob_protocol::{
    ApprovalDecisionResponse, ApprovalItem, CancelRunResponse, ContentBlock, HealthResponse,
    ListApprovalsResponse, ListRunsResponse, PostEventResponse, Role, RunDetailResponse,
    RunStreamEvent, RunSummary, SteerResponse,
};
use std::fmt::Write as _;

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
         active_primary_hearths:   {}\n\
         active_ephemeral_hearths: {}\n\
         running_runs:             {}\n",
        resp.status,
        format_duration_ms(resp.uptime_ms),
        resp.uptime_ms,
        wal_label,
        resp.active_primary_hearths,
        resp.active_ephemeral_hearths,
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
    let _ = writeln!(out, "    hob approve {}", item.id);
    let _ = writeln!(out, "    hob deny {} --note \"<reason>\"", item.id);
    let _ = writeln!(out, "============================================================");
    out
}

pub fn format_stream_event(event: &RunStreamEvent) -> String {
    match event {
        RunStreamEvent::StepCommitted {
            step,
            prompt_tokens,
            cached_tokens,
            completion_tokens,
        } => {
            let mut out = String::new();
            let role_label = match step.turn.role {
                Role::User => "user",
                Role::Assistant => "assistant",
            };

            let mut meta = Vec::new();
            if let Some(model) = step.model_id.as_deref() {
                meta.push(format!("model={model}"));
            }
            if let Some(ms) = step.duration_ms {
                meta.push(format!("{ms}ms"));
            }
            if *prompt_tokens > 0 || *completion_tokens > 0 || *cached_tokens > 0 {
                let pct = kv_cache_hit_pct(*prompt_tokens, *cached_tokens);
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

            for block in &step.turn.blocks {
                match block {
                    ContentBlock::Reasoning { text, .. } => {
                        let _ = writeln!(out, "  [reasoning]");
                        let _ = write!(out, "{}", indent_block(&truncate_multiline(text), "    "));
                    }
                    ContentBlock::Text { text } => {
                        if text.starts_with("[USER STEERING]:") {
                            let _ = writeln!(out, "  [steering] {}", text.trim());
                        } else {
                            let _ = write!(out, "{}", indent_block(text, "  "));
                        }
                    }
                    ContentBlock::ToolUse { id, name, input } => {
                        let args =
                            serde_json::to_string(input).unwrap_or_else(|_| "{}".to_string());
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
                        let _ = writeln!(
                            out,
                            "  [tool_result] id={tool_use_id} status={status}"
                        );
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
                    "  run parked awaiting approval: run `hob approvals` or `hob approve <approval_id>` / `hob deny <approval_id> --note \"<reason>\"`"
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
    use hob_protocol::{CanonicalTurn, RunStepDto};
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
        assert!(banner.contains("hob approve 01JAPP123"));
        assert!(banner.contains("hob deny 01JAPP123 --note \"<reason>\""));
        assert!(banner.contains("+fn fixed() {}"));
    }
}
