use super::bridge::{AcpBridgeContext, await_operator_approval, normalize_workspace_relative_path};
use crate::{CroftManager, PolicyDecision};
use agent_client_protocol::Error as AcpError;
use agent_client_protocol::v1::schema::{
    CreateTerminalRequest, CreateTerminalResponse, KillTerminalRequest, KillTerminalResponse,
    PermissionOptionKind, ReadTextFileRequest, ReadTextFileResponse, ReleaseTerminalRequest,
    ReleaseTerminalResponse, RequestPermissionOutcome, RequestPermissionRequest,
    RequestPermissionResponse, SelectedPermissionOutcome, TerminalExitStatus, TerminalId,
    TerminalOutputRequest, TerminalOutputResponse, ToolKind, WaitForTerminalExitRequest,
    WaitForTerminalExitResponse, WriteTextFileRequest, WriteTextFileResponse,
};
use feno_protocol::RunMode;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;

/// Tracks active ACP terminal sessions backed by `feno-croft` `shell.spawn_bg` handles.
#[derive(Default)]
struct TerminalEntry {
    croft_handle_id: String,
    accumulated_output: String,
    exit_code: Option<u32>,
    exited: bool,
    output_byte_limit: Option<u64>,
}

/// Shared callback context for ACP reverse requests (`session/request_permission`, `fs/*`, `terminal/*`).
#[derive(Clone)]
pub struct AcpCallbackHandler {
    pub bridge: AcpBridgeContext,
    pub croft: Arc<dyn CroftManager>,
    pub workspace_root: PathBuf,
    terminals: Arc<Mutex<HashMap<String, TerminalEntry>>>,
}

impl AcpCallbackHandler {
    pub fn new(
        bridge: AcpBridgeContext,
        croft: Arc<dyn CroftManager>,
        workspace_root: PathBuf,
    ) -> Self {
        Self {
            bridge,
            croft,
            workspace_root,
            terminals: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Maps an ACP `ToolKind` + title to a canonical FenoCroft policy tool name.
    pub fn map_acp_tool_to_policy_name(kind: Option<ToolKind>, title: Option<&str>) -> String {
        if let Some(t) = title
            && t.starts_with("mcp.")
        {
            return t.to_string();
        }
        match kind {
            Some(ToolKind::Read) => "fs.read_range".to_string(),
            Some(ToolKind::Edit | ToolKind::Delete | ToolKind::Move) => {
                "fs.apply_patch".to_string()
            }
            Some(ToolKind::Search) => "search.ripgrep".to_string(),
            Some(ToolKind::Execute) => "shell.exec".to_string(),
            Some(ToolKind::Fetch) => "acp.fetch".to_string(),
            Some(ToolKind::Think) => "acp.think".to_string(),
            _ => "acp.tool".to_string(),
        }
    }

    pub async fn handle_request_permission(
        &self,
        req: RequestPermissionRequest,
    ) -> RequestPermissionResponse {
        let fields = &req.tool_call.fields;
        let tool_name = Self::map_acp_tool_to_policy_name(fields.kind, fields.title.as_deref());
        let raw_input = fields.raw_input.clone().unwrap_or_else(|| {
            json!({
                "title": fields.title,
                "tool_call_id": req.tool_call.tool_call_id.0.as_ref(),
            })
        });

        let (decision, risk_summary) =
            self.bridge
                .policy
                .evaluate(self.bridge.mode, &tool_name, &raw_input);

        match decision {
            PolicyDecision::Autonomous => select_permission_option(
                &req,
                &[
                    PermissionOptionKind::AllowOnce,
                    PermissionOptionKind::AllowAlways,
                ],
            ),
            PolicyDecision::Deny => select_permission_option(
                &req,
                &[
                    PermissionOptionKind::RejectOnce,
                    PermissionOptionKind::RejectAlways,
                ],
            ),
            PolicyDecision::RequireApproval => {
                let step_seq = self
                    .bridge
                    .store
                    .load_active_steps(&self.bridge.run_id)
                    .await
                    .ok()
                    .and_then(|steps| steps.last().map(|s| s.seq))
                    .unwrap_or(0);
                let tool_use_id = format!("acp-perm-{}", req.tool_call.tool_call_id.0);
                let title_summary = fields
                    .title
                    .as_deref()
                    .filter(|t| !t.trim().is_empty())
                    .map(|t| format!("{risk_summary} — {t}"))
                    .unwrap_or(risk_summary);

                match await_operator_approval(
                    &self.bridge,
                    step_seq,
                    &tool_use_id,
                    &tool_name,
                    &raw_input,
                    &title_summary,
                    None,
                )
                .await
                {
                    Ok(Some(true)) => select_permission_option(
                        &req,
                        &[
                            PermissionOptionKind::AllowOnce,
                            PermissionOptionKind::AllowAlways,
                        ],
                    ),
                    Ok(Some(false)) => select_permission_option(
                        &req,
                        &[
                            PermissionOptionKind::RejectOnce,
                            PermissionOptionKind::RejectAlways,
                        ],
                    ),
                    Ok(None) | Err(_) => {
                        RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled)
                    }
                }
            }
        }
    }

    pub async fn handle_read_text_file(
        &self,
        req: ReadTextFileRequest,
    ) -> std::result::Result<ReadTextFileResponse, AcpError> {
        let rel = normalize_workspace_relative_path(&req.path, &self.workspace_root)
            .map_err(|e| AcpError::invalid_params().data(e.to_string()))?;

        let mut args = json!({ "path": rel });
        if let Some(start) = req.line {
            args["start_line"] = json!(start.max(1));
            if let Some(limit) = req.limit {
                let end = start.saturating_add(limit.saturating_sub(1)).max(start);
                args["end_line"] = json!(end);
            }
        } else if let Some(limit) = req.limit {
            args["start_line"] = json!(1);
            args["end_line"] = json!(limit.max(1));
        }

        let (decision, reason) =
            self.bridge
                .policy
                .evaluate(self.bridge.mode, "fs.read_range", &args);
        if decision == PolicyDecision::Deny {
            return Err(AcpError::invalid_params().data(format!("POLICY_DENIED: {reason}")));
        }
        if decision == PolicyDecision::RequireApproval {
            let call_id = format!("acp-fs-read-{}", ulid::Ulid::new());
            let step_seq = self
                .bridge
                .store
                .load_active_steps(&self.bridge.run_id)
                .await
                .ok()
                .and_then(|s| s.last().map(|st| st.seq))
                .unwrap_or(0);
            match await_operator_approval(
                &self.bridge,
                step_seq,
                &call_id,
                "fs.read_range",
                &args,
                &reason,
                None,
            )
            .await
            {
                Ok(Some(true)) => {}
                _ => {
                    return Err(
                        AcpError::invalid_params().data("operator denied fs/read_text_file")
                    );
                }
            }
        }

        let call_id = format!("acp-read-{}", ulid::Ulid::new());
        let result = self
            .croft
            .call_tool(
                &self.bridge.agent_id,
                &self.bridge.run_id,
                self.bridge.mode,
                self.bridge.readonly_worktree.as_deref(),
                "fs.read_range",
                &call_id,
                &args,
                self.bridge.user_cancel.clone(),
            )
            .await
            .map_err(|e| AcpError::internal_error().data(e.to_string()))?;

        if result.is_error {
            return Err(AcpError::internal_error().data(result.combined_text()));
        }

        let plain = strip_line_number_prefixes(&result.combined_text());
        Ok(ReadTextFileResponse::new(plain))
    }

    pub async fn handle_write_text_file(
        &self,
        req: WriteTextFileRequest,
    ) -> std::result::Result<WriteTextFileResponse, AcpError> {
        if self.bridge.mode == RunMode::Readonly {
            return Err(AcpError::invalid_params()
                .data("fs/write_text_file is forbidden in readonly run mode"));
        }

        let rel = normalize_workspace_relative_path(&req.path, &self.workspace_root)
            .map_err(|e| AcpError::invalid_params().data(e.to_string()))?;

        let policy_args = json!({ "path": rel });
        let (decision, reason) =
            self.bridge
                .policy
                .evaluate(self.bridge.mode, "fs.apply_patch", &policy_args);
        if decision == PolicyDecision::Deny {
            return Err(AcpError::invalid_params().data(format!("POLICY_DENIED: {reason}")));
        }
        if decision == PolicyDecision::RequireApproval {
            let call_id = format!("acp-fs-write-{}", ulid::Ulid::new());
            let step_seq = self
                .bridge
                .store
                .load_active_steps(&self.bridge.run_id)
                .await
                .ok()
                .and_then(|s| s.last().map(|st| st.seq))
                .unwrap_or(0);
            match await_operator_approval(
                &self.bridge,
                step_seq,
                &call_id,
                "fs.apply_patch",
                &policy_args,
                &reason,
                None,
            )
            .await
            {
                Ok(Some(true)) => {}
                _ => {
                    return Err(
                        AcpError::invalid_params().data("operator denied fs/write_text_file")
                    );
                }
            }
        }

        // Read current content if the file exists so we can replace atomically through `fs.apply_patch`.
        let existing_content = {
            let read_res = self
                .croft
                .call_tool(
                    &self.bridge.agent_id,
                    &self.bridge.run_id,
                    self.bridge.mode,
                    self.bridge.readonly_worktree.as_deref(),
                    "fs.read_range",
                    &format!("acp-prewrite-{}", ulid::Ulid::new()),
                    &json!({ "path": rel }),
                    self.bridge.user_cancel.clone(),
                )
                .await;
            match read_res {
                Ok(r) if !r.is_error => Some(strip_line_number_prefixes(&r.combined_text())),
                _ => None,
            }
        };

        let patch_args = match existing_content {
            Some(old) if !old.is_empty() => json!({
                "path": rel,
                "old_string": old,
                "new_string": req.content,
            }),
            _ => json!({
                "path": rel,
                "old_string": "",
                "new_string": req.content,
            }),
        };

        let write_res = self
            .croft
            .call_tool(
                &self.bridge.agent_id,
                &self.bridge.run_id,
                self.bridge.mode,
                self.bridge.readonly_worktree.as_deref(),
                "fs.apply_patch",
                &format!("acp-write-{}", ulid::Ulid::new()),
                &patch_args,
                self.bridge.user_cancel.clone(),
            )
            .await
            .map_err(|e| AcpError::internal_error().data(e.to_string()))?;

        if write_res.is_error {
            return Err(AcpError::internal_error().data(write_res.combined_text()));
        }

        Ok(WriteTextFileResponse::new())
    }

    pub async fn handle_create_terminal(
        &self,
        req: CreateTerminalRequest,
    ) -> std::result::Result<CreateTerminalResponse, AcpError> {
        let mut full_cmd = shell_quote(&req.command);
        for arg in &req.args {
            full_cmd.push(' ');
            full_cmd.push_str(&shell_quote(arg));
        }

        let mut env_map = serde_json::Map::new();
        for ev in &req.env {
            env_map.insert(ev.name.clone(), Value::String(ev.value.clone()));
        }
        let cwd_rel = match req.cwd.as_deref() {
            Some(p) => Some(
                normalize_workspace_relative_path(p, &self.workspace_root)
                    .map_err(|e| AcpError::invalid_params().data(e.to_string()))?,
            ),
            None => None,
        };

        let mut spawn_args = json!({
            "command": full_cmd,
            "env": env_map,
        });
        if let Some(c) = cwd_rel {
            spawn_args["cwd"] = json!(c);
        }

        let (decision, reason) =
            self.bridge
                .policy
                .evaluate(self.bridge.mode, "shell.exec", &spawn_args);
        if decision == PolicyDecision::Deny {
            return Err(AcpError::invalid_params().data(format!("POLICY_DENIED: {reason}")));
        }
        if decision == PolicyDecision::RequireApproval {
            let call_id = format!("acp-term-{}", ulid::Ulid::new());
            let step_seq = self
                .bridge
                .store
                .load_active_steps(&self.bridge.run_id)
                .await
                .ok()
                .and_then(|s| s.last().map(|st| st.seq))
                .unwrap_or(0);
            match await_operator_approval(
                &self.bridge,
                step_seq,
                &call_id,
                "shell.exec",
                &spawn_args,
                &reason,
                None,
            )
            .await
            {
                Ok(Some(true)) => {}
                _ => {
                    return Err(AcpError::invalid_params().data("operator denied terminal/create"));
                }
            }
        }

        let res = self
            .croft
            .call_tool(
                &self.bridge.agent_id,
                &self.bridge.run_id,
                self.bridge.mode,
                self.bridge.readonly_worktree.as_deref(),
                "shell.spawn_bg",
                &format!("acp-term-create-{}", ulid::Ulid::new()),
                &spawn_args,
                self.bridge.user_cancel.clone(),
            )
            .await
            .map_err(|e| AcpError::internal_error().data(e.to_string()))?;

        if res.is_error {
            return Err(AcpError::internal_error().data(res.combined_text()));
        }

        let parsed: Value = serde_json::from_str(&res.combined_text())
            .map_err(|e| AcpError::internal_error().data(e.to_string()))?;
        let handle_id = parsed
            .get("handle_id")
            .and_then(Value::as_str)
            .ok_or_else(|| AcpError::internal_error().data("missing handle_id from shell.spawn_bg"))?
            .to_string();

        let term_id = format!("term-{}", ulid::Ulid::new().to_string().to_ascii_lowercase());
        self.terminals.lock().await.insert(
            term_id.clone(),
            TerminalEntry {
                croft_handle_id: handle_id,
                accumulated_output: String::new(),
                exit_code: None,
                exited: false,
                output_byte_limit: req.output_byte_limit,
            },
        );

        Ok(CreateTerminalResponse::new(TerminalId::new(term_id)))
    }

    pub async fn handle_terminal_output(
        &self,
        req: TerminalOutputRequest,
    ) -> std::result::Result<TerminalOutputResponse, AcpError> {
        let term_key = req.terminal_id.0.to_string();
        self.poll_terminal_inner(&term_key, false).await?;

        let guard = self.terminals.lock().await;
        let entry = guard
            .get(&term_key)
            .ok_or_else(|| AcpError::invalid_params().data("unknown terminal_id"))?;
        let mut resp = TerminalOutputResponse::new(entry.accumulated_output.clone(), false);
        if entry.exited {
            let mut status = TerminalExitStatus::new();
            if let Some(code) = entry.exit_code {
                status = status.exit_code(code);
            }
            resp = resp.exit_status(status);
        }
        Ok(resp)
    }

    pub async fn handle_wait_for_terminal_exit(
        &self,
        req: WaitForTerminalExitRequest,
    ) -> std::result::Result<WaitForTerminalExitResponse, AcpError> {
        let term_key = req.terminal_id.0.to_string();
        loop {
            if self.bridge.user_cancel.is_cancelled() {
                let _ = self.poll_terminal_inner(&term_key, true).await;
                return Ok(WaitForTerminalExitResponse::new(TerminalExitStatus::new()));
            }
            self.poll_terminal_inner(&term_key, false).await?;
            {
                let guard = self.terminals.lock().await;
                if let Some(entry) = guard.get(&term_key)
                    && entry.exited
                {
                    let mut status = TerminalExitStatus::new();
                    if let Some(code) = entry.exit_code {
                        status = status.exit_code(code);
                    }
                    return Ok(WaitForTerminalExitResponse::new(status));
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn handle_kill_terminal(
        &self,
        req: KillTerminalRequest,
    ) -> std::result::Result<KillTerminalResponse, AcpError> {
        let term_key = req.terminal_id.0.to_string();
        self.poll_terminal_inner(&term_key, true).await?;
        Ok(KillTerminalResponse::new())
    }

    pub async fn handle_release_terminal(
        &self,
        req: ReleaseTerminalRequest,
    ) -> std::result::Result<ReleaseTerminalResponse, AcpError> {
        let term_key = req.terminal_id.0.to_string();
        let _ = self.poll_terminal_inner(&term_key, true).await;
        self.terminals.lock().await.remove(&term_key);
        Ok(ReleaseTerminalResponse::new())
    }

    pub async fn release_all_terminals(&self) {
        let keys: Vec<String> = self.terminals.lock().await.keys().cloned().collect();
        for key in keys {
            let _ = self.poll_terminal_inner(&key, true).await;
            self.terminals.lock().await.remove(&key);
        }
    }

    async fn poll_terminal_inner(
        &self,
        term_key: &str,
        kill: bool,
    ) -> std::result::Result<(), AcpError> {
        let handle_id = {
            let guard = self.terminals.lock().await;
            guard
                .get(term_key)
                .map(|e| e.croft_handle_id.clone())
                .ok_or_else(|| AcpError::invalid_params().data("unknown terminal_id"))?
        };

        let res = self
            .croft
            .call_tool(
                &self.bridge.agent_id,
                &self.bridge.run_id,
                self.bridge.mode,
                self.bridge.readonly_worktree.as_deref(),
                "shell.poll_handle",
                &format!("acp-term-poll-{}", ulid::Ulid::new()),
                &json!({ "handle_id": handle_id, "kill": kill }),
                self.bridge.user_cancel.clone(),
            )
            .await
            .map_err(|e| AcpError::internal_error().data(e.to_string()))?;

        if res.is_error {
            return Err(AcpError::internal_error().data(res.combined_text()));
        }

        let text = res.combined_text();
        let (exited, exit_code, new_chunk) = parse_poll_handle_report(&text);

        let mut guard = self.terminals.lock().await;
        if let Some(entry) = guard.get_mut(term_key) {
            if !new_chunk.is_empty() {
                entry.accumulated_output.push_str(&new_chunk);
                if let Some(limit) = entry.output_byte_limit {
                    let limit = limit as usize;
                    if entry.accumulated_output.len() > limit {
                        let drop_from = entry.accumulated_output.len() - limit;
                        let mut cut = drop_from;
                        while !entry.accumulated_output.is_char_boundary(cut)
                            && cut < entry.accumulated_output.len()
                        {
                            cut += 1;
                        }
                        entry.accumulated_output.drain(..cut);
                    }
                }
            }
            if exited {
                entry.exited = true;
                entry.exit_code = exit_code;
            }
        }
        Ok(())
    }
}

fn select_permission_option(
    req: &RequestPermissionRequest,
    preferred: &[PermissionOptionKind],
) -> RequestPermissionResponse {
    let found = preferred.iter().find_map(|kind| {
        req.options
            .iter()
            .find(|opt| opt.kind == *kind)
            .map(|opt| opt.option_id.clone())
    });
    match found {
        Some(option_id) => RequestPermissionResponse::new(RequestPermissionOutcome::Selected(
            SelectedPermissionOutcome::new(option_id),
        )),
        None => RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled),
    }
}

fn strip_line_number_prefixes(numbered: &str) -> String {
    if numbered.is_empty() {
        return String::new();
    }
    let mut out = String::with_capacity(numbered.len());
    for (idx, line) in numbered.lines().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        if let Some((prefix, rest)) = line.split_once(": ")
            && !prefix.is_empty()
            && prefix.bytes().all(|b| b.is_ascii_digit())
        {
            out.push_str(rest);
        } else {
            out.push_str(line);
        }
    }
    out
}

fn shell_quote(raw: &str) -> String {
    if raw.is_empty() {
        return "''".to_string();
    }
    if raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'-' | b'_' | b':' | b'='))
    {
        return raw.to_string();
    }
    format!("'{}'", raw.replace('\'', "'\\''"))
}

fn parse_poll_handle_report(report: &str) -> (bool, Option<u32>, String) {
    let mut exited = false;
    let mut exit_code = None;
    for line in report.lines().take(4) {
        if let Some(status) = line.strip_prefix("status: ") {
            let s = status.trim();
            if s != "running" {
                exited = true;
                if let Some(code_str) = s.strip_prefix("exited(").and_then(|v| v.strip_suffix(')'))
                {
                    exit_code = code_str.parse::<u32>().ok();
                }
            }
        }
    }
    let chunk = report
        .split_once("\n\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (exited, exit_code, chunk)
}
