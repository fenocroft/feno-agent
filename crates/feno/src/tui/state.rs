use crate::{
    cli::is_terminal_run_state,
    client::ControlEndpoint,
    format::kv_cache_hit_pct,
};
use anyhow::Result;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use feno_protocol::{
    ApprovalDecisionValue, ApprovalItem, DeltaKind, HealthResponse, RunDetailResponse, RunMode,
    RunStreamEvent, RunSummary,
};

/// Filter tabs along the top bar (`1`..`4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RunFilter {
    #[default]
    All,
    Active,
    WaitingApproval,
    Finished,
}

impl RunFilter {
    pub const ALL_TABS: [Self; 4] = [
        Self::All,
        Self::Active,
        Self::WaitingApproval,
        Self::Finished,
    ];

    pub fn key_digit(&self) -> u8 {
        match self {
            Self::All => 1,
            Self::Active => 2,
            Self::WaitingApproval => 3,
            Self::Finished => 4,
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Active => "Active",
            Self::WaitingApproval => "Approvals",
            Self::Finished => "Done",
        }
    }

    pub fn matches_state(&self, state: &str) -> bool {
        match self {
            Self::All => true,
            Self::Active => matches!(state, "QUEUED" | "RUNNING" | "SLEEPING"),
            Self::WaitingApproval => state == "WAITING_APPROVAL",
            Self::Finished => matches!(state, "COMPLETED" | "FAILED" | "CANCELLED"),
        }
    }
}

/// Active keyboard focus pane in the main split view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FocusPane {
    #[default]
    RunsList,
    StreamInspector,
}

impl FocusPane {
    pub fn toggle(self) -> Self {
        match self {
            Self::RunsList => Self::StreamInspector,
            Self::StreamInspector => Self::RunsList,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToastLevel {
    Info,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToastMessage {
    pub level: ToastLevel,
    pub text: String,
}

/// UTF-8 safe single-line text editor supporting cursor navigation and editing keys.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TextInput {
    text: String,
    cursor_chars: usize,
}

impl TextInput {
    pub fn new(initial: impl Into<String>) -> Self {
        let text = initial.into();
        let cursor_chars = text.chars().count();
        Self { text, cursor_chars }
    }

    pub fn as_str(&self) -> &str {
        &self.text
    }

    pub fn cursor_chars(&self) -> usize {
        self.cursor_chars
    }

    pub fn set_text(&mut self, next: impl Into<String>) {
        self.text = next.into();
        self.cursor_chars = self.text.chars().count();
    }

    pub fn clear(&mut self) {
        self.text.clear();
        self.cursor_chars = 0;
    }

    pub fn byte_offset(&self) -> usize {
        self.text
            .char_indices()
            .nth(self.cursor_chars)
            .map(|(idx, _)| idx)
            .unwrap_or(self.text.len())
    }

    /// Splits the buffer into `(before_cursor, char_at_cursor, after_cursor_char)` for rendering.
    pub fn split_for_cursor(&self) -> (&str, Option<char>, &str) {
        let start = self.byte_offset();
        let before = &self.text[..start];
        let rest = &self.text[start..];
        let mut chars = rest.chars();
        if let Some(ch) = chars.next() {
            (before, Some(ch), chars.as_str())
        } else {
            (before, None, "")
        }
    }

    pub fn insert_char(&mut self, ch: char) {
        let idx = self.byte_offset();
        self.text.insert(idx, ch);
        self.cursor_chars += 1;
    }

    pub fn backspace(&mut self) {
        if self.cursor_chars == 0 {
            return;
        }
        self.cursor_chars -= 1;
        let idx = self.byte_offset();
        if let Some(ch) = self.text[idx..].chars().next() {
            self.text.replace_range(idx..idx + ch.len_utf8(), "");
        }
    }

    pub fn delete(&mut self) {
        let idx = self.byte_offset();
        if let Some(ch) = self.text[idx..].chars().next() {
            self.text.replace_range(idx..idx + ch.len_utf8(), "");
        }
    }

    pub fn move_left(&mut self) {
        self.cursor_chars = self.cursor_chars.saturating_sub(1);
    }

    pub fn move_right(&mut self) {
        let total = self.text.chars().count();
        if self.cursor_chars < total {
            self.cursor_chars += 1;
        }
    }

    pub fn move_home(&mut self) {
        self.cursor_chars = 0;
    }

    pub fn move_end(&mut self) {
        self.cursor_chars = self.text.chars().count();
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> bool {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);

        if ctrl && !alt {
            match key.code {
                KeyCode::Char('u') | KeyCode::Char('U') => {
                    self.clear();
                    return true;
                }
                KeyCode::Char('a') | KeyCode::Char('A') => {
                    self.move_home();
                    return true;
                }
                _ => return false,
            }
        }

        match key.code {
            KeyCode::Char(ch) if !ctrl && !alt => {
                self.insert_char(ch);
                true
            }
            KeyCode::Backspace => {
                self.backspace();
                true
            }
            KeyCode::Delete => {
                self.delete();
                true
            }
            KeyCode::Left => {
                self.move_left();
                true
            }
            KeyCode::Right => {
                self.move_right();
                true
            }
            KeyCode::Home => {
                self.move_home();
                true
            }
            KeyCode::End => {
                self.move_end();
                true
            }
            _ => false,
        }
    }
}

/// Interactive popup modal states.
#[derive(Debug, Clone, PartialEq)]
pub enum ModalState {
    Steer {
        run_id: String,
        input: TextInput,
    },
    Trigger {
        agent_input: TextInput,
        selected_agent_idx: usize,
        custom_agent_edit: bool,
        mode: RunMode,
        prompt_input: TextInput,
    },
    Approve {
        approval: ApprovalItem,
        note_input: TextInput,
    },
    Deny {
        approval: ApprovalItem,
        note_input: TextInput,
    },
    CancelConfirm {
        run_id: String,
        agent_id: String,
        state: String,
    },
    Help,
}

/// Side-effect commands emitted by [`TuiApp::handle_key`] for the async runner to execute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TuiAction {
    None,
    Quit,
    RefreshNow,
    SelectStream(Option<String>),
    SubmitSteer {
        run_id: String,
        message: String,
    },
    SubmitTrigger {
        agent_id: String,
        mode: RunMode,
        prompt: String,
    },
    SubmitApproval {
        approval_id: String,
        decision: ApprovalDecisionValue,
        note: Option<String>,
    },
    SubmitCancel {
        run_id: String,
    },
}

pub fn format_endpoint_label(endpoint: &ControlEndpoint) -> String {
    match endpoint {
        ControlEndpoint::Unix { path, .. } => format!("unix:{}", path.display()),
        ControlEndpoint::Http { base_url, .. } => base_url.clone(),
    }
}

pub fn is_cancellable_run_state(state: &str) -> bool {
    matches!(
        state,
        "QUEUED" | "RUNNING" | "WAITING_APPROVAL" | "SLEEPING"
    )
}

/// Live in-flight streaming buffer accumulated from `RunStreamEvent::ModelDelta` frames
/// until the finalized `RunStreamEvent::StepCommitted` replaces it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InFlightTurn {
    pub run_id: String,
    pub step_seq: i64,
    pub reasoning: String,
    pub text: String,
    pub tool_calls: Vec<String>,
}

/// Pure state container & reducer for the `feno tui` dashboard.
#[derive(Debug, Clone)]
pub struct TuiApp {
    pub endpoint_label: String,
    pub health: Option<HealthResponse>,
    pub connection_error: Option<String>,
    pub runs: Vec<RunSummary>,
    pub pending_approvals: Vec<ApprovalItem>,
    pub known_agents: Vec<String>,
    pub run_filter: RunFilter,
    pub agent_filter: Option<String>,
    pub focus: FocusPane,
    pub selected_run_id: Option<String>,
    pub selected_run_detail: Option<RunDetailResponse>,
    pub stream_events: Vec<RunStreamEvent>,
    pub in_flight_turn: Option<InFlightTurn>,
    pub max_step_seq: Option<i64>,
    pub follow_tail: bool,
    pub scroll_offset: usize,
    pub last_stream_lines: usize,
    pub last_viewport_rows: usize,
    pub modal: Option<ModalState>,
    pub toast: Option<ToastMessage>,
}

impl TuiApp {
    pub fn new(endpoint_label: impl Into<String>, initial_agent: Option<String>) -> Self {
        let cleaned_agent = initial_agent
            .map(|a| a.trim().to_string())
            .filter(|a| !a.is_empty());
        let mut known_agents = Vec::new();
        if let Some(agent) = cleaned_agent.as_ref() {
            known_agents.push(agent.clone());
        }

        Self {
            endpoint_label: endpoint_label.into(),
            health: None,
            connection_error: None,
            runs: Vec::new(),
            pending_approvals: Vec::new(),
            known_agents,
            run_filter: RunFilter::All,
            agent_filter: cleaned_agent,
            focus: FocusPane::RunsList,
            selected_run_id: None,
            selected_run_detail: None,
            stream_events: Vec::new(),
            in_flight_turn: None,
            max_step_seq: None,
            follow_tail: true,
            scroll_offset: 0,
            last_stream_lines: 0,
            last_viewport_rows: 20,
            modal: None,
            toast: None,
        }
    }

    pub fn is_online(&self) -> bool {
        self.health.is_some() && self.connection_error.is_none()
    }

    pub fn set_info_toast(&mut self, text: impl Into<String>) {
        self.toast = Some(ToastMessage {
            level: ToastLevel::Info,
            text: text.into(),
        });
    }

    pub fn set_error_toast(&mut self, text: impl Into<String>) {
        self.toast = Some(ToastMessage {
            level: ToastLevel::Error,
            text: text.into(),
        });
    }

    pub fn aggregate_kv_hit_pct(&self) -> f64 {
        let mut total_prompt: i64 = 0;
        let mut total_cached: i64 = 0;
        for run in &self.runs {
            total_prompt = total_prompt.saturating_add(run.prompt_tokens);
            total_cached = total_cached.saturating_add(run.cached_tokens);
        }
        kv_cache_hit_pct(total_prompt, total_cached)
    }

    pub fn filtered_runs(&self) -> Vec<&RunSummary> {
        self.runs
            .iter()
            .filter(|r| {
                self.run_filter.matches_state(&r.state)
                    && self
                        .agent_filter
                        .as_deref()
                        .is_none_or(|agent| r.agent_id == agent)
            })
            .collect()
    }

    pub fn count_for_filter(&self, filter: RunFilter) -> usize {
        self.runs
            .iter()
            .filter(|r| {
                filter.matches_state(&r.state)
                    && self
                        .agent_filter
                        .as_deref()
                        .is_none_or(|agent| r.agent_id == agent)
            })
            .count()
    }

    pub fn selected_run(&self) -> Option<&RunSummary> {
        let selected_id = self.selected_run_id.as_deref()?;
        self.runs.iter().find(|r| r.id == selected_id)
    }

    pub fn selected_visible_index(&self) -> Option<usize> {
        let selected_id = self.selected_run_id.as_deref()?;
        self.filtered_runs()
            .iter()
            .position(|r| r.id == selected_id)
    }

    pub fn pending_approvals_for_run(&self, run_id: &str) -> Vec<&ApprovalItem> {
        let mut out: Vec<&ApprovalItem> = self
            .pending_approvals
            .iter()
            .filter(|a| a.run_id == run_id && a.decision == "PENDING")
            .collect();

        if out.is_empty()
            && let Some(detail) = self.selected_run_detail.as_ref()
            && detail.run.id == run_id
        {
            for item in &detail.pending_approvals {
                if item.decision == "PENDING" {
                    out.push(item);
                }
            }
        }
        out
    }

    /// Resolves the approval item targeted by `a` / `d`:
    /// prefers the currently selected run's first pending approval, falling back to
    /// the first global pending approval if the selected run has none.
    pub fn target_approval(&self) -> Option<ApprovalItem> {
        if let Some(selected_id) = self.selected_run_id.as_deref()
            && let Some(item) = self.pending_approvals_for_run(selected_id).first()
        {
            return Some((*item).clone());
        }
        self.pending_approvals
            .iter()
            .find(|a| a.decision == "PENDING")
            .cloned()
    }

    pub fn reset_stream_for_selection(&mut self) {
        self.selected_run_detail = None;
        self.stream_events.clear();
        self.in_flight_turn = None;
        self.max_step_seq = None;
        self.follow_tail = true;
        self.scroll_offset = 0;
        self.last_stream_lines = 0;
    }

    /// Explicitly selects `run_id` and resets stream buffers if the selection changed.
    pub fn select_run_id(&mut self, next_id: Option<String>) -> bool {
        if self.selected_run_id == next_id {
            return false;
        }
        self.selected_run_id = next_id;
        self.reset_stream_for_selection();
        true
    }

    fn register_agent(&mut self, agent_id: &str) {
        let trimmed = agent_id.trim();
        if trimmed.is_empty() {
            return;
        }
        if !self.known_agents.iter().any(|a| a == trimmed) {
            self.known_agents.push(trimmed.to_string());
            self.known_agents.sort();
        }
    }

    fn reconcile_selection(&mut self) -> bool {
        let visible_ids: Vec<String> = self.filtered_runs().iter().map(|r| r.id.clone()).collect();
        let next_selected = match self.selected_run_id.as_ref() {
            Some(curr) if visible_ids.iter().any(|id| id == curr) => Some(curr.clone()),
            _ => visible_ids.into_iter().next(),
        };
        self.select_run_id(next_selected)
    }

    /// Applies a polled daemon snapshot (`health`, `runs`, `approvals`), returning `true`
    /// when `selected_run_id` changed so the runner can re-attach the SSE stream.
    pub fn apply_poll_snapshot(
        &mut self,
        health: Result<HealthResponse>,
        runs: Result<Vec<RunSummary>>,
        approvals: Result<Vec<ApprovalItem>>,
    ) -> bool {
        let mut errors = Vec::new();

        match health {
            Ok(h) => {
                for agent in &h.agents {
                    self.register_agent(agent);
                }
                self.health = Some(h);
            }
            Err(err) => {
                errors.push(err.to_string());
            }
        }

        match runs {
            Ok(run_list) => {
                for run in &run_list {
                    self.register_agent(&run.agent_id);
                }
                self.runs = run_list;
            }
            Err(err) => {
                errors.push(err.to_string());
            }
        }

        match approvals {
            Ok(appr_list) => {
                for appr in &appr_list {
                    if let Some(agent) = appr.agent_id.as_deref() {
                        self.register_agent(agent);
                    }
                }
                self.pending_approvals = appr_list
                    .into_iter()
                    .filter(|a| a.decision == "PENDING")
                    .collect();

                if let Some(detail) = self.selected_run_detail.as_mut() {
                    let rid = detail.run.id.clone();
                    detail.pending_approvals = self
                        .pending_approvals
                        .iter()
                        .filter(|a| a.run_id == rid)
                        .cloned()
                        .collect();
                }
            }
            Err(err) => {
                errors.push(err.to_string());
            }
        }

        if errors.is_empty() {
            self.connection_error = None;
        } else {
            self.connection_error = Some(errors.into_iter().next().unwrap_or_default());
        }

        self.reconcile_selection()
    }

    pub fn apply_run_detail(&mut self, detail: RunDetailResponse) {
        self.register_agent(&detail.run.agent_id);

        if let Some(existing) = self.runs.iter_mut().find(|r| r.id == detail.run.id) {
            *existing = detail.run.clone();
        } else {
            self.runs.insert(0, detail.run.clone());
        }

        let rid = detail.run.id.clone();
        self.pending_approvals.retain(|a| a.run_id != rid);
        for item in &detail.pending_approvals {
            if item.decision == "PENDING" {
                self.pending_approvals.push(item.clone());
            }
        }

        if self.selected_run_id.as_deref() == Some(rid.as_str()) {
            if is_terminal_run_state(&detail.run.state) {
                self.in_flight_turn = None;
            }
            self.selected_run_detail = Some(detail);
        }
    }

    pub fn remove_decided_approval(&mut self, approval_id: &str) {
        self.pending_approvals.retain(|a| a.id != approval_id);
        if let Some(detail) = self.selected_run_detail.as_mut() {
            detail.pending_approvals.retain(|a| a.id != approval_id);
        }
    }

    pub fn apply_stream_event(&mut self, ev: RunStreamEvent) {
        let ev_run_id = ev.run_id().to_string();
        if self.selected_run_id.as_deref() != Some(ev_run_id.as_str()) {
            return;
        }

        match &ev {
            RunStreamEvent::StepCommitted {
                step,
                prompt_tokens,
                cached_tokens,
                completion_tokens,
            } => {
                self.max_step_seq = Some(self.max_step_seq.unwrap_or(0).max(step.seq));
                if self
                    .in_flight_turn
                    .as_ref()
                    .is_some_and(|t| step.seq >= t.step_seq)
                {
                    self.in_flight_turn = None;
                }

                if let Some(summary) = self.runs.iter_mut().find(|r| r.id == step.run_id) {
                    summary.step_count = summary.step_count.max(step.seq);
                    summary.prompt_tokens = summary.prompt_tokens.max(*prompt_tokens);
                    summary.cached_tokens = summary.cached_tokens.max(*cached_tokens);
                    summary.completion_tokens = summary.completion_tokens.max(*completion_tokens);
                }
                if let Some(detail) = self.selected_run_detail.as_mut()
                    && detail.run.id == step.run_id
                {
                    detail.run.step_count = detail.run.step_count.max(step.seq);
                    detail.run.prompt_tokens = detail.run.prompt_tokens.max(*prompt_tokens);
                    detail.run.cached_tokens = detail.run.cached_tokens.max(*cached_tokens);
                    detail.run.completion_tokens =
                        detail.run.completion_tokens.max(*completion_tokens);
                    if detail.run.prompt_tokens > 0 {
                        detail.cache_hit_ratio =
                            detail.run.cached_tokens as f64 / detail.run.prompt_tokens as f64;
                    }
                }

                if let Some(existing) = self.stream_events.iter_mut().find(|item| {
                    matches!(
                        item,
                        RunStreamEvent::StepCommitted { step: s, .. } if s.seq == step.seq
                    )
                }) {
                    *existing = ev;
                } else {
                    self.stream_events.push(ev);
                }
            }
            RunStreamEvent::ModelDelta {
                run_id,
                step_seq,
                kind,
                delta,
            } => {
                if self.max_step_seq.is_some_and(|max_seq| *step_seq <= max_seq) {
                    return;
                }
                let needs_init = self
                    .in_flight_turn
                    .as_ref()
                    .is_none_or(|t| t.run_id != *run_id || t.step_seq != *step_seq);
                if needs_init {
                    self.in_flight_turn = Some(InFlightTurn {
                        run_id: run_id.clone(),
                        step_seq: *step_seq,
                        reasoning: String::new(),
                        text: String::new(),
                        tool_calls: Vec::new(),
                    });
                }
                if let Some(turn) = self.in_flight_turn.as_mut() {
                    match kind {
                        DeltaKind::Reasoning => turn.reasoning.push_str(delta),
                        DeltaKind::Text => turn.text.push_str(delta),
                        DeltaKind::ToolCall => {
                            let trimmed = delta.trim();
                            if !trimmed.is_empty()
                                && !turn.tool_calls.iter().any(|t| t == trimmed)
                            {
                                turn.tool_calls.push(trimmed.to_string());
                            }
                        }
                    }
                }
            }
            RunStreamEvent::ApprovalRequested { approval } => {
                if let Some(agent) = approval.agent_id.as_deref() {
                    self.register_agent(agent);
                }
                if approval.decision == "PENDING" {
                    if let Some(existing) = self
                        .pending_approvals
                        .iter_mut()
                        .find(|a| a.id == approval.id)
                    {
                        *existing = approval.clone();
                    } else {
                        self.pending_approvals.push(approval.clone());
                    }

                    if let Some(detail) = self.selected_run_detail.as_mut()
                        && detail.run.id == approval.run_id
                    {
                        if let Some(existing) = detail
                            .pending_approvals
                            .iter_mut()
                            .find(|a| a.id == approval.id)
                        {
                            *existing = approval.clone();
                        } else {
                            detail.pending_approvals.push(approval.clone());
                        }
                    }
                }

                let already_seen = self.stream_events.iter().any(|item| {
                    matches!(
                        item,
                        RunStreamEvent::ApprovalRequested { approval: a } if a.id == approval.id
                    )
                });
                if !already_seen {
                    self.stream_events.push(ev);
                }
            }
            RunStreamEvent::SteeringQueued { steering_id, .. } => {
                let already_seen = self.stream_events.iter().any(|item| {
                    matches!(
                        item,
                        RunStreamEvent::SteeringQueued {
                            steering_id: id,
                            ..
                        } if id == steering_id
                    )
                });
                if !already_seen {
                    self.stream_events.push(ev);
                }
            }
            RunStreamEvent::StateChanged {
                run_id,
                state,
                updated_at,
            } => {
                if let Some(summary) = self.runs.iter_mut().find(|r| r.id == *run_id) {
                    summary.state = state.clone();
                    summary.updated_at = summary.updated_at.max(*updated_at);
                }
                if let Some(detail) = self.selected_run_detail.as_mut()
                    && detail.run.id == *run_id
                {
                    detail.run.state = state.clone();
                    detail.run.updated_at = detail.run.updated_at.max(*updated_at);
                }
                if is_terminal_run_state(state) {
                    if self
                        .in_flight_turn
                        .as_ref()
                        .is_some_and(|t| t.run_id == *run_id)
                    {
                        self.in_flight_turn = None;
                    }
                    self.pending_approvals.retain(|a| a.run_id != *run_id);
                    if let Some(detail) = self.selected_run_detail.as_mut()
                        && detail.run.id == *run_id
                    {
                        detail.pending_approvals.clear();
                    }
                }

                let duplicate_tail = matches!(
                    self.stream_events.last(),
                    Some(RunStreamEvent::StateChanged {
                        state: prev_state,
                        ..
                    }) if prev_state == state
                );
                if !duplicate_tail {
                    self.stream_events.push(ev);
                }
            }
        }

        if self.follow_tail {
            self.scroll_offset = self.max_scroll();
        }
    }

    pub fn max_scroll(&self) -> usize {
        self.last_stream_lines
            .saturating_sub(self.last_viewport_rows.max(1))
    }

    pub fn sync_viewport_metrics(&mut self, total_lines: usize, viewport_rows: usize) {
        self.last_stream_lines = total_lines;
        self.last_viewport_rows = viewport_rows.max(1);
        let max_scroll = self.max_scroll();
        if self.follow_tail || self.scroll_offset > max_scroll {
            self.scroll_offset = max_scroll;
        }
    }

    /// Processes a single keypress and returns any resulting [`TuiAction`].
    pub fn handle_key(&mut self, key: KeyEvent) -> TuiAction {
        if key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('c') | KeyCode::Char('C'))
        {
            return TuiAction::Quit;
        }

        if self.modal.is_some() {
            return self.handle_modal_key(key);
        }

        self.handle_main_key(key)
    }

    fn handle_main_key(&mut self, key: KeyEvent) -> TuiAction {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        if ctrl || alt {
            return TuiAction::None;
        }

        match key.code {
            KeyCode::Char('q') => TuiAction::Quit,
            KeyCode::Char('?') => {
                self.modal = Some(ModalState::Help);
                TuiAction::None
            }
            KeyCode::Tab | KeyCode::BackTab => {
                self.focus = self.focus.toggle();
                TuiAction::None
            }
            KeyCode::Char('h') | KeyCode::Left => {
                self.focus = FocusPane::RunsList;
                TuiAction::None
            }
            KeyCode::Char('l') | KeyCode::Right => {
                self.focus = FocusPane::StreamInspector;
                TuiAction::None
            }
            KeyCode::Char('1') => self.switch_filter(RunFilter::All),
            KeyCode::Char('2') => self.switch_filter(RunFilter::Active),
            KeyCode::Char('3') => self.switch_filter(RunFilter::WaitingApproval),
            KeyCode::Char('4') => self.switch_filter(RunFilter::Finished),
            KeyCode::Char('A') => self.cycle_agent_filter(),
            KeyCode::Char('f') => {
                self.follow_tail = !self.follow_tail;
                if self.follow_tail {
                    self.scroll_offset = self.max_scroll();
                }
                TuiAction::None
            }
            KeyCode::Char('r') => TuiAction::RefreshNow,
            KeyCode::Char('j') | KeyCode::Down => self.move_down(1),
            KeyCode::Char('k') | KeyCode::Up => self.move_up(1),
            KeyCode::PageDown => self.move_down(15),
            KeyCode::PageUp => self.move_up(15),
            KeyCode::Char('g') | KeyCode::Home => self.move_top(),
            KeyCode::Char('G') | KeyCode::End => self.move_bottom(),
            KeyCode::Char('s') => {
                self.open_steer_modal();
                TuiAction::None
            }
            KeyCode::Char('t') => {
                self.open_trigger_modal();
                TuiAction::None
            }
            KeyCode::Char('a') => {
                self.open_approve_modal();
                TuiAction::None
            }
            KeyCode::Char('d') => {
                self.open_deny_modal();
                TuiAction::None
            }
            KeyCode::Char('c') => {
                self.open_cancel_modal();
                TuiAction::None
            }
            _ => TuiAction::None,
        }
    }

    fn switch_filter(&mut self, next: RunFilter) -> TuiAction {
        if self.run_filter == next {
            return TuiAction::None;
        }
        self.run_filter = next;
        if self.reconcile_selection() {
            TuiAction::SelectStream(self.selected_run_id.clone())
        } else {
            TuiAction::None
        }
    }

    fn cycle_agent_filter(&mut self) -> TuiAction {
        if self.known_agents.is_empty() {
            self.agent_filter = None;
            return TuiAction::None;
        }

        let next = match self.agent_filter.as_deref() {
            None => Some(self.known_agents[0].clone()),
            Some(curr) => match self.known_agents.iter().position(|a| a == curr) {
                Some(idx) if idx + 1 < self.known_agents.len() => {
                    Some(self.known_agents[idx + 1].clone())
                }
                _ => None,
            },
        };
        self.agent_filter = next;
        if self.reconcile_selection() {
            TuiAction::SelectStream(self.selected_run_id.clone())
        } else {
            TuiAction::None
        }
    }

    fn move_down(&mut self, delta: usize) -> TuiAction {
        match self.focus {
            FocusPane::RunsList => {
                let ids: Vec<String> = self.filtered_runs().iter().map(|r| r.id.clone()).collect();
                if ids.is_empty() {
                    return TuiAction::None;
                }
                let curr_idx = self
                    .selected_run_id
                    .as_deref()
                    .and_then(|sel| ids.iter().position(|id| id == sel))
                    .unwrap_or(0);
                let next_idx = (curr_idx + delta).min(ids.len() - 1);
                let next_id = Some(ids[next_idx].clone());
                if self.select_run_id(next_id.clone()) {
                    TuiAction::SelectStream(next_id)
                } else {
                    TuiAction::None
                }
            }
            FocusPane::StreamInspector => {
                let max_scroll = self.max_scroll();
                if self.last_stream_lines > 0 {
                    self.scroll_offset = (self.scroll_offset + delta).min(max_scroll);
                } else {
                    self.scroll_offset = self.scroll_offset.saturating_add(delta);
                }
                TuiAction::None
            }
        }
    }

    fn move_up(&mut self, delta: usize) -> TuiAction {
        match self.focus {
            FocusPane::RunsList => {
                let ids: Vec<String> = self.filtered_runs().iter().map(|r| r.id.clone()).collect();
                if ids.is_empty() {
                    return TuiAction::None;
                }
                let curr_idx = self
                    .selected_run_id
                    .as_deref()
                    .and_then(|sel| ids.iter().position(|id| id == sel))
                    .unwrap_or(0);
                let next_idx = curr_idx.saturating_sub(delta);
                let next_id = Some(ids[next_idx].clone());
                if self.select_run_id(next_id.clone()) {
                    TuiAction::SelectStream(next_id)
                } else {
                    TuiAction::None
                }
            }
            FocusPane::StreamInspector => {
                if self.follow_tail && self.last_stream_lines > 0 {
                    self.scroll_offset = self.max_scroll();
                }
                self.follow_tail = false;
                self.scroll_offset = self.scroll_offset.saturating_sub(delta);
                TuiAction::None
            }
        }
    }

    fn move_top(&mut self) -> TuiAction {
        match self.focus {
            FocusPane::RunsList => {
                let first_id = self.filtered_runs().first().map(|r| r.id.clone());
                if first_id.is_some() && self.select_run_id(first_id.clone()) {
                    TuiAction::SelectStream(first_id)
                } else {
                    TuiAction::None
                }
            }
            FocusPane::StreamInspector => {
                self.follow_tail = false;
                self.scroll_offset = 0;
                TuiAction::None
            }
        }
    }

    fn move_bottom(&mut self) -> TuiAction {
        match self.focus {
            FocusPane::RunsList => {
                let last_id = self.filtered_runs().last().map(|r| r.id.clone());
                if last_id.is_some() && self.select_run_id(last_id.clone()) {
                    TuiAction::SelectStream(last_id)
                } else {
                    TuiAction::None
                }
            }
            FocusPane::StreamInspector => {
                self.follow_tail = true;
                self.scroll_offset = self.max_scroll();
                TuiAction::None
            }
        }
    }

    fn open_steer_modal(&mut self) {
        let Some(run) = self.selected_run() else {
            self.set_error_toast("No run selected to steer");
            return;
        };
        if is_terminal_run_state(&run.state) {
            self.set_error_toast(format!(
                "Cannot steer finished run {} ({})",
                run.id, run.state
            ));
            return;
        }
        self.modal = Some(ModalState::Steer {
            run_id: run.id.clone(),
            input: TextInput::default(),
        });
    }

    fn open_trigger_modal(&mut self) {
        let preferred_agent = self
            .agent_filter
            .clone()
            .or_else(|| self.selected_run().map(|r| r.agent_id.clone()))
            .or_else(|| self.known_agents.first().cloned())
            .unwrap_or_default();

        let selected_agent_idx = self
            .known_agents
            .iter()
            .position(|a| a == &preferred_agent)
            .unwrap_or(0);

        let custom_agent_edit = self.known_agents.is_empty() && preferred_agent.is_empty();

        self.modal = Some(ModalState::Trigger {
            agent_input: TextInput::new(preferred_agent),
            selected_agent_idx,
            custom_agent_edit,
            mode: RunMode::Readonly,
            prompt_input: TextInput::default(),
        });
    }

    fn open_approve_modal(&mut self) {
        let Some(approval) = self.target_approval() else {
            self.set_error_toast("No pending approvals to approve");
            return;
        };
        self.modal = Some(ModalState::Approve {
            approval,
            note_input: TextInput::default(),
        });
    }

    fn open_deny_modal(&mut self) {
        let Some(approval) = self.target_approval() else {
            self.set_error_toast("No pending approvals to deny");
            return;
        };
        self.modal = Some(ModalState::Deny {
            approval,
            note_input: TextInput::default(),
        });
    }

    fn open_cancel_modal(&mut self) {
        let Some(run) = self.selected_run() else {
            self.set_error_toast("No run selected to cancel");
            return;
        };
        if !is_cancellable_run_state(&run.state) {
            self.set_error_toast(format!(
                "Run {} is already terminal ({})",
                run.id, run.state
            ));
            return;
        }
        self.modal = Some(ModalState::CancelConfirm {
            run_id: run.id.clone(),
            agent_id: run.agent_id.clone(),
            state: run.state.clone(),
        });
    }

    fn handle_modal_key(&mut self, key: KeyEvent) -> TuiAction {
        let Some(mut modal) = self.modal.take() else {
            return TuiAction::None;
        };

        match &mut modal {
            ModalState::Help => match key.code {
                KeyCode::Esc | KeyCode::Enter | KeyCode::Char('?') | KeyCode::Char('q') => {
                    TuiAction::None
                }
                _ => {
                    self.modal = Some(modal);
                    TuiAction::None
                }
            },
            ModalState::CancelConfirm { run_id, .. } => match key.code {
                KeyCode::Enter | KeyCode::Char('y') | KeyCode::Char('Y') => {
                    TuiAction::SubmitCancel {
                        run_id: run_id.clone(),
                    }
                }
                KeyCode::Esc | KeyCode::Char('n') | KeyCode::Char('N') => TuiAction::None,
                _ => {
                    self.modal = Some(modal);
                    TuiAction::None
                }
            },
            ModalState::Steer { run_id, input } => match key.code {
                KeyCode::Esc => TuiAction::None,
                KeyCode::Enter => {
                    let message = input.as_str().trim().to_string();
                    if message.is_empty() {
                        self.set_error_toast("Steering instruction cannot be empty");
                        self.modal = Some(modal);
                        TuiAction::None
                    } else {
                        TuiAction::SubmitSteer {
                            run_id: run_id.clone(),
                            message,
                        }
                    }
                }
                _ => {
                    input.handle_key(key);
                    self.modal = Some(modal);
                    TuiAction::None
                }
            },
            ModalState::Approve {
                approval,
                note_input,
            } => match key.code {
                KeyCode::Esc => TuiAction::None,
                KeyCode::Enter => {
                    let trimmed = note_input.as_str().trim();
                    let note = (!trimmed.is_empty()).then(|| trimmed.to_string());
                    TuiAction::SubmitApproval {
                        approval_id: approval.id.clone(),
                        decision: ApprovalDecisionValue::Approved,
                        note,
                    }
                }
                _ => {
                    note_input.handle_key(key);
                    self.modal = Some(modal);
                    TuiAction::None
                }
            },
            ModalState::Deny {
                approval,
                note_input,
            } => match key.code {
                KeyCode::Esc => TuiAction::None,
                KeyCode::Enter => {
                    let trimmed = note_input.as_str().trim();
                    if trimmed.is_empty() {
                        self.set_error_toast("Deny requires a non-empty reason note");
                        self.modal = Some(modal);
                        TuiAction::None
                    } else {
                        TuiAction::SubmitApproval {
                            approval_id: approval.id.clone(),
                            decision: ApprovalDecisionValue::Denied,
                            note: Some(trimmed.to_string()),
                        }
                    }
                }
                _ => {
                    note_input.handle_key(key);
                    self.modal = Some(modal);
                    TuiAction::None
                }
            },
            ModalState::Trigger {
                agent_input,
                selected_agent_idx,
                custom_agent_edit,
                mode,
                prompt_input,
            } => {
                let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);

                if key.code == KeyCode::Esc {
                    return TuiAction::None;
                }

                if matches!(key.code, KeyCode::Tab | KeyCode::BackTab)
                    || (ctrl && matches!(key.code, KeyCode::Char('t') | KeyCode::Char('T')))
                {
                    *mode = match mode {
                        RunMode::Readonly => RunMode::Mutating,
                        RunMode::Mutating => RunMode::Readonly,
                    };
                    self.modal = Some(modal);
                    return TuiAction::None;
                }

                if ctrl && matches!(key.code, KeyCode::Char('e') | KeyCode::Char('E')) {
                    *custom_agent_edit = !*custom_agent_edit;
                    self.modal = Some(modal);
                    return TuiAction::None;
                }

                match key.code {
                    KeyCode::Up => {
                        if !*custom_agent_edit && !self.known_agents.is_empty() {
                            if *selected_agent_idx == 0 {
                                *selected_agent_idx = self.known_agents.len() - 1;
                            } else {
                                *selected_agent_idx -= 1;
                            }
                            agent_input.set_text(self.known_agents[*selected_agent_idx].clone());
                        } else if self.known_agents.is_empty() {
                            *custom_agent_edit = true;
                        }
                        self.modal = Some(modal);
                        TuiAction::None
                    }
                    KeyCode::Down => {
                        if !*custom_agent_edit && !self.known_agents.is_empty() {
                            *selected_agent_idx =
                                (*selected_agent_idx + 1) % self.known_agents.len();
                            agent_input.set_text(self.known_agents[*selected_agent_idx].clone());
                        } else if *custom_agent_edit {
                            *custom_agent_edit = false;
                        }
                        self.modal = Some(modal);
                        TuiAction::None
                    }
                    KeyCode::Enter => {
                        let agent_id = agent_input.as_str().trim().to_string();
                        let prompt = prompt_input.as_str().trim().to_string();
                        if agent_id.is_empty() {
                            self.set_error_toast("Trigger requires a non-empty agent ID");
                            *custom_agent_edit = true;
                            self.modal = Some(modal);
                            TuiAction::None
                        } else if prompt.is_empty() {
                            self.set_error_toast("Trigger requires a non-empty prompt");
                            *custom_agent_edit = false;
                            self.modal = Some(modal);
                            TuiAction::None
                        } else {
                            TuiAction::SubmitTrigger {
                                agent_id,
                                mode: *mode,
                                prompt,
                            }
                        }
                    }
                    _ => {
                        if *custom_agent_edit {
                            agent_input.handle_key(key);
                        } else {
                            prompt_input.handle_key(key);
                        }
                        self.modal = Some(modal);
                        TuiAction::None
                    }
                }
            }
        }
    }
}
