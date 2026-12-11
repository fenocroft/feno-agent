pub mod state;
pub mod ui;

use crate::{
    cli::is_terminal_run_state,
    client::ControlClient,
    sse::BoxEventStream,
    tui::state::{RunFilter, TuiAction, TuiApp, format_endpoint_label},
};
use anyhow::{Context, Result};
use crossterm::{
    cursor,
    event::{Event, EventStream, KeyEvent, KeyEventKind},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use futures_util::{FutureExt, StreamExt};
use feno_protocol::{
    ApprovalDecisionRequest, ListRunsQuery, PostEventRequest, RunStreamEvent, SteerRequest,
};
use ratatui::{Terminal, backend::CrosstermBackend};
use serde_json::json;
use std::{
    io::{self, Stdout},
    sync::{
        Once,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

static TUI_ACTIVE: AtomicBool = AtomicBool::new(false);
static PANIC_HOOK_ONCE: Once = Once::new();

fn install_panic_hook_once() {
    PANIC_HOOK_ONCE.call_once(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if TUI_ACTIVE.swap(false, Ordering::SeqCst) {
                let _ = disable_raw_mode();
                let _ = execute!(io::stdout(), LeaveAlternateScreen, cursor::Show);
            }
            prev(info);
        }));
    });
}

/// RAII guard enabling raw mode + alternate screen and restoring terminal state on drop.
struct TerminalGuard {
    terminal: Terminal<CrosstermBackend<Stdout>>,
}

impl TerminalGuard {
    fn enter() -> Result<Self> {
        install_panic_hook_once();
        enable_raw_mode().context("failed to enable terminal raw mode")?;
        TUI_ACTIVE.store(true, Ordering::SeqCst);

        let mut stdout = io::stdout();
        if let Err(err) = execute!(stdout, EnterAlternateScreen) {
            TUI_ACTIVE.store(false, Ordering::SeqCst);
            let _ = disable_raw_mode();
            return Err(err).context("failed to enter alternate terminal screen");
        }

        match Terminal::new(CrosstermBackend::new(stdout)) {
            Ok(mut terminal) => {
                let _ = terminal.clear();
                Ok(Self { terminal })
            }
            Err(err) => {
                TUI_ACTIVE.store(false, Ordering::SeqCst);
                let _ = disable_raw_mode();
                let _ = execute!(io::stdout(), LeaveAlternateScreen, cursor::Show);
                Err(err).context("failed to initialize ratatui terminal")
            }
        }
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        TUI_ACTIVE.store(false, Ordering::SeqCst);
        let _ = disable_raw_mode();
        let _ = execute!(self.terminal.backend_mut(), LeaveAlternateScreen);
        let _ = self.terminal.show_cursor();
    }
}

/// Async controller coordinating [`TuiApp`] state, [`ControlClient`] REST calls, and live SSE streams.
///
/// Separated from TTY setup so integration tests can drive the full client + SSE + state loop
/// against a live `axum` daemon and render into `ratatui::backend::TestBackend`.
pub struct TuiController {
    client: ControlClient,
    pub app: TuiApp,
    active_stream: Option<BoxEventStream>,
    attached_run_id: Option<String>,
}

impl TuiController {
    pub fn new(client: ControlClient, initial_agent: Option<String>) -> Self {
        let label = format_endpoint_label(client.endpoint());
        Self {
            client,
            app: TuiApp::new(label, initial_agent),
            active_stream: None,
            attached_run_id: None,
        }
    }

    pub fn has_active_stream(&self) -> bool {
        self.active_stream.is_some()
    }

    pub fn attached_run_id(&self) -> Option<&str> {
        self.attached_run_id.as_deref()
    }

    /// Polls `/v1/health`, `/v1/runs`, `/v1/approvals`, and `/v1/runs/{selected}`,
    /// non-fatally recording transient connection failures and managing SSE attachment.
    pub async fn poll_daemon(&mut self) {
        let query = ListRunsQuery {
            limit: Some(100),
            ..Default::default()
        };

        let (health_res, runs_res, approvals_res) = tokio::join!(
            self.client.health(),
            self.client.list_runs(&query),
            self.client.list_approvals(),
        );

        let selection_changed = self.app.apply_poll_snapshot(
            health_res,
            runs_res.map(|r| r.runs),
            approvals_res.map(|a| a.approvals),
        );

        if let Some(selected_id) = self.app.selected_run_id.clone()
            && let Ok(detail) = self.client.get_run(&selected_id).await
        {
            self.app.apply_run_detail(detail);
        }

        if selection_changed || self.attached_run_id != self.app.selected_run_id {
            self.reattach_selected_stream(None).await;
        } else if self.active_stream.is_none()
            && self.app.is_online()
            && let Some(run) = self.app.selected_run()
            && !is_terminal_run_state(&run.state)
        {
            let after_seq = self.app.max_step_seq;
            self.reattach_selected_stream(after_seq).await;
        }

        self.drain_ready_stream_items(32);
    }

    /// Attaches (or detaches) the live SSE stream to match `self.app.selected_run_id`.
    pub async fn reattach_selected_stream(&mut self, after_seq: Option<i64>) {
        self.active_stream = None;
        let Some(run_id) = self.app.selected_run_id.clone() else {
            self.attached_run_id = None;
            return;
        };

        if let Ok(detail) = self.client.get_run(&run_id).await {
            self.app.apply_run_detail(detail);
        }

        match self.client.stream_run_events(&run_id, after_seq).await {
            Ok(stream) => {
                self.attached_run_id = Some(run_id);
                self.active_stream = Some(stream);
            }
            Err(err) => {
                self.attached_run_id = None;
                self.app.connection_error = Some(err.to_string());
            }
        }
    }

    /// Awaits the next item from the currently attached SSE stream (or pends indefinitely if none).
    pub async fn next_stream_item(&mut self) -> Option<Result<RunStreamEvent>> {
        match self.active_stream.as_mut() {
            Some(stream) => stream.next().await,
            None => std::future::pending().await,
        }
    }

    /// Processes an SSE stream item and drains up to 32 immediately buffered frames.
    pub fn handle_stream_item(&mut self, item: Option<Result<RunStreamEvent>>) {
        match item {
            Some(Ok(ev)) => {
                self.app.apply_stream_event(ev);
                self.drain_ready_stream_items(32);
            }
            Some(Err(_)) | None => {
                self.active_stream = None;
            }
        }
    }

    pub fn drain_ready_stream_items(&mut self, max_items: usize) {
        for _ in 0..max_items {
            let Some(stream) = self.active_stream.as_mut() else {
                break;
            };
            match stream.next().now_or_never() {
                Some(Some(Ok(ev))) => self.app.apply_stream_event(ev),
                Some(Some(Err(_))) | Some(None) => {
                    self.active_stream = None;
                    break;
                }
                None => break,
            }
        }
    }

    /// Feeds a key press into [`TuiApp::handle_key`] and executes any emitted [`TuiAction`].
    /// Returns `true` when the TUI should quit.
    pub async fn dispatch_key(&mut self, key: KeyEvent) -> bool {
        let action = self.app.handle_key(key);
        self.execute_action(action).await
    }

    /// Executes a [`TuiAction`] against `fenod`. Returns `true` when [`TuiAction::Quit`].
    pub async fn execute_action(&mut self, action: TuiAction) -> bool {
        match action {
            TuiAction::None => false,
            TuiAction::Quit => true,
            TuiAction::RefreshNow => {
                self.poll_daemon().await;
                if self.app.is_online() {
                    self.app.set_info_toast("Refreshed daemon state");
                } else if let Some(err) = self.app.connection_error.clone() {
                    self.app.set_error_toast(format!("Daemon offline: {err}"));
                }
                false
            }
            TuiAction::SelectStream(_) => {
                self.reattach_selected_stream(None).await;
                false
            }
            TuiAction::SubmitSteer { run_id, message } => {
                let req = SteerRequest {
                    author: "tui".to_string(),
                    message,
                };
                match self.client.steer_run(&run_id, &req).await {
                    Ok(resp) => {
                        self.app.set_info_toast(format!(
                            "Queued steering {} (run {})",
                            resp.steering_id, resp.run_state
                        ));
                    }
                    Err(err) => {
                        self.app.set_error_toast(format!("Steer failed: {err}"));
                    }
                }
                false
            }
            TuiAction::SubmitApproval {
                approval_id,
                decision,
                note,
            } => {
                let req = ApprovalDecisionRequest {
                    decision,
                    decided_by: "tui".to_string(),
                    note,
                };
                match self.client.decide_approval(&approval_id, &req).await {
                    Ok(resp) => {
                        self.app.remove_decided_approval(&approval_id);
                        self.app.set_info_toast(format!(
                            "Approval {} -> {} (run {})",
                            resp.approval_id, resp.decision, resp.run_state
                        ));
                        self.poll_daemon().await;
                    }
                    Err(err) => {
                        self.app
                            .set_error_toast(format!("Approval decision failed: {err}"));
                    }
                }
                false
            }
            TuiAction::SubmitCancel { run_id } => {
                match self.client.cancel_run(&run_id).await {
                    Ok(resp) => {
                        self.app.set_info_toast(format!(
                            "Cancelled run {} ({})",
                            resp.run_id, resp.state
                        ));
                        self.poll_daemon().await;
                    }
                    Err(err) => {
                        self.app.set_error_toast(format!("Cancel failed: {err}"));
                    }
                }
                false
            }
            TuiAction::SubmitTrigger {
                agent_id,
                mode,
                prompt,
            } => {
                let req = PostEventRequest {
                    agent_id: agent_id.clone(),
                    source: "cli".to_string(),
                    dedupe_key: None,
                    mode: Some(mode),
                    goal: Some(prompt.clone()),
                    payload: json!({ "prompt": prompt }),
                };
                match self.client.post_event(&req).await {
                    Ok(resp) => {
                        if let Some(new_run_id) = resp.run_id {
                            if self
                                .app
                                .agent_filter
                                .as_deref()
                                .is_some_and(|a| a != agent_id)
                            {
                                self.app.agent_filter = None;
                            }
                            self.app.run_filter = RunFilter::All;
                            self.app.select_run_id(Some(new_run_id.clone()));
                            self.poll_daemon().await;
                            self.app.set_info_toast(format!(
                                "Triggered run {new_run_id} ({agent_id}, {mode})"
                            ));
                        } else {
                            self.poll_daemon().await;
                            self.app.set_info_toast(format!(
                                "Submitted event {} (pending triage)",
                                resp.event_id
                            ));
                        }
                    }
                    Err(err) => {
                        self.app.set_error_toast(format!("Trigger failed: {err}"));
                    }
                }
                false
            }
        }
    }
}

/// Runs the interactive full-screen `feno tui` terminal dashboard until the user quits.
pub async fn run_tui(
    client: &ControlClient,
    refresh_ms: u64,
    initial_agent: Option<String>,
) -> Result<()> {
    let mut guard = TerminalGuard::enter()?;
    let mut controller = TuiController::new(client.clone(), initial_agent);

    controller.poll_daemon().await;

    let mut term_events = EventStream::new();
    let poll_interval = Duration::from_millis(refresh_ms.max(100));
    let mut ticker = tokio::time::interval(poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate initial tick since we already polled above.
    ticker.tick().await;

    loop {
        guard
            .terminal
            .draw(|frame| ui::render(frame, &mut controller.app))
            .context("failed drawing TUI frame")?;

        tokio::select! {
            maybe_term = term_events.next() => {
                match maybe_term {
                    Some(Ok(Event::Key(key))) => {
                        if key.kind == KeyEventKind::Press && controller.dispatch_key(key).await {
                            break;
                        }
                    }
                    Some(Ok(Event::Resize(_, _))) => {}
                    Some(Ok(_)) => {}
                    Some(Err(err)) => {
                        controller.app.set_error_toast(format!("Terminal input error: {err}"));
                    }
                    None => break,
                }
            }
            sse_item = controller.next_stream_item(), if controller.has_active_stream() => {
                controller.handle_stream_item(sse_item);
            }
            _ = ticker.tick() => {
                controller.poll_daemon().await;
            }
        }
    }

    Ok(())
}
