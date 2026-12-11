use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use clap::Parser;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use futures_util::StreamExt;
use feno::{
    Cli, Commands, ControlClient,
    tui::{
        TuiController,
        state::{FocusPane, ModalState, RunFilter, TuiAction},
        ui,
    },
};
use feno_protocol::{
    ApprovalDecisionRequest, ApprovalDecisionResponse, ApprovalDecisionValue, ApprovalItem,
    CancelRunResponse, CanonicalTurn, ContentBlock, HealthResponse, ListApprovalsResponse,
    ListRunsQuery, ListRunsResponse, PostEventRequest, PostEventResponse, Role, RunDetailResponse,
    RunEventsQuery, RunMode, RunStepDto, RunStreamEvent, RunSummary, SteerRequest, SteerResponse,
};
use ratatui::{Terminal, backend::TestBackend};
use serde_json::json;
use std::{
    collections::HashMap,
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};
use tempfile::TempDir;
use tokio::{net::UnixListener, sync::broadcast};

fn key(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::NONE)
}

fn ctrl_key(ch: char) -> KeyEvent {
    KeyEvent::new(KeyCode::Char(ch), KeyModifiers::CONTROL)
}

fn type_str(text: &str) -> Vec<KeyEvent> {
    text.chars().map(|ch| key(KeyCode::Char(ch))).collect()
}

fn render_screen_text(terminal: &mut Terminal<TestBackend>, controller: &mut TuiController) -> String {
    terminal
        .draw(|frame| ui::render(frame, &mut controller.app))
        .expect("TestBackend draw must succeed");

    let buf = terminal.backend().buffer();
    let area = buf.area;
    let mut lines = Vec::with_capacity(area.height as usize);
    for y in area.y..area.y + area.height {
        let mut row = String::with_capacity(area.width as usize);
        for x in area.x..area.x + area.width {
            row.push_str(buf[(x, y)].symbol());
        }
        lines.push(row);
    }
    lines.join("\n")
}

struct MockRunRecord {
    summary: RunSummary,
    steps: Vec<(RunStepDto, i64, i64, i64)>,
    approvals: Vec<ApprovalItem>,
    queued_steering: Vec<String>,
}

struct MockTuiDaemon {
    next_id: u64,
    agents: Vec<String>,
    runs: HashMap<String, MockRunRecord>,
    tx: broadcast::Sender<RunStreamEvent>,
}

impl MockTuiDaemon {
    fn seeded() -> Self {
        let (tx, _) = broadcast::channel(256);
        let mut runs = HashMap::new();

        // Run 1: RUNNING on core-maintainer
        let r1_id = "run_0001".to_string();
        let r1_step = RunStepDto {
            run_id: r1_id.clone(),
            seq: 1,
            kind: "ASSISTANT".into(),
            model_id: Some("qwen3-coder".into()),
            turn: CanonicalTurn {
                role: Role::Assistant,
                blocks: vec![
                    ContentBlock::Reasoning {
                        text: "Inspecting proxy DNS validation rules".into(),
                        signature: None,
                    },
                    ContentBlock::ToolUse {
                        id: "call_rg_1".into(),
                        name: "search.ripgrep".into(),
                        input: json!({ "pattern": "allowlist" }),
                    },
                ],
            },
            duration_ms: Some(215),
            created_at: 1_700_000_001,
        };
        runs.insert(
            r1_id.clone(),
            MockRunRecord {
                summary: RunSummary {
                    id: r1_id,
                    agent_id: "core-maintainer".into(),
                    trigger_event_id: Some("evt_0001".into()),
                    mode: "readonly".into(),
                    state: "RUNNING".into(),
                    goal_summary: "Audit proxy DNS rebinding protections".into(),
                    repo_id: Some("feno".into()),
                    worktree_branch: Some("main".into()),
                    worktree_head_sha: Some("abc123456789".into()),
                    step_count: 1,
                    prompt_tokens: 2000,
                    cached_tokens: 1600,
                    completion_tokens: 80,
                    updated_at: 1_700_000_002,
                },
                steps: vec![(r1_step, 2000, 1600, 80)],
                approvals: Vec::new(),
                queued_steering: Vec::new(),
            },
        );

        // Run 2: WAITING_APPROVAL on sec-auditor with diff_preview
        let r2_id = "run_0002".to_string();
        let r2_step = RunStepDto {
            run_id: r2_id.clone(),
            seq: 1,
            kind: "ASSISTANT".into(),
            model_id: Some("claude-sonnet-4".into()),
            turn: CanonicalTurn {
                role: Role::Assistant,
                blocks: vec![
                    ContentBlock::Reasoning {
                        text: "Ready to push hardened firewall branch".into(),
                        signature: None,
                    },
                    ContentBlock::ToolUse {
                        id: "call_push_2".into(),
                        name: "git.remote.push_branch".into(),
                        input: json!({ "branch": "sec/hardening" }),
                    },
                ],
            },
            duration_ms: Some(340),
            created_at: 1_700_000_010,
        };
        let r2_appr = ApprovalItem {
            id: "appr_0001".into(),
            run_id: r2_id.clone(),
            agent_id: Some("sec-auditor".into()),
            step_seq: 1,
            tool_use_id: "call_push_2".into(),
            tool_name: "git.remote.push_branch".into(),
            tool_args: json!({ "branch": "sec/hardening" }),
            risk_summary: "Pushes branch sec/hardening to origin".into(),
            decision: "PENDING".into(),
            decision_note: None,
            decided_by: None,
            decided_at: None,
            expires_at: 1_700_090_000,
            diff_preview: Some(
                "@@ -10,3 +10,4 @@\n-let allow_raw_ip = true;\n+let allow_raw_ip = false;\n"
                    .into(),
            ),
        };
        runs.insert(
            r2_id.clone(),
            MockRunRecord {
                summary: RunSummary {
                    id: r2_id,
                    agent_id: "sec-auditor".into(),
                    trigger_event_id: Some("evt_0002".into()),
                    mode: "mutating".into(),
                    state: "WAITING_APPROVAL".into(),
                    goal_summary: "Harden proxy IP literal rejection".into(),
                    repo_id: Some("feno".into()),
                    worktree_branch: Some("sec/hardening".into()),
                    worktree_head_sha: Some("feedface9988".into()),
                    step_count: 1,
                    prompt_tokens: 1000,
                    cached_tokens: 750,
                    completion_tokens: 60,
                    updated_at: 1_700_000_011,
                },
                steps: vec![(r2_step, 1000, 750, 60)],
                approvals: vec![r2_appr],
                queued_steering: Vec::new(),
            },
        );

        // Run 3: COMPLETED historical run
        let r3_id = "run_0003".to_string();
        let r3_step = RunStepDto {
            run_id: r3_id.clone(),
            seq: 1,
            kind: "ASSISTANT".into(),
            model_id: Some("qwen3-coder".into()),
            turn: CanonicalTurn::assistant_text("Nightly workspace check passed cleanly."),
            duration_ms: Some(120),
            created_at: 1_700_000_000,
        };
        runs.insert(
            r3_id.clone(),
            MockRunRecord {
                summary: RunSummary {
                    id: r3_id,
                    agent_id: "core-maintainer".into(),
                    trigger_event_id: Some("evt_0000".into()),
                    mode: "readonly".into(),
                    state: "COMPLETED".into(),
                    goal_summary: "Nightly cargo test verification".into(),
                    repo_id: Some("feno".into()),
                    worktree_branch: Some("main".into()),
                    worktree_head_sha: Some("112233445566".into()),
                    step_count: 1,
                    prompt_tokens: 1000,
                    cached_tokens: 900,
                    completion_tokens: 40,
                    updated_at: 1_700_000_000,
                },
                steps: vec![(r3_step, 1000, 900, 40)],
                approvals: Vec::new(),
                queued_steering: Vec::new(),
            },
        );

        Self {
            next_id: 10,
            agents: vec!["core-maintainer".into(), "sec-auditor".into()],
            runs,
            tx,
        }
    }

    fn alloc_id(&mut self, prefix: &str) -> String {
        let out = format!("{prefix}_{:04}", self.next_id);
        self.next_id += 1;
        out
    }
}

type SharedMockDaemon = Arc<Mutex<MockTuiDaemon>>;

fn build_mock_router(state: SharedMockDaemon) -> Router {
    Router::new()
        .route("/v1/health", get(handle_health))
        .route("/v1/events", post(handle_post_event))
        .route("/v1/runs", get(handle_list_runs))
        .route("/v1/runs/{id}", get(handle_get_run))
        .route("/v1/runs/{id}/events", get(handle_run_events))
        .route("/v1/runs/{id}/steer", post(handle_steer_run))
        .route("/v1/runs/{id}/cancel", post(handle_cancel_run))
        .route("/v1/approvals", get(handle_list_approvals))
        .route("/v1/approvals/{id}/decide", post(handle_decide_approval))
        .with_state(state)
}

async fn handle_health(State(daemon): State<SharedMockDaemon>) -> Json<HealthResponse> {
    let guard = daemon.lock().unwrap();
    let running_runs = guard
        .runs
        .values()
        .filter(|r| matches!(r.summary.state.as_str(), "RUNNING" | "WAITING_APPROVAL"))
        .count();

    Json(HealthResponse {
        status: "ok".into(),
        uptime_ms: 185_000,
        wal_ok: true,
        active_primary_crofts: 1,
        active_ephemeral_crofts: 2,
        running_runs,
        agents: guard.agents.clone(),
    })
}

async fn handle_list_runs(
    State(daemon): State<SharedMockDaemon>,
    Query(query): Query<ListRunsQuery>,
) -> Json<ListRunsResponse> {
    let guard = daemon.lock().unwrap();
    let mut runs: Vec<RunSummary> = guard
        .runs
        .values()
        .map(|r| r.summary.clone())
        .filter(|r| {
            query
                .agent_id
                .as_deref()
                .is_none_or(|a| r.agent_id == a)
                && query.state.as_deref().is_none_or(|s| r.state == s)
                && query.mode.as_deref().is_none_or(|m| r.mode == m)
        })
        .collect();
    runs.sort_by(|a, b| a.id.cmp(&b.id));
    Json(ListRunsResponse {
        runs,
        next_cursor: None,
    })
}

async fn handle_get_run(
    State(daemon): State<SharedMockDaemon>,
    Path(run_id): Path<String>,
) -> Response {
    let guard = daemon.lock().unwrap();
    let Some(rec) = guard.runs.get(&run_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "run not found" })),
        )
            .into_response();
    };
    let ratio = if rec.summary.prompt_tokens > 0 {
        rec.summary.cached_tokens as f64 / rec.summary.prompt_tokens as f64
    } else {
        0.0
    };
    let pending_approvals = rec
        .approvals
        .iter()
        .filter(|a| a.decision == "PENDING")
        .cloned()
        .collect();

    Json(RunDetailResponse {
        run: rec.summary.clone(),
        cache_hit_ratio: ratio,
        pending_approvals,
    })
    .into_response()
}

async fn handle_run_events(
    State(daemon): State<SharedMockDaemon>,
    Path(run_id): Path<String>,
    Query(query): Query<RunEventsQuery>,
) -> Response {
    let (replay_events, is_terminal, rx) = {
        let guard = daemon.lock().unwrap();
        let Some(rec) = guard.runs.get(&run_id) else {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "run not found" })),
            )
                .into_response();
        };

        let after_seq = query.after_seq.unwrap_or(0);
        let mut replay = Vec::new();
        for (step, pt, ct, ot) in &rec.steps {
            if step.seq > after_seq {
                replay.push(RunStreamEvent::StepCommitted {
                    step: step.clone(),
                    prompt_tokens: *pt,
                    cached_tokens: *ct,
                    completion_tokens: *ot,
                });
            }
        }
        for appr in &rec.approvals {
            if appr.decision == "PENDING" && appr.step_seq > after_seq {
                replay.push(RunStreamEvent::ApprovalRequested {
                    approval: appr.clone(),
                });
            }
        }
        replay.push(RunStreamEvent::StateChanged {
            run_id: run_id.clone(),
            state: rec.summary.state.clone(),
            updated_at: rec.summary.updated_at,
        });

        let term = matches!(
            rec.summary.state.as_str(),
            "COMPLETED" | "FAILED" | "CANCELLED"
        );
        (replay, term, guard.tx.subscribe())
    };

    let replay_stream = futures_util::stream::iter(replay_events.into_iter().map(|ev| {
        Ok::<Event, Infallible>(
            Event::default()
                .event(ev.event_name())
                .data(serde_json::to_string(&ev).unwrap()),
        )
    }));

    if is_terminal {
        return Sse::new(replay_stream).into_response();
    }

    let live_stream = futures_util::stream::unfold((rx, run_id), |(mut rx, run_id)| async move {
        loop {
            match rx.recv().await {
                Ok(ev) if ev.run_id() == run_id => {
                    let sse_ev = Event::default()
                        .event(ev.event_name())
                        .data(serde_json::to_string(&ev).unwrap());
                    return Some((Ok::<Event, Infallible>(sse_ev), (rx, run_id)));
                }
                Ok(_) => continue,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });

    Sse::new(replay_stream.chain(live_stream))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

async fn handle_post_event(
    State(daemon): State<SharedMockDaemon>,
    Json(req): Json<PostEventRequest>,
) -> impl IntoResponse {
    let mut guard = daemon.lock().unwrap();
    let event_id = guard.alloc_id("evt");
    let run_id = guard.alloc_id("run");
    let appr_id = guard.alloc_id("appr");
    let mode_str = req
        .mode
        .map(|m| m.as_str().to_string())
        .unwrap_or_else(|| "readonly".into());
    let goal = req.goal.unwrap_or_else(|| "triggered from tui".into());

    let step1 = RunStepDto {
        run_id: run_id.clone(),
        seq: 1,
        kind: "ASSISTANT".into(),
        model_id: Some("claude-sonnet-4".into()),
        turn: CanonicalTurn {
            role: Role::Assistant,
            blocks: vec![
                ContentBlock::Reasoning {
                    text: format!("Working on triggered task: {goal}"),
                    signature: None,
                },
                ContentBlock::ToolUse {
                    id: "call_trig_1".into(),
                    name: "scm.open_pull_request".into(),
                    input: json!({ "title": goal }),
                },
            ],
        },
        duration_ms: Some(250),
        created_at: 1_700_000_100,
    };

    let approval = ApprovalItem {
        id: appr_id,
        run_id: run_id.clone(),
        agent_id: Some(req.agent_id.clone()),
        step_seq: 1,
        tool_use_id: "call_trig_1".into(),
        tool_name: "scm.open_pull_request".into(),
        tool_args: json!({ "title": goal }),
        risk_summary: "Opens upstream pull request".into(),
        decision: "PENDING".into(),
        decision_note: None,
        decided_by: None,
        decided_at: None,
        expires_at: 1_700_099_999,
        diff_preview: Some("@@ -1,1 +1,2 @@\n+Added troubleshooting docs\n".into()),
    };

    let summary = RunSummary {
        id: run_id.clone(),
        agent_id: req.agent_id,
        trigger_event_id: Some(event_id.clone()),
        mode: mode_str,
        state: "WAITING_APPROVAL".into(),
        goal_summary: goal,
        repo_id: Some("feno".into()),
        worktree_branch: Some("feno/docs-pr".into()),
        worktree_head_sha: Some("cafe12345678".into()),
        step_count: 1,
        prompt_tokens: 1500,
        cached_tokens: 1200,
        completion_tokens: 75,
        updated_at: 1_700_000_101,
    };

    guard.runs.insert(
        run_id.clone(),
        MockRunRecord {
            summary,
            steps: vec![(step1, 1500, 1200, 75)],
            approvals: vec![approval],
            queued_steering: Vec::new(),
        },
    );

    (
        StatusCode::ACCEPTED,
        Json(PostEventResponse {
            event_id,
            deduplicated: false,
            run_id: Some(run_id),
        }),
    )
}

async fn handle_steer_run(
    State(daemon): State<SharedMockDaemon>,
    Path(run_id): Path<String>,
    Json(req): Json<SteerRequest>,
) -> Response {
    let mut guard = daemon.lock().unwrap();
    let steer_id = guard.alloc_id("steer");
    let tx = guard.tx.clone();
    let Some(rec) = guard.runs.get_mut(&run_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    rec.queued_steering.push(req.message.clone());
    let run_state = rec.summary.state.clone();

    let _ = tx.send(RunStreamEvent::SteeringQueued {
        run_id,
        steering_id: steer_id.clone(),
        author: req.author,
        message: req.message,
        created_at: 1_700_000_200,
    });

    Json(SteerResponse {
        steering_id: steer_id,
        run_state,
    })
    .into_response()
}

async fn handle_cancel_run(
    State(daemon): State<SharedMockDaemon>,
    Path(run_id): Path<String>,
) -> Response {
    let mut guard = daemon.lock().unwrap();
    let tx = guard.tx.clone();
    let Some(rec) = guard.runs.get_mut(&run_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    rec.summary.state = "CANCELLED".into();
    for a in &mut rec.approvals {
        if a.decision == "PENDING" {
            a.decision = "CANCELLED".into();
        }
    }
    let _ = tx.send(RunStreamEvent::StateChanged {
        run_id: run_id.clone(),
        state: "CANCELLED".into(),
        updated_at: 1_700_000_300,
    });

    Json(CancelRunResponse {
        run_id,
        state: "CANCELLED".into(),
    })
    .into_response()
}

async fn handle_list_approvals(
    State(daemon): State<SharedMockDaemon>,
) -> Json<ListApprovalsResponse> {
    let guard = daemon.lock().unwrap();
    let mut approvals: Vec<ApprovalItem> = guard
        .runs
        .values()
        .flat_map(|r| r.approvals.iter())
        .filter(|a| a.decision == "PENDING")
        .cloned()
        .collect();
    approvals.sort_by(|a, b| a.id.cmp(&b.id));
    Json(ListApprovalsResponse { approvals })
}

async fn handle_decide_approval(
    State(daemon): State<SharedMockDaemon>,
    Path(approval_id): Path<String>,
    Json(req): Json<ApprovalDecisionRequest>,
) -> Response {
    let mut guard = daemon.lock().unwrap();
    let tx = guard.tx.clone();

    let found_run_id = guard.runs.iter().find_map(|(rid, rec)| {
        rec.approvals
            .iter()
            .any(|a| a.id == approval_id)
            .then(|| rid.clone())
    });

    let Some(run_id) = found_run_id else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let rec = guard.runs.get_mut(&run_id).unwrap();
    let tool_use_id = {
        let appr = rec
            .approvals
            .iter_mut()
            .find(|a| a.id == approval_id)
            .unwrap();
        appr.decision = req.decision.as_str().to_string();
        appr.decided_by = Some(req.decided_by);
        appr.decision_note = req.note.clone();
        appr.decided_at = Some(1_700_000_400);
        appr.tool_use_id.clone()
    };

    let mut blocks = Vec::new();
    match req.decision {
        ApprovalDecisionValue::Approved => {
            blocks.push(ContentBlock::ToolResult {
                tool_use_id,
                content: "Approved tool completed cleanly".into(),
                is_error: false,
            });
        }
        ApprovalDecisionValue::Denied => {
            let reason = req.note.unwrap_or_else(|| "denied".into());
            blocks.push(ContentBlock::ToolResult {
                tool_use_id,
                content: format!("USER_DENIED_ACTION: {reason}"),
                is_error: true,
            });
        }
    }

    for note in rec.queued_steering.drain(..) {
        blocks.push(ContentBlock::Text {
            text: format!("[USER STEERING]: {note}"),
        });
    }

    let step2 = RunStepDto {
        run_id: run_id.clone(),
        seq: 2,
        kind: "TOOL_RESULT".into(),
        model_id: None,
        turn: CanonicalTurn {
            role: Role::User,
            blocks,
        },
        duration_ms: Some(25),
        created_at: 1_700_000_401,
    };

    rec.steps.push((step2.clone(), 2000, 1600, 100));
    rec.summary.step_count = 2;
    rec.summary.state = "COMPLETED".into();
    rec.summary.updated_at = 1_700_000_402;

    let _ = tx.send(RunStreamEvent::StepCommitted {
        step: step2,
        prompt_tokens: 2000,
        cached_tokens: 1600,
        completion_tokens: 100,
    });
    let _ = tx.send(RunStreamEvent::StateChanged {
        run_id: run_id.clone(),
        state: "COMPLETED".into(),
        updated_at: 1_700_000_402,
    });

    Json(ApprovalDecisionResponse {
        approval_id,
        run_id,
        decision: req.decision.as_str().to_string(),
        run_state: "COMPLETED".into(),
    })
    .into_response()
}

async fn pump_sse_until<F>(controller: &mut TuiController, mut predicate: F)
where
    F: FnMut(&TuiController) -> bool,
{
    tokio::time::timeout(Duration::from_secs(3), async {
        while !predicate(controller) {
            let item = controller.next_stream_item().await;
            controller.handle_stream_item(item);
        }
    })
    .await
    .expect("timed out waiting for expected SSE state in TuiController");
}

#[test]
fn cli_parses_tui_subcommand_defaults_and_flags() {
    let default_cli = Cli::try_parse_from(["feno", "tui"]).unwrap();
    assert!(matches!(
        default_cli.command,
        Commands::Tui {
            refresh_ms: 1500,
            agent: None
        }
    ));

    let custom_cli = Cli::try_parse_from([
        "feno",
        "--socket",
        "/tmp/custom.sock",
        "tui",
        "--refresh-ms",
        "500",
        "--agent",
        "sec-auditor",
    ])
    .unwrap();
    match custom_cli.command {
        Commands::Tui { refresh_ms, agent } => {
            assert_eq!(refresh_ms, 500);
            assert_eq!(agent.as_deref(), Some("sec-auditor"));
        }
        other => panic!("expected Commands::Tui, got {other:?}"),
    }
}

#[tokio::test]
async fn tui_offline_recovery_and_tiny_resize_safety() {
    let tmp = TempDir::new().unwrap();
    let sock_path = tmp.path().join("control.sock");
    let client = ControlClient::unix(&sock_path);

    let mut controller = TuiController::new(client, None);
    let mut terminal = Terminal::new(TestBackend::new(120, 36)).unwrap();

    // 1. Poll before daemon is bound -> non-fatal OFFLINE banner!
    controller.poll_daemon().await;
    assert!(!controller.app.is_online());
    assert!(controller.app.connection_error.is_some());

    let offline_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(offline_screen.contains("OFFLINE"));

    // 2. Bind live axum UnixListener daemon and press `r` (RefreshNow) -> auto-recovers to ONLINE!
    let daemon: SharedMockDaemon = Arc::new(Mutex::new(MockTuiDaemon::seeded()));
    let listener = UnixListener::bind(&sock_path).unwrap();
    let app = build_mock_router(daemon);
    let server_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let should_quit = controller.dispatch_key(key(KeyCode::Char('r'))).await;
    assert!(!should_quit);
    assert!(controller.app.is_online());
    assert_eq!(controller.attached_run_id(), Some("run_0001"));

    pump_sse_until(&mut controller, |c| !c.app.stream_events.is_empty()).await;

    let online_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(online_screen.contains("ONLINE"));
    assert!(online_screen.contains("WAL:OK"));
    assert!(online_screen.contains("Primary: 1  Ephemeral: 2"));
    assert!(online_screen.contains("KV: 81.2%"));
    assert!(online_screen.contains("[1:All (3)]"));
    assert!(online_screen.contains("[3:Approvals (1)]"));
    assert!(online_screen.contains("search.ripgrep"));

    // 3. Verify tiny (40x12) and ultra-tiny (12x4) viewports render cleanly without panicking,
    //    even with modals open!
    for &(w, h) in &[(80, 24), (40, 12), (12, 4)] {
        let mut tiny_term = Terminal::new(TestBackend::new(w, h)).unwrap();
        let _ = render_screen_text(&mut tiny_term, &mut controller);

        // Open Help modal on tiny viewport and draw
        controller.app.handle_key(key(KeyCode::Char('?')));
        assert!(matches!(controller.app.modal, Some(ModalState::Help)));
        let _ = render_screen_text(&mut tiny_term, &mut controller);
        controller.app.handle_key(key(KeyCode::Esc));
        assert!(controller.app.modal.is_none());
    }

    server_task.abort();
}

#[tokio::test]
async fn tui_end_to_end_live_unix_workflows_and_rendering() {
    let tmp = TempDir::new().unwrap();
    let sock_path = tmp.path().join("control.sock");

    let daemon: SharedMockDaemon = Arc::new(Mutex::new(MockTuiDaemon::seeded()));
    let listener = UnixListener::bind(&sock_path).unwrap();
    let router = build_mock_router(daemon.clone());
    let server_task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let client = ControlClient::unix(&sock_path);
    let mut controller = TuiController::new(client, None);
    let mut terminal = Terminal::new(TestBackend::new(130, 38)).unwrap();

    controller.poll_daemon().await;
    assert_eq!(controller.app.selected_run_id.as_deref(), Some("run_0001"));
    assert_eq!(controller.attached_run_id(), Some("run_0001"));

    pump_sse_until(&mut controller, |c| !c.app.stream_events.is_empty()).await;

    // 1. Navigate down (`j`) in RunsList -> switches selection and SSE stream to `run_0002` (`WAITING_APPROVAL`)!
    controller.dispatch_key(key(KeyCode::Char('j'))).await;
    assert_eq!(controller.app.selected_run_id.as_deref(), Some("run_0002"));
    assert_eq!(controller.attached_run_id(), Some("run_0002"));

    pump_sse_until(&mut controller, |c| {
        c.app.stream_events.iter().any(|ev| {
            matches!(
                ev,
                RunStreamEvent::ApprovalRequested { approval } if approval.id == "appr_0001"
            )
        })
    })
    .await;

    let appr_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(appr_screen.contains("!APPROVAL"));
    assert!(appr_screen.contains("APPROVAL REQUIRED: appr_0001"));
    assert!(appr_screen.contains("git.remote.push_branch"));
    assert!(appr_screen.contains("sec/hardening"));
    assert!(appr_screen.contains("+let allow_raw_ip = false;"));
    assert!(appr_screen.contains("[a] Approve"));
    assert!(appr_screen.contains("[d] Deny"));
    assert!(appr_screen.contains("75.0% KV-hit"));

    // 2. Test `Tab` pane focus switching & `f` follow toggle
    assert_eq!(controller.app.focus, FocusPane::RunsList);
    controller.dispatch_key(key(KeyCode::Tab)).await;
    assert_eq!(controller.app.focus, FocusPane::StreamInspector);
    controller.dispatch_key(key(KeyCode::Char('f'))).await;
    assert!(!controller.app.follow_tail);
    let paused_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(paused_screen.contains("[PAUSED]"));
    controller.dispatch_key(key(KeyCode::Char('G'))).await;
    assert!(controller.app.follow_tail);
    controller.dispatch_key(key(KeyCode::BackTab)).await;
    assert_eq!(controller.app.focus, FocusPane::RunsList);

    // 3. Test `1..4` filter hotkeys
    controller.dispatch_key(key(KeyCode::Char('3'))).await;
    assert_eq!(controller.app.run_filter, RunFilter::WaitingApproval);
    assert_eq!(controller.app.filtered_runs().len(), 1);
    assert_eq!(controller.app.selected_run_id.as_deref(), Some("run_0002"));

    controller.dispatch_key(key(KeyCode::Char('4'))).await;
    assert_eq!(controller.app.run_filter, RunFilter::Finished);
    assert_eq!(controller.app.selected_run_id.as_deref(), Some("run_0003"));
    pump_sse_until(&mut controller, |c| !c.app.stream_events.is_empty()).await;
    let done_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(done_screen.contains("Nightly workspace check passed cleanly."));

    // Switch back to All (`1`) and re-select `run_0002`
    controller.dispatch_key(key(KeyCode::Char('1'))).await;
    assert_eq!(controller.app.run_filter, RunFilter::All);
    controller.dispatch_key(key(KeyCode::Char('g'))).await;
    controller.dispatch_key(key(KeyCode::Char('j'))).await;
    assert_eq!(controller.app.selected_run_id.as_deref(), Some("run_0002"));
    pump_sse_until(&mut controller, |c| !c.app.stream_events.is_empty()).await;

    // 4. Steer Modal (`s`) with inline editing (`Ctrl+u`, `Backspace`, cursor navigation) -> `POST /v1/runs/run_0002/steer`
    controller.dispatch_key(key(KeyCode::Char('s'))).await;
    assert!(matches!(controller.app.modal, Some(ModalState::Steer { .. })));
    for ev in type_str("draft text") {
        controller.dispatch_key(ev).await;
    }
    controller.dispatch_key(ctrl_key('u')).await;
    for ev in type_str("Keep diff minimalX") {
        controller.dispatch_key(ev).await;
    }
    controller.dispatch_key(key(KeyCode::Backspace)).await;

    let steer_modal_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(steer_modal_screen.contains("Steer Run: run_0002"));
    assert!(steer_modal_screen.contains("Keep diff minimal"));

    controller.dispatch_key(key(KeyCode::Enter)).await;
    assert!(controller.app.modal.is_none());

    pump_sse_until(&mut controller, |c| {
        c.app.stream_events.iter().any(|ev| {
            matches!(
                ev,
                RunStreamEvent::SteeringQueued { message, .. } if message == "Keep diff minimal"
            )
        })
    })
    .await;

    let steered_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(steered_screen.contains("[steering queued]"));
    assert!(steered_screen.contains("Keep diff minimal"));

    // 5. Deny Modal (`d`): validate non-empty reason note on `Enter`, then submit `DENIED`!
    controller.dispatch_key(key(KeyCode::Char('d'))).await;
    assert!(matches!(controller.app.modal, Some(ModalState::Deny { .. })));

    // Empty Enter must NOT close modal and must show validation toast!
    controller.dispatch_key(key(KeyCode::Enter)).await;
    assert!(matches!(controller.app.modal, Some(ModalState::Deny { .. })));
    let deny_err_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(deny_err_screen.contains("Deny requires a non-empty reason note"));

    for ev in type_str("Target branch sec/v2 instead") {
        controller.dispatch_key(ev).await;
    }
    controller.dispatch_key(key(KeyCode::Enter)).await;
    assert!(controller.app.modal.is_none());

    pump_sse_until(&mut controller, |c| {
        c.app.stream_events.iter().any(|ev| {
            matches!(
                ev,
                RunStreamEvent::StateChanged { state, .. } if state == "COMPLETED"
            )
        })
    })
    .await;

    let post_deny_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(post_deny_screen.contains("USER_DENIED_ACTION: Target branch sec/v2 instead"));
    assert!(post_deny_screen.contains("[USER STEERING]: Keep diff minimal"));

    // 6. Trigger Modal (`t`): cycle agent (`Down`), toggle mode `readonly` -> `mutating` (`Tab`),
    //    type prompt, submit `POST /v1/events`, auto-select newly created run, then Approve (`a`)!
    controller.dispatch_key(key(KeyCode::Char('t'))).await;
    assert!(matches!(
        controller.app.modal,
        Some(ModalState::Trigger {
            mode: RunMode::Readonly,
            ..
        })
    ));

    // Toggle mode to `mutating` via `Tab` and cycle agent via `Up`
    controller.dispatch_key(key(KeyCode::Tab)).await;
    controller.dispatch_key(key(KeyCode::Up)).await;
    for ev in type_str("Open docs PR") {
        controller.dispatch_key(ev).await;
    }

    let trig_modal_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(trig_modal_screen.contains("Trigger New Agent Run"));
    assert!(trig_modal_screen.contains("mutating"));
    assert!(trig_modal_screen.contains("Open docs PR"));

    controller.dispatch_key(key(KeyCode::Enter)).await;
    assert!(controller.app.modal.is_none());

    let triggered_run_id = controller
        .app
        .selected_run_id
        .clone()
        .expect("newly triggered run should be selected");
    assert!(triggered_run_id.starts_with("run_"));
    assert_eq!(
        controller.attached_run_id(),
        Some(triggered_run_id.as_str())
    );

    pump_sse_until(&mut controller, |c| {
        c.app.stream_events.iter().any(|ev| {
            matches!(ev, RunStreamEvent::ApprovalRequested { .. })
        })
    })
    .await;

    // Approve (`a`) the newly triggered run's PR tool call with an audit note!
    controller.dispatch_key(key(KeyCode::Char('a'))).await;
    assert!(matches!(
        controller.app.modal,
        Some(ModalState::Approve { .. })
    ));
    for ev in type_str("Ship it") {
        controller.dispatch_key(ev).await;
    }
    controller.dispatch_key(key(KeyCode::Enter)).await;
    assert!(controller.app.modal.is_none());

    pump_sse_until(&mut controller, |c| {
        c.app.stream_events.iter().any(|ev| {
            matches!(
                ev,
                RunStreamEvent::StepCommitted { step, .. } if step.seq == 2
            )
        })
    })
    .await;

    let approved_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(approved_screen.contains("Approved tool completed cleanly"));

    // 7. Cancel Modal (`c`): select active `run_0001` (`RUNNING`), press `c`, confirm with `y` -> `CANCELLED`!
    controller.dispatch_key(key(KeyCode::Char('g'))).await;
    assert_eq!(controller.app.selected_run_id.as_deref(), Some("run_0001"));

    controller.dispatch_key(key(KeyCode::Char('c'))).await;
    assert!(matches!(
        controller.app.modal,
        Some(ModalState::CancelConfirm { .. })
    ));
    let cancel_modal_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(cancel_modal_screen.contains("Confirm Run Cancellation"));

    // Test dismissing with `n`, then reopening and confirming with `y`
    controller.dispatch_key(key(KeyCode::Char('n'))).await;
    assert!(controller.app.modal.is_none());

    controller.dispatch_key(key(KeyCode::Char('c'))).await;
    controller.dispatch_key(key(KeyCode::Char('y'))).await;
    assert!(controller.app.modal.is_none());
    assert_eq!(
        controller.app.selected_run().map(|r| r.state.as_str()),
        Some("CANCELLED")
    );

    // 8. Help overlay (`?`) and Quit (`q` / `Ctrl+c`)
    controller.dispatch_key(key(KeyCode::Char('?'))).await;
    assert!(matches!(controller.app.modal, Some(ModalState::Help)));
    let help_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(help_screen.contains("Keyboard Shortcuts"));
    // Pressing `q` while Help is open closes Help rather than quitting immediately!
    let quit_from_help = controller.dispatch_key(key(KeyCode::Char('q'))).await;
    assert!(!quit_from_help);
    assert!(controller.app.modal.is_none());

    // Pressing `q` on main dashboard emits `TuiAction::Quit`!
    assert_eq!(
        controller.app.handle_key(key(KeyCode::Char('q'))),
        TuiAction::Quit
    );
    assert_eq!(controller.app.handle_key(ctrl_key('c')), TuiAction::Quit);

    server_task.abort();
}

#[test]
fn pure_state_machine_dedup_global_approval_fallback_and_text_editor() {
    use feno::tui::state::{TextInput, TuiApp};

    // 1. UTF-8 TextInput cursor movement, Delete, Backspace, Home, End, Ctrl+u
    let mut input = TextInput::new("café");
    assert_eq!(input.cursor_chars(), 4);
    input.handle_key(key(KeyCode::Left));
    input.handle_key(key(KeyCode::Char('X')));
    assert_eq!(input.as_str(), "cafXé");
    input.handle_key(key(KeyCode::Home));
    input.handle_key(key(KeyCode::Delete));
    assert_eq!(input.as_str(), "afXé");
    input.handle_key(key(KeyCode::End));
    input.handle_key(key(KeyCode::Backspace));
    assert_eq!(input.as_str(), "afX");
    input.handle_key(ctrl_key('u'));
    assert_eq!(input.as_str(), "");

    // 2. Trigger modal with zero discovered agents allows custom agent typing + Ctrl+e + Ctrl+t
    let mut app = TuiApp::new("unix:/tmp/feno.sock", None);
    app.handle_key(key(KeyCode::Char('t')));
    for ev in type_str("custom-agent") {
        app.handle_key(ev);
    }
    // Switch to prompt editing via Ctrl+e and toggle mode via Ctrl+t
    app.handle_key(ctrl_key('e'));
    app.handle_key(ctrl_key('t'));
    for ev in type_str("Fix flaky test") {
        app.handle_key(ev);
    }
    let trig_action = app.handle_key(key(KeyCode::Enter));
    assert_eq!(
        trig_action,
        TuiAction::SubmitTrigger {
            agent_id: "custom-agent".into(),
            mode: RunMode::Mutating,
            prompt: "Fix flaky test".into(),
        }
    );

    // 3. Global pending approval fallback when selected run has no pending approval,
    //    plus StepCommitted deduplication by `step.seq` and viewport scroll keys.
    let run_a = RunSummary {
        id: "run_a".into(),
        agent_id: "alpha".into(),
        trigger_event_id: None,
        mode: "readonly".into(),
        state: "RUNNING".into(),
        goal_summary: "Check logs".into(),
        repo_id: None,
        worktree_branch: None,
        worktree_head_sha: None,
        step_count: 1,
        prompt_tokens: 500,
        cached_tokens: 400,
        completion_tokens: 30,
        updated_at: 100,
    };
    let run_b = RunSummary {
        id: "run_b".into(),
        agent_id: "beta".into(),
        trigger_event_id: None,
        mode: "mutating".into(),
        state: "WAITING_APPROVAL".into(),
        goal_summary: "Push tag".into(),
        repo_id: None,
        worktree_branch: None,
        worktree_head_sha: None,
        step_count: 1,
        prompt_tokens: 500,
        cached_tokens: 400,
        completion_tokens: 30,
        updated_at: 101,
    };
    let global_appr = ApprovalItem {
        id: "appr_global_1".into(),
        run_id: "run_b".into(),
        agent_id: Some("beta".into()),
        step_seq: 1,
        tool_use_id: "call_9".into(),
        tool_name: "git.remote.push_branch".into(),
        tool_args: json!({"branch": "release"}),
        risk_summary: "Pushes release branch".into(),
        decision: "PENDING".into(),
        decision_note: None,
        decided_by: None,
        decided_at: None,
        expires_at: 99999,
        diff_preview: None,
    };

    let changed = app.apply_poll_snapshot(
        Ok(HealthResponse {
            status: "ok".into(),
            uptime_ms: 5000,
            wal_ok: true,
            active_primary_crofts: 1,
            active_ephemeral_crofts: 1,
            running_runs: 2,
            agents: vec!["alpha".into(), "beta".into()],
        }),
        Ok(vec![run_a, run_b]),
        Ok(vec![global_appr]),
    );
    assert!(changed);
    assert_eq!(app.selected_run_id.as_deref(), Some("run_a"));

    // Pressing `a` while `run_a` (no pending approvals) is selected targets `appr_global_1`!
    app.handle_key(key(KeyCode::Char('a')));
    let appr_action = app.handle_key(key(KeyCode::Enter));
    assert_eq!(
        appr_action,
        TuiAction::SubmitApproval {
            approval_id: "appr_global_1".into(),
            decision: ApprovalDecisionValue::Approved,
            note: None,
        }
    );

    // StepCommitted deduplicates by `step.seq`
    let make_step = |text: &str| RunStreamEvent::StepCommitted {
        step: RunStepDto {
            run_id: "run_a".into(),
            seq: 1,
            kind: "ASSISTANT".into(),
            model_id: Some("sonnet".into()),
            turn: CanonicalTurn::assistant_text(text),
            duration_ms: Some(100),
            created_at: 100,
        },
        prompt_tokens: 600,
        cached_tokens: 450,
        completion_tokens: 40,
    };
    app.apply_stream_event(make_step("first copy"));
    app.apply_stream_event(make_step("replayed copy"));
    assert_eq!(app.stream_events.len(), 1);

    // StreamInspector scrolling keys (`l`, `PgUp`, `PgDn`, `g`, `G`)
    app.sync_viewport_metrics(50, 10);
    assert_eq!(app.scroll_offset, 40);
    app.handle_key(key(KeyCode::Char('l')));
    assert_eq!(app.focus, FocusPane::StreamInspector);
    app.handle_key(key(KeyCode::PageUp));
    assert!(!app.follow_tail);
    assert_eq!(app.scroll_offset, 25);
    app.handle_key(key(KeyCode::PageDown));
    assert_eq!(app.scroll_offset, 40);
    app.handle_key(key(KeyCode::Char('g')));
    assert_eq!(app.scroll_offset, 0);
    app.handle_key(key(KeyCode::Char('G')));
    assert!(app.follow_tail);
    assert_eq!(app.scroll_offset, 40);
}

#[tokio::test]
async fn tui_live_model_delta_streaming_card_and_step_committed_replacement() {
    use feno_protocol::DeltaKind;

    let tmp = TempDir::new().unwrap();
    let sock_path = tmp.path().join("control.sock");

    let daemon: SharedMockDaemon = Arc::new(Mutex::new(MockTuiDaemon::seeded()));
    let tx = daemon.lock().unwrap().tx.clone();
    let listener = UnixListener::bind(&sock_path).unwrap();
    let router = build_mock_router(daemon);
    let server_task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let client = ControlClient::unix(&sock_path);
    let mut controller = TuiController::new(client, None);
    let mut terminal = Terminal::new(TestBackend::new(130, 38)).unwrap();

    controller.poll_daemon().await;
    assert_eq!(controller.app.selected_run_id.as_deref(), Some("run_0001"));
    pump_sse_until(&mut controller, |c| !c.app.stream_events.is_empty()).await;

    // 1. Broadcast live `ModelDelta` tokens for step #2 on `run_0001`.
    for ev in [
        RunStreamEvent::ModelDelta {
            run_id: "run_0001".into(),
            step_seq: 2,
            kind: DeltaKind::Reasoning,
            delta: "Verifying socket ".into(),
        },
        RunStreamEvent::ModelDelta {
            run_id: "run_0001".into(),
            step_seq: 2,
            kind: DeltaKind::Reasoning,
            delta: "peer credentials.".into(),
        },
        RunStreamEvent::ModelDelta {
            run_id: "run_0001".into(),
            step_seq: 2,
            kind: DeltaKind::Text,
            delta: "UniqueLiveAnswer: ".into(),
        },
        RunStreamEvent::ModelDelta {
            run_id: "run_0001".into(),
            step_seq: 2,
            kind: DeltaKind::Text,
            delta: "DNS proxy blocks non-global IPs.".into(),
        },
        RunStreamEvent::ModelDelta {
            run_id: "run_0001".into(),
            step_seq: 2,
            kind: DeltaKind::ToolCall,
            delta: "fs.read_file".into(),
        },
    ] {
        let _ = tx.send(ev);
    }

    pump_sse_until(&mut controller, |c| {
        c.app
            .in_flight_turn
            .as_ref()
            .is_some_and(|t| t.tool_calls.iter().any(|tc| tc == "fs.read_file"))
    })
    .await;

    let streaming_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(
        streaming_screen.contains("[step #2] STREAMING..."),
        "expected STREAMING card, got:\n{streaming_screen}"
    );
    assert!(streaming_screen.contains("Verifying socket peer credentials."));
    assert!(streaming_screen.contains("UniqueLiveAnswer: DNS proxy blocks non-global IPs."));
    assert!(streaming_screen.contains("fs.read_file"));

    // 2. Broadcast `StepCommitted` for step #2 -> replaces `in_flight_turn` with zero duplication!
    let _ = tx.send(RunStreamEvent::StepCommitted {
        step: RunStepDto {
            run_id: "run_0001".into(),
            seq: 2,
            kind: "ASSISTANT".into(),
            model_id: Some("qwen3-coder".into()),
            turn: CanonicalTurn {
                role: Role::Assistant,
                blocks: vec![
                    ContentBlock::Reasoning {
                        text: "Verifying socket peer credentials.".into(),
                        signature: None,
                    },
                    ContentBlock::Text {
                        text: "UniqueLiveAnswer: DNS proxy blocks non-global IPs.".into(),
                    },
                    ContentBlock::ToolUse {
                        id: "call_fs_2".into(),
                        name: "fs.read_file".into(),
                        input: json!({ "path": "src/proxy.rs" }),
                    },
                ],
            },
            duration_ms: Some(240),
            created_at: 1_700_000_050,
        },
        prompt_tokens: 2400,
        cached_tokens: 1920,
        completion_tokens: 95,
    });

    pump_sse_until(&mut controller, |c| {
        c.app.stream_events.iter().any(|ev| {
            matches!(ev, RunStreamEvent::StepCommitted { step, .. } if step.seq == 2)
        })
    })
    .await;

    assert!(controller.app.in_flight_turn.is_none());
    let committed_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(!committed_screen.contains("STREAMING..."));
    assert!(committed_screen.contains("#2 ASSISTANT (assistant)"));
    assert_eq!(
        committed_screen.matches("UniqueLiveAnswer:").count(),
        1,
        "committed text must appear exactly once without duplication:\n{committed_screen}"
    );

    // 3. Verify terminal `StateChanged` also clears any in-flight turn buffer.
    let _ = tx.send(RunStreamEvent::ModelDelta {
        run_id: "run_0001".into(),
        step_seq: 3,
        kind: DeltaKind::Text,
        delta: "Partial interrupted token".into(),
    });
    pump_sse_until(&mut controller, |c| c.app.in_flight_turn.is_some()).await;

    let _ = tx.send(RunStreamEvent::StateChanged {
        run_id: "run_0001".into(),
        state: "CANCELLED".into(),
        updated_at: 1_700_000_060,
    });
    pump_sse_until(&mut controller, |c| c.app.in_flight_turn.is_none()).await;

    let cancelled_screen = render_screen_text(&mut terminal, &mut controller);
    assert!(!cancelled_screen.contains("STREAMING..."));
    assert!(!cancelled_screen.contains("Partial interrupted token"));

    server_task.abort();
}

