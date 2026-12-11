use axum::{
    Json, Router,
    extract::{Path, Query, Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use futures_util::StreamExt;
use feno::run_from_args;
use feno_protocol::{
    ApprovalDecisionRequest, ApprovalDecisionResponse, ApprovalDecisionValue, ApprovalItem,
    CancelRunResponse, CanonicalTurn, ContentBlock, HealthResponse, ListApprovalsResponse,
    ListRunsQuery, ListRunsResponse, PostEventRequest, PostEventResponse, Role, RunDetailResponse,
    RunEventsQuery, RunStepDto, RunStreamEvent, RunSummary, SteerRequest, SteerResponse,
};
use serde_json::json;
use std::{
    collections::HashMap,
    convert::Infallible,
    io::{self, Write},
    sync::{Arc, Mutex},
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    net::{TcpListener, UnixListener},
    sync::broadcast,
};

#[derive(Clone, Default)]
struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl SharedBuffer {
    fn snapshot(&self) -> String {
        let bytes = self.0.lock().unwrap().clone();
        String::from_utf8(bytes).expect("CLI output must be valid UTF-8")
    }
}

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct MockRunRecord {
    summary: RunSummary,
    steps: Vec<(RunStepDto, i64, i64, i64)>,
    approvals: Vec<ApprovalItem>,
    queued_steering: Vec<String>,
}

struct MockDaemon {
    next_id: u64,
    runs: HashMap<String, MockRunRecord>,
    tx: broadcast::Sender<RunStreamEvent>,
}

impl MockDaemon {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(256);
        Self {
            next_id: 1,
            runs: HashMap::new(),
            tx,
        }
    }

    fn alloc_id(&mut self, prefix: &str) -> String {
        let id = format!("{prefix}_{:04}", self.next_id);
        self.next_id += 1;
        id
    }
}

type SharedDaemon = Arc<Mutex<MockDaemon>>;

fn build_control_router(state: SharedDaemon) -> Router {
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

async fn bearer_auth_middleware(
    State(expected_token): State<String>,
    req: Request,
    next: Next,
) -> Response {
    let expected_header = format!("Bearer {expected_token}");
    let authorized = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|val| val == expected_header);

    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "missing or invalid bearer token" })),
        )
            .into_response();
    }

    next.run(req).await
}

async fn handle_health(State(daemon): State<SharedDaemon>) -> Json<HealthResponse> {
    let guard = daemon.lock().unwrap();
    let running_runs = guard
        .runs
        .values()
        .filter(|r| matches!(r.summary.state.as_str(), "RUNNING" | "WAITING_APPROVAL"))
        .count();

    Json(HealthResponse {
        status: "ok".into(),
        uptime_ms: 125_400,
        wal_ok: true,
        active_primary_crofts: 1,
        active_ephemeral_crofts: 0,
        running_runs,
        agents: vec!["core-maintainer".into()],
    })
}

async fn handle_post_event(
    State(daemon): State<SharedDaemon>,
    Json(req): Json<PostEventRequest>,
) -> impl IntoResponse {
    assert_eq!(req.source, "cli");
    let mut guard = daemon.lock().unwrap();
    let event_id = guard.alloc_id("evt");
    let run_id = guard.alloc_id("run");
    let approval_id = guard.alloc_id("appr");
    let mode_str = req
        .mode
        .map(|m| m.as_str().to_string())
        .unwrap_or_else(|| "readonly".into());
    let goal = req.goal.unwrap_or_else(|| "manual trigger".into());

    let step1 = RunStepDto {
        run_id: run_id.clone(),
        seq: 1,
        kind: "ASSISTANT".into(),
        model_id: Some("claude-sonnet-4".into()),
        turn: CanonicalTurn {
            role: Role::Assistant,
            blocks: vec![
                ContentBlock::Reasoning {
                    text: format!("Preparing changes for goal: {goal}"),
                    signature: None,
                },
                ContentBlock::ToolUse {
                    id: "call_push_1".into(),
                    name: "git.remote.push_branch".into(),
                    input: json!({ "branch": "feno/hotfix" }),
                },
            ],
        },
        duration_ms: Some(380),
        created_at: 1_700_000_001,
    };

    let approval = ApprovalItem {
        id: approval_id,
        run_id: run_id.clone(),
        agent_id: Some(req.agent_id.clone()),
        step_seq: 1,
        tool_use_id: "call_push_1".into(),
        tool_name: "git.remote.push_branch".into(),
        tool_args: json!({ "branch": "feno/hotfix" }),
        risk_summary: "Pushes branch feno/hotfix to remote origin".into(),
        decision: "PENDING".into(),
        decision_note: None,
        decided_by: None,
        decided_at: None,
        expires_at: 1_700_086_400,
        diff_preview: Some("@@ -1,2 +1,3 @@\n+pub fn hotfix() {}\n".into()),
    };

    let summary = RunSummary {
        id: run_id.clone(),
        agent_id: req.agent_id,
        trigger_event_id: Some(event_id.clone()),
        mode: mode_str,
        state: "WAITING_APPROVAL".into(),
        goal_summary: goal,
        repo_id: Some("feno-repo".into()),
        worktree_branch: Some("feno/hotfix".into()),
        worktree_head_sha: Some("deadbeef1234".into()),
        step_count: 1,
        prompt_tokens: 1000,
        cached_tokens: 750,
        completion_tokens: 60,
        updated_at: 1_700_000_002,
    };

    let _ = guard.tx.send(RunStreamEvent::StepCommitted {
        step: step1.clone(),
        prompt_tokens: 1000,
        cached_tokens: 750,
        completion_tokens: 60,
    });
    let _ = guard.tx.send(RunStreamEvent::ApprovalRequested {
        approval: approval.clone(),
    });
    let _ = guard.tx.send(RunStreamEvent::StateChanged {
        run_id: run_id.clone(),
        state: "WAITING_APPROVAL".into(),
        updated_at: 1_700_000_002,
    });

    guard.runs.insert(
        run_id.clone(),
        MockRunRecord {
            summary,
            steps: vec![(step1, 1000, 750, 60)],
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

async fn handle_list_runs(
    State(daemon): State<SharedDaemon>,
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
    if let Some(limit) = query.limit {
        runs.truncate(limit as usize);
    }

    Json(ListRunsResponse {
        runs,
        next_cursor: None,
    })
}

async fn handle_get_run(
    State(daemon): State<SharedDaemon>,
    Path(run_id): Path<String>,
) -> Response {
    let guard = daemon.lock().unwrap();
    let Some(record) = guard.runs.get(&run_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "run not found" })),
        )
            .into_response();
    };

    let ratio = if record.summary.prompt_tokens > 0 {
        record.summary.cached_tokens as f64 / record.summary.prompt_tokens as f64
    } else {
        0.0
    };
    let pending_approvals = record
        .approvals
        .iter()
        .filter(|a| a.decision == "PENDING")
        .cloned()
        .collect();

    Json(RunDetailResponse {
        run: record.summary.clone(),
        cache_hit_ratio: ratio,
        pending_approvals,
    })
    .into_response()
}

async fn handle_run_events(
    State(daemon): State<SharedDaemon>,
    Path(run_id): Path<String>,
    Query(query): Query<RunEventsQuery>,
) -> Response {
    let (replay_events, rx) = {
        let guard = daemon.lock().unwrap();
        let Some(record) = guard.runs.get(&run_id) else {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "run not found" })),
            )
                .into_response();
        };

        let after_seq = query.after_seq.unwrap_or(0);
        let mut replay = Vec::new();
        for (step, pt, ct, out_t) in &record.steps {
            if step.seq > after_seq {
                replay.push(RunStreamEvent::StepCommitted {
                    step: step.clone(),
                    prompt_tokens: *pt,
                    cached_tokens: *ct,
                    completion_tokens: *out_t,
                });
            }
        }
        for appr in &record.approvals {
            if appr.decision == "PENDING" && appr.step_seq > after_seq {
                replay.push(RunStreamEvent::ApprovalRequested {
                    approval: appr.clone(),
                });
            }
        }
        replay.push(RunStreamEvent::StateChanged {
            run_id: run_id.clone(),
            state: record.summary.state.clone(),
            updated_at: record.summary.updated_at,
        });

        (replay, guard.tx.subscribe())
    };

    let replay_stream = futures_util::stream::iter(replay_events.into_iter().map(|ev| {
        Ok::<Event, Infallible>(
            Event::default()
                .event(ev.event_name())
                .data(serde_json::to_string(&ev).unwrap()),
        )
    }));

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

async fn handle_steer_run(
    State(daemon): State<SharedDaemon>,
    Path(run_id): Path<String>,
    Json(req): Json<SteerRequest>,
) -> Response {
    let mut guard = daemon.lock().unwrap();
    let steering_id = guard.alloc_id("steer");
    let tx = guard.tx.clone();

    let Some(record) = guard.runs.get_mut(&run_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "run not found" })),
        )
            .into_response();
    };

    record.queued_steering.push(req.message.clone());
    let run_state = record.summary.state.clone();

    let _ = tx.send(RunStreamEvent::SteeringQueued {
        run_id,
        steering_id: steering_id.clone(),
        author: req.author,
        message: req.message,
        created_at: 1_700_000_010,
    });

    Json(SteerResponse {
        steering_id,
        run_state,
    })
    .into_response()
}

async fn handle_cancel_run(
    State(daemon): State<SharedDaemon>,
    Path(run_id): Path<String>,
) -> Response {
    let mut guard = daemon.lock().unwrap();
    let tx = guard.tx.clone();
    let Some(record) = guard.runs.get_mut(&run_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "run not found" })),
        )
            .into_response();
    };

    record.summary.state = "CANCELLED".into();
    for appr in &mut record.approvals {
        if appr.decision == "PENDING" {
            appr.decision = "CANCELLED".into();
        }
    }

    let _ = tx.send(RunStreamEvent::StateChanged {
        run_id: run_id.clone(),
        state: "CANCELLED".into(),
        updated_at: 1_700_000_050,
    });

    Json(CancelRunResponse {
        run_id,
        state: "CANCELLED".into(),
    })
    .into_response()
}

async fn handle_list_approvals(State(daemon): State<SharedDaemon>) -> Json<ListApprovalsResponse> {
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
    State(daemon): State<SharedDaemon>,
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
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "approval not found" })),
        )
            .into_response();
    };

    let record = guard.runs.get_mut(&run_id).unwrap();
    let appr = record
        .approvals
        .iter_mut()
        .find(|a| a.id == approval_id)
        .unwrap();

    appr.decision = req.decision.as_str().to_string();
    appr.decided_by = Some(req.decided_by);
    appr.decision_note = req.note.clone();
    appr.decided_at = Some(1_700_000_020);

    let _ = tx.send(RunStreamEvent::StateChanged {
        run_id: run_id.clone(),
        state: "RUNNING".into(),
        updated_at: 1_700_000_021,
    });

    let mut user_blocks = Vec::new();
    match req.decision {
        ApprovalDecisionValue::Approved => {
            user_blocks.push(ContentBlock::ToolResult {
                tool_use_id: "call_push_1".into(),
                content: "Pushed branch feno/hotfix -> origin/feno/hotfix".into(),
                is_error: false,
            });
        }
        ApprovalDecisionValue::Denied => {
            let reason = req.note.unwrap_or_else(|| "denied by operator".into());
            user_blocks.push(ContentBlock::ToolResult {
                tool_use_id: "call_push_1".into(),
                content: format!("USER_DENIED_ACTION: {reason}"),
                is_error: true,
            });
        }
    }

    for note in record.queued_steering.drain(..) {
        user_blocks.push(ContentBlock::Text {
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
            blocks: user_blocks,
        },
        duration_ms: Some(45),
        created_at: 1_700_000_022,
    };

    let assistant_msg = match req.decision {
        ApprovalDecisionValue::Approved => "Branch pushed and steering instructions acknowledged.",
        ApprovalDecisionValue::Denied => "Understood — skipping remote push after denial.",
    };

    let step3 = RunStepDto {
        run_id: run_id.clone(),
        seq: 3,
        kind: "ASSISTANT".into(),
        model_id: Some("claude-sonnet-4".into()),
        turn: CanonicalTurn::assistant_text(assistant_msg),
        duration_ms: Some(290),
        created_at: 1_700_000_025,
    };

    record.steps.push((step2.clone(), 0, 0, 0));
    record.steps.push((step3.clone(), 2000, 1600, 90));
    record.summary.step_count = 3;
    record.summary.prompt_tokens += 2000;
    record.summary.cached_tokens += 1600;
    record.summary.completion_tokens += 90;
    record.summary.state = "COMPLETED".into();
    record.summary.updated_at = 1_700_000_026;

    let _ = tx.send(RunStreamEvent::StepCommitted {
        step: step2,
        prompt_tokens: 0,
        cached_tokens: 0,
        completion_tokens: 0,
    });
    let _ = tx.send(RunStreamEvent::StepCommitted {
        step: step3,
        prompt_tokens: 2000,
        cached_tokens: 1600,
        completion_tokens: 90,
    });
    let _ = tx.send(RunStreamEvent::StateChanged {
        run_id: run_id.clone(),
        state: "COMPLETED".into(),
        updated_at: 1_700_000_026,
    });

    Json(ApprovalDecisionResponse {
        approval_id,
        run_id,
        decision: req.decision.as_str().to_string(),
        run_state: "COMPLETED".into(),
    })
    .into_response()
}

#[tokio::test]
async fn e2e_unix_socket_full_lifecycle() {
    let tmp = TempDir::new().unwrap();
    let sock_path = tmp.path().join("control.sock");
    let sock_str = sock_path.to_str().unwrap().to_string();

    let daemon: SharedDaemon = Arc::new(Mutex::new(MockDaemon::new()));
    let app = build_control_router(daemon);
    let listener = UnixListener::bind(&sock_path).unwrap();

    let server_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // 1. `feno status`
    let mut out = Vec::new();
    run_from_args(["feno", "--socket", &sock_str, "status"], &mut out)
        .await
        .unwrap();
    let status_text = String::from_utf8(out).unwrap();
    assert!(status_text.contains("status:                   ok"));
    assert!(status_text.contains("sqlite_wal:               ok"));
    assert!(status_text.contains("active_primary_crofts:   1"));

    // 2. `feno trigger`
    let mut out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            &sock_str,
            "trigger",
            "repo-guardian",
            "--mode",
            "mutating",
            "Push hotfix branch",
        ],
        &mut out,
    )
    .await
    .unwrap();
    let trigger_text = String::from_utf8(out).unwrap();
    assert!(trigger_text.contains("event_id: evt_0001"));
    assert!(trigger_text.contains("run_id:   run_0002"));

    // 3. `feno runs --agent repo-guardian --state WAITING_APPROVAL`
    let mut out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            &sock_str,
            "runs",
            "--agent",
            "repo-guardian",
            "--state",
            "WAITING_APPROVAL",
        ],
        &mut out,
    )
    .await
    .unwrap();
    let runs_text = String::from_utf8(out).unwrap();
    assert!(runs_text.contains("run_0002"));
    assert!(runs_text.contains("repo-guardian"));
    assert!(runs_text.contains("WAITING_APPROVAL"));
    assert!(runs_text.contains("75.0%"));

    // 4. `feno run <run_id>`
    let mut out = Vec::new();
    run_from_args(["feno", "--socket", &sock_str, "run", "run_0002"], &mut out)
        .await
        .unwrap();
    let detail_text = String::from_utf8(out).unwrap();
    assert!(detail_text.contains("worktree_branch:   feno/hotfix"));
    assert!(detail_text.contains("APPROVAL REQUIRED: appr_0003"));

    // 5. Attach `feno logs -f run_0002` in background task while steering & approving!
    let live_buf = SharedBuffer::default();
    let mut logs_writer = live_buf.clone();
    let sock_for_logs = sock_str.clone();
    let logs_handle = tokio::spawn(async move {
        run_from_args(
            ["feno", "--socket", &sock_for_logs, "logs", "-f", "run_0002"],
            &mut logs_writer,
        )
        .await
    });

    // Wait until `feno logs -f` has streamed the initial WAITING_APPROVAL park banner.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let snap = live_buf.snapshot();
            if snap.contains("WAITING_APPROVAL") && snap.contains("feno approve appr_0003") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("logs -f should display WAITING_APPROVAL and approval instructions");

    // 6. `feno steer`
    let mut out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            &sock_str,
            "steer",
            "run_0002",
            "Also tag v0.1.1 after pushing",
            "--author",
            "alice",
        ],
        &mut out,
    )
    .await
    .unwrap();
    let steer_text = String::from_utf8(out).unwrap();
    assert!(steer_text.contains("steering_id: steer_0004"));

    // 7. `feno approvals`
    let mut out = Vec::new();
    run_from_args(["feno", "--socket", &sock_str, "approvals"], &mut out)
        .await
        .unwrap();
    let approvals_text = String::from_utf8(out).unwrap();
    assert!(approvals_text.contains("appr_0003"));
    assert!(approvals_text.contains("git.remote.push_branch"));
    assert!(approvals_text.contains("+pub fn hotfix() {}"));

    // 8. `feno approve appr_0003 --note "LGTM"`
    let mut out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            &sock_str,
            "approve",
            "appr_0003",
            "--note",
            "LGTM",
        ],
        &mut out,
    )
    .await
    .unwrap();
    let approve_text = String::from_utf8(out).unwrap();
    assert!(approve_text.contains("decision:    APPROVED"));
    assert!(approve_text.contains("run_state:   COMPLETED"));

    // 9. Verify `feno logs -f` streamed all live events and exited cleanly on COMPLETED!
    tokio::time::timeout(Duration::from_secs(3), logs_handle)
        .await
        .expect("logs -f should terminate once COMPLETED arrives")
        .unwrap()
        .unwrap();

    let full_logs = live_buf.snapshot();
    assert!(full_logs.contains("[step #1] ASSISTANT (assistant)"));
    assert!(full_logs.contains("[tool_call] git.remote.push_branch"));
    assert!(full_logs.contains("APPROVAL REQUIRED: appr_0003"));
    assert!(full_logs.contains("[steering] queued (id=steer_0004, author=alice): Also tag v0.1.1 after pushing"));
    assert!(full_logs.contains("[step #2] TOOL_RESULT (user)"));
    assert!(full_logs.contains("[USER STEERING]: Also tag v0.1.1 after pushing"));
    assert!(full_logs.contains("[step #3] ASSISTANT (assistant)"));
    assert!(full_logs.contains("80.0% kv-cache"));
    assert!(full_logs.contains("[state] run run_0002 -> COMPLETED"));

    // 10. Non-follow `feno logs run_0002 --after-seq 2` replays only step #3 and exits cleanly.
    let mut replay_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            &sock_str,
            "logs",
            "run_0002",
            "--after-seq",
            "2",
        ],
        &mut replay_out,
    )
    .await
    .unwrap();
    let replay_text = String::from_utf8(replay_out).unwrap();
    assert!(!replay_text.contains("[step #1]"));
    assert!(!replay_text.contains("[step #2]"));
    assert!(replay_text.contains("[step #3]"));

    server_task.abort();
}

#[tokio::test]
async fn e2e_tcp_bearer_auth_deny_and_cancel_flows() {
    let token = "fenod-super-secret-token".to_string();
    let daemon: SharedDaemon = Arc::new(Mutex::new(MockDaemon::new()));
    let app = build_control_router(daemon).layer(middleware::from_fn_with_state(
        token.clone(),
        bearer_auth_middleware,
    ));

    let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp_listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let server_task = tokio::spawn(async move {
        axum::serve(tcp_listener, app).await.unwrap();
    });

    // 1. Missing or wrong token over TCP is rejected with HTTP 401.
    let mut err_out = Vec::new();
    let unauth_err = run_from_args(["feno", "--url", &base_url, "status"], &mut err_out)
        .await
        .unwrap_err();
    assert!(unauth_err.to_string().contains("401"));

    let bad_tok_err = run_from_args(
        ["feno", "--url", &base_url, "--token", "wrong-token", "status"],
        &mut err_out,
    )
    .await
    .unwrap_err();
    assert!(bad_tok_err.to_string().contains("401"));

    // 2. Authorized `--json` status over TCP parses cleanly into `HealthResponse`.
    let mut json_out = Vec::new();
    run_from_args(
        [
            "feno", "--url", &base_url, "--token", &token, "--json", "status",
        ],
        &mut json_out,
    )
    .await
    .unwrap();
    let parsed_health: HealthResponse = serde_json::from_slice(&json_out).unwrap();
    assert_eq!(parsed_health.status, "ok");
    assert!(parsed_health.wal_ok);

    // 3. Trigger a run, verify `logs -f --exit-on-park`, then `feno deny --note`.
    let mut out = Vec::new();
    run_from_args(
        [
            "feno",
            "--url",
            &base_url,
            "--token",
            &token,
            "trigger",
            "sec-auditor",
            "--mode",
            "mutating",
            "Push firewall update",
        ],
        &mut out,
    )
    .await
    .unwrap();
    assert!(String::from_utf8(out).unwrap().contains("run_0002"));

    let mut park_out = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(3),
        run_from_args(
            [
                "feno",
                "--url",
                &base_url,
                "--token",
                &token,
                "logs",
                "-f",
                "--exit-on-park",
                "run_0002",
            ],
            &mut park_out,
        ),
    )
    .await
    .expect("logs -f --exit-on-park must return immediately on WAITING_APPROVAL")
    .unwrap();
    assert!(String::from_utf8(park_out).unwrap().contains("WAITING_APPROVAL"));

    let mut deny_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--url",
            &base_url,
            "--token",
            &token,
            "deny",
            "appr_0003",
            "--note",
            "Wrong remote branch target",
        ],
        &mut deny_out,
    )
    .await
    .unwrap();
    let deny_text = String::from_utf8(deny_out).unwrap();
    assert!(deny_text.contains("decision:    DENIED"));

    let mut post_deny_logs = Vec::new();
    run_from_args(
        [
            "feno",
            "--url",
            &base_url,
            "--token",
            &token,
            "logs",
            "run_0002",
        ],
        &mut post_deny_logs,
    )
    .await
    .unwrap();
    let post_deny_text = String::from_utf8(post_deny_logs).unwrap();
    assert!(post_deny_text.contains("USER_DENIED_ACTION: Wrong remote branch target"));
    assert!(post_deny_text.contains("status=ERROR"));

    // 4. Trigger a second run and cancel it via `feno cancel`.
    let mut out = Vec::new();
    run_from_args(
        [
            "feno",
            "--url",
            &base_url,
            "--token",
            &token,
            "trigger",
            "sec-auditor",
            "--mode",
            "readonly",
            "Audit dependencies",
        ],
        &mut out,
    )
    .await
    .unwrap();
    assert!(String::from_utf8(out).unwrap().contains("run_0005"));

    let mut cancel_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--url",
            &base_url,
            "--token",
            &token,
            "cancel",
            "run_0005",
        ],
        &mut cancel_out,
    )
    .await
    .unwrap();
    let cancel_text = String::from_utf8(cancel_out).unwrap();
    assert!(cancel_text.contains("run_id: run_0005"));
    assert!(cancel_text.contains("state:  CANCELLED"));

    server_task.abort();
}

#[tokio::test]
async fn e2e_compiled_binary_env_resolution() {
    let feno_bin = env!("CARGO_BIN_EXE_feno");

    // 1. Test `$XDG_RUNTIME_DIR/feno/control.sock` default resolution with real `feno` binary.
    let tmp = TempDir::new().unwrap();
    let runtime_feno_dir = tmp.path().join("feno");
    std::fs::create_dir_all(&runtime_feno_dir).unwrap();
    let sock_path = runtime_feno_dir.join("control.sock");

    let daemon: SharedDaemon = Arc::new(Mutex::new(MockDaemon::new()));
    let unix_app = build_control_router(daemon.clone());
    let unix_listener = UnixListener::bind(&sock_path).unwrap();
    let unix_server = tokio::spawn(async move {
        axum::serve(unix_listener, unix_app).await.unwrap();
    });

    let unix_out = tokio::process::Command::new(feno_bin)
        .arg("status")
        .env_remove("FENO_URL")
        .env_remove("FENO_SOCKET")
        .env("XDG_RUNTIME_DIR", tmp.path())
        .output()
        .await
        .unwrap();
    assert!(
        unix_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&unix_out.stderr)
    );
    assert!(String::from_utf8_lossy(&unix_out.stdout).contains("sqlite_wal:               ok"));

    // 2. Test `$FENO_URL` + `$FENOD_CONTROL_TOKEN` environment variables on real `feno` binary.
    let token = "env-bearer-token-99".to_string();
    let tcp_app = build_control_router(daemon).layer(middleware::from_fn_with_state(
        token.clone(),
        bearer_auth_middleware,
    ));
    let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_url = format!("http://{}", tcp_listener.local_addr().unwrap());
    let tcp_server = tokio::spawn(async move {
        axum::serve(tcp_listener, tcp_app).await.unwrap();
    });

    let tcp_out = tokio::process::Command::new(feno_bin)
        .args(["status", "--json"])
        .env("FENO_URL", &tcp_url)
        .env("FENOD_CONTROL_TOKEN", &token)
        .output()
        .await
        .unwrap();
    assert!(
        tcp_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&tcp_out.stderr)
    );
    let health: HealthResponse = serde_json::from_slice(&tcp_out.stdout).unwrap();
    assert_eq!(health.status, "ok");

    unix_server.abort();
    tcp_server.abort();
}

#[tokio::test]
async fn e2e_logs_follow_live_model_delta_token_streaming() {
    use feno_protocol::DeltaKind;

    let tmp = TempDir::new().unwrap();
    let sock_path = tmp.path().join("control.sock");
    let sock_str = sock_path.to_str().unwrap().to_string();

    let daemon: SharedDaemon = Arc::new(Mutex::new(MockDaemon::new()));
    let run_id = "run_live_delta".to_string();
    let tx = {
        let mut guard = daemon.lock().unwrap();
        guard.runs.insert(
            run_id.clone(),
            MockRunRecord {
                summary: RunSummary {
                    id: run_id.clone(),
                    agent_id: "core-maintainer".into(),
                    trigger_event_id: None,
                    mode: "readonly".into(),
                    state: "RUNNING".into(),
                    goal_summary: "Stream token-by-token inspection".into(),
                    repo_id: None,
                    worktree_branch: None,
                    worktree_head_sha: None,
                    step_count: 0,
                    prompt_tokens: 0,
                    cached_tokens: 0,
                    completion_tokens: 0,
                    updated_at: 1_700_000_000,
                },
                steps: Vec::new(),
                approvals: Vec::new(),
                queued_steering: Vec::new(),
            },
        );
        guard.tx.clone()
    };

    let app = build_control_router(daemon);
    let listener = UnixListener::bind(&sock_path).unwrap();
    let server_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let live_buf = SharedBuffer::default();
    let mut logs_writer = live_buf.clone();
    let sock_for_logs = sock_str.clone();
    let rid_for_logs = run_id.clone();
    let logs_handle = tokio::spawn(async move {
        run_from_args(
            ["feno", "--socket", &sock_for_logs, "logs", "-f", &rid_for_logs],
            &mut logs_writer,
        )
        .await
    });

    // Wait for `feno logs -f` to attach and print the initial `[state] ... -> RUNNING` replay frame.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if live_buf.snapshot().contains("RUNNING") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("logs -f should attach and receive RUNNING state");

    // Stream live reasoning, text, and tool-call deltas BEFORE StepCommitted!
    for ev in [
        RunStreamEvent::ModelDelta {
            run_id: run_id.clone(),
            step_seq: 1,
            kind: DeltaKind::Reasoning,
            delta: "Checking ".into(),
        },
        RunStreamEvent::ModelDelta {
            run_id: run_id.clone(),
            step_seq: 1,
            kind: DeltaKind::Reasoning,
            delta: "crate layout.".into(),
        },
        RunStreamEvent::ModelDelta {
            run_id: run_id.clone(),
            step_seq: 1,
            kind: DeltaKind::Text,
            delta: "Found ".into(),
        },
        RunStreamEvent::ModelDelta {
            run_id: run_id.clone(),
            step_seq: 1,
            kind: DeltaKind::Text,
            delta: "target module!".into(),
        },
        RunStreamEvent::ModelDelta {
            run_id: run_id.clone(),
            step_seq: 1,
            kind: DeltaKind::ToolCall,
            delta: "search.ripgrep".into(),
        },
    ] {
        let _ = tx.send(ev);
    }

    // Verify incremental deltas flush to output immediately while the step is still in flight!
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let snap = live_buf.snapshot();
            if snap.contains("[streaming reasoning] Checking crate layout.")
                && snap.contains("[streaming] Found target module!")
                && snap.contains("[streaming tool_call] search.ripgrep")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("live ModelDelta chunks must flush immediately before StepCommitted");

    // Commit step #1 and complete the run.
    let _ = tx.send(RunStreamEvent::StepCommitted {
        step: RunStepDto {
            run_id: run_id.clone(),
            seq: 1,
            kind: "ASSISTANT".into(),
            model_id: Some("claude-sonnet-4".into()),
            turn: CanonicalTurn {
                role: Role::Assistant,
                blocks: vec![
                    ContentBlock::Reasoning {
                        text: "Checking crate layout.".into(),
                        signature: None,
                    },
                    ContentBlock::Text {
                        text: "Found target module!".into(),
                    },
                    ContentBlock::ToolUse {
                        id: "call_rg_live".into(),
                        name: "search.ripgrep".into(),
                        input: json!({ "pattern": "ModelDelta" }),
                    },
                ],
            },
            duration_ms: Some(195),
            created_at: 1_700_000_005,
        },
        prompt_tokens: 1200,
        cached_tokens: 900,
        completion_tokens: 50,
    });
    let _ = tx.send(RunStreamEvent::StateChanged {
        run_id: run_id.clone(),
        state: "COMPLETED".into(),
        updated_at: 1_700_000_006,
    });

    tokio::time::timeout(Duration::from_secs(3), logs_handle)
        .await
        .expect("logs -f must terminate on COMPLETED")
        .unwrap()
        .unwrap();

    let final_logs = live_buf.snapshot();
    assert!(final_logs.contains("[step #1] ASSISTANT (assistant) [committed, model=claude-sonnet-4"));
    assert!(final_logs.contains("[tool_call] search.ripgrep (id=call_rg_live)"));
    assert_eq!(
        final_logs.matches("Checking crate layout.").count(),
        1,
        "reasoning body must not be duplicated on StepCommitted:\n{final_logs}"
    );
    assert_eq!(
        final_logs.matches("Found target module!").count(),
        1,
        "text body must not be duplicated on StepCommitted:\n{final_logs}"
    );

    server_task.abort();
}
