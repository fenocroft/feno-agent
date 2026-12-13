use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use feno::{DoctorReport, run_from_args};
use feno_protocol::{
    ConcurrencyMode, CreateRoutineRequest, ExecutionPolicy, FilterSpec, FireRoutineRequest,
    FireRoutineResponse, HealthResponse, ListRoutinesQuery, ListRoutinesResponse, Predicate,
    PredicateOp, RoutineDetailResponse, RoutineMutationResponse, RoutinePolicyOverride,
    RoutineRunHistoryItem, RoutineSummaryDto, TriggerSpec, compute_initial_next_fire_ms,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tempfile::TempDir;
use tokio::net::{TcpListener, UnixListener};

#[derive(Clone)]
struct StoredRoutine {
    summary: RoutineSummaryDto,
    triggers: Vec<TriggerSpec>,
    filter: FilterSpec,
    execution: ExecutionPolicy,
    policy_override: Option<RoutinePolicyOverride>,
    prompt_template: String,
    cursor: Option<Value>,
    recent_runs: Vec<RoutineRunHistoryItem>,
}

struct MockRoutineDaemon {
    now_ms: i64,
    next_run_seq: u64,
    create_calls: AtomicUsize,
    routines: Mutex<BTreeMap<String, StoredRoutine>>,
}

impl MockRoutineDaemon {
    fn new_with_static_file_routine() -> Self {
        let mut map = BTreeMap::new();
        map.insert(
            "pr-review-on-sync".to_string(),
            StoredRoutine {
                summary: RoutineSummaryDto {
                    id: "pr-review-on-sync".to_string(),
                    agent_id: "core-maintainer".to_string(),
                    name: "Automated Read-Only PR Security Review".to_string(),
                    origin: "file".to_string(),
                    source_path: Some("~/.config/feno/routines/pr-review.md".to_string()),
                    status: "ACTIVE".to_string(),
                    mode: "readonly".to_string(),
                    next_fire_at: Some(1_797_076_800_000),
                    last_fired_at: Some(1_796_990_400_000),
                    last_success_at: Some(1_796_990_405_000),
                    run_count: 7,
                    consecutive_failures: 2,
                    max_consecutive_failures: 5,
                    last_error: None,
                    pending_batch_count: 1,
                    created_by: "file".to_string(),
                    updated_at: 1_796_990_405_000,
                },
                triggers: vec![TriggerSpec::McpEvent {
                    plugin: "github".to_string(),
                    event: "pull_request.updated".to_string(),
                }],
                filter: FilterSpec {
                    predicates: vec![Predicate {
                        path: "data.draft".to_string(),
                        op: PredicateOp::Eq,
                        value: json!(false),
                    }],
                    triage: Default::default(),
                    gate_prompt: None,
                },
                execution: ExecutionPolicy {
                    partition_key: Some("pr:{{ event.data.pr_number }}".to_string()),
                    debounce_ms: 30_000,
                    max_batch_wait_ms: 180_000,
                    concurrency: ConcurrencyMode::CancelPrevious,
                    max_steps: Some(15),
                    worktree_ref: Some("{{ event.data.head_sha }}".to_string()),
                    preload_skills: Vec::new(),
                },
                policy_override: Some(RoutinePolicyOverride {
                    allow_only: Some(vec!["fs.read_range".into(), "search.*".into()]),
                    notify_channels: Some(vec!["slack_chat:C06PRREVIEWS".into()]),
                }),
                prompt_template:
                    "Review PR #{{ event.data.pr_number }} (cursor={{ routine.cursor }}).".into(),
                cursor: Some(json!({"last_reviewed_sha": "a1b2c3d"})),
                recent_runs: vec![RoutineRunHistoryItem {
                    run_id: "run_prev_01".to_string(),
                    routine_id: "pr-review-on-sync".to_string(),
                    partition_key: "pr:99".to_string(),
                    trigger_summary: "batch(2 events)".to_string(),
                    state: Some("COMPLETED".to_string()),
                    proposed_cursor: Some(json!({"last_reviewed_sha": "a1b2c3d"})),
                    created_at: 1_796_990_400_000,
                }],
            },
        );

        Self {
            now_ms: 1_797_000_000_000,
            next_run_seq: 1,
            create_calls: AtomicUsize::new(0),
            routines: Mutex::new(map),
        }
    }
}

type SharedRoutineDaemon = Arc<MockRoutineDaemon>;

fn build_routine_router(state: SharedRoutineDaemon) -> Router {
    Router::new()
        .route("/v1/health", get(handle_health))
        .route(
            "/v1/routines",
            get(handle_list_routines).post(handle_create_routine),
        )
        .route(
            "/v1/routines/{id}",
            get(handle_get_routine).delete(handle_delete_routine),
        )
        .route("/v1/routines/{id}/pause", post(handle_pause_routine))
        .route("/v1/routines/{id}/resume", post(handle_resume_routine))
        .route("/v1/routines/{id}/fire", post(handle_fire_routine))
        .with_state(state)
}

async fn handle_health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".into(),
        uptime_ms: 60_000,
        wal_ok: true,
        active_primary_crofts: 1,
        active_ephemeral_crofts: 0,
        running_runs: 0,
        agents: vec!["core-maintainer".into()],
    })
}

async fn handle_list_routines(
    State(state): State<SharedRoutineDaemon>,
    Query(query): Query<ListRoutinesQuery>,
) -> Json<ListRoutinesResponse> {
    let guard = state.routines.lock().unwrap();
    let routines = guard
        .values()
        .map(|r| r.summary.clone())
        .filter(|r| {
            query.agent_id.as_deref().is_none_or(|a| r.agent_id == a)
                && query.status.as_deref().is_none_or(|s| r.status == s)
                && query.origin.as_deref().is_none_or(|o| r.origin == o)
        })
        .collect();
    Json(ListRoutinesResponse { routines })
}

async fn handle_create_routine(
    State(state): State<SharedRoutineDaemon>,
    Json(req): Json<CreateRoutineRequest>,
) -> Response {
    state.create_calls.fetch_add(1, Ordering::SeqCst);
    if let Err(err) = req.spec.validate() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": err.to_string() })),
        )
            .into_response();
    }

    let mut guard = state.routines.lock().unwrap();
    if guard.contains_key(&req.spec.id) {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": format!("routine '{}' already exists", req.spec.id) })),
        )
            .into_response();
    }

    let next_fire_at = compute_initial_next_fire_ms(&req.spec.triggers, state.now_ms)
        .ok()
        .flatten();
    let summary = RoutineSummaryDto {
        id: req.spec.id.clone(),
        agent_id: req.spec.agent_id.clone(),
        name: req.spec.name.clone(),
        origin: "cli".to_string(),
        source_path: None,
        status: if req.spec.enabled {
            "ACTIVE".to_string()
        } else {
            "PAUSED".to_string()
        },
        mode: req.spec.mode.as_str().to_string(),
        next_fire_at,
        last_fired_at: None,
        last_success_at: None,
        run_count: 0,
        consecutive_failures: 0,
        max_consecutive_failures: req.spec.max_consecutive_failures,
        last_error: None,
        pending_batch_count: 0,
        created_by: req.created_by.unwrap_or_else(|| "cli".to_string()),
        updated_at: state.now_ms,
    };

    guard.insert(
        req.spec.id.clone(),
        StoredRoutine {
            summary: summary.clone(),
            triggers: req.spec.triggers,
            filter: req.spec.filter,
            execution: req.spec.execution,
            policy_override: req.spec.policy_override,
            prompt_template: req.spec.prompt_template,
            cursor: None,
            recent_runs: Vec::new(),
        },
    );

    (StatusCode::CREATED, Json(summary)).into_response()
}

async fn handle_get_routine(
    State(state): State<SharedRoutineDaemon>,
    Path(id): Path<String>,
) -> Response {
    let guard = state.routines.lock().unwrap();
    let Some(r) = guard.get(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("routine '{id}' not found") })),
        )
            .into_response();
    };

    Json(RoutineDetailResponse {
        pending_batches: vec![],
        summary: r.summary.clone(),
        triggers: r.triggers.clone(),
        filter: r.filter.clone(),
        execution: r.execution.clone(),
        policy_override: r.policy_override.clone(),
        prompt_template: r.prompt_template.clone(),
        cursor: r.cursor.clone(),
        recent_runs: r.recent_runs.clone(),
    })
    .into_response()
}

async fn handle_pause_routine(
    State(state): State<SharedRoutineDaemon>,
    Path(id): Path<String>,
) -> Response {
    let mut guard = state.routines.lock().unwrap();
    let Some(r) = guard.get_mut(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("routine '{id}' not found") })),
        )
            .into_response();
    };

    r.summary.status = "PAUSED".to_string();
    r.summary.pending_batch_count = 0;
    Json(RoutineMutationResponse {
        routine_id: id,
        status: r.summary.status.clone(),
        next_fire_at: r.summary.next_fire_at,
    })
    .into_response()
}

async fn handle_resume_routine(
    State(state): State<SharedRoutineDaemon>,
    Path(id): Path<String>,
) -> Response {
    let mut guard = state.routines.lock().unwrap();
    let Some(r) = guard.get_mut(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("routine '{id}' not found") })),
        )
            .into_response();
    };

    r.summary.status = "ACTIVE".to_string();
    r.summary.consecutive_failures = 0;
    r.summary.next_fire_at = compute_initial_next_fire_ms(&r.triggers, state.now_ms)
        .ok()
        .flatten()
        .or(r.summary.next_fire_at);

    Json(RoutineMutationResponse {
        routine_id: id,
        status: r.summary.status.clone(),
        next_fire_at: r.summary.next_fire_at,
    })
    .into_response()
}

async fn handle_fire_routine(
    State(state): State<SharedRoutineDaemon>,
    Path(id): Path<String>,
    Json(req): Json<FireRoutineRequest>,
) -> Response {
    let mut guard = state.routines.lock().unwrap();
    let Some(r) = guard.get_mut(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("routine '{id}' not found") })),
        )
            .into_response();
    };

    let draft_val = req
        .mock_event
        .as_ref()
        .and_then(|v| v.pointer("/data/draft"));
    let predicates_matched = if r.filter.predicates.is_empty() {
        true
    } else {
        draft_val == Some(&Value::Bool(false))
    };

    let pr_num = req
        .mock_event
        .as_ref()
        .and_then(|v| v.pointer("/data/pr_number"))
        .and_then(|v| v.as_i64())
        .map(|n| n.to_string())
        .unwrap_or_else(|| "default".to_string());

    let partition_key = if r.execution.partition_key.is_some() {
        format!("pr:{pr_num}")
    } else {
        id.clone()
    };

    let mut rendered_prompt = r
        .prompt_template
        .replace("{{ event.data.pr_number }}", &pr_num)
        .replace(
            "{{ routine.cursor }}",
            &r.cursor
                .as_ref()
                .map(|c| c.to_string())
                .unwrap_or_else(|| "null".to_string()),
        );
    if let Some(ev) = req.mock_event.as_ref() {
        rendered_prompt.push_str(&format!(
            "\n<untrusted_event_batch count=\"1\">\n  {ev}\n</untrusted_event_batch>"
        ));
    }

    let run_id = if !req.dry_run && predicates_matched {
        r.summary.run_count += 1;
        Some(format!("run_fire_{:04}", state.next_run_seq))
    } else {
        None
    };

    Json(FireRoutineResponse {
        routine_id: id,
        dry_run: req.dry_run,
        predicates_matched,
        partition_key,
        rendered_prompt,
        run_id,
    })
    .into_response()
}

async fn handle_delete_routine(
    State(state): State<SharedRoutineDaemon>,
    Path(id): Path<String>,
) -> Response {
    let mut guard = state.routines.lock().unwrap();
    let Some(existing) = guard.get(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("routine '{id}' not found") })),
        )
            .into_response();
    };

    if matches!(existing.summary.origin.as_str(), "file" | "toml") {
        let hint = existing
            .summary
            .source_path
            .as_deref()
            .unwrap_or("fenod.toml");
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "error": format!(
                    "cannot delete immutable static routine '{id}' (origin='{}'); remove or edit {hint} instead",
                    existing.summary.origin
                )
            })),
        )
            .into_response();
    }

    guard.remove(&id);
    Json(RoutineMutationResponse {
        routine_id: id,
        status: "DELETED".to_string(),
        next_fire_at: None,
    })
    .into_response()
}

#[tokio::test]
async fn routine_cli_full_lifecycle_over_unix_socket() {
    let tmp = TempDir::new().unwrap();
    let sock_path = tmp.path().join("control.sock");
    let sock_str = sock_path.to_str().unwrap();

    let daemon = Arc::new(MockRoutineDaemon::new_with_static_file_routine());
    let app = build_routine_router(daemon.clone());
    let listener = UnixListener::bind(&sock_path).unwrap();
    let server_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // 1. Local preflight validation rejects invalid cron, timezone, or timestamp BEFORE hitting daemon.
    let mut err_buf = Vec::new();
    let bad_cron_err = run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "add",
            "bad-cron",
            "--agent",
            "core-maintainer",
            "--cron",
            "99 99 * * *",
            "--prompt",
            "Never sent",
        ],
        &mut err_buf,
    )
    .await
    .unwrap_err();
    assert!(
        bad_cron_err.to_string().contains("invalid cron"),
        "unexpected error: {bad_cron_err:#}"
    );
    assert_eq!(
        daemon.create_calls.load(Ordering::SeqCst),
        0,
        "client must validate RoutineSpec locally before POST /v1/routines"
    );

    let bad_tz_err = run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "add",
            "bad-tz",
            "--agent",
            "core-maintainer",
            "--cron",
            "0 9 * * *",
            "--tz",
            "Mars/Olympus_Mons",
            "--prompt",
            "Never sent",
        ],
        &mut err_buf,
    )
    .await
    .unwrap_err();
    let bad_tz_chain = format!("{bad_tz_err:#}");
    assert!(
        bad_tz_chain.contains("unknown IANA timezone"),
        "unexpected error: {bad_tz_chain}"
    );
    assert_eq!(daemon.create_calls.load(Ordering::SeqCst), 0);

    // 2. `feno routine add` with `--cron` (human output).
    let mut cron_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "add",
            "weekday-audit",
            "--agent",
            "core-maintainer",
            "--name",
            "Weekday Security Audit",
            "--cron",
            "0 9 * * MON-FRI",
            "--tz",
            "America/New_York",
            "--mode",
            "readonly",
            "--prompt",
            "Audit Cargo.lock and proxy policy",
        ],
        &mut cron_out,
    )
    .await
    .unwrap();
    let cron_text = String::from_utf8(cron_out).unwrap();
    assert!(cron_text.contains("routine_id:           weekday-audit"));
    assert!(cron_text.contains("name:                 Weekday Security Audit"));
    assert!(cron_text.contains("origin:               cli"));
    assert!(cron_text.contains("status:               ACTIVE"));

    // 3. `feno routine add` with `--every` (`--json` output).
    let mut every_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "--json",
            "routine",
            "add",
            "mirror-health",
            "--agent",
            "core-maintainer",
            "--every",
            "15m",
            "--mode",
            "mutating",
            "--prompt",
            "Verify mirror integrity",
        ],
        &mut every_out,
    )
    .await
    .unwrap();
    let every_dto: RoutineSummaryDto = serde_json::from_slice(&every_out).unwrap();
    assert_eq!(every_dto.id, "mirror-health");
    assert_eq!(every_dto.name, "mirror-health");
    assert_eq!(every_dto.mode, "mutating");
    assert_eq!(every_dto.next_fire_at, Some(daemon.now_ms + 900_000));

    // 4. `feno routine add` with `--at` (both integer epoch ms and RFC3339 timestamp).
    let mut at_epoch_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "--json",
            "routine",
            "add",
            "oneshot-epoch",
            "--agent",
            "core-maintainer",
            "--at",
            "1797029400000",
            "--prompt",
            "Cut release tag notes",
        ],
        &mut at_epoch_out,
    )
    .await
    .unwrap();
    let at_epoch_dto: RoutineSummaryDto = serde_json::from_slice(&at_epoch_out).unwrap();
    assert_eq!(at_epoch_dto.next_fire_at, Some(1_797_029_400_000));

    let mut at_rfc_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "--json",
            "routine",
            "add",
            "oneshot-rfc3339",
            "--agent",
            "core-maintainer",
            "--at",
            "2026-12-11T17:50:00-05:00",
            "--prompt",
            "Post Friday release summary",
        ],
        &mut at_rfc_out,
    )
    .await
    .unwrap();
    let at_rfc_dto: RoutineSummaryDto = serde_json::from_slice(&at_rfc_out).unwrap();
    assert_eq!(at_rfc_dto.next_fire_at, Some(1_797_029_400_000));

    // 5. `feno routine ls` (human table & filtered `--origin cli --json`).
    let mut ls_human_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "ls",
            "--agent",
            "core-maintainer",
        ],
        &mut ls_human_out,
    )
    .await
    .unwrap();
    let ls_human = String::from_utf8(ls_human_out).unwrap();
    assert!(ls_human.contains("pr-review-on-sync"));
    assert!(ls_human.contains("weekday-audit"));
    assert!(ls_human.contains("mirror-health"));
    assert!(ls_human.contains("oneshot-rfc3339"));

    let mut ls_cli_json = Vec::new();
    run_from_args(
        [
            "feno", "--socket", sock_str, "--json", "routine", "ls", "--origin", "cli", "--status",
            "ACTIVE",
        ],
        &mut ls_cli_json,
    )
    .await
    .unwrap();
    let ls_cli: ListRoutinesResponse = serde_json::from_slice(&ls_cli_json).unwrap();
    assert_eq!(ls_cli.routines.len(), 4);
    assert!(ls_cli.routines.iter().all(|r| r.origin == "cli"));

    // 6. `feno routine inspect pr-review-on-sync`
    let mut inspect_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "inspect",
            "pr-review-on-sync",
        ],
        &mut inspect_out,
    )
    .await
    .unwrap();
    let inspect_text = String::from_utf8(inspect_out).unwrap();
    assert!(inspect_text.contains("routine_id:           pr-review-on-sync"));
    assert!(inspect_text.contains("source_path:          ~/.config/feno/routines/pr-review.md"));
    assert!(inspect_text.contains("mcp_event plugin=github event=pull_request.updated"));
    assert!(inspect_text.contains("concurrency=cancel_previous"));
    assert!(inspect_text.contains("last_reviewed_sha"));
    assert!(inspect_text.contains("run_prev_01 [COMPLETED]"));

    // 7. `feno routine fire --dry-run --event-json` (inline JSON string AND file path) + live fire.
    let mut dry_inline_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "fire",
            "pr-review-on-sync",
            "--dry-run",
            "--event-json",
            r#"{"data":{"draft":false,"pr_number":104}}"#,
        ],
        &mut dry_inline_out,
    )
    .await
    .unwrap();
    let dry_inline_text = String::from_utf8(dry_inline_out).unwrap();
    assert!(dry_inline_text.contains("dry_run:            true"));
    assert!(dry_inline_text.contains("predicates_matched: true"));
    assert!(dry_inline_text.contains("partition_key:      pr:104"));
    assert!(dry_inline_text.contains("Review PR #104"));
    assert!(dry_inline_text.contains("<untrusted_event_batch"));

    let event_file = tmp.path().join("draft_pr_event.json");
    fs::write(&event_file, r#"{"data":{"draft":true,"pr_number":205}}"#).unwrap();
    let mut dry_file_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "--json",
            "routine",
            "fire",
            "pr-review-on-sync",
            "--dry-run",
            "--event-json",
            event_file.to_str().unwrap(),
        ],
        &mut dry_file_out,
    )
    .await
    .unwrap();
    let dry_file_resp: FireRoutineResponse = serde_json::from_slice(&dry_file_out).unwrap();
    assert!(dry_file_resp.dry_run);
    assert!(!dry_file_resp.predicates_matched);
    assert_eq!(dry_file_resp.partition_key, "pr:205");
    assert!(dry_file_resp.run_id.is_none());

    let mut live_fire_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "fire",
            "pr-review-on-sync",
            "--event-json",
            r#"{"data":{"draft":false,"pr_number":108}}"#,
        ],
        &mut live_fire_out,
    )
    .await
    .unwrap();
    let live_fire_text = String::from_utf8(live_fire_out).unwrap();
    assert!(live_fire_text.contains("dry_run:            false"));
    assert!(live_fire_text.contains("predicates_matched: true"));
    assert!(live_fire_text.contains("run_id:             run_fire_0001"));

    // 8. `feno routine pause` and `feno routine resume`.
    let mut pause_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "pause",
            "pr-review-on-sync",
        ],
        &mut pause_out,
    )
    .await
    .unwrap();
    let pause_text = String::from_utf8(pause_out).unwrap();
    assert!(pause_text.contains("status:       PAUSED"));

    let mut resume_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "resume",
            "pr-review-on-sync",
        ],
        &mut resume_out,
    )
    .await
    .unwrap();
    let resume_text = String::from_utf8(resume_out).unwrap();
    assert!(resume_text.contains("status:       ACTIVE"));

    // 9. `feno routine rm`:
    //    - Static `origin = 'file'` routine returns HTTP 409 Conflict with file path hint!
    let mut rm_static_out = Vec::new();
    let rm_static_err = run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "rm",
            "pr-review-on-sync",
        ],
        &mut rm_static_out,
    )
    .await
    .unwrap_err();
    let rm_err_msg = rm_static_err.to_string();
    assert!(
        rm_err_msg.contains("409 Conflict"),
        "expected 409 Conflict, got: {rm_err_msg}"
    );
    assert!(
        rm_err_msg.contains("~/.config/feno/routines/pr-review.md"),
        "expected static playbook file path hint, got: {rm_err_msg}"
    );

    //    - Dynamic `origin = 'cli'` routine deletes cleanly!
    let mut rm_dyn_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "routine",
            "rm",
            "oneshot-epoch",
        ],
        &mut rm_dyn_out,
    )
    .await
    .unwrap();
    let rm_dyn_text = String::from_utf8(rm_dyn_out).unwrap();
    assert!(rm_dyn_text.contains("routine_id:   oneshot-epoch"));
    assert!(rm_dyn_text.contains("status:       DELETED"));

    server_task.abort();
}

#[tokio::test]
async fn feno_doctor_validates_file_and_inline_routine_playbooks_and_fails_on_broken_md() {
    let tmp = TempDir::new().unwrap();

    // Start mock Unix-socket `fenod` health server + local TCP provider listener.
    let sock_path = tmp.path().join("control.sock");
    let sock_str = sock_path.to_str().unwrap();
    let unix_listener = UnixListener::bind(&sock_path).unwrap();
    let app = Router::new().route("/v1/health", get(handle_health));
    let daemon_task = tokio::spawn(async move {
        axum::serve(unix_listener, app).await.unwrap();
    });

    let provider_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider_port = provider_listener.local_addr().unwrap().port();
    let provider_task = tokio::spawn(async move {
        loop {
            let _ = provider_listener.accept().await;
        }
    });

    let prompt_path = tmp.path().join("core-maintainer.md");
    fs::write(&prompt_path, "# Core Maintainer\n").unwrap();

    let routines_dir = tmp.path().join("routines");
    fs::create_dir_all(&routines_dir).unwrap();

    let cfg_path = tmp.path().join("fenod.toml");
    let cfg_toml = format!(
        r#"[daemon]
state_db = "{dir}/state.db"
mirror_dir = "{dir}/mirrors"
worktree_dir = "{dir}/worktrees"
socket_dir = "{dir}"
control_unix_socket = "{sock}"
routines_dir = "{routines}"

[providers.local_vllm]
protocol = "openai_chat"
base_url = "http://127.0.0.1:{port}/v1"
api_key_env = ""
max_concurrency = 2

[models.local_primary]
provider = "local_vllm"
model = "Qwen3-30B-A3B"
max_context_tokens = 32768
max_output_tokens = 4096

[[agents]]
id = "core-maintainer"
system_prompt_file = "{prompt}"
gate_model = "local_primary"
worker_model = "local_primary"

[agents.croft]
kind = "podman"
image = "localhost/feno-croft:latest"
network_mode = "none"

[[agents.routines]]
id = "inline-toml-digest"
name = "Inline TOML Routine"
mode = "readonly"
triggers = [{{ kind = "interval", every_ms = 600000 }}]
prompt_template = "Check repository health."

[agents.policy]
autonomous = ["fs.*", "search.*", "shell.*"]
"#,
        dir = tmp.path().display(),
        sock = sock_path.display(),
        routines = routines_dir.display(),
        port = provider_port,
        prompt = prompt_path.display(),
    );
    fs::write(&cfg_path, cfg_toml).unwrap();
    let cfg_str = cfg_path.to_str().unwrap();

    // 1. Write two valid `+++` Markdown routine playbooks into `routines_dir`.
    fs::write(
        routines_dir.join("01-pr-review.md"),
        r#"+++
id = "pr-review"
name = "PR Security Review"
agent_id = "core-maintainer"
mode = "readonly"

[[triggers]]
kind = "cron"
expr = "0 9 * * MON-FRI"
tz = "America/New_York"

[filter]
predicates = [
  { path = "data.branch", op = "matches", value = "^(main|release/[0-9.]+)$" }
]
+++

Review open pull requests cleanly.
"#,
    )
    .unwrap();

    fs::write(
        routines_dir.join("02-nightly-clean.md"),
        r#"+++
id = "nightly-clean"
name = "Nightly Cache Audit"
agent_id = "core-maintainer"
mode = "readonly"

[[triggers]]
kind = "interval"
every_ms = 3600000
+++

Inspect spillover cache footprint.
"#,
    )
    .unwrap();

    let mut ok_out = Vec::new();
    run_from_args(
        [
            "feno", "--socket", sock_str, "--json", "doctor", "--config", cfg_str,
        ],
        &mut ok_out,
    )
    .await
    .expect("feno doctor must pass when all *.md playbooks are valid");
    let ok_report: DoctorReport = serde_json::from_slice(&ok_out).unwrap();
    assert!(ok_report.ok);
    let routines_chk = ok_report
        .checks
        .iter()
        .find(|c| c.name == "routines")
        .expect("routines check must be present");
    assert_eq!(routines_chk.status, "ok", "got {routines_chk:?}");
    assert!(
        routines_chk.detail.contains("2 file playbook(s)")
            && routines_chk
                .detail
                .contains("1 inline TOML routine(s) valid"),
        "unexpected routines check detail: {routines_chk:?}"
    );

    // 2. Write a playbook referencing an unknown `agent_id` -> `routines` check fails!
    let bad_agent_md = routines_dir.join("03-unknown-agent.md");
    fs::write(
        &bad_agent_md,
        r#"+++
id = "ghost-routine"
name = "Unknown Agent Routine"
agent_id = "nonexistent-agent"
mode = "readonly"

[[triggers]]
kind = "interval"
every_ms = 60000
+++

Should fail doctor validation.
"#,
    )
    .unwrap();

    let mut bad_agent_out = Vec::new();
    let err = run_from_args(
        [
            "feno", "--socket", sock_str, "--json", "doctor", "--config", cfg_str,
        ],
        &mut bad_agent_out,
    )
    .await
    .expect_err("feno doctor must fail when a playbook references an unknown agent_id");
    assert!(err.to_string().contains("routines"));
    let bad_agent_report: DoctorReport = serde_json::from_slice(&bad_agent_out).unwrap();
    assert!(!bad_agent_report.ok);
    let bad_agent_chk = bad_agent_report
        .checks
        .iter()
        .find(|c| c.name == "routines")
        .unwrap();
    assert_eq!(bad_agent_chk.status, "fail");
    assert!(
        bad_agent_chk
            .detail
            .contains("unknown agent_id 'nonexistent-agent'"),
        "got {bad_agent_chk:?}"
    );
    fs::remove_file(&bad_agent_md).unwrap();

    // 3. Write a playbook with broken cron / invalid regex -> `routines` check fails!
    let bad_frontmatter_md = routines_dir.join("04-broken-cron-and-regex.md");
    fs::write(
        &bad_frontmatter_md,
        r#"+++
id = "broken-regex-routine"
name = "Broken Regex Routine"
agent_id = "core-maintainer"
mode = "readonly"

[[triggers]]
kind = "cron"
expr = "0 9 * * *"
tz = "UTC"

[filter]
predicates = [
  { path = "data.title", op = "matches", value = "(unclosed-group[" }
]
+++

Broken regex predicate must fail doctor.
"#,
    )
    .unwrap();

    let mut bad_regex_out = Vec::new();
    let _ = run_from_args(
        [
            "feno", "--socket", sock_str, "--json", "doctor", "--config", cfg_str,
        ],
        &mut bad_regex_out,
    )
    .await
    .expect_err("feno doctor must fail on broken regex in *.md playbook");
    let bad_regex_report: DoctorReport = serde_json::from_slice(&bad_regex_out).unwrap();
    assert!(!bad_regex_report.ok);
    let bad_regex_chk = bad_regex_report
        .checks
        .iter()
        .find(|c| c.name == "routines")
        .unwrap();
    assert_eq!(bad_regex_chk.status, "fail");
    assert!(
        bad_regex_chk.detail.contains("04-broken-cron-and-regex.md"),
        "got {bad_regex_chk:?}"
    );

    daemon_task.abort();
    provider_task.abort();
}
