use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::get,
};
use feno::run_from_args;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::net::TcpListener;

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

#[derive(Default)]
struct MockState {
    refresh_hits: AtomicUsize,
}

#[derive(Deserialize)]
struct RefreshQuery {
    #[serde(default)]
    refresh: bool,
}

fn sample_config() -> Value {
    json!({
        "daemon": {
            "config_path": "/tmp/fenod.toml",
            "control_unix_socket": "/tmp/control.sock",
            "control_tcp_bind": null,
            "control_bearer_token_env": null,
            "webhook_secret_env": null,
            "public_webhook_base_url": null,
            "routines_dir": null,
            "state_db": "/tmp/state.db",
            "mirror_dir": "/tmp/mirrors",
            "worktree_dir": "/tmp/worktrees",
            "socket_dir": "/tmp/run"
        },
        "providers": [
            {
                "id": "ollama",
                "protocol": "openai_chat",
                "base_url": "http://127.0.0.1:11434/v1",
                "api_key_env": "",
                "api_key_configured": false,
                "max_concurrency": 2,
                "enable_explicit_cache_breakpoints": false,
                "extra_headers": {}
            }
        ],
        "models": [
            {
                "id": "primary",
                "provider": "ollama",
                "model": "qwen3:30b",
                "max_context_tokens": 65536,
                "max_output_tokens": 4096,
                "temperature": 0.0
            },
            {
                "id": "stale",
                "provider": "ollama",
                "model": "old-model",
                "max_context_tokens": 32768,
                "max_output_tokens": 4096,
                "temperature": 0.0
            }
        ],
        "agents": [
            {
                "id": "workstation",
                "gate_model": "primary",
                "worker_model": "primary",
                "compactor_model": null,
                "escalation_model": null,
                "system_prompt_file": "/tmp/prompt.md",
                "system_prompt": "",
                "croft_kind": "native",
                "croft_image": "",
                "network_mode": "allowlist",
                "allow_domains": [],
                "max_ephemeral_workers": 2,
                "heartbeat_interval": "30m",
                "max_steps_per_wake": 25,
                "skills": ["*"],
                "allow_repo_skills": false,
                "autonomous_tools": [],
                "require_approval_tools": [],
                "deny_tools": [],
                "repos": [],
                "mcp_plugins": [],
                "announce_channels": [],
                "mention_approvers_on_gate": true
            }
        ],
        "chat": {
            "status_edit_interval_ms": 3000,
            "diff_preview_max_chars": 1800,
            "approvers": [],
            "steerers": [],
            "viewers": []
        },
        "setup_needed": false,
        "restart_required": false,
        "supervised": false
    })
}

fn sample_provider_discovery(cached: bool) -> Value {
    json!({
        "provider_id": "ollama",
        "protocol": "openai_chat",
        "reachable": true,
        "status_code": 200,
        "latency_ms": 8,
        "fetched_at_ms": 1700000000000_i64,
        "cached": cached,
        "models": [
            {
                "id": "qwen3:30b",
                "display_name": "Qwen 3 30B",
                "context_window": 65536,
                "is_default": false
            },
            {
                "id": "llama3.3:70b",
                "is_default": false
            }
        ]
    })
}

async fn start_mock_server() -> (String, Arc<MockState>) {
    let state = Arc::new(MockState::default());
    let router = Router::new()
        .route("/v1/config", get(|| async { Json(sample_config()) }))
        .route(
            "/v1/models/discover",
            get(|State(st): State<Arc<MockState>>, Query(q): Query<RefreshQuery>| async move {
                if q.refresh {
                    st.refresh_hits.fetch_add(1, Ordering::SeqCst);
                }
                Json(json!({
                    "providers": [sample_provider_discovery(!q.refresh)],
                    "profile_availability": {
                        "primary": "available",
                        "stale": "unavailable"
                    }
                }))
            }),
        )
        .route(
            "/v1/config/providers/{id}/models",
            get(
                |State(st): State<Arc<MockState>>,
                 Path(id): Path<String>,
                 Query(q): Query<RefreshQuery>| async move {
                    if q.refresh {
                        st.refresh_hits.fetch_add(1, Ordering::SeqCst);
                    }
                    if id != "ollama" {
                        return (
                            StatusCode::NOT_FOUND,
                            Json(json!({ "error": "provider not found" })),
                        );
                    }
                    (StatusCode::OK, Json(sample_provider_discovery(!q.refresh)))
                },
            ),
        )
        .with_state(Arc::clone(&state));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), state)
}

#[tokio::test]
async fn feno_models_lists_profiles_availability_and_discovered_models() {
    let (base_url, state) = start_mock_server().await;

    // 1. Default human-readable output
    let mut buf = SharedBuffer::default();
    run_from_args(
        ["feno", "--url", &base_url, "models"],
        &mut buf,
    )
    .await
    .unwrap();
    let text = buf.snapshot();
    assert!(text.contains("Configured model profiles:"));
    assert!(text.contains("primary"));
    assert!(text.contains("available"));
    assert!(text.contains("not advertised"));
    assert!(text.contains("workstation (worker,gate)"));
    assert!(text.contains("Available models by provider:"));
    assert!(text.contains("qwen3:30b"));
    assert!(text.contains("Qwen 3 30B"));
    assert!(text.contains("llama3.3:70b"));

    // 2. Single provider + --refresh + --json
    let mut json_buf = SharedBuffer::default();
    run_from_args(
        [
            "feno",
            "--url",
            &base_url,
            "--json",
            "models",
            "--provider",
            "ollama",
            "--refresh",
        ],
        &mut json_buf,
    )
    .await
    .unwrap();
    assert_eq!(state.refresh_hits.load(Ordering::SeqCst), 1);
    let parsed: Value = serde_json::from_str(&json_buf.snapshot()).unwrap();
    assert_eq!(parsed["providers"][0]["provider_id"], "ollama");
    assert_eq!(parsed["providers"][0]["cached"], false);
    assert_eq!(parsed["profiles"][0]["availability"], "available");
    assert_eq!(parsed["profiles"][1]["availability"], "unavailable");

    // 3. --available-only omits the configured profiles section
    let mut avail_buf = SharedBuffer::default();
    run_from_args(
        ["feno", "--url", &base_url, "models", "--available-only"],
        &mut avail_buf,
    )
    .await
    .unwrap();
    let avail_text = avail_buf.snapshot();
    assert!(!avail_text.contains("Configured model profiles:"));
    assert!(avail_text.contains("qwen3:30b"));
}
