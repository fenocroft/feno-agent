use super::{ApiError, ControlState};
use crate::{skills::valid_slug, store::InteractiveRunOptions};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use feno_protocol::{
    RunMode,
    ui_api::{
        AgentRepoSummary, AgentSummary, CreateRunRequest, CreateRunResponse, ListAgentsResponse,
        ListRunStepsResponse, RunDiffResponse,
    },
};
use std::{collections::HashSet, sync::Arc};

pub(super) fn routes() -> Router<Arc<ControlState>> {
    Router::new()
        .route("/v1/runs", post(create_run))
        .route("/v1/runs/{id}/diff", get(run_diff))
        .route("/v1/runs/{id}/steps", get(run_steps))
        .route("/v1/agents", get(list_agents))
}

async fn create_run(
    State(state): State<Arc<ControlState>>,
    Json(request): Json<CreateRunRequest>,
) -> Result<(StatusCode, Json<CreateRunResponse>), ApiError> {
    let agent = state
        .ingress
        .agent_config(&request.agent_id)
        .ok_or_else(|| ApiError::NotFound(format!("agent '{}' not found", request.agent_id)))?;
    let goal = request.goal.trim();
    if goal.is_empty() || goal.contains('\0') {
        return Err(ApiError::BadRequest("goal must contain text".into()));
    }
    let repo = match request.repo_id.as_deref() {
        Some(id) => Some(
            agent
                .repos
                .iter()
                .find(|repo| repo.id == id)
                .ok_or_else(|| {
                    ApiError::NotFound(format!("repo '{id}' is not configured for this agent"))
                })?,
        ),
        None => agent.repos.first(),
    };
    let branch_or_ref = request.branch_or_ref.as_deref();
    if let Some(reference) = branch_or_ref
        && (repo.is_none()
            || reference.is_empty()
            || reference.len() > 1024
            || reference.starts_with('-')
            || reference
                .chars()
                .any(|c| c.is_whitespace() || c.is_control()))
    {
        return Err(ApiError::BadRequest(
            "branch_or_ref requires a configured repo and a valid ref".into(),
        ));
    }
    if request.mode == RunMode::Mutating
        && let Some(primary) = agent.repos.first()
    {
        if repo.map(|repo| &repo.id) != Some(&primary.id) {
            return Err(ApiError::BadRequest(
                "mutating runs use the agent's primary repo".into(),
            ));
        }
        if let Some(reference) = branch_or_ref
            && reference != "HEAD"
            && primary.watch_branches.first().map(String::as_str) != Some(reference)
        {
            return Err(ApiError::BadRequest(
                "mutating runs use the agent's primary branch".into(),
            ));
        }
    }
    let mut seen = HashSet::new();
    if request.preload_skills.len() > 32
        || request
            .preload_skills
            .iter()
            .any(|slug| !valid_slug(slug) || !seen.insert(slug))
    {
        return Err(ApiError::BadRequest(
            "preload_skills must contain at most 32 distinct skill slugs".into(),
        ));
    }
    if let Some(parent_id) = request.parent_thread_run_id.as_deref() {
        let parent = state
            .store
            .get_run_summary(parent_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("parent run '{parent_id}' not found")))?;
        if parent.agent_id != agent.id {
            return Err(ApiError::BadRequest(
                "parent run belongs to another agent".into(),
            ));
        }
    }

    let run_id = state
        .store
        .create_interactive_run(
            &agent.id,
            request.mode,
            goal,
            repo.map(|repo| repo.id.as_str()),
            InteractiveRunOptions {
                branch_or_ref,
                preload_skills: &request.preload_skills,
                parent_thread_run_id: request.parent_thread_run_id.as_deref(),
            },
        )
        .await?;
    state.orchestrator.notify();
    Ok((StatusCode::CREATED, Json(CreateRunResponse { run_id })))
}

async fn run_diff(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<RunDiffResponse>, ApiError> {
    let run = state
        .store
        .get_run_summary(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("run '{id}' not found")))?;
    Ok(Json(state.orchestrator.run_diff(&run).await?))
}

async fn run_steps(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<ListRunStepsResponse>, ApiError> {
    if state.store.get_run_summary(&id).await?.is_none() {
        return Err(ApiError::NotFound(format!("run '{id}' not found")));
    }
    let steps = state.store.list_steps_after(&id, 0).await?;
    Ok(Json(ListRunStepsResponse { steps }))
}

async fn list_agents(
    State(state): State<Arc<ControlState>>,
) -> Result<Json<ListAgentsResponse>, ApiError> {
    let mut statuses = state.store.list_agent_statuses().await?;
    let mut agents = Vec::new();
    for agent in state.ingress.agent_configs() {
        let status = statuses.remove(&agent.id).unwrap_or_else(|| "IDLE".into());
        let repos = agent
            .repos
            .iter()
            .map(|repo| AgentRepoSummary {
                id: repo.id.clone(),
                watch_branches: repo.watch_branches.clone(),
            })
            .collect();
        agents.push(AgentSummary {
            id: agent.id.clone(),
            status,
            model_id: agent.worker_model.clone(),
            repos,
        });
    }
    Ok(Json(ListAgentsResponse { agents }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        context::ZeroVectorContextEngine,
        croft::podman::PodmanCroftManager,
        ingress::IngressEngine,
        orchestrator::Orchestrator,
        policy::{HostAndCroftToolRouter, MultiForgeScmProvider},
        providers::build_provider_registry,
        store::StateStore,
    };
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use feno_protocol::FenoConfig;
    use http_body_util::BodyExt;
    use serde_json::{Value, json};
    use tokio::sync::Notify;
    use tower::ServiceExt;

    #[tokio::test]
    async fn interactive_run_endpoints() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        let mut config: FenoConfig =
            toml::from_str(include_str!("../../../../config/fenod.example.toml")).unwrap();
        config.providers.retain(|id, _| id == "local_vllm");
        config.models.retain(|id, _| id == "local_primary");
        config.agents.truncate(1);
        config.agents[0].escalation_model = None;
        config.agents[0].croft.kind = feno_protocol::CroftKind::Native;
        config.agents[0].repos = vec![
            toml::from_str(
                r#"
            id = "project"
            remote = "https://example.invalid/repo.git"
            watch_branches = ["main", "feature"]
        "#,
            )
            .unwrap(),
        ];
        let agent = &config.agents[0];
        store
            .upsert_agent(&agent.id, &agent.id, agent.croft.kind, None, None)
            .await
            .unwrap();
        let wake = Arc::new(Notify::new());
        let client = reqwest::Client::new();
        let providers = build_provider_registry(&config, client.clone()).unwrap();
        let ingress = Arc::new(
            IngressEngine::from_config(store.clone(), &config, &providers, wake.clone()).unwrap(),
        );
        let context = Arc::new(ZeroVectorContextEngine::from_config(store.clone(), &config));
        let croft = Arc::new(PodmanCroftManager::from_config(&config).unwrap());
        let tools = Arc::new(HostAndCroftToolRouter::from_config(
            store.clone(),
            context.clone(),
            croft.clone(),
            Arc::new(MultiForgeScmProvider::new(client.clone())),
            &config,
        ));
        let orchestrator = Arc::new(
            Orchestrator::from_config(
                store.clone(),
                &config,
                &providers,
                context,
                croft.clone(),
                tools,
                client,
                wake,
            )
            .unwrap(),
        );
        let app = super::super::build_control_router(Arc::new(ControlState::new(
            store.clone(),
            ingress,
            orchestrator,
            croft,
        )));

        let (trigger, _) = store
            .insert_event_with_origin(&agent.id, "cli", "parent-trigger", "{}", true)
            .await
            .unwrap();
        let parent = store
            .create_run_with_initial_turn(
                &agent.id,
                Some(&trigger),
                RunMode::Readonly,
                "parent",
                Some("project"),
                "parent",
            )
            .await
            .unwrap();
        let response = app.clone().oneshot(Request::post("/v1/runs")
            .header("content-type", "application/json")
            .body(Body::from(json!({
                "agent_id": agent.id, "goal": "Review the branch", "mode": "readonly",
                "repo_id": "project", "branch_or_ref": "feature", "preload_skills": ["audit"],
                "parent_thread_run_id": parent,
            }).to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let created: CreateRunResponse =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        let run = store
            .get_run_summary(&created.run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.repo_id.as_deref(), Some("project"));
        assert_eq!(run.state, "QUEUED");
        assert_eq!(
            store.interactive_run_options(&run.id).await.unwrap(),
            (Some("feature".into()), vec!["audit".into()])
        );
        let linked_parent: String = sqlx::query_scalar(
            "SELECT parent_thread_run_id FROM interactive_runs WHERE run_id = ?1",
        )
        .bind(&run.id)
        .fetch_one(&store.reader)
        .await
        .unwrap();
        assert_eq!(linked_parent, parent);

        let detail = app
            .clone()
            .oneshot(
                Request::get(format!("/v1/runs/{}", run.id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let detail = to_bytes(detail.into_body(), 4096).await.unwrap();
        let legacy_detail: feno_protocol::RunDetailResponse =
            serde_json::from_slice(&detail).unwrap();
        assert_eq!(legacy_detail.run.id, run.id);
        let detail: feno_protocol::ui_api::UiRunDetailResponse =
            serde_json::from_slice(&detail).unwrap();
        assert_eq!(detail.goal.as_deref(), Some("Review the branch"));
        assert_eq!(
            detail.parent_thread_run_id.as_deref(),
            Some(parent.as_str())
        );
        assert_eq!(detail.run.trigger_source.as_deref(), Some("ui"));
        assert_eq!(
            detail.run.provenance_trust,
            Some(feno_protocol::ui_api::RunProvenanceTrust::Untrusted)
        );

        let list = app
            .clone()
            .oneshot(Request::get("/v1/runs").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let list = to_bytes(list.into_body(), 4096).await.unwrap();
        let legacy_list: feno_protocol::ListRunsResponse = serde_json::from_slice(&list).unwrap();
        assert_eq!(legacy_list.runs.len(), 2);
        let list: feno_protocol::ui_api::UiListRunsResponse =
            serde_json::from_slice(&list).unwrap();
        let parent_summary = list
            .runs
            .iter()
            .find(|entry| entry.summary.id == parent)
            .unwrap();
        assert_eq!(parent_summary.trigger_source.as_deref(), Some("cli"));
        assert_eq!(
            parent_summary.provenance_trust,
            Some(feno_protocol::ui_api::RunProvenanceTrust::Trusted)
        );

        let steps = app
            .clone()
            .oneshot(
                Request::get(format!("/v1/runs/{}/steps", run.id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let steps: ListRunStepsResponse =
            serde_json::from_slice(&to_bytes(steps.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(steps.steps.len(), 1);
        assert_eq!(steps.steps[0].kind, "SYSTEM_EVENT");
        assert_eq!(steps.steps[0].seq, 1);
        assert_eq!(detail.run.created_at, Some(steps.steps[0].created_at));

        let replay = app
            .clone()
            .oneshot(
                Request::get("/v1/events/stream?after_seq=0")
                    .header("Last-Event-ID", "2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(replay.status(), StatusCode::OK);
        let frame = replay
            .into_body()
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert!(std::str::from_utf8(&frame).unwrap().contains("id: 3\n"));

        let response = app
            .clone()
            .oneshot(
                Request::get(format!("/v1/runs/{}/diff", run.id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let diff: RunDiffResponse =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(diff.run_id, run.id);
        assert!(diff.patch.is_empty() && diff.files.is_empty());

        let response = app
            .oneshot(Request::get("/v1/agents").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let payload: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(payload["agents"][0]["id"], agent.id);
        assert_eq!(
            payload["agents"][0]["repos"][0]["watch_branches"],
            json!(["main", "feature"])
        );
    }
}
