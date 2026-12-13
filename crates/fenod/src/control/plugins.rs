use super::{ApiError, ControlState};
use crate::{
    mcp_host::{McpPluginManager, PluginHealth, secrets as secret_file},
    policy::GlobPolicyEvaluator,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    routing::{get, post},
};
use feno_protocol::{
    FenoConfig,
    catalog::CatalogPlugin,
    ui_api::{
        EnablePluginRequest, InstallPluginRequest, InstallPluginResponse, ListPluginsResponse,
        PluginDiscoveryItem, PluginDiscoveryResponse, PluginEnableMethod, PluginInstallMethod,
        PluginRow,
    },
};
use futures_util::{StreamExt, stream};
use serde::de::DeserializeOwned;
use std::{collections::BTreeSet, path::PathBuf, sync::Arc, time::Duration};
use toml_edit::{Item, Table};

// Share WP-15's catalog validation, archive installer and config editor with the CLI.
#[allow(dead_code)]
#[path = "../../../feno/src/commands/plugin/config.rs"]
mod config;
#[allow(dead_code)]
#[path = "../../../feno/src/commands/plugin/index.rs"]
mod index;
#[allow(dead_code)]
#[path = "../../../feno/src/commands/plugin/install.rs"]
mod install;
#[path = "secrets.rs"]
mod secrets;

pub(super) fn routes() -> Router<Arc<ControlState>> {
    Router::new()
        .route("/v1/plugins", get(list))
        .route("/v1/plugins/catalog", get(catalog))
        .route("/v1/plugins/{id}/discovery", get(discovery))
        .route("/v1/plugins/{id}/install", post(install_plugin))
        .route("/v1/plugins/{id}/enable", post(enable_plugin))
        .merge(secrets::routes())
}

fn discovery_item(name: String, description: String) -> PluginDiscoveryItem {
    PluginDiscoveryItem {
        name,
        description: (!description.is_empty()).then_some(description),
    }
}

async fn discovery(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<PluginDiscoveryResponse>, ApiError> {
    let manager = require_manager(&state)?;
    let plugin = manager
        .plugin(&id)
        .ok_or_else(|| ApiError::NotFound("configured plugin not found".into()))?;
    if !plugin.transport.is_connected() {
        manager.invalidate_cache(&id);
    }
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        let tools = manager.discover_tools(&id).await?;
        let events = if manager.plugin_supports_events(&id).await {
            manager.events_list(&id).await?
        } else {
            Vec::new()
        };
        Ok::<_, anyhow::Error>(PluginDiscoveryResponse {
            tools: tools
                .into_iter()
                .map(|tool| discovery_item(tool.name, tool.description))
                .collect(),
            events: events
                .into_iter()
                .map(|event| discovery_item(event.name, event.description))
                .collect(),
        })
    })
    .await;
    manager.publish_health(&state.store, &id).await;
    match result {
        Ok(Ok(discovery)) => Ok(Json(discovery)),
        _ => Err(ApiError::Unavailable(
            "could not discover MCP plugin capabilities".into(),
        )),
    }
}

fn manager(state: &ControlState) -> Option<&Arc<McpPluginManager>> {
    state.chat.as_ref().map(|chat| chat.mcp_plugins())
}

fn require_manager(state: &ControlState) -> Result<&Arc<McpPluginManager>, ApiError> {
    manager(state).ok_or_else(|| ApiError::Internal("MCP manager is unavailable".into()))
}

fn config_path(state: &ControlState) -> PathBuf {
    manager(state)
        .and_then(|manager| manager.config_path())
        .map(|path| path.to_owned())
        .unwrap_or_else(|| state.store.platform_paths().config_file())
}

fn bin_dir(state: &ControlState) -> Result<PathBuf, ApiError> {
    std::path::absolute(state.store.platform_paths().data_dir.join("plugins/bin"))
        .map_err(|_| ApiError::Internal("could not resolve plugin install directory".into()))
}

fn optional_body<T: Default + DeserializeOwned>(body: &Bytes) -> Result<T, ApiError> {
    if body.iter().all(|byte| byte.is_ascii_whitespace()) {
        return Ok(T::default());
    }
    serde_json::from_slice(body)
        .map_err(|_| ApiError::BadRequest("invalid plugin request body".into()))
}

async fn list(State(state): State<Arc<ControlState>>) -> Json<ListPluginsResponse> {
    let configured = manager(&state).map_or_else(BTreeSet::new, |manager| {
        manager.plugin_configs().into_keys().collect()
    });
    let rows = configured
        .into_iter()
        .map(|id| row(&state, id, None, None))
        .collect();
    Json(ListPluginsResponse {
        plugins: rows,
        source: None,
        generated_at: None,
    })
}

async fn catalog(
    State(state): State<Arc<ControlState>>,
) -> Result<Json<ListPluginsResponse>, ApiError> {
    let loaded = index::load(false).await?;
    let bin_dir = bin_dir(&state)?;
    let mut local = manager(&state).map_or_else(BTreeSet::new, |manager| {
        manager.plugin_configs().into_keys().collect()
    });
    for plugin in &loaded.index.plugins {
        local.remove(&plugin.id);
    }
    let mut rows: Vec<_> = stream::iter(loaded.index.plugins)
        .map(|plugin| async {
            let availability = install::availability(&plugin, &bin_dir).await;
            row(&state, plugin.id.clone(), Some(plugin), Some(availability))
        })
        .buffer_unordered(8)
        .collect()
        .await;
    rows.extend(local.into_iter().map(|id| row(&state, id, None, None)));
    rows.sort_by(|left, right| left.id.cmp(&right.id));
    Ok(Json(ListPluginsResponse {
        plugins: rows,
        source: Some(loaded.source.into()),
        generated_at: Some(loaded.index.generated_at),
    }))
}

fn row(
    state: &ControlState,
    id: String,
    catalog: Option<CatalogPlugin>,
    availability: Option<install::Availability>,
) -> PluginRow {
    let manager = manager(state);
    let config = manager.and_then(|manager| manager.plugin_config(&id));
    let enabled_agents = state
        .ingress
        .agent_configs()
        .filter(|agent| {
            manager.is_some_and(|manager| {
                manager
                    .agent_attachments(&agent.id, &agent.mcp)
                    .iter()
                    .any(|att| att.plugin == id)
            })
        })
        .map(|agent| agent.id.clone())
        .collect::<BTreeSet<_>>();
    let mut required_host_env = BTreeSet::new();
    if let Some(plugin) = &catalog {
        required_host_env.extend(
            plugin
                .config_template
                .required_host_env
                .values()
                .chain(&plugin.config_template.bearer_token_env)
                .cloned(),
        );
    }
    if let Some(config) = &config {
        required_host_env.extend(
            config
                .env_from_host
                .values()
                .chain(&config.bearer_token_env)
                .map(|key| key.trim().to_owned()),
        );
    }
    let mut installed_methods = availability
        .map(|available| available.installed_methods())
        .unwrap_or_default();
    if !installed_methods.contains(&"binary")
        && config
            .as_ref()
            .and_then(|config| config.command.as_deref())
            .map(std::path::Path::new)
            .is_some_and(|path| {
                path.is_absolute() && feno_protocol::paths::is_executable_file(path)
            })
    {
        installed_methods.push("binary");
    }
    let health = manager.map_or_else(PluginHealth::default, |manager| manager.health(&id));
    PluginRow {
        name: catalog
            .as_ref()
            .map_or_else(|| id.clone(), |item| item.name.clone()),
        description: catalog
            .as_ref()
            .map(|item| item.description.clone())
            .unwrap_or_default(),
        id,
        catalog,
        installed: !installed_methods.is_empty(),
        installed_methods: installed_methods.into_iter().map(str::to_owned).collect(),
        enabled: config.is_some(),
        enabled_agents: enabled_agents.into_iter().collect(),
        connected: health.connected,
        tools_count: health.tools_count,
        schema_tokens: health.schema_tokens,
        events_supported: health.events_supported,
        last_error: health.last_error,
        required_host_env: required_host_env.into_iter().collect(),
    }
}

async fn lookup(id: &str) -> Result<CatalogPlugin, ApiError> {
    index::load(false)
        .await?
        .index
        .plugins
        .into_iter()
        .find(|plugin| plugin.id == id)
        .ok_or_else(|| ApiError::NotFound("plugin not found in the catalog".into()))
}

async fn install_plugin(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Json<InstallPluginResponse>, ApiError> {
    let req: InstallPluginRequest = optional_body(&body)?;
    let plugin = lookup(&id).await?;
    let method = match req.method.unwrap_or_default() {
        PluginInstallMethod::Auto => install::InstallMethod::Auto,
        PluginInstallMethod::Package => install::InstallMethod::Package,
        PluginInstallMethod::Binary => install::InstallMethod::Binary,
        PluginInstallMethod::Container => install::InstallMethod::Container,
    };
    let bin_dir = bin_dir(&state)?;
    let manager = require_manager(&state)?;
    let _guard = manager.control_mutation.lock().await;
    let message = install::install(&plugin, method, &bin_dir)
        .await
        .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;
    Ok(Json(InstallPluginResponse { id, message }))
}

async fn enable_plugin(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Json<PluginRow>, ApiError> {
    let req: EnablePluginRequest = optional_body(&body)?;
    let plugin = lookup(&id).await?;
    tokio::spawn(apply_enable(state, plugin, req))
        .await
        .map_err(|_| ApiError::Internal("could not enable plugin".into()))?
        .map(Json)
}

async fn apply_enable(
    state: Arc<ControlState>,
    plugin: CatalogPlugin,
    req: EnablePluginRequest,
) -> Result<PluginRow, ApiError> {
    let manager = require_manager(&state)?;
    let _guard = manager.control_mutation.lock().await;
    let bin_dir = bin_dir(&state)?;
    let available = install::availability(&plugin, &bin_dir).await;
    let method = match req.method.unwrap_or_default() {
        PluginEnableMethod::Auto => install::EnableMethod::Auto,
        PluginEnableMethod::Binary => install::EnableMethod::Binary,
        PluginEnableMethod::Container => install::EnableMethod::Container,
    };
    let secrets =
        secret_file::read(&state.store.platform_paths().config_dir.join("secrets.env"))
            .map_err(|_| ApiError::Internal("could not read managed MCP credentials".into()))?;
    let config_path = config_path(&state);
    let id = plugin.id.clone();
    let agent_id = req.agent_id;
    if agent_id
        .as_ref()
        .is_some_and(|id| state.ingress.agent_config(id).is_none())
    {
        return Err(ApiError::NotFound("agent not found".into()));
    }
    let (plugin, available, policy, updated) = tokio::task::spawn_blocking(move || {
        let (policy, updated) = config::edit(&config_path, |doc, current| {
            if let Some(agent_id) = &agent_id {
                config::enable(doc, current.mcp_plugins.get(&plugin.id), &plugin, agent_id,
                    &bin_dir, &available, method)?;
                let edited = FenoConfig::from_toml_str(&doc.to_string())?;
                let agent = edited.agents.into_iter().find(|agent| &agent.id == agent_id)
                    .context("agent is missing from edited configuration")?;
                let policy = Arc::new(GlobPolicyEvaluator::from_config(&agent.policy)?);
                return Ok(Some((agent.id, agent.mcp, policy)));
            }
            enable_global(doc, current, &plugin, &bin_dir, &available, method)?;
            Ok(None)
        })?;
        Ok::<_, anyhow::Error>((plugin, available, policy, updated))
    }).await.map_err(|_| ApiError::Internal("could not edit daemon configuration".into()))?
        .map_err(|_| ApiError::BadRequest("could not enable plugin in daemon configuration; check delivery availability and the configured agent".into()))?;
    let cfg = updated
        .mcp_plugins
        .get(&id)
        .ok_or_else(|| ApiError::Internal("plugin is missing from edited configuration".into()))?;
    if manager.plugin_config(&id).as_ref() != Some(cfg) || !manager.health(&id).connected {
        manager
            .reload_plugin(&id, cfg, &secrets.values)
            .await
            .map_err(|_| ApiError::Internal("could not reload plugin".into()))?;
    }
    if let Some((agent, attachments, policy)) = policy {
        manager.set_agent_mcp(agent, attachments, policy);
    }
    manager.probe(&id).await;
    manager.publish_health(&state.store, &id).await;
    Ok(row(&state, id, Some(plugin), Some(available)))
}

fn enable_global(
    doc: &mut toml_edit::DocumentMut,
    current: &FenoConfig,
    plugin: &CatalogPlugin,
    bin_dir: &std::path::Path,
    available: &install::Availability,
    method: install::EnableMethod,
) -> Result<()> {
    if let Some(existing) = current.mcp_plugins.get(&plugin.id) {
        if method != install::EnableMethod::Auto {
            ensure!(
                available.select(plugin, method)?
                    == config::configured_delivery(Some(plugin), existing, bin_dir),
                "requested delivery does not match the existing plugin configuration"
            );
        }
        return Ok(());
    }
    let delivery = available.select(plugin, method)?;
    ensure!(
        !plugin.distribution.pending_first_release || available.binary.is_some(),
        "plugin release is pending"
    );
    if delivery == install::Delivery::Binary {
        ensure!(available.binary.is_some(), "plugin binary is not installed");
    }
    if delivery == install::Delivery::Container {
        install::ensure_rootless()?;
        ensure!(
            available.container
                || (method == install::EnableMethod::Auto
                    && plugin.distribution.kind
                        == feno_protocol::catalog::CatalogDistributionKind::ContainerStdio),
            "plugin container image is not installed"
        );
    }
    let mut preview: toml_edit::DocumentMut =
        config::preview(plugin, bin_dir, available, delivery)?.parse()?;
    let launch = preview["mcp_plugins"]
        .as_table_like_mut()
        .and_then(|plugins| plugins.remove(&plugin.id))
        .context("missing preview definition")?;
    if doc.get("mcp_plugins").is_none() {
        doc["mcp_plugins"] = Item::Table(Table::new());
    }
    doc["mcp_plugins"]
        .as_table_like_mut()
        .context("mcp_plugins must be a table")?
        .insert(&plugin.id, launch);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CroftManager, ModelProvider, PolicyDecision, PolicyEvaluator,
        chat::ChatCoordinator,
        context::ZeroVectorContextEngine,
        croft::podman::PodmanCroftManager,
        ingress::IngressEngine,
        orchestrator::Orchestrator,
        policy::{HostAndCroftToolRouter, MultiForgeScmProvider},
        store::StateStore,
    };
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use feno_protocol::{
        ContextPayload, ModelOutput, RunMode, catalog::CatalogIndex, paths::PlatformPaths,
    };
    use http_body_util::BodyExt;
    use serde_json::json;
    use std::{collections::HashMap, fs, io, os::unix::fs::PermissionsExt, sync::Mutex};
    use tokio::sync::Notify;
    use tower::ServiceExt;

    struct UnusedModel;

    #[async_trait::async_trait]
    impl ModelProvider for UnusedModel {
        fn model_id(&self) -> &str {
            "unused"
        }
        fn max_context_tokens(&self) -> i64 {
            32_768
        }
        async fn complete(&self, _: &ContextPayload) -> Result<ModelOutput> {
            unreachable!("the control plane does not call a model");
        }
    }

    async fn test_state(tmp: &std::path::Path, raw_config: &str) -> Arc<ControlState> {
        let cfg = FenoConfig::from_toml_str(raw_config).unwrap();
        let paths = PlatformPaths {
            config_dir: tmp.join("config"),
            data_dir: tmp.join("data"),
            share_dir: tmp.join("share"),
            socket_dir: tmp.join("socket"),
        };
        fs::create_dir_all(&paths.config_dir).unwrap();
        let config_path = tmp.join("custom-fenod.toml");
        fs::write(&config_path, raw_config).unwrap();
        let store = StateStore::open(&tmp.join("state.db"))
            .await
            .unwrap()
            .with_platform_paths(paths);
        let client = reqwest::Client::new();
        let plugins = Arc::new(
            McpPluginManager::from_configs(&cfg.mcp_plugins, client.clone())
                .unwrap()
                .with_control_paths(config_path, store.platform_paths())
                .unwrap(),
        );
        let wake = Arc::new(Notify::new());
        let model = Arc::new(UnusedModel) as Arc<dyn ModelProvider>;
        let gates = cfg
            .agents
            .iter()
            .map(|agent| (agent.id.clone(), model.clone()))
            .collect::<HashMap<_, _>>();
        let ingress =
            Arc::new(IngressEngine::new(store.clone(), &cfg.agents, gates, wake.clone()).unwrap());
        let croft = Arc::new(
            PodmanCroftManager::new(
                tmp.join("worktrees"),
                tmp.join("socket"),
                cfg.agents.clone(),
            )
            .unwrap(),
        ) as Arc<dyn CroftManager>;
        let context = Arc::new(ZeroVectorContextEngine::new(
            store.clone(),
            tmp.join("mirrors"),
            tmp.join("worktrees"),
            &cfg.agents,
        ));
        let router = Arc::new(
            HostAndCroftToolRouter::new(
                store.clone(),
                context.clone(),
                croft.clone(),
                Arc::new(MultiForgeScmProvider::new(client.clone())),
                tmp.join("worktrees"),
                &cfg.agents,
            )
            .with_mcp_plugins(plugins.clone()),
        );
        let orchestrator = Arc::new(Orchestrator::new(
            store.clone(),
            Vec::new(),
            context,
            croft.clone(),
            router,
            tmp.join("worktrees"),
            client,
            wake,
        ));
        let chat = ChatCoordinator::from_config(
            store.clone(),
            ingress.clone(),
            orchestrator.clone(),
            plugins,
            &cfg,
        );
        Arc::new(ControlState::new(store, ingress, orchestrator, croft).with_chat_coordinator(chat))
    }

    async fn call(app: &Router, method: &str, uri: &str, body: &str, status: StatusCode) -> String {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_owned()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), status);
        String::from_utf8(
            response
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap()
    }

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

    impl io::Write for CapturedLogs {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn secrets_write_only_invariants_test() {
        let logs = CapturedLogs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let _capture = tracing::subscriber::set_default(subscriber);

        let tmp = tempfile::tempdir().unwrap();
        let original = include_str!("../../../../config/fenod.example.toml");
        let state = test_state(tmp.path(), original).await;
        let app = routes().with_state(state.clone());
        let manager = require_manager(&state).unwrap();
        let bin_dir = bin_dir(&state).unwrap();
        fs::create_dir_all(&bin_dir).unwrap();
        let executable = bin_dir.join("feno-mcp-github");
        fs::write(&executable, r#"#!/bin/sh
printf 'credential-check: %s\n' "$GITHUB_TOKEN" >&2
while IFS= read -r line; do
    case "$line" in
        *'"method":"initialize"'*)
            printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"capabilities":{"extensions":{"io.modelcontextprotocol/events":{}}}}}'
            ;;
        *'"method":"tools/list"'*)
            tool=get_issue
            case "$GITHUB_TOKEN" in rotation-value-456) tool=search_issues ;; esac
            printf '{"jsonrpc":"2.0","id":10,"result":{"tools":[{"name":"%s","description":"%s"}]}}\n' "$tool" "$GITHUB_TOKEN"
            ;;
        *'"method":"events/list"'*)
            printf '%s\n' '{"jsonrpc":"2.0","id":11,"result":{"events":[{"name":"issue.labeled"}]}}'
            ;;
    esac
done
"#).unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();

        let index: CatalogIndex =
            serde_json::from_str(include_str!("../../../feno/src/commands/bootstrap.json"))
                .unwrap();
        let mut github = index
            .plugins
            .into_iter()
            .find(|entry| entry.id == "github")
            .unwrap();
        let key = "FENO_WP23_TEST_SECRET";
        github
            .config_template
            .required_host_env
            .insert("GITHUB_TOKEN".into(), key.into());
        let agent = "core-maintainer";
        let enabled = apply_enable(
            state.clone(),
            github,
            EnablePluginRequest {
                agent_id: Some(agent.into()),
                method: Some(PluginEnableMethod::Binary),
            },
        )
        .await
        .unwrap();
        assert!(!enabled.connected);
        assert!(enabled.last_error.is_some());
        assert_eq!(enabled.enabled_agents, [agent]);
        let failed = call(
            &app,
            "GET",
            "/v1/plugins/github/discovery",
            "",
            StatusCode::SERVICE_UNAVAILABLE,
        )
        .await;
        assert!(!failed.contains(key));
        let config = fs::read_to_string(manager.config_path().unwrap()).unwrap();
        assert!(config.contains("# --- Named Model Profiles ---"));
        assert!(config.contains("[mcp_plugins.github]"));
        let policy = manager.agent_policy(agent).unwrap();
        assert_eq!(
            policy
                .evaluate(RunMode::Mutating, "mcp.github.post_comment", &json!({}))
                .0,
            PolicyDecision::RequireApproval
        );

        let endpoint = format!("/v1/secrets/{key}");
        let before = call(&app, "GET", "/v1/secrets", "", StatusCode::OK).await;
        let before: Vec<feno_protocol::ui_api::SecretStatus> =
            serde_json::from_str(&before).unwrap();
        assert_eq!(before[0].key, key);
        assert!(!before[0].configured);

        let secret = "super-secret-value-123";
        assert!(
            call(
                &app,
                "PUT",
                &endpoint,
                &json!({"value": secret}).to_string(),
                StatusCode::NO_CONTENT
            )
            .await
            .is_empty()
        );
        let first = manager.discover_tools("github").await.unwrap();
        assert_eq!(first[0].name, "get_issue");
        assert_eq!(first[0].description, "[REDACTED]");
        assert!(manager.health("github").connected);
        assert!(manager.health("github").events_supported);
        let discovery = call(
            &app,
            "GET",
            "/v1/plugins/github/discovery",
            "",
            StatusCode::OK,
        )
        .await;
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&discovery).unwrap(),
            json!({
                "tools": [{"name": "get_issue", "description": "[REDACTED]"}],
                "events": [{"name": "issue.labeled"}],
            })
        );

        let after = call(&app, "GET", "/v1/secrets", "", StatusCode::OK).await;
        assert!(!after.contains(secret));
        let after: Vec<feno_protocol::ui_api::SecretStatus> = serde_json::from_str(&after).unwrap();
        assert_eq!(after[0].key, key);
        assert!(after[0].configured);
        assert!(after[0].updated_at.is_some());
        let secret_path = state.store.platform_paths().config_dir.join("secrets.env");
        assert_eq!(
            fs::metadata(&secret_path).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let invalid = call(
            &app,
            "PUT",
            &endpoint,
            &json!({"value": format!("{secret}\n")}).to_string(),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(!invalid.contains(secret));
        call(
            &app,
            "PUT",
            &endpoint,
            &json!("rotation-value-456").to_string(),
            StatusCode::NO_CONTENT,
        )
        .await;
        assert_eq!(
            manager.discover_tools("github").await.unwrap()[0].name,
            "search_issues"
        );
        call(&app, "DELETE", &endpoint, "", StatusCode::NO_CONTENT).await;
        assert!(!manager.health("github").connected);
        assert!(secret_file::read(&secret_path).unwrap().values.is_empty());
        let events = state
            .store
            .ui_events_page(Some(0), false)
            .await
            .unwrap()
            .events;
        assert!(
            events
                .iter()
                .any(|event| event.event_type == "plugin.health_changed"
                    && event.payload_json.contains(r#""connected":true"#))
        );
        assert!(
            events
                .iter()
                .all(|event| !event.payload_json.contains(secret)
                    && !event.payload_json.contains("rotation-value-456"))
        );
        manager.shutdown().await;
        let logs = logs.0.lock().unwrap();
        let logs = String::from_utf8_lossy(&logs);
        assert!(logs.contains("MCP plugin stderr contained a redacted credential"));
        assert!(!logs.contains(secret));
        assert!(!logs.contains("rotation-value-456"));
    }
}
