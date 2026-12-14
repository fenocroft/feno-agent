use super::{ApiError, ControlState, manager, require_manager, secret_file};
use crate::mcp_host::McpPluginManager;
use axum::{
    Json, Router,
    extract::{Path, State, rejection::JsonRejection},
    http::StatusCode,
    routing::{get, put},
};
use feno_protocol::ui_api::{SecretStatus, WriteSecretRequest};
use futures_util::{StreamExt, stream};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
};

pub(super) fn routes() -> Router<Arc<ControlState>> {
    Router::new()
        .route("/v1/secrets", get(list))
        .route("/v1/secrets/{key}", put(write).delete(delete))
}

fn path(state: &ControlState) -> PathBuf {
    state.store.platform_paths().config_dir.join("secrets.env")
}

async fn list(State(state): State<Arc<ControlState>>) -> Result<Json<Vec<SecretStatus>>, ApiError> {
    let secrets = secret_file::read(&path(&state)).map_err(|_| file_error())?;
    let mut keys: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for key in secrets.values.keys() {
        keys.entry(key.clone()).or_default();
    }
    if let Some(manager) = manager(&state) {
        for config in manager.plugin_configs().values() {
            for key in config
                .env_from_host
                .values()
                .chain(&config.bearer_token_env)
                .map(|key| key.trim())
                .filter(|key| secret_file::valid_key(key))
            {
                keys.entry(key.to_owned())
                    .or_default()
                    .insert("plugin".to_owned());
            }
        }
    }
    let cfg = state.current_config();
    for provider in cfg.providers.values() {
        let key = provider.api_key_env.trim();
        if secret_file::valid_key(key) {
            keys.entry(key.to_owned())
                .or_default()
                .insert("provider".to_owned());
        }
    }
    for agent in &cfg.agents {
        for repo in &agent.repos {
            for raw in [&repo.scm_token_env, &repo.webhook_secret_env] {
                if let Some(key) = raw.as_deref().map(str::trim)
                    && secret_file::valid_key(key)
                {
                    keys.entry(key.to_owned())
                        .or_default()
                        .insert("repo".to_owned());
                }
            }
        }
    }
    if let Some(key) = cfg.daemon.webhook_secret_env.as_deref().map(str::trim)
        && secret_file::valid_key(key)
    {
        keys.entry(key.to_owned())
            .or_default()
            .insert("daemon".to_owned());
    }
    Ok(Json(statuses(keys, &secrets)))
}

fn statuses(
    keys: BTreeMap<String, BTreeSet<String>>,
    secrets: &secret_file::SecretFile,
) -> Vec<SecretStatus> {
    keys.into_iter()
        .map(|(key, sources)| {
            let managed = secrets.values.get(&key);
            let configured = match managed {
                Some(value) => !value.trim().is_empty(),
                None => std::env::var(&key).is_ok_and(|value| !value.trim().is_empty()),
            };
            SecretStatus {
                key,
                configured,
                updated_at: managed.and(secrets.updated_at),
                sources: sources.into_iter().collect(),
            }
        })
        .collect()
}

async fn write(
    State(state): State<Arc<ControlState>>,
    Path(key): Path<String>,
    request: Result<Json<WriteSecretRequest>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let Json(request) = request.map_err(|err| {
        // JSON parser diagnostics may quote a malformed input string.
        if err.status() == StatusCode::PAYLOAD_TOO_LARGE {
            ApiError::PayloadTooLarge("secret request is too large".into())
        } else {
            ApiError::BadRequest("expected a JSON object with a string value".into())
        }
    })?;
    let value = match request {
        WriteSecretRequest::Object { value } | WriteSecretRequest::String(value) => value,
    };
    if !secret_file::valid_value(&value) {
        return Err(ApiError::BadRequest(
            "secret value must be a single line without NUL".into(),
        ));
    }
    change(state, key, Some(value)).await
}

async fn delete(
    State(state): State<Arc<ControlState>>,
    Path(key): Path<String>,
) -> Result<StatusCode, ApiError> {
    change(state, key, None).await
}

async fn change(
    state: Arc<ControlState>,
    key: String,
    value: Option<String>,
) -> Result<StatusCode, ApiError> {
    if !secret_file::valid_key(&key) {
        return Err(ApiError::BadRequest("invalid secret key".into()));
    }
    // Finish publishing the new transport set even if the client disconnects after the rename.
    tokio::spawn(async move {
        let manager = require_manager(&state)?;
        let _guard = manager.control_mutation.lock().await;
        let secret_path = path(&state);
        let mut file = secret_file::read(&secret_path).map_err(|_| file_error())?;
        if file.values.get(&key) == value.as_ref() {
            return Ok(StatusCode::NO_CONTENT);
        }
        if let Some(value) = value {
            file.values.insert(key.clone(), value);
        } else {
            file.values.remove(&key);
        }
        let mut replacements = BTreeMap::new();
        for (id, config) in manager.plugin_configs() {
            if McpPluginManager::secret_keys(&config).contains(key.as_str()) {
                let plugin = manager
                    .make_plugin(&id, &config, &file.values)
                    .map_err(|_| ApiError::Internal("could not reload MCP credentials".into()))?;
                replacements.insert(id, plugin);
            }
        }
        tokio::task::spawn_blocking(move || secret_file::write(&secret_path, &file.values))
            .await
            .map_err(|_| file_error())?
            .map_err(|_| file_error())?;
        let affected = replacements.keys().cloned().collect::<Vec<_>>();
        manager.replace_plugins(replacements).await;
        stream::iter(affected)
            .for_each_concurrent(8, |id| {
                let store = &state.store;
                async move {
                    manager.probe(&id).await;
                    manager.publish_health(store, &id).await;
                }
            })
            .await;
        super::super::config::reload_after_secret_change(&state).await;
        Ok(StatusCode::NO_CONTENT)
    })
    .await
    .map_err(|_| file_error())?
}

fn file_error() -> ApiError {
    ApiError::Internal("could not access managed MCP credentials".into())
}
