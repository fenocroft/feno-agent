use super::{ApiError, ControlState};
use crate::providers::acp::registry::{install_acp_agent, list_acp_registry};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, Query, State},
    routing::{get, post},
};
use feno_protocol::ui_api::{
    AcpInstallMethod, InstallAcpAgentRequest, InstallAcpAgentResponse, ListAcpRegistryResponse,
};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Debug, Default, Deserialize)]
struct RegistryQuery {
    #[serde(default)]
    refresh: bool,
}

pub(super) fn routes() -> Router<Arc<ControlState>> {
    Router::new()
        .route("/v1/acp/registry", get(handle_list_registry))
        .route("/v1/acp/registry/{id}/install", post(handle_install_agent))
}

async fn handle_list_registry(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<RegistryQuery>,
) -> Result<Json<ListAcpRegistryResponse>, ApiError> {
    let paths = state.store.platform_paths();
    let response = list_acp_registry(paths, query.refresh)
        .await
        .map_err(|err| ApiError::Unavailable(format!("{err:#}")))?;
    Ok(Json(response))
}

async fn handle_install_agent(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Json<InstallAcpAgentResponse>, ApiError> {
    let req: InstallAcpAgentRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        InstallAcpAgentRequest::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|_| ApiError::BadRequest("invalid ACP install request body".into()))?
    };
    let paths = state.store.platform_paths();
    let method = req.method.unwrap_or(AcpInstallMethod::Auto);
    let response = install_acp_agent(paths, &id, method).await.map_err(|err| {
        let msg = format!("{err:#}");
        if msg.contains("not found") {
            ApiError::NotFound(msg)
        } else if msg.contains("CHECKSUM_MISMATCH")
            || msg.contains("invalid ")
            || msg.contains("does not publish")
        {
            ApiError::BadRequest(msg)
        } else {
            ApiError::Internal(msg)
        }
    })?;
    Ok(Json(response))
}
