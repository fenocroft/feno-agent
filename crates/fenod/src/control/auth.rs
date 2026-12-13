use super::{ApiError, ControlState};
use crate::store::StateStore;
use anyhow::{Context, Result, anyhow};
use argon2::{
    Argon2, PasswordHash, PasswordHasher, PasswordVerifier,
    password_hash::{Error as PasswordError, SaltString},
};
use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, MatchedPath, Path, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header, uri::Authority},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::get,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use feno_protocol::ui_api::{
    CallerRole as Role, CreateSessionRequest, CreateTokenRequest, CreatedToken, ListTokensResponse,
    RevokeTokenResponse, SessionResponse, TokenMetadata,
};
use futures_util::StreamExt;
use rand_08::{Rng, RngCore, distributions::Alphanumeric, rngs::OsRng};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::sync::{Semaphore, watch};
use ulid::Ulid;

const SESSION_COOKIE: &str = "feno_session";
const SESSION_TTL_MS: i64 = 24 * 60 * 60 * 1000;
pub(super) const TOKEN_MARKER: &str = "feno_pat_";
const TOKEN_PREFIX_LEN: usize = 16;
static ARGON2_SLOTS: Semaphore = Semaphore::const_new(4);

fn role_str(role: Role) -> &'static str {
    match role {
        Role::Viewer => "viewer",
        Role::Operator => "operator",
        Role::Approver => "approver",
        Role::Admin => "admin",
    }
}

fn role_rank(role: Role) -> u8 {
    match role {
        Role::Viewer => 0,
        Role::Operator => 1,
        Role::Approver => 2,
        Role::Admin => 3,
    }
}

fn role_from_db(value: &str) -> Result<Role, ApiError> {
    match value {
        "viewer" => Ok(Role::Viewer),
        "operator" => Ok(Role::Operator),
        "approver" => Ok(Role::Approver),
        "admin" => Ok(Role::Admin),
        _ => Err(ApiError::Internal("invalid stored caller role".to_string())),
    }
}

#[derive(Clone)]
struct Session {
    session_id_hash: String,
    token_id: String,
    csrf_token: String,
    expires_at: i64,
}

#[derive(Clone)]
pub(super) struct Caller {
    pub(super) role: Role,
    session: Option<Session>,
    pat: Option<ActiveToken>,
}

impl Caller {
    fn direct(role: Role) -> Self {
        Self {
            role,
            session: None,
            pat: None,
        }
    }

    pub(super) fn approval_actor(&self, legacy_label: Option<&str>) -> String {
        if let Some(session) = &self.session {
            return format!("pat:{}", session.token_id);
        }
        // Preserve explicit attribution for legacy CLI requests. Browser sessions always use
        // the authenticated token ID, including when the browser sends the legacy body.
        if let Some(label) = legacy_label {
            let label = label.trim();
            return if label.is_empty() { "cli" } else { label }.to_string();
        }
        self.pat
            .as_ref()
            .map_or_else(|| "control".to_string(), |pat| format!("pat:{}", pat.id))
    }
}

#[derive(Clone)]
pub(super) enum Transport {
    Local,
    Tcp { legacy_digest: Option<[u8; 32]> },
}

pub(super) fn routes() -> Router<Arc<ControlState>> {
    Router::new()
        .route(
            "/v1/auth/session",
            get(restore_session)
                .post(create_session)
                .delete(delete_session),
        )
        .route("/v1/auth/tokens", get(list_tokens).post(create_token))
        .route("/v1/auth/tokens/{id}", axum::routing::delete(revoke_token))
        .layer(DefaultBodyLimit::max(8 * 1024))
}

pub(super) async fn authorize(
    state: Arc<ControlState>,
    transport: Transport,
    mut req: Request,
    next: Next,
) -> Response {
    // The exchange validates its own PAT, and rejects a mismatched Origin before issuing a cookie.
    let matched = req
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    if req.method() == Method::POST && matched == Some("/v1/auth/session") {
        return next.run(req).await;
    }
    let changes = matches!(matched, Some("/v1/events/stream" | "/v1/runs/{id}/events"))
        .then(|| state.credential_changes.subscribe());

    let result = match transport {
        Transport::Local => {
            // The Unix service has already checked kernel credentials. Session routes use the
            // cookie even on Unix so they can restore/delete the session they issued.
            if matched == Some("/v1/auth/session") {
                cookie_caller(&state.store, req.headers(), req.method(), req.uri()).await
            } else {
                Ok(Caller::direct(Role::Admin))
            }
        }
        Transport::Tcp { legacy_digest } => {
            tcp_caller(
                &state.store,
                req.headers(),
                req.method(),
                req.uri(),
                legacy_digest.as_ref(),
            )
            .await
        }
    };
    let caller = match result {
        Ok(caller) => caller,
        Err(err) => return err.into_response(),
    };
    if role_rank(caller.role) < role_rank(required_role(&req, matched)) {
        return ApiError::Forbidden("insufficient caller role".to_string()).into_response();
    }
    req.extensions_mut().insert(caller.clone());
    let response = no_store(next.run(req).await);
    if let Some(changes) = changes
        && response
            .headers()
            .get(header::CONTENT_TYPE)
            .is_some_and(|v| v == "text/event-stream")
    {
        return guard_stream(response, state.store.clone(), caller, changes);
    }
    response
}

fn guard_stream(
    response: Response,
    store: StateStore,
    caller: Caller,
    changes: watch::Receiver<()>,
) -> Response {
    let expires_at = if let Some(session) = &caller.session {
        Some(session.expires_at)
    } else if let Some(pat) = &caller.pat {
        pat.expires_at
    } else {
        return response;
    };
    let (parts, body) = response.into_parts();
    let stream = futures_util::stream::unfold(
        (body.into_data_stream(), changes, store, caller),
        move |(mut body, mut changes, store, caller)| async move {
            loop {
                let expiration = async {
                    if let Some(deadline) = expires_at {
                        let remaining = deadline.saturating_sub(StateStore::now_ms()).max(0);
                        // Bound each sleep so changes in wall time are also picked up.
                        tokio::time::sleep(Duration::from_millis((remaining as u64).min(60_000)))
                            .await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                };
                tokio::select! {
                    biased;
                    changed = changes.changed() => {
                        if changed.is_err() || !credential_still_active(&store, &caller).await {
                            return None;
                        }
                    }
                    () = expiration => {
                        if expires_at.is_some_and(|deadline| deadline <= StateStore::now_ms()) {
                            return None;
                        }
                    }
                    item = body.next() => return item.map(|item| (item, (body, changes, store, caller))),
                }
            }
        },
    );
    Response::from_parts(parts, Body::from_stream(stream))
}

async fn credential_still_active(store: &StateStore, caller: &Caller) -> bool {
    let now = StateStore::now_ms();
    let active = if let Some(session) = &caller.session {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM web_sessions s JOIN api_tokens t ON t.id = s.token_id
             WHERE s.session_id_hash = ?1 AND s.expires_at > ?2 AND t.revoked_at IS NULL
               AND (t.expires_at IS NULL OR t.expires_at > ?2))",
        )
        .bind(&session.session_id_hash)
        .bind(now)
        .fetch_one(&store.reader)
        .await
    } else if let Some(pat) = &caller.pat {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM api_tokens WHERE id = ?1 AND revoked_at IS NULL
             AND (expires_at IS NULL OR expires_at > ?2))",
        )
        .bind(&pat.id)
        .bind(now)
        .fetch_one(&store.reader)
        .await
    } else {
        return true;
    };
    active.unwrap_or(false)
}

fn required_role(req: &Request, matched: Option<&str>) -> Role {
    if matches!(matched, Some("/v1/auth/tokens" | "/v1/auth/tokens/{id}")) {
        return Role::Admin;
    }
    if matches!(*req.method(), Method::GET | Method::HEAD) {
        return Role::Viewer;
    }
    if *req.method() != Method::POST {
        return if matched == Some("/v1/auth/session") && *req.method() == Method::DELETE {
            Role::Viewer
        } else {
            Role::Admin
        };
    }
    match matched {
        Some(
            "/v1/events"
            | "/v1/runs"
            | "/v1/runs/{id}/steer"
            | "/v1/runs/{id}/cancel"
            | "/v1/routines/{id}/fire"
            | "/v1/skills/{name}/test",
        ) => Role::Operator,
        Some(
            "/v1/approvals/{id}/decide" | "/v1/routines/{id}/pause" | "/v1/routines/{id}/resume",
        ) => Role::Approver,
        Some("/v1/memory/{id}/{action}")
            if matches!(
                req.uri().path().rsplit('/').next(),
                Some("approve" | "reject")
            ) =>
        {
            Role::Approver
        }
        _ => Role::Admin,
    }
}

fn unauthorized() -> ApiError {
    ApiError::Unauthorized("missing, expired, or invalid control-plane credential".to_string())
}

fn store_error(err: sqlx::Error) -> ApiError {
    tracing::warn!(error = %err, "Control-plane credential database operation failed");
    ApiError::Internal("credential database operation failed".to_string())
}

fn crypto_error(err: anyhow::Error) -> ApiError {
    tracing::warn!(error = %err, "Control-plane credential hash operation failed");
    ApiError::Internal("credential hash operation failed".to_string())
}

async fn argon2_work<T: Send + 'static>(
    operation: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T, ApiError> {
    let permit = ARGON2_SLOTS.try_acquire().map_err(|_| {
        ApiError::Unavailable("credential verifier busy; retry shortly".to_string())
    })?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        operation()
    })
    .await
    .map_err(|err| crypto_error(err.into()))?
    .map_err(crypto_error)
}

fn single_header(headers: &HeaderMap, name: header::HeaderName) -> Option<&str> {
    let values = headers.get_all(name);
    let mut values = values.iter();
    let first = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(first)
}

pub(super) fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let (scheme, token) = single_header(headers, header::AUTHORIZATION)?.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then_some(token)
}

async fn tcp_caller(
    store: &StateStore,
    headers: &HeaderMap,
    method: &Method,
    uri: &Uri,
    legacy_digest: Option<&[u8; 32]>,
) -> Result<Caller, ApiError> {
    if headers.contains_key(header::AUTHORIZATION) {
        let token = bearer_token(headers).ok_or_else(unauthorized)?;
        if !token.starts_with(TOKEN_MARKER)
            && legacy_digest.is_some_and(|expected| super::verify_bearer_header(headers, expected))
        {
            return Ok(Caller::direct(Role::Admin));
        }
        let pat = verify_pat(store, token).await?;
        return Ok(Caller {
            role: pat.role,
            session: None,
            pat: Some(pat),
        });
    }
    cookie_caller(store, headers, method, uri).await
}

fn session_hash(headers: &HeaderMap) -> Option<String> {
    let mut session_id = None;
    for cookie in headers.get_all(header::COOKIE) {
        for pair in cookie.to_str().ok()?.split(';') {
            if let Some((SESSION_COOKIE, value)) = pair.trim().split_once('=') {
                if session_id.replace(value).is_some() {
                    return None;
                }
            }
        }
    }
    let raw = session_id?;
    if raw.len() != 43 || URL_SAFE_NO_PAD.decode(raw).ok()?.len() != 32 {
        return None;
    }
    Some(hex::encode(Sha256::digest(raw.as_bytes())))
}

async fn cookie_caller(
    store: &StateStore,
    headers: &HeaderMap,
    method: &Method,
    uri: &Uri,
) -> Result<Caller, ApiError> {
    let session_id_hash = session_hash(headers).ok_or_else(unauthorized)?;
    let (csrf_token, token_id, role, expires_at): (String, String, String, i64) = sqlx::query_as(
        "SELECT s.csrf_token, s.token_id, t.role, s.expires_at FROM web_sessions s JOIN api_tokens t ON t.id = s.token_id
         WHERE s.session_id_hash = ?1 AND s.expires_at > ?2 AND t.revoked_at IS NULL
           AND (t.expires_at IS NULL OR t.expires_at > ?2)",
    )
    .bind(&session_id_hash)
    .bind(StateStore::now_ms())
    .fetch_optional(&store.reader)
    .await
    .map_err(store_error)?
    .ok_or_else(unauthorized)?;
    let role = role_from_db(&role)?;
    if matches!(
        *method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    ) {
        let csrf_matches = single_header(headers, header::HeaderName::from_static("x-feno-csrf"))
            .is_some_and(|value| bool::from(value.as_bytes().ct_eq(csrf_token.as_bytes())));
        if !csrf_matches || !origin_matches(headers, uri) {
            return Err(ApiError::Forbidden(
                "invalid CSRF token or request origin".to_string(),
            ));
        }
    }
    Ok(Caller {
        role,
        session: Some(Session {
            session_id_hash,
            token_id,
            csrf_token,
            expires_at,
        }),
        pat: None,
    })
}

fn secure_request(headers: &HeaderMap, uri: &Uri) -> bool {
    uri.scheme_str() == Some("https")
        || single_header(
            headers,
            header::HeaderName::from_static("x-forwarded-proto"),
        ) == Some("https")
}

fn origin_matches(headers: &HeaderMap, uri: &Uri) -> bool {
    let Some(origin) =
        single_header(headers, header::ORIGIN).and_then(|value| value.parse::<Uri>().ok())
    else {
        return false;
    };
    let scheme = if secure_request(headers, uri) {
        "https"
    } else {
        "http"
    };
    if origin.scheme_str() != Some(scheme) || origin.path() != "/" || origin.query().is_some() {
        return false;
    }
    let Some(origin_authority) = origin.authority() else {
        return false;
    };
    let host = if headers.contains_key(header::HOST) {
        single_header(headers, header::HOST).and_then(|value| value.parse::<Authority>().ok())
    } else {
        uri.authority().cloned()
    };
    let default_port = if scheme == "https" { 443 } else { 80 };
    host.is_some_and(|host| {
        !host.as_str().contains('@')
            && !origin_authority.as_str().contains('@')
            && origin_authority.host().eq_ignore_ascii_case(host.host())
            && origin_authority.port_u16().unwrap_or(default_port)
                == host.port_u16().unwrap_or(default_port)
    })
}

#[derive(Clone)]
struct ActiveToken {
    id: String,
    role: Role,
    expires_at: Option<i64>,
}

async fn verify_pat(store: &StateStore, token: &str) -> Result<ActiveToken, ApiError> {
    let (id, random) = token
        .strip_prefix(TOKEN_MARKER)
        .and_then(|suffix| suffix.split_once('_'))
        .ok_or_else(unauthorized)?;
    if id.len() != 26
        || Ulid::from_string(id).is_err()
        || random.len() != 32
        || !random.bytes().all(|byte| byte.is_ascii_alphanumeric())
    {
        return Err(unauthorized());
    }
    let prefix = token.get(..TOKEN_PREFIX_LEN).ok_or_else(unauthorized)?;
    let hash: String = sqlx::query_scalar(
        "SELECT argon2_hash FROM api_tokens
         WHERE token_prefix = ?1 AND id = ?2 AND revoked_at IS NULL
           AND (expires_at IS NULL OR expires_at > ?3)",
    )
    .bind(prefix)
    .bind(id)
    .bind(StateStore::now_ms())
    .fetch_optional(&store.reader)
    .await
    .map_err(store_error)?
    .ok_or_else(unauthorized)?;
    let candidate = token.to_owned();
    let verified = argon2_work(move || {
        let parsed = PasswordHash::new(&hash).map_err(|err| anyhow!("{err}"))?;
        match Argon2::default().verify_password(candidate.as_bytes(), &parsed) {
            Ok(()) => Ok(true),
            Err(PasswordError::Password) => Ok(false),
            Err(err) => Err(anyhow!("{err}")),
        }
    })
    .await?;
    if !verified {
        return Err(unauthorized());
    }
    let (role, expires_at): (String, Option<i64>) = sqlx::query_as(
        "UPDATE api_tokens SET last_used_at = ?2
         WHERE id = ?1 AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > ?2)
         RETURNING role, expires_at",
    )
    .bind(id)
    .bind(StateStore::now_ms())
    .fetch_optional(&store.writer)
    .await
    .map_err(store_error)?
    .ok_or_else(unauthorized)?;
    Ok(ActiveToken {
        id: id.to_string(),
        role: role_from_db(&role)?,
        expires_at,
    })
}

pub(super) async fn has_active_pat(store: &StateStore) -> Result<bool> {
    Ok(sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM api_tokens WHERE revoked_at IS NULL
         AND (expires_at IS NULL OR expires_at > ?1))",
    )
    .bind(StateStore::now_ms())
    .fetch_one(&store.reader)
    .await
    .context("checking for a TCP bootstrap token")?)
}

fn random_secret() -> String {
    let mut bytes = [0_u8; 32];
    OsRng.fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn session_cookie(id: &str, lifespan: i64, secure: bool) -> HeaderValue {
    let secure_attribute = if secure { "; Secure" } else { "" };
    HeaderValue::from_str(&format!(
        "{SESSION_COOKIE}={id}; Path=/; HttpOnly; SameSite=Strict; Max-Age={lifespan}{secure_attribute}",
    ))
    .expect("session cookies contain only ASCII")
}

async fn create_session(
    State(state): State<Arc<ControlState>>,
    uri: Uri,
    headers: HeaderMap,
    Json(login): Json<CreateSessionRequest>,
) -> Result<Response, ApiError> {
    if headers.contains_key(header::ORIGIN) && !origin_matches(&headers, &uri) {
        return Err(ApiError::Forbidden("invalid request origin".to_string()));
    }
    let active = verify_pat(&state.store, &login.token).await?;
    let now = StateStore::now_ms();
    let expires_at = active
        .expires_at
        .unwrap_or(i64::MAX)
        .min(now + SESSION_TTL_MS);
    let session_id = random_secret();
    let session_id_hash = hex::encode(Sha256::digest(session_id.as_bytes()));
    let csrf_token = random_secret();
    let mut tx = state.store.writer.begin().await.map_err(store_error)?;
    sqlx::query("DELETE FROM web_sessions WHERE expires_at <= ?1")
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(store_error)?;
    let created = sqlx::query(
        "INSERT INTO web_sessions (session_id_hash, token_id, csrf_token, role, user_agent, created_at, expires_at)
         SELECT ?1, id, ?2, role, ?3, ?4, ?5 FROM api_tokens
         WHERE id = ?6 AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > ?4)",
    )
    .bind(&session_id_hash)
    .bind(&csrf_token)
    .bind(single_header(&headers, header::USER_AGENT))
    .bind(now)
    .bind(expires_at)
    .bind(&active.id)
    .execute(&mut *tx)
    .await
    .map_err(store_error)?;
    if created.rows_affected() == 0 {
        return Err(unauthorized());
    }
    let old_session = session_hash(&headers);
    if let Some(old_hash) = &old_session {
        sqlx::query("DELETE FROM web_sessions WHERE session_id_hash = ?1")
            .bind(old_hash)
            .execute(&mut *tx)
            .await
            .map_err(store_error)?;
    }
    tx.commit().await.map_err(store_error)?;
    if old_session.is_some() {
        state.credential_changes.send_replace(());
    }
    let lifespan = ((expires_at - now) / 1000).max(1);
    let mut response = no_store(Json(SessionResponse {
        csrf_token,
        role: active.role,
    }));
    response.headers_mut().insert(
        header::SET_COOKIE,
        session_cookie(&session_id, lifespan, secure_request(&headers, &uri)),
    );
    Ok(response)
}

async fn restore_session(
    axum::Extension(caller): axum::Extension<Caller>,
) -> Result<Response, ApiError> {
    let session = caller.session.ok_or_else(unauthorized)?;
    Ok(no_store(Json(SessionResponse {
        csrf_token: session.csrf_token,
        role: caller.role,
    })))
}

async fn delete_session(
    State(state): State<Arc<ControlState>>,
    axum::Extension(caller): axum::Extension<Caller>,
    uri: Uri,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let session = caller.session.ok_or_else(unauthorized)?;
    sqlx::query("DELETE FROM web_sessions WHERE session_id_hash = ?1")
        .bind(session.session_id_hash)
        .execute(&state.store.writer)
        .await
        .map_err(store_error)?;
    state.credential_changes.send_replace(());
    let mut response = no_store(StatusCode::NO_CONTENT);
    response.headers_mut().insert(
        header::SET_COOKIE,
        session_cookie("", 0, secure_request(&headers, &uri)),
    );
    Ok(response)
}

fn no_store(response: impl IntoResponse) -> Response {
    let mut response = response.into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

#[derive(sqlx::FromRow)]
struct StoredToken {
    id: String,
    name: String,
    token_prefix: String,
    role: String,
    created_at: i64,
    expires_at: Option<i64>,
    last_used_at: Option<i64>,
    revoked_at: Option<i64>,
}

impl StoredToken {
    fn metadata(self) -> Result<TokenMetadata, ApiError> {
        Ok(TokenMetadata {
            id: self.id,
            name: self.name,
            token_prefix: self.token_prefix,
            role: role_from_db(&self.role)?,
            created_at: self.created_at,
            expires_at: self.expires_at,
            last_used_at: self.last_used_at,
            revoked_at: self.revoked_at,
        })
    }
}

async fn create_token(
    State(state): State<Arc<ControlState>>,
    Json(input): Json<CreateTokenRequest>,
) -> Result<Response, ApiError> {
    let name = input.name.trim();
    let now = StateStore::now_ms();
    if name.is_empty() || name.len() > 128 || name.chars().any(char::is_control) {
        return Err(ApiError::BadRequest(
            "token name must be 1–128 bytes without control characters".to_string(),
        ));
    }
    if input.expires_at.is_some_and(|expires_at| expires_at <= now) {
        return Err(ApiError::BadRequest(
            "token expiration must be in the future".to_string(),
        ));
    }

    loop {
        // Use an opaque ULID: a timestamp ULID would give every PAT minted within ~33 seconds
        // the same 16-character lookup prefix. Creation time already has its own column.
        let id = Ulid::from(OsRng.r#gen::<u128>()).to_string();
        let random: String = OsRng
            .sample_iter(Alphanumeric)
            .take(32)
            .map(char::from)
            .collect();
        let token = format!("{TOKEN_MARKER}{id}_{random}");
        let prefix = &token[..TOKEN_PREFIX_LEN];
        let candidate = token.clone();
        let hash = argon2_work(move || {
            let salt = SaltString::generate(&mut OsRng);
            Ok(Argon2::default()
                .hash_password(candidate.as_bytes(), &salt)
                .map_err(|err| anyhow!("{err}"))?
                .to_string())
        })
        .await?;
        let stored = sqlx::query_as::<_, StoredToken>(
            "INSERT INTO api_tokens (id, name, token_prefix, argon2_hash, role, created_at, expires_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) ON CONFLICT(token_prefix) DO NOTHING
             RETURNING id, name, token_prefix, role, created_at, expires_at, last_used_at, revoked_at",
        )
        .bind(&id)
        .bind(name)
        .bind(prefix)
        .bind(hash)
        .bind(role_str(input.role))
        .bind(now)
        .bind(input.expires_at)
        .fetch_optional(&state.store.writer)
        .await
        .map_err(store_error)?;
        if let Some(stored) = stored {
            let metadata = stored.metadata()?;
            return Ok(no_store((
                StatusCode::CREATED,
                Json(CreatedToken { metadata, token }),
            )));
        }
    }
}

async fn list_tokens(State(state): State<Arc<ControlState>>) -> Result<Response, ApiError> {
    let tokens = sqlx::query_as::<_, StoredToken>(
        "SELECT id, name, token_prefix, role, created_at, expires_at, last_used_at, revoked_at
         FROM api_tokens ORDER BY created_at DESC, id",
    )
    .fetch_all(&state.store.reader)
    .await
    .map_err(store_error)?
    .into_iter()
    .map(StoredToken::metadata)
    .collect::<Result<Vec<_>, _>>()?;
    Ok(no_store(Json(ListTokensResponse { tokens })))
}

async fn revoke_token(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let mut tx = state.store.writer.begin().await.map_err(store_error)?;
    let result =
        sqlx::query("UPDATE api_tokens SET revoked_at = coalesce(revoked_at, ?2) WHERE id = ?1")
            .bind(&id)
            .bind(StateStore::now_ms())
            .execute(&mut *tx)
            .await
            .map_err(store_error)?;
    if result.rows_affected() == 0 {
        return Err(ApiError::NotFound("token not found".to_string()));
    }
    sqlx::query("DELETE FROM web_sessions WHERE token_id = ?1")
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(store_error)?;
    tx.commit().await.map_err(store_error)?;
    state.credential_changes.send_replace(());
    Ok(no_store(Json(RevokeTokenResponse { id, revoked: true })))
}
