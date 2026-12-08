use std::{io, time::Duration};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::{self, Bytes},
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tower::ServiceExt;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    authz::Capability,
    http::{
        auth::{CurrentPrincipal, load_principal_for_session},
        error::{ApiError, ApiResult},
        handlers::{auth::verify_account_proof, marketplace::validate_mutation_transport},
        owner::{require_server_owner, server_home_id},
    },
    state::AppState,
};

use super::{
    connector::{ServiceClient, check_direct, read_control_json},
    diagnostics::parse_public_origin,
    hosted::{Dispatch, RelayAdmission, RelaySessionBinding, sign_admission},
    identity::{InstallationIdentity, SignedProbeResponse},
    origin::{request_for_origin, require_relay_stream},
    wire::{
        Lane, MAX_FRAME_BYTES, RelayRequest, RelayResponseHead, ResponseFrames, create_exchange,
        exchange_key, open_request, pairing_transcript,
    },
};

const REQUEST_LIFETIME: i64 = 45;
const MAX_PAID_RESPONSE: u64 = 64 * 1024 * 1024 * 1024;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/remote-access/status", get(status))
        .route("/api/v1/remote-access/enroll", post(enroll))
        .route("/api/v1/remote-access/pair", post(pair))
        .route("/api/v1/remote-access/checks", post(checks))
        .route("/api/v1/remote-access/probe", get(probe))
        .route("/api/v1/remote-access/devices", get(devices))
        .route("/api/v1/remote-access/devices/:id", delete(revoke))
        .route(
            "/api/v1/remote-access/billing/consent",
            post(billing_consent),
        )
        .route("/api/v1/remote-access/billing/plans", get(plans))
        .route("/api/v1/remote-access/billing/checkout", post(checkout))
        .route(
            "/api/v1/remote-access/billing/checkout/:id",
            get(checkout_status),
        )
        .route("/api/v1/remote-access/billing/portal", post(portal))
        .layer(DefaultBodyLimit::max(4096))
        .layer(axum::middleware::map_response(private))
}

async fn private(mut response: Response) -> Response {
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

fn unavailable(_: impl std::fmt::Display) -> ApiError {
    ApiError::structured(
        StatusCode::SERVICE_UNAVAILABLE,
        "remote_access_unavailable",
        "Remote access service is unavailable.",
        None,
    )
}

fn require_feature(state: &AppState) -> ApiResult<()> {
    if state.remote_access.enabled() {
        Ok(())
    } else {
        Err(ApiError::not_found("remote access is unavailable"))
    }
}

async fn require_owner(state: &AppState, principal: &CurrentPrincipal) -> ApiResult<()> {
    require_feature(state)?;
    principal.require(Capability::SettingsManage)?;
    require_server_owner(state, principal).await
}

fn validate_mutation(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
) -> ApiResult<()> {
    validate_mutation_transport(
        &state.auth_service,
        principal.transport,
        principal.account_session_id,
        principal.csrf_revision,
        headers,
    )
}

pub(crate) async fn enrolled_home(state: &AppState) -> Result<Option<Uuid>> {
    if !state.remote_access.enabled() {
        return Ok(None);
    }
    let origin = state.remote_access.config.service_origin()?;
    let id: Option<String> = sqlx::query_scalar(
        "SELECT home_id FROM remote_access_enrollment WHERE singleton = 1 AND service_origin = $1",
    )
    .bind(origin.as_str())
    .fetch_optional(&state.db_pool)
    .await?;
    let enrolled = id.as_deref().map(Uuid::parse_str).transpose()?;
    let owner_home = server_home_id(&state.db_pool).await?;
    Ok(enrolled.filter(|id| Some(*id) == owner_home))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnerProof {
    password: String,
}

async fn enroll(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(body): Json<OwnerProof>,
) -> ApiResult<StatusCode> {
    require_owner(&state, &principal).await?;
    validate_mutation(&state, &principal, &headers)?;
    verify_account_proof(&state, principal.user_id, Some(body.password)).await?;
    if enrolled_home(&state).await.map_err(unavailable)? == Some(principal.home_id) {
        return Ok(StatusCode::NO_CONTENT);
    }
    let config = &state.remote_access.config;
    let file = config.enrollment_token_file.as_ref().ok_or_else(|| {
        ApiError::conflict("Configure the relay enrollment credential on the server first.")
    })?;
    let credential = Zeroizing::new(tokio::fs::read_to_string(file).await.map_err(unavailable)?);
    let token = credential.trim();
    if token.is_empty() || token.len() > 1024 {
        return Err(ApiError::conflict(
            "The relay enrollment credential is invalid.",
        ));
    }
    let identity = state.remote_access.identity().map_err(unavailable)?;
    let client = ServiceClient::new(config).map_err(unavailable)?;
    client
        .enroll(identity, token)
        .await
        .and_then(|reply| Ok(reply.error_for_status()?))
        .map_err(unavailable)?;
    sqlx::query(
        "INSERT INTO remote_access_enrollment (singleton, home_id, service_origin)
         VALUES (1, $1, $2) ON CONFLICT(singleton) DO UPDATE SET
           home_id = excluded.home_id, service_origin = excluded.service_origin",
    )
    .bind(principal.home_id.to_string())
    .bind(config.service_origin().map_err(unavailable)?.as_str())
    .execute(&state.db_pool)
    .await
    .map_err(unavailable)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn status(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
) -> ApiResult<Json<Value>> {
    require_feature(&state)?;
    let enrolled = enrolled_home(&state).await.map_err(unavailable)? == Some(principal.home_id);
    let is_owner = principal.has_capability(Capability::SettingsManage)
        && require_server_owner(&state, &principal).await.is_ok();
    let (identity, service_origin, billing) = if enrolled {
        let identity = state.remote_access.identity().map_err(unavailable)?;
        let service_origin = state
            .remote_access
            .config
            .service_origin()
            .map_err(unavailable)?;
        let billing = if is_owner {
            let client = ServiceClient::new(&state.remote_access.config).map_err(unavailable)?;
            match client.signed(identity, "billing/status", Vec::new()).await {
                Ok(response) if response.status().is_success() => {
                    read_control_json::<Value>(response).await.ok()
                }
                _ => None,
            }
        } else {
            None
        };
        (
            Some(identity.public()),
            Some(service_origin.to_string()),
            billing,
        )
    } else {
        (None, None, None)
    };
    Ok(Json(json!({
        "enrolled": enrolled,
        "direct": state.remote_access.status(),
        "identity": identity,
        "service_origin": service_origin,
        "can_manage_relay": is_owner,
        "billing": billing,
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PairRequest {
    label: String,
    device_public_key: String,
    device_exchange_key: String,
}

async fn pair(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(body): Json<PairRequest>,
) -> ApiResult<Json<Value>> {
    require_feature(&state)?;
    principal.require(Capability::MediaPlay)?;
    validate_mutation(&state, &principal, &headers)?;
    if enrolled_home(&state).await.map_err(unavailable)? != Some(principal.home_id) {
        return Err(ApiError::forbidden(
            "the device must pair with its enrolled home",
        ));
    }
    let label = body.label.trim();
    if label.is_empty() || label.len() > 80 || label.chars().any(char::is_control) {
        return Err(ApiError::bad_request("invalid device label"));
    }
    let identity = state.remote_access.identity().map_err(unavailable)?;
    let public = identity.public();
    let installation = Uuid::parse_str(&public.installation_id).map_err(unavailable)?;
    let now = Utc::now().timestamp();
    let grant = identity
        .issue_lookup_grant(&body.device_public_key, now)
        .map_err(|_| ApiError::bad_request("invalid device public key"))?;
    let id = grant.payload.grant_id;
    let (private, host_key) = create_exchange().map_err(unavailable)?;
    let key = exchange_key(private, &body.device_exchange_key, installation, id)
        .map_err(|_| ApiError::bad_request("invalid device exchange key"))?;
    let key_text = Zeroizing::new(URL_SAFE_NO_PAD.encode(key.as_ref()));
    let sealed = state
        .secrets
        .encrypt_bound(&key_text, id.as_bytes())
        .map_err(unavailable)?;
    let result = sqlx::query(
        "INSERT INTO remote_access_devices (grant_id, user_id, home_id, label, exchange_key, expires_at)
         SELECT $1, $2, $3, $4, $5, $6
         WHERE (SELECT COUNT(*) FROM remote_access_devices
                WHERE user_id = $2 AND home_id = $3 AND revoked_at IS NULL AND expires_at > $7) < 32",
    )
    .bind(id.to_string())
    .bind(principal.user_id.to_string())
    .bind(principal.home_id.to_string())
    .bind(label)
    .bind(sealed)
    .bind(grant.payload.expires_at)
    .bind(now)
    .execute(&state.db_pool)
    .await
    .map_err(unavailable)?;
    if result.rows_affected() != 1 {
        return Err(ApiError::conflict(
            "the paired device limit has been reached",
        ));
    }
    let proof = identity.sign_bytes(&pairing_transcript(
        installation,
        id,
        &body.device_exchange_key,
        &host_key,
    ));
    Ok(Json(json!({
        "identity": public,
        "service_origin": state.remote_access.config.service_origin().map_err(unavailable)?.as_str(),
        "grant": grant,
        "home_exchange_key": host_key,
        "exchange_signature": proof,
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProbeRequest {
    endpoint: String,
    nonce: String,
}

async fn probe(
    State(state): State<AppState>,
    Query(body): Query<ProbeRequest>,
) -> ApiResult<Json<SignedProbeResponse>> {
    require_feature(&state)?;
    if enrolled_home(&state).await.map_err(unavailable)?.is_none() {
        return Err(ApiError::not_found("remote access is unavailable"));
    }
    let endpoint = parse_public_origin(&body.endpoint)
        .map_err(|_| ApiError::bad_request("invalid probe endpoint"))?
        .origin()
        .ascii_serialization();
    if !state
        .remote_access
        .candidates()
        .0
        .iter()
        .any(|item| item.url == endpoint)
    {
        return Err(ApiError::not_found("endpoint is not advertised"));
    }
    state
        .remote_access
        .identity()
        .map_err(unavailable)?
        .sign_probe_response(&endpoint, &body.nonce, Utc::now().timestamp())
        .map(Json)
        .map_err(|_| ApiError::bad_request("invalid probe challenge"))
}

async fn checks(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_owner(&state, &principal).await?;
    validate_mutation(&state, &principal, &headers)?;
    if enrolled_home(&state).await.map_err(unavailable)? != Some(principal.home_id) {
        return Err(ApiError::conflict(
            "enroll this server before running an outside check",
        ));
    }
    let (candidates, _) = state.remote_access.candidates();
    let identity = state.remote_access.identity().map_err(unavailable)?;
    let client = ServiceClient::new(&state.remote_access.config).map_err(unavailable)?;
    let claim = identity
        .sign_endpoint_claim(candidates.clone(), Utc::now().timestamp())
        .map_err(unavailable)?;
    let claim = serde_json::to_vec(&claim).map_err(unavailable)?;
    client
        .signed(identity, "publish", claim)
        .await
        .and_then(|r| Ok(r.error_for_status()?))
        .map_err(unavailable)?;
    let observations = check_direct(&client, identity).await.map_err(unavailable)?;
    state.remote_access.record_probes(&candidates, observations);
    Ok(Json(json!({"direct": state.remote_access.status()})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsentRequest {
    password: String,
    enabled: bool,
    mode: super::billing::BillingMode,
    monthly_cap_bytes: Option<u64>,
    confirmed_checkout_id: Option<Uuid>,
}

async fn billing_consent(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(body): Json<ConsentRequest>,
) -> ApiResult<Json<Value>> {
    require_owner(&state, &principal).await?;
    validate_mutation(&state, &principal, &headers)?;
    verify_account_proof(&state, principal.user_id, Some(body.password)).await?;
    if enrolled_home(&state).await.map_err(unavailable)? != Some(principal.home_id) {
        return Err(ApiError::conflict("the server is not enrolled"));
    }
    let config = &state.remote_access.config;
    let identity = state.remote_access.identity().map_err(unavailable)?;
    let client = ServiceClient::new(config).map_err(unavailable)?;
    let payload = serde_json::to_vec(&json!({
        "enabled": body.enabled,
        "mode": body.mode,
        "monthly_cap_bytes": body.monthly_cap_bytes,
        "confirmed_checkout_id": body.confirmed_checkout_id,
    }))
    .map_err(unavailable)?;
    let response = client
        .signed(identity, "billing/consent", payload)
        .await
        .map_err(unavailable)?;
    if !response.status().is_success() {
        return Err(ApiError::conflict(
            "the relay service refused this billing change",
        ));
    }
    Ok(Json(
        read_control_json(response).await.map_err(unavailable)?,
    ))
}

async fn owner_billing_call(
    state: &AppState,
    principal: &CurrentPrincipal,
    operation: &str,
    payload: Value,
) -> ApiResult<Json<Value>> {
    require_owner(state, principal).await?;
    if enrolled_home(state).await.map_err(unavailable)? != Some(principal.home_id) {
        return Err(ApiError::conflict("the server is not enrolled"));
    }
    let identity = state.remote_access.identity().map_err(unavailable)?;
    let client = ServiceClient::new(&state.remote_access.config).map_err(unavailable)?;
    let payload = if payload.is_null() {
        Vec::new()
    } else {
        serde_json::to_vec(&payload).map_err(unavailable)?
    };
    let reply = client
        .signed(identity, operation, payload)
        .await
        .map_err(unavailable)?;
    if !reply.status().is_success() {
        return Err(ApiError::structured(
            reply.status(),
            "relay_billing_refused",
            "The relay service could not complete the billing request.",
            None,
        ));
    }
    Ok(Json(read_control_json(reply).await.map_err(unavailable)?))
}

async fn plans(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
) -> ApiResult<Json<Value>> {
    owner_billing_call(&state, &principal, "billing/plans", Value::Null).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckoutRequest {
    password: String,
    request_id: Uuid,
    plan_id: String,
    monthly_cap_minor: Option<u64>,
}

async fn checkout(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(body): Json<CheckoutRequest>,
) -> ApiResult<Json<Value>> {
    require_owner(&state, &principal).await?;
    validate_mutation(&state, &principal, &headers)?;
    verify_account_proof(&state, principal.user_id, Some(body.password)).await?;
    owner_billing_call(
        &state, &principal, "billing/checkout",
        json!({"request_id": body.request_id, "plan_id": body.plan_id, "monthly_cap_minor": body.monthly_cap_minor}),
    ).await
}

async fn checkout_status(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Value>> {
    owner_billing_call(
        &state,
        &principal,
        "billing/checkout-status",
        json!({"request_id": id}),
    )
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PortalRequest {
    password: String,
    request_id: Uuid,
}

async fn portal(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(body): Json<PortalRequest>,
) -> ApiResult<Json<Value>> {
    require_owner(&state, &principal).await?;
    validate_mutation(&state, &principal, &headers)?;
    verify_account_proof(&state, principal.user_id, Some(body.password)).await?;
    owner_billing_call(
        &state,
        &principal,
        "billing/portal",
        json!({"request_id": body.request_id}),
    )
    .await
}

#[derive(Serialize, sqlx::FromRow)]
struct DeviceSummary {
    grant_id: String,
    label: String,
    expires_at: i64,
}

async fn devices(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
) -> ApiResult<Json<Vec<DeviceSummary>>> {
    require_feature(&state)?;
    let is_owner = principal.has_capability(Capability::SettingsManage)
        && require_server_owner(&state, &principal).await.is_ok();
    let devices = sqlx::query_as(
        "SELECT grant_id, label, expires_at FROM remote_access_devices
         WHERE home_id = $1 AND (user_id = $2 OR $3) AND revoked_at IS NULL AND expires_at > $4
         ORDER BY label, grant_id LIMIT 200",
    )
    .bind(principal.home_id.to_string())
    .bind(principal.user_id.to_string())
    .bind(is_owner)
    .bind(Utc::now().timestamp())
    .fetch_all(&state.db_pool)
    .await
    .map_err(unavailable)?;
    Ok(Json(devices))
}

async fn revoke(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> ApiResult<StatusCode> {
    require_feature(&state)?;
    validate_mutation(&state, &principal, &headers)?;
    let is_owner = principal.has_capability(Capability::SettingsManage)
        && require_server_owner(&state, &principal).await.is_ok();
    let affected = sqlx::query(
        "UPDATE remote_access_devices SET revoked_at = COALESCE(revoked_at, $1)
         WHERE grant_id = $2 AND home_id = $3 AND (user_id = $4 OR $5)",
    )
    .bind(Utc::now().timestamp())
    .bind(id.to_string())
    .bind(principal.home_id.to_string())
    .bind(principal.user_id.to_string())
    .bind(is_owner)
    .execute(&state.db_pool)
    .await
    .map_err(unavailable)?;
    if affected.rows_affected() != 1 {
        return Err(ApiError::not_found("paired device not found"));
    }
    // Local revocation takes effect even during a hosted service outage.
    if let (Ok(client), Ok(identity), Ok(payload)) = (
        ServiceClient::new(&state.remote_access.config),
        state.remote_access.identity(),
        serde_json::to_vec(&json!({"device_id": id})),
    ) {
        if client
            .signed(identity, "revocations", payload)
            .await
            .is_ok_and(|response| response.status().is_success())
        {
            sqlx::query(
                "UPDATE remote_access_devices SET revocation_sent_at = $1 WHERE grant_id = $2",
            )
            .bind(Utc::now().timestamp())
            .bind(id.to_string())
            .execute(&state.db_pool)
            .await
            .map_err(unavailable)?;
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Clone, sqlx::FromRow)]
struct Device {
    user_id: String,
    home_id: String,
    exchange_key: String,
}

async fn device(state: &AppState, id: Uuid) -> Result<Option<Device>> {
    Ok(sqlx::query_as(
        "SELECT d.user_id, d.home_id, d.exchange_key FROM remote_access_devices d
         JOIN home_members m ON m.home_id = d.home_id AND m.user_id = d.user_id AND m.status = 'active'
         WHERE d.grant_id = $1 AND d.revoked_at IS NULL AND d.expires_at > $2",
    )
    .bind(id.to_string())
    .bind(Utc::now().timestamp())
    .fetch_optional(&state.db_pool)
    .await?)
}

pub(crate) async fn process_dispatch(
    state: &AppState,
    app: &Router,
    identity: &InstallationIdentity,
    dispatch: Dispatch,
) -> Result<reqwest::Body> {
    let grant = dispatch.device_id;
    let lane: Lane = dispatch.lane;
    let device = device(state, grant)
        .await?
        .context("paired device unavailable")?;
    ensure!(
        enrolled_home(state).await? == Some(Uuid::parse_str(&device.home_id)?),
        "paired home is no longer enrolled"
    );
    let installation = Uuid::parse_str(&identity.public().installation_id)?;
    let text = Zeroizing::new(
        state
            .secrets
            .decrypt_bound(&device.exchange_key, grant.as_bytes())?,
    );
    let decoded = Zeroizing::new(URL_SAFE_NO_PAD.decode(text.as_bytes())?);
    let key = Zeroizing::new(<[u8; 32]>::try_from(decoded.as_slice())?);
    let request = open_request(&key, installation, grant, lane, &dispatch.opaque_request)?;
    let request_id = request.id;
    let now = Utc::now().timestamp();
    ensure!(
        !request_id.is_nil() && now.abs_diff(request.issued_at) <= REQUEST_LIFETIME as u64,
        "expired relay request"
    );
    let accepted = sqlx::query(
        "INSERT INTO remote_access_requests (grant_id, request_id, expires_at)
         VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
    )
    .bind(grant.to_string())
    .bind(request_id.to_string())
    .bind(now + 2 * REQUEST_LIFETIME)
    .execute(&state.db_pool)
    .await?;
    ensure!(accepted.rows_affected() == 1, "replayed relay request");
    let media = lane == Lane::Paid
        && (request.path.starts_with("/stream/") || request.path.starts_with("/sessions/"));
    let response = dispatch_request(
        state, app, identity, &device, grant, lane, &dispatch, request,
    )
    .await
    .unwrap_or_else(IntoResponse::into_response);
    let frames = ResponseFrames::new(key, installation, grant, lane, request_id);
    let scope = if media { dispatch.session } else { None };
    let limit = dispatch.maximum_response_bytes;
    let (send, receive) = mpsc::channel::<std::result::Result<Bytes, io::Error>>(2);
    let state = state.clone();
    tokio::spawn(async move {
        if write_frames(state, grant, scope, limit, response, frames, &send)
            .await
            .is_err()
        {
            let _ = send
                .send(Err(io::Error::other("relay response interrupted")))
                .await;
        }
    });
    Ok(reqwest::Body::wrap_stream(stream::unfold(
        receive,
        |mut r| async move { r.recv().await.map(|item| (item, r)) },
    )))
}

async fn dispatch_request(
    state: &AppState,
    app: &Router,
    identity: &InstallationIdentity,
    device: &Device,
    grant: Uuid,
    lane: Lane,
    dispatch: &Dispatch,
    request: RelayRequest,
) -> ApiResult<Response> {
    if lane == Lane::Control && request.method == "POST" {
        match request.path.as_str() {
            "/api/v1/remote-access/path-check" => {
                let challenge = Uuid::new_v4();
                sqlx::query(
                    "INSERT INTO remote_access_path_checks (grant_id, challenge, expires_at)
                     VALUES ($1, $2, $3)",
                )
                .bind(grant.to_string())
                .bind(challenge.to_string())
                .bind(Utc::now().timestamp() + 90)
                .execute(&state.db_pool)
                .await
                .map_err(unavailable)?;
                return Ok(Json(json!({
                    "challenge": challenge,
                    "identity": identity.public(),
                }))
                .into_response());
            }
            "/api/v1/remote-access/admit" => {
                return admit(state, identity, device, grant, request).await;
            }
            _ => {}
        }
    }
    let configured_bitrate = state.remote_access.config.max_bitrate_bps;
    let bitrate = match dispatch.relay_bitrate_bps {
        Some(limit) if limit > 0 => configured_bitrate.min(limit.min(i64::MAX as u64) as i64),
        _ => configured_bitrate,
    };
    let mut request = request_for_origin(request, lane, grant, bitrate)?;
    if lane == Lane::Control
        && matches!(
            request.uri().path(),
            "/api/v1/auth/login" | "/api/v1/auth/refresh"
        )
    {
        request = scoped_auth_request(state, device, request).await?;
    } else {
        let (parts, body) = request.into_parts();
        let principal = CurrentPrincipal::load_strict(&parts, state).await?;
        require_device_principal(device, &principal)?;
        if lane == Lane::Paid {
            if dispatch.session != Some(session_binding(&principal)) {
                return Err(ApiError::forbidden("relay authorization changed"));
            }
            require_relay_stream(state, &parts.uri, grant).await?;
        }
        request = axum::extract::Request::from_parts(parts, body);
    }
    match app.clone().oneshot(request).await {
        Ok(response) => Ok(response),
        Err(impossible) => match impossible {},
    }
}

fn require_device_principal(device: &Device, principal: &CurrentPrincipal) -> ApiResult<()> {
    if device.user_id != principal.user_id.to_string()
        || device.home_id != principal.home_id.to_string()
    {
        return Err(ApiError::forbidden("paired device authorization changed"));
    }
    Ok(())
}

fn session_binding(principal: &CurrentPrincipal) -> RelaySessionBinding {
    RelaySessionBinding {
        account_session_id: principal.account_session_id,
        profile_id: principal.profile_id,
        capability_revision: principal.capability_revision,
        profile_selection_revision: principal.profile_selection_revision,
    }
}

async fn scoped_auth_request(
    state: &AppState,
    device: &Device,
    request: axum::extract::Request,
) -> ApiResult<axum::extract::Request> {
    let (parts, incoming) = request.into_parts();
    let bytes = body::to_bytes(incoming, super::wire::MAX_REQUEST_BYTES)
        .await
        .map_err(|_| ApiError::bad_request("invalid authentication request"))?;
    let mut payload: Value = serde_json::from_slice(&bytes)
        .map_err(|_| ApiError::bad_request("invalid authentication request"))?;
    if parts.uri.path() == "/api/v1/auth/login" {
        let email: Option<String> = sqlx::query_scalar("SELECT email FROM users WHERE id = $1")
            .bind(&device.user_id)
            .fetch_optional(&state.db_pool)
            .await
            .map_err(unavailable)?;
        let supplied = payload
            .get("email")
            .and_then(Value::as_str)
            .map(|email| email.trim().to_lowercase());
        if supplied.is_none() || supplied != email {
            return Err(ApiError::unauthorized(
                "sign in to the account that paired this device",
            ));
        }
        payload["home_id"] = json!(device.home_id);
    } else {
        let presented = payload
            .get("refresh_token")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let user = Uuid::parse_str(&device.user_id).map_err(unavailable)?;
        let home = Uuid::parse_str(&device.home_id).map_err(unavailable)?;
        if !state
            .auth_service
            .remote_refresh_matches(&state.db_pool, presented, user, home)
            .await
            .unwrap_or(false)
        {
            return Err(ApiError::unauthorized("the paired session needs sign-in"));
        }
    }
    let body = serde_json::to_vec(&payload).map_err(unavailable)?;
    Ok(axum::extract::Request::from_parts(parts, body.into()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmissionRequest {
    challenge: Uuid,
    item: Option<AdmissionItem>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmissionItem {
    kind: String,
    id: Uuid,
    episode_id: Option<Uuid>,
}

async fn admit(
    state: &AppState,
    identity: &InstallationIdentity,
    device: &Device,
    grant: Uuid,
    mut request: RelayRequest,
) -> ApiResult<Response> {
    let body = URL_SAFE_NO_PAD
        .decode(request.body)
        .map_err(|_| ApiError::bad_request("invalid relay admission"))?;
    let body: AdmissionRequest = serde_json::from_slice(&body)
        .map_err(|_| ApiError::bad_request("invalid relay admission"))?;
    request.method = "GET".to_owned();
    request.path = "/api/v1/auth/session".to_owned();
    request.body = String::new();
    let request = request_for_origin(
        request,
        Lane::Paid,
        grant,
        state.remote_access.config.max_bitrate_bps,
    )?;
    let (parts, _) = request.into_parts();
    let principal = CurrentPrincipal::load_strict(&parts, state).await?;
    require_device_principal(device, &principal)?;
    principal.require(Capability::MediaPlay)?;
    if let Some(item) = body.item {
        check_item(state, &principal, item).await?;
    }
    let now = Utc::now().timestamp();
    let verified = sqlx::query(
        "DELETE FROM remote_access_path_checks WHERE grant_id = $1 AND challenge = $2 AND expires_at > $3",
    )
    .bind(grant.to_string())
    .bind(body.challenge.to_string())
    .bind(now)
    .execute(&state.db_pool)
    .await
    .map_err(unavailable)?;
    if verified.rows_affected() != 1 {
        return Err(ApiError::conflict("run the free relay check again"));
    }
    let admission = RelayAdmission {
        installation_id: Uuid::parse_str(&identity.public().installation_id)
            .map_err(unavailable)?,
        device_id: grant,
        session: session_binding(&principal),
        nonce: Uuid::new_v4(),
        issued_at: now,
        expires_at: now + 60,
        allowance_bytes: MAX_PAID_RESPONSE,
    };
    let token =
        sign_admission(&admission, |bytes| identity.sign_bytes(bytes)).map_err(unavailable)?;
    Ok(Json(json!({"admission":token, "expires_at":admission.expires_at})).into_response())
}

async fn check_item(
    state: &AppState,
    principal: &CurrentPrincipal,
    item: AdmissionItem,
) -> ApiResult<()> {
    let id = item.id.to_string();
    let access = crate::family::Access::load(state, principal)
        .await?
        .for_play();
    match item.kind.as_str() {
        "movie" if item.episode_id.is_none() => {
            let exists: Option<String> = sqlx::query_scalar("SELECT id FROM movies WHERE id = $1")
                .bind(&id)
                .fetch_optional(&state.db_pool)
                .await
                .map_err(unavailable)?;
            if exists.is_none() {
                return Err(ApiError::not_found("media item not found"));
            }
        }
        kind @ ("series" | "anime") => {
            let episode = item
                .episode_id
                .ok_or_else(|| ApiError::bad_request("episode required"))?
                .to_string();
            let exists: Option<String> = sqlx::query_scalar(
                "SELECT e.id FROM episodes e JOIN seasons s ON e.season_id = s.id
                 JOIN series t ON s.series_id = t.id WHERE e.id = $1 AND t.id = $2 AND t.library_type = $3",
            )
            .bind(&episode).bind(&id).bind(kind).fetch_optional(&state.db_pool).await.map_err(unavailable)?;
            if exists.is_none() {
                return Err(ApiError::not_found("media item not found"));
            }
            access.require_episode(&state.db_pool, &episode).await?;
        }
        _ => return Err(ApiError::bad_request("invalid playback item")),
    }
    access.require_title(&state.db_pool, &item.kind, &id).await
}

async fn write_frames(
    state: AppState,
    grant: Uuid,
    scope: Option<RelaySessionBinding>,
    maximum: u64,
    response: Response,
    mut frames: ResponseFrames,
    sender: &mpsc::Sender<std::result::Result<Bytes, io::Error>>,
) -> Result<()> {
    let (parts, body) = response.into_parts();
    let headers = parts
        .headers
        .iter()
        .filter_map(|(name, value)| {
            if matches!(
                *name,
                header::CONTENT_TYPE
                    | header::ACCEPT_RANGES
                    | header::CONTENT_RANGE
                    | header::CONTENT_LENGTH
                    | header::ETAG
                    | header::LAST_MODIFIED
                    | header::RETRY_AFTER
            ) {
                value
                    .to_str()
                    .ok()
                    .map(|value| (name.to_string(), value.to_owned()))
            } else {
                None
            }
        })
        .collect();
    let head = serde_json::to_vec(&RelayResponseHead {
        status: parts.status.as_u16(),
        headers,
    })?;
    let mut output = frames.seal_frame(&head)?;
    let mut remaining = maximum;
    let initial = output.len() as u64;
    ensure!(initial <= remaining, "relay response exceeds the allowance");
    remaining -= initial;
    sender
        .send(Ok(Bytes::from(std::mem::take(&mut output))))
        .await?;
    let mut body = body.into_data_stream();
    let mut checked_at = tokio::time::Instant::now();
    loop {
        let next = tokio::select! {
            _ = sender.closed() => return Ok(()),
            chunk = body.next() => chunk,
        };
        let Some(chunk) = next else { break };
        for part in chunk?.chunks(MAX_FRAME_BYTES) {
            if let Some(session) = scope
                && checked_at.elapsed() >= Duration::from_millis(500)
            {
                let device = device(&state, grant)
                    .await?
                    .context("paired device revoked")?;
                let user = Uuid::parse_str(&device.user_id)?;
                let current = load_principal_for_session(&state, user, session.account_session_id)
                    .await
                    .map_err(|_| anyhow::anyhow!("relay playback session revoked"))?;
                ensure!(
                    session_binding(&current) == session
                        && current.home_id.to_string() == device.home_id,
                    "relay playback profile changed"
                );
                checked_at = tokio::time::Instant::now();
            }
            let frame = frames.seal_frame(part)?;
            ensure!(
                frame.len() as u64 <= remaining,
                "relay response exceeds the allowance"
            );
            remaining -= frame.len() as u64;
            sender.send(Ok(Bytes::from(frame))).await?;
        }
    }
    let end = frames.seal_frame(b"")?;
    ensure!(
        end.len() as u64 <= remaining,
        "relay response exceeds the allowance"
    );
    sender.send(Ok(Bytes::from(end))).await?;
    Ok(())
}
