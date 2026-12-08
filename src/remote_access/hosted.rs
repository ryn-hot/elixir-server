//! The operator's public rendezvous and opaque relay. Run behind HTTPS ingress.
mod flow;
#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{ConnectInfo, DefaultBodyLimit, OriginalUri, Path, State},
    http::{HeaderMap, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use sqlx::AnyPool;
use uuid::Uuid;

use super::{
    billing::{Billing, BillingError, BillingMode, Summary},
    identity::{
        InstallationPublic, SignedEndpointClaim, SignedLookupGrant, verify_device_signature,
    },
    payments::{
        CheckoutRequest, CheckoutStatus, HostedCheckout, HostedPortal, PaymentError, Payments,
        PlanOffer, PortalRequest,
    },
};

pub use flow::Dispatch;

pub const REMOTE_TIME: &str = "x-elixir-remote-time";
pub const REMOTE_NONCE: &str = "x-elixir-remote-nonce";
pub const REMOTE_SIGNATURE: &str = "x-elixir-remote-signature";

const CLOCK_WINDOW: i64 = 30;
const CONTROL_LIMIT: u64 = 64 * 1024;
const REQUEST_LIMIT: usize = 96 * 1024;
const MAX_RESPONSE: u64 = 64 * 1024 * 1024 * 1024;
const MAX_ADMISSION_SECONDS: i64 = 120;
const PEERS_LIMIT: usize = 16_384;
const INSTALLATION_LIMIT: i64 = 10_000;
const RATE_INTERVAL: Duration = Duration::from_secs(15);
const RATE_LIMIT: u32 = 120;

pub struct HostedConfig {
    pub provisioning_key: String,
    pub paid_enabled: bool,
    pub max_active: usize,
    pub max_active_per_home: usize,
    pub relay_bitrate_bps: u64,
    pub trusted_proxy_ip: Option<IpAddr>,
}

#[derive(Clone)]
pub struct Hosted {
    inner: Arc<Inner>,
}

struct Inner {
    pool: AnyPool,
    billing: Billing,
    payments: Option<Payments>,
    provisioning_hash: [u8; 32],
    paid_enabled: bool,
    trusted_proxy_ip: Option<IpAddr>,
    probe_reference: Option<reqwest::Url>,
    runtime: flow::Runtime,
    limits: Mutex<HashMap<(Uuid, Option<Uuid>), Bucket>>,
    last_prune: Mutex<Option<Instant>>,
    probes: Mutex<HashMap<Uuid, Instant>>,
    probe_slots: tokio::sync::Semaphore,
}

struct Bucket {
    starts: Instant,
    count: u32,
}

impl Hosted {
    pub async fn initialize(pool: AnyPool, config: HostedConfig) -> Result<Self> {
        ensure!(
            config.provisioning_key.len() >= 32,
            "remote relay needs a provisioning key of at least 32 bytes"
        );
        ensure!(
            (1..=4096).contains(&config.max_active),
            "invalid relay concurrency"
        );
        ensure!(
            (1..=config.max_active.min(flow::MAX_PAID_PER_HOME))
                .contains(&config.max_active_per_home),
            "invalid per-installation concurrency"
        );
        ensure!(
            (512_000..=100_000_000).contains(&config.relay_bitrate_bps),
            "invalid relay bitrate limit"
        );
        for sql in [
            "CREATE TABLE IF NOT EXISTS relay_installations (
                installation_id TEXT PRIMARY KEY,
                public_key TEXT NOT NULL UNIQUE,
                endpoint_claim TEXT
            )",
            "CREATE TABLE IF NOT EXISTS relay_device_revocations (
                installation_id TEXT NOT NULL REFERENCES relay_installations(installation_id) ON DELETE CASCADE,
                device_id TEXT NOT NULL,
                PRIMARY KEY (installation_id, device_id)
            )",
            "CREATE TABLE IF NOT EXISTS relay_request_nonces (
                installation_id TEXT NOT NULL REFERENCES relay_installations(installation_id) ON DELETE CASCADE,
                signer TEXT NOT NULL,
                nonce TEXT NOT NULL,
                expires_at BIGINT NOT NULL,
                PRIMARY KEY (installation_id, signer, nonce)
            )",
            "CREATE INDEX IF NOT EXISTS relay_request_nonce_expiry ON relay_request_nonces(expires_at)",
        ] {
            sqlx::query(sql).execute(&pool).await?;
        }
        let billing = Billing::initialize(pool.clone()).await?;
        Ok(Self {
            inner: Arc::new(Inner {
                pool,
                billing,
                payments: None,
                provisioning_hash: Sha256::digest(config.provisioning_key.as_bytes()).into(),
                paid_enabled: config.paid_enabled,
                trusted_proxy_ip: config.trusted_proxy_ip,
                probe_reference: None,
                runtime: flow::Runtime::new(
                    config.max_active,
                    config.max_active_per_home,
                    config.relay_bitrate_bps,
                ),
                limits: Mutex::new(HashMap::new()),
                last_prune: Mutex::new(None),
                probes: Mutex::new(HashMap::new()),
                probe_slots: tokio::sync::Semaphore::new(8),
            }),
        })
    }

    /// Configure payment only in the external service before accepting traffic.
    pub async fn with_environment_payments(mut self) -> Result<Self> {
        let inner =
            Arc::get_mut(&mut self.inner).context("configure payment before cloning the relay")?;
        inner.payments = Payments::from_env(inner.pool.clone(), inner.billing.clone()).await?;
        ensure!(
            !inner.paid_enabled || inner.payments.is_some(),
            "paid relay requires an operator payment adapter"
        );
        Ok(self)
    }

    /// Settle committed metered traffic even if new paid admissions are paused.
    pub async fn flush_usage(&self) -> Result<usize> {
        match &self.inner.payments {
            Some(payments) => Ok(payments.flush_usage().await?),
            None => Ok(0),
        }
    }

    pub fn with_probe_reference(mut self, origin: &str) -> Result<Self> {
        let origin = super::diagnostics::parse_public_origin(origin)?;
        ensure!(origin.scheme() == "https", "probe reference requires HTTPS");
        let inner = Arc::get_mut(&mut self.inner)
            .context("configure probe reference before cloning the relay")?;
        inner.probe_reference = Some(origin);
        Ok(self)
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/health", get(|| async { StatusCode::NO_CONTENT }))
            .route("/v1/installations/:installation_id/enroll", post(enroll))
            .route("/v1/installations/:installation_id/publish", post(publish))
            .route("/v1/installations/:installation_id/lookup", post(lookup))
            .route(
                "/v1/installations/:installation_id/check-direct",
                post(check_direct),
            )
            .route(
                "/v1/installations/:installation_id/billing/status",
                post(billing_status),
            )
            .route(
                "/v1/installations/:installation_id/billing/consent",
                post(billing_consent),
            )
            .route(
                "/v1/installations/:installation_id/billing/plans",
                post(billing_plans),
            )
            .route(
                "/v1/installations/:installation_id/billing/checkout",
                post(billing_checkout),
            )
            .route(
                "/v1/installations/:installation_id/billing/checkout-status",
                post(billing_checkout_status),
            )
            .route(
                "/v1/installations/:installation_id/billing/portal",
                post(billing_portal),
            )
            .route("/v1/billing/events", post(billing_events))
            .route(
                "/v1/installations/:installation_id/revocations",
                post(revoke),
            )
            .route("/v1/installations/:installation_id/poll", post(flow::poll))
            .route(
                "/v1/installations/:installation_id/relay",
                post(flow::relay),
            )
            .route(
                "/v1/installations/:installation_id/responses/:request_id",
                post(flow::respond),
            )
            .layer(DefaultBodyLimit::max(REQUEST_LIMIT))
            .layer(axum::middleware::map_response(private_response))
            .with_state(self)
    }

    pub fn shutdown(&self) {
        self.inner.runtime.shutdown();
    }

    fn rate_limit(&self, installation: Uuid, device: Option<Uuid>) -> RelayResult<()> {
        let mut limits = self
            .inner
            .limits
            .lock()
            .map_err(|_| RelayError::unavailable())?;
        let now = Instant::now();
        if limits.len() >= PEERS_LIMIT {
            limits.retain(|_, bucket| now.duration_since(bucket.starts) < RATE_INTERVAL);
            if limits.len() >= PEERS_LIMIT && !limits.contains_key(&(installation, device)) {
                return Err(RelayError::busy());
            }
        }
        let bucket = limits.entry((installation, device)).or_insert(Bucket {
            starts: now,
            count: 0,
        });
        if now.duration_since(bucket.starts) >= RATE_INTERVAL {
            bucket.starts = now;
            bucket.count = 0;
        }
        if bucket.count >= RATE_LIMIT {
            return Err(RelayError::busy());
        }
        bucket.count += 1;
        Ok(())
    }

    async fn installation(&self, id: Uuid) -> RelayResult<InstallationPublic> {
        let key = sqlx::query_scalar::<_, String>(
            "SELECT public_key FROM relay_installations WHERE installation_id=$1",
        )
        .bind(id.to_string())
        .fetch_optional(&self.inner.pool)
        .await
        .map_err(RelayError::database)?
        .ok_or_else(RelayError::denied)?;
        let installation =
            InstallationPublic::from_public_key(&key).map_err(|_| RelayError::unavailable())?;
        if installation.installation_id != id.to_string() {
            return Err(RelayError::unavailable());
        }
        Ok(installation)
    }

    async fn claim_nonce(
        &self,
        installation: Uuid,
        signer: &str,
        nonce: Uuid,
        expires_at: i64,
    ) -> RelayResult<()> {
        let prune = {
            let mut last = self
                .inner
                .last_prune
                .lock()
                .map_err(|_| RelayError::unavailable())?;
            if last.is_some_and(|time| time.elapsed() < Duration::from_secs(10)) {
                false
            } else {
                *last = Some(Instant::now());
                true
            }
        };
        if prune {
            sqlx::query("DELETE FROM relay_request_nonces WHERE expires_at<$1")
                .bind(Utc::now().timestamp())
                .execute(&self.inner.pool)
                .await
                .map_err(RelayError::database)?;
        }
        let inserted = sqlx::query(
            "INSERT INTO relay_request_nonces (installation_id,signer,nonce,expires_at)
             VALUES ($1,$2,$3,$4) ON CONFLICT(installation_id,signer,nonce) DO NOTHING",
        )
        .bind(installation.to_string())
        .bind(signer)
        .bind(nonce.to_string())
        .bind(expires_at)
        .execute(&self.inner.pool)
        .await
        .map_err(RelayError::database)?
        .rows_affected();
        if inserted == 0 {
            return Err(RelayError::new(StatusCode::CONFLICT, "request_replayed"));
        }
        Ok(())
    }

    async fn home_request(
        &self,
        installation_id: Uuid,
        uri: &Uri,
        headers: &HeaderMap,
        body: &[u8],
    ) -> RelayResult<InstallationPublic> {
        let installation = self.installation(installation_id).await?;
        let proof = RequestProof::parse(uri, headers)?;
        proof.verify(&installation.public_key, uri, body)?;
        self.rate_limit(installation_id, None)?;
        self.claim_nonce(
            installation_id,
            "home",
            proof.nonce,
            proof.seconds + CLOCK_WINDOW,
        )
        .await?;
        Ok(installation)
    }

    async fn viewer_request(
        &self,
        installation_id: Uuid,
        uri: &Uri,
        headers: &HeaderMap,
        body: &[u8],
        grant: &str,
    ) -> RelayResult<Viewer> {
        let public = self.installation(installation_id).await?;
        let grant: SignedLookupGrant = parse(grant.as_bytes())?;
        public
            .verify_lookup_grant(&grant, Utc::now().timestamp())
            .map_err(|_| RelayError::denied())?;
        let proof = RequestProof::parse(uri, headers)?;
        proof.verify(&grant.payload.device_public_key, uri, body)?;
        let device = grant.payload.grant_id;
        self.rate_limit(installation_id, Some(device))?;
        if self.device_revoked(installation_id, device).await? {
            return Err(RelayError::denied());
        }
        self.claim_nonce(
            installation_id,
            &format!("device:{device}"),
            proof.nonce,
            proof.seconds + CLOCK_WINDOW,
        )
        .await?;
        Ok(Viewer {
            public,
            device,
            expires_at: grant.payload.expires_at,
        })
    }

    async fn device_revoked(&self, installation: Uuid, device: Uuid) -> RelayResult<bool> {
        sqlx::query_scalar::<_, String>(
            "SELECT device_id FROM relay_device_revocations WHERE installation_id=$1 AND device_id=$2",
        )
        .bind(installation.to_string())
        .bind(device.to_string())
        .fetch_optional(&self.inner.pool)
        .await
        .map(|value| value.is_some())
        .map_err(RelayError::database)
    }
}

struct Viewer {
    public: InstallationPublic,
    device: Uuid,
    expires_at: i64,
}

async fn private_response(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "private, no-store".parse().unwrap());
    response
}

struct RequestProof {
    seconds: i64,
    nonce: Uuid,
    signature: String,
}

impl RequestProof {
    fn parse(uri: &Uri, headers: &HeaderMap) -> RelayResult<Self> {
        if uri.query().is_some() {
            return Err(RelayError::invalid());
        }
        let seconds = only_header(headers, REMOTE_TIME)?
            .parse::<i64>()
            .map_err(|_| RelayError::denied())?;
        if seconds.abs_diff(Utc::now().timestamp()) > CLOCK_WINDOW as u64 {
            return Err(RelayError::denied());
        }
        let nonce = Uuid::parse_str(only_header(headers, REMOTE_NONCE)?)
            .map_err(|_| RelayError::denied())?;
        if nonce.get_version_num() != 4 {
            return Err(RelayError::denied());
        }
        Ok(Self {
            seconds,
            nonce,
            signature: only_header(headers, REMOTE_SIGNATURE)?.to_owned(),
        })
    }

    fn verify(&self, key: &str, uri: &Uri, body: &[u8]) -> RelayResult<()> {
        let payload = request_signature_payload(
            Method::POST.as_str(),
            uri.path(),
            self.seconds,
            self.nonce,
            body,
        );
        verify_device_signature(key, &payload, &self.signature).map_err(|_| RelayError::denied())
    }
}

/// Signs the exact external path and raw request bytes. The poll and the streaming
/// response path sign an empty body; response ownership is verified before reading it.
pub fn request_signature_payload(
    method: &str,
    path: &str,
    seconds: i64,
    nonce: Uuid,
    body: &[u8],
) -> Vec<u8> {
    let hash = URL_SAFE_NO_PAD.encode(Sha256::digest(body));
    format!("elixir-remote-request-v1\n{method}\n{path}\n{seconds}\n{nonce}\n{hash}").into_bytes()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelayAdmission {
    pub installation_id: Uuid,
    pub device_id: Uuid,
    pub session: RelaySessionBinding,
    pub nonce: Uuid,
    pub issued_at: i64,
    pub expires_at: i64,
    pub allowance_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelaySessionBinding {
    pub account_session_id: Uuid,
    pub profile_id: Uuid,
    pub capability_revision: i64,
    pub profile_selection_revision: i64,
}

pub fn sign_admission(
    admission: &RelayAdmission,
    sign: impl FnOnce(&[u8]) -> String,
) -> Result<String> {
    let data = URL_SAFE_NO_PAD.encode(serde_json::to_vec(admission)?);
    let message = format!("elixir-remote-admission-v1.{data}");
    let sig = sign(message.as_bytes());
    Ok(format!("{data}.{sig}"))
}

async fn verify_admission(
    state: &Hosted,
    installation: Uuid,
    viewer: &Viewer,
    token: &str,
) -> RelayResult<RelayAdmission> {
    if token.len() > 2048 {
        return Err(RelayError::invalid());
    }
    let (data, signature) = token.split_once('.').ok_or_else(RelayError::denied)?;
    let message = format!("elixir-remote-admission-v1.{data}");
    verify_device_signature(&viewer.public.public_key, message.as_bytes(), signature)
        .map_err(|_| RelayError::denied())?;
    let bytes = URL_SAFE_NO_PAD
        .decode(data)
        .map_err(|_| RelayError::invalid())?;
    let value: RelayAdmission = parse(&bytes)?;
    let now = Utc::now().timestamp();
    if value.installation_id != installation
        || value.device_id != viewer.device
        || value.session.account_session_id.is_nil()
        || value.session.profile_id.is_nil()
        || value.session.capability_revision < 0
        || value.session.profile_selection_revision < 0
        || value.nonce.get_version_num() != 4
        || value.issued_at > now.saturating_add(CLOCK_WINDOW)
        || value.expires_at <= now
        || value.expires_at.saturating_sub(value.issued_at) > MAX_ADMISSION_SECONDS
        || value.expires_at <= value.issued_at
        || !(1..=MAX_RESPONSE).contains(&value.allowance_bytes)
    {
        return Err(RelayError::denied());
    }
    state
        .claim_nonce(installation, "admission", value.nonce, value.expires_at)
        .await?;
    Ok(value)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Enroll {
    public_key: String,
}

async fn enroll(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<Enroll>,
) -> RelayResult<StatusCode> {
    let bearer = only_header(&headers, header::AUTHORIZATION.as_str())?
        .strip_prefix("Bearer ")
        .ok_or_else(RelayError::denied)?;
    let given: [u8; 32] = Sha256::digest(bearer.as_bytes()).into();
    let difference = given
        .iter()
        .zip(state.inner.provisioning_hash)
        .fold(0, |diff, (a, b)| diff | (*a ^ b));
    if difference != 0 {
        return Err(RelayError::denied());
    }
    let public =
        InstallationPublic::from_public_key(&body.public_key).map_err(|_| RelayError::invalid())?;
    if public.installation_id != installation_id.to_string() {
        return Err(RelayError::denied());
    }
    let stored = sqlx::query_scalar::<_, String>(
        "SELECT public_key FROM relay_installations WHERE installation_id=$1",
    )
    .bind(installation_id.to_string())
    .fetch_optional(&state.inner.pool)
    .await
    .map_err(RelayError::database)?;
    if stored.as_deref() == Some(public.public_key.as_str()) {
        return Ok(StatusCode::NO_CONTENT);
    }
    sqlx::query(
        "INSERT INTO relay_installations (installation_id,public_key)
         SELECT $1,$2 WHERE (SELECT COUNT(*) FROM relay_installations)<$3
         ON CONFLICT(installation_id) DO NOTHING",
    )
    .bind(installation_id.to_string())
    .bind(&public.public_key)
    .bind(INSTALLATION_LIMIT)
    .execute(&state.inner.pool)
    .await
    .map_err(RelayError::database)?;
    state.installation(installation_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Lookup {
    device_grant: String,
}

#[derive(Serialize)]
struct LookupStatus {
    installation_id: Uuid,
    home_online: bool,
    paid_relay_available: bool,
    relay_availability: RelayAvailability,
    claim: Option<SignedEndpointClaim>,
}

/// Viewer-safe snapshot. The admission path still makes its own decision under
/// the ledger lock before forwarding any paid bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelayAvailability {
    Ready,
    OperatorDisabled,
    HomeOffline,
    OwnerSetupRequired,
    FundingRequired,
    AllowanceExhausted,
    #[default]
    Unverified,
}

async fn relay_availability(
    state: &Hosted,
    installation_id: Uuid,
    home_online: bool,
) -> RelayAvailability {
    if !state.inner.paid_enabled {
        return RelayAvailability::OperatorDisabled;
    }
    if !home_online {
        return RelayAvailability::HomeOffline;
    }
    let status = tokio::time::timeout(Duration::from_secs(1), async {
        match state.inner.billing.check_admission(installation_id).await {
            Ok(BillingMode::UsageBased) if state.inner.payments.is_some() => {
                if Payments::require_usage_settlement(&state.inner.billing)
                    .await
                    .is_ok()
                {
                    RelayAvailability::Ready
                } else {
                    RelayAvailability::Unverified
                }
            }
            Ok(_) => RelayAvailability::Ready,
            Err(BillingError::AccountUnavailable | BillingError::ConsentDisabled) => {
                RelayAvailability::OwnerSetupRequired
            }
            Err(BillingError::FundingUnavailable) => RelayAvailability::FundingRequired,
            Err(BillingError::MonthlyCapReached | BillingError::PrepaidCreditInsufficient) => {
                RelayAvailability::AllowanceExhausted
            }
            Err(_) => RelayAvailability::Unverified,
        }
    })
    .await;
    status.unwrap_or_default()
}

async fn lookup(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<Json<LookupStatus>> {
    let request: Lookup = parse(&body)?;
    let viewer = state
        .viewer_request(
            installation_id,
            &uri,
            &headers,
            &body,
            &request.device_grant,
        )
        .await?;
    let claim = load_claim(&state, installation_id, &viewer.public).await?;
    let home_online = state.inner.runtime.online(installation_id);
    let relay_availability = relay_availability(&state, installation_id, home_online).await;
    tracing::debug!(home_online, ?relay_availability, "relay lookup completed");
    Ok(Json(LookupStatus {
        installation_id,
        home_online,
        paid_relay_available: state.inner.paid_enabled,
        relay_availability,
        claim,
    }))
}

async fn publish(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<StatusCode> {
    if body.len() > 16 * 1024 {
        return Err(RelayError::invalid());
    }
    let claim: SignedEndpointClaim = parse(&body)?;
    let public = state
        .home_request(installation_id, &uri, &headers, &body)
        .await?;
    public
        .verify_endpoint_claim(&claim, Utc::now().timestamp())
        .map_err(|_| RelayError::invalid())?;
    sqlx::query("UPDATE relay_installations SET endpoint_claim=$1 WHERE installation_id=$2")
        .bind(serde_json::to_string(&claim).map_err(|_| RelayError::invalid())?)
        .bind(installation_id.to_string())
        .execute(&state.inner.pool)
        .await
        .map_err(RelayError::database)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn load_claim(
    state: &Hosted,
    installation_id: Uuid,
    public: &InstallationPublic,
) -> RelayResult<Option<SignedEndpointClaim>> {
    let claim = sqlx::query_scalar::<_, Option<String>>(
        "SELECT endpoint_claim FROM relay_installations WHERE installation_id=$1",
    )
    .bind(installation_id.to_string())
    .fetch_optional(&state.inner.pool)
    .await
    .map_err(RelayError::database)?
    .flatten()
    .map(|claim| serde_json::from_str(&claim).map_err(|_| RelayError::unavailable()))
    .transpose()?;
    Ok(claim.filter(|claim| {
        public
            .verify_endpoint_claim(claim, Utc::now().timestamp())
            .is_ok()
    }))
}

async fn check_direct(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    peer: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<Json<serde_json::Value>> {
    if !body.is_empty() {
        return Err(RelayError::invalid());
    }
    let public = state
        .home_request(installation_id, &uri, &headers, &[])
        .await?;
    let _slot = state
        .inner
        .probe_slots
        .try_acquire()
        .map_err(|_| RelayError::busy())?;
    {
        let mut rates = state
            .inner
            .probes
            .lock()
            .map_err(|_| RelayError::unavailable())?;
        if rates
            .get(&installation_id)
            .is_some_and(|last| last.elapsed() < Duration::from_secs(30))
        {
            return Err(RelayError::busy());
        }
        rates.insert(installation_id, Instant::now());
    }
    let observed = peer.and_then(|ConnectInfo(peer)| {
        if state.inner.trusted_proxy_ip == Some(peer.ip()) {
            only_header(&headers, "x-elixir-observed-ip")
                .ok()?
                .parse()
                .ok()
        } else {
            Some(peer.ip())
        }
    });
    let started = Instant::now();
    let claim = load_claim(&state, installation_id, &public).await?;
    let healthy_reference = match &state.inner.probe_reference {
        Some(reference) if observed.is_some() => {
            super::public_probe::reference_healthy(reference).await
        }
        _ => false,
    };
    let results =
        super::public_probe::check_claim(&public, claim.as_ref(), observed, healthy_reference)
            .await;
    tracing::debug!(
        healthy_reference,
        candidate_count = results.len(),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "direct probe completed"
    );
    for result in &results {
        tracing::debug!(outcome = ?result.outcome, "direct probe candidate result");
    }
    Ok(Json(serde_json::json!({ "probes": results })))
}

#[derive(Serialize)]
struct BillingStatus {
    paid_relay_available: bool,
    plan: Option<Summary>,
}

async fn billing_status(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<Json<BillingStatus>> {
    if !body.is_empty() {
        return Err(RelayError::invalid());
    }
    state
        .home_request(installation_id, &uri, &headers, &[])
        .await?;
    let plan = match state.inner.billing.summary(installation_id).await {
        Ok(plan) => Some(plan),
        Err(BillingError::AccountUnavailable) => None,
        Err(_) => return Err(RelayError::unavailable()),
    };
    Ok(Json(BillingStatus {
        paid_relay_available: state.inner.paid_enabled,
        plan,
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Consent {
    enabled: bool,
    mode: BillingMode,
    monthly_cap_bytes: Option<u64>,
    confirmed_checkout_id: Option<Uuid>,
}

async fn billing_consent(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<Json<BillingStatus>> {
    let consent: Consent = parse(&body)?;
    state
        .home_request(installation_id, &uri, &headers, &body)
        .await?;
    if consent.enabled {
        let checkout = consent
            .confirmed_checkout_id
            .ok_or_else(RelayError::invalid)?;
        available_payments(&state)?
            .require_completed_checkout(installation_id, checkout, consent.mode)
            .await
            .map_err(payment_error)?;
    }
    let plan = state
        .inner
        .billing
        .set_owner_consent(
            installation_id,
            consent.enabled,
            consent.mode,
            consent.monthly_cap_bytes,
            consent.confirmed_checkout_id,
        )
        .await
        .map_err(|error| match error {
            BillingError::InvalidInput => RelayError::invalid(),
            BillingError::FundingUnavailable => RelayError::limited(),
            _ => RelayError::unavailable(),
        })?;
    if !consent.enabled {
        state.inner.runtime.cancel_paid(installation_id);
    }
    Ok(Json(BillingStatus {
        paid_relay_available: state.inner.paid_enabled,
        plan: Some(plan),
    }))
}

fn available_payments(state: &Hosted) -> RelayResult<&Payments> {
    if !state.inner.paid_enabled {
        return Err(RelayError::limited());
    }
    state
        .inner
        .payments
        .as_ref()
        .ok_or_else(RelayError::unavailable)
}

fn payment_error(error: PaymentError) -> RelayError {
    match error {
        PaymentError::InvalidInput => RelayError::invalid(),
        PaymentError::BadSignature => RelayError::denied(),
        PaymentError::UnknownCheckout => {
            RelayError::new(StatusCode::NOT_FOUND, "checkout_unavailable")
        }
        PaymentError::ConflictingReplay => {
            RelayError::new(StatusCode::CONFLICT, "checkout_request_conflict")
        }
        PaymentError::FundingUnavailable => RelayError::limited(),
        _ => RelayError::unavailable(),
    }
}

#[derive(Serialize)]
struct BillingPlans {
    paid_relay_available: bool,
    plans: Vec<PlanOffer>,
}

async fn billing_plans(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<Json<BillingPlans>> {
    if !body.is_empty() {
        return Err(RelayError::invalid());
    }
    state
        .home_request(installation_id, &uri, &headers, &[])
        .await?;
    let plans = available_payments(&state)
        .map(Payments::plans)
        .unwrap_or_default();
    Ok(Json(BillingPlans {
        paid_relay_available: state.inner.paid_enabled,
        plans,
    }))
}

async fn billing_checkout(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<Json<HostedCheckout>> {
    let request: CheckoutRequest = parse(&body)?;
    state
        .home_request(installation_id, &uri, &headers, &body)
        .await?;
    let response = available_payments(&state)?
        .checkout(installation_id, request)
        .await
        .map_err(payment_error)?;
    Ok(Json(response))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckoutStatusRequest {
    request_id: Uuid,
}

async fn billing_checkout_status(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<Json<CheckoutStatus>> {
    let request: CheckoutStatusRequest = parse(&body)?;
    state
        .home_request(installation_id, &uri, &headers, &body)
        .await?;
    let response = available_payments(&state)?
        .checkout_status(installation_id, request.request_id)
        .await
        .map_err(payment_error)?;
    Ok(Json(response))
}

async fn billing_portal(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<Json<HostedPortal>> {
    let request: PortalRequest = parse(&body)?;
    state
        .home_request(installation_id, &uri, &headers, &body)
        .await?;
    let response = available_payments(&state)?
        .portal(installation_id, request)
        .await
        .map_err(payment_error)?;
    Ok(Json(response))
}

async fn billing_events(
    State(state): State<Hosted>,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<StatusCode> {
    let provider = state
        .inner
        .payments
        .as_ref()
        .ok_or_else(RelayError::unavailable)?;
    provider
        .callback(&headers, &body)
        .await
        .map_err(payment_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Revoke {
    device_id: Uuid,
}

async fn revoke(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<StatusCode> {
    let request: Revoke = parse(&body)?;
    state
        .home_request(installation_id, &uri, &headers, &body)
        .await?;
    sqlx::query(
        "INSERT INTO relay_device_revocations (installation_id,device_id) VALUES ($1,$2)
         ON CONFLICT(installation_id,device_id) DO NOTHING",
    )
    .bind(installation_id.to_string())
    .bind(request.device_id.to_string())
    .execute(&state.inner.pool)
    .await
    .map_err(RelayError::database)?;
    state
        .inner
        .runtime
        .cancel_device(installation_id, request.device_id);
    Ok(StatusCode::NO_CONTENT)
}

fn only_header<'a>(headers: &'a HeaderMap, name: &str) -> RelayResult<&'a str> {
    let mut values = headers.get_all(name).iter();
    let first = values
        .next()
        .and_then(|value| value.to_str().ok())
        .ok_or_else(RelayError::denied)?;
    if values.next().is_some() {
        return Err(RelayError::denied());
    }
    Ok(first)
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> RelayResult<T> {
    serde_json::from_slice(body).map_err(|_| RelayError::invalid())
}

type RelayResult<T> = std::result::Result<T, RelayError>;

#[derive(Debug)]
struct RelayError {
    status: StatusCode,
    code: &'static str,
}

impl RelayError {
    fn new(status: StatusCode, code: &'static str) -> Self {
        Self { status, code }
    }

    fn invalid() -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_relay_request")
    }
    fn denied() -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "relay_identity_denied")
    }
    fn unavailable() -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "relay_unavailable")
    }
    fn busy() -> Self {
        Self::new(StatusCode::TOO_MANY_REQUESTS, "relay_capacity_exceeded")
    }
    fn home_offline() -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "home_offline")
    }
    fn limited() -> Self {
        Self::new(StatusCode::PAYMENT_REQUIRED, "relay_allowance_unavailable")
    }

    fn database(_: sqlx::Error) -> Self {
        tracing::error!("remote relay storage operation failed");
        Self::unavailable()
    }
}

impl IntoResponse for RelayError {
    fn into_response(self) -> Response {
        tracing::debug!(
            status = self.status.as_u16(),
            code = self.code,
            "relay request rejected"
        );
        (self.status, Json(serde_json::json!({ "code": self.code }))).into_response()
    }
}

impl std::fmt::Display for RelayError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.code)
    }
}
impl std::error::Error for RelayError {}
