//! The opt-in outbound connection from a home server to its enrolled relay.
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use axum::Router;
use chrono::Utc;
use reqwest::{Body, Client, RequestBuilder, Response, StatusCode, Url, header::CONTENT_TYPE};
use serde::{Deserialize, de::DeserializeOwned};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::state::AppState;

use super::{
    RemoteAccessConfig,
    diagnostics::{CandidateProbe, EndpointCandidate},
    home::{enrolled_home, process_dispatch},
    hosted::{Dispatch, REMOTE_NONCE, REMOTE_SIGNATURE, REMOTE_TIME, request_signature_payload},
    identity::InstallationIdentity,
    wire::Lane,
};

const CONTROL_BYTES: usize = 96 * 1024;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
const PAID_RESPONSE_TIMEOUT: Duration = Duration::from_secs(120 * 60);
const ENROLLMENT_TIMEOUT: Duration = Duration::from_secs(5);
const ENROLLMENT_INTERVAL: Duration = Duration::from_secs(3);
const POLL_RETRY: Duration = Duration::from_secs(3);
const CLAIM_RENEWAL: Duration = Duration::from_secs(5 * 60);
const CLAIM_RETRY: Duration = Duration::from_secs(15);
const MAX_DISPATCHES: usize = 8;

#[derive(Clone)]
pub struct ServiceClient {
    client: Client,
    origin: Url,
}

impl ServiceClient {
    pub fn new(config: &RemoteAccessConfig) -> Result<Self> {
        let origin = config.service_origin()?;
        let client = Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .context("building the remote access service client")?;
        Ok(Self { client, origin })
    }

    /// Send a bounded control request and preserve the relay's HTTP status.
    pub async fn signed(
        &self,
        identity: &InstallationIdentity,
        suffix: &str,
        body: Vec<u8>,
    ) -> Result<Response> {
        ensure!(
            body.len() <= CONTROL_BYTES,
            "remote access request is too large"
        );
        let mut request = self.signed_request(identity, suffix, &body, CONTROL_TIMEOUT)?;
        if !body.is_empty() {
            request = request.header(CONTENT_TYPE, "application/json").body(body);
        }
        request
            .send()
            .await
            .context("sending remote access request")
    }

    /// Provisioning is an explicit owner action. The background connector never enrolls.
    pub async fn enroll(
        &self,
        identity: &InstallationIdentity,
        provisioning_token: &str,
    ) -> Result<Response> {
        ensure!(
            (32..=4096).contains(&provisioning_token.len())
                && provisioning_token
                    .bytes()
                    .all(|byte| byte.is_ascii_graphic()),
            "remote access provisioning token is invalid"
        );
        let public = identity.public();
        let url = self.url(&public.installation_id, "enroll")?;
        self.client
            .post(url)
            .timeout(CONTROL_TIMEOUT)
            .bearer_auth(provisioning_token)
            .json(&serde_json::json!({"public_key": public.public_key}))
            .send()
            .await
            .context("enrolling the home server with remote access")
    }

    fn url(&self, installation_id: &str, suffix: &str) -> Result<Url> {
        let suffix = suffix.strip_prefix('/').unwrap_or(suffix);
        ensure!(
            !suffix.is_empty()
                && suffix.len() <= 96
                && suffix.split('/').all(|segment| {
                    !segment.is_empty()
                        && segment
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                }),
            "invalid remote access request path"
        );
        let mut url = self.origin.clone();
        url.set_path(&format!("/v1/installations/{installation_id}/{suffix}"));
        Ok(url)
    }

    fn signed_request(
        &self,
        identity: &InstallationIdentity,
        suffix: &str,
        signed_body: &[u8],
        timeout: Duration,
    ) -> Result<RequestBuilder> {
        let url = self.url(&identity.public().installation_id, suffix)?;
        let now = Utc::now().timestamp();
        let nonce = Uuid::new_v4();
        let signature = identity.sign_bytes(&request_signature_payload(
            "POST",
            url.path(),
            now,
            nonce,
            signed_body,
        ));
        Ok(self
            .client
            .post(url)
            .timeout(timeout)
            .header(REMOTE_TIME, now.to_string())
            .header(REMOTE_NONCE, nonce.to_string())
            .header(REMOTE_SIGNATURE, signature))
    }

    async fn respond(
        &self,
        identity: &InstallationIdentity,
        request_id: Uuid,
        lane: Lane,
        body: Body,
    ) -> Result<Response> {
        let timeout = match lane {
            Lane::Control => CONTROL_TIMEOUT,
            Lane::Paid => PAID_RESPONSE_TIMEOUT,
        };
        // The dispatch ID binds this streaming upload. The hosted service
        // authenticates the path and an empty signature body before consuming data.
        self.signed_request(identity, &format!("responses/{request_id}"), &[], timeout)?
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(body)
            .send()
            .await
            .context("sending remote access response")
    }
}

pub async fn read_control_json<T: DeserializeOwned>(mut response: Response) -> Result<T> {
    ensure!(
        response
            .content_length()
            .is_none_or(|length| length <= CONTROL_BYTES as u64),
        "remote access service response is too large"
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            chunk.len() <= CONTROL_BYTES - bytes.len(),
            "remote access service response is too large"
        );
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).context("invalid remote access service response")
}

pub fn spawn(state: AppState, app: Router, shutdown: CancellationToken) -> JoinHandle<()> {
    tokio::spawn(run(state, app, shutdown))
}

pub async fn run(state: AppState, app: Router, shutdown: CancellationToken) {
    if !state.remote_access.enabled() {
        return;
    }
    let client = match ServiceClient::new(&state.remote_access.config) {
        Ok(client) => client,
        Err(error) => {
            tracing::warn!(%error, "remote access connector configuration is unavailable");
            return;
        }
    };
    loop {
        let home = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            home = current_enrollment(&state) => home,
        };
        if let Some(home) = home {
            let session = shutdown.child_token();
            let work = run_enrolled(&state, &app, &client, &session);
            tokio::pin!(work);
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => {
                    session.cancel();
                    work.await;
                    return;
                }
                _ = wait_for_enrollment_change(&state, home) => {
                    session.cancel();
                    work.await;
                }
                _ = &mut work => {}
            }
        }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(ENROLLMENT_INTERVAL) => {}
        }
    }
}

async fn current_enrollment(state: &AppState) -> Option<Uuid> {
    match tokio::time::timeout(ENROLLMENT_TIMEOUT, enrolled_home(state)).await {
        Ok(Ok(home)) => home,
        Ok(Err(error)) => {
            tracing::warn!(%error, "could not confirm remote access enrollment");
            None
        }
        Err(_) => {
            tracing::warn!("timed out confirming remote access enrollment");
            None
        }
    }
}

async fn wait_for_enrollment_change(state: &AppState, expected_home: Uuid) {
    loop {
        tokio::time::sleep(ENROLLMENT_INTERVAL).await;
        if !state.remote_access.enabled() || current_enrollment(state).await != Some(expected_home)
        {
            return;
        }
    }
}

async fn run_enrolled(
    state: &AppState,
    app: &Router,
    client: &ServiceClient,
    session: &CancellationToken,
) {
    let identity = match state.remote_access.identity() {
        Ok(identity) => identity,
        Err(error) => {
            tracing::warn!(%error, "remote access installation identity unavailable");
            return;
        }
    };

    let mut published: Option<Vec<EndpointCandidate>> = None;
    let mut renew = Instant::now();
    let mut retry_claim = renew;
    let mut work = JoinSet::new();
    loop {
        while let Some(result) = work.try_join_next() {
            if let Err(error) = result {
                tracing::warn!(%error, "remote access dispatch task stopped unexpectedly");
            }
        }
        let (candidates, _) = state.remote_access.candidates();
        let now = Instant::now();
        if now >= retry_claim && (now >= renew || published.as_ref() != Some(&candidates)) {
            let result = tokio::select! {
                biased;
                _ = session.cancelled() => break,
                result = publish_candidates(client, identity, &candidates) => result,
            };
            match result {
                Ok(()) => {
                    published = Some(candidates);
                    renew = Instant::now() + CLAIM_RENEWAL;
                    let maintenance = tokio::select! {
                        biased;
                        _ = session.cancelled() => break,
                        result = tokio::time::timeout(
                            Duration::from_secs(5), maintain_devices(state, client, identity)
                        ) => result,
                    };
                    if let Ok(Err(error)) = maintenance {
                        tracing::warn!(%error, "remote access device maintenance failed");
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "remote access endpoint claim was not renewed");
                    retry_claim = Instant::now() + CLAIM_RETRY;
                }
            }
        }
        let result = tokio::select! {
            biased;
            _ = session.cancelled() => break,
            result = client.signed(identity, "poll", Vec::new()) => result,
        };
        let dispatch = match result {
            Ok(response) if response.status() == StatusCode::OK => {
                tokio::select! {
                    biased;
                    _ = session.cancelled() => break,
                    result = read_control_json::<Dispatch>(response) => match result {
                        Ok(dispatch) => Some(dispatch),
                        Err(error) => {
                            tracing::warn!(%error, "remote access dispatch could not be read");
                            None
                        }
                    },
                }
            }
            Ok(response) if response.status() == StatusCode::NO_CONTENT => {
                // A healthy poll normally waits at the hosted relay. Bound the
                // rate even if a misconfigured service returns immediately.
                tokio::select! {
                    _ = session.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                }
                continue;
            }
            Ok(response) => {
                let status = response.status();
                tracing::warn!(%status, "remote access service refused the home poll");
                if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
                    break;
                }
                None
            }
            Err(error) => {
                tracing::warn!(%error, "remote access home poll failed");
                None
            }
        };
        if let Some(dispatch) = dispatch {
            // Polling itself renews the hosted lease, even when all local
            // workers are occupied. Admit no extra origin work at capacity.
            if work.len() >= MAX_DISPATCHES {
                tokio::select! {
                    _ = session.cancelled() => break,
                    _ = work.join_next() => {}
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
                if work.len() >= MAX_DISPATCHES {
                    tokio::select! {
                        _ = session.cancelled() => break,
                        _ = client.respond(identity, dispatch.request_id, Lane::Control, Body::from(Vec::<u8>::new())) => {}
                    }
                    continue;
                }
            }
            let state = state.clone();
            let app = app.clone();
            let client = client.clone();
            work.spawn(async move {
                forward_dispatch(&state, &app, &client, dispatch).await;
            });
        } else {
            tokio::select! {
                _ = session.cancelled() => break,
                _ = tokio::time::sleep(POLL_RETRY) => {}
            }
        }
    }
    work.shutdown().await;
}

async fn publish_candidates(
    client: &ServiceClient,
    identity: &InstallationIdentity,
    candidates: &[EndpointCandidate],
) -> Result<()> {
    let claim = identity.sign_endpoint_claim(candidates.to_vec(), Utc::now().timestamp())?;
    let status = client
        .signed(identity, "publish", serde_json::to_vec(&claim)?)
        .await?
        .status();
    ensure!(
        status == StatusCode::NO_CONTENT,
        "remote access service returned {status}"
    );
    Ok(())
}

pub(crate) async fn check_direct(
    client: &ServiceClient,
    identity: &InstallationIdentity,
) -> Result<Vec<CandidateProbe>> {
    #[derive(Deserialize)]
    struct Observations {
        probes: Vec<CandidateProbe>,
    }
    let response = client.signed(identity, "check-direct", Vec::new()).await?;
    Ok(
        read_control_json::<Observations>(response.error_for_status()?)
            .await?
            .probes,
    )
}

async fn maintain_devices(
    state: &AppState,
    client: &ServiceClient,
    identity: &InstallationIdentity,
) -> Result<()> {
    let now = Utc::now().timestamp();
    sqlx::query("DELETE FROM remote_access_requests WHERE expires_at <= $1")
        .bind(now)
        .execute(&state.db_pool)
        .await?;
    sqlx::query("DELETE FROM remote_access_path_checks WHERE expires_at <= $1")
        .bind(now)
        .execute(&state.db_pool)
        .await?;
    sqlx::query(
        "UPDATE remote_access_devices SET revoked_at = $1
         WHERE revoked_at IS NULL AND expires_at > $1 AND NOT EXISTS (
            SELECT 1 FROM home_members m WHERE m.home_id = remote_access_devices.home_id
            AND m.user_id = remote_access_devices.user_id AND m.status = 'active'
         )",
    )
    .bind(now)
    .execute(&state.db_pool)
    .await?;
    let pending: Vec<String> = sqlx::query_scalar(
        "SELECT grant_id FROM remote_access_devices WHERE revoked_at IS NOT NULL
         AND revocation_sent_at IS NULL AND expires_at > $1 ORDER BY revoked_at LIMIT 4",
    )
    .bind(now)
    .fetch_all(&state.db_pool)
    .await?;
    for grant in pending {
        let payload =
            serde_json::to_vec(&serde_json::json!({"device_id": Uuid::parse_str(&grant)?}))?;
        client
            .signed(identity, "revocations", payload)
            .await?
            .error_for_status()?;
        sqlx::query("UPDATE remote_access_devices SET revocation_sent_at = $1 WHERE grant_id = $2")
            .bind(now)
            .bind(grant)
            .execute(&state.db_pool)
            .await?;
    }
    Ok(())
}

async fn forward_dispatch(
    state: &AppState,
    app: &Router,
    client: &ServiceClient,
    dispatch: Dispatch,
) {
    let Ok(identity) = state.remote_access.identity() else {
        return;
    };
    let request_id = dispatch.request_id;
    let lane = dispatch.lane;
    let body = match tokio::time::timeout(
        CONTROL_TIMEOUT,
        process_dispatch(state, app, identity, dispatch),
    )
    .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => {
            // Close the exchange without releasing an origin error or leaving
            // the viewer waiting for a long paid request's full lifetime.
            tracing::debug!("remote access dispatch was rejected by the home");
            Body::from(Vec::<u8>::new())
        }
        Err(_) => {
            tracing::warn!("remote access dispatch setup timed out");
            Body::from(Vec::<u8>::new())
        }
    };
    match client.respond(identity, request_id, lane, body).await {
        Ok(response) if response.status() == StatusCode::NO_CONTENT => {}
        Ok(response) => {
            tracing::debug!(status = %response.status(), "remote access response was not accepted")
        }
        Err(error) => tracing::debug!(%error, "remote access response did not complete"),
    }
    // An interrupted stream belongs to its original admission. A new viewer
    // request negotiates its own exchange instead of replaying an upload here.
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connector_keeps_signed_paths_on_the_configured_https_origin() -> Result<()> {
        let mut config = RemoteAccessConfig {
            service_url: Some("https://relay.example.net".to_owned()),
            ..Default::default()
        };
        let client = ServiceClient::new(&config)?;
        let installation = Uuid::new_v4();
        let url = client.url(&installation.to_string(), "/billing/status")?;
        assert_eq!(
            url.as_str(),
            format!("https://relay.example.net/v1/installations/{installation}/billing/status")
        );
        for path in [
            "//elsewhere.example.net",
            "https://elsewhere.example.net",
            "../enroll",
            "billing/status?key=x",
            "responses/%2f",
        ] {
            assert!(client.url(&installation.to_string(), path).is_err());
        }
        config.service_url = Some("http://relay.example.net".to_owned());
        assert!(ServiceClient::new(&config).is_err());
        Ok(())
    }
}
