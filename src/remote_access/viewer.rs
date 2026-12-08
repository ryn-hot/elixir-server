//! Reference paired-viewer protocol client for staging and desktop adapters.
//! The caller supplies a previously trusted home identity and service origin.

use std::{error::Error as _, io, pin::Pin, time::Duration};

use axum::{
    body::Bytes,
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use ed25519_dalek::{Signer, SigningKey};
use futures_util::{Stream, StreamExt, stream};
use rand::{RngCore, rngs::OsRng};
use reqwest::{Certificate, Client, Url};
use ring::agreement::EphemeralPrivateKey;
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use thiserror::Error;
use uuid::Uuid;
use zeroize::{Zeroize, Zeroizing};

use super::{
    diagnostics::parse_public_origin,
    hosted::{
        REMOTE_NONCE, REMOTE_SIGNATURE, REMOTE_TIME, RelayAdmission, RelayAvailability,
        request_signature_payload,
    },
    identity::{
        InstallationPublic, SignedEndpointClaim, SignedLookupGrant, SignedProbeResponse,
        verify_device_signature,
    },
    origin::route_allowed,
    wire::{
        Lane, MAX_FRAME_BYTES, MAX_REQUEST_BYTES, RelayRequest, RelayResponseHead, ResponseFrames,
        create_exchange, exchange_key, pairing_transcript, seal_request,
    },
};

const LOOKUP_BYTES: usize = 32 * 1024;
const JSON_BYTES: usize = 1024 * 1024;
const CONTROL_SECS: u64 = 40;
const PAID_SECS: u64 = 2 * 60 * 60 + 10;
const IDLE_SECS: u64 = 35;
const REQUEST_PATH_LIMIT: usize = 2048;
const ENVELOPE_BYTES: usize = 12 + 16;
const PATH_CHECK_ROUTE: &str = "/api/v1/remote-access/path-check";
const ADMIT_ROUTE: &str = "/api/v1/remote-access/admit";

pub type Result<T> = std::result::Result<T, ViewerError>;
pub type RelayBody = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>;

#[derive(Debug, Error)]
pub enum ViewerError {
    #[error("invalid trusted relay configuration")]
    InvalidConfig,
    #[error("paired installation identity could not be verified")]
    InvalidIdentity,
    #[error("the configured direct connection needs HTTPS")]
    SecureDirectRequired,
    #[error("the signed paired device grant is unavailable")]
    InvalidGrant,
    #[error("invalid remote viewer request")]
    InvalidRequest,
    #[error("the relay connection was interrupted")]
    Transport,
    #[error("the relay returned HTTP {status}")]
    Hosted {
        status: StatusCode,
        code: Option<&'static str>,
    },
    #[error("the home server returned HTTP {0}")]
    Home(StatusCode),
    #[error("the encrypted response ended before its authenticated final frame")]
    Truncated,
    #[error("the encrypted response contains invalid or unauthenticated data")]
    InvalidResponse,
    #[error("the response is larger than the viewer's permitted size")]
    ResponseTooLarge,
    #[error("the relay challenge or admission is unavailable")]
    InvalidAdmission,
}

#[derive(Serialize)]
pub struct PairRequest {
    pub label: String,
    pub device_public_key: String,
    pub device_exchange_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PairResponse {
    pub identity: InstallationPublic,
    pub service_origin: String,
    pub grant: SignedLookupGrant,
    pub home_exchange_key: String,
    pub exchange_signature: String,
}

pub struct Pairing {
    expected: InstallationPublic,
    service: Url,
    signing_key: SigningKey,
    private_exchange: EphemeralPrivateKey,
    request: PairRequest,
}

impl Pairing {
    pub fn begin(
        expected: InstallationPublic,
        service_origin: &str,
        device_label: &str,
    ) -> Result<Self> {
        let service = trusted_origin(service_origin)?;
        installation_id(&expected)?;
        let label = device_label.trim();
        if label.is_empty() || label.len() > 80 || label.chars().any(char::is_control) {
            return Err(ViewerError::InvalidRequest);
        }
        let mut seed = Zeroizing::new([0u8; 32]);
        OsRng
            .try_fill_bytes(seed.as_mut())
            .map_err(|_| ViewerError::InvalidConfig)?;
        let signing_key = SigningKey::from_bytes(&seed);
        let (private_exchange, device_exchange_key) =
            create_exchange().map_err(|_| ViewerError::InvalidConfig)?;
        let request = PairRequest {
            label: label.to_owned(),
            device_public_key: device_public_key(&signing_key),
            device_exchange_key,
        };
        Ok(Self {
            expected,
            service,
            signing_key,
            private_exchange,
            request,
        })
    }

    /// Send this to the existing pairing endpoint over a trusted direct connection.
    pub fn request(&self) -> &PairRequest {
        &self.request
    }

    pub fn complete(self, reply: PairResponse) -> Result<PairedDevice> {
        if self.expected != reply.identity || trusted_origin(&reply.service_origin)? != self.service
        {
            return Err(ViewerError::InvalidIdentity);
        }
        let installation = installation_id(&self.expected)?;
        let device = reply.grant.payload.grant_id;
        verify_grant(&self.expected, &reply.grant, &self.signing_key)?;
        let transcript = pairing_transcript(
            installation,
            device,
            &self.request.device_exchange_key,
            &reply.home_exchange_key,
        );
        verify_device_signature(
            &self.expected.public_key,
            &transcript,
            &reply.exchange_signature,
        )
        .map_err(|_| ViewerError::InvalidIdentity)?;
        let key = exchange_key(
            self.private_exchange,
            &reply.home_exchange_key,
            installation,
            device,
        )
        .map_err(|_| ViewerError::InvalidIdentity)?;
        Ok(PairedDevice {
            identity: self.expected,
            service: self.service,
            installation,
            grant: reply.grant,
            signing_key: self.signing_key,
            key,
        })
    }
}

/// Credentials belong in the caller's secure storage. The reference client
/// keeps no plaintext credential file and does not implement Debug/Serialize.
pub struct PairedDevice {
    identity: InstallationPublic,
    service: Url,
    installation: Uuid,
    grant: SignedLookupGrant,
    signing_key: SigningKey,
    key: Zeroizing<[u8; 32]>,
}

/// Sensitive values for the embedding application's credential store.
/// Request access explicitly by consuming a paired device.
pub struct PairedCredentials {
    pub identity: InstallationPublic,
    pub service_origin: Url,
    pub grant: SignedLookupGrant,
    pub signing_key: SigningKey,
    pub paired_key: Zeroizing<[u8; 32]>,
}

impl PairedDevice {
    pub fn restore(
        identity: InstallationPublic,
        service_origin: &str,
        grant: SignedLookupGrant,
        signing_key: SigningKey,
        paired_key: Zeroizing<[u8; 32]>,
    ) -> Result<Self> {
        let installation = installation_id(&identity)?;
        let service = trusted_origin(service_origin)?;
        verify_grant(&identity, &grant, &signing_key)?;
        Ok(Self {
            identity,
            service,
            installation,
            grant,
            signing_key,
            key: paired_key,
        })
    }

    pub fn identity(&self) -> &InstallationPublic {
        &self.identity
    }

    pub fn installation_id(&self) -> Uuid {
        self.installation
    }

    pub fn device_id(&self) -> Uuid {
        self.grant.payload.grant_id
    }

    pub fn into_credentials(self) -> PairedCredentials {
        PairedCredentials {
            identity: self.identity,
            service_origin: self.service,
            grant: self.grant,
            signing_key: self.signing_key,
            paired_key: self.key,
        }
    }
}

fn trusted_origin(value: &str) -> Result<Url> {
    if value.chars().any(char::is_whitespace) {
        return Err(ViewerError::InvalidConfig);
    }
    let url = Url::parse(value).map_err(|_| ViewerError::InvalidConfig)?;
    if url.scheme() != "https"
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(ViewerError::InvalidConfig);
    }
    Ok(url)
}

fn installation_id(public: &InstallationPublic) -> Result<Uuid> {
    if InstallationPublic::from_public_key(&public.public_key)
        .map_err(|_| ViewerError::InvalidIdentity)?
        != *public
    {
        return Err(ViewerError::InvalidIdentity);
    }
    Uuid::parse_str(&public.installation_id).map_err(|_| ViewerError::InvalidIdentity)
}

fn verify_grant(
    identity: &InstallationPublic,
    grant: &SignedLookupGrant,
    signer: &SigningKey,
) -> Result<()> {
    identity
        .verify_lookup_grant(grant, Utc::now().timestamp())
        .map_err(|_| ViewerError::InvalidGrant)?;
    if grant.payload.device_public_key != device_public_key(signer) {
        return Err(ViewerError::InvalidGrant);
    }
    Ok(())
}

fn device_public_key(signing_key: &SigningKey) -> String {
    URL_SAFE_NO_PAD.encode(signing_key.verifying_key().as_bytes())
}

#[derive(Deserialize)]
pub struct LookupStatus {
    pub installation_id: Uuid,
    pub home_online: bool,
    #[serde(default)]
    pub paid_relay_available: bool,
    #[serde(default, deserialize_with = "availability")]
    pub relay_availability: RelayAvailability,
    pub claim: Option<SignedEndpointClaim>,
}

fn availability<'de, D>(deserializer: D) -> std::result::Result<RelayAvailability, D::Error>
where
    D: Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(serde_json::from_value(value).unwrap_or(RelayAvailability::Unverified))
}

pub struct PathCheck {
    installation: Uuid,
    device: Uuid,
    challenge: Uuid,
}

#[derive(Deserialize)]
struct CheckResponse {
    challenge: Uuid,
    identity: InstallationPublic,
}

#[derive(Serialize)]
pub struct AdmissionItem {
    pub kind: String,
    pub id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub episode_id: Option<Uuid>,
}

/// A paid admission is held for one encrypted request. Do not automatically
/// retry an interrupted paid request or reuse its challenge.
pub struct Admission {
    token: Zeroizing<String>,
    payload: RelayAdmission,
}

#[derive(Deserialize)]
struct AdmissionResponse {
    admission: String,
    expires_at: i64,
}

pub struct ViewerTransport {
    device: PairedDevice,
    client: Client,
    grant_json: String,
}

impl ViewerTransport {
    pub fn new(device: PairedDevice) -> Result<Self> {
        Self::build(device, None)
    }

    /// Staging may trust an explicit private CA. This replaces the builtin
    /// roots in this client while retaining hostname verification.
    pub fn with_tls_root(device: PairedDevice, certificate: Certificate) -> Result<Self> {
        Self::build(device, Some(certificate))
    }

    fn build(device: PairedDevice, certificate: Option<Certificate>) -> Result<Self> {
        let mut builder = Client::builder()
            .https_only(true)
            .no_proxy()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(IDLE_SECS));
        if let Some(certificate) = certificate {
            builder = builder
                .tls_built_in_root_certs(false)
                .add_root_certificate(certificate);
        }
        let client = builder.build().map_err(|_| ViewerError::InvalidConfig)?;
        let grant_json =
            serde_json::to_string(&device.grant).map_err(|_| ViewerError::InvalidGrant)?;
        Ok(Self {
            device,
            client,
            grant_json,
        })
    }

    pub fn paired(&self) -> &PairedDevice {
        &self.device
    }

    pub fn into_paired_device(self) -> PairedDevice {
        self.device
    }

    pub async fn lookup(&self) -> Result<LookupStatus> {
        let response = self
            .signed_post(
                "lookup",
                &LookupRequest {
                    device_grant: &self.grant_json,
                },
                CONTROL_SECS,
            )
            .await?;
        let bytes = collect_outer(response, LOOKUP_BYTES).await?;
        let lookup: LookupStatus =
            serde_json::from_slice(&bytes).map_err(|_| ViewerError::InvalidResponse)?;
        if lookup.installation_id != self.device.installation {
            return Err(ViewerError::InvalidIdentity);
        }
        if let Some(claim) = &lookup.claim {
            self.device
                .identity
                .verify_endpoint_claim(claim, Utc::now().timestamp())
                .map_err(|_| ViewerError::InvalidIdentity)?;
        }
        Ok(lookup)
    }

    /// Prove direct reachability from this device without sending an account
    /// credential. An address remembered from an authenticated lookup can be
    /// tried again if the rendezvous is down, but must prove identity again.
    pub async fn verify_direct_https(&self, candidate: &str) -> Result<Url> {
        let origin = parse_public_origin(candidate).map_err(|_| ViewerError::InvalidConfig)?;
        if origin.scheme() != "https" {
            return Err(ViewerError::SecureDirectRequired);
        }
        let nonce = Uuid::new_v4().to_string();
        let endpoint = origin.origin().ascii_serialization();
        let mut probe_url = origin.clone();
        probe_url.set_path("/api/v1/remote-access/probe");
        probe_url.query_pairs_mut().append_pair("endpoint", &endpoint).append_pair("nonce", &nonce);
        let response = self.client.get(probe_url).timeout(Duration::from_secs(5))
            .send().await.map_err(direct_connection_error)?;
        if !response.status().is_success() {
            return Err(ViewerError::InvalidIdentity);
        }
        let response = collect_outer(response, 4096).await?;
        let proof: SignedProbeResponse = serde_json::from_slice(&response)
            .map_err(|_| ViewerError::InvalidIdentity)?;
        self.device.identity.verify_probe_response(
            &proof, &endpoint, &nonce, Utc::now().timestamp()
        ).map_err(|_| ViewerError::InvalidIdentity)?;
        Ok(origin)
    }

    pub async fn path_check(&self) -> Result<PathCheck> {
        let check = self
            .control(ViewerRequest::new(Method::POST, PATH_CHECK_ROUTE)?)
            .await?
            .json::<CheckResponse>()
            .await?;
        if check.identity != self.device.identity || check.challenge.get_version_num() != 4 {
            return Err(ViewerError::InvalidIdentity);
        }
        Ok(PathCheck {
            installation: self.device.installation,
            device: self.device.device_id(),
            challenge: check.challenge,
        })
    }

    pub async fn admit(
        &self,
        check: PathCheck,
        bearer: &str,
        item: Option<AdmissionItem>,
    ) -> Result<Admission> {
        if check.installation != self.device.installation || check.device != self.device.device_id()
        {
            return Err(ViewerError::InvalidAdmission);
        }
        let request = ViewerRequest::new(Method::POST, ADMIT_ROUTE)?
            .with_bearer(bearer)?
            .with_json(&serde_json::json!({"challenge": check.challenge, "item": item}))?;
        let result = self
            .control(request)
            .await?
            .json::<AdmissionResponse>()
            .await?;
        let token = Zeroizing::new(result.admission);
        let payload = read_admission(&self.device, &token)?;
        if payload.expires_at != result.expires_at {
            return Err(ViewerError::InvalidAdmission);
        }
        Ok(Admission { token, payload })
    }

    pub async fn control(&self, request: ViewerRequest) -> Result<RelayResponse> {
        self.exchange(Lane::Control, None, request).await
    }

    pub async fn paid(
        &self,
        admission: Admission,
        request: ViewerRequest,
    ) -> Result<RelayResponse> {
        let Admission { token, payload } = admission;
        if payload.installation_id != self.device.installation
            || payload.device_id != self.device.device_id()
            || payload.expires_at <= Utc::now().timestamp()
        {
            return Err(ViewerError::InvalidAdmission);
        }
        self.exchange(Lane::Paid, Some(&token), request).await
    }

    async fn exchange(
        &self,
        lane: Lane,
        admission: Option<&str>,
        request: ViewerRequest,
    ) -> Result<RelayResponse> {
        if !request.allowed_on(lane) {
            return Err(ViewerError::InvalidRequest);
        }
        let request_id = Uuid::new_v4();
        let mut request = request.into_wire(request_id)?;
        let installation = self.device.installation;
        let grant = self.device.device_id();
        let ciphertext = seal_request(&self.device.key, installation, grant, lane, &request);
        request.path.zeroize();
        request.body.zeroize();
        for (_, value) in &mut request.headers {
            value.zeroize();
        }
        let opaque_request = ciphertext.map_err(|_| ViewerError::InvalidRequest)?;
        let response = self
            .signed_post(
                "relay",
                &ExchangeRequest {
                    device_grant: &self.grant_json,
                    lane,
                    opaque_request: &opaque_request,
                    admission,
                },
                if lane == Lane::Control {
                    CONTROL_SECS
                } else {
                    PAID_SECS
                },
            )
            .await?;
        if response.status() != StatusCode::OK
            || response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|header| header.to_str().ok())
                != Some("application/octet-stream")
        {
            return Err(ViewerError::InvalidResponse);
        }
        let frames = ResponseFrames::new(
            self.device.key.clone(),
            installation,
            grant,
            lane,
            request_id,
        );
        let chunks = response
            .bytes_stream()
            .map(|chunk| chunk.map_err(|_| ViewerError::Transport));
        RelayResponse::read_head(FrameReader::new(frames, Box::pin(chunks))).await
    }

    async fn signed_post(
        &self,
        operation: &str,
        body: &impl Serialize,
        timeout_secs: u64,
    ) -> Result<reqwest::Response> {
        verify_grant(
            &self.device.identity,
            &self.device.grant,
            &self.device.signing_key,
        )?;
        let mut url = self.device.service.clone();
        url.set_path(&format!(
            "/v1/installations/{}/{operation}",
            self.device.installation
        ));
        let bytes = serde_json::to_vec(body).map_err(|_| ViewerError::InvalidRequest)?;
        let nonce = Uuid::new_v4();
        let now = Utc::now().timestamp();
        let payload = request_signature_payload("POST", url.path(), now, nonce, &bytes);
        let signature = URL_SAFE_NO_PAD.encode(self.device.signing_key.sign(&payload).to_bytes());
        let response = self
            .client
            .post(url)
            .timeout(Duration::from_secs(timeout_secs))
            .header(REMOTE_TIME, now.to_string())
            .header(REMOTE_NONCE, nonce.to_string())
            .header(REMOTE_SIGNATURE, signature)
            .header(header::CONTENT_TYPE, "application/json")
            .body(bytes)
            .send()
            .await
            .map_err(|_| ViewerError::Transport)?;
        if !response.status().is_success() {
            return Err(hosted_error(response).await);
        }
        Ok(response)
    }
}

fn direct_connection_error(error: reqwest::Error) -> ViewerError {
    if error.is_timeout() {
        return ViewerError::Transport;
    }
    let mut cause = error.source();
    while let Some(current) = cause {
        if current.downcast_ref::<io::Error>().is_some_and(|io| matches!(
            io.kind(),
            io::ErrorKind::ConnectionRefused
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::NetworkUnreachable
                | io::ErrorKind::HostUnreachable
                | io::ErrorKind::NotConnected
        )) {
            return ViewerError::Transport;
        }
        cause = current.source();
    }
    // A certificate/name error or an unidentified protocol error must stay a
    // trust error instead of inducing a paid failover from a working endpoint.
    ViewerError::InvalidIdentity
}

#[derive(Serialize)]
struct LookupRequest<'a> {
    device_grant: &'a str,
}

#[derive(Serialize)]
struct ExchangeRequest<'a> {
    device_grant: &'a str,
    lane: Lane,
    opaque_request: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    admission: Option<&'a str>,
}

fn read_admission(device: &PairedDevice, token: &str) -> Result<RelayAdmission> {
    if token.len() > 2048 {
        return Err(ViewerError::InvalidAdmission);
    }
    let (data, signature) = token.split_once('.').ok_or(ViewerError::InvalidAdmission)?;
    let signed = Zeroizing::new(format!("elixir-remote-admission-v1.{data}"));
    verify_device_signature(&device.identity.public_key, signed.as_bytes(), signature)
        .map_err(|_| ViewerError::InvalidAdmission)?;
    let decoded = Zeroizing::new(
        URL_SAFE_NO_PAD
            .decode(data)
            .map_err(|_| ViewerError::InvalidAdmission)?,
    );
    let reply: RelayAdmission =
        serde_json::from_slice(&decoded).map_err(|_| ViewerError::InvalidAdmission)?;
    let now = Utc::now().timestamp();
    if reply.installation_id != device.installation
        || reply.device_id != device.device_id()
        || reply.expires_at <= now
        || reply.issued_at > now.saturating_add(30)
        || reply.expires_at.saturating_sub(reply.issued_at) > 120
        || reply.expires_at <= reply.issued_at
        || reply.session.account_session_id.is_nil()
        || reply.session.profile_id.is_nil()
        || reply.nonce.get_version_num() != 4
        || reply.session.capability_revision < 0
        || reply.session.profile_selection_revision < 0
        || reply.allowance_bytes == 0
    {
        return Err(ViewerError::InvalidAdmission);
    }
    Ok(reply)
}

async fn collect_outer(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(ViewerError::ResponseTooLarge);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ViewerError::Transport)? {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err(ViewerError::ResponseTooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn hosted_error(response: reqwest::Response) -> ViewerError {
    let status = response.status();
    #[derive(Deserialize)]
    struct Code {
        code: String,
    }
    let code = collect_outer(response, 4096)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Code>(&bytes).ok())
        .and_then(|body| match body.code.as_str() {
            "home_offline" => Some("home_offline"),
            "relay_unavailable" => Some("relay_unavailable"),
            "relay_capacity_exceeded" => Some("relay_capacity_exceeded"),
            "relay_allowance_unavailable" => Some("relay_allowance_unavailable"),
            "relay_identity_denied" => Some("relay_identity_denied"),
            "request_replayed" => Some("request_replayed"),
            "invalid_relay_request" => Some("invalid_relay_request"),
            _ => None,
        });
    ViewerError::Hosted { status, code }
}

pub struct ViewerRequest {
    method: Method,
    path: Zeroizing<String>,
    headers: HeaderMap,
    body: Zeroizing<Vec<u8>>,
}

impl ViewerRequest {
    pub fn new(method: Method, path: &str) -> Result<Self> {
        let uri: Uri = path.parse().map_err(|_| ViewerError::InvalidRequest)?;
        if !matches!(
            method,
            Method::GET | Method::HEAD | Method::POST | Method::DELETE
        ) || path.len() > REQUEST_PATH_LIMIT
            || !path.starts_with('/')
            || path.starts_with("//")
            || uri.scheme().is_some()
            || uri.authority().is_some()
            || path.contains('#')
            || uri.path().bytes().any(|byte| matches!(byte, b'%' | b'\\'))
            || uri
                .path()
                .trim_start_matches('/')
                .split('/')
                .any(|part| matches!(part, "" | "." | ".."))
        {
            return Err(ViewerError::InvalidRequest);
        }
        Ok(Self {
            method,
            path: Zeroizing::new(path.to_owned()),
            headers: HeaderMap::new(),
            body: Zeroizing::new(Vec::new()),
        })
    }

    pub fn with_bearer(self, token: &str) -> Result<Self> {
        if !valid_bearer(token) {
            return Err(ViewerError::InvalidRequest);
        }
        let value = Zeroizing::new(format!("Bearer {token}"));
        let header = HeaderValue::from_str(&value).map_err(|_| ViewerError::InvalidRequest)?;
        self.with_header(header::AUTHORIZATION, header)
    }

    pub fn with_header(mut self, name: HeaderName, mut value: HeaderValue) -> Result<Self> {
        if !matches!(
            name,
            header::AUTHORIZATION
                | header::CONTENT_TYPE
                | header::ACCEPT
                | header::RANGE
                | header::IF_RANGE
                | header::IF_NONE_MATCH
                | header::IF_MODIFIED_SINCE
        ) || value.as_bytes().len() > 4096
            || value.to_str().is_err()
        {
            return Err(ViewerError::InvalidRequest);
        }
        if name == header::AUTHORIZATION {
            if !value
                .to_str()
                .ok()
                .and_then(|value| value.strip_prefix("Bearer "))
                .is_some_and(valid_bearer)
            {
                return Err(ViewerError::InvalidRequest);
            }
            value.set_sensitive(true);
        }
        if self.headers.insert(name, value).is_some() {
            return Err(ViewerError::InvalidRequest);
        }
        Ok(self)
    }

    pub fn with_json(mut self, value: &impl Serialize) -> Result<Self> {
        let bytes =
            Zeroizing::new(serde_json::to_vec(value).map_err(|_| ViewerError::InvalidRequest)?);
        if bytes.len() > MAX_REQUEST_BYTES || !self.body.is_empty() {
            return Err(ViewerError::InvalidRequest);
        }
        self.body = bytes;
        self.with_header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )
    }

    fn allowed_on(&self, lane: Lane) -> bool {
        let path = self.path.as_str();
        let control_command = lane == Lane::Control
            && self.method == Method::POST
            && matches!(path, PATH_CHECK_ROUTE | ADMIT_ROUTE);
        let origin_path = path.split_once('?').map_or(path, |(path, _)| path);
        control_command || route_allowed(lane, &self.method, origin_path)
    }

    fn into_wire(self, id: Uuid) -> Result<RelayRequest> {
        let mut headers = Vec::with_capacity(self.headers.len());
        for (name, value) in &self.headers {
            headers.push((
                name.to_string(),
                value
                    .to_str()
                    .map_err(|_| ViewerError::InvalidRequest)?
                    .to_owned(),
            ));
        }
        Ok(RelayRequest {
            id,
            issued_at: Utc::now().timestamp(),
            method: self.method.as_str().to_owned(),
            path: self.path.to_string(),
            headers,
            body: URL_SAFE_NO_PAD.encode(self.body.as_slice()),
        })
    }
}

fn valid_bearer(token: &str) -> bool {
    !token.is_empty()
        && token.len() <= 4096 - "Bearer ".len()
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._~+/=".contains(&byte))
}

pub struct RelayResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    reader: FrameReader,
}

impl RelayResponse {
    async fn read_head(mut reader: FrameReader) -> Result<Self> {
        let frame = reader.next().await?.ok_or(ViewerError::InvalidResponse)?;
        let head: RelayResponseHead =
            serde_json::from_slice(&frame).map_err(|_| ViewerError::InvalidResponse)?;
        let status = StatusCode::from_u16(head.status).map_err(|_| ViewerError::InvalidResponse)?;
        if status.is_informational() || head.headers.len() > 32 {
            return Err(ViewerError::InvalidResponse);
        }
        let mut headers = HeaderMap::new();
        for (name, value) in head.headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| ViewerError::InvalidResponse)?;
            if !matches!(
                name,
                header::CONTENT_TYPE
                    | header::ACCEPT_RANGES
                    | header::CONTENT_RANGE
                    | header::CONTENT_LENGTH
                    | header::ETAG
                    | header::LAST_MODIFIED
                    | header::RETRY_AFTER
            ) {
                return Err(ViewerError::InvalidResponse);
            }
            let value = HeaderValue::from_str(&value).map_err(|_| ViewerError::InvalidResponse)?;
            if headers.insert(name, value).is_some() {
                return Err(ViewerError::InvalidResponse);
            }
        }
        Ok(Self {
            status,
            headers,
            reader,
        })
    }

    /// Read authenticated chunks on demand. An interrupted body returns one error
    /// and terminates rather than treating missing bytes as a successful response.
    pub fn body(self) -> RelayBody {
        Box::pin(stream::unfold(Some(self.reader), |reader| async move {
            let mut reader = reader?;
            match reader.next().await {
                Ok(Some(data)) => Some((Ok(Bytes::copy_from_slice(&data)), Some(reader))),
                Ok(None) => None,
                Err(error) => Some((Err(error), None)),
            }
        }))
    }

    pub async fn json<T: DeserializeOwned>(self) -> Result<T> {
        let status = self.status;
        let mut reader = self.reader;
        let mut json = Zeroizing::new(Vec::new());
        while let Some(chunk) = reader.next().await? {
            if chunk.len() > JSON_BYTES.saturating_sub(json.len()) {
                return Err(ViewerError::ResponseTooLarge);
            }
            json.extend_from_slice(&chunk);
        }
        if !status.is_success() {
            return Err(ViewerError::Home(status));
        }
        serde_json::from_slice(&json).map_err(|_| ViewerError::InvalidResponse)
    }
}

struct FrameReader {
    frames: ResponseFrames,
    incoming: RelayBody,
    pending: Bytes,
    closed: bool,
}

impl FrameReader {
    fn new(frames: ResponseFrames, incoming: RelayBody) -> Self {
        Self {
            frames,
            incoming,
            pending: Bytes::new(),
            closed: false,
        }
    }

    async fn fill(&mut self, output: &mut Vec<u8>, end: usize) -> Result<()> {
        while output.len() < end {
            if self.pending.is_empty() {
                self.pending = self.incoming.next().await.ok_or(ViewerError::Truncated)??;
            }
            let take = self.pending.len().min(end - output.len());
            output.extend_from_slice(&self.pending.split_to(take));
        }
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<Zeroizing<Vec<u8>>>> {
        if self.closed {
            return Ok(None);
        }
        let mut frame = Vec::with_capacity(4);
        self.fill(&mut frame, 4).await?;
        let header: [u8; 4] = frame
            .as_slice()
            .try_into()
            .map_err(|_| ViewerError::InvalidResponse)?;
        let length = u32::from_be_bytes(header) as usize;
        if !(ENVELOPE_BYTES..=MAX_FRAME_BYTES + ENVELOPE_BYTES).contains(&length) {
            return Err(ViewerError::InvalidResponse);
        }
        frame.reserve(length);
        self.fill(&mut frame, 4 + length).await?;
        let plaintext = self
            .frames
            .open_frame(&frame)
            .map_err(|_| ViewerError::InvalidResponse)?;
        if !plaintext.is_empty() {
            return Ok(Some(plaintext));
        }
        if !self.pending.is_empty() {
            return Err(ViewerError::InvalidResponse);
        }
        while let Some(remainder) = self.incoming.next().await {
            if !remainder?.is_empty() {
                return Err(ViewerError::InvalidResponse);
            }
        }
        self.closed = true;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn split_frames_require_an_authenticated_end_and_reject_tampering() -> Result<()> {
        let installation = Uuid::new_v4();
        let grant = Uuid::new_v4();
        let request = Uuid::new_v4();
        let mut writer = ResponseFrames::new(
            Zeroizing::new([31; 32]),
            installation,
            grant,
            Lane::Paid,
            request,
        );
        let head = writer
            .seal_frame(br#"{"status":206,"headers":[["content-range","bytes 0-15/128"]]}"#)
            .map_err(|_| ViewerError::InvalidResponse)?;
        let part = writer
            .seal_frame(b"hello")
            .map_err(|_| ViewerError::InvalidResponse)?;
        let end = writer
            .seal_frame(b"")
            .map_err(|_| ViewerError::InvalidResponse)?;
        let read = |parts: Vec<Vec<u8>>| {
            let chunks = parts.into_iter().flat_map(|part| {
                let rest = part.get(2..).unwrap().to_vec();
                [Bytes::copy_from_slice(&part[..2]), Bytes::from(rest)].into_iter()
            });
            let frames = ResponseFrames::new(
                Zeroizing::new([31; 32]),
                installation,
                grant,
                Lane::Paid,
                request,
            );
            FrameReader::new(frames, Box::pin(stream::iter(chunks.map(Ok))))
        };

        let complete =
            RelayResponse::read_head(read(vec![head.clone(), part.clone(), end.clone()])).await?;
        assert_eq!(complete.status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(complete.headers[header::CONTENT_RANGE], "bytes 0-15/128");
        let mut body = complete.body();
        assert_eq!(
            body.next().await.transpose()?.as_deref(),
            Some(b"hello".as_slice())
        );
        assert!(body.next().await.is_none());

        let no_end = RelayResponse::read_head(read(vec![head.clone(), part.clone()])).await?;
        let mut body = no_end.body();
        assert_eq!(
            body.next().await.transpose()?.as_deref(),
            Some(b"hello".as_slice())
        );
        assert!(matches!(
            body.next().await,
            Some(Err(ViewerError::Truncated))
        ));
        assert!(body.next().await.is_none());

        let mut tampered = part;
        *tampered.last_mut().unwrap() ^= 1;
        let invalid = RelayResponse::read_head(read(vec![head, tampered, end])).await?;
        assert!(matches!(
            invalid.body().next().await,
            Some(Err(ViewerError::InvalidResponse))
        ));
        Ok(())
    }

    #[test]
    fn pairing_authenticates_exchange_transcript_and_matches_home_key() -> anyhow::Result<()> {
        use crate::remote_access::identity::InstallationIdentity;

        let root = tempfile::tempdir()?;
        let home = InstallationIdentity::load_or_create(root.path())?;
        let identity = home.public();
        let service = "https://rendezvous.example.com";
        let begin = || Pairing::begin(identity.clone(), service, "Living room");
        let response = |pairing: &Pairing| -> anyhow::Result<_> {
            let request = pairing.request();
            let grant =
                home.issue_lookup_grant(&request.device_public_key, Utc::now().timestamp())?;
            let installation = installation_id(&identity)?;
            let grant_id = grant.payload.grant_id;
            let (home_private, home_exchange_key) = create_exchange()?;
            let signature = home.sign_bytes(&pairing_transcript(
                installation,
                grant_id,
                &request.device_exchange_key,
                &home_exchange_key,
            ));
            let key = exchange_key(
                home_private,
                &request.device_exchange_key,
                installation,
                grant_id,
            )?;
            Ok((
                PairResponse {
                    identity: identity.clone(),
                    service_origin: service.to_owned(),
                    grant,
                    home_exchange_key,
                    exchange_signature: signature,
                },
                key,
            ))
        };

        let pairing = begin()?;
        let (reply, home_key) = response(&pairing)?;
        let credentials = pairing.complete(reply)?.into_credentials();
        assert_eq!(credentials.paired_key.as_slice(), home_key.as_slice());
        let restored = PairedDevice::restore(
            credentials.identity,
            credentials.service_origin.as_str(),
            credentials.grant,
            credentials.signing_key,
            credentials.paired_key,
        )?;
        assert_eq!(restored.identity(), &identity);

        let pairing = begin()?;
        let (mut reply, _) = response(&pairing)?;
        reply.home_exchange_key = create_exchange()?.1;
        assert!(matches!(
            pairing.complete(reply),
            Err(ViewerError::InvalidIdentity)
        ));
        Ok(())
    }

    #[test]
    fn availability_requires_a_known_typed_status() -> anyhow::Result<()> {
        let mut reply = serde_json::json!({
            "installation_id": Uuid::new_v4(),
            "home_online": true,
            "paid_relay_available": true,
        });
        let legacy = serde_json::from_value::<LookupStatus>(reply.clone())?;
        assert_eq!(legacy.relay_availability, RelayAvailability::Unverified);
        reply["relay_availability"] = serde_json::json!("future_status");
        let future = serde_json::from_value::<LookupStatus>(reply.clone())?;
        assert_eq!(future.relay_availability, RelayAvailability::Unverified);
        reply["relay_availability"] = serde_json::json!("ready");
        let current = serde_json::from_value::<LookupStatus>(reply)?;
        assert_eq!(current.relay_availability, RelayAvailability::Ready);
        Ok(())
    }

    #[test]
    fn request_rejects_foreign_origins_and_forwarded_credentials() {
        for path in [
            "https://other.invalid/x",
            "//other.invalid/x",
            "/%2Fevil",
            "/a/../b",
            "/x#y",
        ] {
            assert!(ViewerRequest::new(Method::GET, path).is_err());
        }
        let required =
            ViewerRequest::new(Method::GET, "/stream/direct/id?session=example").unwrap();
        assert!(!required.allowed_on(Lane::Control));
        assert!(required.allowed_on(Lane::Paid));
        let check = ViewerRequest::new(Method::POST, PATH_CHECK_ROUTE).unwrap();
        assert!(check.allowed_on(Lane::Control));
        assert!(!check.allowed_on(Lane::Paid));
        assert!(
            required
                .with_header(
                    HeaderName::from_static("cookie"),
                    HeaderValue::from_static("private")
                )
                .is_err()
        );
    }
}
