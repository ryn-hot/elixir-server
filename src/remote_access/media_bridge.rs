//! Data-only loopback adapter for a player using one negotiated relay session.

use std::{collections::HashSet, io, net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::{StreamExt, stream};
use ring::{hmac, rand};
use thiserror::Error;
use tokio::{
    net::TcpListener,
    sync::{Mutex, OwnedSemaphorePermit, RwLock, Semaphore},
};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    route_policy::PlaybackAction,
    viewer::{RelayBody, ViewerError, ViewerRequest, ViewerTransport},
};

const LOCAL_DIRECTORY: &str = "/relay-media";
const PLAYER_CAPABILITY: &[u8] = b"elixir/remote-access/player-loopback/v1";
const MANIFEST_MIME: &str = "application/vnd.apple.mpegurl";
const MASTER: &str = "master.m3u8";
const DIRECT_FILE: &str = "file";
const SIDECAR: &str = "subtitle";
const MAX_MANIFEST: usize = 512 * 1024;
const MAX_REWRITTEN_MANIFEST: usize = 2 * 1024 * 1024;
const MAX_ARTIFACTS: usize = 65_536;
const MAX_ACTIVE: usize = 4;

#[derive(Debug, Error)]
pub enum BridgeError {
    #[error("playback has not selected the relay")]
    RelayRequired,
    #[error("the media bridge needs a bound loopback listener")]
    LoopbackRequired,
    #[error("the negotiated playback capability is invalid")]
    InvalidPlayback,
    #[error("the relay account credential is invalid")]
    InvalidBearer,
    #[error("the loopback media capability could not be created")]
    Initialization,
}

/// Serve this router by itself on the same listener passed to the constructor.
/// The player URLs are credentials and belong only to the local player.
pub struct MediaBridge {
    state: Arc<BridgeState>,
    playback_url: Zeroizing<String>,
    subtitle_url: Option<Zeroizing<String>>,
}

struct BridgeState {
    upstream: Upstream,
    bearer: RwLock<Zeroizing<String>>,
    scope: PlaybackScope,
    address: String,
    local: LocalCapability,
    artifacts: RwLock<HashSet<String>>,
    admissions: Mutex<()>,
    active: Arc<Semaphore>,
}

enum Upstream {
    Paired(Arc<ViewerTransport>),
    #[cfg(all(test, unix))]
    Fixture(libmpv_fixture::FixtureTransport),
}

struct MediaResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: RelayBody,
}

impl MediaBridge {
    pub fn new(
        action: PlaybackAction,
        listener: &TcpListener,
        viewer: Arc<ViewerTransport>,
        bearer: Zeroizing<String>,
        playback_url: &str,
        subtitle_url: Option<&str>,
    ) -> Result<Self, BridgeError> {
        Self::with_upstream(
            action,
            listener,
            Upstream::Paired(viewer),
            bearer,
            playback_url,
            subtitle_url,
        )
    }

    fn with_upstream(
        action: PlaybackAction,
        listener: &TcpListener,
        upstream: Upstream,
        bearer: Zeroizing<String>,
        playback_url: &str,
        subtitle_url: Option<&str>,
    ) -> Result<Self, BridgeError> {
        if action != PlaybackAction::UseRelay {
            return Err(BridgeError::RelayRequired);
        }
        let address = listener
            .local_addr()
            .map_err(|_| BridgeError::LoopbackRequired)?;
        if !address.ip().is_loopback() || address.port() == 0 {
            return Err(BridgeError::LoopbackRequired);
        }
        let scope =
            PlaybackScope::new(playback_url, subtitle_url).ok_or(BridgeError::InvalidPlayback)?;
        validate_bearer(&bearer)?;
        let local = LocalCapability::new()?;
        let playback_url = local.url(address, scope.entry());
        let subtitle_url = scope.has_sidecar().then(|| local.url(address, SIDECAR));
        Ok(Self {
            state: Arc::new(BridgeState {
                upstream,
                bearer: RwLock::new(bearer),
                scope,
                address: address.to_string(),
                local,
                artifacts: RwLock::new(HashSet::new()),
                admissions: Mutex::new(()),
                active: Arc::new(Semaphore::new(MAX_ACTIVE)),
            }),
            playback_url,
            subtitle_url,
        })
    }

    pub fn router(&self) -> Router {
        Router::new()
            .fallback(serve)
            .with_state(Arc::clone(&self.state))
    }

    pub fn playback_url(&self) -> &str {
        &self.playback_url
    }

    pub fn subtitle_url(&self) -> Option<&str> {
        self.subtitle_url.as_ref().map(|url| url.as_str())
    }

    /// Supply a refreshed credential for the same account session. The home
    /// rechecks the active profile and item's current playback authorization.
    pub async fn update_bearer(&self, bearer: Zeroizing<String>) -> Result<(), BridgeError> {
        validate_bearer(&bearer)?;
        *self.state.bearer.write().await = bearer;
        Ok(())
    }
}

fn validate_bearer(bearer: &str) -> Result<(), BridgeError> {
    ViewerRequest::new(Method::GET, "/api/v1/auth/session")
        .and_then(|request| request.with_bearer(bearer))
        .map(|_| ())
        .map_err(|_| BridgeError::InvalidBearer)
}

struct LocalCapability {
    key: hmac::Key,
    prefix: Zeroizing<String>,
}

impl LocalCapability {
    fn new() -> Result<Self, BridgeError> {
        use rand::SecureRandom;

        let mut seed = Zeroizing::new([0u8; 32]);
        rand::SystemRandom::new()
            .fill(seed.as_mut())
            .map_err(|_| BridgeError::Initialization)?;
        let key = hmac::Key::new(hmac::HMAC_SHA256, seed.as_ref());
        let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(hmac::sign(&key, PLAYER_CAPABILITY)));
        let prefix = Zeroizing::new(format!("{LOCAL_DIRECTORY}/{}/", token.as_str()));
        Ok(Self { key, prefix })
    }

    fn url(&self, address: SocketAddr, name: &str) -> Zeroizing<String> {
        Zeroizing::new(format!("http://{address}{}{name}", self.prefix.as_str()))
    }

    fn target<'a>(&self, uri: &'a Uri, headers: &HeaderMap, host: &str) -> Option<&'a str> {
        let mut hosts = headers.get_all(header::HOST).iter();
        if uri.scheme().is_some()
            || uri.authority().is_some()
            || uri.query().is_some()
            || headers.contains_key(header::ORIGIN)
            || hosts.next()?.to_str().ok()? != host
            || hosts.next().is_some()
        {
            return None;
        }
        let [directory, token, name] = path_parts::<3>(uri.path())?;
        if directory != &LOCAL_DIRECTORY[1..] || token.len() != 43 {
            return None;
        }
        let mut decoded = Zeroizing::new([0u8; 33]);
        let decoded_len = URL_SAFE_NO_PAD.decode_slice(token, decoded.as_mut()).ok()?;
        if decoded_len != 32
            || hmac::verify(&self.key, PLAYER_CAPABILITY, &decoded[..decoded_len]).is_err()
        {
            return None;
        }
        Some(name)
    }
}

struct PlaybackScope {
    session_id: Uuid,
    token: Zeroizing<String>,
    delivery: Delivery,
}

enum Delivery {
    Hls { cache_key: Option<String> },
    Direct { file: Uuid, subtitle: Option<Uuid> },
}

impl PlaybackScope {
    fn new(main: &str, sidecar: Option<&str>) -> Option<Self> {
        let (path, query) = split_target(main)?;
        let params = StreamQuery::new(query)?;
        let token = params.token?;
        match path_parts::<3>(path)? {
            ["sessions", id, MASTER] if params.sid.is_none() && sidecar.is_none() => Some(Self {
                session_id: canonical_uuid(id)?,
                token: Zeroizing::new(token.to_owned()),
                delivery: Delivery::Hls {
                    cache_key: params.cache_key.map(str::to_owned),
                },
            }),
            ["stream", "direct", file] if params.cache_key.is_none() => {
                let file = canonical_uuid(file)?;
                let sid = params.sid?;
                let subtitle = match sidecar {
                    Some(raw) => {
                        let (path, query) = split_target(raw)?;
                        let ["stream", "subtitle", id, track] = path_parts::<4>(path)? else {
                            return None;
                        };
                        let side_params = StreamQuery::new(query)?;
                        if canonical_uuid(id)? != file
                            || side_params.sid != Some(sid)
                            || side_params.token != Some(token)
                            || side_params.cache_key.is_some()
                        {
                            return None;
                        }
                        Some(canonical_uuid(track)?)
                    }
                    None => None,
                };
                Some(Self {
                    session_id: canonical_uuid(sid)?,
                    token: Zeroizing::new(token.to_owned()),
                    delivery: Delivery::Direct { file, subtitle },
                })
            }
            _ => None,
        }
    }

    fn entry(&self) -> &'static str {
        match self.delivery {
            Delivery::Hls { .. } => MASTER,
            Delivery::Direct { .. } => DIRECT_FILE,
        }
    }

    fn has_sidecar(&self) -> bool {
        matches!(
            self.delivery,
            Delivery::Direct {
                subtitle: Some(_),
                ..
            }
        )
    }

    fn upstream(&self, name: &str, artifacts: &HashSet<String>) -> Option<Zeroizing<String>> {
        let sid = self.session_id;
        let token = self.token.as_str();
        let target = match &self.delivery {
            Delivery::Hls { cache_key } if name == MASTER || artifacts.contains(name) => {
                let mut target = format!("/sessions/{sid}/{name}?session={token}");
                if let Some(cache_key) = cache_key {
                    target.push_str("&ts=");
                    target.push_str(cache_key);
                }
                target
            }
            Delivery::Direct { file, .. } if name == DIRECT_FILE => {
                format!("/stream/direct/{file}?sid={sid}&session={token}")
            }
            Delivery::Direct {
                file,
                subtitle: Some(subtitle),
            } if name == SIDECAR => {
                format!("/stream/subtitle/{file}/{subtitle}?sid={sid}&session={token}")
            }
            _ => return None,
        };
        Some(Zeroizing::new(target))
    }

    fn manifest_asset<'a>(&self, uri: &'a str) -> Option<&'a str> {
        let (path, query) = split_target(uri)?;
        let name = if path.starts_with('/') {
            let ["sessions", id, name] = path_parts::<3>(path)? else {
                return None;
            };
            if canonical_uuid(id)? != self.session_id {
                return None;
            }
            name
        } else {
            path
        };
        let params = StreamQuery::new(query)?;
        if params.sid.is_some()
            || params
                .token
                .is_some_and(|token| token != self.token.as_str())
            || !is_artifact(name)
        {
            return None;
        }
        Some(name)
    }
}

fn split_target(raw: &str) -> Option<(&str, &str)> {
    if raw.is_empty()
        || raw.len() > 2048
        || raw
            .bytes()
            .any(|byte| !byte.is_ascii_graphic() || b"%#\\:\"".contains(&byte))
    {
        return None;
    }
    Some(raw.split_once('?').unwrap_or((raw, "")))
}

fn path_parts<const N: usize>(path: &str) -> Option<[&str; N]> {
    let mut parts = path.strip_prefix('/')?.split('/');
    let mut result = [""; N];
    for part in &mut result {
        *part = parts.next().filter(|part| !part.is_empty())?;
    }
    parts.next().is_none().then_some(result)
}

fn canonical_uuid(value: &str) -> Option<Uuid> {
    let uuid = Uuid::parse_str(value).ok()?;
    (!uuid.is_nil() && uuid.hyphenated().encode_lower(&mut Uuid::encode_buffer()) == value)
        .then_some(uuid)
}

#[derive(Default)]
struct StreamQuery<'a> {
    token: Option<&'a str>,
    sid: Option<&'a str>,
    cache_key: Option<&'a str>,
}

impl<'a> StreamQuery<'a> {
    fn new(query: &'a str) -> Option<Self> {
        let mut result = Self::default();
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (name, value) = pair.split_once('=')?;
            let slot = match name {
                "session" if canonical_uuid(value).is_some() => &mut result.token,
                "sid" if canonical_uuid(value).is_some() => &mut result.sid,
                "ts" if cache_key(value) => &mut result.cache_key,
                _ => return None,
            };
            if slot.replace(value).is_some() {
                return None;
            }
        }
        Some(result)
    }
}

fn cache_key(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

fn digits(value: &str, widths: std::ops::RangeInclusive<usize>) -> bool {
    widths.contains(&value.len()) && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn is_artifact(name: &str) -> bool {
    if matches!(
        name,
        MASTER | "media.m3u8" | "init.mp4" | "stream_0_init.mp4"
    ) {
        return true;
    }
    let Some((stem, extension)) = name.rsplit_once('.') else {
        return false;
    };
    let mut parts = stem.split('_');
    match (
        extension,
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) {
        ("m3u8", Some("stream" | "sub"), Some(rung), None, None)
        | ("mp4", Some("init"), Some(rung), None, None) => digits(rung, 1..=4),
        ("vtt", Some("sub"), Some(rung), Some(sequence), None)
        | ("m4s" | "ts", Some("seg"), Some(rung), Some(sequence), None) => {
            digits(rung, 1..=4) && digits(sequence, 5..=5)
        }
        ("m4s" | "ts", Some("segment"), Some(sequence), None, None) => digits(sequence, 5..=5),
        _ => false,
    }
}

fn rewrite_manifest(
    source: &[u8],
    scope: &PlaybackScope,
    local_prefix: &str,
) -> Option<(String, HashSet<String>)> {
    let mut source = std::str::from_utf8(source).ok()?.lines();
    if source.next()? != "#EXTM3U" {
        return None;
    }
    let mut output = "#EXTM3U\n".to_owned();
    let mut assets = HashSet::new();
    let mut rewrite = |uri: &str| {
        let name = scope.manifest_asset(uri)?;
        assets.insert(name.to_owned());
        Some(format!("{local_prefix}{name}"))
    };
    for line in source.map(str::trim) {
        let tag = line.split_once(':').map_or(line, |(tag, _)| tag);
        if line.is_empty() {
            continue;
        }
        if matches!(tag, "#EXT-X-MAP" | "#EXT-X-MEDIA") {
            let attrs = line.split_once(':')?.1;
            let attrs = rewrite_uri_attribute(attrs, tag == "#EXT-X-MAP", &mut rewrite)?;
            output.push_str(tag);
            output.push(':');
            output.push_str(&attrs);
        } else if matches!(
            tag,
            "#EXTINF"
                | "#EXT-X-ALLOW-CACHE"
                | "#EXT-X-BYTERANGE"
                | "#EXT-X-DISCONTINUITY"
                | "#EXT-X-DISCONTINUITY-SEQUENCE"
                | "#EXT-X-ENDLIST"
                | "#EXT-X-GAP"
                | "#EXT-X-I-FRAMES-ONLY"
                | "#EXT-X-INDEPENDENT-SEGMENTS"
                | "#EXT-X-MEDIA-SEQUENCE"
                | "#EXT-X-PLAYLIST-TYPE"
                | "#EXT-X-PROGRAM-DATE-TIME"
                | "#EXT-X-START"
                | "#EXT-X-STREAM-INF"
                | "#EXT-X-TARGETDURATION"
                | "#EXT-X-VERSION"
        ) {
            output.push_str(line);
        } else if line.starts_with("#EXT") {
            return None;
        } else if line.starts_with('#') {
            continue;
        } else {
            output.push_str(&rewrite(line)?);
        }
        output.push('\n');
        if output.len() > MAX_REWRITTEN_MANIFEST {
            return None;
        }
    }
    Some((output, assets))
}

/// Split only at commas outside quoted attributes. FFmpeg puts the rendition
/// name and CODECS in quoted strings, and the URI attribute itself is quoted.
fn rewrite_uri_attribute(
    attrs: &str,
    required: bool,
    mut rewrite: impl FnMut(&str) -> Option<String>,
) -> Option<String> {
    let mut pieces = Vec::new();
    let mut quoted = false;
    let mut start = 0;
    for (position, ch) in attrs.char_indices() {
        match ch {
            '"' => quoted = !quoted,
            ',' if !quoted => {
                pieces.push(&attrs[start..position]);
                start = position + 1;
            }
            _ => {}
        }
    }
    if quoted {
        return None;
    }
    pieces.push(&attrs[start..]);

    let mut output = Vec::with_capacity(pieces.len());
    let mut found = false;
    for piece in pieces {
        let (key, value) = piece.trim().split_once('=')?;
        if key.trim().eq_ignore_ascii_case("URI") {
            if found {
                return None;
            }
            found = true;
            let uri = value.trim().strip_prefix('"')?.strip_suffix('"')?;
            output.push(format!("URI=\"{}\"", rewrite(uri)?));
        } else {
            output.push(piece.to_owned());
        }
    }
    (!required || found).then(|| output.join(","))
}

async fn serve(State(state): State<Arc<BridgeState>>, request: Request) -> Response {
    let result = serve_media(&state, request).await;
    let mut response = result.unwrap_or_else(|status| status.into_response());
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

struct LocalRequest<'a> {
    name: &'a str,
    range: Option<&'a HeaderValue>,
    head: bool,
}

impl BridgeState {
    fn local_request<'a>(
        &self,
        request: &'a axum::http::request::Parts,
    ) -> Result<LocalRequest<'a>, StatusCode> {
        local_request(
            &self.local,
            &self.address,
            &request.method,
            &request.uri,
            &request.headers,
        )
    }
}

fn local_request<'a>(
    local: &LocalCapability,
    host: &str,
    method: &Method,
    uri: &'a Uri,
    headers: &'a HeaderMap,
) -> Result<LocalRequest<'a>, StatusCode> {
    if !matches!(*method, Method::HEAD | Method::GET) {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    let name = local
        .target(uri, headers, host)
        .ok_or(StatusCode::NOT_FOUND)?;
    let mut ranges = headers.get_all(header::RANGE).iter();
    let range = ranges.next();
    if ranges.next().is_some() {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(LocalRequest {
        name,
        // A rewritten manifest has a different byte layout.
        range: range.filter(|_| !name.ends_with(".m3u8")),
        head: *method == Method::HEAD,
    })
}

async fn serve_media(state: &BridgeState, request: Request) -> Result<Response, StatusCode> {
    let (request, _) = request.into_parts();
    let LocalRequest { name, range, head } = state.local_request(&request)?;
    let target = {
        let artifacts = state.artifacts.read().await;
        state
            .scope
            .upstream(name, &*artifacts)
            .ok_or(StatusCode::NOT_FOUND)?
    };
    let manifest = name.ends_with(".m3u8");
    let permit = tokio::time::timeout(Duration::from_secs(5), state.active.clone().acquire_owned())
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let MediaResponse {
        status,
        headers: upstream_headers,
        body,
    } = state.fetch(&target, request.method.clone(), range).await?;
    if status.is_redirection() {
        collect(body, MAX_MANIFEST).await?;
        return Err(StatusCode::BAD_GATEWAY);
    }
    let mut headers = upstream_headers;
    let length = headers
        .get(header::CONTENT_LENGTH)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or(StatusCode::BAD_GATEWAY)
        })
        .transpose()?;
    if head || length == Some(0) || status == StatusCode::NO_CONTENT {
        collect(body, 0).await?;
        if manifest && !head && status.is_success() {
            return Err(StatusCode::BAD_GATEWAY);
        }
        if manifest {
            headers.remove(header::CONTENT_LENGTH);
        }
        return Ok((status, headers, Body::empty()).into_response());
    }
    if !status.is_success() {
        collect(body, MAX_MANIFEST).await?;
        headers.remove(header::CONTENT_LENGTH);
        headers.remove(header::CONTENT_TYPE);
        return Ok((status, headers, Body::empty()).into_response());
    }
    if manifest {
        if status != StatusCode::OK {
            return Err(StatusCode::BAD_GATEWAY);
        }
        let raw = collect(body, MAX_MANIFEST).await?;
        let (text, assets) = rewrite_manifest(&raw, &state.scope, &state.local.prefix)
            .ok_or(StatusCode::BAD_GATEWAY)?;
        let mut known = state.artifacts.write().await;
        if known.len() + assets.difference(&known).count() > MAX_ARTIFACTS {
            return Err(StatusCode::BAD_GATEWAY);
        }
        known.extend(assets);
        headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(MANIFEST_MIME),
        );
        return Ok((status, headers, text).into_response());
    }
    Ok((status, headers, streamed_body(body, length, permit)).into_response())
}

impl BridgeState {
    async fn fetch(
        &self,
        target: &str,
        method: Method,
        range: Option<&HeaderValue>,
    ) -> Result<MediaResponse, StatusCode> {
        let viewer = match &self.upstream {
            Upstream::Paired(viewer) => viewer,
            #[cfg(all(test, unix))]
            Upstream::Fixture(fixture) => return fixture(target, method, range),
        };
        let mut request =
            ViewerRequest::new(method, target).map_err(|_| StatusCode::BAD_REQUEST)?;
        if let Some(range) = range {
            request = request
                .with_header(header::RANGE, range.clone())
                .map_err(|_| StatusCode::BAD_REQUEST)?;
        }
        let (admission, request) = {
            let _serial = self.admissions.lock().await;
            let bearer = self.bearer.read().await.clone();
            let request = request
                .with_bearer(&bearer)
                .map_err(|_| StatusCode::UNAUTHORIZED)?;
            let check = viewer.path_check().await.map_err(upstream_error)?;
            let admission = viewer
                .admit(check, &bearer, None)
                .await
                .map_err(upstream_error)?;
            (admission, request)
        };
        let response = viewer
            .paid(admission, request)
            .await
            .map_err(upstream_error)?;
        Ok(MediaResponse {
            status: response.status,
            headers: media_headers(&response.headers),
            body: response.body(),
        })
    }
}

fn media_headers(source: &HeaderMap) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::RETRY_AFTER,
    ] {
        if let Some(value) = source.get(&name) {
            headers.insert(name, value.clone());
        }
    }
    headers
}

async fn collect(mut body: RelayBody, limit: usize) -> Result<Zeroizing<Vec<u8>>, StatusCode> {
    let mut data = Zeroizing::new(Vec::new());
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(upstream_error)?;
        if chunk.len() > limit.saturating_sub(data.len()) {
            return Err(StatusCode::BAD_GATEWAY);
        }
        data.extend_from_slice(&chunk);
    }
    Ok(data)
}

fn upstream_error(error: ViewerError) -> StatusCode {
    match error {
        ViewerError::Hosted { status, .. } | ViewerError::Home(status)
            if matches!(
                status,
                StatusCode::UNAUTHORIZED
                    | StatusCode::FORBIDDEN
                    | StatusCode::PAYMENT_REQUIRED
                    | StatusCode::TOO_MANY_REQUESTS
                    | StatusCode::SERVICE_UNAVAILABLE
            ) =>
        {
            status
        }
        _ => StatusCode::BAD_GATEWAY,
    }
}

fn streamed_body(body: RelayBody, length: Option<u64>, permit: OwnedSemaphorePermit) -> Body {
    Body::from_stream(stream::unfold(
        Some((body, length, permit)),
        |state| async move {
            let (mut body, remaining, permit) = state?;
            let data = match body.next().await {
                Some(Ok(data)) => data,
                None if remaining.is_none() => return None,
                _ => return Some((Err(interrupted()), None)),
            };
            let Some(remaining) = remaining else {
                return Some((Ok(data), Some((body, None, permit))));
            };
            match remaining.checked_sub(data.len() as u64) {
                Some(0) => {
                    // An HTTP client can stop after Content-Length bytes. Hold
                    // the final chunk until the relay's end marker authenticates.
                    if body.next().await.is_none() {
                        Some((Ok(data), None))
                    } else {
                        Some((Err(interrupted()), None))
                    }
                }
                Some(remaining) => Some((Ok(data), Some((body, Some(remaining), permit)))),
                None => Some((Err(interrupted()), None)),
            }
        },
    ))
}

fn interrupted() -> io::Error {
    io::Error::other("authenticated media stream interrupted")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Bytes, to_bytes};

    const SESSION: &str = "11111111-1111-4111-8111-111111111111";
    const TOKEN: &str = "22222222-2222-4222-8222-222222222222";
    const FILE: &str = "33333333-3333-4333-8333-333333333333";
    const SUBTITLE: &str = "44444444-4444-4444-8444-444444444444";
    const FOREIGN: &str = "55555555-5555-4555-8555-555555555555";

    #[test]
    fn local_requests_require_the_capability_host_and_media_method() {
        let local = LocalCapability::new().unwrap();
        let other = LocalCapability::new().unwrap();
        let host = "127.0.0.1:48153";
        let target: Uri = format!("{}{DIRECT_FILE}", local.prefix.as_str())
            .parse()
            .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, host.parse().unwrap());
        headers.insert(header::RANGE, HeaderValue::from_static("bytes=100-499"));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer ignored"),
        );

        let get = local_request(&local, host, &Method::GET, &target, &headers).unwrap();
        assert_eq!(
            (get.name, get.range.unwrap(), get.head),
            (DIRECT_FILE, &headers[header::RANGE], false)
        );
        let head = local_request(&local, host, &Method::HEAD, &target, &headers).unwrap();
        assert!(head.head);
        assert!(local_request(&other, host, &Method::GET, &target, &headers).is_err());
        assert!(local_request(&local, host, &Method::POST, &target, &headers).is_err());
        assert!(local_request(&local, "localhost:48153", &Method::GET, &target, &headers).is_err());
        for raw in [
            format!("http://{host}{target}"),
            format!("{target}?session={TOKEN}"),
            format!("{}nested/{DIRECT_FILE}", local.prefix.as_str()),
        ] {
            let uri = raw.parse().unwrap();
            assert!(local_request(&local, host, &Method::GET, &uri, &headers).is_err());
        }

        let master: Uri = format!("{}{MASTER}", local.prefix.as_str())
            .parse()
            .unwrap();
        assert!(
            local_request(&local, host, &Method::GET, &master, &headers)
                .unwrap()
                .range
                .is_none()
        );
        headers.append(header::RANGE, HeaderValue::from_static("bytes=20-30"));
        assert!(local_request(&local, host, &Method::GET, &target, &headers).is_err());
        headers.remove(header::RANGE);
        headers.insert(
            header::ORIGIN,
            HeaderValue::from_static("http://remote.invalid"),
        );
        assert!(local_request(&local, host, &Method::GET, &target, &headers).is_err());
    }

    #[test]
    fn direct_playback_pins_the_file_track_and_exact_negotiated_session() {
        let url = format!("/stream/direct/{FILE}?sid={SESSION}&session={TOKEN}");
        let subtitle = format!("/stream/subtitle/{FILE}/{SUBTITLE}?sid={SESSION}&session={TOKEN}");
        let scope = PlaybackScope::new(&url, Some(&subtitle)).unwrap();
        assert_eq!(
            scope
                .upstream(DIRECT_FILE, &HashSet::new())
                .unwrap()
                .as_str(),
            url
        );
        assert_eq!(
            scope.upstream(SIDECAR, &HashSet::new()).unwrap().as_str(),
            subtitle
        );
        assert!(scope.upstream(MASTER, &HashSet::new()).is_none());
        assert!(PlaybackScope::new(&url, Some(&subtitle.replace(SESSION, FOREIGN))).is_none());
        assert!(PlaybackScope::new(&url, Some(&subtitle.replace(FILE, FOREIGN))).is_none());
        assert!(PlaybackScope::new(&url, Some(&subtitle.replace(TOKEN, FOREIGN))).is_none());
        assert!(PlaybackScope::new(&format!("https://home.invalid{url}"), None).is_none());
        assert!(PlaybackScope::new(&format!("{url}&session={FOREIGN}"), None).is_none());
        assert!(PlaybackScope::new(&format!("{url}&path=/etc/passwd"), None).is_none());
    }

    #[test]
    fn hls_rewrites_relative_and_same_session_absolute_paths_and_gates_assets() {
        let url = format!("/sessions/{SESSION}/{MASTER}?session={TOKEN}&ts=seek1");
        let scope = PlaybackScope::new(&url, None).unwrap();
        let prefix = "/relay-media/local-secret/";
        let manifest = format!(
            "#EXTM3U\n#EXT-X-MEDIA:TYPE=SUBTITLES,NAME=\"Names, with comma\",URI=\"sub_0.m3u8?session={TOKEN}\"\n             #EXT-X-STREAM-INF:BANDWIDTH=1200000,CODECS=\"avc1.640028,mp4a.40.2\"\n             /sessions/{SESSION}/stream_0.m3u8?session={TOKEN}&ts=seek1\n             #EXT-X-MAP:URI=\"init_0.mp4?session={TOKEN}\"\n             #EXTINF:4.0,\nseg_0_00000.m4s?session={TOKEN}\n#EXT-X-ENDLIST\n"
        );
        let (rewritten, assets) = rewrite_manifest(manifest.as_bytes(), &scope, prefix).unwrap();
        assert_eq!(assets.len(), 4);
        for name in [
            "sub_0.m3u8",
            "stream_0.m3u8",
            "init_0.mp4",
            "seg_0_00000.m4s",
        ] {
            assert!(rewritten.contains(&format!("{prefix}{name}")));
        }
        assert!(rewritten.contains("NAME=\"Names, with comma\""));
        assert!(!rewritten.contains(TOKEN));
        assert!(!rewritten.contains(SESSION));
        assert!(scope.upstream("init_0.mp4", &HashSet::new()).is_none());
        assert!(scope.upstream("seg_1_00000.m4s", &assets).is_none());
        assert!(
            scope
                .upstream("init_0.mp4", &assets)
                .unwrap()
                .ends_with("&ts=seek1")
        );

        for uri in [
            "//elsewhere.invalid/stream_0.m3u8".to_owned(),
            "https://example.invalid/stream_0.m3u8".to_owned(),
            "file:/tmp/stream_0.m3u8".to_owned(),
            "folder/stream_0.m3u8".to_owned(),
            "%2e%2e/stream_0.m3u8".to_owned(),
            format!("/sessions/{FOREIGN}/stream_0.m3u8?session={TOKEN}"),
            format!("stream_0.m3u8?session={FOREIGN}"),
            format!("stream_0.m3u8?session={TOKEN}&session={FOREIGN}"),
            "download.mp4".to_owned(),
        ] {
            let manifest = format!("#EXTM3U\n{uri}\n");
            assert!(rewrite_manifest(manifest.as_bytes(), &scope, prefix).is_none());
            let manifest = format!("#EXTM3U\n#EXT-X-MAP:URI=\"{uri}\"\n");
            assert!(rewrite_manifest(manifest.as_bytes(), &scope, prefix).is_none());
        }
        assert!(
            rewrite_manifest(
                b"#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"file:/private/key\"\n",
                &scope,
                prefix,
            )
            .is_none()
        );
    }

    #[tokio::test]
    async fn length_framed_forwarding_withholds_the_last_chunk_until_authenticated_end() {
        let stream = |torn| -> RelayBody {
            let mut items = vec![
                Ok(Bytes::from_static(b"hello")),
                Ok(Bytes::from_static(b"world")),
            ];
            if torn {
                items.push(Err(ViewerError::Truncated));
            }
            Box::pin(stream::iter(items))
        };
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = semaphore.clone().try_acquire_owned().unwrap();
        let mut body = streamed_body(stream(true), Some(10), permit).into_data_stream();
        assert_eq!(body.next().await.unwrap().unwrap(), "hello");
        assert!(body.next().await.unwrap().is_err());
        assert!(body.next().await.is_none());

        let permit = semaphore.clone().try_acquire_owned().unwrap();
        let body = streamed_body(stream(false), Some(10), permit);
        assert_eq!(to_bytes(body, 1024).await.unwrap(), "helloworld");

        let permit = semaphore.try_acquire_owned().unwrap();
        let body = streamed_body(stream(false), Some(11), permit);
        assert!(to_bytes(body, 1024).await.is_err());
    }
}

#[cfg(all(test, unix))]
mod libmpv_fixture;
