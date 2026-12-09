//! OpenSubtitles.com REST transport. Download authorization and storage belong to the caller.
use std::{
    borrow::Cow,
    collections::HashSet,
    net::{IpAddr, Ipv4Addr},
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use reqwest::{
    Client, Method, RequestBuilder, Response, StatusCode, Url,
    dns::{Addrs, Name, Resolve, Resolving},
    header::{self, HeaderValue},
    redirect::Policy,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::Mutex;

const API_HOST: &str = "api.opensubtitles.com";
const VIP_HOST: &str = "vip-api.opensubtitles.com";
const FILE_HOSTS: &[&str] = &[
    "www.opensubtitles.com",
    "opensubtitles.com",
    "dl.opensubtitles.com",
];
const MAX_SEARCH_BYTES: usize = 2 * 1024 * 1024;
const MAX_SUBTITLE_BYTES: usize = 2 * 1024 * 1024;
const MAX_METADATA_BYTES: usize = 32 * 1024;
const MAX_RESULTS: usize = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ProviderError {
    #[error("invalid OpenSubtitles configuration")]
    InvalidConfiguration,
    #[error("invalid subtitle search criteria")]
    InvalidSearch,
    #[error("OpenSubtitles refused the configured application or user credentials")]
    Unauthorized,
    #[error("OpenSubtitles rate limit reached")]
    RateLimited { retry_after_seconds: Option<u64> },
    #[error("OpenSubtitles download allowance exhausted")]
    QuotaExceeded,
    #[error("subtitle file is unavailable")]
    NotFound,
    #[error("OpenSubtitles is unavailable")]
    Unavailable,
    #[error("unexpected OpenSubtitles response")]
    InvalidResponse,
    #[error("file is not a supported UTF-8 subtitle")]
    UnsupportedSubtitle,
}

pub struct Provider {
    client: Client,
    api_key: HeaderValue,
    credentials: Option<Credentials>,
    login: Mutex<LoginState>,
}

struct Credentials {
    username: String,
    password: String,
}

#[derive(Default)]
enum LoginState {
    #[default]
    Empty,
    Rejected,
    Ready(Login),
}

#[derive(Clone)]
struct Login {
    host: &'static str,
    authorization: HeaderValue,
    expires: Instant,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct SearchRequest {
    pub imdb_id: Option<String>,
    pub tmdb_id: Option<i64>,
    pub parent_imdb_id: Option<String>,
    pub parent_tmdb_id: Option<i64>,
    pub season: Option<i64>,
    pub episode: Option<i64>,
    pub query: Option<String>,
    #[serde(default)]
    pub languages: Vec<String>,
    pub moviehash: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct MatchEvidence {
    pub moviehash_match: bool,
    pub title_id_match: bool,
    pub parent_id_match: bool,
    pub episode_match: bool,
    pub query_only: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SearchResult {
    pub file_id: i64,
    pub file_name: String,
    pub language: String,
    pub hearing_impaired: bool,
    pub foreign_parts_only: bool,
    pub evidence: MatchEvidence,
    pub download_count: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SubtitleFormat {
    Srt,
    Vtt,
    Ass,
    Ssa,
}

impl SubtitleFormat {
    pub fn extension(self) -> &'static str {
        match self {
            Self::Srt => "srt",
            Self::Vtt => "vtt",
            Self::Ass => "ass",
            Self::Ssa => "ssa",
        }
    }
}

#[derive(Debug)]
pub struct DownloadedSubtitle {
    pub bytes: Vec<u8>,
    pub format: SubtitleFormat,
    pub remaining: Option<u64>,
}

impl Provider {
    pub fn new(
        api_key: String,
        user_agent: String,
        username: Option<String>,
        password: Option<String>,
    ) -> Result<Self, ProviderError> {
        let invalid = || ProviderError::InvalidConfiguration;
        let mut api_key = header_value(api_key.trim(), 512).ok_or_else(invalid)?;
        api_key.set_sensitive(true);
        let user_agent = header_value(user_agent.trim(), 200).ok_or_else(invalid)?;
        let credentials = match (username, password) {
            (None, None) => None,
            (Some(username), Some(password))
                if !username.trim().is_empty()
                    && !password.is_empty()
                    && username.len() <= 254
                    && password.len() <= 1024 =>
            {
                Some(Credentials {
                    username: username.trim().to_owned(),
                    password,
                })
            }
            _ => return Err(invalid()),
        };
        let client = Client::builder()
            .user_agent(user_agent)
            .https_only(true)
            .no_proxy()
            .dns_resolver(Arc::new(PublicDns))
            .redirect(Policy::custom(|attempt| {
                if attempt.previous().len() <= 2
                    && attempt.previous().first().is_some_and(|source| {
                        source.path() == "/api/v1/subtitles"
                            && api_search_redirect_allowed(source, attempt.url())
                    })
                {
                    attempt.follow()
                } else {
                    attempt.stop()
                }
            }))
            .connect_timeout(Duration::from_secs(4))
            .timeout(Duration::from_secs(12))
            .build()
            .map_err(|_| invalid())?;
        Ok(Self {
            client,
            api_key,
            credentials,
            login: Mutex::default(),
        })
    }

    pub async fn search(
        &self,
        criteria: &SearchRequest,
    ) -> Result<Vec<SearchResult>, ProviderError> {
        let normalized = criteria.normalized()?;
        let login = self.login().await?;
        let primary = SearchParams::new(&normalized, SearchKey::Primary);
        let mut ranked = rank(
            self.search_once(login.as_ref(), &primary).await?,
            &normalized,
            primary.query.is_some(),
        );
        if ranked.is_empty() && normalized.has_title_id() && normalized.has_parent_id() {
            let parent = SearchParams::new(&normalized, SearchKey::Parent);
            ranked = rank(
                self.search_once(login.as_ref(), &parent).await?,
                &normalized,
                false,
            );
        }
        if ranked.is_empty() && primary.query.is_none() && normalized.query.is_some() {
            let fallback = SearchParams::new(&normalized, SearchKey::Query);
            ranked = rank(
                self.search_once(login.as_ref(), &fallback).await?,
                &normalized,
                true,
            );
        }
        Ok(ranked)
    }

    async fn search_once(
        &self,
        login: Option<&Login>,
        params: &SearchParams<'_>,
    ) -> Result<SearchResponse, ProviderError> {
        response_json(
            send(
                self.api_request(Method::GET, "subtitles", login)
                    .query(params),
            )
            .await?,
            MAX_SEARCH_BYTES,
            false,
        )
        .await
    }

    /// The caller must authorize and bind this ID to a recent result before calling.
    pub async fn download(&self, file_id: i64) -> Result<DownloadedSubtitle, ProviderError> {
        if file_id <= 0 {
            return Err(ProviderError::NotFound);
        }
        let login = self.login().await?;
        let link = self.request_download(login.as_ref(), file_id).await?;
        let url = Url::parse(&link.link).map_err(|_| ProviderError::InvalidResponse)?;
        let bytes = self.fetch_file(url).await?;
        let format = validate_subtitle(&link.file_name, &bytes)?;
        Ok(DownloadedSubtitle {
            bytes,
            format,
            remaining: link.remaining,
        })
    }

    async fn request_download(
        &self,
        login: Option<&Login>,
        file_id: i64,
    ) -> Result<DownloadLink, ProviderError> {
        let response = send(
            self.api_request(Method::POST, "download", login)
                .json(&DownloadRequest { file_id }),
        )
        .await?;
        if response.status() == StatusCode::UNAUTHORIZED
            && let Some(used) = login
        {
            let mut cached = self.login.lock().await;
            if let LoginState::Ready(current) = &*cached
                && current.authorization == used.authorization
            {
                *cached = LoginState::Empty;
            }
        }
        response_json(response, MAX_METADATA_BYTES, true).await
    }

    async fn fetch_file(&self, mut url: Url) -> Result<Vec<u8>, ProviderError> {
        const MAX_REDIRECTS: usize = 3;
        for hop in 0..=MAX_REDIRECTS {
            if !file_url_allowed(&url) {
                return Err(ProviderError::InvalidResponse);
            }
            let response = send(self.client.get(url.clone())).await?;
            if matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
                if hop == MAX_REDIRECTS {
                    break;
                }
                let target = response
                    .headers()
                    .get(header::LOCATION)
                    .and_then(|value| value.to_str().ok())
                    .ok_or(ProviderError::InvalidResponse)?;
                url = url
                    .join(target)
                    .map_err(|_| ProviderError::InvalidResponse)?;
                continue;
            }
            if !response.status().is_success() {
                return Err(status_error(&response));
            }
            return bounded_body(
                response,
                MAX_SUBTITLE_BYTES,
                ProviderError::UnsupportedSubtitle,
            )
            .await;
        }
        Err(ProviderError::InvalidResponse)
    }

    async fn login(&self) -> Result<Option<Login>, ProviderError> {
        let Some(credentials) = &self.credentials else {
            return Ok(None);
        };
        let mut state = self.login.lock().await;
        match &*state {
            LoginState::Rejected => return Err(ProviderError::Unauthorized),
            LoginState::Ready(login) if login.expires > Instant::now() => {
                return Ok(Some(login.clone()));
            }
            _ => {}
        }
        let response = send(
            self.api_request(Method::POST, "login", None)
                .json(&LoginRequest {
                    username: &credentials.username,
                    password: &credentials.password,
                }),
        )
        .await?;
        if response.status() == StatusCode::UNAUTHORIZED {
            *state = LoginState::Rejected;
        }
        let wire: LoginResponse = response_json(response, MAX_METADATA_BYTES, false).await?;
        let host = match wire.base_url.as_str() {
            API_HOST => API_HOST,
            VIP_HOST => VIP_HOST,
            _ => return Err(ProviderError::InvalidResponse),
        };
        if wire.token.is_empty()
            || !wire
                .token
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err(ProviderError::InvalidResponse);
        }
        let mut authorization = header_value(&format!("Bearer {}", wire.token), 4096)
            .ok_or(ProviderError::InvalidResponse)?;
        authorization.set_sensitive(true);
        let login = Login {
            host,
            authorization,
            // Bound token cache lifetime even when the provider keeps the token valid longer.
            expires: Instant::now() + Duration::from_secs(12 * 3600),
        };
        *state = LoginState::Ready(login.clone());
        Ok(Some(login))
    }

    fn api_request(&self, method: Method, path: &str, login: Option<&Login>) -> RequestBuilder {
        let host = login.map_or(API_HOST, |login| login.host);
        let request = self
            .client
            .request(method, format!("https://{host}/api/v1/{path}"))
            .header("Api-Key", self.api_key.clone())
            .header(header::ACCEPT, "application/json");
        if let Some(login) = login {
            request.header(header::AUTHORIZATION, login.authorization.clone())
        } else {
            request
        }
    }
}

fn header_value(value: &str, max: usize) -> Option<HeaderValue> {
    if value.is_empty() || value.len() > max {
        return None;
    }
    HeaderValue::from_str(value).ok()
}

#[derive(Serialize)]
struct LoginRequest<'a> {
    username: &'a str,
    password: &'a str,
}

#[derive(Deserialize)]
struct LoginResponse {
    base_url: String,
    token: String,
}

#[derive(Serialize)]
struct DownloadRequest {
    file_id: i64,
}

#[derive(Deserialize)]
struct DownloadLink {
    link: String,
    file_name: String,
    remaining: Option<u64>,
}

async fn send(request: RequestBuilder) -> Result<Response, ProviderError> {
    request.send().await.map_err(|_| ProviderError::Unavailable)
}

async fn bounded_body(
    mut response: Response,
    limit: usize,
    too_large: ProviderError,
) -> Result<Vec<u8>, ProviderError> {
    if response
        .content_length()
        .is_some_and(|len| len > limit as u64)
    {
        return Err(too_large);
    }
    let mut data = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| ProviderError::Unavailable)?
    {
        if chunk.len() > limit - data.len() {
            return Err(too_large);
        }
        data.extend_from_slice(&chunk);
    }
    Ok(data)
}

async fn response_json<T: DeserializeOwned>(
    response: Response,
    limit: usize,
    download: bool,
) -> Result<T, ProviderError> {
    if !response.status().is_success() {
        let failure = status_error(&response);
        if download && matches!(response.status().as_u16(), 400 | 403 | 406 | 429) {
            #[derive(Deserialize)]
            struct ErrorBody {
                message: Option<String>,
            }
            if let Ok(bytes) =
                bounded_body(response, MAX_METADATA_BYTES, ProviderError::InvalidResponse).await
                && let Ok(body) = serde_json::from_slice::<ErrorBody>(&bytes)
                && let Some(message) = body.message
            {
                let message = message.to_ascii_lowercase();
                if message.contains("quota")
                    || (message.contains("download") && message.contains("allowed"))
                    || message.contains("download limit")
                {
                    return Err(ProviderError::QuotaExceeded);
                }
            }
        }
        return Err(failure);
    }
    let bytes = bounded_body(response, limit, ProviderError::InvalidResponse).await?;
    serde_json::from_slice(&bytes).map_err(|_| ProviderError::InvalidResponse)
}

fn status_error(response: &Response) -> ProviderError {
    match response.status().as_u16() {
        401 | 403 => ProviderError::Unauthorized,
        404 | 410 => ProviderError::NotFound,
        429 => {
            let retry_after_seconds = response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| {
                    value.parse::<u64>().ok().or_else(|| {
                        httpdate::parse_http_date(value)
                            .ok()?
                            .duration_since(SystemTime::now())
                            .ok()
                            .map(|delay| delay.as_secs().saturating_add(1))
                    })
                });
            ProviderError::RateLimited {
                retry_after_seconds,
            }
        }
        500..=599 => ProviderError::Unavailable,
        _ => ProviderError::InvalidResponse,
    }
}

fn file_url_allowed(url: &Url) -> bool {
    valid_https_url(url)
        && url
            .host_str()
            .is_some_and(|host| FILE_HOSTS.contains(&host))
        && url.path().starts_with("/download/")
}

fn api_search_redirect_allowed(source: &Url, target: &Url) -> bool {
    valid_https_url(target)
        && target.host_str() == source.host_str()
        && target.path().trim_end_matches('/') == "/api/v1/subtitles"
}

fn valid_https_url(url: &Url) -> bool {
    url.scheme() == "https"
        && url.port().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && url.as_str().len() <= 8192
}

/// The fixed hosts still need their actual connection addresses checked, without a separate
/// preflight lookup that could race the DNS lookup performed by the HTTP client.
struct PublicDns;

impl Resolve for PublicDns {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let host = name.as_str();
            if host != API_HOST && host != VIP_HOST && !FILE_HOSTS.contains(&host) {
                return Err(std::io::Error::other("unexpected provider host").into());
            }
            let addrs: Vec<_> = tokio::net::lookup_host((host, 0))
                .await?
                .filter(|addr| public_address(addr.ip()))
                .collect();
            if addrs.is_empty() {
                return Err(std::io::Error::other("no public provider addresses").into());
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

fn public_address(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => public_ipv4(address),
        IpAddr::V6(address) => {
            let [first, second, ..] = address.segments();
            first & 0xe000 == 0x2000
                && !(first == 0x2001 && (second < 0x0200 || second == 0x0db8))
                && first != 0x2002
                && first != 0x3fff
        }
    }
}

fn public_ipv4(address: Ipv4Addr) -> bool {
    let special = matches!(
        address.octets(),
        [0 | 10 | 127 | 224..=255, ..]
            | [100, 64..=127, ..]
            | [169, 254, ..]
            | [172, 16..=31, ..]
            | [192, 0, 0 | 2, _]
            | [192, 88, 99, _]
            | [192, 168, ..]
            | [198, 18 | 19, ..]
            | [198, 51, 100, _]
            | [203, 0, 113, _]
    );
    !special
}

impl SearchRequest {
    fn normalized(&self) -> Result<Self, ProviderError> {
        let mut request = self.clone();
        request.imdb_id = imdb(self.imdb_id.as_deref())?;
        request.parent_imdb_id = imdb(self.parent_imdb_id.as_deref())?;
        if self.tmdb_id.is_some_and(|id| id <= 0)
            || self.parent_tmdb_id.is_some_and(|id| id <= 0)
            || self.season.is_some() != self.episode.is_some()
            || self
                .season
                .is_some_and(|number| !(0..=9999).contains(&number))
            || self
                .episode
                .is_some_and(|number| !(0..=9999).contains(&number))
            || (self.has_parent_id() && self.episode.is_none())
            || self.languages.len() > 10
        {
            return Err(ProviderError::InvalidSearch);
        }
        request.query = self
            .query
            .as_deref()
            .map(str::trim)
            .filter(|query| !query.is_empty())
            .map(str::to_owned);
        if request
            .query
            .as_ref()
            .is_some_and(|query| query.len() > 256 || query.chars().any(char::is_control))
        {
            return Err(ProviderError::InvalidSearch);
        }
        if let Some(hash) = &mut request.moviehash {
            if hash.len() != 16 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(ProviderError::InvalidSearch);
            }
            hash.make_ascii_lowercase();
        }
        for language in &mut request.languages {
            *language = language_code(language).ok_or(ProviderError::InvalidSearch)?;
        }
        request.languages.sort_unstable();
        request.languages.dedup();
        if !request.has_title_id()
            && !request.has_parent_id()
            && request.query.is_none()
            && request.moviehash.is_none()
        {
            return Err(ProviderError::InvalidSearch);
        }
        Ok(request)
    }

    fn has_title_id(&self) -> bool {
        self.imdb_id.is_some() || self.tmdb_id.is_some()
    }

    fn has_parent_id(&self) -> bool {
        self.parent_imdb_id.is_some() || self.parent_tmdb_id.is_some()
    }
}

fn imdb(value: Option<&str>) -> Result<Option<String>, ProviderError> {
    let Some(value) = value else { return Ok(None) };
    let value = value.trim().to_ascii_lowercase();
    let digits = value.strip_prefix("tt").unwrap_or(&value);
    let id = digits
        .parse::<u64>()
        .ok()
        .filter(|id| *id > 0 && digits.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or(ProviderError::InvalidSearch)?;
    Ok(Some(id.to_string()))
}

fn language_code(value: &str) -> Option<String> {
    let value = value.trim();
    if value.len() > 24 {
        return None;
    }
    let mut sections = value.split('-');
    let base = sections.next()?;
    if !(2..=3).contains(&base.len()) || !base.bytes().all(|byte| byte.is_ascii_alphabetic()) {
        return None;
    }
    if !sections.all(|part| {
        !part.is_empty() && part.len() <= 8 && part.bytes().all(|byte| byte.is_ascii_alphanumeric())
    }) {
        return None;
    }
    Some(value.to_ascii_lowercase())
}

// Keep the serialized order stable for the provider's shared search cache.
#[derive(Serialize)]
struct SearchParams<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    episode_number: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    imdb_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    languages: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    moviehash: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_imdb_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_tmdb_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    query: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    season_number: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tmdb_id: Option<i64>,
    #[serde(rename = "type")]
    media_type: &'static str,
}

enum SearchKey {
    Primary,
    Parent,
    Query,
}

impl<'a> SearchParams<'a> {
    fn new(request: &'a SearchRequest, key: SearchKey) -> Self {
        let direct = matches!(key, SearchKey::Primary) && request.has_title_id();
        let parent = !direct && !matches!(key, SearchKey::Query) && request.has_parent_id();
        Self {
            episode_number: request.episode.filter(|_| !direct),
            imdb_id: request.imdb_id.as_deref().filter(|_| direct),
            languages: (!request.languages.is_empty()).then(|| request.languages.join(",")),
            moviehash: request.moviehash.as_deref(),
            parent_imdb_id: request.parent_imdb_id.as_deref().filter(|_| parent),
            parent_tmdb_id: request.parent_tmdb_id.filter(|_| parent),
            query: request
                .query
                .as_ref()
                .filter(|_| !direct && !parent)
                .map(|query| query.to_lowercase()),
            season_number: request.season.filter(|_| !direct),
            tmdb_id: request.tmdb_id.filter(|_| direct),
            media_type: if request.episode.is_some() {
                "episode"
            } else {
                "movie"
            },
        }
    }
}

#[derive(Deserialize)]
struct SearchResponse {
    data: Vec<SearchRow>,
}

#[derive(Deserialize)]
struct SearchRow {
    attributes: SearchAttributes,
}

#[derive(Deserialize)]
struct SearchAttributes {
    language: Option<String>,
    #[serde(default)]
    download_count: u64,
    #[serde(default)]
    hearing_impaired: bool,
    #[serde(default)]
    foreign_parts_only: bool,
    #[serde(default)]
    moviehash_match: bool,
    feature_details: Option<FeatureDetails>,
    #[serde(default)]
    files: Vec<ProviderFile>,
}

#[derive(Default, Deserialize)]
struct FeatureDetails {
    #[serde(default, deserialize_with = "flex_number")]
    imdb_id: Option<i64>,
    #[serde(default, deserialize_with = "flex_number")]
    tmdb_id: Option<i64>,
    #[serde(default, deserialize_with = "flex_number")]
    parent_imdb_id: Option<i64>,
    #[serde(default, deserialize_with = "flex_number")]
    parent_tmdb_id: Option<i64>,
    #[serde(default, deserialize_with = "flex_number")]
    season_number: Option<i64>,
    #[serde(default, deserialize_with = "flex_number")]
    episode_number: Option<i64>,
    feature_type: Option<String>,
}

#[derive(Deserialize)]
struct ProviderFile {
    #[serde(default, deserialize_with = "flex_number")]
    file_id: Option<i64>,
    file_name: Option<String>,
    cd_number: Option<u32>,
}

fn flex_number<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<i64>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Number {
        Integer(i64),
        Text(String),
    }
    Ok(match Option::<Number>::deserialize(deserializer)? {
        Some(Number::Integer(number)) => Some(number),
        Some(Number::Text(text)) => text.trim().parse().ok(),
        None => None,
    })
}

fn quality(evidence: &MatchEvidence) -> (bool, bool, bool) {
    (
        evidence.moviehash_match,
        evidence.title_id_match || evidence.parent_id_match && evidence.episode_match,
        evidence.episode_match,
    )
}

fn rank(response: SearchResponse, request: &SearchRequest, queried: bool) -> Vec<SearchResult> {
    let mut results = Vec::new();
    for row in response.data {
        let attributes = row.attributes;
        let Some(language) = attributes.language.as_deref().and_then(language_code) else {
            continue;
        };
        if !request.languages.is_empty() && !request.languages.contains(&language) {
            continue;
        }
        let details = attributes.feature_details.unwrap_or_default();
        let Some(evidence) = match_evidence(request, &details, attributes.moviehash_match, queried)
        else {
            continue;
        };
        // A per-disc subtitle cannot be assumed to match the full media file.
        if attributes.files.len() != 1 {
            continue;
        }
        let Some(file) = attributes.files.into_iter().next() else {
            continue;
        };
        if file.cd_number.is_some_and(|number| number > 1) {
            continue;
        }
        let Some(file_id) = file.file_id.filter(|id| *id > 0) else {
            continue;
        };
        let Some(file_name) = file.file_name.filter(|name| valid_filename(name)) else {
            continue;
        };
        if file_format(&file_name).is_none() {
            continue;
        }
        results.push(SearchResult {
            file_id,
            file_name,
            language,
            evidence,
            hearing_impaired: attributes.hearing_impaired,
            foreign_parts_only: attributes.foreign_parts_only,
            download_count: attributes.download_count,
        });
    }
    results.sort_by(|left, right| {
        quality(&right.evidence)
            .cmp(&quality(&left.evidence))
            .then_with(|| right.download_count.cmp(&left.download_count))
            .then_with(|| left.file_id.cmp(&right.file_id))
    });
    let mut seen = HashSet::new();
    results.retain(|result| seen.insert(result.file_id));
    results.truncate(MAX_RESULTS);
    results
}

fn match_evidence(
    request: &SearchRequest,
    feature: &FeatureDetails,
    hash_match: bool,
    queried: bool,
) -> Option<MatchEvidence> {
    let moviehash_match = request.moviehash.is_some() && hash_match;
    let identification = [
        (
            request.imdb_id.as_deref().and_then(|id| id.parse().ok()),
            feature.imdb_id,
        ),
        (request.tmdb_id, feature.tmdb_id),
        (
            request
                .parent_imdb_id
                .as_deref()
                .and_then(|id| id.parse().ok()),
            feature.parent_imdb_id,
        ),
        (request.parent_tmdb_id, feature.parent_tmdb_id),
    ];
    let mut ids = [false; 4];
    for ((wanted, found), matches) in identification.into_iter().zip(&mut ids) {
        if let Some((wanted, found)) = wanted.zip(found.filter(|id| *id > 0)) {
            if wanted != found {
                return None;
            }
            *matches = true;
        }
    }
    if feature.feature_type.as_deref().is_some_and(|kind| {
        !kind.is_empty()
            && !kind.eq_ignore_ascii_case(if request.episode.is_some() {
                "episode"
            } else {
                "movie"
            })
    }) {
        return None;
    }
    let episode_match = if let Some((season, episode)) = request.season.zip(request.episode) {
        if feature.season_number.is_some_and(|found| found != season)
            || feature.episode_number.is_some_and(|found| found != episode)
        {
            return None;
        }
        feature.season_number == Some(season) && feature.episode_number == Some(episode)
    } else {
        false
    };
    let title_id_match = ids[0] || ids[1];
    let parent_id_match = ids[2] || ids[3];
    let query_only = !moviehash_match && !title_id_match && !(parent_id_match && episode_match);
    if query_only && (!queried || request.episode.is_some() && !episode_match) {
        return None;
    }
    Some(MatchEvidence {
        moviehash_match,
        title_id_match,
        parent_id_match,
        episode_match,
        query_only,
    })
}

fn valid_filename(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 512
        && !name.contains(['/', '\\'])
        && !name.chars().any(char::is_control)
}

fn file_format(name: &str) -> Option<SubtitleFormat> {
    match name.rsplit_once('.')?.1.to_ascii_lowercase().as_str() {
        "srt" => Some(SubtitleFormat::Srt),
        "vtt" => Some(SubtitleFormat::Vtt),
        "ass" => Some(SubtitleFormat::Ass),
        "ssa" => Some(SubtitleFormat::Ssa),
        _ => None,
    }
}

pub(super) fn validate_subtitle(name: &str, bytes: &[u8]) -> Result<SubtitleFormat, ProviderError> {
    let unsupported = || ProviderError::UnsupportedSubtitle;
    if !valid_filename(name) || bytes.is_empty() || bytes.len() > MAX_SUBTITLE_BYTES {
        return Err(unsupported());
    }
    let format = file_format(name).ok_or_else(unsupported)?;
    let text = std::str::from_utf8(bytes)
        .map_err(|_| unsupported())?
        .trim_start_matches('\u{feff}');
    if text
        .chars()
        .any(|ch| ch.is_control() && !matches!(ch, '\t' | '\n' | '\r'))
        || text.lines().any(|line| line.len() > 16 * 1024)
    {
        return Err(unsupported());
    }
    let text = if text.contains('\r') {
        Cow::Owned(text.replace("\r\n", "\n").replace('\r', "\n"))
    } else {
        Cow::Borrowed(text)
    };
    let valid = match format {
        SubtitleFormat::Srt => validate_cue_blocks(&text, false),
        SubtitleFormat::Vtt => validate_cue_blocks(&text, true),
        SubtitleFormat::Ass | SubtitleFormat::Ssa => validate_script(&text),
    };
    valid.then_some(format).ok_or_else(unsupported)
}

fn validate_cue_blocks(text: &str, vtt: bool) -> bool {
    let mut lines = text.lines();
    if vtt {
        let Some(header) = lines.next() else {
            return false;
        };
        if !(header == "WEBVTT" || header.starts_with("WEBVTT ") || header.starts_with("WEBVTT\t"))
            || header.contains("-->")
        {
            return false;
        }
        // The header ends at the first blank line. HLS may provide X-TIMESTAMP-MAP here.
        for line in lines.by_ref() {
            if line.trim().is_empty() {
                break;
            }
            if line.contains("-->") {
                return false;
            }
        }
    }
    let mut has_cue = false;
    while let Some(first) = lines.by_ref().find(|line| !line.trim().is_empty()) {
        if vtt
            && (first == "NOTE"
                || first.starts_with("NOTE ")
                || first.starts_with("NOTE\t")
                || (!has_cue && matches!(first, "STYLE" | "REGION")))
        {
            for _ in lines.by_ref().take_while(|line| !line.trim().is_empty()) {}
            continue;
        }
        let timing = if vtt && first.contains("-->") {
            first
        } else {
            if !vtt && !first.trim().parse::<u32>().is_ok() {
                return false;
            }
            let Some(timing) = lines.next() else {
                return false;
            };
            timing
        };
        if !cue_time(timing, vtt) {
            return false;
        }
        let payload_lines = lines
            .by_ref()
            .take_while(|line| !line.trim().is_empty())
            .count();
        if !vtt && payload_lines == 0 {
            return false;
        }
        has_cue = true;
    }
    has_cue
}

fn cue_time(line: &str, vtt: bool) -> bool {
    let Some((start, rest)) = line.split_once("-->") else {
        return false;
    };
    let Some(end) = rest.split_ascii_whitespace().next() else {
        return false;
    };
    match (
        timestamp(start.trim(), vtt, false),
        timestamp(end, vtt, false),
    ) {
        (Some(start), Some(end)) => end >= start,
        _ => false,
    }
}

fn timestamp(value: &str, vtt: bool, ass: bool) -> Option<u64> {
    let separator = if vtt || ass { '.' } else { ',' };
    let (whole, fraction) = value.split_once(separator)?;
    if fraction.len() != if ass { 2 } else { 3 } {
        return None;
    }
    let fraction = decimal(fraction)?;
    let mut fields = whole.rsplit(':');
    let seconds = fields.next()?;
    let minutes = fields.next()?;
    if seconds.len() != 2 || minutes.len() != 2 {
        return None;
    }
    let seconds = decimal(seconds)?;
    let minutes = decimal(minutes)?;
    let hours = match fields.next() {
        Some(hours) if (if ass { 1 } else { 2 }..=4).contains(&hours.len()) => decimal(hours)?,
        None if vtt => 0,
        _ => return None,
    };
    if fields.next().is_some() || minutes >= 60 || seconds >= 60 {
        return None;
    }
    Some(
        (hours * 3600 + minutes * 60 + seconds) * 1000 + if ass { fraction * 10 } else { fraction },
    )
}

fn decimal(value: &str) -> Option<u64> {
    value
        .bytes()
        .all(|byte| byte.is_ascii_digit())
        .then(|| value.parse().ok())
        .flatten()
}

fn validate_script(text: &str) -> bool {
    let mut events = false;
    let mut dialogue = false;
    let mut lines = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with(';'));
    if lines
        .next()
        .is_none_or(|line| !line.eq_ignore_ascii_case("[script info]"))
    {
        return false;
    }
    for line in lines {
        if line.starts_with('[') && line.ends_with(']') {
            if line.eq_ignore_ascii_case("[fonts]") || line.eq_ignore_ascii_case("[graphics]") {
                return false;
            }
            events = line.eq_ignore_ascii_case("[events]");
        } else if events
            && let Some((kind, values)) = line.split_once(':')
            && kind.eq_ignore_ascii_case("dialogue")
        {
            let mut fields = values.splitn(10, ',').skip(1);
            let start = fields
                .next()
                .and_then(|value| timestamp(value.trim(), false, true));
            let end = fields
                .next()
                .and_then(|value| timestamp(value.trim(), false, true));
            let valid =
                matches!(start.zip(end), Some((start,end)) if start <= end) && fields.count() == 7;
            if !valid {
                return false;
            }
            dialogue = true;
        }
    }
    dialogue
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranks_hash_then_identity_and_discards_wrong_episode_or_duplicate_files() {
        fn row(
            id: i64,
            season: i64,
            episode: i64,
            parent: Option<i64>,
            hash: bool,
            count: u64,
        ) -> SearchRow {
            SearchRow {
                attributes: SearchAttributes {
                    language: Some("en".to_owned()),
                    download_count: count,
                    hearing_impaired: false,
                    foreign_parts_only: false,
                    moviehash_match: hash,
                    feature_details: Some(FeatureDetails {
                        season_number: Some(season),
                        episode_number: Some(episode),
                        parent_imdb_id: parent,
                        feature_type: Some("Episode".to_owned()),
                        ..FeatureDetails::default()
                    }),
                    files: vec![ProviderFile {
                        file_id: Some(id),
                        file_name: Some("subtitle.srt".to_owned()),
                        cd_number: Some(1),
                    }],
                },
            }
        }
        let request = SearchRequest {
            parent_imdb_id: Some("tt0012345".to_owned()),
            season: Some(1),
            episode: Some(2),
            query: Some("example show".to_owned()),
            languages: vec!["en".to_owned()],
            moviehash: Some("123456789abcdef0".to_owned()),
            ..SearchRequest::default()
        }
        .normalized()
        .unwrap();
        let results = rank(
            SearchResponse {
                data: vec![
                    row(3, 1, 2, None, false, 999),
                    row(2, 1, 2, Some(12345), false, 400),
                    row(1, 1, 2, Some(12345), true, 1),
                    row(1, 1, 2, Some(12345), false, 800),
                    row(4, 1, 3, Some(12345), true, 999),
                    row(5, 1, 2, Some(98765), false, 999),
                ],
            },
            &request,
            true,
        );
        assert_eq!(
            results.iter().map(|row| row.file_id).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert!(results[0].evidence.moviehash_match && results[1].evidence.parent_id_match);
        assert!(results[2].evidence.query_only);
    }

    #[test]
    fn accepts_only_supported_subtitle_payloads() {
        let srt = b"1\r\n00:00:01,000 --> 00:00:02,000\r\nWelcome.\r\n";
        let vtt = b"WEBVTT\n\n00:01.000 --> 00:02.000 align:start\nWelcome.\n";
        let ass = b"[Script Info]\nTitle: Test\n[Events]\nDialogue: 0,0:00:01.00,0:00:02.00,Default,,0,0,0,,Welcome.\n";
        assert_eq!(validate_subtitle("test.srt", srt), Ok(SubtitleFormat::Srt));
        assert_eq!(validate_subtitle("test.vtt", vtt), Ok(SubtitleFormat::Vtt));
        assert_eq!(validate_subtitle("test.ass", ass), Ok(SubtitleFormat::Ass));
        assert!(validate_subtitle("test.srt", b"<html>rate limit</html>").is_err());
        assert!(validate_subtitle("test.srt", b"PK\x03\x04binary").is_err());
        assert!(validate_subtitle("test.vtt", b"WEBVTT\n\n00:60.999 --> 00:02.000\nCue").is_err());
        assert!(
            validate_subtitle("test.ass", b"[Script Info]\n[Events]\nDialogue: bogus\n").is_err()
        );
        assert!(
            validate_subtitle(
                "test.ass",
                &[ass.as_slice(), b"[Fonts]\nfontname: embedded.ttf\n"].concat()
            )
            .is_err()
        );
        assert!(validate_subtitle("../test.srt", srt).is_err());
    }

    #[test]
    fn only_approved_https_download_routes_and_public_ips_are_usable() {
        assert!(file_url_allowed(
            &Url::parse("https://www.opensubtitles.com/download/example/subfile/test.srt").unwrap()
        ));
        for url in [
            "http://www.opensubtitles.com/download/test.srt",
            "https://www.opensubtitles.com:444/download/test.srt",
            "https://www.opensubtitles.com.evil.test/download/test.srt",
            "https://user@www.opensubtitles.com/download/test.srt",
            "https://vip-api.opensubtitles.com/api/v1/download",
            "https://127.0.0.1/download/test.srt",
        ] {
            assert!(!file_url_allowed(&Url::parse(url).unwrap()), "{url}");
        }
        for ip in [
            "127.0.0.1",
            "169.254.169.254",
            "100.64.0.1",
            "10.0.0.1",
            "::1",
            "fc00::1",
            "::ffff:127.0.0.1",
        ] {
            assert!(!public_address(ip.parse().unwrap()), "{ip}");
        }
        assert!(public_address("1.1.1.1".parse().unwrap()));
        assert!(public_address("2606:4700:4700::1111".parse().unwrap()));
    }
}
