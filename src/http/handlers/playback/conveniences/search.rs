use std::{
    collections::{HashMap, HashSet},
    env::{self, VarError},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{AnyPool, Row};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, SeekFrom},
    sync::{Semaphore, SemaphorePermit},
};
use uuid::Uuid;

use crate::{
    auth::home_profiles::{HomeRole, ProfileType},
    authz::Capability,
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
        handlers::marketplace::validate_mutation_transport,
        owner::server_home_id,
    },
    playback::conveniences::provider::{
        DownloadedSubtitle, MatchEvidence, Provider, ProviderError, SearchRequest, SearchResult,
        SubtitleFormat,
    },
    state::AppState,
};

use super::super::Binding;
use super::{Source, private, source, storage};

const RESULT_LIFETIME: Duration = Duration::from_secs(10 * 60);
const MAX_TICKETS: usize = 4096;
const MAX_PROVIDER_REQUESTS: usize = 4;
const HASH_BLOCK_SIZE: usize = 64 * 1024;

#[cfg(not(test))]
type ActiveProvider<'a> = &'a Provider;

#[cfg(test)]
enum ActiveProvider<'a> {
    OpenSubtitles(&'a Provider),
    Fixture(&'a dyn FixtureProvider),
}

#[cfg(test)]
pub(crate) trait FixtureProvider: Send + Sync {
    fn search(&self, criteria: &SearchRequest) -> Result<Vec<SearchResult>, ProviderError>;
    fn download(&self, file_id: i64) -> Result<DownloadedSubtitle, ProviderError>;
}

#[cfg(test)]
impl ActiveProvider<'_> {
    async fn search(&self, criteria: &SearchRequest) -> Result<Vec<SearchResult>, ProviderError> {
        match self {
            Self::OpenSubtitles(provider) => provider.search(criteria).await,
            Self::Fixture(provider) => provider.search(criteria),
        }
    }

    async fn download(&self, file_id: i64) -> Result<DownloadedSubtitle, ProviderError> {
        match self {
            Self::OpenSubtitles(provider) => provider.download(file_id).await,
            Self::Fixture(provider) => provider.download(file_id),
        }
    }
}

pub(crate) struct SearchState {
    provider: OnceLock<Option<Provider>>,
    #[cfg(test)]
    fixture: OnceLock<Box<dyn FixtureProvider>>,
    tickets: Mutex<HashMap<Uuid, Ticket>>,
    downloads: Mutex<HashSet<DownloadKey>>,
    provider_slots: Semaphore,
}

impl Default for SearchState {
    fn default() -> Self {
        Self {
            provider: OnceLock::new(),
            #[cfg(test)]
            fixture: OnceLock::new(),
            tickets: Mutex::default(),
            downloads: Mutex::default(),
            provider_slots: Semaphore::new(MAX_PROVIDER_REQUESTS),
        }
    }
}

impl SearchState {
    fn provider(&self) -> Option<ActiveProvider<'_>> {
        #[cfg(test)]
        if let Some(fixture) = self.fixture.get() {
            return Some(ActiveProvider::Fixture(fixture.as_ref()));
        }
        let provider = self
            .provider
            .get_or_init(provider_from_environment)
            .as_ref()?;
        #[cfg(test)]
        let provider = ActiveProvider::OpenSubtitles(provider);
        Some(provider)
    }

    #[cfg(test)]
    pub(crate) fn use_fixture(&self, fixture: impl FixtureProvider + 'static) {
        assert!(self.fixture.set(Box::new(fixture)).is_ok());
    }

    fn insert(&self, scope: Scope, results: Vec<SearchResult>) -> ApiResult<Vec<OfferedSubtitle>> {
        let mut tickets = self.tickets.lock().map_err(storage)?;
        let now = Instant::now();
        tickets.retain(|_, ticket| ticket.expires_at > now && ticket.scope != scope);
        if results.len() > MAX_TICKETS - tickets.len() {
            return Err(rate_limited(Some(3)));
        }
        let expires_at = now + RESULT_LIFETIME;
        Ok(results
            .into_iter()
            .map(|result| {
                let id = Uuid::new_v4();
                let entry = OfferedSubtitle {
                    id,
                    provider: "OpenSubtitles",
                    language: result.language.clone(),
                    file_name: result.file_name.clone(),
                    hearing_impaired: result.hearing_impaired,
                    forced: result.foreign_parts_only,
                    evidence: result.evidence.clone(),
                    download_count: result.download_count,
                };
                tickets.insert(
                    id,
                    Ticket {
                        scope: scope.clone(),
                        expires_at,
                        result,
                    },
                );
                entry
            })
            .collect())
    }

    fn candidate(&self, scope: &Scope, id: Uuid) -> ApiResult<SearchResult> {
        let mut tickets = self.tickets.lock().map_err(storage)?;
        let now = Instant::now();
        tickets.retain(|_, ticket| ticket.expires_at > now);
        tickets
            .get(&id)
            .filter(|ticket| &ticket.scope == scope)
            .map(|ticket| ticket.result.clone())
            .ok_or_else(|| {
                ApiError::not_found("subtitle search result is unavailable; search again")
            })
    }

    fn provider_slot(&self) -> ApiResult<SemaphorePermit<'_>> {
        self.provider_slots
            .try_acquire()
            .map_err(|_| rate_limited(Some(2)))
    }

    fn begin_download(&self, key: DownloadKey) -> ApiResult<DownloadLease<'_>> {
        if !self.downloads.lock().map_err(storage)?.insert(key.clone()) {
            return Err(ApiError::structured(
                StatusCode::CONFLICT,
                "subtitle_download_pending",
                "This subtitle is already downloading.",
                None,
            ));
        }
        Ok(DownloadLease {
            downloads: &self.downloads,
            key,
        })
    }
}

fn provider_from_environment() -> Option<Provider> {
    fn optional(name: &str) -> Result<Option<String>, VarError> {
        match env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(VarError::NotPresent) => Ok(None),
            Err(error) => Err(error),
        }
    }
    Provider::new(
        env::var("ELIXIR_OPENSUBTITLES_API_KEY").ok()?,
        env::var("ELIXIR_OPENSUBTITLES_USER_AGENT").ok()?,
        optional("ELIXIR_OPENSUBTITLES_USERNAME").ok()?,
        optional("ELIXIR_OPENSUBTITLES_PASSWORD").ok()?,
    )
    .ok()
}

#[derive(Clone, PartialEq, Eq)]
struct Scope {
    user: Uuid,
    account_session: Uuid,
    playback_session: Uuid,
    selection_revision: i64,
    capability_revision: i64,
    media: MediaScope,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct MediaScope {
    home: Uuid,
    profile: Uuid,
    file: String,
    revision: String,
    item_type: &'static str,
    item_id: String,
}

impl Scope {
    fn from_session(
        principal: &CurrentPrincipal,
        playback_session: Uuid,
        source: &Source,
    ) -> ApiResult<Self> {
        let (item_type, item_id) = source.item()?;
        Ok(Self {
            user: principal.user_id,
            account_session: principal.account_session_id,
            playback_session,
            selection_revision: principal.profile_selection_revision,
            capability_revision: principal.capability_revision,
            media: MediaScope {
                home: principal.home_id,
                profile: principal.profile_id,
                file: source.file_id.clone(),
                revision: source.revision.clone(),
                item_type,
                item_id,
            },
        })
    }
}

struct Ticket {
    scope: Scope,
    expires_at: Instant,
    result: SearchResult,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct DownloadKey {
    media: MediaScope,
    provider_file_id: i64,
}

struct DownloadLease<'a> {
    downloads: &'a Mutex<HashSet<DownloadKey>>,
    key: DownloadKey,
}

impl Drop for DownloadLease<'_> {
    fn drop(&mut self) {
        if let Ok(mut downloads) = self.downloads.lock() {
            downloads.remove(&self.key);
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SearchBody {
    languages: Vec<String>,
}

#[derive(Serialize)]
struct OfferedSubtitle {
    id: Uuid,
    provider: &'static str,
    language: String,
    file_name: String,
    hearing_impaired: bool,
    forced: bool,
    evidence: MatchEvidence,
    download_count: u64,
}

#[derive(Serialize)]
struct SearchReply {
    results: Vec<OfferedSubtitle>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DownloadBody {
    result_id: Uuid,
}

#[derive(Serialize)]
struct TrackReply {
    track_id: String,
}

async fn permitted(state: &AppState, principal: &CurrentPrincipal) -> ApiResult<bool> {
    let settings = &state.settings.playback.conveniences;
    let now = chrono::Utc::now();
    if !settings.subtitle_search_enabled
        || principal.profile_type != ProfileType::Account
        || !principal.has_capability(Capability::MediaPlay)
        || principal.session_expires_at <= now
        || principal.access_expires_at <= now
        || (principal.role != HomeRole::Owner && !settings.subtitle_provider_for_shared_viewers)
    {
        return Ok(false);
    }
    Ok(server_home_id(&state.db_pool).await.map_err(storage)? == Some(principal.home_id))
}

pub(super) async fn configuration(state: &AppState, principal: &CurrentPrincipal) -> Option<bool> {
    permitted(state, principal)
        .await
        .unwrap_or(false)
        .then(|| state.playback_subtitle_search.provider().is_some())
}

async fn require_provider<'a>(
    state: &'a AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
) -> ApiResult<ActiveProvider<'a>> {
    if !permitted(state, principal).await? {
        return Err(ApiError::not_found("subtitle provider is unavailable"));
    }
    validate_mutation_transport(
        &state.auth_service,
        principal.transport,
        principal.account_session_id,
        principal.csrf_revision,
        headers,
    )?;
    state.playback_subtitle_search.provider().ok_or_else(|| {
        ApiError::structured(
            StatusCode::SERVICE_UNAVAILABLE,
            "subtitle_provider_unconfigured",
            "OpenSubtitles credentials are unavailable.",
            None,
        )
    })
}

pub(crate) async fn search(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<SearchBody>,
) -> ApiResult<Response> {
    let provider = require_provider(&state, &principal, &headers).await?;
    let media = source(&state, &principal, id).await?;
    let scope = Scope::from_session(&principal, id, &media)?;
    let mut request = criteria(&state.db_pool, &media, &scope.media).await?;
    request.languages = body.languages;
    let coordinator = &state.playback_subtitle_search;
    let results = {
        let _permit = coordinator.provider_slot()?;
        if state
            .settings
            .playback
            .conveniences
            .subtitle_search_file_hash
        {
            request.moviehash = moviehash(&media.path).await.ok().flatten();
        }
        check_scope(&state, &principal, &scope).await?;
        provider.search(&request).await.map_err(provider_error)?
    };
    check_scope(&state, &principal, &scope).await?;
    let results = coordinator.insert(scope, results)?;
    Ok((private(), Json(SearchReply { results })).into_response())
}

pub(crate) async fn download(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<DownloadBody>,
) -> ApiResult<Response> {
    let provider = require_provider(&state, &principal, &headers).await?;
    let media = source(&state, &principal, id).await?;
    let scope = Scope::from_session(&principal, id, &media)?;
    let coordinator = &state.playback_subtitle_search;
    let result = coordinator.candidate(&scope, body.result_id)?;
    if let Some(track) = find_track(&state.db_pool, &scope.media, result.file_id).await? {
        check_scope(&state, &principal, &scope).await?;
        return Ok(track_reply(track));
    }
    let _lease = coordinator.begin_download(DownloadKey {
        media: scope.media.clone(),
        provider_file_id: result.file_id,
    })?;
    if let Some(track) = find_track(&state.db_pool, &scope.media, result.file_id).await? {
        check_scope(&state, &principal, &scope).await?;
        return Ok(track_reply(track));
    }
    let subtitle = {
        let _permit = coordinator.provider_slot()?;
        check_scope(&state, &principal, &scope).await?;
        provider
            .download(result.file_id)
            .await
            .map_err(provider_error)?
    };
    check_scope(&state, &principal, &scope).await?;
    let track = persist(&state, &principal, &scope, &result, subtitle).await?;
    check_scope(&state, &principal, &scope).await?;
    Ok(track_reply(track))
}

fn track_reply(track: String) -> Response {
    (
        private(),
        Json(TrackReply {
            track_id: format!("managed:{track}"),
        }),
    )
        .into_response()
}

async fn check_scope(
    state: &AppState,
    principal: &CurrentPrincipal,
    scope: &Scope,
) -> ApiResult<()> {
    let current = source(state, principal, scope.playback_session).await?;
    if !permitted(state, principal).await?
        || Scope::from_session(principal, scope.playback_session, &current)? != *scope
    {
        return Err(ApiError::conflict(
            "playback subtitle scope changed; search again",
        ));
    }
    Ok(())
}

async fn criteria(pool: &AnyPool, source: &Source, media: &MediaScope) -> ApiResult<SearchRequest> {
    let unavailable =
        || ApiError::not_found("subtitle search requires an identified movie or episode");
    if media.item_type == "movie" {
        let row = sqlx::query(
            "SELECT m.title, CAST(m.year AS BIGINT) AS year, m.external_imdb, m.external_tmdb
             FROM movies m JOIN movie_files f ON f.movie_id=m.id
             WHERE m.id=$1 AND f.media_file_id=$2",
        )
        .bind(&media.item_id)
        .bind(&media.file)
        .fetch_optional(pool)
        .await
        .map_err(storage)?
        .ok_or_else(unavailable)?;
        return Ok(SearchRequest {
            imdb_id: imdb(
                row.try_get::<Option<String>, _>("external_imdb")
                    .map_err(storage)?
                    .as_deref(),
            ),
            tmdb_id: tmdb(
                row.try_get::<Option<String>, _>("external_tmdb")
                    .map_err(storage)?
                    .as_deref(),
            ),
            query: search_title(
                row.try_get("title").map_err(storage)?,
                row.try_get("year").map_err(storage)?,
            ),
            ..SearchRequest::default()
        });
    }
    let row = sqlx::query(
        "SELECT s.id AS series_id, s.title, s.external_imdb,
                CAST(e.season_number AS BIGINT) AS season, CAST(e.episode_number AS BIGINT) AS episode
         FROM episodes e JOIN series s ON s.id=e.series_id JOIN episode_files f ON f.episode_id=e.id
         WHERE e.id=$1 AND f.media_file_id=$2",
    )
    .bind(&media.item_id).bind(&media.file)
    .fetch_optional(pool).await.map_err(storage)?.ok_or_else(unavailable)?;
    let series: String = row.try_get("series_id").map_err(storage)?;
    let expected_series = source
        .session
        .try_get::<Option<String>, _>("selected_series_id")
        .map_err(storage)?;
    if expected_series
        .as_ref()
        .is_some_and(|expected| expected != &series)
    {
        return Err(unavailable());
    }
    let (episode_ids, parent_ids) = tokio::try_join!(
        catalog_ids(
            pool,
            "SELECT provider,external_id FROM episode_external_ids
                           WHERE episode_id=$1 AND provider IN ('imdb','tmdb') LIMIT 33",
            &media.item_id
        ),
        catalog_ids(
            pool,
            "SELECT provider,external_id FROM series_external_ids
                           WHERE series_id=$1 AND provider IN ('imdb','tmdb') LIMIT 33",
            &series
        ),
    )?;
    let parent_imdb: Option<String> = row.try_get("external_imdb").map_err(storage)?;
    Ok(SearchRequest {
        imdb_id: episode_ids.0,
        tmdb_id: episode_ids.1,
        parent_imdb_id: imdb(parent_imdb.as_deref()).or(parent_ids.0),
        parent_tmdb_id: parent_ids.1,
        season: Some(row.try_get("season").map_err(storage)?),
        episode: Some(row.try_get("episode").map_err(storage)?),
        query: search_title(row.try_get("title").map_err(storage)?, None),
        ..SearchRequest::default()
    })
}

async fn catalog_ids(
    pool: &AnyPool,
    query: &str,
    id: &str,
) -> ApiResult<(Option<String>, Option<i64>)> {
    let rows = sqlx::query(query)
        .bind(id)
        .fetch_all(pool)
        .await
        .map_err(storage)?;
    if rows.len() > 32 {
        return Ok((None, None));
    }
    let mut imdb_ids = HashSet::new();
    let mut tmdb_ids = HashSet::new();
    for row in rows {
        let provider: &str = row.try_get("provider").map_err(storage)?;
        let id: &str = row.try_get("external_id").map_err(storage)?;
        match provider {
            "imdb" => imdb_ids.extend(imdb(Some(id))),
            "tmdb" => tmdb_ids.extend(tmdb(Some(id))),
            _ => {}
        }
    }
    Ok((
        (imdb_ids.len() == 1)
            .then(|| imdb_ids.into_iter().next())
            .flatten(),
        (tmdb_ids.len() == 1)
            .then(|| tmdb_ids.into_iter().next())
            .flatten(),
    ))
}

fn imdb(value: Option<&str>) -> Option<String> {
    let value = value?.trim().to_ascii_lowercase();
    let digits = value.strip_prefix("tt").unwrap_or(&value);
    positive_number(digits).map(|id| id.to_string())
}

fn tmdb(value: Option<&str>) -> Option<i64> {
    positive_number(value?.trim())
}

fn positive_number(value: &str) -> Option<i64> {
    value
        .bytes()
        .all(|byte| byte.is_ascii_digit())
        .then(|| value.parse::<i64>().ok())
        .flatten()
        .filter(|id| *id > 0)
}

fn search_title(title: String, year: Option<i64>) -> Option<String> {
    let mut query = String::new();
    for word in title
        .split(|ch: char| ch.is_control() || ch.is_whitespace())
        .filter(|word| !word.is_empty())
    {
        if query.len() + word.len() + 1 > 245 {
            break;
        }
        if !query.is_empty() {
            query.push(' ');
        }
        query.push_str(word);
    }
    if query.is_empty() {
        return None;
    }
    if let Some(year) = year.filter(|year| (1800..=9999).contains(year)) {
        query.push(' ');
        query.push_str(&year.to_string());
    }
    Some(query)
}

async fn moviehash(path: &std::path::Path) -> std::io::Result<Option<String>> {
    let mut input = tokio::fs::File::open(path).await?;
    let metadata = input.metadata().await?;
    if !metadata.is_file() || metadata.len() < (2 * HASH_BLOCK_SIZE) as u64 {
        return Ok(None);
    }
    let mut block = vec![0; HASH_BLOCK_SIZE];
    input.read_exact(&mut block).await?;
    let sum = hash_words(metadata.len(), &block);
    input.seek(SeekFrom::End(-(HASH_BLOCK_SIZE as i64))).await?;
    input.read_exact(&mut block).await?;
    Ok(Some(format!("{:016x}", hash_words(sum, &block))))
}

fn hash_words(sum: u64, block: &[u8]) -> u64 {
    block.chunks_exact(8).fold(sum, |sum, word| {
        sum.wrapping_add(u64::from_le_bytes(
            word.try_into().expect("complete hash word"),
        ))
    })
}

async fn find_track(pool: &AnyPool, scope: &MediaScope, file_id: i64) -> ApiResult<Option<String>> {
    sqlx::query_scalar(
        "SELECT id FROM playback_managed_subtitles
         WHERE home_id=$1 AND profile_id=$2 AND media_file_id=$3 AND media_revision=$4
           AND item_type=$5 AND item_id=$6 AND provider_file_id=$7",
    )
    .bind(scope.home.to_string())
    .bind(scope.profile.to_string())
    .bind(&scope.file)
    .bind(&scope.revision)
    .bind(scope.item_type)
    .bind(&scope.item_id)
    .bind(file_id)
    .fetch_optional(pool)
    .await
    .map_err(storage)
}

async fn persist(
    state: &AppState,
    principal: &CurrentPrincipal,
    scope: &Scope,
    result: &SearchResult,
    subtitle: DownloadedSubtitle,
) -> ApiResult<String> {
    let binding = Binding::capture_session(state, principal).await?;
    let mut tx = state.db_pool.begin().await.map_err(storage)?;
    binding.lock(&mut tx).await?;
    let media = &scope.media;
    let active = sqlx::query_scalar::<_, String>(
        "SELECT p.id FROM playback_sessions p JOIN media_files f ON f.id=p.media_file_id
         WHERE p.id=$1 AND p.media_file_id=$2 AND p.state='active' AND f.scan_state='ok'
           AND p.account_session_id=$3 AND p.home_id=$4 AND p.profile_id=$5
           AND p.profile_selection_revision=$6 AND p.capability_revision=$7
           AND (($8='movie' AND p.selected_item_type='movie' AND p.selected_item_id=$9
                 AND EXISTS(SELECT 1 FROM movie_files m WHERE m.movie_id=$9 AND m.media_file_id=$2))
                OR ($8='episode' AND p.selected_episode_id=$9
                 AND EXISTS(SELECT 1 FROM episode_files e WHERE e.episode_id=$9 AND e.media_file_id=$2)))",
    )
    .bind(scope.playback_session.to_string())
    .bind(&media.file)
    .bind(scope.account_session.to_string())
    .bind(media.home.to_string())
    .bind(media.profile.to_string())
    .bind(scope.selection_revision)
    .bind(scope.capability_revision)
    .bind(media.item_type)
    .bind(&media.item_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(storage)?;
    if active.is_none() {
        return Err(ApiError::conflict(
            "playback subtitle scope changed; search again",
        ));
    }
    let codec = match subtitle.format {
        SubtitleFormat::Vtt => "webvtt",
        other => other.extension(),
    };
    let digest = format!("{:x}", Sha256::digest(&subtitle.bytes));
    let track = Uuid::new_v4().to_string();
    let inserted = sqlx::query(
        "INSERT INTO playback_managed_subtitles
         (id,home_id,profile_id,media_file_id,media_revision,item_type,item_id,source,provider_file_id,
          codec,language,title,is_forced,is_hearing_impaired,content_sha256,content)
         VALUES ($1,$2,$3,$4,$5,$6,$7,'provider',$8,$9,$10,$11,$12,$13,$14,$15)
         ON CONFLICT DO NOTHING",
    )
    .bind(&track).bind(media.home.to_string()).bind(media.profile.to_string()).bind(&media.file)
    .bind(&media.revision).bind(media.item_type).bind(&media.item_id).bind(result.file_id)
    .bind(codec).bind(&result.language).bind(&result.file_name).bind(result.foreign_parts_only)
    .bind(result.hearing_impaired).bind(&digest).bind(subtitle.bytes)
    .execute(&mut *tx).await.map_err(storage)?;
    let track = if inserted.rows_affected() == 1 {
        track
    } else {
        sqlx::query_scalar(
            "SELECT id FROM playback_managed_subtitles
             WHERE home_id=$1 AND profile_id=$2 AND media_file_id=$3 AND media_revision=$4
               AND item_type=$5 AND item_id=$6 AND provider_file_id=$7",
        )
        .bind(media.home.to_string())
        .bind(media.profile.to_string())
        .bind(&media.file)
        .bind(&media.revision)
        .bind(media.item_type)
        .bind(&media.item_id)
        .bind(result.file_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(storage)?
    };
    tx.commit().await.map_err(storage)?;
    Ok(track)
}

fn rate_limited(retry_after_seconds: Option<u64>) -> ApiError {
    let error = ApiError::structured(
        StatusCode::TOO_MANY_REQUESTS,
        "subtitle_provider_rate_limited",
        "OpenSubtitles is temporarily rate limited.",
        None,
    );
    if let Some(seconds) = retry_after_seconds
        && let Ok(value) = HeaderValue::from_str(&seconds.to_string())
    {
        error.with_header(header::RETRY_AFTER, value)
    } else {
        error
    }
}

fn provider_error(error: ProviderError) -> ApiError {
    let upstream =
        |code, message| ApiError::structured(StatusCode::BAD_GATEWAY, code, message, None);
    match error {
        ProviderError::RateLimited {
            retry_after_seconds,
        } => rate_limited(retry_after_seconds),
        ProviderError::QuotaExceeded => ApiError::structured(
            StatusCode::TOO_MANY_REQUESTS,
            "subtitle_provider_quota_exceeded",
            "The OpenSubtitles download allowance is exhausted.",
            None,
        ),
        ProviderError::InvalidSearch => ApiError::bad_request("invalid subtitle search criteria"),
        ProviderError::NotFound => {
            ApiError::not_found("subtitle is unavailable from OpenSubtitles")
        }
        ProviderError::Unauthorized | ProviderError::InvalidConfiguration => upstream(
            "subtitle_provider_credentials",
            "OpenSubtitles refused the configured credentials.",
        ),
        ProviderError::UnsupportedSubtitle => upstream(
            "subtitle_provider_unsupported_format",
            "OpenSubtitles returned an unsupported subtitle file.",
        ),
        ProviderError::Unavailable | ProviderError::InvalidResponse => upstream(
            "subtitle_provider_unavailable",
            "OpenSubtitles is temporarily unavailable.",
        ),
    }
}
