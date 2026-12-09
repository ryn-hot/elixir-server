use std::path::{Path, PathBuf};

use axum::{
    Json,
    extract::{Path as RoutePath, State},
    http::{HeaderName, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;
use sqlx::{Row, any::AnyRow};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

use super::{Binding, attach_external_subtitles, get_session};
use crate::{
    authz::Capability,
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
    },
    playback::{
        conveniences::{PreviewRequest, is_revision, media_revision, thumbnails},
        plan::PlaybackPlan,
        probe::{SubtitleStreamCapabilities, ensure_media_file_probe},
    },
    state::AppState,
};

pub(crate) mod search;
pub(crate) mod switching;
pub(crate) mod timing;

const MAX_MANIFEST_BYTES: u64 = 512 * 1024;
const MAX_PAGE_BYTES: u64 = 2 * 1024 * 1024;

struct Source {
    file_id: String,
    path: PathBuf,
    revision: String,
    duration: Option<f64>,
    relay: bool,
    session: AnyRow,
}

impl Source {
    fn plan(&self) -> Option<PlaybackPlan> {
        let raw: String = self.session.try_get("playback_plan_json").ok()?;
        serde_json::from_str(&raw).ok()
    }

    fn item(&self) -> ApiResult<(&'static str, String)> {
        let kind: Option<String> = self
            .session
            .try_get("selected_item_type")
            .map_err(storage)?;
        let item: Option<String> = match kind.as_deref() {
            Some("movie") => self.session.try_get("selected_item_id").map_err(storage)?,
            _ => self
                .session
                .try_get("selected_episode_id")
                .map_err(storage)?,
        };
        let id =
            item.ok_or_else(|| ApiError::not_found("the exact playback item is unavailable"))?;
        let kind = if kind.as_deref() == Some("movie") {
            "movie"
        } else {
            "episode"
        };
        Ok((kind, id))
    }
}

async fn session(state: &AppState, principal: &CurrentPrincipal, id: Uuid) -> ApiResult<AnyRow> {
    if !state.settings.playback.conveniences.enabled() {
        return Err(ApiError::not_found("playback convenience is unavailable"));
    }
    principal.require(Capability::MediaPlay)?;
    let (row, _, _) = get_session(state, principal, &id.to_string(), None, true).await?;
    let binding = Binding::capture_session(state, principal).await?;
    let matches = row.try_get::<&str, _>("account_session_id").ok()
        == Some(binding.account_session_id.to_string().as_str())
        && row.try_get::<&str, _>("home_id").ok() == Some(binding.home_id.to_string().as_str())
        && row.try_get::<&str, _>("profile_id").ok()
            == Some(binding.profile_id.to_string().as_str())
        && row.try_get::<i64, _>("profile_selection_revision").ok()
            == Some(binding.selection_revision)
        && row.try_get::<i64, _>("capability_revision").ok() == Some(binding.capability_revision);
    if !matches {
        return Err(ApiError::not_found("playback convenience is unavailable"));
    }
    Ok(row)
}

async fn source(state: &AppState, principal: &CurrentPrincipal, id: Uuid) -> ApiResult<Source> {
    let session = session(state, principal, id).await?;
    let file_id: String = session.try_get("media_file_id").map_err(storage)?;
    let path = sqlx::query_scalar::<_, String>(
        "SELECT path FROM media_files WHERE id=$1 AND scan_state='ok'",
    )
    .bind(&file_id)
    .fetch_optional(&state.db_pool)
    .await
    .map_err(storage)?
    .map(PathBuf::from)
    .ok_or_else(|| ApiError::not_found("media source is unavailable"))?;
    let revision = media_revision(&file_id, &path)
        .await
        .map_err(|_| ApiError::not_found("media source is unavailable"))?;
    Ok(Source {
        file_id,
        path,
        revision,
        duration: session
            .try_get::<i64, _>("duration_seconds")
            .ok()
            .map(|seconds| seconds as f64),
        relay: session.try_get::<&str, _>("relay_grant_id").is_ok(),
        session,
    })
}

fn storage(error: impl std::fmt::Display) -> ApiError {
    tracing::error!(%error, "playback convenience storage");
    ApiError::internal("playback convenience is unavailable")
}

fn private() -> [(HeaderName, &'static str); 1] {
    [(header::CACHE_CONTROL, "private, no-store")]
}

#[derive(Serialize)]
struct Track {
    id: String,
    stream_index: Option<i32>,
    format: Option<String>,
    language: Option<String>,
    title: Option<String>,
    origin: &'static str,
    is_default: bool,
    forced: bool,
    hearing_impaired: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    original_track_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timing_audio_stream_index: Option<i32>,
}

impl Track {
    fn from_stream(stream: SubtitleStreamCapabilities) -> Option<Self> {
        let stream_index = stream.index?;
        let (id, origin) = match stream.external_id {
            Some(id) => (format!("sidecar:{id}"), "sidecar"),
            None => (format!("embedded:{stream_index}"), "embedded"),
        };
        Some(Self {
            id,
            stream_index: Some(stream_index),
            format: stream.codec,
            language: stream.language,
            title: stream.title,
            origin,
            is_default: stream.is_default,
            forced: stream.is_forced,
            hearing_impaired: stream.is_hearing_impaired,
            original_track_id: None,
            timing_audio_stream_index: None,
        })
    }
}

#[derive(Serialize)]
struct Inventory {
    media_revision: String,
    selected_id: Option<String>,
    audio_stream_index: Option<i32>,
    tracks: Vec<Track>,
    subtitle_search: bool,
    subtitle_search_needs_configuration: bool,
    subtitle_sync: bool,
    bitmap_preparation: bool,
}

pub(crate) async fn subtitle_tracks(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    RoutePath(id): RoutePath<Uuid>,
) -> ApiResult<Response> {
    if !state.settings.playback.conveniences.tracks_enabled() {
        return Err(ApiError::not_found("subtitle inventory is unavailable"));
    }
    let source = source(&state, &principal, id).await?;
    let media_path = source
        .path
        .to_str()
        .ok_or_else(|| ApiError::not_found("media source is unavailable"))?;
    let mut media = ensure_media_file_probe(&state.db_pool, &source.file_id, media_path)
        .await
        .map_err(|_| ApiError::not_found("subtitle inventory is unavailable"))?;
    attach_external_subtitles(&state, &source.file_id, &mut media).await?;
    let mut tracks: Vec<_> = media
        .subtitle_streams
        .into_iter()
        .filter_map(Track::from_stream)
        .collect();
    let plan = source.plan();
    let selected = plan.as_ref().and_then(|plan| plan.selected_subtitle_track);
    let audio_stream_index = plan.as_ref().and_then(|plan| plan.selected_audio_track);
    let search_configuration = if source.relay {
        None
    } else {
        search::configuration(&state, &principal).await
    };
    let subtitle_sync = !source.relay && state.settings.playback.conveniences.subtitle_sync_enabled;
    let selected_id = source
        .session
        .try_get::<&str, _>("playback_plan_json")
        .ok()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|raw| raw.get("selected_subtitle_id")?.as_str().map(str::to_owned))
        .or_else(|| {
            tracks
                .iter()
                .find(|track| track.stream_index == selected)
                .map(|track| track.id.clone())
        });
    if let Ok((kind, item_id)) = source.item() {
        let rows = sqlx::query(
            "SELECT id,codec,language,title,source,source_track_key,audio_stream_index,
                CAST(CASE WHEN is_forced THEN 1 ELSE 0 END AS BIGINT) AS forced,
                CAST(CASE WHEN is_hearing_impaired THEN 1 ELSE 0 END AS BIGINT) AS sdh
             FROM playback_managed_subtitles WHERE home_id=$1 AND profile_id=$2
                 AND media_file_id=$3 AND media_revision=$4 AND item_type=$5 AND item_id=$6
             ORDER BY CASE WHEN 'managed:' || id=CAST($7 AS TEXT) THEN 0 ELSE 1 END,
                      created_at DESC,id LIMIT 100",
        )
        .bind(principal.home_id.to_string())
        .bind(principal.profile_id.to_string())
        .bind(&source.file_id)
        .bind(&source.revision)
        .bind(kind)
        .bind(item_id)
        .bind(selected_id.as_deref())
        .fetch_all(&state.db_pool)
        .await
        .map_err(storage)?;
        for row in rows {
            let asset: String = row.try_get("id").map_err(storage)?;
            let asset_source: &str = row.try_get("source").map_err(storage)?;
            tracks.push(Track {
                id: format!("managed:{asset}"),
                stream_index: None,
                format: Some(row.try_get("codec").map_err(storage)?),
                language: row.try_get("language").map_err(storage)?,
                title: row.try_get("title").map_err(storage)?,
                origin: if asset_source == "provider" {
                    "download"
                } else {
                    "timing"
                },
                is_default: false,
                forced: row.try_get::<i64, _>("forced").map_err(storage)? != 0,
                hearing_impaired: row.try_get::<i64, _>("sdh").map_err(storage)? != 0,
                original_track_id: row.try_get("source_track_key").map_err(storage)?,
                timing_audio_stream_index: row
                    .try_get::<Option<i64>, _>("audio_stream_index")
                    .map_err(storage)?
                    .and_then(|index| i32::try_from(index).ok()),
            });
        }
    }
    session(&state, &principal, id).await?;
    Ok((
        private(),
        Json(Inventory {
            media_revision: source.revision,
            selected_id,
            audio_stream_index,
            tracks,
            subtitle_search: search_configuration == Some(true),
            subtitle_search_needs_configuration: search_configuration == Some(false),
            subtitle_sync,
            bitmap_preparation: true,
        }),
    )
        .into_response())
}

pub(crate) async fn managed_subtitle(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    RoutePath((id, asset_id)): RoutePath<(Uuid, Uuid)>,
) -> ApiResult<Response> {
    let missing = || ApiError::not_found("subtitle track is unavailable");
    if !state.settings.playback.conveniences.tracks_enabled() {
        return Err(missing());
    }
    let source = source(&state, &principal, id).await?;
    if source.relay {
        return Err(missing());
    }
    let (kind, item_id) = source.item()?;
    let row = sqlx::query(
        "SELECT codec,content,source,audio_stream_index FROM playback_managed_subtitles WHERE id=$1 AND home_id=$2
         AND profile_id=$3 AND media_file_id=$4 AND media_revision=$5 AND item_type=$6 AND item_id=$7
         AND length(content) <= 8388608",
    )
    .bind(asset_id.to_string())
    .bind(principal.home_id.to_string())
    .bind(principal.profile_id.to_string())
    .bind(&source.file_id)
    .bind(&source.revision)
    .bind(kind)
    .bind(item_id)
    .fetch_optional(&state.db_pool)
    .await
    .map_err(storage)?
    .ok_or_else(missing)?;
    if row.try_get::<&str, _>("source").map_err(storage)? == "timing" {
        let measured: i64 = row.try_get("audio_stream_index").map_err(storage)?;
        if source
            .plan()
            .and_then(|plan| plan.selected_audio_track)
            .map(i64::from)
            != Some(measured)
        {
            return Err(missing());
        }
    }
    let codec: &str = row.try_get("codec").map_err(storage)?;
    let mime = match codec {
        "webvtt" => "text/vtt",
        "srt" => "application/x-subrip",
        "ass" => "text/x-ass",
        "ssa" => "text/x-ssa",
        _ => return Err(missing()),
    };
    let content: Vec<u8> = row.try_get("content").map_err(storage)?;
    session(&state, &principal, id).await?;
    Ok((
        [
            (header::CACHE_CONTROL, "private, no-store"),
            (header::CONTENT_TYPE, mime),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        content,
    )
        .into_response())
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Timeline {
    Ready {
        revision: String,
        manifest: thumbnails::Manifest,
    },
    Pending,
    Unavailable,
}

fn timeline_cache(state: &AppState) -> PathBuf {
    Path::new(&state.settings.extensions.storage_root).join("playback-previews-v1")
}

async fn bounded_read(path: &Path, max: u64) -> std::io::Result<Option<Vec<u8>>> {
    let file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut data = Vec::new();
    file.take(max + 1).read_to_end(&mut data).await?;
    if data.len() as u64 > max {
        return Err(std::io::Error::other(
            "playback artifact exceeds its size limit",
        ));
    }
    Ok(Some(data))
}

async fn manifest(cache: &Path) -> ApiResult<Option<thumbnails::Manifest>> {
    bounded_read(
        &cache.join(thumbnails::MANIFEST_FILENAME),
        MAX_MANIFEST_BYTES,
    )
    .await
    .map_err(storage)?
    .as_deref()
    .map(serde_json::from_slice)
    .transpose()
    .map_err(storage)
}

pub(crate) async fn timeline(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    RoutePath(id): RoutePath<Uuid>,
) -> ApiResult<Response> {
    if !state
        .settings
        .playback
        .conveniences
        .timeline_previews_enabled
    {
        return Err(ApiError::not_found("timeline previews are unavailable"));
    }
    let source = source(&state, &principal, id).await?;
    let cache = timeline_cache(&state);
    let reply = match source.duration.filter(|_| !source.relay) {
        Some(duration) => {
            if let Some(manifest) = manifest(&cache.join(&source.revision)).await? {
                Timeline::Ready {
                    revision: source.revision,
                    manifest,
                }
            } else {
                match state.playback_conveniences.request_preview(
                    source.path,
                    duration,
                    cache,
                    source.revision,
                ) {
                    PreviewRequest::Pending => Timeline::Pending,
                    PreviewRequest::Unavailable => Timeline::Unavailable,
                }
            }
        }
        None => Timeline::Unavailable,
    };
    session(&state, &principal, id).await?;
    Ok((private(), Json(reply)).into_response())
}

pub(crate) async fn timeline_page(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    RoutePath((id, revision, page)): RoutePath<(Uuid, String, String)>,
) -> ApiResult<Response> {
    let not_found = || ApiError::not_found("timeline preview page is unavailable");
    if !state
        .settings
        .playback
        .conveniences
        .timeline_previews_enabled
        || !is_revision(&revision)
        || !thumbnails::allowed_page_name(&page)
    {
        return Err(not_found());
    }
    let source = source(&state, &principal, id).await?;
    if source.relay || source.revision != revision {
        return Err(not_found());
    }
    let cache = timeline_cache(&state).join(&revision);
    if !manifest(&cache)
        .await?
        .is_some_and(|manifest| manifest.contains_page(&page))
    {
        return Err(not_found());
    }
    let data = bounded_read(&cache.join(page), MAX_PAGE_BYTES)
        .await
        .map_err(storage)?
        .ok_or_else(not_found)?;
    session(&state, &principal, id).await?;
    let headers = [
        (header::CACHE_CONTROL, "private, no-store"),
        (header::CONTENT_TYPE, "image/jpeg"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ];
    Ok((headers, data).into_response())
}
