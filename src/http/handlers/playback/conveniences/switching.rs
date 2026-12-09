use std::{
    io::Write,
    path::{Path, PathBuf},
};

use axum::{
    Extension, Json,
    extract::{Path as RoutePath, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{Any, Row, Transaction};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

use super::super::{
    EXTERNAL_SUBTITLE_INDEX_BASE, PlayRequest, canonical_sidecar_subtitle_path,
    family_mutation_transport, play_inner,
};
use super::{private, source, storage};
use crate::{
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
    },
    playback::{
        conveniences::{is_revision, media_revision},
        decision::{PlaybackSelection, plan_playback},
        plan::{PlaybackMode, PlaybackPlan, StreamAction},
        probe::{MediaCapabilities, SubtitleKind, SubtitleStreamCapabilities},
        profile::{
            AssComplexitySupport, ClientKind, ClientPlaybackProfile, EffectivePlaybackPolicy,
            PROFILE_NATIVE_MPV_DESKTOP, SubtitleBurnPolicy, SubtitleRendering,
        },
    },
    remote_access::origin::RelayTransport,
    state::AppState,
};

const MAX_BYTES: i64 = 8 * 1024 * 1024;

#[derive(Clone, Copy)]
enum Track {
    Off,
    Embedded(i32),
    Sidecar(Uuid),
    Managed(Uuid),
}

impl Track {
    fn parse(key: &str) -> ApiResult<Self> {
        let bad = || ApiError::bad_request("invalid subtitle track ID");
        if key == "off" {
            return Ok(Self::Off);
        }
        if key.len() > 48 {
            return Err(bad());
        }
        let (origin, value) = key.split_once(':').ok_or_else(bad)?;
        match origin {
            "embedded" => {
                let index: i32 = value.parse().map_err(|_| bad())?;
                if index < 0 || index.to_string() != value {
                    return Err(bad());
                }
                Ok(Self::Embedded(index))
            }
            "sidecar" | "managed" => {
                let id = Uuid::parse_str(value).map_err(|_| bad())?;
                if id.is_nil() {
                    return Err(bad());
                }
                if origin == "sidecar" {
                    Ok(Self::Sidecar(id))
                } else {
                    Ok(Self::Managed(id))
                }
            }
            _ => Err(bad()),
        }
    }

    fn id(self) -> String {
        match self {
            Self::Off => "off".to_owned(),
            Self::Embedded(index) => format!("embedded:{index}"),
            Self::Sidecar(id) => format!("sidecar:{id}"),
            Self::Managed(id) => format!("managed:{id}"),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Select {
    track_id: String,
    media_revision: String,
    position_seconds: f64,
    paused: bool,
    audio_stream_index: Option<i32>,
    #[serde(default)]
    prepare_bitmap: bool,
}

pub(in crate::http::handlers::playback) struct SubtitleReplacement {
    pub previous: Uuid,
    pub file_id: String,
    pub revision: String,
    pub paused: bool,
    pub prior_bitrate_cap: Option<i64>,
    pub prior_remote_bitrate_cap: Option<i64>,
    pub prepare_bitmap: bool,
    item_type: &'static str,
    item_id: String,
    track: Track,
    previous_hls: bool,
    audio_override: Option<i32>,
    selected_audio: Option<i32>,
}

impl SubtitleReplacement {
    pub(in crate::http::handlers::playback) fn plan(
        &self,
        media: &MediaCapabilities,
        selection: PlaybackSelection,
        client: &ClientPlaybackProfile,
        policy: &EffectivePlaybackPolicy,
    ) -> PlaybackPlan {
        let original = plan_playback(&self.file_id, media, selection.clone(), client, policy);
        if !self.previous_hls
            || client.profile_id != PROFILE_NATIVE_MPV_DESKTOP
            || client.client_kind != ClientKind::NativeMpv
            || client.subtitle_rendering != SubtitleRendering::Native
            || (original.playable
                && !matches!(
                    original.subtitle_action,
                    StreamAction::Disabled | StreamAction::Drop
                ))
        {
            return original;
        }
        let Some(index) = selection.subtitle_stream_index else {
            return original;
        };
        let Some(codec) = media
            .subtitle_streams
            .iter()
            .find(|track| track.index == Some(index) && track.kind == SubtitleKind::Text)
            .and_then(|track| track.codec.as_deref())
        else {
            return original;
        };
        let supports = |codec: &str| client.supported_subtitle_codecs.iter().any(|v| v == codec);
        let mut hls_client = client.clone();
        // Glasshouse uses native decoding for files and can also decode the HLS WebVTT rendition.
        // Apply the transport fallback only to the selected track in a replacement HLS plan.
        let action = match codec {
            "srt" | "webvtt" | "mov_text" if supports("webvtt") => {
                hls_client.subtitle_rendering = SubtitleRendering::Sidecar;
                StreamAction::ConvertTextToWebvtt
            }
            "ass" | "ssa"
                if supports(codec)
                    && client.ass_complexity_support == AssComplexitySupport::Native
                    && client.subtitle_burn_policy == SubtitleBurnPolicy::Automatic =>
            {
                hls_client.ass_complexity_support = AssComplexitySupport::BurnIn;
                StreamAction::BurnIn
            }
            _ => return original,
        };
        let candidate = plan_playback(&self.file_id, media, selection, &hls_client, policy);
        if candidate.mode.is_hls_producing()
            && candidate.selected_subtitle_track == Some(index)
            && candidate.subtitle_action == action
        {
            candidate
        } else {
            original
        }
    }

    pub(in crate::http::handlers::playback) fn selected_id(&self) -> String {
        self.track.id()
    }

    pub(in crate::http::handlers::playback) fn managed_asset(&self) -> Option<Uuid> {
        match self.track {
            Track::Managed(id) => Some(id),
            _ => None,
        }
    }

    pub(in crate::http::handlers::playback) async fn check_media(
        &self,
        file_id: &str,
        path: &Path,
    ) -> ApiResult<()> {
        if self.file_id != file_id
            || media_revision(file_id, path).await.map_err(|_| stale())? != self.revision
        {
            return Err(stale());
        }
        Ok(())
    }

    pub(in crate::http::handlers::playback) async fn check_previous(
        &self,
        state: &AppState,
        user: &CurrentPrincipal,
    ) -> ApiResult<()> {
        let media = source(state, user, self.previous).await?;
        if media.file_id != self.file_id
            || media.revision != self.revision
            || media.item()? != (self.item_type, self.item_id.clone())
        {
            return Err(stale());
        }
        Ok(())
    }

    pub(in crate::http::handlers::playback) async fn lock_previous(
        &self,
        tx: &mut Transaction<'_, Any>,
        user: &CurrentPrincipal,
    ) -> ApiResult<()> {
        let result = sqlx::query(
            "UPDATE playback_sessions SET id=id WHERE id=$1 AND state='active' AND media_file_id=$2
               AND account_session_id=$3 AND home_id=$4 AND profile_id=$5 AND capability_revision=$6
               AND profile_selection_revision=$7
               AND (($8='movie' AND selected_item_type='movie' AND selected_item_id=$9)
                    OR ($8='episode' AND selected_episode_id=$9))",
        )
        .bind(self.previous.to_string())
        .bind(&self.file_id)
        .bind(user.account_session_id.to_string())
        .bind(user.home_id.to_string())
        .bind(user.profile_id.to_string())
        .bind(user.capability_revision)
        .bind(user.profile_selection_revision)
        .bind(self.item_type)
        .bind(&self.item_id)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        if result.rows_affected() != 1 {
            return Err(stale());
        }
        let already_exists: Option<String> = sqlx::query_scalar(
            "SELECT id FROM playback_sessions WHERE state='active'
               AND (replacement_session_id=$1 OR id=(SELECT replacement_session_id FROM playback_sessions WHERE id=$1))
             LIMIT 1",
        ).bind(self.previous.to_string()).fetch_optional(&mut **tx).await.map_err(storage)?;
        if already_exists.is_some() {
            return Err(ApiError::conflict_code(
                "subtitle_switch_pending",
                "A subtitle switch is already pending.",
                json!({}),
            ));
        }
        Ok(())
    }

    pub(in crate::http::handlers::playback) async fn resolve_track(
        &self,
        state: &AppState,
        user: &CurrentPrincipal,
        path: &str,
        media: &mut MediaCapabilities,
    ) -> ApiResult<Option<i32>> {
        if let Some(index) = self.audio_override
            && !media
                .audio_streams
                .iter()
                .any(|stream| stream.index == Some(index))
        {
            return Err(ApiError::bad_request(
                "audio track is unavailable for this file",
            ));
        }
        match self.track {
            Track::Off => Ok(None),
            Track::Embedded(index) => media
                .subtitle_streams
                .iter()
                .find(|stream| stream.index == Some(index) && stream.external_id.is_none())
                .and_then(|stream| stream.index)
                .map(Some)
                .ok_or_else(missing),
            Track::Sidecar(id) => {
                let id = id.to_string();
                let track = media
                    .subtitle_streams
                    .iter_mut()
                    .find(|track| track.external_id.as_deref() == Some(id.as_str()))
                    .ok_or_else(missing)?;
                let subtitle = track.external_path.as_deref().ok_or_else(missing)?;
                let canonical = canonical_sidecar_subtitle_path(path, subtitle)
                    .await
                    .map_err(|_| missing())?;
                track.external_path = Some(canonical.to_str().ok_or_else(missing)?.to_owned());
                track.index.map(Some).ok_or_else(missing)
            }
            Track::Managed(id) => {
                let first = media
                    .subtitle_streams
                    .iter()
                    .filter_map(|stream| stream.index)
                    .min()
                    .unwrap_or(0);
                let index = EXTERNAL_SUBTITLE_INDEX_BASE
                    .min(first)
                    .checked_sub(1)
                    .ok_or_else(missing)?;
                let track = self
                    .load_managed(state, user, id, index, path, media)
                    .await?;
                media.subtitle_streams.push(track);
                Ok(Some(index))
            }
        }
    }

    async fn load_managed(
        &self,
        state: &AppState,
        user: &CurrentPrincipal,
        id: Uuid,
        index: i32,
        path: &str,
        media: &MediaCapabilities,
    ) -> ApiResult<SubtitleStreamCapabilities> {
        let row = sqlx::query(
            "SELECT codec,language,title,content,content_sha256,source,source_track_key,
                 source_content_sha256,audio_stream_index,
                 CAST(CASE WHEN is_forced THEN 1 ELSE 0 END AS BIGINT) AS is_forced,
                 CAST(CASE WHEN is_hearing_impaired THEN 1 ELSE 0 END AS BIGINT) AS is_hearing_impaired
             FROM playback_managed_subtitles WHERE id=$1 AND home_id=$2 AND profile_id=$3
                 AND media_file_id=$4 AND media_revision=$5 AND item_type=$6 AND item_id=$7
                 AND length(content) BETWEEN 1 AND $8",
        ).bind(id.to_string()).bind(user.home_id.to_string()).bind(user.profile_id.to_string())
            .bind(&self.file_id).bind(&self.revision).bind(self.item_type).bind(&self.item_id).bind(MAX_BYTES)
            .fetch_optional(&state.db_pool).await.map_err(storage)?.ok_or_else(missing)?;
        if row.try_get::<&str, _>("source").map_err(storage)? == "timing" {
            let measured: i64 = row.try_get("audio_stream_index").map_err(storage)?;
            if self.selected_audio.map(i64::from) != Some(measured) {
                return Err(ApiError::conflict_code(
                    "subtitle_timing_audio_changed",
                    "This timing correction belongs to another audio track.",
                    json!({}),
                ));
            }
            let source: &str = row.try_get("source_track_key").map_err(storage)?;
            let digest: &str = row.try_get("source_content_sha256").map_err(storage)?;
            self.verify_timing_source(state, user, path, media, source, digest)
                .await?;
        }
        let codec: String = row.try_get("codec").map_err(storage)?;
        let extension = match codec.as_str() {
            "srt" => "srt",
            "webvtt" => "vtt",
            "ass" => "ass",
            "ssa" => "ssa",
            _ => return Err(missing()),
        };
        let stored_digest: String = row.try_get("content_sha256").map_err(storage)?;
        let content: Vec<u8> = row.try_get("content").map_err(storage)?;
        let cache = Path::new(&state.settings.extensions.storage_root)
            .join("playback-managed-subtitles-v1");
        let path = tokio::task::spawn_blocking(move || {
            let path = materialize(&cache, &stored_digest, extension, &content)?;
            std::fs::canonicalize(path)
        })
        .await
        .map_err(storage)?
        .map_err(storage)?;
        Ok(SubtitleStreamCapabilities {
            index: Some(index),
            external_id: Some(id.to_string()),
            codec: Some(codec),
            kind: SubtitleKind::Text,
            language: row.try_get("language").map_err(storage)?,
            title: row.try_get("title").map_err(storage)?,
            is_default: false,
            is_forced: row.try_get::<i64, _>("is_forced").map_err(storage)? != 0,
            is_hearing_impaired: row
                .try_get::<i64, _>("is_hearing_impaired")
                .map_err(storage)?
                != 0,
            external_path: Some(path.to_str().ok_or_else(missing)?.to_owned()),
        })
    }

    async fn verify_timing_source(
        &self,
        state: &AppState,
        user: &CurrentPrincipal,
        media_path: &str,
        media: &MediaCapabilities,
        source: &str,
        digest: &str,
    ) -> ApiResult<()> {
        let changed = || {
            ApiError::conflict_code(
                "subtitle_timing_source_changed",
                "The original subtitle changed. Analyze its timing again.",
                json!({}),
            )
        };
        match Track::parse(source).map_err(|_| changed())? {
            Track::Embedded(index) => {
                // An embedded subtitle shares the already-validated media revision.
                if !media
                    .subtitle_streams
                    .iter()
                    .any(|stream| stream.index == Some(index) && stream.external_id.is_none())
                {
                    return Err(changed());
                }
            }
            Track::Sidecar(id) => {
                let id = id.to_string();
                let sidecar = media
                    .subtitle_streams
                    .iter()
                    .find(|stream| stream.external_id.as_deref() == Some(id.as_str()))
                    .and_then(|stream| stream.external_path.as_deref())
                    .ok_or_else(changed)?;
                let path = canonical_sidecar_subtitle_path(media_path, sidecar)
                    .await
                    .map_err(|_| changed())?;
                let observed = bounded_digest(&path).await.map_err(|_| changed())?;
                if observed != digest {
                    return Err(changed());
                }
            }
            Track::Managed(id) => {
                let observed = sqlx::query_scalar::<_, String>(
                    "SELECT content_sha256 FROM playback_managed_subtitles
                     WHERE id=$1 AND home_id=$2 AND profile_id=$3 AND media_file_id=$4
                       AND media_revision=$5 AND item_type=$6 AND item_id=$7 AND source='provider'",
                )
                .bind(id.to_string())
                .bind(user.home_id.to_string())
                .bind(user.profile_id.to_string())
                .bind(&self.file_id)
                .bind(&self.revision)
                .bind(self.item_type)
                .bind(&self.item_id)
                .fetch_optional(&state.db_pool)
                .await
                .map_err(storage)?;
                if observed.as_deref() != Some(digest) {
                    return Err(changed());
                }
            }
            Track::Off => return Err(changed()),
        }
        Ok(())
    }
}

async fn bounded_digest(path: &Path) -> std::io::Result<String> {
    let metadata = tokio::fs::metadata(path).await?;
    if !metadata.is_file() || metadata.len() > MAX_BYTES as u64 {
        return Err(std::io::Error::other("invalid original subtitle"));
    }
    let mut reader = tokio::fs::File::open(path)
        .await?
        .take(MAX_BYTES as u64 + 1);
    let mut buffer = [0; 16 * 1024];
    let mut count = 0_u64;
    let mut digest = Sha256::new();
    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        count += read as u64;
        if count > MAX_BYTES as u64 {
            return Err(std::io::Error::other("invalid original subtitle"));
        }
        digest.update(&buffer[..read]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn materialize(
    cache: &Path,
    expected: &str,
    extension: &str,
    content: &[u8],
) -> std::io::Result<PathBuf> {
    if expected != format!("{:x}", Sha256::digest(content)) {
        return Err(std::io::Error::other("managed subtitle content changed"));
    }
    std::fs::create_dir_all(cache)?;
    if !std::fs::symlink_metadata(cache)?.is_dir() {
        return Err(std::io::Error::other("invalid managed subtitle storage"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(cache, std::fs::Permissions::from_mode(0o700))?;
    }
    let path = cache.join(format!("{expected}.{extension}"));
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.is_file() && metadata.len() == content.len() as u64 => {
            if std::fs::read(&path)? == content {
                return Ok(path);
            }
            return Err(std::io::Error::other("invalid cached subtitle content"));
        }
        Ok(_) => return Err(std::io::Error::other("invalid cached subtitle path")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut temp = tempfile::NamedTempFile::new_in(cache)?;
    temp.write_all(content)?;
    temp.flush()?;
    match temp.persist_noclobber(&path) {
        Ok(_) => Ok(path),
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
            let metadata = std::fs::symlink_metadata(&path)?;
            if metadata.is_file()
                && metadata.len() == content.len() as u64
                && std::fs::read(&path)? == content
            {
                Ok(path)
            } else {
                Err(std::io::Error::other("invalid cached subtitle content"))
            }
        }
        Err(error) => Err(error.error),
    }
}

fn missing() -> ApiError {
    ApiError::not_found("subtitle track is unavailable")
}

fn stale() -> ApiError {
    ApiError::conflict_code(
        "subtitle_switch_stale",
        "Playback changed before subtitles could be switched.",
        json!({}),
    )
}

pub(crate) async fn select(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    RoutePath(id): RoutePath<Uuid>,
    relay: Option<Extension<RelayTransport>>,
    headers: HeaderMap,
    Json(request): Json<Select>,
) -> ApiResult<Response> {
    if !state.settings.playback.conveniences.tracks_enabled() {
        return Err(missing());
    }
    family_mutation_transport(&state, &principal, &headers, true)?;
    let track = Track::parse(&request.track_id)?;
    if request.audio_stream_index.is_some_and(|index| index < 0) {
        return Err(ApiError::bad_request("invalid audio stream index"));
    }
    if !is_revision(&request.media_revision)
        || !request.position_seconds.is_finite()
        || request.position_seconds < 0.0
        || request.position_seconds > i32::MAX as f64
    {
        return Err(ApiError::bad_request(
            "invalid playback revision or position",
        ));
    }
    let media = source(&state, &principal, id).await?;
    let prior_grant: Option<String> = media.session.try_get("relay_grant_id").map_err(storage)?;
    let current_grant = relay.as_ref().map(|relay| relay.grant_id.to_string());
    if prior_grant != current_grant || media.revision != request.media_revision {
        return Err(stale());
    }
    if media.relay && matches!(track, Track::Managed(_)) {
        return Err(missing());
    }
    if media
        .duration
        .is_some_and(|duration| request.position_seconds > duration)
    {
        return Err(ApiError::bad_request("invalid playback position"));
    }
    let (item_type, item_id) = media.item()?;
    let plan = media.plan().ok_or_else(stale)?;
    let audio_override = if plan.mode == PlaybackMode::DirectPlay {
        request.audio_stream_index
    } else {
        None
    };
    let selected_audio = audio_override.or(plan.selected_audio_track);
    let prior: String = media
        .session
        .try_get("playback_plan_json")
        .map_err(storage)?;
    let prior: Value = serde_json::from_str(&prior).map_err(storage)?;
    let original_caps: Option<String> = media
        .session
        .try_get("client_capabilities")
        .map_err(storage)?;
    let media_item_id = if item_type == "movie" {
        item_id.clone()
    } else {
        media
            .session
            .try_get::<Option<String>, _>("selected_series_id")
            .map_err(storage)?
            .ok_or_else(stale)?
    };
    let request_body = PlayRequest {
        media_item_id,
        preferred_file_id: None,
        preferred_episode_id: (item_type == "episode").then(|| item_id.clone()),
        network_type: media.session.try_get("network_type").map_err(storage)?,
        share_id: media.session.try_get("share_id").map_err(storage)?,
        client_capabilities: original_caps
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(storage)?,
        audio_stream_index: selected_audio,
        subtitle_stream_index: None,
        subtitle_mode: Some(
            if matches!(track, Track::Off) {
                "off"
            } else {
                "track"
            }
            .to_owned(),
        ),
        preferred_subtitle_language: None,
        preferred_subtitle_title: None,
        start_position_seconds: Some(request.position_seconds),
    };
    let replacement = SubtitleReplacement {
        prepare_bitmap: request.prepare_bitmap,
        previous: id,
        file_id: media.file_id,
        revision: media.revision,
        paused: request.paused,
        prior_bitrate_cap: prior
            .pointer("/client_profile/max_bitrate_bps")
            .and_then(Value::as_i64),
        prior_remote_bitrate_cap: prior
            .pointer("/remote_policy/max_remote_bitrate_bps")
            .and_then(Value::as_i64),
        item_type,
        item_id,
        track,
        previous_hls: plan.mode.is_hls_producing(),
        audio_override,
        selected_audio,
    };
    let playback = play_inner(
        state,
        headers,
        principal,
        relay,
        request_body,
        Some(replacement),
    )
    .await?;
    Ok((private(), playback).into_response())
}
