use std::{
    collections::HashMap,
    path::Path,
    process::Stdio,
    sync::Mutex,
    time::{Duration, Instant},
};

use axum::{
    Json,
    extract::{Path as RoutePath, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::{Row, any::AnyRow};
use tokio::{io::AsyncReadExt, process::Command};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::super::{Binding, canonical_sidecar_subtitle_path, family_mutation_transport};
use super::{Source, private, source, storage};
use crate::{
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
    },
    playback::{
        conveniences::{
            alignment::{
                self, Alignment, AlignmentError, SubtitleFormat, TimingSample, TimingTransform,
            },
            is_revision, media_revision,
        },
        plan::PlaybackMode,
        probe::{MediaCapabilities, ensure_media_file_probe},
    },
    state::AppState,
};

const MAX_JOBS: usize = 12;
const JOB_TTL: Duration = Duration::from_secs(600);
const CHECK_INTERVAL: Duration = Duration::from_secs(1);
const EXTRACTION_TIMEOUT: Duration = Duration::from_secs(25);
const MAX_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Default)]
pub(crate) struct TimingState {
    jobs: Mutex<HashMap<Uuid, Job>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Scope {
    session: Uuid,
    account: Uuid,
    home: Uuid,
    profile: Uuid,
    capability_revision: i64,
    selection_revision: i64,
}

impl Scope {
    fn of(principal: &CurrentPrincipal, session: Uuid) -> Self {
        Self {
            session,
            account: principal.account_session_id,
            home: principal.home_id,
            profile: principal.profile_id,
            capability_revision: principal.capability_revision,
            selection_revision: principal.profile_selection_revision,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TrackKey {
    Embedded(i32),
    Sidecar(Uuid),
    Managed(Uuid),
}

impl TrackKey {
    fn parse(key: &str) -> ApiResult<Self> {
        let invalid = || ApiError::bad_request("invalid subtitle track ID");
        if key.len() > 48 {
            return Err(invalid());
        }
        let (origin, value) = key.split_once(':').ok_or_else(invalid)?;
        match origin {
            "embedded" => {
                let index: i32 = value.parse().map_err(|_| invalid())?;
                if index < 0 || index.to_string() != value {
                    return Err(invalid());
                }
                Ok(Self::Embedded(index))
            }
            "sidecar" | "managed" => {
                let id = Uuid::parse_str(value).map_err(|_| invalid())?;
                if id.is_nil() {
                    return Err(invalid());
                }
                if origin == "sidecar" {
                    Ok(Self::Sidecar(id))
                } else {
                    Ok(Self::Managed(id))
                }
            }
            _ => Err(invalid()),
        }
    }

    fn key(self) -> String {
        match self {
            Self::Embedded(index) => format!("embedded:{index}"),
            Self::Sidecar(id) => format!("sidecar:{id}"),
            Self::Managed(id) => format!("managed:{id}"),
        }
    }
}

#[derive(Clone)]
struct Job {
    scope: Scope,
    file_id: String,
    item_type: &'static str,
    item_id: String,
    media_revision: String,
    track: TrackKey,
    audio_stream_index: i32,
    created: Instant,
    cancel: CancellationToken,
    phase: Phase,
}

impl Job {
    fn verify(&self, media: &Source) -> ApiResult<()> {
        let (item_type, item_id) = media.item()?;
        if self.file_id != media.file_id
            || self.media_revision != media.revision
            || self.item_type != item_type
            || self.item_id != item_id
            || audio_index(media, Some(self.audio_stream_index))? != self.audio_stream_index
        {
            return Err(stale());
        }
        Ok(())
    }
}

#[derive(Clone)]
enum Phase {
    Running,
    Ready(Ready),
    LowConfidence,
    Cancelled,
    Failed,
    Applying,
    Applied(Ready, Applied),
}

impl Phase {
    fn active(&self) -> bool {
        matches!(self, Self::Running | Self::Applying)
    }
}

#[derive(Clone)]
struct Ready {
    original: TrackKey,
    format: SubtitleFormat,
    digest: String,
    alignment: Alignment,
    samples: Vec<TimingSample>,
}

#[derive(Clone, Serialize)]
struct Applied {
    track_id: String,
    original_track_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Start {
    track_id: String,
    media_revision: String,
    audio_stream_index: Option<i32>,
}

#[derive(Serialize)]
struct Reply {
    id: Uuid,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    transform: Option<TimingTransform>,
    #[serde(skip_serializing_if = "Option::is_none")]
    confidence: Option<f64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    samples: Vec<TimingSample>,
}

impl Reply {
    fn new(id: Uuid, phase: Phase) -> Self {
        let (status, ready) = match phase {
            Phase::Running => ("running", None),
            Phase::Ready(value) => ("ready", Some(value)),
            Phase::LowConfidence => ("low_confidence", None),
            Phase::Cancelled => ("cancelled", None),
            Phase::Failed => ("failed", None),
            Phase::Applying => ("applying", None),
            Phase::Applied(value, _) => ("applied", Some(value)),
        };
        Self {
            id,
            status,
            transform: ready.as_ref().map(|ready| ready.alignment.transform),
            confidence: ready.as_ref().map(|ready| ready.alignment.confidence),
            samples: ready.map(|ready| ready.samples).unwrap_or_default(),
        }
    }
}

fn missing() -> ApiError {
    ApiError::not_found("subtitle timing job is unavailable")
}

fn track_unavailable() -> ApiError {
    ApiError::not_found("subtitle track is unavailable for timing")
}

fn stale() -> ApiError {
    ApiError::conflict_code(
        "subtitle_timing_stale",
        "Playback or subtitle timing changed.",
        json!({}),
    )
}

fn busy() -> ApiError {
    ApiError::conflict_code(
        "subtitle_timing_busy",
        "Subtitle timing analysis is busy.",
        json!({}),
    )
}

fn not_ready() -> ApiError {
    ApiError::conflict_code(
        "subtitle_timing_not_ready",
        "Subtitle timing is not ready to apply.",
        json!({}),
    )
}

impl TimingState {
    fn prune(jobs: &mut HashMap<Uuid, Job>) {
        jobs.retain(|_, job| {
            if matches!(job.phase, Phase::Applying) || job.created.elapsed() < JOB_TTL {
                true
            } else {
                job.cancel.cancel();
                false
            }
        });
    }

    fn register(&self, id: Uuid, job: Job) -> ApiResult<()> {
        let mut jobs = self.jobs.lock().expect("subtitle timing state");
        Self::prune(&mut jobs);
        if jobs.len() >= MAX_JOBS {
            let oldest = jobs
                .iter()
                .filter(|(_, job)| !job.phase.active())
                .min_by_key(|(_, job)| job.created)
                .map(|(id, _)| *id)
                .ok_or_else(busy)?;
            jobs.remove(&oldest);
        }
        jobs.insert(id, job);
        Ok(())
    }

    fn get(&self, scope: Scope, id: Uuid) -> ApiResult<Job> {
        let mut jobs = self.jobs.lock().expect("subtitle timing state");
        Self::prune(&mut jobs);
        jobs.get(&id)
            .filter(|job| job.scope == scope)
            .cloned()
            .ok_or_else(missing)
    }

    fn finish(&self, id: Uuid, phase: Phase) {
        let mut jobs = self.jobs.lock().expect("subtitle timing state");
        if let Some(job) = jobs.get_mut(&id)
            && matches!(job.phase, Phase::Running)
        {
            job.phase = phase;
        }
    }

    fn cancel(&self, scope: Scope, id: Uuid) -> ApiResult<Reply> {
        let mut jobs = self.jobs.lock().expect("subtitle timing state");
        Self::prune(&mut jobs);
        let job = jobs
            .get_mut(&id)
            .filter(|job| job.scope == scope)
            .ok_or_else(missing)?;
        if matches!(job.phase, Phase::Applying | Phase::Applied(..)) {
            return Err(stale());
        }
        job.cancel.cancel();
        job.phase = Phase::Cancelled;
        Ok(Reply::new(id, Phase::Cancelled))
    }

    fn claim(&self, scope: Scope, id: Uuid) -> ApiResult<Ready> {
        let mut jobs = self.jobs.lock().expect("subtitle timing state");
        Self::prune(&mut jobs);
        let job = jobs
            .get_mut(&id)
            .filter(|job| job.scope == scope)
            .ok_or_else(missing)?;
        let Phase::Ready(ready) = &job.phase else {
            return Err(not_ready());
        };
        let ready = ready.clone();
        job.phase = Phase::Applying;
        Ok(ready)
    }

    fn complete_apply(&self, id: Uuid, phase: Phase) {
        let mut jobs = self.jobs.lock().expect("subtitle timing state");
        if let Some(job) = jobs.get_mut(&id)
            && matches!(job.phase, Phase::Applying)
        {
            job.phase = phase;
        }
    }
}

fn enabled(state: &AppState) -> ApiResult<()> {
    if !state.settings.playback.conveniences.subtitle_sync_enabled {
        return Err(ApiError::not_found("subtitle timing is unavailable"));
    }
    Ok(())
}

fn audio_index(media: &Source, requested: Option<i32>) -> ApiResult<i32> {
    let plan = media.plan().ok_or_else(track_unavailable)?;
    let index = requested
        .or(plan.selected_audio_track)
        .ok_or_else(track_unavailable)?;
    if index < 0
        || (plan.mode != PlaybackMode::DirectPlay && plan.selected_audio_track != Some(index))
    {
        return Err(stale());
    }
    Ok(index)
}

pub(crate) async fn start(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    RoutePath(id): RoutePath<Uuid>,
    headers: HeaderMap,
    Json(body): Json<Start>,
) -> ApiResult<Response> {
    enabled(&state)?;
    family_mutation_transport(&state, &principal, &headers, true)?;
    let track = TrackKey::parse(&body.track_id)?;
    if !is_revision(&body.media_revision) {
        return Err(ApiError::bad_request("invalid media revision"));
    }
    let media = source(&state, &principal, id).await?;
    if media.revision != body.media_revision {
        return Err(stale());
    }
    if media.duration.is_some_and(|duration| duration < 18.0) {
        return Err(track_unavailable());
    }
    let audio_stream_index = audio_index(&media, body.audio_stream_index)?;
    let (item_type, item_id) = media.item()?;
    let permit = state
        .playback_conveniences
        .analysis_worker
        .clone()
        .try_acquire_owned()
        .map_err(|_| busy())?;
    let job_id = Uuid::new_v4();
    let job = Job {
        scope: Scope::of(&principal, id),
        file_id: media.file_id.clone(),
        item_type,
        item_id,
        media_revision: media.revision.clone(),
        track,
        audio_stream_index,
        created: Instant::now(),
        cancel: CancellationToken::new(),
        phase: Phase::Running,
    };
    state
        .playback_subtitle_timing
        .register(job_id, job.clone())?;
    tokio::spawn(async move {
        let _permit = permit;
        let processing = analyze(&state, &principal, &media, &job);
        let watch = async {
            loop {
                tokio::time::sleep(CHECK_INTERVAL).await;
                let current = source(&state, &principal, job.scope.session).await;
                if !current.is_ok_and(|current| job.verify(&current).is_ok()) {
                    job.cancel.cancel();
                    break;
                }
            }
        };
        let phase = tokio::select! {
            biased;
            _ = job.cancel.cancelled() => Phase::Cancelled,
            _ = watch => Phase::Cancelled,
            phase = processing => phase,
        };
        state.playback_subtitle_timing.finish(job_id, phase);
    });
    Ok((
        StatusCode::ACCEPTED,
        private(),
        Json(Reply::new(job_id, Phase::Running)),
    )
        .into_response())
}

pub(crate) async fn status(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    RoutePath((id, job_id)): RoutePath<(Uuid, Uuid)>,
) -> ApiResult<Response> {
    enabled(&state)?;
    let media = source(&state, &principal, id).await?;
    let job = state
        .playback_subtitle_timing
        .get(Scope::of(&principal, id), job_id)?;
    job.verify(&media)?;
    Ok((private(), Json(Reply::new(job_id, job.phase))).into_response())
}

pub(crate) async fn cancel(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    RoutePath((id, job_id)): RoutePath<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    enabled(&state)?;
    family_mutation_transport(&state, &principal, &headers, true)?;
    super::session(&state, &principal, id).await?;
    let reply = state
        .playback_subtitle_timing
        .cancel(Scope::of(&principal, id), job_id)?;
    Ok((private(), Json(reply)).into_response())
}

async fn analyze(
    state: &AppState,
    principal: &CurrentPrincipal,
    media: &Source,
    job: &Job,
) -> Phase {
    let result = async {
        let probe = exact_probe(state, media, job.audio_stream_index)
            .await
            .map_err(|_| AlignmentError::InvalidInput)?;
        let material = track_material(state, principal, media, job, &probe)
            .await
            .map_err(|_| AlignmentError::InvalidInput)?;
        let duration = probe
            .duration_seconds
            .or(media.duration)
            .ok_or(AlignmentError::InvalidInput)?;
        let alignment = alignment::align(
            &media.path,
            job.audio_stream_index,
            duration,
            &material.content,
            material.format,
            &job.cancel,
        )
        .await?;
        let samples = alignment::preview(&material.content, material.format, alignment.transform)?;
        let fresh = source(state, principal, job.scope.session)
            .await
            .map_err(|_| AlignmentError::Cancelled)?;
        job.verify(&fresh).map_err(|_| AlignmentError::Cancelled)?;
        Ok(Ready {
            original: material.original,
            format: material.format,
            digest: digest(&material.content),
            alignment,
            samples,
        })
    }
    .await;
    match result {
        Ok(ready) => Phase::Ready(ready),
        Err(AlignmentError::LowConfidence) => Phase::LowConfidence,
        Err(AlignmentError::Cancelled) => Phase::Cancelled,
        Err(_) => Phase::Failed,
    }
}

async fn exact_probe(state: &AppState, media: &Source, audio: i32) -> ApiResult<MediaCapabilities> {
    let path = media.path.to_str().ok_or_else(track_unavailable)?;
    let probe = ensure_media_file_probe(&state.db_pool, &media.file_id, path)
        .await
        .map_err(|_| track_unavailable())?;
    if !probe
        .audio_streams
        .iter()
        .any(|stream| stream.index == Some(audio))
    {
        return Err(track_unavailable());
    }
    Ok(probe)
}

#[derive(Default)]
struct Presentation {
    language: Option<String>,
    title: Option<String>,
    forced: bool,
    hearing_impaired: bool,
}

impl Presentation {
    fn from_row(row: &AnyRow) -> ApiResult<Self> {
        Ok(Self {
            language: row.try_get("language").map_err(storage)?,
            title: row.try_get("title").map_err(storage)?,
            forced: row.try_get::<i64, _>("is_forced").map_err(storage)? != 0,
            hearing_impaired: row
                .try_get::<i64, _>("is_hearing_impaired")
                .map_err(storage)?
                != 0,
        })
    }
}

struct Material {
    original: TrackKey,
    format: SubtitleFormat,
    presentation: Presentation,
    content: Vec<u8>,
}

async fn track_material(
    state: &AppState,
    principal: &CurrentPrincipal,
    media: &Source,
    job: &Job,
    probe: &MediaCapabilities,
) -> ApiResult<Material> {
    let mut key = job.track;
    for _ in 0..2 {
        return match key {
            TrackKey::Embedded(index) => {
                let track = probe
                    .subtitle_streams
                    .iter()
                    .find(|stream| stream.index == Some(index))
                    .ok_or_else(track_unavailable)?;
                let codec = track.codec.as_deref().ok_or_else(track_unavailable)?;
                let format = if codec == "mov_text" {
                    SubtitleFormat::Srt
                } else {
                    SubtitleFormat::from_extension(codec).ok_or_else(track_unavailable)?
                };
                let content = extract_embedded(&media.path, index, codec, format).await?;
                Ok(Material {
                    original: key,
                    format,
                    presentation: Presentation {
                        language: track.language.clone(),
                        title: track.title.clone(),
                        forced: track.is_forced,
                        hearing_impaired: track.is_hearing_impaired,
                    },
                    content,
                })
            }
            TrackKey::Sidecar(id) => load_sidecar(state, media, key, id).await,
            TrackKey::Managed(id) => {
                let row = sqlx::query(
                    "SELECT source_track_key,codec,language,title,content,
                       CAST(CASE WHEN is_forced THEN 1 ELSE 0 END AS BIGINT) AS is_forced,
                       CAST(CASE WHEN is_hearing_impaired THEN 1 ELSE 0 END AS BIGINT) AS is_hearing_impaired
                     FROM playback_managed_subtitles
                     WHERE id=$1 AND home_id=$2 AND profile_id=$3 AND media_file_id=$4 AND media_revision=$5
                       AND item_type=$6 AND item_id=$7 AND length(content)<=$8",
                )
                .bind(id.to_string()).bind(principal.home_id.to_string()).bind(principal.profile_id.to_string())
                .bind(&media.file_id).bind(&media.revision).bind(job.item_type).bind(&job.item_id).bind(MAX_BYTES as i64)
                .fetch_optional(&state.db_pool).await.map_err(storage)?.ok_or_else(track_unavailable)?;
                if let Some(original) = row
                    .try_get::<Option<String>, _>("source_track_key")
                    .map_err(storage)?
                {
                    // New corrections always start at original cue times, even when a correction is active.
                    key = TrackKey::parse(&original).map_err(|_| track_unavailable())?;
                    continue;
                }
                let codec: String = row.try_get("codec").map_err(storage)?;
                let format =
                    SubtitleFormat::from_extension(&codec).ok_or_else(track_unavailable)?;
                let content: Vec<u8> = row.try_get("content").map_err(storage)?;
                Ok(Material {
                    original: key,
                    format,
                    presentation: Presentation::from_row(&row)?,
                    content,
                })
            }
        };
    }
    Err(track_unavailable())
}

async fn load_sidecar(
    state: &AppState,
    media: &Source,
    key: TrackKey,
    id: Uuid,
) -> ApiResult<Material> {
    let row = sqlx::query(
        "SELECT path,format,language,title,
           CAST(CASE WHEN is_forced THEN 1 ELSE 0 END AS BIGINT) AS is_forced,
           CAST(CASE WHEN is_hearing_impaired THEN 1 ELSE 0 END AS BIGINT) AS is_hearing_impaired
         FROM external_subtitles WHERE id=$1 AND media_file_id=$2",
    )
    .bind(id.to_string())
    .bind(&media.file_id)
    .fetch_optional(&state.db_pool)
    .await
    .map_err(storage)?
    .ok_or_else(track_unavailable)?;
    let raw: String = row.try_get("path").map_err(storage)?;
    let path =
        canonical_sidecar_subtitle_path(media.path.to_str().ok_or_else(track_unavailable)?, &raw)
            .await
            .map_err(|_| track_unavailable())?;
    let stored: Option<String> = row.try_get("format").map_err(storage)?;
    let declared = stored.as_deref().filter(|format| !format.trim().is_empty());
    let format = declared
        .or_else(|| path.extension().and_then(|ext| ext.to_str()))
        .and_then(SubtitleFormat::from_extension)
        .ok_or_else(track_unavailable)?;
    let metadata = tokio::fs::metadata(&path)
        .await
        .map_err(|_| track_unavailable())?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_BYTES {
        return Err(track_unavailable());
    }
    let file = tokio::fs::File::open(&path)
        .await
        .map_err(|_| track_unavailable())?;
    let mut content = Vec::new();
    file.take(MAX_BYTES + 1)
        .read_to_end(&mut content)
        .await
        .map_err(|_| track_unavailable())?;
    if content.is_empty() || content.len() as u64 > MAX_BYTES {
        return Err(track_unavailable());
    }
    Ok(Material {
        original: key,
        format,
        presentation: Presentation::from_row(&row)?,
        content,
    })
}

fn codec(format: SubtitleFormat) -> &'static str {
    match format {
        SubtitleFormat::Srt => "srt",
        SubtitleFormat::Webvtt => "webvtt",
        SubtitleFormat::Ass => "ass",
        SubtitleFormat::Ssa => "ssa",
    }
}

async fn extract_embedded(
    path: &Path,
    index: i32,
    source_codec: &str,
    format: SubtitleFormat,
) -> ApiResult<Vec<u8>> {
    let muxer = if format == SubtitleFormat::Ssa {
        "ass"
    } else {
        codec(format)
    };
    let output_codec = if source_codec == "mov_text" {
        "srt"
    } else {
        "copy"
    };
    let extract = async {
        let mut child = Command::new("ffmpeg")
            .args([
                "-hide_banner",
                "-nostdin",
                "-loglevel",
                "error",
                "-protocol_whitelist",
                "file,pipe",
                "-threads",
                "1",
                "-i",
            ])
            .arg(path)
            .arg("-map")
            .arg(format!("0:{index}"))
            .args([
                "-vn",
                "-an",
                "-dn",
                "-c:s",
                output_codec,
                "-f",
                muxer,
                "pipe:1",
            ])
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| track_unavailable())?;
        let stdout = child.stdout.take().ok_or_else(track_unavailable)?;
        let mut content = Vec::new();
        stdout
            .take(MAX_BYTES + 1)
            .read_to_end(&mut content)
            .await
            .map_err(|_| track_unavailable())?;
        if content.len() as u64 > MAX_BYTES {
            child.kill().await.ok();
            return Err(track_unavailable());
        }
        if !child
            .wait()
            .await
            .map_err(|_| track_unavailable())?
            .success()
            || content.is_empty()
        {
            return Err(track_unavailable());
        }
        Ok(content)
    };
    tokio::time::timeout(EXTRACTION_TIMEOUT, extract)
        .await
        .map_err(|_| track_unavailable())?
}

fn digest(content: &[u8]) -> String {
    format!("{:x}", Sha256::digest(content))
}

pub(crate) async fn apply(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    RoutePath((id, job_id)): RoutePath<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    enabled(&state)?;
    family_mutation_transport(&state, &principal, &headers, true)?;
    let media = source(&state, &principal, id).await?;
    let scope = Scope::of(&principal, id);
    let timing = &state.playback_subtitle_timing;
    let job = timing.get(scope, job_id)?;
    job.verify(&media)?;
    if let Phase::Applied(_, applied) = job.phase.clone() {
        return Ok((private(), Json(applied)).into_response());
    }
    let _permit = state
        .playback_conveniences
        .analysis_worker
        .clone()
        .try_acquire_owned()
        .map_err(|_| busy())?;
    let ready = timing.claim(scope, job_id)?;
    let mut claim = ApplyClaim {
        timing,
        job_id,
        ready: Some(ready.clone()),
    };
    let result = persist(&state, &principal, &media, &job, job_id, &ready).await?;
    timing.complete_apply(job_id, Phase::Applied(ready, result.clone()));
    claim.ready = None;
    Ok((private(), Json(result)).into_response())
}

struct ApplyClaim<'a> {
    timing: &'a TimingState,
    job_id: Uuid,
    ready: Option<Ready>,
}

impl Drop for ApplyClaim<'_> {
    fn drop(&mut self) {
        if let Some(ready) = self.ready.take() {
            self.timing.complete_apply(self.job_id, Phase::Ready(ready));
        }
    }
}

async fn persist(
    state: &AppState,
    principal: &CurrentPrincipal,
    media: &Source,
    job: &Job,
    job_id: Uuid,
    ready: &Ready,
) -> ApiResult<Applied> {
    let probe = exact_probe(state, media, job.audio_stream_index).await?;
    let material = track_material(state, principal, media, job, &probe).await?;
    if material.original != ready.original
        || material.format != ready.format
        || digest(&material.content) != ready.digest
    {
        return Err(stale());
    }
    let fresh = source(state, principal, job.scope.session).await?;
    job.verify(&fresh)?;
    let original_track_id = ready.original.key();
    if ready.alignment.transform == TimingTransform::IDENTITY {
        return Ok(Applied {
            track_id: original_track_id.clone(),
            original_track_id,
        });
    }
    let content = alignment::rewrite(&material.content, ready.format, ready.alignment.transform)
        .map_err(|_| track_unavailable())?;
    let binding = Binding::capture_session(state, principal).await?;
    let mut tx = state.db_pool.begin().await.map_err(storage)?;
    binding.lock(&mut tx).await?;
    let session = sqlx::query(
        "UPDATE playback_sessions SET id=id
         WHERE id=$1 AND state='active' AND media_file_id=$2 AND account_session_id=$3 AND profile_id=$4
           AND home_id=$5 AND capability_revision=$6 AND profile_selection_revision=$7
           AND (($8='movie' AND selected_item_type='movie' AND selected_item_id=$9)
              OR ($8='episode' AND selected_episode_id=$9))",
    ).bind(job.scope.session.to_string()).bind(&job.file_id).bind(job.scope.account.to_string()).bind(job.scope.profile.to_string())
        .bind(job.scope.home.to_string()).bind(job.scope.capability_revision).bind(job.scope.selection_revision).bind(job.item_type).bind(&job.item_id)
        .execute(&mut *tx).await.map_err(storage)?;
    if session.rows_affected() != 1 {
        return Err(stale());
    }
    let latest_path = sqlx::query_scalar::<_, String>(
        "SELECT path FROM media_files WHERE id=$1 AND scan_state='ok'",
    )
    .bind(&job.file_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(storage)?
    .ok_or_else(stale)?;
    if Path::new(&latest_path) != fresh.path
        || media_revision(&job.file_id, &fresh.path)
            .await
            .map_err(|_| stale())?
            != job.media_revision
    {
        return Err(stale());
    }
    let timing_json = serde_json::to_string(&ready.alignment.transform).map_err(storage)?;
    sqlx::query(
        "INSERT INTO playback_managed_subtitles
           (id,home_id,profile_id,media_file_id,media_revision,item_type,item_id,source,source_track_key,source_content_sha256,
            audio_stream_index,timing_json,codec,language,title,is_forced,is_hearing_impaired,content_sha256,content)
         VALUES ($1,$2,$3,$4,$5,$6,$7,'timing',$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
         ON CONFLICT(id) DO NOTHING",
    ).bind(job_id.to_string()).bind(job.scope.home.to_string()).bind(job.scope.profile.to_string())
        .bind(&job.file_id).bind(&job.media_revision).bind(job.item_type).bind(&job.item_id)
        .bind(&original_track_id).bind(&ready.digest).bind(i64::from(job.audio_stream_index)).bind(timing_json)
        .bind(codec(ready.format)).bind(material.presentation.language).bind(material.presentation.title)
        .bind(material.presentation.forced).bind(material.presentation.hearing_impaired).bind(digest(&content)).bind(content)
        .execute(&mut *tx).await.map_err(storage)?;
    tx.commit().await.map_err(storage)?;
    Ok(Applied {
        track_id: TrackKey::Managed(job_id).key(),
        original_track_id,
    })
}
