use std::{collections::VecDeque, path::Path, process::Stdio, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use tempfile::TempDir;
use tokio::{
    fs,
    sync::{Mutex, watch},
    time::{self, Instant},
};

use super::{PlaybackJobPlan, playback_temp_root};
use crate::playback::{
    conveniences::{background_tool, media_revision},
    plan::{PlaybackPlan, SubtitleBurnInMode},
    probe_bitmap_start,
};

const LEGACY_WAIT: Duration = Duration::from_secs(4);
const IDLE_LIMIT: Duration = Duration::from_secs(20);
const MAX_EXTRACTION_TIME: Duration = Duration::from_secs(30 * 60);
const FAILED_RETRY_DELAY: Duration = Duration::from_secs(30);
const MAX_TRACK_BYTES: u64 = 128 * 1024 * 1024;
const MAX_CACHED_TRACKS: usize = 4;
pub(super) const JOB_BITMAP_NAME: &str = "embedded-subtitle.mks";

pub(super) fn preparable_stream(plan: &PlaybackPlan) -> Option<i32> {
    // Matroska packet copy can share the video input clock. MPEG-TS may
    // normalize from a different first timestamp after mapping one stream.
    if plan.compatibility_report.source_container.as_deref() != Some("mkv") {
        return None;
    }
    let burn = plan.video_output.as_ref()?.burn_in.as_ref()?;
    (burn.mode == SubtitleBurnInMode::Image
        && burn.external_path.is_none()
        && matches!(
            burn.codec.as_str(),
            "hdmv_pgs_subtitle" | "pgs" | "dvd_subtitle" | "dvdsub" | "vobsub"
        ))
    .then_some(burn.stream_index)
}

#[derive(Default)]
pub(super) struct BitmapTracks {
    cache: Mutex<Cache>,
}

#[derive(Default)]
struct Cache {
    tracks: VecDeque<Arc<PreparedBitmap>>,
    active: Option<ActiveExtraction>,
    failed: VecDeque<(TrackKey, Instant)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TrackKey {
    source: String,
    file_id: String,
    revision: String,
    stream_index: i32,
}

impl TrackKey {
    async fn for_plan(
        source: &str,
        file_id: &str,
        seek_seconds: f32,
        plan: Option<&PlaybackPlan>,
    ) -> Result<Option<Self>> {
        let Some(stream_index) = plan
            .and_then(preparable_stream)
            .filter(|_| seek_seconds > 0.0)
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            source: source.to_owned(),
            file_id: file_id.to_owned(),
            revision: media_revision(file_id, Path::new(source))
                .await
                .context("checking embedded bitmap source revision")?,
            stream_index,
        }))
    }

    async fn verify_revision(&self) -> Result<()> {
        ensure!(
            media_revision(&self.file_id, Path::new(&self.source)).await? == self.revision,
            "embedded bitmap source changed during preparation"
        );
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct PreparedBitmap {
    key: TrackKey,
    directory: TempDir,
    start_micros: i64,
}

struct ActiveExtraction {
    key: TrackKey,
    interested_until: Instant,
    result: watch::Receiver<Option<Arc<PreparedBitmap>>>,
}

pub(super) enum Preparation {
    NotNeeded,
    Ready(Arc<PreparedBitmap>),
    Running(watch::Receiver<Option<Arc<PreparedBitmap>>>),
    Busy(watch::Receiver<Option<Arc<PreparedBitmap>>>),
    Unavailable,
}

impl BitmapTracks {
    pub(super) async fn request(
        self: &Arc<Self>,
        source: &str,
        file_id: &str,
        seek_seconds: f32,
        plan: Option<&PlaybackPlan>,
        interest: Duration,
    ) -> Preparation {
        let key = match TrackKey::for_plan(source, file_id, seek_seconds, plan).await {
            Ok(Some(key)) => key,
            Ok(None) => return Preparation::NotNeeded,
            Err(error) => {
                tracing::debug!(%error, "embedded bitmap source is unavailable");
                return Preparation::Unavailable;
            }
        };
        let mut cache = self.cache.lock().await;
        if let Some(index) = cache.tracks.iter().position(|track| track.key == key) {
            let track = cache
                .tracks
                .remove(index)
                .expect("cached bitmap track index");
            cache.tracks.push_back(track.clone());
            return Preparation::Ready(track);
        }
        let now = Instant::now();
        cache.failed.retain(|(_, until)| now < *until);
        if cache.failed.iter().any(|(failed, _)| failed == &key) {
            return Preparation::Unavailable;
        }
        let until = now + interest.min(IDLE_LIMIT);
        if let Some(active) = cache.active.as_mut() {
            if active.key != key {
                return Preparation::Busy(active.result.clone());
            }
            active.interested_until = active.interested_until.max(until);
            return Preparation::Running(active.result.clone());
        }

        let (sender, result) = watch::channel(None);
        cache.active = Some(ActiveExtraction {
            key: key.clone(),
            interested_until: until,
            result: result.clone(),
        });
        let worker = Arc::clone(self);
        tokio::spawn(async move {
            worker.extract(key, sender).await;
        });
        Preparation::Running(result)
    }

    async fn extract(&self, key: TrackKey, sender: watch::Sender<Option<Arc<PreparedBitmap>>>) {
        let result = tokio::select! {
            result = time::timeout(MAX_EXTRACTION_TIME, copy_track(&key)) => {
                Some(result.context("embedded bitmap extraction exceeded its time limit").and_then(|track| track))
            },
            _ = self.wait_until_idle() => None,
        };
        let mut cache = self.cache.lock().await;
        match result {
            Some(Ok(track)) => {
                let track = Arc::new(track);
                cache.tracks.push_back(track.clone());
                if cache.tracks.len() > MAX_CACHED_TRACKS {
                    cache.tracks.pop_front();
                }
                sender.send_replace(Some(track));
            }
            Some(Err(error)) => {
                tracing::debug!(%error, "embedded bitmap track preparation failed");
                cache
                    .failed
                    .push_back((key, Instant::now() + FAILED_RETRY_DELAY));
                if cache.failed.len() > MAX_CACHED_TRACKS {
                    cache.failed.pop_front();
                }
            }
            None => tracing::debug!("embedded bitmap track preparation lost viewer interest"),
        }
        cache.active = None;
    }

    async fn wait_until_idle(&self) {
        loop {
            let until = self
                .cache
                .lock()
                .await
                .active
                .as_ref()
                .map(|active| active.interested_until);
            match until {
                Some(until) if Instant::now() < until => time::sleep_until(until).await,
                _ => return,
            }
        }
    }

    pub(super) async fn legacy_prepare(
        self: &Arc<Self>,
        job: &PlaybackJobPlan,
        plan: Option<&PlaybackPlan>,
    ) -> Option<Arc<PreparedBitmap>> {
        let deadline = Instant::now() + LEGACY_WAIT;
        time::timeout_at(deadline, async {
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                match self
                    .request(
                        &job.media_path,
                        &job.media_file_id,
                        job.params.seek_seconds,
                        plan,
                        remaining,
                    )
                    .await
                {
                    Preparation::Ready(track) => return Some(track),
                    Preparation::Running(mut result) => {
                        return result
                            .wait_for(Option::is_some)
                            .await
                            .ok()
                            .and_then(|track| track.clone());
                    }
                    Preparation::Busy(mut other) => {
                        let _ = other.changed().await;
                    }
                    _ => return None,
                }
            }
        })
        .await
        .ok()
        .flatten()
    }
}

impl PreparedBitmap {
    pub(super) async fn validate(
        &self,
        job: &PlaybackJobPlan,
        plan: Option<&PlaybackPlan>,
    ) -> Result<()> {
        let key = TrackKey::for_plan(
            &job.media_path,
            &job.media_file_id,
            job.params.seek_seconds,
            plan,
        )
        .await?;
        ensure!(
            key.as_ref() == Some(&self.key),
            "prepared bitmap track no longer matches playback"
        );
        Ok(())
    }

    pub(super) async fn link_plan(
        &self,
        job: &PlaybackJobPlan,
        plan: &PlaybackPlan,
        job_directory: &Path,
    ) -> Result<PlaybackPlan> {
        self.validate(job, Some(plan)).await?;
        let target = job_directory.join(JOB_BITMAP_NAME);
        let target_path = target.to_str().context("invalid bitmap job path")?;
        fs::hard_link(self.directory.path().join(JOB_BITMAP_NAME), &target)
            .await
            .context("linking cached embedded bitmap track")?;

        let mut plan = plan.clone();
        let outputs = plan.video_output.iter_mut().chain(
            plan.adaptive_ladder
                .iter_mut()
                .flat_map(|ladder| ladder.rungs.iter_mut().map(|rung| &mut rung.video)),
        );
        for output in outputs {
            if let Some(subtitle) = output.burn_in.as_mut().filter(|subtitle| {
                subtitle.mode == SubtitleBurnInMode::Image
                    && subtitle.external_path.is_none()
                    && subtitle.stream_index == self.key.stream_index
            }) {
                subtitle.external_path = Some(target_path.to_owned());
                subtitle.external_start_micros = Some(self.start_micros);
            }
        }
        Ok(plan)
    }
}

async fn copy_track(key: &TrackKey) -> Result<PreparedBitmap> {
    let root = playback_temp_root();
    fs::create_dir_all(&root).await?;
    let directory = tempfile::Builder::new()
        .prefix("bitmap-")
        .tempdir_in(root)
        .context("creating embedded bitmap cache directory")?;
    let path = directory.path().join(JOB_BITMAP_NAME);
    // Keep all display sets and codec private data. The source format's
    // start time is the same origin used by the main FFmpeg input seek.
    let status = background_tool("ffmpeg")
        .args([
            "-hide_banner",
            "-nostdin",
            "-loglevel",
            "error",
            "-abort_on",
            "empty_output",
            "-copyts",
            "-start_at_zero",
            "-protocol_whitelist",
            "file",
            "-i",
        ])
        .arg(&key.source)
        .args([
            "-map",
            &format!("0:{}", key.stream_index),
            "-c:s",
            "copy",
            "-fs",
        ])
        .arg(MAX_TRACK_BYTES.to_string())
        .args(["-avoid_negative_ts", "disabled", "-f", "matroska"])
        .arg(&path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status()
        .await
        .context("extracting embedded bitmap packets")?;
    ensure!(status.success(), "could not copy embedded bitmap packets");
    ensure!(
        fs::metadata(&path).await?.len() < MAX_TRACK_BYTES,
        "embedded bitmap track exceeded the cache size limit"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).await?;
    }
    let start_micros = probe_bitmap_start(path.to_str().context("invalid bitmap path")?)
        .await
        .context("reading embedded bitmap clock")?;
    key.verify_revision().await?;
    Ok(PreparedBitmap {
        key: key.clone(),
        directory,
        start_micros,
    })
}
