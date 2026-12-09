use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

use sha2::{Digest, Sha256};
use tokio::{process::Command, sync::Semaphore};

pub(crate) mod alignment;
pub(crate) mod provider;
pub(crate) mod thumbnails;

pub(super) fn background_tool(program: &str) -> Command {
    #[cfg(unix)]
    {
        let mut command = Command::new("nice");
        command.args(["-n", "10", program]);
        command
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Threading::BELOW_NORMAL_PRIORITY_CLASS;
        let mut command = Command::new(program);
        command.creation_flags(BELOW_NORMAL_PRIORITY_CLASS);
        command
    }
}

const FAILURE_COOLDOWN: Duration = Duration::from_secs(60);
const MAX_FAILED_PREVIEWS: usize = 64;
const MAX_CACHED_PREVIEWS: usize = 96;
const MAX_CACHE_BYTES: u64 = 512 * 1024 * 1024;
const MAX_PREVIEW_BYTES: u64 = 20 * 1024 * 1024;

pub(crate) enum PreviewRequest {
    Pending,
    Unavailable,
}

pub(crate) struct Coordinator {
    preview_worker: Arc<Semaphore>,
    preview_failures: Mutex<HashMap<String, Instant>>,
    pub(crate) analysis_worker: Arc<Semaphore>,
}

impl Default for Coordinator {
    fn default() -> Self {
        Self {
            preview_worker: Arc::new(Semaphore::new(1)),
            preview_failures: Mutex::new(HashMap::new()),
            analysis_worker: Arc::new(Semaphore::new(1)),
        }
    }
}

impl Coordinator {
    pub(crate) fn request_preview(
        self: &Arc<Self>,
        media_path: PathBuf,
        duration: f64,
        cache_root: PathBuf,
        revision: String,
    ) -> PreviewRequest {
        if self
            .preview_failures
            .lock()
            .expect("preview failure cache")
            .get(&revision)
            .is_some_and(|failed| failed.elapsed() < FAILURE_COOLDOWN)
        {
            return PreviewRequest::Unavailable;
        }
        let Ok(permit) = self.preview_worker.clone().try_acquire_owned() else {
            return PreviewRequest::Pending;
        };

        let coordinator = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let output = cache_root.join(&revision);
            let already_ready = output.join(thumbnails::MANIFEST_FILENAME).is_file();
            if already_ready {
                return;
            }
            if let Err(error) = prune_cache(&cache_root, &output).await {
                tracing::warn!(%error, "could not prune timeline preview cache");
                coordinator.note_failure(revision);
                return;
            }
            if let Err(error) = thumbnails::generate(&media_path, duration, &output).await {
                tracing::debug!(%error, "timeline preview generation failed");
                coordinator.note_failure(revision);
            }
        });
        PreviewRequest::Pending
    }

    fn note_failure(&self, revision: String) {
        let mut failures = self.preview_failures.lock().expect("preview failure cache");
        failures.retain(|_, failed| failed.elapsed() < FAILURE_COOLDOWN);
        if failures.len() < MAX_FAILED_PREVIEWS {
            failures.insert(revision, Instant::now());
        }
    }
}

pub(crate) async fn media_revision(file_id: &str, path: &Path) -> std::io::Result<String> {
    let metadata = tokio::fs::metadata(path).await?;
    if !metadata.is_file() || metadata.len() == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "playback source is not a readable file",
        ));
    }
    let modified = metadata.modified()?;
    let modified = modified
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(std::io::Error::other)?;
    let digest = Sha256::new()
        .chain_update(b"elixir-playback-media-v1\0")
        .chain_update(file_id.as_bytes())
        .chain_update(metadata.len().to_le_bytes())
        .chain_update(modified.as_nanos().to_le_bytes())
        .finalize();
    Ok(format!("{digest:x}"))
}

pub(crate) fn is_revision(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

async fn prune_cache(root: &Path, output: &Path) -> std::io::Result<()> {
    tokio::fs::create_dir_all(root).await?;
    let mut entries = tokio::fs::read_dir(root).await?;
    let mut cached = Vec::new();
    let mut total_bytes = 0_u64;
    while let Some(entry) = entries.next_entry().await? {
        if entry.path() == output
            || !is_revision(&entry.file_name().to_string_lossy())
            || !entry.file_type().await?.is_dir()
        {
            continue;
        }
        let modified = entry
            .metadata()
            .await?
            .modified()
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let mut children = tokio::fs::read_dir(entry.path()).await?;
        let mut size = 0_u64;
        while let Some(file) = children.next_entry().await? {
            if file.file_type().await?.is_file() {
                size = size.saturating_add(file.metadata().await?.len());
            }
        }
        total_bytes = total_bytes.saturating_add(size);
        cached.push((modified, size, entry.path()));
    }
    cached.sort_unstable_by_key(|(modified, _, _)| *modified);
    let mut remaining = cached.len();
    for (_, bytes, path) in cached {
        if remaining < MAX_CACHED_PREVIEWS && total_bytes <= MAX_CACHE_BYTES - MAX_PREVIEW_BYTES {
            break;
        }
        tokio::fs::remove_dir_all(path).await?;
        remaining -= 1;
        total_bytes = total_bytes.saturating_sub(bytes);
    }
    Ok(())
}
