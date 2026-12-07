use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use chrono::Utc;
use serde::Serialize;
use sqlx::{AnyPool, Row};
use tokio::sync::{Mutex, watch};
use uuid::Uuid;

use crate::{
    config::Settings,
    db::models::MediaType,
    extensions::{MediaFileCandidate, build_candidate_from_path},
    library_catalog::{LibraryRoot, list_roots, seed_configured_root},
    media::ffprobe::MediaMetadata,
    runtime::RuntimePaths,
    state::AppState,
};

use super::local_folders::{LocalVideoFile, enumerate, physical_identity, probe_video, revalidate};
use super::{
    LIBRARY_IDENTITY_MUTATION_LOCK, acquire_library_identity_database_guard,
    build_classifier_pipeline, media_file_path_is_missing, refresh_episode_has_file_in_transaction,
    stored_file_authority_by_path,
};

const FILES_PER_BATCH: usize = 8;
const MAX_SCAN_PATHS: usize = 250_000;
const MAX_QUEUED_JOBS: usize = 16;
const RETAINED_JOBS: usize = 64;

pub(crate) fn protected_scan_paths(settings: &Settings) -> Vec<PathBuf> {
    let runtime = RuntimePaths::from_roots(
        &settings.extensions.storage_root,
        &settings.library.local_root,
    );
    vec![
        PathBuf::from(runtime.downloads_root),
        PathBuf::from(runtime.extensions_root),
        PathBuf::from(&settings.library.artwork_cache_dir),
        crate::playback::jobs::playback_temp_root(),
        PathBuf::from(crate::extensions::managed_paths::DOWNLOADS_ROOT),
    ]
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ScanStatus {
    Queued,
    Scanning,
    Complete,
    Partial,
    Failed,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct LibraryScanJob {
    id: Uuid,
    status: ScanStatus,
    root_ids: Vec<String>,
    files_seen: usize,
    files_indexed: usize,
    files_deferred: usize,
    issue: Option<&'static str>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct ScanOptions {
    force_metadata: bool,
    force_reclassify: bool,
    include_external_sources: bool,
}

struct ScanWork {
    roots: Vec<LibraryRoot>,
    options: ScanOptions,
    updates: watch::Sender<LibraryScanJob>,
}

#[derive(Default)]
struct ScanQueue {
    options: HashMap<Uuid, ScanOptions>,
    jobs: HashMap<Uuid, watch::Receiver<LibraryScanJob>>,
    queued: VecDeque<ScanWork>,
    finished: VecDeque<Uuid>,
    running: bool,
}

#[derive(Clone, Default)]
pub(crate) struct LibraryScanCoordinator {
    queue: Arc<Mutex<ScanQueue>>,
}

impl LibraryScanCoordinator {
    pub(crate) async fn enqueue(
        &self,
        state: AppState,
        roots: Vec<LibraryRoot>,
        force_metadata: bool,
        force_reclassify: bool,
    ) -> Result<LibraryScanJob> {
        let updates = self
            .schedule(
                state,
                roots,
                ScanOptions {
                    force_metadata,
                    force_reclassify,
                    include_external_sources: false,
                },
            )
            .await?;
        let job = updates.borrow().clone();
        Ok(job)
    }

    pub(crate) async fn status(&self, id: Uuid) -> Option<LibraryScanJob> {
        self.queue
            .lock()
            .await
            .jobs
            .get(&id)
            .map(|job| job.borrow().clone())
    }

    pub(super) async fn scan_all(
        &self,
        state: AppState,
        force_metadata: bool,
        force_reclassify: bool,
    ) -> Result<()> {
        seed_configured_root(
            &state.db_pool,
            Path::new(&state.settings.library.local_root),
        )
        .await?;
        let roots = list_roots(&state.db_pool).await?;
        let mut updates = self
            .schedule(
                state,
                roots,
                ScanOptions {
                    force_metadata,
                    force_reclassify,
                    include_external_sources: true,
                },
            )
            .await?;
        let result = updates
            .wait_for(|job| !matches!(job.status, ScanStatus::Queued | ScanStatus::Scanning))
            .await?;
        ensure!(result.status != ScanStatus::Failed, "library scan failed");
        Ok(())
    }

    async fn schedule(
        &self,
        state: AppState,
        mut roots: Vec<LibraryRoot>,
        options: ScanOptions,
    ) -> Result<watch::Receiver<LibraryScanJob>> {
        roots.sort_by(|a, b| a.id.cmp(&b.id));
        roots.dedup_by(|a, b| a.id == b.id);
        let root_ids: Vec<_> = roots.iter().map(|root| root.id.clone()).collect();
        let mut queue = self.queue.lock().await;
        if let Some(job) = queue.options.iter().find_map(|(id, active)| {
            let job = queue.jobs.get(id)?;
            (*active == options && job.borrow().root_ids == root_ids).then_some(job.clone())
        }) {
            return Ok(job);
        }
        ensure!(
            queue.queued.len() < MAX_QUEUED_JOBS,
            "library scan queue is full"
        );
        let id = Uuid::new_v4();
        let (updates, job) = watch::channel(LibraryScanJob {
            id,
            status: ScanStatus::Queued,
            root_ids,
            files_seen: 0,
            files_indexed: 0,
            files_deferred: 0,
            issue: None,
        });
        queue.options.insert(id, options);
        queue.jobs.insert(id, job.clone());
        queue.queued.push_back(ScanWork {
            roots,
            options,
            updates,
        });
        if !queue.running {
            queue.running = true;
            let coordinator = self.clone();
            tokio::spawn(async move { coordinator.run(state).await });
        }
        Ok(job)
    }

    async fn run(&self, state: AppState) {
        loop {
            let work = {
                let mut queue = self.queue.lock().await;
                match queue.queued.pop_front() {
                    Some(work) => work,
                    None => {
                        queue.running = false;
                        return;
                    }
                }
            };
            work.updates
                .send_modify(|job| job.status = ScanStatus::Scanning);
            match scan_folders(&state, &work).await {
                Ok(complete) => work.updates.send_modify(|job| {
                    job.status = if complete {
                        ScanStatus::Complete
                    } else {
                        ScanStatus::Partial
                    };
                    if !complete {
                        job.issue = Some("Some paths could not be indexed. Check folder status.");
                    }
                }),
                Err(error) => {
                    tracing::warn!(%error, "library folder scan failed");
                    let token = work.updates.borrow().id.to_string();
                    for root in &work.roots {
                        let _ = set_root_status(
                            &state.db_pool,
                            &root.id,
                            &token,
                            "failed",
                            Some("Scan could not finish."),
                        )
                        .await;
                    }
                    work.updates.send_modify(|job| {
                        job.status = ScanStatus::Failed;
                        job.issue = Some("Library scan could not finish.");
                    });
                }
            }
            let id = work.updates.borrow().id;
            let mut queue = self.queue.lock().await;
            queue.options.remove(&id);
            queue.finished.push_back(id);
            if queue.finished.len() > RETAINED_JOBS
                && let Some(old) = queue.finished.pop_front()
            {
                queue.jobs.remove(&old);
            }
        }
    }
}

#[derive(Clone, Debug)]
struct Observation {
    root_id: String,
    root_path: PathBuf,
    relative_path: String,
    media_type: String,
    custom: bool,
}

struct ScanEntry {
    file: LocalVideoFile,
    observations: Vec<Observation>,
}

#[derive(Default)]
struct ObservedAliases {
    paths: Arc<Vec<String>>,
    links: HashSet<(String, std::ffi::OsString)>,
}

fn group_aliases(
    entries: &BTreeMap<String, ScanEntry>,
    mut historical: HashMap<String, Vec<String>>,
    configured: &Path,
) -> HashMap<String, ObservedAliases> {
    let configured_canonical = configured.canonicalize().ok();
    let mut groups = HashMap::<String, ObservedAliases>::new();
    let mut parent_keys = HashMap::new();
    for (path, entry) in entries {
        let file = &entry.file;
        let key = file.physical_key.as_ref().unwrap_or(path);
        let group = groups.entry(key.clone()).or_default();
        let paths = Arc::make_mut(&mut group.paths);
        paths.push(path.clone());
        paths.extend(historical.remove(path).unwrap_or_default());
        if let Some(relative) = configured_canonical
            .as_ref()
            .and_then(|root| file.canonical_path.strip_prefix(root).ok())
            && let Some(spelling) = configured.join(relative).to_str()
            && spelling != path
        {
            paths.push(spelling.to_owned());
        }
        #[cfg(windows)]
        if let Some(spelling) = ordinary_windows_path(path) {
            paths.push(spelling);
        }
        if file.link_count.is_some_and(|count| count > 1)
            && let (Some(parent), Some(name)) = (
                file.canonical_path.parent(),
                file.canonical_path.file_name(),
            )
            && let Some(parent_key) = parent_keys
                .entry(parent)
                .or_insert_with(|| physical_identity(parent))
        {
            // Two mounts exposing the same directory entry account for only one hardlink.
            group.links.insert((parent_key.clone(), name.to_owned()));
        }
    }
    for group in groups.values_mut() {
        let paths = Arc::make_mut(&mut group.paths);
        paths.sort_unstable();
        paths.dedup();
    }
    groups
}

struct EnumeratedRoot {
    physical_id: Option<String>,
    complete: bool,
    deferred: bool,
}

async fn scan_folders(state: &AppState, work: &ScanWork) -> Result<bool> {
    let pool = &state.db_pool;
    let scan_id = work.updates.borrow().id.to_string();
    let exclusions = protected_scan_paths(&state.settings);
    let mut per_path = BTreeMap::<String, Vec<&LibraryRoot>>::new();
    for root in &work.roots {
        let claimed = sqlx::query(
            "UPDATE library_roots SET scan_token = $1, scan_status = 'scanning',
                                   scan_issue = NULL WHERE id = $2 AND path = $3",
        )
        .bind(&scan_id)
        .bind(&root.id)
        .bind(&root.path)
        .execute(pool)
        .await?
        .rows_affected();
        if claimed == 1 {
            per_path.entry(root.path.clone()).or_default().push(root);
        }
    }
    let mut entries = BTreeMap::<String, ScanEntry>::new();
    let mut walked_roots = HashMap::<String, EnumeratedRoot>::new();
    for (path, roots) in per_path {
        let folder = PathBuf::from(&path);
        let root_path = folder.clone();
        let excluded = exclusions.clone();
        let result = tokio::task::spawn_blocking(move || {
            let identity = physical_identity(&root_path);
            let scan = enumerate(&root_path, &excluded)?;
            ensure!(
                physical_identity(&root_path) == identity,
                "library root changed during scan"
            );
            Ok::<_, anyhow::Error>((identity, scan))
        })
        .await?;

        let (identity, scan) = match result {
            Ok(value) => value,
            Err(error) => {
                tracing::info!(%error, "library folder is unavailable");
                for root in roots {
                    set_root_status(
                        pool,
                        &root.id,
                        &scan_id,
                        "unavailable",
                        Some("Folder could not be read."),
                    )
                    .await?;
                }
                continue;
            }
        };
        let mut accepted = Vec::new();
        for root in roots {
            let previous = sqlx::query_scalar::<_, Option<String>>(
                "SELECT physical_id FROM library_roots WHERE id = $1 AND scan_token = $2",
            )
            .bind(&root.id)
            .bind(&scan_id)
            .fetch_optional(pool)
            .await?;
            let Some(previous) = previous else { continue };
            if previous.is_some() && previous != identity {
                set_root_status(
                    pool,
                    &root.id,
                    &scan_id,
                    "unavailable",
                    Some("The folder's drive or directory changed."),
                )
                .await?;
                continue;
            }
            walked_roots.insert(
                root.id.clone(),
                EnumeratedRoot {
                    physical_id: identity.clone(),
                    complete: scan.complete,
                    deferred: false,
                },
            );
            accepted.push(root);
        }
        if accepted.is_empty() {
            continue;
        }
        for file in scan.files {
            let Some(path) = file.canonical_path.to_str().map(str::to_owned) else {
                mark_deferred(
                    &mut walked_roots,
                    accepted.iter().map(|root| root.id.as_str()),
                );
                continue;
            };
            let relative = file
                .relative_path
                .iter()
                .map(|part| part.to_str())
                .collect::<Option<Vec<_>>>();
            let Some(relative) = relative else {
                mark_deferred(
                    &mut walked_roots,
                    accepted.iter().map(|root| root.id.as_str()),
                );
                continue;
            };
            if entries.len() >= MAX_SCAN_PATHS && !entries.contains_key(&path) {
                mark_deferred(
                    &mut walked_roots,
                    accepted.iter().map(|root| root.id.as_str()),
                );
                continue;
            }
            let relative_path = relative.join("/");
            let entry = entries.entry(path).or_insert_with(|| ScanEntry {
                file,
                observations: Vec::new(),
            });
            entry
                .observations
                .extend(accepted.iter().map(|root| Observation {
                    root_id: root.id.clone(),
                    root_path: folder.clone(),
                    relative_path: relative_path.clone(),
                    media_type: root.media_type.clone(),
                    custom: !matches!(root.library_id.as_str(), "movies" | "series" | "anime"),
                }));
        }
    }
    work.updates
        .send_modify(|job| job.files_seen = entries.len());
    let normal_paths = canonical_aliases(pool, &entries).await?;
    let alias_groups = group_aliases(
        &entries,
        normal_paths,
        Path::new(&state.settings.library.local_root),
    );
    let classifier = build_classifier_pipeline(Some(&state.settings.classifier));
    let matcher = state.anime_inference.matching_service();
    let mut entries = entries.into_iter();
    loop {
        let mut batch = FolderBatch {
            files: HashMap::new(),
            exclusions: &exclusions,
            scan_id: Some(&scan_id),
        };
        let mut candidates = Vec::new();
        let mut resolved = Vec::new();
        let mut pending = Vec::new();
        let mut physical_keys_in_batch = HashSet::new();
        for (path, entry) in entries.by_ref().take(FILES_PER_BATCH) {
            let observation = &entry.observations[0];
            if revalidate(&observation.root_path, &entry.file, &exclusions).is_err() {
                mark_entry_deferred(&mut walked_roots, work, &entry);
                continue;
            }
            let alias_key = entry.file.physical_key.as_ref();
            let group = &alias_groups[alias_key.unwrap_or(&path)];
            let aliases = Arc::clone(&group.paths);
            let exact = existing_file(pool, &path).await?;
            match known_alias(pool, &entry.file, &aliases, exact.as_deref()).await? {
                AliasMatch::Known(id) => {
                    resolved.push((entry, id));
                    continue;
                }
                AliasMatch::Deferred => {
                    mark_entry_deferred(&mut walked_roots, work, &entry);
                    continue;
                }
                AliasMatch::New => {}
            }
            if exact.is_none()
                && entry.file.link_count.is_some_and(|count| count > 1)
                && alias_key.is_none()
            {
                mark_entry_deferred(&mut walked_roots, work, &entry);
                continue;
            }
            if let Some(ref id) = exact {
                if scanner_protected(pool, &path).await? {
                    resolved.push((entry, id.clone()));
                    continue;
                }
                if !work.options.force_metadata
                    && !work.options.force_reclassify
                    && observation_is_current(pool, observation, &entry.file, id).await?
                {
                    resolved.push((entry, id.clone()));
                    continue;
                }
            } else if scanner_protected(pool, &path).await? {
                mark_entry_deferred(&mut walked_roots, work, &entry);
                continue;
            } else if let Some(key) = alias_key {
                if let Some(id) = stored_alias(pool, key).await? {
                    resolved.push((entry, id));
                    continue;
                }
                if physical_keys_in_batch.contains(key) {
                    pending.push((path, entry, aliases));
                    continue;
                }
                if entry
                    .file
                    .link_count
                    .is_some_and(|count| count > 1 && (group.links.len() as u64) < count)
                {
                    mark_entry_deferred(&mut walked_roots, work, &entry);
                    continue;
                }
            }

            let probe = match probe_video(&observation.root_path, &entry.file, &exclusions).await {
                Ok(Some(probe)) => probe,
                Ok(None) => {
                    // A supported extension alone is insufficient to publish a file.
                    if exact.is_some() {
                        mark_entry_deferred(&mut walked_roots, work, &entry);
                    }
                    continue;
                }
                Err(error) => {
                    tracing::debug!(%error, "library folder video probe failed");
                    mark_entry_deferred(&mut walked_roots, work, &entry);
                    continue;
                }
            };
            let Some(mut candidate) =
                build_candidate_from_path(Path::new(&path), false, preferred_kind(&entry)).await
            else {
                mark_entry_deferred(&mut walked_roots, work, &entry);
                continue;
            };
            candidate.files[0].size_bytes = Some(entry.file.size_bytes);
            if state.settings.library.hash_dedupe_enabled {
                candidate.files[0].hash = super::local_folders::fingerprint(
                    &observation.root_path,
                    &entry.file,
                    &exclusions,
                )
                .await
                .ok();
            }
            if let Some(key) = alias_key {
                physical_keys_in_batch.insert(key.clone());
            }
            batch.files.insert(
                path.clone(),
                BatchFile {
                    root: observation.root_path.clone(),
                    file: entry.file.clone(),
                    aliases: aliases.clone(),
                    root_ids: entry
                        .observations
                        .iter()
                        .map(|obs| obs.root_id.clone())
                        .collect(),
                    probe: Ok(probe),
                },
            );
            candidates.push(candidate);
            pending.push((path, entry, aliases));
        }
        if candidates.is_empty() && resolved.is_empty() && pending.is_empty() {
            // A batch can contain only skipped paths. Continue until the iterator is exhausted.
            if entries.len() == 0 {
                break;
            }
            continue;
        }
        for (entry, id) in resolved {
            if record_observations(pool, &scan_id, &entry, &id).await? {
                work.updates.send_modify(|job| job.files_indexed += 1);
            }
        }
        if !pending.is_empty() {
            // Publish the physical identity before acquisition can resolve this batch's files.
            let _guard = LIBRARY_IDENTITY_MUTATION_LOCK.lock().await;
            let _database_guard = acquire_library_identity_database_guard(pool).await?;
            super::run_scan_locked(
                pool,
                Some(&state.metadata),
                Some(&state.linkers),
                Some(&state.settings.classifier),
                Some(&state.artwork),
                &classifier,
                &matcher,
                candidates,
                work.options.force_metadata,
                work.options.force_reclassify,
                false,
                Some(&batch),
                false,
            )
            .await?;

            for (path, entry, aliases) in pending {
                let exact = existing_file(pool, &path).await?;
                let id = match known_alias(pool, &entry.file, &aliases, exact.as_deref()).await? {
                    AliasMatch::Known(id) => Some(id),
                    AliasMatch::Deferred => None,
                    AliasMatch::New if exact.is_some() => exact,
                    AliasMatch::New => {
                        if let Some(key) = entry.file.physical_key.as_deref() {
                            stored_alias(pool, key).await?
                        } else {
                            None
                        }
                    }
                };
                if let Some(id) = id {
                    if record_observations(pool, &scan_id, &entry, &id).await? {
                        work.updates.send_modify(|job| job.files_indexed += 1);
                    }
                } else {
                    mark_entry_deferred(&mut walked_roots, work, &entry);
                }
            }
        }
        tokio::task::yield_now().await;
    }

    let mut complete = walked_roots.len() == work.roots.len();
    for root in &work.roots {
        if let Some(walk) = walked_roots.remove(&root.id) {
            let root_path = Path::new(&root.path);
            let stable = physical_identity(root_path) == walk.physical_id;
            let mut root_complete = walk.complete && !walk.deferred && stable;
            if root_complete && let Some(identity) = walk.physical_id.as_deref() {
                root_complete =
                    reconcile_root(pool, &root.id, root_path, identity, &scan_id).await?;
            }
            let status = if root_complete { "complete" } else { "partial" };
            let issue =
                (!root_complete).then_some("Some paths could not be scanned or safely indexed.");
            sqlx::query(
                "UPDATE library_roots SET last_scan_at = $1, scan_status = $2, scan_issue = $3,
                 physical_id = COALESCE(physical_id, $4), scan_token = NULL WHERE id = $5 AND scan_token = $6",
            )
            .bind(Utc::now().to_rfc3339())
            .bind(status)
            .bind(issue)
            .bind(walk.physical_id)
            .bind(&root.id)
            .bind(&scan_id)
            .execute(pool)
            .await?;
            complete &= root_complete;
        }
    }
    if work.options.include_external_sources {
        let external = state.extensions.scan_external_sources().await?;
        if !external.is_empty() {
            super::run_scan(
                pool,
                Some(&state.metadata),
                Some(&state.linkers),
                Some(&state.settings.classifier),
                Some(&state.artwork),
                &classifier,
                &matcher,
                external,
                work.options.force_metadata,
                work.options.force_reclassify,
                state.settings.library.hash_dedupe_enabled,
                None,
                false,
            )
            .await?;
        }
    }
    Ok(complete)
}

fn preferred_kind(entry: &ScanEntry) -> Option<MediaType> {
    let mut kinds = entry
        .observations
        .iter()
        .filter(|row| row.custom)
        .map(|row| row.media_type.as_str());
    let kind = kinds.next()?;
    if !kinds.all(|other| other == kind) {
        return None;
    }
    match kind {
        "movie" => Some(MediaType::Movie),
        "series" => Some(MediaType::Series),
        "anime" => Some(MediaType::Anime),
        _ => None,
    }
}

fn mark_deferred<'a>(
    roots: &mut HashMap<String, EnumeratedRoot>,
    affected: impl Iterator<Item = &'a str>,
) {
    for id in affected {
        if let Some(root) = roots.get_mut(id) {
            root.deferred = true;
        }
    }
}

fn mark_entry_deferred(
    roots: &mut HashMap<String, EnumeratedRoot>,
    work: &ScanWork,
    entry: &ScanEntry,
) {
    mark_deferred(
        roots,
        entry.observations.iter().map(|obs| obs.root_id.as_str()),
    );
    work.updates.send_modify(|job| job.files_deferred += 1);
}

async fn set_root_status(
    pool: &AnyPool,
    id: &str,
    scan_id: &str,
    status: &str,
    issue: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE library_roots SET scan_status = $1, scan_issue = $2, scan_token = NULL
                 WHERE id = $3 AND scan_token = $4",
    )
    .bind(status)
    .bind(issue)
    .bind(id)
    .bind(scan_id)
    .execute(pool)
    .await?;
    Ok(())
}

async fn existing_file(pool: &AnyPool, path: &str) -> Result<Option<String>> {
    Ok(
        sqlx::query_scalar("SELECT id FROM media_files WHERE path = $1")
            .bind(path)
            .fetch_optional(pool)
            .await?,
    )
}

async fn scanner_protected(pool: &AnyPool, path: &str) -> Result<bool> {
    if stored_file_authority_by_path(pool, path).await?.is_some() {
        return Ok(true);
    }
    let claim: Option<i64> = sqlx::query_scalar(
        "SELECT CAST(1 AS BIGINT) FROM acquisition_import_file_links link
         JOIN acquisition_import_runs run ON run.import_run_id = link.import_run_id
         WHERE link.local_path = $1 AND link.state IN ('pending','blocked','imported')
           AND run.state NOT IN ('cancelled','failed') LIMIT 1",
    )
    .bind(path)
    .fetch_optional(pool)
    .await?;
    Ok(claim.is_some())
}

async fn discard_conflicting_hash(
    pool: &AnyPool,
    descriptor: &mut crate::extensions::FileDescriptor,
    batch_hashes: &mut HashMap<String, String>,
) -> Result<()> {
    if let Some(hash) = descriptor.hash.as_deref() {
        if let Some(assigned_path) = batch_hashes.get(hash) {
            if assigned_path != &descriptor.path {
                descriptor.hash = None;
            }
            return Ok(());
        }
        let collision: Option<i64> = sqlx::query_scalar(
            "SELECT CAST(1 AS BIGINT) FROM media_files WHERE hash = $1 AND path <> $2",
        )
        .bind(hash)
        .bind(&descriptor.path)
        .fetch_optional(pool)
        .await?;
        // The legacy hash covers only the leading bytes. It cannot authorize
        // merging a separate file or overwriting an existing file's metadata.
        if collision.is_some() {
            descriptor.hash = None;
        } else {
            batch_hashes.insert(hash.to_owned(), descriptor.path.clone());
        }
    }
    Ok(())
}

pub(super) async fn retain_external_writable(
    pool: &AnyPool,
    candidates: Vec<MediaFileCandidate>,
) -> Result<Vec<MediaFileCandidate>> {
    let mut writable = Vec::new();
    let mut batch_hashes = HashMap::new();
    for mut candidate in candidates {
        let mut allowed = Vec::new();
        for mut descriptor in candidate.files {
            if !scanner_protected(pool, &descriptor.path).await? {
                discard_conflicting_hash(pool, &mut descriptor, &mut batch_hashes).await?;
                allowed.push(descriptor);
            }
        }
        if !allowed.is_empty() {
            candidate.files = allowed;
            writable.push(candidate);
        }
    }
    Ok(writable)
}

// Historical imports may store a different textual spelling of the same path,
// including Windows drive paths and configured roots reached through a symlink.
async fn canonical_aliases(
    pool: &AnyPool,
    entries: &BTreeMap<String, ScanEntry>,
) -> Result<HashMap<String, Vec<String>>> {
    if entries.is_empty() {
        return Ok(HashMap::new());
    }
    let paths: Vec<String> = sqlx::query_scalar(
        "SELECT path FROM media_files
         UNION SELECT local_path FROM acquisition_import_file_links
         WHERE local_path IS NOT NULL AND state IN ('pending','blocked','imported')",
    )
    .fetch_all(pool)
    .await?;
    let observed: std::collections::HashSet<_> = entries.keys().cloned().collect();
    let physical: HashMap<_, _> = entries
        .iter()
        .filter_map(|(path, entry)| Some((entry.file.physical_key.clone()?, path.clone())))
        .collect();
    Ok(tokio::task::spawn_blocking(move || {
        let mut aliases = HashMap::<String, Vec<String>>::new();
        for path in paths {
            if observed.contains(&path) {
                continue;
            }
            if let Ok(canonical) = Path::new(&path).canonicalize() {
                let target = canonical
                    .to_str()
                    .and_then(|canonical| observed.get(canonical))
                    .or_else(|| physical_identity(&canonical).and_then(|key| physical.get(&key)));
                if let Some(target) = target {
                    aliases.entry(target.clone()).or_default().push(path);
                }
            }
        }
        aliases
    })
    .await?)
}

#[cfg(windows)]
fn ordinary_windows_path(path: &str) -> Option<String> {
    if let Some(network) = path.strip_prefix(r"\\?\UNC\") {
        return Some(format!(r"\\{network}"));
    }
    path.strip_prefix(r"\\?\").map(str::to_owned)
}

enum AliasMatch {
    New,
    Known(String),
    Deferred,
}

async fn known_alias(
    pool: &AnyPool,
    file: &LocalVideoFile,
    aliases: &[String],
    exact: Option<&str>,
) -> Result<AliasMatch> {
    let mut found = None;
    for alias in aliases {
        let path = Path::new(alias);
        if path == file.canonical_path {
            continue;
        }
        let same_file = match file.physical_key.as_deref() {
            Some(key) => physical_identity(path).as_deref() == Some(key),
            None => path
                .canonicalize()
                .is_ok_and(|path| path == file.canonical_path),
        };
        if !same_file {
            continue;
        }
        if let Some(id) = existing_file(pool, alias).await? {
            if exact.is_some_and(|previous| previous != id)
                || found.as_ref().is_some_and(|previous| previous != &id)
            {
                return Ok(AliasMatch::Deferred);
            }
            found = Some(id);
        } else if scanner_protected(pool, alias).await? {
            return Ok(AliasMatch::Deferred);
        }
    }
    Ok(if exact.is_some() {
        AliasMatch::New
    } else {
        found.map_or(AliasMatch::New, AliasMatch::Known)
    })
}

async fn root_is_current(
    pool: &AnyPool,
    scan_id: Option<&str>,
    root_ids: &[String],
) -> Result<bool> {
    let Some(scan_id) = scan_id else {
        return Ok(true);
    };
    for root_id in root_ids {
        let found: Option<i64> = sqlx::query_scalar(
            "SELECT CAST(1 AS BIGINT) FROM library_roots WHERE id = $1 AND scan_token = $2",
        )
        .bind(root_id)
        .bind(scan_id)
        .fetch_optional(pool)
        .await?;
        if found.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn stored_alias(pool: &AnyPool, physical_key: &str) -> Result<Option<String>> {
    let mut rows = sqlx::query(
        "SELECT DISTINCT mf.id, mf.path FROM library_root_files observed
         JOIN media_files mf ON mf.id = observed.media_file_id WHERE observed.physical_id = $1",
    )
    .bind(physical_key)
    .fetch_all(pool)
    .await?;
    rows.retain(|row| {
        physical_identity(Path::new(row.get::<&str, _>("path"))).as_deref() == Some(physical_key)
    });
    Ok(match rows.as_slice() {
        [row] => Some(row.get("id")),
        _ => None,
    })
}

async fn observation_is_current(
    pool: &AnyPool,
    obs: &Observation,
    file: &LocalVideoFile,
    id: &str,
) -> Result<bool> {
    let Some(mtime) = file.modified_ns else {
        return Ok(false);
    };
    let matches: Option<i64> = sqlx::query_scalar(
        "SELECT CAST(1 AS BIGINT) FROM library_root_files observed
         JOIN media_files mf ON mf.id = observed.media_file_id
         WHERE observed.root_id = $1 AND observed.relative_path = $2 AND observed.media_file_id = $3
           AND observed.observed_size = $4 AND observed.observed_mtime_ns = $5 AND mf.scan_state = 'ok'
           AND (CAST($6 AS TEXT) IS NULL OR observed.physical_id = $6)",
    ).bind(&obs.root_id).bind(&obs.relative_path).bind(id).bind(file.size_bytes).bind(mtime)
        .bind(file.physical_key.as_deref())
        .fetch_optional(pool).await?;
    Ok(matches.is_some())
}

async fn hold_current_root(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    root_id: &str,
    scan_id: &str,
) -> Result<bool> {
    // The no-op update locks this row on both databases. Checking the token in
    // an observation query alone can read a PostgreSQL snapshot from before a
    // competing scanner claimed the root.
    let touched = sqlx::query(
        "UPDATE library_roots SET scan_token = scan_token WHERE id = $1 AND scan_token = $2",
    )
    .bind(root_id)
    .bind(scan_id)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(touched == 1)
}

async fn record_observations(
    pool: &AnyPool,
    scan_id: &str,
    entry: &ScanEntry,
    file_id: &str,
) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let mut recorded = false;
    let mut observations: Vec<_> = entry.observations.iter().collect();
    observations.sort_by(|a, b| a.root_id.cmp(&b.root_id));
    for obs in observations {
        if !hold_current_root(&mut tx, &obs.root_id, scan_id).await? {
            continue;
        }
        let written = sqlx::query(
            "INSERT INTO library_root_files(root_id,relative_path,media_file_id,physical_id,seen_scan_id,observed_size,observed_mtime_ns)
             SELECT $1,$2,f.id,$3,$4,$5,$6 FROM media_files f WHERE f.id = $7
             ON CONFLICT(root_id,relative_path) DO UPDATE SET
               media_file_id = excluded.media_file_id, physical_id = excluded.physical_id,
               seen_scan_id = excluded.seen_scan_id, observed_size = excluded.observed_size,
               observed_mtime_ns = excluded.observed_mtime_ns",
        ).bind(&obs.root_id).bind(&obs.relative_path).bind(&entry.file.physical_key).bind(scan_id)
            .bind(entry.file.size_bytes).bind(entry.file.modified_ns).bind(file_id)
            .execute(&mut *tx).await?.rows_affected();
        recorded |= written > 0;
    }
    tx.commit().await?;
    Ok(recorded)
}

async fn reconcile_root(
    pool: &AnyPool,
    root_id: &str,
    root_path: &Path,
    root_identity: &str,
    scan_id: &str,
) -> Result<bool> {
    #[derive(sqlx::FromRow)]
    struct StaleObservation {
        id: String,
        path: String,
        relative_path: String,
        physical_id: Option<String>,
    }
    let stale = sqlx::query_as::<_, StaleObservation>(
        "SELECT mf.id, mf.path, observed.relative_path, observed.physical_id
         FROM library_root_files observed JOIN media_files mf ON mf.id = observed.media_file_id
         WHERE observed.root_id = $1 AND observed.seen_scan_id <> $2
           AND EXISTS (SELECT 1 FROM library_roots WHERE id = $1 AND scan_token = $2)",
    )
    .bind(root_id)
    .bind(scan_id)
    .fetch_all(pool)
    .await?;
    let root_is_online = || physical_identity(root_path).as_deref() == Some(root_identity);
    if stale.is_empty() {
        let mut tx = pool.begin().await?;
        let current = hold_current_root(&mut tx, root_id, scan_id).await? && root_is_online();
        tx.commit().await?;
        return Ok(current);
    }

    // Preflight before changing any observations. A nested volume may have vanished while
    // the registered root itself still exists on the same disk.
    let root = root_path.to_owned();
    let (complete, stale) = tokio::task::spawn_blocking(move || {
        let complete = stale.iter().all(|row| {
            super::local_folders::observation_volume_online(
                &root,
                Path::new(&row.relative_path),
                row.physical_id.as_deref(),
            )
        });
        (complete, stale)
    })
    .await?;
    if !complete {
        return Ok(false);
    }

    for row in stale {
        let relative = Path::new(&row.relative_path);
        let volume_online = || {
            root_is_online()
                && super::local_folders::observation_volume_online(
                    root_path,
                    relative,
                    row.physical_id.as_deref(),
                )
        };
        // An alias is evidence for its own membership only. Changes to a playable file
        // require the shared identity guard and an authority check on its authoritative path.
        let may_mark_missing = root_path.join(relative) == Path::new(&row.path)
            && media_file_path_is_missing(&row.path).await;
        let _guards = if may_mark_missing {
            let process = LIBRARY_IDENTITY_MUTATION_LOCK.lock().await;
            let database = acquire_library_identity_database_guard(pool).await?;
            Some((database, process))
        } else {
            None
        };
        let mark_missing = may_mark_missing
            && !scanner_protected(pool, &row.path).await?
            && media_file_path_is_missing(&row.path).await;
        let mut tx = pool.begin().await?;
        if !hold_current_root(&mut tx, root_id, scan_id).await? || !volume_online() {
            tx.rollback().await?;
            return Ok(false);
        }
        let removed = sqlx::query(
            "DELETE FROM library_root_files WHERE root_id=$1 AND relative_path=$2
             AND media_file_id=$3 AND physical_id=$4 AND seen_scan_id<>$5",
        )
        .bind(root_id)
        .bind(&row.relative_path)
        .bind(&row.id)
        .bind(row.physical_id.as_deref())
        .bind(scan_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if removed == 1 && mark_missing {
            let changed = sqlx::query(
                "UPDATE media_files SET scan_state='missing' WHERE id=$1 AND path=$2 AND scan_state='ok'",
            ).bind(&row.id).bind(&row.path).execute(&mut *tx).await?.rows_affected();
            if changed == 1 {
                let episodes: Vec<String> = sqlx::query_scalar(
                    "SELECT episode_id FROM episode_files WHERE media_file_id=$1",
                )
                .bind(&row.id)
                .fetch_all(&mut *tx)
                .await?;
                for episode in episodes {
                    refresh_episode_has_file_in_transaction(&mut tx, &episode).await?;
                }
            }
        }
        if !volume_online() {
            tx.rollback().await?;
            return Ok(false);
        }
        tx.commit().await?;
    }
    Ok(true)
}

struct BatchFile {
    root: PathBuf,
    file: LocalVideoFile,
    aliases: Arc<Vec<String>>,
    root_ids: Vec<String>,
    probe: std::result::Result<MediaMetadata, String>,
}

pub(super) struct FolderBatch<'a> {
    files: HashMap<String, BatchFile>,
    exclusions: &'a [PathBuf],
    scan_id: Option<&'a str>,
}

impl FolderBatch<'_> {
    pub(super) fn probe_for(
        &self,
        path: &str,
    ) -> Result<&std::result::Result<MediaMetadata, String>> {
        Ok(&self
            .files
            .get(path)
            .context("folder candidate has no validated media probe")?
            .probe)
    }

    async fn can_publish(&self, pool: &AnyPool, path: &str) -> Result<bool> {
        let Some(checked) = self.files.get(path) else {
            return Ok(false);
        };
        if revalidate(&checked.root, &checked.file, self.exclusions).is_err()
            || scanner_protected(pool, path).await?
            || !root_is_current(pool, self.scan_id, &checked.root_ids).await?
        {
            return Ok(false);
        }
        let exact = existing_file(pool, path).await?;
        Ok(matches!(
            known_alias(pool, &checked.file, &checked.aliases, exact.as_deref()).await?,
            AliasMatch::New
        ))
    }

    pub(super) async fn can_publish_candidate(
        &self,
        pool: &AnyPool,
        candidate: &super::AggregatedCandidate,
    ) -> Result<bool> {
        for file in &candidate.files {
            if !self.can_publish(pool, &file.descriptor.path).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) async fn retain_writable(
        &self,
        pool: &AnyPool,
        candidates: Vec<MediaFileCandidate>,
    ) -> Result<Vec<MediaFileCandidate>> {
        let mut writable = Vec::new();
        let mut batch_hashes = HashMap::new();
        for mut candidate in candidates {
            let mut allowed = Vec::new();
            for mut descriptor in candidate.files {
                if !self.can_publish(pool, &descriptor.path).await? {
                    continue;
                }
                discard_conflicting_hash(pool, &mut descriptor, &mut batch_hashes).await?;
                allowed.push(descriptor);
            }
            if !allowed.is_empty() {
                candidate.files = allowed;
                writable.push(candidate);
            }
        }
        Ok(writable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::DatabaseConfig,
        db::Database,
        extensions::ExternalIds,
        library::{
            AcquisitionLibraryImport, AcquisitionLibraryImportFile,
            ingest_acquisition_library_import,
        },
    };

    async fn fixture() -> Result<(Database, tempfile::TempDir, PathBuf)> {
        let database = Database::connect(&DatabaseConfig {
            url: "sqlite::memory:".into(),
            max_connections: 1,
            ..Default::default()
        })
        .await?;
        database.run_migrations().await?;
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?.join("library");
        std::fs::create_dir(&root)?;
        Ok((database, temp, root))
    }

    async fn mark_fixture_as_acquired(pool: &AnyPool, item: Uuid) -> Result<()> {
        // An authority-less import already creates the primary legacy ownership.
        // Set that fixture row to acquisition authority instead of inserting a
        // second primary owner, which the production schema correctly rejects.
        let updated = sqlx::query(
            "UPDATE media_ownerships SET owner_type = 'acquisition'
             WHERE media_item_id = $1 AND owner_role = 'primary' AND active = 1",
        )
        .bind(item.to_string())
        .execute(pool)
        .await?
        .rows_affected();
        assert_eq!(updated, 1);
        Ok(())
    }

    fn folder_batch(root: &Path, file: LocalVideoFile) -> FolderBatch<'static> {
        FolderBatch {
            exclusions: &[],
            scan_id: None,
            files: HashMap::from([(
                file.canonical_path.to_str().unwrap().to_owned(),
                BatchFile {
                    root: root.to_path_buf(),
                    file,
                    aliases: Arc::default(),
                    root_ids: Vec::new(),
                    probe: Ok(MediaMetadata {
                        duration_seconds: Some(600),
                        ..Default::default()
                    }),
                },
            )]),
        }
    }

    #[tokio::test]
    async fn separate_backup_files_with_the_same_hash_survive_their_first_batch() -> Result<()> {
        let (db, _temp, root) = fixture().await?;
        std::fs::create_dir(root.join("backup"))?;
        for path in ["Archive.2024.mkv", "backup/Archive.2024.mkv"] {
            std::fs::write(root.join(path), b"identical bytes in separate files")?;
        }
        let mut batch = FolderBatch {
            files: HashMap::new(),
            exclusions: &[],
            scan_id: None,
        };
        let mut candidates = Vec::new();
        for file in enumerate(&root, &[])?.files {
            candidates.push(
                build_candidate_from_path(&file.canonical_path, true, Some(MediaType::Movie))
                    .await
                    .context("movie candidate")?,
            );
            batch.files.extend(folder_batch(&root, file).files);
        }
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0].files[0].hash, candidates[1].files[0].hash);
        let matcher = crate::anime_matching::AnimeMatchingService::disabled();
        let classifier = build_classifier_pipeline(None);
        super::super::run_scan(
            &db.pool,
            None,
            None,
            None,
            None,
            &classifier,
            &matcher,
            candidates,
            false,
            false,
            false,
            Some(&batch),
            false,
        )
        .await?;
        let counts =
            sqlx::query("SELECT COUNT(*) AS files, COUNT(hash) AS hashes FROM media_files")
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(counts.get::<i64, _>("files"), 2);
        assert_eq!(counts.get::<i64, _>("hashes"), 1);
        Ok(())
    }

    #[test]
    fn physical_group_includes_stored_spellings_of_each_observed_path() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        let first = root.join("original.mkv");
        let backup = root.join("backup.mkv");
        std::fs::write(&first, b"video")?;
        std::fs::hard_link(&first, &backup)?;
        let mut entries = BTreeMap::new();
        for file in enumerate(&root, &[])?.files {
            entries.insert(
                file.canonical_path.to_str().unwrap().to_owned(),
                ScanEntry {
                    file,
                    observations: Vec::new(),
                },
            );
        }
        let historical = HashMap::from([(
            first.to_str().unwrap().to_owned(),
            vec!["historical-spelling".to_owned()],
        )]);
        let key = physical_identity(&first).context("tempfile must provide physical identity")?;
        let grouped = group_aliases(&entries, historical.clone(), &root);
        assert_eq!(grouped[&key].links.len(), 2);
        // A second mount of a directory has the same identity without increasing the link count.
        for entry in entries.values_mut() {
            entry.file.link_count = Some(1);
        }
        let grouped = group_aliases(&entries, historical, &root);
        assert_eq!(grouped.len(), 1);
        let paths = &grouped[&key].paths;
        assert!(paths.iter().any(|path| path == first.to_str().unwrap()));
        assert!(paths.iter().any(|path| path == backup.to_str().unwrap()));
        assert!(paths.iter().any(|path| path == "historical-spelling"));
        Ok(())
    }

    #[tokio::test]
    async fn acquisition_committing_after_discovery_wins_before_scanner_writes() -> Result<()> {
        let (db, _temp, root) = fixture().await?;
        let path = root.join("Different.Movie.2023.mkv");
        std::fs::write(&path, b"unchanged bytes")?;
        let alias = root.join("Alias.2023.mkv");
        std::fs::hard_link(&path, &alias)?;
        let observed = enumerate(&root, &[])?.files;
        let file = observed
            .iter()
            .find(|file| file.canonical_path == path)
            .unwrap()
            .clone();
        let alias_file = observed
            .into_iter()
            .find(|file| file.canonical_path == alias)
            .unwrap();
        let candidate = build_candidate_from_path(&path, false, Some(MediaType::Movie))
            .await
            .context("candidate should exist")?;
        let alias_candidate = build_candidate_from_path(&alias, false, Some(MediaType::Movie))
            .await
            .context("alias candidate should exist")?;
        let mut batch = folder_batch(&root, file);
        let mut alias_batch = folder_batch(&root, alias_file);
        let alias_key = alias.to_str().unwrap().to_owned();
        let mut checked_alias = alias_batch.files.remove(&alias_key).unwrap();
        Arc::make_mut(&mut checked_alias.aliases).push(path.to_str().unwrap().into());
        batch.files.insert(alias_key, checked_alias);

        let imported = ingest_acquisition_library_import(
            &db.pool,
            AcquisitionLibraryImport {
                media_type: MediaType::Movie,
                title: "Authoritative Movie".into(),
                year: Some(2023),
                external_ids: ExternalIds::default(),
                authority: None,
                files: vec![AcquisitionLibraryImportFile {
                    path: path.to_str().unwrap().into(),
                    size_bytes: Some(15),
                    season_number: None,
                    episode_number: None,
                    absolute_episode_number: None,
                    episode_title: None,
                }],
            },
        )
        .await?;
        mark_fixture_as_acquired(&db.pool, imported.media_item_id).await?;

        let matcher = crate::anime_matching::AnimeMatchingService::disabled();
        let classifier = build_classifier_pipeline(None);
        for force in [false, true] {
            super::super::run_scan(
                &db.pool,
                None,
                None,
                None,
                None,
                &classifier,
                &matcher,
                vec![alias_candidate.clone(), candidate.clone()],
                force,
                force,
                false,
                Some(&batch),
                false,
            )
            .await?;
        }
        let row = sqlx::query(
            "SELECT mf.id, mf.path, m.title, owner.owner_type FROM media_files mf
             JOIN movie_files link ON link.media_file_id = mf.id
             JOIN movies m ON m.id = link.movie_id
             JOIN media_ownerships owner ON owner.media_item_id = m.id",
        )
        .fetch_one(&db.pool)
        .await?;
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM movies")
            .fetch_one(&db.pool)
            .await?;
        let files: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM media_files")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!((count, files), (1, 1));
        assert_eq!(
            row.get::<String, _>("id"),
            imported.files[0].media_file_id.to_string()
        );
        assert_eq!(row.get::<String, _>("path"), path.to_str().unwrap());
        assert_eq!(row.get::<String, _>("title"), "Authoritative Movie");
        assert_eq!(row.get::<String, _>("owner_type"), "acquisition");
        assert_eq!(std::fs::read(&path)?, b"unchanged bytes");
        Ok(())
    }

    #[tokio::test]
    async fn acquisition_reuses_the_file_already_indexed_by_a_folder_scan() -> Result<()> {
        let (db, _temp, root) = fixture().await?;
        let path = root.join("Archive.2024.mkv");
        std::fs::write(&path, b"fixture bytes")?;
        let file = enumerate(&root, &[])?.files.remove(0);
        let batch = folder_batch(&root, file.clone());
        let candidate = build_candidate_from_path(&path, false, Some(MediaType::Movie))
            .await
            .context("movie candidate")?;
        let matcher = crate::anime_matching::AnimeMatchingService::disabled();
        let classifier = build_classifier_pipeline(None);
        super::super::run_scan(
            &db.pool,
            None,
            None,
            None,
            None,
            &classifier,
            &matcher,
            vec![candidate],
            false,
            false,
            false,
            Some(&batch),
            false,
        )
        .await?;
        let stored = sqlx::query(
            "SELECT mf.id, m.title, m.year FROM media_files mf
             JOIN movie_files link ON link.media_file_id = mf.id
             JOIN movies m ON m.id = link.movie_id",
        )
        .fetch_one(&db.pool)
        .await?;
        let file_id: String = stored.get("id");
        sqlx::query(
            "INSERT INTO library_roots(id,library_id,path,scan_token)
             VALUES ('fixture-root','movies',$1,'fixture-scan')",
        )
        .bind(root.to_str().unwrap())
        .execute(&db.pool)
        .await?;
        let entry = ScanEntry {
            file,
            observations: vec![Observation {
                root_id: "fixture-root".into(),
                root_path: root.clone(),
                relative_path: "Archive.2024.mkv".into(),
                media_type: "movie".into(),
                custom: false,
            }],
        };
        assert!(record_observations(&db.pool, "fixture-scan", &entry, &file_id).await?);
        let mut paths = vec![path.clone()];
        if entry.file.physical_key.is_some() {
            let alias = root.join("Imported.2024.mkv");
            std::fs::hard_link(&path, &alias)?;
            paths.push(alias);
        }
        for imported_path in paths {
            let imported = ingest_acquisition_library_import(
                &db.pool,
                AcquisitionLibraryImport {
                    media_type: MediaType::Movie,
                    title: stored.get("title"),
                    year: stored.get::<Option<i64>, _>("year").map(|v| v as i32),
                    external_ids: ExternalIds::default(),
                    authority: None,
                    files: vec![AcquisitionLibraryImportFile {
                        path: imported_path.to_str().unwrap().into(),
                        size_bytes: None,
                        season_number: None,
                        episode_number: None,
                        absolute_episode_number: None,
                        episode_title: None,
                    }],
                },
            )
            .await?;
            assert_eq!(imported.files[0].media_file_id.to_string(), file_id);
            assert_eq!(imported.files[0].path, imported_path.to_str().unwrap());
        }
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM movie_files")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(n, 1);
        let playback_path: String = sqlx::query_scalar("SELECT path FROM media_files")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(playback_path, path.to_str().unwrap());
        assert_eq!(std::fs::read(&path)?, b"fixture bytes");
        Ok(())
    }

    #[tokio::test]
    async fn completed_root_reconciliation_keeps_imported_files_authoritative() -> Result<()> {
        let (db, temp, root) = fixture().await?;
        let path = root.join("Archive.2024.mkv");
        std::fs::write(&path, b"original video contents")?;
        let file = enumerate(&root, &[])?.files.remove(0);
        let imported = ingest_acquisition_library_import(
            &db.pool,
            AcquisitionLibraryImport {
                media_type: MediaType::Movie,
                title: "Archive".into(),
                year: Some(2024),
                external_ids: ExternalIds::default(),
                authority: None,
                files: vec![AcquisitionLibraryImportFile {
                    path: path.to_str().unwrap().into(),
                    size_bytes: None,
                    season_number: None,
                    episode_number: None,
                    absolute_episode_number: None,
                    episode_title: None,
                }],
            },
        )
        .await?;
        mark_fixture_as_acquired(&db.pool, imported.media_item_id).await?;
        let root_id = "test-root";
        sqlx::query("INSERT INTO library_roots(id,library_id,path,scan_token) VALUES ($1,'movies',$2,'scan-1')")
            .bind(root_id)
            .bind(root.to_str().unwrap())
            .execute(&db.pool)
            .await?;
        let entry = ScanEntry {
            file,
            observations: vec![Observation {
                root_id: root_id.into(),
                root_path: root.clone(),
                relative_path: "Archive.2024.mkv".into(),
                media_type: "movie".into(),
                custom: false,
            }],
        };
        let file_id = imported.files[0].media_file_id.to_string();
        record_observations(&db.pool, "scan-1", &entry, &file_id).await?;
        std::fs::rename(&path, temp.path().join("unmounted.mkv"))?;
        let identity = physical_identity(&root).context("fixture has no physical identity")?;
        reconcile_root(&db.pool, root_id, &root, &identity, "scan-2").await?;
        let retained: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM library_root_files WHERE root_id = $1")
                .bind(root_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(
            retained, 1,
            "a superseded scan cannot prune another scan's observations"
        );
        reconcile_root(&db.pool, root_id, &root, &identity, "scan-1").await?;
        sqlx::query("UPDATE library_roots SET scan_token = 'scan-2' WHERE id = $1")
            .bind(root_id)
            .execute(&db.pool)
            .await?;
        assert!(!reconcile_root(&db.pool, root_id, &root, "different mount", "scan-2").await?);
        reconcile_root(&db.pool, root_id, &root, &identity, "scan-2").await?;
        let state: String = sqlx::query_scalar("SELECT scan_state FROM media_files WHERE id = $1")
            .bind(&file_id)
            .fetch_one(&db.pool)
            .await?;
        let links: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM movie_files WHERE media_file_id = $1")
                .bind(&file_id)
                .fetch_one(&db.pool)
                .await?;
        let observations: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM library_root_files WHERE root_id = $1")
                .bind(root_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!((state.as_str(), links, observations), ("ok", 1, 0));
        Ok(())
    }
}
