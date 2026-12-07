//! Read-only discovery of regular video files in an explicitly registered local folder.
//! Paths identify observations within a source. Physical keys can additionally relate aliases.
use std::{
    collections::HashSet,
    ffi::OsStr,
    fs::{self, File, Metadata},
    io,
    path::{Component, Path, PathBuf},
    time::UNIX_EPOCH,
};

use crate::media::ffprobe::{self, MediaMetadata};
use anyhow::{Context, Result, ensure};

const MAX_ENTRIES: usize = 100_000;
const MAX_DEPTH: usize = 64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LocalVideoFile {
    pub relative_path: PathBuf,
    pub canonical_path: PathBuf,
    pub physical_key: Option<String>,
    pub link_count: Option<u64>,
    pub size_bytes: i64,
    pub modified_ns: Option<i64>,
}

#[derive(Debug)]
pub(crate) struct FolderScan {
    pub files: Vec<LocalVideoFile>,
    // Only a complete walk can establish that a previously observed path has disappeared.
    pub complete: bool,
}

pub(crate) fn validate_root(path: &Path, exclusions: &[PathBuf]) -> Result<PathBuf> {
    resolve_root(path, &Protected::new(exclusions)?)
}

fn resolve_root(path: &Path, protected: &Protected) -> Result<PathBuf> {
    ensure!(path.is_absolute(), "local folder path must be absolute");
    let canonical = fs::canonicalize(path).context("resolving local folder")?;
    ensure!(
        canonical.to_str().is_some() && canonical.is_dir(),
        "invalid local folder"
    );
    ensure!(
        !canonical.iter().any(reserved_directory),
        "reserved source directory"
    );
    ensure!(
        !protected.contains(&canonical),
        "local folder is within a protected directory"
    );
    // This also catches a bind mount of a protected directory or a case alias on Windows.
    for ancestor in canonical.ancestors() {
        ensure!(
            !protected.is_directory_alias(ancestor)?,
            "local folder aliases a protected directory"
        );
    }
    Ok(canonical)
}

struct Protected {
    paths: Vec<PathBuf>,
    directory_keys: HashSet<String>,
}

impl Protected {
    fn new(exclusions: &[PathBuf]) -> Result<Self> {
        let mut protected = Self {
            paths: Vec::new(),
            directory_keys: HashSet::new(),
        };
        for path in exclusions {
            ensure!(!path.as_os_str().is_empty(), "empty protected folder path");
            let absolute = std::path::absolute(path)?;
            // A configured download location might not exist until the first download.
            let mut existing = absolute.as_path();
            let mut missing = Vec::new();
            let mut canonical = loop {
                match fs::canonicalize(existing) {
                    Ok(found) => break found,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        ensure!(
                            fs::symlink_metadata(existing).is_err(),
                            "unresolvable protected folder link"
                        );
                        missing.push(
                            existing
                                .file_name()
                                .context("invalid protected folder path")?,
                        );
                        existing = existing.parent().context("invalid protected folder path")?;
                    }
                    Err(err) => return Err(err).context("resolving protected folder"),
                }
            };
            if missing.is_empty() && fs::metadata(&canonical)?.is_dir() {
                if let Some(key) = directory_key(&canonical)? {
                    protected.directory_keys.insert(key);
                }
            }
            for part in missing.into_iter().rev() {
                canonical.push(part);
            }
            protected.paths.push(canonical);
        }
        Ok(protected)
    }

    fn contains(&self, path: &Path) -> bool {
        self.paths.iter().any(|root| path.starts_with(root))
    }

    fn is_directory_alias(&self, path: &Path) -> io::Result<bool> {
        if self.directory_keys.is_empty() {
            return Ok(false);
        }
        Ok(directory_key(path)?.is_some_and(|key| self.directory_keys.contains(&key)))
    }
}

pub(crate) fn is_video_file(path: &Path) -> bool {
    let Some(ext) = path.extension().and_then(OsStr::to_str) else {
        return false;
    };
    [
        "mkv", "mp4", "m4v", "avi", "mov", "wmv", "ts", "m2ts", "mts", "webm", "mpg", "mpeg", "ogv",
    ]
    .iter()
    .any(|known| ext.eq_ignore_ascii_case(known))
}

fn reserved_directory(name: &OsStr) -> bool {
    name.to_str().is_some_and(|s| {
        [
            "@eaDir",
            "$RECYCLE.BIN",
            "System Volume Information",
            "http-stream-materializer",
            ".staging",
            ".elixir-staging",
        ]
        .iter()
        .any(|known| s.eq_ignore_ascii_case(known))
    })
}

fn ignored(name: &OsStr) -> bool {
    name.as_encoded_bytes().first() == Some(&b'.') || reserved_directory(name)
}

fn is_link(meta: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    {
        meta.file_type().is_symlink()
    }
}

#[cfg(unix)]
fn unix_key(meta: &Metadata) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    (meta.ino() != 0).then(|| format!("unix:{}:{}", meta.dev(), meta.ino()))
}

#[cfg(windows)]
fn windows_file_identity(file: &File) -> io::Result<(Option<String>, Option<u64>)> {
    use std::mem::MaybeUninit;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, FILE_ID_INFO, FileIdInfo, GetFileInformationByHandle,
        GetFileInformationByHandleEx,
    };
    let mut info = MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
    // The handle stays live and the output is read only after a successful Win32 call.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let info = unsafe { info.assume_init() };
    // ReFS requires the 128-bit ID. Filesystems that do not provide it still
    // support path observations, but cannot prove a cross-folder identity.
    let mut id = MaybeUninit::<FILE_ID_INFO>::uninit();
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileIdInfo,
            id.as_mut_ptr().cast(),
            std::mem::size_of::<FILE_ID_INFO>() as u32,
        )
    };
    let key = if ok != 0 {
        let id = unsafe { id.assume_init() };
        let index = u128::from_le_bytes(id.FileId.Identifier);
        (index != 0 && id.VolumeSerialNumber != 0)
            .then(|| format!("windows:{}:{index:032x}", id.VolumeSerialNumber))
    } else {
        None
    };
    Ok((
        key,
        (info.nNumberOfLinks > 0).then(|| u64::from(info.nNumberOfLinks)),
    ))
}

#[cfg(windows)]
fn windows_open(path: &Path, directory: bool) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ, FILE_SHARE_WRITE,
    };
    let mut options = fs::OpenOptions::new();
    options
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
        .share_mode(if directory {
            FILE_SHARE_READ | FILE_SHARE_WRITE
        } else {
            FILE_SHARE_READ
        });
    if directory {
        options.access_mode(FILE_READ_ATTRIBUTES);
    }
    let file = options.open(path)?;
    let meta = file.metadata()?;
    if is_link(&meta) || (directory && !meta.is_dir()) || (!directory && !meta.is_file()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "file type changed",
        ));
    }
    Ok(file)
}

fn directory_key(path: &Path) -> io::Result<Option<String>> {
    #[cfg(unix)]
    {
        Ok(unix_key(&fs::symlink_metadata(path)?))
    }
    #[cfg(windows)]
    {
        Ok(windows_file_identity(&windows_open(path, true)?)?.0)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = path;
        Ok(None)
    }
}

/// Best-effort physical identity for comparing an already owned path or registered folder.
pub(crate) fn physical_identity(path: &Path) -> Option<String> {
    #[cfg(unix)]
    {
        unix_key(&fs::metadata(path).ok()?)
    }
    #[cfg(windows)]
    {
        let canonical = fs::canonicalize(path).ok()?;
        let directory = fs::metadata(&canonical).ok()?.is_dir();
        windows_file_identity(&windows_open(&canonical, directory).ok()?)
            .ok()?
            .0
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = path;
        None
    }
}

fn physical_volume(key: &str) -> Option<(&str, u64)> {
    let (platform, rest) = key.split_once(':')?;
    let (volume, file) = rest.split_once(':')?;
    let volume = volume.parse::<u64>().ok()?;
    match platform {
        "unix" if file.parse::<u64>().ok()? != 0 => Some((platform, volume)),
        "windows"
            if volume != 0 && file.len() == 32 && u128::from_str_radix(file, 16).ok()? != 0 =>
        {
            Some((platform, volume))
        }
        _ => None,
    }
}

/// Check the volume which backed an observation before reconciling its disappearance.
/// An unmounted nested volume can leave a readable mountpoint on the enclosing disk.
/// A true deletion leaves the nearest surviving directory on the recorded volume.
/// Without a usable file key, or if a component is inaccessible or a link, preserve the
/// observation. Same-volume bind mounts cannot be distinguished by a device ID alone.
pub(crate) fn observation_volume_online(
    root: &Path,
    relative: &Path,
    physical_id: Option<&str>,
) -> bool {
    let Some(expected) = physical_id.and_then(physical_volume) else {
        return false;
    };
    if !root.is_absolute()
        || relative.as_os_str().is_empty()
        || relative
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return false;
    }
    let mut current = root.to_path_buf();
    let Ok(mut meta) = fs::symlink_metadata(&current) else {
        return false;
    };
    if is_link(&meta) || !meta.is_dir() {
        return false;
    }
    for part in relative.components() {
        if !meta.is_dir() {
            return false;
        }
        let next = current.join(part);
        match fs::symlink_metadata(&next) {
            Ok(found) if !is_link(&found) && (found.is_dir() || found.is_file()) => {
                current = next;
                meta = found;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            _ => return false,
        }
    }
    #[cfg(unix)]
    let key = unix_key(&meta);
    #[cfg(windows)]
    let key = windows_open(&current, meta.is_dir())
        .and_then(|file| windows_file_identity(&file))
        .ok()
        .and_then(|(id, _)| id);
    #[cfg(not(any(unix, windows)))]
    let key: Option<String> = None;
    key.as_deref().and_then(physical_volume) == Some(expected)
}

fn snapshot(
    root: &Path,
    path: &Path,
    meta: &Metadata,
    key: Option<String>,
    links: Option<u64>,
) -> Result<LocalVideoFile> {
    ensure!(meta.is_file() && !is_link(meta), "not a regular file");
    let modified_ns = meta
        .modified()
        .ok()
        .and_then(|time| match time.duration_since(UNIX_EPOCH) {
            Ok(duration) => i64::try_from(duration.as_nanos()).ok(),
            Err(err) => i64::try_from(err.duration().as_nanos()).ok().map(|ns| -ns),
        });
    Ok(LocalVideoFile {
        relative_path: path.strip_prefix(root)?.to_owned(),
        canonical_path: path.to_owned(),
        physical_key: key,
        link_count: links,
        size_bytes: meta.len().try_into()?,
        modified_ns,
    })
}

fn snapshot_file(root: &Path, path: &Path, file: &File) -> Result<LocalVideoFile> {
    let meta = file.metadata()?;
    #[cfg(unix)]
    let (key, links) = {
        use std::os::unix::fs::MetadataExt;
        (unix_key(&meta), Some(meta.nlink()))
    };
    #[cfg(windows)]
    let (key, links) = windows_file_identity(file)?;
    #[cfg(not(any(unix, windows)))]
    let (key, links) = (None, None);
    snapshot(root, path, &meta, key, links)
}

pub(crate) fn enumerate(root: &Path, exclusions: &[PathBuf]) -> Result<FolderScan> {
    walk(root, exclusions, MAX_ENTRIES, MAX_DEPTH)
}

fn walk(
    root: &Path,
    exclusions: &[PathBuf],
    max_entries: usize,
    max_depth: usize,
) -> Result<FolderScan> {
    let protected = Protected::new(exclusions)?;
    ensure!(
        resolve_root(root, &protected)? == root,
        "registered folder has changed"
    );
    let mut scan = FolderScan {
        files: Vec::new(),
        complete: true,
    };
    let initial_root_key = directory_key(root)?;
    let mut pending = vec![(root.to_owned(), 0)];
    let mut visited = 0;
    'walk: while let Some((dir, depth)) = pending.pop() {
        let safe_dir = || -> Result<_> {
            ensure!(
                fs::canonicalize(&dir)? == dir && !is_link(&fs::symlink_metadata(&dir)?),
                "folder changed"
            );
            ensure!(
                !protected.contains(&dir) && !protected.is_directory_alias(&dir)?,
                "protected directory"
            );
            let key = directory_key(&dir)?;
            let modified = fs::metadata(&dir)?.modified().ok();
            Ok((key, modified, fs::read_dir(&dir)?))
        };
        let (key, modified, entries) = match safe_dir() {
            Ok(entries) => entries,
            Err(err) if dir == root => return Err(err).context("reading source folder"),
            Err(_) => {
                scan.complete = false;
                continue;
            }
        };
        let new_dirs = pending.len();
        for entry in entries {
            if visited >= max_entries {
                scan.complete = false;
                break 'walk;
            }
            visited += 1;
            let inspect = || -> Result<()> {
                let entry = entry?;
                let name = entry.file_name();
                if ignored(&name) {
                    return Ok(());
                }
                let path = entry.path();
                if protected.contains(&path) {
                    return Ok(());
                }
                let meta = fs::symlink_metadata(&path)?;
                if is_link(&meta) {
                    return Ok(());
                }
                if meta.is_dir() {
                    if !protected.is_directory_alias(&path)? {
                        if depth >= max_depth {
                            scan.complete = false;
                        } else {
                            pending.push((path, depth + 1));
                        }
                    }
                } else if meta.is_file() && is_video_file(&path) && path.to_str().is_some() {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::MetadataExt;
                        scan.files.push(snapshot(
                            root,
                            &path,
                            &meta,
                            unix_key(&meta),
                            Some(meta.nlink()),
                        )?);
                    }
                    #[cfg(not(unix))]
                    {
                        let opened = open_pinned(&path)?;
                        scan.files.push(snapshot_file(root, &path, &opened.file)?);
                    }
                }
                Ok(())
            };
            if inspect().is_err() {
                scan.complete = false;
            }
        }
        // The stack visits known subdirectories in path order even when readdir returns
        // them in a different order. A single oversized directory still obeys the read cap.
        pending[new_dirs..].sort_unstable_by(|(a, _), (b, _)| b.cmp(a));
        if !directory_key(&dir).is_ok_and(|now| now == key)
            || fs::symlink_metadata(&dir)
                .ok()
                .is_none_or(|now| !now.is_dir() || is_link(&now) || now.modified().ok() != modified)
        {
            scan.complete = false;
        }
    }
    ensure!(
        fs::canonicalize(root)? == root && directory_key(root)? == initial_root_key,
        "source folder changed during enumeration"
    );
    scan.files
        .sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    Ok(scan)
}

struct PinnedFile {
    file: File,
    #[cfg(windows)]
    _parents: Vec<File>,
}

#[cfg(unix)]
fn open_pinned(path: &Path) -> io::Result<PinnedFile> {
    use std::ffi::CString;
    use std::os::{
        fd::{AsRawFd, FromRawFd},
        unix::ffi::OsStrExt,
    };
    // Resolve each component relative to a still-open directory. A rename cannot redirect
    // the probe through a substituted symlink, including a symlink above the source root.
    let mut current = File::open("/")?;
    let mut components = path
        .strip_prefix("/")
        .map_err(io::Error::other)?
        .components()
        .peekable();
    while let Some(component) = components.next() {
        let Component::Normal(name) = component else {
            return Err(io::Error::other("invalid path component"));
        };
        let name = CString::new(name.as_bytes())?;
        let mut flags = libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK;
        if components.peek().is_some() {
            flags |= libc::O_DIRECTORY;
        }
        // No mode argument is required: O_CREAT is never used.
        let fd = unsafe { libc::openat(current.as_raw_fd(), name.as_ptr(), flags) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        current = unsafe { File::from_raw_fd(fd) };
    }
    Ok(PinnedFile { file: current })
}

#[cfg(windows)]
fn open_pinned(path: &Path) -> io::Result<PinnedFile> {
    let mut chain: Vec<_> = path.ancestors().skip(1).collect();
    chain.reverse();
    let mut parents = Vec::with_capacity(chain.len());
    for ancestor in chain {
        parents.push(windows_open(ancestor, true)?);
    }
    Ok(PinnedFile {
        file: windows_open(path, false)?,
        _parents: parents,
    })
}

#[cfg(not(any(unix, windows)))]
fn open_pinned(path: &Path) -> io::Result<PinnedFile> {
    Ok(PinnedFile {
        file: File::open(path)?,
    })
}

fn checked_file(root: &Path, file: &LocalVideoFile, exclusions: &[PathBuf]) -> Result<PinnedFile> {
    let path = &file.canonical_path;
    ensure!(
        file.relative_path
            .components()
            .all(|part| { matches!(part, Component::Normal(name) if !ignored(name)) })
            && root.join(&file.relative_path) == *path
            && is_video_file(path),
        "invalid source-relative video path"
    );
    let protected = Protected::new(exclusions)?;
    ensure!(
        resolve_root(root, &protected)? == root,
        "registered folder has changed"
    );
    ensure!(!protected.contains(path), "protected file");
    for ancestor in path.ancestors().skip(1).take_while(|p| *p != root) {
        ensure!(
            !protected.is_directory_alias(ancestor)?,
            "protected directory"
        );
    }
    let opened = open_pinned(path)?;
    ensure!(
        snapshot_file(root, path, &opened.file)? == *file,
        "file changed since enumeration"
    );
    Ok(opened)
}

pub(crate) fn revalidate(root: &Path, file: &LocalVideoFile, exclusions: &[PathBuf]) -> Result<()> {
    checked_file(root, file, exclusions).map(|_| ())
}

pub(crate) async fn fingerprint(
    root: &Path,
    file: &LocalVideoFile,
    exclusions: &[PathBuf],
) -> Result<String> {
    let opened = checked_file(root, file, exclusions)?;
    let input = tokio::fs::File::from_std(opened.file.try_clone()?);
    let hash = crate::extensions::hash_open_file(input).await?;
    revalidate(root, file, exclusions)?;
    Ok(hash)
}

pub(crate) async fn probe_video(
    root: &Path,
    file: &LocalVideoFile,
    exclusions: &[PathBuf],
) -> Result<Option<MediaMetadata>> {
    let opened = checked_file(root, file, exclusions)?;
    let metadata = ffprobe::probe_local(&file.canonical_path, opened.file.try_clone()?).await?;
    revalidate(root, file, exclusions)?;
    Ok(has_video_stream(&metadata.raw_json).then_some(metadata))
}

fn has_video_stream(raw: &serde_json::Value) -> bool {
    raw["streams"].as_array().is_some_and(|streams| {
        streams.iter().any(|stream| {
            stream["codec_type"] == "video"
                && stream["disposition"]["attached_pic"].as_i64().unwrap_or(0) == 0
                && stream["width"].as_u64().is_some_and(|width| width > 0)
                && stream["height"].as_u64().is_some_and(|height| height > 0)
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audio_files_with_embedded_cover_art_are_not_playable_video() {
        use serde_json::json;
        let cover = json!({"codec_type":"video", "width": 300, "height": 300, "disposition":{"attached_pic":1}});
        let audio = json!({"codec_type":"audio"});
        let video = json!({"codec_type":"video", "width": 640, "height": 480});
        assert!(!has_video_stream(&json!({"streams": [audio, cover]})));
        assert!(!has_video_stream(
            &json!({"streams": [{"codec_type":"video","width":0,"height":480}]})
        ));
        assert!(has_video_stream(&json!({"streams": [video]})));
    }

    fn root() -> Result<(tempfile::TempDir, PathBuf)> {
        let tmp = tempfile::tempdir()?;
        let folder = validate_root(tmp.path(), &[])?;
        Ok((tmp, folder))
    }

    #[test]
    fn walks_regular_files_and_preserves_source_relative_identity_across_nested_roots() -> Result<()>
    {
        let (_tmp, top) = root()?;
        let nested = top.join("TV");
        fs::create_dir(&nested)?;
        fs::write(nested.join("Episode.MKV"), b"media candidate")?;
        fs::write(top.join("Sub.srt"), b"")?;
        fs::write(top.join("Download.mkv.elixir-part"), b"")?;
        fs::create_dir(top.join(".staging"))?;
        fs::write(top.join(".staging").join("Pending.mp4"), b"")?;
        assert!(validate_root(&top.join(".staging"), &[]).is_err());
        let whole = enumerate(&top, &[])?;
        let narrow = enumerate(&nested, &[])?;
        assert!(whole.complete && narrow.complete);
        assert_eq!(whole.files.len(), 1);
        assert_eq!(narrow.files.len(), 1);
        let (a, b) = (&whole.files[0], &narrow.files[0]);
        assert_eq!(a.relative_path, Path::new("TV").join("Episode.MKV"));
        assert_eq!(b.relative_path, Path::new("Episode.MKV"));
        assert_eq!(a.canonical_path, b.canonical_path);
        assert_eq!(a.physical_key, physical_identity(&a.canonical_path));
        assert_eq!(a.physical_key, b.physical_key);
        revalidate(&top, a, &[])?;
        assert!(revalidate(&nested, a, &[]).is_err());
        Ok(())
    }

    #[test]
    fn prunes_only_the_protected_component_and_handles_an_uncreated_exclusion() -> Result<()> {
        let (_tmp, top) = root()?;
        let managed = top.join("managed");
        fs::create_dir(&managed)?;
        fs::write(managed.join("movie.mp4"), b"owned")?;
        fs::create_dir(top.join("managed-extra"))?;
        fs::write(top.join("managed-extra/new.mp4"), b"foreign")?;
        let excluded = vec![managed.clone(), top.join("downloads/future")];
        assert_eq!(validate_root(&top, &excluded)?, top);
        assert!(validate_root(&managed, &excluded).is_err());
        let result = enumerate(&top, &excluded)?;
        assert!(result.complete);
        assert_eq!(result.files.len(), 1);
        assert_eq!(
            result.files[0].relative_path,
            Path::new("managed-extra/new.mp4")
        );
        assert!(revalidate(&top, &result.files[0], &[top.join("managed-extra")]).is_err());
        Ok(())
    }

    #[test]
    fn limited_or_offline_walk_cannot_establish_missing_files() -> Result<()> {
        let (tmp, top) = root()?;
        fs::create_dir(top.join("season"))?;
        fs::write(top.join("season/movie.mp4"), [])?;
        fs::write(top.join("at-root.mp4"), [])?;
        for name in ["irrelevant1.txt", "irrelevant2.srt"] {
            fs::write(top.join(name), [])?;
        }
        assert!(!walk(&top, &[], 1, 10)?.complete);
        let depth = walk(&top, &[], 100, 0)?;
        assert!(!depth.complete);
        assert_eq!(depth.files.len(), 1);
        drop(tmp);
        assert!(enumerate(&top, &[]).is_err());
        Ok(())
    }

    #[test]
    fn entry_budget_visits_known_subdirectories_in_path_order() -> Result<()> {
        let (_tmp, top) = root()?;
        for name in ["z", "a"] {
            let dir = top.join(name);
            fs::create_dir(&dir)?;
            fs::write(dir.join("movie.mp4"), [])?;
        }
        let scan = walk(&top, &[], 3, 10)?;
        assert!(!scan.complete);
        assert_eq!(scan.files.len(), 1);
        assert_eq!(scan.files[0].relative_path, Path::new("a/movie.mp4"));
        Ok(())
    }

    #[tokio::test]
    async fn fingerprint_reads_the_observed_file_and_preserves_the_legacy_prefix() -> Result<()> {
        let (_tmp, top) = root()?;
        let path = top.join("movie.mkv");
        let legacy_prefix = 10 * 1024 * 1024 + 8192;
        let bytes = vec![0x35; legacy_prefix + 1];
        fs::write(&path, &bytes)?;
        let observed = enumerate(&top, &[])?.files.remove(0);
        assert_eq!(
            fingerprint(&top, &observed, &[]).await?,
            blake3::hash(&bytes[..legacy_prefix]).to_hex().to_string()
        );
        fs::rename(&path, top.join("saved.mkv"))?;
        fs::write(&path, b"replacement")?;
        assert!(fingerprint(&top, &observed, &[]).await.is_err());
        Ok(())
    }

    #[test]
    fn detects_replacement_and_rejects_forged_traversal() -> Result<()> {
        let (_tmp, top) = root()?;
        let file = top.join("movie.mp4");
        fs::write(&file, b"old")?;
        let mut item = enumerate(&top, &[])?.files.remove(0);
        fs::rename(&file, top.join("old.mp4"))?;
        fs::write(&file, b"replacement")?;
        assert!(revalidate(&top, &item, &[]).is_err());
        item.relative_path = PathBuf::from("../movie.mp4");
        assert!(revalidate(&top, &item, &[]).is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_are_pruned_and_hard_links_reveal_shared_ownership() -> Result<()> {
        use std::os::unix::fs::symlink;
        let (_tmp, top) = root()?;
        let source = top.join("library");
        let managed = top.join("managed");
        fs::create_dir(&source)?;
        fs::create_dir(&managed)?;
        let owned = managed.join("official.mkv");
        fs::write(&owned, b"owned video")?;
        fs::hard_link(&owned, source.join("alias.mkv"))?;
        symlink(&managed, source.join("redirect"))?;
        symlink(&owned, source.join("linked.mkv"))?;
        symlink(&source, source.join("cycle"))?;
        let root_alias = top.join("managed-alias");
        symlink(&managed, &root_alias)?;
        let exclusions = vec![root_alias];
        assert!(validate_root(&managed, &exclusions).is_err());
        let scan = enumerate(&source, &exclusions)?;
        assert!(scan.complete);
        assert_eq!(scan.files.len(), 1);
        assert_eq!(scan.files[0].link_count, Some(2));
        assert_eq!(scan.files[0].physical_key, physical_identity(&owned));
        let saved = top.join("saved-library");
        fs::rename(&source, &saved)?;
        symlink(&saved, &source)?;
        assert!(enumerate(&source, &exclusions).is_err());
        assert!(revalidate(&source, &scan.files[0], &exclusions).is_err());
        Ok(())
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn stale_observation_requires_its_original_volume() -> Result<()> {
        let (_tmp, top) = root()?;
        let relative = Path::new("mount/season/movie.mkv");
        let file = top.join(relative);
        fs::create_dir_all(file.parent().unwrap())?;
        fs::write(&file, b"video")?;
        let key =
            physical_identity(&file).context("fixture volume must provide a file identity")?;
        let (platform, volume) = physical_volume(&key).context("fixture volume key")?;
        let (_, index) = key.rsplit_once(':').unwrap();
        let other_volume = format!("{platform}:{}:{index}", if volume == 1 { 2 } else { 1 });

        // The same on-disk directory represents the nearest remaining directory after unmount.
        // Change only the persisted volume to exercise that case without creating a privileged mount.
        assert!(observation_volume_online(&top, relative, Some(&key)));
        fs::remove_file(&file)?;
        assert!(observation_volume_online(&top, relative, Some(&key)));
        fs::remove_dir(file.parent().unwrap())?;
        assert!(observation_volume_online(&top, relative, Some(&key)));
        assert!(!observation_volume_online(
            &top,
            relative,
            Some(&other_volume)
        ));
        assert!(!observation_volume_online(&top, relative, None));
        assert!(!observation_volume_online(&top, relative, Some("invalid")));
        assert!(!observation_volume_online(
            &top,
            Path::new("mount/../elsewhere"),
            Some(&key)
        ));
        #[cfg(unix)]
        {
            fs::rename(top.join("mount"), top.join("elsewhere"))?;
            std::os::unix::fs::symlink(top.join("elsewhere"), top.join("mount"))?;
            assert!(!observation_volume_online(&top, relative, Some(&key)));
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn replacement_ancestor_cannot_redirect_a_pinned_file_open() -> Result<()> {
        use std::os::unix::fs::symlink;
        let (_tmp, top) = root()?;
        let season = top.join("season");
        let moved = top.join("moved");
        fs::create_dir(&season)?;
        fs::write(season.join("episode.mkv"), b"video")?;
        let item = enumerate(&top, &[])?.files.remove(0);
        fs::rename(&season, &moved)?;
        symlink(&moved, &season)?;
        assert!(revalidate(&top, &item, &[]).is_err());
        Ok(())
    }
}
