//! Opt-in player compatibility test with synthetic media and the real loopback router.
//! ELIXIR_LIBMPV_PATH=/path/to/libmpv cargo test --lib libmpv_reads_ranges_and_seeks_hls -- --ignored

use std::{
    collections::HashMap,
    ffi::{CStr, CString, OsStr, c_char, c_int, c_void},
    fs,
    os::unix::ffi::OsStrExt,
    path::Path,
    process::Command,
    ptr,
    sync::Mutex as StdMutex,
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use axum::body::Bytes;

use super::*;

const SESSION: &str = "11111111-1111-4111-8111-111111111111";
const STREAM_TOKEN: &str = "22222222-2222-4222-8222-222222222222";
const FILE: &str = "33333333-3333-4333-8333-333333333333";
const SEEK_SECONDS: f64 = 18.0;
const CHUNK: usize = 32 * 1024;

pub(super) type FixtureTransport = Arc<
    dyn Fn(&str, Method, Option<&HeaderValue>) -> Result<MediaResponse, StatusCode> + Send + Sync,
>;

struct Fetch {
    name: String,
    range_start: Option<usize>,
}

type FetchLog = Arc<StdMutex<Vec<Fetch>>>;
type Assets = Arc<HashMap<String, Bytes>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires FFmpeg and an explicitly supplied libmpv shared library"]
async fn libmpv_reads_ranges_and_seeks_hls() -> Result<()> {
    let library = std::env::var_os("ELIXIR_LIBMPV_PATH")
        .context("set ELIXIR_LIBMPV_PATH to the libmpv shared library")?;
    let assets = generate_media()?;

    let direct_url = format!("/stream/direct/{FILE}?sid={SESSION}&session={STREAM_TOKEN}");
    let (direct_fetches, seek_started) =
        exercise_bridge(Arc::clone(&assets), &direct_url, &library)
            .await
            .context("direct-file libmpv playback")?;
    ensure!(
        direct_fetches.iter().skip(seek_started).any(|fetch| {
            fetch.name == FILE && fetch.range_start.is_some_and(|offset| offset > 0)
        }),
        "libmpv seek did not read a nonzero direct-file byte range"
    );

    let hls_url = format!("/sessions/{SESSION}/{MASTER}?session={STREAM_TOKEN}");
    let (hls_fetches, seek_started) = exercise_bridge(assets, &hls_url, &library)
        .await
        .context("HLS libmpv playback")?;
    for artifact in [MASTER, "media.m3u8", "init.mp4", "segment_00000.m4s"] {
        ensure!(
            hls_fetches.iter().any(|fetch| fetch.name == artifact),
            "libmpv did not load expected HLS artifact {artifact}"
        );
    }
    ensure!(
        hls_fetches.iter().skip(seek_started).any(|fetch| {
            fetch
                .name
                .strip_prefix("segment_")
                .and_then(|name| name.strip_suffix(".m4s"))
                .and_then(|index| index.parse::<u32>().ok())
                .is_some_and(|index| index >= 7)
        }),
        "libmpv did not fetch the later HLS segments after seeking"
    );
    Ok(())
}

fn generate_media() -> Result<Assets> {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    ffmpeg(
        root,
        &[
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=576x324:rate=15:duration=24",
            "-an",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-crf",
            "12",
            "-threads",
            "2",
            "-g",
            "30",
            "-sc_threshold",
            "0",
            "-pix_fmt",
            "yuv420p",
            "-movflags",
            "+faststart",
            "direct.mp4",
        ],
    )?;
    ffmpeg(
        root,
        &[
            "-i",
            "direct.mp4",
            "-c",
            "copy",
            "-f",
            "hls",
            "-hls_time",
            "2",
            "-hls_playlist_type",
            "vod",
            "-hls_flags",
            "independent_segments",
            "-hls_segment_type",
            "fmp4",
            "-hls_fmp4_init_filename",
            "init.mp4",
            "-hls_segment_filename",
            "segment_%05d.m4s",
            "media.m3u8",
        ],
    )?;

    let mut assets = HashMap::new();
    assets.insert(
        FILE.to_owned(),
        Bytes::from(fs::read(root.join("direct.mp4"))?),
    );
    assets.insert(
        MASTER.to_owned(),
        Bytes::from_static(b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=4000000\nmedia.m3u8\n"),
    );
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().context("non-UTF8 FFmpeg fixture name")?;
        if is_artifact(name) {
            assets.insert(name.to_owned(), Bytes::from(fs::read(entry.path())?));
        }
    }
    Ok(Arc::new(assets))
}

fn ffmpeg(root: &Path, args: &[&str]) -> Result<()> {
    let executable = std::env::var_os("ELIXIR_FFMPEG_PATH").unwrap_or_else(|| "ffmpeg".into());
    let result = Command::new(executable)
        .current_dir(root)
        .args(["-nostdin", "-hide_banner", "-loglevel", "error", "-y"])
        .args(args)
        .output()
        .context("could not start FFmpeg for synthetic media")?;
    ensure!(
        result.status.success(),
        "synthetic media generation failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    Ok(())
}

async fn exercise_bridge(
    assets: Assets,
    upstream_url: &str,
    library: &OsStr,
) -> Result<(Vec<Fetch>, usize)> {
    let fetches: FetchLog = Arc::default();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let bridge = MediaBridge::with_upstream(
        PlaybackAction::UseRelay,
        &listener,
        Upstream::Fixture(Arc::new({
            let fetches = Arc::clone(&fetches);
            move |target, method, range| synthetic_fetch(&assets, &fetches, target, method, range)
        })),
        Zeroizing::new("synthetic-fixture".to_owned()),
        upstream_url,
        None,
    )?;
    let router = bridge.router();
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let library = library.to_owned();
    let url = Zeroizing::new(bridge.playback_url().to_owned());
    let observations = Arc::clone(&fetches);
    let player = tokio::task::spawn_blocking(move || -> Result<usize> {
        let mpv = Mpv::open(&library)?;
        mpv.command(&["loadfile", &url])?;
        mpv.wait_for(MPV_EVENT_FILE_LOADED)?;
        mpv.wait_for(MPV_EVENT_PLAYBACK_RESTART)?;
        let seek_started = observations.lock().unwrap().len();
        mpv.command(&["seek", "18", "absolute+exact"])?;
        mpv.wait_for(MPV_EVENT_SEEK)?;
        mpv.wait_for(MPV_EVENT_PLAYBACK_RESTART)?;
        let position = mpv.property(c"time-pos")?;
        ensure!(
            (position - SEEK_SECONDS).abs() <= 0.6,
            "libmpv reported position {position} after seeking to {SEEK_SECONDS}"
        );
        Ok(seek_started)
    })
    .await;
    server.abort();
    let seek_started = player??;
    let observations = std::mem::take(&mut *fetches.lock().unwrap());
    Ok((observations, seek_started))
}

fn synthetic_fetch(
    assets: &Assets,
    fetches: &FetchLog,
    target: &str,
    method: Method,
    range: Option<&HeaderValue>,
) -> Result<MediaResponse, StatusCode> {
    let (path, query) = split_target(target).ok_or(StatusCode::BAD_REQUEST)?;
    let params = StreamQuery::new(query).ok_or(StatusCode::BAD_REQUEST)?;
    if params.token != Some(STREAM_TOKEN) {
        return Err(StatusCode::FORBIDDEN);
    }
    let name = match path_parts::<3>(path) {
        Some(["stream", "direct", FILE]) if params.sid == Some(SESSION) => FILE,
        Some(["sessions", SESSION, name]) if params.sid.is_none() => name,
        _ => return Err(StatusCode::NOT_FOUND),
    };
    let bytes = assets.get(name).ok_or(StatusCode::NOT_FOUND)?;
    let size = bytes.len();
    let (first, end) = range
        .map(|value| fixture_range(value, size).ok_or(StatusCode::RANGE_NOT_SATISFIABLE))
        .transpose()?
        .unwrap_or((0, size));
    fetches.lock().unwrap().push(Fetch {
        name: name.to_owned(),
        range_start: range.map(|_| first),
    });

    let mime = match name {
        FILE | "init.mp4" => "video/mp4",
        name if name.ends_with(".m3u8") => MANIFEST_MIME,
        _ => "video/iso.segment",
    };
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(end - first));
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    let status = if range.is_some() {
        let value = HeaderValue::from_str(&format!("bytes {first}-{}/{size}", end - 1))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        headers.insert(header::CONTENT_RANGE, value);
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let bytes = bytes.clone();
    let body: RelayBody = if method == Method::HEAD {
        Box::pin(stream::empty())
    } else {
        Box::pin(stream::iter((first..end).step_by(CHUNK).map(
            move |offset| Ok(bytes.slice(offset..(offset + CHUNK).min(end))),
        )))
    };
    Ok(MediaResponse {
        status,
        headers,
        body,
    })
}

fn fixture_range(header: &HeaderValue, size: usize) -> Option<(usize, usize)> {
    let (first, last) = header
        .to_str()
        .ok()?
        .strip_prefix("bytes=")?
        .split_once('-')?;
    let first: usize = first.parse().ok()?;
    let end = if last.is_empty() {
        size
    } else {
        last.parse::<usize>().ok()?.saturating_add(1).min(size)
    };
    (first < end).then_some((first, end))
}

const MPV_EVENT_SHUTDOWN: c_int = 1;
const MPV_EVENT_END_FILE: c_int = 7;
const MPV_EVENT_FILE_LOADED: c_int = 8;
const MPV_EVENT_SEEK: c_int = 20;
const MPV_EVENT_PLAYBACK_RESTART: c_int = 21;
const MPV_FORMAT_DOUBLE: c_int = 5;

#[repr(C)]
struct MpvEvent {
    id: c_int,
    error: c_int,
    _reply_userdata: u64,
    _data: *mut c_void,
}

struct Library(*mut c_void);

impl Library {
    fn open(path: &OsStr) -> Result<Self> {
        let path = CString::new(path.as_bytes()).context("invalid libmpv path")?;
        // SAFETY: The explicitly selected library remains loaded for all symbol calls.
        let handle = unsafe { libc::dlopen(path.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) };
        ensure!(
            !handle.is_null(),
            "cannot load the configured libmpv library"
        );
        Ok(Self(handle))
    }

    fn lookup(&self, name: &CStr) -> Result<*mut c_void> {
        // SAFETY: This handle was opened successfully and the C symbol name is terminated.
        let symbol = unsafe { libc::dlsym(self.0, name.as_ptr()) };
        ensure!(
            !symbol.is_null(),
            "libmpv symbol missing: {}",
            name.to_string_lossy()
        );
        Ok(symbol)
    }
}

impl Drop for Library {
    fn drop(&mut self) {
        // SAFETY: Mpv::drop has already destroyed the last handle using these symbols.
        unsafe {
            libc::dlclose(self.0);
        }
    }
}

type Handle = *mut c_void;
type Create = unsafe extern "C" fn() -> Handle;
type Init = unsafe extern "C" fn(Handle) -> c_int;
type SetOption = unsafe extern "C" fn(Handle, *const c_char, *const c_char) -> c_int;
type Run = unsafe extern "C" fn(Handle, *const *const c_char) -> c_int;
type Wait = unsafe extern "C" fn(Handle, f64) -> *const MpvEvent;
type GetProperty = unsafe extern "C" fn(Handle, *const c_char, c_int, *mut c_void) -> c_int;
type Destroy = unsafe extern "C" fn(Handle);

struct Mpv {
    handle: Handle,
    run: Run,
    wait: Wait,
    get: GetProperty,
    destroy: Destroy,
    _library: Library,
}

impl Mpv {
    fn open(path: &OsStr) -> Result<Self> {
        let library = Library::open(path)?;
        macro_rules! symbol {
            ($name:literal, $ty:ty) => {{
                let symbol = library.lookup($name)?;
                // SAFETY: The concrete signature is the corresponding mpv/client.h API.
                unsafe { std::mem::transmute::<*mut c_void, $ty>(symbol) }
            }};
        }
        let create = symbol!(c"mpv_create", Create);
        let init = symbol!(c"mpv_initialize", Init);
        let option = symbol!(c"mpv_set_option_string", SetOption);
        let run = symbol!(c"mpv_command", Run);
        let wait = symbol!(c"mpv_wait_event", Wait);
        let get = symbol!(c"mpv_get_property", GetProperty);
        let destroy = symbol!(c"mpv_terminate_destroy", Destroy);
        // SAFETY: The dynamic symbol has the verified C declaration and takes no arguments.
        let handle = unsafe { create() };
        ensure!(!handle.is_null(), "libmpv could not create a player");
        let mpv = Self {
            handle,
            run,
            wait,
            get,
            destroy,
            _library: library,
        };
        for (name, value) in [
            (c"config", c"no"),
            (c"terminal", c"no"),
            (c"load-scripts", c"no"),
            (c"ytdl", c"no"),
            (c"vo", c"null"),
            (c"ao", c"null"),
            (c"hwdec", c"no"),
            (c"idle", c"yes"),
            (c"pause", c"yes"),
            (c"cache", c"no"),
            (c"demuxer-seekable-cache", c"no"),
            (c"network-timeout", c"5"),
        ] {
            // SAFETY: The player handle and both NUL-terminated strings are valid.
            let status = unsafe { option(handle, name.as_ptr(), value.as_ptr()) };
            ensure!(
                status >= 0,
                "libmpv option {} failed ({status})",
                name.to_string_lossy()
            );
        }
        // SAFETY: The handle is owned, freshly configured, and initialized exactly once.
        let status = unsafe { init(handle) };
        ensure!(status >= 0, "libmpv initialization failed ({status})");
        Ok(mpv)
    }

    fn command(&self, args: &[&str]) -> Result<()> {
        let arguments = args
            .iter()
            .map(|arg| CString::new(*arg))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut pointers: Vec<_> = arguments.iter().map(|arg| arg.as_ptr()).collect();
        pointers.push(ptr::null());
        // SAFETY: Arguments remain alive through the call within the NUL-terminated argv list.
        let status = unsafe { (self.run)(self.handle, pointers.as_ptr()) };
        ensure!(status >= 0, "libmpv command {} failed ({status})", args[0]);
        Ok(())
    }

    fn wait_for(&self, event: c_int) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            // SAFETY: The event is borrowed until the next call to the wait API.
            let result = unsafe { (self.wait)(self.handle, 0.2).as_ref() }
                .context("libmpv returned no event record")?;
            if result.id == event {
                return Ok(());
            }
            ensure!(
                !matches!(result.id, MPV_EVENT_SHUTDOWN | MPV_EVENT_END_FILE),
                "libmpv stopped while waiting for event {event} ({})",
                result.error,
            );
        }
        anyhow::bail!("libmpv did not produce event {event}");
    }

    fn property(&self, name: &CStr) -> Result<f64> {
        let mut value = 0.0_f64;
        // SAFETY: For MPV_FORMAT_DOUBLE, libmpv writes exactly one f64 into this buffer.
        let status = unsafe {
            (self.get)(
                self.handle,
                name.as_ptr(),
                MPV_FORMAT_DOUBLE,
                ptr::from_mut(&mut value).cast(),
            )
        };
        ensure!(status >= 0, "libmpv position not available ({status})");
        Ok(value)
    }
}

impl Drop for Mpv {
    fn drop(&mut self) {
        // SAFETY: This is the only owner of the live mpv handle.
        unsafe {
            (self.destroy)(self.handle);
        }
    }
}
