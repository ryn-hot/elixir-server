use std::{path::Path, process::Stdio, time::Duration};

use anyhow::{Context, Result, ensure};
use image::{RgbImage, codecs::jpeg::JpegEncoder, imageops};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    time::timeout,
};

use super::background_tool;

pub const MANIFEST_FILENAME: &str = "manifest.json";
pub const GENERATION_VERSION: u32 = 1;
const TILE_WIDTH: u32 = 160;
const TILE_HEIGHT: u32 = 90;
const COLUMNS: u32 = 4;
const ROWS: u32 = 3;
const TILES_PER_PAGE: usize = (COLUMNS * ROWS) as usize;
const MAX_PAGES: usize = 10;
const MAX_FRAMES: usize = MAX_PAGES * TILES_PER_PAGE;
const MIN_INTERVAL_SECONDS: f64 = 15.0;
const MAX_PAGE_BYTES: usize = 512 * 1024;
const FRAME_BYTES: usize = (TILE_WIDTH * TILE_HEIGHT * 3) as usize;
const MAX_TOOL_LOG_BYTES: usize = 128 * 1024;
const MAX_PROCESS_TIME: Duration = Duration::from_secs(6);
const MAX_GENERATION_TIME: Duration = Duration::from_secs(120);
const MEDIA_FORMATS: &str = "mov,matroska,webm,mpegts,mpeg,mpegvideo,avi,flv,asf,ogg,mxf,rm";
const FIT_FRAME: &str = "scale=w='max(2,trunc(min(160,90*dar)/2)*2)':h='max(2,trunc(min(90,160/dar)/2)*2)':flags=fast_bilinear,setsar=1";
const PAD_FRAME: &str = "pad=160:90:(ow-iw)/2:(oh-ih)/2:color=black,format=rgb24";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub version: u32,
    pub width: u32,
    pub height: u32,
    pub frames: Vec<Frame>,
}

impl Manifest {
    pub fn contains_page(&self, name: &str) -> bool {
        allowed_page_name(name) && self.frames.iter().any(|frame| frame.page == name)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Frame {
    pub time_seconds: f64,
    pub page: String,
    pub x: u32,
    pub y: u32,
    pub width: u32,
    pub height: u32,
}

pub fn allowed_page_name(name: &str) -> bool {
    let Some(number) = name
        .strip_prefix("page-")
        .and_then(|name| name.strip_suffix(".jpg"))
    else {
        return false;
    };
    let [digit] = number.as_bytes() else {
        return false;
    };
    digit.is_ascii_digit() && usize::from(*digit - b'0') < MAX_PAGES
}

/// Generate previews for a server-validated local VOD file. The caller owns
/// scheduling, authorization, source revision validation, and cache eviction.
/// `output` is an unpublished, private cache entry on the same filesystem as
/// its staging directory. Dropping this future kills the active tool process.
pub async fn generate(input: &Path, duration_seconds: f64, output: &Path) -> Result<Manifest> {
    ensure!(
        duration_seconds.is_finite() && duration_seconds > 0.0,
        "preview duration is unavailable"
    );
    timeout(
        MAX_GENERATION_TIME,
        generate_inner(input, duration_seconds, output),
    )
    .await
    .context("preview generation timed out")?
}

async fn generate_inner(input: &Path, duration_seconds: f64, output: &Path) -> Result<Manifest> {
    let input = std::fs::canonicalize(input).context("resolve preview source")?;
    ensure!(input.is_file(), "preview source must be a file");
    let parent = output.parent().context("preview output needs a parent")?;
    let filter = frame_filter(video_transfer(&input).await?);
    let interval = (duration_seconds / MAX_FRAMES as f64)
        .ceil()
        .max(MIN_INTERVAL_SECONDS);
    let mut manifest = Manifest {
        version: GENERATION_VERSION,
        width: TILE_WIDTH * COLUMNS,
        height: TILE_HEIGHT * ROWS,
        frames: Vec::new(),
    };

    std::fs::create_dir_all(parent).context("create preview cache parent")?;
    let staging = tempfile::Builder::new()
        .prefix(".preview-")
        .tempdir_in(parent)
        .context("stage preview output")?;
    let mut page = RgbImage::new(manifest.width, manifest.height);

    for target in (0..MAX_FRAMES)
        .map(|index| index as f64 * interval)
        .take_while(|target| *target < duration_seconds)
    {
        let Some((image, time_seconds)) = decode_frame(&input, target, &filter).await? else {
            continue;
        };
        if !(0.0..duration_seconds).contains(&time_seconds)
            || manifest
                .frames
                .last()
                .is_some_and(|last| time_seconds <= last.time_seconds)
        {
            continue;
        }

        let count = manifest.frames.len();
        let page_number = count / TILES_PER_PAGE;
        let slot = (count % TILES_PER_PAGE) as u32;
        let frame = Frame {
            time_seconds,
            page: page_name(page_number),
            x: slot % COLUMNS * TILE_WIDTH,
            y: slot / COLUMNS * TILE_HEIGHT,
            width: TILE_WIDTH,
            height: TILE_HEIGHT,
        };
        imageops::replace(&mut page, &image, i64::from(frame.x), i64::from(frame.y));
        manifest.frames.push(frame);

        if manifest.frames.len() % TILES_PER_PAGE == 0 {
            write_page(staging.path(), page_number, &page)?;
            page = RgbImage::new(manifest.width, manifest.height);
        }
    }

    ensure!(
        !manifest.frames.is_empty(),
        "preview source has no usable frames"
    );
    if manifest.frames.len() % TILES_PER_PAGE != 0 {
        write_page(
            staging.path(),
            manifest.frames.len() / TILES_PER_PAGE,
            &page,
        )?;
    }
    std::fs::write(
        staging.path().join(MANIFEST_FILENAME),
        serde_json::to_vec(&manifest)?,
    )
    .context("write preview manifest")?;
    // A directory rename publishes every page and the index together. Staging
    // is removed automatically after an error or cancellation before this point.
    std::fs::rename(staging.path(), output).context("publish preview cache entry")?;
    Ok(manifest)
}

fn page_name(number: usize) -> String {
    format!("page-{number}.jpg")
}

fn write_page(staging: &Path, number: usize, page: &RgbImage) -> Result<()> {
    let mut encoded = Vec::new();
    JpegEncoder::new_with_quality(&mut encoded, 64).encode_image(page)?;
    ensure!(encoded.len() <= MAX_PAGE_BYTES, "preview page too large");
    std::fs::write(staging.join(page_name(number)), encoded).context("write preview page")
}

enum Transfer {
    Sdr,
    Pq,
    Hlg,
}

async fn video_transfer(input: &Path) -> Result<Transfer> {
    let mut command = background_tool("ffprobe");
    command
        .args(["-v", "error"])
        .args(media_args())
        .args([
            "-select_streams",
            "V:0",
            "-show_entries",
            "stream=color_transfer",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
        ])
        .arg(input);
    let (stdout, _) = run_tool(command, 1024).await?;
    Ok(match String::from_utf8_lossy(&stdout).trim() {
        "smpte2084" => Transfer::Pq,
        "arib-std-b67" => Transfer::Hlg,
        _ => Transfer::Sdr,
    })
}

fn frame_filter(transfer: Transfer) -> String {
    let tone_map = match transfer {
        Transfer::Pq => Some("smpte2084"),
        Transfer::Hlg => Some("arib-std-b67"),
        Transfer::Sdr => None,
    };
    let tone_map = tone_map.map_or_else(String::new, |transfer| {
        format!(
            "zscale=pin=bt2020:p=bt2020:tin={transfer}:min=bt2020nc:t=linear:m=gbr:npl=100,format=gbrpf32le,tonemap=tonemap=hable:desat=0,zscale=p=bt709:t=bt709:m=bt709:r=tv,format=yuv420p,"
        )
    });
    format!("showinfo=checksum=0,{FIT_FRAME},{tone_map}{PAD_FRAME}")
}

fn media_args() -> [&'static str; 10] {
    [
        "-max_alloc",
        "67108864",
        "-protocol_whitelist",
        "file",
        "-format_whitelist",
        MEDIA_FORMATS,
        "-probesize",
        "8388608",
        "-analyzeduration",
        "4000000",
    ]
}

async fn decode_frame(input: &Path, target: f64, filter: &str) -> Result<Option<(RgbImage, f64)>> {
    let mut command = background_tool("ffmpeg");
    command
        .args([
            "-hide_banner",
            "-nostdin",
            "-nostats",
            "-loglevel",
            "info",
            "-copyts",
            "-start_at_zero",
            "-filter_threads",
            "1",
            "-ss",
        ])
        .arg(format!("{target:.3}"))
        .args(media_args())
        .args(["-threads", "1", "-i"])
        .arg(input)
        .args(["-map", "0:V:0", "-an", "-dn", "-sn", "-vf", filter])
        .args([
            "-frames:v",
            "1",
            "-fps_mode",
            "passthrough",
            "-threads",
            "1",
            "-pix_fmt",
            "rgb24",
            "-f",
            "rawvideo",
            "pipe:1",
        ]);
    let (rgb, log) = run_tool(command, FRAME_BYTES).await?;
    if rgb.is_empty() {
        return Ok(None);
    }
    let Some(time) = first_frame_time(&log) else {
        anyhow::bail!("preview frame timestamp is unavailable");
    };
    let frame = RgbImage::from_raw(TILE_WIDTH, TILE_HEIGHT, rgb)
        .context("preview frame dimensions did not match")?;
    Ok(Some((frame, time)))
}

fn first_frame_time(log: &[u8]) -> Option<f64> {
    String::from_utf8_lossy(log)
        .lines()
        .filter(|line| line.starts_with("[Parsed_showinfo_0 @"))
        .find_map(|line| {
            let (_, time) = line.split_once("pts_time:")?;
            let time: f64 = time.split_whitespace().next()?.parse().ok()?;
            time.is_finite().then_some(time)
        })
}

async fn run_tool(mut command: Command, output_limit: usize) -> Result<(Vec<u8>, Vec<u8>)> {
    timeout(MAX_PROCESS_TIME, async move {
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("start preview tool")?;
        let stdout = child.stdout.take().context("preview tool stdout")?;
        let stderr = child.stderr.take().context("preview tool stderr")?;
        let wait = async { child.wait().await.context("wait for preview tool") };
        let (bytes, log, status) = tokio::try_join!(
            read_bounded(stdout, output_limit),
            read_bounded(stderr, MAX_TOOL_LOG_BYTES),
            wait,
        )?;
        ensure!(status.success(), "preview tool failed ({status})");
        Ok((bytes, log))
    })
    .await
    .context("preview tool timed out")?
}

async fn read_bounded(stream: impl AsyncRead + Unpin, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    stream
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes)
        .await?;
    ensure!(bytes.len() <= limit, "preview tool output exceeded budget");
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn thumbnail_sprites_contain_source_timed_letterboxed_frames() -> Result<()> {
        for tool in ["ffmpeg", "ffprobe"] {
            if !Command::new(tool)
                .arg("-version")
                .output()
                .await
                .is_ok_and(|output| output.status.success())
            {
                eprintln!("skipping preview generation: {tool} unavailable");
                return Ok(());
            }
        }

        let dir = tempfile::tempdir()?;
        let input = dir.path().join("sample.mkv");
        let output = dir.path().join("preview");
        let fixture = Command::new("ffmpeg")
            .args([
                "-nostdin", "-v", "error", "-f", "lavfi", "-i",
                "color=red:s=320x240:r=1/2:d=4[red];color=blue:s=320x240:r=1/2:d=16[blue];[red][blue]concat=n=2:v=1:a=0,setpts=PTS+5/TB",
                "-c:v", "ffv1",
            ])
            .arg(&input)
            .kill_on_drop(true)
            .output()
            .await?;
        assert!(
            fixture.status.success(),
            "{}",
            String::from_utf8_lossy(&fixture.stderr)
        );

        let manifest = generate(&input, 20.0, &output).await?;
        let saved: Manifest =
            serde_json::from_slice(&std::fs::read(output.join(MANIFEST_FILENAME))?)?;
        assert_eq!(saved.version, GENERATION_VERSION);
        assert_eq!(manifest.frames.len(), 2);
        assert_eq!(saved.frames.len(), 2);
        assert!(manifest.contains_page("page-0.jpg"));
        for denied in [
            "page-1.jpg",
            "page-00.jpg",
            "manifest.json",
            "../page-0.jpg",
        ] {
            assert!(!manifest.contains_page(denied));
        }
        let sprite = image::open(output.join("page-0.jpg"))?.into_rgb8();
        assert_eq!(sprite.dimensions(), (640, 270));
        for (index, color) in [[255u8, 0, 0], [0, 0, 255]].into_iter().enumerate() {
            let frame = &manifest.frames[index];
            // The second seek asks for 15 s, but the next source frame is at 16 s.
            assert_eq!(frame.time_seconds, [0.0, 16.0][index]);
            assert_eq!(
                (frame.x, frame.y, frame.width, frame.height),
                (index as u32 * 160, 0, 160, 90)
            );
            let actual = sprite.get_pixel(frame.x + 80, frame.y + 45).0;
            let bar = sprite.get_pixel(frame.x + 8, frame.y + 45).0;
            assert!(
                actual
                    .into_iter()
                    .zip(color)
                    .all(|(a, b)| a.abs_diff(b) <= 12)
            );
            assert!(bar.into_iter().all(|channel| channel < 12));
        }
        Ok(())
    }
}
