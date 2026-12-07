use std::process::Stdio;
use std::time::Duration;

use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use tokio::time::timeout;
use tokio::{io::AsyncReadExt, process::Command};

const PACKET_DURATION_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const FRAME_SIDE_DATA_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FfprobeStreams {
    pub streams: Vec<Stream>,
    pub format: Option<Format>,
    #[serde(default)]
    pub chapters: Vec<Chapter>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct FfprobeFrames {
    #[serde(default)]
    frames: Vec<Frame>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Frame {
    #[serde(rename = "stream_index")]
    stream_index: Option<i32>,
    #[serde(default, rename = "side_data_list")]
    side_data_list: Vec<Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Stream {
    pub index: Option<i32>,
    #[serde(rename = "codec_type")]
    pub codec_type: Option<String>,
    #[serde(rename = "codec_name")]
    pub codec_name: Option<String>,
    pub profile: Option<String>,
    pub level: Option<i32>,
    #[serde(rename = "codec_tag_string")]
    pub codec_tag_string: Option<String>,
    #[serde(rename = "pix_fmt")]
    pub pix_fmt: Option<String>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    #[serde(rename = "avg_frame_rate")]
    pub avg_frame_rate: Option<String>,
    #[serde(rename = "r_frame_rate")]
    pub r_frame_rate: Option<String>,
    #[serde(rename = "bits_per_raw_sample")]
    pub bits_per_raw_sample: Option<String>,
    #[serde(rename = "color_primaries")]
    pub color_primaries: Option<String>,
    #[serde(rename = "color_transfer")]
    pub color_transfer: Option<String>,
    #[serde(rename = "color_space")]
    pub color_space: Option<String>,
    pub channels: Option<i32>,
    #[serde(rename = "channel_layout")]
    pub channel_layout: Option<String>,
    #[serde(rename = "sample_rate")]
    pub sample_rate: Option<String>,
    #[serde(rename = "bit_rate")]
    pub bit_rate: Option<String>,
    #[serde(rename = "duration")]
    pub duration: Option<String>,
    #[serde(rename = "start_time")]
    pub start_time: Option<String>,
    pub tags: Option<HashMap<String, String>>,
    pub disposition: Option<Disposition>,
    #[serde(default, rename = "side_data_list")]
    pub side_data_list: Vec<Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Disposition {
    #[serde(rename = "default")]
    pub default_flag: Option<i32>,
    pub forced: Option<i32>,
    pub hearing_impaired: Option<i32>,
    pub captions: Option<i32>,
    pub descriptions: Option<i32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Format {
    pub duration: Option<String>,
    #[serde(rename = "bit_rate")]
    pub bit_rate: Option<String>,
    #[serde(rename = "format_name")]
    pub format_name: Option<String>,
    #[serde(rename = "format_long_name")]
    pub format_long_name: Option<String>,
    #[serde(rename = "start_time")]
    pub start_time: Option<String>,
    pub size: Option<String>,
    pub tags: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Chapter {
    pub id: Option<i64>,
    pub start_time: Option<String>,
    pub end_time: Option<String>,
    pub tags: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Default)]
pub struct MediaMetadata {
    pub container: Option<String>,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub bitrate_bps: Option<i64>,
    pub duration_seconds: Option<i32>,
    pub streams: Vec<Stream>,
    pub format: Option<Format>,
    pub chapters: Vec<Chapter>,
    pub raw_json: Value,
}

pub async fn probe(path: &str) -> anyhow::Result<MediaMetadata> {
    probe_metadata(path, None).await
}

/// Probe a server-local scan candidate using an opened, validated file.
pub(crate) async fn probe_local(
    path: &std::path::Path,
    input: std::fs::File,
) -> anyhow::Result<MediaMetadata> {
    let path = path.to_str().context("video path is not UTF-8")?;
    timeout(Duration::from_secs(20), probe_metadata(path, Some(&input)))
        .await
        .context("local video probe timed out")?
}

fn metadata_command<'a>(
    path: &'a str,
    input: Option<&std::fs::File>,
) -> anyhow::Result<(Command, &'a str)> {
    let mut command = Command::new("ffprobe");
    command.kill_on_drop(true);
    let Some(_input) = input else {
        return Ok((command, path));
    };
    command
        .args(["-protocol_whitelist", "file"])
        .args([
            "-format_whitelist",
            "matroska,webm,mov,mp4,m4a,3gp,3g2,mj2,avi,asf,mpegts,mpeg,ogg",
        ])
        .args(["-max_streams", "256"]);
    #[cfg(unix)]
    {
        use std::io::{Seek, SeekFrom};
        let mut input = _input;
        input.seek(SeekFrom::Start(0))?;
        command.stdin(Stdio::from(input.try_clone()?));
        return Ok((command, "/dev/fd/0"));
    }
    #[cfg(not(unix))]
    Ok((command, path))
}

async fn metadata_output(
    command: &mut Command,
    bounded: bool,
) -> anyhow::Result<std::process::Output> {
    command.stdout(Stdio::piped());
    if !bounded {
        return Ok(command.output().await?);
    }
    const MAX_JSON_BYTES: u64 = 4 * 1024 * 1024;
    let mut child = command.stderr(Stdio::null()).spawn()?;
    let stdout = child.stdout.take().context("ffprobe stdout is missing")?;
    let mut bytes = Vec::new();
    stdout
        .take(MAX_JSON_BYTES + 1)
        .read_to_end(&mut bytes)
        .await?;
    anyhow::ensure!(
        bytes.len() as u64 <= MAX_JSON_BYTES,
        "local video probe output exceeds limit"
    );
    Ok(std::process::Output {
        status: child.wait().await?,
        stdout: bytes,
        stderr: Vec::new(),
    })
}

async fn probe_metadata(
    path: &str,
    local: Option<&std::fs::File>,
) -> anyhow::Result<MediaMetadata> {
    let (mut command, input) = metadata_command(path, local)?;
    command
        .arg("-v")
        .arg("quiet")
        .arg("-print_format")
        .arg("json")
        .arg("-show_format")
        .arg("-show_streams")
        .arg("-show_chapters")
        .arg("-i")
        .arg(input);
    let output = metadata_output(&mut command, local.is_some())
        .await
        .context("failed to run ffprobe")?;

    if !output.status.success() {
        anyhow::bail!(
            "ffprobe failed with code {:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let raw_json: Value =
        serde_json::from_slice(&output.stdout).context("failed to parse ffprobe json")?;
    let mut parsed: FfprobeStreams =
        serde_json::from_value(raw_json.clone()).context("failed to parse ffprobe json")?;

    match timeout(
        FRAME_SIDE_DATA_PROBE_TIMEOUT,
        probe_video_frame_side_data(path, local),
    )
    .await
    {
        Ok(Ok(frames)) => merge_frame_side_data(&mut parsed.streams, frames),
        Ok(Err(err)) => {
            tracing::debug!(
                path,
                error = %err,
                "ffprobe frame side-data probe failed; using stream side data only"
            );
        }
        Err(_) => {
            tracing::debug!(
                path,
                timeout_seconds = FRAME_SIDE_DATA_PROBE_TIMEOUT.as_secs(),
                "ffprobe frame side-data probe timed out; using stream side data only"
            );
        }
    }

    let mut meta = MediaMetadata::default();
    let mut format_duration_seconds: Option<i32> = None;
    let mut stream_duration_seconds: Option<i32> = None;

    if let Some(fmt) = parsed.format.clone() {
        meta.container = fmt.format_name;
        meta.bitrate_bps = fmt.bit_rate.as_ref().and_then(|b| b.parse::<i64>().ok());
        format_duration_seconds = fmt
            .duration
            .as_ref()
            .and_then(|d| d.parse::<f32>().ok())
            .map(|d| d.round() as i32);
        meta.duration_seconds = format_duration_seconds;
    }

    meta.streams = parsed.streams.clone();
    meta.format = parsed.format;
    meta.chapters = parsed.chapters;
    meta.raw_json = raw_json;
    for stream in parsed.streams {
        match stream.codec_type.as_deref() {
            Some("video") => {
                meta.video_codec = stream.codec_name.clone();
                meta.width = stream.width;
                meta.height = stream.height;
                if stream_duration_seconds.is_none() {
                    stream_duration_seconds = stream
                        .duration
                        .as_ref()
                        .and_then(|d| d.parse::<f32>().ok())
                        .map(|d| d.round() as i32);
                    if stream_duration_seconds.is_some() {
                        meta.duration_seconds = stream_duration_seconds;
                    }
                }
            }
            Some("audio") => {
                meta.audio_codec = stream.codec_name.clone();
            }
            _ => {}
        }
    }

    if stream_duration_seconds.is_none() {
        match timeout(
            PACKET_DURATION_PROBE_TIMEOUT,
            probe_video_duration_by_packets(path, local),
        )
        .await
        {
            Ok(Ok(packet_duration)) => {
                let packet_seconds = packet_duration.round() as i32;
                if packet_seconds > 0 {
                    match format_duration_seconds {
                        Some(format_seconds)
                            if format_seconds as f64 > (packet_seconds as f64 * 1.1) =>
                        {
                            meta.duration_seconds = Some(packet_seconds);
                        }
                        None => {
                            meta.duration_seconds = Some(packet_seconds);
                        }
                        _ => {}
                    }
                }
            }
            Ok(Err(err)) => {
                tracing::debug!(
                    path,
                    error = %err,
                    "ffprobe packet duration probe failed; using format duration"
                );
            }
            Err(_) => {
                tracing::warn!(
                    path,
                    timeout_seconds = PACKET_DURATION_PROBE_TIMEOUT.as_secs(),
                    "ffprobe packet duration probe timed out; using format duration"
                );
            }
        }
    }

    Ok(meta)
}

pub async fn ffprobe_version() -> anyhow::Result<String> {
    let output = Command::new("ffprobe")
        .arg("-version")
        .stdout(Stdio::piped())
        .output()
        .await
        .context("failed to spawn ffprobe -version")?;

    if !output.status.success() {
        anyhow::bail!(
            "ffprobe -version failed with code {:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    Ok(stdout
        .lines()
        .next()
        .unwrap_or("ffprobe version unknown")
        .to_string())
}

async fn probe_video_duration_by_packets(
    path: &str,
    local: Option<&std::fs::File>,
) -> anyhow::Result<f32> {
    let (mut command, input) = metadata_command(path, local)?;
    command
        .arg("-v")
        .arg("error")
        .arg("-select_streams")
        .arg("v:0")
        .arg("-show_entries")
        .arg("packet=pts_time")
        .arg("-of")
        .arg("csv=p=0")
        .arg("-i")
        .arg(input);
    let output = metadata_output(&mut command, local.is_some())
        .await
        .context("failed to probe packet timestamps")?;

    if !output.status.success() {
        anyhow::bail!(
            "ffprobe packets failed with code {:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let last = stdout.lines().rev().find(|line| !line.trim().is_empty());
    let last = last.ok_or_else(|| anyhow::anyhow!("no packet timestamps found"))?;
    let value = last
        .trim()
        .parse::<f32>()
        .context("failed to parse packet pts_time")?;
    Ok(value)
}

async fn probe_video_frame_side_data(
    path: &str,
    local: Option<&std::fs::File>,
) -> anyhow::Result<FfprobeFrames> {
    let (mut command, input) = metadata_command(path, local)?;
    command
        .arg("-v")
        .arg("error")
        .arg("-print_format")
        .arg("json")
        .arg("-select_streams")
        .arg("v")
        .arg("-read_intervals")
        .arg("%+#5")
        .arg("-show_frames")
        .arg("-show_entries")
        .arg("frame=stream_index,media_type,side_data_list")
        .arg("-i")
        .arg(input);
    let output = metadata_output(&mut command, local.is_some())
        .await
        .context("failed to probe video frame side data")?;

    if !output.status.success() {
        anyhow::bail!(
            "ffprobe frame side-data probe failed with code {:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    serde_json::from_slice(&output.stdout).context("failed to parse ffprobe frame side-data json")
}

fn merge_frame_side_data(streams: &mut [Stream], frames: FfprobeFrames) {
    for frame in frames.frames {
        if frame.side_data_list.is_empty() {
            continue;
        }
        let stream = match frame.stream_index {
            Some(stream_index) => streams.iter_mut().find(|stream| {
                stream.codec_type.as_deref() == Some("video") && stream.index == Some(stream_index)
            }),
            None => streams
                .iter_mut()
                .find(|stream| stream.codec_type.as_deref() == Some("video")),
        };
        let Some(stream) = stream else {
            continue;
        };
        let mut seen = stream
            .side_data_list
            .iter()
            .map(side_data_key)
            .collect::<BTreeSet<_>>();
        for side_data in frame.side_data_list {
            let key = side_data_key(&side_data);
            if seen.insert(key) {
                stream.side_data_list.push(side_data);
            }
        }
    }
}

fn side_data_key(side_data: &Value) -> String {
    side_data
        .get("side_data_type")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| side_data.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_large_matroska_chapter_ids() {
        let parsed: FfprobeStreams = serde_json::from_value(serde_json::json!({
            "streams": [],
            "format": {
                "format_name": "matroska,webm",
                "duration": "8673.152000",
                "size": "13725805503"
            },
            "chapters": [{
                "id": 6562625086751577810_i64,
                "time_base": "1/1000000000",
                "start": 0,
                "start_time": "0.000000",
                "end": 867313000000_i64,
                "end_time": "867.313000",
                "tags": {
                    "title": "Chapter 01"
                }
            }]
        }))
        .expect("ffprobe json should parse");

        assert_eq!(parsed.chapters[0].id, Some(6562625086751577810_i64));
    }

    #[test]
    fn merges_video_frame_side_data_into_matching_stream_without_duplicates() {
        let mut streams = vec![
            Stream {
                index: Some(0),
                codec_type: Some("video".to_string()),
                codec_name: Some("hevc".to_string()),
                side_data_list: vec![serde_json::json!({
                    "side_data_type": "Mastering display metadata"
                })],
                ..Default::default()
            },
            Stream {
                index: Some(1),
                codec_type: Some("audio".to_string()),
                codec_name: Some("aac".to_string()),
                ..Default::default()
            },
        ];
        let frames = FfprobeFrames {
            frames: vec![Frame {
                stream_index: Some(0),
                side_data_list: vec![
                    serde_json::json!({
                        "side_data_type": "Mastering display metadata"
                    }),
                    serde_json::json!({
                        "side_data_type": "HDR Dynamic Metadata SMPTE2094-40 (HDR10+)"
                    }),
                ],
            }],
        };

        merge_frame_side_data(&mut streams, frames);

        assert_eq!(streams[0].side_data_list.len(), 2);
        assert!(
            streams[0]
                .side_data_list
                .iter()
                .any(|value| value.to_string().contains("HDR10+"))
        );
        assert!(streams[1].side_data_list.is_empty());
    }
}
