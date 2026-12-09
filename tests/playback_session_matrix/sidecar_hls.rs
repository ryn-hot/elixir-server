use std::{path::Path, time::Duration};

use super::{
    MatrixCase, PlaybackFixture, allow_uncertified_fixture, assert_direct_status, direct_get,
    enable_subtitle_switching, end_fixture_session, first_hls_resource, hls_reference, play_body,
    post_play, request_json, select_fixture_subtitle, session_id, setup_fixture, sign_up_user,
    stream_url, subtitle_inventory,
};
use anyhow::{Context, Result, ensure};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use uuid::Uuid;

const SIDECAR: &str = concat!(
    "1\n00:00:01,000 --> 00:00:02,000\nBefore the seek\n\n",
    "2\n00:00:04,000 --> 00:00:08,000\nAlready on screen\n\n",
    "3\n00:00:08,000 --> 00:00:09,000\nFollowing cue\n\n",
    "4\n00:00:11,000 --> 00:00:12,000\nLater cue\n",
);
const DELAYED_VIDEO_START_MS: i64 = 2125;
const ZERO_START_SIDECAR: &str = concat!(
    "1\n00:00:00,100 --> 00:00:00,300\nBefore the first video frame\n\n",
    "2\n00:00:01,250 --> 00:00:03,500\nCrosses the first video frame\n\n",
    "3\n00:00:04,000 --> 00:00:05,000\nAfter the first video frame\n",
);

fn configure(settings: &mut elixir_server::config::Settings) {
    enable_subtitle_switching(settings);
    allow_uncertified_fixture(settings);
    settings.playback.hardware_acceleration_enabled = false;
}

async fn write_media(path: &Path, delay_video: bool) -> Result<()> {
    let mut command = tokio::process::Command::new("ffmpeg");
    command
        .kill_on_drop(true)
        .args(["-hide_banner", "-nostdin", "-loglevel", "error", "-y"]);
    if delay_video {
        command.args([
            "-itsoffset",
            &format!("{:.3}", DELAYED_VIDEO_START_MS as f64 / 1000.0),
        ]);
    }
    command.args([
        "-f",
        "lavfi",
        "-i",
        "color=c=0x404040:s=320x180:r=24:d=16",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=220:sample_rate=48000:duration=16",
        "-map",
        "0:v:0",
        "-map",
        "1:a:0",
        "-c:v",
        "libx264",
        "-preset",
        if delay_video { "medium" } else { "ultrafast" },
        "-threads",
        "1",
        "-g",
        "24",
        "-pix_fmt",
        "yuv420p",
        "-c:a",
        "aac",
        "-ac",
        "2",
    ]);
    if delay_video {
        command.args(["-fps_mode:v", "passthrough"]);
    }
    let output = command.arg(path).output().await?;
    ensure!(
        output.status.success(),
        "could not build sidecar HLS fixture: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

async fn write_sidecar(fixture: &PlaybackFixture, contents: &str) -> Result<String> {
    let id = Uuid::new_v4().to_string();
    let path = fixture._dir.path().join("Sidecar speech.en.srt");
    tokio::fs::write(&path, contents).await?;
    sqlx::query(
        "INSERT INTO external_subtitles
            (id,media_file_id,path,language,title,format,is_default,is_forced,is_hearing_impaired)
         VALUES ($1,$2,$3,'eng','Fixture dialogue','srt',FALSE,FALSE,FALSE)",
    )
    .bind(&id)
    .bind(&fixture.media_file_id)
    .bind(path.to_string_lossy().as_ref())
    .execute(&fixture.state.db_pool)
    .await?;
    Ok(format!("sidecar:{id}"))
}

async fn subtitle_playlist(
    fixture: &PlaybackFixture,
    master_url: &str,
    title: &str,
) -> Result<(String, String)> {
    let master = await_video_playlist(fixture, master_url, "master playlist", false).await?;
    let name = format!("NAME=\"{title}\"");
    let subtitle = master
        .lines()
        .find(|line| line.starts_with("#EXT-X-MEDIA:TYPE=SUBTITLES") && line.contains(&name))
        .and_then(quoted_uri)
        .context("master playlist advertises the chosen sidecar")?;
    let subtitle_url = hls_reference(master_url, subtitle)?;
    Ok((subtitle_url, master))
}

fn quoted_uri(attributes: &str) -> Option<&str> {
    attributes
        .split_once("URI=\"")?
        .1
        .split_once('"')
        .map(|(uri, _)| uri)
}

async fn await_video_playlist(
    fixture: &PlaybackFixture,
    url: &str,
    kind: &str,
    needs_init: bool,
) -> Result<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let (status, _, bytes) = direct_get(&fixture.app, &fixture.token, url, None).await?;
        ensure!(
            matches!(status, StatusCode::OK | StatusCode::NOT_FOUND),
            "{kind} returned {status}"
        );
        let playlist = std::str::from_utf8(&bytes)?;
        let has_resource = status == StatusCode::OK && first_hls_resource(playlist).is_ok();
        let has_map = playlist
            .lines()
            .any(|line| line.starts_with("#EXT-X-MAP:") && quoted_uri(line).is_some());
        if has_resource && (!needs_init || has_map) {
            return Ok(playlist.to_owned());
        }
        let finished = playlist.contains("#EXT-X-ENDLIST");
        ensure!(
            !finished && tokio::time::Instant::now() < deadline,
            "{kind} did not publish its required entries ({status}, URI={has_resource}, init={has_map}, finished={finished})"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn assert_real_video_delivery(
    fixture: &PlaybackFixture,
    master_url: &str,
    master: &str,
    fmp4: bool,
) -> Result<i64> {
    let video_url = hls_reference(master_url, first_hls_resource(master)?)?;
    let video = await_video_playlist(fixture, &video_url, "video playlist", fmp4).await?;
    let init = video
        .lines()
        .find(|line| line.starts_with("#EXT-X-MAP:"))
        .and_then(quoted_uri);
    assert_eq!(init.is_some(), fmp4, "{video}");
    let segment_url = hls_reference(&video_url, first_hls_resource(&video)?)?;
    let (status, _, segment) = direct_get(&fixture.app, &fixture.token, &segment_url, None).await?;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&segment)
    );
    let mut media = Vec::new();
    if let Some(init) = init {
        let init_url = hls_reference(&video_url, init)?;
        let (status, _, bytes) = direct_get(&fixture.app, &fixture.token, &init_url, None).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bytes.get(4..8), Some(b"ftyp".as_slice()));
        assert!(segment.windows(4).any(|bytes| bytes == b"moof"));
        media.extend_from_slice(&bytes);
    } else {
        assert_eq!(segment.first(), Some(&0x47));
    }
    media.extend_from_slice(&segment);
    let path = fixture
        ._dir
        .path()
        .join(format!("video-clock-{}", Uuid::new_v4()));
    tokio::fs::write(&path, media).await?;
    let probe = tokio::process::Command::new("ffprobe")
        .kill_on_drop(true)
        .args([
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "stream=start_time",
            "-of",
            "default=nw=1:nk=1",
        ])
        .arg(&path)
        .output()
        .await?;
    ensure!(probe.status.success(), "could not read first video PTS");
    let timestamp = std::str::from_utf8(&probe.stdout)?
        .lines()
        .next()
        .context("first video timestamp")?;
    let seconds: f64 = timestamp
        .parse()
        .with_context(|| format!("invalid first video timestamp {timestamp:?}"))?;
    Ok((seconds * 1000.0).round() as i64)
}

async fn collect_text_segments(
    fixture: &PlaybackFixture,
    playlist_url: &str,
) -> Result<(String, Vec<(u64, u64, String)>)> {
    let playlist = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            let (status, _, bytes) =
                direct_get(&fixture.app, &fixture.token, playlist_url, None).await?;
            if status == StatusCode::OK {
                let playlist = std::str::from_utf8(&bytes)?;
                if playlist.contains("#EXT-X-ENDLIST") {
                    return Ok::<String, anyhow::Error>(playlist.to_owned());
                }
            } else {
                ensure!(
                    status == StatusCode::NOT_FOUND,
                    "subtitle playlist returned {status}: {}",
                    String::from_utf8_lossy(&bytes)
                );
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .context("subtitle playlist should finish for the short fixture")??;

    let mut first_url = None;
    let mut cues = Vec::new();
    for reference in playlist
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let url = hls_reference(playlist_url, reference)?;
        let (status, headers, bytes) = direct_get(&fixture.app, &fixture.token, &url, None).await?;
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
        assert!(
            headers
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.starts_with("text/vtt"))
        );
        let text = std::str::from_utf8(&bytes)?;
        assert!(text.starts_with("WEBVTT"), "{text}");
        let mut lines = text.lines();
        while let Some(line) = lines.next() {
            if let Some((start, end)) = line.split_once("-->") {
                let end = end.split_ascii_whitespace().next().context("cue end")?;
                let caption = lines.next().context("cue text")?.to_owned();
                let start_ms = milliseconds(start.trim(), '.')
                    .with_context(|| format!("invalid cue start in {line:?} for {caption:?}"))?;
                let end_ms = milliseconds(end, '.')
                    .with_context(|| format!("invalid cue end in {line:?} for {caption:?}"))?;
                cues.push((start_ms, end_ms, caption));
            }
        }
        first_url.get_or_insert(url);
    }
    Ok((
        first_url.context("subtitle playlist references a segment")?,
        cues,
    ))
}

fn milliseconds(time: &str, separator: char) -> Result<u64> {
    let (whole, fraction) = time
        .rsplit_once(separator)
        .context("millisecond subtitle timestamp")?;
    ensure!(fraction.len() == 3, "unexpected cue timing {time}");
    let mut seconds = 0;
    for field in whole.split(':') {
        seconds = 60 * seconds + field.parse::<u64>()?;
    }
    Ok(1000 * seconds + fraction.parse::<u64>()?)
}

fn assert_cues(
    actual: &[(u64, u64, String)],
    expected: &[(i64, i64, &str)],
    video_start: i64,
    source_keyframe: i64,
    fmp4: bool,
) {
    let map = |source: i64| {
        let relative = source - source_keyframe;
        if fmp4 {
            (relative + video_start).max(0)
        } else {
            relative.max(0) + video_start
        }
    };
    assert_eq!(actual.len(), expected.len(), "unexpected cues: {actual:?}");
    for ((start, end, text), &(source_start, source_end, caption)) in actual.iter().zip(expected) {
        assert_eq!(text, caption);
        assert!(
            (*start as i64 - map(source_start)).abs() <= 2
                && (*end as i64 - map(source_end)).abs() <= 2,
            "cue {text} is off the video clock: {start}–{end}, expected {}–{}",
            map(source_start),
            map(source_end)
        );
    }
}

async fn source_video_start_ms(path: &Path) -> Result<i64> {
    let probe = tokio::process::Command::new("ffprobe")
        .kill_on_drop(true)
        .args([
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "stream=start_time:format=start_time",
            "-of",
            "json",
        ])
        .arg(path)
        .output()
        .await?;
    ensure!(probe.status.success(), "could not read source video PTS");
    let probe: Value = serde_json::from_slice(&probe.stdout)?;
    let seconds = |field: &Value| -> Result<f64> {
        Ok(field.as_str().context("source clock start")?.parse()?)
    };
    let origin =
        seconds(&probe["streams"][0]["start_time"])? - seconds(&probe["format"]["start_time"])?;
    Ok((origin * 1000.0).round() as i64)
}

pub(super) async fn assert_corrected_track_hls(
    fixture: &PlaybackFixture,
    media_path: &Path,
    mut request: Value,
    revision: &str,
    managed_track: &str,
    corrected_srt: &str,
) -> Result<()> {
    let mut cues = Vec::new();
    let mut lines = corrected_srt.lines();
    while let Some(line) = lines.next() {
        if let Some((start, end)) = line.split_once("-->") {
            cues.push((
                milliseconds(start.trim(), ',')? as i64,
                milliseconds(end.trim(), ',')? as i64,
                lines.next().context("corrected cue text")?,
            ));
        }
    }

    // The dialogue fixture encodes at 24 fps with a keyframe every 24 video frames.
    let video_origin = source_video_start_ms(media_path).await?;
    let keyframe_at = |ms: i64| video_origin + (ms - video_origin).div_euclid(1000) * 1000;
    let switch_keyframe = keyframe_at(4375);
    let seek_keyframe = cues
        .iter()
        .map(|&(start, end, _)| (keyframe_at(start) + 1000, end))
        .find(|&(keyframe, end)| (8000..55000).contains(&keyframe) && keyframe + 500 < end)
        .map(|(keyframe, _)| keyframe)
        .context("recorded fixture must have a later cue spanning a video keyframe")?;

    request
        .as_object_mut()
        .context("recorded dialogue playback request")?
        .remove("subtitle_stream_index");
    request["subtitle_mode"] = json!("off");
    request["client_capabilities"]["supported_containers"] = json!(["mp4"]);
    request["client_capabilities"]["supported_subtitle_codecs"] = json!(["srt", "webvtt"]);
    for (segment_type, delivery) in [("fmp4", "hls_fmp4"), ("mpegts", "hls_mpegts")] {
        request["client_capabilities"]["supported_hls_segment_types"] = json!([segment_type]);
        let (status, off) = post_play(&fixture.app, Some(&fixture.token), request.clone()).await?;
        assert_eq!(status, StatusCode::OK, "{off}");
        assert_eq!(off["delivery"], delivery);
        let off_id = session_id(&off)?;
        let (status, playback) =
            select_fixture_subtitle(fixture, &fixture.token, off_id, revision, managed_track)
                .await?;
        assert_eq!(status, StatusCode::OK, "{playback}");
        assert_eq!(playback["selected_id"], managed_track);
        assert_eq!(playback["delivery"], delivery);
        assert_eq!(playback["mode"], "subtitle_transcode");
        assert_eq!(
            playback["playback_plan"]["subtitle_action"],
            "convert_text_to_webvtt"
        );
        end_fixture_session(fixture, off_id).await?;

        let selected_id = session_id(&playback)?;
        let master_url = stream_url(&playback)?;
        let fmp4 = segment_type == "fmp4";
        for (source_keyframe, seek_position) in [
            (switch_keyframe, None),
            (seek_keyframe, Some((seek_keyframe + 250) as f64 / 1000.0)),
        ] {
            if let Some(position) = seek_position {
                let (status, seek) = request_json(
                    &fixture.app,
                    &fixture.token,
                    Request::post(format!("/api/v1/sessions/{selected_id}/seek"))
                        .header("content-type", "application/json")
                        .body(Body::from(
                            json!({ "position_seconds": position }).to_string(),
                        ))?,
                )
                .await?;
                assert_eq!(status, StatusCode::OK, "{seek}");
            }
            let expected: Vec<_> = cues
                .iter()
                .copied()
                .filter(|&(_, end, _)| end > source_keyframe)
                .take(3)
                .collect();
            assert_eq!(expected.len(), 3, "need the active and following cues");
            if seek_position.is_some() {
                assert!(expected[0].0 < source_keyframe && source_keyframe < expected[0].1);
            }
            let (playlist_url, master) =
                subtitle_playlist(fixture, master_url, "Recorded dialogue")
                    .await
                    .with_context(|| {
                        format!("{delivery} corrected subtitle master at seek {seek_position:?}")
                    })?;
            let video_start = assert_real_video_delivery(fixture, master_url, &master, fmp4)
                .await
                .with_context(|| {
                    format!("{delivery} corrected subtitle video at seek {seek_position:?}")
                })?;
            let (_, mut delivered) = collect_text_segments(fixture, &playlist_url).await?;
            delivered.truncate(expected.len());
            assert_cues(&delivered, &expected, video_start, source_keyframe, fmp4);
        }
        end_fixture_session(fixture, selected_id).await?;
    }
    Ok(())
}

async fn assert_delayed_video_zero_start(case: &MatrixCase, fmp4: bool) -> Result<()> {
    let fixture = setup_fixture(case).await?;
    write_media(&fixture._dir.path().join(case.file_name), true).await?;
    let track = write_sidecar(&fixture, ZERO_START_SIDECAR).await?;
    let mut body = play_body(case, &fixture);
    body["subtitle_mode"] = json!("off");
    let (status, original) = post_play(&fixture.app, Some(&fixture.token), body).await?;
    assert_eq!(status, StatusCode::OK, "{original}");
    let original_id = session_id(&original)?;
    let inventory = subtitle_inventory(&fixture, original_id).await?;
    let revision = inventory["media_revision"]
        .as_str()
        .context("media revision")?;
    let (status, selected) = request_json(
        &fixture.app,
        &fixture.token,
        Request::post(format!("/api/v1/sessions/{original_id}/subtitles/select"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "track_id": track,
                    "media_revision": revision,
                    "position_seconds": 0.0,
                    "paused": true,
                })
                .to_string(),
            ))?,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{selected}");
    assert_eq!(selected["mode"], case.expected_mode);
    assert_eq!(selected["delivery"], case.expected_delivery);
    assert_eq!(selected["selected_id"], track);
    assert_eq!(selected["logical_position_seconds"], 0.0);

    let master_url = stream_url(&selected)?;
    let (playlist_url, master) =
        subtitle_playlist(&fixture, master_url, "Fixture dialogue").await?;
    let video_start = assert_real_video_delivery(&fixture, master_url, &master, fmp4).await?;
    let (_, cues) = collect_text_segments(&fixture, &playlist_url).await?;
    assert_cues(
        &cues,
        &[
            (1250, 3500, "Crosses the first video frame"),
            (4000, 5000, "After the first video frame"),
        ],
        video_start,
        DELAYED_VIDEO_START_MS,
        fmp4,
    );

    end_fixture_session(&fixture, original_id).await?;
    end_fixture_session(&fixture, session_id(&selected)?).await?;
    Ok(())
}

#[tokio::test]
async fn selected_sidecars_render_scoped_webvtt_at_nonzero_hls_seek() -> Result<()> {
    for (program, argument, required) in [
        ("ffmpeg", "-encoders", "libx264"),
        ("ffmpeg", "-bsfs", "setts"),
        ("ffprobe", "-version", "ffprobe version"),
    ] {
        if !tokio::process::Command::new(program)
            .args(["-hide_banner", argument])
            .output()
            .await
            .is_ok_and(|output| {
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains(required)
            })
        {
            eprintln!("skipping sidecar HLS fixture: {program} lacks {required}");
            return Ok(());
        }
    }

    for (name, segment_type, delivery) in [
        ("sidecar_hls_ts", "mpegts", "hls_mpegts"),
        ("sidecar_hls_fmp4", "fmp4", "hls_fmp4"),
    ] {
        let case = MatrixCase {
            name,
            file_name: "Synthetic.Free.Dialogue.mp4",
            container: "mp4",
            video_codec: "h264",
            audio_codec: "aac",
            width: 320,
            height: 180,
            bitrate_bps: 150_000,
            subtitle: None,
            network_type: "lan",
            client_capabilities: json!({
                "profile_version": 5,
                "client_kind": "web",
                "direct_play_preferred": false,
                "supported_containers": ["mp4"],
                "supported_video_codecs": ["h264"],
                "supported_audio_codecs": ["aac"],
                "supported_subtitle_codecs": ["webvtt"],
                "supported_hls_segment_types": [segment_type],
                "subtitle_rendering": "hls_webvtt",
                "quality_mode": "fixed",
                "max_bitrate_bps": 20_000_000,
            }),
            expected_mode: "subtitle_transcode",
            expected_delivery: delivery,
            configure,
        };
        let fixture = setup_fixture(&case).await?;
        write_media(&fixture._dir.path().join(case.file_name), false).await?;
        let track = write_sidecar(&fixture, SIDECAR).await?;

        let mut body = play_body(&case, &fixture);
        body["subtitle_mode"] = json!("off");
        let (status, original) = post_play(&fixture.app, Some(&fixture.token), body).await?;
        assert_eq!(status, StatusCode::OK, "{original}");
        let original_id = session_id(&original)?;
        let inventory = subtitle_inventory(&fixture, original_id).await?;
        assert!(
            inventory["tracks"]
                .as_array()
                .context("inventory tracks")?
                .iter()
                .any(|entry| entry["id"].as_str() == Some(track.as_str())),
            "{inventory}"
        );
        let revision = inventory["media_revision"]
            .as_str()
            .context("media revision")?;
        let (status, selected) =
            select_fixture_subtitle(&fixture, &fixture.token, original_id, revision, &track)
                .await?;
        assert_eq!(status, StatusCode::OK, "{selected}");
        assert_eq!(selected["delivery"], case.expected_delivery);
        assert_eq!(selected["mode"], case.expected_mode);
        assert_eq!(
            selected["playback_plan"]["subtitle_action"],
            "convert_text_to_webvtt"
        );
        assert_eq!(selected["selected_id"], track);
        assert!(
            selected["playback_plan"]
                .get("_external_text_subtitle")
                .is_none()
        );

        let selected_id = session_id(&selected)?;
        let master_url = stream_url(&selected)?;
        let (playlist_url, master) =
            subtitle_playlist(&fixture, master_url, "Fixture dialogue").await?;
        let fmp4 = segment_type == "fmp4";
        let video_start = assert_real_video_delivery(&fixture, master_url, &master, fmp4).await?;
        let (_, cues) = collect_text_segments(&fixture, &playlist_url).await?;
        // The copied video starts at the 4 s keyframe for this 4.375 s request.
        let expected = [
            (4000, 8000, "Already on screen"),
            (8000, 9000, "Following cue"),
            (11000, 12000, "Later cue"),
        ];
        assert_cues(&cues, &expected, video_start, 4000, fmp4);

        // Commit the replacement by retiring the previous stream before seeking.
        end_fixture_session(&fixture, original_id).await?;
        let (status, seek) = request_json(
            &fixture.app,
            &fixture.token,
            Request::post(format!("/api/v1/sessions/{selected_id}/seek"))
                .header("content-type", "application/json")
                .body(Body::from(json!({"position_seconds": 6.0}).to_string()))?,
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "{seek}");
        let (playlist_url, master) =
            subtitle_playlist(&fixture, master_url, "Fixture dialogue").await?;
        let video_start = assert_real_video_delivery(&fixture, master_url, &master, fmp4).await?;
        let (segment_url, cues) = collect_text_segments(&fixture, &playlist_url).await?;
        assert_cues(&cues, &expected, video_start, 6000, fmp4);

        let (_, other_token) = sign_up_user(
            &fixture.app,
            &fixture.state,
            &format!("{name}-other@example.com"),
        )
        .await?;
        for url in [&playlist_url, &segment_url] {
            assert_direct_status(
                &fixture.app,
                &other_token,
                url,
                None,
                StatusCode::UNAUTHORIZED,
            )
            .await?;
        }
        end_fixture_session(&fixture, selected_id).await?;
        assert_delayed_video_zero_start(&case, fmp4).await?;
    }
    Ok(())
}
