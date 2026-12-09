use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    MatrixCase, PlaybackFixture, end_fixture_session, observed_subtitle_regions,
    one_subtitle_delivery_slot, play_body, post_play, request_json, select_fixture_subtitle,
    session_id, setup_fixture, subtitle_inventory,
};

// The epoch defines one opaque rectangle at 1s. At 4s a Normal composition moves
// it using the existing object and palette. A clear composition removes it at 9s.
fn pgs_rectangle(initial_x: u16, moved_x: u16) -> Vec<u8> {
    const Y: u16 = 20;
    const WIDTH: u16 = 36;
    const HEIGHT: u16 = 26;
    let mut bytes = Vec::new();
    let mut segment = |stamp: u32, kind, payload: &[u8]| {
        bytes.extend_from_slice(b"PG");
        bytes.extend_from_slice(&stamp.to_be_bytes());
        bytes.extend_from_slice(&stamp.to_be_bytes());
        bytes.push(kind);
        bytes.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        bytes.extend_from_slice(payload);
    };
    let presentation = |number, state, x: u16| {
        let mut payload = vec![1, 64, 0, 180, 0x10, 0, number, state, 0, 0, 1, 0, 1, 0, 0];
        payload.extend_from_slice(&x.to_be_bytes());
        payload.extend_from_slice(&Y.to_be_bytes());
        payload
    };
    let window = |x| {
        let mut payload = vec![1, 0];
        for value in [x, Y, WIDTH, HEIGHT] {
            payload.extend_from_slice(&value.to_be_bytes());
        }
        payload
    };
    segment(90_000, 0x16, &presentation(1, 0x80, initial_x));
    segment(90_000, 0x17, &window(initial_x));
    segment(
        90_000,
        0x14,
        &[0, 0, 0, 16, 128, 128, 0, 1, 235, 128, 128, 255],
    );

    let object_length = (u32::from(WIDTH + 2) * u32::from(HEIGHT) + 4).to_be_bytes();
    let mut object = vec![0, 1, 0, 0xc0];
    object.extend_from_slice(&object_length[1..]);
    object.extend_from_slice(&WIDTH.to_be_bytes());
    object.extend_from_slice(&HEIGHT.to_be_bytes());
    for _ in 0..HEIGHT {
        object.resize(object.len() + usize::from(WIDTH), 1);
        object.extend_from_slice(&[0, 0]);
    }
    segment(90_000, 0x15, &object);
    segment(90_000, 0x80, &[]);

    segment(360_000, 0x16, &presentation(2, 0, moved_x));
    segment(360_000, 0x17, &window(moved_x));
    segment(360_000, 0x80, &[]);

    segment(810_000, 0x16, &[1, 64, 0, 180, 0x10, 0, 3, 0, 0, 0, 0]);
    segment(810_000, 0x80, &[]);
    bytes
}

async fn seek_bitmap(
    fixture: &PlaybackFixture,
    playback: &Value,
    position: f64,
) -> Result<(u32, u32)> {
    let session = session_id(playback)?;
    let (status, seek) = request_json(
        &fixture.app,
        &fixture.token,
        Request::post(format!("/api/v1/sessions/{session}/seek"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"position_seconds": position}).to_string(),
            ))?,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{seek}");
    observed_subtitle_regions(fixture, playback).await
}

fn assert_bitmap_regions(track: &str, at: f64, frame: (u32, u32), expected: (bool, bool)) {
    let (left, right) = frame;
    for (luma, visible) in [(left, expected.0), (right, expected.1)] {
        assert!(
            if visible { luma > 150 } else { luma < 100 },
            "{track} at {at}s: {left}, {right}"
        );
    }
}

async fn setup_bitmap_fixture() -> Result<(MatrixCase, PlaybackFixture, String)> {
    let case = MatrixCase {
        name: "bitmap_subtitle_switch",
        file_name: "Bitmap.Switch.mkv",
        container: "mkv",
        video_codec: "h264",
        audio_codec: "aac",
        width: 320,
        height: 180,
        bitrate_bps: 150_000,
        subtitle: None,
        network_type: "lan",
        client_capabilities: json!({
            "profile_id": "native_mpv_desktop", "profile_version": 5, "client_kind": "native_mpv",
            "supported_hls_segment_types": ["fmp4"], "image_subtitle_support": "native_or_burn_in",
            "subtitle_burn_policy": "automatic", "subtitle_rendering": "native",
        }),
        expected_mode: "video_transcode",
        expected_delivery: "hls_fmp4",
        configure: |settings| {
            one_subtitle_delivery_slot(settings);
            settings.playback.allow_direct_play = false;
        },
    };
    let fixture = setup_fixture(&case).await?;
    let media = fixture._dir.path().join(case.file_name);
    let embedded = fixture._dir.path().join("embedded.sup");
    let sidecar = fixture._dir.path().join("Bitmap.Switch.spa.sup");
    tokio::fs::write(&embedded, pgs_rectangle(266, 20)).await?;
    tokio::fs::write(&sidecar, pgs_rectangle(20, 266)).await?;
    let generated = tokio::process::Command::new("ffmpeg")
        .kill_on_drop(true)
        .args([
            "-hide_banner",
            "-nostdin",
            "-loglevel",
            "error",
            "-y",
            "-copyts",
        ])
        .args(["-f", "lavfi", "-i", "color=c=0x404040:s=320x180:r=24:d=12"])
        .args([
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=12",
        ])
        .arg("-i")
        .arg(&embedded)
        .args(["-map", "0:v:0", "-map", "1:a:0", "-map", "2:s:0"])
        .args([
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            "24",
            "-bf",
            "0",
            "-sc_threshold",
            "0",
            "-c:a",
            "aac",
            "-c:s",
            "copy",
        ])
        .arg(&media)
        .output()
        .await?;
    ensure!(
        generated.status.success(),
        "PGS fixture failed: {}",
        String::from_utf8_lossy(&generated.stderr)
    );

    let sidecar_id = Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO external_subtitles
         (id, media_file_id, path, language, title, format, is_default, is_forced, is_hearing_impaired)
         VALUES ($1, $2, $3, 'spa', 'Sidecar PGS', 'sup', 0, 0, 0)",
    )
    .bind(&sidecar_id)
    .bind(&fixture.media_file_id)
    .bind(sidecar.to_str().context("PGS sidecar path")?)
    .execute(&fixture.state.db_pool)
    .await?;
    Ok((case, fixture, sidecar_id))
}

async fn bitmap_request(
    fixture: &PlaybackFixture,
    session: &str,
    suffix: &str,
    body: &Value,
) -> Result<(StatusCode, Value)> {
    request_json(
        &fixture.app,
        &fixture.token,
        Request::post(format!("/api/v1/sessions/{session}/{suffix}"))
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))?,
    )
    .await
}

async fn finish_bitmap_request(
    fixture: &PlaybackFixture,
    session: &str,
    suffix: &str,
    body: &Value,
) -> Result<Value> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let (status, reply) = bitmap_request(fixture, session, suffix, body).await?;
            if status == StatusCode::OK {
                return Ok(reply);
            }
            assert_eq!(status, StatusCode::CONFLICT, "{reply}");
            assert_eq!(reply["code"], "subtitle_preparing", "{reply}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("bitmap preparation did not finish")?
}

#[tokio::test]
async fn bitmap_subtitles_switch_between_embedded_sidecar_and_off_during_a_cue() -> Result<()> {
    let (case, fixture, sidecar_id) = setup_bitmap_fixture().await?;

    let mut body = play_body(&case, &fixture);
    body["subtitle_mode"] = json!("off");
    let (status, mut active) = post_play(&fixture.app, Some(&fixture.token), body).await?;
    assert_eq!(status, StatusCode::OK, "{active}");
    let inventory = subtitle_inventory(&fixture, session_id(&active)?).await?;
    let revision = inventory["media_revision"]
        .as_str()
        .context("media revision")?;
    let sidecar_track = format!("sidecar:{sidecar_id}");
    for (switch, (track, left_visible, right_visible)) in [
        ("embedded:2", true, false),
        (sidecar_track.as_str(), false, true),
        ("off", false, false),
        ("embedded:2", true, false),
    ]
    .into_iter()
    .enumerate()
    {
        let predecessor = session_id(&active)?;
        let selected = if switch == 0 {
            let request = json!({
                "track_id": track,
                "media_revision": revision,
                "position_seconds": 4.375,
                "paused": true,
                "prepare_bitmap": true,
            });
            let (status, pending) =
                bitmap_request(&fixture, predecessor, "subtitles/select", &request).await?;
            assert_eq!(status, StatusCode::CONFLICT, "{pending}");
            assert_eq!(pending["code"], "subtitle_preparing");
            let replacements: i64 = sqlx::query_scalar(
                "SELECT CAST(COUNT(*) AS BIGINT) FROM playback_sessions WHERE replacement_session_id=$1",
            )
            .bind(predecessor)
            .fetch_one(&fixture.state.db_pool)
            .await?;
            assert_eq!(replacements, 0);
            assert_bitmap_regions(
                "off",
                0.0,
                observed_subtitle_regions(&fixture, &active).await?,
                (false, false),
            );
            finish_bitmap_request(&fixture, predecessor, "subtitles/select", &request).await?
        } else {
            let (status, selected) =
                select_fixture_subtitle(&fixture, &fixture.token, predecessor, revision, track)
                    .await?;
            assert_eq!(status, StatusCode::OK, "{selected}");
            selected
        };
        assert_eq!(selected["selected_id"], track);
        assert_eq!(selected["replaces_session_id"], predecessor);
        assert_eq!(selected["logical_position_seconds"], 4.375);
        if track != "off" {
            assert_eq!(selected["mode"], case.expected_mode);
            assert_eq!(selected["delivery"], case.expected_delivery);
            assert_eq!(selected["playback_plan"]["subtitle_action"], "burn_in");
        }
        let frame = observed_subtitle_regions(&fixture, &selected).await?;
        assert_bitmap_regions(track, 4.375, frame, (left_visible, right_visible));
        end_fixture_session(&fixture, predecessor).await?;
        active = selected;

        if switch < 2 {
            for (at, expected) in [
                (0.5, (false, false)),
                (1.25, (right_visible, left_visible)),
                (8.75, (left_visible, right_visible)),
                (10.0, (false, false)),
            ] {
                let frame = seek_bitmap(&fixture, &active, at).await?;
                assert_bitmap_regions(track, at, frame, expected);
            }
        }
    }
    let active_id = session_id(&active)?;
    end_fixture_session(&fixture, active_id).await?;
    Ok(())
}

#[tokio::test]
async fn cold_bitmap_seek_keeps_the_previous_output_until_the_track_is_ready() -> Result<()> {
    let (case, fixture, _) = setup_bitmap_fixture().await?;
    let mut body = play_body(&case, &fixture);
    body["subtitle_mode"] = json!("track");
    body["subtitle_stream_index"] = json!(2);
    let (status, playback) = post_play(&fixture.app, Some(&fixture.token), body).await?;
    assert_eq!(status, StatusCode::OK, "{playback}");
    assert_eq!(playback["playback_plan"]["subtitle_action"], "burn_in");
    assert_eq!(playback["playback_plan"]["selected_subtitle_track"], 2);
    let session = session_id(&playback)?;
    let id = Uuid::parse_str(session)?;
    assert_bitmap_regions(
        "embedded:2",
        0.0,
        observed_subtitle_regions(&fixture, &playback).await?,
        (false, false),
    );
    let prior = fixture
        .state
        .transcodes
        .seek_seconds(id)
        .await
        .context("running bitmap transcode")?;
    assert_eq!(playback["bitmap_seek_preparation"], true);
    let prepare = json!({"position_seconds": 4.375, "prepare_only": true});
    let (status, pending) = bitmap_request(&fixture, session, "seek", &prepare).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{pending}");
    assert_eq!(pending["code"], "subtitle_preparing");
    assert_eq!(fixture.state.transcodes.seek_seconds(id).await, Some(prior));
    assert_bitmap_regions(
        "embedded:2",
        0.0,
        observed_subtitle_regions(&fixture, &playback).await?,
        (false, false),
    );

    let ready = finish_bitmap_request(&fixture, session, "seek", &prepare).await?;
    assert_eq!(ready, json!({"ready": true}));
    assert_eq!(fixture.state.transcodes.seek_seconds(id).await, Some(prior));
    let body = json!({"position_seconds": 4.375, "prepare_bitmap": true});
    let (status, applied) = bitmap_request(&fixture, session, "seek", &body).await?;
    assert_eq!(status, StatusCode::OK, "{applied}");
    assert_eq!(fixture.state.transcodes.seek_seconds(id).await, Some(4.375));
    assert_bitmap_regions(
        "embedded:2",
        4.375,
        observed_subtitle_regions(&fixture, &playback).await?,
        (true, false),
    );
    end_fixture_session(&fixture, session).await?;
    Ok(())
}
