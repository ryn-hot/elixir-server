use std::{path::Path, time::UNIX_EPOCH};

use anyhow::{Context, Result};
use axum::{
    Router,
    body::{self, Body, Bytes},
    http::{Request, StatusCode, header},
};
use base64::{Engine as _, engine::general_purpose};
use elixir_server::{
    artwork::ArtworkService,
    auth::AuthService,
    config::{
        AuthConfig, ClassifierConfig, DatabaseConfig, LibraryConfig, RunEnvironment, SecretsConfig,
        ServerConfig, Settings, SignupMode, TelemetryConfig,
    },
    db::Database,
    extensions::ExtensionManager,
    http::router,
    library::LinkerService,
    metadata::MetadataService,
    secrets::SecretsManager,
    state::AppState,
};
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};
use tower::ServiceExt;
use uuid::Uuid;

#[path = "playback_session_matrix/bitmap_burn.rs"]
mod bitmap_burn;
#[path = "playback_session_matrix/sidecar_hls.rs"]
mod sidecar_hls;

struct PlaybackFixture {
    app: Router,
    state: AppState,
    token: String,
    item_id: String,
    media_file_id: String,
    _dir: TempDir,
}

struct MatrixCase {
    name: &'static str,
    file_name: &'static str,
    container: &'static str,
    video_codec: &'static str,
    audio_codec: &'static str,
    width: i32,
    height: i32,
    bitrate_bps: i64,
    subtitle: Option<SubtitleProbe>,
    network_type: &'static str,
    client_capabilities: Value,
    expected_mode: &'static str,
    expected_delivery: &'static str,
    configure: fn(&mut Settings),
}

#[derive(Clone, Copy)]
struct SubtitleProbe {
    codec: &'static str,
    kind: &'static str,
}

fn no_extra_config(_: &mut Settings) {}

fn allow_uncertified_fixture(settings: &mut Settings) {
    // Generated sources in this matrix fall outside the production certification corpus.
    settings.playback.unknown_performance_policy = "allow_best_effort".to_string();
}

fn enable_adaptive(settings: &mut Settings) {
    allow_uncertified_fixture(settings);
    settings.playback.allow_adaptive_transcode = true;
    settings.playback.adaptive_quality_enabled = true;
}

fn test_settings_with_db(_root: &Path) -> Settings {
    let master_key = general_purpose::STANDARD.encode([0u8; 32]);
    Settings {
        environment: RunEnvironment::Development,
        server: ServerConfig::default(),
        database: DatabaseConfig {
            url: "sqlite::memory:?cache=shared".to_string(),
            max_connections: 1,
            connect_timeout_seconds: 5,
        },
        library: LibraryConfig::default(),
        extensions: elixir_server::config::ExtensionsConfig::default(),
        auth: AuthConfig {
            // Each test signs its users up through the route, more than once.
            signup: SignupMode::Open,
            ..AuthConfig::default()
        },
        secrets: SecretsConfig {
            master_key: Some(master_key),
        },
        telemetry: TelemetryConfig::default(),
        metadata: elixir_server::config::MetadataConfig::default(),
        classifier: ClassifierConfig::default(),
        playback: elixir_server::config::PlaybackConfig::default(),
        media_interactions: elixir_server::config::MediaInteractionsConfig::default(),
        marketplace: elixir_server::config::MarketplaceConfig::default(),
        live: elixir_server::live::config::LiveConfig::default(),
        network: elixir_server::config::NetworkConfig::default(),
        library_curation: Default::default(),
        remote_access: elixir_server::remote_access::RemoteAccessConfig::default(),
    }
}

/// Signs a user up through the route, as a person would, and returns its id and sign-in.
async fn sign_up_user(app: &Router, state: &AppState, email: &str) -> Result<(Uuid, String)> {
    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/auth/signup")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"email": email, "password": "matrix-fixture-password"}).to_string(),
                ))?,
        )
        .await?;
    anyhow::ensure!(
        response.status().is_success(),
        "sign-up was refused: {}",
        response.status()
    );
    let tokens: Value =
        serde_json::from_slice(&body::to_bytes(response.into_body(), 1 << 20).await?)?;
    let token = tokens["access_token"]
        .as_str()
        .context("the sign-up answer has an access token")?
        .to_owned();
    let id: String = sqlx::query_scalar("SELECT id FROM users WHERE email = $1")
        .bind(email.to_lowercase())
        .fetch_one(&state.db_pool)
        .await?;
    Ok((Uuid::parse_str(&id)?, token))
}

async fn setup_fixture(case: &MatrixCase) -> Result<PlaybackFixture> {
    let dir = tempdir()?;
    let mut settings = test_settings_with_db(dir.path());
    settings.auth.access_token_secret = format!("phase15-{}-secret", case.name);
    settings.extensions.storage_root = dir.path().join("extensions").to_string_lossy().into_owned();
    (case.configure)(&mut settings);

    let database = Database::connect(&settings.database).await?;
    // The server's own tables: a sign-in is now checked against its session in the database.
    database.run_migrations().await?;
    let auth_service = AuthService::new(settings.auth.clone())?;
    let metadata = MetadataService::new(elixir_server::config::MetadataConfig::default())?;
    let linkers = LinkerService::new(settings.classifier.clone())?;
    let artwork = ArtworkService::new(
        settings.library.artwork_cache_dir.clone(),
        settings.metadata.request_timeout_seconds,
    )?;
    let secrets = SecretsManager::from_settings(&settings)?;
    let state = AppState::new(
        settings,
        database,
        auth_service,
        ExtensionManager::new(),
        metadata,
        linkers,
        artwork,
        secrets,
    );
    let app = router(state.clone());

    let file_path = dir.path().join(case.file_name);
    tokio::fs::write(&file_path, b"0123456789").await?;

    let title = format!("Phase15 {}", case.name);
    let (_user_id, token) =
        sign_up_user(&app, &state, &format!("phase15-{}@example.com", case.name)).await?;

    let item_id = Uuid::new_v4().to_string();
    let media_file_id = Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO media_items (id, type, external_ids, title, year, runtime_seconds)
         VALUES (?, 'movie', '{}', ?, 2026, 60)",
    )
    .bind(&item_id)
    .bind(&title)
    .execute(&state.db_pool)
    .await?;
    sqlx::query(
        "INSERT INTO movies (id, title, year, runtime_seconds)
         VALUES (?, ?, 2026, 60)",
    )
    .bind(&item_id)
    .bind(&title)
    .execute(&state.db_pool)
    .await?;
    sqlx::query(
        "INSERT INTO media_files
            (id, media_item_id, path, size_bytes, container, video_codec, audio_codec, width, height, bitrate_bps, scan_state)
         VALUES (?, ?, ?, 10, ?, ?, ?, ?, ?, ?, 'ok')",
    )
    .bind(&media_file_id)
    .bind(&item_id)
    .bind(file_path.to_string_lossy().to_string())
    .bind(case.container)
    .bind(case.video_codec)
    .bind(case.audio_codec)
    .bind(case.width)
    .bind(case.height)
    .bind(case.bitrate_bps)
    .execute(&state.db_pool)
    .await?;
    sqlx::query("INSERT INTO movie_files (movie_id, media_file_id) VALUES (?, ?)")
        .bind(&item_id)
        .bind(&media_file_id)
        .execute(&state.db_pool)
        .await?;

    seed_media_probe(
        &state.db_pool,
        &media_file_id,
        &file_path,
        case.container,
        case.video_codec,
        case.audio_codec,
        case.width,
        case.height,
        case.bitrate_bps,
        case.subtitle,
    )
    .await?;

    Ok(PlaybackFixture {
        app,
        state,
        token,
        item_id,
        media_file_id,
        _dir: dir,
    })
}

async fn seed_media_probe(
    pool: &sqlx::AnyPool,
    media_file_id: &str,
    path: &Path,
    container: &str,
    video_codec: &str,
    audio_codec: &str,
    width: i32,
    height: i32,
    bitrate_bps: i64,
    subtitle: Option<SubtitleProbe>,
) -> Result<()> {
    let metadata = tokio::fs::metadata(path).await?;
    let source_size_bytes = metadata.len() as i64;
    let source_mtime_ms = metadata
        .modified()
        .ok()
        .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_millis() as i64);
    let subtitle_streams = subtitle
        .map(|subtitle| {
            vec![json!({
                "index": 2,
                "codec": subtitle.codec,
                "kind": subtitle.kind,
                "language": "eng",
                "title": "English",
                "is_default": true,
                "is_forced": false,
                "is_hearing_impaired": false,
                "external_path": null
            })]
        })
        .unwrap_or_default();
    let normalized = json!({
        "probe_version": elixir_server::playback::probe::MEDIA_CAPABILITIES_PROBE_VERSION,
        "ffprobe_version": "phase15-fixture",
        "probe_status": "ok",
        "probe_error": null,
        "probed_at": null,
        "path": path.to_string_lossy(),
        "container": {
            "format_names": [container],
            "canonical": container,
            "major_brand": null,
            "compatible_brands": []
        },
        "duration_seconds": 60.0,
        "size_bytes": source_size_bytes,
        "overall_bitrate_bps": bitrate_bps,
        "start_time_seconds": 0.0,
        "video_streams": [{
            "index": 0,
            "codec": video_codec,
            "profile": "High",
            "level": 41,
            "pixel_format": "yuv420p",
            "width": width,
            "height": height,
            "frame_rate": 24.0,
            "bit_depth": 8,
            "bitrate_bps": bitrate_bps,
            "color_primaries": null,
            "color_transfer": null,
            "color_matrix": null,
            "hdr10": false,
            "hdr10_plus": false,
            "dolby_vision": false,
            "mastering_metadata": false,
            "content_light_metadata": false,
            "dolby_vision_profile": null,
            "dolby_vision_has_hdr10_fallback": false,
            "is_default": true,
            "is_forced": false
        }],
        "audio_streams": [{
            "index": 1,
            "codec": audio_codec,
            "profile": null,
            "channels": 2,
            "channel_layout": "stereo",
            "sample_rate": 48000,
            "bitrate_bps": 192000,
            "language": "eng",
            "title": null,
            "is_default": true,
            "is_forced": false
        }],
        "subtitle_streams": subtitle_streams,
        "chapters_present": false,
        "attachments_present": false
    });

    sqlx::query("DELETE FROM media_file_probes WHERE media_file_id = ?")
        .bind(media_file_id)
        .execute(pool)
        .await?;
    sqlx::query(
        "INSERT INTO media_file_probes
            (media_file_id, probe_version, ffprobe_version, probe_status, probed_at,
             source_mtime_ms, source_size_bytes, normalized_json, raw_json, error,
             created_at, updated_at)
         VALUES (?, ?, 'phase15-fixture', 'ok', CURRENT_TIMESTAMP, ?, ?, ?, NULL, NULL, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
    )
    .bind(media_file_id)
    .bind(elixir_server::playback::probe::MEDIA_CAPABILITIES_PROBE_VERSION)
    .bind(source_mtime_ms)
    .bind(source_size_bytes)
    .bind(normalized.to_string())
    .execute(pool)
    .await?;

    Ok(())
}

fn play_body(case: &MatrixCase, fixture: &PlaybackFixture) -> Value {
    let mut body = json!({
        "media_item_id": fixture.item_id,
        "preferred_file_id": fixture.media_file_id,
        "network_type": case.network_type,
        "client_capabilities": case.client_capabilities
    });
    if case.subtitle.is_some() {
        body["subtitle_stream_index"] = json!(2);
    }
    body
}

async fn post_play(
    app: &Router,
    token: Option<&str>,
    body_value: Value,
) -> Result<(StatusCode, Value)> {
    let mut request = Request::post("/api/v1/play").header("content-type", "application/json");
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body_value.to_string()))?)
        .await?;
    let status = response.status();
    let bytes = body::to_bytes(response.into_body(), 1_048_576).await?;
    let json = serde_json::from_slice(&bytes).unwrap_or_else(|_| {
        json!({
            "raw": String::from_utf8_lossy(&bytes)
        })
    });
    Ok((status, json))
}

fn stream_url(play_json: &Value) -> Result<&str> {
    play_json
        .get("stream_url")
        .or_else(|| play_json.get("streamUrl"))
        .and_then(Value::as_str)
        .context("stream_url")
}

fn session_id(play_json: &Value) -> Result<&str> {
    play_json
        .get("session_id")
        .or_else(|| play_json.get("sessionId"))
        .and_then(Value::as_str)
        .context("session_id")
}

fn query_param(url: &str, key: &str) -> Option<String> {
    let query_and_fragment = url.split_once('?')?.1;
    let query = query_and_fragment
        .split_once('#')
        .map_or(query_and_fragment, |(query, _)| query);
    query.split('&').find_map(|pair| {
        let (pair_key, value) = pair.split_once('=')?;
        (pair_key == key).then(|| value.to_string())
    })
}

#[tokio::test]
async fn playback_session_matrix_covers_all_planner_modes_through_play_route() -> Result<()> {
    let browser = json!({
        "profile_version": 1,
        "client_kind": "web",
        "direct_play_preferred": false,
        "supported_containers": ["mp4"],
        "supported_video_codecs": ["h264"],
        "supported_audio_codecs": ["aac"],
        "supported_subtitle_codecs": [],
        "supported_hls_segment_types": ["fmp4"],
        "quality_mode": "fixed",
        "max_bitrate_bps": 20_000_000
    });
    let cases = vec![
        MatrixCase {
            name: "direct_play",
            file_name: "Phase15.Direct.Play.2026.mkv",
            container: "mkv",
            video_codec: "h264",
            audio_codec: "aac",
            width: 1280,
            height: 720,
            bitrate_bps: 2_000_000,
            subtitle: None,
            network_type: "lan",
            client_capabilities: json!({
                "profile_version": 1,
                "client_kind": "native_mpv",
                "direct_play_preferred": true,
                "supported_containers": ["mkv"],
                "supported_video_codecs": ["h264"],
                "supported_audio_codecs": ["aac"],
                "supported_subtitle_codecs": ["srt", "webvtt", "ass"],
                "quality_mode": "original"
            }),
            expected_mode: "direct_play",
            expected_delivery: "direct_file",
            configure: no_extra_config,
        },
        MatrixCase {
            name: "direct_stream",
            file_name: "Phase15.Direct.Stream.2026.mkv",
            container: "mkv",
            video_codec: "h264",
            audio_codec: "aac",
            width: 1280,
            height: 720,
            bitrate_bps: 2_000_000,
            subtitle: None,
            network_type: "lan",
            client_capabilities: browser.clone(),
            expected_mode: "direct_stream",
            expected_delivery: "hls_fmp4",
            configure: no_extra_config,
        },
        MatrixCase {
            name: "audio_transcode",
            file_name: "Phase15.Audio.Transcode.2026.mkv",
            container: "mkv",
            video_codec: "h264",
            audio_codec: "dts",
            width: 1280,
            height: 720,
            bitrate_bps: 3_000_000,
            subtitle: None,
            network_type: "lan",
            client_capabilities: browser.clone(),
            expected_mode: "audio_transcode",
            expected_delivery: "hls_fmp4",
            configure: no_extra_config,
        },
        MatrixCase {
            name: "subtitle_transcode",
            file_name: "Phase15.Subtitle.Transcode.2026.mp4",
            container: "mp4",
            video_codec: "h264",
            audio_codec: "aac",
            width: 1280,
            height: 720,
            bitrate_bps: 2_000_000,
            subtitle: Some(SubtitleProbe {
                codec: "subrip",
                kind: "text",
            }),
            network_type: "lan",
            client_capabilities: json!({
                "profile_version": 1,
                "client_kind": "web",
                "direct_play_preferred": false,
                "supported_containers": ["mp4"],
                "supported_video_codecs": ["h264"],
                "supported_audio_codecs": ["aac"],
                "supported_subtitle_codecs": ["webvtt"],
                "supported_hls_segment_types": ["fmp4"],
                "subtitle_rendering": "hls_webvtt",
                "quality_mode": "fixed",
                "max_bitrate_bps": 20_000_000
            }),
            expected_mode: "subtitle_transcode",
            expected_delivery: "hls_fmp4",
            configure: allow_uncertified_fixture,
        },
        MatrixCase {
            name: "video_transcode",
            file_name: "Phase15.Video.Transcode.2026.mkv",
            container: "mkv",
            video_codec: "h264",
            audio_codec: "aac",
            width: 1920,
            height: 1080,
            bitrate_bps: 8_000_000,
            subtitle: None,
            network_type: "wan",
            client_capabilities: json!({
                "profile_version": 1,
                "client_kind": "web",
                "direct_play_preferred": false,
                "supported_containers": ["mp4"],
                "supported_video_codecs": ["h264"],
                "supported_audio_codecs": ["aac"],
                "supported_hls_segment_types": ["fmp4"],
                "quality_mode": "fixed",
                "max_bitrate_bps": 3_000_000
            }),
            expected_mode: "video_transcode",
            expected_delivery: "hls_fmp4",
            configure: allow_uncertified_fixture,
        },
        MatrixCase {
            name: "adaptive_transcode",
            file_name: "Phase15.Adaptive.Transcode.2026.mkv",
            container: "mkv",
            video_codec: "h264",
            audio_codec: "aac",
            width: 1920,
            height: 1080,
            bitrate_bps: 8_000_000,
            subtitle: None,
            network_type: "wan",
            client_capabilities: json!({
                "profile_version": 1,
                "client_kind": "web",
                "direct_play_preferred": false,
                "supported_containers": ["mp4"],
                "supported_video_codecs": ["h264"],
                "supported_audio_codecs": ["aac"],
                "supported_hls_segment_types": ["fmp4"],
                "quality_mode": "automatic",
                "max_bitrate_bps": 20_000_000
            }),
            expected_mode: "adaptive_transcode",
            expected_delivery: "hls_adaptive_fmp4",
            configure: enable_adaptive,
        },
    ];

    for case in &cases {
        let fixture = setup_fixture(case).await?;
        let unauthenticated = post_play(&fixture.app, None, play_body(case, &fixture)).await?;
        assert_eq!(
            unauthenticated.0,
            StatusCode::UNAUTHORIZED,
            "{} should require auth",
            case.name
        );

        let (status, play_json) = post_play(
            &fixture.app,
            Some(&fixture.token),
            play_body(case, &fixture),
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::OK,
            "{} play body: {play_json}",
            case.name
        );
        assert_eq!(
            play_json.get("mode").and_then(Value::as_str),
            Some(case.expected_mode),
            "{}",
            play_json
        );
        assert_eq!(
            play_json.get("delivery").and_then(Value::as_str),
            Some(case.expected_delivery),
            "{}",
            play_json
        );
        assert_eq!(
            play_json
                .pointer("/playback_plan/mode")
                .and_then(Value::as_str),
            Some(case.expected_mode),
            "{}",
            play_json
        );
        assert_eq!(
            play_json
                .pointer("/playback_plan/delivery")
                .and_then(Value::as_str),
            Some(case.expected_delivery),
            "{}",
            play_json
        );
        assert_eq!(
            play_json
                .get("server_seek_required")
                .and_then(Value::as_bool),
            Some(case.expected_mode != "direct_play")
        );

        let session_id = session_id(&play_json)?;
        let stream_url = stream_url(&play_json)?;
        let session_token = query_param(stream_url, "session").context("session token in URL")?;
        let persisted: (String, String, String, String) = sqlx::query_as(
            "SELECT
                    COALESCE(playback_plan_json, ''),
                    COALESCE(transcode_state, ''),
                    COALESCE(job_state_json, ''),
                    COALESCE(client_capabilities, '')
                 FROM playback_sessions WHERE id = ? LIMIT 1",
        )
        .bind(session_id)
        .fetch_one(&fixture.state.db_pool)
        .await?;
        for value in [&persisted.0, &persisted.1, &persisted.2, &persisted.3] {
            assert!(
                !value.contains(&session_token) && !value.contains(stream_url),
                "{} persisted state leaked tokenized URL/token: {value}",
                case.name
            );
        }

        if case.expected_mode == "direct_play" {
            assert!(
                fixture
                    .state
                    .transcodes
                    .snapshot(Uuid::parse_str(session_id)?)
                    .await
                    .is_none(),
                "direct play must not start an FFmpeg job"
            );
        }
    }

    Ok(())
}

#[tokio::test]
async fn direct_play_route_enforces_ranges_session_owner_end_and_expiry() -> Result<()> {
    let case = MatrixCase {
        name: "direct_route_security",
        file_name: "Phase15.Direct.Route.Security.2026.mkv",
        container: "mkv",
        video_codec: "h264",
        audio_codec: "aac",
        width: 1280,
        height: 720,
        bitrate_bps: 2_000_000,
        subtitle: None,
        network_type: "lan",
        client_capabilities: json!({
            "profile_version": 1,
            "client_kind": "native_mpv",
            "direct_play_preferred": true,
            "supported_containers": ["mkv"],
            "supported_video_codecs": ["h264"],
            "supported_audio_codecs": ["aac"],
            "quality_mode": "original"
        }),
        expected_mode: "direct_play",
        expected_delivery: "direct_file",
        configure: no_extra_config,
    };
    let fixture = setup_fixture(&case).await?;
    let (status, play_json) = post_play(
        &fixture.app,
        Some(&fixture.token),
        play_body(&case, &fixture),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{play_json}");
    let direct_stream_url = stream_url(&play_json)?.to_string();
    let direct_session_id = session_id(&play_json)?.to_string();
    let media_file_id = play_json
        .get("media_file_id")
        .or_else(|| play_json.get("mediaFileId"))
        .and_then(Value::as_str)
        .context("media_file_id")?
        .to_string();

    assert_direct_status(
        &fixture.app,
        &fixture.token,
        &direct_stream_url,
        None,
        StatusCode::OK,
    )
    .await?;
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        &direct_stream_url,
        Some("bytes=0-3"),
        StatusCode::PARTIAL_CONTENT,
    )
    .await?;
    let middle = direct_get(
        &fixture.app,
        &fixture.token,
        &direct_stream_url,
        Some("bytes=4-6"),
    )
    .await?;
    assert_eq!(middle.0, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&middle.2[..], b"456");
    let suffix = direct_get(
        &fixture.app,
        &fixture.token,
        &direct_stream_url,
        Some("bytes=-3"),
    )
    .await?;
    assert_eq!(suffix.0, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&suffix.2[..], b"789");
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        &direct_stream_url,
        Some("bytes=abc"),
        StatusCode::RANGE_NOT_SATISFIABLE,
    )
    .await?;
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        &direct_stream_url,
        Some("bytes=99-120"),
        StatusCode::RANGE_NOT_SATISFIABLE,
    )
    .await?;

    let head = fixture
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method("HEAD")
                .uri(&direct_stream_url)
                .header("authorization", format!("Bearer {}", fixture.token))
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(head.status(), StatusCode::OK);
    assert!(
        body::to_bytes(head.into_body(), 1_048_576)
            .await?
            .is_empty()
    );

    let missing_session_url = direct_stream_url
        .split_once('?')
        .map(|(path, _)| path.to_string())
        .context("query string")?;
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        &missing_session_url,
        None,
        StatusCode::UNAUTHORIZED,
    )
    .await?;

    let (_other_user, other_token) = sign_up_user(
        &fixture.app,
        &fixture.state,
        "phase15-other-owner@example.com",
    )
    .await?;
    assert_direct_status(
        &fixture.app,
        &other_token,
        &direct_stream_url,
        None,
        StatusCode::UNAUTHORIZED,
    )
    .await?;

    let other_file_id = Uuid::new_v4().to_string();
    let other_path = fixture._dir.path().join("Phase15.Other.File.2026.mkv");
    tokio::fs::write(&other_path, b"abcdefghij").await?;
    sqlx::query(
        "INSERT INTO media_files
            (id, media_item_id, path, size_bytes, container, video_codec, audio_codec, width, height, bitrate_bps, scan_state)
         VALUES (?, ?, ?, 10, 'mkv', 'h264', 'aac', 1280, 720, 2000000, 'ok')",
    )
    .bind(&other_file_id)
    .bind(&fixture.item_id)
    .bind(other_path.to_string_lossy().to_string())
    .execute(&fixture.state.db_pool)
    .await?;
    let tampered_url = direct_stream_url.replacen(&media_file_id, &other_file_id, 1);
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        &tampered_url,
        None,
        StatusCode::UNAUTHORIZED,
    )
    .await?;

    let detail = request_json(
        &fixture.app,
        &fixture.token,
        Request::get(format!("/api/v1/sessions/{direct_session_id}")).body(Body::empty())?,
    )
    .await?;
    assert_eq!(detail.0, StatusCode::OK, "{}", detail.1);
    let poll = request_json(
        &fixture.app,
        &fixture.token,
        Request::get(format!("/api/v1/sessions/{direct_session_id}/poll")).body(Body::empty())?,
    )
    .await?;
    assert_eq!(poll.0, StatusCode::OK, "{}", poll.1);
    let seek = request_json(
        &fixture.app,
        &fixture.token,
        Request::post(format!("/api/v1/sessions/{direct_session_id}/seek"))
            .header("content-type", "application/json")
            .body(Body::from(json!({ "position_seconds": 5.0 }).to_string()))?,
    )
    .await?;
    assert_eq!(seek.0, StatusCode::UNAUTHORIZED, "{}", seek.1);

    let end = request_json(
        &fixture.app,
        &fixture.token,
        Request::post(format!("/api/v1/sessions/{direct_session_id}/end")).body(Body::empty())?,
    )
    .await?;
    assert_eq!(end.0, StatusCode::OK, "{}", end.1);
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        &direct_stream_url,
        None,
        StatusCode::UNAUTHORIZED,
    )
    .await?;

    let (status, play_json) = post_play(
        &fixture.app,
        Some(&fixture.token),
        play_body(&case, &fixture),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{play_json}");
    let expired_stream_url = stream_url(&play_json)?.to_string();
    let expired_session_id = session_id(&play_json)?.to_string();
    sqlx::query("UPDATE playback_sessions SET updated_at = '2000-01-01 00:00:00' WHERE id = ?")
        .bind(&expired_session_id)
        .execute(&fixture.state.db_pool)
        .await?;
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        &expired_stream_url,
        None,
        StatusCode::UNAUTHORIZED,
    )
    .await?;
    let expired_state: String =
        sqlx::query_scalar("SELECT state FROM playback_sessions WHERE id = ? LIMIT 1")
            .bind(&expired_session_id)
            .fetch_one(&fixture.state.db_pool)
            .await?;
    assert_eq!(expired_state, "ended");

    Ok(())
}

#[tokio::test]
async fn direct_play_selected_external_subtitle_returns_scoped_sidecar_url() -> Result<()> {
    let case = MatrixCase {
        name: "direct_sidecar_subtitle",
        file_name: "Phase17.Direct.Sidecar.Subtitle.2026.mkv",
        container: "mkv",
        video_codec: "h264",
        audio_codec: "aac",
        width: 1280,
        height: 720,
        bitrate_bps: 2_000_000,
        subtitle: None,
        network_type: "lan",
        client_capabilities: json!({
            "profile_version": 4,
            "client_kind": "native_mpv",
            "direct_play_preferred": true,
            "supported_containers": ["mkv"],
            "supported_video_codecs": ["h264"],
            "supported_audio_codecs": ["aac"],
            "supported_subtitle_codecs": ["srt", "webvtt", "ass"],
            "subtitle_rendering": "sidecar",
            "ass_complexity_support": "native",
            "image_subtitle_support": "native_or_burn_in",
            "quality_mode": "original"
        }),
        expected_mode: "direct_play",
        expected_delivery: "direct_file",
        configure: no_extra_config,
    };
    let fixture = setup_fixture(&case).await?;
    let subtitle_id = Uuid::new_v4().to_string();
    let subtitle_path = fixture
        ._dir
        .path()
        .join("Phase17.Direct.Sidecar.Subtitle.2026.eng.srt");
    tokio::fs::write(
        &subtitle_path,
        "1\n00:00:00,000 --> 00:00:02,000\nsidecar subtitle\n",
    )
    .await?;
    sqlx::query(
        "INSERT INTO external_subtitles
            (id, media_file_id, path, language, title, format, is_default, is_forced, is_hearing_impaired)
         VALUES (?, ?, ?, 'eng', 'English sidecar', 'srt', 1, 0, 1)",
    )
    .bind(&subtitle_id)
    .bind(&fixture.media_file_id)
    .bind(subtitle_path.to_string_lossy().to_string())
    .execute(&fixture.state.db_pool)
    .await?;

    let mut body = play_body(&case, &fixture);
    body["subtitle_stream_index"] = json!(-100_000);
    let (status, play_json) = post_play(&fixture.app, Some(&fixture.token), body).await?;
    assert_eq!(status, StatusCode::OK, "{play_json}");
    assert_eq!(
        play_json.get("mode").and_then(Value::as_str),
        Some("direct_play")
    );
    assert_eq!(
        play_json
            .pointer("/playback_plan/subtitle_action")
            .and_then(Value::as_str),
        Some("passthrough"),
        "{play_json}"
    );
    let subtitle_url = play_json
        .get("subtitle_url")
        .or_else(|| play_json.get("subtitleUrl"))
        .and_then(Value::as_str)
        .context("subtitle_url")?;
    assert!(subtitle_url.contains(&fixture.media_file_id));
    assert!(subtitle_url.contains(&subtitle_id));

    let (subtitle_status, headers, bytes) =
        direct_get(&fixture.app, &fixture.token, subtitle_url, None).await?;
    assert_eq!(subtitle_status, StatusCode::OK);
    assert_eq!(
        headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/x-subrip; charset=utf-8")
    );
    assert!(String::from_utf8_lossy(&bytes).contains("sidecar subtitle"));

    let head = fixture
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method("HEAD")
                .uri(subtitle_url)
                .header("authorization", format!("Bearer {}", fixture.token))
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(head.status(), StatusCode::OK);
    assert!(
        body::to_bytes(head.into_body(), 1_048_576)
            .await?
            .is_empty()
    );

    let missing_session_url = subtitle_url
        .split_once('?')
        .map(|(path, _)| path.to_string())
        .context("query string")?;
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        &missing_session_url,
        None,
        StatusCode::UNAUTHORIZED,
    )
    .await?;

    let (_other_user, other_token) = sign_up_user(
        &fixture.app,
        &fixture.state,
        "phase17-sidecar-other@example.com",
    )
    .await?;
    assert_direct_status(
        &fixture.app,
        &other_token,
        subtitle_url,
        None,
        StatusCode::UNAUTHORIZED,
    )
    .await?;

    Ok(())
}

#[tokio::test]
async fn direct_play_external_subtitle_outside_media_directory_is_forbidden() -> Result<()> {
    let case = MatrixCase {
        name: "direct_sidecar_subtitle_escape",
        file_name: "Phase17.Direct.Sidecar.Escape.2026.mkv",
        container: "mkv",
        video_codec: "h264",
        audio_codec: "aac",
        width: 1280,
        height: 720,
        bitrate_bps: 2_000_000,
        subtitle: None,
        network_type: "lan",
        client_capabilities: json!({
            "profile_version": 4,
            "client_kind": "native_mpv",
            "direct_play_preferred": true,
            "supported_containers": ["mkv"],
            "supported_video_codecs": ["h264"],
            "supported_audio_codecs": ["aac"],
            "supported_subtitle_codecs": ["srt", "webvtt", "ass"],
            "subtitle_rendering": "sidecar",
            "quality_mode": "original"
        }),
        expected_mode: "direct_play",
        expected_delivery: "direct_file",
        configure: no_extra_config,
    };
    let fixture = setup_fixture(&case).await?;
    let outside_dir = tempdir()?;
    let subtitle_id = Uuid::new_v4().to_string();
    let outside_subtitle_path = outside_dir.path().join("outside-media-dir.srt");
    tokio::fs::write(
        &outside_subtitle_path,
        "1\n00:00:00,000 --> 00:00:02,000\noutside subtitle\n",
    )
    .await?;
    sqlx::query(
        "INSERT INTO external_subtitles
            (id, media_file_id, path, language, title, format, is_default, is_forced, is_hearing_impaired)
         VALUES (?, ?, ?, 'eng', 'Outside sidecar', 'srt', 1, 0, 0)",
    )
    .bind(&subtitle_id)
    .bind(&fixture.media_file_id)
    .bind(outside_subtitle_path.to_string_lossy().to_string())
    .execute(&fixture.state.db_pool)
    .await?;

    let mut body = play_body(&case, &fixture);
    body["subtitle_stream_index"] = json!(-100_000);
    let (status, play_json) = post_play(&fixture.app, Some(&fixture.token), body).await?;
    assert_eq!(status, StatusCode::OK, "{play_json}");
    let subtitle_url = play_json
        .get("subtitle_url")
        .or_else(|| play_json.get("subtitleUrl"))
        .and_then(Value::as_str)
        .context("subtitle_url")?;
    assert!(subtitle_url.contains(&subtitle_id), "{subtitle_url}");
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        subtitle_url,
        None,
        StatusCode::FORBIDDEN,
    )
    .await?;

    Ok(())
}

async fn request_json(
    app: &Router,
    token: &str,
    request: Request<Body>,
) -> Result<(StatusCode, Value)> {
    let (mut parts, body) = request.into_parts();
    parts
        .headers
        .insert("authorization", format!("Bearer {token}").parse()?);
    let response = app
        .clone()
        .oneshot(Request::from_parts(parts, body))
        .await?;
    let status = response.status();
    let bytes = body::to_bytes(response.into_body(), 1_048_576).await?;
    let json = serde_json::from_slice(&bytes).unwrap_or_else(|_| {
        json!({
            "raw": String::from_utf8_lossy(&bytes)
        })
    });
    Ok((status, json))
}

async fn direct_get(
    app: &Router,
    token: &str,
    uri: &str,
    range: Option<&str>,
) -> Result<(StatusCode, axum::http::HeaderMap, Bytes)> {
    let mut request = Request::get(uri).header("authorization", format!("Bearer {token}"));
    if let Some(range) = range {
        request = request.header("range", range);
    }
    let response = app.clone().oneshot(request.body(Body::empty())?).await?;
    let status = response.status();
    let headers = response.headers().clone();
    let body = body::to_bytes(response.into_body(), 1_048_576).await?;
    Ok((status, headers, body))
}

async fn assert_direct_status(
    app: &Router,
    token: &str,
    uri: &str,
    range: Option<&str>,
    expected: StatusCode,
) -> Result<()> {
    let (status, _, body) = direct_get(app, token, uri, range).await?;
    assert_eq!(
        status,
        expected,
        "uri={uri} range={range:?} body={}",
        String::from_utf8_lossy(&body)
    );
    Ok(())
}

fn enable_subtitle_switching(settings: &mut Settings) {
    settings.playback.conveniences.subtitle_tracks_enabled = true;
}

fn one_subtitle_delivery_slot(settings: &mut Settings) {
    enable_subtitle_switching(settings);
    settings.playback.conveniences.timeline_previews_enabled = true;
    settings.playback.max_active_sessions = Some(1);
    settings.playback.max_sessions_per_user = Some(1);
    settings.playback.max_active_hls_jobs = Some(1);
    settings.playback.max_active_video_transcodes = Some(1);
    settings.playback.allow_adaptive_transcode = false;
    settings.playback.adaptive_quality_enabled = false;
    settings.playback.hardware_acceleration_enabled = false;
    allow_uncertified_fixture(settings);
}

async fn subtitle_inventory(fixture: &PlaybackFixture, session: &str) -> Result<Value> {
    let (status, inventory) = request_json(
        &fixture.app,
        &fixture.token,
        Request::get(format!("/api/v1/sessions/{session}/subtitle-tracks")).body(Body::empty())?,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{inventory}");
    Ok(inventory)
}

async fn select_fixture_subtitle(
    fixture: &PlaybackFixture,
    token: &str,
    session: &str,
    revision: &str,
    track: &str,
) -> Result<(StatusCode, Value)> {
    request_json(
        &fixture.app,
        token,
        Request::post(format!("/api/v1/sessions/{session}/subtitles/select"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "track_id": track,
                    "media_revision": revision,
                    "position_seconds": 4.375,
                    "paused": true,
                })
                .to_string(),
            ))?,
    )
    .await
}

async fn end_fixture_session(fixture: &PlaybackFixture, session: &str) -> Result<()> {
    let (status, body) = request_json(
        &fixture.app,
        &fixture.token,
        Request::post(format!("/api/v1/sessions/{session}/end")).body(Body::empty())?,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    Ok(())
}

#[tokio::test]
async fn subtitle_replacement_rejects_cross_account_stale_and_foreign_tracks() -> Result<()> {
    let case = MatrixCase {
        name: "subtitle_switch_scope",
        file_name: "Subtitle.Scope.mkv",
        container: "mkv",
        video_codec: "h264",
        audio_codec: "aac",
        width: 1280,
        height: 720,
        bitrate_bps: 2_000_000,
        subtitle: None,
        network_type: "lan",
        client_capabilities: json!({
            "profile_id": "native_mpv_desktop",
            "profile_version": 5,
            "client_kind": "native_mpv",
            "direct_play_preferred": true,
            "supported_containers": ["mkv"],
            "supported_video_codecs": ["h264"],
            "supported_audio_codecs": ["aac"],
            "supported_subtitle_codecs": ["srt", "ass"],
        }),
        expected_mode: "direct_play",
        expected_delivery: "direct_file",
        configure: enable_subtitle_switching,
    };
    let fixture = setup_fixture(&case).await?;
    let (status, original) = post_play(
        &fixture.app,
        Some(&fixture.token),
        play_body(&case, &fixture),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{original}");
    assert_eq!(original["mode"], case.expected_mode);
    let old = session_id(&original)?;
    let inventory = subtitle_inventory(&fixture, old).await?;
    let revision = inventory["media_revision"]
        .as_str()
        .context("source media revision")?;
    let (_, other_token) = sign_up_user(
        &fixture.app,
        &fixture.state,
        "subtitle-scope-other@example.com",
    )
    .await?;
    let (status, _) = select_fixture_subtitle(&fixture, &other_token, old, revision, "off").await?;
    assert!(matches!(
        status,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
    ));
    let (status, response) =
        select_fixture_subtitle(&fixture, &fixture.token, old, &"0".repeat(64), "off").await?;
    assert_eq!(status, StatusCode::CONFLICT, "{response}");
    let (status, response) = select_fixture_subtitle(
        &fixture,
        &fixture.token,
        old,
        revision,
        &format!("sidecar:{}", Uuid::new_v4()),
    )
    .await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "{response}");
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        stream_url(&original)?,
        Some("bytes=0-2"),
        StatusCode::PARTIAL_CONTENT,
    )
    .await?;
    let (status, fresh) =
        select_fixture_subtitle(&fixture, &fixture.token, old, revision, "off").await?;
    assert_eq!(status, StatusCode::OK, "{fresh}");
    assert_eq!(fresh["replaces_session_id"], old);
    assert_eq!(fresh["media_file_id"], fixture.media_file_id);
    assert_eq!(fresh["selected_id"], "off");
    assert_eq!(fresh["paused"], true);
    assert_eq!(fresh["logical_position_seconds"], 4.375);
    let (status, again) =
        select_fixture_subtitle(&fixture, &fixture.token, old, revision, "off").await?;
    assert_eq!(status, StatusCode::CONFLICT, "{again}");
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        stream_url(&original)?,
        Some("bytes=0-2"),
        StatusCode::PARTIAL_CONTENT,
    )
    .await?;
    end_fixture_session(&fixture, old).await?;
    end_fixture_session(&fixture, session_id(&fresh)?).await?;
    Ok(())
}

async fn synthetic_burn_fixture(path: &Path) -> Result<()> {
    const HEADER: &str = "[Script Info]\nScriptType: v4.00+\nPlayResX: 320\nPlayResY: 180\n\n[V4+ Styles]\nFormat: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding\nStyle: Default,Arial,20,&H00FFFFFF,&H00FFFFFF,&H00000000,&H00000000,0,0,0,0,100,100,0,0,1,0,0,7,0,0,0,1\n\n[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n";
    let left = path.with_file_name("left.ass");
    let right = path.with_file_name("right.ass");
    for (subtitle, x) in [(&left, 16), (&right, 264)] {
        tokio::fs::write(subtitle, format!(
            "{HEADER}Dialogue: 0,0:00:00.00,0:02:00.00,Default,,0,0,0,,{{\\an7\\pos({x},16)\\p1}}m 0 0 l 40 0 40 32 0 32\n",
        )).await?;
    }
    let output = tokio::process::Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-nostdin",
            "-loglevel",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=0x404040:s=320x180:r=24:d=120",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=220:duration=120",
            "-i",
        ])
        .arg(left)
        .arg("-i")
        .arg(right)
        .args([
            "-map",
            "0:v:0",
            "-map",
            "1:a:0",
            "-map",
            "2:s:0",
            "-map",
            "3:s:0",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-threads",
            "1",
            "-g",
            "48",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-c:s",
            "copy",
        ])
        .arg(path)
        .output()
        .await?;
    anyhow::ensure!(
        output.status.success(),
        "synthetic ASS media could not be prepared: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

fn hls_reference(playlist_url: &str, reference: &str) -> Result<String> {
    if reference.starts_with('/') {
        return Ok(reference.to_owned());
    }
    anyhow::ensure!(!reference.contains("://"), "expected a local HLS reference");
    let resource = playlist_url
        .split_once('?')
        .map_or(playlist_url, |(path, _)| path);
    let (parent, _) = resource.rsplit_once('/').context("HLS playlist path")?;
    Ok(format!("{parent}/{reference}"))
}

fn first_hls_resource(playlist: &str) -> Result<&str> {
    playlist
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with('#'))
        .context("HLS playlist has media")
}

async fn observed_subtitle_regions(
    fixture: &PlaybackFixture,
    playback: &Value,
) -> Result<(u32, u32)> {
    let master_url = stream_url(playback)?;
    let (status, _, master) = direct_get(&fixture.app, &fixture.token, master_url, None).await?;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&master)
    );
    let playlist_url = hls_reference(
        master_url,
        first_hls_resource(std::str::from_utf8(&master)?)?,
    )?;
    let (status, _, playlist) =
        direct_get(&fixture.app, &fixture.token, &playlist_url, None).await?;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&playlist)
    );
    let playlist = std::str::from_utf8(&playlist)?;
    let segment_url = hls_reference(&playlist_url, first_hls_resource(playlist)?)?;
    let (status, _, segment) = direct_get(&fixture.app, &fixture.token, &segment_url, None).await?;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&segment)
    );
    let mut media_bytes = Vec::new();
    if let Some(initialization) = playlist.lines().find_map(|line| {
        line.strip_prefix("#EXT-X-MAP:")?
            .split_once("URI=\"")?
            .1
            .split_once('"')
            .map(|(uri, _)| uri)
    }) {
        let initialization_url = hls_reference(&playlist_url, initialization)?;
        let (status, _, initialization) =
            direct_get(&fixture.app, &fixture.token, &initialization_url, None).await?;
        assert_eq!(status, StatusCode::OK);
        media_bytes.extend_from_slice(&initialization);
    }
    media_bytes.extend_from_slice(&segment);
    let temporary = fixture
        ._dir
        .path()
        .join(format!("{}-frame-media", Uuid::new_v4()));
    tokio::fs::write(&temporary, media_bytes).await?;
    let output = tokio::process::Command::new("ffmpeg")
        .args(["-hide_banner", "-nostdin", "-loglevel", "error", "-i"])
        .arg(&temporary)
        .args([
            "-map",
            "0:v:0",
            "-frames:v",
            "1",
            "-vf",
            "scale=320:180",
            "-pix_fmt",
            "gray",
            "-f",
            "rawvideo",
            "pipe:1",
        ])
        .output()
        .await?;
    anyhow::ensure!(
        output.status.success(),
        "HLS frame did not decode: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout.len(), 320 * 180);
    let region = |left: usize| {
        (23..42)
            .flat_map(|row| (left..left + 20).map(move |column| (row, column)))
            .map(|(row, column)| u32::from(output.stdout[row * 320 + column]))
            .sum::<u32>()
            / (19 * 20)
    };
    Ok((region(22), region(270)))
}

#[tokio::test]
async fn subtitle_replacement_renders_ass_a_then_b_then_off_with_one_hls_slot() -> Result<()> {
    for (program, flag, required) in [
        ("ffmpeg", "-filters", "subtitles"),
        ("ffmpeg", "-encoders", "libx264"),
        ("ffprobe", "-version", "ffprobe version"),
    ] {
        let available = tokio::process::Command::new(program)
            .args(["-hide_banner", flag])
            .output()
            .await
            .is_ok_and(|output| {
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains(required)
            });
        if !available {
            eprintln!("skipping synthetic burn-in switch: {program} lacks {required}");
            return Ok(());
        }
    }
    let case = MatrixCase {
        name: "subtitle_switch_burn_one_slot",
        file_name: "Subtitle.Switch.mkv",
        container: "mkv",
        video_codec: "h264",
        audio_codec: "aac",
        width: 320,
        height: 180,
        bitrate_bps: 150_000,
        subtitle: None,
        network_type: "lan",
        client_capabilities: json!({
            "profile_id": "web_chromium",
            "profile_version": 5,
            "client_kind": "web",
            "direct_play_preferred": false,
            "supported_containers": ["mp4"],
            "supported_video_codecs": ["h264"],
            "supported_audio_codecs": ["aac"],
            "supported_subtitle_codecs": ["webvtt"],
            "supported_hls_segment_types": ["mpegts"],
            "subtitle_rendering": "hls_webvtt",
            "ass_complexity_support": "burn_in",
            "image_subtitle_support": "burn_in",
        }),
        expected_mode: "video_transcode",
        expected_delivery: "hls_mpegts",
        configure: one_subtitle_delivery_slot,
    };
    let fixture = setup_fixture(&case).await?;
    synthetic_burn_fixture(&fixture._dir.path().join(case.file_name)).await?;
    let timed_ass = fixture._dir.path().join("timed.ass");
    let embedded = tokio::fs::read_to_string(fixture._dir.path().join("left.ass")).await?;
    tokio::fs::write(
        &timed_ass,
        embedded.replace("0:00:00.00,0:02:00.00", "0:00:04.00,0:00:08.00"),
    )
    .await?;
    let sidecar_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO external_subtitles
         (id, media_file_id, path, language, title, format, is_default, is_forced, is_hearing_impaired)
         VALUES ($1, $2, $3, 'eng', 'Timed sidecar', 'ass', 0, 0, 0)",
    )
    .bind(sidecar_id.to_string())
    .bind(&fixture.media_file_id)
    .bind(timed_ass.to_string_lossy().as_ref())
    .execute(&fixture.state.db_pool)
    .await?;
    let mut body = play_body(&case, &fixture);
    body["subtitle_stream_index"] = json!(2);
    let (status, first) = post_play(&fixture.app, Some(&fixture.token), body.clone()).await?;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["mode"], case.expected_mode);
    assert_eq!(first["delivery"], case.expected_delivery);
    assert_eq!(first["playback_plan"]["subtitle_action"], "burn_in");
    assert_eq!(first["playback_plan"]["selected_subtitle_track"], 2);
    let first_id = session_id(&first)?;
    let (left, right) = observed_subtitle_regions(&fixture, &first).await?;
    assert!(
        left > right + 50,
        "ASS A should cover only the left region: {left}, {right}"
    );

    let (status, capacity) = post_play(&fixture.app, Some(&fixture.token), body).await?;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "ordinary playback should see the occupied slot: {capacity}"
    );
    let inventory = subtitle_inventory(&fixture, first_id).await?;
    let revision = inventory["media_revision"]
        .as_str()
        .context("source media revision")?;
    let (status, second) =
        select_fixture_subtitle(&fixture, &fixture.token, first_id, revision, "embedded:3").await?;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["replaces_session_id"], first_id);
    assert_eq!(second["media_file_id"], first["media_file_id"]);
    assert_eq!(second["selected_id"], "embedded:3");
    assert_eq!(second["logical_position_seconds"], 4.375);
    assert!(
        second["playback_plan"]
            .get("_replacement_session_id")
            .is_none()
    );
    assert_eq!(second["playback_plan"]["subtitle_action"], "burn_in");
    assert_eq!(second["playback_plan"]["selected_subtitle_track"], 3);
    let second_id = session_id(&second)?;
    let (left, right) = observed_subtitle_regions(&fixture, &second).await?;
    assert!(
        right > left + 50,
        "ASS B should cover only the right region: {left}, {right}"
    );
    assert_direct_status(
        &fixture.app,
        &fixture.token,
        stream_url(&first)?,
        None,
        StatusCode::OK,
    )
    .await?;
    end_fixture_session(&fixture, first_id).await?;

    let (status, off) =
        select_fixture_subtitle(&fixture, &fixture.token, second_id, revision, "off").await?;
    assert_eq!(status, StatusCode::OK, "{off}");
    assert_eq!(off["replaces_session_id"], second_id);
    assert_eq!(off["selected_id"], "off");
    assert_eq!(off["playback_plan"]["subtitle_action"], "disabled");
    assert!(off["playback_plan"]["selected_subtitle_track"].is_null());
    let (left, right) = observed_subtitle_regions(&fixture, &off).await?;
    assert!(
        left < 100 && right < 100,
        "Off should clear both visible regions: {left}, {right}"
    );
    end_fixture_session(&fixture, second_id).await?;
    let off_id = session_id(&off)?;
    let manifest_url = format!("/api/v1/sessions/{off_id}/timeline-previews");
    let index = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let (status, index) = request_json(
                &fixture.app,
                &fixture.token,
                Request::get(manifest_url.as_str()).body(Body::empty())?,
            )
            .await?;
            assert_eq!(status, StatusCode::OK, "{index}");
            if index["status"] == "ready" {
                return Ok::<_, anyhow::Error>(index);
            }
            assert_eq!(index["status"], "pending", "{index}");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await??;
    let first_frame = &index["manifest"]["frames"][0];
    let first_time = first_frame["time_seconds"]
        .as_f64()
        .context("first frame time")?;
    assert!((0.0..0.05).contains(&first_time), "{first_frame}");
    assert_eq!(first_frame["width"], 160);
    let revision = index["revision"].as_str().context("timeline revision")?;
    let page = first_frame["page"].as_str().context("timeline page")?;
    let url = format!("{manifest_url}/{revision}/{page}");
    let (status, headers, bytes) = direct_get(&fixture.app, &fixture.token, &url, None).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_TYPE], "image/jpeg");
    assert!(bytes.starts_with(&[0xff, 0xd8]) && bytes.ends_with(&[0xff, 0xd9]));
    let (status, sidecar) = select_fixture_subtitle(
        &fixture,
        &fixture.token,
        off_id,
        revision,
        &format!("sidecar:{sidecar_id}"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{sidecar}");
    assert_eq!(sidecar["playback_plan"]["subtitle_action"], "burn_in");
    let sidecar_session = session_id(&sidecar)?;
    let (left, right) = observed_subtitle_regions(&fixture, &sidecar).await?;
    assert!(
        left > right + 50,
        "a source cue active at 4.375s should burn immediately: {left}, {right}"
    );
    end_fixture_session(&fixture, off_id).await?;
    for (at, should_display) in [(10.0, false), (6.0, true)] {
        let (status, answer) = request_json(
            &fixture.app,
            &fixture.token,
            Request::post(format!("/api/v1/sessions/{sidecar_session}/seek"))
                .header("content-type", "application/json")
                .body(Body::from(json!({"position_seconds": at}).to_string()))?,
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "{answer}");
        let (left, right) = observed_subtitle_regions(&fixture, &sidecar).await?;
        assert_eq!(
            left > right + 50,
            should_display,
            "styled subtitle at {at}s, regions {left}, {right}"
        );
        assert!(right < 100, "unselected region at {at}s, luma {right}");
    }
    end_fixture_session(&fixture, sidecar_session).await?;
    let (status, _, _) = direct_get(&fixture.app, &fixture.token, &url, None).await?;
    assert!(
        status.is_client_error(),
        "ended playback still served its sprite"
    );
    Ok(())
}

#[tokio::test]
async fn native_mpv_hls_subtitle_replacement_preserves_text_and_ass() -> Result<()> {
    let case = MatrixCase {
        name: "native_mpv_hls_subtitle_switch",
        file_name: "Native.Switch.mkv",
        container: "mkv",
        video_codec: "h264",
        audio_codec: "aac",
        width: 320,
        height: 180,
        bitrate_bps: 150_000,
        subtitle: None,
        network_type: "lan",
        client_capabilities: json!({
            "profile_id": "native_mpv_desktop",
            "profile_version": 5,
            "client_kind": "native_mpv",
            "direct_play_preferred": true,
            "quality_mode": "original",
            "abr_support_type": "mpv",
            "supported_subtitle_codecs": ["srt", "webvtt", "ass", "ssa", "mov_text", "pgs", "dvd_subtitle"],
            "supported_hls_segment_types": ["mpegts", "fmp4"],
            "supports_server_side_hls_seek": true,
            "supports_auth_headers_for_media": true,
            "supports_native_text_subtitles": true,
            "subtitle_burn_policy": "automatic",
            "subtitle_rendering": "native",
            "ass_complexity_support": "native",
            "image_subtitle_support": "native_or_burn_in",
            "default_subtitle_policy": "disabled",
            "subtitle_mode": "off",
        }),
        expected_mode: "direct_stream",
        expected_delivery: "hls_fmp4",
        configure: |settings| {
            one_subtitle_delivery_slot(settings);
            settings.playback.allow_direct_play = false;
        },
    };
    let fixture = setup_fixture(&case).await?;
    synthetic_burn_fixture(&fixture._dir.path().join(case.file_name)).await?;
    let sidecar = fixture._dir.path().join("native.en.srt");
    tokio::fs::write(
        &sidecar,
        "1\n00:00:03,000 --> 00:00:12,000\nNative HLS subtitle replacement\n",
    )
    .await?;
    let sidecar_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO external_subtitles
         (id, media_file_id, path, language, title, format, is_default, is_forced, is_hearing_impaired)
         VALUES ($1,$2,$3,'eng','Native HLS subtitle','srt',FALSE,FALSE,FALSE)",
    )
    .bind(sidecar_id.to_string())
    .bind(&fixture.media_file_id)
    .bind(sidecar.to_string_lossy().as_ref())
    .execute(&fixture.state.db_pool)
    .await?;

    let body = play_body(&case, &fixture);
    let (status, first) = post_play(&fixture.app, Some(&fixture.token), body.clone()).await?;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["mode"], case.expected_mode);
    assert_eq!(first["delivery"], case.expected_delivery);
    let first_id = session_id(&first)?;
    let inventory = subtitle_inventory(&fixture, first_id).await?;
    let revision = inventory["media_revision"]
        .as_str()
        .context("media revision")?;
    let (status, ass) =
        select_fixture_subtitle(&fixture, &fixture.token, first_id, revision, "embedded:3").await?;
    assert_eq!(status, StatusCode::OK, "{ass}");
    assert_eq!(ass["playback_plan"]["subtitle_action"], "burn_in");
    assert_eq!(ass["selected_id"], "embedded:3");
    let (left, right) = observed_subtitle_regions(&fixture, &ass).await?;
    assert!(
        right > left + 50,
        "expected native HLS ASS pixels: {left}, {right}"
    );
    end_fixture_session(&fixture, first_id).await?;

    let ass_id = session_id(&ass)?;
    let sidecar_track = format!("sidecar:{sidecar_id}");
    let (status, text) =
        select_fixture_subtitle(&fixture, &fixture.token, ass_id, revision, &sidecar_track).await?;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(
        text["playback_plan"]["subtitle_action"],
        "convert_text_to_webvtt"
    );
    assert_eq!(text["selected_id"], sidecar_track);
    let (status, _, master) =
        direct_get(&fixture.app, &fixture.token, stream_url(&text)?, None).await?;
    assert_eq!(status, StatusCode::OK);
    assert!(std::str::from_utf8(&master)?.lines().any(|line| {
        line.starts_with("#EXT-X-MEDIA:TYPE=SUBTITLES") && line.contains("Native HLS subtitle")
    }));
    end_fixture_session(&fixture, ass_id).await?;
    end_fixture_session(&fixture, session_id(&text)?).await?;

    let mut constrained = body;
    constrained["client_capabilities"]["subtitle_burn_policy"] = json!("image_only");
    constrained["client_capabilities"]["supported_subtitle_codecs"] = json!(["ass", "srt", "pgs"]);
    let (status, first) = post_play(&fixture.app, Some(&fixture.token), constrained).await?;
    assert_eq!(status, StatusCode::OK, "{first}");
    let first_id = session_id(&first)?;
    for track in ["embedded:3", sidecar_track.as_str()] {
        let (status, reply) =
            select_fixture_subtitle(&fixture, &fixture.token, first_id, revision, track).await?;
        assert_eq!(status, StatusCode::CONFLICT, "{reply}");
    }
    end_fixture_session(&fixture, first_id).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires the local recorded-dialogue fixture described in verification/playback-conveniences"]
async fn subtitle_timing_analyzes_applies_and_restores_recorded_dialogue() -> Result<()> {
    let samples = std::env::var_os("ELIXIR_PLAYBACK_VERIFICATION_DIALOGUE")
        .map(std::path::PathBuf::from)
        .context("set ELIXIR_PLAYBACK_VERIFICATION_DIALOGUE to the recording fixture folder")?;
    let case = MatrixCase {
        name: "subtitle_timing_recording",
        file_name: "Subtitle.Timing.mkv",
        container: "mkv",
        video_codec: "h264",
        audio_codec: "aac",
        width: 320,
        height: 180,
        bitrate_bps: 150_000,
        subtitle: None,
        network_type: "lan",
        client_capabilities: json!({
            "profile_id": "native_mpv_desktop",
            "profile_version": 5,
            "client_kind": "native_mpv",
            "direct_play_preferred": true,
            "supported_containers": ["mkv"],
            "supported_video_codecs": ["h264"],
            "supported_audio_codecs": ["aac"],
            "supported_subtitle_codecs": ["srt"],
        }),
        expected_mode: "direct_play",
        expected_delivery: "direct_file",
        configure: |settings| {
            settings.playback.conveniences.subtitle_sync_enabled = true;
            settings.playback.hardware_acceleration_enabled = false;
            allow_uncertified_fixture(settings);
        },
    };
    let fixture = setup_fixture(&case).await?;
    let media = fixture._dir.path().join(case.file_name);
    let output = tokio::process::Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-nostdin",
            "-loglevel",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=gray:s=320x180:r=24:d=110",
            "-i",
        ])
        .arg(samples.join("lydia.mp3"))
        .args([
            "-map",
            "0:v:0",
            "-map",
            "1:a:0",
            "-map",
            "1:a:0",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-threads",
            "1",
            "-g",
            "24",
            "-bf",
            "0",
            "-sc_threshold",
            "0",
            "-c:a",
            "aac",
            "-metadata:s:a:1",
            "language=spa",
        ])
        .arg(&media)
        .output()
        .await?;
    anyhow::ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let original_sidecar = fixture._dir.path().join("dialogue.en.srt");
    let original_bytes = tokio::fs::read(samples.join("lydia_late.srt")).await?;
    tokio::fs::write(&original_sidecar, &original_bytes).await?;
    let original_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO external_subtitles
         (id, media_file_id, path, language, title, format, is_default, is_forced, is_hearing_impaired)
         VALUES ($1, $2, $3, 'eng', 'Recorded dialogue', 'srt', 0, 0, 0)",
    )
    .bind(original_id.to_string())
    .bind(&fixture.media_file_id)
    .bind(original_sidecar.to_string_lossy().as_ref())
    .execute(&fixture.state.db_pool)
    .await?;

    let mut request = play_body(&case, &fixture);
    request["audio_stream_index"] = json!(1);
    request["subtitle_stream_index"] = json!(-100_000);
    let (status, play) = post_play(&fixture.app, Some(&fixture.token), request.clone()).await?;
    assert_eq!(status, StatusCode::OK, "{play}");
    assert_eq!(play["mode"], case.expected_mode);
    let original_session = session_id(&play)?;
    let inventory = subtitle_inventory(&fixture, original_session).await?;
    let revision = inventory["media_revision"]
        .as_str()
        .context("source media revision")?;
    let original_track = format!("sidecar:{original_id}");
    let timing_url = format!("/api/v1/sessions/{original_session}/subtitles/timing");
    let (status, started) = request_json(&fixture.app, &fixture.token,
        Request::post(&timing_url).header("content-type", "application/json").body(Body::from(
            json!({"track_id": original_track, "media_revision": revision, "audio_stream_index": 1}).to_string(),
        ))?).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{started}");
    let job = format!(
        "{timing_url}/{}",
        started["id"].as_str().context("timing job ID")?
    );
    let preview = tokio::time::timeout(std::time::Duration::from_secs(25), async {
        loop {
            let (status, reply) = request_json(
                &fixture.app,
                &fixture.token,
                Request::get(job.as_str()).body(Body::empty())?,
            )
            .await?;
            assert_eq!(status, StatusCode::OK, "{reply}");
            if reply["status"] != "running" {
                return Ok::<_, anyhow::Error>(reply);
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await??;
    assert_eq!(preview["status"], "ready", "{preview}");
    let offset = preview["transform"]["offset_ms"]
        .as_i64()
        .context("timing offset")?;
    assert!((offset + 1_325).abs() <= 250, "{preview}");
    assert!(
        !preview["samples"]
            .as_array()
            .context("sample cues")?
            .is_empty()
    );

    let (status, applied) = request_json(
        &fixture.app,
        &fixture.token,
        Request::post(format!("{job}/apply")).body(Body::empty())?,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{applied}");
    assert_eq!(applied["original_track_id"], original_track);
    let corrected_track = applied["track_id"].as_str().context("corrected track ID")?;
    assert!(corrected_track.starts_with("managed:"));
    let (status, corrected) = select_fixture_subtitle(
        &fixture,
        &fixture.token,
        original_session,
        revision,
        corrected_track,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{corrected}");
    let corrected_session = session_id(&corrected)?;
    let cue = corrected["subtitle_url"]
        .as_str()
        .context("managed subtitle URL")?;
    let (status, _, bytes) = direct_get(&fixture.app, &fixture.token, cue, None).await?;
    assert_eq!(status, StatusCode::OK);
    let text = std::str::from_utf8(&bytes)?;
    assert!(text.contains("Recorded dialogue segment."));
    assert_ne!(bytes.as_ref(), original_bytes);
    end_fixture_session(&fixture, original_session).await?;

    let (status, restored) = select_fixture_subtitle(
        &fixture,
        &fixture.token,
        corrected_session,
        revision,
        &original_track,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{restored}");
    assert_eq!(restored["selected_id"], original_track);
    let restored_url = restored["subtitle_url"]
        .as_str()
        .context("original subtitle URL")?;
    let (status, _, bytes) = direct_get(&fixture.app, &fixture.token, restored_url, None).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes.as_ref(), original_bytes);
    end_fixture_session(&fixture, corrected_session).await?;
    end_fixture_session(&fixture, session_id(&restored)?).await?;
    sidecar_hls::assert_corrected_track_hls(
        &fixture,
        &media,
        request.clone(),
        revision,
        corrected_track,
        text,
    )
    .await?;

    let (status, reopened) = post_play(&fixture.app, Some(&fixture.token), request).await?;
    assert_eq!(status, StatusCode::OK, "{reopened}");
    let reopened_session = session_id(&reopened)?;
    let inventory = subtitle_inventory(&fixture, reopened_session).await?;
    let saved = inventory["tracks"]
        .as_array()
        .context("subtitle tracks")?
        .iter()
        .find(|track| track["id"] == corrected_track)
        .context("saved correction")?;
    assert_eq!(saved["original_track_id"], original_track);
    assert_eq!(saved["timing_audio_stream_index"], 1);
    let (status, wrong_audio) = request_json(
        &fixture.app,
        &fixture.token,
        Request::post(format!(
            "/api/v1/sessions/{reopened_session}/subtitles/select"
        ))
        .header("content-type", "application/json")
        .body(Body::from(
            json!({"track_id": corrected_track, "media_revision": revision,
                "position_seconds": 4.375, "paused": true, "audio_stream_index": 2})
            .to_string(),
        ))?,
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{wrong_audio}");
    assert_eq!(wrong_audio["code"], "subtitle_timing_audio_changed");
    let (status, saved_selection) = select_fixture_subtitle(
        &fixture,
        &fixture.token,
        reopened_session,
        revision,
        corrected_track,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{saved_selection}");
    let saved_session = session_id(&saved_selection)?;
    end_fixture_session(&fixture, reopened_session).await?;
    let (status, original_selection) = select_fixture_subtitle(
        &fixture,
        &fixture.token,
        saved_session,
        revision,
        &original_track,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{original_selection}");
    assert_eq!(original_selection["selected_id"], original_track);
    let original_selection_session = session_id(&original_selection)?;
    end_fixture_session(&fixture, saved_session).await?;
    tokio::fs::write(
        &original_sidecar,
        b"1\n00:00:01,000 --> 00:00:02,000\nChanged cue.\n",
    )
    .await?;
    let (status, changed_source) = select_fixture_subtitle(
        &fixture,
        &fixture.token,
        original_selection_session,
        revision,
        corrected_track,
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{changed_source}");
    assert_eq!(changed_source["code"], "subtitle_timing_source_changed");
    end_fixture_session(&fixture, original_selection_session).await?;
    Ok(())
}
