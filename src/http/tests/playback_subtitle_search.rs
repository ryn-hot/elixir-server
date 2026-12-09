use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use anyhow::{Context, Result};
use axum::{
    body::{self, Body},
    http::{Request, StatusCode, header},
};
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    http::handlers::playback::conveniences::search::FixtureProvider,
    playback::conveniences::provider::{
        DownloadedSubtitle, MatchEvidence, ProviderError, SearchRequest, SearchResult,
        SubtitleFormat,
    },
};

use super::{
    PlaybackRouteFixture, play_fixture_json, setup_playback_route_fixture, test_settings_with_db,
};

const IMDB_ID: &str = "tt1234567";
const PROVIDER_FILE_ID: i64 = 1234;
const SUBTITLE: &[u8] = b"WEBVTT\n\n00:04.000 --> 00:06.000\nFixture dialogue\n";

#[derive(Default)]
struct ProviderCalls {
    search: AtomicUsize,
    download: AtomicUsize,
}

struct Fixture(Arc<ProviderCalls>);

impl FixtureProvider for Fixture {
    fn search(&self, request: &SearchRequest) -> Result<Vec<SearchResult>, ProviderError> {
        self.0.search.fetch_add(1, Ordering::SeqCst);
        assert_eq!(request.imdb_id.as_deref(), Some("1234567"));
        assert_eq!(request.languages, ["en"]);
        assert!(request.moviehash.is_none());
        Ok(vec![SearchResult {
            file_id: PROVIDER_FILE_ID,
            file_name: "Fixture dialogue.vtt".into(),
            language: "en".into(),
            hearing_impaired: true,
            foreign_parts_only: false,
            evidence: MatchEvidence {
                title_id_match: true,
                ..Default::default()
            },
            download_count: 1,
        }])
    }

    fn download(&self, file_id: i64) -> Result<DownloadedSubtitle, ProviderError> {
        self.0.download.fetch_add(1, Ordering::SeqCst);
        assert_eq!(file_id, PROVIDER_FILE_ID);
        Ok(DownloadedSubtitle {
            bytes: SUBTITLE.to_vec(),
            format: SubtitleFormat::Vtt,
            remaining: None,
        })
    }
}

#[tokio::test]
async fn scoped_subtitle_search_download_and_select_through_router() -> Result<()> {
    let cache = tempfile::tempdir()?;
    let mut settings = test_settings_with_db();
    settings.extensions.storage_root = cache.path().to_string_lossy().into_owned();
    settings.playback.conveniences.subtitle_search_enabled = true;
    let fixture = setup_playback_route_fixture(
        settings,
        "Subtitle Search.mkv",
        "mkv",
        "h264",
        "aac",
        1280,
        720,
        2_000_000,
    )
    .await?;
    sqlx::query("UPDATE movies SET external_imdb=$1 WHERE id=$2")
        .bind(IMDB_ID)
        .bind(&fixture.item_id)
        .execute(&fixture.state.db_pool)
        .await?;
    let calls = Arc::new(ProviderCalls::default());
    fixture
        .state
        .playback_subtitle_search
        .use_fixture(Fixture(calls.clone()));

    let play = json!({
        "media_item_id": fixture.item_id,
        "preferred_file_id": fixture.media_file_id,
        "network_type": "lan",
        "subtitle_mode": "off",
        "client_capabilities": {
            "profile_version": 4,
            "client_kind": "native_mpv",
            "direct_play_preferred": true,
            "supported_containers": ["mkv"],
            "supported_video_codecs": ["h264"],
            "supported_audio_codecs": ["aac"],
            "supported_subtitle_codecs": ["webvtt"],
            "subtitle_rendering": "sidecar",
            "quality_mode": "original"
        }
    });
    let first = play_fixture_json(&fixture, play.clone()).await?;
    assert_eq!(first["mode"], "direct_play", "{first}");
    let session = first["session_id"].as_str().context("playback session")?;
    let second = play_fixture_json(&fixture, play).await?;
    let other_session = second["session_id"]
        .as_str()
        .context("second playback session")?;
    assert_ne!(session, other_session);

    let (status, search) =
        post_subtitle(&fixture, session, "search", json!({"languages": ["en"]})).await?;
    assert_eq!(status, StatusCode::OK, "{search}");
    let results = search["results"].as_array().context("results")?;
    assert_eq!(results.len(), 1);
    let result = &results[0];
    let result_id = Uuid::parse_str(result["id"].as_str().context("opaque result ID")?)?;
    assert_eq!(result["evidence"]["title_id_match"], true);
    assert_eq!(result["hearing_impaired"], true);
    assert!(result.get("file_id").is_none());

    let download = json!({"result_id": result_id});
    let (status, wrong_session) =
        post_subtitle(&fixture, other_session, "download", download.clone()).await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "{wrong_session}");
    assert_eq!(calls.download.load(Ordering::SeqCst), 0);

    let (status, downloaded) =
        post_subtitle(&fixture, session, "download", download.clone()).await?;
    assert_eq!(status, StatusCode::OK, "{downloaded}");
    let track_id = downloaded["track_id"]
        .as_str()
        .context("managed track ID")?;
    assert!(track_id.starts_with("managed:"));
    let (status, retry) = post_subtitle(&fixture, session, "download", download).await?;
    assert_eq!(status, StatusCode::OK, "{retry}");
    assert_eq!(retry["track_id"], track_id);
    assert_eq!(calls.search.load(Ordering::SeqCst), 1);
    assert_eq!(calls.download.load(Ordering::SeqCst), 1);

    let inventory = fixture
        .app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/sessions/{session}/subtitle-tracks"))
                .header(header::AUTHORIZATION, format!("Bearer {}", fixture.token))
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(inventory.status(), StatusCode::OK);
    let inventory: Value =
        serde_json::from_slice(&body::to_bytes(inventory.into_body(), 65_536).await?)?;
    assert_eq!(inventory["subtitle_search"], true);
    let track = inventory["tracks"]
        .as_array()
        .context("subtitle inventory")?
        .iter()
        .find(|track| track["id"] == track_id)
        .context("downloaded track in inventory")?;
    assert_eq!(track["origin"], "download");
    assert_eq!(track["format"], "webvtt");
    assert_eq!(track["hearing_impaired"], true);

    let (status, selected) = post_subtitle(
        &fixture,
        session,
        "select",
        json!({
            "track_id": track_id,
            "media_revision": inventory["media_revision"],
            "position_seconds": 4.5,
            "paused": true,
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{selected}");
    assert_eq!(selected["mode"], "direct_play");
    assert_eq!(selected["selected_id"], track_id);
    assert_eq!(selected["logical_position_seconds"], 4.5);
    assert_eq!(selected["paused"], true);
    let url = selected["subtitle_url"]
        .as_str()
        .context("managed subtitle URL")?;
    let file = fixture
        .app
        .clone()
        .oneshot(
            Request::get(url)
                .header(header::AUTHORIZATION, format!("Bearer {}", fixture.token))
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(file.status(), StatusCode::OK);
    assert_eq!(file.headers()[header::CONTENT_TYPE], "text/vtt");
    assert_eq!(file.headers()[header::CACHE_CONTROL], "private, no-store");
    assert_eq!(
        body::to_bytes(file.into_body(), 65_536).await?.as_ref(),
        SUBTITLE
    );

    let selected_session = selected["session_id"]
        .as_str()
        .context("replacement playback session")?;
    for ended in [selected_session, session] {
        let reply = fixture
            .app
            .clone()
            .oneshot(
                Request::post(format!("/api/v1/sessions/{ended}/end"))
                    .header(header::AUTHORIZATION, format!("Bearer {}", fixture.token))
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(reply.status(), StatusCode::OK);
    }
    let obsolete_file = fixture
        .app
        .clone()
        .oneshot(
            Request::get(url)
                .header(header::AUTHORIZATION, format!("Bearer {}", fixture.token))
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(obsolete_file.status(), StatusCode::UNAUTHORIZED);
    let (status, replay) = post_subtitle(
        &fixture,
        session,
        "download",
        json!({"result_id": result_id}),
    )
    .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{replay}");
    assert_eq!(calls.download.load(Ordering::SeqCst), 1);
    Ok(())
}

async fn post_subtitle(
    fixture: &PlaybackRouteFixture,
    session: &str,
    action: &str,
    payload: Value,
) -> Result<(StatusCode, Value)> {
    let reply = fixture
        .app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/sessions/{session}/subtitles/{action}"))
                .header(header::AUTHORIZATION, format!("Bearer {}", fixture.token))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload.to_string()))?,
        )
        .await?;
    let status = reply.status();
    let bytes = body::to_bytes(reply.into_body(), 65_536).await?;
    Ok((status, serde_json::from_slice(&bytes)?))
}
