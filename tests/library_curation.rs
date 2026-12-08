//! Area 5 against the authenticated application router, with no server process.

use anyhow::{Context, Result};
use axum::{
    Router,
    body::{self, Body},
    http::{Method, Request, Response, StatusCode, header},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use elixir_server::{
    artwork::ArtworkService,
    auth::AuthService,
    config::{Settings, SignupMode},
    db::Database,
    extensions::ExtensionManager,
    http::router,
    library::LinkerService,
    media::ffprobe::{Format, MediaMetadata, Stream},
    metadata::MetadataService,
    playback::probe::normalize_ffprobe_metadata,
    secrets::SecretsManager,
    state::AppState,
};
use serde_json::{Value, json};
use sqlx::Row;
use tempfile::TempDir;
use tower::ServiceExt;
use uuid::Uuid;

const PASSWORD: &str = "fixture-library-curation-password";
const SESSION: &str = "/api/v1/auth/session";
const COLLECTIONS: &str = "/api/v1/library/collections";
const PLAYLISTS: &str = "/api/v1/playlists";
const DISCOVER: &str = "/api/v1/library/discover";
const WATCHLIST: &str = "/api/v1/watchlist";
const WATCHLIST_ENTRIES: &str = "/api/v1/watchlist/entries";
const ROWS: &str = "/api/v1/library/recommendation-rows";
const LEGACY: &str = "/api/v1/library/items";
const METADATA_BATCH: &str = "/api/v1/library/metadata-overrides/batch";

struct Fixture {
    directory: TempDir,
    state: AppState,
    app: Router,
    bearer: String,
    metadata_listener: tokio::net::TcpListener,
}

impl Fixture {
    async fn new(enabled: bool, family: bool) -> Result<Self> {
        Self::with_database(enabled, family, "sqlite::memory:").await
    }

    async fn with_database(enabled: bool, family: bool, url: &str) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        // Keep one enabled provider on an isolated socket so the regression detects any
        // outbound connection from curation rather than merely disabling all providers.
        let metadata_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
        let mut settings = Settings::default();
        settings.database.url = url.to_owned();
        settings.database.max_connections = 1;
        settings.library.local_root = directory.path().join("media").display().to_string();
        settings.library.artwork_cache_dir = directory.path().join("artwork").display().to_string();
        settings.extensions.storage_root =
            directory.path().join("extensions").display().to_string();
        settings.auth.signup = SignupMode::Open;
        settings.auth.access_token_secret = format!("{}{}", Uuid::new_v4(), Uuid::new_v4());
        settings.auth.family_access_enabled = family;
        settings.secrets.master_key = Some(STANDARD.encode([13_u8; 32]));
        settings.library_curation.enabled = enabled;
        settings.metadata.enable_tvdb = false;
        settings.metadata.enable_cinemeta = true;
        settings.metadata.cinemeta_base_url = format!("http://{}", metadata_listener.local_addr()?);
        settings.metadata.request_timeout_seconds = 2;
        settings.metadata.enable_anilist = false;
        settings.metadata.enable_aniapi = false;
        settings.metadata.enable_consumet = false;
        tokio::fs::create_dir(directory.path().join("media")).await?;

        let database = Database::connect(&settings.database).await?;
        if url != "sqlite::memory:" {
            let tables: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = CURRENT_SCHEMA()",
            )
            .fetch_one(&database.pool)
            .await?;
            anyhow::ensure!(
                tables == 0,
                "the disposable curation database must be empty"
            );
        }
        database.run_migrations().await?;
        let auth = AuthService::new(settings.auth.clone())?;
        let metadata = MetadataService::new(settings.metadata.clone())?;
        let linkers = LinkerService::new(settings.classifier.clone())?;
        let artwork = ArtworkService::new(
            settings.library.artwork_cache_dir.clone(),
            settings.metadata.request_timeout_seconds,
        )?;
        let secrets = SecretsManager::from_settings(&settings)?;
        let state = AppState::new(
            settings,
            database,
            auth,
            ExtensionManager::new(),
            metadata,
            linkers,
            artwork,
            secrets,
        );
        let app = router(state.clone());
        let signup = send(
            &app,
            Method::POST,
            "/api/v1/auth/signup",
            None,
            Some(json!({
                "email": format!("curator-{}@example.test", Uuid::new_v4()), "password": PASSWORD,
            })),
        )
        .await?;
        assert!(
            signup.status().is_success(),
            "fixture account: {}",
            signup.status()
        );
        let bearer = json_body(signup).await?["access_token"]
            .as_str()
            .context("fixture account bearer")?
            .to_owned();
        Ok(Self {
            directory,
            state,
            app,
            bearer,
            metadata_listener,
        })
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        payload: Option<Value>,
    ) -> Result<Response<Body>> {
        send(&self.app, method, path, Some(&self.bearer), payload).await
    }

    async fn success(&self, method: Method, path: &str, payload: Option<Value>) -> Result<Value> {
        let response = self.request(method.clone(), path, payload).await?;
        let status = response.status();
        let value = json_body(response).await?;
        assert!(
            status.is_success(),
            "{method} {path} returned {status}: {value}"
        );
        Ok(value)
    }

    async fn get(&self, path: &str) -> Result<Value> {
        self.success(Method::GET, path, None).await
    }

    async fn create_profile(&self, libraries: &[&str]) -> Result<String> {
        let profile = self.success(
            Method::POST, "/api/v1/profiles",
            Some(json!({
                "display_name": format!("Fixture viewer {}", Uuid::new_v4().simple()), "owner_password": PASSWORD,
                "library_ids": libraries, "restriction": {"preset": "none", "allow_unrated": true},
            })),
        ).await?;
        Ok(profile["id"]
            .as_str()
            .context("managed profile id")?
            .to_owned())
    }

    async fn select_profile(&self, id: &str) -> Result<Value> {
        let selected = self
            .success(
                Method::POST,
                &format!("/api/v1/profiles/{id}/select"),
                Some(json!({"guardian_password": PASSWORD})),
            )
            .await?;
        assert_eq!(selected["active_profile_id"], id);
        Ok(selected)
    }

    async fn seed_title(&self, kind: &str, title: &str, genres: &[&str]) -> Result<String> {
        let id = Uuid::new_v4().to_string();
        let metadata =
            json!({"overview": "Local fixture metadata", "genres": genres, "vote_average": 7.7});
        let raw = metadata.to_string();
        let pool = &self.state.db_pool;
        sqlx::query(
            "INSERT INTO media_items (id,type,external_ids,title,year,runtime_seconds,metadata_json)
             VALUES ($1,$2,'{}',$3,2025,60,$4)",
        ).bind(&id).bind(kind).bind(title).bind(&raw).execute(pool).await?;
        if kind == "movie" {
            sqlx::query(
                "INSERT INTO movies (id,title,year,runtime_seconds,metadata_json)
                 VALUES ($1,$2,2025,60,$3)",
            )
            .bind(&id)
            .bind(title)
            .bind(&raw)
            .execute(pool)
            .await?;
        } else {
            sqlx::query(
                "INSERT INTO series (id,title,year,library_type,metadata_json)
                 VALUES ($1,$2,2025,$3,$4)",
            )
            .bind(&id)
            .bind(title)
            .bind(kind)
            .bind(&raw)
            .execute(pool)
            .await?;
        }
        Ok(id)
    }

    async fn seed_movie(&self, title: &str, genres: &[&str], playable: bool) -> Result<String> {
        let movie = self.seed_title("movie", title, genres).await?;
        if playable {
            let file = self.seed_file(&movie).await?;
            sqlx::query("INSERT INTO movie_files (movie_id,media_file_id) VALUES ($1,$2)")
                .bind(&movie)
                .bind(&file)
                .execute(&self.state.db_pool)
                .await?;
        }
        Ok(movie)
    }

    async fn seed_series(&self) -> Result<(String, String)> {
        let series = self
            .seed_title("series", "Fixture anthology", &["Mystery"])
            .await?;
        let season = Uuid::new_v4().to_string();
        let pool = &self.state.db_pool;
        sqlx::query(
            "INSERT INTO seasons (id,series_id,season_number,title) VALUES ($1,$2,1,'Season 1')",
        )
        .bind(&season)
        .bind(&series)
        .execute(pool)
        .await?;
        let mut last_episode = String::new();
        for number in [1_i64, 2] {
            let episode = Uuid::new_v4().to_string();
            sqlx::query(
                "INSERT INTO episodes
                   (id,series_id,season_id,season_number,episode_number,title,has_file)
                 VALUES ($1,$2,$3,1,$4,$5,$6)",
            )
            .bind(&episode)
            .bind(&series)
            .bind(&season)
            .bind(number)
            .bind(format!("Episode {number}"))
            .bind(true)
            .execute(pool)
            .await?;
            let file = self.seed_file(&series).await?;
            sqlx::query("INSERT INTO episode_files (episode_id,media_file_id) VALUES ($1,$2)")
                .bind(&episode)
                .bind(&file)
                .execute(pool)
                .await?;
            last_episode = episode;
        }
        Ok((series, last_episode))
    }

    async fn seed_file(&self, title: &str) -> Result<String> {
        let id = Uuid::new_v4().to_string();
        let path = self
            .directory
            .path()
            .join("media")
            .join(format!("{id}.mp4"));
        tokio::fs::write(&path, b"fixture bytes").await?;
        sqlx::query(
            "INSERT INTO media_files (id,media_item_id,path,size_bytes,container,video_codec,audio_codec,scan_state)
             VALUES ($1,$2,$3,13,'mp4','h264','aac','ok')",
        ).bind(&id).bind(title).bind(path.display().to_string()).execute(&self.state.db_pool).await?;
        Ok(id)
    }

    async fn play_entry(&self, reference: &Value, file_id: &str) -> Result<Value> {
        let path: String = sqlx::query_scalar("SELECT path FROM media_files WHERE id=$1")
            .bind(file_id)
            .fetch_one(&self.state.db_pool)
            .await?;
        let stat = tokio::fs::metadata(&path).await?;
        let mtime = i64::try_from(
            stat.modified()?
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
        )?;
        let capabilities = normalize_ffprobe_metadata(
            &MediaMetadata {
                container: Some("mp4".into()),
                duration_seconds: Some(60),
                bitrate_bps: Some(1_000_000),
                streams: vec![
                    Stream {
                        index: Some(0),
                        codec_type: Some("video".into()),
                        codec_name: Some("h264".into()),
                        width: Some(1280),
                        height: Some(720),
                        pix_fmt: Some("yuv420p".into()),
                        profile: Some("High".into()),
                        level: Some(41),
                        avg_frame_rate: Some("24/1".into()),
                        bit_rate: Some("800000".into()),
                        ..Default::default()
                    },
                    Stream {
                        index: Some(1),
                        codec_type: Some("audio".into()),
                        codec_name: Some("aac".into()),
                        channels: Some(2),
                        channel_layout: Some("stereo".into()),
                        sample_rate: Some("48000".into()),
                        bit_rate: Some("192000".into()),
                        ..Default::default()
                    },
                ],
                format: Some(Format {
                    size: Some(stat.len().to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            Some("curation-fixture".into()),
            Some(path),
        );
        sqlx::query(
            "INSERT INTO media_file_probes
               (media_file_id,probe_version,ffprobe_version,probe_status,source_mtime_ms,source_size_bytes,normalized_json)
             VALUES ($1,$2,$3,'ok',$4,$5,$6)",
        )
        .bind(file_id)
        .bind(capabilities.probe_version)
        .bind(capabilities.ffprobe_version.as_deref())
        .bind(mtime)
        .bind(i64::try_from(stat.len())?)
        .bind(serde_json::to_string(&capabilities)?)
        .execute(&self.state.db_pool)
        .await?;
        let mut request = reference.clone();
        request["network_type"] = json!("lan");
        request["client_capabilities"] = json!({"profile_id":"native_mpv_desktop","profile_version":5,"quality_mode":"original"});
        self.success(Method::POST, "/api/v1/play", Some(request))
            .await
    }

    async fn baseline_counts(&self) -> Result<Vec<i64>> {
        let mut counts = Vec::new();
        for name in [
            "media_items",
            "media_files",
            "movies",
            "series",
            "episodes",
            "movie_files",
            "episode_files",
            "library_root_files",
            "acquisition_subscriptions",
            "acquisition_targets",
            "acquisition_releases",
            "acquisition_release_jobs",
            "acquisition_import_runs",
            "acquisition_import_file_links",
            "acquisition_audit_events",
            "debrid_download_jobs",
            "user_media_state",
            "profile_media_state",
            "family_media_ratings",
            "family_media_labels",
        ] {
            let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {name}"))
                .fetch_one(&self.state.db_pool)
                .await?;
            counts.push(count);
        }
        Ok(counts)
    }
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    bearer: Option<&str>,
    payload: Option<Value>,
) -> Result<Response<Body>> {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(bearer) = bearer {
        request = request.header(header::AUTHORIZATION, format!("Bearer {bearer}"));
    }
    let body = if let Some(payload) = payload {
        request = request.header(header::CONTENT_TYPE, "application/json");
        Body::from(serde_json::to_vec(&payload)?)
    } else {
        Body::empty()
    };
    Ok(app.clone().oneshot(request.body(body)?).await?)
}

async fn json_body(response: Response<Body>) -> Result<Value> {
    let bytes = body::to_bytes(response.into_body(), 256 * 1024).await?;
    Ok(serde_json::from_slice(&bytes)?)
}

fn id(value: &Value) -> Result<&str> {
    value["id"].as_str().context("resource id")
}

fn revision(value: &Value) -> Result<i64> {
    value["revision"].as_i64().context("resource revision")
}

fn items(value: &Value) -> Result<&[Value]> {
    Ok(value["items"].as_array().context("page items")?.as_slice())
}

async fn expect_error(response: Response<Body>, status: StatusCode, code: &str) -> Result<()> {
    assert_eq!(response.status(), status);
    assert_eq!(json_body(response).await?["code"], code);
    Ok(())
}

#[tokio::test]
async fn rollout_flag_gates_curation_without_changing_legacy_library() -> Result<()> {
    let fixture = Fixture::new(false, false).await?;
    let movie = fixture
        .seed_movie("Fixture title", &["Mystery"], true)
        .await?;
    let legacy = fixture.get(LEGACY).await?;
    assert_eq!(legacy.as_array().context("legacy array")?.len(), 1);
    assert_eq!(legacy[0]["id"], movie);
    assert!(
        fixture
            .get(SESSION)
            .await?
            .get("library_curation")
            .is_none()
    );
    for path in [
        COLLECTIONS.to_owned(),
        PLAYLISTS.to_owned(),
        DISCOVER.to_owned(),
        WATCHLIST.to_owned(),
        format!("{ROWS}?surface=home"),
        format!("/api/v1/items/movie/{movie}/my-rating"),
        format!("/api/v1/items/movie/{movie}/metadata-overrides"),
    ] {
        assert_eq!(
            send(&fixture.app, Method::GET, &path, None, None)
                .await?
                .status(),
            StatusCode::NOT_FOUND,
            "{path}",
        );
        assert_eq!(
            fixture.request(Method::GET, &path, None).await?.status(),
            StatusCode::NOT_FOUND,
            "{path}",
        );
    }
    assert_eq!(fixture.get(LEGACY).await?, legacy);
    Ok(())
}

async fn new_collection(fixture: &Fixture, name: &str) -> Result<Value> {
    fixture
        .success(
            Method::POST,
            COLLECTIONS,
            Some(json!({"request_id": Uuid::new_v4(), "name": name, "mode": "manual"})),
        )
        .await
}

async fn add_member(
    fixture: &Fixture,
    collection: &Value,
    kind: &str,
    title: &str,
) -> Result<Value> {
    fixture
        .success(
            Method::PUT,
            &format!("{COLLECTIONS}/{}/items/{kind}/{title}", id(collection)?),
            Some(json!({"expected_revision": revision(collection)?})),
        )
        .await
}

async fn publish(fixture: &Fixture, collection: &Value) -> Result<Value> {
    fixture
        .success(
            Method::PATCH,
            &format!("{COLLECTIONS}/{}", id(collection)?),
            Some(json!({"expected_revision": revision(collection)?, "published": true})),
        )
        .await
}

#[tokio::test]
async fn collections_apply_owner_authority_and_profile_visibility_before_counts_and_covers()
-> Result<()> {
    let fixture = Fixture::new(true, true).await?;
    let movie = fixture
        .seed_movie("Visible film", &["Mystery"], true)
        .await?;
    let (series, _) = fixture.seed_series().await?;
    let child = fixture.create_profile(&["movies"]).await?;
    let session = fixture.get(SESSION).await?;
    let owner = session["active_profile_id"]
        .as_str()
        .context("owner profile id")?;
    assert_eq!(session["library_curation"]["collections"], true);
    assert_eq!(session["library_curation"]["smart_collections"], true);
    for path in [COLLECTIONS, PLAYLISTS, DISCOVER] {
        assert_eq!(
            send(&fixture.app, Method::GET, path, None, None)
                .await?
                .status(),
            StatusCode::UNAUTHORIZED,
        );
    }
    let baseline = fixture.baseline_counts().await?;

    let visible_art = Uuid::new_v4().to_string();
    let hidden_art = Uuid::new_v4().to_string();
    for (art, kind, title) in [
        (&visible_art, "movie", &movie),
        (&hidden_art, "series", &series),
    ] {
        sqlx::query(
            "INSERT INTO artwork_refs (id,owner_type,owner_id,kind,url,provider)
             VALUES ($1,$2,$3,'poster',$4,'cinemeta')",
        )
        .bind(art)
        .bind(kind)
        .bind(title)
        .bind(format!("https://art.example.test/{art}.jpg"))
        .execute(&fixture.state.db_pool)
        .await?;
    }

    let draft = new_collection(&fixture, "Mystery week").await?;
    assert_eq!(draft["published"], false);
    assert_eq!(draft["can_edit"], true);
    let draft = add_member(&fixture, &draft, "movie", &movie).await?;
    let draft = add_member(&fixture, &draft, "series", &series).await?;
    assert_eq!(draft["visible_count"], 2);
    let collection = publish(&fixture, &draft).await?;
    assert_eq!(collection["published"], true);
    let collection_path = format!("{COLLECTIONS}/{}", id(&collection)?);
    let owner_page = fixture
        .get(&format!("{collection_path}/items?include_total=true"))
        .await?;
    assert_eq!(owner_page["total"], 2);
    let hidden_only = new_collection(&fixture, "Shows only").await?;
    let hidden_only = add_member(&fixture, &hidden_only, "series", &series).await?;
    let hidden_only = publish(&fixture, &hidden_only).await?;
    let unpublished = new_collection(&fixture, "Draft").await?;
    let unpublished = add_member(&fixture, &unpublished, "movie", &movie).await?;

    let selected = fixture.select_profile(&child).await?;
    assert_eq!(selected["library_curation"]["collections"], true);
    let visible = fixture.get(COLLECTIONS).await?;
    let summaries = items(&visible)?;
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0]["id"], collection["id"]);
    assert_eq!(summaries[0]["visible_count"], 1);
    assert_eq!(summaries[0]["can_edit"], false);
    let visible_page = fixture
        .get(&format!("{collection_path}/items?include_total=true"))
        .await?;
    assert_eq!(visible_page["total"], 1);
    let cards = items(&visible_page)?;
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0]["id"], movie);
    let cover = summaries[0]["cover_artwork_url"]
        .as_str()
        .context("authorized cover")?;
    assert!(cover.contains(&visible_art));
    assert!(!cover.contains(&hidden_art));
    for inaccessible in [&hidden_only, &unpublished] {
        let path = format!("{COLLECTIONS}/{}", id(inaccessible)?);
        assert_eq!(
            fixture.request(Method::GET, &path, None).await?.status(),
            StatusCode::NOT_FOUND,
        );
    }
    let refusal = fixture
        .request(
            Method::POST,
            COLLECTIONS,
            Some(json!({"request_id": Uuid::new_v4(), "name": "Denied", "mode": "manual"})),
        )
        .await?;
    assert_eq!(refusal.status(), StatusCode::FORBIDDEN);
    fixture.select_profile(owner).await?;
    let deleted = fixture
        .request(
            Method::DELETE,
            &format!(
                "{collection_path}?expected_revision={}",
                revision(&collection)?
            ),
            None,
        )
        .await?;
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    assert_eq!(fixture.baseline_counts().await?, baseline);
    Ok(())
}

#[tokio::test]
async fn personal_lists_repeat_exact_episodes_and_ratings_stay_with_the_active_profile()
-> Result<()> {
    let fixture = Fixture::new(true, true).await?;
    let (series, episode) = fixture.seed_series().await?;
    let managed = fixture.create_profile(&["series"]).await?;
    let session = fixture.get(SESSION).await?;
    let owner = session["active_profile_id"]
        .as_str()
        .context("owner profile id")?;
    for key in ["playlists", "ratings"] {
        assert_eq!(session["library_curation"][key], true);
    }
    let baseline = fixture.baseline_counts().await?;

    let playlist = fixture
        .success(
            Method::POST,
            PLAYLISTS,
            Some(json!({"request_id": Uuid::new_v4(), "name": "Two matching episodes"})),
        )
        .await?;
    let playlist_path = format!("{PLAYLISTS}/{}", id(&playlist)?);
    let entries = format!("{playlist_path}/entries");
    let first = Uuid::new_v4().to_string();
    let second = Uuid::new_v4().to_string();
    let item = json!({"type": "episode", "id": episode});
    let original =
        json!({"entry_id": first, "item": item, "expected_revision": revision(&playlist)?});
    let appended = fixture
        .success(Method::POST, &entries, Some(original.clone()))
        .await?;
    let retried = fixture
        .success(Method::POST, &entries, Some(original))
        .await?;
    assert_eq!(appended["entry"]["entry_id"], first);
    assert_eq!(retried["entry"]["entry_id"], first);
    assert_eq!(retried["playlist"]["visible_count"], 1);
    let repeated = fixture.success(
        Method::POST, &entries,
        Some(json!({"entry_id": second, "item": item, "expected_revision": revision(&appended["playlist"])?})),
    ).await?;
    assert_eq!(repeated["playlist"]["visible_count"], 2);
    let stale = fixture.request(
        Method::PATCH, &format!("{entries}/{second}"),
        Some(json!({"before_entry_id": first, "expected_revision": revision(&appended["playlist"])?})),
    ).await?;
    expect_error(stale, StatusCode::CONFLICT, "curation_revision_conflict").await?;
    fixture.success(
        Method::PATCH, &format!("{entries}/{second}"),
        Some(json!({"before_entry_id": first, "expected_revision": revision(&repeated["playlist"])?})),
    ).await?;
    let page = fixture
        .get(&format!("{entries}?include_total=true"))
        .await?;
    assert_eq!(page["total"], 2);
    let rows = items(&page)?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["entry_id"], second);
    assert_eq!(rows[1]["entry_id"], first);
    for row in rows {
        assert_eq!(row["item"], item);
        assert_eq!(row["play"]["media_item_id"], series);
        assert_eq!(row["play"]["preferred_episode_id"], episode);
    }

    let rating = format!("/api/v1/items/episode/{episode}/my-rating");
    assert!(fixture.get(&rating).await?["value"].is_null());
    assert_eq!(
        fixture
            .success(Method::PUT, &rating, Some(json!({"value": 5})))
            .await?["value"],
        5
    );
    let invalid = fixture
        .request(Method::PUT, &rating, Some(json!({"value": 0})))
        .await?;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    fixture.select_profile(&managed).await?;
    assert!(items(&fixture.get(PLAYLISTS).await?)?.is_empty());
    assert_eq!(
        fixture
            .request(Method::GET, &playlist_path, None)
            .await?
            .status(),
        StatusCode::NOT_FOUND,
    );
    assert!(fixture.get(&rating).await?["value"].is_null());
    assert_eq!(
        fixture
            .success(Method::PUT, &rating, Some(json!({"value": 2})))
            .await?["value"],
        2
    );
    fixture.select_profile(owner).await?;
    assert_eq!(fixture.get(&rating).await?["value"], 5);
    for _ in 0..2 {
        assert!(fixture.success(Method::DELETE, &rating, None).await?["value"].is_null());
    }
    fixture.select_profile(&managed).await?;
    assert_eq!(fixture.get(&rating).await?["value"], 2);
    assert_eq!(fixture.baseline_counts().await?, baseline);
    let file: String =
        sqlx::query_scalar("SELECT media_file_id FROM episode_files WHERE episode_id=$1")
            .bind(&episode)
            .fetch_one(&fixture.state.db_pool)
            .await?;
    let play = fixture.play_entry(&rows[0]["play"], &file).await?;
    assert_eq!(play["selected_episode_id"], episode);
    assert_eq!(play["media_file_id"], file);
    Ok(())
}

async fn exercise_local_discovery(fixture: &Fixture) -> Result<()> {
    let seed = fixture
        .seed_movie("Seed film", &["Mystery", "Drama"], true)
        .await?;
    let match_id = fixture
        .seed_movie("Related film", &["Mystery"], true)
        .await?;
    let watched = fixture
        .seed_movie("Finished film", &["Comedy"], true)
        .await?;
    let missing = fixture
        .seed_movie("Metadata only", &["Mystery"], false)
        .await?;
    let acquisition = seed_active_import(fixture).await?;
    let import_before = acquisition_snapshot(fixture, &acquisition).await?;
    fixture
        .success(
            Method::POST,
            &format!("/api/v1/items/movie/{watched}/watch-state/watched"),
            None,
        )
        .await?;
    let legacy = fixture.get(LEGACY).await?;
    let baseline = fixture.baseline_counts().await?;
    let metadata: String = sqlx::query_scalar("SELECT metadata_json FROM movies WHERE id=$1")
        .bind(&seed)
        .fetch_one(&fixture.state.db_pool)
        .await?;

    let capability = fixture.get(SESSION).await?;
    assert_eq!(capability["library_curation"]["discovery"], true);
    let response = fixture
        .request(Method::GET, &format!("{DISCOVER}?view=unwatched"), None)
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let cache = response.headers()[header::CACHE_CONTROL].to_str()?;
    for directive in ["private", "no-store"] {
        assert!(cache.split(',').any(|value| value.trim() == directive));
    }
    let unwatched = json_body(response).await?;
    let visible_ids = items(&unwatched)?
        .iter()
        .map(id)
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(visible_ids.len(), 2);
    assert!(visible_ids.contains(&seed.as_str()));
    assert!(visible_ids.contains(&match_id.as_str()));
    assert!(!visible_ids.contains(&missing.as_str()));
    assert!(!visible_ids.contains(&watched.as_str()));

    let page = fixture
        .get(&format!("{DISCOVER}/genres?include_total=true"))
        .await?;
    let genres = items(&page)?;
    let mystery = genres
        .iter()
        .find(|genre| genre["name"] == "Mystery")
        .context("stored Mystery genre")?;
    assert_eq!(mystery["count"], 2);
    let related = fixture
        .get(&format!(
            "{DISCOVER}?view=related&seed_type=movie&seed_id={seed}&include_total=true",
        ))
        .await?;
    assert_eq!(related["total"], 1);
    assert_eq!(items(&related)?[0]["id"], match_id);
    let for_you = format!("{DISCOVER}?view=for_you");
    assert!(items(&fixture.get(&for_you).await?)?.is_empty());
    let rating = format!("/api/v1/items/movie/{seed}/my-rating");
    fixture
        .success(Method::PUT, &rating, Some(json!({"value": 4})))
        .await?;
    let personalized = fixture.get(&for_you).await?;
    assert_eq!(items(&personalized)?.len(), 1);
    assert_eq!(items(&personalized)?[0]["id"], match_id);
    fixture.success(Method::DELETE, &rating, None).await?;
    assert!(items(&fixture.get(&for_you).await?)?.is_empty());

    let play_reference =
        exercise_smart_collection_and_movie_entry(fixture, &seed, &watched).await?;
    let metadata_after: String = sqlx::query_scalar("SELECT metadata_json FROM movies WHERE id=$1")
        .bind(&seed)
        .fetch_one(&fixture.state.db_pool)
        .await?;
    assert_eq!(metadata_after, metadata);
    assert_eq!(
        acquisition_snapshot(fixture, &acquisition).await?,
        import_before
    );
    assert_eq!(fixture.baseline_counts().await?, baseline);
    assert_eq!(fixture.get(LEGACY).await?, legacy);
    let receipt: String = sqlx::query_scalar(
        "SELECT created_at FROM curation_retries ORDER BY created_at DESC LIMIT 1",
    )
    .fetch_one(&fixture.state.db_pool)
    .await?;
    let receipt = chrono::NaiveDateTime::parse_from_str(&receipt, "%Y-%m-%d %H:%M:%S")?;
    assert!((chrono::Utc::now() - receipt.and_utc()).num_seconds().abs() < 120);
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(25),
            fixture.metadata_listener.accept()
        )
        .await
        .is_err(),
        "curation contacted the metadata provider"
    );
    if fixture.state.db_driver == elixir_server::db::DatabaseDriver::Sqlite {
        let file: String =
            sqlx::query_scalar("SELECT media_file_id FROM movie_files WHERE movie_id=$1")
                .bind(&seed)
                .fetch_one(&fixture.state.db_pool)
                .await?;
        assert_eq!(
            fixture.play_entry(&play_reference, &file).await?["media_file_id"],
            file
        );
    }
    Ok(())
}

async fn seed_active_import(fixture: &Fixture) -> Result<[String; 4]> {
    let ids = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let [subscription, release, job, import_run] = &ids;
    let mut tx = fixture.state.db_pool.begin().await?;
    sqlx::query(
        "INSERT INTO acquisition_subscriptions(subscription_id,media_type,title,normalized_title)
         VALUES($1,'movie','Fixture queued import','fixturequeuedimport')",
    )
    .bind(subscription)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO acquisition_releases(
           release_id,subscription_id,source_extension_id,media_type,title,release_title,
           source,source_kind,fingerprint,release_kind,resolver_kind,resolver_version,confidence,state
         ) VALUES($1,$2,'test-candidate','movie','Fixture queued import','Fixture queued import 1080p',
                  'fixture-download-identity','torrent',$1,'single','movie_single','1','high','completed')",
    ).bind(release).bind(subscription).execute(&mut *tx).await?;
    sqlx::query(
        "INSERT INTO acquisition_release_jobs(
           release_job_id,release_id,route_logical_id,download_id,state,active,started_at,completed_at
         ) VALUES($1,$2,'fixture.torrent','fixture-download-identity','completed',0,
                  CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)",
    ).bind(job).bind(release).execute(&mut *tx).await?;
    sqlx::query(
        "INSERT INTO acquisition_import_runs(
           import_run_id,release_id,release_job_id,route_logical_id,download_id,state,started_at
         ) VALUES($1,$2,$3,'fixture.torrent','fixture-download-identity','importing',CURRENT_TIMESTAMP)",
    ).bind(import_run).bind(release).bind(job).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(ids)
}

async fn acquisition_snapshot(
    fixture: &Fixture,
    ids: &[String; 4],
) -> Result<Vec<Vec<Option<String>>>> {
    let schema = if fixture.state.settings.database.url.starts_with("sqlite:") {
        "SELECT name FROM pragma_table_info($1) ORDER BY cid"
    } else {
        "SELECT CAST(column_name AS TEXT) FROM information_schema.columns
         WHERE table_schema=CURRENT_SCHEMA() AND table_name=$1 ORDER BY ordinal_position"
    };
    let pool = &fixture.state.db_pool;
    let tables = [
        ("acquisition_subscriptions", "subscription_id"),
        ("acquisition_releases", "release_id"),
        ("acquisition_release_jobs", "release_job_id"),
        ("acquisition_import_runs", "import_run_id"),
    ];
    let mut rows = Vec::with_capacity(tables.len());
    for ((table, primary_key), id) in tables.into_iter().zip(ids) {
        let columns: Vec<String> = sqlx::query_scalar(schema)
            .bind(table)
            .fetch_all(pool)
            .await?;
        // Cast all fields, including timestamps, to the same SQLx Any type on both engines.
        let projection = columns
            .iter()
            .map(|name| format!("CAST(\"{}\" AS TEXT)", name.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(",");
        let row = sqlx::query(&format!(
            "SELECT {projection} FROM {table} WHERE {primary_key}=$1"
        ))
        .bind(id)
        .fetch_one(pool)
        .await?;
        rows.push(
            (0..columns.len())
                .map(|index| row.try_get(index))
                .collect::<Result<_, sqlx::Error>>()?,
        );
    }
    Ok(rows)
}

async fn exercise_smart_collection_and_movie_entry(
    fixture: &Fixture,
    seed: &str,
    watched: &str,
) -> Result<Value> {
    let rules = json!({"library_id": "movies", "kind": "movie", "genre": "Drama", "sort": "title"});
    let created = fixture.success(
        Method::POST, COLLECTIONS,
        Some(json!({"request_id": Uuid::new_v4(), "name": "Fixture smart collection", "mode": "smart", "rules": rules})),
    ).await?;
    assert_eq!(created["mode"], "smart");
    assert_eq!(created["published"], false);
    let path = format!("{COLLECTIONS}/{}", id(&created)?);
    let published = publish(fixture, &created).await?;
    assert_eq!(published["published"], true);
    assert_eq!(fixture.get(&path).await?["rules"], rules);
    let items_path = format!("{path}/items?include_total=true");
    let before = fixture.get(&items_path).await?;
    assert_eq!(before["total"], 1);
    assert_eq!(items(&before)?[0]["id"], seed);

    let updated = fixture.success(
        Method::PATCH, &path,
        Some(json!({
            "expected_revision": revision(&published)?,
            "rules": {"library_id": "movies", "kind": "movie", "genre": "Comedy", "sort": "title"}
        })),
    ).await?;
    assert!(revision(&updated)? > revision(&published)?);
    let stale = fixture
        .request(
            Method::PATCH,
            &path,
            Some(json!({"expected_revision": revision(&published)?, "name": "Stale"})),
        )
        .await?;
    expect_error(stale, StatusCode::CONFLICT, "curation_revision_conflict").await?;
    let after = fixture.get(&items_path).await?;
    assert_eq!(after["total"], 1);
    assert_eq!(items(&after)?[0]["id"], watched);

    let playlist = fixture
        .success(
            Method::POST,
            PLAYLISTS,
            Some(json!({"request_id": Uuid::new_v4(), "name": "Fixture movie list"})),
        )
        .await?;
    let entries = format!("{PLAYLISTS}/{}/entries", id(&playlist)?);
    let entry_id = Uuid::new_v4();
    let item = json!({"type": "movie", "id": seed});
    let added = fixture.success(
        Method::POST, &entries,
        Some(json!({"entry_id": entry_id,"item": item,"expected_revision": revision(&playlist)?})),
    ).await?;
    assert_eq!(added["playlist"]["visible_count"], 1);
    let page = fixture.get(&entries).await?;
    let rows = items(&page)?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["entry_id"], entry_id.to_string());
    assert_eq!(rows[0]["item"], item);
    assert_eq!(rows[0]["display"]["id"], seed);
    assert_eq!(rows[0]["play"], json!({"media_item_id": seed}));
    Ok(rows[0]["play"].clone())
}

async fn exercise_watchlist(fixture: &Fixture) -> Result<()> {
    let movie = fixture
        .seed_movie("Local watchlist film", &["Mystery"], true)
        .await?;
    let child = fixture.create_profile(&["movies"]).await?;
    let session = fixture.get(SESSION).await?;
    let owner = session["active_profile_id"]
        .as_str()
        .context("owner profile id")?;
    assert_eq!(session["library_curation"]["watchlist"], true);
    let acquisition = seed_active_import(fixture).await?;
    let acquisition_before = acquisition_snapshot(fixture, &acquisition).await?;
    let ordinary_library = fixture.get(LEGACY).await?;
    let baseline = fixture.baseline_counts().await?;

    let local = json!({"source":"local","item":{"type":"movie","id":movie}});
    let local_saved = fixture
        .success(Method::POST, WATCHLIST_ENTRIES, Some(local.clone()))
        .await?;
    let local_id = id(&local_saved)?;
    let repeated = fixture
        .success(Method::POST, WATCHLIST_ENTRIES, Some(local.clone()))
        .await?;
    assert_eq!(id(&repeated)?, local_id);

    // Shape of an already returned Find & Add result. Saving forwards only its
    // title and canonical identity, so there is no search or download request.
    let find_result = json!({
        "type":"movie","title":"External fixture result","year":2025,
        "externalIds":{"imdb":"tt12345678","tvdbMovie":"34567"},
    });
    let external = json!({"source":"external","item":{
        "type":find_result["type"],"title":find_result["title"],"year":find_result["year"],
        "external_ids":find_result["externalIds"],
    }});
    let external_saved = fixture
        .success(Method::POST, WATCHLIST_ENTRIES, Some(external.clone()))
        .await?;
    let external_id = id(&external_saved)?;
    assert_ne!(external_id, local_id);
    let alias_retry = json!({"source":"external","item":{
        "type":"movie","title":find_result["title"],"year":null,
        "external_ids":{"tvdbMovie":"34567"},
    }});
    let repeated = fixture
        .success(Method::POST, WATCHLIST_ENTRIES, Some(alias_retry))
        .await?;
    assert_eq!(id(&repeated)?, external_id);

    let owner_list = fixture
        .get(&format!("{WATCHLIST}?include_total=true"))
        .await?;
    assert_eq!(owner_list["total"], 2);
    let own = items(&owner_list)?;
    let local_row = own
        .iter()
        .find(|entry| entry["id"] == local_id)
        .context("local watchlist row")?;
    assert_eq!(local_row["source"], "local");
    assert_eq!(local_row["item"], local["item"]);
    assert_eq!(local_row["card"]["id"], movie);
    let external_row = own
        .iter()
        .find(|entry| entry["id"] == external_id)
        .context("external watchlist row")?;
    assert_eq!(external_row["source"], "external");
    assert_eq!(external_row["item"]["title"], find_result["title"]);
    assert_eq!(external_row["item"]["external_ids"]["imdb"], "tt12345678");
    assert_eq!(external_row["item"]["external_ids"]["tvdbMovie"], "34567");
    assert_eq!(external_row["item"]["year"], 2025);
    assert!(external_row.get("card").is_none_or(Value::is_null));

    fixture.select_profile(&child).await?;
    assert!(items(&fixture.get(WATCHLIST).await?)?.is_empty());
    assert_eq!(
        fixture
            .request(Method::POST, WATCHLIST_ENTRIES, Some(external))
            .await?
            .status(),
        StatusCode::FORBIDDEN,
    );
    assert_eq!(
        fixture
            .request(
                Method::DELETE,
                &format!("{WATCHLIST_ENTRIES}/{external_id}"),
                None
            )
            .await?
            .status(),
        StatusCode::NO_CONTENT,
    );
    let child_saved = fixture
        .success(Method::POST, WATCHLIST_ENTRIES, Some(local))
        .await?;
    assert_ne!(id(&child_saved)?, local_id);
    fixture.select_profile(owner).await?;
    assert_eq!(
        fixture
            .get(&format!("{WATCHLIST}?include_total=true"))
            .await?,
        owner_list
    );
    assert_eq!(
        fixture
            .request(
                Method::DELETE,
                &format!("{WATCHLIST_ENTRIES}/{local_id}"),
                None
            )
            .await?
            .status(),
        StatusCode::NO_CONTENT,
    );
    fixture.select_profile(&child).await?;
    let child_list = fixture.get(WATCHLIST).await?;
    assert_eq!(items(&child_list)?.len(), 1);
    assert_eq!(items(&child_list)?[0]["id"], child_saved["id"]);
    fixture.select_profile(owner).await?;
    assert_eq!(fixture.get(LEGACY).await?, ordinary_library);
    assert_eq!(fixture.baseline_counts().await?, baseline);
    assert_eq!(
        acquisition_snapshot(fixture, &acquisition).await?,
        acquisition_before
    );
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(25),
            fixture.metadata_listener.accept()
        )
        .await
        .is_err(),
        "watchlist contacted the metadata provider",
    );
    Ok(())
}

#[tokio::test]
async fn owner_rows_reorder_with_stable_ids_and_preserve_home_and_library_grants() -> Result<()> {
    exercise_recommendation_rows(&Fixture::new(true, true).await?).await
}

#[tokio::test]
async fn watchlist_preserves_local_and_external_saves_by_profile_without_acquisition() -> Result<()>
{
    exercise_watchlist(&Fixture::new(true, true).await?).await
}

async fn exercise_recommendation_rows(fixture: &Fixture) -> Result<()> {
    let movie = fixture
        .seed_movie("Visible shelf movie", &["Mystery"], true)
        .await?;
    let missing = fixture
        .seed_movie("Unplayable shelf movie", &["Mystery"], false)
        .await?;
    let (show, _) = fixture.seed_series().await?;
    let child = fixture.create_profile(&["movies"]).await?;
    let session = fixture.get(SESSION).await?;
    let owner = session["active_profile_id"]
        .as_str()
        .context("owner profile id")?;
    assert_eq!(session["library_curation"]["recommendation_rows"], true);
    let recent = "/api/v1/library/browse?view=recently_added&limit=12";
    let continuing = "/api/v1/library/browse?view=continue_watching&limit=12";
    let recent_before = fixture.get(recent).await?;
    let continuing_before = fixture.get(continuing).await?;
    let grant_sql = "SELECT library_section_id,CAST(can_view AS TEXT),CAST(can_play AS TEXT),
                            CAST(can_download AS TEXT) FROM library_grants
                     WHERE profile_id=$1 ORDER BY library_section_id";
    let grants_before: Vec<(String, String, String, String)> = sqlx::query_as(grant_sql)
        .bind(&child)
        .fetch_all(&fixture.state.db_pool)
        .await?;
    assert_eq!(grants_before.len(), 1);
    fixture.select_profile(&child).await?;
    let child_catalog_path = "/api/v1/library/browse?include_total=true";
    let child_catalog = fixture.get(child_catalog_path).await?;
    fixture.select_profile(owner).await?;

    let collection = new_collection(fixture, "Mixed titles").await?;
    let collection = add_member(fixture, &collection, "movie", &movie).await?;
    let collection = add_member(fixture, &collection, "series", &show).await?;
    let collection = publish(fixture, &collection).await?;
    let home = format!("{ROWS}?surface=home");
    let home_settings = format!("{ROWS}/settings?surface=home");
    let movies = format!("{ROWS}?surface=library&library_id=movies");
    let movie_settings = format!("{ROWS}/settings?surface=library&library_id=movies");
    let original = fixture.get(&home_settings).await?;
    assert_eq!(original["revision"], 0);
    assert_eq!(original["rows"], json!([]));
    let configured = fixture.success(
        Method::PUT, &home_settings,
        Some(json!({"expected_revision":revision(&original)?,"rows":[
            {"source":"recently_added","title":"Fixture recent"},
            {"source":"collection","collection_id":id(&collection)?,"title":"Fixture selection"},
        ]})),
    ).await?;
    let first_id = id(&configured["rows"][0])?;
    let second_id = id(&configured["rows"][1])?;
    assert_ne!(first_id, second_id);
    let displayed = fixture.get(&home).await?;
    assert_eq!(displayed["rows"][0]["id"], first_id);
    assert_eq!(displayed["rows"][1]["id"], second_id);
    let owner_cards = items(&displayed["rows"][1])?;
    assert!(owner_cards.iter().any(|card| card["id"] == show));
    assert!(
        items(&displayed["rows"][0])?
            .iter()
            .all(|card| card["id"] != missing)
    );

    let updated = fixture.success(
        Method::PUT, &home_settings,
        Some(json!({"expected_revision":revision(&configured)?,"rows":[configured["rows"][1],configured["rows"][0]]})),
    ).await?;
    assert_eq!(updated["rows"][0]["id"], second_id);
    assert_eq!(updated["rows"][1]["id"], first_id);
    assert!(revision(&updated)? > revision(&configured)?);
    let stale = fixture
        .request(
            Method::PUT,
            &home_settings,
            Some(json!({"expected_revision":revision(&configured)?,"rows":[]})),
        )
        .await?;
    expect_error(stale, StatusCode::CONFLICT, "curation_revision_conflict").await?;
    let empty_movie_settings = fixture.get(&movie_settings).await?;
    assert_eq!(empty_movie_settings["rows"], json!([]));
    let movie_config = fixture
        .success(
            Method::PUT,
            &movie_settings,
            Some(json!({"expected_revision":revision(&empty_movie_settings)?,
            "rows":[{"source":"unwatched","title":"Movie row"}]})),
        )
        .await?;
    let movie_row_id = id(&movie_config["rows"][0])?;
    assert_eq!(fixture.get(&home).await?["rows"][0]["id"], second_id);
    let movie_rows = fixture.get(&movies).await?;
    assert_eq!(movie_rows["rows"][0]["id"], movie_row_id);
    let movie_cards = items(&movie_rows["rows"][0])?;
    assert!(movie_cards.iter().any(|card| card["id"] == movie));
    assert!(
        movie_cards
            .iter()
            .all(|card| card["type"] == "movie" && card["id"] != missing)
    );
    assert_eq!(fixture.get(recent).await?, recent_before);
    assert_eq!(fixture.get(continuing).await?, continuing_before);

    fixture.select_profile(&child).await?;
    let denied = fixture
        .request(
            Method::PUT,
            &home_settings,
            Some(json!({"expected_revision":revision(&updated)?,"rows":[]})),
        )
        .await?;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        fixture
            .request(Method::GET, &home_settings, None)
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    let child_home = fixture.get(&home).await?;
    let child_rows = child_home["rows"].as_array().context("visible Home rows")?;
    assert_eq!(child_rows.len(), 2);
    assert_eq!(child_rows[0]["id"], second_id);
    assert_eq!(child_rows[1]["id"], first_id);
    let child_collection = items(&child_rows[0])?;
    assert_eq!(child_collection.len(), 1);
    assert_eq!(child_collection[0]["id"], movie);
    let child_recent = items(&child_rows[1])?;
    assert!(child_recent.iter().any(|card| card["id"] == movie));
    assert!(
        child_recent
            .iter()
            .all(|card| card["type"] == "movie" && card["id"] != missing)
    );
    assert_eq!(fixture.get(child_catalog_path).await?, child_catalog);
    let grants_after: Vec<(String, String, String, String)> = sqlx::query_as(grant_sql)
        .bind(&child)
        .fetch_all(&fixture.state.db_pool)
        .await?;
    assert_eq!(grants_after, grants_before);
    fixture.select_profile(owner).await?;
    Ok(())
}

#[tokio::test]
async fn metadata_display_overrides_leave_canonical_data_and_access_intact() -> Result<()> {
    exercise_metadata_overrides(&Fixture::new(true, true).await?).await
}

async fn metadata_artwork(
    fixture: &Fixture,
    path: &str,
    revision: i64,
    color: [u8; 3],
) -> Result<Value> {
    let mut bytes = std::io::Cursor::new(Vec::new());
    image::DynamicImage::ImageRgb8(image::RgbImage::from_pixel(2, 2, image::Rgb(color)))
        .write_to(&mut bytes, image::ImageFormat::Png)?;
    let request = Request::put(format!("{path}/artwork?expected_revision={revision}"))
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.bearer))
        .header(header::CONTENT_TYPE, "image/png")
        .body(Body::from(bytes.into_inner()))?;
    let response = fixture.app.clone().oneshot(request).await?;
    let status = response.status();
    let value = json_body(response).await?;
    assert!(
        status.is_success(),
        "artwork upload returned {status}: {value}"
    );
    Ok(value)
}

async fn exercise_metadata_overrides(fixture: &Fixture) -> Result<()> {
    let movie = fixture
        .seed_movie("Canonical fixture film", &["Mystery"], true)
        .await?;
    let neighbor = fixture
        .seed_movie("Another canonical film", &["Comedy"], true)
        .await?;
    let (show, episode) = fixture.seed_series().await?;
    let child = fixture.create_profile(&["movies"]).await?;
    let session = fixture.get(SESSION).await?;
    let owner = session["active_profile_id"]
        .as_str()
        .context("owner profile ID")?;
    assert_eq!(session["library_curation"]["metadata_overrides"], true);
    let path = format!("/api/v1/items/movie/{movie}/metadata-overrides");
    let details = format!("{LEGACY}/{movie}");
    let artwork = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO artwork_refs(id,owner_type,owner_id,kind,url,provider)
         VALUES($1,'movie',$2,'poster','https://art.example.test/original-poster.png','cinemeta')",
    )
    .bind(artwork.to_string())
    .bind(&movie)
    .execute(&fixture.state.db_pool)
    .await?;
    let provider_art = format!("/api/v1/artwork/{artwork}");
    let original = fixture.get(&details).await?;
    assert_eq!(original["title"], "Canonical fixture film");
    assert_eq!(original["metadata"]["vote_average"], 7.7);
    assert_eq!(original["poster_url"], provider_art);
    let acquisition = seed_active_import(fixture).await?;
    let active_import = acquisition_snapshot(fixture, &acquisition).await?;
    let baseline = fixture.baseline_counts().await?;
    let empty = fixture.get(&path).await?;
    assert_eq!(empty["revision"], 0);
    assert_eq!(empty["fields"], json!({}));
    assert_eq!(
        send(&fixture.app, Method::GET, &path, None, None)
            .await?
            .status(),
        StatusCode::UNAUTHORIZED,
    );
    assert_eq!(
        fixture
            .request(
                Method::GET,
                &format!("/api/v1/items/series/{movie}/metadata-overrides"),
                None
            )
            .await?
            .status(),
        StatusCode::NOT_FOUND,
    );
    let preview = fixture.success(
        Method::POST, &format!("{path}/import/preview"),
        Some(json!({"nfo": "<movie><title>Preview only</title><plot>Pending notes</plot><genre>Drama</genre></movie>"})),
    ).await?;
    assert_eq!(preview["fields"]["title"], "Preview only");
    for nfo in [
        "<tvshow><title>Wrong target</title></tvshow>",
        "<movie><title>Malformed</movie>",
        "<!DOCTYPE movie><movie><title>Invalid declaration</title></movie>",
    ] {
        expect_error(
            fixture
                .request(
                    Method::POST,
                    &format!("{path}/import/preview"),
                    Some(json!({"nfo":nfo})),
                )
                .await?,
            StatusCode::BAD_REQUEST,
            "bad_request",
        )
        .await?;
    }
    let episode_preview = fixture
        .success(
            Method::POST,
            &format!("/api/v1/items/episode/{episode}/metadata-overrides/import/preview"),
            Some(json!({"nfo":"<episodedetails><title>Episode preview</title></episodedetails>"})),
        )
        .await?;
    assert_eq!(episode_preview["fields"]["title"], "Episode preview");
    assert_eq!(fixture.get(&path).await?, empty);
    let rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM library_metadata_overrides WHERE item_id=$1")
            .bind(&movie)
            .fetch_one(&fixture.state.db_pool)
            .await?;
    assert_eq!(rows, 0);

    let fields = json!({"title":"Display fixture film","description":"Local notes","year":2024,"genres":["Drama"]});
    let text = fixture
        .success(
            Method::PUT,
            &path,
            Some(json!({"expected_revision":0,"fields":fields})),
        )
        .await?;
    assert_eq!(text["fields"], fields);
    expect_error(
        fixture
            .request(
                Method::PUT,
                &path,
                Some(json!({"expected_revision":0,"fields":{}})),
            )
            .await?,
        StatusCode::CONFLICT,
        "curation_revision_conflict",
    )
    .await?;
    expect_error(
        fixture.request(Method::PUT, METADATA_BATCH, Some(json!({"edits":[
            {"type":"movie","id":movie,"expected_revision":revision(&text)?,"fields":{"title":"Must roll back"}},
            {"type":"movie","id":neighbor,"expected_revision":99,"fields":{"title":"Stale"}},
        ]}))).await?,
        StatusCode::CONFLICT, "curation_revision_conflict",
    ).await?;
    assert_eq!(fixture.get(&path).await?, text);
    let batch = fixture.success(Method::PUT, METADATA_BATCH, Some(json!({"edits":[
        {"type":"movie","id":movie,"expected_revision":revision(&text)?,"fields":fields},
        {"type":"movie","id":neighbor,"expected_revision":0,"fields":{"title":"Second display title"}},
    ]}))).await?;
    assert_eq!(items(&batch)?.len(), 2);
    let neighbor_edit = items(&batch)?
        .iter()
        .find(|item| item["id"] == neighbor)
        .context("other item in the batch")?;
    assert_eq!(neighbor_edit["fields"]["title"], "Second display title");

    let text = fixture.get(&path).await?;
    let first = metadata_artwork(fixture, &path, revision(&text)?, [255, 0, 0]).await?;
    let first_url = first["artwork_url"]
        .as_str()
        .context("initial override artwork URL")?;
    let second = metadata_artwork(fixture, &path, revision(&first)?, [0, 0, 255]).await?;
    let current_url = second["artwork_url"]
        .as_str()
        .context("replacement artwork URL")?;
    assert_ne!(first_url, current_url);
    assert!(current_url.starts_with("/api/v1/library/metadata-artwork/"));
    assert_eq!(second["fields"], fields);
    assert_eq!(
        fixture
            .request(Method::GET, first_url, None)
            .await?
            .status(),
        StatusCode::NOT_FOUND,
    );
    let hidden = metadata_artwork(
        fixture,
        &format!("/api/v1/items/series/{show}/metadata-overrides"),
        0,
        [0, 255, 0],
    )
    .await?;
    let hidden_url = hidden["artwork_url"]
        .as_str()
        .context("restricted artwork URL")?;
    assert_eq!(
        send(&fixture.app, Method::GET, current_url, None, None)
            .await?
            .status(),
        StatusCode::UNAUTHORIZED,
    );
    let image = fixture.request(Method::GET, current_url, None).await?;
    assert_eq!(image.status(), StatusCode::OK);
    assert_eq!(image.headers()[header::CONTENT_TYPE], "image/jpeg");
    let image = body::to_bytes(image.into_body(), 5 * 1024 * 1024).await?;
    let pixel = image::load_from_memory(&image)?.to_rgb8().get_pixel(0, 0).0;
    assert!(
        pixel
            .into_iter()
            .zip([0, 0, 255])
            .all(|(actual, target)| actual.abs_diff(target) <= 8),
        "replacement JPEG did not retain the blue fixture color: {pixel:?}",
    );
    let edited = fixture.get(&details).await?;
    for key in ["id", "external_ids", "files", "metadata"] {
        assert_eq!(edited[key], original[key]);
    }
    assert_eq!(edited["title"], fields["title"]);
    assert_eq!(edited["description"], fields["description"]);
    assert_eq!(edited["year"], fields["year"]);
    assert_eq!(edited["genres"], fields["genres"]);
    assert_eq!(edited["poster_url"], current_url);
    let browse = fixture
        .get("/api/v1/library/browse?q=Canonical%20fixture%20film")
        .await?;
    assert_eq!(items(&browse)?.len(), 1);
    assert_eq!(items(&browse)?[0]["id"], movie);
    assert_eq!(items(&browse)?[0]["title"], fields["title"]);
    assert_eq!(items(&browse)?[0]["poster_url"], current_url);
    let legacy = fixture.get(LEGACY).await?;
    let card = legacy
        .as_array()
        .context("legacy cards")?
        .iter()
        .find(|card| card["id"] == movie)
        .context("legacy movie card")?;
    assert_eq!(card["title"], fields["title"]);
    assert_eq!(card["poster_url"], current_url);
    for table in ["movies", "media_items"] {
        let (title, year, metadata): (String, i64, String) = sqlx::query_as(&format!(
            "SELECT title,CAST(year AS BIGINT),metadata_json FROM {table} WHERE id=$1"
        ))
        .bind(&movie)
        .fetch_one(&fixture.state.db_pool)
        .await?;
        assert_eq!(Some(title.as_str()), original["title"].as_str());
        assert_eq!(year, 2025);
        assert_eq!(
            serde_json::from_str::<Value>(&metadata)?,
            original["metadata"]
        );
    }

    fixture.select_profile(&child).await?;
    assert_eq!(
        fixture.request(Method::GET, &path, None).await?.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(fixture.get(&details).await?["title"], fields["title"]);
    assert_eq!(
        fixture
            .request(Method::GET, current_url, None)
            .await?
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        fixture
            .request(Method::GET, hidden_url, None)
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    fixture.select_profile(owner).await?;

    let upstream = json!({"overview":"Provider refresh","genres":["Thriller"],"vote_average":8.4});
    for table in ["movies", "media_items"] {
        sqlx::query(&format!(
            "UPDATE {table} SET title='Refreshed canonical title',year=2026,metadata_json=$2 WHERE id=$1"
        )).bind(&movie).bind(upstream.to_string()).execute(&fixture.state.db_pool).await?;
    }
    assert_eq!(fixture.get(&details).await?["title"], fields["title"]);
    let cleared_text = fixture
        .success(
            Method::PUT,
            &path,
            Some(json!({"expected_revision":revision(&second)?,"fields":{}})),
        )
        .await?;
    assert_eq!(cleared_text["artwork_url"], current_url);
    let inherited = fixture.get(&details).await?;
    assert_eq!(inherited["title"], "Refreshed canonical title");
    assert_eq!(inherited["description"], upstream["overview"]);
    assert_eq!(inherited["genres"], upstream["genres"]);
    assert_eq!(inherited["metadata"], upstream);
    let cleared_art = fixture
        .success(
            Method::DELETE,
            &format!(
                "{path}/artwork?expected_revision={}",
                revision(&cleared_text)?
            ),
            None,
        )
        .await?;
    assert!(cleared_art.get("artwork_url").is_none());
    assert_eq!(fixture.get(&details).await?["poster_url"], provider_art);
    assert_eq!(fixture.baseline_counts().await?, baseline);
    assert_eq!(
        acquisition_snapshot(fixture, &acquisition).await?,
        active_import
    );
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(25),
            fixture.metadata_listener.accept()
        )
        .await
        .is_err(),
        "metadata curation contacted the provider",
    );
    Ok(())
}

#[tokio::test]
async fn discovery_pages_a_large_local_catalog_without_duplicate_titles() -> Result<()> {
    let fixture = Fixture::new(true, false).await?;
    for number in 0..115 {
        fixture
            .seed_movie(&format!("Fixture {number:03}"), &["Mystery"], true)
            .await?;
    }
    let base = format!("{DISCOVER}?view=unwatched&genre=Mystery&limit=100&include_total=true");
    let first = fixture.get(&base).await?;
    assert_eq!(first["total"], 115);
    assert_eq!(items(&first)?.len(), 100);
    let cursor = first["next_cursor"].as_str().context("discovery cursor")?;
    let next = fixture.get(&format!("{base}&cursor={cursor}")).await?;
    assert_eq!(next["total"], 115);
    assert_eq!(items(&next)?.len(), 15);
    assert!(next["next_cursor"].is_null());
    let ids = items(&first)?
        .iter()
        .chain(items(&next)?)
        .map(id)
        .collect::<Result<std::collections::HashSet<_>>>()?;
    assert_eq!(ids.len(), 115);
    expect_error(
        fixture
            .request(
                Method::GET,
                &format!("{DISCOVER}?view=for_you&cursor={cursor}"),
                None,
            )
            .await?,
        StatusCode::BAD_REQUEST,
        "bad_request",
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn series_ratings_keep_their_identity_after_catalog_reclassification() -> Result<()> {
    let fixture = Fixture::new(true, false).await?;
    let (series, _) = fixture.seed_series().await?;
    let original = format!("/api/v1/items/series/{series}/my-rating");
    fixture
        .success(Method::PUT, &original, Some(json!({"value": 5})))
        .await?;
    sqlx::query("UPDATE series SET library_type='anime' WHERE id=$1")
        .bind(&series)
        .execute(&fixture.state.db_pool)
        .await?;
    let refreshed = format!("/api/v1/items/anime/{series}/my-rating");
    assert_eq!(fixture.get(&refreshed).await?["value"], 5);
    expect_error(
        fixture.request(Method::GET, &original, None).await?,
        StatusCode::NOT_FOUND,
        "not_found",
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn local_discovery_respects_playability_and_does_not_change_acquisition_or_metadata()
-> Result<()> {
    exercise_local_discovery(&Fixture::new(true, false).await?).await
}

#[tokio::test]
#[ignore = "requires an explicitly provisioned empty PostgreSQL fixture on a local Unix socket"]
async fn local_discovery_uses_the_same_contract_on_postgres() -> Result<()> {
    let url = std::env::var("ELIXIR_TEST_LIBRARY_CURATION_POSTGRES_URL")
        .context("set the local disposable curation database URL")?;
    let parsed = reqwest::Url::parse(&url)?;
    let socket = parsed.query_pairs().find(|(key, _)| key == "host");
    anyhow::ensure!(
        matches!(parsed.scheme(), "postgres" | "postgresql")
            && parsed.host_str() == Some("localhost")
            && socket
                .as_ref()
                .is_some_and(|(_, path)| path.starts_with("/")),
        "the curation fixture requires an explicit local Unix socket",
    );
    let fixture = Fixture::with_database(true, true, &url).await?;
    exercise_local_discovery(&fixture).await?;
    exercise_watchlist(&fixture).await?;
    exercise_recommendation_rows(&fixture).await?;
    exercise_metadata_overrides(&fixture).await
}
