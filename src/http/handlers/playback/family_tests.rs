use anyhow::Result;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use sqlx::Row;
use tempfile::TempDir;
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    auth::AuthService,
    db::Database,
    extensions::ExtensionManager,
    http::{router, tests},
    library::LinkerService,
    metadata::MetadataService,
    secrets::SecretsManager,
    state::AppState,
};

struct Fixture {
    _temp: TempDir,
    app: Router,
    state: AppState,
    token: String,
    user: String,
    home: String,
    account_session: String,
    account_profile: String,
    movie: String,
    file: String,
}

impl Fixture {
    async fn new() -> Result<Self> {
        let temp = tempfile::tempdir()?;
        let mut settings = tests::test_settings_with_db();
        settings.database.url = format!(
            "sqlite:file:family-vod-{}?mode=memory&cache=shared",
            Uuid::new_v4()
        );
        settings.auth.family_access_enabled = true;
        settings.library.local_root = temp.path().join("media").display().to_string();
        settings.library.artwork_cache_dir = temp.path().join("art").display().to_string();
        settings.extensions.storage_root = temp.path().join("extensions").display().to_string();
        let db = Database::connect(&settings.database).await?;
        db.run_migrations().await?;
        let auth = AuthService::new(settings.auth.clone())?;
        let metadata = MetadataService::new(Default::default())?;
        let linkers = LinkerService::new(settings.classifier.clone())?;
        let artwork = tests::test_artwork_service(&settings)?;
        let secrets = SecretsManager::from_settings(&settings)?;
        let state = AppState::new(
            settings,
            db,
            auth,
            ExtensionManager::new(),
            metadata,
            linkers,
            artwork,
            secrets,
        );
        let token = tests::test_new_user_token(&state).await?;
        let session =
            sqlx::query("SELECT id,user_id,home_id,active_profile_id FROM account_sessions")
                .fetch_one(&state.db_pool)
                .await?;
        let movie = Uuid::new_v4().to_string();
        let file = Uuid::new_v4().to_string();
        let source = temp.path().join("fixture.mkv");
        tokio::fs::write(&source, b"authorized VOD fixture").await?;
        sqlx::query("INSERT INTO movies(id,title) VALUES($1,'Fixture film')")
            .bind(&movie)
            .execute(&state.db_pool)
            .await?;
        sqlx::query("INSERT INTO media_items(id,type,title) VALUES($1,'movie','Fixture film')")
            .bind(&movie)
            .execute(&state.db_pool)
            .await?;
        sqlx::query("INSERT INTO media_files(id,media_item_id,path) VALUES($1,$2,$3)")
            .bind(&file)
            .bind(&movie)
            .bind(source.display().to_string())
            .execute(&state.db_pool)
            .await?;
        sqlx::query("INSERT INTO movie_files(movie_id,media_file_id) VALUES($1,$2)")
            .bind(&movie)
            .bind(&file)
            .execute(&state.db_pool)
            .await?;
        Ok(Self {
            _temp: temp,
            app: router(state.clone()),
            state,
            token,
            user: session.get("user_id"),
            home: session.get("home_id"),
            account_session: session.get("id"),
            account_profile: session.get("active_profile_id"),
            movie,
            file,
        })
    }

    async fn managed(&self, name: &str) -> Result<String> {
        let id = Uuid::new_v4().to_string();
        let policy = Uuid::new_v4().to_string();
        let mut tx = self.state.db_pool.begin().await?;
        crate::family::sync_catalog_sections(&mut tx, Uuid::parse_str(&self.home)?).await?;
        sqlx::query(
            "INSERT INTO restriction_policies(id,home_id,name,preset) VALUES($1,$2,$3,'none')",
        )
        .bind(&policy)
        .bind(&self.home)
        .bind(name)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO profiles(id,home_id,profile_type,display_name,restriction_policy_id)
                     VALUES($1,$2,'managed',$3,$4)",
        )
        .bind(&id)
        .bind(&self.home)
        .bind(name)
        .bind(&policy)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO profile_authorization_revisions(profile_id,home_id) VALUES($1,$2)",
        )
        .bind(&id)
        .bind(&self.home)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO library_grants(id,profile_id,library_section_id)
             SELECT $1,$2,id FROM library_sections WHERE home_id=$3 AND key='movies'",
        )
        .bind(Uuid::new_v4().to_string())
        .bind(&id)
        .bind(&self.home)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(id)
    }

    async fn change_profile(&self, profile: &str) -> Result<()> {
        sqlx::query(
            "UPDATE account_sessions SET active_profile_id=$1,
                    profile_selection_revision=profile_selection_revision+1 WHERE id=$2",
        )
        .bind(profile)
        .bind(&self.account_session)
        .execute(&self.state.db_pool)
        .await?;
        Ok(())
    }

    async fn request(&self, method: &str, uri: &str) -> Result<axum::response::Response> {
        Ok(self
            .app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header("authorization", format!("Bearer {}", self.token))
                    .body(Body::empty())?,
            )
            .await?)
    }

    async fn stream_uri(&self, profile: &str) -> Result<String> {
        let playback_id = Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO playback_sessions(
                 id,user_id,media_file_id,mode,token,selected_item_type,selected_item_id,
                 account_session_id,home_id,profile_id,capability_revision,profile_selection_revision
             ) SELECT $1,$2,$3,'direct_play','fixture-stream-token','movie',$4,$5,$6,$7,
                      1,profile_selection_revision
               FROM account_sessions WHERE id=$5 AND active_profile_id=$7",
        )
        .bind(&playback_id)
        .bind(&self.user)
        .bind(&self.file)
        .bind(&self.movie)
        .bind(&self.account_session)
        .bind(&self.home)
        .bind(profile)
        .execute(&self.state.db_pool)
        .await?;
        Ok(format!(
            "/stream/direct/{}?sid={playback_id}&session=fixture-stream-token",
            self.file
        ))
    }
}

#[tokio::test]
async fn family_vod_old_delivery_stays_denied_after_profile_switch_and_return() -> Result<()> {
    let fixture = Fixture::new().await?;
    let uri = fixture.stream_uri(&fixture.account_profile).await?;
    let response = fixture.request("GET", &uri).await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        &to_bytes(response.into_body(), 32).await?[..],
        b"authorized VOD fixture"
    );

    // Change both selections without draining an outbox worker.
    let child = fixture.managed("Child").await?;
    fixture.change_profile(&child).await?;
    assert_eq!(
        fixture.request("GET", &uri).await?.status(),
        StatusCode::UNAUTHORIZED
    );
    fixture.change_profile(&fixture.account_profile).await?;
    assert_eq!(
        fixture.request("GET", &uri).await?.status(),
        StatusCode::UNAUTHORIZED
    );
    Ok(())
}

#[tokio::test]
async fn family_vod_revoked_child_grant_stops_an_open_range_without_the_outbox() -> Result<()> {
    let fixture = Fixture::new().await?;
    let child = fixture.managed("Child").await?;
    fixture.change_profile(&child).await?;
    let uri = fixture.stream_uri(&child).await?;
    let request = Request::get(uri.as_str())
        .header("Authorization", format!("Bearer {}", fixture.token))
        .header("Range", "bytes=0-5")
        .body(Body::empty())?;
    let response = fixture.app.clone().oneshot(request).await?;
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);

    let mut tx = fixture.state.db_pool.begin().await?;
    sqlx::query("DELETE FROM library_grants WHERE profile_id=$1")
        .bind(&child)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE profile_authorization_revisions SET revision=revision+1 WHERE profile_id=$1",
    )
    .bind(&child)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    if let Ok(bytes) = to_bytes(response.into_body(), 32).await {
        assert!(bytes.is_empty(), "revoked range returned media bytes");
    }
    assert_eq!(
        fixture.request("GET", &uri).await?.status(),
        StatusCode::UNAUTHORIZED
    );
    Ok(())
}

#[tokio::test]
async fn family_vod_watch_marks_follow_the_selected_managed_profile() -> Result<()> {
    let fixture = Fixture::new().await?;
    let child_one = fixture.managed("Child one").await?;
    let child_two = fixture.managed("Child two").await?;
    let watch = format!("/api/v1/items/movie/{}/watch-state", fixture.movie);
    let watched = format!("{watch}/watched");
    fixture.change_profile(&child_one).await?;
    assert_eq!(
        fixture.request("POST", &watched).await?.status(),
        StatusCode::OK
    );

    for (profile, expected) in [
        (child_two, false),
        (fixture.account_profile.clone(), false),
        (child_one, true),
    ] {
        fixture.change_profile(&profile).await?;
        let response = fixture.request("GET", &watch).await?;
        assert_eq!(response.status(), StatusCode::OK);
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await?)?;
        assert_eq!(body["playback_state"]["watched"], expected);
    }
    Ok(())
}
