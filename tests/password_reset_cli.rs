//! Run the shipped `password-reset` command on a disposable database, with
//! the environment cleared and every setting in a temporary folder. No server
//! starts: the router is driven in this process.
use anyhow::{Context, Result};
use axum::{
    Router,
    body::{self, Body},
    http::{Request, StatusCode},
};
use base64::{Engine as _, engine::general_purpose};
use elixir_server::{
    artwork::ArtworkService,
    auth::{
        AuthService,
        signing_key::{resolve_signing_key, signing_key_path},
    },
    config::{AuthConfig, DatabaseConfig, Settings, SignupMode},
    db::Database,
    extensions::ExtensionManager,
    http::router,
    library::LinkerService,
    metadata::MetadataService,
    secrets::SecretsManager,
    state::AppState,
};
use serde_json::{Value, json};
use std::{path::Path, process::Output, time::Duration};
use tempfile::TempDir;
use tokio::{process::Command, time::timeout};
use tower::ServiceExt;

const ALPHABET: &[u8] = b"23456789ABCDEFGHJKMNPQRSTVWXYZ";

struct Fixture {
    directory: TempDir,
    database_url: String,
    storage_root: String,
}

impl Fixture {
    fn new() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        std::fs::create_dir_all(directory.path().join("config"))?;
        let database_url = format!(
            "sqlite://{}",
            directory.path().join("server.sqlite").display()
        );
        let storage_root = directory.path().join("extensions").display().to_string();
        Ok(Self {
            directory,
            database_url,
            storage_root,
        })
    }

    fn root(&self) -> &Path {
        self.directory.path()
    }

    /// The settings the server would run with here; no key is set.
    fn server_settings(&self) -> Settings {
        let mut settings = Settings::default();
        settings.database = DatabaseConfig {
            url: self.database_url.clone(),
            max_connections: 2,
            connect_timeout_seconds: 5,
        };
        settings.extensions.storage_root = self.storage_root.clone();
        settings.extensions.bundled_dir = self.root().join("bundled").display().to_string();
        settings.library.local_root = self.root().join("media").display().to_string();
        settings.library.artwork_cache_dir = self.root().join("artwork").display().to_string();
        settings.secrets.master_key = Some(general_purpose::STANDARD.encode([5u8; 32]));
        settings.auth.signup = SignupMode::Open;
        settings
    }

    async fn command(&self, args: &[&str]) -> Result<Output> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_password-reset"));
        command
            .env_clear()
            .kill_on_drop(true)
            .current_dir(self.root())
            .args(args)
            .env("ELIXIR_CONFIG_DIR", self.root().join("config"))
            .env("ELIXIR__DATABASE__URL", &self.database_url)
            .env("ELIXIR__EXTENSIONS__STORAGE_ROOT", &self.storage_root);
        Ok(timeout(Duration::from_secs(30), command.output()).await??)
    }
}

async fn server(settings: Settings) -> Result<(AppState, Router)> {
    let database = Database::connect(&settings.database).await?;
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
    Ok((state.clone(), router(state)))
}

async fn post(app: &Router, uri: &str, payload: Value) -> Result<(StatusCode, Value)> {
    let response = app
        .clone()
        .oneshot(
            Request::post(uri)
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))?,
        )
        .await?;
    let status = response.status();
    let bytes = body::to_bytes(response.into_body(), 1_048_576).await?;
    Ok((status, serde_json::from_slice(&bytes).unwrap_or(Value::Null)))
}

fn printed_code(stdout: &str) -> Result<String> {
    let lines = stdout.lines().collect::<Vec<_>>();
    anyhow::ensure!(lines.len() == 2, "two lines: {}", lines.len());
    let code = lines[0]
        .rsplit(' ')
        .next()
        .context("the code ends the first line")?
        .to_string();
    let groups = code.split('-').collect::<Vec<_>>();
    anyhow::ensure!(groups.len() == 3, "three groups");
    for group in groups {
        anyhow::ensure!(group.len() == 4, "groups of four");
        anyhow::ensure!(
            group.bytes().all(|byte| ALPHABET.contains(&byte)),
            "no look-alike characters"
        );
    }
    anyhow::ensure!(lines[1].contains("15 minutes"), "how long it lives");
    anyhow::ensure!(!stdout.contains('\u{2014}'), "no em dash");
    Ok(code)
}

#[tokio::test]
async fn password_reset_cli_prints_a_code_that_completes_a_reset_through_the_router()
-> Result<()> {
    let fixture = Fixture::new()?;
    let mut settings = fixture.server_settings();
    // The server's own start makes its key file; the command reads it.
    resolve_signing_key(&mut settings)?;
    assert!(signing_key_path(&fixture.storage_root).is_file());
    let (state, app) = server(settings).await?;
    let (status, created) = post(
        &app,
        "/api/v1/auth/signup",
        json!({"email": "cli-owner@example.test", "password": "old-cli-password"}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{created}");

    let first = fixture
        .command(&["--email", "CLI-Owner@example.test"])
        .await?;
    let first_stdout = String::from_utf8(first.stdout)?;
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert!(first.stderr.is_empty());
    let first_code = printed_code(&first_stdout)?;

    let second = fixture
        .command(&["--email", "cli-owner@example.test"])
        .await?;
    assert!(second.status.success());
    let second_code = printed_code(&String::from_utf8(second.stdout)?)?;
    assert_ne!(first_code, second_code);

    let stored: Vec<String> = sqlx::query_scalar("SELECT token FROM password_resets")
        .fetch_all(&state.db_pool)
        .await?;
    assert_eq!(stored.len(), 2);
    for value in &stored {
        assert!(!value.eq_ignore_ascii_case(&first_code));
        assert!(!value.eq_ignore_ascii_case(&second_code));
        assert!(
            !value
                .to_uppercase()
                .contains(&second_code.replace('-', ""))
        );
    }

    let complete = |code: String| {
        let app = app.clone();
        async move {
            post(
                &app,
                "/api/v1/auth/reset/complete",
                json!({"token": code, "new_password": "new-cli-password"}),
            )
            .await
        }
    };
    let (status, _) = complete(first_code).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "the earlier code has ended");
    let (status, finished) = complete(second_code.to_lowercase()).await?;
    assert_eq!(status, StatusCode::OK, "{finished}");
    let (status, _) = post(
        &app,
        "/api/v1/auth/login",
        json!({"email": "cli-owner@example.test", "password": "new-cli-password"}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn password_reset_cli_only_reads_the_signing_key_and_never_makes_one() -> Result<()> {
    let fixture = Fixture::new()?;
    let key_file = signing_key_path(&fixture.storage_root);

    // An empty temporary folder, no key configured: refused, and no key file made.
    let empty = fixture
        .command(&["--email", "cli-keyless@example.test"])
        .await?;
    assert_eq!(empty.status.code(), Some(1));
    assert!(empty.stdout.is_empty());
    assert!(!key_file.exists());

    // The server's database is there with the account, but the server signs with a key set in
    // its own configuration, which the command is not given: there is no key file to read.
    let mut settings = fixture.server_settings();
    settings.auth.access_token_secret = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let (state, app) = server(settings).await?;
    let (status, created) = post(
        &app,
        "/api/v1/auth/signup",
        json!({"email": "cli-keyless@example.test", "password": "old-cli-password"}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{created}");

    let refused = fixture
        .command(&["--email", "cli-keyless@example.test"])
        .await?;
    assert_eq!(refused.status.code(), Some(1));
    assert!(refused.stdout.is_empty());
    let stderr = String::from_utf8(refused.stderr)?;
    assert!(
        stderr.contains(&format!(
            "No signing key was found at {}. Start the server once, or run this command from the server's folder with the server's settings.",
            key_file.display()
        )),
        "{stderr}"
    );
    assert!(!stderr.contains('\u{2014}'), "no em dash");
    assert!(!key_file.exists(), "the command made no key file");
    let rows: i64 = sqlx::query_scalar("SELECT CAST(COUNT(*) AS BIGINT) FROM password_resets")
        .fetch_one(&state.db_pool)
        .await?;
    assert_eq!(rows, 0);

    // Its help says so, and where to run it from.
    let help = fixture.command(&["--help"]).await?;
    assert!(help.status.success());
    let help = String::from_utf8(help.stdout)?;
    assert!(help.contains("never makes one"), "{help}");
    assert!(help.contains("Start the server once"), "{help}");
    assert!(help.contains("from the folder you start the server from"), "{help}");
    Ok(())
}

#[tokio::test]
async fn password_reset_cli_unknown_email_makes_nothing_and_help_needs_no_database() -> Result<()> {
    // Outside the unit tests nothing signs with a default key.
    assert!(AuthConfig::default().access_token_secret.is_empty());
    assert!(AuthService::new(AuthConfig::default()).is_err());
    assert_eq!(AuthConfig::default().signup, SignupMode::FirstAccount);

    let fixture = Fixture::new()?;
    let help = fixture.command(&["--help"]).await?;
    assert!(help.status.success());
    assert!(help.stderr.is_empty());
    assert!(String::from_utf8(help.stdout)?.contains("--email"));
    assert!(!fixture.root().join("server.sqlite").exists());

    let missing_database = fixture
        .command(&["--email", "anyone@example.test"])
        .await?;
    assert!(!missing_database.status.success());
    assert!(missing_database.stdout.is_empty());
    assert!(!fixture.root().join("server.sqlite").exists());

    let mut settings = fixture.server_settings();
    resolve_signing_key(&mut settings)?;
    let (state, _app) = server(settings).await?;
    for args in [
        vec!["--email", "nobody@example.test"],
        vec![],
        vec!["--email"],
        vec!["--email", "a@example.test", "--email", "b@example.test"],
        vec!["--user", "nobody@example.test"],
    ] {
        let output = fixture.command(&args).await?;
        assert!(!output.status.success(), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
        assert!(!output.stderr.is_empty(), "{args:?}");
    }
    let rows: i64 = sqlx::query_scalar("SELECT CAST(COUNT(*) AS BIGINT) FROM password_resets")
        .fetch_one(&state.db_pool)
        .await?;
    assert_eq!(rows, 0);
    Ok(())
}
