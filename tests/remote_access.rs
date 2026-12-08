use anyhow::{Context, Result};
use axum::{
    Router,
    body::{self, Body},
    http::{Method, Request, Response, StatusCode, header},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use chrono::Utc;
use ed25519_dalek::SigningKey;
use elixir_server::{
    artwork::ArtworkService,
    auth::AuthService,
    config::{Settings, SignupMode},
    db::Database,
    extensions::ExtensionManager,
    http::router,
    library::LinkerService,
    metadata::MetadataService,
    remote_access::{
        identity::{
            InstallationPublic, SignedLookupGrant, SignedProbeResponse, verify_device_signature,
        },
        wire::{create_exchange, exchange_key, pairing_transcript},
    },
    secrets::SecretsManager,
    state::AppState,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;
use uuid::Uuid;

const PASSWORD: &str = "fixture-remote-access-password";
const ADVERTISED: &str = "https://media.example.com";
const SERVICE: &str = "https://relay.example.test/";
const ENROLL: &str = "/api/v1/remote-access/enroll";
const STATUS: &str = "/api/v1/remote-access/status";
const PAIR: &str = "/api/v1/remote-access/pair";

async fn fixture(enabled: bool) -> Result<(TempDir, AppState, Router)> {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path();
    let mut settings = Settings::default();
    settings.database.url = "sqlite::memory:".into();
    settings.database.max_connections = 1;
    settings.library.local_root = root.join("media").display().to_string();
    settings.library.artwork_cache_dir = root.join("artwork").display().to_string();
    settings.extensions.storage_root = root.join("extensions").display().to_string();
    settings.auth.signup = SignupMode::Open;
    settings.auth.family_access_enabled = enabled;
    settings.auth.access_token_secret =
        format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    settings.secrets.master_key = Some(STANDARD.encode([37_u8; 32]));
    settings.remote_access.enabled = enabled;
    settings.remote_access.service_url = Some(SERVICE.into());
    settings.playback.remote_reverse_proxy_endpoint = Some(ADVERTISED.into());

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
    let app = router(state.clone());
    Ok((temporary, state, app))
}

async fn request(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    payload: Option<Value>,
) -> Result<Response<Body>> {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let body = if let Some(value) = payload {
        request = request.header(header::CONTENT_TYPE, "application/json");
        Body::from(serde_json::to_vec(&value)?)
    } else {
        Body::empty()
    };
    Ok(app.clone().oneshot(request.body(body)?).await?)
}

async fn json_body(response: Response<Body>) -> Result<Value> {
    let bytes = body::to_bytes(response.into_body(), 64 * 1024).await?;
    Ok(serde_json::from_slice(&bytes)?)
}

async fn account(app: &Router) -> Result<String> {
    let signed_up = request(
        app,
        Method::POST,
        "/api/v1/auth/signup",
        None,
        Some(json!({
            "email": format!("owner-{}@example.test", Uuid::new_v4()),
            "password": PASSWORD,
        })),
    )
    .await?;
    assert!(signed_up.status().is_success());
    Ok(json_body(signed_up).await?["access_token"]
        .as_str()
        .context("test account token")?
        .to_owned())
}

fn probe_path(endpoint: &str, nonce: &str) -> Result<String> {
    let query = serde_urlencoded::to_string([("endpoint", endpoint), ("nonce", nonce)])?;
    Ok(format!("/api/v1/remote-access/probe?{query}"))
}

#[tokio::test]
async fn disabled_remote_access_preserves_legacy_auth_and_does_not_generate_an_identity()
-> Result<()> {
    let (temporary, _, app) = fixture(false).await?;
    let owner = account(&app).await?;
    let session = request(
        &app,
        Method::GET,
        "/api/v1/auth/session",
        Some(&owner),
        None,
    )
    .await?;
    assert_eq!(session.status(), StatusCode::OK);
    let session = json_body(session).await?;
    assert!(session.get("remote_access").is_none());
    assert!(session["home_id"].is_string());

    let health = request(&app, Method::GET, "/health", None, None).await?;
    assert_eq!(health.status(), StatusCode::OK);
    let health = json_body(health).await?;
    assert_eq!(health["database"]["status"], "ok");
    assert!(health.get("remote_access").is_none());
    assert!(health.get("identity").is_none());
    for path in [
        STATUS,
        "/api/v1/servers/register/schema",
        "/api/v1/me/servers",
    ] {
        assert_eq!(
            request(&app, Method::GET, path, None, None).await?.status(),
            StatusCode::UNAUTHORIZED
        );
    }
    assert_eq!(
        request(&app, Method::GET, STATUS, Some(&owner), None)
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    let probe = probe_path(ADVERTISED, &Uuid::new_v4().to_string())?;
    assert_eq!(
        request(&app, Method::GET, &probe, None, None)
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    assert!(
        !temporary
            .path()
            .join("extensions/remote-access/remote-access-identity.key")
            .exists()
    );
    Ok(())
}

#[tokio::test]
async fn enabled_remote_access_uses_owner_proof_and_an_enrolled_home_for_pairing_and_probes()
-> Result<()> {
    let (_temporary, state, app) = fixture(true).await?;
    let owner = account(&app).await?;
    let session = request(
        &app,
        Method::GET,
        "/api/v1/auth/session",
        Some(&owner),
        None,
    )
    .await?;
    assert_eq!(session.status(), StatusCode::OK);
    let session = json_body(session).await?;
    assert_eq!(session["remote_access"], true);
    let home = session["home_id"].as_str().context("fixture home")?;
    let user = session["user_id"].as_str().context("fixture user")?;

    let status = request(&app, Method::GET, STATUS, Some(&owner), None).await?;
    assert_eq!(status.status(), StatusCode::OK);
    assert_eq!(status.headers()[header::CACHE_CONTROL], "private, no-store");
    let status = json_body(status).await?;
    assert_eq!(status["enrolled"], false);
    assert_eq!(status["can_manage_relay"], true);
    assert!(status["identity"].is_null());
    assert_eq!(status.get("service_origin"), Some(&Value::Null));

    let wrong_password = request(
        &app,
        Method::POST,
        ENROLL,
        Some(&owner),
        Some(json!({"password": "wrong password"})),
    )
    .await?;
    assert_eq!(wrong_password.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        json_body(wrong_password).await?["code"],
        "guardian_verification_invalid"
    );
    // A correct proof reaches configuration validation without contacting a relay.
    let correct_password = request(
        &app,
        Method::POST,
        ENROLL,
        Some(&owner),
        Some(json!({"password": PASSWORD})),
    )
    .await?;
    assert_eq!(correct_password.status(), StatusCode::CONFLICT);

    let nonce = Uuid::new_v4().to_string();
    let probe = probe_path(ADVERTISED, &nonce)?;
    assert_eq!(
        request(&app, Method::GET, &probe, None, None)
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    let device = SigningKey::from_bytes(&[13; 32]);
    let device_key = URL_SAFE_NO_PAD.encode(device.verifying_key().to_bytes());
    let (device_exchange, exchange_public) = create_exchange()?;
    let pairing = json!({
        "label": "Test desktop",
        "device_public_key": device_key,
        "device_exchange_key": exchange_public,
    });
    assert_eq!(
        request(&app, Method::POST, PAIR, None, Some(pairing.clone()))
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        request(
            &app,
            Method::POST,
            PAIR,
            Some(&owner),
            Some(pairing.clone())
        )
        .await?
        .status(),
        StatusCode::FORBIDDEN
    );

    // Simulate only the locally persisted result of provisioning. No connector
    // runs and none of this fixture's requests leave the in-process router.
    sqlx::query(
        "INSERT INTO remote_access_enrollment(singleton, home_id, service_origin) VALUES (1,$1,$2)",
    )
    .bind(home)
    .bind(SERVICE)
    .execute(&state.db_pool)
    .await?;
    let paired = request(&app, Method::POST, PAIR, Some(&owner), Some(pairing)).await?;
    assert_eq!(paired.status(), StatusCode::OK);
    assert_eq!(paired.headers()[header::CACHE_CONTROL], "private, no-store");
    let paired = json_body(paired).await?;
    let identity: InstallationPublic = serde_json::from_value(paired["identity"].clone())?;
    let grant: SignedLookupGrant = serde_json::from_value(paired["grant"].clone())?;
    identity.verify_lookup_grant(&grant, Utc::now().timestamp())?;
    assert_eq!(grant.payload.device_public_key, device_key);
    assert_eq!(paired["service_origin"], SERVICE);
    let installation = Uuid::parse_str(&identity.installation_id)?;
    let host_exchange = paired["home_exchange_key"]
        .as_str()
        .context("home exchange key")?;
    let signature = paired["exchange_signature"]
        .as_str()
        .context("pairing transcript signature")?;
    let transcript = pairing_transcript(
        installation,
        grant.payload.grant_id,
        &exchange_public,
        host_exchange,
    );
    verify_device_signature(&identity.public_key, &transcript, signature)?;
    let key = exchange_key(
        device_exchange,
        host_exchange,
        installation,
        grant.payload.grant_id,
    )?;
    let (stored_home, stored_user, stored_exchange): (String, String, String) = sqlx::query_as(
        "SELECT home_id, user_id, exchange_key FROM remote_access_devices WHERE grant_id=$1",
    )
    .bind(grant.payload.grant_id.to_string())
    .fetch_one(&state.db_pool)
    .await?;
    assert_eq!((stored_home.as_str(), stored_user.as_str()), (home, user));
    assert_ne!(stored_exchange, URL_SAFE_NO_PAD.encode(key.as_ref()));

    let challenge = request(&app, Method::GET, &probe, None, None).await?;
    assert_eq!(challenge.status(), StatusCode::OK);
    assert_eq!(
        challenge.headers()[header::CACHE_CONTROL],
        "private, no-store"
    );
    let proof: SignedProbeResponse = serde_json::from_value(json_body(challenge).await?)?;
    identity.verify_probe_response(&proof, ADVERTISED, &nonce, Utc::now().timestamp())?;
    let unadvertised = probe_path("https://another.example.com", &nonce)?;
    assert_eq!(
        request(&app, Method::GET, &unadvertised, None, None)
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    let local = probe_path("http://127.0.0.1:44301", &nonce)?;
    assert_eq!(
        request(&app, Method::GET, &local, None, None)
            .await?
            .status(),
        StatusCode::BAD_REQUEST
    );

    let create_child = request(
        &app,
        Method::POST,
        "/api/v1/profiles",
        Some(&owner),
        Some(json!({
            "display_name": "Child fixture", "owner_password": PASSWORD,
        })),
    )
    .await?;
    assert_eq!(create_child.status(), StatusCode::OK);
    let child_profile = json_body(create_child).await?;
    let child_id = child_profile["id"].as_str().context("managed profile id")?;
    let select = format!("/api/v1/profiles/{child_id}/select");
    let selected = request(&app, Method::POST, &select, Some(&owner), Some(json!({}))).await?;
    assert_eq!(selected.status(), StatusCode::OK);
    assert_eq!(json_body(selected).await?["active_profile_id"], child_id);

    // Pairing can trust these values before its POST. As a managed profile,
    // this request cannot enter the outbound owner billing status path.
    let status = request(&app, Method::GET, STATUS, Some(&owner), None).await?;
    assert_eq!(status.status(), StatusCode::OK);
    let status = json_body(status).await?;
    assert_eq!(status["enrolled"], true);
    assert_eq!(status["can_manage_relay"], false);
    assert_eq!(status["service_origin"], SERVICE);
    assert_eq!(status["identity"], serde_json::to_value(&identity)?);
    assert!(status["billing"].is_null());

    let denied = request(
        &app,
        Method::POST,
        ENROLL,
        Some(&owner),
        Some(json!({"password": PASSWORD})),
    )
    .await?;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    Ok(())
}
