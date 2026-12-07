use anyhow::{Context, Result};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode},
};
use serde_json::{Value, json};
use tempfile::tempdir;
use tower::ServiceExt;

use crate::{
    auth::one_time_code::OneTimeCode,
    http::tests::{auth_door_app, auth_door_settings},
};

async fn request(
    router: &Router,
    method: Method,
    path: &str,
    token: Option<&str>,
    payload: Option<Value>,
) -> Result<(StatusCode, Value)> {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let body = if let Some(payload) = payload {
        request = request.header("content-type", "application/json");
        Body::from(payload.to_string())
    } else {
        Body::empty()
    };
    let response = router.clone().oneshot(request.body(body)?).await?;
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await?;
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)?
    };
    Ok((status, json))
}

#[tokio::test]
async fn family_invite_router_admits_and_revokes_a_scoped_account_under_closed_signup() -> Result<()>
{
    exercise_invite_lifecycle(None).await
}

#[tokio::test]
#[ignore = "requires a dedicated disposable PostgreSQL database in FAMILY_ACCOUNTS_PG_TEST_URL"]
async fn family_invite_router_admits_and_revokes_a_scoped_account_on_postgres() -> Result<()> {
    let url = std::env::var("FAMILY_ACCOUNTS_PG_TEST_URL")
        .context("dedicated PostgreSQL invitation fixture URL is required")?;
    anyhow::ensure!(
        crate::db::DatabaseDriver::from_url(&url)? == crate::db::DatabaseDriver::Postgres,
        "invite lifecycle fixture requires PostgreSQL",
    );
    exercise_invite_lifecycle(Some(url)).await
}

async fn exercise_invite_lifecycle(database_url: Option<String>) -> Result<()> {
    let files = tempdir()?;
    let mut settings = auth_door_settings();
    if let Some(database_url) = database_url {
        settings.database.url = database_url;
        settings.database.max_connections = 4;
    }
    settings.auth.family_access_enabled = true;
    settings.library.artwork_cache_dir = files.path().join("art").display().to_string();
    settings.library.local_root = files.path().join("library").display().to_string();
    settings.extensions.storage_root = files.path().join("extensions").display().to_string();
    let (state, router) = auth_door_app(settings).await?;

    let owner_setup = OneTimeCode::generate();
    state.auth_service.install_setup_code(&owner_setup);
    let owner_password = "family-fixture-owner-password";
    let guest_password = "family-fixture-guest-password";
    let guest_email = "shared-family-viewer@example.test";
    let signup = "/api/v1/auth/signup";
    let invites = "/api/v1/sharing/invites";
    let overview = "/api/v1/sharing/overview";

    let (status, owner) = request(
        &router,
        Method::POST,
        signup,
        None,
        Some(json!({
            "email": "family-owner@example.test",
            "password": owner_password,
            "setup_code": owner_setup.display(),
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    let owner_token = owner["access_token"]
        .as_str()
        .context("owner login token")?;

    let (status, closed) = request(
        &router,
        Method::POST,
        signup,
        None,
        Some(json!({ "email": guest_email, "password": guest_password })),
    )
    .await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(closed["code"], "signup_closed");

    let issue = json!({
        "email": guest_email,
        "library_ids": ["movies"],
        "owner_password": owner_password,
    });
    let (status, cancelled) = request(
        &router,
        Method::POST,
        invites,
        Some(owner_token),
        Some(issue.clone()),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    let cancelled_id = cancelled["id"].as_str().context("cancelled invite ID")?;
    let cancelled_code = cancelled["invite_code"]
        .as_str()
        .context("cancelled invite code")?;
    let (status, _) = request(
        &router,
        Method::DELETE,
        &format!("{invites}/{cancelled_id}"),
        Some(owner_token),
        Some(json!({"owner_password": owner_password})),
    )
    .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, revoked) = request(
        &router,
        Method::POST,
        signup,
        None,
        Some(json!({
            "email": guest_email,
            "password": guest_password,
            "invite_code": cancelled_code,
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(revoked["code"], "invite_revoked");

    let (status, issued) = request(
        &router,
        Method::POST,
        invites,
        Some(owner_token),
        Some(issue),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    let invite_code = issued["invite_code"]
        .as_str()
        .context("valid invite code")?;
    let join = json!({
        "email": guest_email,
        "password": guest_password,
        "invite_code": invite_code,
    });
    let (first, second) = tokio::join!(
        request(&router, Method::POST, signup, None, Some(join.clone())),
        request(&router, Method::POST, signup, None, Some(join)),
    );
    let first = first?;
    let second = second?;
    let refused = |status| matches!(status, StatusCode::CONFLICT | StatusCode::FORBIDDEN);
    let (guest, repeated_signup) = match (first.0, second.0) {
        (StatusCode::OK, rejected) if refused(rejected) => (first.1, second.1),
        (rejected, StatusCode::OK) if refused(rejected) => (second.1, first.1),
        (first, second) => {
            anyhow::bail!("exactly one concurrent signup must succeed, got {first} and {second}")
        }
    };
    assert!(matches!(
        repeated_signup["code"].as_str(),
        Some("invite_account_exists" | "invite_used")
    ));
    assert_eq!(guest["home_id"], owner["home_id"]);
    assert_eq!(guest["role"], "viewer");
    let guest_token = guest["access_token"]
        .as_str()
        .context("guest login token")?;

    let (status, libraries) = request(
        &router,
        Method::GET,
        "/api/v1/libraries",
        Some(guest_token),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(libraries.as_array().context("shared libraries")?.len(), 1);
    assert_eq!(libraries[0]["id"], "movies");
    let (status, session) = request(
        &router,
        Method::GET,
        "/api/v1/auth/session",
        Some(guest_token),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session["active_profile_id"], guest["profile_id"]);
    let capabilities = session["capabilities"]
        .as_array()
        .context("guest capabilities")?;
    assert!(capabilities.contains(&json!("media_play")));
    assert!(!capabilities.contains(&json!("live_play")));
    assert!(!capabilities.contains(&json!("sharing_manage")));

    let (status, repeated) = request(
        &router,
        Method::POST,
        &format!("{invites}/accept"),
        Some(guest_token),
        Some(json!({"invite_code": invite_code})),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(repeated["already_accepted"], true);
    assert_eq!(repeated["profile_id"], guest["profile_id"]);

    let (status, owner_view) =
        request(&router, Method::GET, overview, Some(owner_token), None).await?;
    assert_eq!(status, StatusCode::OK);
    let pending = owner_view["invites"].as_array().context("invite listing")?;
    assert!(
        pending
            .iter()
            .all(|row| row.get("invite_code").is_none() && row.get("token_hash").is_none())
    );
    let member = &owner_view["members"][0];
    assert_eq!(member["library_ids"], json!(["movies"]));
    let member_id = member["id"].as_str().context("guest membership ID")?;
    let (status, _) = request(
        &router,
        Method::DELETE,
        &format!("/api/v1/sharing/members/{member_id}"),
        Some(owner_token),
        Some(json!({
            "expected_revision": member["revision"],
            "owner_password": owner_password,
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, _) = request(
        &router,
        Method::GET,
        "/api/v1/auth/session",
        Some(guest_token),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, denied) = request(
        &router,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "email": guest_email, "password": guest_password })),
    )
    .await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(denied["code"], "membership_unavailable");
    let (status, _) = request(
        &router,
        Method::GET,
        "/api/v1/auth/session",
        Some(owner_token),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    let homes: i64 = sqlx::query_scalar("SELECT CAST(COUNT(*) AS BIGINT) FROM homes")
        .fetch_one(&state.db_pool)
        .await?;
    assert_eq!(homes, 1);
    Ok(())
}
