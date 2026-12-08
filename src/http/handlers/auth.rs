use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::OnceLock;
use uuid::Uuid;

use crate::{
    auth::{
        first_account::any_account_exists,
        home_profiles::{
            HomeMember, HomeMemberStatus, HomeProfileRepository, HomeRole, Profile, ProfileType,
        },
        one_time_code::{OneTimeCode, constant_time_eq},
        sessions::{AuthSessionError, LoginContext, LoginTokens},
        tries::WaitFirst,
    },
    authz::Capability,
    config::SignupMode,
    db::DatabaseDriver,
    http::auth::{AccountAuthTransport, CurrentPrincipal},
    http::error::{ApiError, ApiResult},
    state::AppState,
};

#[derive(Deserialize)]
pub struct LoginRequest {
    pub email: String,
    pub password: String,
    #[serde(default)]
    pub home_id: Option<Uuid>,
    #[serde(default = "default_remember_device")]
    pub remember_device: bool,
    #[serde(default)]
    pub device_name: Option<String>,
    #[serde(default)]
    pub device_type: Option<String>,
    #[serde(default)]
    pub client_name: Option<String>,
    #[serde(default)]
    pub client_version: Option<String>,
}

#[derive(Serialize)]
pub struct TokenResponse {
    pub access_token: String,
    pub access_expires_at: DateTime<Utc>,
    pub refresh_token: String,
    pub refresh_expires_at: DateTime<Utc>,
    pub token_type: &'static str,
    pub session_id: Uuid,
    pub home_id: Uuid,
    pub profile_id: Uuid,
    pub role: HomeRole,
    pub csrf_token: String,
    pub profile: ProfileResponse,
}

impl From<&LoginTokens> for TokenResponse {
    fn from(value: &LoginTokens) -> Self {
        Self {
            access_token: value.access_token.expose_secret().to_string(),
            access_expires_at: value.access_expires_at,
            refresh_token: value.refresh_token.expose_secret().to_string(),
            refresh_expires_at: value.refresh_expires_at,
            token_type: "bearer",
            session_id: value.session_id,
            home_id: value.home_id,
            profile_id: value.profile_id,
            role: value.role,
            csrf_token: value.csrf_token.expose_secret().to_string(),
            profile: ProfileResponse {
                id: value.profile.id,
                display_name: value.profile.display_name.clone(),
                profile_type: value.profile.profile_type,
            },
        }
    }
}

#[derive(Serialize)]
pub struct ProfileResponse {
    pub id: Uuid,
    pub display_name: String,
    pub profile_type: ProfileType,
}

#[derive(Deserialize)]
pub struct SignupRequest {
    pub email: String,
    pub password: String,
    #[serde(default = "default_remember_device")]
    pub remember_device: bool,
    #[serde(default)]
    pub device_name: Option<String>,
    #[serde(default)]
    pub device_type: Option<String>,
    #[serde(default)]
    pub client_name: Option<String>,
    #[serde(default)]
    pub client_version: Option<String>,
    /// The first account's set-up code (`auth.signup = first_account`).
    #[serde(default)]
    pub setup_code: Option<String>,
    #[serde(default)]
    pub invite_code: Option<String>,
}

#[derive(Deserialize)]
pub struct RefreshRequest {
    pub refresh_token: String,
    #[serde(default)]
    pub device_name: Option<String>,
    #[serde(default)]
    pub device_type: Option<String>,
    #[serde(default)]
    pub client_name: Option<String>,
    #[serde(default)]
    pub client_version: Option<String>,
}

#[derive(Deserialize)]
pub struct LogoutRequest {
    #[serde(default)]
    pub refresh_token: Option<String>,
}

#[derive(Serialize)]
pub struct SessionResponse {
    pub user_id: Uuid,
    pub session_id: Uuid,
    pub home_id: Uuid,
    pub active_profile_id: Uuid,
    pub role: HomeRole,
    pub capability_revision: i64,
    pub capabilities: Vec<Capability>,
    pub profile: ProfileResponse,
    pub access_expires_at: DateTime<Utc>,
    pub session_expires_at: DateTime<Utc>,
    pub remember_device: bool,
    pub csrf_token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub family_access: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub family_access_onboarding: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_access: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub library_curation: Option<super::library_curation::CurationCapabilities>,
}

#[derive(Serialize)]
pub struct ProfilesResponse {
    pub profiles: Vec<ProfileSummaryResponse>,
}

#[derive(Serialize)]
pub struct ProfileSummaryResponse {
    pub id: Uuid,
    pub display_name: String,
    pub profile_type: ProfileType,
    pub has_pin: bool,
    pub role: HomeRole,
    pub avatar_color: Option<String>,
}

#[derive(Deserialize)]
pub struct SelectProfileRequest {
    #[serde(default)]
    pub pin: Option<String>,
    #[serde(default)]
    pub guardian_password: Option<String>,
}

#[derive(Deserialize)]
pub struct PasswordResetStartRequest {
    pub email: String,
}

/// The same answer for every email: no code, nothing that says whether an
/// account uses it. The code comes from the `password-reset` command.
#[derive(Serialize)]
pub struct PasswordResetStartResponse {
    pub status: &'static str,
}

#[derive(Deserialize)]
pub struct PasswordResetCompleteRequest {
    pub token: String,
    pub new_password: String,
}

pub async fn login(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mut body): Json<LoginRequest>,
) -> ApiResult<Response> {
    if body.email.trim().is_empty() || body.password.is_empty() {
        return Err(ApiError::bad_request("email and password are required"));
    }

    #[derive(sqlx::FromRow)]
    struct LoginRow {
        id: String,
        password_hash: String,
    }

    let email = body.email.trim().to_lowercase();
    // Asked before the password is looked at: during a wait even the right
    // password is refused, so the wait says nothing about a guess.
    state
        .auth_service
        .tries()
        .admit_sign_in(&email)
        .map_err(too_many_tries)?;
    let user: Option<LoginRow> =
        sqlx::query_as("SELECT id, password_hash FROM users WHERE email = $1 LIMIT 1")
            .bind(&email)
            .fetch_optional(&state.db_pool)
            .await
            .map_err(|error| database_error("load account for login", error))?;

    // An email the server does not know gets the same real check, against a
    // stand-in hash, and the same answer as a wrong password.
    let (user_id, stored_hash) = match user {
        Some(user) => (Some(user.id), Some(user.password_hash)),
        None => (None, None),
    };
    let password = std::mem::take(&mut body.password);
    tokio::task::spawn_blocking(move || match stored_hash {
        Some(stored_hash) => verify_password(&password, &stored_hash),
        None => {
            let _ = verify_password(&password, stand_in_password_hash());
            Err(ApiError::unauthorized("invalid credentials"))
        }
    })
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "password verifier task failed");
        ApiError::internal("authentication service unavailable")
    })??;
    let user_id = user_id.ok_or_else(|| ApiError::unauthorized("invalid credentials"))?;
    state.auth_service.tries().sign_in_succeeded(&email);

    let user_id = Uuid::parse_str(&user_id).map_err(|_| ApiError::internal("invalid user id"))?;
    let tokens = state
        .auth_service
        .issue_login_tokens_for_home(
            &state.db_pool,
            user_id,
            body.home_id,
            login_context(
                body.remember_device,
                body.device_name,
                body.device_type,
                body.client_name,
                body.client_version,
                &headers,
            ),
        )
        .await
        .map_err(map_session_error)?;

    Ok(no_store_json(TokenResponse::from(&tokens)))
}

pub async fn signup(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mut body): Json<SignupRequest>,
) -> ApiResult<Response> {
    if let Some(invite_code) = body.invite_code.take() {
        return signup_with_invite(&state, &headers, body, invite_code).await;
    }
    let first_account = state.settings.auth.signup == SignupMode::FirstAccount;
    // Closed before any look at the fields, so the answer says nothing about
    // which emails have accounts.
    if first_account
        && any_account_exists(&state.db_pool)
            .await
            .map_err(|error| database_error("check for an existing account", error))?
    {
        return Err(signup_closed());
    }
    if body.email.trim().is_empty() || body.password.len() < 8 {
        return Err(ApiError::bad_request(
            "email required and password must be at least 8 characters",
        ));
    }
    if first_account {
        let presented = body
            .setup_code
            .as_deref()
            .map(str::trim)
            .filter(|code| !code.is_empty());
        let Some(presented) = presented else {
            return Err(ApiError::structured(
                StatusCode::FORBIDDEN,
                "setup_code_required",
                "This server has no account yet. Type the set-up code shown on the server's computer when it started.",
                None,
            ));
        };
        // Asked only where a code would be compared; during a wait the code
        // is not looked at.
        state
            .auth_service
            .tries()
            .admit_setup_code()
            .map_err(too_many_tries)?;
        if !state.auth_service.setup_code_matches(presented) {
            return Err(ApiError::structured(
                StatusCode::FORBIDDEN,
                "setup_code_wrong",
                "That set-up code is not right.",
                None,
            ));
        }
        state.auth_service.tries().setup_code_succeeded();
    }

    let email = body.email.trim().to_lowercase();
    let user_id = Uuid::new_v4();
    let password_hash = hash_password_off_thread(std::mem::take(&mut body.password)).await?;
    let context = login_context(
        body.remember_device,
        body.device_name,
        body.device_type,
        body.client_name,
        body.client_version,
        &headers,
    );
    let mut transaction = state
        .db_pool
        .begin()
        .await
        .map_err(|error| database_error("begin account signup", error))?;
    let insert_result = if first_account {
        // "No account exists" and the insert are one step: of two sign-ups
        // that race, one makes the account and the other is refused.
        if state.db_driver == DatabaseDriver::Postgres {
            sqlx::query("LOCK TABLE users IN SHARE ROW EXCLUSIVE MODE")
                .execute(&mut *transaction)
                .await
                .map_err(|error| database_error("lock accounts for the first account", error))?;
        }
        sqlx::query(
            "INSERT INTO users (id, email, password_hash)
             SELECT $1, $2, $3
             WHERE NOT EXISTS (SELECT 1 FROM users)",
        )
        .bind(user_id.to_string())
        .bind(&email)
        .bind(password_hash)
        .execute(&mut *transaction)
        .await
    } else {
        sqlx::query("INSERT INTO users (id, email, password_hash) VALUES ($1, $2, $3)")
            .bind(user_id.to_string())
            .bind(&email)
            .bind(password_hash)
            .execute(&mut *transaction)
            .await
    };
    match insert_result {
        Err(error) if is_unique_violation(&error) && !first_account => {
            return Err(ApiError::conflict("email already registered"));
        }
        Err(error) => return Err(database_error("create signup account", error)),
        Ok(written) if written.rows_affected() != 1 => return Err(signup_closed()),
        Ok(_) => {}
    }

    let tokens = state
        .auth_service
        .issue_login_tokens_in_transaction(&mut transaction, user_id, None, context)
        .await
        .map_err(map_session_error)?;
    transaction
        .commit()
        .await
        .map_err(|error| database_error("commit account signup", error))?;
    if first_account {
        state.auth_service.clear_setup_code();
    }
    Ok(no_store_json(TokenResponse::from(&tokens)))
}

fn signup_closed() -> ApiError {
    ApiError::structured(
        StatusCode::FORBIDDEN,
        "signup_closed",
        "This server is not taking new accounts. Ask the person who runs it.",
        None,
    )
}

async fn signup_with_invite(
    state: &AppState,
    headers: &HeaderMap,
    mut body: SignupRequest,
    invite_code: String,
) -> ApiResult<Response> {
    if !state.settings.auth.family_access_enabled {
        return Err(signup_closed());
    }
    let email = super::family::normalize_invited_email(&body.email)?;
    if body.password.len() < 8 {
        return Err(ApiError::bad_request(
            "email required and password must be at least 8 characters",
        ));
    }
    let invite_home = super::family::check_signup_invite(state, &invite_code, &email).await?;
    let password_hash = hash_password_off_thread(std::mem::take(&mut body.password)).await?;
    let user_id = Uuid::new_v4();
    let context = login_context(
        body.remember_device,
        body.device_name,
        body.device_type,
        body.client_name,
        body.client_version,
        headers,
    );
    let mut transaction = state
        .db_pool
        .begin()
        .await
        .map_err(|error| database_error("begin invited account signup", error))?;
    let insert = sqlx::query("INSERT INTO users (id, email, password_hash) VALUES ($1, $2, $3)")
        .bind(user_id.to_string())
        .bind(&email)
        .bind(password_hash)
        .execute(&mut *transaction)
        .await;
    match insert {
        Err(error) if is_unique_violation(&error) => {
            return Err(ApiError::structured(
                StatusCode::CONFLICT,
                "invite_account_exists",
                "Sign in with this account to accept the invitation.",
                None,
            ));
        }
        Err(error) => return Err(database_error("create invited account", error)),
        Ok(_) => {}
    }
    let accepted = super::family::accept_signup_invite(
        state,
        &mut transaction,
        invite_home,
        &invite_code,
        &email,
        user_id,
    )
    .await?;
    let tokens = state
        .auth_service
        .issue_login_tokens_in_transaction(
            &mut transaction,
            user_id,
            Some(accepted.home_id),
            context,
        )
        .await
        .map_err(map_session_error)?;
    transaction
        .commit()
        .await
        .map_err(|error| database_error("commit invited account signup", error))?;
    state.auth_service.tries().invite_code_succeeded();
    if let Some(event_id) = accepted.event_id {
        state
            .auth_service
            .publish_authorization_revocation(event_id);
    }
    Ok(no_store_json(TokenResponse::from(&tokens)))
}

pub async fn refresh(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<RefreshRequest>,
) -> ApiResult<Response> {
    let tokens = state
        .auth_service
        .refresh_session(
            &state.db_pool,
            &body.refresh_token,
            login_context(
                true,
                body.device_name,
                body.device_type,
                body.client_name,
                body.client_version,
                &headers,
            ),
        )
        .await
        .map_err(map_session_error)?;
    Ok(no_store_json(TokenResponse::from(&tokens)))
}

pub async fn logout(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Json(body): Json<LogoutRequest>,
) -> ApiResult<Json<&'static str>> {
    require_bearer_transport(&principal)?;
    let _ = body.refresh_token;
    state
        .auth_service
        .revoke_session(&state.db_pool, principal.account_session_id, "user_logout")
        .await
        .map_err(map_session_error)?;
    Ok(Json("ok"))
}

pub async fn session(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
) -> ApiResult<Response> {
    require_bearer_transport(&principal)?;
    session_response(&state, principal).await
}

async fn session_response(state: &AppState, principal: CurrentPrincipal) -> ApiResult<Response> {
    let family_access = crate::family::enforcement_active(state).await?;
    let csrf_token = state
        .auth_service
        .csrf_token(principal.account_session_id, principal.csrf_revision)
        .map_err(map_session_error)?;
    let library_curation = super::library_curation::capabilities(state, &principal);
    Ok(no_store_json(SessionResponse {
        user_id: principal.user_id,
        session_id: principal.account_session_id,
        home_id: principal.home_id,
        active_profile_id: principal.profile_id,
        role: principal.role,
        capability_revision: principal.capability_revision,
        capabilities: principal.capabilities().collect(),
        profile: ProfileResponse {
            id: principal.profile_id,
            display_name: principal.profile_display_name,
            profile_type: principal.profile_type,
        },
        access_expires_at: principal.access_expires_at,
        session_expires_at: principal.session_expires_at,
        remember_device: principal.remember_device,
        csrf_token: csrf_token.expose_secret().to_string(),
        family_access: family_access.then_some(true),
        family_access_onboarding: family_access
            .then_some(state.settings.auth.family_access_enabled),
        remote_access: state.remote_access.enabled().then_some(true),
        library_curation,
    }))
}

pub async fn profiles(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
) -> ApiResult<Response> {
    require_bearer_transport(&principal)?;
    let repository = HomeProfileRepository::new(&state.db_pool);
    let membership = repository
        .membership(principal.home_id, principal.user_id)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "failed to load profile-list membership");
            ApiError::internal("profile service unavailable")
        })?
        .filter(|membership| membership.status == HomeMemberStatus::Active)
        .ok_or_else(|| ApiError::unauthorized("home membership is no longer active"))?;
    let profiles = repository
        .list_profiles(principal.home_id)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "failed to list account profiles");
            ApiError::internal("profile service unavailable")
        })?
        .into_iter()
        .filter(|profile| profile_selectable(profile, &membership))
        .map(|profile| ProfileSummaryResponse {
            id: profile.id,
            display_name: profile.display_name,
            profile_type: profile.profile_type,
            has_pin: profile.pin_hash.is_some(),
            role: if profile.profile_type == ProfileType::Managed {
                HomeRole::Viewer
            } else {
                membership.role
            },
            avatar_color: profile.avatar_color,
        })
        .collect();
    Ok(no_store_json(ProfilesResponse { profiles }))
}

pub async fn select_profile(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(profile_id): Path<Uuid>,
    Json(body): Json<SelectProfileRequest>,
) -> ApiResult<Response> {
    require_bearer_transport(&principal)?;
    let repository = HomeProfileRepository::new(&state.db_pool);
    let membership = repository
        .membership(principal.home_id, principal.user_id)
        .await
        .map_err(|_| ApiError::internal("profile service unavailable"))?
        .filter(|membership| membership.status == HomeMemberStatus::Active)
        .ok_or_else(|| ApiError::unauthorized("home membership is no longer active"))?;
    let profile = repository
        .profile(profile_id)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "failed to load selected profile");
            ApiError::internal("profile service unavailable")
        })?
        .filter(|profile| profile_selectable(profile, &membership))
        .ok_or_else(|| ApiError::forbidden("profile is unavailable"))?;
    let guardian_required = principal.profile_id != profile.id
        && principal.profile_type == ProfileType::Managed
        && (crate::family::enforcement_active(&state).await?
            || repository
            .profile(principal.profile_id)
            .await
            .map_err(|_| ApiError::internal("profile service unavailable"))?
            .is_some_and(|current| current.restriction_policy_id.is_some()));
    let guardian_hash = if guardian_required {
        Some(verify_account_proof(&state, principal.user_id, body.guardian_password).await?)
    } else {
        None
    };
    let verified_pin_hash =
        verify_profile_pin(&state, profile.id, body.pin, profile.pin_hash).await?;
    let selected = state
        .auth_service
        .select_active_profile(
            &state.db_pool,
            principal.user_id,
            principal.account_session_id,
            principal.home_id,
            principal.profile_id,
            profile_id,
            verified_pin_hash.as_deref(),
            guardian_hash.as_deref(),
        )
        .await
        .map_err(map_profile_selection_error)?;
    let selected = CurrentPrincipal::with_capabilities(
        &state,
        selected,
        principal.transport,
        principal.access_expires_at,
    )
    .await?
    .ok_or_else(|| ApiError::conflict("authorization changed while selecting the profile"))?;
    session_response(&state, selected).await
}

fn profile_selectable(profile: &Profile, membership: &HomeMember) -> bool {
    profile.home_id == membership.home_id
        && match profile.profile_type {
            ProfileType::Account => profile.user_id == Some(membership.user_id),
            ProfileType::Managed => membership.role == HomeRole::Owner,
        }
}

pub async fn start_password_reset(
    Json(body): Json<PasswordResetStartRequest>,
) -> ApiResult<Response> {
    if body.email.trim().is_empty() {
        return Err(ApiError::bad_request("email is required"));
    }
    Ok(no_store_json(PasswordResetStartResponse {
        status: "accepted",
    }))
}

pub async fn complete_password_reset(
    State(state): State<AppState>,
    Json(mut body): Json<PasswordResetCompleteRequest>,
) -> ApiResult<Json<&'static str>> {
    if body.new_password.len() < 8 {
        return Err(ApiError::bad_request(
            "new password must be at least 8 characters",
        ));
    }
    // Asked before the code is looked up.
    state
        .auth_service
        .tries()
        .admit_reset_code()
        .map_err(too_many_tries)?;
    #[derive(sqlx::FromRow)]
    struct ResetRow {
        user_id: String,
        token: String,
        expires_at: String,
        used: i64,
    }

    // A wrong, used or old code all get today's answer for a bad token.
    let invalid_code = || ApiError::bad_request("invalid token");
    let code = OneTimeCode::parse(&body.token).ok_or_else(invalid_code)?;
    let fingerprint = state
        .auth_service
        .password_reset_fingerprint(&code)
        .map_err(|error| {
            tracing::error!(error = %error, "password-reset fingerprint failed");
            ApiError::internal("authentication service unavailable")
        })?;
    let new_hash = hash_password_off_thread(std::mem::take(&mut body.new_password)).await?;
    let mut transaction = state
        .db_pool
        .begin()
        .await
        .map_err(|error| database_error("begin password reset", error))?;
    let reset: Option<ResetRow> = sqlx::query_as::<_, ResetRow>(
        "SELECT user_id, token, CAST(expires_at AS TEXT) as expires_at, CAST(CASE WHEN used THEN 1 ELSE 0 END AS BIGINT) as used FROM password_resets WHERE token = $1 LIMIT 1",
    )
    .bind(&fingerprint)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| database_error("load password reset", error))?;

    let reset = reset
        .filter(|reset| constant_time_eq(reset.token.as_bytes(), fingerprint.as_bytes()))
        .ok_or_else(invalid_code)?;
    if reset.used != 0 {
        return Err(invalid_code());
    }
    let expires = parse_database_timestamp(&reset.expires_at)
        .ok_or_else(|| ApiError::internal("invalid password-reset expiration"))?;
    if Utc::now() >= expires {
        return Err(invalid_code());
    }

    let claimed = sqlx::query(
        "UPDATE password_resets
         SET used = TRUE
         WHERE token = $1 AND used = FALSE",
    )
    .bind(&fingerprint)
    .execute(&mut *transaction)
    .await
    .map_err(|error| database_error("claim password reset", error))?;
    if claimed.rows_affected() != 1 {
        return Err(invalid_code());
    }
    let updated_user = sqlx::query("UPDATE users SET password_hash = $1 WHERE id = $2")
        .bind(&new_hash)
        .bind(&reset.user_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| database_error("update password", error))?;
    if updated_user.rows_affected() != 1 {
        tracing::error!(user_id = %reset.user_id, "password-reset account disappeared");
        return Err(ApiError::internal("authentication service unavailable"));
    }
    let reset_user_id = Uuid::parse_str(&reset.user_id)
        .map_err(|_| ApiError::internal("invalid password-reset user id"))?;
    let revocation_event_ids = state
        .auth_service
        .revoke_all_sessions_in_transaction(&mut transaction, reset_user_id, "password_reset")
        .await
        .map_err(map_session_error)?;
    transaction
        .commit()
        .await
        .map_err(|error| database_error("commit password reset", error))?;
    state.auth_service.tries().reset_code_succeeded();
    for event_id in revocation_event_ids {
        state
            .auth_service
            .publish_authorization_revocation(event_id);
    }

    Ok(Json("ok"))
}

/// Too many tries: 429 with the whole seconds still to wait.
pub(super) fn too_many_tries(wait: WaitFirst) -> ApiError {
    ApiError::structured(
        StatusCode::TOO_MANY_REQUESTS,
        "too_many_tries",
        "Too many tries. Wait a little and try again.",
        None,
    )
    .with_header(
        header::RETRY_AFTER,
        HeaderValue::from(wait.retry_after_seconds()),
    )
    .with_header(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store, private"),
    )
    .with_header(header::PRAGMA, HeaderValue::from_static("no-cache"))
}

/// A hash no password matches, for an email the server does not know: of 32
/// random bytes held nowhere, made once with the same hashing settings as
/// real passwords.
fn stand_in_password_hash() -> &'static str {
    static STAND_IN: OnceLock<String> = OnceLock::new();
    STAND_IN.get_or_init(|| {
        use argon2::password_hash::SaltString;
        use argon2::{Argon2, PasswordHasher};
        use rand_core::{OsRng, RngCore};

        let mut unknowable = [0u8; 32];
        OsRng.fill_bytes(&mut unknowable);
        let salt = SaltString::generate(&mut OsRng);
        Argon2::default()
            .hash_password(&unknowable, &salt)
            .map(|hash| hash.to_string())
            .unwrap_or_default()
    })
}

pub(super) async fn hash_password_off_thread(password: String) -> ApiResult<String> {
    tokio::task::spawn_blocking(move || hash_password(&password))
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "password hashing task failed");
            ApiError::internal("failed to hash password")
        })?
}

fn default_remember_device() -> bool {
    true
}

pub(super) fn no_store_json<T: Serialize>(body: T) -> Response {
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store, private"),
    );
    response
        .headers_mut()
        .insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    response
}

fn login_context(
    remember_device: bool,
    device_name: Option<String>,
    device_type: Option<String>,
    client_name: Option<String>,
    client_version: Option<String>,
    headers: &HeaderMap,
) -> LoginContext {
    LoginContext {
        device_name,
        device_type,
        client_name,
        client_version,
        user_agent: headers
            .get(header::USER_AGENT)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string),
        ip_hash: None,
        remember_device,
    }
}

pub(super) fn require_bearer_transport(principal: &CurrentPrincipal) -> ApiResult<()> {
    if principal.transport != AccountAuthTransport::Bearer {
        return Err(ApiError::forbidden(
            "this account-session operation requires bearer authentication",
        ));
    }
    Ok(())
}

fn map_session_error(error: AuthSessionError) -> ApiError {
    if matches!(error, AuthSessionError::InvalidContext(_)) {
        return ApiError::bad_request("invalid device or client metadata");
    }
    if error.is_authentication_failure() {
        return ApiError::unauthorized("invalid refresh token or account session");
    }
    if matches!(error, AuthSessionError::HomeUnavailable) {
        return ApiError::structured(
            StatusCode::FORBIDDEN,
            "membership_unavailable",
            "This account does not have active access to the selected home.",
            None,
        );
    }
    tracing::error!(error = %error, "account-session operation failed");
    ApiError::internal("authentication service unavailable")
}

fn map_profile_selection_error(error: AuthSessionError) -> ApiError {
    match error {
        AuthSessionError::ProfileUnavailable => ApiError::forbidden("profile is unavailable"),
        AuthSessionError::GuardianVerificationRequired => guardian_verification_required(),
        AuthSessionError::ProfileSwitchConflict => {
            ApiError::conflict("profile changed concurrently; retry the selection")
        }
        other => map_session_error(other),
    }
}

async fn verify_profile_pin(
    state: &AppState,
    profile_id: Uuid,
    presented_pin: Option<String>,
    stored_hash: Option<String>,
) -> ApiResult<Option<String>> {
    let Some(stored_hash) = stored_hash else {
        return Ok(None);
    };
    let pin = presented_pin.unwrap_or_default();
    let scope = format!("pin:{profile_id}");
    state
        .auth_service
        .tries()
        .admit_family_proof(&scope)
        .map_err(too_many_tries)?;
    if !(4..=12).contains(&pin.len()) || !pin.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ApiError::forbidden("profile PIN is invalid"));
    }
    let hash_for_verification = stored_hash.clone();
    let verified = tokio::task::spawn_blocking(move || {
        use argon2::{Argon2, PasswordHash, PasswordVerifier};

        let parsed_hash = PasswordHash::new(&hash_for_verification).ok()?;
        Some(
            Argon2::default()
                .verify_password(pin.as_bytes(), &parsed_hash)
                .is_ok(),
        )
    })
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "profile PIN verifier task failed");
        ApiError::internal("profile service unavailable")
    })?
    .ok_or_else(|| ApiError::internal("stored profile PIN is invalid"))?;
    if !verified {
        return Err(ApiError::forbidden("profile PIN is invalid"));
    }
    state.auth_service.tries().family_proof_succeeded(&scope);
    Ok(Some(stored_hash))
}

fn guardian_verification_required() -> ApiError {
    ApiError::structured(
        StatusCode::FORBIDDEN,
        "guardian_verification_required",
        "Enter the current account password to continue.",
        None,
    )
}

pub(crate) async fn verify_account_proof(
    state: &AppState,
    user_id: Uuid,
    password: Option<String>,
) -> ApiResult<String> {
    let password = password
        .filter(|password| !password.is_empty())
        .ok_or_else(guardian_verification_required)?;
    let scope = format!("guardian:{user_id}");
    state
        .auth_service
        .tries()
        .admit_family_proof(&scope)
        .map_err(too_many_tries)?;
    let stored_hash: String = sqlx::query_scalar("SELECT password_hash FROM users WHERE id = $1")
        .bind(user_id.to_string())
        .fetch_optional(&state.db_pool)
        .await
        .map_err(|error| database_error("load account confirmation", error))?
        .ok_or_else(|| ApiError::unauthorized("account session is no longer valid"))?;
    let stored_hash = tokio::task::spawn_blocking(move || {
        verify_password(&password, &stored_hash)?;
        Ok::<_, ApiError>(stored_hash)
    })
    .await
    .map_err(|_| ApiError::internal("account verification unavailable"))?
    .map_err(|error| match error {
        ApiError::Unauthorized(_) => ApiError::structured(
            StatusCode::FORBIDDEN,
            "guardian_verification_invalid",
            "The current account password is incorrect.",
            None,
        ),
        other => other,
    })?;
    state.auth_service.tries().family_proof_succeeded(&scope);
    Ok(stored_hash)
}

fn database_error(operation: &'static str, error: sqlx::Error) -> ApiError {
    tracing::error!(operation, error = %error, "authentication database operation failed");
    ApiError::internal("authentication service unavailable")
}

fn is_unique_violation(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(database_error) if database_error.is_unique_violation())
}

fn parse_database_timestamp(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(timestamp) = DateTime::parse_from_rfc3339(value) {
        return Some(timestamp.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
        if let Ok(timestamp) = NaiveDateTime::parse_from_str(value, format) {
            return Some(timestamp.and_utc());
        }
    }
    None
}

fn verify_password(password: &str, hashed: &str) -> ApiResult<()> {
    use argon2::{Argon2, PasswordHash, PasswordVerifier};

    let parsed_hash = PasswordHash::new(hashed)
        .map_err(|_| ApiError::internal("stored password hash is invalid"))?;

    Argon2::default()
        .verify_password(password.as_bytes(), &parsed_hash)
        .map_err(|_| ApiError::unauthorized("invalid credentials"))?;

    Ok(())
}

fn hash_password(password: &str) -> ApiResult<String> {
    use argon2::password_hash::SaltString;
    use argon2::{Argon2, PasswordHasher};
    use rand_core::OsRng;

    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map_err(|_| ApiError::internal("failed to hash password"))
        .map(|ph| ph.to_string())
}
