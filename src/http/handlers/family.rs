use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use chrono::{TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Any, Transaction};
use uuid::Uuid;

use crate::{
    auth::{
        home_profiles::ProfileType,
        revocation::{
            AuthorizationRevocationEventType, AuthorizationSubjectType, NewAuthorizationRevocation,
            append_authorization_revocation_in_transaction,
        },
        sessions::{parse_timestamp, revoke_session_rows_in_transaction},
    },
    authz::{Capability, bump_profile_authorization_revision_in_transaction},
    family::{
        RestrictionInput, enforcement_active, mark_enforcement_active, sync_catalog_sections,
    },
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
        owner::require_server_owner,
    },
    state::AppState,
};

use super::auth::{
    hash_password_off_thread, no_store_json, require_bearer_transport, too_many_tries,
    verify_account_proof,
};

#[cfg(test)]
#[path = "family_tests.rs"]
mod tests;

const INVITE_LIFETIME_DAYS: i64 = 7;
const MAX_SHARED_LIBRARIES: usize = 128;

#[derive(Deserialize)]
pub struct CreateProfile {
    pub display_name: String,
    pub avatar_color: Option<String>,
    pub pin: Option<String>,
    #[serde(default)]
    pub library_ids: Vec<String>,
    pub restriction: Option<RestrictionInput>,
    pub owner_password: Option<String>,
}

#[derive(Deserialize)]
pub struct UpdateProfile {
    pub expected_revision: i64,
    pub display_name: Option<String>,
    pub avatar_color: Option<String>,
    #[serde(default)]
    pub clear_avatar: bool,
    pub pin: Option<String>,
    #[serde(default)]
    pub clear_pin: bool,
    pub library_ids: Option<Vec<String>>,
    pub restriction: Option<RestrictionInput>,
    pub owner_password: Option<String>,
}

#[derive(Deserialize)]
pub struct UpdateMember {
    pub expected_revision: i64,
    pub library_ids: Option<Vec<String>>,
    pub restriction: Option<RestrictionInput>,
    pub owner_password: Option<String>,
}

#[derive(Deserialize)]
pub struct EndAccess {
    pub expected_revision: i64,
    pub owner_password: Option<String>,
}

#[derive(Deserialize)]
pub struct CreateInvite {
    pub email: String,
    #[serde(default)]
    pub library_ids: Vec<String>,
    pub replace_invite_id: Option<Uuid>,
    pub owner_password: Option<String>,
}

#[derive(Deserialize)]
pub struct RevokeInvite {
    pub owner_password: Option<String>,
}

#[derive(Deserialize)]
pub struct AcceptInvite {
    pub invite_code: String,
}

#[derive(sqlx::FromRow)]
struct StoredProfile {
    id: String,
    display_name: String,
    avatar_color: Option<String>,
    has_pin: i64,
    revision: i64,
    restriction_policy_id: Option<String>,
}

#[derive(sqlx::FromRow)]
struct StoredInvite {
    id: String,
    home_id: String,
    invited_email: String,
    status: String,
    expires_at: String,
    accepted_by_user_id: Option<String>,
}

#[derive(Serialize)]
pub(super) struct InviteAcceptance {
    pub(super) home_id: Uuid,
    pub(super) profile_id: Uuid,
    pub(super) already_accepted: bool,
    #[serde(skip)]
    pub(super) event_id: Option<Uuid>,
}

type Tx<'a> = Transaction<'a, Any>;

fn unavailable(_: impl std::fmt::Display) -> ApiError {
    ApiError::internal("family access service unavailable")
}

async fn require_owner(
    state: &AppState,
    principal: &CurrentPrincipal,
    capability: Capability,
) -> ApiResult<()> {
    if !enforcement_active(state).await? {
        return Err(ApiError::not_found("family access is unavailable"));
    }
    require_server_owner(state, principal).await?;
    principal.require(capability)?;
    Ok(())
}

async fn lock_trusted_home(tx: &mut Tx<'_>, home_id: Uuid) -> ApiResult<()> {
    let home = sqlx::query_scalar::<_, String>(
        "UPDATE homes SET updated_at = updated_at
         WHERE id = $1
           AND EXISTS (
             SELECT 1 FROM marketplace_preferences
             WHERE singleton = 1 AND (
               home_id = $1 OR (home_id IS NULL AND (SELECT COUNT(*) FROM homes) = 1)
             )
           )
         RETURNING id",
    )
    .bind(home_id.to_string())
    .fetch_optional(&mut **tx)
    .await
    .map_err(unavailable)?;
    if home.is_none() {
        return Err(ApiError::forbidden("this home's access is unavailable"));
    }
    Ok(())
}

pub(super) async fn owner_write<'a>(
    state: &'a AppState,
    principal: &CurrentPrincipal,
    capability: Capability,
    owner_password: Option<String>,
    headers: &HeaderMap,
) -> ApiResult<Tx<'a>> {
    require_owner(state, principal, capability).await?;
    super::marketplace::validate_mutation_transport(
        &state.auth_service,
        principal.transport,
        principal.account_session_id,
        principal.csrf_revision,
        headers,
    )?;
    let verified_hash = verify_account_proof(state, principal.user_id, owner_password).await?;
    let mut tx = state.db_pool.begin().await.map_err(unavailable)?;
    lock_trusted_home(&mut tx, principal.home_id).await?;
    let expires_at = sqlx::query_scalar::<_, String>(
        "UPDATE account_sessions SET recent_auth_at = CURRENT_TIMESTAMP
         WHERE id = $1 AND user_id = $2 AND home_id = $3 AND active_profile_id = $4
           AND csrf_revision = $5 AND revoked_at IS NULL
           AND EXISTS (
             SELECT 1 FROM users
             JOIN homes ON homes.owner_user_id = users.id
             JOIN home_members ON home_members.home_id = homes.id AND home_members.user_id = users.id
             JOIN profiles ON profiles.home_id = homes.id AND profiles.user_id = users.id
             WHERE users.id = $2 AND users.password_hash = $6 AND homes.id = $3
               AND home_members.role = 'owner' AND home_members.status = 'active'
               AND profiles.id = $4 AND profiles.profile_type = 'account'
               AND profiles.archived_at IS NULL
           )
         RETURNING CAST(expires_at AS TEXT)",
    )
    .bind(principal.account_session_id.to_string())
    .bind(principal.user_id.to_string())
    .bind(principal.home_id.to_string())
    .bind(principal.profile_id.to_string())
    .bind(principal.csrf_revision)
    .bind(verified_hash)
    .fetch_optional(&mut *tx)
    .await
    .map_err(unavailable)?;
    if !expires_at
        .as_deref()
        .and_then(|value| parse_timestamp(value).ok())
        .is_some_and(|expires| expires > Utc::now())
    {
        return Err(ApiError::unauthorized("account session is no longer valid"));
    }
    mark_enforcement_active(&mut tx)
        .await
        .map_err(unavailable)?;
    Ok(tx)
}

fn ensure_onboarding(state: &AppState) -> ApiResult<()> {
    if state.settings.auth.family_access_enabled {
        Ok(())
    } else {
        Err(ApiError::forbidden("family onboarding is disabled"))
    }
}

fn valid_display_name(value: &str) -> ApiResult<&str> {
    let value = value.trim();
    if value.is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
        return Err(ApiError::bad_request(
            "enter a profile name up to 128 bytes",
        ));
    }
    Ok(value)
}

fn valid_avatar(value: Option<&str>) -> ApiResult<()> {
    if value.is_some_and(|value| {
        value.len() != 7
            || !value.starts_with('#')
            || !value.as_bytes()[1..].iter().all(u8::is_ascii_hexdigit)
    }) {
        return Err(ApiError::bad_request(
            "choose a six-digit hexadecimal avatar color",
        ));
    }
    Ok(())
}

async fn hash_pin(value: Option<String>) -> ApiResult<Option<String>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if !(4..=12).contains(&value.len()) || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ApiError::bad_request("PINs must contain 4 to 12 digits"));
    }
    hash_password_off_thread(value).await.map(Some)
}

fn duplicate_name(error: sqlx::Error) -> ApiError {
    if error
        .as_database_error()
        .is_some_and(|error| error.is_unique_violation())
    {
        return ApiError::structured(
            StatusCode::CONFLICT,
            "profile_name_conflict",
            "A profile with that name already exists.",
            None,
        );
    }
    unavailable(error)
}

fn default_kids_policy() -> RestrictionInput {
    RestrictionInput {
        preset: "kids".to_string(),
        max_rating: Some("younger_kid".to_string()),
        blocked_labels: Vec::new(),
        allowed_labels: Vec::new(),
        allow_unrated: false,
    }
}

async fn store_restriction(
    tx: &mut Tx<'_>,
    home_id: Uuid,
    restriction: RestrictionInput,
) -> ApiResult<String> {
    let restriction = restriction.normalize()?;
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO restriction_policies
            (id, home_id, name, preset, max_rating, blocked_labels_json, allowed_labels_json, allow_unrated)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(&id)
    .bind(home_id.to_string())
    .bind(format!("Profile access {id}"))
    .bind(restriction.preset)
    .bind(restriction.max_rating)
    .bind(serde_json::to_string(&restriction.blocked_labels).map_err(unavailable)?)
    .bind(serde_json::to_string(&restriction.allowed_labels).map_err(unavailable)?)
    .bind(restriction.allow_unrated)
    .execute(&mut **tx)
    .await
    .map_err(unavailable)?;
    Ok(id)
}

async fn clear_unused_policy(
    tx: &mut Tx<'_>,
    home_id: Uuid,
    old_id: Option<&str>,
) -> ApiResult<()> {
    if let Some(old_id) = old_id {
        sqlx::query(
            "DELETE FROM restriction_policies WHERE id = $1 AND home_id = $2
             AND NOT EXISTS (SELECT 1 FROM profiles WHERE restriction_policy_id = $1)",
        )
        .bind(old_id)
        .bind(home_id.to_string())
        .execute(&mut **tx)
        .await
        .map_err(unavailable)?;
    }
    Ok(())
}

fn valid_library_ids(library_ids: &[String]) -> ApiResult<()> {
    if library_ids.len() > MAX_SHARED_LIBRARIES
        || library_ids.iter().any(|id| id.is_empty() || id.len() > 80)
    {
        return Err(ApiError::bad_request("invalid shared library selection"));
    }
    Ok(())
}

async fn library_sections(
    tx: &mut Tx<'_>,
    home_id: Uuid,
    library_ids: &[String],
) -> ApiResult<Vec<String>> {
    valid_library_ids(library_ids)?;
    sync_catalog_sections(tx, home_id)
        .await
        .map_err(unavailable)?;
    let home = home_id.to_string();
    let mut sections = Vec::with_capacity(library_ids.len());
    for library_id in library_ids {
        let section = sqlx::query_scalar::<_, String>(
            "SELECT s.id FROM library_sections s JOIN library_catalog l ON l.id = s.key
             WHERE s.home_id = $1 AND s.key = $2",
        )
        .bind(&home)
        .bind(library_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(unavailable)?
        .ok_or_else(library_unavailable)?;
        if !sections.contains(&section) {
            sections.push(section);
        }
    }
    Ok(sections)
}

fn library_unavailable() -> ApiError {
    ApiError::structured(
        StatusCode::CONFLICT,
        "shared_library_unavailable",
        "A selected library is no longer available.",
        None,
    )
}

async fn set_grants(tx: &mut Tx<'_>, profile_id: &str, sections: &[String]) -> ApiResult<()> {
    sqlx::query("DELETE FROM library_grants WHERE profile_id = $1")
        .bind(profile_id)
        .execute(&mut **tx)
        .await
        .map_err(unavailable)?;
    for section in sections {
        sqlx::query(
            "INSERT INTO library_grants
                (id, profile_id, library_section_id, can_view, can_play, can_download)
             VALUES ($1, $2, $3, TRUE, TRUE, FALSE)",
        )
        .bind(Uuid::new_v4().to_string())
        .bind(profile_id)
        .bind(section)
        .execute(&mut **tx)
        .await
        .map_err(unavailable)?;
    }
    Ok(())
}

async fn record_profile_change(
    tx: &mut Tx<'_>,
    home_id: Uuid,
    actor_id: Uuid,
    profile_id: Uuid,
    disabled: bool,
    reason: &'static str,
) -> ApiResult<(i64, Uuid)> {
    let revision = bump_profile_authorization_revision_in_transaction(tx, profile_id)
        .await
        .map_err(unavailable)?;
    let event = append_authorization_revocation_in_transaction(
        tx,
        &NewAuthorizationRevocation {
            home_id,
            event_type: if disabled {
                AuthorizationRevocationEventType::ProfileDisabled
            } else {
                AuthorizationRevocationEventType::AuthorizationContextChanged
            },
            subject_type: AuthorizationSubjectType::Profile,
            subject_id: profile_id.to_string(),
            actor_user_id: Some(actor_id),
            account_session_id: None,
            profile_id: Some(profile_id),
            provider_id: None,
            grant_id: None,
            reason_code: reason.to_string(),
            payload: json!({"authorization_revision": revision}),
        },
    )
    .await
    .map_err(unavailable)?;
    Ok((revision, event.id))
}

async fn finish(
    state: &AppState,
    tx: Tx<'_>,
    event_ids: impl IntoIterator<Item = Uuid>,
) -> ApiResult<()> {
    tx.commit().await.map_err(unavailable)?;
    for event_id in event_ids {
        state
            .auth_service
            .publish_authorization_revocation(event_id);
    }
    Ok(())
}

fn check_revision(expected: i64, actual: i64) -> ApiResult<()> {
    if expected != actual {
        return Err(ApiError::conflict_code(
            "family_revision_changed",
            "Access settings changed. Reload the saved settings before editing.",
            json!({"revision": actual}),
        ));
    }
    Ok(())
}

async fn stored_profile(
    tx: &mut Tx<'_>,
    home_id: Uuid,
    profile_id: Uuid,
    profile_type: &str,
) -> ApiResult<StoredProfile> {
    sqlx::query(
        "UPDATE profile_authorization_revisions SET updated_at = updated_at
         WHERE home_id = $1 AND profile_id = $2",
    )
    .bind(home_id.to_string())
    .bind(profile_id.to_string())
    .execute(&mut **tx)
    .await
    .map_err(unavailable)?;
    sqlx::query_as(
        "SELECT p.id, p.display_name, p.avatar_color, p.restriction_policy_id,
                CAST(CASE WHEN p.pin_hash IS NULL THEN 0 ELSE 1 END AS BIGINT) AS has_pin,
                revisions.revision
         FROM profiles p JOIN profile_authorization_revisions revisions
           ON revisions.profile_id = p.id AND revisions.home_id = p.home_id
         WHERE p.home_id = $1 AND p.id = $2 AND p.profile_type = $3 AND p.archived_at IS NULL",
    )
    .bind(home_id.to_string())
    .bind(profile_id.to_string())
    .bind(profile_type)
    .fetch_optional(&mut **tx)
    .await
    .map_err(unavailable)?
    .ok_or_else(|| ApiError::not_found("profile is unavailable"))
}

async fn profile_response(
    tx: &mut Tx<'_>,
    home_id: Uuid,
    profile: StoredProfile,
) -> ApiResult<Value> {
    let (library_ids, restriction) = profile_access(
        tx,
        home_id,
        &profile.id,
        profile.restriction_policy_id.as_deref(),
    )
    .await?;
    Ok(json!({
        "id": profile.id, "display_name": profile.display_name, "avatar_color": profile.avatar_color,
        "has_pin": profile.has_pin != 0, "revision": profile.revision,
        "library_ids": library_ids, "restriction": restriction
    }))
}

async fn profile_access(
    tx: &mut Tx<'_>,
    home_id: Uuid,
    profile_id: &str,
    restriction_policy_id: Option<&str>,
) -> ApiResult<(Vec<String>, Option<Value>)> {
    let library_ids = sqlx::query_scalar(
        "SELECT s.key FROM library_grants g JOIN library_sections s ON s.id = g.library_section_id
         JOIN library_catalog l ON l.id = s.key
         WHERE g.profile_id = $1 AND s.home_id = $2 AND g.can_view ORDER BY LOWER(l.name), s.key",
    )
    .bind(profile_id)
    .bind(home_id.to_string())
    .fetch_all(&mut **tx)
    .await
    .map_err(unavailable)?;
    let restriction = if let Some(policy_id) = restriction_policy_id {
        let policy: Option<(String, Option<String>, Option<String>, Option<String>, i64)> =
            sqlx::query_as(
                "SELECT preset, max_rating, blocked_labels_json, allowed_labels_json,
                        CAST(CASE WHEN allow_unrated THEN 1 ELSE 0 END AS BIGINT)
                 FROM restriction_policies WHERE id = $1 AND home_id = $2",
            )
            .bind(policy_id)
            .bind(home_id.to_string())
            .fetch_optional(&mut **tx)
            .await
            .map_err(unavailable)?;
        let (preset, max_rating, blocked_labels, allowed_labels, allow_unrated) =
            policy.ok_or_else(|| ApiError::internal("profile restriction is unavailable"))?;
        let parse_labels = |labels: Option<String>| -> ApiResult<Vec<String>> {
            labels
                .map(|labels| serde_json::from_str(&labels).map_err(unavailable))
                .transpose()
                .map(Option::unwrap_or_default)
        };
        Some(json!({
            "preset": preset, "max_rating": max_rating, "allow_unrated": allow_unrated != 0,
            "blocked_labels": parse_labels(blocked_labels)?, "allowed_labels": parse_labels(allowed_labels)?
        }))
    } else {
        None
    };
    Ok((library_ids, restriction))
}

pub async fn create_profile(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(body): Json<CreateProfile>,
) -> ApiResult<Response> {
    ensure_onboarding(&state)?;
    require_owner(&state, &principal, Capability::UsersManage).await?;
    principal.require(Capability::SharingManage)?;
    let name = valid_display_name(&body.display_name)?;
    valid_avatar(body.avatar_color.as_deref())?;
    let pin_hash = hash_pin(body.pin).await?;
    let mut tx = owner_write(
        &state,
        &principal,
        Capability::UsersManage,
        body.owner_password,
        &headers,
    )
    .await?;
    let sections = library_sections(&mut tx, principal.home_id, &body.library_ids).await?;
    let policy_id = store_restriction(
        &mut tx,
        principal.home_id,
        body.restriction.unwrap_or_else(default_kids_policy),
    )
    .await?;
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO profiles (id, home_id, profile_type, display_name, avatar_color, pin_hash, restriction_policy_id)
         VALUES ($1, $2, 'managed', $3, $4, $5, $6)",
    )
    .bind(id.to_string())
    .bind(principal.home_id.to_string())
    .bind(name)
    .bind(body.avatar_color)
    .bind(pin_hash)
    .bind(policy_id)
    .execute(&mut *tx)
    .await
    .map_err(duplicate_name)?;
    ensure_profile_revision(&mut tx, principal.home_id, id).await?;
    set_grants(&mut tx, &id.to_string(), &sections).await?;
    let profile = stored_profile(&mut tx, principal.home_id, id, "managed").await?;
    let response = profile_response(&mut tx, principal.home_id, profile).await?;
    finish(&state, tx, []).await?;
    Ok(no_store_json(response))
}

pub async fn update_profile(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<UpdateProfile>,
) -> ApiResult<Response> {
    require_owner(&state, &principal, Capability::UsersManage).await?;
    if body.library_ids.is_some() {
        principal.require(Capability::SharingManage)?;
    }
    if (body.pin.is_some() && body.clear_pin) || (body.avatar_color.is_some() && body.clear_avatar)
    {
        return Err(ApiError::bad_request(
            "choose whether to set or clear the field",
        ));
    }
    let name = body
        .display_name
        .as_deref()
        .map(valid_display_name)
        .transpose()?;
    valid_avatar(body.avatar_color.as_deref())?;
    let pin_hash = hash_pin(body.pin).await?;
    let mut tx = owner_write(
        &state,
        &principal,
        Capability::UsersManage,
        body.owner_password,
        &headers,
    )
    .await?;
    let before = stored_profile(&mut tx, principal.home_id, id, "managed").await?;
    check_revision(body.expected_revision, before.revision)?;
    let new_policy = if let Some(restriction) = body.restriction {
        Some(store_restriction(&mut tx, principal.home_id, restriction).await?)
    } else {
        None
    };
    sqlx::query(
        "UPDATE profiles SET display_name = COALESCE($1, display_name),
           avatar_color = CASE WHEN $2 THEN NULL ELSE COALESCE($3, avatar_color) END,
           pin_hash = CASE WHEN $4 THEN NULL ELSE COALESCE($5, pin_hash) END,
           restriction_policy_id = COALESCE($6, restriction_policy_id), updated_at = CURRENT_TIMESTAMP
         WHERE id = $7 AND home_id = $8 AND profile_type = 'managed' AND archived_at IS NULL",
    )
    .bind(name)
    .bind(body.clear_avatar)
    .bind(body.avatar_color)
    .bind(body.clear_pin)
    .bind(pin_hash)
    .bind(&new_policy)
    .bind(id.to_string())
    .bind(principal.home_id.to_string())
    .execute(&mut *tx)
    .await
    .map_err(duplicate_name)?;
    if let Some(library_ids) = body.library_ids {
        let sections = library_sections(&mut tx, principal.home_id, &library_ids).await?;
        set_grants(&mut tx, &id.to_string(), &sections).await?;
    }
    if new_policy.is_some() {
        clear_unused_policy(
            &mut tx,
            principal.home_id,
            before.restriction_policy_id.as_deref(),
        )
        .await?;
    }
    let (_, event) = record_profile_change(
        &mut tx,
        principal.home_id,
        principal.user_id,
        id,
        false,
        "family_profile_updated",
    )
    .await?;
    let profile = stored_profile(&mut tx, principal.home_id, id, "managed").await?;
    let response = profile_response(&mut tx, principal.home_id, profile).await?;
    finish(&state, tx, [event]).await?;
    Ok(no_store_json(response))
}

pub async fn archive_profile(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<EndAccess>,
) -> ApiResult<StatusCode> {
    let mut tx = owner_write(
        &state,
        &principal,
        Capability::UsersManage,
        body.owner_password,
        &headers,
    )
    .await?;
    let sessions = sqlx::query_scalar::<_, String>(
        "SELECT id FROM account_sessions WHERE home_id = $1 AND active_profile_id = $2
         AND revoked_at IS NULL ORDER BY id",
    )
    .bind(principal.home_id.to_string())
    .bind(id.to_string())
    .fetch_all(&mut *tx)
    .await
    .map_err(unavailable)?;
    let session_events = revoke_sessions(&mut tx, sessions, "family_profile_archived").await?;
    let profile = stored_profile(&mut tx, principal.home_id, id, "managed").await?;
    check_revision(body.expected_revision, profile.revision)?;
    sqlx::query(
        "UPDATE profiles SET archived_at = CAST(CURRENT_TIMESTAMP AS TEXT), updated_at = CURRENT_TIMESTAMP
         WHERE id = $1 AND home_id = $2 AND profile_type = 'managed' AND archived_at IS NULL",
    )
    .bind(id.to_string())
    .bind(principal.home_id.to_string())
    .execute(&mut *tx)
    .await
    .map_err(unavailable)?;
    let (_, event) = record_profile_change(
        &mut tx,
        principal.home_id,
        principal.user_id,
        id,
        true,
        "family_profile_archived",
    )
    .await?;
    finish_revocations(&state, tx, event, session_events).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn ensure_profile_revision(
    tx: &mut Tx<'_>,
    home_id: Uuid,
    profile_id: Uuid,
) -> ApiResult<()> {
    sqlx::query(
        "INSERT INTO profile_authorization_revisions (profile_id, home_id, revision)
         VALUES ($1, $2, 1) ON CONFLICT(profile_id) DO NOTHING",
    )
    .bind(profile_id.to_string())
    .bind(home_id.to_string())
    .execute(&mut **tx)
    .await
    .map_err(unavailable)?;
    Ok(())
}

async fn revoke_sessions(
    tx: &mut Tx<'_>,
    sessions: Vec<String>,
    reason: &str,
) -> ApiResult<Vec<NewAuthorizationRevocation>> {
    let mut events = Vec::new();
    for session_id in sessions {
        if let Some(event) = revoke_session_rows_in_transaction(
            tx,
            Uuid::parse_str(&session_id).map_err(unavailable)?,
            reason,
        )
        .await
        .map_err(unavailable)?
        {
            events.push(event);
        }
    }
    Ok(events)
}

async fn finish_revocations(
    state: &AppState,
    mut tx: Tx<'_>,
    profile_event_id: Uuid,
    session_events: Vec<NewAuthorizationRevocation>,
) -> ApiResult<()> {
    // Stage session revocations before locking the profile revision. Append
    // the events afterward to keep the authorization registry last.
    let mut event_ids = vec![profile_event_id];
    for event in session_events {
        let event = append_authorization_revocation_in_transaction(&mut tx, &event)
            .await
            .map_err(unavailable)?;
        event_ids.push(event.id);
    }
    finish(state, tx, event_ids).await
}

pub(super) fn normalize_invited_email(email: &str) -> ApiResult<String> {
    let email = email.trim().to_lowercase();
    let valid = email.split_once('@').is_some_and(|(local, domain)| {
        !local.is_empty() && !domain.is_empty() && !domain.contains('@')
    });
    if !valid || email.len() > 254 || email.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(ApiError::bad_request("enter the recipient's email address"));
    }
    Ok(email)
}

fn invite_unavailable(code: &'static str, message: &'static str) -> ApiError {
    ApiError::structured(StatusCode::FORBIDDEN, code, message, None)
}

fn invite_not_found() -> ApiError {
    invite_unavailable(
        "invite_invalid",
        "The invitation is unavailable. Request a new code.",
    )
}

fn validate_invite(invite: &StoredInvite, email: &str, user_id: Option<Uuid>) -> ApiResult<()> {
    if invite.invited_email != email {
        return Err(invite_unavailable(
            "invite_recipient_mismatch",
            "Use the account email addressed by the invitation.",
        ));
    }
    if invite.status == "accepted"
        && user_id.is_some_and(|user_id| {
            invite.accepted_by_user_id.as_deref() == Some(user_id.to_string().as_str())
        })
    {
        return Ok(());
    }
    match invite.status.as_str() {
        "pending" if parse_timestamp(&invite.expires_at).map_err(unavailable)? > Utc::now() => {
            Ok(())
        }
        "pending" | "expired" => Err(invite_unavailable(
            "invite_expired",
            "The invitation expired. Ask the owner for a new code.",
        )),
        "revoked" => Err(invite_unavailable(
            "invite_revoked",
            "The owner revoked the invitation. Ask for a new code.",
        )),
        "accepted" => Err(invite_unavailable(
            "invite_used",
            "The invitation has already been used. Sign in or ask for a new code.",
        )),
        _ => Err(invite_not_found()),
    }
}

const INVITE_LOOKUP: &str =
    "SELECT id, home_id, invited_email, status, CAST(expires_at AS TEXT) AS expires_at,
            accepted_by_user_id FROM home_invites WHERE token_hash = $1 AND role = 'viewer'";

fn admit_invite(state: &AppState, code: &str) -> ApiResult<String> {
    ensure_onboarding(state)?;
    state
        .auth_service
        .tries()
        .admit_invite_code()
        .map_err(too_many_tries)?;
    state
        .auth_service
        .invite_code_hash(code)
        .ok_or_else(invite_not_found)
}

pub(super) async fn check_signup_invite(
    state: &AppState,
    code: &str,
    email: &str,
) -> ApiResult<Uuid> {
    let hash = admit_invite(state, code)?;
    let invite: StoredInvite = sqlx::query_as(INVITE_LOOKUP)
        .bind(hash)
        .fetch_optional(&state.db_pool)
        .await
        .map_err(unavailable)?
        .ok_or_else(invite_not_found)?;
    validate_invite(&invite, email, None)?;
    Uuid::parse_str(&invite.home_id).map_err(unavailable)
}

pub async fn create_invite(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(body): Json<CreateInvite>,
) -> ApiResult<Response> {
    ensure_onboarding(&state)?;
    let email = normalize_invited_email(&body.email)?;
    let mut tx = owner_write(
        &state,
        &principal,
        Capability::SharingManage,
        body.owner_password,
        &headers,
    )
    .await?;
    let sections = library_sections(&mut tx, principal.home_id, &body.library_ids).await?;
    let home = principal.home_id.to_string();
    if let Some(old_id) = body.replace_invite_id {
        let replaced = sqlx::query(
            "UPDATE home_invites SET status = 'revoked', updated_at = CURRENT_TIMESTAMP
             WHERE id = $1 AND home_id = $2 AND invited_email = $3
               AND status IN ('pending', 'expired', 'revoked')",
        )
        .bind(old_id.to_string())
        .bind(&home)
        .bind(&email)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if replaced.rows_affected() != 1 {
            return Err(ApiError::conflict(
                "the invitation can no longer be replaced",
            ));
        }
    }
    let (invite_code, hash) = state.auth_service.new_invite_code().map_err(unavailable)?;
    let id = Uuid::new_v4();
    let expires_at = Utc::now() + TimeDelta::days(INVITE_LIFETIME_DAYS);
    sqlx::query(
        "INSERT INTO home_invites
            (id, home_id, invited_email, role, token_hash, status, expires_at, created_by_user_id)
         VALUES ($1, $2, $3, 'viewer', $4, 'pending', $5, $6)",
    )
    .bind(id.to_string())
    .bind(&home)
    .bind(&email)
    .bind(hash)
    .bind(expires_at.to_rfc3339())
    .bind(principal.user_id.to_string())
    .execute(&mut *tx)
    .await
    .map_err(unavailable)?;
    for section in sections {
        sqlx::query(
            "INSERT INTO invite_library_grants
                (id, invite_id, library_section_id, can_view, can_play, can_download)
             VALUES ($1, $2, $3, TRUE, TRUE, FALSE)",
        )
        .bind(Uuid::new_v4().to_string())
        .bind(id.to_string())
        .bind(section)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
    }
    finish(&state, tx, []).await?;
    Ok(no_store_json(json!({
        "id": id, "email": email, "expires_at": expires_at, "invite_code": invite_code
    })))
}

pub async fn revoke_invite(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<RevokeInvite>,
) -> ApiResult<StatusCode> {
    let mut tx = owner_write(
        &state,
        &principal,
        Capability::SharingManage,
        body.owner_password,
        &headers,
    )
    .await?;
    let revoked = sqlx::query(
        "UPDATE home_invites SET status = 'revoked', updated_at = CURRENT_TIMESTAMP
         WHERE id = $1 AND home_id = $2 AND status IN ('pending', 'expired', 'revoked')",
    )
    .bind(id.to_string())
    .bind(principal.home_id.to_string())
    .execute(&mut *tx)
    .await
    .map_err(unavailable)?;
    if revoked.rows_affected() != 1 {
        return Err(ApiError::not_found("revocable invitation is unavailable"));
    }
    finish(&state, tx, []).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn accept_invite(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Json(body): Json<AcceptInvite>,
) -> ApiResult<Response> {
    require_bearer_transport(&principal)?;
    if principal.profile_type != ProfileType::Account {
        return Err(ApiError::forbidden(
            "select your account profile to accept the invitation",
        ));
    }
    let hash = admit_invite(&state, &body.invite_code)?;
    let email: String = sqlx::query_scalar("SELECT email FROM users WHERE id = $1")
        .bind(principal.user_id.to_string())
        .fetch_optional(&state.db_pool)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| ApiError::unauthorized("account session is no longer valid"))?;
    let email = normalize_invited_email(&email)?;
    let invite: StoredInvite = sqlx::query_as(INVITE_LOOKUP)
        .bind(&hash)
        .fetch_optional(&state.db_pool)
        .await
        .map_err(unavailable)?
        .ok_or_else(invite_not_found)?;
    validate_invite(&invite, &email, Some(principal.user_id))?;
    let home_id = Uuid::parse_str(&invite.home_id).map_err(unavailable)?;
    let mut tx = state.db_pool.begin().await.map_err(unavailable)?;
    let accepted = claim_invite(
        &mut tx,
        home_id,
        &hash,
        &email,
        principal.user_id,
        Some(&principal),
    )
    .await?;
    finish(&state, tx, accepted.event_id).await?;
    state.auth_service.tries().invite_code_succeeded();
    Ok(no_store_json(accepted))
}

pub(super) async fn accept_signup_invite(
    state: &AppState,
    tx: &mut Tx<'_>,
    home_id: Uuid,
    code: &str,
    email: &str,
    user_id: Uuid,
) -> ApiResult<InviteAcceptance> {
    let hash = state
        .auth_service
        .invite_code_hash(code)
        .ok_or_else(invite_not_found)?;
    claim_invite(tx, home_id, &hash, email, user_id, None).await
}

async fn claim_invite(
    tx: &mut Tx<'_>,
    home_id: Uuid,
    hash: &str,
    email: &str,
    user_id: Uuid,
    principal: Option<&CurrentPrincipal>,
) -> ApiResult<InviteAcceptance> {
    lock_trusted_home(tx, home_id).await?;
    if let Some(principal) = principal {
        require_current_accepting_session(tx, principal, email).await?;
    }
    let invite: StoredInvite = sqlx::query_as(INVITE_LOOKUP)
        .bind(hash)
        .fetch_optional(&mut **tx)
        .await
        .map_err(unavailable)?
        .ok_or_else(invite_not_found)?;
    if invite.home_id != home_id.to_string() {
        return Err(invite_not_found());
    }
    let new_account = principal.is_none();
    validate_invite(&invite, email, (!new_account).then_some(user_id))?;

    let user = user_id.to_string();
    let home = home_id.to_string();
    if invite.status == "accepted" {
        let existing: String = sqlx::query_scalar(
            "SELECT p.id FROM profiles p JOIN home_members m ON m.user_id = p.user_id AND m.home_id = p.home_id
             WHERE p.user_id = $1 AND p.home_id = $2 AND p.profile_type = 'account'
               AND p.archived_at IS NULL AND m.status = 'active'",
        )
        .bind(&user)
        .bind(&home)
        .fetch_optional(&mut **tx)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            invite_unavailable("invite_used", "This invitation was used. Ask for a new code.")
        })?;
        return Ok(InviteAcceptance {
            home_id,
            profile_id: Uuid::parse_str(&existing).map_err(unavailable)?,
            already_accepted: true,
            event_id: None,
        });
    }

    sync_catalog_sections(tx, home_id)
        .await
        .map_err(unavailable)?;
    let sections: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT g.library_section_id, l.id FROM invite_library_grants g
         LEFT JOIN library_sections s ON s.id = g.library_section_id AND s.home_id = $2
         LEFT JOIN library_catalog l ON l.id = s.key
         WHERE g.invite_id = $1 AND g.can_view AND g.can_play",
    )
    .bind(&invite.id)
    .bind(&home)
    .fetch_all(&mut **tx)
    .await
    .map_err(unavailable)?;
    let sections = sections
        .into_iter()
        .map(|(id, catalog_id)| catalog_id.map(|_| id).ok_or_else(library_unavailable))
        .collect::<ApiResult<Vec<_>>>()?;

    let added = sqlx::query(
        "INSERT INTO home_members (id, home_id, user_id, role, status)
         VALUES ($1, $2, $3, 'viewer', 'active')
         ON CONFLICT(home_id, user_id) DO UPDATE SET status = 'active', updated_at = CURRENT_TIMESTAMP
         WHERE home_members.role = 'viewer'",
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&home)
    .bind(&user)
    .execute(&mut **tx)
    .await
    .map_err(unavailable)?;
    if added.rows_affected() != 1 {
        return Err(ApiError::conflict(
            "this account already has a different role in this home",
        ));
    }
    let profile_id: Option<String> = sqlx::query_scalar(
        "SELECT id FROM profiles WHERE home_id = $1 AND user_id = $2 AND profile_type = 'account'
           AND archived_at IS NULL",
    )
    .bind(&home)
    .bind(&user)
    .fetch_optional(&mut **tx)
    .await
    .map_err(unavailable)?;
    let profile_id = if let Some(existing) = profile_id {
        Uuid::parse_str(&existing).map_err(unavailable)?
    } else {
        let profile_id = Uuid::new_v4();
        let preferred = email.split('@').next().unwrap_or("Viewer");
        let display_name = preferred.chars().take(40).collect::<String>();
        let name_used = sqlx::query_scalar::<_, i64>(
            "SELECT CAST(COUNT(*) AS BIGINT) FROM profiles WHERE home_id = $1 AND display_name = $2",
        )
        .bind(&home)
        .bind(&display_name)
        .fetch_one(&mut **tx)
        .await
        .map_err(unavailable)?
            > 0;
        let display_name = if name_used {
            format!("Viewer {profile_id}")
        } else {
            display_name
        };
        sqlx::query(
            "INSERT INTO profiles (id, home_id, user_id, profile_type, display_name, is_default)
             VALUES ($1, $2, $3, 'account', $4, FALSE)",
        )
        .bind(profile_id.to_string())
        .bind(&home)
        .bind(&user)
        .bind(display_name)
        .execute(&mut **tx)
        .await
        .map_err(duplicate_name)?;
        profile_id
    };
    ensure_profile_revision(tx, home_id, profile_id).await?;
    sqlx::query(
        "INSERT INTO family_guest_profiles (profile_id) VALUES ($1)
         ON CONFLICT(profile_id) DO NOTHING",
    )
    .bind(profile_id.to_string())
    .execute(&mut **tx)
    .await
    .map_err(unavailable)?;
    if new_account {
        sqlx::query(
            "INSERT INTO family_managed_accounts (user_id) VALUES ($1)
             ON CONFLICT(user_id) DO NOTHING",
        )
        .bind(&user)
        .execute(&mut **tx)
        .await
        .map_err(unavailable)?;
    }
    set_grants(tx, &profile_id.to_string(), &sections).await?;
    let claimed = sqlx::query(
        "UPDATE home_invites SET status = 'accepted', accepted_by_user_id = $1,
           accepted_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
         WHERE id = $2 AND status = 'pending'",
    )
    .bind(&user)
    .bind(&invite.id)
    .execute(&mut **tx)
    .await
    .map_err(unavailable)?;
    if claimed.rows_affected() != 1 {
        return Err(ApiError::conflict(
            "the invitation changed before it was accepted",
        ));
    }
    mark_enforcement_active(tx).await.map_err(unavailable)?;
    let (_, event_id) = record_profile_change(
        tx,
        home_id,
        user_id,
        profile_id,
        false,
        "family_invitation_accepted",
    )
    .await?;
    Ok(InviteAcceptance {
        home_id,
        profile_id,
        already_accepted: false,
        event_id: Some(event_id),
    })
}

async fn require_current_accepting_session(
    tx: &mut Tx<'_>,
    principal: &CurrentPrincipal,
    email: &str,
) -> ApiResult<()> {
    let expires_at = sqlx::query_scalar::<_, String>(
        "UPDATE account_sessions SET last_seen_at = last_seen_at
         WHERE id = $1 AND user_id = $2 AND home_id = $3 AND active_profile_id = $4
           AND csrf_revision = $5 AND revoked_at IS NULL
           AND EXISTS (SELECT 1 FROM users WHERE id = $2 AND email = $6)
           AND EXISTS (
               SELECT 1 FROM home_members
               WHERE home_id = $3 AND user_id = $2 AND status = 'active'
           )
         RETURNING CAST(expires_at AS TEXT)",
    )
    .bind(principal.account_session_id.to_string())
    .bind(principal.user_id.to_string())
    .bind(principal.home_id.to_string())
    .bind(principal.profile_id.to_string())
    .bind(principal.csrf_revision)
    .bind(email)
    .fetch_optional(&mut **tx)
    .await
    .map_err(unavailable)?;
    if expires_at
        .as_deref()
        .and_then(|value| parse_timestamp(value).ok())
        .is_some_and(|expires| expires > Utc::now())
    {
        Ok(())
    } else {
        Err(ApiError::unauthorized("account session is no longer valid"))
    }
}

async fn member_profile(
    tx: &mut Tx<'_>,
    home_id: Uuid,
    member_id: Uuid,
) -> ApiResult<(Uuid, String)> {
    let (id, user) = sqlx::query_as::<_, (String, String)>(
        "SELECT p.id, m.user_id FROM home_members m JOIN profiles p
           ON p.home_id = m.home_id AND p.user_id = m.user_id
         JOIN family_guest_profiles guest ON guest.profile_id = p.id
         WHERE m.id = $1 AND m.home_id = $2 AND m.role = 'viewer' AND m.status = 'active'
           AND p.profile_type = 'account' AND p.archived_at IS NULL",
    )
    .bind(member_id.to_string())
    .bind(home_id.to_string())
    .fetch_optional(&mut **tx)
    .await
    .map_err(unavailable)?
    .ok_or_else(|| ApiError::not_found("shared member is unavailable"))?;
    Ok((Uuid::parse_str(&id).map_err(unavailable)?, user))
}

pub async fn update_member(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(member_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<UpdateMember>,
) -> ApiResult<Response> {
    let mut tx = owner_write(
        &state,
        &principal,
        Capability::SharingManage,
        body.owner_password,
        &headers,
    )
    .await?;
    let (profile_id, _) = member_profile(&mut tx, principal.home_id, member_id).await?;
    let before = stored_profile(&mut tx, principal.home_id, profile_id, "account").await?;
    check_revision(body.expected_revision, before.revision)?;
    if let Some(library_ids) = body.library_ids {
        let sections = library_sections(&mut tx, principal.home_id, &library_ids).await?;
        set_grants(&mut tx, &profile_id.to_string(), &sections).await?;
    }
    if let Some(restriction) = body.restriction {
        let policy = store_restriction(&mut tx, principal.home_id, restriction).await?;
        sqlx::query(
            "UPDATE profiles SET restriction_policy_id = $1, updated_at = CURRENT_TIMESTAMP
             WHERE id = $2 AND home_id = $3",
        )
        .bind(policy)
        .bind(profile_id.to_string())
        .bind(principal.home_id.to_string())
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        clear_unused_policy(
            &mut tx,
            principal.home_id,
            before.restriction_policy_id.as_deref(),
        )
        .await?;
    }
    let (_, event) = record_profile_change(
        &mut tx,
        principal.home_id,
        principal.user_id,
        profile_id,
        false,
        "family_access_changed",
    )
    .await?;
    let profile = stored_profile(&mut tx, principal.home_id, profile_id, "account").await?;
    let response = profile_response(&mut tx, principal.home_id, profile).await?;
    finish(&state, tx, [event]).await?;
    Ok(no_store_json(response))
}

pub async fn remove_member(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(member_id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<EndAccess>,
) -> ApiResult<StatusCode> {
    let mut tx = owner_write(
        &state,
        &principal,
        Capability::SharingManage,
        body.owner_password,
        &headers,
    )
    .await?;
    let (profile_id, user_id) = member_profile(&mut tx, principal.home_id, member_id).await?;
    sqlx::query(
        "UPDATE home_members SET status = 'suspended', updated_at = CURRENT_TIMESTAMP
         WHERE id = $1 AND home_id = $2 AND role = 'viewer' AND status = 'active'",
    )
    .bind(member_id.to_string())
    .bind(principal.home_id.to_string())
    .execute(&mut *tx)
    .await
    .map_err(unavailable)?;
    let sessions = sqlx::query_scalar::<_, String>(
        "SELECT id FROM account_sessions WHERE home_id = $1 AND user_id = $2
         AND revoked_at IS NULL ORDER BY id",
    )
    .bind(principal.home_id.to_string())
    .bind(&user_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(unavailable)?;
    let session_events = revoke_sessions(&mut tx, sessions, "family_member_removed").await?;
    let profile = stored_profile(&mut tx, principal.home_id, profile_id, "account").await?;
    check_revision(body.expected_revision, profile.revision)?;
    // Pending codes previously issued to this member may not undo a removal.
    sqlx::query(
        "UPDATE home_invites SET status = 'revoked', updated_at = CURRENT_TIMESTAMP
         WHERE home_id = $1 AND status = 'pending'
           AND invited_email = (SELECT email FROM users WHERE id = $2)",
    )
    .bind(principal.home_id.to_string())
    .bind(&user_id)
    .execute(&mut *tx)
    .await
    .map_err(unavailable)?;
    set_grants(&mut tx, &profile_id.to_string(), &[]).await?;
    let (_, event) = record_profile_change(
        &mut tx,
        principal.home_id,
        principal.user_id,
        profile_id,
        true,
        "family_member_removed",
    )
    .await?;
    finish_revocations(&state, tx, event, session_events).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn overview(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
) -> ApiResult<Response> {
    require_owner(&state, &principal, Capability::SharingManage).await?;
    let mut tx = state.db_pool.begin().await.map_err(unavailable)?;
    let home = principal.home_id.to_string();
    let libraries: Vec<(String, String, String)> =
        sqlx::query_as("SELECT id, name, media_type FROM library_catalog ORDER BY LOWER(name), id")
            .fetch_all(&mut *tx)
            .await
            .map_err(unavailable)?;
    let libraries = libraries
        .into_iter()
        .map(|(id, name, media_type)| json!({"id": id, "name": name, "media_type": media_type}))
        .collect::<Vec<_>>();
    let managed: Vec<StoredProfile> = sqlx::query_as(
        "SELECT p.id, p.display_name, p.avatar_color, p.restriction_policy_id,
                CAST(CASE WHEN p.pin_hash IS NULL THEN 0 ELSE 1 END AS BIGINT) AS has_pin,
                revisions.revision
         FROM profiles p JOIN profile_authorization_revisions revisions
           ON revisions.profile_id = p.id AND revisions.home_id = p.home_id
         WHERE p.home_id = $1 AND p.profile_type = 'managed' AND p.archived_at IS NULL
         ORDER BY LOWER(p.display_name), p.id",
    )
    .bind(&home)
    .fetch_all(&mut *tx)
    .await
    .map_err(unavailable)?;
    let mut managed_profiles = Vec::with_capacity(managed.len());
    for profile in managed {
        managed_profiles.push(profile_response(&mut tx, principal.home_id, profile).await?);
    }

    let members: Vec<(String, String, String, String, i64, Option<String>)> = sqlx::query_as(
        "SELECT m.id, p.id, p.display_name, u.email, r.revision, p.restriction_policy_id
         FROM home_members m JOIN users u ON u.id = m.user_id
         JOIN profiles p ON p.home_id = m.home_id AND p.user_id = m.user_id
         JOIN family_guest_profiles g ON g.profile_id = p.id
         JOIN profile_authorization_revisions r ON r.profile_id = p.id AND r.home_id = m.home_id
         WHERE m.home_id = $1 AND m.role = 'viewer' AND m.status = 'active'
           AND p.profile_type = 'account' AND p.archived_at IS NULL
         ORDER BY LOWER(p.display_name), m.id",
    )
    .bind(&home)
    .fetch_all(&mut *tx)
    .await
    .map_err(unavailable)?;
    let mut people = Vec::with_capacity(members.len());
    for (id, profile_id, display_name, email, revision, policy_id) in members {
        let (library_ids, restriction) = profile_access(
            &mut tx,
            principal.home_id,
            &profile_id,
            policy_id.as_deref(),
        )
        .await?;
        people.push(json!({
            "id": id, "profile_id": profile_id, "display_name": display_name,
            "email": email, "role": "viewer", "status": "active", "revision": revision,
            "library_ids": library_ids, "restriction": restriction
        }));
    }
    let invites: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT id, invited_email, status, CAST(expires_at AS TEXT) FROM home_invites
         WHERE home_id = $1 AND role = 'viewer'
         ORDER BY CASE WHEN status = 'pending' THEN 0 ELSE 1 END, created_at DESC, id LIMIT 200",
    )
    .bind(&home)
    .fetch_all(&mut *tx)
    .await
    .map_err(unavailable)?;
    let mut invitations = Vec::with_capacity(invites.len());
    for (id, email, status, expires_at) in invites {
        let expires_at = parse_timestamp(&expires_at).map_err(unavailable)?;
        let status = if status == "pending" && expires_at <= Utc::now() {
            "expired"
        } else {
            status.as_str()
        };
        let library_ids: Vec<String> = sqlx::query_scalar(
            "SELECT s.key FROM invite_library_grants g
             JOIN library_sections s ON s.id = g.library_section_id
             JOIN library_catalog l ON l.id = s.key
             WHERE g.invite_id = $1 AND s.home_id = $2 AND g.can_view
             ORDER BY LOWER(l.name), s.key",
        )
        .bind(&id)
        .bind(&home)
        .fetch_all(&mut *tx)
        .await
        .map_err(unavailable)?;
        invitations.push(json!({
            "id": id, "email": email, "status": status,
            "expires_at": expires_at, "library_ids": library_ids
        }));
    }
    tx.commit().await.map_err(unavailable)?;
    Ok(no_store_json(json!({
        "onboarding_enabled": state.settings.auth.family_access_enabled,
        "home_id": principal.home_id,
        "libraries": libraries, "managed_profiles": managed_profiles,
        "members": people, "invites": invitations
    })))
}
