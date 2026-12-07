//! Local catalog authorization layered on the existing household principal.
mod access;
mod restrictions;

pub(crate) use access::{Access, limited_principal};
pub(crate) use restrictions::{RestrictionInput, normalize_label, rating_level};

use anyhow::Result;
use sqlx::{Any, Transaction};
use uuid::Uuid;

use crate::{
    auth::revocation::{
        AuthorizationRevocationEventType, AuthorizationSubjectType, NewAuthorizationRevocation,
        append_authorization_revocation_in_transaction,
    },
    authz::bump_home_authorization_revisions_in_transaction,
    http::error::{ApiError, ApiResult},
    state::AppState,
};

pub(crate) async fn enforcement_active(state: &AppState) -> ApiResult<bool> {
    if state.settings.auth.family_access_enabled {
        return Ok(true);
    }
    let active =
        sqlx::query_scalar::<_, i64>("SELECT singleton FROM family_access_state WHERE singleton=1")
            .fetch_optional(&state.db_pool)
            .await
            .map_err(internal)?;
    Ok(active.is_some())
}

pub(crate) async fn mark_enforcement_active(tx: &mut Transaction<'_, Any>) -> Result<()> {
    sqlx::query(
        "INSERT INTO family_access_state(singleton) VALUES(1) ON CONFLICT(singleton) DO NOTHING",
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) async fn sync_catalog_sections(
    tx: &mut Transaction<'_, Any>,
    home_id: Uuid,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO library_sections(id,home_id,key,display_name,media_type)
         SELECT $1 || ':' || id,$1,id,name,media_type FROM library_catalog WHERE TRUE
         ON CONFLICT(home_id,key) DO UPDATE SET
           display_name=excluded.display_name, media_type=excluded.media_type
         WHERE library_sections.display_name<>excluded.display_name
           OR library_sections.media_type<>excluded.media_type",
    )
    .bind(home_id.to_string())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) async fn invalidate_home_catalog(
    tx: &mut Transaction<'_, Any>,
    home_id: Uuid,
    actor: Option<Uuid>,
    reason: &str,
) -> Result<Vec<Uuid>> {
    let changes = bump_home_authorization_revisions_in_transaction(tx, home_id).await?;
    let mut events = Vec::with_capacity(changes.len());
    for (profile_id, revision) in changes {
        let event = append_authorization_revocation_in_transaction(
            tx,
            &NewAuthorizationRevocation {
                home_id,
                event_type: AuthorizationRevocationEventType::AuthorizationContextChanged,
                subject_type: AuthorizationSubjectType::Profile,
                subject_id: profile_id.to_string(),
                actor_user_id: actor,
                account_session_id: None,
                profile_id: Some(profile_id),
                provider_id: None,
                grant_id: None,
                reason_code: reason.into(),
                payload: serde_json::json!({"authorization_revision": revision}),
            },
        )
        .await?;
        events.push(event.id);
    }
    Ok(events)
}

pub(crate) fn internal(error: impl std::fmt::Display) -> ApiError {
    tracing::error!(error = %error, "household catalog authorization failed");
    ApiError::internal("household catalog authorization failed")
}
