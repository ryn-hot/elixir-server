use axum::body::Body;
use futures_util::{StreamExt, stream};
use sqlx::{Any, Row, Transaction, any::AnyRow};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    auth::revocation::{
        AuthorizationRevocationEvent, AuthorizationRevocationStore, AuthorizationSubjectType,
    },
    family::{Access, enforcement_active},
    http::{
        auth::{CurrentPrincipal, load_principal_for_session},
        error::{ApiError, ApiResult},
    },
    state::AppState,
};

#[derive(Clone, Copy)]
pub(super) struct WatchOwner {
    pub user_id: Uuid,
    pub profile_id: Option<Uuid>,
}

impl WatchOwner {
    pub fn from_access(principal: &CurrentPrincipal, access: &Access) -> Self {
        Self {
            user_id: principal.user_id,
            profile_id: access.managed_profile_id(),
        }
    }

    pub fn key(self) -> String {
        self.profile_id.unwrap_or(self.user_id).to_string()
    }

    pub fn table(self) -> &'static str {
        if self.profile_id.is_some() {
            "profile_media_state"
        } else {
            "user_media_state"
        }
    }

    pub fn column(self) -> &'static str {
        if self.profile_id.is_some() {
            "profile_id"
        } else {
            "user_id"
        }
    }
}

// Selection revision changes only on a profile transition. In particular, a
// refresh of the account access token must not invalidate the media stream.
#[derive(Clone, Copy)]
pub(super) struct Binding {
    pub account_session_id: Uuid,
    pub user_id: Uuid,
    pub home_id: Uuid,
    pub profile_id: Uuid,
    pub capability_revision: i64,
    pub selection_revision: i64,
}

impl Binding {
    pub async fn capture(
        state: &AppState,
        principal: &CurrentPrincipal,
        access: &Access,
    ) -> ApiResult<Option<Self>> {
        if !access.enforces_family() {
            return Ok(None);
        }
        Self::capture_session(state, principal).await.map(Some)
    }

    /// Relay media is bound to the originating session even on a home without
    /// family catalog enforcement.
    pub(super) async fn capture_session(
        state: &AppState,
        principal: &CurrentPrincipal,
    ) -> ApiResult<Self> {
        let selection_revision = sqlx::query_scalar(
            "SELECT a.profile_selection_revision FROM account_sessions a
             JOIN profile_authorization_revisions r ON r.profile_id=a.active_profile_id
             WHERE a.id=$1 AND a.user_id=$2 AND a.home_id=$3 AND a.active_profile_id=$4
               AND a.revoked_at IS NULL AND r.home_id=a.home_id AND r.revision=$5
               AND a.profile_selection_revision=$6",
        )
        .bind(principal.account_session_id.to_string())
        .bind(principal.user_id.to_string())
        .bind(principal.home_id.to_string())
        .bind(principal.profile_id.to_string())
        .bind(principal.capability_revision)
        .bind(principal.profile_selection_revision)
        .fetch_optional(&state.db_pool)
        .await
        .map_err(storage)?
        .ok_or_else(invalid)?;
        Ok(Self {
            account_session_id: principal.account_session_id,
            user_id: principal.user_id,
            home_id: principal.home_id,
            profile_id: principal.profile_id,
            capability_revision: principal.capability_revision,
            selection_revision,
        })
    }

    fn matches_row(self, row: &AnyRow) -> bool {
        row.try_get::<&str, _>("account_session_id").ok()
            == Some(self.account_session_id.to_string().as_str())
            && row.try_get::<&str, _>("home_id").ok() == Some(self.home_id.to_string().as_str())
            && row.try_get::<&str, _>("profile_id").ok()
                == Some(self.profile_id.to_string().as_str())
            && row.try_get::<i64, _>("profile_selection_revision").ok()
                == Some(self.selection_revision)
    }

    pub async fn lock(self, tx: &mut Transaction<'_, Any>) -> ApiResult<()> {
        let selection = sqlx::query(
            "UPDATE account_sessions SET profile_selection_revision=profile_selection_revision
             WHERE id=$1 AND user_id=$2 AND home_id=$3 AND active_profile_id=$4
               AND profile_selection_revision=$5 AND revoked_at IS NULL",
        )
        .bind(self.account_session_id.to_string())
        .bind(self.user_id.to_string())
        .bind(self.home_id.to_string())
        .bind(self.profile_id.to_string())
        .bind(self.selection_revision)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        if selection.rows_affected() != 1 {
            return Err(invalid());
        }
        let revision = sqlx::query(
            "UPDATE profile_authorization_revisions SET revision=revision
             WHERE profile_id=$1 AND home_id=$2 AND revision=$3",
        )
        .bind(self.profile_id.to_string())
        .bind(self.home_id.to_string())
        .bind(self.capability_revision)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        if revision.rows_affected() != 1 {
            return Err(invalid());
        }
        Ok(())
    }
}

fn storage(error: sqlx::Error) -> ApiError {
    tracing::error!(%error, "playback authorization storage");
    ApiError::internal("playback authorization unavailable")
}

fn invalid() -> ApiError {
    ApiError::unauthorized("invalid session")
}

pub(super) async fn validate(
    state: &AppState,
    principal: &CurrentPrincipal,
    row: &AnyRow,
) -> ApiResult<(Access, Option<Binding>)> {
    let access = Access::load(state, principal).await?.for_play();
    let relay_bound = row
        .try_get::<Option<String>, _>("relay_grant_id")
        .map_err(storage)?
        .is_some();
    let binding = if relay_bound {
        Binding::capture_session(state, principal).await?
    } else if let Some(binding) = Binding::capture(state, principal, &access).await? {
        binding
    } else {
        return Ok((access, None));
    };
    if !binding.matches_row(row)
        || (relay_bound
            && row.try_get::<i64, _>("capability_revision").ok()
                != Some(binding.capability_revision))
    {
        return Err(invalid());
    }
    if !access.enforces_family() {
        return Ok((access, Some(binding)));
    }
    let item_type = row
        .try_get::<&str, _>("selected_item_type")
        .map_err(|_| invalid())?;
    let item_id = row
        .try_get::<&str, _>("selected_item_id")
        .map_err(|_| invalid())?;
    let file_id = row
        .try_get::<&str, _>("media_file_id")
        .map_err(|_| invalid())?;
    access
        .require_play(&state.db_pool, item_type, item_id, file_id)
        .await
        .map_err(|error| {
            if matches!(error, ApiError::NotFound(_) | ApiError::Forbidden(_)) {
                invalid()
            } else {
                error
            }
        })?;
    Ok((access, Some(binding)))
}

// A direct response may outlive the profile selection under which it opened.
// Revalidate at a short interval while streaming without accumulating the file
// in memory or relying on a delivery worker to drain the revocation outbox.
pub(super) fn guard_body(
    state: AppState,
    principal: &CurrentPrincipal,
    session_id: String,
    body: Body,
) -> Body {
    let user_id = principal.user_id;
    let account_session_id = principal.account_session_id;
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), None::<Instant>, state, session_id),
        move |(mut body, mut checked_at, state, session_id)| async move {
            if checked_at.is_none_or(|instant| instant.elapsed() >= Duration::from_millis(500)) {
                let principal = load_principal_for_session(&state, user_id, account_session_id)
                    .await
                    .ok()?;
                super::get_session(&state, &principal, &session_id, None, true)
                    .await
                    .ok()?;
                checked_at = Some(Instant::now());
            }
            let next = body.next().await?;
            Some((next, (body, checked_at, state, session_id)))
        },
    ))
}

const REVOCATION_CONSUMER: &str = "vod-session-revoker-v1";

pub async fn run_family_playback_revocations(state: AppState, shutdown: CancellationToken) {
    loop {
        match enforcement_active(&state).await {
            Ok(false) => return,
            Ok(true) => break,
            Err(_) => {
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {},
                }
            }
        }
    }
    let store = AuthorizationRevocationStore::new(&state.db_pool);
    let mut notification = state
        .auth_service
        .authorization_revocation_notifier()
        .subscribe();
    let lease = format!("vod-session-revoker-{}", Uuid::new_v4());
    let mut registered = false;
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        if !registered {
            match store.register_consumer(REVOCATION_CONSUMER).await {
                Ok(()) => registered = true,
                Err(error) => tracing::warn!(%error, "VOD revocation registration failed"),
            }
        }
        if registered {
            while !shutdown.is_cancelled() {
                match store
                    .claim_next(REVOCATION_CONSUMER, &lease, Duration::from_secs(60))
                    .await
                {
                    Ok(Some(claim)) => {
                        let id = claim.event.id;
                        if let Err(error) = recheck_affected_sessions(&state, &claim.event).await {
                            tracing::warn!(%error, "VOD revocation reconciliation failed");
                            let _ = store
                                .fail_claim(
                                    id,
                                    REVOCATION_CONSUMER,
                                    &lease,
                                    "vod_revocation_failed",
                                )
                                .await;
                            break;
                        }
                        if let Err(error) = store.acknowledge(id, REVOCATION_CONSUMER, &lease).await
                        {
                            tracing::warn!(%error, "VOD revocation acknowledgement failed");
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        tracing::warn!(%error, "VOD revocation claim failed");
                        break;
                    }
                }
            }
        }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(1)) => {},
            _ = notification.recv() => {},
        }
    }
}

async fn recheck_affected_sessions(
    state: &AppState,
    event: &AuthorizationRevocationEvent,
) -> anyhow::Result<()> {
    let column = match event.subject_type {
        AuthorizationSubjectType::AccountSession => "account_session_id",
        AuthorizationSubjectType::Account => "user_id",
        AuthorizationSubjectType::Profile => "profile_id",
        AuthorizationSubjectType::Provider | AuthorizationSubjectType::ProviderGrant => {
            return Ok(());
        }
    };
    let sql = format!(
        "SELECT id, user_id, account_session_id, home_id, profile_id, capability_revision,
                profile_selection_revision, selected_item_type, selected_item_id, media_file_id,
                relay_grant_id
         FROM playback_sessions WHERE home_id=$1 AND {column}=$2
           AND account_session_id IS NOT NULL AND state='active'"
    );
    let affected = sqlx::query(&sql)
        .bind(event.home_id.to_string())
        .bind(event.subject_id.to_string())
        .fetch_all(&state.db_pool)
        .await?;
    for row in affected {
        let id: String = row.try_get("id")?;
        let principal = load_principal_for_session(
            state,
            Uuid::parse_str(row.try_get("user_id")?)?,
            Uuid::parse_str(row.try_get("account_session_id")?)?,
        )
        .await;
        let access = match principal {
            Ok(principal) => validate(state, &principal, &row).await.map(|_| ()),
            Err(error) => Err(error),
        };
        match access {
            Ok(()) => {}
            Err(ApiError::Unauthorized(_) | ApiError::Forbidden(_) | ApiError::NotFound(_)) => {
                super::expire_active_playback_session_with_reason(
                    state,
                    &id,
                    "authorization_revoked",
                    "authorization_revoked",
                )
                .await
                .map_err(|_| anyhow::anyhow!("could not end an unauthorized VOD session"))?;
            }
            Err(_) => anyhow::bail!("could not revalidate a VOD session"),
        }
    }
    Ok(())
}
