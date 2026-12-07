//! "The caller is the server's owner": the one check the routes in
//! `open_routes::OWNER_ONLY_ROUTES` ask for, after the sign-in.
//!
//! It is built on the tie the add-on shop already keeps between the server and one home
//! (`marketplace_preferences.home_id`). The shop's own rule, `require_owner_binding` in
//! `src/marketplace/preferences.rs`, is private to the shop and runs inside the shop's writing
//! transaction, so this is its reading twin: it decides the same way and writes nothing.
//! - Where the shop has a stored home, the caller's home must be it; otherwise 403.
//! - Where it has none, the server must have exactly one home and it must be the caller's;
//!   otherwise the shop's own "set-up needed" answer (409), word for word.
//!
//! The caller must also be that home's owner, signed in as the account itself: a member with
//! another role, or a managed profile, is not the owner.

use axum::http::StatusCode;
use uuid::Uuid;

use crate::{
    auth::home_profiles::{HomeRole, ProfileType},
    http::{auth::CurrentPrincipal, error::ApiError, handlers::marketplace::map_error},
    marketplace::preferences::ChangeError,
    state::AppState,
};

/// What a caller reads in `code` when the route is the owner's alone.
pub const OWNER_ONLY_CODE: &str = "owner_only";
/// The app shows this as it is.
pub const OWNER_ONLY_MESSAGE: &str = "Only the person who runs this server can do that.";

fn owner_only() -> ApiError {
    ApiError::structured(
        StatusCode::FORBIDDEN,
        OWNER_ONLY_CODE,
        OWNER_ONLY_MESSAGE,
        None,
    )
}

/// The line the server writes at its start where it applies. It holds no secret.
pub const OWNER_SETUP_WARNING: &str = "This server has more than one home and the add-on shop does not know the owner's home yet, so add-ons, the downloads' network protection and removals from the library are refused for everyone. Name the owner's home once with the marketplace-owner-setup command on this computer.";

/// Warn only when several homes make local owner setup necessary.
pub async fn owner_setup_warning(pool: &sqlx::AnyPool) -> anyhow::Result<Option<&'static str>> {
    let homes: i64 = sqlx::query_scalar("SELECT CAST(COUNT(*) AS BIGINT) FROM homes")
        .fetch_one(pool)
        .await?;
    if homes <= 1 {
        return Ok(None);
    }
    let stored: Option<Option<String>> =
        sqlx::query_scalar("SELECT home_id FROM marketplace_preferences WHERE singleton=1")
            .fetch_optional(pool)
            .await?;
    Ok(match stored {
        Some(Some(_)) => None,
        _ => Some(OWNER_SETUP_WARNING),
    })
}

pub(crate) async fn server_home_id(pool: &sqlx::AnyPool) -> anyhow::Result<Option<Uuid>> {
    resolve_server_home(pool).await.map(|(home, _)| home)
}

async fn resolve_server_home(pool: &sqlx::AnyPool) -> anyhow::Result<(Option<Uuid>, bool)> {
    let stored: Option<Option<String>> =
        sqlx::query_scalar("SELECT home_id FROM marketplace_preferences WHERE singleton=1")
            .fetch_optional(pool)
            .await?;
    let stored = stored.ok_or_else(|| anyhow::anyhow!("marketplace preferences are missing"))?;
    if let Some(home) = stored {
        return Ok((Some(Uuid::parse_str(&home)?), true));
    }
    let homes: Vec<String> = sqlx::query_scalar("SELECT id FROM homes ORDER BY id LIMIT 2")
        .fetch_all(pool)
        .await?;
    match homes.as_slice() {
        [home] => Ok((Some(Uuid::parse_str(home)?), false)),
        _ => Ok((None, false)),
    }
}

/// Refuses with 403 `owner_only`, or with the shop's 409 where the server's owner cannot be told
/// yet. Never 401: the caller is signed in.
pub(crate) async fn require_server_owner(
    state: &AppState,
    principal: &CurrentPrincipal,
) -> Result<(), ApiError> {
    if principal.role != HomeRole::Owner || principal.profile_type != ProfileType::Account {
        return Err(owner_only());
    }
    let (home, explicitly_bound) = resolve_server_home(&state.db_pool)
        .await
        .map_err(map_error)?;
    if home == Some(principal.home_id) {
        Ok(())
    } else if explicitly_bound {
        Err(owner_only())
    } else {
        Err(map_error(ChangeError::OwnerSetupRequired.into()))
    }
}
