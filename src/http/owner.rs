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

/// Refuses with 403 `owner_only`, or with the shop's 409 where the server's owner cannot be told
/// yet. Never 401: the caller is signed in.
pub(crate) async fn require_server_owner(
    state: &AppState,
    principal: &CurrentPrincipal,
) -> Result<(), ApiError> {
    if principal.role != HomeRole::Owner || principal.profile_type != ProfileType::Account {
        return Err(owner_only());
    }
    let stored: Option<Option<String>> =
        sqlx::query_scalar("SELECT home_id FROM marketplace_preferences WHERE singleton=1")
            .fetch_optional(&state.db_pool)
            .await
            .map_err(|error| map_error(error.into()))?;
    let Some(stored) = stored else {
        // The shop refuses the same way when its row is missing.
        return Err(map_error(anyhow::anyhow!(
            "marketplace preferences are missing"
        )));
    };
    if let Some(home) = stored {
        let home = Uuid::parse_str(&home).map_err(|error| map_error(error.into()))?;
        if home != principal.home_id {
            return Err(owner_only());
        }
        return Ok(());
    }
    let homes: Vec<String> = sqlx::query_scalar("SELECT id FROM homes ORDER BY id LIMIT 2")
        .fetch_all(&state.db_pool)
        .await
        .map_err(|error| map_error(error.into()))?;
    if homes.len() != 1 || homes[0] != principal.home_id.to_string() {
        return Err(map_error(ChangeError::OwnerSetupRequired.into()));
    }
    Ok(())
}
