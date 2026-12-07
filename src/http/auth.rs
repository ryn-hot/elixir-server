use axum::{
    async_trait,
    extract::{FromRequestParts, MatchedPath},
    http::{HeaderMap, request::Parts},
};
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::{
    auth::{
        home_profiles::{HomeRole, ProfileType},
        sessions::{AuthSessionError, SessionPrincipal, principal_for_session},
    },
    authz::{AuthorizationRepository, Capability, CapabilitySet},
    http::{error::ApiError, open_routes},
    state::AppState,
};

#[derive(Debug, Clone)]
pub struct CurrentUser {
    pub user_id: Uuid,
    pub session_id: Uuid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountAuthTransport {
    Bearer,
    Cookie,
    Query,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CurrentPrincipal {
    pub user_id: Uuid,
    pub account_session_id: Uuid,
    pub home_id: Uuid,
    pub profile_id: Uuid,
    pub role: HomeRole,
    pub profile_type: ProfileType,
    pub profile_display_name: String,
    pub remember_device: bool,
    pub csrf_revision: i32,
    pub capability_revision: i64,
    pub profile_selection_revision: i64,
    pub session_expires_at: DateTime<Utc>,
    pub access_expires_at: DateTime<Utc>,
    pub transport: AccountAuthTransport,
    capabilities: CapabilitySet,
    family_limited: bool,
}

impl CurrentPrincipal {
    #[cfg(test)]
    pub(crate) fn fixture_owner(
        user_id: Uuid,
        home_id: Uuid,
        profile_id: Uuid,
        account_session_id: Uuid,
        capability_revision: i64,
        expires: DateTime<Utc>,
        capabilities: CapabilitySet,
    ) -> Self {
        Self {
            user_id,
            home_id,
            profile_id,
            account_session_id,
            capability_revision,
            profile_selection_revision: 1,
            csrf_revision: 1,
            role: HomeRole::Owner,
            profile_type: ProfileType::Account,
            profile_display_name: "owner fixture".into(),
            remember_device: false,
            session_expires_at: expires,
            access_expires_at: expires,
            transport: AccountAuthTransport::Bearer,
            capabilities,
            family_limited: false,
        }
    }

    pub fn has_capability(&self, capability: Capability) -> bool {
        self.capabilities.contains(capability)
    }

    pub(crate) fn family_limited(&self) -> bool {
        self.family_limited
    }

    pub fn require(&self, capability: Capability) -> Result<(), ApiError> {
        if self.has_capability(capability) {
            Ok(())
        } else {
            Err(ApiError::forbidden(
                "principal lacks the required capability",
            ))
        }
    }

    pub fn require_home_role(&self, minimum: HomeRole) -> Result<(), ApiError> {
        if home_role_rank(self.role) >= home_role_rank(minimum) {
            Ok(())
        } else {
            Err(ApiError::forbidden("principal role is insufficient"))
        }
    }

    pub fn capabilities(&self) -> impl Iterator<Item = Capability> {
        self.capabilities.iter()
    }
}

#[async_trait]
impl FromRequestParts<AppState> for CurrentUser {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let principal = CurrentPrincipal::load_strict(parts, state).await?;
        Ok(CurrentUser {
            user_id: principal.user_id,
            session_id: principal.account_session_id,
        })
    }
}

#[async_trait]
impl FromRequestParts<AppState> for CurrentPrincipal {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        CurrentPrincipal::load_strict(parts, state).await
    }
}

impl CurrentPrincipal {
    /// The principal the sign-in layer loaded for this request, or, where none was loaded, the
    /// same strict check: the token, then its session, the membership and the profile in the
    /// database. A token whose session was ended, or never existed, is refused with 401.
    ///
    /// Each candidate sign-in is put through the whole check in turn (see
    /// [`token_candidates`]); the first that passes is the principal, and where none passes the
    /// first refusal is the answer.
    pub(crate) async fn load_strict(parts: &Parts, state: &AppState) -> Result<Self, ApiError> {
        if let Some(principal) = parts.extensions.get::<CurrentPrincipal>() {
            return Ok(principal.clone());
        }
        let mut first_refusal = None;
        for (token, transport) in token_candidates(parts)? {
            match Self::load_strict_token(&token, transport, state).await {
                Ok(principal) => return Ok(principal),
                Err(refusal) => {
                    first_refusal.get_or_insert(refusal);
                }
            }
        }
        Err(first_refusal.unwrap_or_else(|| ApiError::unauthorized("missing authorization token")))
    }

    async fn load_strict_token(
        token: &str,
        transport: AccountAuthTransport,
        state: &AppState,
    ) -> Result<Self, ApiError> {
        let claims = state
            .auth_service
            .verify_access_claims(token)
            .map_err(|_| ApiError::unauthorized("invalid or expired token"))?;
        for _ in 0..3 {
            let principal = state
                .auth_service
                .load_principal(&state.db_pool, &claims)
                .await
                .map_err(map_principal_error)?;
            if let Some(principal) =
                Self::with_capabilities(state, principal, transport, claims.expires_at).await?
            {
                return Ok(principal);
            }
        }
        Err(ApiError::internal(
            "authorization changed while loading the account principal",
        ))
    }

    pub(crate) async fn with_capabilities(
        state: &AppState,
        principal: SessionPrincipal,
        transport: AccountAuthTransport,
        access_expires_at: DateTime<Utc>,
    ) -> Result<Option<Self>, ApiError> {
        let effective = AuthorizationRepository::new(&state.db_pool)
            .load_effective(principal.profile_id, principal.role, principal.profile_type)
            .await
            .map_err(|error| {
                tracing::error!(error = %error, "failed to load principal capabilities");
                ApiError::internal("authorization service unavailable")
            })?;
        if effective.revision != principal.capability_revision {
            return Ok(None);
        }
        let mut principal = Self {
            user_id: principal.user_id,
            account_session_id: principal.account_session_id,
            home_id: principal.home_id,
            profile_id: principal.profile_id,
            role: principal.role,
            profile_type: principal.profile_type,
            profile_display_name: principal.profile_display_name,
            remember_device: principal.remember_device,
            csrf_revision: principal.csrf_revision,
            capability_revision: principal.capability_revision,
            profile_selection_revision: principal.profile_selection_revision,
            session_expires_at: principal.session_expires_at,
            access_expires_at,
            transport,
            capabilities: effective.capabilities,
            family_limited: false,
        };
        if crate::family::limited_principal(state, &principal).await? {
            principal.family_limited = true;
            for capability in Capability::ALL {
                if !matches!(
                    capability,
                    Capability::DevicesManageOwn | Capability::LibraryRead | Capability::MediaPlay
                ) {
                    principal.capabilities.remove(capability);
                }
            }
        }
        Ok(Some(principal))
    }
}

/// Recheck the session used to open an authenticated playback
/// connection. This path never issues a token or replaces request authentication.
pub(crate) async fn load_principal_for_session(
    state: &AppState,
    user_id: Uuid,
    session_id: Uuid,
) -> Result<CurrentPrincipal, ApiError> {
    for _ in 0..3 {
        let principal = principal_for_session(&state.db_pool, user_id, session_id)
            .await
            .map_err(map_principal_error)?;
        let expires = principal.session_expires_at;
        if let Some(principal) = CurrentPrincipal::with_capabilities(
            state,
            principal,
            AccountAuthTransport::Bearer,
            expires,
        )
        .await?
        {
            return Ok(principal);
        }
    }
    Err(ApiError::forbidden("account session changed"))
}

const fn home_role_rank(role: HomeRole) -> u8 {
    match role {
        HomeRole::Viewer => 0,
        HomeRole::Manager => 1,
        HomeRole::Admin => 2,
        HomeRole::Owner => 3,
    }
}

/// The sign-ins a request carries, in the order they are tried.
/// - A header, where one is sent, is the only candidate, on every route.
/// - On the add-on page's start: the sign-in in the address, then the cookie. The app puts a
///   fresh sign-in in the address each time it opens the page, while the browser may still
///   send a cookie from an earlier session; the stale cookie must not hide the fresh sign-in.
/// - Everywhere else: the cookie. A sign-in written in the address counts as none there.
fn token_candidates(parts: &Parts) -> Result<Vec<(String, AccountAuthTransport)>, ApiError> {
    if let Some(tok) = bearer_from_headers(&parts.headers) {
        return Ok(vec![(tok, AccountAuthTransport::Bearer)]);
    }

    let mut candidates = Vec::new();
    if address_token_allowed(parts) {
        if let Some(tok) = token_from_query(parts.uri.query()) {
            candidates.push((tok, AccountAuthTransport::Query));
        }
    }
    if let Some(tok) = token_from_cookies(&parts.headers) {
        candidates.push((tok, AccountAuthTransport::Cookie));
    }

    if candidates.is_empty() {
        return Err(ApiError::unauthorized("missing authorization token"));
    }
    Ok(candidates)
}

fn address_token_allowed(parts: &Parts) -> bool {
    parts
        .extensions
        .get::<MatchedPath>()
        .is_some_and(|matched| open_routes::takes_address_token(&parts.method, matched.as_str()))
}

fn map_principal_error(error: AuthSessionError) -> ApiError {
    if error.is_authentication_failure() {
        return ApiError::unauthorized("account session is no longer valid");
    }
    tracing::error!(error = %error, "failed to load current account principal");
    ApiError::internal("authentication service unavailable")
}

fn bearer_from_headers(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get("authorization")?;
    let raw_str = raw.to_str().ok()?;
    raw_str.strip_prefix("Bearer ").map(|s| s.to_string())
}

fn token_from_query(query: Option<&str>) -> Option<String> {
    let q = query?;
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if matches!(k, "token" | "access_token") {
                return Some(v.to_string());
            }
        }
    }
    None
}

fn token_from_cookies(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get("cookie")?;
    let raw_str = raw.to_str().ok()?;
    for cookie in raw_str.split(';') {
        let cookie = cookie.trim();
        if let Some((key, value)) = cookie.split_once('=') {
            if key.trim() == "elixir_ui_token" {
                let token = value.trim();
                if !token.is_empty() {
                    return Some(token.to_string());
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::Request, response::IntoResponse};

    #[test]
    fn takes_a_bearer_token_from_the_header() {
        let request = Request::builder()
            .header("authorization", "Bearer header-token")
            .body(())
            .unwrap();
        let (parts, _) = request.into_parts();

        let candidates = token_candidates(&parts).expect("should take the bearer token");
        assert_eq!(
            candidates,
            vec![("header-token".to_string(), AccountAuthTransport::Bearer)]
        );
    }

    #[test]
    fn takes_a_token_from_the_add_on_page_cookie() {
        let request = Request::builder()
            .header(
                "cookie",
                "foo=bar; elixir_ui_token=cookie-token; theme=dark",
            )
            .body(())
            .unwrap();
        let (parts, _) = request.into_parts();

        let candidates = token_candidates(&parts).expect("should take the cookie token");
        assert_eq!(
            candidates,
            vec![("cookie-token".to_string(), AccountAuthTransport::Cookie)]
        );
    }

    #[test]
    fn a_token_in_the_address_counts_as_none_outside_the_add_on_page_start() {
        let request = Request::builder()
            .uri("/api/v1/library/items?token=address-token&access_token=address-token")
            .body(())
            .unwrap();
        let (parts, _) = request.into_parts();

        let refused =
            token_candidates(&parts).expect_err("an address token must not be taken here");
        assert_eq!(
            refused.into_response().status(),
            axum::http::StatusCode::UNAUTHORIZED
        );
    }
}
