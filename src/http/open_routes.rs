//! The one place that says which routes answer without a sign-in.
//!
//! `require_sign_in` is put on every route of the router (see `router` in this module's parent).
//! It decides by the pattern of the route that matched and the method, never by the text of the
//! address, so this list and the router cannot disagree. A pair that is not written here needs a
//! sign-in that the database still knows: the token, then its session, the membership and the
//! profile. A method that is not written here for an open pattern is not open, but for HEAD, which
//! goes with GET: the router answers it from the GET handler without the body, so it says no more
//! than GET does, and a monitor that asks `HEAD /health` is answered as before.

use axum::{
    extract::{MatchedPath, Request, State},
    http::{HeaderValue, Method, header},
    middleware::Next,
    response::{IntoResponse, Response},
};

use crate::{http::auth::CurrentPrincipal, state::AppState};

/// A route that answers without a sign-in, and why.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenRoute {
    pub method: &'static str,
    pub pattern: &'static str,
    pub reason: &'static str,
}

/// Every route that answers without a sign-in. Nothing else does.
pub const OPEN_ROUTES: &[OpenRoute] = &[
    OpenRoute {
        method: "GET",
        pattern: "/health",
        reason: "the app checks that a server is there before anyone signs in",
    },
    OpenRoute {
        method: "GET",
        pattern: "/api/v1/health",
        reason: "the same check under the API's prefix",
    },
    OpenRoute {
        method: "POST",
        pattern: "/api/v1/auth/login",
        reason: "signing in is how a sign-in is got",
    },
    OpenRoute {
        method: "POST",
        pattern: "/api/v1/auth/signup",
        reason: "making an account comes before any sign-in; it has rules of its own",
    },
    OpenRoute {
        method: "POST",
        pattern: "/api/v1/auth/refresh",
        reason: "a renewal carries its own renewal key, used when the sign-in has run out",
    },
    OpenRoute {
        method: "POST",
        pattern: "/api/v1/auth/reset/start",
        reason: "a person who forgot the password cannot sign in; it answers alike for every email",
    },
    OpenRoute {
        method: "POST",
        pattern: "/api/v1/auth/reset/complete",
        reason: "the reset code from the server's computer stands in for the sign-in",
    },
    OpenRoute {
        method: "POST",
        pattern: "/api/v1/extensions/account-setup/complete/:token",
        reason: "an outside account service calls back with a one-time code of its own",
    },
    OpenRoute {
        method: "GET",
        pattern: "/api/v1/live/sessions/:session_id/delivery/hls/manifest.m3u8",
        reason: "Live delivery carries a pass of its own for one stream",
    },
    OpenRoute {
        method: "GET",
        pattern: "/api/v1/live/sessions/:session_id/delivery/hls/resources/:resource_id",
        reason: "Live delivery carries a pass of its own for one stream",
    },
    OpenRoute {
        method: "GET",
        pattern: "/api/v1/live/sessions/:session_id/delivery/stream",
        reason: "Live delivery carries a pass of its own for one stream",
    },
    OpenRoute {
        method: "GET",
        pattern: "/api/v1/artwork/:id",
        reason: "for now only: the app in use loads the library's pictures without its sign-in",
    },
];

/// The one route that still takes a sign-in written in its address (`?token=` or
/// `?access_token=`): the add-on page's start, which turns it into a cookie for that page.
pub const ADDRESS_TOKEN_ROUTE: (&str, &str) = ("GET", "/api/v1/extensions/instances/:id/ui/start");

/// Which routes a line of [`OWNER_ONLY_ROUTES`] covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerOnlyScope {
    /// Every method of every route whose pattern is this one or starts with it and a `/`, so
    /// that a route added later under it is the owner's without anyone remembering.
    Under(&'static str),
    /// This method of this one pattern.
    Route {
        method: &'static str,
        pattern: &'static str,
    },
}

/// A route that changes the server itself, and why only its owner may use it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnerOnlyRoute {
    pub scope: OwnerOnlyScope,
    pub reason: &'static str,
}

/// Every route that only the server's owner may use (see `crate::http::owner`). A route on the
/// open list is never owner-only: the open list is decided first.
pub const OWNER_ONLY_ROUTES: &[OwnerOnlyRoute] = &[
    OwnerOnlyRoute {
        scope: OwnerOnlyScope::Under("/api/v1/extensions"),
        reason: "add-ons run programs on the server; their reads give stored settings, logs and \
                 the download programs' own pages",
    },
    OwnerOnlyRoute {
        scope: OwnerOnlyScope::Route {
            method: "POST",
            pattern: "/api/v1/extension-setup/retry",
        },
        reason: "it runs the add-ons' set-up again",
    },
    OwnerOnlyRoute {
        scope: OwnerOnlyScope::Under("/api/v1/network/protection"),
        reason: "it decides how the server's downloads reach the internet",
    },
    OwnerOnlyRoute {
        scope: OwnerOnlyScope::Route {
            method: "DELETE",
            pattern: "/api/v1/library/items/:id",
        },
        reason: "it removes a title from the library for everyone",
    },
    OwnerOnlyRoute {
        scope: OwnerOnlyScope::Route {
            method: "DELETE",
            pattern: "/api/v1/library/episodes/:id",
        },
        reason: "it removes an episode from the library for everyone",
    },
    OwnerOnlyRoute {
        scope: OwnerOnlyScope::Route {
            method: "POST",
            pattern: "/api/v1/library/items/:id/restore-blocked-episodes",
        },
        reason: "it undoes the owner's removal of episodes",
    },
    OwnerOnlyRoute {
        scope: OwnerOnlyScope::Route {
            method: "POST",
            pattern: "/api/v1/library/episodes/:id/restore",
        },
        reason: "it undoes the owner's removal of an episode",
    },
];

pub fn is_open(method: &Method, pattern: &str) -> bool {
    // HEAD goes with GET (see the top of this file).
    let method = if method == Method::HEAD {
        "GET"
    } else {
        method.as_str()
    };
    OPEN_ROUTES
        .iter()
        .any(|route| route.method == method && route.pattern == pattern)
}

pub fn is_owner_only(method: &Method, pattern: &str) -> bool {
    !is_open(method, pattern)
        && OWNER_ONLY_ROUTES.iter().any(|route| match route.scope {
            OwnerOnlyScope::Under(prefix) => pattern
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/')),
            OwnerOnlyScope::Route {
                method: route_method,
                pattern: route_pattern,
            } => route_method == method.as_str() && route_pattern == pattern,
        })
}

pub fn takes_address_token(method: &Method, pattern: &str) -> bool {
    ADDRESS_TOKEN_ROUTE.0 == method.as_str() && ADDRESS_TOKEN_ROUTE.1 == pattern
}

/// Put on every route with `route_layer`. It runs before the route's own extractors and before
/// any body is read; the principal it loads is handed on in the request's extensions, where
/// `CurrentUser` and `CurrentPrincipal` take it.
pub(crate) async fn require_sign_in(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let pattern = request
        .extensions()
        .get::<MatchedPath>()
        .map(|matched| matched.as_str().to_owned());
    if pattern
        .as_deref()
        .is_some_and(|pattern| is_open(request.method(), pattern))
    {
        return next.run(request).await;
    }
    let (mut parts, body) = request.into_parts();
    match CurrentPrincipal::load_strict(&parts, &state).await {
        Ok(principal) => {
            // After the sign-in: a route that changes the server itself is for its owner alone.
            if pattern
                .as_deref()
                .is_some_and(|pattern| is_owner_only(&parts.method, pattern))
            {
                if let Err(error) =
                    crate::http::owner::require_server_owner(&state, &principal).await
                {
                    return not_kept(error.into_response());
                }
            }
            parts.extensions.insert(principal);
            next.run(Request::from_parts(parts, body)).await
        }
        Err(error) => {
            let response = if pattern
                .as_deref()
                .is_some_and(|pattern| pattern.starts_with("/api/v1/live/"))
            {
                // Live's routes answer in Live's own envelope, as their extractors do.
                crate::http::handlers::live::catalog::LiveHttpRejection::from_auth_error(error)
                    .into_response()
            } else {
                error.into_response()
            };
            not_kept(response)
        }
    }
}

/// A refusal is never kept by a cache; the shop's routes promise this on every answer.
fn not_kept(mut response: Response) -> Response {
    response
        .headers_mut()
        .entry(header::CACHE_CONTROL)
        .or_insert(HeaderValue::from_static("no-store, private"));
    response
        .headers_mut()
        .entry(header::PRAGMA)
        .or_insert(HeaderValue::from_static("no-cache"));
    response
}
