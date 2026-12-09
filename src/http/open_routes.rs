//! The one place that says which routes answer without a sign-in, and which answers other sites.
//!
//! `require_sign_in` runs for every route of the router (`sign_in_layer`, at the end, calls it).
//! It decides by the pattern of the route that matched and the method, never by the text of the
//! address, so this list and the router cannot disagree. A pair that is not written here needs a
//! sign-in that the database still knows: the token, then its session, the membership and the
//! profile. A method that is not written here for an open pattern is not open, but for HEAD, which
//! goes with GET (answered from the GET handler without the body, so a monitor's `HEAD /health`
//! works as before), and for a browser's question on `OTHER_SITES_ROUTE`, answered at the end.

use axum::{
    extract::{MatchedPath, Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};

use crate::{
    auth::home_profiles::{HomeRole, ProfileType},
    http::{auth::CurrentPrincipal, error::ApiError},
    state::AppState,
};

/// A route that answers without a sign-in, and why.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenRoute {
    pub method: &'static str,
    pub pattern: &'static str,
    pub reason: &'static str,
}

/// Every route whose handler answers without a sign-in. No other handler does.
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
        method: "GET",
        pattern: "/api/v1/remote-access/probe",
        reason: "an outside observer verifies a fresh challenge for an advertised endpoint",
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

/// Run for every route by `sign_in_layer`. It runs before the route's own extractors and before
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
    let mut signed_in_artwork = false;
    if pattern
        .as_deref()
        .is_some_and(|pattern| is_open(request.method(), pattern))
    {
        if pattern.as_deref() == Some("/api/v1/artwork/:id") {
            match crate::family::enforcement_active(&state).await {
                Ok(false) => return next.run(request).await,
                Ok(true) => signed_in_artwork = true,
                Err(error) => return not_kept(error.into_response()),
            }
        } else {
            return next.run(request).await;
        }
    }
    let (mut parts, body) = request.into_parts();
    match CurrentPrincipal::load_strict(&parts, &state).await {
        Ok(principal) => {
            let playback_only = principal.family_limited();
            let household_viewer = !playback_only
                && (principal.role == HomeRole::Viewer
                    || principal.profile_type == ProfileType::Managed);
            let scoped_viewer = if household_viewer {
                match crate::family::enforcement_active(&state).await {
                    Ok(active) => active,
                    Err(error) => return not_kept(error.into_response()),
                }
            } else {
                false
            };
            // A pre-existing viewer can retain an independent Live grant. Its
            // Live endpoints still apply the existing provider authorization.
            let legacy_live = scoped_viewer
                && pattern
                    .as_deref()
                    .is_some_and(|path| path.starts_with("/api/v1/live/"));
            if playback_only || (scoped_viewer && !legacy_live) {
                if !pattern
                    .as_deref()
                    .is_some_and(|pattern| family_route(&parts.method, pattern))
                {
                    return not_kept(
                        ApiError::forbidden("this profile has access to shared video only")
                            .into_response(),
                    );
                }
                if !matches!(parts.method, Method::GET | Method::HEAD)
                    && let Err(error) = super::handlers::marketplace::validate_mutation_transport(
                        &state.auth_service,
                        principal.transport,
                        principal.account_session_id,
                        principal.csrf_revision,
                        &parts.headers,
                    )
                {
                    return not_kept(error.into_response());
                }
            }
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
            let response = next.run(Request::from_parts(parts, body)).await;
            if signed_in_artwork {
                not_kept(response)
            } else {
                response
            }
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

// Family and invite-only accounts share local video. An existing management
// handler using CurrentUser alone must still be inaccessible to this principal.
// Each listed catalog and playback read also applies resource-level authorization.
fn family_route(method: &Method, pattern: &str) -> bool {
    match *method {
        Method::GET | Method::HEAD => matches!(
            pattern,
            "/api/v1/auth/session"
                | "/api/v1/remote-access/status"
                | "/api/v1/remote-access/devices"
                | "/api/v1/profiles"
                | "/api/v1/libraries"
                | "/api/v1/libraries/:id/folder-roots"
                | "/api/v1/library/items"
                | "/api/v1/library/browse"
                | "/api/v1/library/collections"
                | "/api/v1/library/collections/:id"
                | "/api/v1/library/collections/:id/items"
                | "/api/v1/playlists"
                | "/api/v1/playlists/:id"
                | "/api/v1/playlists/:id/entries"
                | "/api/v1/items/:item_type/:item_id/my-rating"
                | "/api/v1/library/discover"
                | "/api/v1/library/discover/genres"
                | "/api/v1/library/recommendation-rows"
                | "/api/v1/watchlist"
                | "/api/v1/library/folders"
                | "/api/v1/library/items/:id"
                | "/api/v1/library/series/:id/seasons"
                | "/api/v1/library/seasons/:id"
                | "/api/v1/library/seasons/:id/episodes"
                | "/api/v1/library/episodes/:id"
                | "/api/v1/artwork/:id"
                | "/api/v1/library/metadata-artwork/:id"
                | "/api/v1/items/:item_type/:item_id/segments"
                | "/api/v1/items/:item_type/:item_id/watch-state"
                | "/api/v1/profile/playback"
                | "/api/v1/profile/playback-interactions"
                | "/api/v1/sessions/:id"
                | "/api/v1/sessions/:id/resume"
                | "/api/v1/sessions/:id/subtitle-tracks"
                | "/api/v1/sessions/:id/subtitles/timing/:job_id"
                | "/api/v1/sessions/:id/subtitle-files/:asset_id"
                | "/api/v1/sessions/:id/timeline-previews"
                | "/api/v1/sessions/:id/timeline-previews/:revision/:page"
                | "/api/v1/sessions/:id/poll"
                | "/stream/direct/:id"
                | "/stream/subtitle/:id/:subtitle_id"
                | "/sessions/:id/master.m3u8"
                | "/sessions/:id/:segment"
        ),
        Method::POST => matches!(
            pattern,
            "/api/v1/auth/logout"
                | "/api/v1/remote-access/pair"
                | "/api/v1/profiles/:id/select"
                | "/api/v1/sharing/invites/accept"
                | "/api/v1/items/:item_type/:item_id/watch-state/watched"
                | "/api/v1/items/:item_type/:item_id/watch-state/unwatched"
                | "/api/v1/items/:item_type/:item_id/watch-state/reset"
                | "/api/v1/playlists"
                | "/api/v1/playlists/:id/entries"
                | "/api/v1/watchlist/entries"
                | "/api/v1/play"
                | "/api/v1/sessions/:id/seek"
                | "/api/v1/sessions/:id/subtitles/select"
                | "/api/v1/sessions/:id/subtitles/search"
                | "/api/v1/sessions/:id/subtitles/download"
                | "/api/v1/sessions/:id/subtitles/timing"
                | "/api/v1/sessions/:id/subtitles/timing/:job_id/apply"
                | "/api/v1/sessions/:id/heartbeat"
                | "/api/v1/sessions/:id/progress"
                | "/api/v1/sessions/:id/end"
        ),
        Method::PUT => matches!(
            pattern,
            "/api/v1/profile/playback-interactions" | "/api/v1/items/:item_type/:item_id/my-rating"
        ),
        Method::PATCH => matches!(pattern, "/api/v1/playlists/:id" | "/api/v1/playlists/:id/entries/:entry_id"),
        Method::DELETE => matches!(
            pattern,
            "/api/v1/remote-access/devices/:id"
                | "/api/v1/sessions/:id/subtitles/timing/:job_id"
                | "/api/v1/playlists/:id"
                | "/api/v1/playlists/:id/entries/:entry_id"
                | "/api/v1/items/:item_type/:item_id/my-rating"
                | "/api/v1/watchlist/entries/:id"
        ),
        _ => false,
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

/// The one route a page of another site may call from a browser: the callback of an add-on's
/// account set-up. The account service's own page posts the person's account values to it, and
/// a browser lets a page of another site do that, and read whether it worked, only when the
/// server says so. The one-time code in the address stays the only proof. Nothing of this
/// server's goes with such a call: the answer names every site (`*`), and by the browsers' rule
/// such an answer is never given to a call that carries a cookie; and the browser's question is
/// answered with `content-type` as the only header the call may name, so not `Authorization`.
/// The pattern must not get an OPTIONS handler of its own: the question is answered before it.
pub const OTHER_SITES_ROUTE: (&str, &str) =
    ("POST", "/api/v1/extensions/account-setup/complete/:token");

/// The one request header such a call may name: it posts JSON.
const OTHER_SITES_HEADERS: &str = "content-type";

pub fn answers_other_sites(method: &Method, pattern: &str) -> bool {
    OTHER_SITES_ROUTE.0 == method.as_str() && OTHER_SITES_ROUTE.1 == pattern
}

/// The question a browser asks before such a call (a CORS preflight): OPTIONS on the same
/// pattern, naming the method it means to send.
fn asks_for_other_sites(request: &Request, pattern: &str) -> bool {
    request.method() == Method::OPTIONS
        && OTHER_SITES_ROUTE.1 == pattern
        && request
            .headers()
            .contains_key(header::ACCESS_CONTROL_REQUEST_METHOD)
}

/// Put on every route with `route_layer` (see `router` in this module's parent). It is
/// `require_sign_in` for every request, with two additions for [`OTHER_SITES_ROUTE`] alone: the
/// browser's question before a call from another site's page is answered here, without a
/// sign-in and without any handler; and whatever that route then answers, a success or a
/// refusal, says that a page of another site may read it. No other route's answer carries such
/// a header. (An address that matches no route is answered by the router itself, before this
/// runs, and so without the header.)
pub async fn sign_in_layer(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let pattern = request
        .extensions()
        .get::<MatchedPath>()
        .map(|matched| matched.as_str().to_owned())
        .unwrap_or_default();
    if asks_for_other_sites(&request, &pattern) {
        return (
            StatusCode::NO_CONTENT,
            [
                (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
                (header::ACCESS_CONTROL_ALLOW_METHODS, OTHER_SITES_ROUTE.0),
                (header::ACCESS_CONTROL_ALLOW_HEADERS, OTHER_SITES_HEADERS),
            ],
        )
            .into_response();
    }
    let other_sites = answers_other_sites(request.method(), &pattern);
    let mut response = require_sign_in(State(state), request, next).await;
    if other_sites {
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
    }
    response
}
