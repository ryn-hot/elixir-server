use axum::{
    body::Body,
    extract::Request,
    http::{HeaderName, HeaderValue, Method, Uri, header},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use uuid::Uuid;

use crate::{
    http::error::{ApiError, ApiResult},
    state::AppState,
};

pub(super) use super::wire::route_allowed;
use super::wire::{Lane, RelayRequest};

/// Only the in-process home connector can insert this extension. Inbound HTTP
/// headers never select relay policy.
#[derive(Clone)]
pub struct RelayTransport {
    pub(crate) grant_id: Uuid,
    pub(crate) max_bitrate_bps: i64,
}

pub(crate) fn request_for_origin(
    request: RelayRequest,
    lane: Lane,
    grant_id: Uuid,
    max_bitrate_bps: i64,
) -> ApiResult<Request> {
    let method = Method::from_bytes(request.method.as_bytes())
        .map_err(|_| ApiError::bad_request("invalid remote request method"))?;
    let uri: Uri = request
        .path
        .parse()
        .map_err(|_| ApiError::bad_request("invalid remote request path"))?;
    if uri.scheme().is_some()
        || uri.authority().is_some()
        || !uri.path().starts_with('/')
        || uri.path().starts_with("//")
        || uri.path().bytes().any(|byte| matches!(byte, b'%' | b'\\'))
        || !route_allowed(lane, &method, uri.path())
    {
        return Err(ApiError::forbidden(
            "operation is unavailable through remote access",
        ));
    }
    let body = URL_SAFE_NO_PAD
        .decode(request.body.as_bytes())
        .map_err(|_| ApiError::bad_request("invalid remote request body"))?;
    let mut result = Request::new(Body::from(body));
    *result.method_mut() = method;
    *result.uri_mut() = uri;
    for (name, value) in request.headers {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| ApiError::bad_request("invalid remote request header"))?;
        if matches!(
            name,
            header::AUTHORIZATION
                | header::CONTENT_TYPE
                | header::ACCEPT
                | header::RANGE
                | header::IF_RANGE
                | header::IF_NONE_MATCH
                | header::IF_MODIFIED_SINCE
        ) {
            let value = HeaderValue::from_str(&value)
                .map_err(|_| ApiError::bad_request("invalid remote request header value"))?;
            if result.headers_mut().insert(name, value).is_some() {
                return Err(ApiError::bad_request("duplicate remote request header"));
            }
        }
    }
    result.extensions_mut().insert(RelayTransport {
        grant_id,
        max_bitrate_bps,
    });
    Ok(result)
}

/// A player must negotiate the relay bitrate and transport policy before
/// reusing a stream. An active LAN or direct WAN playback URL cannot enter here.
pub(crate) async fn require_relay_stream(
    state: &AppState,
    uri: &Uri,
    grant: Uuid,
) -> ApiResult<()> {
    if !uri.path().starts_with("/stream/") && !uri.path().starts_with("/sessions/") {
        return Ok(());
    }
    let token = uri
        .query()
        .and_then(|query| {
            let mut origin = reqwest::Url::parse("https://localhost/").ok()?;
            origin.set_query(Some(query));
            let mut tokens = origin.query_pairs().filter(|(name, _)| name == "session");
            let token = tokens.next()?.1.into_owned();
            tokens.next().is_none().then_some(token)
        })
        .filter(|value| value.len() <= 160)
        .ok_or_else(|| ApiError::forbidden("start a new playback session for relay"))?;
    let active: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM playback_sessions WHERE token = $1 AND relay_grant_id = $2",
    )
    .bind(token)
    .bind(grant.to_string())
    .fetch_one(&state.db_pool)
    .await
    .map_err(|_| ApiError::internal("playback authorization unavailable"))?;
    if active != 1 {
        return Err(ApiError::forbidden(
            "start a new playback session for relay",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_routes_are_method_specific_and_forward_only_safe_headers() {
        let request = |method: &str, path: &str| RelayRequest {
            id: Uuid::new_v4(),
            issued_at: 1,
            method: method.into(),
            path: path.into(),
            headers: vec![
                ("range".into(), "bytes=10-20".into()),
                ("x-forwarded-proto".into(), "https".into()),
                ("cookie".into(), "elixir_access=untrusted".into()),
            ],
            body: String::new(),
        };
        let grant = Uuid::new_v4();
        let allowed = request_for_origin(
            request("GET", "/stream/direct/payload?session=abc"),
            Lane::Paid,
            grant,
            1_000_000,
        )
        .unwrap();
        assert_eq!(allowed.headers().get(header::RANGE).unwrap(), "bytes=10-20");
        assert_eq!(allowed.headers().len(), 1);
        for path in [
            "https://another-host/stream/direct/payload",
            "//another-host/stream/direct/payload",
            "/api/v1/library/items/%2e%2e",
            "/api/v1/network/protection",
        ] {
            assert!(request_for_origin(request("GET", path), Lane::Paid, grant, 1).is_err());
        }
        assert!(
            request_for_origin(
                request("POST", "/api/v1/library/items/x"),
                Lane::Paid,
                grant,
                1
            )
            .is_err()
        );
        assert!(
            request_for_origin(request("GET", "/stream/direct/x"), Lane::Control, grant, 1)
                .is_err()
        );
    }
}
