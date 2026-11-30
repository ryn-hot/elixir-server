//! The server's doors (stage 1): every route asks for a sign-in the database still knows, except
//! a short written list. These tests build the server's own router on a database in memory and
//! make their accounts and sign-ins through the routes, as a person would.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::{self, Body},
    http::{Request, Response, StatusCode},
};
use base64::{Engine as _, engine::general_purpose};
use elixir_server::{
    artwork::ArtworkService,
    auth::AuthService,
    config::{
        AuthConfig, ClassifierConfig, DatabaseConfig, LibraryConfig, RunEnvironment, SecretsConfig,
        ServerConfig, Settings, SignupMode, TelemetryConfig,
    },
    db::Database,
    extensions::ExtensionManager,
    http::{handlers::control::RegisterServerRequest, open_routes, router},
    library::LinkerService,
    metadata::MetadataService,
    secrets::SecretsManager,
    state::AppState,
};
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

const PASSWORD: &str = "doors-fixture-password";

fn settings() -> Settings {
    Settings {
        environment: RunEnvironment::Development,
        server: ServerConfig::default(),
        database: DatabaseConfig {
            // A database in memory of this test's own: no file is made.
            url: format!("sqlite:file:server-doors-{}?mode=memory&cache=shared", Uuid::new_v4()),
            max_connections: 1,
            connect_timeout_seconds: 5,
        },
        library: LibraryConfig::default(),
        extensions: elixir_server::config::ExtensionsConfig::default(),
        auth: AuthConfig {
            // A key made for this test alone; never shown.
            access_token_secret: format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple()),
            signup: SignupMode::Open,
            ..AuthConfig::default()
        },
        secrets: SecretsConfig {
            master_key: Some(general_purpose::STANDARD.encode([7u8; 32])),
        },
        telemetry: TelemetryConfig::default(),
        metadata: elixir_server::config::MetadataConfig::default(),
        classifier: ClassifierConfig::default(),
        playback: elixir_server::config::PlaybackConfig::default(),
        media_interactions: elixir_server::config::MediaInteractionsConfig::default(),
        marketplace: elixir_server::config::MarketplaceConfig::default(),
        live: elixir_server::live::config::LiveConfig::default(),
        network: elixir_server::config::NetworkConfig::default(),
    }
}

async fn server_with(settings: Settings) -> Result<(AppState, Router)> {
    let (state, app, _database) = server_with_database(settings).await?;
    Ok((state, app))
}

/// The same server, with the database handle the shop's local set-up command takes.
async fn server_with_database(settings: Settings) -> Result<(AppState, Router, Database)> {
    let database = Database::connect(&settings.database).await?;
    database.run_migrations().await?;
    let auth_service = AuthService::new(settings.auth.clone())?;
    let metadata = MetadataService::new(elixir_server::config::MetadataConfig::default())?;
    let linkers = LinkerService::new(settings.classifier.clone())?;
    let artwork = ArtworkService::new(
        settings.library.artwork_cache_dir.clone(),
        settings.metadata.request_timeout_seconds,
    )?;
    let secrets = SecretsManager::from_settings(&settings)?;
    let state = AppState::new(
        settings,
        database.clone(),
        auth_service,
        ExtensionManager::new(),
        metadata,
        linkers,
        artwork,
        secrets,
    );
    let app = router(state.clone());
    Ok((state, app, database))
}

async fn server() -> Result<(AppState, Router)> {
    server_with(settings()).await
}

async fn send(app: &Router, request: Request<Body>) -> Result<Response<Body>> {
    Ok(app.clone().oneshot(request).await?)
}

async fn json_of(response: Response<Body>) -> Result<Value> {
    let bytes = body::to_bytes(response.into_body(), 1 << 20).await?;
    Ok(serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

fn post_json(uri: &str, value: Value) -> Result<Request<Body>> {
    Ok(Request::post(uri)
        .header("content-type", "application/json")
        .body(Body::from(value.to_string()))?)
}

fn get_signed_in(uri: &str, token: &str) -> Result<Request<Body>> {
    Ok(Request::get(uri)
        .header("authorization", format!("Bearer {token}"))
        .body(Body::empty())?)
}

/// Makes an account through the sign-up route and returns its email and access token.
async fn sign_up(app: &Router) -> Result<(String, String)> {
    let email = format!("doors-{}@example.test", Uuid::new_v4());
    let response = send(
        app,
        post_json(
            "/api/v1/auth/signup",
            json!({"email": email, "password": PASSWORD}),
        )?,
    )
    .await?;
    ensure!(
        response.status().is_success(),
        "sign-up was refused: {}",
        response.status()
    );
    let tokens = json_of(response).await?;
    let token = tokens["access_token"]
        .as_str()
        .context("the sign-up answer has an access token")?
        .to_owned();
    Ok((email, token))
}

async fn user_id_of(state: &AppState, email: &str) -> Result<Uuid> {
    let id: String = sqlx::query_scalar("SELECT id FROM users WHERE email = $1")
        .bind(email)
        .fetch_one(&state.db_pool)
        .await?;
    Ok(Uuid::parse_str(&id)?)
}

/// Every `.route("pattern", methods...)` in a piece of the router's own source.
fn routes_in(source: &str, into: &mut BTreeMap<String, BTreeSet<String>>) {
    let method_names = ["get", "post", "put", "patch", "delete", "head", "any"];
    let bytes = source.as_bytes();
    let mut from = 0;
    while let Some(offset) = source[from..].find(".route(") {
        let start = from + offset + ".route(".len();
        let mut depth = 1;
        let mut index = start;
        while depth > 0 {
            match bytes[index] {
                b'(' => depth += 1,
                b')' => depth -= 1,
                b'"' => {
                    index += 1;
                    while bytes[index] != b'"' {
                        index += 1;
                    }
                }
                _ => {}
            }
            index += 1;
        }
        let args = &source[start..index - 1];
        let quote = args.find('"').expect("a route names its pattern first");
        let end = quote + 1 + args[quote + 1..].find('"').expect("the pattern ends");
        let pattern = args[quote + 1..end].to_owned();
        let methods = into.entry(pattern).or_default();
        for name in method_names {
            let call = format!("{name}(");
            let mut at = 0;
            while let Some(found) = args[at..].find(&call) {
                let position = at + found;
                let before = args[..position].chars().last();
                if !before.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_') {
                    methods.insert(name.to_ascii_uppercase());
                }
                at = position + call.len();
            }
        }
        from = index;
    }
}

/// The router's routes, read from the files the router is built from.
fn every_route() -> BTreeMap<String, BTreeSet<String>> {
    let mut routes = BTreeMap::new();
    let http = include_str!("../src/http/mod.rs");
    let http = &http[..http.find("#[cfg(test)]").expect("the router file has its tests last")];
    routes_in(http, &mut routes);
    routes_in(include_str!("../src/live/mod.rs"), &mut routes);
    let shop = include_str!("../src/http/handlers/marketplace/installation.rs");
    let start = shop
        .find("fn installation_read_routes")
        .expect("the shop's read routes");
    // The route after this mark is built only with a cargo feature these tests do not turn on.
    let end = start
        + shop[start..]
            .find("#[cfg(feature = \"private-test-network\")]")
            .expect("the shop's feature route");
    routes_in(&shop[start..end], &mut routes);
    routes
}

fn concrete(pattern: &str) -> String {
    pattern
        .split('/')
        .map(|part| {
            if part.starts_with(':') {
                Uuid::new_v4().to_string()
            } else if part.starts_with('*') {
                "x".to_owned()
            } else {
                part.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

const WALKED_METHODS: [&str; 5] = ["GET", "POST", "PUT", "PATCH", "DELETE"];

/// The open list exactly as the specification writes it.
const SPEC_OPEN: [(&str, &str); 12] = [
    ("GET", "/health"),
    ("GET", "/api/v1/health"),
    ("POST", "/api/v1/auth/login"),
    ("POST", "/api/v1/auth/signup"),
    ("POST", "/api/v1/auth/refresh"),
    ("POST", "/api/v1/auth/reset/start"),
    ("POST", "/api/v1/auth/reset/complete"),
    ("POST", "/api/v1/extensions/account-setup/complete/:token"),
    (
        "GET",
        "/api/v1/live/sessions/:session_id/delivery/hls/manifest.m3u8",
    ),
    (
        "GET",
        "/api/v1/live/sessions/:session_id/delivery/hls/resources/:resource_id",
    ),
    ("GET", "/api/v1/live/sessions/:session_id/delivery/stream"),
    ("GET", "/api/v1/artwork/:id"),
];

#[tokio::test]
async fn doors_every_route_of_the_router_refuses_a_request_without_a_sign_in_but_the_open_list()
-> Result<()> {
    let routes = every_route();
    // Counted on 2026-11-29: 211 patterns and 241 method-and-path pairs (the 3 add-on page
    // routes that take every method counted once each). A slip in reading the sources cannot
    // make this test pass on fewer.
    let pairs: usize = routes.values().map(BTreeSet::len).sum();
    assert!(routes.len() >= 211, "only {} patterns found", routes.len());
    assert!(pairs >= 241, "only {pairs} method-and-path pairs found");

    let written: BTreeSet<(&str, &str)> = open_routes::OPEN_ROUTES
        .iter()
        .map(|route| (route.method, route.pattern))
        .collect();
    assert_eq!(written, SPEC_OPEN.into_iter().collect::<BTreeSet<_>>());
    for open in SPEC_OPEN {
        assert!(
            routes.contains_key(open.1),
            "the open route {open:?} is a route of the router"
        );
    }

    let (mut state, _) = server().await?;
    // Mount the shop's management routes too, as its own tests do (the files are named, never
    // read).
    let mut settings = state.settings.as_ref().clone();
    settings.marketplace.installation_management = true;
    settings.marketplace.startup_file = Some("/local/not-read/startup.json".into());
    settings.marketplace.installed_startup_file = Some("/local/not-read/installed.json".into());
    state.settings = std::sync::Arc::new(settings);
    let app = router(state.clone());

    let mut wrong = Vec::new();
    for pattern in routes.keys() {
        let uri = concrete(pattern);
        for method in WALKED_METHODS {
            let request = Request::builder()
                .method(method)
                .uri(&uri)
                .header("content-type", "application/json")
                .body(Body::from("{}"))?;
            let response = send(&app, request).await?;
            let status = response.status();
            let open = SPEC_OPEN.contains(&(method, pattern.as_str()));
            if open {
                if status == StatusCode::UNAUTHORIZED {
                    wrong.push(format!("{method} {pattern}: open, but 401"));
                }
            } else if status != StatusCode::UNAUTHORIZED {
                wrong.push(format!("{method} {pattern}: {status} without a sign-in"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[tokio::test]
async fn doors_the_open_list_is_answered_by_its_handlers_without_a_sign_in() -> Result<()> {
    let (_state, app) = server().await?;
    let session = Uuid::new_v4();
    let requests: Vec<(&str, Request<Body>)> = vec![
        ("GET /health", Request::get("/health").body(Body::empty())?),
        (
            "GET /api/v1/health",
            Request::get("/api/v1/health").body(Body::empty())?,
        ),
        (
            "POST login",
            post_json("/api/v1/auth/login", json!({"email": "", "password": ""}))?,
        ),
        ("POST signup", post_json("/api/v1/auth/signup", json!({}))?),
        ("POST refresh", post_json("/api/v1/auth/refresh", json!({}))?),
        (
            "POST reset start",
            post_json("/api/v1/auth/reset/start", json!({"email": ""}))?,
        ),
        (
            "POST reset complete",
            post_json(
                "/api/v1/auth/reset/complete",
                json!({"token": "x", "new_password": "short"}),
            )?,
        ),
        (
            "POST account setup complete",
            post_json(
                "/api/v1/extensions/account-setup/complete/short",
                json!({"values": {}}),
            )?,
        ),
        (
            "GET Live manifest",
            Request::get(format!(
                "/api/v1/live/sessions/{session}/delivery/hls/manifest.m3u8"
            ))
            .body(Body::empty())?,
        ),
        (
            "GET Live resource",
            Request::get(format!(
                "/api/v1/live/sessions/{session}/delivery/hls/resources/{}",
                Uuid::new_v4()
            ))
            .body(Body::empty())?,
        ),
        (
            "GET Live stream",
            Request::get(format!("/api/v1/live/sessions/{session}/delivery/stream"))
                .body(Body::empty())?,
        ),
        (
            "GET artwork",
            Request::get(format!("/api/v1/artwork/{}", Uuid::new_v4())).body(Body::empty())?,
        ),
    ];
    for (name, request) in requests {
        let status = send(&app, request).await?.status();
        assert_ne!(status, StatusCode::UNAUTHORIZED, "{name}");
    }
    let health = send(&app, Request::get("/health").body(Body::empty())?).await?;
    assert_eq!(health.status(), StatusCode::OK);
    // A method not on the list for an open pattern is not open.
    let get_login = send(&app, Request::get("/api/v1/auth/login").body(Body::empty())?).await?;
    assert_eq!(get_login.status(), StatusCode::UNAUTHORIZED);
    // But HEAD goes with GET: it is the same answer without the body.
    for uri in ["/health", "/api/v1/health"] {
        let head = send(&app, Request::head(uri).body(Body::empty())?).await?;
        assert_eq!(head.status(), StatusCode::OK, "HEAD {uri}");
        let bytes = body::to_bytes(head.into_body(), 1 << 20).await?;
        assert!(bytes.is_empty(), "HEAD {uri} carries no body");
    }
    let head_artwork = send(
        &app,
        Request::head(format!("/api/v1/artwork/{}", Uuid::new_v4())).body(Body::empty())?,
    )
    .await?;
    assert_ne!(head_artwork.status(), StatusCode::UNAUTHORIZED);
    // And only there: HEAD on a closed route, and on an open POST route, is refused.
    for uri in ["/api/v1/settings", "/api/v1/auth/login"] {
        let head = send(&app, Request::head(uri).body(Body::empty())?).await?;
        assert_eq!(head.status(), StatusCode::UNAUTHORIZED, "HEAD {uri}");
    }
    Ok(())
}

#[tokio::test]
async fn doors_a_refusal_keeps_the_error_shape_and_a_sign_in_passes() -> Result<()> {
    let (_state, app) = server().await?;
    let refused = send(
        &app,
        Request::get("/api/v1/me/servers").body(Body::empty())?,
    )
    .await?;
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(refused.headers()["cache-control"], "no-store, private");
    let body = json_of(refused).await?;
    assert_eq!(body["code"], "unauthorized");
    assert!(body["message"].is_string());

    let (_email, token) = sign_up(&app).await?;
    let passed = send(&app, get_signed_in("/api/v1/me/servers", &token)?).await?;
    assert_eq!(passed.status(), StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn doors_a_sign_in_ended_by_signing_out_is_refused() -> Result<()> {
    let (_state, app) = server().await?;
    let (_email, token) = sign_up(&app).await?;
    let before = send(&app, get_signed_in("/api/v1/me/servers", &token)?).await?;
    assert_eq!(before.status(), StatusCode::OK);

    let logout = send(
        &app,
        Request::post("/api/v1/auth/logout")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(Body::from("{}"))?,
    )
    .await?;
    assert_eq!(logout.status(), StatusCode::OK);

    let after = send(&app, get_signed_in("/api/v1/me/servers", &token)?).await?;
    assert_eq!(after.status(), StatusCode::UNAUTHORIZED);
    Ok(())
}

#[tokio::test]
async fn doors_a_sign_in_ended_by_a_finished_password_reset_is_refused() -> Result<()> {
    let (state, app) = server().await?;
    let (email, token) = sign_up(&app).await?;
    let before = send(&app, get_signed_in("/api/v1/me/servers", &token)?).await?;
    assert_eq!(before.status(), StatusCode::OK);

    let issued = elixir_server::auth::password_reset::issue_password_reset_code(
        &state.db_pool,
        &state.auth_service,
        &email,
    )
    .await?
    .context("a reset code for the account")?;
    let reset = send(
        &app,
        post_json(
            "/api/v1/auth/reset/complete",
            json!({"token": issued.code.display(), "new_password": "a-new-fixture-password"}),
        )?,
    )
    .await?;
    assert!(reset.status().is_success(), "{}", reset.status());

    let after = send(&app, get_signed_in("/api/v1/me/servers", &token)?).await?;
    assert_eq!(after.status(), StatusCode::UNAUTHORIZED);
    Ok(())
}

#[tokio::test]
async fn doors_a_correctly_signed_token_for_a_session_that_never_existed_is_refused() -> Result<()>
{
    let (state, app) = server().await?;
    let (email, _token) = sign_up(&app).await?;
    let user_id = user_id_of(&state, &email).await?;
    let (made_up, _) = state
        .auth_service
        .sign_access_token(user_id, Uuid::new_v4())?;
    assert!(state.auth_service.verify_access_token(&made_up).is_ok());

    for uri in ["/api/v1/me/servers", "/api/v1/library/items", "/api/v1/settings"] {
        let response = send(&app, get_signed_in(uri, &made_up)?).await?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{uri}");
    }
    Ok(())
}

#[tokio::test]
async fn doors_a_sign_in_in_the_address_is_refused_but_on_the_add_on_page_start() -> Result<()> {
    let (_state, app) = server().await?;
    let (_email, token) = sign_up(&app).await?;
    for key in ["token", "access_token"] {
        let response = send(
            &app,
            Request::get(format!("/api/v1/me/servers?{key}={token}")).body(Body::empty())?,
        )
        .await?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{key}");
    }
    // A header still counts when the address carries a token too.
    let both = send(
        &app,
        get_signed_in(&format!("/api/v1/me/servers?token={token}"), &token)?,
    )
    .await?;
    assert_eq!(both.status(), StatusCode::OK);

    // The add-on page's start takes it: the instance does not exist, so its handler answers 404.
    let start = send(
        &app,
        Request::get(format!(
            "/api/v1/extensions/instances/{}/ui/start?token={token}",
            Uuid::new_v4()
        ))
        .body(Body::empty())?,
    )
    .await?;
    assert_eq!(start.status(), StatusCode::NOT_FOUND);
    let start_without = send(
        &app,
        Request::get(format!(
            "/api/v1/extensions/instances/{}/ui/start",
            Uuid::new_v4()
        ))
        .body(Body::empty())?,
    )
    .await?;
    assert_eq!(start_without.status(), StatusCode::UNAUTHORIZED);
    Ok(())
}

#[tokio::test]
async fn doors_no_answer_carries_the_cors_header() -> Result<()> {
    let (_state, app) = server().await?;
    let (_email, token) = sign_up(&app).await?;
    let origin = "http://elsewhere.example";
    let requests = vec![
        Request::get("/health")
            .header("origin", origin)
            .body(Body::empty())?,
        Request::get("/api/v1/me/servers")
            .header("origin", origin)
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())?,
        Request::options("/api/v1/me/servers")
            .header("origin", origin)
            .header("access-control-request-method", "GET")
            .body(Body::empty())?,
        Request::options("/api/v1/me/servers")
            .header("origin", origin)
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())?,
    ];
    let mut statuses = Vec::new();
    for request in requests {
        let response = send(&app, request).await?;
        assert!(
            response
                .headers()
                .get("access-control-allow-origin")
                .is_none(),
            "{}",
            response.status()
        );
        statuses.push(response.status());
    }
    // OPTIONS gets no special treatment: without a sign-in 401, with one the route's 405.
    assert_eq!(
        statuses,
        [
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::UNAUTHORIZED,
            StatusCode::METHOD_NOT_ALLOWED
        ]
    );
    Ok(())
}

#[tokio::test]
async fn doors_the_servers_own_registration_works_as_a_direct_call() -> Result<()> {
    let (state, app) = server().await?;
    let (email, token) = sign_up(&app).await?;
    let user_id = user_id_of(&state, &email).await?;
    elixir_server::http::handlers::control::register_server(
        &state.db_pool,
        user_id,
        RegisterServerRequest {
            server_id: Some(Uuid::new_v4().to_string()),
            device_name: "Doors test server".to_owned(),
            lan_addresses: vec!["192.0.2.10:44399".to_owned()],
            wan_direct_endpoint: None,
            overlay_endpoint: None,
        },
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error:?}"))?;

    let listed = send(&app, get_signed_in("/api/v1/me/servers", &token)?).await?;
    assert_eq!(listed.status(), StatusCode::OK);
    let servers = json_of(listed).await?;
    let names: Vec<&str> = servers
        .as_array()
        .context("a list")?
        .iter()
        .filter_map(|server| server["device_name"].as_str())
        .collect();
    assert_eq!(names, ["Doors test server"]);

    // The same code refuses what the route refuses.
    let refused = elixir_server::http::handlers::control::register_server(
        &state.db_pool,
        user_id,
        RegisterServerRequest {
            server_id: None,
            device_name: " ".to_owned(),
            lan_addresses: Vec::new(),
            wan_direct_endpoint: None,
            overlay_endpoint: None,
        },
    )
    .await;
    assert!(refused.is_err());
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// S4: what changes the server itself is for the server's owner alone.
// ---------------------------------------------------------------------------------------------

/// A server on a database file in a temporary folder of its own: the shop keeps its tie only on
/// durable storage and refuses a database in memory.
async fn durable_server() -> Result<(tempfile::TempDir, AppState, Router, Database)> {
    let directory = tempfile::tempdir()?;
    let mut settings = settings();
    settings.database.url = format!("sqlite://{}", directory.path().join("doors.sqlite").display());
    settings.database.max_connections = 4;
    let (state, app, database) = server_with_database(settings).await?;
    Ok((directory, state, app, database))
}

/// The shop's own "set-up needed" message (src/http/handlers/marketplace.rs, map_error).
const SHOP_SET_UP_NEEDED: &str =
    "marketplace owner setup is ambiguous; trusted local setup is required";

/// The owner-only list exactly as the specification writes it (S4), written again here so that
/// the table in the code and this list must agree.
fn spec_owner_only(method: &str, pattern: &str) -> bool {
    if pattern == "/api/v1/extensions/account-setup/complete/:token" {
        return false;
    }
    pattern.starts_with("/api/v1/extensions/")
        || pattern == "/api/v1/network/protection"
        || pattern.starts_with("/api/v1/network/protection/")
        || matches!(
            (method, pattern),
            ("POST", "/api/v1/extension-setup/retry")
                | ("DELETE", "/api/v1/library/items/:id")
                | ("DELETE", "/api/v1/library/episodes/:id")
                | ("POST", "/api/v1/library/items/:id/restore-blocked-episodes")
                | ("POST", "/api/v1/library/episodes/:id/restore")
        )
}

fn methods_of(method: &str) -> Vec<&str> {
    if method == "ANY" {
        WALKED_METHODS.to_vec()
    } else {
        vec![method]
    }
}

/// Every owner-only method-and-pattern pair of the router. The first is one whose handler, if
/// it were reached, only answers (a made-up item): a walk that is not refused stops there.
fn owner_only_pairs() -> Vec<(String, String)> {
    let first = ("DELETE".to_owned(), "/api/v1/library/items/:id".to_owned());
    let mut pairs = vec![first.clone()];
    for (pattern, methods) in every_route() {
        for method in &methods {
            for method in methods_of(method) {
                let pair = (method.to_owned(), pattern.clone());
                if spec_owner_only(method, &pattern) && pair != first {
                    pairs.push(pair);
                }
            }
        }
    }
    pairs
}

fn signed_in(method: &str, uri: &str, token: &str, body: Value) -> Result<Request<Body>> {
    Ok(Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))?)
}

async fn home_of(state: &AppState, email: &str) -> Result<Uuid> {
    let user_id = user_id_of(state, email).await?;
    let id: String = sqlx::query_scalar("SELECT id FROM homes WHERE owner_user_id = $1")
        .bind(user_id.to_string())
        .fetch_one(&state.db_pool)
        .await?;
    Ok(Uuid::parse_str(&id)?)
}

/// The shop's tie to one home, made as its local set-up command makes it.
async fn tie_server_to(database: &Database, home: Uuid) -> Result<()> {
    elixir_server::marketplace::preferences::local_setup::bind_initial_home(
        database,
        home,
        Uuid::new_v4(),
    )
    .await?;
    Ok(())
}

async fn assert_owner_only(response: Response<Body>, what: &str) -> Result<()> {
    assert_eq!(response.status(), StatusCode::FORBIDDEN, "{what}");
    assert_eq!(
        json_of(response).await?,
        json!({"code": "owner_only", "message": "Only the person who runs this server can do that."}),
        "{what}"
    );
    Ok(())
}

async fn assert_set_up_needed(response: Response<Body>, what: &str) -> Result<()> {
    assert_eq!(response.status(), StatusCode::CONFLICT, "{what}");
    assert_eq!(
        json_of(response).await?,
        json!({"code": "conflict", "message": SHOP_SET_UP_NEEDED}),
        "{what}"
    );
    Ok(())
}

#[test]
fn doors_the_owner_only_table_is_the_specifications_list_and_covers_routes_added_later() {
    use axum::http::Method;
    let mut owner_only = 0;
    for (pattern, methods) in every_route() {
        for method in &methods {
            for method in methods_of(method) {
                let parsed = Method::from_bytes(method.as_bytes()).expect("a method");
                let expected = spec_owner_only(method, &pattern);
                assert_eq!(
                    open_routes::is_owner_only(&parsed, &pattern),
                    expected,
                    "{method} {pattern}"
                );
                owner_only += usize::from(expected);
            }
        }
    }
    // Counted on 2026-11-29 from the router's sources: 78 pairs (the 3 add-on page routes that
    // take every method counted for each of the 5 walked methods).
    assert!(owner_only >= 78, "only {owner_only} owner-only pairs");

    // A route added later under the two prefixes is the owner's without anyone remembering.
    for pattern in [
        "/api/v1/extensions/a-later-route/:id",
        "/api/v1/network/protection/a-later-route",
    ] {
        for method in WALKED_METHODS {
            let parsed = Method::from_bytes(method.as_bytes()).expect("a method");
            assert!(open_routes::is_owner_only(&parsed, pattern), "{method} {pattern}");
        }
    }
    // And only those: the same words elsewhere, another method, the open add-on callback.
    for (method, pattern) in [
        ("GET", "/api/v1/library/items/:id"),
        ("GET", "/api/v1/extensionsx"),
        ("GET", "/api/v1/network/protection-later"),
        ("POST", "/api/v1/extensions/account-setup/complete/:token"),
        ("GET", "/api/v1/marketplace/settings"),
    ] {
        let parsed = Method::from_bytes(method.as_bytes()).expect("a method");
        assert!(!open_routes::is_owner_only(&parsed, pattern), "{method} {pattern}");
    }
}

#[tokio::test]
async fn doors_an_account_that_is_not_the_owner_is_refused_on_every_owner_only_route()
-> Result<()> {
    let (_directory, state, app, database) = durable_server().await?;
    let (owner_email, _owner_token) = sign_up(&app).await?;
    let (_other_email, other_token) = sign_up(&app).await?;

    // Two homes and no tie: the shop itself answers "set-up needed".
    let shop = send(
        &app,
        get_signed_in("/api/v1/marketplace/settings", &other_token)?,
    )
    .await?;
    assert_eq!(shop.status(), StatusCode::CONFLICT);
    let shop_body = body::to_bytes(shop.into_body(), 1 << 20).await?;

    let pairs = owner_only_pairs();
    assert!(pairs.len() >= 78, "only {} pairs walked", pairs.len());
    // Byte for byte the shop's answer, on every owner-only route.
    for (method, pattern) in &pairs {
        let response = send(
            &app,
            signed_in(method, &concrete(pattern), &other_token, json!({}))?,
        )
        .await?;
        assert_eq!(
            response.status(),
            StatusCode::CONFLICT,
            "{method} {pattern}"
        );
        let bytes = body::to_bytes(response.into_body(), 1 << 20).await?;
        assert_eq!(bytes, shop_body, "{method} {pattern}");
    }

    // With the tie stored for the first account's home, the other account is not the owner.
    tie_server_to(&database, home_of(&state, &owner_email).await?).await?;
    for (method, pattern) in &pairs {
        let response = send(
            &app,
            signed_in(method, &concrete(pattern), &other_token, json!({}))?,
        )
        .await?;
        assert_owner_only(response, &format!("{method} {pattern}")).await?;
    }

    // It is still signed in, and a route outside the table is not refused for a missing right.
    let read = send(
        &app,
        get_signed_in(
            &format!("/api/v1/library/items/{}", Uuid::new_v4()),
            &other_token,
        )?,
    )
    .await?;
    assert_ne!(read.status(), StatusCode::UNAUTHORIZED);
    assert_ne!(read.status(), StatusCode::FORBIDDEN);
    Ok(())
}

async fn secret_rows(state: &AppState, key: &str) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT COUNT(*) FROM secrets WHERE key = $1")
            .bind(key)
            .fetch_one(&state.db_pool)
            .await?,
    )
}

fn new_secret(key: &str) -> Value {
    json!({"scope": "global", "key": key, "value": "doors-fixture-value"})
}

#[tokio::test]
async fn doors_add_on_routes_let_the_owner_through_and_change_nothing_for_another_account()
-> Result<()> {
    let (_directory, state, app, database) = durable_server().await?;
    let (owner_email, owner_token) = sign_up(&app).await?;
    // One home on the server, and it is the caller's: its owner passes.
    let created = send(
        &app,
        signed_in(
            "POST",
            "/api/v1/extensions/secrets",
            &owner_token,
            new_secret("doors_first_key"),
        )?,
    )
    .await?;
    assert_eq!(created.status(), StatusCode::OK);
    assert_eq!(secret_rows(&state, "doors_first_key").await?, 1);

    // A second home and no tie: nobody can be told to be the owner; nothing is written.
    let (_other_email, other_token) = sign_up(&app).await?;
    for (who, token) in [("owner", &owner_token), ("other", &other_token)] {
        let response = send(
            &app,
            signed_in(
                "POST",
                "/api/v1/extensions/secrets",
                token,
                new_secret("doors_second_key"),
            )?,
        )
        .await?;
        assert_set_up_needed(response, who).await?;
    }
    assert_eq!(secret_rows(&state, "doors_second_key").await?, 0);

    // With the tie stored, only that home's owner passes.
    tie_server_to(&database, home_of(&state, &owner_email).await?).await?;
    let refused = send(
        &app,
        signed_in(
            "POST",
            "/api/v1/extensions/secrets",
            &other_token,
            new_secret("doors_second_key"),
        )?,
    )
    .await?;
    assert_owner_only(refused, "other, with the tie").await?;
    assert_eq!(secret_rows(&state, "doors_second_key").await?, 0);
    let read = send(
        &app,
        get_signed_in("/api/v1/extensions/secrets?scope=global", &other_token)?,
    )
    .await?;
    assert_owner_only(read, "other, reading").await?;

    let passed = send(
        &app,
        signed_in(
            "POST",
            "/api/v1/extensions/secrets",
            &owner_token,
            new_secret("doors_second_key"),
        )?,
    )
    .await?;
    assert_eq!(passed.status(), StatusCode::OK);
    assert_eq!(secret_rows(&state, "doors_second_key").await?, 1);
    Ok(())
}

const WIREGUARD_IMPORT: &str = "/api/v1/network/protection/import/wireguard";

fn wireguard(purpose: &str, profile_id: &str) -> Value {
    // Key material made of fixed bytes for this test; nothing is started from it.
    let key = |byte: u8| general_purpose::STANDARD.encode([byte; 32]);
    json!({
        "profileId": profile_id,
        "name": "Doors fixture",
        "purpose": purpose,
        "config": format!(
            "[Interface]\nPrivateKey = {}\nAddress = 10.66.0.2/32\n[Peer]\nPublicKey = {}\nAllowedIPs = 0.0.0.0/0\nEndpoint = 192.0.2.1:51820\n",
            key(17),
            key(34)
        ),
    })
}

async fn wireguard_profiles(state: &AppState) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT COUNT(*) FROM download_network_profiles WHERE kind = 'wireguard_config'",
    )
    .fetch_one(&state.db_pool)
    .await?)
}

#[tokio::test]
async fn doors_network_protection_is_the_owners_and_downloads_profiles_lose_their_exception()
-> Result<()> {
    let (_directory, state, app, database) = durable_server().await?;
    let (owner_email, owner_token) = sign_up(&app).await?;
    let (_other_email, other_token) = sign_up(&app).await?;
    tie_server_to(&database, home_of(&state, &owner_email).await?).await?;

    // Another account: refused before anything is written, a downloads' profile or not.
    for purpose in ["downloads", "marketplace_network"] {
        let refused = send(
            &app,
            signed_in(
                "POST",
                WIREGUARD_IMPORT,
                &other_token,
                wireguard(purpose, "doors-other"),
            )?,
        )
        .await?;
        assert_owner_only(refused, purpose).await?;
    }
    assert_eq!(wireguard_profiles(&state).await?, 0);

    // The owner's downloads' profile now asks for what every other purpose asks: a sign-in in a
    // cookie needs the page's CSRF token.
    let without_csrf = send(
        &app,
        Request::post(WIREGUARD_IMPORT)
            .header("cookie", format!("elixir_ui_token={owner_token}"))
            .header("content-type", "application/json")
            .body(Body::from(
                wireguard("downloads", "doors-cookie").to_string(),
            ))?,
    )
    .await?;
    assert_eq!(without_csrf.status(), StatusCode::FORBIDDEN);
    assert_ne!(json_of(without_csrf).await?["code"], "owner_only");
    assert_eq!(wireguard_profiles(&state).await?, 0);

    // With its sign-in in the header the owner imports it.
    let imported = send(
        &app,
        signed_in(
            "POST",
            WIREGUARD_IMPORT,
            &owner_token,
            wireguard("downloads", "doors-owner"),
        )?,
    )
    .await?;
    assert_eq!(imported.status(), StatusCode::OK);
    assert_eq!(wireguard_profiles(&state).await?, 1);
    Ok(())
}

/// A series with two blocked episodes, as the library's own tests make one.
async fn blocked_series(state: &AppState) -> Result<Uuid> {
    use elixir_server::{
        db::models::MediaType,
        extensions::{
            ExternalIds,
            store::{ExtensionStore, NewManagedEpisodeTombstone},
        },
    };
    let pool = &state.db_pool;
    let series_id = Uuid::new_v4();
    let season_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO series (id, title, year, library_type, external_tvdb_series, metadata_json)
         VALUES ($1, $2, $3, $4, $5, NULL)",
    )
    .bind(series_id.to_string())
    .bind("Doors Show")
    .bind(2024)
    .bind("series")
    .bind("4321")
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO seasons (id, series_id, season_number, title, metadata_json)
         VALUES ($1, $2, 1, $3, NULL)",
    )
    .bind(season_id.to_string())
    .bind(series_id.to_string())
    .bind("Season 1")
    .execute(pool)
    .await?;
    for episode_number in [1, 2] {
        sqlx::query(
            "INSERT INTO episodes (
                id, series_id, season_id, season_number, episode_number, title, has_file, metadata_json
             ) VALUES ($1, $2, $3, 1, $4, $5, 0, NULL)",
        )
        .bind(Uuid::new_v4().to_string())
        .bind(series_id.to_string())
        .bind(season_id.to_string())
        .bind(episode_number)
        .bind(format!("Episode {episode_number}"))
        .execute(pool)
        .await?;
    }
    sqlx::query(
        "INSERT INTO media_items (id, type, external_ids, title, year) VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(series_id.to_string())
    .bind("series")
    .bind(json!({"tvdb": "4321", "tvdb_series": "4321"}).to_string())
    .bind("Doors Show")
    .bind(2024)
    .execute(pool)
    .await?;
    let store = ExtensionStore::new(pool);
    for episode_number in [1, 2] {
        store
            .upsert_managed_episode_tombstone(&NewManagedEpisodeTombstone {
                media_type: MediaType::Series,
                title: "Doors Show".to_owned(),
                normalized_title: "doorsshow".to_owned(),
                year: Some(2024),
                external_ids: Some(ExternalIds {
                    tvdb: Some("4321".to_owned()),
                    tvdb_series: Some("4321".to_owned()),
                    ..Default::default()
                }),
                manager_provider_id: None,
                manager_item_id: None,
                manager_label: None,
                manager_implementation: None,
                season_number: 1,
                episode_number,
                absolute_episode_number: None,
                action: "block_episode".to_owned(),
            })
            .await?;
    }
    Ok(series_id)
}

async fn active_tombstones(state: &AppState) -> Result<usize> {
    Ok(
        elixir_server::extensions::store::ExtensionStore::new(&state.db_pool)
            .list_active_managed_episode_tombstones()
            .await?
            .len(),
    )
}

#[tokio::test]
async fn doors_the_librarys_removals_and_their_undoing_are_the_owners() -> Result<()> {
    let (_directory, state, app, database) = durable_server().await?;
    let (owner_email, owner_token) = sign_up(&app).await?;
    let (_other_email, other_token) = sign_up(&app).await?;
    tie_server_to(&database, home_of(&state, &owner_email).await?).await?;
    let series_id = blocked_series(&state).await?;
    assert_eq!(active_tombstones(&state).await?, 2);
    let restore = format!("/api/v1/library/items/{series_id}/restore-blocked-episodes");

    let refused = send(&app, signed_in("POST", &restore, &other_token, json!({}))?).await?;
    assert_owner_only(refused, "other").await?;
    assert_eq!(active_tombstones(&state).await?, 2);
    // Reading the item stays open to every signed-in account.
    let read = send(
        &app,
        get_signed_in(&format!("/api/v1/library/items/{series_id}"), &other_token)?,
    )
    .await?;
    assert_eq!(read.status(), StatusCode::OK);

    let passed = send(&app, signed_in("POST", &restore, &owner_token, json!({}))?).await?;
    assert_eq!(passed.status(), StatusCode::OK);
    assert_eq!(active_tombstones(&state).await?, 0);
    Ok(())
}

/// An add-on and an instance of it, enabled, in the test's own database (nothing runs).
async fn add_on_instance(state: &AppState) -> Result<Uuid> {
    let extension_id = format!("doors.test.{}", Uuid::new_v4().simple());
    sqlx::query(
        "INSERT INTO extensions (extension_id, name, version, kind, manifest_json)
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(&extension_id)
    .bind("Doors add-on")
    .bind("1.0.0")
    .bind("module")
    .bind("{}")
    .execute(&state.db_pool)
    .await?;
    let instance_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO extension_instances (instance_id, extension_id, instance_name, enabled)
         VALUES ($1, $2, $3, 1)",
    )
    .bind(instance_id.to_string())
    .bind(&extension_id)
    .bind("Doors instance")
    .execute(&state.db_pool)
    .await?;
    Ok(instance_id)
}

#[tokio::test]
async fn doors_the_add_on_pages_work_for_the_owner_with_the_cookie_the_start_sets() -> Result<()> {
    let (_directory, state, app, database) = durable_server().await?;
    let (owner_email, owner_token) = sign_up(&app).await?;
    let (_other_email, other_token) = sign_up(&app).await?;
    tie_server_to(&database, home_of(&state, &owner_email).await?).await?;
    let instance_id = add_on_instance(&state).await?;
    let start = format!("/api/v1/extensions/instances/{instance_id}/ui/start");
    let page = format!("/api/v1/extensions/instances/{instance_id}/ui");

    // The owner opens the page: the start takes the sign-in in its address and sets the cookie.
    let started = send(
        &app,
        Request::get(format!("{start}?token={owner_token}")).body(Body::empty())?,
    )
    .await?;
    assert_eq!(started.status(), StatusCode::OK);
    let cookie = started
        .headers()
        .get("set-cookie")
        .context("the start sets the page's cookie")?
        .to_str()?
        .split(';')
        .next()
        .context("a cookie")?
        .to_owned();
    assert!(cookie.starts_with("elixir_ui_token="));
    // The page itself, with that cookie alone, reaches the page's handler (which first sends
    // the address on with its final slash; nothing is asked of any add-on).
    let opened = send(
        &app,
        Request::get(&page)
            .header("cookie", &cookie)
            .body(Body::empty())?,
    )
    .await?;
    assert_eq!(opened.status(), StatusCode::TEMPORARY_REDIRECT);

    // Another account is refused at the start and on the page.
    let refused_start = send(
        &app,
        Request::get(format!("{start}?token={other_token}")).body(Body::empty())?,
    )
    .await?;
    assert_owner_only(refused_start, "start").await?;
    let refused_page = send(
        &app,
        Request::get(&page)
            .header("cookie", format!("elixir_ui_token={other_token}"))
            .body(Body::empty())?,
    )
    .await?;
    assert_owner_only(refused_page, "page").await?;
    Ok(())
}

#[tokio::test]
async fn doors_a_member_who_is_not_the_owner_and_a_managed_profile_are_refused() -> Result<()> {
    let (state, app) = server().await?;
    let (owner_email, owner_token) = sign_up(&app).await?;
    let user_id = user_id_of(&state, &owner_email).await?;
    let home_id = home_of(&state, &owner_email).await?;
    let secrets = "/api/v1/extensions/secrets?scope=global";
    let before = send(&app, get_signed_in(secrets, &owner_token)?).await?;
    assert_eq!(before.status(), StatusCode::OK);

    // The same account with another role in the home is signed in, but not the owner.
    sqlx::query("UPDATE home_members SET role = 'admin' WHERE home_id = $1 AND user_id = $2")
        .bind(home_id.to_string())
        .bind(user_id.to_string())
        .execute(&state.db_pool)
        .await?;
    let as_admin = send(&app, get_signed_in(secrets, &owner_token)?).await?;
    assert_owner_only(as_admin, "admin").await?;
    sqlx::query("UPDATE home_members SET role = 'owner' WHERE home_id = $1 AND user_id = $2")
        .bind(home_id.to_string())
        .bind(user_id.to_string())
        .execute(&state.db_pool)
        .await?;

    // The owner's session switched to a managed profile of the home is not the owner either.
    let (_, session_id) = state.auth_service.verify_access_token(&owner_token)?;
    let profile_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO profiles (id, home_id, user_id, profile_type, display_name)
         VALUES ($1, $2, NULL, 'managed', $3)",
    )
    .bind(profile_id.to_string())
    .bind(home_id.to_string())
    .bind("Doors managed")
    .execute(&state.db_pool)
    .await?;
    sqlx::query(
        "INSERT INTO profile_authorization_revisions (profile_id, home_id)
         SELECT $1, $2 WHERE NOT EXISTS
           (SELECT 1 FROM profile_authorization_revisions WHERE profile_id = $1)",
    )
    .bind(profile_id.to_string())
    .bind(home_id.to_string())
    .execute(&state.db_pool)
    .await?;
    sqlx::query("UPDATE account_sessions SET active_profile_id = $1 WHERE id = $2")
        .bind(profile_id.to_string())
        .bind(session_id.to_string())
        .execute(&state.db_pool)
        .await?;
    let as_managed = send(&app, get_signed_in(secrets, &owner_token)?).await?;
    assert_owner_only(as_managed, "managed profile").await?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// S6: the router is asked only if the owner says so.
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn doors_the_router_is_asked_only_if_the_owner_says_so() -> Result<()> {
    use elixir_server::config::NetworkConfig;
    // The default, both where a configuration has no `network` table and where it has one
    // without the key (the server's own loading takes its default from the first).
    assert!(!NetworkConfig::default().wan_enabled);
    let without_the_key: NetworkConfig = serde_json::from_value(json!({}))?;
    assert!(!without_the_key.wan_enabled);
    let turned_on: NetworkConfig = serde_json::from_value(json!({"wan_enabled": true}))?;
    assert!(turned_on.wan_enabled);

    // With the default, the task that asks the router is not started. Nothing is awaited after
    // the call, so even a task that was started could not run before the count is read.
    let (state, _app) = server().await?;
    assert!(!state.settings.network.wan_enabled);
    let metrics = tokio::runtime::Handle::current().metrics();
    let before = metrics.num_alive_tasks();
    elixir_server::network::wan::start_wan_tasks(state);
    assert_eq!(metrics.num_alive_tasks(), before);
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// S7: the answer that says a server is there says five things.
// ---------------------------------------------------------------------------------------------

async fn health_keys(app: &Router, uri: &str) -> Result<Value> {
    let response = send(app, Request::get(uri).body(Body::empty())?).await?;
    assert_eq!(response.status(), StatusCode::OK, "{uri}");
    let health = json_of(response).await?;
    let keys: BTreeSet<&str> = health
        .as_object()
        .context("an object")?
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        BTreeSet::from(["status", "environment", "timestamp_utc", "database", "mdns"]),
        "{uri}: {health}"
    );
    assert!(health["status"].is_string(), "{uri}");
    assert!(health["environment"].is_string(), "{uri}");
    assert!(health["timestamp_utc"].is_string(), "{uri}");
    // Only whether the database answers.
    assert_eq!(health["database"], json!({"status": "ok"}), "{uri}");
    // The name only.
    let mdns: BTreeSet<&str> = health["mdns"]
        .as_object()
        .context("mdns is an object")?
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(mdns, BTreeSet::from(["name"]), "{uri}: {health}");
    Ok(health)
}

#[tokio::test]
async fn doors_the_health_answer_says_five_things_with_and_without_an_account() -> Result<()> {
    let (_state, app) = server().await?;
    for uri in ["/health", "/api/v1/health"] {
        let health = health_keys(&app, uri).await?;
        assert_eq!(health["status"], "ok");
        assert_eq!(
            health["mdns"]["name"],
            elixir_server::config::NetworkConfig::default().mdns_name
        );
    }
    let (_email, token) = sign_up(&app).await?;
    for uri in ["/health", "/api/v1/health"] {
        health_keys(&app, uri).await?;
        // A sign-in sent along changes nothing in it.
        let response = send(&app, get_signed_in(uri, &token)?).await?;
        assert_eq!(response.status(), StatusCode::OK);
        let signed: Value = json_of(response).await?;
        assert_eq!(
            signed.as_object().map(|object| object.len()),
            Some(5),
            "{uri}: {signed}"
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// S8: tries are counted and slowed. Each test stops the counts' clock and moves it; none waits.
// ---------------------------------------------------------------------------------------------

const WRONG_PASSWORD: &str = "not-the-fixture-password";

fn too_many_tries_body() -> Value {
    json!({"code": "too_many_tries", "message": "Too many tries. Wait a little and try again."})
}

async fn sign_in(app: &Router, email: &str, password: &str) -> Result<Response<Body>> {
    send(
        app,
        post_json(
            "/api/v1/auth/login",
            json!({"email": email, "password": password}),
        )?,
    )
    .await
}

/// A refusal for too many tries: 429, the seconds to wait, the body and the no-store headers.
async fn assert_wait(response: Response<Body>, seconds: u64, what: &str) -> Result<()> {
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS, "{what}");
    let headers = response.headers();
    assert_eq!(
        headers
            .get("retry-after")
            .and_then(|value| value.to_str().ok()),
        Some(seconds.to_string().as_str()),
        "{what}"
    );
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store, private"),
        "{what}"
    );
    assert_eq!(
        headers.get("pragma").and_then(|value| value.to_str().ok()),
        Some("no-cache"),
        "{what}"
    );
    assert_eq!(json_of(response).await?, too_many_tries_body(), "{what}");
    Ok(())
}

async fn wrong_sign_ins(app: &Router, email: &str, times: usize) -> Result<()> {
    for attempt in 1..=times {
        let response = sign_in(app, email, WRONG_PASSWORD).await?;
        assert_eq!(
            response.status(),
            StatusCode::UNAUTHORIZED,
            "wrong password {attempt}"
        );
    }
    Ok(())
}

/// A server whose counts' clock stands still until the test moves it.
async fn tries_server(settings: Settings) -> Result<(AppState, Router)> {
    let (state, app) = server_with(settings).await?;
    state.auth_service.move_try_clock(std::time::Duration::ZERO);
    Ok((state, app))
}

fn move_clock(state: &AppState, seconds: u64) {
    state
        .auth_service
        .move_try_clock(std::time::Duration::from_secs(seconds));
}

#[tokio::test]
async fn doors_tries_the_sixth_wrong_password_waits_and_the_right_one_waits_too() -> Result<()> {
    let (state, app) = tries_server(settings()).await?;
    let (email, _token) = sign_up(&app).await?;
    wrong_sign_ins(&app, &email, 5).await?;
    assert_wait(
        sign_in(&app, &email, WRONG_PASSWORD).await?,
        30,
        "the sixth wrong password",
    )
    .await?;
    assert_wait(
        sign_in(&app, &email, PASSWORD).await?,
        30,
        "the right password during the wait",
    )
    .await?;
    // The email is counted as typed in another case, with spaces around it.
    assert_wait(
        sign_in(&app, &format!("  {}  ", email.to_uppercase()), PASSWORD).await?,
        30,
        "the same email in capitals",
    )
    .await?;
    move_clock(&state, 29);
    assert_wait(
        sign_in(&app, &email, PASSWORD).await?,
        1,
        "a second before the end",
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn doors_tries_after_the_wait_the_right_password_signs_in_and_clears_the_count() -> Result<()>
{
    let (state, app) = tries_server(settings()).await?;
    let (email, _token) = sign_up(&app).await?;
    wrong_sign_ins(&app, &email, 5).await?;
    move_clock(&state, 30);
    let signed_in = sign_in(&app, &email, PASSWORD).await?;
    assert_eq!(signed_in.status(), StatusCode::OK);
    // Cleared: five wrong ones are needed again, and the wait starts again at 30 seconds.
    wrong_sign_ins(&app, &email, 5).await?;
    assert_wait(
        sign_in(&app, &email, WRONG_PASSWORD).await?,
        30,
        "a new first wait",
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn doors_tries_each_wait_after_the_last_doubles_up_to_fifteen_minutes() -> Result<()> {
    let (state, app) = tries_server(settings()).await?;
    let (email, _token) = sign_up(&app).await?;
    wrong_sign_ins(&app, &email, 5).await?;
    let waits = [30u64, 60, 120, 240, 480, 900];
    for (index, wait) in waits.iter().enumerate() {
        assert_wait(
            sign_in(&app, &email, WRONG_PASSWORD).await?,
            *wait,
            &format!("wait {}", index + 1),
        )
        .await?;
        move_clock(&state, *wait);
        if index + 1 < waits.len() {
            // One more wrong password after the wait has run out starts the next wait.
            wrong_sign_ins(&app, &email, 1).await?;
        }
    }
    // After the longest wait, with no failure for 15 minutes, the count is forgotten.
    wrong_sign_ins(&app, &email, 4).await?;
    Ok(())
}

#[tokio::test]
async fn doors_tries_another_email_is_not_touched_by_one_emails_wait() -> Result<()> {
    let (_state, app) = tries_server(settings()).await?;
    let (waiting, _token) = sign_up(&app).await?;
    let (other, _token) = sign_up(&app).await?;
    wrong_sign_ins(&app, &waiting, 5).await?;
    assert_wait(
        sign_in(&app, &waiting, PASSWORD).await?,
        30,
        "the email in its wait",
    )
    .await?;
    wrong_sign_ins(&app, &other, 1).await?;
    let response = sign_in(&app, &other, PASSWORD).await?;
    assert_eq!(response.status(), StatusCode::OK);
    Ok(())
}

/// Status, headers but the date, and body, to compare two answers.
async fn whole_answer(
    response: Response<Body>,
) -> Result<(StatusCode, Vec<(String, String)>, Vec<u8>)> {
    let status = response.status();
    let mut headers: Vec<(String, String)> = response
        .headers()
        .iter()
        .filter(|(name, _)| name.as_str() != "date")
        .map(|(name, value)| (name.to_string(), value.to_str().unwrap_or("").to_owned()))
        .collect();
    headers.sort();
    let body = body::to_bytes(response.into_body(), 1 << 20)
        .await?
        .to_vec();
    Ok((status, headers, body))
}

#[tokio::test]
async fn doors_tries_an_unknown_email_gets_the_same_answers_as_a_known_one_with_a_wrong_password()
-> Result<()> {
    let (_state, app) = tries_server(settings()).await?;
    let (known, _token) = sign_up(&app).await?;
    let unknown = format!("nobody-{}@example.test", Uuid::new_v4());
    for attempt in 1..=6 {
        let for_known = whole_answer(sign_in(&app, &known, WRONG_PASSWORD).await?).await?;
        let for_unknown = whole_answer(sign_in(&app, &unknown, WRONG_PASSWORD).await?).await?;
        assert_eq!(for_known, for_unknown, "try {attempt}");
        let expected = if attempt < 6 {
            StatusCode::UNAUTHORIZED
        } else {
            StatusCode::TOO_MANY_REQUESTS
        };
        assert_eq!(for_unknown.0, expected, "try {attempt}");
    }
    Ok(())
}

#[tokio::test]
async fn doors_tries_wrong_reset_codes_are_slowed_for_the_whole_server() -> Result<()> {
    use elixir_server::auth::one_time_code::OneTimeCode;
    let (state, app) = tries_server(settings()).await?;
    let (email, _token) = sign_up(&app).await?;
    let issued = elixir_server::auth::password_reset::issue_password_reset_code(
        &state.db_pool,
        &state.auth_service,
        &email,
    )
    .await?
    .context("a reset code for the account")?;
    let complete = |code: String| {
        let app = app.clone();
        async move {
            send(
                &app,
                post_json(
                    "/api/v1/auth/reset/complete",
                    json!({"token": code, "new_password": "a-new-fixture-password"}),
                )?,
            )
            .await
        }
    };
    let wrong_code = || {
        let mut wrong = OneTimeCode::generate();
        while wrong == issued.code {
            wrong = OneTimeCode::generate();
        }
        wrong.display()
    };
    for attempt in 1..=5 {
        let response = complete(wrong_code()).await?;
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "wrong code {attempt}"
        );
        assert_eq!(json_of(response).await?["message"], "invalid token");
    }
    assert_wait(complete(wrong_code()).await?, 30, "the sixth wrong code").await?;
    assert_wait(
        complete(issued.code.display()).await?,
        30,
        "the right code during the wait",
    )
    .await?;
    move_clock(&state, 30);
    let finished = complete(issued.code.display()).await?;
    assert_eq!(finished.status(), StatusCode::OK);
    // The right code cleared the count.
    for attempt in 1..=5 {
        let response = complete(wrong_code()).await?;
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "again {attempt}"
        );
    }
    assert_wait(complete(wrong_code()).await?, 30, "a new first wait").await?;
    Ok(())
}

fn first_account_settings() -> Settings {
    let mut settings = settings();
    settings.auth.signup = SignupMode::FirstAccount;
    settings
}

async fn first_sign_up(
    app: &Router,
    setup_code: Option<&str>,
    password: &str,
) -> Result<Response<Body>> {
    let mut request = json!({"email": "first@example.test", "password": password});
    if let Some(code) = setup_code {
        request["setup_code"] = json!(code);
    }
    send(app, post_json("/api/v1/auth/signup", request)?).await
}

async fn assert_code(
    response: Response<Body>,
    status: StatusCode,
    code: &str,
    what: &str,
) -> Result<()> {
    assert_eq!(response.status(), status, "{what}");
    assert_eq!(json_of(response).await?["code"], code, "{what}");
    Ok(())
}

#[tokio::test]
async fn doors_tries_wrong_set_up_codes_are_slowed_and_the_right_one_after_the_wait_makes_the_first_account()
-> Result<()> {
    use elixir_server::auth::one_time_code::OneTimeCode;
    let (state, app) = tries_server(first_account_settings()).await?;
    let code = OneTimeCode::generate();
    state.auth_service.install_setup_code(&code);
    let mut wrong = OneTimeCode::generate();
    while wrong == code {
        wrong = OneTimeCode::generate();
    }
    for attempt in 1..=5 {
        let response = first_sign_up(&app, Some(&wrong.display()), PASSWORD).await?;
        assert_code(
            response,
            StatusCode::FORBIDDEN,
            "setup_code_wrong",
            &format!("wrong {attempt}"),
        )
        .await?;
    }
    let sixth = first_sign_up(&app, Some(&wrong.display()), PASSWORD).await?;
    assert_wait(sixth, 30, "the sixth wrong set-up code").await?;
    let right_too_soon = first_sign_up(&app, Some(&code.display()), PASSWORD).await?;
    assert_wait(right_too_soon, 30, "the right code during the wait").await?;
    assert!(state.auth_service.setup_code_pending());
    move_clock(&state, 30);
    let made = first_sign_up(&app, Some(&code.display()), PASSWORD).await?;
    assert_eq!(made.status(), StatusCode::OK);
    assert!(!state.auth_service.setup_code_pending());
    Ok(())
}

#[tokio::test]
async fn doors_tries_a_sign_up_without_a_set_up_code_is_not_counted() -> Result<()> {
    use elixir_server::auth::one_time_code::OneTimeCode;
    let (state, app) = tries_server(first_account_settings()).await?;
    let code = OneTimeCode::generate();
    state.auth_service.install_setup_code(&code);
    let mut wrong = OneTimeCode::generate();
    while wrong == code {
        wrong = OneTimeCode::generate();
    }
    for attempt in 1..=4 {
        let response = first_sign_up(&app, Some(&wrong.display()), PASSWORD).await?;
        assert_code(
            response,
            StatusCode::FORBIDDEN,
            "setup_code_wrong",
            &format!("wrong {attempt}"),
        )
        .await?;
    }
    for attempt in 1..=3 {
        let response = first_sign_up(&app, None, PASSWORD).await?;
        assert_code(
            response,
            StatusCode::FORBIDDEN,
            "setup_code_required",
            &format!("no code {attempt}"),
        )
        .await?;
        // A password too short is the fields' own 400, not a guess.
        let response = first_sign_up(&app, Some(&wrong.display()), "short").await?;
        assert_code(
            response,
            StatusCode::BAD_REQUEST,
            "bad_request",
            &format!("short {attempt}"),
        )
        .await?;
    }
    // The fifth wrong code is still answered as wrong; only the sixth try waits.
    let fifth = first_sign_up(&app, Some(&wrong.display()), PASSWORD).await?;
    assert_code(
        fifth,
        StatusCode::FORBIDDEN,
        "setup_code_wrong",
        "the fifth wrong code",
    )
    .await?;
    let sixth = first_sign_up(&app, Some(&code.display()), PASSWORD).await?;
    assert_wait(sixth, 30, "the sixth try").await?;
    // Without a code, the answer stays the one that asks for the code.
    let without = first_sign_up(&app, None, PASSWORD).await?;
    assert_code(
        without,
        StatusCode::FORBIDDEN,
        "setup_code_required",
        "no code during the wait",
    )
    .await?;
    Ok(())
}
