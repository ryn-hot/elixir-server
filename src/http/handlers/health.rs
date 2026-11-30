use axum::{Json, extract::State, http::StatusCode, response::IntoResponse};
use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::{http::error::ApiResult, metrics, state::AppState};

/// The answer that says a server is there, open to anyone: five things and nothing more. The
/// app's check of a server (`isElixirHealthAnswer` in the client) needs exactly these. No
/// address, no VPN names, no container detail, no database error text, no state of the anime
/// model: whoever asks has not signed in.
#[derive(Serialize)]
pub struct HealthResponse {
    status: &'static str,
    environment: &'static str,
    timestamp_utc: DateTime<Utc>,
    database: DatabaseHealth,
    mdns: MdnsHealth,
}

/// Only whether the database answers: "ok" or "error".
#[derive(Serialize)]
pub struct DatabaseHealth {
    status: &'static str,
}

/// The name the server goes by on the local network.
#[derive(Serialize)]
pub struct MdnsHealth {
    name: Option<String>,
}

pub async fn healthcheck(State(app_state): State<AppState>) -> ApiResult<Json<HealthResponse>> {
    let environment = app_state.settings.environment.as_str();
    let database = check_database(&app_state).await;
    let mdns = check_mdns(&app_state);

    Ok(Json(HealthResponse {
        status: "ok",
        environment,
        timestamp_utc: Utc::now(),
        database,
        mdns,
    }))
}

async fn check_database(state: &AppState) -> DatabaseHealth {
    let answers = sqlx::query_scalar::<_, i64>("SELECT 1")
        .fetch_one(&state.db_pool)
        .await
        .is_ok();
    DatabaseHealth {
        status: if answers { "ok" } else { "error" },
    }
}

fn check_mdns(state: &AppState) -> MdnsHealth {
    MdnsHealth {
        name: state
            .settings
            .network
            .mdns_enabled
            .then(|| state.settings.network.mdns_name.clone()),
    }
}

pub async fn metrics() -> impl IntoResponse {
    let body = metrics::gather();
    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        body,
    )
}
