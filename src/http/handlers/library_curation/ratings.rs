use axum::{
    Json, Router,
    extract::{Path, State, rejection::JsonRejection},
    http::HeaderMap,
    routing::get,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::AnyConnection;
use uuid::Uuid;

use crate::{
    authz::Capability,
    family::Access,
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
    },
    state::AppState,
};

use super::{internal, item_visible, mutate};

pub(super) fn routes() -> Router<AppState> {
    Router::new().route(
        "/api/v1/items/:item_type/:item_id/my-rating",
        get(read).put(set).delete(clear),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetRating {
    value: i64,
}

struct Subject {
    kind: String,
    id: Uuid,
}

impl Subject {
    fn new((kind, id): (String, Uuid)) -> ApiResult<Self> {
        if !matches!(kind.as_str(), "movie" | "series" | "anime" | "episode") {
            return Err(ApiError::bad_request("unsupported rating item type"));
        }
        Ok(Self { kind, id })
    }

    fn storage_kind(&self) -> &str {
        match self.kind.as_str() {
            "anime" => "series",
            other => other,
        }
    }

    async fn require_visible(&self, db: &mut AnyConnection, access: &Access) -> ApiResult<()> {
        if item_visible(db, access, &self.kind, &self.id.to_string(), false).await? {
            Ok(())
        } else {
            Err(ApiError::not_found("media not found"))
        }
    }

    fn response(&self, value: Option<i64>) -> Json<Value> {
        Json(json!({"item": {"type": self.kind, "id": self.id}, "value": value}))
    }
}

async fn read(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(item): Path<(String, Uuid)>,
) -> ApiResult<Json<Value>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let subject = Subject::new(item)?;
    let mut db = state.db_pool.acquire().await.map_err(internal)?;
    subject.require_visible(&mut db, &access).await?;
    let value = sqlx::query_scalar(
        "SELECT value FROM curation_ratings
         WHERE home_id=$1 AND profile_id=$2 AND item_type=$3 AND item_id=$4",
    )
    .bind(principal.home_id.to_string())
    .bind(principal.profile_id.to_string())
    .bind(subject.storage_kind())
    .bind(subject.id.to_string())
    .fetch_optional(&mut *db)
    .await
    .map_err(internal)?;
    Ok(subject.response(value))
}

async fn set(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(item): Path<(String, Uuid)>,
    headers: HeaderMap,
    body: Result<Json<SetRating>, JsonRejection>,
) -> ApiResult<Json<Value>> {
    let Json(body) = body.map_err(|_| ApiError::bad_request("a whole-star rating is required"))?;
    if !(1..=5).contains(&body.value) {
        return Err(ApiError::bad_request(
            "rating must be a whole number from 1 to 5",
        ));
    }
    change(&state, &principal, &headers, item, Some(body.value)).await
}

async fn clear(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(item): Path<(String, Uuid)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    change(&state, &principal, &headers, item, None).await
}

async fn change(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    item: (String, Uuid),
    value: Option<i64>,
) -> ApiResult<Json<Value>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(state, principal).await?;
    let subject = Subject::new(item)?;
    let mut tx = mutate(state, principal, headers, false).await?;
    subject.require_visible(&mut tx, &access).await?;
    let home = principal.home_id.to_string();
    let profile = principal.profile_id.to_string();
    let id = subject.id.to_string();
    if let Some(value) = value {
        sqlx::query(
            "INSERT INTO curation_ratings(home_id,profile_id,item_type,item_id,value,updated_at)
             VALUES ($1,$2,$3,$4,$5,$6)
             ON CONFLICT(home_id,profile_id,item_type,item_id) DO UPDATE
             SET value=excluded.value,updated_at=excluded.updated_at
             WHERE curation_ratings.value<>excluded.value",
        )
        .bind(&home)
        .bind(&profile)
        .bind(subject.storage_kind())
        .bind(&id)
        .bind(value)
        .bind(chrono::Utc::now().to_rfc3339())
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    } else {
        sqlx::query(
            "DELETE FROM curation_ratings
             WHERE home_id=$1 AND profile_id=$2 AND item_type=$3 AND item_id=$4",
        )
        .bind(&home)
        .bind(&profile)
        .bind(subject.storage_kind())
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    }
    tx.commit().await.map_err(internal)?;
    Ok(subject.response(value))
}
