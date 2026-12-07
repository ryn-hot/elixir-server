use std::collections::BTreeMap;

use axum::{
    Json,
    extract::{Path, State},
    http::HeaderMap,
    response::Response,
};
use serde::{Deserialize, Serialize};
use sqlx::{Any, Transaction};

use crate::{
    authz::Capability,
    family::{
        enforcement_active, internal, invalidate_home_catalog, normalize_label, rating_level,
    },
    http::{
        auth::{AccountAuthTransport, CurrentPrincipal},
        error::{ApiError, ApiResult},
        owner::require_server_owner,
    },
    state::AppState,
};

use super::{auth::no_store_json, family::owner_write};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
enum Rating {
    Inherit,
    Unknown,
    Rated {
        system: String,
        code: String,
        #[serde(default)]
        applies_to_episodes: bool,
    },
}

impl Rating {
    fn normalize(self, item_type: &str) -> ApiResult<Self> {
        let Self::Rated {
            system,
            code,
            applies_to_episodes,
        } = self
        else {
            return Ok(self);
        };
        let system = system.trim().to_ascii_lowercase();
        let code = code.trim().to_ascii_uppercase();
        if rating_level(&system, &code).is_none() {
            return Err(ApiError::bad_request("unrecognized rating system or code"));
        }
        if applies_to_episodes && item_type != "series" {
            return Err(ApiError::bad_request(
                "only series ratings can apply to episodes",
            ));
        }
        Ok(Self::Rated {
            system,
            code,
            applies_to_episodes,
        })
    }

    fn effective(&self, source: &'static str) -> Option<EffectiveRating> {
        match self {
            Self::Inherit => None,
            Self::Unknown => Some(EffectiveRating {
                source,
                system: None,
                code: None,
            }),
            Self::Rated { system, code, .. } => Some(EffectiveRating {
                source,
                system: Some(system.clone()),
                code: Some(code.clone()),
            }),
        }
    }
}

#[derive(Serialize)]
struct EffectiveRating {
    source: &'static str,
    system: Option<String>,
    code: Option<String>,
}

#[derive(Serialize)]
struct Annotations {
    revision: i64,
    item_type: &'static str,
    item_id: String,
    rating: Rating,
    effective_rating: Option<EffectiveRating>,
    labels: Vec<String>,
    effective_labels: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplaceAnnotations {
    expected_revision: i64,
    rating: Rating,
    #[serde(default)]
    labels: Vec<String>,
    owner_password: Option<String>,
}

#[derive(sqlx::FromRow)]
struct RatingRow {
    rating_system: Option<String>,
    rating_code: Option<String>,
    applies_to_episodes: i64,
}

impl RatingRow {
    fn decode(self) -> ApiResult<Rating> {
        match (self.rating_system, self.rating_code) {
            (Some(system), Some(code)) => Ok(Rating::Rated {
                system,
                code,
                applies_to_episodes: self.applies_to_episodes != 0,
            }),
            (None, None) => Ok(Rating::Unknown),
            _ => Err(ApiError::internal("invalid stored media rating")),
        }
    }
}

struct Subject {
    item_type: &'static str,
    item_id: String,
    series_id: Option<String>,
}

async fn subject(
    tx: &mut Transaction<'_, Any>,
    item_type: &str,
    id: String,
    lock: bool,
) -> ApiResult<Subject> {
    let (item_type, table, series_id) = match item_type {
        "movie" => ("movie", "movies", "CAST(NULL AS TEXT)"),
        "series" | "anime" => ("series", "series", "CAST(NULL AS TEXT)"),
        "episode" => ("episode", "episodes", "series_id"),
        _ => return Err(ApiError::not_found("media not found")),
    };
    let lock = if lock { " FOR UPDATE" } else { "" };
    let sql = format!("SELECT {series_id} FROM {table} WHERE id=$1{lock}");
    let series_id = sqlx::query_scalar::<_, Option<String>>(&sql)
        .bind(&id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal)?
        .ok_or_else(|| ApiError::not_found("media not found"))?;
    Ok(Subject {
        item_type,
        item_id: id,
        series_id,
    })
}

async fn read_annotations(
    tx: &mut Transaction<'_, Any>,
    principal: &CurrentPrincipal,
    subject: &Subject,
) -> ApiResult<Annotations> {
    let revision = sqlx::query_scalar::<_, i64>(
        "SELECT revision FROM profile_authorization_revisions WHERE profile_id=$1 AND home_id=$2",
    )
    .bind(principal.profile_id.to_string())
    .bind(principal.home_id.to_string())
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)?;

    let rating = sqlx::query_as::<_, RatingRow>(
        "SELECT rating_system, rating_code, applies_to_episodes FROM family_media_ratings
         WHERE item_type=$1 AND item_id=$2",
    )
    .bind(subject.item_type)
    .bind(&subject.item_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal)?
    .map(RatingRow::decode)
    .transpose()?
    .unwrap_or(Rating::Inherit);
    let mut effective_rating = rating.effective("owner");
    if effective_rating.is_none()
        && let Some(series_id) = &subject.series_id
    {
        effective_rating = sqlx::query_as::<_, RatingRow>(
            "SELECT rating_system, rating_code, applies_to_episodes FROM family_media_ratings
             WHERE item_type='series' AND item_id=$1 AND applies_to_episodes=1",
        )
        .bind(series_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal)?
        .map(RatingRow::decode)
        .transpose()?
        .and_then(|value| value.effective("inherited_series"));
    }

    let labels = sqlx::query_scalar::<_, String>(
        "SELECT label FROM family_media_labels WHERE item_type=$1 AND item_id=$2 ORDER BY name_key",
    )
    .bind(subject.item_type)
    .bind(&subject.item_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let mut effective_labels = BTreeMap::new();
    if let Some(series_id) = &subject.series_id {
        let rows = sqlx::query_as::<_, (String, String)>(
            "SELECT name_key,label FROM family_media_labels WHERE item_type='series' AND item_id=$1",
        )
        .bind(series_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
        effective_labels.extend(rows);
    }
    for label in &labels {
        effective_labels.insert(normalize_label(label)?.1, label.clone());
    }

    Ok(Annotations {
        revision,
        item_type: subject.item_type,
        item_id: subject.item_id.clone(),
        rating,
        effective_rating,
        labels,
        effective_labels: effective_labels.into_values().collect(),
    })
}

pub async fn get(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path((item_type, id)): Path<(String, String)>,
) -> ApiResult<Response> {
    if !enforcement_active(&state).await? {
        return Err(ApiError::not_found("family access is unavailable"));
    }
    if principal.transport == AccountAuthTransport::Query {
        return Err(ApiError::forbidden(
            "use an account session to read access annotations",
        ));
    }
    require_server_owner(&state, &principal).await?;
    principal.require(Capability::SharingManage)?;
    let mut tx = state.db_pool.begin().await.map_err(internal)?;
    let subject = subject(&mut tx, &item_type, id, false).await?;
    let result = read_annotations(&mut tx, &principal, &subject).await?;
    tx.commit().await.map_err(internal)?;
    Ok(no_store_json(result))
}

pub async fn replace(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path((item_type, id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<ReplaceAnnotations>,
) -> ApiResult<Response> {
    let mut tx = owner_write(
        &state,
        &principal,
        Capability::SharingManage,
        body.owner_password,
        &headers,
    )
    .await?;
    let subject = subject(
        &mut tx,
        &item_type,
        id,
        state.db_driver == crate::db::DatabaseDriver::Postgres,
    )
    .await?;
    let rating = body.rating.normalize(subject.item_type)?;
    if body.labels.len() > 32 {
        return Err(ApiError::bad_request("at most 32 labels may be assigned"));
    }
    let mut labels = BTreeMap::new();
    for value in &body.labels {
        let (label, key) = normalize_label(value)?;
        labels.insert(key, label);
    }
    let before = read_annotations(&mut tx, &principal, &subject).await?;
    if body.expected_revision != before.revision {
        return Err(ApiError::conflict(
            "access annotations changed, reload before replacing",
        ));
    }
    if rating == before.rating
        && labels
            .values()
            .copied()
            .eq(before.labels.iter().map(String::as_str))
    {
        tx.commit().await.map_err(internal)?;
        return Ok(no_store_json(before));
    }

    sqlx::query("DELETE FROM family_media_ratings WHERE item_type=$1 AND item_id=$2")
        .bind(subject.item_type)
        .bind(&subject.item_id)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    if rating != Rating::Inherit {
        let (system, code, applies) = match &rating {
            Rating::Rated {
                system,
                code,
                applies_to_episodes,
            } => (
                Some(system.as_str()),
                Some(code.as_str()),
                *applies_to_episodes,
            ),
            _ => (None, None, false),
        };
        sqlx::query(
            "INSERT INTO family_media_ratings
             (item_type,item_id,rating_system,rating_code,rating_level,applies_to_episodes)
             VALUES ($1,$2,$3,$4,$5,$6)",
        )
        .bind(subject.item_type)
        .bind(&subject.item_id)
        .bind(system)
        .bind(code)
        .bind(
            system
                .zip(code)
                .and_then(|(system, code)| rating_level(system, code)),
        )
        .bind(i64::from(applies))
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    }
    sqlx::query("DELETE FROM family_media_labels WHERE item_type=$1 AND item_id=$2")
        .bind(subject.item_type)
        .bind(&subject.item_id)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    for (key, label) in labels {
        sqlx::query("INSERT INTO family_media_labels (item_type,item_id,name_key,label) VALUES ($1,$2,$3,$4)")
            .bind(subject.item_type)
            .bind(&subject.item_id)
            .bind(key)
            .bind(label)
            .execute(&mut *tx)
            .await
            .map_err(internal)?;
    }
    let events = invalidate_home_catalog(
        &mut tx,
        principal.home_id,
        Some(principal.user_id),
        "media_annotations_changed",
    )
    .await
    .map_err(internal)?;
    let result = read_annotations(&mut tx, &principal, &subject).await?;
    tx.commit().await.map_err(internal)?;
    for event in events {
        state.auth_service.publish_authorization_revocation(event);
    }
    Ok(no_store_json(result))
}
