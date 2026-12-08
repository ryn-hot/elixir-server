use std::collections::HashMap;

use axum::{
    Json, Router,
    extract::{Path, Query, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    routing::get,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{AnyConnection, Row, any::AnyRow};
use uuid::Uuid;

use crate::{
    authz::Capability,
    family::Access,
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
        handlers::metadata_overrides::load_display,
    },
    state::AppState,
};

use super::{
    Page, PageParams, Sql, conflict, db_page, hydrate_titles, internal, item_visible, mutate, name,
    remember, replay, visible_sql,
};

const ENTRY_ITEMS: &str = "LEFT JOIN movies m ON e.item_type='movie' AND m.id=e.item_id
    LEFT JOIN episodes ep ON e.item_type='episode' AND ep.id=e.item_id";

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/playlists", get(list).post(create))
        .route(
            "/api/v1/playlists/:id",
            get(read).patch(rename).delete(remove),
        )
        .route("/api/v1/playlists/:id/entries", get(entries).post(append))
        .route(
            "/api/v1/playlists/:id/entries/:entry_id",
            axum::routing::patch(move_entry).delete(remove_entry),
        )
}

#[derive(Serialize)]
struct PlaylistSummary {
    id: String,
    name: String,
    revision: i64,
    visible_count: i64,
}

impl PlaylistSummary {
    fn from_row(row: AnyRow) -> ApiResult<Self> {
        Ok(Self {
            id: row.try_get("id").map_err(internal)?,
            name: row.try_get("name").map_err(internal)?,
            revision: row.try_get("revision").map_err(internal)?,
            visible_count: row.try_get("visible_count").map_err(internal)?,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    request_id: Uuid,
    name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rename {
    name: String,
    expected_revision: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectRevision {
    expected_revision: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EntryInput {
    #[serde(rename = "type")]
    kind: String,
    id: Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Append {
    entry_id: Uuid,
    item: EntryInput,
    expected_revision: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Move {
    before_entry_id: Option<Uuid>,
    expected_revision: i64,
}

#[derive(Serialize)]
struct EntriesPage {
    revision: i64,
    #[serde(flatten)]
    page: Page<Value>,
}

#[derive(Serialize)]
struct Added {
    entry: Value,
    playlist: PlaylistSummary,
}

#[derive(sqlx::FromRow)]
struct StoredEntry {
    item_type: String,
    item_id: String,
    position: i64,
}

fn input<T>(body: Result<Json<T>, JsonRejection>) -> ApiResult<T> {
    body.map(|Json(payload)| payload)
        .map_err(|_| ApiError::bad_request("invalid playlist request"))
}

fn checked_revision(actual: i64, expected: i64) -> ApiResult<()> {
    if expected < 1 {
        return Err(ApiError::bad_request("expected_revision must be positive"));
    }
    if actual != expected {
        return Err(conflict());
    }
    Ok(())
}

fn playlist_not_found() -> ApiError {
    ApiError::not_found("playlist not found")
}

fn entry_not_found() -> ApiError {
    ApiError::not_found("playlist entry not found")
}

fn summary_sql(principal: &CurrentPrincipal, access: &Access) -> Sql {
    let mut sql = Sql::new("");
    let home = sql.bind(principal.home_id.to_string());
    let profile = sql.bind(principal.profile_id.to_string());
    let visible = visible_sql(access, &mut sql, "e.item_type", "e.item_id", false);
    sql.text = format!(
        "SELECT p.id,p.name,p.revision,CAST((
           SELECT COUNT(*) FROM curation_playlist_entries e {ENTRY_ITEMS}
           WHERE e.playlist_id=p.id AND (m.id IS NOT NULL OR ep.id IS NOT NULL) AND ({visible})
         ) AS BIGINT) AS visible_count
         FROM curation_playlists p WHERE p.home_id={home} AND p.profile_id={profile}"
    );
    sql
}

async fn summary(
    state: &AppState,
    principal: &CurrentPrincipal,
    access: &Access,
    id: Uuid,
) -> ApiResult<PlaylistSummary> {
    let mut sql = summary_sql(principal, access);
    let id = sql.bind(id.to_string());
    sql.text.push_str(&format!(" AND p.id={id}"));
    let row = sql
        .fetch_all(&state.db_pool)
        .await?
        .pop()
        .ok_or_else(playlist_not_found)?;
    PlaylistSummary::from_row(row)
}

async fn list(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Query(params): Query<PageParams>,
) -> ApiResult<Json<Page<PlaylistSummary>>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let mut sql = summary_sql(&principal, &access);
    sql.text.push_str(" ORDER BY p.name,p.id");
    let Page {
        items,
        next_cursor,
        total,
    } = db_page(&state, sql, &params, "playlists", &principal, None).await?;
    let items = items
        .into_iter()
        .map(PlaylistSummary::from_row)
        .collect::<ApiResult<Vec<_>>>()?;
    Ok(Json(Page {
        items,
        next_cursor,
        total,
    }))
}

async fn read(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<PlaylistSummary>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    Ok(Json(summary(&state, &principal, &access, id).await?))
}

async fn create(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    body: Result<Json<Create>, JsonRejection>,
) -> ApiResult<Json<PlaylistSummary>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let body = input(body)?;
    if body.request_id.is_nil() {
        return Err(ApiError::bad_request("request_id must be a nonzero UUID"));
    }
    let name = name(body.name)?;
    let request_id = body.request_id.to_string();
    let mut tx = mutate(&state, &principal, &headers, false).await?;
    let id = if let Some(saved) =
        replay(&mut tx, &principal, "playlist.create", &request_id, &name).await?
    {
        serde_json::from_value(saved).map_err(internal)?
    } else {
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO curation_playlists(id,home_id,profile_id,name) VALUES($1,$2,$3,$4)",
        )
        .bind(id.to_string())
        .bind(principal.home_id.to_string())
        .bind(principal.profile_id.to_string())
        .bind(&name)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
        remember(
            &mut tx,
            &principal,
            "playlist.create",
            &request_id,
            &name,
            &json!(id),
        )
        .await?;
        id
    };
    tx.commit().await.map_err(internal)?;
    Ok(Json(summary(&state, &principal, &access, id).await?))
}

async fn playlist_revision(
    db: &mut AnyConnection,
    principal: &CurrentPrincipal,
    id: Uuid,
) -> ApiResult<i64> {
    sqlx::query_scalar(
        "SELECT revision FROM curation_playlists WHERE id=$1 AND home_id=$2 AND profile_id=$3",
    )
    .bind(id.to_string())
    .bind(principal.home_id.to_string())
    .bind(principal.profile_id.to_string())
    .fetch_optional(db)
    .await
    .map_err(internal)?
    .ok_or_else(playlist_not_found)
}

async fn increment_revision(db: &mut AnyConnection, id: Uuid, previous: i64) -> ApiResult<()> {
    let changed = sqlx::query(
        "UPDATE curation_playlists SET revision=revision+1 WHERE id=$1 AND revision=$2",
    )
    .bind(id.to_string())
    .bind(previous)
    .execute(db)
    .await
    .map_err(internal)?;
    if changed.rows_affected() != 1 {
        return Err(conflict());
    }
    Ok(())
}

async fn rename(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Result<Json<Rename>, JsonRejection>,
) -> ApiResult<Json<PlaylistSummary>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let body = input(body)?;
    let name = name(body.name)?;
    let mut tx = mutate(&state, &principal, &headers, false).await?;
    let current = playlist_revision(&mut tx, &principal, id).await?;
    checked_revision(current, body.expected_revision)?;
    sqlx::query(
        "UPDATE curation_playlists SET name=$1,revision=revision+1
         WHERE id=$2 AND revision=$3 AND name<>$1",
    )
    .bind(name)
    .bind(id.to_string())
    .bind(current)
    .execute(&mut *tx)
    .await
    .map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(Json(summary(&state, &principal, &access, id).await?))
}

async fn remove(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Query(body): Query<ExpectRevision>,
) -> ApiResult<StatusCode> {
    principal.require(Capability::LibraryRead)?;
    let mut tx = mutate(&state, &principal, &headers, false).await?;
    let current = playlist_revision(&mut tx, &principal, id).await?;
    checked_revision(current, body.expected_revision)?;
    sqlx::query("DELETE FROM curation_playlists WHERE id=$1 AND revision=$2")
        .bind(id.to_string())
        .bind(current)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

fn entries_sql(
    principal: &CurrentPrincipal,
    access: &Access,
    id: Uuid,
    revision: i64,
    entry_id: Option<Uuid>,
) -> Sql {
    let mut sql = Sql::new("");
    let home = sql.bind(principal.home_id.to_string());
    let profile = sql.bind(principal.profile_id.to_string());
    let playlist = sql.bind(id.to_string());
    let revision = sql.bind(revision.to_string());
    let filter = entry_id
        .map(|id| format!(" AND e.id={}", sql.bind(id.to_string())))
        .unwrap_or_default();
    let visible = visible_sql(access, &mut sql, "e.item_type", "e.item_id", false);
    let playable = if principal.has_capability(Capability::MediaPlay) {
        visible_sql(access, &mut sql, "e.item_type", "e.item_id", true)
    } else {
        "FALSE".to_owned()
    };
    sql.text = format!(
        "SELECT e.id,e.item_type,e.item_id,s.id AS series_id,s.library_type AS series_kind,
                ep.title AS episode_title,CAST(ep.season_number AS BIGINT) AS season_number,
                CAST(ep.episode_number AS BIGINT) AS episode_number,
                CAST(ep.absolute_episode_number AS BIGINT) AS absolute_episode_number,
                CAST(ep.runtime_seconds AS BIGINT) AS runtime_seconds,
                CAST(CASE WHEN ({playable}) THEN 1 ELSE 0 END AS BIGINT) AS playable
         FROM curation_playlist_entries e JOIN curation_playlists p ON p.id=e.playlist_id
         {ENTRY_ITEMS}
         LEFT JOIN series s ON s.id=ep.series_id
         WHERE p.home_id={home} AND p.profile_id={profile} AND p.id={playlist}
           AND p.revision=CAST({revision} AS BIGINT){filter}
           AND (m.id IS NOT NULL OR ep.id IS NOT NULL) AND ({visible})
         ORDER BY e.position,e.id"
    );
    sql
}

struct EntryProjection {
    id: String,
    item_type: String,
    item_id: String,
    card_key: (String, String),
    episode: Option<Value>,
    playable: bool,
}

impl EntryProjection {
    fn from_row(row: AnyRow) -> ApiResult<Self> {
        let item_type: String = row.try_get("item_type").map_err(internal)?;
        let item_id: String = row.try_get("item_id").map_err(internal)?;
        let (card_key, episode) = if item_type == "episode" {
            let title: Option<String> = row.try_get("episode_title").map_err(internal)?;
            let season_number: i64 = row.try_get("season_number").map_err(internal)?;
            let episode_number: i64 = row.try_get("episode_number").map_err(internal)?;
            let absolute_number: Option<i64> =
                row.try_get("absolute_episode_number").map_err(internal)?;
            let runtime: Option<i64> = row.try_get("runtime_seconds").map_err(internal)?;
            let series_id = row.try_get("series_id").map_err(internal)?;
            let series_kind = row.try_get("series_kind").map_err(internal)?;
            (
                (series_kind, series_id),
                Some(json!({
                    "id": item_id,
                    "title": title,
                    "season_number": season_number,
                    "episode_number": episode_number,
                    "absolute_episode_number": absolute_number,
                    "runtime_seconds": runtime,
                })),
            )
        } else {
            ((item_type.clone(), item_id.clone()), None)
        };
        Ok(Self {
            id: row.try_get("id").map_err(internal)?,
            item_type,
            item_id,
            card_key,
            episode,
            playable: row.try_get::<i64, _>("playable").map_err(internal)? != 0,
        })
    }

    fn render(self, card: &Value, episode_title: Option<&str>) -> Value {
        let play = self.playable.then(|| {
            if self.episode.is_some() {
                json!({"media_item_id": self.card_key.1, "preferred_episode_id": self.item_id})
            } else {
                json!({"media_item_id": self.item_id})
            }
        });
        let display = match self.episode {
            Some(mut episode) => {
                if let Some(title) = episode_title {
                    episode["title"] = Value::String(title.to_owned());
                }
                json!({"series": card, "episode": episode})
            }
            None => card.clone(),
        };
        json!({
            "entry_id": self.id,
            "item": {"type": self.item_type, "id": self.item_id},
            "display": display,
            "play": play,
        })
    }
}

async fn hydrate_entries(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    access: &Access,
    rows: Vec<AnyRow>,
) -> ApiResult<Vec<Value>> {
    let entries = rows
        .into_iter()
        .map(EntryProjection::from_row)
        .collect::<ApiResult<Vec<_>>>()?;
    let mut keys: Vec<_> = entries.iter().map(|entry| entry.card_key.clone()).collect();
    keys.sort();
    keys.dedup();
    let mut cards = HashMap::new();
    for card in hydrate_titles(state, principal, headers, access, &keys).await? {
        let key = (card.card.r#type.clone(), card.card.id.clone());
        cards.insert(key, serde_json::to_value(card).map_err(internal)?);
    }
    let mut episode_keys: Vec<_> = entries
        .iter()
        .filter(|entry| entry.episode.is_some())
        .map(|entry| (entry.item_type.clone(), entry.item_id.clone()))
        .collect();
    episode_keys.sort_unstable();
    episode_keys.dedup();
    let episode_display = load_display(state, principal.home_id, &episode_keys).await?;
    let mut result = Vec::with_capacity(entries.len());
    for entry in entries {
        let card = cards.get(&entry.card_key).ok_or_else(conflict)?;
        let title = episode_display
            .get(&(entry.item_type.clone(), entry.item_id.clone()))
            .and_then(|entry| entry.fields.title.as_deref());
        result.push(entry.render(card, title));
    }
    Ok(result)
}

async fn entries(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Query(params): Query<PageParams>,
) -> ApiResult<Json<EntriesPage>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let revision = {
        let mut db = state.db_pool.acquire().await.map_err(internal)?;
        playlist_revision(&mut db, &principal, id).await?
    };
    let scope = format!("playlist.entries:{id}");
    let sql = entries_sql(&principal, &access, id, revision, None);
    let Page {
        items,
        next_cursor,
        total,
    } = db_page(&state, sql, &params, &scope, &principal, Some(revision)).await?;
    let items = hydrate_entries(&state, &principal, &headers, &access, items).await?;
    let mut db = state.db_pool.acquire().await.map_err(internal)?;
    checked_revision(playlist_revision(&mut db, &principal, id).await?, revision)?;
    Ok(Json(EntriesPage {
        revision,
        page: Page {
            items,
            next_cursor,
            total,
        },
    }))
}

async fn stored_entry(
    db: &mut AnyConnection,
    playlist: Uuid,
    entry: Uuid,
) -> ApiResult<StoredEntry> {
    sqlx::query_as(
        "SELECT item_type,item_id,position FROM curation_playlist_entries WHERE playlist_id=$1 AND id=$2",
    )
    .bind(playlist.to_string())
    .bind(entry.to_string())
    .fetch_optional(db)
    .await
    .map_err(internal)?
    .ok_or_else(entry_not_found)
}

async fn last_position(db: &mut AnyConnection, playlist: Uuid) -> ApiResult<i64> {
    sqlx::query_scalar(
        "SELECT CAST(COALESCE(MAX(position),0) AS BIGINT) FROM curation_playlist_entries WHERE playlist_id=$1",
    )
    .bind(playlist.to_string())
    .fetch_one(db)
    .await
    .map_err(internal)
}

async fn append(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Result<Json<Append>, JsonRejection>,
) -> ApiResult<Json<Added>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let body = input(body)?;
    let item_type = body.item.kind.as_str();
    if body.entry_id.is_nil() || !matches!(item_type, "movie" | "episode") {
        return Err(ApiError::bad_request(
            "a nonzero entry_id and movie or exact episode are required",
        ));
    }
    let item_id = body.item.id.to_string();
    let operation = format!("playlist.append:{id}");
    let entry_id = body.entry_id.to_string();
    let payload = json!({"type":item_type,"id":item_id}).to_string();
    let mut tx = mutate(&state, &principal, &headers, false).await?;
    let current = playlist_revision(&mut tx, &principal, id).await?;
    let replayed = replay(&mut tx, &principal, &operation, &entry_id, &payload)
        .await?
        .is_some();
    let existing = match stored_entry(&mut tx, id, body.entry_id).await {
        Ok(entry) => Some(entry),
        Err(ApiError::NotFound(_)) if !replayed => None,
        Err(error) => return Err(error),
    };
    if let Some(entry) = existing {
        if entry.item_type != item_type || entry.item_id != item_id {
            return Err(ApiError::structured(
                StatusCode::CONFLICT,
                "curation_request_conflict",
                "This entry ID was already used for a different item.",
                None,
            ));
        }
        if !item_visible(&mut tx, &access, item_type, &item_id, false).await? {
            return Err(entry_not_found());
        }
    } else {
        checked_revision(current, body.expected_revision)?;
        if !item_visible(&mut tx, &access, item_type, &item_id, false).await? {
            return Err(ApiError::not_found("media not found"));
        }
        let position = last_position(&mut tx, id)
            .await?
            .checked_add(1)
            .ok_or_else(|| internal("playlist position exhausted"))?;
        sqlx::query(
            "INSERT INTO curation_playlist_entries(id,playlist_id,item_type,item_id,position)
             VALUES($1,$2,$3,$4,$5)",
        )
        .bind(&entry_id)
        .bind(id.to_string())
        .bind(item_type)
        .bind(&item_id)
        .bind(position)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
        increment_revision(&mut tx, id, current).await?;
        remember(
            &mut tx,
            &principal,
            &operation,
            &entry_id,
            &payload,
            &json!(entry_id),
        )
        .await?;
    }
    tx.commit().await.map_err(internal)?;
    let playlist = summary(&state, &principal, &access, id).await?;
    let rows = entries_sql(
        &principal,
        &access,
        id,
        playlist.revision,
        Some(body.entry_id),
    )
    .fetch_all(&state.db_pool)
    .await?;
    let entry = hydrate_entries(&state, &principal, &headers, &access, rows)
        .await?
        .pop()
        .ok_or_else(entry_not_found)?;
    Ok(Json(Added { entry, playlist }))
}

async fn move_entry(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path((id, entry_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
    body: Result<Json<Move>, JsonRejection>,
) -> ApiResult<Json<PlaylistSummary>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let body = input(body)?;
    let mut tx = mutate(&state, &principal, &headers, false).await?;
    let revision = playlist_revision(&mut tx, &principal, id).await?;
    checked_revision(revision, body.expected_revision)?;
    let entry = stored_entry(&mut tx, id, entry_id).await?;
    if !item_visible(&mut tx, &access, &entry.item_type, &entry.item_id, false).await? {
        return Err(entry_not_found());
    }
    let new_position = if let Some(before) = body.before_entry_id {
        let target = stored_entry(&mut tx, id, before).await.map_err(|error| {
            if matches!(error, ApiError::NotFound(_)) {
                conflict()
            } else {
                error
            }
        })?;
        if !item_visible(&mut tx, &access, &target.item_type, &target.item_id, false).await? {
            return Err(conflict());
        }
        if target.position > entry.position {
            target.position - 1
        } else {
            target.position
        }
    } else {
        last_position(&mut tx, id).await?
    };

    if new_position != entry.position {
        let delta = if new_position > entry.position {
            -1_i64
        } else {
            1_i64
        };
        sqlx::query(
            "UPDATE curation_playlist_entries
             SET position=CASE WHEN id=$1 THEN $2 ELSE position+$3 END
             WHERE playlist_id=$4 AND position BETWEEN $5 AND $6",
        )
        .bind(entry_id.to_string())
        .bind(new_position)
        .bind(delta)
        .bind(id.to_string())
        .bind(entry.position.min(new_position))
        .bind(entry.position.max(new_position))
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
        increment_revision(&mut tx, id, revision).await?;
    }
    tx.commit().await.map_err(internal)?;
    Ok(Json(summary(&state, &principal, &access, id).await?))
}

async fn remove_entry(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path((id, entry_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
    Query(body): Query<ExpectRevision>,
) -> ApiResult<Json<PlaylistSummary>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let mut tx = mutate(&state, &principal, &headers, false).await?;
    let revision = playlist_revision(&mut tx, &principal, id).await?;
    checked_revision(revision, body.expected_revision)?;
    let entry = stored_entry(&mut tx, id, entry_id).await?;
    if !item_visible(&mut tx, &access, &entry.item_type, &entry.item_id, false).await? {
        return Err(entry_not_found());
    }
    sqlx::query("DELETE FROM curation_playlist_entries WHERE playlist_id=$1 AND id=$2")
        .bind(id.to_string())
        .bind(entry_id.to_string())
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    sqlx::query(
        "UPDATE curation_playlist_entries SET position=position-1 WHERE playlist_id=$1 AND position>$2",
    )
    .bind(id.to_string())
    .bind(entry.position)
    .execute(&mut *tx)
    .await
    .map_err(internal)?;
    increment_revision(&mut tx, id, revision).await?;
    tx.commit().await.map_err(internal)?;
    Ok(Json(summary(&state, &principal, &access, id).await?))
}
