//! Owner-authored display metadata, applied after catalog selection and access checks.
use std::collections::{HashMap, HashSet};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use serde::{Deserialize, Serialize};
use sqlx::{AnyConnection, Row};
use uuid::Uuid;

use super::{
    library::LibraryQuery,
    library_curation::{item_visible, mutate, private},
};
use crate::{
    authz::Capability,
    family::Access,
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
        owner::require_server_owner,
    },
    state::AppState,
};

mod artwork;
mod nfo;

const MAX_BATCH_EDITS: usize = 25;

pub(crate) fn routes(state: &AppState) -> Router<AppState> {
    if !state.settings.library_curation.enabled {
        return Router::new();
    }
    Router::new()
        .route(
            "/api/v1/items/:item_type/:item_id/metadata-overrides",
            get(settings)
                .put(edit)
                .layer(DefaultBodyLimit::max(128 * 1024)),
        )
        .route(
            "/api/v1/items/:item_type/:item_id/metadata-overrides/import/preview",
            post(preview).layer(DefaultBodyLimit::max(384 * 1024 + 1024)),
        )
        .route(
            "/api/v1/items/:item_type/:item_id/metadata-overrides/artwork",
            put(upload_artwork)
                .delete(clear_artwork)
                .layer(DefaultBodyLimit::max(artwork::MAX_UPLOAD_BYTES)),
        )
        .route(
            "/api/v1/library/metadata-overrides/batch",
            put(edit_batch).layer(DefaultBodyLimit::max(512 * 1024)),
        )
        .route("/api/v1/library/metadata-artwork/:id", get(read_artwork))
        .layer(middleware::from_fn_with_state(state.clone(), private))
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::http::handlers) struct OverrideFields {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(in crate::http::handlers) title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(in crate::http::handlers) description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(in crate::http::handlers) year: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(in crate::http::handlers) genres: Option<Vec<String>>,
}

impl OverrideFields {
    fn validate(mut self, kind: Kind) -> ApiResult<Self> {
        if kind == Kind::Episode && (self.year.is_some() || self.genres.is_some()) {
            return Err(ApiError::bad_request(
                "episode overrides support title and description",
            ));
        }
        self.title = self.title.map(|s| text(s, 256, false, false)).transpose()?;
        self.description = self
            .description
            .map(|s| text(s, 16_384, true, true))
            .transpose()?;
        if self.year.is_some_and(|year| !(1800..=9999).contains(&year)) {
            return Err(ApiError::bad_request("year must be between 1800 and 9999"));
        }
        if let Some(genres) = &mut self.genres {
            if genres.len() > 32 {
                return Err(ApiError::bad_request("provide at most 32 genres"));
            }
            let mut seen = HashSet::new();
            let mut normalized = Vec::with_capacity(genres.len());
            for genre in std::mem::take(genres) {
                let genre = text(genre, 80, false, false)?;
                if seen.insert(genre.to_lowercase()) {
                    normalized.push(genre);
                }
            }
            *genres = normalized;
        }
        Ok(self)
    }
}

fn text(input: String, max: usize, empty: bool, multiline: bool) -> ApiResult<String> {
    let input = input.trim();
    let invalid = |ch: char| ch.is_control() && !(multiline && matches!(ch, '\n' | '\r' | '\t'));
    if (!empty && input.is_empty()) || input.chars().count() > max || input.chars().any(invalid) {
        return Err(ApiError::bad_request(format!(
            "metadata text must be valid plain text with at most {max} characters"
        )));
    }
    Ok(input.to_owned())
}

#[derive(Clone, Copy, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Movie,
    Series,
    Anime,
    Episode,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Movie => "movie",
            Self::Series => "series",
            Self::Anime => "anime",
            Self::Episode => "episode",
        }
    }

    fn storage(self) -> Self {
        match self {
            Self::Anime => Self::Series,
            kind => kind,
        }
    }
}

#[derive(Clone, Copy)]
struct Target {
    kind: Kind,
    id: Uuid,
}

impl Target {
    async fn require(self, db: &mut AnyConnection, access: &Access) -> ApiResult<()> {
        if item_visible(db, access, self.kind.as_str(), &self.id.to_string(), false).await? {
            Ok(())
        } else {
            Err(ApiError::not_found("media not found"))
        }
    }
}

#[derive(Default)]
struct Saved {
    revision: i64,
    fields: OverrideFields,
    artwork_id: Option<String>,
}

impl Saved {
    fn view(self) -> Settings {
        Settings {
            revision: self.revision,
            fields: self.fields,
            artwork_url: self.artwork_id.as_deref().map(artwork_url),
        }
    }

    fn check_revision(&self, expected: i64) -> ApiResult<()> {
        if expected < 0 {
            return Err(ApiError::bad_request(
                "expected_revision must be non-negative",
            ));
        }
        if expected != self.revision {
            return Err(revision_conflict());
        }
        Ok(())
    }

    fn advance(&mut self) -> ApiResult<()> {
        self.revision = self.revision.checked_add(1).ok_or_else(revision_conflict)?;
        Ok(())
    }
}

#[derive(Serialize)]
struct Settings {
    revision: i64,
    fields: OverrideFields,
    #[serde(skip_serializing_if = "Option::is_none")]
    artwork_url: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Edit {
    expected_revision: i64,
    fields: OverrideFields,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    edits: Vec<BatchItem>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchItem {
    #[serde(rename = "type")]
    kind: Kind,
    id: Uuid,
    expected_revision: i64,
    fields: OverrideFields,
}

#[derive(Serialize)]
struct BatchResult {
    items: Vec<EditedItem>,
}

#[derive(Serialize)]
struct EditedItem {
    #[serde(rename = "type")]
    kind: Kind,
    id: Uuid,
    #[serde(flatten)]
    settings: Settings,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Import {
    nfo: String,
}

#[derive(Serialize)]
struct Preview {
    fields: OverrideFields,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Revision {
    expected_revision: i64,
}

fn internal(error: impl std::fmt::Display) -> ApiError {
    tracing::error!(%error, "library metadata override failed");
    ApiError::internal("library metadata override failed")
}

fn revision_conflict() -> ApiError {
    ApiError::structured(
        StatusCode::CONFLICT,
        "curation_revision_conflict",
        "The metadata changed. Reload the item before editing again.",
        None,
    )
}

fn artwork_url(id: &str) -> String {
    format!("/api/v1/library/metadata-artwork/{id}")
}

async fn require_owner(state: &AppState, principal: &CurrentPrincipal) -> ApiResult<Access> {
    principal.require(Capability::LibraryRead)?;
    principal.require(Capability::SettingsManage)?;
    require_server_owner(state, principal).await?;
    Access::load(state, principal).await
}

async fn load(db: &mut AnyConnection, home: &str, target: Target) -> ApiResult<Saved> {
    let row = sqlx::query(
        "SELECT revision,fields_json,artwork_id FROM library_metadata_overrides
         WHERE home_id=$1 AND item_type=$2 AND item_id=$3",
    )
    .bind(home)
    .bind(target.kind.storage().as_str())
    .bind(target.id.to_string())
    .fetch_optional(db)
    .await
    .map_err(internal)?;
    let Some(row) = row else {
        return Ok(Saved::default());
    };
    Ok(Saved {
        revision: row.try_get("revision").map_err(internal)?,
        fields: serde_json::from_str(&row.try_get::<String, _>("fields_json").map_err(internal)?)
            .map_err(internal)?,
        artwork_id: row.try_get("artwork_id").map_err(internal)?,
    })
}

enum ArtworkChange {
    Keep,
    Replace(Vec<u8>),
    Clear,
}

async fn save(
    db: &mut AnyConnection,
    home: &str,
    target: Target,
    values: &Saved,
    artwork_change: ArtworkChange,
) -> ApiResult<()> {
    let kind = target.kind.storage();
    let id = target.id.to_string();
    let (art, bytes, replace) = match artwork_change {
        ArtworkChange::Keep => (None, None, false),
        ArtworkChange::Replace(bytes) => (values.artwork_id.as_deref(), Some(bytes), true),
        ArtworkChange::Clear => (None, None, true),
    };
    sqlx::query(
        "INSERT INTO library_metadata_overrides
         (home_id,item_type,item_id,movie_id,series_id,episode_id,fields_json,revision,artwork_id,artwork_bytes)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
         ON CONFLICT (home_id,item_type,item_id) DO UPDATE SET
           fields_json=excluded.fields_json, revision=excluded.revision,
           artwork_id=CASE WHEN $11=1 THEN excluded.artwork_id ELSE library_metadata_overrides.artwork_id END,
           artwork_bytes=CASE WHEN $11=1 THEN excluded.artwork_bytes ELSE library_metadata_overrides.artwork_bytes END",
    )
    .bind(home)
    .bind(kind.as_str())
    .bind(&id)
    .bind((kind == Kind::Movie).then_some(id.as_str()))
    .bind((kind == Kind::Series).then_some(id.as_str()))
    .bind((kind == Kind::Episode).then_some(id.as_str()))
    .bind(serde_json::to_string(&values.fields).map_err(internal)?)
    .bind(values.revision)
    .bind(art)
    .bind(bytes)
    .bind(i32::from(replace))
    .execute(db)
    .await
    .map_err(internal)?;
    Ok(())
}

async fn settings(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path((kind, id)): Path<(Kind, Uuid)>,
) -> ApiResult<Json<Settings>> {
    let access = require_owner(&state, &principal).await?;
    let mut db = state.db_pool.acquire().await.map_err(internal)?;
    let target = Target { kind, id };
    target.require(&mut db, &access).await?;
    Ok(Json(
        load(&mut db, &principal.home_id.to_string(), target)
            .await?
            .view(),
    ))
}

async fn preview(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path((kind, id)): Path<(Kind, Uuid)>,
    Json(input): Json<Import>,
) -> ApiResult<Json<Preview>> {
    let access = require_owner(&state, &principal).await?;
    let target = Target { kind, id };
    let mut db = state.db_pool.acquire().await.map_err(internal)?;
    target.require(&mut db, &access).await?;
    drop(db);
    let fields = nfo::parse(kind.as_str(), &input.nfo)?.validate(kind)?;
    Ok(Json(Preview { fields }))
}

async fn edit(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path((kind, id)): Path<(Kind, Uuid)>,
    Json(input): Json<Edit>,
) -> ApiResult<Json<Settings>> {
    let access = require_owner(&state, &principal).await?;
    let target = Target { kind, id };
    let fields = input.fields.validate(kind)?;
    let mut tx = mutate(&state, &principal, &headers, true).await?;
    let saved = change_fields(
        &mut tx,
        &access,
        &principal.home_id.to_string(),
        target,
        input.expected_revision,
        fields,
    )
    .await?;
    tx.commit().await.map_err(internal)?;
    Ok(Json(saved.view()))
}

async fn change_fields(
    db: &mut AnyConnection,
    access: &Access,
    home: &str,
    target: Target,
    expected: i64,
    fields: OverrideFields,
) -> ApiResult<Saved> {
    target.require(db, access).await?;
    let mut saved = load(db, home, target).await?;
    saved.check_revision(expected)?;
    if saved.fields != fields {
        saved.fields = fields;
        saved.advance()?;
        save(db, home, target, &saved, ArtworkChange::Keep).await?;
    }
    Ok(saved)
}

async fn edit_batch(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(input): Json<Batch>,
) -> ApiResult<Json<BatchResult>> {
    let access = require_owner(&state, &principal).await?;
    if input.edits.is_empty() || input.edits.len() > MAX_BATCH_EDITS {
        return Err(ApiError::bad_request("provide 1–25 metadata edits"));
    }
    let mut unique = HashSet::new();
    let edits = input
        .edits
        .into_iter()
        .map(|edit| {
            if !unique.insert((edit.kind.storage(), edit.id)) {
                return Err(ApiError::bad_request(
                    "a title may occur only once per batch",
                ));
            }
            Ok((
                Target {
                    kind: edit.kind,
                    id: edit.id,
                },
                edit.expected_revision,
                edit.fields.validate(edit.kind)?,
            ))
        })
        .collect::<ApiResult<Vec<_>>>()?;

    let mut tx = mutate(&state, &principal, &headers, true).await?;
    let home = principal.home_id.to_string();
    let mut items = Vec::with_capacity(edits.len());
    for (target, expected, fields) in edits {
        let saved = change_fields(&mut tx, &access, &home, target, expected, fields).await?;
        items.push(EditedItem {
            kind: target.kind,
            id: target.id,
            settings: saved.view(),
        });
    }
    tx.commit().await.map_err(internal)?;
    Ok(Json(BatchResult { items }))
}

async fn upload_artwork(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path((kind, id)): Path<(Kind, Uuid)>,
    Query(query): Query<Revision>,
    body: Bytes,
) -> ApiResult<Json<Settings>> {
    let access = require_owner(&state, &principal).await?;
    let bytes = tokio::task::spawn_blocking(move || artwork::normalize(&body))
        .await
        .map_err(internal)??;
    let mut tx = mutate(&state, &principal, &headers, true).await?;
    let home = principal.home_id.to_string();
    let target = Target { kind, id };
    target.require(&mut tx, &access).await?;
    let mut saved = load(&mut tx, &home, target).await?;
    saved.check_revision(query.expected_revision)?;
    saved.advance()?;
    saved.artwork_id = Some(Uuid::new_v4().to_string());
    save(
        &mut tx,
        &home,
        target,
        &saved,
        ArtworkChange::Replace(bytes),
    )
    .await?;
    tx.commit().await.map_err(internal)?;
    Ok(Json(saved.view()))
}

async fn clear_artwork(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path((kind, id)): Path<(Kind, Uuid)>,
    Query(query): Query<Revision>,
) -> ApiResult<Json<Settings>> {
    let access = require_owner(&state, &principal).await?;
    let mut tx = mutate(&state, &principal, &headers, true).await?;
    let home = principal.home_id.to_string();
    let target = Target { kind, id };
    target.require(&mut tx, &access).await?;
    let mut saved = load(&mut tx, &home, target).await?;
    saved.check_revision(query.expected_revision)?;
    if saved.artwork_id.take().is_some() {
        saved.advance()?;
        save(&mut tx, &home, target, &saved, ArtworkChange::Clear).await?;
    }
    tx.commit().await.map_err(internal)?;
    Ok(Json(saved.view()))
}

async fn read_artwork(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
) -> ApiResult<Response> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let home = principal.home_id.to_string();
    let id = id.to_string();
    let mut db = state.db_pool.acquire().await.map_err(internal)?;
    let row = sqlx::query(
        "SELECT o.item_id, CASE WHEN o.item_type='series' THEN s.library_type ELSE o.item_type END AS kind
         FROM library_metadata_overrides o LEFT JOIN series s ON s.id=o.series_id
         WHERE o.home_id=$1 AND o.artwork_id=$2",
    )
    .bind(&home)
    .bind(&id)
    .fetch_optional(&mut *db)
    .await
    .map_err(internal)?
    .ok_or_else(|| ApiError::not_found("artwork not found"))?;
    let kind: String = row.try_get("kind").map_err(internal)?;
    let item_id: String = row.try_get("item_id").map_err(internal)?;
    if !item_visible(&mut db, &access, &kind, &item_id, false).await? {
        return Err(ApiError::not_found("artwork not found"));
    }
    let image = sqlx::query_scalar::<_, Vec<u8>>(
        "SELECT artwork_bytes FROM library_metadata_overrides WHERE home_id=$1 AND artwork_id=$2",
    )
    .bind(&home)
    .bind(id)
    .fetch_optional(&mut *db)
    .await
    .map_err(internal)?
    .ok_or_else(|| ApiError::not_found("artwork not found"))?;
    Ok((
        [
            (header::CONTENT_TYPE, "image/jpeg"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        image,
    )
        .into_response())
}

pub(in crate::http::handlers) struct DisplayOverride {
    pub(in crate::http::handlers) fields: OverrideFields,
    pub(in crate::http::handlers) artwork_url: Option<String>,
}

pub(in crate::http::handlers) async fn load_display(
    state: &AppState,
    home_id: Uuid,
    keys: &[(String, String)],
) -> ApiResult<HashMap<(String, String), DisplayOverride>> {
    let mut display = HashMap::new();
    if !state.settings.library_curation.enabled || keys.is_empty() {
        return Ok(display);
    }
    // Only select overrides for cards that the requesting handler has already authorized.
    for chunk in keys.chunks(200) {
        let mut query = LibraryQuery::default();
        let home = query.bind(home_id.to_string());
        let mut requested = HashMap::new();
        for (kind, id) in chunk {
            let storage = if kind == "anime" {
                "series"
            } else {
                kind.as_str()
            };
            requested.insert((storage, id.as_str()), (kind, id));
        }
        let choices = requested
            .keys()
            .map(|(kind, id)| {
                let kind = query.bind(*kind);
                let id = query.bind(*id);
                format!("(item_type={kind} AND item_id={id})")
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        query.sql = format!(
            "SELECT item_type,item_id,fields_json,artwork_id FROM library_metadata_overrides
             WHERE home_id={home} AND ({choices}) AND (fields_json<>'{{}}' OR artwork_id IS NOT NULL)"
        );
        for row in query.fetch(&state.db_pool).await? {
            let kind: &str = row.try_get("item_type").map_err(internal)?;
            let id: &str = row.try_get("item_id").map_err(internal)?;
            if let Some((kind, id)) = requested.get(&(kind, id)) {
                let fields = row.try_get::<&str, _>("fields_json").map_err(internal)?;
                let artwork_id = row
                    .try_get::<Option<String>, _>("artwork_id")
                    .map_err(internal)?;
                display.insert(
                    ((*kind).clone(), (*id).clone()),
                    DisplayOverride {
                        fields: serde_json::from_str(fields).map_err(internal)?,
                        artwork_url: artwork_id.as_deref().map(artwork_url),
                    },
                );
            }
        }
    }
    Ok(display)
}
