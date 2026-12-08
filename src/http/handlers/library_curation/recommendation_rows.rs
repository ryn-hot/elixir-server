use std::collections::HashSet;

use axum::{
    Json, Router,
    extract::{Query, State},
    http::HeaderMap,
    routing::get,
};
use serde::{Deserialize, Serialize};
use sqlx::{AnyConnection, Row};
use uuid::Uuid;

use super::{
    BrowseCard, CatalogFilter, PageParams, Sql, catalog_selection, collections, conflict,
    discovery, internal, mutate, name, title_page,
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

const MAX_ROWS: usize = 16;
const PREVIEW_ITEMS: usize = 12;

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/library/recommendation-rows", get(effective))
        .route(
            "/api/v1/library/recommendation-rows/settings",
            get(settings).put(replace),
        )
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Surface {
    Home,
    Library,
}

impl Surface {
    fn as_str(self) -> &'static str {
        match self {
            Self::Home => "home",
            Self::Library => "library",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scope {
    surface: Surface,
    library_id: Option<String>,
}

impl Scope {
    fn validate(&self) -> ApiResult<()> {
        match (self.surface, self.library_id.as_deref()) {
            (Surface::Home, None) => Ok(()),
            (Surface::Library, Some(id))
                if !id.is_empty()
                    && id.len() <= 128
                    && id == id.trim()
                    && !id.chars().any(char::is_control) =>
            {
                Ok(())
            }
            _ => Err(ApiError::bad_request(
                "provide a valid library ID for the library surface only",
            )),
        }
    }

    fn library_key(&self) -> &str {
        self.library_id.as_deref().unwrap_or_default()
    }

    async fn require_visible(&self, state: &AppState, access: &Access) -> ApiResult<()> {
        self.validate()?;
        if let Some(id) = &self.library_id {
            catalog_selection(
                state,
                access,
                &CatalogFilter {
                    library_id: Some(id.clone()),
                    ..CatalogFilter::default()
                },
                false,
            )
            .await?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    Collection,
    RecentlyAdded,
    Unwatched,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct RowSettings {
    id: Uuid,
    source: Source,
    #[serde(skip_serializing_if = "Option::is_none")]
    collection_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    enabled: bool,
}

#[derive(Default, Serialize)]
struct Layout {
    revision: i64,
    rows: Vec<RowSettings>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RowChange {
    id: Option<Uuid>,
    source: Source,
    collection_id: Option<Uuid>,
    title: Option<String>,
    enabled: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Replace {
    expected_revision: i64,
    rows: Vec<RowChange>,
}

#[derive(Serialize)]
struct RenderedRows {
    rows: Vec<RenderedRow>,
}

#[derive(Serialize)]
struct RenderedRow {
    id: Uuid,
    source: Source,
    title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    collection_id: Option<Uuid>,
    items: Vec<BrowseCard>,
}

async fn load(db: &mut AnyConnection, home: &str, scope: &Scope) -> ApiResult<Layout> {
    let row = sqlx::query(
        "SELECT revision,rows_json FROM curation_recommendation_layouts
         WHERE home_id=$1 AND surface=$2 AND library_id=$3",
    )
    .bind(home)
    .bind(scope.surface.as_str())
    .bind(scope.library_key())
    .fetch_optional(db)
    .await
    .map_err(internal)?;
    let Some(row) = row else {
        return Ok(Layout::default());
    };
    Ok(Layout {
        revision: row.try_get("revision").map_err(internal)?,
        rows: serde_json::from_str(&row.try_get::<String, _>("rows_json").map_err(internal)?)
            .map_err(internal)?,
    })
}

async fn read_layout(state: &AppState, home: &str, scope: &Scope) -> ApiResult<Layout> {
    let mut db = state.db_pool.acquire().await.map_err(internal)?;
    load(&mut db, home, scope).await
}

async fn effective(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Query(scope): Query<Scope>,
) -> ApiResult<Json<RenderedRows>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    scope.require_visible(&state, &access).await?;
    let mut rows = Vec::new();
    if !principal.has_capability(Capability::MediaPlay) {
        return Ok(Json(RenderedRows { rows }));
    }
    let home = principal.home_id.to_string();
    let layout = read_layout(&state, &home, &scope).await?;
    for row in layout.rows.into_iter().filter(|row| row.enabled) {
        if let Some(row) = render_row(&state, &principal, &headers, &access, &scope, row).await? {
            rows.push(row);
        }
    }
    if !rows.is_empty() && read_layout(&state, &home, &scope).await?.revision != layout.revision {
        return Err(conflict());
    }
    Ok(Json(RenderedRows { rows }))
}

async fn render_row(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    access: &Access,
    scope: &Scope,
    row: RowSettings,
) -> ApiResult<Option<RenderedRow>> {
    let (selection, default_title, revision) = match row.source {
        Source::Collection => {
            let Some(id) = row.collection_id else {
                return Ok(None);
            };
            let collection = collections::recommendation_selection(
                state,
                principal,
                access,
                scope.library_id.as_deref(),
                &id.to_string(),
            )
            .await?;
            let Some(collection) = collection else {
                return Ok(None);
            };
            (
                collection.selection,
                collection.name,
                Some(collection.revision),
            )
        }
        Source::RecentlyAdded => {
            let mut selection = catalog_selection(
                state,
                access,
                &CatalogFilter {
                    library_id: scope.library_id.clone(),
                    ..CatalogFilter::default()
                },
                true,
            )
            .await?;
            selection.text = format!(
                "SELECT kind,id FROM ({}) recent ORDER BY added DESC,kind DESC,id DESC",
                selection.text,
            );
            (selection, "Recently Added".to_owned(), None)
        }
        Source::Unwatched => (
            discovery::recommendation_selection(state, principal, access, scope.library_id.clone())
                .await?,
            "Unwatched".to_owned(),
            None,
        ),
    };

    let items = title_page(
        state,
        principal,
        headers,
        access,
        selection,
        PageParams {
            limit: Some(PREVIEW_ITEMS),
            ..PageParams::default()
        },
        revision,
        &format!("recommendation-row/{}", row.id),
    )
    .await?
    .items;
    Ok((!items.is_empty()).then(|| RenderedRow {
        id: row.id,
        source: row.source,
        title: row.title.unwrap_or(default_title),
        collection_id: row.collection_id,
        items,
    }))
}

async fn settings(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Query(scope): Query<Scope>,
) -> ApiResult<Json<Layout>> {
    principal.require(Capability::LibraryRead)?;
    principal.require(Capability::SettingsManage)?;
    require_server_owner(&state, &principal).await?;
    let access = Access::load(&state, &principal).await?;
    scope.require_visible(&state, &access).await?;
    read_layout(&state, &principal.home_id.to_string(), &scope)
        .await
        .map(Json)
}

async fn replace(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Query(scope): Query<Scope>,
    Json(input): Json<Replace>,
) -> ApiResult<Json<Layout>> {
    scope.validate()?;
    if input.rows.len() > MAX_ROWS || input.expected_revision < 0 {
        return Err(ApiError::bad_request(
            "provide at most 16 recommendation rows and a non-negative revision",
        ));
    }
    let mut tx = mutate(&state, &principal, &headers, true).await?;
    let home = principal.home_id.to_string();
    if let Some(id) = &scope.library_id {
        sqlx::query_scalar::<_, String>("SELECT id FROM library_catalog WHERE id=$1")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(internal)?
            .ok_or_else(|| ApiError::not_found("library was not found"))?;
    }
    let current = load(&mut tx, &home, &scope).await?;
    if current.revision != input.expected_revision {
        return Err(conflict());
    }
    let rows = normalized_rows(input.rows, &current.rows)?;
    require_new_collections(&mut tx, &home, &current.rows, &rows).await?;
    if rows == current.rows {
        tx.commit().await.map_err(internal)?;
        return Ok(Json(current));
    }
    let revision = current.revision.checked_add(1).ok_or_else(conflict)?;
    sqlx::query(
        "INSERT INTO curation_recommendation_layouts (home_id,surface,library_id,revision,rows_json)
         VALUES ($1,$2,$3,$4,$5)
         ON CONFLICT (home_id,surface,library_id) DO UPDATE SET
           revision=excluded.revision,rows_json=excluded.rows_json",
    )
    .bind(home)
    .bind(scope.surface.as_str())
    .bind(scope.library_key())
    .bind(revision)
    .bind(serde_json::to_string(&rows).map_err(internal)?)
    .execute(&mut *tx)
    .await
    .map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(Json(Layout { revision, rows }))
}

async fn require_new_collections(
    db: &mut AnyConnection,
    home: &str,
    previous: &[RowSettings],
    rows: &[RowSettings],
) -> ApiResult<()> {
    // An owner can still reorder or disable a row whose existing collection was withdrawn.
    let references: HashSet<_> = rows
        .iter()
        .filter(|row| {
            !previous.iter().any(|old| {
                old.id == row.id
                    && old.source == row.source
                    && old.collection_id == row.collection_id
            })
        })
        .filter_map(|row| row.collection_id)
        .collect();
    if references.is_empty() {
        return Ok(());
    }
    let mut sql = Sql::new("");
    let home = sql.bind(home);
    let ids = references
        .iter()
        .map(|id| sql.bind(id.to_string()))
        .collect::<Vec<_>>()
        .join(",");
    sql.text = format!(
        "SELECT id FROM curation_collections WHERE home_id={home} AND published AND id IN ({ids})"
    );
    if sql.fetch_all_in(db).await?.len() != references.len() {
        return Err(ApiError::not_found("published collection was not found"));
    }
    Ok(())
}

fn normalized_rows(input: Vec<RowChange>, previous: &[RowSettings]) -> ApiResult<Vec<RowSettings>> {
    let mut available: HashSet<_> = previous.iter().map(|row| row.id).collect();
    input
        .into_iter()
        .map(|row| {
            if (row.source == Source::Collection) != row.collection_id.is_some() {
                return Err(ApiError::bad_request(
                    "provide a collection ID for collection rows only",
                ));
            }
            let id = match row.id {
                Some(id) if available.remove(&id) => id,
                Some(_) => {
                    return Err(ApiError::bad_request(
                        "unknown or duplicate recommendation row ID",
                    ));
                }
                None => Uuid::new_v4(),
            };
            Ok(RowSettings {
                id,
                source: row.source,
                collection_id: row.collection_id,
                title: row.title.map(name).transpose()?,
                enabled: row.enabled.unwrap_or(true),
            })
        })
        .collect()
}
