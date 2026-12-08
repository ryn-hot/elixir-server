//! Full, read-only local catalog. The deployed array endpoint remains in the parent module.
use super::{LibraryItemResponse, LibraryQuery, WatchScope, parse_language_header};
use crate::{
    authz::Capability,
    db::DatabaseDriver,
    family::Access,
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
    },
    state::AppState,
};
use axum::{
    Json,
    extract::{Query, State},
    http::HeaderMap,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{AnyPool, Row};

#[path = "library_browse/cards.rs"]
mod cards;
#[path = "library_browse/query.rs"]
mod query;
#[cfg(test)]
#[path = "library_browse/tests.rs"]
mod tests;

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum View {
    #[default]
    All,
    RecentlyAdded,
    ContinueWatching,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Sort {
    Title,
    Year,
    Added,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Order {
    Asc,
    Desc,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrowseQuery {
    library_id: Option<String>,
    kind: Option<String>,
    q: Option<String>,
    year: Option<i32>,
    genre: Option<String>,
    view: Option<View>,
    sort: Option<Sort>,
    order: Option<Order>,
    root_id: Option<String>,
    path: Option<String>,
    limit: Option<usize>,
    cursor: Option<String>,
    #[serde(default)]
    include_total: bool,
}

#[derive(Serialize)]
pub struct Page<T> {
    items: Vec<T>,
    next_cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total: Option<i64>,
}

#[derive(Serialize)]
pub struct BrowseCard {
    #[serde(flatten)]
    pub(crate) card: LibraryItemResponse,
    added_at: String,
}

#[derive(Serialize)]
pub struct Folder {
    name: String,
    path: String,
}

#[derive(Serialize)]
struct Scope {
    library_id: Option<String>,
    library_kind: Option<String>,
    default_library: bool,
    root_id: Option<String>,
    path: String,
    kind: Option<String>,
    q: Option<String>,
    year: Option<i32>,
    genre: Option<String>,
    sort: Sort,
    order: Order,
    view: View,
    folders: bool,
}

// A cursor is a position, never an authority. Every page evaluates the caller's current scope.
#[derive(Debug, Serialize, Deserialize)]
struct Position {
    version: u8,
    scope: String,
    missing: i64,
    key: String,
    kind: String,
    id: String,
}

fn invalid_cursor() -> ApiError {
    ApiError::bad_request(
        "cursor is invalid or belongs to another catalog query; refresh from the first page",
    )
}

impl Position {
    fn decode(encoded: &str, expected: &str, scope: &Scope) -> ApiResult<Self> {
        if encoded.len() > 32_768 {
            return Err(invalid_cursor());
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| invalid_cursor())?;
        let position: Self = serde_json::from_slice(&bytes).map_err(|_| invalid_cursor())?;
        if position.version != 1
            || position.scope != expected
            || !(0..=1).contains(&position.missing)
            || position.id.is_empty()
            || (scope.sort == Sort::Year && position.key.parse::<i64>().is_err())
        {
            return Err(invalid_cursor());
        }
        Ok(position)
    }

    fn encode(&self) -> ApiResult<String> {
        serde_json::to_vec(self)
            .map(|b| URL_SAFE_NO_PAD.encode(b))
            .map_err(internal)
    }
}

fn internal(e: impl std::fmt::Display) -> ApiError {
    ApiError::internal(e.to_string())
}

fn bounded_text(input: Option<&str>, max: usize) -> ApiResult<Option<String>> {
    let Some(value) = input.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if value.len() > max || value.chars().any(char::is_control) {
        return Err(ApiError::bad_request(
            "catalog filter contains unsupported characters or exceeds its size limit",
        ));
    }
    Ok(Some(value.to_string()))
}

fn validate_folder(path: &str) -> ApiResult<()> {
    if path.is_empty() {
        return Ok(());
    }
    // The walker serializes native filename components joined by '/'. A colon, backslash,
    // or newline can be part of a real Unix filename. The key is used only for a bound
    // observation lookup. Validate components using the same platform that enumerated them.
    if path.contains('\0')
        || path
            .split('/')
            .any(|part| std::path::Path::new(part).file_name() != Some(std::ffi::OsStr::new(part)))
    {
        return Err(ApiError::bad_request(
            "path must be a root-relative folder using / separators",
        ));
    }
    Ok(())
}

impl Scope {
    async fn resolve(
        pool: &AnyPool,
        params: &BrowseQuery,
        folders: bool,
        access: &Access,
    ) -> ApiResult<Self> {
        let mut library_id = bounded_text(params.library_id.as_deref(), 160)?;
        let root_id = bounded_text(params.root_id.as_deref(), 160)?;
        let path = params.path.clone().unwrap_or_default();
        validate_folder(&path)?;
        if (folders || !path.is_empty()) && root_id.is_none() {
            return Err(ApiError::bad_request("folder navigation requires root_id"));
        }
        if (folders || root_id.is_some()) && !access.folders_allowed() {
            return Err(ApiError::forbidden(
                "folder navigation is unavailable for this profile",
            ));
        }
        if library_id
            .as_deref()
            .is_some_and(|id| !access.allows_library(id))
        {
            return Err(ApiError::not_found("library does not exist"));
        }
        let kind = bounded_text(params.kind.as_deref(), 20)?;
        if kind
            .as_deref()
            .is_some_and(|k| !matches!(k, "movie" | "series" | "anime"))
        {
            return Err(ApiError::bad_request(
                "kind must be movie, series, or anime",
            ));
        }
        let mut library_kind = None;
        let mut default_library = false;
        if let Some(root) = root_id.as_deref() {
            let linked =
                sqlx::query_scalar::<_, String>("SELECT library_id FROM library_roots WHERE id=$1")
                    .bind(root)
                    .fetch_optional(pool)
                    .await
                    .map_err(internal)?
                    .ok_or_else(|| ApiError::not_found("library root does not exist"))?;
            if !access.allows_library(&linked) {
                return Err(ApiError::not_found("library root does not exist"));
            }
            if library_id.as_ref().is_some_and(|id| id != &linked) {
                return Err(ApiError::not_found(
                    "library root does not belong to this library",
                ));
            }
            library_id = Some(linked);
        }
        if let Some(id) = library_id.as_deref() {
            let row = sqlx::query("SELECT media_type, CAST(is_default AS BIGINT) AS is_default FROM library_catalog WHERE id=$1")
                .bind(id).fetch_optional(pool).await.map_err(internal)?
                .ok_or_else(|| ApiError::not_found("library does not exist"))?;
            library_kind = Some(row.try_get("media_type").map_err(internal)?);
            default_library = row.try_get::<i64, _>("is_default").map_err(internal)? != 0;
        }
        let view = params.view.unwrap_or_default();
        if (folders && (params.sort.is_some() || params.order.is_some() || view != View::All))
            || (view != View::All && (params.sort.is_some() || params.order.is_some()))
        {
            return Err(ApiError::bad_request(
                "folder and Home views define their own ordering",
            ));
        }
        let sort = params.sort.unwrap_or(if view == View::All {
            Sort::Title
        } else {
            Sort::Added
        });
        let order = params.order.unwrap_or(if sort == Sort::Added {
            Order::Desc
        } else {
            Order::Asc
        });
        Ok(Self {
            library_id,
            library_kind,
            default_library,
            root_id,
            path,
            kind,
            sort,
            order,
            view,
            folders,
            q: bounded_text(params.q.as_deref(), 512)?,
            year: params.year,
            genre: bounded_text(params.genre.as_deref(), 256)?,
        })
    }
}

struct KeyPage {
    items: Vec<(String, String)>,
    next_cursor: Option<String>,
    total: Option<i64>,
}

async fn keys(
    pool: &AnyPool,
    driver: DatabaseDriver,
    account: &str,
    profile: &str,
    access: &Access,
    params: &BrowseQuery,
    scope: &Scope,
) -> ApiResult<KeyPage> {
    let limit = params.limit.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return Err(ApiError::bad_request("limit must be between 1 and 100"));
    }
    let fingerprint_input = if access.enforces_family() {
        serde_json::to_vec(&(account, profile, access.revision(), scope))
    } else {
        serde_json::to_vec(&(account, profile, scope))
    }
    .map_err(internal)?;
    let fingerprint = URL_SAFE_NO_PAD.encode(Sha256::digest(fingerprint_input));
    let position = params
        .cursor
        .as_deref()
        .map(|p| Position::decode(p, &fingerprint, scope))
        .transpose()?;
    let statement = query::build(
        driver,
        scope,
        &WatchScope::new(account, access),
        access,
        position.as_ref(),
        limit,
        params.include_total,
    );
    let rows = statement.fetch(pool).await?;
    let total = if params.include_total {
        Some(
            rows.first()
                .ok_or_else(|| internal("missing count row"))?
                .try_get("total")
                .map_err(internal)?,
        )
    } else {
        None
    };
    let mut items = Vec::with_capacity(limit);
    let mut last = None;
    let mut next_cursor = None;
    for row in rows {
        let Some(id) = row.try_get::<Option<String>, _>("id").map_err(internal)? else {
            continue;
        };
        if items.len() == limit {
            next_cursor = last.as_ref().map(Position::encode).transpose()?;
            break;
        }
        let kind: String = row.try_get("kind").map_err(internal)?;
        last = Some(Position {
            version: 1,
            scope: fingerprint.clone(),
            missing: row.try_get("missing").map_err(internal)?,
            key: row.try_get("cursor_key").map_err(internal)?,
            id: id.clone(),
            kind: kind.clone(),
        });
        items.push((kind, id));
    }
    Ok(KeyPage {
        items,
        next_cursor,
        total,
    })
}

pub(in crate::http::handlers) async fn curation_catalog(
    state: &AppState,
    access: &Access,
    library_id: Option<String>,
    kind: Option<String>,
    genre: Option<String>,
    year: Option<i32>,
    playable: bool,
) -> ApiResult<LibraryQuery> {
    let query = BrowseQuery {
        library_id,
        kind,
        genre,
        year,
        ..BrowseQuery::default()
    };
    let scope = Scope::resolve(&state.db_pool, &query, false, access).await?;
    Ok(query::curation_catalog(
        state.db_driver,
        &scope,
        access,
        playable,
    ))
}

pub(in crate::http::handlers) async fn curation_hydrate(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    access: &Access,
    keys: &[(String, String)],
) -> ApiResult<Vec<BrowseCard>> {
    let scope = Scope::resolve(&state.db_pool, &BrowseQuery::default(), false, access).await?;
    let watch = WatchScope::new(&principal.user_id.to_string(), access);
    cards::hydrate(
        state,
        principal.home_id,
        &watch,
        access,
        &scope,
        keys,
        &parse_language_header(headers),
    )
    .await
}

pub async fn items(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Query(params): Query<BrowseQuery>,
) -> ApiResult<Json<Page<BrowseCard>>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let account = principal.user_id.to_string();
    let watch = WatchScope::new(&account, &access);
    let scope = Scope::resolve(&state.db_pool, &params, false, &access).await?;
    let page = keys(
        &state.db_pool,
        state.db_driver,
        &account,
        &principal.profile_id.to_string(),
        &access,
        &params,
        &scope,
    )
    .await?;
    let items = cards::hydrate(
        &state,
        principal.home_id,
        &watch,
        &access,
        &scope,
        &page.items,
        &parse_language_header(&headers),
    )
    .await?;
    Ok(Json(Page {
        items,
        next_cursor: page.next_cursor,
        total: page.total,
    }))
}

pub async fn folders(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Query(params): Query<BrowseQuery>,
) -> ApiResult<Json<Page<Folder>>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let scope = Scope::resolve(&state.db_pool, &params, true, &access).await?;
    let page = keys(
        &state.db_pool,
        state.db_driver,
        &principal.user_id.to_string(),
        &principal.profile_id.to_string(),
        &access,
        &params,
        &scope,
    )
    .await?;
    let items = page
        .items
        .into_iter()
        .map(|(_, name)| {
            let path = if scope.path.is_empty() {
                name.clone()
            } else {
                format!("{}/{name}", scope.path)
            };
            Folder { name, path }
        })
        .collect();
    Ok(Json(Page {
        items,
        next_cursor: page.next_cursor,
        total: page.total,
    }))
}
