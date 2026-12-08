//! Local, authorized curation over existing catalog identities.
use axum::{
    Router,
    extract::{DefaultBodyLimit, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Any, AnyConnection, AnyPool, Row, Transaction, any::AnyRow};

use super::library::{
    LibraryQuery,
    browse::{self as library_browse, BrowseCard},
    visible_file_exists,
};
use crate::{
    auth::sessions::parse_timestamp,
    authz::Capability,
    db::DatabaseDriver,
    family::Access,
    http::{
        auth::{AccountAuthTransport, CurrentPrincipal, load_principal_for_session},
        error::{ApiError, ApiResult},
        owner::require_server_owner,
    },
    state::AppState,
};

mod collections;
mod discovery;
mod playlists;
mod ratings;
mod recommendation_rows;
mod watchlist;

pub(crate) fn routes(state: &AppState) -> Router<AppState> {
    if !state.settings.library_curation.enabled {
        return Router::new();
    }
    collections::routes()
        .merge(playlists::routes())
        .merge(ratings::routes())
        .merge(discovery::routes())
        .merge(watchlist::routes())
        .merge(recommendation_rows::routes())
        .layer(DefaultBodyLimit::max(8 * 1024))
        .layer(middleware::from_fn_with_state(state.clone(), private))
}

pub(super) async fn private(
    State(state): State<AppState>,
    request: Request,
    next: middleware::Next,
) -> Response {
    let principal = request.extensions().get::<CurrentPrincipal>().cloned();
    let mut response = next.run(request).await;
    if response.status().is_success() {
        // A page can span several database reads. Do not return its old projection after an
        // intervening profile switch or access change.
        if let Some(old) = principal {
            let scope =
                load_principal_for_session(&state, old.user_id, old.account_session_id).await;
            match scope {
                Ok(current)
                    if current.home_id == old.home_id
                        && current.profile_id == old.profile_id
                        && current.profile_selection_revision == old.profile_selection_revision
                        && current.capability_revision == old.capability_revision
                        && current.role == old.role
                        && current.has_capability(Capability::LibraryRead) => {}
                Ok(_) => response = conflict().into_response(),
                Err(error) => response = error.into_response(),
            }
        }
    } else if response.status() == StatusCode::UNPROCESSABLE_ENTITY
        || (response.status() == StatusCode::BAD_REQUEST
            && response
                .headers()
                .get(header::CONTENT_TYPE)
                .is_none_or(|value| !value.as_bytes().starts_with(b"application/json")))
    {
        response = ApiError::bad_request("Invalid library curation request.").into_response();
    }
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

#[derive(Serialize)]
pub struct CurationCapabilities {
    collections: bool,
    smart_collections: bool,
    playlists: bool,
    ratings: bool,
    discovery: bool,
    watchlist: bool,
    recommendation_rows: bool,
    metadata_overrides: bool,
}

pub(super) fn capabilities(
    state: &AppState,
    principal: &CurrentPrincipal,
) -> Option<CurationCapabilities> {
    (state.settings.library_curation.enabled && principal.has_capability(Capability::LibraryRead))
        .then_some(CurationCapabilities {
            collections: true,
            smart_collections: true,
            playlists: true,
            ratings: true,
            discovery: true,
            watchlist: true,
            recommendation_rows: true,
            metadata_overrides: true,
        })
}

fn internal(error: impl std::fmt::Display) -> ApiError {
    tracing::error!(%error, "library curation query failed");
    ApiError::internal("library curation query failed")
}

fn conflict() -> ApiError {
    ApiError::structured(
        StatusCode::CONFLICT,
        "curation_revision_conflict",
        "The list or your access changed. Reload before editing again.",
        None,
    )
}

fn name(input: String) -> ApiResult<String> {
    let input = input.trim();
    if input.is_empty() || input.chars().count() > 128 || input.chars().any(char::is_control) {
        return Err(ApiError::bad_request("name must contain 1–128 characters"));
    }
    Ok(input.to_owned())
}

async fn can_edit(state: &AppState, principal: &CurrentPrincipal) -> bool {
    principal.has_capability(Capability::SettingsManage)
        && require_server_owner(state, principal).await.is_ok()
}

pub(super) async fn mutate(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    owner: bool,
) -> ApiResult<Transaction<'static, Any>> {
    principal.require(Capability::LibraryRead)?;
    if principal.transport == AccountAuthTransport::Query {
        return Err(ApiError::forbidden(
            "use an account session to edit your library",
        ));
    }
    if owner {
        principal.require(Capability::SettingsManage)?;
        require_server_owner(state, principal).await?;
    }
    super::marketplace::validate_mutation_transport(
        &state.auth_service,
        principal.transport,
        principal.account_session_id,
        principal.csrf_revision,
        headers,
    )?;
    let mut tx = match state.db_driver {
        DatabaseDriver::Sqlite => state.db_pool.begin_with("BEGIN IMMEDIATE").await,
        DatabaseDriver::Postgres => state.db_pool.begin().await,
    }
    .map_err(internal)?;
    // Lock the same home first as the family management transactions. Selection, membership,
    // and access revisions are rechecked without changing account, home, or profile data.
    if state.db_driver == DatabaseDriver::Postgres {
        sqlx::query("SELECT id FROM homes WHERE id=$1 FOR UPDATE")
            .bind(principal.home_id.to_string())
            .fetch_optional(&mut *tx)
            .await
            .map_err(internal)?
            .ok_or_else(conflict)?;
    }
    let owner_condition = if owner {
        "AND m.role='owner' AND h.owner_user_id=s.user_id AND p.profile_type='account'
         AND EXISTS (SELECT 1 FROM marketplace_preferences mp WHERE mp.singleton=1
             AND (mp.home_id=h.id OR (mp.home_id IS NULL AND (SELECT COUNT(*) FROM homes)=1)))"
    } else {
        ""
    };
    let lock = if state.db_driver == DatabaseDriver::Postgres {
        "FOR UPDATE OF s, p, m, r"
    } else {
        ""
    };
    let expires = sqlx::query_scalar::<_, String>(&format!(
        "SELECT CAST(s.expires_at AS TEXT) FROM account_sessions s
         JOIN homes h ON h.id=s.home_id
         JOIN profiles p ON p.id=s.active_profile_id AND p.home_id=h.id
         JOIN home_members m ON m.home_id=h.id AND m.user_id=s.user_id
         JOIN profile_authorization_revisions r ON r.profile_id=p.id AND r.home_id=h.id
         WHERE s.id=$1 AND s.user_id=$2 AND h.id=$3 AND p.id=$4
           AND s.profile_selection_revision=$5 AND r.revision=$6
           AND s.csrf_revision=$7 AND s.revoked_at IS NULL AND p.archived_at IS NULL
           AND m.status='active' {owner_condition} {lock}"
    ))
    .bind(principal.account_session_id.to_string())
    .bind(principal.user_id.to_string())
    .bind(principal.home_id.to_string())
    .bind(principal.profile_id.to_string())
    .bind(principal.profile_selection_revision)
    .bind(principal.capability_revision)
    .bind(principal.csrf_revision)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal)?
    .ok_or_else(conflict)?;
    if parse_timestamp(&expires).map_err(internal)? <= chrono::Utc::now() {
        return Err(ApiError::unauthorized("account session expired"));
    }
    Ok(tx)
}

#[derive(Clone)]
struct Sql {
    text: String,
    values: Vec<String>,
}

impl Sql {
    fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            values: Vec::new(),
        }
    }

    fn bind(&mut self, value: impl Into<String>) -> String {
        self.values.push(value.into());
        format!("${}", self.values.len())
    }

    fn merge(&mut self, nested: Self) -> String {
        let offset = self.values.len();
        if offset == 0 || nested.values.is_empty() {
            self.values.extend(nested.values);
            return nested.text;
        }
        self.values.extend(nested.values);
        let mut rewritten = String::with_capacity(nested.text.len());
        let mut rest = nested.text.as_str();
        while let Some(dollar) = rest.find('$') {
            rewritten.push_str(&rest[..=dollar]);
            rest = &rest[dollar + 1..];
            let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
            if digits != 0 {
                let position = rest[..digits].parse::<usize>().expect("internal SQL bind");
                rewritten.push_str(&(position + offset).to_string());
                rest = &rest[digits..];
            }
        }
        rewritten.push_str(rest);
        rewritten
    }

    async fn fetch_all(self, db: &AnyPool) -> ApiResult<Vec<AnyRow>> {
        let mut query = sqlx::query(&self.text);
        for value in &self.values {
            query = query.bind(value);
        }
        query.fetch_all(db).await.map_err(internal)
    }

    async fn fetch_all_in(self, db: &mut AnyConnection) -> ApiResult<Vec<AnyRow>> {
        let mut query = sqlx::query(&self.text);
        for value in &self.values {
            query = query.bind(value);
        }
        query.fetch_all(db).await.map_err(internal)
    }
}

impl From<LibraryQuery> for Sql {
    fn from(query: LibraryQuery) -> Self {
        let (text, values) = query.into_parts();
        Self { text, values }
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
struct CatalogFilter {
    library_id: Option<String>,
    kind: Option<String>,
    genre: Option<String>,
    year: Option<i32>,
}

async fn catalog_selection(
    state: &AppState,
    access: &Access,
    filter: &CatalogFilter,
    playable: bool,
) -> ApiResult<Sql> {
    library_browse::curation_catalog(
        state,
        access,
        filter.library_id.clone(),
        filter.kind.clone(),
        filter.genre.clone(),
        filter.year,
        playable,
    )
    .await
    .map(Into::into)
}

fn visible_sql(access: &Access, sql: &mut Sql, kind: &str, id: &str, playable: bool) -> String {
    if playable {
        let play = access.clone().for_play();
        let mut query = LibraryQuery::default();
        let movies = visible_file_exists(&play, &mut query, "movie", id, None, None);
        let episodes = visible_file_exists(&play, &mut query, "episode", id, None, None);
        let series = super::library::playable_title_sql(&play, &mut query, kind, id, None, None);
        query.sql = format!(
            "(({kind}='movie' AND {movies}) OR ({kind}='episode' AND {episodes}) OR
              ({kind} IN ('series','anime') AND {series}))"
        );
        return sql.merge(query.into());
    }
    let titles = access.title_sql(kind, id, None, None, |value| sql.bind(value));
    let episode = access.episode_sql(id, None, None, None, |value| sql.bind(value));
    format!(
        "(({kind} IN ('movie','series','anime') AND {titles}) OR ({kind}='episode' AND {episode}))"
    )
}

pub(super) async fn item_visible(
    db: &mut AnyConnection,
    access: &Access,
    kind: &str,
    id: &str,
    playable: bool,
) -> ApiResult<bool> {
    let (table, type_filter) = match kind {
        "movie" => ("movies", ""),
        "series" | "anime" => ("series", "AND item.library_type=$2"),
        "episode" => ("episodes", ""),
        _ => return Ok(false),
    };
    let mut sql = Sql::new("");
    let key = sql.bind(id);
    let kind_bind = sql.bind(kind);
    // Reference both binds on each database even when visibility is unrestricted.
    let visible = visible_sql(access, &mut sql, &kind_bind, "item.id", playable);
    sql.text =
        format!("SELECT item.id FROM {table} item WHERE item.id={key} {type_filter} AND {visible}");
    Ok(!sql.fetch_all_in(db).await?.is_empty())
}

async fn hydrate_titles(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    access: &Access,
    keys: &[(String, String)],
) -> ApiResult<Vec<BrowseCard>> {
    library_browse::curation_hydrate(state, principal, headers, access, keys).await
}

#[derive(Clone, Default, Deserialize)]
struct PageParams {
    limit: Option<usize>,
    cursor: Option<String>,
    #[serde(default)]
    include_total: bool,
}

#[derive(Serialize)]
struct Page<T> {
    items: Vec<T>,
    next_cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total: Option<i64>,
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    scope: String,
    offset: usize,
}

impl PageParams {
    fn window(
        &self,
        scope: &str,
        principal: &CurrentPrincipal,
        revision: Option<i64>,
    ) -> ApiResult<(String, usize, usize)> {
        let scoped = serde_json::to_vec(&(
            scope,
            principal.home_id,
            principal.profile_id,
            principal.account_session_id,
            principal.profile_selection_revision,
            principal.capability_revision,
            revision,
        ))
        .map_err(internal)?;
        let fingerprint = URL_SAFE_NO_PAD.encode(Sha256::digest(scoped));
        let limit = self.limit.unwrap_or(50);
        if !(1..=100).contains(&limit) {
            return Err(ApiError::bad_request("limit must be between 1 and 100"));
        }
        let invalid = || ApiError::bad_request("cursor is invalid; reload from the first page");
        let offset = if let Some(cursor) = &self.cursor {
            if cursor.len() > 256 {
                return Err(invalid());
            }
            let decoded: Cursor =
                serde_json::from_slice(&URL_SAFE_NO_PAD.decode(cursor).map_err(|_| invalid())?)
                    .map_err(|_| invalid())?;
            if decoded.scope != fingerprint || decoded.offset > i32::MAX as usize {
                return Err(invalid());
            }
            decoded.offset
        } else {
            0
        };
        Ok((fingerprint, offset, limit))
    }
}

fn next_cursor(fingerprint: String, offset: usize, more: bool) -> ApiResult<Option<String>> {
    if !more {
        return Ok(None);
    }
    serde_json::to_vec(&Cursor {
        scope: fingerprint,
        offset,
    })
    .map(|bytes| Some(URL_SAFE_NO_PAD.encode(bytes)))
    .map_err(internal)
}

fn page<T>(
    items: Vec<T>,
    params: &PageParams,
    scope: &str,
    principal: &CurrentPrincipal,
    revision: Option<i64>,
) -> ApiResult<Page<T>> {
    let (fingerprint, offset, limit) = params.window(scope, principal, revision)?;
    let count = items.len();
    Ok(Page {
        items: items.into_iter().skip(offset).take(limit).collect(),
        next_cursor: next_cursor(fingerprint, offset + limit, count > offset + limit)?,
        total: params.include_total.then_some(count as i64),
    })
}

async fn db_page(
    state: &AppState,
    mut selection: Sql,
    params: &PageParams,
    scope: &str,
    principal: &CurrentPrincipal,
    revision: Option<i64>,
) -> ApiResult<Page<AnyRow>> {
    let (fingerprint, offset, limit) = params.window(scope, principal, revision)?;
    let total = if params.include_total {
        let mut count = selection.clone();
        count.text = format!(
            "SELECT CAST(COUNT(*) AS BIGINT) AS total FROM ({}) counted",
            count.text
        );
        Some(
            count.fetch_all(&state.db_pool).await?[0]
                .try_get("total")
                .map_err(internal)?,
        )
    } else {
        None
    };
    selection
        .text
        .push_str(&format!(" LIMIT {} OFFSET {offset}", limit + 1));
    let mut items = selection.fetch_all(&state.db_pool).await?;
    let more = items.len() > limit;
    items.truncate(limit);
    Ok(Page {
        items,
        next_cursor: next_cursor(fingerprint, offset + limit, more)?,
        total,
    })
}

async fn title_page(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    access: &Access,
    selection: Sql,
    params: PageParams,
    revision: Option<i64>,
    scope: &str,
) -> ApiResult<Page<BrowseCard>> {
    let page = db_page(state, selection, &params, scope, principal, revision).await?;
    let keys = page
        .items
        .iter()
        .map(|row| Ok((row.try_get("kind")?, row.try_get("id")?)))
        .collect::<Result<Vec<_>, sqlx::Error>>()
        .map_err(internal)?;
    Ok(Page {
        items: hydrate_titles(state, principal, headers, access, &keys).await?,
        next_cursor: page.next_cursor,
        total: page.total,
    })
}

async fn replay(
    db: &mut AnyConnection,
    principal: &CurrentPrincipal,
    operation: &str,
    request_id: &str,
    payload: &str,
) -> ApiResult<Option<Value>> {
    let row = sqlx::query(
        "SELECT payload,response FROM curation_retries WHERE
         home_id=$1 AND profile_id=$2 AND operation=$3 AND request_id=$4",
    )
    .bind(principal.home_id.to_string())
    .bind(principal.profile_id.to_string())
    .bind(operation)
    .bind(request_id)
    .fetch_optional(db)
    .await
    .map_err(internal)?;
    let Some(row) = row else { return Ok(None) };
    if row.try_get::<String, _>("payload").map_err(internal)? != payload {
        return Err(ApiError::structured(
            StatusCode::CONFLICT,
            "curation_request_conflict",
            "This request ID was already used for a different change.",
            None,
        ));
    }
    serde_json::from_str(&row.try_get::<String, _>("response").map_err(internal)?)
        .map(Some)
        .map_err(internal)
}

async fn remember(
    db: &mut AnyConnection,
    principal: &CurrentPrincipal,
    operation: &str,
    request_id: &str,
    payload: &str,
    response: &Value,
) -> ApiResult<()> {
    let home = principal.home_id.to_string();
    let profile = principal.profile_id.to_string();
    let now = chrono::Utc::now();
    let cutoff = (now - chrono::Duration::days(1))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    sqlx::query(
        "DELETE FROM curation_retries WHERE home_id=$1 AND profile_id=$2 AND created_at<$3",
    )
    .bind(&home)
    .bind(&profile)
    .bind(cutoff)
    .execute(&mut *db)
    .await
    .map_err(internal)?;
    sqlx::query(
        "INSERT INTO curation_retries (home_id,profile_id,operation,request_id,payload,response,created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7)",
    )
    .bind(home)
    .bind(profile)
    .bind(operation)
    .bind(request_id)
    .bind(payload)
    .bind(response.to_string())
    .bind(now.format("%Y-%m-%d %H:%M:%S").to_string())
    .execute(db)
    .await
    .map_err(internal)?;
    Ok(())
}
