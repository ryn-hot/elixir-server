use std::{collections::HashMap, path::Path as FsPath};

use axum::{
    Json,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use uuid::Uuid;

use super::library::LibraryQuery;
use crate::{
    authz::Capability,
    family::Access,
    http::{
        auth::{AccountAuthTransport, CurrentPrincipal},
        error::{ApiError, ApiResult},
        owner::require_server_owner,
    },
    library::{
        folder_scans::{LibraryScanJob, protected_scan_paths},
        local_folders::validate_root,
    },
    library_catalog::{self as catalog, CatalogError, LibraryDefinition, LibraryRoot},
    state::AppState,
};

fn catalog_error(err: anyhow::Error) -> ApiError {
    match err.downcast_ref::<CatalogError>() {
        Some(CatalogError::InvalidName | CatalogError::InvalidType) => {
            ApiError::bad_request(err.to_string())
        }
        Some(CatalogError::UnknownLibrary) => ApiError::not_found(err.to_string()),
        Some(CatalogError::NameTaken | CatalogError::DefaultLibrary) => {
            ApiError::conflict(err.to_string())
        }
        None => {
            tracing::error!(error=%err, "library catalog operation failed");
            ApiError::internal("library catalog operation failed")
        }
    }
}

async fn owner(
    state: &AppState,
    principal: &CurrentPrincipal,
    capability: Capability,
) -> ApiResult<()> {
    if principal.transport == AccountAuthTransport::Query {
        return Err(ApiError::forbidden(
            "use an account session to manage library folders",
        ));
    }
    require_server_owner(state, principal).await?;
    principal.require(capability)
}

async fn mutation(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    capability: Capability,
) -> ApiResult<()> {
    owner(state, principal, capability).await?;
    super::marketplace::validate_mutation_transport(
        &state.auth_service,
        principal.transport,
        principal.account_session_id,
        principal.csrf_revision,
        headers,
    )
}

async fn seed(state: &AppState) -> ApiResult<()> {
    catalog::seed_configured_root(
        &state.db_pool,
        FsPath::new(&state.settings.library.local_root),
    )
    .await
    .map_err(catalog_error)
}

async fn require_library(state: &AppState, id: &str) -> ApiResult<()> {
    catalog::get_library(&state.db_pool, id)
        .await
        .map_err(catalog_error)?
        .ok_or_else(|| ApiError::not_found("library does not exist"))?;
    Ok(())
}

pub async fn libraries(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
) -> ApiResult<Json<Vec<LibraryDefinition>>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let mut libraries = catalog::list_libraries(&state.db_pool)
        .await
        .map_err(catalog_error)?;
    libraries.retain(|library| access.allows_library(&library.id));
    Ok(Json(libraries))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewLibrary {
    name: String,
    media_type: String,
}

pub async fn create_library(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(body): Json<NewLibrary>,
) -> ApiResult<Json<LibraryDefinition>> {
    mutation(&state, &principal, &headers, Capability::SettingsManage).await?;
    Ok(Json(
        catalog::create_library(&state.db_pool, &body.name, &body.media_type)
            .await
            .map_err(catalog_error)?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RenameLibrary {
    name: String,
}

pub async fn rename_library(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<RenameLibrary>,
) -> ApiResult<Json<LibraryDefinition>> {
    mutation(&state, &principal, &headers, Capability::SettingsManage).await?;
    Ok(Json(
        catalog::rename_library(&state.db_pool, &id, &body.name)
            .await
            .map_err(catalog_error)?,
    ))
}

pub async fn delete_library(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    mutation(&state, &principal, &headers, Capability::SettingsManage).await?;
    catalog::delete_library(&state.db_pool, &id)
        .await
        .map_err(catalog_error)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn roots(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<LibraryRoot>>> {
    owner(&state, &principal, Capability::SettingsManage).await?;
    require_library(&state, &id).await?;
    seed(&state).await?;
    Ok(Json(
        catalog::roots_for_library(&state.db_pool, &id)
            .await
            .map_err(catalog_error)?,
    ))
}

#[derive(Serialize)]
pub struct BrowseRoot {
    id: String,
    name: String,
    file_count: i64,
}

/// Folder navigation starts with these opaque IDs. Only owner configuration exposes server paths.
pub async fn folder_roots(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<BrowseRoot>>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    if !access.allows_library(&id) {
        return Err(ApiError::not_found("library does not exist"));
    }
    if !access.folders_allowed() {
        return Err(ApiError::forbidden(
            "folder navigation is unavailable for this profile",
        ));
    }
    require_library(&state, &id).await?;
    let roots = catalog::roots_for_library(&state.db_pool, &id)
        .await
        .map_err(catalog_error)?;
    let counts = if access.is_scoped() {
        Some(visible_root_counts(&state.db_pool, &access, &id).await?)
    } else {
        None
    };
    Ok(Json(
        roots
            .into_iter()
            .filter(|root| counts.as_ref().is_none_or(|counts| {
                counts.get(&root.id).is_some_and(|count| *count > 0)
            }))
            .map(|root| {
                let name = FsPath::new(&root.path)
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("Library folder")
                    .to_owned();
                let file_count = counts.as_ref().map_or(root.file_count, |counts| {
                    counts.get(&root.id).copied().unwrap_or(0)
                });
                BrowseRoot {
                    id: root.id,
                    name,
                    file_count,
                }
            })
            .collect(),
    ))
}

async fn visible_root_counts(
    pool: &sqlx::AnyPool,
    access: &Access,
    library_id: &str,
) -> ApiResult<HashMap<String, i64>> {
    let mut query = LibraryQuery::default();
    let library = query.bind(library_id);
    let movies = access.movie_sql(
        "m.movie_id",
        Some("f.media_file_id"),
        Some(library_id),
        None,
        |v| query.bind(v),
    );
    let episodes = access.episode_sql(
        "e.id",
        Some("f.media_file_id"),
        Some(library_id),
        None,
        |v| query.bind(v),
    );
    query.sql = format!(
        "SELECT r.id, COUNT(DISTINCT f.media_file_id) AS file_count
         FROM library_root_files f JOIN library_roots r ON r.id=f.root_id
         JOIN library_catalog c ON c.id=r.library_id
         WHERE r.library_id={library} AND (
             (c.media_type='movie' AND EXISTS (
                 SELECT 1 FROM movie_files m WHERE m.media_file_id=f.media_file_id AND {movies}
             )) OR EXISTS (
                 SELECT 1 FROM episode_files ef JOIN episodes e ON e.id=ef.episode_id
                 JOIN series s ON s.id=e.series_id
                 WHERE ef.media_file_id=f.media_file_id AND s.library_type=c.media_type AND {episodes}
             )
         )
         GROUP BY r.id"
    );
    Ok(query
        .fetch(pool)
        .await?
        .into_iter()
        .map(|row| (row.get("id"), row.get("file_count")))
        .collect())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewRoot {
    path: String,
}

pub async fn add_root(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<NewRoot>,
) -> ApiResult<Json<LibraryRoot>> {
    mutation(&state, &principal, &headers, Capability::SettingsManage).await?;
    require_library(&state, &id).await?;
    let input = FsPath::new(&body.path);
    if !input.is_absolute() || body.path.contains('\0') {
        return Err(ApiError::bad_request(
            "provide an absolute folder path on the server",
        ));
    }
    let exclusions = protected_scan_paths(&state.settings);
    let path =
        tokio::task::spawn_blocking(move || validate_root(FsPath::new(&body.path), &exclusions))
            .await
            .map_err(|_| ApiError::internal("could not validate library folder"))?
            .map_err(|err| ApiError::bad_request(err.to_string()))?;
    let path = path
        .to_str()
        .ok_or_else(|| ApiError::bad_request("library folder path must be UTF-8"))?;
    seed(&state).await?;
    Ok(Json(
        catalog::attach_root(&state.db_pool, &id, path)
            .await
            .map_err(catalog_error)?,
    ))
}

pub async fn detach_root(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path((library_id, root_id)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    mutation(&state, &principal, &headers, Capability::SettingsManage).await?;
    seed(&state).await?;
    catalog::detach_root(&state.db_pool, &library_id, &root_id)
        .await
        .map_err(catalog_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ScanRequest {
    root_id: Option<String>,
    force_metadata: bool,
    force_reclassify: bool,
}

pub(crate) async fn scan(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Bytes,
) -> ApiResult<(StatusCode, Json<LibraryScanJob>)> {
    mutation(&state, &principal, &headers, Capability::LibraryScan).await?;
    let body: ScanRequest = if body.is_empty() {
        ScanRequest::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|_| ApiError::bad_request("invalid library scan request"))?
    };
    require_library(&state, &id).await?;
    seed(&state).await?;
    let roots = match body.root_id {
        Some(root_id) => {
            let root = catalog::get_root(&state.db_pool, &root_id)
                .await
                .map_err(catalog_error)?
                .filter(|root| root.library_id == id)
                .ok_or_else(|| ApiError::not_found("folder does not exist in this library"))?;
            vec![root]
        }
        None => catalog::roots_for_library(&state.db_pool, &id)
            .await
            .map_err(catalog_error)?,
    };
    if roots.is_empty() {
        return Err(ApiError::conflict("this library has no folders to scan"));
    }
    let job = state
        .library_scans
        .enqueue(
            state.clone(),
            roots,
            body.force_metadata,
            body.force_reclassify,
        )
        .await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

pub(crate) async fn scan_status(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<LibraryScanJob>> {
    owner(&state, &principal, Capability::LibraryScan).await?;
    let job = state
        .library_scans
        .status(id)
        .await
        .ok_or_else(|| ApiError::not_found("scan job does not exist"))?;
    Ok(Json(job))
}
