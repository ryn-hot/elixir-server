//! Named sections and their read-only filesystem observations.

use std::path::Path;

use anyhow::{Context, Result};
use serde::Serialize;
use sqlx::{Any, AnyPool, Row, Transaction, any::AnyRow};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize)]
pub struct LibraryDefinition {
    pub id: String,
    pub name: String,
    pub media_type: String,
    pub is_default: bool,
}

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct LibraryRoot {
    pub id: String,
    pub library_id: String,
    pub media_type: String,
    pub path: String,
    pub scan_status: String,
    pub last_scan_at: Option<String>,
    pub scan_issue: Option<String>,
    pub file_count: i64,
}

fn library(row: AnyRow) -> Result<LibraryDefinition> {
    Ok(LibraryDefinition {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        media_type: row.try_get("media_type")?,
        is_default: row.try_get::<i64, _>("is_default")? != 0,
    })
}

pub async fn list_libraries(pool: &AnyPool) -> Result<Vec<LibraryDefinition>> {
    sqlx::query("SELECT id,name,media_type,is_default FROM library_catalog ORDER BY is_default DESC,name_key,id")
        .fetch_all(pool).await?.into_iter().map(library).collect()
}

pub async fn get_library(pool: &AnyPool, id: &str) -> Result<Option<LibraryDefinition>> {
    sqlx::query("SELECT id,name,media_type,is_default FROM library_catalog WHERE id=$1")
        .bind(id)
        .fetch_optional(pool)
        .await?
        .map(library)
        .transpose()
}

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("library names must have 1 to 128 printable characters")]
    InvalidName,
    #[error("media_type must be movie, series, or anime")]
    InvalidType,
    #[error("a library of this type already has that name")]
    NameTaken,
    #[error("library does not exist")]
    UnknownLibrary,
    #[error("default libraries must be retained")]
    DefaultLibrary,
}

fn name_fields(name: &str) -> Result<(&str, String)> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 128 || name.chars().any(char::is_control) {
        return Err(CatalogError::InvalidName.into());
    }
    Ok((name, name.to_lowercase()))
}

async fn lock_catalog_home(pool: &AnyPool) -> Result<(Transaction<'static, Any>, Option<Uuid>)> {
    let home = crate::http::owner::server_home_id(pool).await?;
    let mut tx = pool.begin().await?;
    if let Some(home) = home {
        // The same row serializes share edits, invite acceptance, and catalog
        // removal. Lock before deleting sections or updating pending invites.
        let locked = sqlx::query("UPDATE homes SET updated_at=updated_at WHERE id=$1")
            .bind(home.to_string())
            .execute(&mut *tx)
            .await?;
        anyhow::ensure!(locked.rows_affected() == 1, "library home changed");
    }
    Ok((tx, home))
}

pub async fn create_library(
    pool: &AnyPool,
    name: &str,
    media_type: &str,
) -> Result<LibraryDefinition> {
    let (name, key) = name_fields(name)?;
    if !matches!(media_type, "movie" | "series" | "anime") {
        return Err(CatalogError::InvalidType.into());
    }
    let (mut tx, home) = lock_catalog_home(pool).await?;
    let row = sqlx::query(
        "INSERT INTO library_catalog (id,name,name_key,media_type) VALUES ($1,$2,$3,$4)
         ON CONFLICT (media_type,name_key) DO UPDATE SET name_key=excluded.name_key
         RETURNING id,name,media_type,is_default",
    )
    .bind(Uuid::new_v4().to_string())
    .bind(name)
    .bind(key)
    .bind(media_type)
    .fetch_one(&mut *tx)
    .await?;
    if let Some(home) = home {
        crate::family::sync_catalog_sections(&mut tx, home).await?;
    }
    let definition = library(row)?;
    tx.commit().await?;
    Ok(definition)
}

pub async fn rename_library(pool: &AnyPool, id: &str, name: &str) -> Result<LibraryDefinition> {
    let (name, key) = name_fields(name)?;
    let (mut tx, home) = lock_catalog_home(pool).await?;
    let result = sqlx::query(
        "UPDATE library_catalog SET name=$1,name_key=$2 WHERE id=$3 RETURNING id,name,media_type,is_default",
    ).bind(name).bind(key).bind(id).fetch_optional(&mut *tx).await;
    match result {
        Ok(Some(row)) => {
            if let Some(home) = home {
                crate::family::sync_catalog_sections(&mut tx, home).await?;
            }
            let definition = library(row)?;
            tx.commit().await?;
            Ok(definition)
        }
        Ok(None) => Err(CatalogError::UnknownLibrary.into()),
        Err(sqlx::Error::Database(error)) if error.is_unique_violation() => {
            Err(CatalogError::NameTaken.into())
        }
        Err(error) => Err(error.into()),
    }
}

pub async fn delete_library(pool: &AnyPool, id: &str) -> Result<()> {
    if matches!(id, "movies" | "series" | "anime") {
        return Err(CatalogError::DefaultLibrary.into());
    }
    let (mut tx, home) = lock_catalog_home(pool).await?;
    let deleted = sqlx::query("DELETE FROM library_catalog WHERE id=$1 AND is_default=0")
        .bind(id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if deleted != 0
        && let Some(home) = home
    {
        let home_id = home.to_string();
        sqlx::query(
            "UPDATE home_invites SET status='revoked', updated_at=CURRENT_TIMESTAMP
              WHERE home_id=$1 AND status='pending' AND EXISTS (
                  SELECT 1 FROM invite_library_grants invited
                  JOIN library_sections section ON section.id=invited.library_section_id
                  WHERE invited.invite_id=home_invites.id AND section.home_id=$1 AND section.key=$2)",
        ).bind(&home_id).bind(id).execute(&mut *tx).await?;
        let severed = sqlx::query("DELETE FROM library_sections WHERE home_id=$1 AND key=$2")
            .bind(&home_id)
            .bind(id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        if severed != 0 {
            crate::family::invalidate_home_catalog(&mut tx, home, None, "library_removed").await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

const ROOTS: &str =
        "SELECT r.id,r.library_id,c.media_type,r.path,r.scan_status,r.last_scan_at,r.scan_issue,
          (SELECT COUNT(DISTINCT f.media_file_id) FROM library_root_files f WHERE f.root_id=r.id AND (
            (c.media_type='movie' AND EXISTS (
                SELECT 1 FROM movie_files m WHERE m.media_file_id=f.media_file_id))
            OR (c.media_type IN ('series','anime') AND EXISTS (
                SELECT 1 FROM episode_files ef JOIN episodes e ON e.id=ef.episode_id
                JOIN series s ON s.id=e.series_id
                WHERE ef.media_file_id=f.media_file_id AND s.library_type=c.media_type))
          )) AS file_count
         FROM library_roots r JOIN library_catalog c ON c.id=r.library_id
         WHERE r.library_id=COALESCE(CAST($1 AS TEXT),r.library_id) AND r.id=COALESCE(CAST($2 AS TEXT),r.id)
         ORDER BY r.library_id,r.path,r.id";

async fn read_roots(
    pool: &AnyPool,
    library_id: Option<&str>,
    root_id: Option<&str>,
) -> Result<Vec<LibraryRoot>> {
    Ok(sqlx::query_as(ROOTS)
        .bind(library_id)
        .bind(root_id)
        .fetch_all(pool)
        .await?)
}

pub async fn list_roots(pool: &AnyPool) -> Result<Vec<LibraryRoot>> {
    read_roots(pool, None, None).await
}

pub async fn roots_for_library(pool: &AnyPool, library_id: &str) -> Result<Vec<LibraryRoot>> {
    read_roots(pool, Some(library_id), None).await
}

pub async fn get_root(pool: &AnyPool, id: &str) -> Result<Option<LibraryRoot>> {
    Ok(read_roots(pool, None, Some(id)).await?.pop())
}

/// Multiple sections may observe the same directory. Detaching a section never unlinks its media.
pub async fn attach_root(
    pool: &AnyPool,
    library_id: &str,
    canonical_path: &str,
) -> Result<LibraryRoot> {
    let mut tx = pool.begin().await?;
    let id: String = sqlx::query_scalar(
        "INSERT INTO library_roots (id,library_id,path)
         SELECT $1,id,$2 FROM library_catalog WHERE id=$3
         ON CONFLICT (library_id,path) DO UPDATE SET path=excluded.path
         RETURNING id",
    )
    .bind(Uuid::new_v4().to_string())
    .bind(canonical_path)
    .bind(library_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(CatalogError::UnknownLibrary)?;
    let root = sqlx::query_as(ROOTS)
        .bind(library_id)
        .bind(&id)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(root)
}

pub async fn detach_root(pool: &AnyPool, library_id: &str, root_id: &str) -> Result<()> {
    sqlx::query("DELETE FROM library_roots WHERE id=$1 AND library_id=$2")
        .bind(root_id)
        .bind(library_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Migrate the legacy configured directory once, including a temporarily unmounted directory.
/// The marker and all default memberships commit together.
pub async fn seed_configured_root(pool: &AnyPool, path: &Path) -> Result<()> {
    if path.as_os_str().is_empty() {
        return Ok(());
    }
    // The common path does not probe the filesystem or take a write lock on later scans.
    let initialized: Option<i64> =
        sqlx::query_scalar("SELECT singleton FROM library_root_bootstrap WHERE singleton=1")
            .fetch_optional(pool)
            .await?;
    if initialized.is_some() {
        return Ok(());
    }
    let path = match tokio::fs::canonicalize(path).await {
        Ok(path) => path,
        Err(_) => std::path::absolute(path)?,
    };
    let path = path
        .to_str()
        .context("configured library path is not UTF-8")?;
    let mut tx = pool.begin().await?;
    let first = sqlx::query("INSERT INTO library_root_bootstrap (singleton) VALUES (1) ON CONFLICT (singleton) DO NOTHING")
        .execute(&mut *tx).await?.rows_affected() == 1;
    if first {
        for library_id in ["movies", "series", "anime"] {
            sqlx::query("INSERT INTO library_roots (id,library_id,path) VALUES ($1,$2,$3) ON CONFLICT (library_id,path) DO NOTHING")
                .bind(Uuid::new_v4().to_string()).bind(library_id).bind(path).execute(&mut *tx).await?;
        }
    }
    tx.commit().await?;
    Ok(())
}
