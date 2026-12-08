use std::collections::{BTreeMap, HashMap};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{delete, get, post},
};
use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{AnyConnection, Row, any::AnyRow};
use uuid::Uuid;

use crate::{
    auth::home_profiles::ProfileType,
    authz::Capability,
    family::Access,
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
        owner::server_home_id,
    },
    state::AppState,
};

use super::{
    BrowseCard, Page, PageParams, Sql, conflict, db_page, hydrate_titles, internal, item_visible,
    mutate, visible_sql,
};

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/watchlist", get(list))
        .route("/api/v1/watchlist/entries", post(add))
        .route("/api/v1/watchlist/entries/:id", delete(remove))
}

#[derive(Deserialize, Serialize)]
#[serde(
    tag = "source",
    content = "item",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum Item {
    Local(Local),
    External(External),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Local {
    #[serde(rename = "type")]
    kind: String,
    id: Uuid,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct External {
    #[serde(rename = "type")]
    kind: String,
    title: String,
    year: Option<i64>,
    external_ids: BTreeMap<String, Option<String>>,
}

#[derive(Serialize)]
struct Entry {
    id: Uuid,
    #[serde(flatten)]
    item: Item,
    #[serde(skip_serializing_if = "Option::is_none")]
    card: Option<BrowseCard>,
    added_at: String,
}

impl Entry {
    fn from_row(row: &AnyRow) -> ApiResult<Self> {
        let kind = row.try_get("item_type").map_err(internal)?;
        let item = match row.try_get::<&str, _>("source").map_err(internal)? {
            "local" => Item::Local(Local {
                kind,
                id: parse_id(row.try_get("item_id").map_err(internal)?)?,
            }),
            "external" => {
                let external_ids: String = row.try_get("external_ids_json").map_err(internal)?;
                Item::External(External {
                    kind,
                    title: row.try_get("title").map_err(internal)?,
                    year: row.try_get("year").map_err(internal)?,
                    external_ids: serde_json::from_str(&external_ids).map_err(internal)?,
                })
            }
            _ => return Err(internal("invalid watchlist source")),
        };
        Ok(Self {
            id: parse_id(row.try_get("id").map_err(internal)?)?,
            item,
            card: None,
            added_at: row.try_get("created_at").map_err(internal)?,
        })
    }
}

fn parse_id(id: &str) -> ApiResult<Uuid> {
    Uuid::parse_str(id).map_err(internal)
}

fn allows_external(principal: &CurrentPrincipal, access: &Access) -> bool {
    principal.profile_type == ProfileType::Account
        && !principal.family_limited()
        && !access.is_scoped()
        && principal.has_capability(Capability::AcquisitionRequest)
}

async fn trusted_home(state: &AppState, principal: &CurrentPrincipal) -> ApiResult<bool> {
    Ok(server_home_id(&state.db_pool).await.map_err(internal)? == Some(principal.home_id))
}

async fn list(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Query(params): Query<PageParams>,
) -> ApiResult<Json<Page<Entry>>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let external = allows_external(&principal, &access) && trusted_home(&state, &principal).await?;
    let mut sql = Sql::new("");
    let home = sql.bind(principal.home_id.to_string());
    let profile = sql.bind(principal.profile_id.to_string());
    let kind = "CASE WHEN w.source='local' AND w.item_type='series' THEN s.library_type
                     ELSE w.item_type END";
    let visible = visible_sql(&access, &mut sql, kind, "w.item_id", false);
    let external_clause = if external {
        "OR w.source='external'"
    } else {
        ""
    };
    sql.text = format!(
        "SELECT w.id,w.source,{kind} AS item_type,w.item_id,w.title,w.year,
                w.external_ids_json,w.created_at
         FROM curation_watchlist w
         LEFT JOIN movies m ON w.source='local' AND w.item_type='movie' AND m.id=w.item_id
         LEFT JOIN series s ON w.source='local' AND w.item_type='series' AND s.id=w.item_id
         WHERE w.home_id={home} AND w.profile_id={profile}
           AND ((w.source='local' AND (m.id IS NOT NULL OR s.id IS NOT NULL) AND {visible})
                {external_clause})
         ORDER BY w.created_at DESC,w.id DESC"
    );
    let scope = if external {
        "watchlist:all"
    } else {
        "watchlist:local"
    };
    let Page {
        items,
        next_cursor,
        total,
    } = db_page(&state, sql, &params, scope, &principal, None).await?;
    let mut entries = items
        .iter()
        .map(Entry::from_row)
        .collect::<ApiResult<Vec<_>>>()?;
    let keys: Vec<_> = entries
        .iter()
        .filter_map(|entry| match &entry.item {
            Item::Local(local) => Some((local.kind.clone(), local.id.to_string())),
            Item::External(_) => None,
        })
        .collect();
    if !keys.is_empty() {
        let mut cards: HashMap<_, _> = hydrate_titles(&state, &principal, &headers, &access, &keys)
            .await?
            .into_iter()
            .map(|card| ((card.card.r#type.clone(), card.card.id.clone()), card))
            .collect();
        entries.retain_mut(|entry| {
            let Item::Local(local) = &entry.item else {
                return true;
            };
            entry.card = cards.remove(&(local.kind.clone(), local.id.to_string()));
            entry.card.is_some()
        });
    }
    if external && !trusted_home(&state, &principal).await? {
        return Err(conflict());
    }
    Ok(Json(Page {
        items: entries,
        next_cursor,
        total,
    }))
}

async fn add(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(item): Json<Item>,
) -> ApiResult<Json<Entry>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let mut tx = mutate(&state, &principal, &headers, false).await?;
    let home = principal.home_id.to_string();
    let profile = principal.profile_id.to_string();
    let entry = match item {
        Item::Local(local) => {
            check_kind(&local.kind)?;
            let item_id = local.id.to_string();
            if !item_visible(&mut tx, &access, &local.kind, &item_id, false).await? {
                return Err(ApiError::not_found("media not found"));
            }
            let kind = if local.kind == "anime" {
                "series"
            } else {
                &local.kind
            };
            let identity = format!("local:{kind}:{item_id}");
            let row = insert(
                &mut tx,
                &home,
                &profile,
                &identity,
                kind,
                Some(&item_id),
                None,
            )
            .await?;
            let mut entry = Entry::from_row(&row)?;
            entry.item = Item::Local(local);
            entry
        }
        Item::External(input) => {
            if !allows_external(&principal, &access) || !trusted_in(&mut tx, &home).await? {
                return Err(ApiError::forbidden(
                    "external watchlist entries are unavailable for this profile",
                ));
            }
            save_external(&mut tx, &home, &profile, input.normalized()?).await?
        }
    };
    tx.commit().await.map_err(internal)?;
    Ok(Json(entry))
}

async fn insert(
    db: &mut AnyConnection,
    home: &str,
    profile: &str,
    identity: &str,
    kind: &str,
    item_id: Option<&str>,
    external: Option<&External>,
) -> ApiResult<AnyRow> {
    let source = if external.is_some() {
        "external"
    } else {
        "local"
    };
    let external_ids = external
        .map(|entry| serde_json::to_string(&entry.external_ids))
        .transpose()
        .map_err(internal)?;
    sqlx::query(
        "INSERT INTO curation_watchlist
         (id,home_id,profile_id,identity_key,source,item_type,item_id,title,year,external_ids_json,created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
         ON CONFLICT(home_id,profile_id,identity_key) DO NOTHING",
    )
    .bind(Uuid::new_v4().to_string())
    .bind(home)
    .bind(profile)
    .bind(identity)
    .bind(source)
    .bind(kind)
    .bind(item_id)
    .bind(external.map(|entry| entry.title.as_str()))
    .bind(external.and_then(|entry| entry.year))
    .bind(external_ids)
    .bind(Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true))
    .execute(&mut *db)
    .await
    .map_err(internal)?;
    sqlx::query(
        "SELECT id,source,item_type,item_id,title,year,external_ids_json,created_at
         FROM curation_watchlist WHERE home_id=$1 AND profile_id=$2 AND identity_key=$3",
    )
    .bind(home)
    .bind(profile)
    .bind(identity)
    .fetch_one(db)
    .await
    .map_err(internal)
}

async fn save_external(
    db: &mut AnyConnection,
    home: &str,
    profile: &str,
    external: External,
) -> ApiResult<Entry> {
    let mut sql = Sql::new("");
    let home_bind = sql.bind(home);
    let profile_bind = sql.bind(profile);
    let aliases = external
        .aliases()
        .map(|alias| sql.bind(alias))
        .collect::<Vec<_>>()
        .join(",");
    sql.text = format!(
        "SELECT DISTINCT w.id,w.source,w.item_type,w.item_id,w.title,w.year,w.external_ids_json,w.created_at
         FROM curation_watchlist_aliases a JOIN curation_watchlist w
            ON w.id=a.entry_id AND w.home_id=a.home_id AND w.profile_id=a.profile_id
         WHERE a.home_id={home_bind} AND a.profile_id={profile_bind} AND a.alias_key IN ({aliases})
            AND w.source='external' LIMIT 2"
    );
    let rows = sql.fetch_all_in(db).await?;
    let row = match rows.as_slice() {
        [] => {
            let identity = external
                .aliases()
                .next()
                .ok_or_else(|| internal("missing validated external identity"))?;
            insert(
                db,
                home,
                profile,
                &identity,
                &external.kind,
                None,
                Some(&external),
            )
            .await?
        }
        [row] => {
            let mut entry = Entry::from_row(row)?;
            let Item::External(saved) = &mut entry.item else {
                return Err(internal("invalid external watchlist entry"));
            };
            let mut changed = false;
            for (key, value) in external.external_ids {
                match saved.external_ids.entry(key) {
                    std::collections::btree_map::Entry::Vacant(alias) => {
                        alias.insert(value);
                        changed = true;
                    }
                    std::collections::btree_map::Entry::Occupied(alias)
                        if alias.get() != &value =>
                    {
                        return Err(identity_conflict());
                    }
                    _ => {}
                }
            }
            if changed {
                sqlx::query(
                    "UPDATE curation_watchlist SET external_ids_json=$4
                     WHERE home_id=$1 AND profile_id=$2 AND id=$3",
                )
                .bind(home)
                .bind(profile)
                .bind(entry.id.to_string())
                .bind(serde_json::to_string(&saved.external_ids).map_err(internal)?)
                .execute(&mut *db)
                .await
                .map_err(internal)?;
                record_aliases(db, home, profile, entry.id, saved).await?;
            }
            return Ok(entry);
        }
        _ => return Err(identity_conflict()),
    };
    let entry = Entry::from_row(&row)?;
    if let Item::External(saved) = &entry.item {
        record_aliases(db, home, profile, entry.id, saved).await?;
    }
    Ok(entry)
}

async fn record_aliases(
    db: &mut AnyConnection,
    home: &str,
    profile: &str,
    entry_id: Uuid,
    external: &External,
) -> ApiResult<()> {
    let entry_id = entry_id.to_string();
    for alias in external.aliases() {
        sqlx::query(
            "INSERT INTO curation_watchlist_aliases (home_id,profile_id,alias_key,entry_id)
             VALUES ($1,$2,$3,$4) ON CONFLICT(home_id,profile_id,alias_key) DO NOTHING",
        )
        .bind(home)
        .bind(profile)
        .bind(alias)
        .bind(&entry_id)
        .execute(&mut *db)
        .await
        .map_err(internal)?;
    }
    Ok(())
}

async fn trusted_in(db: &mut AnyConnection, home: &str) -> ApiResult<bool> {
    let found = sqlx::query(
        "SELECT h.id FROM homes h JOIN marketplace_preferences mp ON mp.singleton=1
         WHERE h.id=$1 AND
           (mp.home_id=h.id OR (mp.home_id IS NULL AND (SELECT COUNT(*) FROM homes)=1))",
    )
    .bind(home)
    .fetch_optional(db)
    .await
    .map_err(internal)?;
    Ok(found.is_some())
}

async fn remove(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let home = principal.home_id.to_string();
    let mut tx = mutate(&state, &principal, &headers, false).await?;
    let external = allows_external(&principal, &access) && trusted_in(&mut tx, &home).await?;
    sqlx::query(
        "DELETE FROM curation_watchlist WHERE home_id=$1 AND profile_id=$2 AND id=$3
         AND (source='local' OR (source='external' AND $4=1))",
    )
    .bind(home)
    .bind(principal.profile_id.to_string())
    .bind(id.to_string())
    .bind(if external { 1_i32 } else { 0 })
    .execute(&mut *tx)
    .await
    .map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

fn check_kind(kind: &str) -> ApiResult<()> {
    if matches!(kind, "movie" | "series" | "anime") {
        Ok(())
    } else {
        Err(ApiError::bad_request("unsupported watchlist item type"))
    }
}

fn identity_conflict() -> ApiError {
    ApiError::conflict("external media identifiers disagree with existing watchlist entries")
}

impl External {
    fn normalized(mut self) -> ApiResult<Self> {
        check_kind(&self.kind)?;
        let title = self.title.trim();
        if title.is_empty() || title.chars().count() > 512 || title.chars().any(char::is_control) {
            return Err(ApiError::bad_request(
                "external media title must contain 1–512 characters",
            ));
        }
        self.title = title.to_owned();
        if self.year.is_some_and(|year| !(1..=9999).contains(&year)) {
            return Err(ApiError::bad_request("invalid external media year"));
        }
        let mut ids = BTreeMap::new();
        for (provider, value) in self.external_ids {
            let provider = provider_key(&self.kind, &provider)?;
            let Some(value) = value else { continue };
            let value = normalize_id(provider, &value)?;
            if let Some(previous) = ids.insert(provider.to_owned(), Some(value.clone()))
                && previous.as_deref() != Some(value.as_str())
            {
                return Err(ApiError::bad_request("external media identifiers disagree"));
            }
        }
        if ids.is_empty() {
            return Err(ApiError::bad_request(
                "at least one external media identifier is required",
            ));
        }
        self.external_ids = ids;
        Ok(self)
    }

    fn aliases(&self) -> impl Iterator<Item = String> + '_ {
        self.external_ids.iter().filter_map(|(provider, value)| {
            value
                .as_ref()
                .map(|value| format!("external:{}:{provider}:{value}", self.kind))
        })
    }
}

fn provider_key(kind: &str, provider: &str) -> ApiResult<&'static str> {
    match provider {
        "imdb" => Ok("imdb"),
        "tmdb" => Ok("tmdb"),
        "anilist" => Ok("anilist"),
        "anidb" => Ok("anidb"),
        "mal" => Ok("mal"),
        "kitsu" => Ok("kitsu"),
        "tvdb" if kind == "movie" => Ok("tvdbMovie"),
        "tvdb" => Ok("tvdbSeries"),
        "tvdbMovie" | "tvdb_movie" => Ok("tvdbMovie"),
        "tvdbSeries" | "tvdb_series" => Ok("tvdbSeries"),
        _ => Err(ApiError::bad_request(
            "unsupported external media identifier",
        )),
    }
}

fn normalize_id(provider: &str, value: &str) -> ApiResult<String> {
    let invalid = || ApiError::bad_request("invalid external media identifier");
    let value = value.trim();
    if provider == "imdb" {
        let id = value.to_ascii_lowercase();
        if id.strip_prefix("tt").is_some_and(|digits| {
            !digits.is_empty()
                && digits.len() <= 16
                && digits.bytes().all(|byte| byte.is_ascii_digit())
                && digits.bytes().any(|byte| byte != b'0')
        }) {
            return Ok(id);
        }
        return Err(invalid());
    }
    if value.is_empty() || value.len() > 20 || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid());
    }
    let parsed = value.parse::<u64>().map_err(|_| invalid())?;
    if parsed == 0 {
        return Err(invalid());
    }
    Ok(parsed.to_string())
}
