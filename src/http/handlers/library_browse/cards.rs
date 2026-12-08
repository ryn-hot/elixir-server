//! Page enrichment reads the existing artwork, ownership and watch-state projections without
//! calling the legacy ensure/repair paths. Each query is bounded to the page's identities.
use super::super::{
    ArtworkRow, LibraryItemPlaybackStateResponse, LibraryItemResponse, LibraryOwnerResponse,
    LibraryQuery, ResolvedManagedLifecycle, WatchScope, artwork_url_disallowed_for_kind,
    extract_metadata_fields, library_item_playback_progress, library_item_playback_state_from_row,
    owner_action_label, owner_can_release, project_card_lifecycle, select_primary_artwork,
    title_can_play_sql, visible_file_exists,
};
use super::{Access, ApiResult, BrowseCard, Scope, internal};
use crate::{
    db::numbered_bind_list, http::handlers::metadata_overrides::load_display, state::AppState,
};
use serde_json::Value;
use sqlx::{AnyPool, Row, any::AnyRow};
use std::collections::HashMap;
use uuid::Uuid;

type Key = (String, String);

async fn page_rows(pool: &AnyPool, sql: &str, ids: &[&str]) -> ApiResult<Vec<AnyRow>> {
    let mut query = sqlx::query(sql);
    for id in ids {
        query = query.bind(*id);
    }
    query.fetch_all(pool).await.map_err(internal)
}

async fn playback(
    pool: &AnyPool,
    watch: &WatchScope,
    access: &Access,
    scope: &Scope,
    ids: &[&str],
) -> ApiResult<HashMap<Key, LibraryItemPlaybackStateResponse>> {
    let mut query = LibraryQuery::default();
    let viewer = query.bind(&watch.identity);
    let list = ids
        .iter()
        .map(|id| query.bind(*id))
        .collect::<Vec<_>>()
        .join(",");
    let play = access.clone().for_play();
    let resume = |query: &mut LibraryQuery, kind| {
        if access.is_scoped() {
            visible_file_exists(
                &play,
                query,
                kind,
                "watch.item_id",
                scope.library_id.as_deref(),
                scope.root_id.as_deref(),
            )
        } else {
            "TRUE".into()
        }
    };
    let movies = resume(&mut query, "movie");
    let episodes = resume(&mut query, "episode");
    query.sql = format!("WITH states AS (
        SELECT CASE WHEN item_type='movie' THEN 'movie' ELSE 'series' END AS family,
               CASE WHEN item_type='movie' THEN item_id ELSE series_id END AS card_id,
               item_type,item_id,series_id,season_id,
               CAST(resume_seconds AS DOUBLE PRECISION) AS resume_seconds,
               CAST(duration_seconds AS BIGINT) AS duration_seconds,
               CAST(0 AS BIGINT) AS watched, CAST(watched_at AS TEXT) AS watched_at,
               CAST(last_played_at AS TEXT) AS last_played_at,state_source,
               ROW_NUMBER() OVER (
                   PARTITION BY item_type, CASE WHEN item_type='movie' THEN item_id ELSE series_id END
                   ORDER BY COALESCE(last_played_at,updated_at) DESC,updated_at DESC,item_id ASC
               ) AS rn
        FROM {} watch WHERE {}={viewer} AND NOT watched AND resume_seconds>0 AND duration_seconds>0
          AND ((item_type='movie' AND item_id IN ({list}) AND {movies})
               OR (item_type='episode' AND series_id IN ({list}) AND {episodes}))
    ) SELECT * FROM states WHERE rn=1", watch.table, watch.key);
    let rows = query.fetch(pool).await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            (
                (row.get("family"), row.get("card_id")),
                library_item_playback_state_from_row(&row),
            )
        })
        .collect())
}

async fn artwork(
    pool: &AnyPool,
    ids: &[&str],
    kinds: &HashMap<Key, String>,
    languages: &[String],
) -> ApiResult<HashMap<(Key, String), String>> {
    let sql = format!("SELECT id, owner_id, owner_type, kind, url, language, provider,
        CAST(score AS DOUBLE PRECISION) AS score, CAST(width AS BIGINT) AS width, CAST(height AS BIGINT) AS height
        FROM artwork_refs WHERE owner_type IN ('movie','series') AND kind IN ('poster','banner','backdrop') AND owner_id IN ({}) ORDER BY id",
        numbered_bind_list(1, ids.len()));
    let mut candidates: HashMap<(Key, String), Vec<ArtworkRow>> = HashMap::new();
    for row in page_rows(pool, &sql, ids).await? {
        let kind: String = row.get("kind");
        if artwork_url_disallowed_for_kind(&kind, &row.get::<String, _>("url")) {
            continue;
        }
        let key: Key = (row.get("owner_type"), row.get("owner_id"));
        if !kinds.contains_key(&key) {
            continue;
        }
        candidates.entry((key, kind)).or_default().push(ArtworkRow {
            id: row.get("id"),
            language: row.get("language"),
            provider: row.get("provider"),
            score: row.get::<Option<f64>, _>("score").map(|v| v as f32),
            width: row
                .get::<Option<i64>, _>("width")
                .and_then(|v| i32::try_from(v).ok()),
            height: row
                .get::<Option<i64>, _>("height")
                .and_then(|v| i32::try_from(v).ok()),
        });
    }
    let mut urls = HashMap::new();
    for ((family, art_kind), rows) in candidates {
        let item_kind = &kinds[&family];
        let priority: &[&str] = match (item_kind.as_str(), art_kind.as_str()) {
            ("movie", "banner") => continue,
            ("anime", "banner") => &["anilist", "tvdb"],
            ("anime", _) => &["anilist", "tvdb", "cinemeta"],
            (_, "banner") => &["tvdb"],
            _ => &["tvdb", "cinemeta"],
        };
        if let Some(chosen) = select_primary_artwork(&rows, languages, priority) {
            urls.insert((family, art_kind), format!("/api/v1/artwork/{}", chosen.id));
        }
    }
    Ok(urls)
}

async fn owners(
    pool: &AnyPool,
    ids: &[&str],
) -> ApiResult<HashMap<String, Vec<LibraryOwnerResponse>>> {
    let list = numbered_bind_list(1, ids.len());
    let sql = format!("SELECT o.ownership_id,o.media_item_id,o.owner_type,o.owner_role,o.owner_label,
        o.owner_implementation,o.owner_provider_id,o.owner_instance_id,o.owner_extension_id,o.owner_external_id,
        o.acquisition_subscription_id,o.release_capability,o.release_policy,ev.status,ev.status_reason
        FROM media_ownerships o LEFT JOIN media_owner_release_events ev ON ev.release_event_id=(
          SELECT e.release_event_id FROM media_owner_release_events e WHERE e.ownership_id=o.ownership_id
          ORDER BY e.created_at DESC,e.release_event_id DESC LIMIT 1)
        WHERE o.active=1 AND o.media_item_id IN ({list})
        ORDER BY o.media_item_id, CASE WHEN o.owner_role='primary' THEN 0 ELSE 1 END,o.created_at,o.ownership_id");
    let mut owners: HashMap<String, Vec<LibraryOwnerResponse>> = HashMap::new();
    for row in page_rows(pool, &sql, ids).await? {
        let owner_type: String = row.get("owner_type");
        let owner_label: Option<String> = row.get("owner_label");
        let owner_implementation: Option<String> = row.get("owner_implementation");
        let acquisition_subscription_id: Option<String> = row.get("acquisition_subscription_id");
        let release_capability: String = row.get("release_capability");
        owners
            .entry(row.get("media_item_id"))
            .or_default()
            .push(LibraryOwnerResponse {
                ownership_id: row.get("ownership_id"),
                owner_role: row.get("owner_role"),
                release_supported: owner_can_release(
                    &owner_type,
                    acquisition_subscription_id.is_some(),
                    &release_capability,
                ),
                release_label: owner_action_label(
                    &owner_type,
                    owner_implementation.as_deref(),
                    owner_label.as_deref(),
                ),
                owner_type,
                owner_label,
                owner_implementation,
                acquisition_subscription_id,
                release_capability,
                owner_provider_id: row.get("owner_provider_id"),
                owner_instance_id: row.get("owner_instance_id"),
                owner_external_id: row.get("owner_external_id"),
                owner_extension_id: row.get("owner_extension_id"),
                release_policy: row.get("release_policy"),
                latest_release_status: row.get("status"),
                latest_release_status_reason: row.get("status_reason"),
                active: true,
            });
    }
    Ok(owners)
}

async fn managers(
    pool: &AnyPool,
    ids: &[&str],
) -> ApiResult<HashMap<String, ResolvedManagedLifecycle>> {
    let sql = format!("SELECT m.media_item_id,m.manager_provider_id,m.manager_item_id,m.manager_label,
            COALESCE(m.manager_implementation,p.implementation) AS implementation,m.intent_id
            FROM managed_library_provenance m LEFT JOIN providers p ON p.provider_id=m.manager_provider_id
            WHERE m.media_item_id IN ({})",numbered_bind_list(1,ids.len()));
    let mut values = HashMap::new();
    for row in page_rows(pool, &sql, ids).await? {
        values.insert(
            row.get("media_item_id"),
            ResolvedManagedLifecycle {
                manager_provider_id: Uuid::parse_str(&row.get::<String, _>("manager_provider_id"))
                    .map_err(internal)?,
                manager_item_id: row.get("manager_item_id"),
                manager_label: row.get("manager_label"),
                manager_implementation: row.get("implementation"),
                intent_id: row
                    .get::<Option<String>, _>("intent_id")
                    .as_deref()
                    .map(Uuid::parse_str)
                    .transpose()
                    .map_err(internal)?,
            },
        );
    }
    Ok(values)
}

pub(super) async fn hydrate(
    state: &AppState,
    home_id: Uuid,
    watch: &WatchScope,
    access: &Access,
    scope: &Scope,
    keys: &[Key],
    languages: &[String],
) -> ApiResult<Vec<BrowseCard>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let pool = &state.db_pool;
    let ids: Vec<_> = keys.iter().map(|(_, id)| id.as_str()).collect();
    let mut query = LibraryQuery::default();
    let list = ids
        .iter()
        .map(|id| query.bind(*id))
        .collect::<Vec<_>>()
        .join(",");
    let can_play = title_can_play_sql(
        access,
        &mut query,
        "card.kind",
        "card.id",
        scope.library_id.as_deref(),
        scope.root_id.as_deref(),
    );
    query.sql = format!("WITH cards AS (
        SELECT id,'movie' AS kind,title,CAST(year AS BIGINT) AS year,CAST(runtime_seconds AS BIGINT) AS runtime_seconds,
        metadata_json,CAST(created_at AS TEXT) AS added_at,CAST(updated_at AS TEXT) AS updated_at FROM movies WHERE id IN ({list})
        UNION ALL SELECT id,library_type AS kind,title,CAST(year AS BIGINT) AS year,CAST(NULL AS BIGINT) AS runtime_seconds,
        metadata_json,CAST(created_at AS TEXT) AS added_at,CAST(updated_at AS TEXT) AS updated_at FROM series WHERE id IN ({list})
        )
        SELECT card.*, CAST(CASE WHEN {can_play} THEN 1 ELSE 0 END AS BIGINT) AS can_play FROM cards card");
    let family = |kind: &str| if kind == "movie" { "movie" } else { "series" };
    let kind_by_family: HashMap<_, _> = keys
        .iter()
        .map(|(kind, id)| ((family(kind).to_owned(), id.clone()), kind.clone()))
        .collect();
    let mut rows: HashMap<Key, _> = query
        .fetch(pool)
        .await?
        .into_iter()
        .map(|row| ((row.get("kind"), row.get("id")), row))
        .collect();
    let mut urls = artwork(pool, &ids, &kind_by_family, languages).await?;
    let mut states = playback(pool, watch, access, scope, &ids).await?;
    let (owners, managers) = if access.is_scoped() {
        (HashMap::new(), HashMap::new())
    } else {
        (owners(pool, &ids).await?, managers(pool, &ids).await?)
    };
    let mut display = load_display(state, home_id, keys).await?;
    let mut items = Vec::with_capacity(keys.len());
    for key in keys {
        // A concurrent deletion may remove a title after its page was selected.
        let Some(row) = rows.remove(key) else {
            continue;
        };
        let (kind, id) = key;
        let media_key = (family(kind).to_owned(), id.clone());
        let metadata: Option<Value> = row
            .get::<Option<String>, _>("metadata_json")
            .and_then(|raw| serde_json::from_str(&raw).ok());
        let (description, genres) = extract_metadata_fields(metadata.as_ref(), languages);
        let playback_state = states.remove(&media_key);
        let progress = playback_state
            .as_ref()
            .map(library_item_playback_progress)
            .unwrap_or_default();
        let mut art = |kind: &str| urls.remove(&(media_key.clone(), kind.to_owned()));
        let mut item = BrowseCard {
            added_at: row.get("added_at"),
            card: LibraryItemResponse {
                id: id.clone(),
                title: row.get("title"),
                r#type: kind.clone(),
                year: row
                    .get::<Option<i64>, _>("year")
                    .and_then(|v| i32::try_from(v).ok()),
                updated_at: row.get("updated_at"),
                runtime_seconds: row
                    .get::<Option<i64>, _>("runtime_seconds")
                    .and_then(|v| i32::try_from(v).ok()),
                metadata: if access.is_scoped() { None } else { metadata },
                description,
                genres,
                poster_url: art("poster"),
                banner_url: art("banner"),
                backdrop_url: art("backdrop"),
                progress,
                can_play: access
                    .is_scoped()
                    .then(|| row.get::<i64, _>("can_play") != 0),
                playback_state,
                lifecycle: if access.is_scoped() {
                    Default::default()
                } else {
                    project_card_lifecycle(
                        owners.get(id).cloned().unwrap_or_default(),
                        managers.get(id),
                    )
                },
            },
        };
        if let Some(overrides) = display.remove(key) {
            item.card.apply_display_override(overrides);
        }
        items.push(item);
    }
    Ok(items)
}
