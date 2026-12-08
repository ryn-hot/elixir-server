use axum::{
    Json, Router,
    extract::{Query, State},
    http::HeaderMap,
    routing::get,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use uuid::Uuid;

use super::{
    CatalogFilter, Page, PageParams, Sql, catalog_selection, db_page, internal, item_visible,
    title_page, visible_sql,
};
use crate::{
    authz::Capability,
    db::DatabaseDriver,
    family::Access,
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
        handlers::library::{WatchScope, browse::BrowseCard},
    },
    state::AppState,
};

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/library/discover", get(discover))
        .route("/api/v1/library/discover/genres", get(genres))
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum View {
    #[default]
    Unwatched,
    Related,
    ForYou,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    library_id: Option<String>,
    kind: Option<String>,
    genre: Option<String>,
    limit: Option<usize>,
    cursor: Option<String>,
    #[serde(default)]
    include_total: bool,
    #[serde(default)]
    view: View,
    seed_type: Option<String>,
    seed_id: Option<Uuid>,
}

impl Params {
    fn filter(&self) -> CatalogFilter {
        CatalogFilter {
            library_id: self.library_id.clone(),
            kind: self.kind.clone(),
            genre: self.genre.clone(),
            year: None,
        }
    }

    fn page(&self) -> PageParams {
        PageParams {
            limit: self.limit,
            cursor: self.cursor.clone(),
            include_total: self.include_total,
        }
    }

    fn scope(&self, label: &str) -> ApiResult<String> {
        serde_json::to_string(&(
            label,
            self.view,
            self.filter(),
            &self.seed_type,
            self.seed_id,
        ))
        .map_err(internal)
    }
}

#[derive(Serialize)]
struct Genre {
    name: String,
    count: i64,
}

async fn allowed_catalog(
    state: &AppState,
    principal: &CurrentPrincipal,
    access: &Access,
    params: &Params,
) -> ApiResult<Sql> {
    let mut available = catalog_selection(state, access, &params.filter(), true).await?;
    if !principal.has_capability(Capability::MediaPlay) {
        available.text.push_str(" AND FALSE");
    }
    Ok(available)
}

// Existing catalog metadata has stored genre names in either supported array format, or as
// a legacy singular field. Both database branches ignore invalid historical JSON.
fn genre_ctes(driver: DatabaseDriver) -> &'static str {
    match driver {
        DatabaseDriver::Sqlite => "
            parsed AS (
              SELECT kind,id,CASE WHEN json_valid(metadata_json) THEN metadata_json ELSE '{}' END AS j
              FROM genre_titles
            ), array_genres AS (
              SELECT p.kind,p.id,CASE g.type
                WHEN 'text' THEN g.value
                WHEN 'object' THEN CASE WHEN json_type(g.value,'$.name')='text'
                  THEN json_extract(g.value,'$.name') END END AS name
              FROM parsed p, json_each(CASE WHEN json_type(p.j,'$.genres')='array'
                THEN json_extract(p.j,'$.genres') ELSE '[]' END) g
            ), raw_genres AS (
              SELECT kind,id,name FROM array_genres WHERE name IS NOT NULL
              UNION ALL
              SELECT p.kind,p.id,json_extract(p.j,'$.genre') FROM parsed p
              WHERE json_type(p.j,'$.genre')='text' AND NOT EXISTS (
                SELECT 1 FROM array_genres g WHERE g.kind=p.kind AND g.id=p.id AND g.name IS NOT NULL
              )
            )",
        DatabaseDriver::Postgres => "
            parsed AS (
              SELECT kind,id,library_metadata_json(metadata_json) AS j FROM genre_titles
            ), array_genres AS (
              SELECT p.kind,p.id,CASE jsonb_typeof(g.value)
                WHEN 'string' THEN g.value#>>'{}'
                WHEN 'object' THEN CASE WHEN jsonb_typeof(g.value->'name')='string'
                  THEN g.value->>'name' END END AS name
              FROM parsed p CROSS JOIN LATERAL jsonb_array_elements(
                CASE WHEN jsonb_typeof(p.j->'genres')='array' THEN p.j->'genres' ELSE '[]'::jsonb END
              ) AS g(value)
            ), raw_genres AS (
              SELECT kind,id,name FROM array_genres WHERE name IS NOT NULL
              UNION ALL
              SELECT p.kind,p.id,p.j->>'genre' FROM parsed p
              WHERE jsonb_typeof(p.j->'genre')='string' AND NOT EXISTS (
                SELECT 1 FROM array_genres g WHERE g.kind=p.kind AND g.id=p.id AND g.name IS NOT NULL
              )
            )",
    }
}

async fn genres(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    Query(params): Query<Params>,
) -> ApiResult<Json<Page<Genre>>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let mut sql = allowed_catalog(&state, &principal, &access, &params).await?;
    sql.text = format!(
        "WITH genre_titles AS ({}), {},
         unique_genres AS (
           SELECT kind,id,lower(trim(name)) AS key,MIN(trim(name)) AS name
           FROM raw_genres WHERE length(trim(name)) BETWEEN 1 AND 256
           GROUP BY kind,id,lower(trim(name))
         )
         SELECT MIN(name) AS name,CAST(COUNT(*) AS BIGINT) AS count FROM unique_genres
         GROUP BY key ORDER BY key",
        sql.text,
        genre_ctes(state.db_driver),
    );
    let found = db_page(
        &state,
        sql,
        &params.page(),
        &params.scope("genres")?,
        &principal,
        None,
    )
    .await?;
    let items = found
        .items
        .into_iter()
        .map(|row| {
            Ok(Genre {
                name: row.try_get("name")?,
                count: row.try_get("count")?,
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()
        .map_err(internal)?;
    Ok(Json(Page {
        items,
        next_cursor: found.next_cursor,
        total: found.total,
    }))
}

fn unwatched(selection: Sql, principal: &CurrentPrincipal, access: &Access) -> Sql {
    let watch = WatchScope::new(&principal.user_id.to_string(), access);
    let mut sql = Sql::new("");
    let available = sql.merge(selection);
    let account = sql.bind(watch.identity);
    let visible_episode = visible_sql(access, &mut sql, "'episode'", "ep.id", false);
    sql.text = format!(
        "WITH available AS ({available})
         SELECT a.kind,a.id FROM available a WHERE NOT EXISTS (
           SELECT 1 FROM {} w WHERE w.{}={account} AND (w.watched OR w.resume_seconds>0)
           AND (
             (a.kind='movie' AND w.item_type='movie' AND w.item_id=a.id) OR
             (a.kind IN ('series','anime') AND w.item_type='episode' AND EXISTS (
               SELECT 1 FROM episodes ep WHERE ep.id=w.item_id AND ep.series_id=a.id AND {visible_episode}
             ))
           )
         ) ORDER BY a.added DESC,a.kind,a.id",
        watch.table, watch.key,
    );
    sql
}

pub(super) async fn recommendation_selection(
    state: &AppState,
    principal: &CurrentPrincipal,
    access: &Access,
    library_id: Option<String>,
) -> ApiResult<Sql> {
    let params = Params {
        library_id,
        kind: None,
        genre: None,
        limit: None,
        cursor: None,
        include_total: false,
        view: View::Unwatched,
        seed_type: None,
        seed_id: None,
    };
    let available = allowed_catalog(state, principal, access, &params).await?;
    Ok(unwatched(available, principal, access))
}

fn rank_titles(driver: DatabaseDriver, selection: Sql, seed: Sql) -> Sql {
    let mut sql = Sql::new("");
    let available = sql.merge(selection);
    let seeds = sql.merge(seed);
    sql.text = format!(
        "WITH available AS ({available}), seeds AS ({seeds}),
         genre_titles AS (
           SELECT kind,id,metadata_json FROM available
           UNION SELECT kind,id,metadata_json FROM seeds
         ), {},
         names AS (SELECT DISTINCT kind,id,lower(trim(name)) AS genre FROM raw_genres
                   WHERE length(trim(name)) BETWEEN 1 AND 256),
         seed_genres AS (SELECT DISTINCT n.genre FROM names n
             JOIN seeds s ON s.id=n.id AND s.kind=n.kind),
         ranked AS (
           SELECT n.kind,n.id,COUNT(*) AS score FROM names n JOIN seed_genres g ON g.genre=n.genre
           GROUP BY n.kind,n.id
         )
         SELECT a.kind,a.id FROM available a JOIN ranked r ON r.kind=a.kind AND r.id=a.id
         WHERE NOT EXISTS (SELECT 1 FROM seeds s WHERE s.kind=a.kind AND s.id=a.id)
         ORDER BY r.score DESC,a.added DESC,a.kind,a.id",
        genre_ctes(driver),
    );
    sql
}

async fn seed_titles(
    state: &AppState,
    principal: &CurrentPrincipal,
    access: &Access,
    params: &Params,
) -> ApiResult<Sql> {
    let visible = catalog_selection(state, access, &CatalogFilter::default(), false).await?;
    let mut seed = Sql::new("");
    let visible = seed.merge(visible);
    match params.view {
        View::Related => {
            let kind = params
                .seed_type
                .as_deref()
                .filter(|kind| matches!(*kind, "movie" | "series" | "anime"))
                .ok_or_else(|| ApiError::bad_request("related discovery requires a title type"))?;
            let id = params
                .seed_id
                .ok_or_else(|| ApiError::bad_request("related discovery requires a title ID"))?;
            if !item_visible(
                &mut *state.db_pool.acquire().await.map_err(internal)?,
                access,
                kind,
                &id.to_string(),
                false,
            )
            .await?
            {
                return Err(ApiError::not_found("title does not exist"));
            }
            let kind = seed.bind(kind);
            let id = seed.bind(id.to_string());
            seed.text = format!(
                "SELECT v.kind,v.id,v.metadata_json FROM ({visible}) v WHERE v.kind={kind} AND v.id={id}"
            );
        }
        View::ForYou => {
            let home = seed.bind(principal.home_id.to_string());
            let profile = seed.bind(principal.profile_id.to_string());
            seed.text = format!(
                "SELECT v.kind,v.id,v.metadata_json FROM curation_ratings r
                 JOIN ({visible}) v ON r.item_type=(CASE WHEN v.kind='anime' THEN 'series' ELSE v.kind END)
                   AND v.id=r.item_id
                 WHERE r.home_id={home} AND r.profile_id={profile} AND r.value>=4
                 ORDER BY r.updated_at DESC,v.kind,v.id LIMIT 12"
            );
        }
        View::Unwatched => unreachable!("unwatched discovery has no seed titles"),
    }
    Ok(seed)
}

async fn discover(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Query(params): Query<Params>,
) -> ApiResult<Json<Page<BrowseCard>>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let available = allowed_catalog(&state, &principal, &access, &params).await?;
    let result = match params.view {
        View::Unwatched => unwatched(available, &principal, &access),
        View::Related | View::ForYou => rank_titles(
            state.db_driver,
            available,
            seed_titles(&state, &principal, &access, &params).await?,
        ),
    };
    title_page(
        &state,
        &principal,
        &headers,
        &access,
        result,
        params.page(),
        None,
        &params.scope("discovery")?,
    )
    .await
    .map(Json)
}
