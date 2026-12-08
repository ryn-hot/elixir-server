use std::collections::HashMap;

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, put},
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use sqlx::{AnyConnection, Row, any::AnyRow};
use uuid::Uuid;

use crate::{
    authz::Capability,
    family::Access,
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
    },
    state::AppState,
};

use super::{
    CatalogFilter, Page, PageParams, Sql, can_edit, catalog_selection, conflict, internal,
    item_visible, mutate, name, page, remember, replay, title_page,
};

const MAX_COLLECTIONS: i64 = 250;
const SMART_BATCH: usize = 12;
const CREATE_OPERATION: &str = "collection_create";

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/library/collections", get(list).post(create))
        .route(
            "/api/v1/library/collections/:id",
            get(detail).patch(update).delete(remove),
        )
        .route("/api/v1/library/collections/:id/items", get(items))
        .route(
            "/api/v1/library/collections/:id/items/:item_type/:item_id",
            put(add_member).delete(remove_member),
        )
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Manual,
    Smart,
}

impl Mode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Smart => "smart",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Sort {
    Title,
    Year,
    Added,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Order {
    Asc,
    Desc,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SmartRules {
    #[serde(skip_serializing_if = "Option::is_none")]
    library_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    genre: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    year: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sort: Option<Sort>,
    #[serde(skip_serializing_if = "Option::is_none")]
    order: Option<Order>,
}

impl SmartRules {
    fn normalize(mut self) -> ApiResult<Self> {
        self.library_id = valid_filter(self.library_id, 128)?;
        self.genre = valid_filter(self.genre, 256)?;
        if let Some(kind) = &self.kind
            && !matches!(kind.as_str(), "movie" | "series" | "anime")
        {
            return Err(ApiError::bad_request("invalid collection media kind"));
        }
        Ok(self)
    }

    fn filter(&self) -> CatalogFilter {
        CatalogFilter {
            library_id: self.library_id.clone(),
            kind: self.kind.clone(),
            genre: self.genre.clone(),
            year: self.year,
        }
    }

    fn order_clause(&self) -> String {
        let sort = self.sort.unwrap_or(Sort::Title);
        let direction = match (self.order, sort) {
            (Some(Order::Desc), _) | (None, Sort::Added) => "DESC",
            _ => "ASC",
        };
        let column = match sort {
            Sort::Title => "lower(title)",
            Sort::Year => "CASE WHEN year IS NULL THEN 1 ELSE 0 END ASC, year",
            Sort::Added => "added",
        };
        format!(" ORDER BY {column} {direction}, kind {direction}, id {direction}")
    }
}

fn valid_filter(value: Option<String>, bound: usize) -> ApiResult<Option<String>> {
    let Some(value) = value else { return Ok(None) };
    let value = value.trim();
    if value.is_empty() || value.len() > bound || value.chars().any(char::is_control) {
        return Err(ApiError::bad_request("invalid collection filter"));
    }
    Ok(Some(value.to_owned()))
}

fn normalized_description(value: Option<String>) -> ApiResult<Option<String>> {
    let Some(value) = value else { return Ok(None) };
    let value = value.trim();
    if value.chars().count() > 1024
        || value
            .chars()
            .any(|ch| ch.is_control() && !matches!(ch, '\r' | '\n' | '\t'))
    {
        return Err(ApiError::bad_request("invalid collection description"));
    }
    Ok((!value.is_empty()).then(|| value.to_owned()))
}

#[derive(Default)]
enum DescriptionChange {
    #[default]
    Keep,
    Set(Option<String>),
}

impl<'de> Deserialize<'de> for DescriptionChange {
    fn deserialize<D>(input: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Option::<String>::deserialize(input).map(Self::Set)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    request_id: Uuid,
    name: String,
    description: Option<String>,
    mode: Mode,
    rules: Option<SmartRules>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    expected_revision: i64,
    name: Option<String>,
    #[serde(default)]
    description: DescriptionChange,
    published: Option<bool>,
    rules: Option<SmartRules>,
}

#[derive(Deserialize)]
struct ListParams {
    limit: Option<usize>,
    cursor: Option<String>,
    #[serde(default)]
    include_total: bool,
    member_type: Option<String>,
    member_id: Option<Uuid>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Revision {
    expected_revision: i64,
}

#[derive(Clone, Debug)]
struct Collection {
    id: String,
    name: String,
    description: Option<String>,
    mode: Mode,
    published: bool,
    rules: Option<SmartRules>,
    revision: i64,
}

#[derive(Clone, Debug, Serialize)]
struct Summary {
    id: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    mode: Mode,
    published: bool,
    can_edit: bool,
    visible_count: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    cover_artwork_url: Option<String>,
    revision: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    contains_item: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rule_error: Option<&'static str>,
}

#[derive(Serialize)]
struct Detail {
    #[serde(flatten)]
    summary: Summary,
    #[serde(skip_serializing_if = "Option::is_none")]
    rules: Option<SmartRules>,
}

#[derive(Serialize)]
struct Items {
    #[serde(flatten)]
    page: Page<super::BrowseCard>,
    revision: i64,
}

const PROJECTION: &str = "id, name, description, mode, rule_json, revision,
    CAST(CASE WHEN published THEN 1 ELSE 0 END AS BIGINT) AS published";

impl Collection {
    fn read(row: AnyRow) -> ApiResult<Self> {
        let (mode, rules) = match (
            row.try_get::<String, _>("mode").map_err(internal)?.as_str(),
            row.try_get::<Option<String>, _>("rule_json")
                .map_err(internal)?,
        ) {
            ("manual", None) => (Mode::Manual, None),
            ("smart", Some(raw)) => (
                Mode::Smart,
                Some(serde_json::from_str(&raw).map_err(internal)?),
            ),
            _ => return Err(ApiError::internal("invalid stored collection")),
        };
        Ok(Self {
            id: row.try_get("id").map_err(internal)?,
            name: row.try_get("name").map_err(internal)?,
            description: row.try_get("description").map_err(internal)?,
            mode,
            published: row.try_get::<i64, _>("published").map_err(internal)? != 0,
            rules,
            revision: row.try_get("revision").map_err(internal)?,
        })
    }

    fn summary(&self, can_edit: bool, count: i64) -> Summary {
        Summary {
            id: self.id.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            mode: self.mode,
            published: self.published,
            can_edit,
            visible_count: count,
            cover_artwork_url: None,
            revision: self.revision,
            contains_item: None,
            rule_error: None,
        }
    }
}

struct Projected {
    summary: Summary,
    cover_key: Option<(String, String)>,
}

#[derive(Default)]
struct Aggregate {
    count: i64,
    cover_key: Option<(String, String)>,
    rule_unavailable: bool,
}

fn missing() -> ApiError {
    ApiError::not_found("collection was not found")
}

fn checked_revision(expected: i64) -> ApiResult<i64> {
    if expected < 1 {
        return Err(ApiError::bad_request(
            "collection revision must be positive",
        ));
    }
    expected.checked_add(1).ok_or_else(conflict)
}

fn stored_rule(rules: &Option<SmartRules>) -> ApiResult<Option<String>> {
    rules
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(internal)
}

async fn require_rule_library(db: &mut AnyConnection, rules: Option<&SmartRules>) -> ApiResult<()> {
    let Some(id) = rules.and_then(|rules| rules.library_id.as_deref()) else {
        return Ok(());
    };
    sqlx::query_scalar::<_, String>("SELECT id FROM library_catalog WHERE id=$1")
        .bind(id)
        .fetch_optional(db)
        .await
        .map_err(internal)?
        .ok_or_else(|| ApiError::not_found("collection library was not found"))?;
    Ok(())
}

fn canonical_kind(public: &str) -> ApiResult<&'static str> {
    match public {
        "movie" => Ok("movie"),
        "series" | "anime" => Ok("series"),
        _ => Err(ApiError::bad_request(
            "collections accept movie or show titles",
        )),
    }
}

async fn read_collection(
    db: &mut AnyConnection,
    home_id: &str,
    id: &str,
) -> ApiResult<Option<Collection>> {
    sqlx::query(&format!(
        "SELECT {PROJECTION} FROM curation_collections WHERE home_id=$1 AND id=$2"
    ))
    .bind(home_id)
    .bind(id)
    .fetch_optional(db)
    .await
    .map_err(internal)?
    .map(Collection::read)
    .transpose()
}

async fn collection(
    state: &AppState,
    principal: &CurrentPrincipal,
    id: &str,
    edit: bool,
) -> ApiResult<Collection> {
    let mut db = state.db_pool.acquire().await.map_err(internal)?;
    read_collection(&mut db, &principal.home_id.to_string(), id)
        .await?
        .filter(|row| edit || row.published)
        .ok_or_else(missing)
}

async fn manual_members(state: &AppState, access: &Access, id: &str) -> ApiResult<Sql> {
    let result = catalog_selection(state, access, &CatalogFilter::default(), false).await?;
    let mut result = manual_selection(result, id);
    result.text = format!(
        "SELECT kind,id FROM ({}) members ORDER BY lower(title),kind,id",
        result.text,
    );
    Ok(result)
}

fn manual_selection(mut result: Sql, id: &str) -> Sql {
    let id = result.bind(id);
    result.text = format!(
        "SELECT c.* FROM ({catalog}) c
         JOIN curation_collection_members m
           ON m.item_id=c.id AND m.item_type=CASE WHEN c.kind='movie' THEN 'movie' ELSE 'series' END
         WHERE m.collection_id={id}",
        catalog = result.text,
    );
    result
}

async fn smart_members(
    state: &AppState,
    access: &Access,
    rules: &SmartRules,
) -> ApiResult<Option<Sql>> {
    match catalog_selection(state, access, &rules.filter(), false).await {
        Ok(selection) => Ok(Some(selection)),
        Err(ApiError::NotFound(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) struct RecommendationCollection {
    pub name: String,
    pub revision: i64,
    pub selection: Sql,
}

pub(super) async fn recommendation_selection(
    state: &AppState,
    principal: &CurrentPrincipal,
    access: &Access,
    library_id: Option<&str>,
    collection_id: &str,
) -> ApiResult<Option<RecommendationCollection>> {
    let home = principal.home_id.to_string();
    let mut db = state.db_pool.acquire().await.map_err(internal)?;
    let row = read_collection(&mut db, &home, collection_id).await?;
    drop(db);
    let Some(row) = row.filter(|row| row.published) else {
        return Ok(None);
    };

    let mut filter = row
        .rules
        .as_ref()
        .map(SmartRules::filter)
        .unwrap_or_default();
    let intersect = matches!((filter.library_id.as_deref(), library_id),
        (Some(rule), Some(shelf)) if rule != shelf);
    if filter.library_id.is_none() {
        filter.library_id = library_id.map(str::to_owned);
    }
    let mut selection = match catalog_selection(state, access, &filter, true).await {
        Ok(selection) => selection,
        Err(ApiError::NotFound(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    if row.rules.is_none() {
        selection = manual_selection(selection, collection_id);
    }
    let home = selection.bind(home);
    let collection_id = selection.bind(collection_id);
    let revision = selection.bind(row.revision.to_string());
    let shelf = if intersect {
        let shelf = catalog_selection(
            state,
            access,
            &CatalogFilter {
                library_id: library_id.map(str::to_owned),
                ..CatalogFilter::default()
            },
            true,
        )
        .await?;
        let shelf = selection.merge(shelf);
        format!(
            " AND EXISTS (SELECT 1 FROM ({shelf}) shelf WHERE shelf.kind=c.kind AND shelf.id=c.id)"
        )
    } else {
        String::new()
    };
    let order = row
        .rules
        .as_ref()
        .map(SmartRules::order_clause)
        .unwrap_or_else(|| " ORDER BY lower(title), kind, id".to_owned());
    selection.text = format!(
        "SELECT c.kind,c.id FROM ({}) c
         WHERE EXISTS (SELECT 1 FROM curation_collections source
             WHERE source.home_id={home} AND source.id={collection_id} AND source.published
               AND source.revision=CAST({revision} AS BIGINT)){shelf}{order}",
        selection.text,
    );
    Ok(Some(RecommendationCollection {
        name: row.name,
        revision: row.revision,
        selection,
    }))
}

fn read_aggregates(rows: Vec<AnyRow>, results: &mut HashMap<String, Aggregate>) -> ApiResult<()> {
    for row in rows {
        results.insert(
            row.try_get("collection_id").map_err(internal)?,
            Aggregate {
                count: row.try_get("visible_count").map_err(internal)?,
                cover_key: Some((
                    row.try_get("kind").map_err(internal)?,
                    row.try_get("id").map_err(internal)?,
                )),
                rule_unavailable: false,
            },
        );
    }
    Ok(())
}

async fn aggregate(
    state: &AppState,
    access: &Access,
    collections: &[Collection],
) -> ApiResult<HashMap<String, Aggregate>> {
    let mut results = HashMap::new();
    let manual: Vec<_> = collections
        .iter()
        .filter(|row| row.rules.is_none())
        .collect();
    if !manual.is_empty() {
        let mut selection =
            catalog_selection(state, access, &CatalogFilter::default(), false).await?;
        let ids = manual
            .iter()
            .map(|row| selection.bind(&row.id))
            .collect::<Vec<_>>()
            .join(",");
        selection.text = format!(
            "WITH ranked AS (
                 SELECT m.collection_id,c.kind,c.id,
                        COUNT(*) OVER (PARTITION BY m.collection_id) AS visible_count,
                        ROW_NUMBER() OVER (
                            PARTITION BY m.collection_id ORDER BY lower(c.title),c.kind,c.id
                        ) AS cover_order
                 FROM ({catalog}) c
                 JOIN curation_collection_members m ON m.item_id=c.id
                   AND m.item_type=CASE WHEN c.kind='movie' THEN 'movie' ELSE 'series' END
                 WHERE m.collection_id IN ({ids})
             )
             SELECT collection_id,kind,id,CAST(visible_count AS BIGINT) AS visible_count
             FROM ranked WHERE cover_order=1",
            catalog = selection.text,
        );
        read_aggregates(selection.fetch_all(&state.db_pool).await?, &mut results)?;
    }

    let smart: Vec<_> = collections
        .iter()
        .filter_map(|row| row.rules.as_ref().map(|rule| (&row.id, rule)))
        .collect();
    for group in smart.chunks(SMART_BATCH) {
        let mut combined = Sql::new("");
        let mut selects = Vec::new();
        for &(id, rules) in group {
            let Some(selection) = smart_members(state, access, rules).await? else {
                results.insert(
                    id.clone(),
                    Aggregate {
                        rule_unavailable: true,
                        ..Default::default()
                    },
                );
                continue;
            };
            let catalog = combined.merge(selection);
            let id = combined.bind(id);
            let order = rules.order_clause();
            selects.push(format!(
                "SELECT CAST({id} AS TEXT) AS collection_id,kind,id,visible_count
                 FROM (SELECT kind,id,CAST(COUNT(*) OVER () AS BIGINT) AS visible_count
                       FROM ({catalog}) c{order} LIMIT 1) first_visible",
            ));
        }
        if !selects.is_empty() {
            combined.text = selects.join(" UNION ALL ");
            read_aggregates(combined.fetch_all(&state.db_pool).await?, &mut results)?;
        }
    }
    Ok(results)
}

fn project(row: &Collection, stats: Aggregate, edit: bool) -> Option<Projected> {
    if !edit && (!row.published || stats.count == 0) {
        return None;
    }
    let mut summary = row.summary(edit, stats.count);
    summary.rule_error = (edit && stats.rule_unavailable).then_some("library_unavailable");
    Some(Projected {
        summary,
        cover_key: stats.cover_key,
    })
}

async fn hydrate_covers(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    access: &Access,
    rows: &mut [Projected],
) -> ApiResult<()> {
    let mut keys: Vec<_> = rows
        .iter()
        .filter_map(|row| row.cover_key.clone())
        .collect();
    if keys.is_empty() {
        return Ok(());
    }
    keys.sort();
    keys.dedup();
    let mut selection = catalog_selection(state, access, &CatalogFilter::default(), false).await?;
    let predicates = keys
        .iter()
        .map(|(kind, id)| {
            let kind = selection.bind(kind);
            let id = selection.bind(id);
            format!("(kind={kind} AND id={id})")
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    selection.text = format!(
        "SELECT kind,id FROM ({}) authorized WHERE {predicates} ORDER BY kind,id",
        selection.text
    );
    let covers = title_page(
        state,
        principal,
        headers,
        access,
        selection,
        PageParams {
            limit: Some(keys.len()),
            ..PageParams::default()
        },
        None,
        "collection-covers",
    )
    .await?;
    let covers: HashMap<_, _> = covers
        .items
        .into_iter()
        .filter_map(|card| {
            let card = card.card;
            card.poster_url.map(|url| ((card.r#type, card.id), url))
        })
        .collect();
    for row in rows {
        row.summary.cover_artwork_url = row
            .cover_key
            .as_ref()
            .and_then(|key| covers.get(key))
            .cloned();
    }
    Ok(())
}

async fn summarize(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    access: &Access,
    row: &Collection,
    edit: bool,
) -> ApiResult<Summary> {
    let mut stats = aggregate(state, access, std::slice::from_ref(row)).await?;
    let mut display =
        project(row, stats.remove(&row.id).unwrap_or_default(), edit).ok_or_else(missing)?;
    hydrate_covers(
        state,
        principal,
        headers,
        access,
        std::slice::from_mut(&mut display),
    )
    .await?;
    Ok(display.summary)
}

async fn picker_memberships(
    state: &AppState,
    principal: &CurrentPrincipal,
    access: &Access,
    item: (&str, Uuid),
) -> ApiResult<Vec<String>> {
    let (public, id) = item;
    let canonical = canonical_kind(public)?;
    let id = id.to_string();
    let mut db = state.db_pool.acquire().await.map_err(internal)?;
    if !item_visible(&mut db, access, public, &id, false).await? {
        return Err(ApiError::not_found("catalog title was not found"));
    }
    sqlx::query_scalar(
        "SELECT m.collection_id FROM curation_collection_members m
         JOIN curation_collections c ON c.id=m.collection_id
         WHERE c.home_id=$1 AND c.mode='manual' AND m.item_type=$2 AND m.item_id=$3",
    )
    .bind(principal.home_id.to_string())
    .bind(canonical)
    .bind(id)
    .fetch_all(&mut *db)
    .await
    .map_err(internal)
}

async fn list(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Query(params): Query<ListParams>,
) -> ApiResult<Json<Page<Summary>>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let edit = can_edit(&state, &principal).await;
    let picker = match (params.member_type.as_deref(), params.member_id) {
        (None, None) => None,
        (Some(kind), Some(id)) if edit => Some((kind, id)),
        (Some(_), Some(_)) => {
            return Err(ApiError::forbidden("collection management is unavailable"));
        }
        _ => {
            return Err(ApiError::bad_request(
                "provide both collection member filters",
            ));
        }
    };
    let contains = if let Some(item) = picker {
        Some(picker_memberships(&state, &principal, &access, item).await?)
    } else {
        None
    };
    let rows = sqlx::query(&format!(
        "SELECT {PROJECTION} FROM curation_collections
         WHERE home_id=$1 AND (CAST($2 AS BOOLEAN) OR published)
           AND (NOT CAST($3 AS BOOLEAN) OR mode='manual')
         ORDER BY lower(name), id LIMIT {MAX_COLLECTIONS}"
    ))
    .bind(principal.home_id.to_string())
    .bind(edit)
    .bind(picker.is_some())
    .fetch_all(&state.db_pool)
    .await
    .map_err(internal)?
    .into_iter()
    .map(Collection::read)
    .collect::<ApiResult<Vec<_>>>()?;
    let mut stats = aggregate(&state, &access, &rows).await?;
    let rows: Vec<_> = rows
        .iter()
        .filter_map(|row| {
            let mut projected = project(row, stats.remove(&row.id).unwrap_or_default(), edit)?;
            projected.summary.contains_item = contains.as_ref().map(|ids| ids.contains(&row.id));
            Some(projected)
        })
        .collect();
    let versions: Vec<_> = rows
        .iter()
        .map(|row| (&row.summary.id, row.summary.revision))
        .collect();
    let scope = serde_json::to_string(&("collections", picker, versions)).map_err(internal)?;
    let params = PageParams {
        limit: params.limit,
        cursor: params.cursor,
        include_total: params.include_total,
    };
    let Page {
        mut items,
        next_cursor,
        total,
    } = page(rows, &params, &scope, &principal, None)?;
    hydrate_covers(&state, &principal, &headers, &access, &mut items).await?;
    Ok(Json(Page {
        items: items.into_iter().map(|row| row.summary).collect(),
        next_cursor,
        total,
    }))
}

async fn detail(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Detail>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let edit = can_edit(&state, &principal).await;
    let collection = collection(&state, &principal, &id.to_string(), edit).await?;
    let summary = summarize(&state, &principal, &headers, &access, &collection, edit).await?;
    Ok(Json(Detail {
        summary,
        rules: if edit { collection.rules } else { None },
    }))
}

async fn items(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(params): Query<PageParams>,
) -> ApiResult<Json<Items>> {
    principal.require(Capability::LibraryRead)?;
    let access = Access::load(&state, &principal).await?;
    let edit = can_edit(&state, &principal).await;
    let collection = collection(&state, &principal, &id.to_string(), edit).await?;
    let selection = match &collection.rules {
        None => manual_members(&state, &access, &collection.id).await?,
        Some(rule) => match smart_members(&state, &access, rule).await? {
            Some(mut selection) => {
                selection.text.push_str(&rule.order_clause());
                selection
            }
            None if edit => {
                Sql::new("SELECT CAST(NULL AS TEXT) AS kind, CAST(NULL AS TEXT) AS id WHERE FALSE")
            }
            None => return Err(missing()),
        },
    };
    if !edit {
        let mut first = selection.clone();
        first.text = format!("SELECT 1 FROM ({}) eligible_collection LIMIT 1", first.text);
        if first.fetch_all(&state.db_pool).await?.is_empty() {
            return Err(missing());
        }
    }
    let page = title_page(
        &state,
        &principal,
        &headers,
        &access,
        selection,
        params,
        Some(collection.revision),
        &format!("collection-items/{}", collection.id),
    )
    .await?;
    Ok(Json(Items {
        page,
        revision: collection.revision,
    }))
}

async fn create(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Json(input): Json<Create>,
) -> ApiResult<Json<Value>> {
    let name = name(input.name)?;
    let description = normalized_description(input.description)?;
    let rules = match (input.mode, input.rules) {
        (Mode::Manual, None) => None,
        (Mode::Smart, Some(rules)) => Some(rules.normalize()?),
        _ => {
            return Err(ApiError::bad_request(
                "only smart collections require a rule",
            ));
        }
    };
    if input.request_id.is_nil() {
        return Err(ApiError::bad_request("invalid collection request ID"));
    }
    let payload =
        serde_json::to_string(&(&name, &description, input.mode, &rules)).map_err(internal)?;
    let request_id = input.request_id.to_string();
    let home = principal.home_id.to_string();
    let access = Access::load(&state, &principal).await?;
    let mut tx = mutate(&state, &principal, &headers, true).await?;
    if let Some(previous) =
        replay(&mut tx, &principal, CREATE_OPERATION, &request_id, &payload).await?
    {
        let id = previous
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| ApiError::internal("invalid saved collection response"))?;
        let current = read_collection(&mut tx, &home, id).await?;
        tx.commit().await.map_err(internal)?;
        return Ok(Json(match current {
            Some(row) => serde_json::to_value(
                summarize(&state, &principal, &headers, &access, &row, true).await?,
            )
            .map_err(internal)?,
            None => previous,
        }));
    }
    require_rule_library(&mut tx, rules.as_ref()).await?;
    let count: i64 = sqlx::query_scalar(
        "SELECT CAST(COUNT(*) AS BIGINT) FROM curation_collections WHERE home_id=$1",
    )
    .bind(&home)
    .fetch_one(&mut *tx)
    .await
    .map_err(internal)?;
    if count >= MAX_COLLECTIONS {
        return Err(ApiError::conflict(
            "this home has reached its collection limit",
        ));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO curation_collections(id,home_id,name,description,mode,published,rule_json,revision)
         VALUES($1,$2,$3,$4,$5,FALSE,$6,1)",
    )
    .bind(&id)
    .bind(&home)
    .bind(&name)
    .bind(&description)
    .bind(input.mode.as_str())
    .bind(stored_rule(&rules)?)
    .execute(&mut *tx)
    .await
    .map_err(internal)?;
    let row = Collection {
        id,
        name,
        description,
        mode: input.mode,
        published: false,
        rules,
        revision: 1,
    };
    let receipt = serde_json::to_value(row.summary(true, 0)).map_err(internal)?;
    remember(
        &mut tx,
        &principal,
        CREATE_OPERATION,
        &request_id,
        &payload,
        &receipt,
    )
    .await?;
    tx.commit().await.map_err(internal)?;
    Ok(Json(
        serde_json::to_value(summarize(&state, &principal, &headers, &access, &row, true).await?)
            .map_err(internal)?,
    ))
}

async fn update(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(input): Json<Update>,
) -> ApiResult<Json<Summary>> {
    let revision = checked_revision(input.expected_revision)?;
    let name = input.name.map(name).transpose()?;
    let rules = input.rules.map(SmartRules::normalize).transpose()?;
    let description = match input.description {
        DescriptionChange::Keep => None,
        DescriptionChange::Set(value) => Some(normalized_description(value)?),
    };
    let home = principal.home_id.to_string();
    let id = id.to_string();
    let access = Access::load(&state, &principal).await?;
    let mut tx = mutate(&state, &principal, &headers, true).await?;
    let mut row = read_collection(&mut tx, &home, &id)
        .await?
        .ok_or_else(missing)?;
    if row.revision != input.expected_revision {
        return Err(conflict());
    }
    if matches!(row.mode, Mode::Manual) && rules.is_some() {
        return Err(ApiError::bad_request(
            "manual collections do not have a rule",
        ));
    }
    require_rule_library(&mut tx, rules.as_ref()).await?;
    row.name = name.unwrap_or(row.name);
    row.description = description.unwrap_or(row.description);
    row.published = input.published.unwrap_or(row.published);
    row.rules = rules.or(row.rules);
    let change = sqlx::query(
        "UPDATE curation_collections SET name=$1,description=$2,published=CAST($3 AS BOOLEAN),rule_json=$4,revision=$5
         WHERE id=$6 AND home_id=$7 AND revision=$8",
    )
    .bind(&row.name)
    .bind(&row.description)
    .bind(row.published)
    .bind(stored_rule(&row.rules)?)
    .bind(revision)
    .bind(&id)
    .bind(&home)
    .bind(input.expected_revision)
    .execute(&mut *tx)
    .await
    .map_err(internal)?;
    if change.rows_affected() != 1 {
        return Err(conflict());
    }
    row.revision = revision;
    tx.commit().await.map_err(internal)?;
    Ok(Json(
        summarize(&state, &principal, &headers, &access, &row, true).await?,
    ))
}

async fn remove(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(input): Query<Revision>,
) -> ApiResult<StatusCode> {
    checked_revision(input.expected_revision)?;
    let id = id.to_string();
    let home = principal.home_id.to_string();
    let mut tx = mutate(&state, &principal, &headers, true).await?;
    let row = read_collection(&mut tx, &home, &id)
        .await?
        .ok_or_else(missing)?;
    if row.revision != input.expected_revision {
        return Err(conflict());
    }
    let change =
        sqlx::query("DELETE FROM curation_collections WHERE id=$1 AND home_id=$2 AND revision=$3")
            .bind(id)
            .bind(home)
            .bind(input.expected_revision)
            .execute(&mut *tx)
            .await
            .map_err(internal)?;
    if change.rows_affected() != 1 {
        return Err(conflict());
    }
    tx.commit().await.map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn add_member(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path((id, kind, item_id)): Path<(Uuid, String, Uuid)>,
    Json(input): Json<Revision>,
) -> ApiResult<Json<Summary>> {
    let row = change_member(
        &state, &principal, &headers, id, &kind, item_id, input, true,
    )
    .await?;
    let access = Access::load(&state, &principal).await?;
    Ok(Json(
        summarize(&state, &principal, &headers, &access, &row, true).await?,
    ))
}

async fn remove_member(
    State(state): State<AppState>,
    principal: CurrentPrincipal,
    headers: HeaderMap,
    Path((id, kind, item_id)): Path<(Uuid, String, Uuid)>,
    Query(input): Query<Revision>,
) -> ApiResult<Json<Summary>> {
    let row = change_member(
        &state, &principal, &headers, id, &kind, item_id, input, false,
    )
    .await?;
    let access = Access::load(&state, &principal).await?;
    Ok(Json(
        summarize(&state, &principal, &headers, &access, &row, true).await?,
    ))
}

async fn change_member(
    state: &AppState,
    principal: &CurrentPrincipal,
    headers: &HeaderMap,
    id: Uuid,
    kind: &str,
    item_id: Uuid,
    input: Revision,
    add: bool,
) -> ApiResult<Collection> {
    let revision = checked_revision(input.expected_revision)?;
    let kind_canonical = canonical_kind(kind)?;
    let id = id.to_string();
    let item_id = item_id.to_string();
    let home = principal.home_id.to_string();
    let access = Access::load(state, principal).await?;
    let mut tx = mutate(state, principal, headers, true).await?;
    let mut row = read_collection(&mut tx, &home, &id)
        .await?
        .ok_or_else(missing)?;
    if !matches!(row.mode, Mode::Manual) {
        return Err(ApiError::conflict(
            "smart collection membership is calculated from its rules",
        ));
    }
    if add && !item_visible(&mut tx, &access, kind, &item_id, false).await? {
        return Err(ApiError::not_found("catalog title was not found"));
    }
    let membership = sqlx::query_scalar::<_, String>(
        "SELECT item_id FROM curation_collection_members
         WHERE collection_id=$1 AND item_type=$2 AND item_id=$3",
    )
    .bind(&id)
    .bind(kind_canonical)
    .bind(&item_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal)?;
    if membership.is_some() == add {
        tx.commit().await.map_err(internal)?;
        return Ok(row);
    }
    if row.revision != input.expected_revision {
        return Err(conflict());
    }
    let changed = sqlx::query(
        "UPDATE curation_collections SET revision=$1 WHERE home_id=$2 AND id=$3 AND revision=$4",
    )
    .bind(revision)
    .bind(&home)
    .bind(&id)
    .bind(input.expected_revision)
    .execute(&mut *tx)
    .await
    .map_err(internal)?;
    if changed.rows_affected() != 1 {
        return Err(conflict());
    }
    let statement = if add {
        "INSERT INTO curation_collection_members(collection_id,item_type,item_id) VALUES($1,$2,$3)"
    } else {
        "DELETE FROM curation_collection_members WHERE collection_id=$1 AND item_type=$2 AND item_id=$3"
    };
    sqlx::query(statement)
        .bind(id)
        .bind(kind_canonical)
        .bind(item_id)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    row.revision = revision;
    tx.commit().await.map_err(internal)?;
    Ok(row)
}
