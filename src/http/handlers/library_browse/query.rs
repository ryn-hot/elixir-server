//! Build a keyset page over distinct catalog identities. Only server-owned SQL fragments enter
//! the statement; search strings, positions, and catalog identifiers are always bound values.
use super::super::{LibraryQuery, WatchScope, playable_title_sql, visible_file_exists};
use super::{Access, DatabaseDriver, Order, Position, Scope, Sort, View};

const CATALOG: &str = "catalog AS (
 SELECT id, 'movie' AS kind, title, year, created_at AS added, metadata_json FROM movies
 UNION ALL
 SELECT id, library_type AS kind, title, year, created_at AS added, metadata_json FROM series
)";

fn separator(driver: DatabaseDriver, column: &str) -> String {
    match driver {
        DatabaseDriver::Sqlite => format!("instr({column}, '/')"),
        DatabaseDriver::Postgres => format!("strpos({column}, '/')"),
    }
}

fn add_observations(q: &mut LibraryQuery, scope: &Scope, access: &Access, ctes: &mut Vec<String>) {
    let where_root = if let Some(root) = &scope.root_id {
        format!("f.root_id = {}", q.bind(root))
    } else if let Some(library) = scope.library_id.as_ref().filter(|_| !scope.default_library) {
        format!(
            "f.root_id IN (SELECT id FROM library_roots WHERE library_id = {})",
            q.bind(library)
        )
    } else {
        return;
    };
    let prefix = if scope.path.is_empty() {
        String::new()
    } else {
        format!("{}/", scope.path)
    };
    let (tail, prefix_match) = if prefix.is_empty() {
        ("f.relative_path".to_string(), String::new())
    } else {
        let p = q.bind(prefix);
        (
            format!("substr(f.relative_path, length({p}) + 1)"),
            format!(" AND substr(f.relative_path, 1, length({p})) = {p}"),
        )
    };
    ctes.push(format!("files AS (SELECT f.media_file_id, {tail} AS tail FROM library_root_files f WHERE {where_root}{prefix_match})"));
    let library = scope.library_id.as_deref();
    let root = scope.root_id.as_deref();
    let movies = access.movie_sql("m.movie_id", Some("f.media_file_id"), library, root, |v| {
        q.bind(v)
    });
    let episodes = access.episode_sql("e.id", Some("f.media_file_id"), library, root, |v| {
        q.bind(v)
    });
    ctes.push(format!("observed AS (
        SELECT m.movie_id AS id, 'movie' AS kind, f.tail FROM files f
        JOIN movie_files m ON m.media_file_id=f.media_file_id WHERE {movies}
        UNION ALL
        SELECT e.series_id AS id, s.library_type AS kind, f.tail FROM files f
        JOIN episode_files ef ON ef.media_file_id=f.media_file_id JOIN episodes e ON e.id=ef.episode_id
        JOIN series s ON s.id=e.series_id WHERE {episodes}
    )"));
}

fn genre_predicate(driver: DatabaseDriver, bind: &str) -> String {
    // Support both canonical genre names and providers' arrays of {name: ...} objects.
    // Both expressions treat malformed historical metadata as absent.
    match driver {
        DatabaseDriver::Sqlite => format!("CASE WHEN json_valid(c.metadata_json) THEN COALESCE(
          (SELECT MAX(lower(name)=lower({bind})) FROM (
             SELECT CASE g.type WHEN 'text' THEN g.value WHEN 'object' THEN CASE
                    WHEN json_type(g.value,'$.name')='text' THEN json_extract(g.value,'$.name') END END AS name
             FROM json_each(CASE WHEN json_type(c.metadata_json,'$.genres')='array'
                       THEN json_extract(c.metadata_json,'$.genres') ELSE '[]' END) g
          ) names),
          json_type(c.metadata_json,'$.genre')='text' AND lower(json_extract(c.metadata_json,'$.genre'))=lower({bind})
        ) ELSE FALSE END"),
        DatabaseDriver::Postgres => format!("EXISTS (
          SELECT 1 FROM (SELECT library_metadata_json(c.metadata_json) AS j) parsed
          WHERE COALESCE(
             (SELECT BOOL_OR(lower(CASE jsonb_typeof(value) WHEN 'string' THEN value#>>'{{}}'
                 WHEN 'object' THEN CASE WHEN jsonb_typeof(value->'name')='string' THEN value->>'name' END END)=lower({bind}))
              FROM jsonb_array_elements(CASE WHEN jsonb_typeof(j->'genres')='array' THEN j->'genres' ELSE '[]'::jsonb END) AS g(value)),
             jsonb_typeof(j->'genre')='string' AND lower(j->>'genre')=lower({bind})
          ))"),
    }
}

fn catalog_filters(
    q: &mut LibraryQuery,
    scope: &Scope,
    access: &Access,
    driver: DatabaseDriver,
) -> Vec<String> {
    let library = scope.library_id.as_deref();
    let root = scope.root_id.as_deref();
    let mut filters = vec![access.title_sql("c.kind", "c.id", library, root, |v| q.bind(v))];
    for kind in [scope.kind.as_deref(), scope.library_kind.as_deref()]
        .into_iter()
        .flatten()
    {
        filters.push(format!("c.kind = {}", q.bind(kind)));
    }
    if let Some(year) = scope.year {
        filters.push(format!(
            "c.year = CAST({} AS INTEGER)",
            q.bind(year.to_string())
        ));
    }
    if let Some(title) = &scope.q {
        let input = title
            .replace('!', "!!")
            .replace('%', "!%")
            .replace('_', "!_");
        filters.push(format!(
            "lower(c.title) LIKE lower({}) ESCAPE '!'",
            q.bind(format!("%{input}%"))
        ));
    }
    if let Some(genre) = &scope.genre {
        filters.push(genre_predicate(driver, &q.bind(genre)));
    }
    let slash = separator(driver, "o.tail");
    if !scope.folders
        && (scope.root_id.is_some() || (scope.library_id.is_some() && !scope.default_library))
    {
        let direct = if scope.root_id.is_some() {
            format!(" AND {slash}=0 AND o.tail<>''")
        } else {
            String::new()
        };
        filters.push(format!(
            "EXISTS (SELECT 1 FROM observed o WHERE o.id=c.id AND o.kind=c.kind{direct})"
        ));
    }
    filters
}

pub(super) fn curation_catalog(
    driver: DatabaseDriver,
    scope: &Scope,
    access: &Access,
    playable: bool,
) -> LibraryQuery {
    let mut q = LibraryQuery::default();
    let mut ctes = vec![CATALOG.to_string()];
    add_observations(&mut q, scope, access, &mut ctes);
    let mut filters = catalog_filters(&mut q, scope, access, driver);
    if playable {
        filters.push(playable_title_sql(
            access,
            &mut q,
            "c.kind",
            "c.id",
            scope.library_id.as_deref(),
            None,
        ));
    }
    q.sql = format!(
        "WITH {} SELECT c.kind,c.id,c.title,c.year,CAST(c.added AS TEXT) AS added,c.metadata_json
         FROM catalog c WHERE {}",
        ctes.join(", "),
        filters.join(" AND ")
    );
    q
}

pub(super) fn build(
    driver: DatabaseDriver,
    scope: &Scope,
    watch: &WatchScope,
    access: &Access,
    position: Option<&Position>,
    limit: usize,
    count: bool,
) -> LibraryQuery {
    let mut q = LibraryQuery::default();
    let mut ctes = vec![CATALOG.to_string()];
    add_observations(&mut q, scope, access, &mut ctes);
    let library = scope.library_id.as_deref();
    let root = scope.root_id.as_deref();
    let filters = catalog_filters(&mut q, scope, access, driver);
    let mut joins = "";
    if scope.view == View::ContinueWatching {
        let viewer = q.bind(&watch.identity);
        let (movies, episodes) = if access.is_scoped() {
            let play = access.clone().for_play();
            (
                visible_file_exists(&play, &mut q, "movie", "watch.item_id", library, root),
                visible_file_exists(&play, &mut q, "episode", "watch.item_id", library, root),
            )
        } else {
            ("TRUE".into(), "TRUE".into())
        };
        ctes.push(format!(
            "continuing AS (
            SELECT CASE WHEN item_type='movie' THEN 'movie' ELSE 'series' END AS family,
                   CASE WHEN item_type='movie' THEN item_id ELSE series_id END AS id,
                   MAX(COALESCE(last_played_at, updated_at)) AS played
            FROM {} watch WHERE {}={viewer}
              AND ((item_type='movie' AND {movies}) OR (item_type='episode' AND {episodes}))
              AND NOT watched AND resume_seconds>0 AND duration_seconds>0 GROUP BY 1,2
        )",
            watch.table, watch.key,
        ));
        joins = " JOIN continuing w ON w.id=c.id AND w.family=(CASE WHEN c.kind='movie' THEN 'movie' ELSE 'series' END)";
    }
    let mut sort_value = match scope.sort {
        Sort::Title => "lower(c.title)",
        Sort::Year => "COALESCE(c.year, 0)",
        Sort::Added => "CAST(c.added AS TEXT)",
    };
    if scope.view == View::ContinueWatching {
        sort_value = "CAST(w.played AS TEXT)";
    }
    let mut missing = "CAST(0 AS BIGINT)";
    if scope.sort == Sort::Year {
        missing = "CAST(CASE WHEN c.year IS NULL THEN 1 ELSE 0 END AS BIGINT)";
    }
    let slash = separator(driver, "o.tail");
    let predicates = filters.join(" AND ");
    if scope.folders {
        ctes.push(format!(
            "children AS (
          SELECT DISTINCT substr(o.tail, 1, {slash}-1) AS name FROM observed o
          JOIN catalog c ON c.id=o.id AND c.kind=o.kind WHERE {predicates} AND {slash}>1
        )"
        ));
        ctes.push("matched AS (SELECT name AS id, 'folder' AS kind, CAST(0 AS BIGINT) AS missing, lower(name) AS sort_value FROM children)".into());
    } else {
        ctes.push(format!("matched AS (SELECT c.id,c.kind,{missing} AS missing,{sort_value} AS sort_value FROM catalog c{joins} WHERE {predicates})"));
    }
    let (direction, op) = match scope.order {
        Order::Asc => ("ASC", ">"),
        Order::Desc => ("DESC", "<"),
    };
    let after = if let Some(p) = position {
        let missing = q.bind(p.missing.to_string());
        let mut key = q.bind(&p.key);
        if scope.sort == Sort::Year {
            key = format!("CAST({key} AS BIGINT)");
        }
        let kind = q.bind(&p.kind);
        let id = q.bind(&p.id);
        format!(
            "WHERE missing > CAST({missing} AS BIGINT) OR (missing=CAST({missing} AS BIGINT) AND (sort_value,kind,id) {op} ({key},{kind},{id}))"
        )
    } else {
        String::new()
    };
    let order = format!("missing ASC, sort_value {direction}, kind {direction}, id {direction}");
    ctes.push(format!(
        "page AS (SELECT * FROM matched {after} ORDER BY {order} LIMIT {})",
        limit + 1
    ));
    let from = if count {
        "FROM (SELECT COUNT(*) AS total FROM matched) tally LEFT JOIN page ON TRUE"
    } else {
        "FROM page"
    };
    let total = if count { ", tally.total AS total" } else { "" };
    q.sql = format!(
        "WITH {} SELECT page.id, page.kind, page.missing, CAST(page.sort_value AS TEXT) AS cursor_key{total} {from} ORDER BY {order}",
        ctes.join(", ")
    );
    q
}
