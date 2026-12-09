use super::*;
use crate::{
    auth::AuthService,
    config::DatabaseConfig,
    db::Database,
    extensions::ExtensionManager,
    http::tests::{test_artwork_service, test_settings_with_db},
    library::LinkerService,
    metadata::MetadataService,
    secrets::SecretsManager,
};
use std::collections::HashSet;

async fn database() -> Database {
    let db = Database::connect(&DatabaseConfig {
        url: "sqlite::memory:".into(),
        max_connections: 1,
        ..Default::default()
    })
    .await
    .unwrap();
    db.run_migrations().await.unwrap();
    db
}

fn card_state(db: &Database) -> (AppState, tempfile::TempDir) {
    let temp = tempfile::tempdir().unwrap();
    let mut settings = test_settings_with_db();
    settings.library.local_root = temp.path().join("media").display().to_string();
    settings.library.artwork_cache_dir = temp.path().join("artwork").display().to_string();
    settings.extensions.storage_root = temp.path().join("extensions").display().to_string();
    let auth = AuthService::new(settings.auth.clone()).unwrap();
    let metadata = MetadataService::new(settings.metadata.clone()).unwrap();
    let linkers = LinkerService::new(settings.classifier.clone()).unwrap();
    let artwork = test_artwork_service(&settings).unwrap();
    let secrets = SecretsManager::from_settings(&settings).unwrap();
    let state = AppState::new(
        settings,
        db.clone(),
        auth,
        ExtensionManager::new(),
        metadata,
        linkers,
        artwork,
        secrets,
    );
    (state, temp)
}

async fn page(
    db: &Database,
    query: &BrowseQuery,
    account: &str,
    folders: bool,
) -> ApiResult<KeyPage> {
    let access = Access::unrestricted();
    let scope = Scope::resolve(&db.pool, query, folders, &access).await?;
    keys(
        &db.pool, db.driver, account, "profile", &access, query, &scope,
    )
    .await
}

#[tokio::test]
async fn complete_catalog_pages_filters_and_cursor_scope() {
    let db = database().await;
    let mut tx = db.pool.begin().await.unwrap();
    for i in 0..241 {
        let metadata = match i % 3 {
            0 => r#"{"genres":["Drama"]}"#,
            1 => r#"{"genres":[{"name":"Drama"}]}"#,
            _ => "historical invalid JSON",
        };
        sqlx::query("INSERT INTO movies(id,title,year,metadata_json) VALUES($1,$2,$3,$4)")
            .bind(format!("m{i:03}"))
            .bind(if i == 0 {
                "100%_literal!"
            } else {
                "Same Title"
            })
            .bind((i % 4 != 0).then_some(2000i32))
            .bind(metadata)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let mut query = BrowseQuery {
        limit: Some(37),
        sort: Some(Sort::Year),
        order: Some(Order::Desc),
        include_total: true,
        ..Default::default()
    };
    let mut seen = HashSet::new();
    loop {
        let result = page(&db, &query, "user", false).await.unwrap();
        assert_eq!(result.total, Some(241));
        for item in result.items {
            assert!(seen.insert(item));
        }
        let Some(next) = result.next_cursor else {
            break;
        };
        let other_user = BrowseQuery {
            cursor: Some(next.clone()),
            ..query.clone()
        };
        assert!(page(&db, &other_user, "another-user", false).await.is_err());
        query.cursor = Some(next);
    }
    assert_eq!(seen.len(), 241);
    let query = BrowseQuery {
        q: Some("%_literal!".into()),
        genre: Some("drama".into()),
        include_total: true,
        ..Default::default()
    };
    assert_eq!(
        page(&db, &query, "user", false).await.unwrap().items,
        vec![("movie".into(), "m000".into())]
    );
    let query = BrowseQuery {
        genre: Some("Drama".into()),
        include_total: true,
        ..Default::default()
    };
    assert_eq!(
        page(&db, &query, "user", false).await.unwrap().total,
        Some(161)
    );
    let query = BrowseQuery {
        kind: Some("series".into()),
        include_total: true,
        ..Default::default()
    };
    let empty = page(&db, &query, "user", false).await.unwrap();
    assert_eq!(empty.total, Some(0));
    assert!(empty.next_cursor.is_none());
}

#[tokio::test]
async fn roots_deduplicate_titles_and_folders_even_with_aliases() {
    let db = database().await;
    for sql in [
        "INSERT INTO library_catalog(id,name,name_key,media_type,is_default) VALUES('kids','Family','family','movie',0)",
        "INSERT INTO library_roots(id,library_id,path) VALUES('first','kids','/fictional/one'),('second','kids','/fictional/two')",
        "INSERT INTO movies(id,title) VALUES('one','One'),('two','Two'),('outside','Imported')",
        "INSERT INTO media_items(id,type,title) VALUES('one','movie','One'),('two','movie','Two')",
        "INSERT INTO media_files(id,media_item_id,path) VALUES('f1','one','/fake/1'),('f2','two','/fake/2')",
        "INSERT INTO movie_files(movie_id,media_file_id) VALUES('one','f1'),('two','f2')",
        "INSERT INTO library_root_files(root_id,relative_path,media_file_id,seen_scan_id) VALUES('first','Shows/one.mkv','f1','scan'),('first','Shows/alias.mkv','f1','scan'),('second','alt.mkv','f1','scan'),('first','Shows/More/two.mkv','f2','scan')",
    ] {
        sqlx::query(sql).execute(&db.pool).await.unwrap();
    }
    let custom = BrowseQuery {
        library_id: Some("kids".into()),
        include_total: true,
        ..Default::default()
    };
    assert_eq!(
        page(&db, &custom, "user", false).await.unwrap().total,
        Some(2)
    );
    let default = BrowseQuery {
        library_id: Some("movies".into()),
        ..custom.clone()
    };
    assert_eq!(
        page(&db, &default, "user", false).await.unwrap().total,
        Some(3)
    );
    let root = BrowseQuery {
        root_id: Some("first".into()),
        ..custom
    };
    assert_eq!(
        page(&db, &root, "user", true).await.unwrap().items,
        vec![("folder".into(), "Shows".into())]
    );
    let shows = BrowseQuery {
        path: Some("Shows".into()),
        ..root.clone()
    };
    assert_eq!(
        page(&db, &shows, "user", true).await.unwrap().items,
        vec![("folder".into(), "More".into())]
    );
    assert_eq!(
        page(&db, &shows, "user", false).await.unwrap().items,
        vec![("movie".into(), "one".into())]
    );
    #[cfg(unix)]
    {
        let folders = ["V: The Final Battle (1984)", "A\\B", "Act\tOne"];
        for folder in folders {
            sqlx::query("INSERT INTO library_root_files(root_id,relative_path,media_file_id,seen_scan_id) VALUES('second',$1,'f1','scan')")
                .bind(format!("{folder}/one.mkv")).execute(&db.pool).await.unwrap();
        }
        let second = BrowseQuery {
            root_id: Some("second".into()),
            ..root.clone()
        };
        let listed = page(&db, &second, "user", true).await.unwrap();
        assert_eq!(listed.items.len(), folders.len());
        for (_, path) in listed.items {
            assert!(folders.contains(&path.as_str()));
            let selected = BrowseQuery {
                path: Some(path),
                ..second.clone()
            };
            assert_eq!(
                page(&db, &selected, "user", false).await.unwrap().items,
                vec![("movie".into(), "one".into())]
            );
        }
    }
    for invalid in [
        "/absolute",
        "nested//child",
        "nested/.",
        "nested/../child",
        "bad\0name",
    ] {
        assert!(validate_folder(invalid).is_err());
    }
    assert!(
        page(
            &db,
            &BrowseQuery {
                path: Some("../".into()),
                ..root
            },
            "user",
            false
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn shelves_use_creation_and_the_current_accounts_latest_resumable_episode() {
    let db = database().await;
    for sql in [
        "INSERT INTO users(id,email,password_hash) VALUES('one','one@invalid','fixture'),('two','two@invalid','fixture')",
        "INSERT INTO movies(id,title,created_at,updated_at) VALUES('old','Old','2020-01-01','2026-01-01'),('new','New','2024-01-01','2024-01-01')",
        "INSERT INTO series(id,title,library_type,created_at) VALUES('show','Show','series','2021-01-01')",
        "INSERT INTO seasons(id,series_id,season_number) VALUES('season','show',1)",
        "INSERT INTO episodes(id,series_id,season_id,season_number,episode_number) VALUES('e1','show','season',1,1),('e2','show','season',1,2)",
        "INSERT INTO user_media_state(user_id,item_type,item_id,series_id,season_id,resume_seconds,duration_seconds,watched,last_played_at)
            VALUES('one','episode','e1','show','season',35,100,FALSE,'2022-01-01'),('one','episode','e2','show','season',90,100,TRUE,'2023-01-01'),
                  ('two','movie','new',NULL,NULL,20,100,FALSE,'2024-01-01'),('one','movie','old',NULL,NULL,0,100,FALSE,'2025-01-01')",
    ] {sqlx::query(sql).execute(&db.pool).await.unwrap();}
    let recent = BrowseQuery {
        view: Some(View::RecentlyAdded),
        ..Default::default()
    };
    assert_eq!(
        page(&db, &recent, "one", false).await.unwrap().items[0].1,
        "new"
    );
    let keep = BrowseQuery {
        view: Some(View::ContinueWatching),
        ..Default::default()
    };
    let result = page(&db, &keep, "one", false).await.unwrap();
    assert_eq!(result.items, vec![("series".into(), "show".into())]);
    let access = Access::unrestricted();
    let scope = Scope::resolve(&db.pool, &keep, false, &access)
        .await
        .unwrap();
    let watch = WatchScope::new("one", &access);
    let (state, _temp) = card_state(&db);
    let cards = cards::hydrate(
        &state,
        uuid::Uuid::nil(),
        &watch,
        &access,
        &scope,
        &result.items,
        &["en".into()],
    )
    .await
    .unwrap();
    assert_eq!(cards[0].card.playback_state.as_ref().unwrap().item_id, "e1");
    assert_eq!(cards[0].card.progress, 0.35);
    assert!(!cards[0].card.lifecycle.tracked_by_manager);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM media_ownerships")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        page(&db, &keep, "two", false).await.unwrap().items[0].1,
        "new"
    );
}

/// Uses only an explicitly supplied disposable test database. Populate real migrated tables
/// and execute the same keyset, folder, and enrichment queries used by the HTTP handlers.
#[tokio::test]
#[ignore = "requires LIBRARY_CATALOG_PG_TEST_URL pointing at a disposable PostgreSQL database"]
async fn disposable_postgres_library_browse() {
    let url = std::env::var("LIBRARY_CATALOG_PG_TEST_URL").expect("disposable PostgreSQL test URL");
    assert_eq!(
        DatabaseDriver::from_url(&url).unwrap(),
        DatabaseDriver::Postgres
    );
    let db = Database::connect(&DatabaseConfig {
        url,
        max_connections: 2,
        ..Default::default()
    })
    .await
    .unwrap();
    db.run_migrations().await.unwrap();

    let library = uuid::Uuid::new_v4().to_string();
    let root = uuid::Uuid::new_v4().to_string();
    let movie_a = uuid::Uuid::new_v4().to_string();
    let movie_b = uuid::Uuid::new_v4().to_string();
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO library_catalog(id,name,name_key,media_type) VALUES($1,$1,$1,'movie')",
    )
    .bind(&library)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("INSERT INTO library_roots(id,library_id,path) VALUES($1,$2,$3)")
        .bind(&root)
        .bind(&library)
        .bind(format!("/fixture/{root}"))
        .execute(&mut *tx)
        .await
        .unwrap();
    for (id, year, meta, path) in [
        (
            &movie_a,
            Some(2001i32),
            r#"{"genres":[{"name":"Drama"}]}"#,
            "Video/A/a.mkv",
        ),
        (
            &movie_b,
            None,
            "malformed historical metadata",
            "Video/B/b.mkv",
        ),
    ] {
        sqlx::query(
            "INSERT INTO movies(id,title,year,metadata_json) VALUES($1,'Shared title',$2,$3)",
        )
        .bind(id)
        .bind(year)
        .bind(meta)
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query("INSERT INTO media_items(id,type,title) VALUES($1,'movie','Shared title')")
            .bind(id)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO media_files(id,media_item_id,path) VALUES($1,$1,$2)")
            .bind(id)
            .bind(format!("/fixture/{root}/{path}"))
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO movie_files(movie_id,media_file_id) VALUES($1,$1)")
            .bind(id)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO library_root_files(root_id,relative_path,media_file_id,seen_scan_id) VALUES($1,$2,$3,'fixture')")
            .bind(&root).bind(path).bind(id).execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
    let query = BrowseQuery {
        library_id: Some(library.clone()),
        sort: Some(Sort::Year),
        limit: Some(1),
        include_total: true,
        ..Default::default()
    };
    let first = page(&db, &query, "account", false).await.unwrap();
    assert_eq!(first.items[0].1, movie_a);
    assert_eq!(first.total, Some(2));
    let second = page(
        &db,
        &BrowseQuery {
            cursor: Some(first.next_cursor.unwrap()),
            ..query.clone()
        },
        "account",
        false,
    )
    .await
    .unwrap();
    assert_eq!(second.items[0].1, movie_b);
    assert!(second.next_cursor.is_none());
    let drama_query = BrowseQuery {
        genre: Some("drama".into()),
        ..query
    };
    let drama = page(&db, &drama_query, "account", false).await.unwrap();
    assert_eq!(drama.total, Some(1));
    let access = Access::unrestricted();
    let scope = Scope::resolve(&db.pool, &drama_query, false, &access)
        .await
        .unwrap();
    let watch = WatchScope::new("account", &access);
    let (state, _temp) = card_state(&db);
    let cards = cards::hydrate(
        &state,
        uuid::Uuid::nil(),
        &watch,
        &access,
        &scope,
        &drama.items,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(cards[0].card.genres, ["Drama"]);
    assert_eq!(cards[0].card.year, Some(2001));

    let folders = BrowseQuery {
        root_id: Some(root),
        path: Some("Video".into()),
        limit: Some(1),
        include_total: true,
        ..Default::default()
    };
    let first = page(&db, &folders, "account", true).await.unwrap();
    assert_eq!(first.total, Some(2));
    assert_eq!(first.items[0].1, "A");
    let second = page(
        &db,
        &BrowseQuery {
            cursor: Some(first.next_cursor.unwrap()),
            ..folders.clone()
        },
        "account",
        true,
    )
    .await
    .unwrap();
    assert_eq!(second.items[0].1, "B");
    assert!(second.next_cursor.is_none());
    let direct = page(
        &db,
        &BrowseQuery {
            path: Some("Video/B".into()),
            ..folders
        },
        "account",
        false,
    )
    .await
    .unwrap();
    assert_eq!(direct.items[0].1, movie_b);
}
