use anyhow::Result;

use super::{Access, Scope};
use crate::{config::DatabaseConfig, db::Database, family::RestrictionInput};

#[tokio::test]
async fn family_scope_filters_exact_episodes_files_and_stale_sessions_sqlite() -> Result<()> {
    exercise_scoped_catalog("sqlite::memory:".into()).await
}

#[tokio::test]
#[ignore = "requires FAMILY_ACCESS_PG_TEST_URL pointing to an empty disposable database"]
async fn family_scope_filters_exact_episodes_files_and_stale_sessions_postgres() -> Result<()> {
    exercise_scoped_catalog(std::env::var("FAMILY_ACCESS_PG_TEST_URL")?).await
}

async fn exercise_scoped_catalog(url: String) -> Result<()> {
    let max_connections = if url == "sqlite::memory:" { 1 } else { 2 };
    let database = Database::connect(&DatabaseConfig {
        url,
        max_connections,
        ..Default::default()
    })
    .await?;
    database.run_migrations().await?;
    let pool = &database.pool;
    let mut tx = pool.begin().await?;
    for statement in [
        "INSERT INTO users(id,email,password_hash) VALUES ('family-user','viewer@family.test','fixture')",
        "INSERT INTO homes(id,owner_user_id,name) VALUES ('family-home','family-user','Home')",
        "INSERT INTO home_members(id,home_id,user_id,role,status) VALUES ('family-member','family-home','family-user','owner','active')",
        "INSERT INTO profiles(id,home_id,profile_type,display_name) VALUES ('family-profile','family-home','managed','Kids')",
        "INSERT INTO profile_authorization_revisions(profile_id,home_id) VALUES ('family-profile','family-home')",
        "INSERT INTO account_sessions(id,user_id,home_id,active_profile_id,expires_at)
             VALUES ('family-session','family-user','family-home','family-profile','2099-01-01 00:00:00')",
        "INSERT INTO library_catalog(id,name,name_key,media_type) VALUES
             ('family-series','Example series','example series','series'),
             ('other-series','Other series','other series','series')",
        "INSERT INTO library_sections(id,home_id,key,display_name,media_type) VALUES
             ('family-section','family-home','family-series','Example series','series'),
             ('family-movies','family-home','movies','Movies','movie')",
        "INSERT INTO library_grants(id,profile_id,library_section_id,can_play) VALUES
             ('series-grant','family-profile','family-section',TRUE),
             ('movie-grant','family-profile','family-movies',FALSE)",
        "INSERT INTO library_roots(id,library_id,path) VALUES
             ('family-root','family-series','/fixture/family'),('other-root','other-series','/fixture/other')",
        "INSERT INTO series(id,title,library_type) VALUES ('series','Fixture series','series')",
        "INSERT INTO seasons(id,series_id,season_number) VALUES ('season','series',1)",
        "INSERT INTO episodes(id,series_id,season_id,season_number,episode_number) VALUES
             ('allowed','series','season',1,1),('blocked','series','season',1,2),('outside','series','season',1,3)",
        "INSERT INTO movies(id,title) VALUES ('imported','Acquired title outside folder')",
        "INSERT INTO media_items(id,type,title) VALUES ('series','series','Fixture series'),('imported','movie','Acquired title')",
        "INSERT INTO media_files(id,media_item_id,path) VALUES
             ('combined','series','/fixture/family/combined.mkv'),('solo','series','/fixture/family/solo.mkv'),
             ('private-copy','series','/fixture/other/solo.mkv'),('unscanned','imported','/fixture/imported.mkv')",
        "INSERT INTO episode_files(episode_id,media_file_id) VALUES
             ('allowed','combined'),('blocked','combined'),('allowed','solo'),('allowed','private-copy'),('outside','private-copy')",
        "INSERT INTO movie_files(movie_id,media_file_id) VALUES ('imported','unscanned')",
        "INSERT INTO library_root_files(root_id,relative_path,media_file_id,seen_scan_id) VALUES
             ('family-root','combined.mkv','combined','fixture'),('family-root','solo.mkv','solo','fixture'),
             ('other-root','solo.mkv','private-copy','fixture')",
        "INSERT INTO family_media_ratings(item_type,item_id,rating_system,rating_code,rating_level,applies_to_episodes) VALUES
             ('series','series','us_tv','TV-PG',1,1), ('movie','imported','us_mpa','G',0,0),
             ('episode','blocked',NULL,NULL,NULL,0)",
    ] {
        sqlx::query(statement).execute(&mut *tx).await?;
    }
    tx.commit().await?;

    let access = Access {
        enforcement: true,
        managed_profile_id: None,
        revision: 1,
        can_play: true,
        play: false,
        scope: Some(Scope {
            profile_id: "family-profile".into(),
            home_id: "family-home".into(),
            user_id: "family-user".into(),
            session_id: "family-session".into(),
            selection_revision: 1,
            eligible: true,
            libraries: vec!["family-series".into(), "movies".into()],
            policy: RestrictionInput {
                preset: "kids".into(),
                max_rating: Some("older_kid".into()),
                blocked_labels: Vec::new(),
                allowed_labels: Vec::new(),
                allow_unrated: false,
            }
            .normalize()
            .unwrap(),
        }),
    };

    assert!(!access.folders_allowed());
    assert!(access.require_title(pool, "series", "series").await.is_ok());
    assert!(
        access
            .require_title(pool, "movie", "imported")
            .await
            .is_ok()
    );
    assert!(access.require_season(pool, "season").await.is_ok());
    assert!(access.require_episode(pool, "allowed").await.is_ok());
    assert!(access.require_episode(pool, "blocked").await.is_err());
    assert!(access.require_episode(pool, "outside").await.is_err());
    assert!(
        access
            .require_file(pool, "episode", "allowed", "combined")
            .await
            .is_ok()
    );
    assert!(
        access
            .require_play(pool, "episode", "allowed", "combined")
            .await
            .is_err()
    );
    assert!(
        access
            .require_play(pool, "episode", "allowed", "solo")
            .await
            .is_ok()
    );
    assert!(
        access
            .require_file(pool, "episode", "allowed", "private-copy")
            .await
            .is_err()
    );
    assert!(
        access
            .require_file(pool, "movie", "imported", "unscanned")
            .await
            .is_ok()
    );
    assert!(
        access
            .require_play(pool, "movie", "imported", "unscanned")
            .await
            .is_err()
    );

    sqlx::query(
        "UPDATE account_sessions SET profile_selection_revision=2 WHERE id='family-session'",
    )
    .execute(pool)
    .await?;
    assert!(access.require_episode(pool, "allowed").await.is_err());
    Ok(())
}
