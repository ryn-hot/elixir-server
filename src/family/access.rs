use sqlx::{AnyPool, Row};
use uuid::Uuid;

use crate::{
    auth::home_profiles::{HomeRole, ProfileType},
    authz::Capability,
    http::{
        auth::CurrentPrincipal,
        error::{ApiError, ApiResult},
        owner::server_home_id,
    },
    state::AppState,
};

use super::{RestrictionInput, enforcement_active, internal};

#[cfg(test)]
#[path = "access_tests.rs"]
mod tests;

#[derive(Clone)]
pub(crate) struct Access {
    enforcement: bool,
    scope: Option<Scope>,
    managed_profile_id: Option<Uuid>,
    revision: i64,
    can_play: bool,
    play: bool,
}

#[derive(Clone)]
struct Scope {
    profile_id: String,
    home_id: String,
    user_id: String,
    session_id: String,
    selection_revision: i64,
    eligible: bool,
    libraries: Vec<String>,
    policy: RestrictionInput,
}

impl Access {
    pub(crate) fn unrestricted() -> Self {
        Self {
            enforcement: false,
            scope: None,
            managed_profile_id: None,
            revision: 0,
            can_play: true,
            play: false,
        }
    }

    pub(crate) async fn load(state: &AppState, principal: &CurrentPrincipal) -> ApiResult<Self> {
        if !enforcement_active(state).await? {
            return Ok(Self::unrestricted());
        }
        let trusted_home = server_home_id(&state.db_pool).await.map_err(internal)?;
        let can_play = principal.has_capability(Capability::MediaPlay);
        let mut access = Self {
            enforcement: true,
            scope: None,
            managed_profile_id: (principal.profile_type == ProfileType::Managed)
                .then_some(principal.profile_id),
            revision: principal.capability_revision,
            can_play,
            play: false,
        };
        if trusted_home == Some(principal.home_id)
            && principal.role == HomeRole::Owner
            && principal.profile_type == ProfileType::Account
        {
            return Ok(access);
        }

        let eligible = trusted_home == Some(principal.home_id)
            && principal.has_capability(Capability::LibraryRead);
        let profile_id = principal.profile_id.to_string();
        let home_id = principal.home_id.to_string();
        let mut scope = Scope {
            libraries: Vec::new(),
            policy: RestrictionInput::unrestricted(),
            profile_id,
            home_id,
            user_id: principal.user_id.to_string(),
            session_id: principal.account_session_id.to_string(),
            selection_revision: principal.profile_selection_revision,
            eligible,
        };
        if eligible {
            let row = sqlx::query(
                "SELECT p.restriction_policy_id, p.archived_at, rev.revision,
                        policy.preset, policy.max_rating, policy.blocked_labels_json, policy.allowed_labels_json,
                        CAST(CASE WHEN policy.allow_unrated THEN 1 ELSE 0 END AS BIGINT) AS allow_unrated
                 FROM profiles p JOIN profile_authorization_revisions rev ON rev.profile_id=p.id AND rev.home_id=p.home_id
                 LEFT JOIN restriction_policies policy ON policy.id=p.restriction_policy_id AND policy.home_id=p.home_id
                 WHERE p.id=$1 AND p.home_id=$2",
            )
            .bind(&scope.profile_id)
            .bind(&scope.home_id)
            .fetch_optional(&state.db_pool)
            .await.map_err(internal)?
            .ok_or_else(|| ApiError::forbidden("profile is unavailable"))?;
            if row.try_get::<i64, _>("revision").map_err(internal)? != access.revision
                || row
                    .try_get::<Option<String>, _>("archived_at")
                    .map_err(internal)?
                    .is_some()
            {
                return Err(ApiError::conflict(
                    "profile access changed, refresh the current session",
                ));
            }
            if row
                .try_get::<Option<String>, _>("restriction_policy_id")
                .map_err(internal)?
                .is_some()
            {
                let preset: Option<String> = row.try_get("preset").map_err(internal)?;
                scope.policy = RestrictionInput {
                    preset: preset.ok_or_else(|| {
                        ApiError::forbidden("profile restriction policy is unavailable")
                    })?,
                    max_rating: row.try_get("max_rating").map_err(internal)?,
                    blocked_labels: decode_labels(
                        row.try_get("blocked_labels_json").map_err(internal)?,
                    )?,
                    allowed_labels: decode_labels(
                        row.try_get("allowed_labels_json").map_err(internal)?,
                    )?,
                    allow_unrated: row.try_get::<i64, _>("allow_unrated").map_err(internal)? != 0,
                }
                .normalize()
                .map_err(|_| ApiError::forbidden("profile restriction policy is unavailable"))?;
            }
            scope.libraries = sqlx::query_scalar(
                "SELECT catalog.id FROM library_grants grant_
                 JOIN library_sections section ON section.id=grant_.library_section_id
                 JOIN library_catalog catalog ON catalog.id=section.key AND catalog.media_type=section.media_type
                 WHERE grant_.profile_id=$1 AND section.home_id=$2 AND grant_.can_view",
            )
            .bind(&scope.profile_id)
            .bind(&scope.home_id)
            .fetch_all(&state.db_pool).await.map_err(internal)?;
        }
        access.scope = Some(scope);
        Ok(access)
    }

    pub(crate) fn enforces_family(&self) -> bool {
        self.enforcement
    }
    pub(crate) fn is_scoped(&self) -> bool {
        self.scope.is_some()
    }
    pub(crate) fn managed_profile_id(&self) -> Option<Uuid> {
        self.managed_profile_id
    }
    pub(crate) fn revision(&self) -> i64 {
        self.revision
    }

    pub(crate) fn folders_allowed(&self) -> bool {
        self.scope
            .as_ref()
            .is_none_or(|scope| scope.eligible && !scope.policy.restricts_folders())
    }

    pub(crate) fn allows_library(&self, id: &str) -> bool {
        self.scope
            .as_ref()
            .is_none_or(|scope| scope.libraries.iter().any(|library| library == id))
    }

    pub(crate) fn for_play(mut self) -> Self {
        self.play = true;
        self
    }

    pub(crate) fn title_sql(
        &self,
        kind: &str,
        id: &str,
        library_id: Option<&str>,
        root_id: Option<&str>,
        mut bind: impl FnMut(String) -> String,
    ) -> String {
        if !self.is_scoped() {
            return "TRUE".into();
        }
        let movie = self.movie_sql(id, None, library_id, root_id, &mut bind);
        let episode = self.episode_sql("entitled_episode.id", None, library_id, root_id, &mut bind);
        format!("(({kind}='movie' AND {movie}) OR ({kind} IN ('series','anime') AND EXISTS (
            SELECT 1 FROM episodes entitled_episode JOIN series entitled_series ON entitled_series.id=entitled_episode.series_id
            WHERE entitled_series.id={id} AND entitled_series.library_type={kind} AND {episode})))")
    }

    pub(crate) fn movie_sql(
        &self,
        id: &str,
        file: Option<&str>,
        library: Option<&str>,
        root: Option<&str>,
        mut bind: impl FnMut(String) -> String,
    ) -> String {
        let access = self.item_sql(false, id, file, library, root, &mut bind);
        self.bind_entire_file(access, file, &mut bind)
    }

    pub(crate) fn episode_sql(
        &self,
        id: &str,
        file: Option<&str>,
        library: Option<&str>,
        root: Option<&str>,
        mut bind: impl FnMut(String) -> String,
    ) -> String {
        let access = self.item_sql(true, id, file, library, root, &mut bind);
        self.bind_entire_file(access, file, &mut bind)
    }

    fn item_sql(
        &self,
        episode: bool,
        id: &str,
        file: Option<&str>,
        library: Option<&str>,
        root: Option<&str>,
        bind: &mut impl FnMut(String) -> String,
    ) -> String {
        if self.play && !self.can_play {
            return "FALSE".into();
        }
        let Some(scope) = &self.scope else {
            return "TRUE".into();
        };
        if !scope.eligible
            || scope.libraries.is_empty()
            || library.is_some_and(|id| !self.allows_library(id))
            || (root.is_some() && !self.folders_allowed())
        {
            return "FALSE".into();
        }
        let (items, kind, links, foreign_key) = if episode {
            (
                "episodes scope_item JOIN series scope_series ON scope_series.id=scope_item.series_id",
                "scope_series.library_type",
                "episode_files",
                "episode_id",
            )
        } else {
            ("movies scope_item", "'movie'", "movie_files", "movie_id")
        };
        let restrictions = scope.policy.sql(episode, bind);
        let profile = bind(scope.profile_id.clone());
        let home = bind(scope.home_id.clone());
        let user = bind(scope.user_id.clone());
        let session = bind(scope.session_id.clone());
        let selection = bind(scope.selection_revision.to_string());
        let revision = bind(self.revision.to_string());
        let exact_library = library
            .map(|id| format!("AND allowed_catalog.id={}", bind(id.into())))
            .unwrap_or_default();
        let exact_root = root
            .map(|id| format!("AND allowed_root.id={}", bind(id.into())))
            .unwrap_or_default();
        let exact_file = file
            .map(|id| format!("AND allowed_link.media_file_id={id}"))
            .unwrap_or_default();
        let must_observe = if root.is_some() {
            ""
        } else {
            "allowed_catalog.is_default=1 OR "
        };
        let explicit_file = file.map(|id| format!("AND EXISTS (
            SELECT 1 FROM {links} exact_link WHERE exact_link.{foreign_key}=scope_item.id AND exact_link.media_file_id={id}
        )")).unwrap_or_default();
        let play = if self.play {
            "AND allowed_grant.can_play"
        } else {
            ""
        };

        format!("EXISTS (
            SELECT 1 FROM {items} WHERE scope_item.id={id} AND ({restrictions}) {explicit_file}
              AND EXISTS (SELECT 1 FROM profile_authorization_revisions current_revision
                WHERE current_revision.profile_id={profile} AND current_revision.home_id={home}
                  AND current_revision.revision=CAST({revision} AS BIGINT))
              AND EXISTS (
                SELECT 1 FROM account_sessions current_session
                JOIN home_members current_membership ON current_membership.home_id=current_session.home_id
                    AND current_membership.user_id=current_session.user_id AND current_membership.status='active'
                WHERE current_session.id={session} AND current_session.user_id={user}
                  AND current_session.home_id={home} AND current_session.active_profile_id={profile}
                  AND current_session.revoked_at IS NULL
                  AND current_session.profile_selection_revision=CAST({selection} AS BIGINT))
              AND EXISTS (
                SELECT 1 FROM library_grants allowed_grant
                JOIN library_sections allowed_section ON allowed_section.id=allowed_grant.library_section_id
                JOIN library_catalog allowed_catalog ON allowed_catalog.id=allowed_section.key
                     AND allowed_catalog.media_type=allowed_section.media_type
                WHERE allowed_grant.profile_id={profile} AND allowed_section.home_id={home}
                  AND allowed_grant.can_view {play} AND allowed_catalog.media_type={kind} {exact_library}
                  AND ({must_observe}EXISTS (
                    SELECT 1 FROM {links} allowed_link
                    JOIN library_root_files allowed_file ON allowed_file.media_file_id=allowed_link.media_file_id
                    JOIN library_roots allowed_root ON allowed_root.id=allowed_file.root_id
                    WHERE allowed_link.{foreign_key}=scope_item.id AND allowed_root.library_id=allowed_catalog.id
                      {exact_file} {exact_root}
                  ))
             ))")
    }

    fn bind_entire_file(
        &self,
        item: String,
        file: Option<&str>,
        bind: &mut impl FnMut(String) -> String,
    ) -> String {
        let Some(file) = file.filter(|_| self.play && self.is_scoped()) else {
            return item;
        };
        if item == "FALSE" {
            return item;
        }
        // Direct and transcoded delivery cover the whole file, including any
        // second episode represented by the same media file record.
        let movie = self.item_sql(false, "file_movie.movie_id", Some(file), None, None, bind);
        let episode = self.item_sql(
            true,
            "file_episode.episode_id",
            Some(file),
            None,
            None,
            bind,
        );
        format!("({item} AND NOT EXISTS (
             SELECT 1 FROM movie_files file_movie WHERE file_movie.media_file_id={file} AND NOT ({movie})
          ) AND NOT EXISTS (
             SELECT 1 FROM episode_files file_episode WHERE file_episode.media_file_id={file} AND NOT ({episode})
          ))")
    }

    pub(crate) async fn require_title(
        &self,
        pool: &AnyPool,
        kind: &str,
        id: &str,
    ) -> ApiResult<()> {
        if !self.is_scoped() {
            return Ok(());
        }
        let mut query = Probe::default();
        let kind = query.bind(kind.into());
        let id = query.bind(id.into());
        let predicate = self.title_sql(&kind, &id, None, None, |value| query.bind(value));
        query.require(pool, predicate).await
    }

    pub(crate) async fn require_episode(&self, pool: &AnyPool, id: &str) -> ApiResult<()> {
        if !self.is_scoped() {
            return Ok(());
        }
        let mut query = Probe::default();
        let id = query.bind(id.into());
        let predicate = self.episode_sql(&id, None, None, None, |value| query.bind(value));
        query.require(pool, predicate).await
    }

    pub(crate) async fn require_season(&self, pool: &AnyPool, id: &str) -> ApiResult<()> {
        if !self.is_scoped() {
            return Ok(());
        }
        let mut query = Probe::default();
        let bind = query.bind(id.into());
        let episode = self.episode_sql("entitled_episode.id", None, None, None, |value| {
            query.bind(value)
        });
        query.require(pool, format!("EXISTS (
            SELECT 1 FROM episodes entitled_episode WHERE entitled_episode.season_id={bind} AND {episode})"
        )).await
    }

    pub(crate) async fn require_file(
        &self,
        pool: &AnyPool,
        kind: &str,
        id: &str,
        file: &str,
    ) -> ApiResult<()> {
        if self.play && !self.can_play {
            return Err(ApiError::forbidden("media playback is unavailable"));
        }
        if !self.is_scoped() {
            return Ok(());
        }
        let mut query = Probe::default();
        let id = query.bind(id.into());
        let file = query.bind(file.into());
        let predicate = match kind {
            "movie" => self.movie_sql(&id, Some(&file), None, None, |value| query.bind(value)),
            "episode" => self.episode_sql(&id, Some(&file), None, None, |value| query.bind(value)),
            _ => return Err(ApiError::not_found("media not found")),
        };
        query.require(pool, predicate).await
    }

    pub(crate) async fn require_play(
        &self,
        pool: &AnyPool,
        kind: &str,
        id: &str,
        file: &str,
    ) -> ApiResult<()> {
        self.clone()
            .for_play()
            .require_file(pool, kind, id, file)
            .await
    }
}

fn decode_labels(raw: Option<String>) -> ApiResult<Vec<String>> {
    raw.map(|raw| serde_json::from_str(&raw).map_err(internal))
        .transpose()
        .map(Option::unwrap_or_default)
}

#[derive(Default)]
struct Probe {
    values: Vec<String>,
}

impl Probe {
    fn bind(&mut self, value: String) -> String {
        self.values.push(value);
        format!("${}", self.values.len())
    }

    async fn require(self, pool: &AnyPool, predicate: String) -> ApiResult<()> {
        if predicate == "FALSE" {
            return Err(ApiError::not_found("media not found"));
        }
        let sql = format!("SELECT CAST(1 AS BIGINT) WHERE {predicate}");
        let mut query = sqlx::query_scalar::<_, i64>(&sql);
        for value in &self.values {
            query = query.bind(value);
        }
        if query
            .fetch_optional(pool)
            .await
            .map_err(internal)?
            .is_none()
        {
            return Err(ApiError::not_found("media not found"));
        }
        Ok(())
    }
}

pub(crate) async fn limited_principal(
    state: &AppState,
    principal: &CurrentPrincipal,
) -> ApiResult<bool> {
    if !enforcement_active(state).await? {
        return Ok(false);
    }
    if server_home_id(&state.db_pool).await.map_err(internal)? != Some(principal.home_id) {
        return Ok(true);
    }
    let limited: i64 = sqlx::query_scalar(
        "SELECT CAST(CASE WHEN
            EXISTS (SELECT 1 FROM family_guest_profiles guest WHERE guest.profile_id=$1)
            OR EXISTS (SELECT 1 FROM profiles managed WHERE managed.id=$1 AND managed.profile_type='managed'
                AND managed.restriction_policy_id IS NOT NULL)
         THEN 1 ELSE 0 END AS BIGINT)",
    )
    .bind(principal.profile_id.to_string())
    .fetch_one(&state.db_pool).await.map_err(internal)?;
    Ok(limited != 0)
}
