-- Keep the household and authentication records. Add state needed to enforce access
-- consistently across catalog queries and existing playback sessions.
ALTER TABLE profiles ADD COLUMN archived_at TEXT;
ALTER TABLE account_sessions ADD COLUMN profile_selection_revision BIGINT NOT NULL DEFAULT 1;
ALTER TABLE playback_sessions ADD COLUMN account_session_id TEXT REFERENCES account_sessions(id) ON DELETE CASCADE;
ALTER TABLE playback_sessions ADD COLUMN home_id TEXT REFERENCES homes(id) ON DELETE CASCADE;
ALTER TABLE playback_sessions ADD COLUMN profile_id TEXT REFERENCES profiles(id) ON DELETE CASCADE;
ALTER TABLE playback_sessions ADD COLUMN capability_revision BIGINT;
ALTER TABLE playback_sessions ADD COLUMN profile_selection_revision BIGINT;
ALTER TABLE playback_progress_events ADD COLUMN profile_id TEXT REFERENCES profiles(id) ON DELETE SET NULL;
ALTER TABLE user_autoplay_sessions ADD COLUMN profile_id TEXT REFERENCES profiles(id) ON DELETE CASCADE;
CREATE INDEX family_playback_by_session ON playback_sessions(account_session_id, profile_id);
CREATE INDEX family_playback_by_profile ON playback_sessions(profile_id);
CREATE INDEX family_autoplay_by_profile ON user_autoplay_sessions(profile_id, series_id, canceled, updated_at);

CREATE TABLE family_access_state (
    singleton BIGINT PRIMARY KEY CHECK (singleton=1)
);

CREATE TABLE family_managed_accounts (
    user_id TEXT PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE
);

CREATE TABLE family_guest_profiles (
    profile_id TEXT PRIMARY KEY REFERENCES profiles(id) ON DELETE CASCADE
);

CREATE TABLE profile_media_state (
    profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
    item_type TEXT NOT NULL,
    item_id TEXT NOT NULL,
    media_file_id TEXT REFERENCES media_files(id) ON DELETE SET NULL,
    series_id TEXT REFERENCES series(id) ON DELETE SET NULL,
    season_id TEXT REFERENCES seasons(id) ON DELETE SET NULL,
    resume_seconds REAL NOT NULL DEFAULT 0,
    duration_seconds INTEGER,
    watched BOOLEAN NOT NULL DEFAULT FALSE,
    watched_at TIMESTAMP,
    play_count INTEGER NOT NULL DEFAULT 0,
    last_played_at TIMESTAMP,
    last_session_id TEXT REFERENCES playback_sessions(id) ON DELETE SET NULL,
    state_source TEXT NOT NULL DEFAULT 'playback',
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (profile_id, item_type, item_id)
);
CREATE INDEX profile_media_state_continue ON profile_media_state(profile_id, watched, last_played_at);
CREATE INDEX profile_media_state_series ON profile_media_state(profile_id, series_id, season_id, item_type, item_id);

CREATE TABLE profile_playback_preferences (
    profile_id TEXT PRIMARY KEY REFERENCES profiles(id) ON DELETE CASCADE,
    skip_intro_behavior TEXT NOT NULL DEFAULT 'prompt',
    skip_recap_behavior TEXT NOT NULL DEFAULT 'prompt',
    skip_preview_behavior TEXT NOT NULL DEFAULT 'prompt',
    skip_credits_behavior TEXT NOT NULL DEFAULT 'prompt',
    skip_outro_behavior TEXT NOT NULL DEFAULT 'prompt',
    autoplay_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    autoplay_countdown_seconds INTEGER NOT NULL DEFAULT 10,
    autoplay_max_consecutive INTEGER NOT NULL DEFAULT 3,
    autoplay_max_elapsed_minutes INTEGER NOT NULL DEFAULT 180,
    segment_provider_settings_json TEXT NOT NULL DEFAULT '{}',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Owner annotations use the catalog's established IDs. Distinguish an explicit
-- unknown rating from an absent episode rating, which may inherit a series rating.
CREATE TABLE family_media_ratings (
    item_type TEXT NOT NULL CHECK (item_type IN ('movie','series','episode')),
    item_id TEXT NOT NULL,
    rating_system TEXT,
    rating_code TEXT,
    rating_level BIGINT CHECK (rating_level BETWEEN 0 AND 4),
    applies_to_episodes BIGINT NOT NULL DEFAULT 0 CHECK (applies_to_episodes IN (0,1)),
    PRIMARY KEY (item_type, item_id),
    CHECK ((rating_system IS NULL AND rating_code IS NULL AND rating_level IS NULL)
        OR (rating_system IS NOT NULL AND rating_code IS NOT NULL AND rating_level IS NOT NULL)),
    CHECK (item_type='series' OR applies_to_episodes=0)
);

CREATE TABLE family_media_labels (
    item_type TEXT NOT NULL CHECK (item_type IN ('movie','series','episode')),
    item_id TEXT NOT NULL,
    name_key TEXT NOT NULL,
    label TEXT NOT NULL,
    PRIMARY KEY (item_type, item_id, name_key)
);
