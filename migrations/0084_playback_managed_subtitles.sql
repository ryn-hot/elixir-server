CREATE TABLE playback_managed_subtitles (
    id TEXT PRIMARY KEY,
    home_id TEXT NOT NULL REFERENCES homes(id) ON DELETE CASCADE,
    profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
    media_file_id TEXT NOT NULL REFERENCES media_files(id) ON DELETE CASCADE,
    media_revision TEXT NOT NULL,
    item_type TEXT NOT NULL CHECK (item_type IN ('movie', 'episode')),
    item_id TEXT NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('provider', 'timing')),
    provider_file_id BIGINT,
    source_track_key TEXT,
    source_content_sha256 TEXT,
    audio_stream_index BIGINT,
    timing_json TEXT,
    codec TEXT NOT NULL CHECK (codec IN ('srt', 'webvtt', 'ass', 'ssa')),
    language TEXT,
    title TEXT,
    is_forced BOOLEAN NOT NULL DEFAULT FALSE,
    is_hearing_impaired BOOLEAN NOT NULL DEFAULT FALSE,
    content_sha256 TEXT NOT NULL,
    content BYTEA NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (
        (source='provider' AND provider_file_id IS NOT NULL AND source_track_key IS NULL
         AND source_content_sha256 IS NULL AND audio_stream_index IS NULL AND timing_json IS NULL)
        OR (source='timing' AND provider_file_id IS NULL AND source_track_key IS NOT NULL
            AND source_content_sha256 IS NOT NULL AND length(source_content_sha256)=64
            AND audio_stream_index IS NOT NULL AND timing_json IS NOT NULL)
    )
);

CREATE INDEX playback_managed_subtitles_media ON playback_managed_subtitles (media_file_id);
CREATE UNIQUE INDEX playback_managed_subtitles_download ON playback_managed_subtitles
    (home_id, profile_id, media_file_id, media_revision, item_type, item_id, provider_file_id)
    WHERE provider_file_id IS NOT NULL;

ALTER TABLE playback_sessions ADD COLUMN replacement_session_id TEXT
    REFERENCES playback_sessions (id) ON DELETE SET NULL;
CREATE UNIQUE INDEX playback_sessions_one_active_replacement ON playback_sessions (replacement_session_id)
    WHERE replacement_session_id IS NOT NULL AND state = 'active';
