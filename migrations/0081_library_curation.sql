CREATE TABLE curation_collections (
    id TEXT PRIMARY KEY,
    home_id TEXT NOT NULL REFERENCES homes(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT,
    mode TEXT NOT NULL CHECK (mode IN ('manual','smart')),
    published BOOLEAN NOT NULL DEFAULT FALSE,
    rule_json TEXT,
    revision BIGINT NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX curation_collections_home ON curation_collections(home_id, name, id);

CREATE TABLE curation_collection_members (
    collection_id TEXT NOT NULL REFERENCES curation_collections(id) ON DELETE CASCADE,
    item_type TEXT NOT NULL CHECK (item_type IN ('movie','series')),
    item_id TEXT NOT NULL,
    PRIMARY KEY (collection_id, item_type, item_id)
);

CREATE TABLE curation_playlists (
    id TEXT PRIMARY KEY,
    home_id TEXT NOT NULL REFERENCES homes(id) ON DELETE CASCADE,
    profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX curation_playlists_profile ON curation_playlists(home_id, profile_id, name, id);

CREATE TABLE curation_playlist_entries (
    id TEXT NOT NULL,
    playlist_id TEXT NOT NULL REFERENCES curation_playlists(id) ON DELETE CASCADE,
    item_type TEXT NOT NULL CHECK (item_type IN ('movie','episode')),
    item_id TEXT NOT NULL,
    position BIGINT NOT NULL,
    PRIMARY KEY (playlist_id, id)
);
CREATE INDEX curation_playlist_entries_order ON curation_playlist_entries(playlist_id, position, id);

CREATE TABLE curation_ratings (
    home_id TEXT NOT NULL REFERENCES homes(id) ON DELETE CASCADE,
    profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
    item_type TEXT NOT NULL CHECK (item_type IN ('movie','series','episode')),
    item_id TEXT NOT NULL,
    value BIGINT NOT NULL CHECK (value BETWEEN 1 AND 5),
    updated_at TEXT NOT NULL,
    PRIMARY KEY (home_id, profile_id, item_type, item_id)
);
CREATE INDEX curation_ratings_recent ON curation_ratings(home_id, profile_id, updated_at, item_type, item_id);

CREATE TABLE curation_retries (
    home_id TEXT NOT NULL REFERENCES homes(id) ON DELETE CASCADE,
    profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
    operation TEXT NOT NULL,
    request_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    response TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (home_id, profile_id, operation, request_id)
);
CREATE INDEX curation_retries_expiry ON curation_retries(home_id, profile_id, created_at);
