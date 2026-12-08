CREATE TABLE curation_watchlist (
    id TEXT PRIMARY KEY,
    home_id TEXT NOT NULL REFERENCES homes(id) ON DELETE CASCADE,
    profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
    identity_key TEXT NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('local','external')),
    item_type TEXT NOT NULL CHECK (item_type IN ('movie','series','anime')),
    item_id TEXT,
    title TEXT,
    year BIGINT,
    external_ids_json TEXT,
    created_at TEXT NOT NULL,
    CHECK (
        (source = 'local' AND item_type IN ('movie','series') AND item_id IS NOT NULL
         AND title IS NULL AND year IS NULL AND external_ids_json IS NULL)
        OR (source = 'external' AND item_id IS NULL AND title IS NOT NULL
            AND external_ids_json IS NOT NULL)
    ),
    UNIQUE (home_id, profile_id, identity_key),
    UNIQUE (home_id, profile_id, id)
);
CREATE INDEX curation_watchlist_profile ON curation_watchlist(home_id, profile_id, created_at, id);

CREATE TABLE curation_watchlist_aliases (
    home_id TEXT NOT NULL,
    profile_id TEXT NOT NULL,
    alias_key TEXT NOT NULL,
    entry_id TEXT NOT NULL,
    PRIMARY KEY (home_id, profile_id, alias_key),
    FOREIGN KEY (home_id, profile_id, entry_id)
        REFERENCES curation_watchlist(home_id, profile_id, id) ON DELETE CASCADE
);
CREATE INDEX curation_watchlist_aliases_entry ON curation_watchlist_aliases(home_id, profile_id, entry_id);

CREATE TABLE curation_recommendation_layouts (
    home_id TEXT NOT NULL REFERENCES homes(id) ON DELETE CASCADE,
    surface TEXT NOT NULL CHECK (surface IN ('home','library')),
    library_id TEXT NOT NULL DEFAULT '',
    revision BIGINT NOT NULL CHECK (revision >= 1),
    rows_json TEXT NOT NULL,
    CHECK ((surface = 'home' AND library_id = '') OR (surface = 'library' AND library_id <> '')),
    PRIMARY KEY (home_id, surface, library_id)
);
