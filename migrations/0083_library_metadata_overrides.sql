CREATE TABLE library_metadata_overrides (
    home_id TEXT NOT NULL REFERENCES homes(id) ON DELETE CASCADE,
    item_type TEXT NOT NULL CHECK (item_type IN ('movie','series','episode')),
    item_id TEXT NOT NULL,
    movie_id TEXT REFERENCES movies(id) ON DELETE CASCADE,
    series_id TEXT REFERENCES series(id) ON DELETE CASCADE,
    episode_id TEXT REFERENCES episodes(id) ON DELETE CASCADE,
    fields_json TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    artwork_id TEXT UNIQUE,
    artwork_bytes BYTEA,
    PRIMARY KEY (home_id, item_type, item_id),
    CHECK ((artwork_id IS NULL) = (artwork_bytes IS NULL)),
    CHECK (
        (item_type='movie' AND movie_id IS NOT NULL AND movie_id=item_id AND series_id IS NULL AND episode_id IS NULL)
        OR (item_type='series' AND series_id IS NOT NULL AND series_id=item_id AND movie_id IS NULL AND episode_id IS NULL)
        OR (item_type='episode' AND episode_id IS NOT NULL AND episode_id=item_id AND movie_id IS NULL AND series_id IS NULL)
    )
);
CREATE INDEX library_metadata_overrides_movie ON library_metadata_overrides(movie_id) WHERE movie_id IS NOT NULL;
CREATE INDEX library_metadata_overrides_series ON library_metadata_overrides(series_id) WHERE series_id IS NOT NULL;
CREATE INDEX library_metadata_overrides_episode ON library_metadata_overrides(episode_id) WHERE episode_id IS NOT NULL;
