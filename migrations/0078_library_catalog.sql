-- A catalog section describes what to browse. Folder observations never own a media file.
CREATE TABLE library_catalog (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    name_key TEXT NOT NULL,
    media_type TEXT NOT NULL CHECK (media_type IN ('movie','series','anime')),
    is_default BIGINT NOT NULL DEFAULT 0 CHECK (is_default IN (0,1)),
    UNIQUE (media_type, name_key)
);
INSERT INTO library_catalog (id,name,name_key,media_type,is_default) VALUES
    ('movies','Movies','movies','movie',1),
    ('series','Series','series','series',1),
    ('anime','Anime','anime','anime',1);

CREATE TABLE library_roots (
    id TEXT PRIMARY KEY,
    library_id TEXT NOT NULL REFERENCES library_catalog(id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    physical_id TEXT,
    scan_token TEXT,
    scan_status TEXT NOT NULL DEFAULT 'never',
    last_scan_at TEXT,
    scan_issue TEXT,
    UNIQUE (library_id, path)
);
CREATE TABLE library_root_files (
    root_id TEXT NOT NULL REFERENCES library_roots(id) ON DELETE CASCADE,
    relative_path TEXT NOT NULL,
    media_file_id TEXT NOT NULL REFERENCES media_files(id) ON DELETE CASCADE,
    physical_id TEXT,
    observed_size BIGINT,
    observed_mtime_ns BIGINT,
    seen_scan_id TEXT NOT NULL,
    PRIMARY KEY (root_id, relative_path)
);
CREATE INDEX library_root_files_media ON library_root_files(media_file_id, root_id);
CREATE INDEX library_root_files_physical ON library_root_files(physical_id)
    WHERE physical_id IS NOT NULL;
CREATE INDEX library_root_files_scan ON library_root_files(root_id, seen_scan_id);
CREATE INDEX library_movies_year ON movies(year, id);
CREATE INDEX library_series_year ON series(year, library_type, id);

-- The owner can detach a compatibility root. Record initialization independently of its rows.
CREATE TABLE library_root_bootstrap (
    singleton BIGINT PRIMARY KEY CHECK (singleton = 1)
);
