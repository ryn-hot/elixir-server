CREATE TABLE remote_access_enrollment (
    singleton BIGINT PRIMARY KEY CHECK (singleton = 1),
    home_id TEXT NOT NULL REFERENCES homes(id) ON DELETE CASCADE,
    service_origin TEXT NOT NULL
);

CREATE TABLE remote_access_devices (
    grant_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    home_id TEXT NOT NULL REFERENCES homes(id) ON DELETE CASCADE,
    label TEXT NOT NULL,
    exchange_key TEXT NOT NULL,
    expires_at BIGINT NOT NULL,
    revoked_at BIGINT,
    revocation_sent_at BIGINT
);
CREATE INDEX remote_access_devices_home ON remote_access_devices(home_id, user_id, expires_at);

CREATE TABLE remote_access_requests (
    grant_id TEXT NOT NULL REFERENCES remote_access_devices(grant_id) ON DELETE CASCADE,
    request_id TEXT NOT NULL,
    expires_at BIGINT NOT NULL,
    PRIMARY KEY (grant_id, request_id)
);
CREATE INDEX remote_access_requests_expires ON remote_access_requests(expires_at);

CREATE TABLE remote_access_path_checks (
    grant_id TEXT NOT NULL REFERENCES remote_access_devices(grant_id) ON DELETE CASCADE,
    challenge TEXT NOT NULL,
    expires_at BIGINT NOT NULL,
    PRIMARY KEY (grant_id, challenge)
);
CREATE INDEX remote_access_path_checks_expires ON remote_access_path_checks(expires_at);

ALTER TABLE playback_sessions ADD COLUMN relay_grant_id TEXT;
