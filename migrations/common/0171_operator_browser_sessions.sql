CREATE TABLE operator_browser_sessions (
    token_hash TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    expires_at BIGINT NOT NULL
);
CREATE INDEX operator_browser_sessions_expiry ON operator_browser_sessions(expires_at);
