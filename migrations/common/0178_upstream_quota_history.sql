CREATE TABLE IF NOT EXISTS upstream_quota_history (
    tenant_id TEXT NOT NULL,
    upstream_account_id TEXT NOT NULL,
    reset_at BIGINT NOT NULL,
    window_id TEXT NOT NULL,
    window_start BIGINT NOT NULL,
    observed_at BIGINT NOT NULL,
    observation_json TEXT NOT NULL,
    PRIMARY KEY (tenant_id, upstream_account_id, reset_at, window_id),
    CHECK (window_start <= observed_at AND observed_at < reset_at)
);
