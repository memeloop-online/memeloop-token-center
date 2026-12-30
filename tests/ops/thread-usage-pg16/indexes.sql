-- B: use the exact declared-source predicate in both the partial index and
-- SELECT. Do not INCLUDE labels_json or silently admit malformed metadata.
CREATE INDEX thread_confirmed_observation_idx
    ON conversation_observations (explicit_session_id, key_id, cluster_id)
    INCLUDE (request_id)
    WHERE metadata_source = 'declared' AND __identity_source__ IN (__trusted__);

-- C: the two scoped predicates from 82d074dc3b. Neither the global
-- recovery queue nor its success-only subset establishes eligibility.
CREATE INDEX thread_pending_settlement_idx
    ON pending_proxy_settlements (tenant_id, key_id, request_id)
    WHERE state = 'pending';
CREATE INDEX thread_pending_fact_idx
    ON terminal_projection_outbox (tenant_id, key_id, request_id)
    WHERE projected_at IS NULL AND statistics_outcome IS NULL;
