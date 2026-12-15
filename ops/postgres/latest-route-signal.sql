-- The candidate resolver orders by recency before checking the key owner
-- and credential generation. Keep those two fields as payload so PostgreSQL
-- can stop at the first valid signal instead of sorting six hours of rows.
CREATE INDEX CONCURRENTLY IF NOT EXISTS session_routing_latest_route_signal_idx
    ON session_routing_terminals (
        tenant_id, key_id, model, protocol, key_endpoint, model_route_id,
        upstream_account_id, upstream_credential_generation,
        upstream_transport_revision, upstream_model, observed_at DESC, request_id DESC
    ) INCLUDE (key_pair_signal, principal_id, key_credential_generation)
    WHERE key_pair_signal IS NOT NULL;
