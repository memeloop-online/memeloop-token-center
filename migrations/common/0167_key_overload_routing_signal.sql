-- Reuse the request-id terminal observation, with an independent key scope.
-- scope=0 records a genuinely absent session; the empty value is never read
-- as a user session because every session reader requires scope=1.
ALTER TABLE session_routing_terminals ADD COLUMN has_explicit_session BIGINT NOT NULL DEFAULT 1;
ALTER TABLE session_routing_terminals ADD COLUMN key_pair_signal TEXT;
ALTER TABLE session_routing_terminals ADD COLUMN key_credential_generation BIGINT;
ALTER TABLE session_routing_terminals ADD COLUMN upstream_credential_generation BIGINT;
ALTER TABLE session_routing_terminals ADD COLUMN upstream_transport_revision BIGINT;
ALTER TABLE session_routing_terminals ADD COLUMN upstream_model TEXT;
ALTER TABLE session_routing_terminals ADD COLUMN key_endpoint TEXT;
CREATE INDEX session_routing_terminals_key_pair_idx ON session_routing_terminals (
    tenant_id, principal_id, key_id, key_credential_generation, model, protocol, key_endpoint,
    model_route_id, upstream_account_id, upstream_credential_generation,
    upstream_transport_revision, upstream_model, observed_at DESC, request_id DESC
) WHERE key_pair_signal IS NOT NULL;
