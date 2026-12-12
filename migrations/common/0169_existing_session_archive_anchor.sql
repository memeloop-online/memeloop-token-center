-- An in-place upgrade binds a verified archive to an existing observation.
-- It never inserts or copies the observation, a request locator or a charge.
CREATE TABLE existing_session_archive_anchors (
    request_id TEXT PRIMARY KEY,
    intent_id TEXT NOT NULL UNIQUE,
    observation_id TEXT NOT NULL REFERENCES conversation_observations(id),
    cluster_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    key_id TEXT NOT NULL,
    observation_created_at BIGINT NOT NULL,
    leaf_node_hash TEXT NOT NULL,
    publication_json TEXT NOT NULL
);
