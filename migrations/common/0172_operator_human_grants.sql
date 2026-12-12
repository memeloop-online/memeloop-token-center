CREATE TABLE operator_human_grants (
    grant_id TEXT PRIMARY KEY NOT NULL,
    issuer TEXT NOT NULL,
    selector_kind TEXT NOT NULL CHECK (selector_kind IN ('subject', 'group', 'role')),
    selector_id TEXT NOT NULL,
    principal_id TEXT NOT NULL REFERENCES service_principals(id),
    scopes_json TEXT NOT NULL,
    tenant_external_id TEXT REFERENCES tenants(external_id),
    UNIQUE (issuer, selector_kind, selector_id)
);
