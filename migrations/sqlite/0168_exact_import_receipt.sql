-- Import receipts reserve identity without creating a native request or charge.
-- Pending receipts are deliberately absent from all ordinary reader indexes.
CREATE TABLE exact_import_receipts (
    request_id TEXT PRIMARY KEY,
    intent_id TEXT NOT NULL UNIQUE,
    authority_json TEXT NOT NULL,
    authority_sha256 TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'active')),
    created_at BIGINT NOT NULL,
    activated_at BIGINT,
    CHECK ((state = 'pending' AND activated_at IS NULL)
        OR (state = 'active' AND activated_at IS NOT NULL))
);

-- Permanent identity tombstones: no UPDATE/DELETE is granted to service roles.
-- One ordinary row per new request ID; legacy rows are not backfilled.
CREATE TABLE request_identity_claims (
    request_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('ordinary', 'exact_import'))
);
CREATE TRIGGER request_locator_exact_import_guard BEFORE INSERT ON request_record_locators
BEGIN
    INSERT INTO request_identity_claims(request_id,kind) VALUES(NEW.id,'ordinary') ON CONFLICT DO NOTHING;
    SELECT CASE WHEN (SELECT kind FROM request_identity_claims WHERE request_id=NEW.id) <> 'ordinary' THEN RAISE(ABORT, 'request identity is reserved for archive import') END;
END;
CREATE TRIGGER unlinked_exact_import_insert_guard BEFORE INSERT ON session_archive_unlinked_requests
BEGIN
    INSERT INTO request_identity_claims(request_id,kind) VALUES(NEW.archive_request_id,'ordinary') ON CONFLICT DO NOTHING;
    SELECT CASE WHEN (SELECT kind FROM request_identity_claims WHERE request_id=NEW.archive_request_id) <> 'ordinary' THEN RAISE(ABORT, 'request identity is reserved for archive import') END;
END;
CREATE TRIGGER unlinked_exact_import_update_guard BEFORE UPDATE OF archive_request_id ON session_archive_unlinked_requests
BEGIN
    INSERT INTO request_identity_claims(request_id,kind) VALUES(NEW.archive_request_id,'ordinary') ON CONFLICT DO NOTHING;
    SELECT CASE WHEN (SELECT kind FROM request_identity_claims WHERE request_id=NEW.archive_request_id) <> 'ordinary' THEN RAISE(ABORT, 'request identity is reserved for archive import') END;
END;
