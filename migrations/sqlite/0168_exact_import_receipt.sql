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

CREATE TRIGGER request_locator_exact_import_guard
BEFORE INSERT ON request_record_locators
WHEN EXISTS (SELECT 1 FROM exact_import_receipts WHERE request_id = NEW.id)
BEGIN
    SELECT RAISE(ABORT, 'request identity is reserved for archive import');
END;

CREATE TRIGGER unlinked_exact_import_insert_guard
BEFORE INSERT ON session_archive_unlinked_requests
WHEN EXISTS (SELECT 1 FROM exact_import_receipts WHERE request_id = NEW.archive_request_id)
BEGIN
    SELECT RAISE(ABORT, 'request identity is reserved for archive import');
END;
CREATE TRIGGER unlinked_exact_import_update_guard
BEFORE UPDATE OF archive_request_id ON session_archive_unlinked_requests
WHEN EXISTS (SELECT 1 FROM exact_import_receipts WHERE request_id = NEW.archive_request_id)
BEGIN
    SELECT RAISE(ABORT, 'request identity is reserved for archive import');
END;
