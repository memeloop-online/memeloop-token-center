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

CREATE FUNCTION guard_native_exact_import_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'exact import identity requires read committed' USING ERRCODE = '25000';
    END IF;
    INSERT INTO request_identity_claims(request_id,kind) VALUES(NEW.id,'ordinary') ON CONFLICT DO NOTHING;
    IF (SELECT kind FROM request_identity_claims WHERE request_id=NEW.id) IS DISTINCT FROM 'ordinary' THEN
        RAISE EXCEPTION 'request identity is reserved for archive import' USING ERRCODE = '23505';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION guard_unlinked_exact_import_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'exact import identity requires read committed' USING ERRCODE = '25000';
    END IF;
    INSERT INTO request_identity_claims(request_id,kind) VALUES(NEW.archive_request_id,'ordinary') ON CONFLICT DO NOTHING;
    IF (SELECT kind FROM request_identity_claims WHERE request_id=NEW.archive_request_id) IS DISTINCT FROM 'ordinary' THEN
        RAISE EXCEPTION 'request identity is reserved for archive import' USING ERRCODE = '23505';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER request_locator_exact_import_guard BEFORE INSERT ON request_record_locators
FOR EACH ROW EXECUTE FUNCTION guard_native_exact_import_identity();
CREATE TRIGGER unlinked_exact_import_insert_guard BEFORE INSERT ON session_archive_unlinked_requests
FOR EACH ROW EXECUTE FUNCTION guard_unlinked_exact_import_identity();
CREATE TRIGGER unlinked_exact_import_update_guard BEFORE UPDATE OF archive_request_id ON session_archive_unlinked_requests
FOR EACH ROW EXECUTE FUNCTION guard_unlinked_exact_import_identity();
