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

-- The native locator and imported identity share one serialization domain.
CREATE FUNCTION guard_native_exact_import_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(NEW.id, 473193862749));
    IF EXISTS (SELECT 1 FROM exact_import_receipts WHERE request_id = NEW.id) THEN
        RAISE EXCEPTION 'request identity is reserved for archive import' USING ERRCODE = '23505';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER request_locator_exact_import_guard
BEFORE INSERT ON request_record_locators
FOR EACH ROW EXECUTE FUNCTION guard_native_exact_import_identity();
