CREATE FUNCTION guard_request_locator_archive_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.archive_event_envelope_json IS NOT NULL THEN
        RAISE EXCEPTION 'request locator still owns an unpublished archive event';
    END IF;
    RETURN OLD;
END;
$$;
CREATE TRIGGER request_locator_archive_event_delete_guard
    BEFORE DELETE ON request_record_locators
    FOR EACH ROW EXECUTE FUNCTION guard_request_locator_archive_event();
