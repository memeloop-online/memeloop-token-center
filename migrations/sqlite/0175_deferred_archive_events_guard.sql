CREATE TRIGGER request_locator_archive_event_delete_guard
    BEFORE DELETE ON request_record_locators
    WHEN OLD.archive_event_envelope_json IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'request locator still owns an unpublished archive event');
END;
