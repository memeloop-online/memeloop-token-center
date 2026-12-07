CREATE TRIGGER request_locator_finished_event_delete_guard
    BEFORE DELETE ON request_record_locators
    WHEN OLD.finished_event_envelope_json IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'request locator still owns an unpublished finished event');
END;
