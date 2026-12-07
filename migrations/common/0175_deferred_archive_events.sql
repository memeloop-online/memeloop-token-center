-- Archive obligations stay on the locator after their source partitions retire.
ALTER TABLE request_record_locators ADD COLUMN archive_event_envelope_json TEXT;
CREATE INDEX request_record_locators_archive_event_pending_idx
    ON request_record_locators (created_at, id)
    WHERE archive_event_envelope_json IS NOT NULL;
