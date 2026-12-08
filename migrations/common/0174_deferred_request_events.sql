-- Register the consumer schema before activating any deferred producers.
-- NULL identifies a receipt written by the synchronous publisher. An exact retry
-- preserves the receipt's marker and envelope. Only a new deferred receipt starts at 1;
-- the common publisher changes 1 to 0 in the same transaction as event insertion.
ALTER TABLE proxy_operational_terminals
    ADD COLUMN finished_event_pending BIGINT
    CONSTRAINT proxy_operational_terminal_event_state CHECK (finished_event_pending = 0 OR finished_event_pending = 1);

-- Frozen at acceptance, before allocating a cursor. Version 1 contains the
-- locked history mode and ordered prepared events: optional started, required
-- finished. Each event contains EventDraft and its optional history payload and
-- archive identity. Publication supplies only event_id and published event_at.
-- An off capture has no history payload. A transition across the off boundary
-- must coordinate pending obligations before changing event capture triggers.
ALTER TABLE proxy_operational_terminals
    ADD COLUMN finished_event_envelope_json TEXT
    CONSTRAINT proxy_operational_terminal_event_envelope CHECK (
        (COALESCE(finished_event_pending, 0) = 1 AND finished_event_envelope_json IS NOT NULL)
        OR (COALESCE(finished_event_pending, 0) = 0 AND finished_event_envelope_json IS NULL)
    );

CREATE INDEX proxy_operational_terminals_finished_pending_idx
    ON proxy_operational_terminals (request_created_at, request_id)
    WHERE finished_event_pending = 1;

-- Ordinary synchronous settlement is already authoritative. The lookup row
-- survives retirement of the partition holding the original request.
ALTER TABLE request_record_locators ADD COLUMN finished_event_envelope_json TEXT;
CREATE INDEX request_record_locators_finished_pending_idx
    ON request_record_locators (created_at, id)
    WHERE finished_event_envelope_json IS NOT NULL;

-- A generation job owns its ordered started/finished capture until publication.
ALTER TABLE generation_jobs ADD COLUMN request_event_envelope_json TEXT;
CREATE INDEX generation_jobs_request_event_pending_idx
    ON generation_jobs (created_at, id)
    WHERE request_event_envelope_json IS NOT NULL;
