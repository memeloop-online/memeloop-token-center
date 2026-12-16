-- Run in autocommit mode before rebuilding historical session bodies.
-- The worker counts pending leases for one owner on each refill. Most
-- pending rows belong to other owners, even when the queue is nearly full.
CREATE INDEX CONCURRENTLY IF NOT EXISTS conversation_projection_outbox_pending_owner_idx
    ON conversation_projection_outbox (lease_owner)
    WHERE projected_at IS NULL;

-- A cancelled concurrent build can leave an invalid index with the same name.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_index
        WHERE indexrelid = 'conversation_projection_outbox_pending_owner_idx'::regclass
          AND indrelid = 'conversation_projection_outbox'::regclass
          AND indisvalid AND indisready
    ) THEN
        RAISE EXCEPTION 'Rebuild the pending owner index with REINDEX INDEX CONCURRENTLY conversation_projection_outbox_pending_owner_idx';
    END IF;
END $$;
