-- Pending settlements never contribute a fact, even a projected zero.
-- Only the exact unknown reason needs the operational terminal point lookup.
i.request_id,
COALESCE(
    (SELECT CASE WHEN p.unknown_reason = 'authoritative_usage_unavailable'
                  AND (SELECT op.status_code FROM proxy_operational_terminals op
                       WHERE op.request_id = p.request_id AND op.tenant_id = p.tenant_id
                         AND op.key_id = p.key_id AND op.account_id = p.account_id
                         AND op.reservation_id = p.reservation_id AND op.owner_token = p.owner_token
                         AND op.fence = p.fence AND op.contract_digest = p.contract_digest) >= 400
                 THEN 'failed_unknown' ELSE 'pending' END
     FROM pending_proxy_settlements p
     WHERE p.request_id = i.request_id AND p.tenant_id = $1 AND p.key_id = __member_key__
       AND p.state = 'pending'),
    -- A receipt can precede replacement of the old zero fact. An applied
    -- fact awaiting notification is valid.
    CASE WHEN EXISTS (SELECT 1
               FROM terminal_projection_outbox t
               WHERE t.request_id = i.request_id AND t.tenant_id = $1 AND t.key_id = __member_key__
                 AND t.projected_at IS NULL AND t.statistics_outcome IS NULL)
         THEN 'pending' ELSE 'eligible' END
) AS usage_state
