-- A receipt can precede replacement of the old zero fact. An applied fact
-- awaiting notification is valid. Keep both probes keyed by this request.
CASE WHEN (SELECT p.state FROM pending_proxy_settlements p
           WHERE p.request_id = i.request_id AND p.tenant_id = $1 AND p.key_id = __member_key__) = 'pending'
       OR (SELECT t.projected_at IS NULL AND t.statistics_outcome IS NULL
           FROM terminal_projection_outbox t
           WHERE t.request_id = i.request_id AND t.tenant_id = $1 AND t.key_id = __member_key__)
     THEN NULL ELSE i.request_id END AS request_id
