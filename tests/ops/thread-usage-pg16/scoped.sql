-- One bound key and one exact thread. Authorize each candidate cluster
-- once, then count only its individual source-confirmed observations.
WITH hits AS MATERIALIZED (
    SELECT o.cluster_id, o.request_id
    FROM conversation_observations o
    WHERE o.explicit_session_id = __threads__ AND o.key_id = $2 AND $2 <> ''
      AND o.metadata_source = 'declared' AND __identity_source__ IN ($3,$4,$5,$6)
      AND NOT EXISTS (SELECT 1 FROM key_records k WHERE k.id = $2 AND k.tenant_id <> $1)
), candidates AS MATERIALIZED (
    SELECT DISTINCT cluster_id FROM hits
), authorized AS MATERIALIZED (
    SELECT d.cluster_id FROM candidates d
    WHERE (SELECT c.tenant_id FROM conversation_clusters c WHERE c.id = d.cluster_id) = $1
      AND (SELECT p.key_id FROM conversation_key_clusters p
           WHERE p.key_id = $2 AND p.cluster_id = d.cluster_id) = $2
)
-- Match only open obligations, not one historical receipt per observation.
-- Both queues have a request_id primary key. Even a member blocked by both
-- remains one observation; an applied fact awaiting notification still counts.
SELECT __threads__ AS explicit_session_id, $2 AS key_id,
       (SELECT COUNT(*) FROM authorized) AS clusters,
       __usage_totals__
FROM hits e
LEFT JOIN pending_proxy_settlements p
  ON p.tenant_id = $1 AND p.key_id = $2 AND p.request_id = e.request_id AND p.state = 'pending'
LEFT JOIN terminal_projection_outbox t
  ON t.tenant_id = $1 AND t.key_id = $2 AND t.request_id = e.request_id
 AND t.projected_at IS NULL AND t.statistics_outcome IS NULL
LEFT JOIN request_stats_facts f
  ON f.request_id = e.request_id AND f.tenant_id = $1 AND f.key_id = $2 AND f.session_id = e.cluster_id
 AND p.request_id IS NULL AND t.request_id IS NULL
WHERE e.cluster_id IN (SELECT cluster_id FROM authorized)
HAVING COUNT(*) > 0
