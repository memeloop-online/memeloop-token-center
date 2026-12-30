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
), eligible AS MATERIALIZED (
    SELECT i.cluster_id, __eligible_request__
    FROM (
        SELECT i.* FROM hits i
        -- Keep membership hashable even when a generic plan estimates one hit.
        WHERE (i.cluster_id IN (SELECT cluster_id FROM authorized)) IS TRUE
        -- A single PostgreSQL scope visits all three request indexes in key
        -- order. This is not chronology: last activity still comes from MAX.
        __request_order__
    ) i
)
SELECT __threads__ AS explicit_session_id, $2 AS key_id,
       (SELECT COUNT(*) FROM authorized) AS clusters,
       __usage_totals__
FROM eligible e LEFT JOIN request_stats_facts f
  ON f.request_id = CASE WHEN e.usage_state = 'eligible' THEN e.request_id END
 AND f.tenant_id = $1 AND f.key_id = $2 AND f.session_id = e.cluster_id
HAVING COUNT(*) > 0
