-- B only: one nonempty key and one exact thread. Never infer membership
-- from a representative thread or from other members of a matched cluster.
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
    SELECT i.cluster_id,
           CASE WHEN (SELECT p.state FROM pending_proxy_settlements p
                      WHERE p.request_id = i.request_id AND p.tenant_id = $1 AND p.key_id = $2) = 'pending'
                  OR (SELECT t.projected_at IS NULL AND t.statistics_outcome IS NULL
                      FROM terminal_projection_outbox t
                      WHERE t.request_id = i.request_id AND t.tenant_id = $1 AND t.key_id = $2)
                THEN NULL ELSE i.request_id END AS request_id
    FROM hits i
    WHERE i.cluster_id IN (SELECT cluster_id FROM authorized)
)
SELECT __threads__ AS explicit_session_id, $2 AS key_id,
       (SELECT COUNT(*) FROM authorized) AS clusters,
       COUNT(*) AS observed_requests, MAX(f.created_at) AS last_activity_at,
       COUNT(f.request_id) AS requests,
       CAST(COALESCE(SUM(f.input_tokens), 0) AS BIGINT) AS input_tokens,
       CAST(COALESCE(SUM(f.output_tokens), 0) AS BIGINT) AS output_tokens,
       CAST(COALESCE(SUM(f.cached_input_tokens), 0) AS BIGINT) AS cached_input_tokens,
       CAST(COALESCE(SUM(f.cache_write_tokens), 0) AS BIGINT) AS cache_write_tokens
FROM eligible e LEFT JOIN request_stats_facts f
  ON f.request_id = e.request_id AND f.tenant_id = $1 AND f.key_id = $2 AND f.session_id = e.cluster_id
HAVING COUNT(*) > 0
