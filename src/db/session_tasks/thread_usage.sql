-- The gateway stores the raw explicit ID and its reserved source together.
-- Read each matching observation once. A cluster rollup cannot prove the
-- origin of each member, even if every member carries the same UUID.
WITH confirmed AS MATERIALIZED (
    SELECT o.explicit_session_id, o.key_id, o.cluster_id, o.request_id
    FROM conversation_observations o
    JOIN conversation_clusters c ON c.id = o.cluster_id AND c.tenant_id = $1
    JOIN conversation_key_clusters p ON p.key_id = o.key_id AND p.cluster_id = o.cluster_id
    WHERE o.explicit_session_id IN (__threads__) AND ($2 = '' OR o.key_id = $2)
      AND o.metadata_source = 'declared' AND __identity_source__ IN ($3,$4,$5,$6)
      AND NOT EXISTS (SELECT 1 FROM key_records k WHERE k.id = o.key_id AND k.tenant_id <> $1)
), eligible AS MATERIALIZED (
    -- Probe only these request PKs. A receipt can precede replacement of
    -- the old zero fact. An applied fact awaiting notification is valid.
    SELECT i.explicit_session_id, i.key_id, i.cluster_id,
           CASE WHEN (SELECT p.state FROM pending_proxy_settlements p
                      WHERE p.request_id = i.request_id AND p.tenant_id = $1 AND p.key_id = i.key_id) = 'pending'
                  OR (SELECT t.projected_at IS NULL AND t.statistics_outcome IS NULL
                      FROM terminal_projection_outbox t
                      WHERE t.request_id = i.request_id AND t.tenant_id = $1 AND t.key_id = i.key_id)
                THEN NULL ELSE i.request_id END AS request_id
    FROM confirmed i
)
SELECT e.explicit_session_id, e.key_id, COUNT(DISTINCT e.cluster_id) AS clusters,
       COUNT(*) AS observed_requests, MAX(f.created_at) AS last_activity_at,
       COUNT(f.request_id) AS requests,
       CAST(COALESCE(SUM(f.input_tokens), 0) AS BIGINT) AS input_tokens,
       CAST(COALESCE(SUM(f.output_tokens), 0) AS BIGINT) AS output_tokens,
       CAST(COALESCE(SUM(f.cached_input_tokens), 0) AS BIGINT) AS cached_input_tokens,
       CAST(COALESCE(SUM(f.cache_write_tokens), 0) AS BIGINT) AS cache_write_tokens
FROM eligible e LEFT JOIN request_stats_facts f
  ON f.request_id = e.request_id AND f.tenant_id = $1 AND f.key_id = e.key_id AND f.session_id = e.cluster_id
GROUP BY e.explicit_session_id, e.key_id
ORDER BY e.explicit_session_id, e.key_id
