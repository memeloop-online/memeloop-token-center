-- The leading columns of conversation_observations_explicit_session_idx
-- cover membership. Do not fetch every observation's title, labels or body.
WITH hits AS MATERIALIZED (
    SELECT explicit_session_id, key_id, cluster_id, COUNT(*) AS members
    FROM conversation_observations
    WHERE explicit_session_id IN (__threads__) AND ($2 = '' OR key_id = $2)
    GROUP BY explicit_session_id, key_id, cluster_id
), scoped AS MATERIALIZED (
    SELECT h.*, p.request_count
    FROM hits h
    JOIN conversation_key_clusters p ON p.key_id = h.key_id AND p.cluster_id = h.cluster_id
    JOIN conversation_clusters c ON c.id = h.cluster_id AND c.tenant_id = $1
    WHERE NOT EXISTS (SELECT 1 FROM key_records k WHERE k.id = h.key_id AND k.tenant_id <> $1)
), rolled AS MATERIALIZED (
    -- A cluster's stored explicit ID can describe just its first member.
    -- Use totals only for a complete, single-thread cluster. Rollup input
    -- excludes cache reads and writes; request facts already include both.
    SELECT s.explicit_session_id, s.key_id, s.cluster_id, MAX(s.members) AS observed_requests,
           MAX(t.last_activity_at) AS last_activity_at,
           SUM(t.requests) AS requests,
           SUM(t.input_tokens + t.cached_input_tokens + t.cache_write_tokens) AS input_tokens,
           SUM(t.output_tokens) AS output_tokens,
           SUM(t.cached_input_tokens) AS cached_input_tokens,
           SUM(t.cache_write_tokens) AS cache_write_tokens
    FROM scoped s
    JOIN session_usage_totals t
      ON t.tenant_id = $1 AND t.key_id = s.key_id AND t.session_id = s.cluster_id
    WHERE s.members = s.request_count
    GROUP BY s.explicit_session_id, s.key_id, s.cluster_id
    HAVING SUM(t.requests) = MAX(s.members)
), remaining AS MATERIALIZED (
    SELECT s.* FROM scoped s
    WHERE NOT EXISTS (
        SELECT 1 FROM rolled r WHERE r.key_id = s.key_id AND r.cluster_id = s.cluster_id
          AND r.explicit_session_id = s.explicit_session_id
    )
), usage_by_cluster AS (
    SELECT * FROM rolled
    UNION ALL
    SELECT s.explicit_session_id, s.key_id, s.cluster_id, MAX(s.members), MAX(f.created_at),
           COUNT(f.request_id), SUM(f.input_tokens), SUM(f.output_tokens),
           SUM(f.cached_input_tokens), SUM(f.cache_write_tokens)
    FROM remaining s
    LEFT JOIN request_stats_facts f
      ON f.tenant_id = $1 AND f.key_id = s.key_id AND f.session_id = s.cluster_id
     AND EXISTS (
         SELECT 1 FROM conversation_observations o
         WHERE o.request_id = f.request_id AND o.key_id = s.key_id
           AND o.cluster_id = s.cluster_id AND o.explicit_session_id = s.explicit_session_id
     )
    GROUP BY s.explicit_session_id, s.key_id, s.cluster_id
)
SELECT explicit_session_id, key_id, COUNT(*) AS clusters,
       CAST(SUM(observed_requests) AS BIGINT) AS observed_requests,
       MAX(last_activity_at) AS last_activity_at,
       CAST(SUM(requests) AS BIGINT) AS requests,
       CAST(COALESCE(SUM(input_tokens), 0) AS BIGINT) AS input_tokens,
       CAST(COALESCE(SUM(output_tokens), 0) AS BIGINT) AS output_tokens,
       CAST(COALESCE(SUM(cached_input_tokens), 0) AS BIGINT) AS cached_input_tokens,
       CAST(COALESCE(SUM(cache_write_tokens), 0) AS BIGINT) AS cache_write_tokens
FROM usage_by_cluster
GROUP BY explicit_session_id, key_id
ORDER BY explicit_session_id, key_id
