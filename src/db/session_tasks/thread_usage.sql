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
    SELECT i.explicit_session_id, i.key_id, i.cluster_id, __eligible_request__
    FROM confirmed i
)
SELECT e.explicit_session_id, e.key_id, COUNT(DISTINCT e.cluster_id) AS clusters,
       __usage_totals__
FROM eligible e LEFT JOIN request_stats_facts f
  ON f.request_id = CASE WHEN e.usage_state = 'eligible' THEN e.request_id END
 AND f.tenant_id = $1 AND f.key_id = e.key_id AND f.session_id = e.cluster_id
GROUP BY e.explicit_session_id, e.key_id
ORDER BY e.explicit_session_id, e.key_id
