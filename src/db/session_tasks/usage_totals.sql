COUNT(*) AS observed_requests, MAX(f.created_at) AS last_activity_at,
COUNT(f.request_id) AS requests,
CAST(COALESCE(SUM(f.input_tokens), 0) AS BIGINT) AS input_tokens,
CAST(COALESCE(SUM(f.output_tokens), 0) AS BIGINT) AS output_tokens,
CAST(COALESCE(SUM(f.cached_input_tokens), 0) AS BIGINT) AS cached_input_tokens,
CAST(COALESCE(SUM(f.cache_write_tokens), 0) AS BIGINT) AS cache_write_tokens
