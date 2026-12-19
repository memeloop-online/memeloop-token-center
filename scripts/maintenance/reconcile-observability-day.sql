-- Rebuild every compact observability rollup for one completed UTC day.
-- The caller supplies :day and runs this file with ON_ERROR_STOP enabled.
BEGIN;
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout = '5s';

CREATE TEMP TABLE mtc_reconcile_day_bounds ON COMMIT DROP AS
SELECT (extract(epoch FROM (:'day'::date::timestamp AT TIME ZONE 'UTC')) * 1000)::bigint AS start_ms,
       (extract(epoch FROM ((:'day'::date + 1)::timestamp AT TIME ZONE 'UTC')) * 1000)::bigint AS end_ms,
       (:'day'::date - DATE '1970-01-01')::bigint AS day_bucket;

CREATE TEMP TABLE mtc_reconcile_completed_day_guard (
  invalid boolean NOT NULL CHECK (invalid = false)
) ON COMMIT DROP;
INSERT INTO mtc_reconcile_completed_day_guard (invalid)
SELECT true
  FROM mtc_reconcile_day_bounds
 WHERE end_ms > (extract(epoch FROM (CURRENT_DATE::timestamp AT TIME ZONE 'UTC')) * 1000)::bigint;

-- Repair only after joining the writer cohort (which excludes pruning).
CREATE PROCEDURE pg_temp.mtc_repair_day() LANGUAGE SQL AS $repair$
INSERT INTO mtc_reconcile_completed_day_guard (invalid)
SELECT true FROM mtc_reconcile_day_bounds b
 WHERE EXISTS (SELECT 1 FROM observability_prune_boundaries p
                WHERE p.scope = 'global' AND b.day_bucket < p.before_day);

INSERT INTO request_stats_facts (
  request_id, tenant_id, key_id, created_at, model, protocol, status_class,
  error_code, upstream_account_id, model_route_id, duration_ms,
  input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens,
  generation_units, billing_unit, service_tier, currency, cost_micros, session_id
)
SELECT t.request_id, t.tenant_id, t.key_id, t.created_at, t.model, t.protocol,
       CASE WHEN t.status_code BETWEEN 200 AND 399 AND t.error_code = '' THEN 'success' ELSE 'failure' END,
       t.error_code, t.upstream_account_id, t.model_route_id, t.duration_ms,
       t.input_tokens, t.output_tokens, t.cached_input_tokens, t.cache_write_tokens, t.cache_known_read_tokens, t.cache_known_input_tokens,
       t.generation_units, t.billing_unit, t.service_tier, t.currency,
       COALESCE((SELECT c.corrected_fact_cost_micros FROM request_cost_projection_corrections c
                  WHERE c.request_id = t.request_id ORDER BY c.applied_at DESC, c.correction_version DESC LIMIT 1),
                CASE WHEN (t.status_code < 200 OR t.status_code >= 400 OR t.error_code <> '')
                           AND t.usage_basis <> 'provider_reported' THEN 0 ELSE t.cost_micros END),
       t.session_id
  FROM terminal_projection_outbox t CROSS JOIN mtc_reconcile_day_bounds b
 WHERE t.created_at >= b.start_ms AND t.created_at < b.end_ms
   AND t.projected_at IS NOT NULL AND t.statistics_outcome = 'applied'
   AND NOT EXISTS (SELECT FROM request_stats_facts f WHERE f.request_id = t.request_id)
ON CONFLICT (request_id) DO NOTHING;

INSERT INTO request_stats_facts (
  request_id, tenant_id, key_id, created_at, model, protocol, status_class,
  error_code, upstream_account_id, model_route_id, duration_ms,
  input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens,
  service_tier, currency, cost_micros
)
SELECT r.id, r.tenant_id, r.key_id, r.created_at, r.model, r.protocol,
       CASE WHEN r.status_code BETWEEN 200 AND 399 THEN 'success' ELSE 'failure' END,
       COALESCE(r.error_code, ''), COALESCE(r.upstream_account_id, ''),
       COALESCE(r.model_route_id, ''), COALESCE(r.duration_ms, 0),
       r.input_tokens, r.output_tokens, r.cached_input_tokens, r.cache_write_tokens, r.cache_known_read_tokens, r.cache_known_input_tokens,
       r.service_tier, COALESCE(NULLIF(r.currency, ''), k.currency),
       COALESCE((SELECT c.corrected_fact_cost_micros FROM request_cost_projection_corrections c
                  WHERE c.request_id = r.id ORDER BY c.applied_at DESC, c.correction_version DESC LIMIT 1),
                r.cost_micros)
  FROM request_records r
  JOIN key_records k ON k.id = r.key_id AND k.tenant_id = r.tenant_id
  CROSS JOIN mtc_reconcile_day_bounds b
 WHERE r.created_at >= b.start_ms AND r.created_at < b.end_ms
   AND r.completed_at IS NOT NULL AND r.status_code IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM terminal_projection_outbox t WHERE t.request_id = r.id)
EXCEPT
SELECT f.request_id, f.tenant_id, f.key_id, f.created_at, f.model, f.protocol,
       f.status_class, f.error_code, f.upstream_account_id, f.model_route_id, f.duration_ms,
       f.input_tokens, f.output_tokens, f.cached_input_tokens, f.cache_write_tokens,
       f.cache_known_read_tokens, f.cache_known_input_tokens, f.service_tier, f.currency, f.cost_micros
  FROM request_stats_facts f CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
ON CONFLICT (request_id) DO UPDATE SET
  tenant_id = excluded.tenant_id,
  key_id = excluded.key_id,
  created_at = excluded.created_at,
  model = excluded.model,
  protocol = excluded.protocol,
  status_class = excluded.status_class,
  error_code = excluded.error_code,
  upstream_account_id = excluded.upstream_account_id,
  model_route_id = excluded.model_route_id,
  duration_ms = excluded.duration_ms,
  input_tokens = excluded.input_tokens,
  output_tokens = excluded.output_tokens,
  cached_input_tokens = excluded.cached_input_tokens,
  cache_write_tokens = excluded.cache_write_tokens,
  cache_known_read_tokens = excluded.cache_known_read_tokens,
  cache_known_input_tokens = excluded.cache_known_input_tokens,
  service_tier = excluded.service_tier,
  currency = excluded.currency,
  cost_micros = excluded.cost_micros;

-- A request moved out of the selected day must not leave a stale fact behind.
DELETE FROM request_stats_facts f
 USING mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
   AND NOT EXISTS (SELECT 1 FROM terminal_projection_outbox t
                    WHERE t.request_id = f.request_id AND t.projected_at IS NOT NULL
                      AND t.statistics_outcome = 'applied')
   AND NOT EXISTS (
     SELECT 1
       FROM request_records r
      WHERE r.id = f.request_id
        AND r.created_at = f.created_at
        AND r.completed_at IS NOT NULL
        AND r.status_code IS NOT NULL
   );

$repair$;

-- No persistent rows or writer locks during preparation. Keep tuple versions
-- for replay: an earlier allocated xid can commit after this snapshot.
CREATE TEMP TABLE mtc_requests ON COMMIT DROP AS
SELECT f.*, f.xmin AS version_xid, f.ctid AS version_tid FROM request_stats_facts f CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms;
CREATE TEMP TABLE mtc_generations ON COMMIT DROP AS
SELECT f.*, f.xmin AS version_xid, f.ctid AS version_tid FROM generation_stats_facts f CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms;
CREATE TEMP TABLE mtc_dirty (tenant_id text, key_id text, PRIMARY KEY (tenant_id,key_id)) ON COMMIT DROP;
CREATE TEMP TABLE mtc_request_daily (LIKE request_daily_aggregates INCLUDING DEFAULTS) ON COMMIT DROP;
CREATE TEMP TABLE mtc_generation_daily (LIKE generation_daily_aggregates INCLUDING DEFAULTS) ON COMMIT DROP;
CREATE TEMP TABLE mtc_hourly (LIKE usage_analysis_hourly INCLUDING DEFAULTS) ON COMMIT DROP;
CREATE TEMP TABLE mtc_daily (LIKE usage_analysis_daily INCLUDING DEFAULTS) ON COMMIT DROP;

CREATE PROCEDURE pg_temp.mtc_rollup_day(replay boolean) LANGUAGE SQL AS $rollup$
INSERT INTO mtc_request_daily (
  tenant_id, key_id, day_bucket, model, protocol, status_class, error_code,
  upstream_account_id, model_route_id, service_tier, currency, requests,
  input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, cache_known_read_tokens, cache_known_input_tokens, cache_eligible_requests, cache_unknown_requests, cache_reported_read_tokens, cache_reported_requests,
  duration_count, duration_sum_ms, cost_micros
)
SELECT f.tenant_id, f.key_id, f.created_at / 86400000, f.model, f.protocol,
       f.status_class, f.error_code, f.upstream_account_id, f.model_route_id,
       f.service_tier, f.currency, COUNT(*), COALESCE(SUM(CASE WHEN f.protocol = 'audio-transcription' THEN 0 ELSE f.input_tokens END), 0),
       COALESCE(SUM(CASE WHEN f.protocol = 'audio-transcription' THEN 0 ELSE f.output_tokens END), 0), COALESCE(SUM(f.cached_input_tokens), 0),
       COALESCE(SUM(f.cache_write_tokens), 0),
       SUM(CASE WHEN f.cache_known_read_tokens IS NOT NULL AND f.cache_known_input_tokens IS NOT NULL THEN f.cache_known_read_tokens ELSE 0 END), SUM(CASE WHEN f.cache_known_read_tokens IS NOT NULL AND f.cache_known_input_tokens IS NOT NULL THEN f.cache_known_input_tokens ELSE 0 END),
       SUM(CASE WHEN f.cache_known_read_tokens IS NOT NULL AND f.cache_known_input_tokens IS NOT NULL THEN 1 ELSE 0 END),
       SUM(CASE WHEN f.cache_known_read_tokens IS NOT NULL AND f.cache_known_input_tokens IS NOT NULL THEN 0 ELSE 1 END), COALESCE(SUM(f.cache_known_read_tokens), 0), SUM(CASE WHEN f.cache_known_read_tokens IS NOT NULL THEN 1 ELSE 0 END), COUNT(*),
       COALESCE(SUM(f.duration_ms), 0), COALESCE(SUM(f.cost_micros), 0)
  FROM mtc_requests f
  CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
 GROUP BY f.tenant_id, f.key_id, f.created_at / 86400000, f.model, f.protocol,
          f.status_class, f.error_code, f.upstream_account_id, f.model_route_id,
          f.service_tier, f.currency;

INSERT INTO mtc_generation_daily (
  tenant_id, key_id, day_bucket, model, status_class, error_code,
  upstream_account_id, requests, billed_units, cost_micros, currency
)
SELECT f.tenant_id, f.key_id, f.created_at / 86400000, f.model, f.status_class,
       f.error_code, f.upstream_account_id, COUNT(*),
       COALESCE(SUM(f.billed_units), 0), COALESCE(SUM(f.cost_micros), 0), f.currency
  FROM mtc_generations f
  CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
 GROUP BY f.tenant_id, f.key_id, f.created_at / 86400000, f.model,
          f.status_class, f.error_code, f.upstream_account_id, f.currency;

INSERT INTO mtc_hourly (
  tenant_id, key_id, hour_bucket, source_kind, model, protocol, status_class,
  error_code, upstream_account_id, model_route_id, service_tier, currency, requests,
  input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, generation_units,
  duration_count, duration_sum_ms, duration_bucket_0, duration_bucket_1,
  duration_bucket_2, duration_bucket_3, duration_bucket_4, duration_bucket_5,
  duration_bucket_6, duration_bucket_7, duration_bucket_8, duration_bucket_9,
  duration_bucket_10, duration_bucket_11, cost_micros
)
SELECT f.tenant_id, f.key_id, f.created_at / 3600000,
       CASE WHEN f.protocol = 'audio-transcription' THEN 'generation' ELSE 'request' END, f.model,
       CASE
         WHEN f.protocol = 'anthropic' OR f.protocol LIKE 'anthropic-%' THEN 'anthropic'
         WHEN f.protocol = 'openai-image' THEN 'openai-image'
         WHEN f.protocol = 'audio-transcription' THEN 'audio-transcription'
         ELSE 'openai'
       END,
       f.status_class, f.error_code, f.upstream_account_id, f.model_route_id,
       f.service_tier, f.currency, COUNT(*),
       COALESCE(SUM(CASE
         WHEN f.input_tokens >= f.cached_input_tokens + f.cache_write_tokens
         THEN f.input_tokens - f.cached_input_tokens - f.cache_write_tokens ELSE 0 END), 0),
       COALESCE(SUM(f.output_tokens), 0), COALESCE(SUM(f.cached_input_tokens), 0),
       COALESCE(SUM(f.cache_write_tokens), 0), COALESCE(SUM(f.generation_units), 0), COUNT(*),
       COALESCE(SUM(f.duration_ms), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms <= 10 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 10 AND f.duration_ms <= 50 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 50 AND f.duration_ms <= 100 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 100 AND f.duration_ms <= 250 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 250 AND f.duration_ms <= 500 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 500 AND f.duration_ms <= 1000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 1000 AND f.duration_ms <= 2500 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 2500 AND f.duration_ms <= 5000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 5000 AND f.duration_ms <= 10000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 10000 AND f.duration_ms <= 30000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 30000 AND f.duration_ms <= 60000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 60000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(f.cost_micros), 0)
  FROM mtc_requests f
  CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
 GROUP BY f.tenant_id, f.key_id, f.created_at / 3600000, f.model,
          CASE WHEN f.protocol = 'audio-transcription' THEN 'generation' ELSE 'request' END,
          CASE
            WHEN f.protocol = 'anthropic' OR f.protocol LIKE 'anthropic-%' THEN 'anthropic'
            WHEN f.protocol = 'openai-image' THEN 'openai-image'
            WHEN f.protocol = 'audio-transcription' THEN 'audio-transcription'
            ELSE 'openai'
          END,
          f.status_class, f.error_code, f.upstream_account_id, f.model_route_id,
          f.service_tier, f.currency;

INSERT INTO mtc_hourly (
  tenant_id, key_id, hour_bucket, source_kind, model, protocol, status_class,
  error_code, upstream_account_id, model_route_id, service_tier, currency, requests,
  input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, generation_units,
  duration_count, duration_sum_ms, duration_bucket_0, duration_bucket_1,
  duration_bucket_2, duration_bucket_3, duration_bucket_4, duration_bucket_5,
  duration_bucket_6, duration_bucket_7, duration_bucket_8, duration_bucket_9,
  duration_bucket_10, duration_bucket_11, cost_micros
)
SELECT f.tenant_id, f.key_id, f.created_at / 3600000, 'generation', f.model,
       'generation', f.status_class, f.error_code, f.upstream_account_id, '',
       'default', f.currency, COUNT(*), 0, 0, 0, 0,
       COALESCE(SUM(f.billed_units), 0), COUNT(*), COALESCE(SUM(f.duration_ms), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms <= 10 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 10 AND f.duration_ms <= 50 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 50 AND f.duration_ms <= 100 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 100 AND f.duration_ms <= 250 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 250 AND f.duration_ms <= 500 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 500 AND f.duration_ms <= 1000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 1000 AND f.duration_ms <= 2500 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 2500 AND f.duration_ms <= 5000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 5000 AND f.duration_ms <= 10000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 10000 AND f.duration_ms <= 30000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 30000 AND f.duration_ms <= 60000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(CASE WHEN f.duration_ms > 60000 THEN 1 ELSE 0 END), 0),
       COALESCE(SUM(f.cost_micros), 0)
  FROM mtc_generations f
  CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
 GROUP BY f.tenant_id, f.key_id, f.created_at / 3600000, f.model,
          f.status_class, f.error_code, f.upstream_account_id, f.currency;

-- Daily usage is derived only from the bounded hourly rollup.
INSERT INTO mtc_daily (
  tenant_id, key_id, day_bucket, source_kind, model, protocol, status_class,
  error_code, upstream_account_id, model_route_id, service_tier, currency, requests,
  input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, generation_units,
  duration_count, duration_sum_ms, duration_bucket_0, duration_bucket_1,
  duration_bucket_2, duration_bucket_3, duration_bucket_4, duration_bucket_5,
  duration_bucket_6, duration_bucket_7, duration_bucket_8, duration_bucket_9,
  duration_bucket_10, duration_bucket_11, cost_micros
)
SELECT h.tenant_id, h.key_id, h.hour_bucket / 24, h.source_kind, h.model, h.protocol,
       h.status_class, h.error_code, h.upstream_account_id, h.model_route_id,
       h.service_tier, h.currency, COALESCE(SUM(h.requests), 0),
       COALESCE(SUM(h.input_tokens), 0), COALESCE(SUM(h.output_tokens), 0),
       COALESCE(SUM(h.cached_input_tokens), 0), COALESCE(SUM(h.cache_write_tokens), 0),
       COALESCE(SUM(h.generation_units), 0), COALESCE(SUM(h.duration_count), 0),
       COALESCE(SUM(h.duration_sum_ms), 0), COALESCE(SUM(h.duration_bucket_0), 0),
       COALESCE(SUM(h.duration_bucket_1), 0), COALESCE(SUM(h.duration_bucket_2), 0),
       COALESCE(SUM(h.duration_bucket_3), 0), COALESCE(SUM(h.duration_bucket_4), 0),
       COALESCE(SUM(h.duration_bucket_5), 0), COALESCE(SUM(h.duration_bucket_6), 0),
       COALESCE(SUM(h.duration_bucket_7), 0), COALESCE(SUM(h.duration_bucket_8), 0),
       COALESCE(SUM(h.duration_bucket_9), 0), COALESCE(SUM(h.duration_bucket_10), 0),
       COALESCE(SUM(h.duration_bucket_11), 0), COALESCE(SUM(h.cost_micros), 0)
  FROM mtc_hourly h
  CROSS JOIN mtc_reconcile_day_bounds b
 WHERE h.hour_bucket >= b.start_ms / 3600000
   AND h.hour_bucket < b.end_ms / 3600000
   AND (NOT replay OR (h.tenant_id,h.key_id) IN (SELECT tenant_id,key_id FROM mtc_dirty))
 GROUP BY h.tenant_id, h.key_id, h.hour_bucket / 24, h.source_kind, h.model,
          h.protocol, h.status_class, h.error_code, h.upstream_account_id,
          h.model_route_id, h.service_tier, h.currency;

$rollup$;
CALL pg_temp.mtc_rollup_day(false);

-- The maintenance writer shares the online gate. A changed live bucket is
-- never overwritten: publication below compares the original tuple version.
SELECT pg_advisory_xact_lock_shared(
  hashtextextended('memeloop-token-center:request-stats', 734627102948314)
);
CALL pg_temp.mtc_repair_day();
CREATE TEMP TABLE mtc_old_request (prior request_daily_aggregates, tid tid, version xid) ON COMMIT DROP;
CREATE TEMP TABLE mtc_old_generation (prior generation_daily_aggregates, tid tid, version xid) ON COMMIT DROP;
CREATE TEMP TABLE mtc_old_hourly (prior usage_analysis_hourly, tid tid, version xid) ON COMMIT DROP;
CREATE TEMP TABLE mtc_old_daily (prior usage_analysis_daily, tid tid, version xid) ON COMMIT DROP;
CREATE TEMP TABLE mtc_replay_requests (LIKE mtc_requests) ON COMMIT DROP;
CREATE TEMP TABLE mtc_replay_generations (LIKE mtc_generations) ON COMMIT DROP;

-- All four baselines, the dirty set and replay inputs must share ONE statement
-- snapshot. Otherwise an online increment could cancel a pre-existing error
-- in the computed delta and incorrectly bypass publication altogether.
WITH old_request AS (
INSERT INTO mtc_old_request
SELECT a AS prior, a.ctid AS tid, a.xmin AS version FROM request_daily_aggregates a
 JOIN mtc_reconcile_day_bounds b USING (day_bucket)
), pending_metered AS (
-- A writer may commit a fact before its usage increment. Check the same
-- snapshot as replay so that increment can never be counted twice.
INSERT INTO mtc_reconcile_completed_day_guard (invalid)
SELECT true FROM mtc_reconcile_day_bounds b
 WHERE EXISTS (SELECT 1 FROM request_records r
                JOIN metered_usage_projection_outbox m ON m.reservation_id = r.reservation_id
               WHERE r.created_at >= b.start_ms AND r.created_at < b.end_ms
                 AND m.projected_at IS NULL
                 AND NOT EXISTS (SELECT 1 FROM terminal_projection_outbox t WHERE t.request_id = r.id))
), old_generation AS (
INSERT INTO mtc_old_generation
SELECT a AS prior, a.ctid AS tid, a.xmin AS version FROM generation_daily_aggregates a
 JOIN mtc_reconcile_day_bounds b USING (day_bucket)
), old_hourly AS (
INSERT INTO mtc_old_hourly
SELECT a AS prior, a.ctid AS tid, a.xmin AS version FROM usage_analysis_hourly a
 CROSS JOIN mtc_reconcile_day_bounds b
 WHERE a.hour_bucket >= b.start_ms / 3600000 AND a.hour_bucket < b.end_ms / 3600000
), old_daily AS (
INSERT INTO mtc_old_daily
SELECT a AS prior, a.ctid AS tid, a.xmin AS version FROM usage_analysis_daily a
 JOIN mtc_reconcile_day_bounds b USING (day_bucket)
), dirty AS (
-- Only compare identifiers and tuple versions. Joining on ownership marks
-- both sides of a key/tenant move, including the last deleted row.
INSERT INTO mtc_dirty
SELECT COALESCE(s.tenant_id, l.tenant_id), COALESCE(s.key_id,l.key_id)
  FROM mtc_requests s FULL JOIN (
    SELECT f.request_id,f.tenant_id,f.key_id,f.xmin AS version_xid,f.ctid AS version_tid
      FROM request_stats_facts f CROSS JOIN mtc_reconcile_day_bounds b
     WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
  ) l USING (tenant_id, key_id, request_id)
 WHERE (s.version_xid,s.version_tid) IS DISTINCT FROM (l.version_xid,l.version_tid)
UNION
SELECT COALESCE(s.tenant_id, l.tenant_id), COALESCE(s.key_id,l.key_id)
  FROM mtc_generations s FULL JOIN (
    SELECT f.job_id,f.tenant_id,f.key_id,f.xmin AS version_xid,f.ctid AS version_tid
      FROM generation_stats_facts f CROSS JOIN mtc_reconcile_day_bounds b
     WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
  ) l USING (tenant_id, key_id, job_id)
 WHERE (s.version_xid,s.version_tid) IS DISTINCT FROM (l.version_xid,l.version_tid)
RETURNING tenant_id,key_id
), replay_requests AS (
INSERT INTO mtc_replay_requests
SELECT f.*,f.xmin,f.ctid FROM request_stats_facts f JOIN dirty USING (tenant_id,key_id)
 CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
)
INSERT INTO mtc_replay_generations
SELECT f.*,f.xmin,f.ctid FROM generation_stats_facts f JOIN dirty USING (tenant_id,key_id)
 CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms;

DO $replay$
BEGIN
  IF EXISTS (SELECT FROM mtc_dirty) THEN
    DELETE FROM mtc_request_daily WHERE (tenant_id,key_id) IN (SELECT * FROM mtc_dirty);
    DELETE FROM mtc_generation_daily WHERE (tenant_id,key_id) IN (SELECT * FROM mtc_dirty);
    DELETE FROM mtc_hourly WHERE (tenant_id,key_id) IN (SELECT * FROM mtc_dirty);
    DELETE FROM mtc_daily WHERE (tenant_id,key_id) IN (SELECT * FROM mtc_dirty);
    TRUNCATE mtc_requests, mtc_generations;
    INSERT INTO mtc_requests SELECT * FROM mtc_replay_requests;
    INSERT INTO mtc_generations SELECT * FROM mtc_replay_generations;
    CALL pg_temp.mtc_rollup_day(true);
  END IF;
END;
$replay$;

-- Compare complete bucket values (including NULLs). Only deltas touch live
-- rows. A competing update/delete fails the CAS; a competing insert fails
-- the unique constraint. Either rolls back all four publications and repairs.
CREATE PROCEDURE pg_temp.mtc_publish(dst regclass, baseline regclass, shadow regclass)
LANGUAGE plpgsql AS $publish$
DECLARE
  item record;
  dimensions text;
  affected bigint;
BEGIN
  -- Mirror the online writer's numeric bucket and bytewise string ordering.
  -- Interleave removals and additions; remove first only for an identical key.
  dimensions := '(bucket).tenant_id COLLATE "C", (bucket).key_id COLLATE "C", ' ||
    CASE WHEN dst = 'usage_analysis_hourly'::regclass THEN '(bucket).hour_bucket, '
         ELSE '(bucket).day_bucket, ' END ||
    CASE WHEN dst IN ('usage_analysis_hourly'::regclass,'usage_analysis_daily'::regclass)
         THEN '(bucket).source_kind COLLATE "C", ' ELSE '' END ||
    '(bucket).model COLLATE "C", ' ||
    CASE WHEN dst = 'generation_daily_aggregates'::regclass THEN ''
         ELSE '(bucket).protocol COLLATE "C", ' END ||
    '(bucket).status_class COLLATE "C", (bucket).error_code COLLATE "C", (bucket).upstream_account_id COLLATE "C", ' ||
    CASE WHEN dst = 'generation_daily_aggregates'::regclass THEN ''
         ELSE '(bucket).model_route_id COLLATE "C", (bucket).service_tier COLLATE "C", ' END ||
    '(bucket).currency COLLATE "C"';
  -- PL/pgSQL caches the type of each record field across calls. Keep the
  -- four distinct composite types inside dynamic SQL, including the sort.
  FOR item IN EXECUTE format('
    WITH desired AS (SELECT ROW(s.*)::%1$s AS bucket FROM %3$s s)
    SELECT bucket::text AS row_text, tid, version FROM (
      SELECT b.prior AS bucket, b.tid, b.version FROM %2$s b JOIN (
        SELECT prior FROM %2$s EXCEPT SELECT bucket FROM desired
      ) gone USING (prior)
      UNION ALL
      SELECT added.bucket, NULL::tid, NULL::xid FROM (
        SELECT bucket FROM desired EXCEPT SELECT prior FROM %2$s
      ) added
    ) changes ORDER BY %4$s, tid IS NULL', dst, baseline, shadow, dimensions)
  LOOP
    IF item.tid IS NOT NULL THEN
      EXECUTE format('DELETE FROM %1$s a WHERE a.ctid = $1 AND a.xmin = $2 AND a = $3::%1$s', dst)
        USING item.tid, item.version, item.row_text;
      GET DIAGNOSTICS affected = ROW_COUNT;
      IF affected <> 1 THEN
        RAISE EXCEPTION 'concurrent change in %, retry completed day', dst USING ERRCODE = '40001';
      END IF;
    ELSE
      EXECUTE format('INSERT INTO %1$s SELECT ($1::%1$s).*', dst) USING item.row_text;
    END IF;
  END LOOP;
END;
$publish$;
CALL pg_temp.mtc_publish('request_daily_aggregates','mtc_old_request','mtc_request_daily');
CALL pg_temp.mtc_publish('generation_daily_aggregates','mtc_old_generation','mtc_generation_daily');
CALL pg_temp.mtc_publish('usage_analysis_hourly','mtc_old_hourly','mtc_hourly');
CALL pg_temp.mtc_publish('usage_analysis_daily','mtc_old_daily','mtc_daily');
DROP PROCEDURE pg_temp.mtc_publish(regclass,regclass,regclass);
DROP PROCEDURE pg_temp.mtc_rollup_day(boolean);
DROP PROCEDURE pg_temp.mtc_repair_day();
COMMIT;

ANALYZE request_stats_facts;
ANALYZE request_daily_aggregates;
ANALYZE generation_stats_facts;
ANALYZE generation_daily_aggregates;
ANALYZE usage_analysis_hourly;
ANALYZE usage_analysis_daily;
