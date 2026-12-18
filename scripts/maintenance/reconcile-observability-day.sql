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

-- Repair only after fencing writers. Keep the guards in this procedure so
-- they see a new READ COMMITTED snapshot after any wait for the gate.
CREATE PROCEDURE pg_temp.mtc_repair_day() LANGUAGE SQL AS $repair$
INSERT INTO mtc_reconcile_completed_day_guard (invalid)
SELECT true FROM mtc_reconcile_day_bounds b
 WHERE EXISTS (SELECT 1 FROM observability_prune_boundaries p
                WHERE p.scope = 'global' AND b.day_bucket < p.before_day)
    OR EXISTS (SELECT 1 FROM request_records r
                JOIN metered_usage_projection_outbox m ON m.reservation_id = r.reservation_id
               WHERE r.created_at >= b.start_ms AND r.created_at < b.end_ms
                 AND m.projected_at IS NULL
                 AND NOT EXISTS (SELECT 1 FROM terminal_projection_outbox t WHERE t.request_id = r.id));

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

-- No persistent rows or writer locks during preparation. Separate snapshots
-- are safe: both inputs are compared against the fenced state before publish.
CREATE TEMP TABLE mtc_requests ON COMMIT DROP AS
SELECT f.* FROM request_stats_facts f CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms;
CREATE TEMP TABLE mtc_generations ON COMMIT DROP AS
SELECT f.* FROM generation_stats_facts f CROSS JOIN mtc_reconcile_day_bounds b
 WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms;
CREATE TEMP TABLE mtc_dirty (tenant_id text PRIMARY KEY) ON COMMIT DROP;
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
   AND (NOT replay OR h.tenant_id IN (SELECT tenant_id FROM mtc_dirty))
 GROUP BY h.tenant_id, h.key_id, h.hour_bucket / 24, h.source_kind, h.model,
          h.protocol, h.status_class, h.error_code, h.upstream_account_id,
          h.model_route_id, h.service_tier, h.currency;

$rollup$;
CALL pg_temp.mtc_rollup_day(false);

SELECT pg_advisory_xact_lock(
  hashtextextended('memeloop-token-center:request-stats', 734627102948314)
);
LOCK TABLE request_stats_facts, request_daily_aggregates,
           generation_stats_facts, generation_daily_aggregates,
           usage_analysis_hourly, usage_analysis_daily
  IN SHARE ROW EXCLUSIVE MODE;
CALL pg_temp.mtc_repair_day();

-- Compare complete rows, not timestamps or allocation order. A late commit,
-- deletion or repair invalidates its tenant. Joining on tenant as well as
-- identity marks both sides of a tenant move, including the last deleted row.
INSERT INTO mtc_dirty
SELECT COALESCE(s.tenant_id, l.tenant_id)
  FROM mtc_requests s FULL JOIN (
    SELECT f.* FROM request_stats_facts f CROSS JOIN mtc_reconcile_day_bounds b
     WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
  ) l USING (tenant_id, request_id)
 WHERE s.* IS DISTINCT FROM l.*
UNION
SELECT COALESCE(s.tenant_id, l.tenant_id)
  FROM mtc_generations s FULL JOIN (
    SELECT f.* FROM generation_stats_facts f CROSS JOIN mtc_reconcile_day_bounds b
     WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms
  ) l USING (tenant_id, job_id)
 WHERE s.* IS DISTINCT FROM l.*;

DO $replay$
BEGIN
  IF EXISTS (SELECT FROM mtc_dirty) THEN
    DELETE FROM mtc_request_daily USING mtc_dirty d WHERE mtc_request_daily.tenant_id = d.tenant_id;
    DELETE FROM mtc_generation_daily USING mtc_dirty d WHERE mtc_generation_daily.tenant_id = d.tenant_id;
    DELETE FROM mtc_hourly USING mtc_dirty d WHERE mtc_hourly.tenant_id = d.tenant_id;
    DELETE FROM mtc_daily USING mtc_dirty d WHERE mtc_daily.tenant_id = d.tenant_id;
    TRUNCATE mtc_requests, mtc_generations;
    INSERT INTO mtc_requests
    SELECT f.* FROM request_stats_facts f JOIN mtc_dirty USING (tenant_id)
     CROSS JOIN mtc_reconcile_day_bounds b
     WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms;
    INSERT INTO mtc_generations
    SELECT f.* FROM generation_stats_facts f JOIN mtc_dirty USING (tenant_id)
     CROSS JOIN mtc_reconcile_day_bounds b
     WHERE f.created_at >= b.start_ms AND f.created_at < b.end_ms;
    CALL pg_temp.mtc_rollup_day(true);
  END IF;
END;
$replay$;

DELETE FROM request_daily_aggregates a USING mtc_reconcile_day_bounds b
 WHERE a.day_bucket = b.day_bucket;
INSERT INTO request_daily_aggregates SELECT * FROM mtc_request_daily;
DELETE FROM generation_daily_aggregates a USING mtc_reconcile_day_bounds b
 WHERE a.day_bucket = b.day_bucket;
INSERT INTO generation_daily_aggregates SELECT * FROM mtc_generation_daily;
DELETE FROM usage_analysis_hourly a USING mtc_reconcile_day_bounds b
 WHERE a.hour_bucket >= b.start_ms / 3600000 AND a.hour_bucket < b.end_ms / 3600000;
INSERT INTO usage_analysis_hourly SELECT * FROM mtc_hourly;
DELETE FROM usage_analysis_daily a USING mtc_reconcile_day_bounds b
 WHERE a.day_bucket = b.day_bucket;
INSERT INTO usage_analysis_daily SELECT * FROM mtc_daily;
DROP PROCEDURE pg_temp.mtc_rollup_day(boolean);
DROP PROCEDURE pg_temp.mtc_repair_day();
COMMIT;

ANALYZE request_stats_facts;
ANALYZE request_daily_aggregates;
ANALYZE generation_stats_facts;
ANALYZE generation_daily_aggregates;
ANALYZE usage_analysis_hourly;
ANALYZE usage_analysis_daily;
