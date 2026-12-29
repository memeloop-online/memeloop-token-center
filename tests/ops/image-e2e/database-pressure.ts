/** PG16 wave observer. Reuse the caller's serial, read-only psql session. */
import { evidence } from './image-contract.ts';

type Row = Record<string, unknown>;
type Query = (sql: string) => Promise<Row[]>;
const phases = ['delivery', 'convergence', 'cleanup', 'audit'] as const;
type Phase = typeof phases[number];

// First matching hint on the waiter, not the blocker. The serve pool is shared;
// never infer a role from it or attribute a previous (idle) statement.
const work = {
  unavailable: `state IS DISTINCT FROM 'active' OR coalesce(query, '') = '' OR left(query, 1) = '<'`,
  untagged_client: 'mtc IS NOT TRUE',
  observation: `application_name LIKE 'mtc-observation-reads/%'`,
  gateway_archive: `application_name ~ '^mtc-(gateway-archive|raw-persistence)/'`,
  gateway_terminal: `application_name ~ '^mtc-(early|pending)-terminals/'`,
  routing: `application_name LIKE 'mtc-routing-persistence/%'`,
  history: `application_name = 'mtc-history-incremental-delivery' OR query ~* 'request_history_'`,
  events: `query = 'SELECT pg_advisory_xact_lock($1, $2)' OR query ~* 'request_events|request_event_locators|request_started_event_duties'`,
  body_projection: `query ~* 'conversation_projection_outbox|conversation_observations|conversation_clusters|session_archive_'`,
  terminal_projection: `query ~* 'terminal_projection_outbox|request_stats_facts|:request-stats'`,
  staging: `query ~* 'archive_staging|request_archive_spool|response_archive_spool'`,
  settlement: `query ~* 'usage_reservations|ledger_entries|pending_proxy_settlements|credit_accounts'`,
  admission: `query ~* 'key_records|model_routes|upstream_accounts'`,
  lifecycle: `query ~* 'request_records|request_record_locators|proxy_operational_terminals'`,
};
const kinds = ['transactionid', 'tuple', 'advisory', 'relation', 'virtualxid', 'page', 'spectoken'];
const allowed = new Set([...Object.keys(work), 'other_mtc'].flatMap(label =>
  [...kinds, 'other', 'unavailable'].map(kind => `${label}/${kind}`)));

// Untyped backends only flag incomplete visibility; keep the original client
// counts. Neither application names nor query text may leave PostgreSQL.
const activity = `SELECT
    count(*) FILTER (WHERE observer) AS observer,
    count(*) FILTER (WHERE client) AS total,
    count(*) FILTER (WHERE client AND state = 'active') AS active,
    count(*) FILTER (WHERE client AND mtc) AS mtc,
    count(*) FILTER (WHERE client AND mtc AND state = 'active') AS mtc_active,
    count(*) FILTER (WHERE client AND state LIKE 'idle in transaction%') AS idle_in_tx,
    count(*) FILTER (WHERE client AND wait_event_type = 'Lock') AS lock_waiters,
    bool_or(NOT observer AND (client IS NULL OR state IS NULL OR state = 'disabled')) AS hidden,
    array_agg((CASE ${Object.entries(work).map(([label, test]) => `WHEN ${test} THEN '${label}'`).join(' ')}
      ELSE 'other_mtc' END) || '/' || CASE
        WHEN wait_event IN ('${kinds.join("','")}') THEN wait_event
        WHEN wait_event IS NULL THEN 'unavailable' ELSE 'other' END)
      FILTER (WHERE client AND wait_event_type = 'Lock') AS lock_tags,
    count(*) FILTER (WHERE client AND wait_event_type = 'LWLock') AS lwlock_waiters,
    count(*) FILTER (WHERE client AND wait_event_type = 'IO') AS io_waiters,
    greatest(0, floor(extract(epoch FROM (statement_timestamp() -
      (min(xact_start) FILTER (WHERE client)))) * 1000))::bigint AS longest_tx_ms
  FROM (
    SELECT pid = pg_backend_pid() AS observer,
      pid <> pg_backend_pid() AND backend_type = 'client backend' AS client,
      application_name LIKE 'mtc-%' AS mtc,
      state, wait_event_type, wait_event, application_name, query, xact_start
    FROM pg_stat_activity WHERE datname = current_database() AND (backend_type = 'client backend' OR backend_type IS NULL)
  ) clients`;
const sampleSql = `SELECT row_to_json(a) FROM (${activity}) a;`;

// Counters are cumulative, asynchronously flushed and include observer work.
// pg_stat_io and pg_stat_wal are instance-wide, not per database or request.
const database = ['xact_commit', 'xact_rollback', 'blks_read', 'blks_hit', 'tup_returned',
  'tup_fetched', 'tup_inserted', 'tup_updated', 'tup_deleted', 'temp_files', 'temp_bytes', 'deadlocks'];
const io = ['relation_read_bytes', 'relation_write_bytes', 'relation_extend_bytes', 'fsyncs'];
const wal = ['wal_records', 'wal_fpi', 'wal_bytes', 'wal_buffers_full', 'wal_write', 'wal_sync'];
const boundarySql = `SELECT row_to_json(s) FROM (
  SELECT a.*, d.stats_reset AS db_reset, ${database.map(key => `d.${key}`).join(', ')},
    i.*, w.stats_reset AS wal_reset, ${wal.map(key => `w.${key}`).join(', ')}
  FROM (${activity}) a
  CROSS JOIN pg_stat_database d
  CROSS JOIN pg_stat_wal w
  CROSS JOIN (
    SELECT max(stats_reset) AS io_reset, sum(reads * op_bytes) AS relation_read_bytes,
      sum(writes * op_bytes) AS relation_write_bytes, sum(extends * op_bytes) AS relation_extend_bytes,
      sum(fsyncs) AS fsyncs FROM pg_stat_io
  ) i WHERE d.datname = current_database()
) s;`;

const gauges = ['total', 'active', 'observer', 'mtc', 'mtc_active', 'idle_in_tx',
  'lock_waiters', 'lwlock_waiters', 'io_waiters', 'longest_tx_ms'] as const;
type Activity = Record<typeof gauges[number], number>;

function numbers(row: Row, fields: readonly string[]) {
  return Object.fromEntries(fields.map(key => {
    const value = row[key];
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0)
      throw new Error('invalid PG pressure counter');
    return [key, value] as const;
  }));
}

function delta(start: Row, end: Row, reset: string, fields: string[]) {
  if (start[reset] === undefined || start[reset] !== end[reset]) return null;
  const before = numbers(start, fields);
  const after = numbers(end, fields);
  if (fields.some(key => after[key]! < before[key]!)) return null;
  return Object.fromEntries(fields.map(key => [key, after[key]! - before[key]!]));
}

// First sample establishes the baseline. Each checkpoint closes one interval
// and supplies the next baseline; no extra connection, timer or per-lane SQL.
export function databasePressure(query: Query) {
  let start: Row | undefined;
  let peak: Activity | undefined;
  let from: Phase | 'warmup' = 'warmup';
  let locks: string[][] = [];
  let hiddenSamples = 0;
  let since = 0;

  // Both interval boundaries count, just like peak. Irregular snapshots are
  // not durations or distinct incidents; short waits can fall between polls.
  function lockEvidence() {
    const counts = (tags: string[]) => {
      const result: Record<string, number> = {};
      for (const tag of tags) result[tag] = (result[tag] ?? 0) + 1;
      return result;
    };
    const waiting = locks.length && !hiddenSamples ? locks.filter(tags => tags.length > 0) : null;
    const firstPeak = waiting?.find(tags => tags.length === peak?.lock_waiters);
    return { samples: locks.length, lock_samples: waiting?.length ?? null, hidden_activity_samples: hiddenSamples,
      lock_sample_basis: 'client_snapshots_including_boundaries',
      lock_sample_fraction: waiting ? waiting.length / locks.length : null,
      waiter_samples_by_work_hint_and_lock: waiting ? counts(waiting.flat()) : null,
      peak: hiddenSamples ? null : peak ?? null,
      first_lock_peak_by_work_hint_and_lock: firstPeak ? counts(firstPeak) : null };
  }

  async function read(sql: string) {
    const rows = await query(sql).catch(() => { throw new Error('PG pressure read failed'); });
    const row = rows[0];
    if (rows.length !== 1 || !row) throw new Error('missing PG pressure sample');
    const load = numbers(row, gauges) as Activity;
    if (load.observer !== 1 || load.active > load.total || load.mtc > load.total ||
        load.mtc_active > load.active || load.mtc_active > load.mtc)
      throw new Error('inconsistent PG pressure sample');
    const tags = row.lock_tags === null ? [] : row.lock_tags;
    const hidden = row.hidden;
    if (!Array.isArray(tags) || tags.length !== load.lock_waiters || tags.length > load.total ||
        tags.some(tag => !allowed.has(tag)) || typeof hidden !== 'boolean')
      throw new Error('inconsistent PG lock sample');
    if (!peak) peak = { ...load };
    else for (const key of gauges) peak[key] = Math.max(peak[key], load[key]);
    locks.push(tags);
    if (hidden) hiddenSamples++;
    return { row, load, tags, hidden, at: performance.now() };
  }

  return {
    async sample() {
      const { row, load, at } = await read(start ? sampleSql : boundarySql);
      if (!start) {
        start = row;
        since = at;
      }
      return { total: load.total, active: load.active };
    },
    async checkpoint(checkpoint: Phase) {
      if (!start || !phases.includes(checkpoint)) throw new Error('invalid PG pressure checkpoint');
      const { row, load, tags, hidden, at } = await read(boundarySql);
      evidence({ phase: 'wave_pg_pressure', from, checkpoint, ...lockEvidence(), elapsed_ms: Math.round(at - since),
        begin: start.hidden ? null : numbers(start, gauges), end: hidden ? null : load,
        counters_include_observer: true, counters_may_lag: true,
        database_delta: delta(start, row, 'db_reset', database),
        cluster_io_delta: delta(start, row, 'io_reset', io),
        cluster_wal_delta: delta(start, row, 'wal_reset', wal) });
      start = row;
      from = checkpoint;
      since = at;
      peak = { ...load };
      locks = [tags];
      hiddenSamples = hidden ? 1 : 0;
    },
    failure() {
      // An interrupted psql stream cannot be reused to complete a snapshot.
      evidence({ phase: 'wave_pg_pressure', from, checkpoint: 'failure', ...lockEvidence(),
        database_delta: null, cluster_io_delta: null, cluster_wal_delta: null });
    },
  };
}
