/** PG16 wave observer. Reuse the caller's serial, read-only psql session. */
import { evidence } from './image-contract.ts';

type Row = Record<string, unknown>;
type Query = (sql: string) => Promise<Row[]>;
const phases = ['delivery', 'convergence', 'cleanup', 'audit'] as const;
type Phase = typeof phases[number];

// Keep the original non-observer connection counts. Classify the service in
// SQL: application names contain hostnames and must never leave PostgreSQL.
const activity = `SELECT
    count(*) FILTER (WHERE observer) AS observer,
    count(*) FILTER (WHERE NOT observer) AS total,
    count(*) FILTER (WHERE NOT observer AND state = 'active') AS active,
    count(*) FILTER (WHERE mtc) AS mtc,
    count(*) FILTER (WHERE mtc AND state = 'active') AS mtc_active,
    count(*) FILTER (WHERE NOT observer AND state LIKE 'idle in transaction%') AS idle_in_tx,
    count(*) FILTER (WHERE NOT observer AND wait_event_type = 'Lock') AS lock_waiters,
    count(*) FILTER (WHERE NOT observer AND wait_event_type = 'LWLock') AS lwlock_waiters,
    count(*) FILTER (WHERE NOT observer AND wait_event_type = 'IO') AS io_waiters,
    greatest(0, floor(extract(epoch FROM (statement_timestamp() -
      (min(xact_start) FILTER (WHERE NOT observer)))) * 1000))::bigint AS longest_tx_ms
  FROM (
    SELECT pid = pg_backend_pid() AS observer,
      pid <> pg_backend_pid() AND application_name LIKE 'mtc-%' AS mtc,
      state, wait_event_type, xact_start
    FROM pg_stat_activity WHERE datname = current_database() AND backend_type = 'client backend'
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
  let samples = 0;
  let since = 0;

  async function read(sql: string) {
    const rows = await query(sql).catch(() => { throw new Error('PG pressure read failed'); });
    const row = rows[0];
    if (rows.length !== 1 || !row) throw new Error('missing PG pressure sample');
    const load = numbers(row, gauges) as Activity;
    if (load.observer !== 1 || load.active > load.total || load.mtc > load.total ||
        load.mtc_active > load.active || load.mtc_active > load.mtc)
      throw new Error('inconsistent PG pressure sample');
    if (!peak) peak = { ...load };
    else for (const key of gauges) peak[key] = Math.max(peak[key], load[key]);
    samples++;
    return { row, load, at: performance.now() };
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
      const { row, load, at } = await read(boundarySql);
      evidence({ phase: 'wave_pg_pressure', from, checkpoint, samples, elapsed_ms: Math.round(at - since),
        begin: numbers(start, gauges), peak, end: load, counters_include_observer: true, counters_may_lag: true,
        database_delta: delta(start, row, 'db_reset', database),
        cluster_io_delta: delta(start, row, 'io_reset', io),
        cluster_wal_delta: delta(start, row, 'wal_reset', wal) });
      start = row;
      from = checkpoint;
      since = at;
      peak = { ...load };
      samples = 1;
    },
    failure() {
      // An interrupted psql stream cannot be reused to complete a snapshot.
      evidence({ phase: 'wave_pg_pressure', from, checkpoint: 'failure', samples, peak: peak ?? null,
        database_delta: null, cluster_io_delta: null, cluster_wal_delta: null });
    },
  };
}
