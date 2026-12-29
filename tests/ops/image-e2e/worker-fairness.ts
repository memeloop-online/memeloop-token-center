/** Manual, disposable GHA only. No mutation of queue state or recovery commands. */
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { evidence } from './image-contract.ts';

type Row = Record<string, any>;
type Observer = { query(sql: string): Promise<Row[]> };
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const service = 'image-e2e-service';
const binary = '/usr/local/bin/memeloop-token-center';
const now = () => performance.now();

type Role = 'gateway' | 'control' | 'worker';

function docker(operation: 'top' | 'control', args: string[]) {
  const result = spawnSync('docker', args, {
    encoding: 'utf8', timeout: operation === 'top' ? 5000 : 15_000, stdio: ['ignore', 'pipe', 'pipe'],
  });
  if (result.error || result.status !== 0) {
    // Docker diagnostics can include arbitrary command arguments. Only report
    // fixed categories, never the process table, child output or error object.
    const text = result.stderr ?? '';
    const reason = (result.error as NodeJS.ErrnoException | undefined)?.code === 'ETIMEDOUT' ? 'timeout'
      : /find PID field/i.test(text) ? 'missing_pid_column'
      : /no such container|not running|restarting/i.test(text) ? 'container_unavailable'
      : /permission denied/i.test(text) ? 'permission_denied'
      : /invalid option|unknown flag|conflicting|ps:/i.test(text) ? 'ps_arguments'
      : result.error ? 'spawn_failed' : 'docker_failed';
    evidence({ phase: 'role_docker_failed', operation, exit: result.status, reason });
    throw new Error('role docker operation failed');
  }
  return result.stdout;
}

function roles(expected: Role[]) {
  // Docker adds its own PID selection and requires the literal PID header.
  // Leave args last and untruncated so trailing options cannot hide a mismatch.
  const [header, ...rows] = docker('top', ['top', service, '-ww', '-o', 'pid,args']).trim().split(/\r?\n/);
  const headerOk = /^PID\s+(COMMAND|CMD|ARGS)$/.test(header ?? '');
  const pids = new Set<string>();
  const actual: Role[] = [];
  for (const line of rows) {
    const [pid, executable, command, flag, role, ...extra] = line.trim().split(/\s+/);
    if (pid && /^[1-9]\d*$/.test(pid)) pids.add(pid);
    if ((executable === binary || executable === 'memeloop-token-center') && command === 'serve'
      && flag === '--role' && !extra.length && (role === 'gateway' || role === 'control' || role === 'worker'))
      actual.push(role);
  }
  const exact = headerOk && rows.length === expected.length && pids.size === rows.length
    && actual.length === rows.length && expected.every(role => actual.filter(r => r === role).length === 1);
  evidence({ phase: 'role_inventory', expected, header_ok: headerOk, processes: rows.length,
    distinct_pids: pids.size, unrecognized: rows.length - actual.length, roles: actual, exact });
  assert(exact, 'unexpected process inventory');
}

type SourceEvent = { at: number; cause: string };
type SourceTrace = Map<string, SourceEvent[]>;

// The worker already emits these JSON events at info/warn. Consume its pipe
// in memory only; never forward a line, arbitrary field, ID or parse error.
async function observeWorker(args: string[]) {
  const events: SourceTrace = new Map();
  const statsBatches: Row[] = [];
  const scheduling = { zero_capacity_ticks: 0, progress_rechecks: 0, positive_rechecks: 0 };
  let awaitingProgress = false, invalidSchedule = false;
  // Keep lease identities in memory only. Both binaries already log the
  // individual claim/apply stages; empty claims have no info-level summary.
  const claims = new Map<string, { start: number; claimed?: number; end?: number;
    failed?: boolean; applied: number; last?: number }>();
  let dropped = 0;
  const historyBatches: Row[] = [];
  const captureBatches: Row[] = [];
  const historyCounters = ['attempted', 'acked', 'selection_ms', 'build_envelope_ms', 'lease_ms',
    'append_batches', 'append_ms', 'acknowledge_ms', 'total_ms'];
  const startedAt = Date.now();
  const fields = ['claim_ms', 'claimed', 'projected', 'deferred', 'failed', 'cursor_busy',
    'events_pending', 'concurrency', 'batch_wall_ms'];
  const stages = ['account_receipt', 'tx_begin', 'stats_gate', 'outbox_claim', 'fact_write',
    'ack_update', 'native_capture', 'event_prepare', 'event_publish', 'commit'];
  const count = (v: unknown) => typeof v === 'number' && Number.isSafeInteger(v) && v >= 0;
  const child = spawn('docker', ['exec', ...args], { stdio: ['ignore', 'pipe', 'ignore'] });
  const lines = createInterface({ input: child.stdout });
  let started = false, malformed = 0, workerLines = 0;
  child.on('error', () => lines.close());
  lines.on('error', () => { malformed++; lines.close(); });
  lines.on('line', line => {
    let event: Row;
    try { event = JSON.parse(line); } catch { malformed++; return; }
    const f = event?.fields;
    if (f?.message === 'token center build') started = true;
    if (event?.target === 'memeloop_token_center::db::request_history'
      && f?.message === 'request history capture storage timings') {
      const end = Date.parse(event.timestamp) - startedAt;
      if (!Number.isFinite(end) || !count(f.rows) || !count(f.capture_ms) || !count(f.build_envelope_ms)) {
        malformed++;
        return;
      }
      captureBatches.push({ end_ms: end, rows: f.rows, capture_ms: f.capture_ms,
        build_envelope_ms: f.build_envelope_ms });
      return;
    }
    if (event?.target === 'memeloop_token_center::request_history::migration'
      && f?.message === 'request history export phase timings') {
      const end = Date.parse(event.timestamp) - startedAt;
      if (!Number.isFinite(end) || !historyCounters.every(k => count(f[k])) || f.acked > f.attempted) {
        malformed++;
        return;
      }
      historyBatches.push({ end_ms: end, ...Object.fromEntries(historyCounters.map(k => [k, f[k]])) });
      return;
    }
    if (event?.target !== 'memeloop_token_center::worker') return;
    workerLines++;
    if (f?.message === 'terminal fact scheduling') {
      if (event.level !== 'DEBUG') invalidSchedule = true;
      else if (f.stage === 'busy_tick') {
        scheduling.zero_capacity_ticks++;
        awaitingProgress = true;
      } else if (f.stage === 'progress_recheck' && awaitingProgress && count(f.slots)) {
        scheduling.progress_rechecks++;
        if (f.slots > 0) scheduling.positive_rechecks++;
        awaitingProgress = false;
      } else invalidSchedule = true;
      return;
    }
    if (f?.message === 'terminal statistics write stage' || f?.stage === 'claim_failed' || f?.stage === 'apply_failed') {
      const ms = Date.parse(event.timestamp) - startedAt;
      if (!Number.isFinite(ms) || !uuid.test(f.lease_owner)) { malformed++; return; }
      const claim = claims.get(f.lease_owner);
      if (f.stage === 'claim_start') {
        if (claims.size >= 1024) dropped++;
        else if (claim) malformed++;
        else claims.set(f.lease_owner, { start: ms, applied: 0 });
      } else if (!claim) malformed++;
      else if (f.stage === 'claim_done' && count(f.count)) {
        claim.claimed = f.count;
        claim.end = ms;
      } else if (f.stage === 'claim_failed') claim.failed = true;
      else if (f.stage === 'apply_done' || f.stage === 'apply_failed') {
        claim.applied++;
        claim.last = ms;
      } else if (f.stage !== 'apply_start') malformed++;
      return;
    }
    if (f?.message === 'terminal statistics batch timing') {
      try {
        const end = Date.parse(event.timestamp) - startedAt;
        const sums = JSON.parse(f.stage_sum_us);
        const peaks = JSON.parse(f.stage_max_us);
        if (!Number.isFinite(end) || typeof f.facts_only !== 'boolean' || !fields.every(k => count(f[k]))
          || JSON.stringify(JSON.parse(f.stage_names)) !== JSON.stringify(stages)
          || !Array.isArray(sums) || sums.length !== stages.length || !sums.every(count)
          || !Array.isArray(peaks) || peaks.length !== stages.length || !peaks.every(count)) {
          malformed++;
          return;
        }
        statsBatches.push({ end_ms: end, facts_only: f.facts_only,
          ...Object.fromEntries(fields.map(k => [k, f[k]])),
          max_us: Object.fromEntries(stages.map((stage, i) => [stage, peaks[i]])),
          sum_us: Object.fromEntries(stages.map((stage, i) => [stage, sums[i]])) });
      } catch { malformed++; }
      return;
    }
    if (!uuid.test(f?.request_id)) return;
    let cause: string | undefined;
    if (f.stage === 'raw_pending_defer') {
      if (f.request_capture_pending === true) cause = f.raw_pending ? 'request_and_locator' : 'request_capture';
      else if (f.raw_pending === true) cause = 'locator_pending';
    } else if (f.stage === 'raw_binding_defer' && ['request', 'response'].includes(f.side)) {
      cause = f.side === 'request' ? 'bind_request' : 'bind_response';
      // An older worker has no contention classification. Keep that case
      // separate from a verified rejection, which must retain its backoff.
      if (f.busy === true) cause += f.already_bound === true ? '_busy_bound' : '_busy';
      else if (f.busy === false) cause += '_rejected';
    } else if (f.stage === 'source_prepare_failed' && typeof f.transient === 'boolean') {
      cause = f.transient ? 'prepare_transient' : 'prepare_other';
    }
    if (!cause) return;
    const at = Date.parse(event.timestamp);
    if (!Number.isFinite(at)) { malformed++; return; }
    const list = events.get(f.request_id) ?? [];
    list.push({ at, cause });
    events.set(f.request_id, list);
  });
  // Replace docker exec -d acknowledgement with the first process output,
  // not readyz. Keep the same three processes in the disposable container.
  const close = () => { lines.close(); child.stdout.destroy(); child.kill('SIGKILL'); };
  try {
    await once(lines, 'line', { signal: AbortSignal.timeout(15_000) });
  } catch {
    close();
    throw new Error('worker launch not observed');
  }
  return { events, statsBatches, historyBatches, captureBatches, claims, startedAt, close, scheduling,
    status: () => ({ started, malformed, dropped, invalidSchedule, worker_lines: workerLines,
    connected: child.exitCode === null && !child.stdout.destroyed }) };
}

export async function startRole(role: 'control' | 'worker') {
  assert(process.env.GITHUB_ACTIONS === 'true' && process.env.IMAGE_WORKER_FAIRNESS === 'true');
  assert(process.env.IMAGE_WAVE === '64' && process.env.IMAGE_PGSS !== 'true');
  roles(role === 'control' ? ['gateway'] : ['gateway', 'control']);
  const port = role === 'control' ? 18081 : 18083;
  const at = now();
  const args = ['-e', `MTC_LISTEN=127.0.0.1:${port}`,
    ...(role === 'worker' ? ['-e', 'RUST_LOG=info,memeloop_token_center::worker=debug'] : []),
    '-e', 'MTC_RUN_MIGRATIONS_ON_START=false', service, binary, 'serve', '--role', role];
  const source = role === 'worker' ? await observeWorker(args) : undefined;
  if (!source) docker('control', ['exec', '-d', ...args]);
  const launched = now();
  // Do not wait for readyz before issuing the new POSTs. Capture errors here
  // so even a failed readiness check cannot discard an in-flight wave.
  const ready = (async () => {
    let status = 0;
    do {
      const response = await fetch(`http://127.0.0.1:${port}/readyz`,
        { signal: AbortSignal.timeout(2000) }).catch(() => null);
      status = response?.status ?? 0;
      await response?.body?.cancel();
      if (response?.status === 200) {
        roles(role === 'worker' ? ['gateway', 'control', 'worker'] : ['gateway', 'control']);
        evidence({ phase: 'role_ready', role, since_exec_ms: now() - at });
        return true;
      }
      await delay(250);
    } while (now() - at < 60_000);
    evidence({ phase: 'role_ready_timeout', role, last_status: status, since_exec_ms: now() - at });
    return false;
  })().catch(() => false);
  return { at, launched, ready, source };
}

function keys(ids: string[]) {
  assert(ids.length && ids.every(id => uuid.test(id)) && new Set(ids).size === ids.length);
  return `'${ids.join("','")}'`;
}

export async function backlog(pg: Observer, sql: string, ids: string[], keyIds: string[], confirm = false) {
  assert.equal(ids.length, 128);
  const deadline = now() + 60_000;
  for (;;) {
    const rows = await pg.query(sql);
    const waiting = rows.filter(r => r.charged && r.deferred && !r.lifetime
      && !r.events.some(([kind]: string[]) => kind === 'finished' || kind === 'projected'));
    const complete = waiting.length === ids.length && rows.length === ids.length;
    if (complete || confirm || now() >= deadline) {
      evidence({ phase: 'worker_absent', confirm, expected: ids.length, records: rows.length,
        charged_once: rows.filter(r => r.charged).length, pending: waiting.length });
      assert(complete);
      for (const field of ['request_id', 'key_id', 'reservation_id', 'account'])
        assert.equal(new Set(rows.map(r => r[field]).filter(Boolean)).size, ids.length);
      const byId = new Map(rows.map(r => [r.request_id, r]));
      ids.forEach((id, lane) => assert.equal(byId.get(id)?.key_id, keyIds[lane]));
      return byId;
    }
    await delay(500);
  }
}

export function sameSettlement(old: Map<string, Row>, rows: Row[]) {
  const current = new Map(rows.map(r => [r.request_id, r]));
  for (const [id, before] of old) {
    const after = current.get(id);
    assert(after?.charged);
    for (const name of ['tenant', 'key_id', 'account', 'created', 'reservation_id', 'receipt', 'ledger'])
      assert.deepEqual(after[name], before[name]);
    for (const [kind, eventId, eventAt] of before.events)
      assert(after.events.some((e: unknown[]) => e[0] === kind && e[1] === eventId && e[2] === eventAt));
  }
}

// One read-only statement per tick. Event history keys are event IDs, never
// native request IDs. A changed head invalidates any earlier observed ACK.
export function progressSql(ids: string[]) {
  return `SELECT json_build_object('id',t.request_id,'revision',h.head_revision::text,
    'account',t.account_projected_at IS NOT NULL,
    'terminal',t.projected_at IS NOT NULL AND t.statistics_outcome='applied',
    'body',c.projected_at IS NOT NULL AND c.statistics_outcome='session_body',
    'sample_ms',clock.ms,'terminal_at',t.projected_at,'body_at',c.projected_at,
    'body_attempts',c.attempts,
    'body_open',t.projected_at IS NOT NULL AND c.projected_at IS NULL
      AND (c.terminal_lease_expires_at IS NULL OR c.terminal_lease_expires_at <= clock.ms)
      AND (c.lease_expires_at IS NULL OR c.lease_expires_at <= clock.ms OR c.lease_owner='session-body-rebuild'
        OR (c.lease_owner='terminal-v118' AND c.lease_expires_at=9223372036854775807
          AND (c.semantic_snapshot_json IS NOT NULL OR c.semantic_payload_snapshot_json IS NOT NULL))),
    'body_owner',CASE WHEN c.projected_at IS NULL AND c.attempts > 0
      THEN COALESCE(c.terminal_lease_owner,NULLIF(c.lease_owner,'terminal-v118')) END,
    'body_left',COALESCE(c.terminal_lease_expires_at,NULLIF(c.lease_expires_at,9223372036854775807)) - clock.ms,
    'finished',o.finished_event_pending=0 AND e.finished=1,
    'events',e.total,'acked',e.acked,'projected',e.projected,
    'native',h.head_revision>0 AND h.head_revision=h.acknowledged_revision AND h.acknowledged_hash ~ '^[0-9a-fA-F]{64}$',
    'terminal_lease',t.lease_owner IS NOT NULL,
    'account_at',t.account_projected_at,'stats_deadline',t.lease_expires_at,
    'attempts',t.attempts,'completion',t.completed_at,
    'recent',t.status_code BETWEEN 200 AND 399 AND t.error_code='' AND t.completed_at >= clock.ms - 900000,
    'pending',t.projected_at IS NULL,'no_fact',t.statistics_outcome IS NULL,
    'fact_candidate',CASE WHEN t.projected_at IS NULL AND t.statistics_outcome IS NULL
      AND (t.lease_expires_at IS NULL OR t.lease_expires_at <= clock.ms)
      AND t.usage_basis='provider_reported' AND t.status_code BETWEEN 200 AND 399 AND t.error_code=''
      THEN NOT EXISTS (SELECT 1 FROM pending_proxy_settlements ps
        WHERE ps.request_id=t.request_id AND ps.unknown_reason IS NOT NULL)
      AND EXISTS (SELECT 1 FROM usage_reservations u WHERE u.id=t.reservation_id
        AND u.account_id=t.account_id AND u.key_id=t.key_id AND u.status='settled' AND u.actual_micros=t.cost_micros)
      AND NOT EXISTS (SELECT 1 FROM observability_prune_boundaries b
        WHERE b.scope='global' AND b.before_day>t.created_at/86400000)
      ELSE false END,
    'fact',t.statistics_outcome IS NOT DISTINCT FROM 'applied',
    'unavailable',COALESCE(t.lease_expires_at > clock.ms,false),
    'locator_missing',p.id IS NULL,'sync_marker',o.finished_event_pending IS NULL,
    'finish_gate',o.finished_event_pending IS NOT DISTINCT FROM 1 OR p.finished_event_envelope_json IS NOT NULL,
    'archive_gate',p.archive_event_envelope_json IS NOT NULL,
    'handoff',c.projected_at IS NULL AND c.terminal_lease_owner IS NULL
      AND COALESCE(c.lease_owner='terminal-v118' AND c.lease_expires_at=9223372036854775807,false),
    'body_claimed',c.projected_at IS NULL AND COALESCE(
      CASE WHEN c.terminal_lease_owner IS NOT NULL THEN c.terminal_lease_expires_at > clock.ms
        ELSE c.lease_owner ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' AND c.lease_expires_at > clock.ms END,false),
    'body_lease',c.lease_owner IS NOT NULL OR c.terminal_lease_owner IS NOT NULL,
    'coverage',c.lease_owner='semantic-coverage-v2','retiring',c.lease_owner='semantic-raw-retire-v1')
    FROM terminal_projection_outbox t
    JOIN proxy_operational_terminals o USING (request_id,tenant_id,key_id)
    JOIN conversation_projection_outbox c USING (request_id,tenant_id,key_id)
    CROSS JOIN (SELECT floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint AS ms) clock
    LEFT JOIN request_record_locators p ON p.id=t.request_id AND p.created_at=t.created_at
      AND p.tenant_id=t.tenant_id AND p.key_id=t.key_id
    LEFT JOIN request_history_identities h ON h.source='native' AND h.request_id=t.request_id
      AND h.tenant_id=t.tenant_id AND h.key_id=t.key_id AND h.created_at=t.created_at
    CROSS JOIN LATERAL (SELECT count(*) AS total,
        count(*) FILTER (WHERE v.event_kind='finished') AS finished,
        count(*) FILTER (WHERE v.event_kind='projected') AS projected,
        count(*) FILTER (WHERE a.head_revision>0 AND a.head_revision=a.acknowledged_revision
          AND a.acknowledged_hash ~ '^[0-9a-fA-F]{64}$') AS acked
      FROM request_events v LEFT JOIN request_history_identities a
        ON a.source='event' AND a.request_id=v.event_id AND a.tenant_id=v.tenant_id
        AND a.key_id=v.key_id AND a.created_at=v.event_at
      WHERE v.request_id=t.request_id AND v.tenant_id=t.tenant_id AND v.key_id=t.key_id) e
    WHERE t.request_id IN (${keys(ids)});`;
}

function complete(r: Row) {
  return r.account && r.terminal && r.finished && r.body && r.native && r.projected === 2 && r.acked === r.events;
}

// Offsets use the persisted terminal marker, not the JS poll clock.
// maxUnownedDelay is remaining time to a deadline, not time spent asleep.
// A fresh owner can pass body_open; SKIP LOCKED and page selection are invisible.
type BodyTrace = {
  ready?: number; lastZero?: number; firstSeen?: number; retrySeen?: number;
  firstBatch?: number; lastBatch?: number; maxUnownedDelay?: number;
};

type DelayWindow = {
  attempt: number; lastOwned?: number; firstHeld: number; lastHeld: number; due: number;
  clearedBy?: number; openSeen?: number; reclaimedBy?: number;
};

function bodyMeter(source?: Awaited<ReturnType<typeof observeWorker>>) {
  const firstClaim = new Map<string, number>();
  const traces = new Map<string, BodyTrace>();
  const waits = new Map<string, DelayWindow[]>();
  const owned = new Map<string, { attempt: number; ms: number }>();
  const batches = new Map<string, Set<string>>();
  const sampledAttempt = new Map<string, number>();
  let peakLong = 0, peakBatches = 0;
  function sample(rows: Row[]) {
    const owners = new Set<string>();
    let long = 0;
    for (const r of rows) {
      // The pinned worker assigns a 300s deadline using the batch clock.
      // Only use a witnessed first lease. A fast claim between samples is
      // unobserved, not a zero-duration claim. The receipt time is set in
      // the account transaction and is not the transaction commit time.
      if (r.attempts === 1 && r.terminal_lease && Number.isSafeInteger(r.stats_deadline)
        && r.stats_deadline > r.sample_ms && r.stats_deadline <= r.sample_ms + 300_000)
        firstClaim.set(r.id, r.stats_deadline - 300_000);
      if (r.terminal_at == null) continue;
      const trace: BodyTrace = traces.get(r.id) ?? {};
      traces.set(r.id, trace);
      const offset = r.sample_ms - r.terminal_at;
      if (!r.body_attempts) {
        trace.lastZero = offset;
        if (r.body_open) trace.ready ??= offset;
      } else {
        trace.firstSeen ??= offset;
        if (r.body_attempts > 1) trace.retrySeen ??= offset;
      }
      // A retry may be claimed AND completed between polls. Never attribute
      // the previous owner's timestamp to that unseen final attempt.
      if (sampledAttempt.get(r.id) !== r.body_attempts) delete trace.lastBatch;
      // The deadline can be cleared by a wake before it expires. Bracket
      // release with samples, including a reclaim completed between polls.
      const windows = waits.get(r.id) ?? [];
      const prev = windows.at(-1);
      const held = r.body_at == null && !r.body_claimed && r.body_left > 0 && r.body_attempts > 0;
      const due = offset + r.body_left;
      if (prev && (r.body_attempts !== prev.attempt || !held || due !== prev.due)) {
        prev.clearedBy ??= offset;
        if (r.body_attempts > prev.attempt) prev.reclaimedBy ??= offset;
        else if (r.body_open) prev.openSeen ??= offset;
      }
      if (r.body_at != null) continue;
      if (r.body_claimed) owned.set(r.id, { attempt: r.body_attempts, ms: offset });
      if (held) {
        trace.maxUnownedDelay = Math.max(trace.maxUnownedDelay ?? 0, r.body_left);
        if (prev && prev.clearedBy == null) prev.lastHeld = offset;
        else {
          const lease = owned.get(r.id);
          windows.push({ attempt: r.body_attempts, lastOwned: lease?.attempt === r.body_attempts ? lease?.ms : undefined,
            firstHeld: offset, lastHeld: offset, due });
        }
        waits.set(r.id, windows);
      }
      // The worker generates one UUIDv7 immediately BEFORE each batch claim.
      // Its timestamp is not commit/start-of-execution. Fast leases can be
      // missed entirely; observed batch sizes are lower bounds. Never log IDs.
      const owner = r.body_owner;
      if (!uuid.test(owner) || owner[14] !== '7') continue;
      const members = batches.get(owner) ?? new Set<string>();
      members.add(r.id);
      batches.set(owner, members);
      sampledAttempt.set(r.id, r.body_attempts);
      trace.lastBatch = parseInt(owner.slice(0, 13).replace('-', ''), 16) - r.terminal_at;
      if (r.body_attempts === 1) trace.firstBatch ??= trace.lastBatch;
      // Normal leases are 300s; retained-owner retry deadlines can be <=60s.
      // Count long outstanding leases, not executing threads.
      if (r.body_left > 60_000) {
        long++;
        owners.add(owner);
      }
    }
    peakLong = Math.max(peakLong, long);
    peakBatches = Math.max(peakBatches, owners.size);
  }

  function stats(values: number[]) {
    values.sort((a, b) => a - b);
    const n = values.length;
    return n ? { n, p50: values[Math.ceil(n * .5) - 1], p95: values[Math.ceil(n * .95) - 1], max: values.at(-1) }
      : { n: 0 };
  }
  function report(rows: Row[], old: Map<string, Row>) {
    const claims = Array.from(source?.claims.values() ?? []);
    const status = source?.status();
    const statsBatches = source?.statsBatches ?? [];
    const positive = claims.filter(c => c.applied > 0);
    const valid = !!status?.connected && !status.malformed && !status.dropped && statsBatches.length > 0
      && claims.every(c => c.failed || (c.end !== undefined && c.claimed === c.applied))
      && positive.length === statsBatches.length && positive.every(c =>
        positive.filter(p => p.claimed === c.claimed).length === statsBatches.filter(b => b.claimed === c.claimed).length);
    // A single ordered lane cannot start another claim while applying its
    // batch. Use only sizes observed exclusively on that lane. Never infer
    // that an absent start proves a zero-capacity poll.
    const windows = valid ? positive.filter(c => !statsBatches.some(b => b.facts_only && b.claimed === c.claimed))
      .map(c => {
        const inside = claims.filter(p => p.start > c.end! && p.start < c.last!);
        return { from_ms: c.end, to_ms: c.last, ordered: c.claimed, fact_starts: inside.length,
          fact_empty: inside.filter(p => p.claimed === 0).length, fact_errors: inside.filter(p => p.failed).length };
      }) : [];
    evidence({ phase: 'worker_fact_probe', valid, starts: claims.length, empty: claims.filter(c => c.claimed === 0).length,
      failed: claims.filter(c => c.failed).length, windows });
    // A has no scheduling instrumentation. Silence on B is not proof of zero
    // busy ticks. Positive capacity is not a successful claim or projection.
    const baseline = process.env.IMAGE_FACT_SCHEDULING === 'baseline';
    const counters = source?.scheduling;
    const available = process.env.IMAGE_FACT_SCHEDULING === 'notify' && status?.started
      && status.connected && !status.malformed && !status.dropped && !status.invalidSchedule
      && counters && counters.zero_capacity_ticks > 0;
    evidence({ phase: 'worker_fact_scheduling', baseline, missing_evidence: !available,
      zero_capacity_ticks: available ? counters.zero_capacity_ticks : null,
      progress_rechecks: available ? counters.progress_rechecks : null,
      positive_rechecks: available ? counters.positive_rechecks : null });
    for (const batch of source?.statsBatches ?? []) evidence({ phase: 'worker_stats_batch', ...batch });
    for (const batch of source?.historyBatches ?? []) evidence({ phase: 'worker_history_batch', ...batch });
    for (const batch of source?.captureBatches ?? []) evidence({ phase: 'worker_capture_batch', ...batch });
    evidence({ phase: 'worker_body_batches', source_pipe: source?.status(),
      sampled_members: stats([...batches.values()].map(ids => ids.size)),
      peak_long_leases: peakLong, peak_simultaneous_long_batches: peakBatches });
    for (const group of ['old', 'live']) {
      const projected = rows.filter(r => old.has(r.id) === (group === 'old') && r.terminal && r.body);
      const sampled = projected.filter(r => firstClaim.has(r.id) && Number.isSafeInteger(r.account_at));
      evidence({ phase: 'worker_receipt_wait', group, projected: projected.length,
        first_claim_observed: sampled.length,
        ...(source && group === 'old' ? {
          completed_to_exec_ms: stats(sampled.map(r => source.startedAt - r.completion)),
          exec_to_claim_clock_ms: stats(sampled.map(r => firstClaim.get(r.id)! - source.startedAt)),
        } : {}),
        completed_to_claim_clock_ms: stats(sampled.map(r => firstClaim.get(r.id)! - r.completion)),
        claim_clock_to_account_ms: stats(sampled.map(r => r.account_at - firstClaim.get(r.id)!)) });
      const causes = new Map<string, number>();
      let withEvents = 0;
      for (const r of projected) {
        const events = (source?.events.get(r.id) ?? []).map(e => ({ ms: e.at - r.terminal_at, cause: e.cause }));
        if (events.length) withEvents++;
        for (const cause of new Set(events.map(e => e.cause))) causes.set(cause, (causes.get(cause) ?? 0) + 1);
        const delays = waits.get(r.id);
        // Keep source observations independent of the SQL deadline: even a
        // failed bind can be superseded before the owner-fenced update.
        if (delays) evidence({ phase: 'worker_body_delay', group, attempts: r.body_attempts,
          terminal_to_body_ms: r.body_at - r.terminal_at, source_offsets_ms: events, delay_offsets_ms: delays });
      }
      const paired = projected
        .map(r => ({ ms: r.body_at - r.terminal_at, attempts: r.body_attempts, ...traces.get(r.id) }))
        .sort((a, b) => a.ms - b.ms);
      const ready = paired.filter(p => p.ready != null && p.firstSeen != null);
      const issued = paired.filter(p => p.firstBatch != null);
      const final = paired.filter(p => p.lastBatch != null);
      evidence({ phase: 'worker_body_segments', group, projected: paired.length,
        requests_with_source_event: withEvents, requests_by_source_cause: Object.fromEntries(causes),
        attempts: stats(paired.map(p => p.attempts)),
        extra_claims: paired.reduce((sum, p) => sum + Math.max(0, p.attempts - 1), 0),
        once_ms: stats(paired.filter(p => p.attempts === 1).map(p => p.ms)),
        retried_ms: stats(paired.filter(p => p.attempts > 1).map(p => p.ms)),
        max_unowned_remaining_ms: stats(paired.flatMap(p => p.maxUnownedDelay ?? [])),
        // Bracket the transition to a visible claim from first sampled
        // readiness. Rows already claimed at first sight are not zero waits.
        ready_to_last_zero_ms: stats(ready.map(p => p.lastZero! - p.ready!)),
        ready_to_first_seen_ms: stats(ready.map(p => p.firstSeen! - p.ready!)),
        terminal_to_first_batch_ms: stats(issued.map(p => p.firstBatch!)),
        first_batch_to_body_ms: stats(issued.map(p => p.ms - p.firstBatch!)),
        first_to_last_batch_retry_ms: stats(final.filter(p => p.attempts > 1 && p.firstBatch != null)
          .map(p => p.lastBatch! - p.firstBatch!)),
        last_batch_to_body_ms: stats(final.map(p => p.ms - p.lastBatch!)),
        // Nearest-rank P95 through max. Absent markers were not sampled.
        tail_offsets_ms: paired.slice(Math.ceil(paired.length * .95) - 1) });
    }
  }
  return { sample, report };
}

export function monitor(old: Map<string, Row>, at: number, source?: Awaited<ReturnType<typeof observeWorker>>) {
  const finished = new Map<string, number>();
  const last = new Map<string, string>();
  const bodies = bodyMeter(source);
  // Track only states actually observed in the existing snapshots. A request
  // can appear in both sets; neither count is a cursor rollback count.
  const missingStats = new Set<string>(), awaitingNotice = new Set<string>();
  const missingAgain = new Set<string>(), noticeAgain = new Set<string>();
  type Observation = {
    attempts: number; since: number; headFactOnce: boolean;
    ackHead?: { ticks: number; since: number };
  };
  let prior = new Map<string, Observation>();
  return {
    finished,
    observedOverlap: false,
    tick(rows: Row[], checkpoint = 'drain') {
      const observed = now();
      assert.equal(new Set(rows.map(r => r.id)).size, rows.length);
      bodies.sample(rows);
      if (checkpoint === 'end_of_drain') bodies.report(rows, old);
      // The default ordered worker probes 2 * 32 recent rows before filtering
      // leases and events. Rank only the complete fixture, not a partial wave.
      // This is the observed head, not the worker's in-memory retry cursor.
      const head = rows.length === 192 ? new Set(rows.filter(r => r.pending)
        .sort((a, b) => b.completion - a.completion || (a.id < b.id ? 1 : a.id > b.id ? -1 : 0))
        .slice(0, 64).map(r => r.id)) : null;
      const next = new Map<string, Observation>();
      for (const row of rows) if (row.finished && !finished.has(row.id)) finished.set(row.id, observed);
      let bothInProgress = true;
      for (const [group, target] of [['old', 128], ['live', 64]] as const) {
        const batch = rows.filter(r => old.has(r.id) === (group === 'old'));
        const counts = Object.fromEntries(['account', 'finished', 'terminal', 'body', 'native',
          'terminal_lease', 'body_lease', 'coverage', 'retiring'].map(name => [name, batch.filter(r => r[name]).length]));
        const projected = batch.filter(r => r.terminal && r.body).length;
        bothInProgress &&= projected > 0 && projected < batch.length;
        const waiting = batch.filter(r => r.pending);
        for (const r of waiting) {
          if (!r.account) continue;
          if (r.no_fact) {
            missingStats.add(r.id);
            if (r.attempts > 1) missingAgain.add(r.id);
          } else if (r.fact) {
            awaitingNotice.add(r.id);
            if (r.attempts > 1) noticeAgain.add(r.id);
          }
        }
        if (checkpoint === 'end_of_drain') {
          const count = (ids: Set<string>) => batch.filter(r => ids.has(r.id)).length;
          const claims = batch.map(r => Number(r.attempts));
          evidence({ phase: 'worker_observed_pending', group, observed: batch.length,
            before_fact: count(missingStats), before_fact_retry: count(missingAgain),
            after_fact: count(awaitingNotice), after_fact_retry: count(noticeAgain),
            terminal_attempts: claims.reduce((sum, n) => sum + n, 0),
            max_attempts: claims.length ? Math.max(...claims) : null });
        }
        // A fresh owner can claim an expired lease. Visible predicates do not
        // prove the row was unlocked, or that the worker scanned this page.
        const open = waiting.filter(r => r.recent && !r.locator_missing && !r.finish_gate && !r.archive_gate
          && !r.unavailable && (r.no_fact || (r.fact && r.account)));
        const ackBucket = () => ({ open: 0, head: head ? { count: 0, same: 0, max_ticks: 0, max_ms: 0 } : null });
        const ackOnce = ackBucket(), ackRetry = ackBucket();
        let unchanged = 0, sameHeadFactOnce = 0, longest = 0;
        for (const r of open) {
          const priorRow = prior.get(r.id);
          const prev = priorRow?.attempts === r.attempts ? priorRow : undefined;
          const headFactOnce = head?.has(r.id) === true && r.fact && r.attempts === 1;
          let since = observed;
          if (prev) {
            unchanged++;
            since = prev.since;
            longest = Math.max(longest, observed - since);
            if (headFactOnce && prev.headFactOnce) sameHeadFactOnce++;
          }
          const current: Observation = { attempts: r.attempts, since, headFactOnce };
          if (r.account && r.no_fact && r.attempts > 0) {
            const bucket = r.attempts === 1 ? ackOnce : ackRetry;
            bucket.open++;
            // Consecutive samples of this exact ID at the head, not worker polls.
            if (bucket.head && head?.has(r.id)) {
              const lastHead = prev?.ackHead;
              current.ackHead = { ticks: (lastHead?.ticks ?? 0) + 1, since: lastHead?.since ?? observed };
              bucket.head.count++;
              if (lastHead) bucket.head.same++;
              bucket.head.max_ticks = Math.max(bucket.head.max_ticks, current.ackHead.ticks);
              bucket.head.max_ms = Math.max(bucket.head.max_ms, observed - current.ackHead.since);
            }
          }
          next.set(r.id, current);
        }
        const queue = {
          // Visible eligibility only: this snapshot cannot see SKIP LOCKED or the private scan cursor.
          fact_candidates: waiting.filter(r => r.fact_candidate).length,
          fact_behind_events: waiting.filter(r => r.fact_candidate && (r.finish_gate || r.archive_gate)).length,
          full_scope: head !== null,
          missing: waiting.filter(r => r.locator_missing).length,
          sync_marker: waiting.filter(r => r.sync_marker).length,
          finish_gate: waiting.filter(r => r.finish_gate).length,
          archive_gate: waiting.filter(r => r.archive_gate).length,
          unexpired: waiting.filter(r => r.unavailable).length,
          open: open.length, open_head: head ? open.filter(r => head.has(r.id)).length : null,
          first: open.filter(r => r.attempts === 0 && r.no_fact).length,
          fact_once: open.filter(r => r.fact && r.attempts === 1).length,
          fact_retry: open.filter(r => r.fact && r.attempts > 1).length,
          account_without_fact: open.filter(r => r.account && r.no_fact).length,
          account_without_fact_once: ackOnce, account_without_fact_retry: ackRetry,
          same_open_attempts: unchanged, max_same_open_observed_ms: longest,
          same_head_fact_once: head ? sameHeadFactOnce : null,
          handoff: batch.filter(r => r.handoff).length, body_claimed: batch.filter(r => r.body_claimed).length,
          body_open_first: batch.filter(r => r.body_open && r.body_attempts === 0).length,
          body_open_retry: batch.filter(r => r.body_open && r.body_attempts > 0).length,
          body_unowned_delay: batch.filter(r => r.terminal && !r.body && !r.body_claimed && r.body_left > 0).length,
          body_long_leases: batch.filter(r => r.body_claimed && r.body_left > 60_000).length,
        };
        const state = { observed: batch.length, projected, ...counts, queue, event_heads: batch.reduce((n,r) => n+r.events, 0),
          event_acks: batch.reduce((n,r) => n+r.acked, 0), complete: batch.filter(complete).length };
        const fingerprint = JSON.stringify(state);
        if (checkpoint !== 'drain' || last.get(group) !== fingerprint)
          evidence({ phase: 'worker_progress', checkpoint, group, target, since_worker_ms: observed - at,
            sample_from_exec_ms: source && batch.length ? batch[0]!.sample_ms - source.startedAt : null, ...state });
        last.set(group, fingerprint);
      }
      prior = next;
      this.observedOverlap ||= bothInProgress;
      return rows.filter(complete);
    },
  };
}

// Use persisted projection timestamps, not polling order. A fully sequential
// drain proves liveness but does not prove concurrent progress of both cohorts.
export function fairness(old: Map<string, Row>, rows: Row[]) {
  const overlap = (stage: 'terminal_ms' | 'body_ms' | 'both') => {
    const times = (backlog: boolean) => rows.filter(r => old.has(r.request_id) === backlog)
      .map(r => r.created + (stage === 'both' ? Math.max(r.terminal_ms, r.body_ms) : r[stage]));
    const a = times(true), b = times(false);
    const oldBeforeLiveDone = a.filter(t => t < Math.max(...b)).length;
    const liveBeforeOldDone = b.filter(t => t < Math.max(...a)).length;
    evidence({ phase: 'worker_overlap', stage, old_before_live_done: oldBeforeLiveDone,
      live_before_old_done: liveBeforeOldDone, first_live_minus_first_old_ms: Math.min(...b) - Math.min(...a),
      last_live_minus_last_old_ms: Math.max(...b) - Math.max(...a) });
    return oldBeforeLiveDone > 0 && liveBeforeOldDone > 0;
  };
  overlap('terminal_ms');
  overlap('body_ms');
  return overlap('both');
}

// Match every emitted event as well as every request, including the exact
// version/hash from the matching PG receipt. Never select snapshot contents.
export async function history(pg: Observer, rows: Row[], checkpoint: string) {
  const expected = new Map<string, unknown[]>();
  const add = (id: string, identity: unknown[]) => {
    assert(!expected.has(id));
    expected.set(id, identity);
  };
  for (const r of rows) {
    add(r.request_id, ['native', r.tenant, r.key_id, String(r.created), r.head, r.hash]);
    for (const [, id, at] of r.events) add(id, ['event', r.tenant, r.key_id, String(at)]);
  }
  const ids = [...expected.keys()];
  let checked = 0;
  // Keep ClickHouse's query text and the observer's result buffers bounded.
  for (let i = 0; i < ids.length; i += 256) {
    const page = ids.slice(i, i + 256);
    const scope = `request_id IN (${keys(page)}) AND source IN ('native','event')`;
    const receipts = await pg.query(`SELECT json_build_object('id',request_id,'source',source,
      'tenant',tenant_id,'key',key_id,'ts',created_at::text,'rev',head_revision::text,'hash',acknowledged_hash)
      FROM request_history_identities WHERE ${scope} AND head_revision>0 AND head_revision=acknowledged_revision
      AND acknowledged_hash ~ '^[0-9a-fA-F]{64}$' AND (SELECT mode FROM request_history_state WHERE id=1)='clickhouse'
      ORDER BY request_id;`);
    assert.equal(receipts.length, page.length);
    assert.deepEqual(new Set(receipts.map(r => r.id)), new Set(page));
    for (const r of receipts) {
      const identity = [r.source, r.tenant, r.key, r.ts];
      if (r.source === 'native') identity.push(r.rev, r.hash);
      assert.deepEqual(identity, expected.get(r.id));
    }
    const ch = await fetch('http://127.0.0.1:8123/', { method: 'POST', signal: AbortSignal.timeout(5000),
      body: `SELECT toString(request_id) AS id,source,toString(tenant_id) AS tenant,toString(key_id) AS key,
        toString(created_at) AS ts,toString(revision) AS rev,snapshot_hash AS hash
        FROM request_history_v1 FINAL WHERE deleted=0 AND ${scope} ORDER BY id FORMAT JSONEachRow` });
    assert.equal(ch.status, 200);
    assert.deepEqual((await ch.text()).trim().split('\n').filter(Boolean).map(line => JSON.parse(line)), receipts);
    checked += receipts.length;
  }
  evidence({ phase: 'worker_history_final', checkpoint, native: rows.length, events: checked - rows.length });
}

export function verifyFinal(rows: Row[], old: Map<string, Row>, checkpoint: string) {
  roles(['gateway', 'control', 'worker']);
  assert.equal(rows.length, 192);
  assert.equal(new Set(rows.map(r => r.account)).size, rows.length);
  sameSettlement(old, rows);
  for (const r of rows) {
    assert(r.charged && r.account_ack && r.lifetime === 2 && r.archive_clear && r.free);
    for (const [kind, count] of [['started', 1], ['finished', 1], ['projected', 2]])
      assert.equal(r.events.filter(([name]: string[]) => name === kind).length, count);
  }
  evidence({ phase: 'worker_verified', checkpoint, charged_once: rows.length,
    usd_micros: rows.length * 2, finished: rows.length, projected: rows.length * 2,
    account_acks: rows.length, leases_clear: rows.length, unchanged_backlog_receipts: old.size });
}
