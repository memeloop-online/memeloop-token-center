/** Two single-shot operator writes, independent of the readers and the 64 billed requests. */
import assert from 'node:assert/strict';
import { evidence, HttpFailure, keyPolicy, object, prepareImageRoute, segment } from './image-contract.ts';
import type { startLiveReads } from './live-reads.ts';

type Trigger = 'first_stats' | 'first_settlement';
type Overlap = ReturnType<typeof startLiveReads>['overlap'];

export async function prepareLiveCredentials() {
  // Provision only a private route before measurement. No key, request history or model call.
  const { http, tenant, model, route } = await prepareImageRoute();
  const policy = { ...keyPolicy, enforcement_mode: 'prepaid', daily_budget: '3', weekly_budget: '7', lifetime_budget: '11' };
  const keys = new Set<string>(), accounts = new Set<string>();
  const samples: { trigger: Trigger; start: number; end: number; queued_ms: number; create_ms: number; readback_ms: number;
    stats_reads: number; session_reads: number }[] = [];
  let pending = Promise.resolve(), stopped = false, failed = false;

  function submit(trigger: Trigger, overlap: Overlap) {
    const queued = performance.now(), triggered_at = Date.now();
    // No timer, retry or concurrent POST. Never launch queued work after the wave.
    pending = pending.then(async () => {
      if (stopped || failed) return;
      const principal = `${tenant}-${trigger}`;
      const body = { tenant_external_id: tenant, principal_external_id: principal, alias: principal,
        currency: 'USD', initial_balance: '100', creation_source: 'manual', route_ids: [route.id], policy };
      let stage = 'create';
      let create_ms: number | undefined;
      try {
        // Preserve dispatch evidence on failure, outside the measured POST.
        evidence({ phase: 'wave_credential_start', trigger, triggered_at, dispatch_at: Date.now() });
        const during = overlap();
        const start = Date.now(), began = performance.now();
        const response = await http.request('/internal/v1/keys', 'POST', body, undefined, 15_000, principal);
        const end = Date.now(), issuedAt = performance.now();
        create_ms = issuedAt - began;
        const reads = during();
        const issued = object(response.raw);
        assert(response.status === 201 && typeof issued.key === 'string' && issued.key.length > 0
          && issued.key_id && issued.account_id && issued.credential_generation === 1
          && !keys.has(issued.key_id) && !accounts.has(issued.account_id));
        keys.add(issued.key_id); accounts.add(issued.account_id);

        stage = 'identity';
        // Do not filter by returned key_id: a second issuance must also be visible.
        const params = new URLSearchParams({ tenant_external_id: tenant, principal_external_id: principal, limit: '2' });
        const list = await http.request(`/internal/v1/keys?${params}`, 'GET', undefined, undefined, 5000);
        const rows = JSON.parse(list.raw.toString('utf8'));
        assert(list.status === 200 && Array.isArray(rows) && rows.length === 1);
        const row = rows[0];
        assert(row.tenant_external_id === tenant && row.principal_external_id === principal
          && row.key_id === issued.key_id && row.account_id === issued.account_id
          && row.status === 'active' && row.creation_source === 'manual' && row.policy.enforcement_mode === 'prepaid');
        const read = async (path: string, token?: string) => {
          const response = await http.request(path, 'GET', undefined, token, 5000);
          assert(response.status === 200);
          return object(response.raw);
        };
        stage = 'limits';
        const limits = await read('/self/v1/key/limits', issued.key);
        assert(limits.key_id === issued.key_id && limits.currency === body.currency
          && limits.available_balance === body.initial_balance && limits.reserved_balance === '0'
          && limits.rpm.remaining === policy.requests_per_minute && limits.tpm.remaining === policy.tokens_per_minute
          && limits.concurrency.remaining === policy.max_concurrency);
        for (const name of ['daily_budget', 'weekly_budget', 'lifetime_budget'] as const) {
          const budget = limits[name];
          assert(budget.limit === policy[name] && budget.remaining === policy[name]
            && budget.settled === '0' && budget.reserved === '0');
        }
        stage = 'routing';
        const routing = await read(`/internal/v1/keys/${segment(issued.key_id)}/routing?tenant_external_id=${tenant}`);
        assert(routing.key_id === issued.key_id);
        assert.deepEqual(routing.route_ids, body.route_ids);
        assert.deepEqual(routing.route_group_ids, []);
        assert.deepEqual(routing.effective_route_ids, body.route_ids);
        stage = 'authorization';
        const models = await read('/v1/models', issued.key);
        assert(Array.isArray(models.data) && models.data.length === 1 && models.data[0].id === model);
        samples.push({ trigger, start, end, queued_ms: began - queued, create_ms, ...reads,
          readback_ms: performance.now() - issuedAt });
      } catch (error) {
        failed = true;
        evidence({ phase: 'wave_credential_failure', trigger, stage, create_ms, elapsed_ms: performance.now() - queued,
          status: error instanceof HttpFailure ? error.status : undefined });
      }
    });
  }
  function stop() { stopped = true; return pending; }
  async function verify(settledAt: number[]) {
    await stop();
    assert(settledAt.every(Number.isSafeInteger));
    let withStats = false, withSettlements = false;
    for (const { start, end, ...sample } of samples) {
      // Same-host wall-clock marks, not commit times. Exclude clock-tick ties.
      const marks = settledAt.filter(t => t > start && t < end).length;
      const next = settledAt.filter(t => t > start);
      if (sample.trigger === 'first_stats') withStats = sample.stats_reads > 0;
      if (sample.trigger === 'first_settlement') withSettlements = marks > 0;
      evidence({ phase: 'wave_credential', ...sample, unique: true, limits: true, authorized: true,
        start, end, settlement_marks_during_create: marks, next_mark_ms: next.length ? Math.min(...next) - start : null });
    }
    const created = !failed && samples.length === 2 && keys.size === 2 && accounts.size === 2;
    evidence({ phase: 'wave_credential_coverage', created, withStats, withSettlements });
    assert(created, 'incomplete live credential creation');
    assert(withStats && withSettlements, 'missing credential pressure overlap');
  }
  // Pace only the observer, after all first-key checks. Never pad either POST.
  function settlementWindowMs() {
    if (failed || stopped || samples.length !== 1 || samples[0]!.trigger !== 'first_stats') return;
    return Math.max(60, Math.min(200, Math.ceil(samples[0]!.create_ms)));
  }
  return { submit, stop, verify, settlementWindowMs };
}
