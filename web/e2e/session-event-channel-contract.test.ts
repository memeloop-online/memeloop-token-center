import assert from 'node:assert/strict';
import test from 'node:test';
import type { RequestEvent } from '../src/types.js';
import { SessionEventChannel } from '../src/operator/sessionEventChannel.js';
import { drainSessionEventIdentities, mergeIncrementalSessionSummaries, planSessionListRefresh, readSessionListRefresh, type SessionIdentity } from '../src/operator/sessionRefresh.js';
import { RequestRefreshBatch } from '../src/operator/traffic/requestRefresh.js';

function event(requestId: string): RequestEvent {
  return {
    event_id: requestId, event_at: 1, event_kind: 'finished', request_id: requestId,
    key_id: 'key', created_at: 1, protocol: 'openai', model: 'model', status_code: 200,
    completed_at: 1, duration_ms: 1, input_tokens: 1, output_tokens: 1, cost: '0',
    error_code: null, archive_state: 'pending',
  };
}

function fakeClock() {
  let now = 0; let id = 0;
  const timers = new Map<number, { at: number; run: () => void }>();
  return {
    schedule(run: () => void, delay: number) { timers.set(++id, { at: now + delay, run }); return id; },
    cancel(timer: number) { timers.delete(timer); },
    advance(milliseconds: number) {
      now += milliseconds;
      for (const [timerId, timer] of [...timers]) if (timer.at <= now) { timers.delete(timerId); timer.run(); }
    },
  };
}

test('sessions refresh every five minutes even without SSE and stop when paused or unmounted', () => {
  const time = fakeClock();
  const channel = new SessionEventChannel(time);
  const unsubscribe = channel.subscribe(() => {});
  time.advance(299_999);
  assert.equal(channel.snapshot(), 0);
  time.advance(1);
  time.advance(300_000);
  assert.equal(channel.snapshot(), 2);
  channel.setCadence(300_000, true);
  time.advance(300_000);
  assert.equal(channel.snapshot(), 2);
  channel.setCadence(5_000, false);
  time.advance(5_000);
  assert.equal(channel.snapshot(), 3);
  unsubscribe();
  time.advance(5_000);
  assert.equal(channel.snapshot(), 3);
});

test('session event channel drops unobserved SSE and isolates request-route rendering', () => {
  const time = fakeClock();
  const channel = new SessionEventChannel(time);
  channel.setCadence(0, false);
  for (let index = 0; index < 1_000; index += 1) channel.publish(event(`unmounted-${index}`));
  assert.equal(channel.snapshot(), 0);
  assert.equal(channel.eventKeyIds.current.size, 0);

  let renders = 0;
  const unsubscribe = channel.subscribe(() => { renders += 1; });
  channel.publish(event('mounted'));
  assert.equal(renders, 0, 'a mounted channel still batches its notification');
  time.advance(500);
  assert.equal(renders, 1);
  assert.equal(channel.eventKeyIds.current.size, 1);
  for (let index = 0; index < 3_000; index += 1) channel.publish(event(`bounded-${index}`));
  assert.equal(channel.eventKeyIds.current.size, 2_000, 'the mounted queue retains a bounded recent window under load');
  assert.equal(channel.overflowed.current, true, 'queue truncation is explicit so Sessions can refresh selected detail authoritatively');
  unsubscribe();
  channel.publish(event('after-unmount'));
  assert.equal(renders, 1);
  assert.equal(channel.eventKeyIds.current.size, 0);
  assert.equal(channel.overflowed.current, false);
});

test('a high-frequency fake SSE stream does not render Requests outside its five-second batch', () => {
  const time = fakeClock();
  const sessionChannel = new SessionEventChannel(time);
  sessionChannel.setCadence(5_000, false);
  let sessionRenders = 0;
  let requestRenders = 0;
  const unmountSessions = sessionChannel.subscribe(() => { sessionRenders += 1; });
  const requestBatch = new RequestRefreshBatch(5_000, time, () => { requestRenders += 1; });
  const streamEvent = (value: RequestEvent) => {
    // This is the same split fan-out as useOperatorRequestStream: Sessions
    // sees the prompt channel; Requests only sees the five-second batch.
    sessionChannel.publish(value);
    requestBatch.enqueue(value);
  };

  for (let index = 0; index < 1_000; index += 1) streamEvent(event(`burst-${index}`));
  assert.equal(sessionRenders, 0, 'Sessions has no per-SSE render subscription');
  assert.equal(requestRenders, 0, 'Requests has no per-SSE render subscription');
  time.advance(4_999);
  assert.equal(sessionRenders, 0);
  assert.equal(requestRenders, 0);
  time.advance(1);
  assert.equal(sessionRenders, 1, 'all session identities publish in one five-second render');
  assert.equal(requestRenders, 1, 'all burst events coalesce into one Requests render');

  unmountSessions();
  streamEvent(event('after-session-unmount'));
  assert.equal(sessionChannel.eventKeyIds.current.size, 0, 'unmounted Sessions retains no stream queue');
  requestBatch.dispose();
});


test('fixed active lifecycle batches execute bounded list and summary reads', async () => {
  const time = fakeClock();
  const channel = new SessionEventChannel(time);
  channel.setCadence(0, false);
  type Row = SessionIdentity & { last_activity_at: number };
  let current: Row[] = [];
  let serverRows: Row[] = [];
  let pending: Promise<boolean> | undefined;
  const reads: Array<'list' | 'summary'> = [];
  const unsubscribe = channel.subscribe(() => {
    const plan = planSessionListRefresh({
      events: drainSessionEventIdentities(channel.eventKeyIds.current), current,
      filters: { state: 'active', q: '', model: '', keyId: 'key' },
      firstPageSize: current.length, firstPageLimit: 50,
    });
    // Use the production executor, not a test implementation of read choice.
    // If a new-member first read becomes summary, the real merge requests a
    // list too, and the per-batch one-call assertion below fails.
    pending = readSessionListRefresh(plan, {
      list: async () => { reads.push('list'); current = [...serverRows]; return true; },
      summaries: async identities => {
        reads.push('summary');
        return { sessions: serverRows.filter(row => identities.some(id => id.key_id === row.key_id && id.session_id === row.session_id)) };
      },
      applySummaries: response => {
        const merged = mergeIncrementalSessionSummaries({ current, updates: response.sessions, requested: plan.identities,
          firstPageSize: current.length, firstPageLimit: 50, loadedOlder: false, serverHasMore: false });
        if (merged.requiresFullReload) return false;
        current = merged.sessions;
        return true;
      },
    });
  });
  const confirmed = { key_id: 'key', session_id: 'session', last_activity_at: 1 };
  const unlinked = { key_id: 'key', session_id: 'unlinked:key', last_activity_at: 2 };
  const publish = (requestId: string, kind: RequestEvent['event_kind'], linked: boolean) => channel.publish({
    ...event(requestId), event_id: `${requestId}-${kind}`, event_kind: kind,
    status_code: kind === 'started' ? null : 200,
    session_context: { association: linked ? 'confirmed' : 'unlinked', session_id: linked ? 'session' : null,
      session_name: null, task_kind: null, agent_id: null, semantics_source: null },
  });
  const flush = async (before: number) => {
    time.advance(499);
    assert.equal(reads.length, before, 'events do not cause a read before the shared cadence');
    time.advance(1);
    assert.ok(pending, 'the shared channel must invoke the production read path');
    assert.equal(await pending, true);
    pending = undefined;
    assert.equal(reads.length, before + 1, 'this defined batch executes exactly one read callback');
    assert.equal(channel.eventKeyIds.current.size, 0);
  };
  serverRows = [confirmed];
  publish('confirmed-0', 'started', true);
  publish('confirmed-1', 'started', true);
  await flush(0);
  serverRows = [unlinked, confirmed];
  publish('unlinked-0', 'started', false);
  publish('unlinked-1', 'started', false);
  await flush(1);
  publish('confirmed-0', 'started', true);
  publish('unlinked-0', 'started', false);
  await flush(2);
  publish('confirmed-0', 'archive_bound', true);
  publish('unlinked-0', 'archive_bound', false);
  await flush(3);
  serverRows = [];
  for (const linked of [true, false]) {
    for (const kind of ['finished', 'projected'] as const) publish(linked ? 'confirmed-0' : 'unlinked-0', kind, linked);
  }
  await flush(4);
  publish('confirmed-0', 'archive_bound', true);
  publish('unlinked-0', 'archive_bound', false);
  await flush(5);
  assert.deepEqual(reads, ['list', 'list', 'summary', 'summary', 'list', 'summary']);
  assert.ok(reads.length <= 6);
  assert.ok(reads.filter(kind => kind === 'summary').length <= 4);
  assert.equal(channel.snapshot(), 6);
  assert.deepEqual(current, []);
  unsubscribe();
});
