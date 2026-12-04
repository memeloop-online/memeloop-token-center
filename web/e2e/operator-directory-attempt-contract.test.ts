import assert from 'node:assert/strict';
import test from 'node:test';
import { DirectoryAttemptBridge } from '../src/operator/hooks/directoryAttemptBridge.js';

test('directory read begins concurrently but cannot publish before authorization', async () => {
  const bridge = new DirectoryAttemptBridge<string[]>();
  let calls = 0;
  bridge.start('first', async () => { calls += 1; return ['menu']; });
  await Promise.resolve();
  assert.equal(calls, 1);
  assert.equal(bridge.take('first'), undefined);
  bridge.authorize('other');
  assert.equal(bridge.take('first'), undefined);
  bridge.authorize('first');
  assert.deepEqual(await bridge.take('first'), ['menu']);
  assert.equal(bridge.take('first'), undefined);
  assert.equal(calls, 1);
});

test('directory rejection is retained independently from identity validation', async () => {
  const bridge = new DirectoryAttemptBridge<string>();
  bridge.start('first', async () => { throw new Error('directory denied'); });
  await Promise.resolve();
  bridge.authorize('first');
  await assert.rejects(bridge.take('first')!, /directory denied/);
  assert.equal(bridge.take('first'), undefined);
});

test('replacement and revocation isolate late responses even if transport ignores abort', async () => {
  const bridge = new DirectoryAttemptBridge<string>();
  let finish!: (value: string) => void;
  let oldSignal!: AbortSignal;
  bridge.start('old', signal => { oldSignal = signal; return new Promise(resolve => { finish = resolve; }); });
  await Promise.resolve();
  bridge.start('new', async () => 'new menu');
  assert.equal(oldSignal.aborted, true);
  finish('old menu');
  bridge.authorize('old');
  assert.equal(bridge.take('old'), undefined);
  bridge.authorize('new');
  assert.equal(await bridge.take('new'), 'new menu');
  bridge.start('revoked', async () => 'hidden');
  bridge.discard();
  bridge.authorize('revoked');
  assert.equal(bridge.take('revoked'), undefined);
});

test('taken responses cannot escape cancellation or reuse of the same caller key', async () => {
  for (const replacement of [false, true]) {
    const bridge = new DirectoryAttemptBridge<string>();
    let finish!: (value: string) => void;
    bridge.start('same', () => new Promise(resolve => { finish = resolve; }));
    await Promise.resolve();
    bridge.authorize('same');
    const taken = bridge.take('same')!;
    const rejected = assert.rejects(taken, { name: 'AbortError' });
    if (replacement) bridge.start('same', async () => 'new generation');
    else bridge.discard();
    finish('late old menu');
    await rejected;
    if (replacement) {
      bridge.authorize('same');
      assert.equal(await bridge.take('same'), 'new generation');
    }
  }
});

test('revocation wins over an already-resolved but not yet delivered result', async () => {
  const bridge = new DirectoryAttemptBridge<string>();
  bridge.start('identity', async () => 'menu');
  await Promise.resolve();
  await Promise.resolve();
  bridge.authorize('identity');
  const taken = bridge.take('identity')!;
  bridge.discard();
  await assert.rejects(taken, { name: 'AbortError' });
});
