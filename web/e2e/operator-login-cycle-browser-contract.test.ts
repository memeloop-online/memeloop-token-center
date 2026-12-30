import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createServer } from 'vite';
import { localChromiumExecutable } from './support/browser-executable.js';
declare global {
  interface Window {
    loginCycleFixture: {
      calls: number;
      directories: string[];
      writeCalls: number;
      read: () => Promise<unknown>;
      write: () => Promise<unknown>;
      previousWrite: () => Promise<unknown>;
      mismatchedPages: boolean;
      publishedCounts: number[];
      pageCalls: Array<{ cursor: string | null; authorization: boolean; signal: AbortSignal | null }>;
      release: (status: number) => void;
      previousRelease: (status: number) => void;
      invoke: (action: 'refresh' | 'logout' | 'remount' | 'replace') => void;
      state: { sessionKey: string; validated: boolean; status: string; cycle?: string; tenant: string; count: number };
    };
  }
}

test('cookie session discovery commits all 101 tenants only after the last page and rejects a late page after logout', { timeout: 120_000 }, async context => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required for operator session ownership');
    return context.skip('Chromium runtime required');
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const fixturePort = address.port;
  const browser = await chromium.launch({ executablePath, headless: true });
  try {
    const expiring = await browser.newPage();
    await expiring.goto(`http://127.0.0.1:${fixturePort}/e2e/fixtures/operator-login-cycle.html?access=bound`);
    await expiring.waitForFunction(() => window.loginCycleFixture.state.status === 'ready');
    const race = await expiring.evaluate(async () => {
      const fixture = window.loginCycleFixture;
      const original = window.fetch;
      let checks = 0;
      let release!: () => void;
      const delayed = new Promise<void>(resolve => { release = resolve; });
      window.fetch = async (input, init) => {
        if (input === '/internal/v1/providers') return new Response(null, { status: 401 });
        if (input === '/operator/auth/session') {
          if (++checks > 1) return new Response(null, { status: 401 });
          const stale = await original(input, init);
          await delayed;
          return stale;
        }
        return original(input, init);
      };
      window.dispatchEvent(new Event('focus'));
      const write = fixture.write().then(() => 'sent', () => 'blocked');
      const rejected = await Promise.allSettled([fixture.read(), fixture.read()]);
      const before = checks;
      release();
      const outcome = await write;
      return { before, checks, outcome, writes: fixture.writeCalls, reads: rejected.map(result => result.status) };
    });
    assert.deepEqual(race, { before: 1, checks: 2, outcome: 'blocked', writes: 0, reads: ['rejected', 'rejected'] });
    await expiring.waitForFunction(() => window.loginCycleFixture.state.status === 'disconnected');
    await expiring.close();
    for (const access of ['bound', 'global', 'unknown', 'managed', 'manual']) {
      const page = await browser.newPage();
      await page.addInitScript(() => localStorage.setItem('mtc.operator.tenant.v1', 'stale'));
      await page.goto(`http://127.0.0.1:${fixturePort}/e2e/fixtures/operator-login-cycle.html?access=${access}`);
      await page.waitForFunction(() => window.loginCycleFixture.state.status === 'ready');
      const result = await page.evaluate(() => {
        const { state, directories } = window.loginCycleFixture;
        return { tenant: state.tenant, count: state.count, directories };
      });
      assert.deepEqual(result, {
        tenant: access === 'bound' || access === 'managed' ? access : '',
        count: access === 'bound' || access === 'managed' ? 1 : 0,
        directories: access === 'managed' ? ['/internal/v1/tenant-management'] : [],
      }, access);
      const select = page.getByRole('button', { name: 'Choose tenant' });
      if (access === 'manual') {
        await select.click();
        await page.waitForFunction(() => window.loginCycleFixture.state.tenant === 'manual-id');
        await page.evaluate(() => window.loginCycleFixture.invoke('refresh'));
        await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
        const manual = await page.evaluate(() => ({
          tenant: window.loginCycleFixture.state.tenant,
          count: window.loginCycleFixture.state.count,
          saved: localStorage.getItem('mtc.operator.tenant.v1'),
        }));
        assert.deepEqual(manual, { tenant: 'manual-id', count: 0, saved: 'stale' });
        await page.reload();
        await page.waitForFunction(() => window.loginCycleFixture.state.status === 'ready');
        assert.equal(await page.evaluate(() => window.loginCycleFixture.state.tenant), '');
      } else assert.equal(await select.count(), 0);
      await page.close();
    }
    const downgraded = await browser.newPage();
    await downgraded.goto(`http://127.0.0.1:${fixturePort}/e2e/fixtures/operator-login-cycle.html?access=downgrade`);
    await downgraded.waitForFunction(() => window.loginCycleFixture.calls === 2);
    await downgraded.evaluate(() => window.loginCycleFixture.release(200));
    await downgraded.locator('output[data-plugin=true][data-access=true]').waitFor();
    const originalKey = await downgraded.evaluate(() => window.loginCycleFixture.state.sessionKey);
    await downgraded.evaluate(() => window.loginCycleFixture.invoke('refresh'));
    await downgraded.waitForFunction(() => window.loginCycleFixture.calls === 4);
    await downgraded.locator('output[data-plugin=false][data-access=false]').waitFor();
    await downgraded.evaluate(() => window.loginCycleFixture.release(503));
    await downgraded.waitForFunction(() => window.loginCycleFixture.state.status === 'unavailable');
    const revoked = await downgraded.evaluate(() => window.loginCycleFixture.state);
    assert.notEqual(revoked.sessionKey, originalKey);
    assert.equal(revoked.validated, false);
    assert.equal(revoked.tenant, '');
    assert.equal(revoked.count, 0);
    assert.equal(await downgraded.locator('output[data-plugin=false][data-access=false]').count(), 1);
    await downgraded.close();
    for (const outcome of ['success', 'cancel', 'changed'] as const) {
      const page = await browser.newPage();
      await page.addInitScript(() => localStorage.setItem('mtc.operator.tenant.v1', 'cold+tenant&42'));
      await page.goto(`http://127.0.0.1:${fixturePort}/e2e/fixtures/operator-login-cycle.html?access=managed&large${outcome === 'changed' ? '&changed' : ''}`);
      await page.waitForFunction(() => window.loginCycleFixture.directories.length === 3);
      const expected = [
        '/internal/v1/tenant-management?active_only=true&limit=100',
        '/internal/v1/tenant-management?active_only=true&limit=100&after_external_id=active-99',
        '/internal/v1/tenant-management?active_only=true&external_id=cold%2Btenant%2642',
      ];
      assert.deepEqual(await page.evaluate(() => window.loginCycleFixture.directories), expected);
      assert.equal(await page.evaluate(() => window.loginCycleFixture.state.count), 0);
      if (outcome === 'cancel') {
        await page.evaluate(() => window.loginCycleFixture.invoke('logout'));
        await page.waitForFunction(() => window.loginCycleFixture.state.status === 'disconnected');
      }
      await page.evaluate(() => window.loginCycleFixture.release(200));
      if (outcome === 'changed') {
        await page.waitForFunction(() => window.loginCycleFixture.directories.length === 6);
        await page.evaluate(() => window.loginCycleFixture.release(200));
        await page.waitForFunction(() => window.loginCycleFixture.state.status === 'unavailable');
        assert.deepEqual(await page.evaluate(() => window.loginCycleFixture.directories), [...expected, ...expected]);
      }
      if (outcome === 'success') {
        await page.waitForFunction(() => window.loginCycleFixture.state.status === 'ready');
        const state = await page.evaluate(() => window.loginCycleFixture.state);
        assert.equal(state.tenant, 'cold+tenant&42');
        assert.equal(state.count, 201);
      } else {
        await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
        assert.equal(await page.evaluate(() => window.loginCycleFixture.publishedCounts.some(count => count !== 0)), false);
        assert.equal(await page.evaluate(() => window.loginCycleFixture.state.validated), false);
      }
      await page.close();
    }
    for (const outcome of ['success', 'failure', 'cancel', 'changed', 'replacement'] as const) {
      const page = await browser.newPage();
      await page.addInitScript(() => {
        localStorage.setItem('mtc.operator.service-credential.v1', 'synthetic-retired-secret');
        localStorage.setItem('mtc.operator.tenant.v1', 'tenant-100');
      });
      await page.goto(`http://127.0.0.1:${fixturePort}/e2e/fixtures/operator-login-cycle.html${outcome === 'changed' ? '?changed' : ''}`);
      await page.waitForFunction(() => window.loginCycleFixture.calls === 2);
      assert.deepEqual(await page.evaluate(() => ({ count: window.loginCycleFixture.state.count, validated: window.loginCycleFixture.state.validated })), { count: 0, validated: false });
      assert.equal(await page.evaluate(() => localStorage.getItem('mtc.operator.service-credential.v1')), null);
      assert.deepEqual(await page.evaluate(() => window.loginCycleFixture.pageCalls.map(call => ({ cursor: call.cursor, authorization: call.authorization }))), [
        { cursor: null, authorization: false }, { cursor: 'tenant-099', authorization: false },
      ]);
      assert.equal(await page.evaluate(() => window.loginCycleFixture.pageCalls[0].signal === window.loginCycleFixture.pageCalls[1].signal), true);
      if (outcome === 'replacement') {
        await page.evaluate(() => window.loginCycleFixture.invoke('replace'));
        await page.waitForFunction(() => window.loginCycleFixture.calls === 4);
        assert.equal(await page.evaluate(() => window.loginCycleFixture.pageCalls[1].signal?.aborted), true);
        await page.evaluate(() => window.loginCycleFixture.release(200));
        await page.waitForFunction(() => window.loginCycleFixture.state.status === 'ready');
        const replacement = await page.evaluate(() => window.loginCycleFixture.state);
        assert.equal(replacement.cycle, '00000000-0000-4000-8000-000000000002');
        assert.equal(replacement.tenant, 'new-tenant-000');
        assert.equal(replacement.count, 101);
        await page.evaluate(() => window.loginCycleFixture.previousRelease(200));
        await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
        assert.deepEqual(await page.evaluate(() => window.loginCycleFixture.state), replacement,
          'a late old cookie-session directory cannot replace the new identity or tenant selection');
        await page.close();
        continue;
      }
      if (outcome === 'cancel') {
        await page.evaluate(() => window.loginCycleFixture.invoke('logout'));
        await page.waitForFunction(() => window.loginCycleFixture.state.status === 'disconnected');
        assert.equal(await page.evaluate(() => window.loginCycleFixture.pageCalls[1].signal?.aborted), true);
      }
      await page.evaluate(status => window.loginCycleFixture.release(status), outcome === 'failure' ? 503 : 200);
      if (outcome === 'success') {
        await page.waitForFunction(() => window.loginCycleFixture.state.status === 'ready');
        assert.deepEqual(await page.evaluate(() => ({ count: window.loginCycleFixture.state.count, tenant: window.loginCycleFixture.state.tenant, cycle: window.loginCycleFixture.state.cycle })), {
          count: 101, tenant: 'tenant-100', cycle: '00000000-0000-4000-8000-000000000001',
        });
        const old = await page.evaluate(() => window.loginCycleFixture.state);
        await page.evaluate(() => window.loginCycleFixture.invoke('remount'));
        await page.waitForFunction(() => window.loginCycleFixture.calls === 4);
        await page.evaluate(() => window.loginCycleFixture.release(200));
        await page.waitForFunction(() => window.loginCycleFixture.state.status === 'ready');
        const next = await page.evaluate(() => window.loginCycleFixture.state);
        assert.equal(next.cycle, old.cycle, 'the same browser login survives component remount');
        assert.notEqual(next.sessionKey, old.sessionKey, 'a new component owns a new in-memory send key');
        assert.equal(await page.evaluate(async () => {
          try { await window.loginCycleFixture.previousWrite(); return false; } catch { return true; }
        }), true);
        assert.equal(await page.evaluate(() => window.loginCycleFixture.writeCalls), 0, 'the unmounted component callback never fetches even under the same server epoch');
        await page.evaluate(() => window.loginCycleFixture.write());
        assert.equal(await page.evaluate(() => window.loginCycleFixture.writeCalls), 1, 'the new component may explicitly submit');
      } else if (outcome === 'failure') {
        await page.waitForFunction(() => window.loginCycleFixture.state.status === 'unavailable');
        assert.deepEqual(await page.evaluate(() => ({ count: window.loginCycleFixture.state.count, validated: window.loginCycleFixture.state.validated })), { count: 0, validated: false });
      } else if (outcome === 'changed') {
        await page.waitForFunction(() => window.loginCycleFixture.calls === 4);
        assert.equal(await page.evaluate(() => window.loginCycleFixture.state.count), 0);
        await page.evaluate(() => window.loginCycleFixture.release(200));
        await page.waitForFunction(() => window.loginCycleFixture.state.status === 'unavailable');
        assert.equal(await page.evaluate(() => window.loginCycleFixture.publishedCounts.some(count => count !== 0)), false, 'different page epochs never publish a partial or mixed directory');
        assert.equal(await page.evaluate(() => window.loginCycleFixture.calls), 4, 'identity mismatch gets one read-only recovery attempt');
      } else {
        await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
        assert.deepEqual(await page.evaluate(() => ({ count: window.loginCycleFixture.state.count, status: window.loginCycleFixture.state.status })), { count: 0, status: 'disconnected' });
      }
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});
