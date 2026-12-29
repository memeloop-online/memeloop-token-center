import assert from 'node:assert/strict';
import { after, before } from 'node:test';
import { fileURLToPath } from 'node:url';
import { chromium, type Browser } from 'playwright';
import type { InlineConfig } from 'vite';
import { localChromiumExecutable } from './browser-executable.js';
import { createIsolatedFixtureServer } from './isolated-vite-server.js';

// Share only transformed modules within a file. Start inside the first test's
// existing deadline, without executing the page or sharing browser state.
export function fixtureOrigin(entries: string[], plugins: InlineConfig['plugins'] = []) {
  let server: Awaited<ReturnType<typeof createIsolatedFixtureServer>> | undefined;
  let ready: Promise<string> | undefined;
  after(async () => { await server?.close(); });

  async function start() {
    const paths = entries.map(name => `e2e/fixtures/${name}`);
    server = await createIsolatedFixtureServer({
      root: fileURLToPath(new URL('../..', import.meta.url)), configFile: false, logLevel: 'silent', plugins,
      optimizeDeps: { entries: paths.map(path => `${path}.html`) },
      server: { host: '127.0.0.1', port: 0 },
    });
    await server.listen();
    const address = server.httpServer?.address();
    assert.ok(address && typeof address !== 'string');
    const client = server.environments.client;
    await Promise.all(paths.map(async path => {
      assert.ok(await client.transformRequest(`/${path}.tsx`), `Missing fixture module: ${path}`);
    }));
    await client.waitForRequestsIdle();
    return `http://127.0.0.1:${address.port}`;
  }

  return () => ready ??= start();
}

/** Overlap cold starts within the existing fixture hook. Pages and API calls stay in the test. */
export function useBrowserFixture(name: string, executable = localChromiumExecutable) {
  let origin: string;
  let browser: Browser | undefined;
  let startup: Promise<unknown> | undefined;
  // Register before fixtureOrigin's teardown so even a timed-out hook drains both starts.
  after(async () => {
    await startup;
    await browser?.close();
  });
  const getOrigin = fixtureOrigin([name]);
  async function launch() {
    const executablePath = await executable();
    if (!executablePath) {
      if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error(`Chromium is required for ${name}`);
      return;
    }
    browser = await chromium.launch({ executablePath, headless: true, timeout: 30_000 });
  }
  before(async () => {
    const pending = Promise.allSettled([getOrigin(), launch()]);
    startup = pending;
    const [vite, launched] = await pending;
    if (vite.status === 'rejected') throw vite.reason;
    if (launched.status === 'rejected') throw launched.reason;
    origin = vite.value;
  }, { timeout: 30_000 });
  return () => ({ origin, browser });
}
