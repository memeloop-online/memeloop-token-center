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
  const vite = fixtureServer(entries, plugins);
  let ready: Promise<string> | undefined;
  after(vite.close);
  return () => ready ??= vite.start();
}

function fixtureServer(entries: string[], plugins: InlineConfig['plugins'] = []) {
  let server: Awaited<ReturnType<typeof createIsolatedFixtureServer>> | undefined;
  let stopped = false;
  async function close() {
    stopped = true;
    await server?.close();
  }

  async function start() {
    const paths = entries.map(name => `e2e/fixtures/${name}`);
    server = await createIsolatedFixtureServer({
      root: fileURLToPath(new URL('../..', import.meta.url)), configFile: false, logLevel: 'silent', plugins,
      optimizeDeps: { entries: paths.map(path => `${path}.html`) },
      // These fixtures have fixed inputs. Don't crawl/watch the whole web tree
      // or process screenshot writes from concurrent browser contracts.
      server: { host: '127.0.0.1', port: 0, watch: null },
    });
    if (stopped) await server.close();
    else await server.listen();
    if (stopped) {
      // listen() may have completed after Vite's close saw an unbound socket.
      if (server.httpServer?.listening) server.httpServer.close();
      throw new Error('Fixture stopped during startup');
    }
    const address = server.httpServer?.address();
    assert.ok(address && typeof address !== 'string');
    const client = server.environments.client;
    await Promise.all(paths.map(async path => {
      assert.ok(await client.transformRequest(`/${path}.tsx`), `Missing fixture module: ${path}`);
    }));
    await client.waitForRequestsIdle();
    return `http://127.0.0.1:${address.port}`;
  }

  return { start, close };
}

/** Overlap cold starts within the existing fixture hook. Pages and API calls stay in the test. */
export function useBrowserFixture(name: string, executable = localChromiumExecutable) {
  let origin: string;
  let browser: Browser | undefined;
  const vite = fixtureServer([name]);
  const timeout = 30_000;
  let closing: Promise<unknown> | undefined;
  // Never wait for warmup to finish before closing the resources it owns.
  async function close() {
    await (closing ??= Promise.all([vite.close(), browser?.close()]));
  }
  after(close);
  async function launch() {
    const executablePath = await executable();
    if (closing) return;
    if (!executablePath) {
      if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error(`Chromium is required for ${name}`);
      return;
    }
    browser = await chromium.launch({ executablePath, headless: true, timeout });
    if (closing) await browser.close();
  }
  before(async () => {
    // after() observes the same cleanup promise, including any close failure.
    const stop = () => { void close().catch(() => {}); };
    const timer = setTimeout(stop, timeout);
    try {
      [origin] = await Promise.all([vite.start(), launch()]);
      if (closing) throw new Error('Browser fixture stopped during startup');
    } catch (error) {
      stop();
      throw error;
    } finally { clearTimeout(timer); }
  }, { timeout });
  return () => ({ origin, browser });
}
