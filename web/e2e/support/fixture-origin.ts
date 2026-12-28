import assert from 'node:assert/strict';
import { after } from 'node:test';
import { fileURLToPath } from 'node:url';
import type { InlineConfig } from 'vite';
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
