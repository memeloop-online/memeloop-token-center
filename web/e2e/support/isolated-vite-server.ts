import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer, type InlineConfig } from 'vite';
import { operatorFixtureSession } from './operator-session-fixture.js';

/** Concurrent fixtures must not invalidate each other's optimized modules. */
export async function createIsolatedFixtureServer(config: InlineConfig) {
  const cacheDir = await mkdtemp(join(tmpdir(), 'mtc-vite-fixture-'));
  try {
    const server = await createServer({
      ...config,
      cacheDir,
      plugins: [...(config.plugins ?? []), {
        name: 'operator-login-mode-fixture',
        configureServer(vite) {
          vite.middlewares.use((request, response, next) => {
            const pathname = new URL(request.url ?? '/', 'http://fixture.invalid').pathname;
            if (pathname !== '/ui-assets/operator-login-mode' && pathname !== '/operator/auth/session') return next();
            response.setHeader('Content-Type', 'application/json');
            response.setHeader('Cache-Control', 'no-store');
            if (pathname === '/operator/auth/session') {
              if (request.headers.authorization) { response.statusCode = 401; response.end(); return; }
              response.end(JSON.stringify(operatorFixtureSession));
            } else response.end(JSON.stringify({ unified: true, operator_origin: `http://${request.headers.host}` }));
          });
        },
      }],
    });
    const close = server.close.bind(server);
    server.close = async () => {
      try { await close(); }
      finally { await rm(cacheDir, { recursive: true, force: true }); }
    };
    return server;
  } catch (error) {
    await rm(cacheDir, { recursive: true, force: true });
    throw error;
  }
}
