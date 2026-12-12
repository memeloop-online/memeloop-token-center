import type { Plugin } from 'vite';
import { operatorRouteKeys } from '../../src/app/operatorRouteKeys.js';

export function operatorFixturePlugin(fixture: string): Plugin {
  const fixtureRoutes = new Set(['/', '/operator', ...operatorRouteKeys.map(route => `/${route}`)]);
  return {
    name: 'operator-navigation-fixture',
    configureServer(server) {
      server.middlewares.use((request, _response, next) => {
        const url = new URL(request.url ?? '/', 'http://fixture.invalid');
        if (fixtureRoutes.has(url.pathname)) request.url = `${fixture}${url.search}`;
        next();
      });
    },
  };
}
