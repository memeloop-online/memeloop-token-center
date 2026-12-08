import assert from 'node:assert/strict';
import { Then } from '@cucumber/cucumber';
import { clientCredentialInput } from './dogfood.support.js';
import { baseURL, runtime } from '../support/runtime.js';

Then('cold Operator and Portal documents preserve preload and authorization boundaries', async () => {
  const operatorHtml = await (await fetch(new URL('/operator', baseURL))).text();
  const portalHtml = await (await fetch(new URL('/portal', baseURL))).text();
  const addedLinks = operatorHtml.match(/<link rel="modulepreload" crossorigin href="[^"]+" \/>/g) ?? [];
  assert.equal(addedLinks.length, 1);
  assert.equal(operatorHtml.replace(addedLinks[0], ''), portalHtml, 'Operator differs only by its generated preload link');
  let operatorPath = '';
  for (const surface of ['operator', 'portal', 'operator']) {
    const context = await runtime.requireBrowser().newContext();
    try {
      const page = await context.newPage();
      const cdp = await context.newCDPSession(page);
      const network = new Map<string, { path: string; started: number; finished?: number; initiator: string }>();
      await cdp.send('Network.enable');
      cdp.on('Network.requestWillBeSent', event => network.set(event.requestId, {path:new URL(event.request.url).pathname, started:event.timestamp, initiator:event.initiator.type}));
      cdp.on('Network.loadingFinished', event => { const record = network.get(event.requestId); if (record) record.finished = event.timestamp; });
      const scripts: string[] = [];
      const errors: string[] = [];
      const business: string[] = [];
      page.on('response', response => { if (response.status() >= 500) errors.push(`HTTP ${response.status()} ${new URL(response.url()).pathname}`); });
      page.on('console', message => {
        if (message.type() !== 'error') return;
        const location = message.location().url;
        // This context is deliberately anonymous throughout module discovery.
        // Keep every other resource rejection and script failure observable.
        if (surface === 'operator' && runtime.oidc && location
          && /401 \(Unauthorized\)/.test(message.text())) {
          const url = new URL(location);
          if (url.origin === runtime.oidc.origin && url.pathname === '/operator/auth/session') return;
        }
        errors.push(message.text());
      });
      page.on('pageerror', error => errors.push(error.message));
      page.on('request', request => {
        const url = new URL(request.url());
        if (request.resourceType() === 'script') scripts.push(url.pathname);
        if (/\/inference\/|\/v1\/chat\/completions|\/v1\/responses/.test(url.pathname)) business.push(url.pathname);
      });
      const response = await page.goto(new URL(surface === 'operator' ? '/system-settings' : '/portal', runtime.oidc?.origin ?? baseURL).toString());
      assert.equal(response?.status(), 200);
      assert.match(response!.headers()['content-type'], /text\/html/);
      assert.equal(response!.headers()['cache-control'], 'no-store');
      assert.match(response!.headers()['content-security-policy'], /default-src 'none'/);
      if (surface === 'operator') {
        const links = page.locator('link[rel="modulepreload"]');
        const hrefs = await links.evaluateAll(items => items.map(item => (item as HTMLLinkElement).href));
        const operatorLinks = hrefs.filter(href => /\/Operator-[^/]+\.js$/.test(new URL(href).pathname));
        assert.equal(operatorLinks.length, 1);
        operatorPath = new URL(operatorLinks[0]).pathname;
        await page.getByRole('link', { name: /^(登录|Sign in)$/, exact: true }).waitFor();
        assert.equal(scripts.filter(path => path === operatorPath).length, 1);
        const timing = await page.evaluate(path => {
          const resources = performance.getEntriesByType('resource') as PerformanceResourceTiming[];
          const entry = resources.find(item => new URL(item.name).pathname === path);
          const main = resources.find(item => /\/index-[^/]+\.js$/.test(new URL(item.name).pathname));
          return { initiator: entry?.initiatorType, operatorStart: entry?.startTime, mainEnd: main?.responseEnd, early: !!entry && !!main && entry.startTime < main.responseEnd };
        }, operatorPath);
        const cdpOperator = [...network.values()].find(item => item.path === operatorPath);
        const cdpMain = [...network.values()].find(item => /\/index-[^/]+\.js$/.test(item.path));
        const cdpEarly = !!cdpOperator && cdpMain?.finished !== undefined && cdpOperator.started < cdpMain.finished;
        assert.ok(timing.early || cdpEarly, `Operator must start strictly before main completes: ${JSON.stringify({timing, cdpOperator, cdpMain})}`);
      } else {
        await clientCredentialInput(page).waitFor();
        assert.equal(await page.locator(`link[rel="modulepreload"][href$="${operatorPath.split('/').at(-1)}"]`).count(), 0);
        assert.equal(scripts.filter(path => path === operatorPath).length, 0);
      }
      assert.deepEqual(errors, []);
      assert.deepEqual(business, [], 'module discovery must not dispatch model inference');
    } finally { await context.close(); }
  }
});
