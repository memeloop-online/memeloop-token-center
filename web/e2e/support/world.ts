import assert from 'node:assert/strict';
import { World, setWorldConstructor, type IWorldOptions } from '@cucumber/cucumber';
import type { BrowserContext, Page, Request } from 'playwright';
import { baseURL, runtime } from './runtime.js';
import { isExpectedResourceAbort } from './request-failures.js';

export class DogfoodWorld extends World {
  context?: BrowserContext;
  page?: Page;
  readonly expectedCredentialSupersessionAborts = new WeakSet<Request>();
  readonly consoleErrors: string[] = [];
  private readonly pendingSessionReads = new Set<Request>();
  private sessionEstablished = false;
  readonly failedRequests: string[] = [];
  readonly failedRequestDetails: Array<{ request: Request; failure: string }> = [];
  readonly serverErrorPaths: string[] = [];
  readonly clientErrorPaths: string[] = [];

  constructor(options: IWorldOptions) {
    super(options);
  }

  async createBrowserContext(): Promise<void> {
    this.context = await runtime.requireBrowser().newContext({
      baseURL: runtime.oidc?.origin ?? baseURL.toString(),
      viewport: { width: 1280, height: 900 },
    });
    this.page = await this.context.newPage();
    this.page.on('console', (message) => {
      if (message.type() !== 'error') return;
      const status = message.text().match(/Failed to load resource: the server responded with a status of \d{3} \([A-Za-z ]+\)/)?.[0];
      // An anonymous browser probes this exact endpoint before showing Sign in.
      // Keep every management-resource rejection and unrelated error observable.
      const location = message.location().url;
      if (runtime.oidc && !this.sessionEstablished && location && status?.includes('401 (Unauthorized)')) {
        const url = new URL(location);
        if (url.origin === runtime.oidc.origin && url.pathname === '/operator/auth/session') return;
      }
      this.consoleErrors.push(runtime.oidc ? (status ?? 'OIDC browser console error') : message.text());
    });
    this.page.on('pageerror', (error) => this.consoleErrors.push(runtime.oidc ? 'OIDC browser page error' : error.message));
    this.page.on('request', request => {
      const url = new URL(request.url());
      if (request.isNavigationRequest() && request.frame() === this.page!.mainFrame()) this.expectSessionReadCancellation();
      if (runtime.oidc && url.origin === runtime.oidc.origin && url.pathname === '/operator/auth/session'
        && request.method() === 'GET') this.pendingSessionReads.add(request);
    });
    this.page.on('requestfinished', request => this.pendingSessionReads.delete(request));
    this.page.on('requestfailed', (request) => {
      this.pendingSessionReads.delete(request);
      const failure = request.failure()?.errorText ?? 'unknown';
      if (failure === 'net::ERR_ABORTED' && this.expectedCredentialSupersessionAborts.delete(request)) return;
      // React intentionally aborts the long-lived SSE tail during a tab or tenant change.
      if (request.url().includes('/internal/v1/request-events') && failure.includes('ERR_ABORTED')) return;
      // Catalog searches and monitoring snapshots cancel superseded reads on
      // query, tenant or page changes; other failures must remain observable.
      if (isExpectedResourceAbort(request.method(), request.url(), failure)) return;
      this.failedRequestDetails.push({ request, failure });
      this.failedRequests.push(`${request.method()} ${new URL(request.url()).pathname}: ${failure}`);
    });
    this.page.on('response', (response) => {
      const url = new URL(response.url());
      if (runtime.oidc && !this.sessionEstablished && url.origin === runtime.oidc.origin
        && url.pathname === '/operator/auth/session' && response.request().method() === 'GET'
        && response.status() === 401) {
        // The initial anonymous probe is rejected before readSession consumes its
        // body. clearLocal then aborts that exact response; keep every other
        // cancellation, including a failed probe without a response, observable.
        this.expectedCredentialSupersessionAborts.add(response.request());
      }
      if (runtime.oidc && url.origin === runtime.oidc.origin && url.pathname === '/operator/auth/session'
        && response.request().method() === 'GET' && response.status() === 200) this.sessionEstablished = true;
      if (runtime.oidc && url.origin === runtime.oidc.origin && url.pathname === '/operator/auth/logout'
        && response.request().method() === 'POST' && response.status() === 204) {
        this.expectedCredentialSupersessionAborts.add(response.request());
        this.sessionEstablished = false;
      }
      if (response.status() >= 400 && response.status() < 500) {
        // Diagnostic only: preserve existing expected-auth-error assertions.
        // No origin, query, credentials, request body or response body is logged.
        const path = new URL(response.url()).pathname;
        const category = ['/internal/v1/plugin-runtime', '/internal/v1/plugin-runtime/history'].includes(path)
          ? path : path.startsWith('/internal/') ? '/internal/[other]' : '/[other]';
        this.clientErrorPaths.push(`${response.status()} ${category}`);
      }
      if (response.status() < 500) return;
      // Keep CI diagnostics safe: a pathname carries neither query values,
      // credentials, nor response content.
      this.serverErrorPaths.push(new URL(response.url()).pathname);
    });
  }

  // Call immediately before an observed navigation, logout or identity replacement.
  // Only the exact reads pending at that action can be claimed as cancelled.
  expectSessionReadCancellation(): void {
    for (const request of this.pendingSessionReads) this.expectedCredentialSupersessionAborts.add(request);
  }

  requirePage(): Page {
    assert.ok(this.page, 'scenario page is not initialized');
    return this.page;
  }

  async open(
    path: string,
    options: { theme: 'dark' | 'light'; locale: 'zh-CN' | 'en'; viewport?: { width: number; height: number } },
  ): Promise<void> {
    const page = this.requirePage();
    await page.addInitScript(({ theme, locale }) => {
      localStorage.setItem('mtc-theme', theme);
      localStorage.setItem('mtc-locale', locale);
      sessionStorage.clear();
    }, options);
    if (options.viewport) await page.setViewportSize(options.viewport);
    this.expectSessionReadCancellation();
    await page.goto(path);
  }

  assertNoBrowserFailures(): void {
    assert.deepEqual(this.serverErrorPaths, [], 'browser HTTP 5xx responses were observed');
    assert.deepEqual(this.consoleErrors, [], `browser console or page errors were observed; HTTP 4xx paths: ${JSON.stringify(this.clientErrorPaths)}`);
    assert.deepEqual(this.failedRequests, [], 'browser requests failed');
  }
}

setWorldConstructor(DogfoodWorld);
