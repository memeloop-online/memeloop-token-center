import assert from 'node:assert/strict';
import type { Page } from 'playwright';

export type AppSurface = 'operator' | 'portal';

export type OperatorRoute = 'overview' | 'requests' | 'sessions' | 'usage' | 'generations'
  | 'providers' | 'routes' | 'pricing' | 'credentials' | 'service-credentials' | 'plugins';
export type PortalRoute = 'overview' | 'requests' | 'sessions' | 'usage' | 'generations' | 'generate';

export async function openAppRoute(
  page: Page,
  surface: 'operator',
  route: OperatorRoute,
): Promise<void>;
export async function openAppRoute(
  page: Page,
  surface: 'portal',
  route: PortalRoute,
): Promise<void>;
export async function openAppRoute(
  page: Page,
  surface: AppSurface,
  route: OperatorRoute | PortalRoute,
): Promise<void> {
  if (surface === 'operator' && route === 'generations') {
    await openAppRoute(page, 'operator', 'requests');
    const activityTabs = page.getByRole('tablist', { name: /^(实时活动|Live activity)$/, exact: true });
    const generations = activityTabs.getByRole('tab', { name: /^(生成任务|Generation jobs)$/, exact: true });
    await generations.click();
    assert.equal(await generations.getAttribute('aria-selected'), 'true');
    await page.locator('.operator-generations').waitFor();
    assert.equal(new URL(page.url()).pathname, '/generations');
    assert.equal(new URL(page.url()).search, '');
    assert.equal(await page.locator('.app-navigation a[href="/requests"]').getAttribute('aria-current'), 'page');
    return;
  }
  const href = surface === 'operator' ? (route === 'overview' ? '/' : `/${route}`) : `/portal?view=${route}`;
  const link = page.locator(`.app-navigation a[href="${href}"]`);
  await link.waitFor({ state: 'attached', timeout: 10_000 });

  if ((page.viewportSize()?.width ?? 1280) < 900) {
    const menu = page.locator('.app-mobile-menu');
    if (await menu.getAttribute('aria-expanded') !== 'true') await menu.click();
  }

  await link.click();
  await page.locator(`.app-main-content[data-surface="${surface}"][data-route="${route}"]`)
    .waitFor({ state: 'visible', timeout: 10_000 });
  await link.waitFor({ state: 'attached' });
  assert.equal(await link.getAttribute('aria-current'), 'page');
  const url = new URL(page.url());
  assert.equal(url.pathname, surface === 'operator' ? (route === 'overview' ? '/' : `/${route}`) : '/portal');
  if (surface === 'operator') assert.equal(url.search, '');
  else assert.equal(url.searchParams.get('view'), route);
}

export async function openUsageDimension(page: Page, label: string): Promise<void> {
  const dimensions = page.getByRole('tab', { name: /^(维度分析|Dimensions)$/, exact: false });
  if (await dimensions.getAttribute('aria-selected') !== 'true') await dimensions.click();
  const button = page.locator('.usage-dimension-picker').getByRole('button', { name: label, exact: true });
  await button.click();
  assert.equal(await button.getAttribute('aria-pressed'), 'true');
}

export async function setAppPreference(page: Page, value: 'en' | 'zh-CN' | 'light' | 'dark') {
  // Change the real setting in a sibling tab without abandoning the draft or
  // drilldown whose localized state the journey is checking.
  const href = await page.locator('.app-navigation a[href$="system-settings"]').getAttribute('href');
  assert.ok(href);
  const settings = await page.context().newPage();
  try {
    await settings.goto(new URL(href, page.url()).href);
    const language = value === 'en' || value === 'zh-CN';
    await settings.locator('.app-appearance').getByRole('combobox', {
      name: language ? /^(Language|语言)$/ : /^(Color theme|主题配色)$/,
    }).selectOption(value);
    await page.waitForFunction(({ language, value }) => (language ? document.documentElement.lang : document.documentElement.dataset.theme) === value, { language, value });
  } finally { await settings.close(); }
}

export async function openPersonalIdentity(page: Page) {
  const menu = page.locator('.app-mobile-menu[aria-expanded="false"]');
  if (await menu.isVisible()) await menu.click();
  await page.locator('.app-sidebar .app-account').click();
  await page.locator('.app-main-content[data-route="identity"]').waitFor();
}
