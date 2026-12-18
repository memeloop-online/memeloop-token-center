import type { Locator, Page } from 'playwright';

// A cold Vite module graph and the first render share one startup deadline.
// Keep the page's shorter interaction and layout timeouts unchanged.
export async function openBrowserFixture(page: Page, url: string, ready: Locator, mounted?: Locator) {
  const deadline = performance.now() + 15_000;
  const remaining = () => {
    const milliseconds = Math.ceil(deadline - performance.now());
    if (milliseconds <= 0) throw new Error(`${new URL(url).pathname} did not become ready within 15 seconds`);
    return milliseconds;
  };
  await page.goto(url, { waitUntil: 'domcontentloaded', timeout: remaining() });
  if (mounted) await mounted.waitFor({ state: 'attached', timeout: remaining() });
  await ready.waitFor({ state: 'visible', timeout: remaining() });
}
