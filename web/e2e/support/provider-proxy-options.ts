import assert from 'node:assert/strict';
import type { Page } from 'playwright';

export async function openProxyOptions(page: Page, locale: 'zh-CN' | 'en' = 'zh-CN', fresh = true) {
  const zh = locale === 'zh-CN';
  const toggle = page.getByRole('button', { name: zh ? '代理设置（可选）' : 'Proxy settings (optional)', exact: true });
  const checkbox = page.getByRole('checkbox', { name: zh ? '使用账号网络代理' : 'Use an account network proxy', exact: true });
  const expanded = await toggle.getAttribute('aria-expanded');
  if (fresh) assert.equal(expanded, 'false', 'proxy options start collapsed');
  if (expanded === 'false') await toggle.click();
  await checkbox.waitFor();
  assert.equal(await toggle.getAttribute('aria-expanded'), 'true');
  return checkbox;
}
