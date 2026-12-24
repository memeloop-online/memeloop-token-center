import type { Page } from 'playwright';

export async function proxyCheckbox(page: Page, locale: 'zh-CN' | 'en' = 'zh-CN') {
  const zh = locale === 'zh-CN';
  const section = page.getByRole('group', { name: zh ? '代理设置（可选）' : 'Proxy settings (optional)', exact: true });
  const checkbox = section.getByRole('checkbox', { name: zh ? '使用账号网络代理' : 'Use an account network proxy', exact: true });
  await checkbox.waitFor();
  return checkbox;
}
