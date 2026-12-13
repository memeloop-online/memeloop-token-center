import { existsSync, readFileSync, readdirSync } from 'node:fs';

function page(route, ...markers) {
  const html = readFileSync(`build/${route}index.html`, 'utf8');
  if (route && html.match(/<html\b[^>]*\blang="([^"]+)"/)?.[1] !== route.split('/')[0]) {
    throw new Error(`${route} has the wrong document language`);
  }
  for (const marker of markers) {
    if (!html.includes(marker)) throw new Error(`${route} missing ${marker}`);
  }
  return html;
}

page('', 'English', '中文');
for (const lang of ['zh', 'en']) {
  const home = page(`${lang}/`, lang === 'zh' ? '搜索指南和 API' : 'Search guides and APIs');
  for (const name of ['overview', 'requests', 'providers']) {
    const src = home.match(new RegExp(`<img[^>]*src=["']?([^"'\\s>]*/${name}[-.\\w]*\\.png)`))?.[1];
    const base = process.env.DOCS_BASE || '/';
    if (!src?.startsWith(base) || !existsSync(`build/${src.slice(base.length)}`)) {
      throw new Error(`${lang} missing ${name} image: ${src}`);
    }
  }
  page(`${lang}/plugins/`);
  page(`${lang}/guide/getting-started/`, 'example-chat');
  page(`${lang}/guide/weekly-provisioning/`, 'createClientCredential', 'reconcileEntitlement');
  page(`${lang}/api/`, 'createClientCredential', 'reconcileEntitlement');
  for (const file of readdirSync(`generated/${lang}/api`)) {
    if (file === 'index.md') continue;
    const id = file.slice(0, -3);
    const markers = ['createClientCredential', 'reconcileEntitlement'].includes(id)
      ? ['MTC_IDEMPOTENCY_KEY', 'MTC_SERVICE_SECRET'] : [];
    page(`${lang}/api/${id}/`, id, ...markers);
  }
}
