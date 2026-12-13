import { readFileSync, readdirSync } from 'node:fs';

function page(route, ...markers) {
  const html = readFileSync(`build/${route}index.html`, 'utf8');
  for (const marker of markers) {
    if (!html.includes(marker)) throw new Error(`${route} missing ${marker}`);
  }
}

page('', 'English', '中文');
for (const lang of ['zh', 'en']) {
  page(`${lang}/`, 'overview.png', 'requests.png', 'providers.png');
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
