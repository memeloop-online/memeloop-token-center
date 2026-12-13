import { cpSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { generateApi } from './api.mjs';

// Never publish repository notes or draft files from the parent docs directory.
const generated = fileURLToPath(new URL('../generated/', import.meta.url));
rmSync(generated, { recursive: true, force: true });
const search = {};
for (const locale of ['en', 'zh']) {
  const dir = join(generated, locale);
  cpSync(new URL(`../${locale}/`, import.meta.url), dir, { recursive: true });
  generateApi(locale, join(dir, 'api'));
  search[locale] = readdirSync(dir, { recursive: true })
    .filter(file => /\.mdx?$/.test(file))
    .map(file => {
      const source = readFileSync(join(dir, file), 'utf8');
      const route = file.replace(/\.mdx?$/, '').replace(/(^|\/)index$/, '$1').replace(/\/$/, '');
      const title = source.match(/^# (.+)$/m)?.[1] ?? route;
      // Index guide prose and operation metadata, not duplicated component schemas.
      const text = file.startsWith('api/') ? source.split('\n## ')[0] : source;
      return { route, title, text: `${route} ${text}`.toLowerCase() };
    });
  const other = readdirSync(dir).filter(name => name.endsWith('.md') && name !== 'index.md')
    .map(name => name.slice(0, -3));
  const sidebar = [
    'index', 'guide/getting-started', 'api/index',
    ...['guide', 'plugins'].map((name, i) => ({
      type: 'category',
      label: (locale === 'zh' ? ['使用指南', '插件'] : ['User guide', 'Plugins'])[i],
      collapsed: false,
      items: readdirSync(join(dir, name)).filter(file => /\.mdx?$/.test(file) && !file.startsWith('getting-started.'))
        .map(file => `${name}/${file.replace(/\.mdx?$/, '')}`),
    })),
    ...other,
  ];
  writeFileSync(join(generated, `${locale}.json`), JSON.stringify({ sidebar }));
}
writeFileSync(join(generated, 'search.json'), JSON.stringify(search));
