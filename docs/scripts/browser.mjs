import { createRequire } from 'node:module';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync } from 'node:fs';
import { resolve, sep } from 'node:path';
const { chromium } = createRequire(new URL('../../web/package.json', import.meta.url))('playwright');
const root = `http://127.0.0.1:4173${process.env.DOCS_BASE || '/'}`;
const build = resolve('../docs/build');
const browser = await chromium.launch();
mkdirSync('docs-evidence', {recursive:true});
console.log('Chromium', browser.version());
for (const [lang, width, blocked] of [['zh',1440,false],['en',390,false],['en',1440,true],['zh',390,true]]) {
  const tag = `${lang}-${width}-${blocked ? 'blocked' : 'normal'}`;
  const context = await browser.newContext({locale: lang === 'zh' ? 'zh-CN':'en-US',
    viewport:{width,height:860},colorScheme:width === 390 ? 'dark':'light'});
  if (blocked) await context.addInitScript(() => Object.defineProperty(window,'localStorage',{
    get(){throw new DOMException('Storage denied','SecurityError')},
  }));
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  const errors = [];
  page.on('pageerror', e => errors.push(e.message));
  await page.route('**/*', route => {
    const req = route.request();
    if (req.method() === 'GET' && req.url().startsWith(root)) {
      const file = new URL(req.url()).pathname.slice(new URL(root).pathname.length);
      const path = resolve(build, !file || file.endsWith('/') ? `${file}index.html` : file);
      if (path.startsWith(build + sep) && existsSync(path)) return route.fulfill({path});
    }
    errors.push(`Blocked ${req.method()} ${new URL(req.url()).pathname}`);
    return route.abort();
  });
  const shot = name => page.screenshot({path:`docs-evidence/${tag}-${name}.png`});
  async function at(path) {
    await page.waitForURL(root+path);
    await page.waitForFunction(expected => document.querySelector('link[rel=canonical]')?.href.endsWith(expected)
      && document.documentElement.lang === expected.split('/')[0]
      && document.documentElement.dataset.hasHydrated === 'true', path);
    console.log(tag,path,await page.locator('main h1').first().innerText());
    assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth <= innerWidth+1),'horizontal overflow');
  }
  const go = async (selector,path) => {
    await page.locator(`${selector} a[href="${new URL(root+path).pathname}"]:visible`).first().click();
    await at(path);
  };
  try {
    await page.goto(root);
    await at(`${lang}/`);
    await page.waitForFunction(l=>document.documentElement.lang===l,lang);
    await page.locator('main img').last().scrollIntoViewIfNeeded();
    await page.waitForFunction(()=>[...document.querySelectorAll('main img')].filter(img=>img.naturalWidth>0).length===3);
    await page.evaluate(()=>scrollTo(0,0));
    await shot('home');
    const input = page.locator('.docs-search input:visible').first();
    await input.fill(lang === 'zh' ? '每周额度' : 'weekly allowances');
    await page.waitForSelector('.docs-results a');
    await shot('guide-search');
    await go('.docs-results',`${lang}/guide/weekly-provisioning/`);
    await shot('guide');
    await go('article',`${lang}/api/createClientCredential/`);
    await page.getByText('MTC_IDEMPOTENCY_KEY',{exact:false}).first().waitFor();
    const other = lang === 'zh' ? 'en':'zh';
    await go('.docs-search',`${other}/api/createClientCredential/`);
    await page.waitForFunction(l=>document.documentElement.lang===l,other);
    await input.fill('reconcileEntitlement');
    await page.waitForSelector('.docs-results a');
    await input.press('Escape');
    assert.equal(await input.inputValue(),'');
    await input.fill('reconcileEntitlement');
    await go('.docs-results',`${other}/api/reconcileEntitlement/`);
    await shot('operation');
    await page.goto(root);
    const final = blocked ? lang : other;
    await at(`${final}/`);
    await go('article',`${final}/api/`);
    await go('article',`${final}/api/cancelEntitlement/`);
    await page.goto(`${root}${lang}/guide/getting-started/`);
    await at(`${lang}/guide/getting-started/`);
    await page.locator('.request-options select').selectOption('example-reasoning');
    await page.locator('.request-options input').check();
    await page.locator('section pre').filter({hasText:'example-reasoning'}).filter({hasText:'curl -N'}).first().waitFor();
    await shot('example');
    assert.deepEqual(errors,[]);
    console.log(tag,'PASS');
  } catch(e) {
    process.exitCode=1;
    console.error(tag,page.url(),errors,e.message,await page.evaluate(() => ({
      lang: document.documentElement.lang, hydrated: document.documentElement.dataset.hasHydrated,
      canonical: document.querySelector('link[rel=canonical]')?.href,
    })));
    await shot('failed');
  } finally { await context.close(); }
}
await browser.close();
