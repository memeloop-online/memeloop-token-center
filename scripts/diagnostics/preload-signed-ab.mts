import assert from 'node:assert/strict';
import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { runtime, baseURL, tenant, model } from './support/runtime.js';
const directory = 'e2e-artifacts/preload-signed-ab';
mkdirSync(directory, {recursive:true});
const baseline = readFileSync('dist/index.html');
const candidate = readFileSync('dist/operator.html');
const link = candidate.toString().match(/<link rel="modulepreload" crossorigin href="([^"]+\/Operator-[^"/]+\.js)" \/>/);
assert.ok(link);
assert.equal(candidate.toString().replace(link[0], ''), baseline.toString());
const records: unknown[] = [];
const report = { hostSource:'8996f81227a3addb0b9cf8ea7ab8e49bd4aa0cd1', packageDigest:'sha256:2ada0b70c7c130000ee23e86afc672ad8dc31153158e59820311bd554a9ed7ad', moduleSha:'531e520bc9677119eddcd27702b56af42d4b2bc39b40f83e34f7ec3839aa1d4d', documentSha:{baseline:createHash('sha256').update(baseline).digest('hex'),candidate:createHash('sha256').update(candidate).digest('hex')}, records };
const save = () => writeFileSync(`${directory}/report.json`, JSON.stringify(report,null,2));
try {
  await runtime.start();
  for (const viewport of [{width:1440,height:950},{width:390,height:844}]) {
    const order = viewport.width === 1440 ? ['baseline','candidate','candidate','baseline','baseline','candidate'] : ['candidate','baseline','baseline','candidate','candidate','baseline'];
    for (const arm of order) {
      writeFileSync('dist/operator.html', arm === 'baseline' ? baseline : candidate);
      const context = await runtime.requireBrowser().newContext({viewport, locale:'en-US',serviceWorkers:'block'});
      const errors: string[] = [];
      let inference = 0;
      const started = Date.now();
      try {
        await context.addInitScript(({credential, tenant}) => {
          localStorage.setItem('mtc.operator.service-credential.v1', credential);
          localStorage.setItem('mtc.operator.tenant.v1', tenant);
          localStorage.setItem('mtc-locale', 'en');
        }, {credential:runtime.requireSeed().serviceCredential, tenant});
        const page = await context.newPage();
        const cdp = await context.newCDPSession(page);
        await cdp.send('Network.enable');
        await cdp.send('Network.setCacheDisabled',{cacheDisabled:true});
        await cdp.send('Network.emulateNetworkConditions',{offline:false,latency:80,downloadThroughput:1250000,uploadThroughput:1250000});
        page.on('request', request => { if (/\/inference\/|\/v1\/responses|\/v1\/chat\/completions/.test(new URL(request.url()).pathname)) inference++; });
        page.on('pageerror', error => errors.push(error.message));
        const response = await page.goto(new URL('/operator?view=plugin--mtc-text-playground--text-model',baseURL).toString());
        assert.equal(response?.status(),200);
        const picker = page.getByRole('combobox',{name:'Model',exact:true});
        await picker.waitFor({timeout:45000});
        const readyMs = await page.evaluate(() => performance.now());
        await picker.click();
        await page.getByRole('option',{name:new RegExp(`${model}.*openai`)}).click();
        const selectableMs = await page.evaluate(() => performance.now());
        const resources = await page.evaluate(() => (performance.getEntriesByType('resource') as PerformanceResourceTiming[]).filter(entry => /\/ui-assets\//.test(entry.name)).map(entry => ({path:new URL(entry.name).pathname,initiator:entry.initiatorType,start:entry.startTime,responseStart:entry.responseStart,responseEnd:entry.responseEnd,encoded:entry.encodedBodySize,decoded:entry.decodedBodySize,transfer:entry.transferSize})));
        const module = resources.filter(entry => entry.path.includes(report.moduleSha));
        assert.equal(module.length,1);
        assert.equal(inference,0);
        assert.deepEqual(errors,[]);
        records.push({arm,viewport,valid:true,readyMs,selectableMs,resources,inference});
      } catch(error) {
        records.push({arm,viewport,valid:false,error:String(error),elapsedMs:Date.now()-started,inference});
      } finally { save(); await context.close(); }
    }
  }
  assert.equal(records.filter((record:any) => !record.valid).length,0,'every scheduled sample must be valid');
} finally {
  writeFileSync('dist/operator.html',candidate);
  save();
  await runtime.stop();
}
