import assert from 'node:assert/strict';
import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { request } from 'node:http';
import { gunzipSync } from 'node:zlib';
import { runtime, baseURL } from './support/runtime.js';
const evidence='e2e-artifacts/asset-encoding'; mkdirSync(evidence,{recursive:true});
const sha=(b:Buffer)=>createHash('sha256').update(b).digest('hex');
const original=readFileSync(`${process.env.MTC_SIGNED_PACKAGE}/ui/playground.mjs`);
assert.equal(sha(original),'531e520bc9677119eddcd27702b56af42d4b2bc39b40f83e34f7ec3839aa1d4d','fixed published module hash');
const manifest=JSON.parse(readFileSync(`${process.env.MTC_SIGNED_PACKAGE}/plugin.json`,'utf8'));
assert.equal(manifest.version,'1.1.4');
const url=new URL(`/ui-assets/plugins/mtc-text-playground/1.1.4/${encodeURIComponent(`sha256:${sha(original)}`)}/ui/playground.mjs`,baseURL);
const raw=(encoding:string,path:URL=url,extra:Record<string,string>={})=>new Promise<{headers:any,body:Buffer,status:number}>((resolve,reject)=>{
 const r=request(path,{headers:{'Accept-Encoding':encoding,...extra}},response=>{const parts:Buffer[]=[];response.on('data',b=>parts.push(b));response.on('end',()=>resolve({headers:response.headers,body:Buffer.concat(parts),status:response.statusCode!}));});r.on('error',reject);r.end();
});
let page:any; const events:any[]=[]; const calls:any[]=[];
try {
 await runtime.start();
 let operation=0; const control='/internal/v1/plugin-runtime';
 const call=async(path:string,data?:any)=>{const startedAt=new Date().toISOString();const response=await fetch(new URL(path,baseURL),{method:data===undefined?'GET':'POST',headers:{Authorization:`Bearer ${process.env.MTC_E2E_SERVICE_TOKEN}`,'Content-Type':'application/json','Idempotency-Key':`encoding-${++operation}`},body:data===undefined?undefined:JSON.stringify(data)});calls.push({path,status:response.status,startedAt,respondedAt:new Date().toISOString()});writeFileSync(`${evidence}/control-timing.json`,JSON.stringify(calls,null,2));assert.ok(response.ok,`${path} HTTP ${response.status}: ${response.ok?'':await response.text()}`);return response.status===204?null:response.json();};
 await call(control+'/empty-inventories',{inventory_id:'encoding-empty'});
 await call(control+'/publish',{inventory_id:'encoding-empty',expected_revision:0});
 const resolution=await call(control+'/release-resolutions',{url:'https://github.com/memeloop-online/memeloop-token-center-example-plugins/releases/download/mtc-text-playground-44e7ceba27be0d109bc19685155f89acd0d9947e-run-47194672319-1/mtc-text-playground.json'});
 assert.equal(resolution.descriptor_sha256,'sha256:00b4a949edad84adb164510806e67313d2b8b1ded3d532e5a6487e64a7e67600');
 assert.equal(resolution.descriptor.reference,'ghcr.io/memeloop-online/memeloop-token-center-text-playground-plugin@sha256:2ada0b70c7c130000ee23e86afc672ad8dc31153158e59820311bd554a9ed7ad');
 let job=await call(control+'/installations',{release_resolution_id:resolution.id,release_descriptor_sha256:resolution.descriptor_sha256,packages:[]});
 for(let i=0;i<180&&job.status==='installing';i++){await new Promise(r=>setTimeout(r,1000));job=await call(control+'/installations/'+job.id);}
 assert.ok(['review','registered'].includes(job.status),JSON.stringify(job));
 if(job.status==='review')await call(control+'/installations/'+job.id+'/approve',{review_digest:job.review_digest});
 const published=await call(control+'/publish',{inventory_id:job.inventory_id,expected_revision:1});
 const awaitRuntime=async(revision:number)=>{let status;for(let i=0;i<60;i++){status=await call(control);if(status.runtime?.revision?.revision===revision){assert.equal(status.runtime.error,null);return status;}await new Promise(r=>setTimeout(r,250));}assert.fail(`runtime did not observe revision ${revision}: ${JSON.stringify(status)}`);};
 const head=(await call(control)).current;assert.equal(head.revision,2);
 const installedRuntime=await awaitRuntime(2);
 writeFileSync(`${evidence}/runtime-installed.json`,JSON.stringify({observedAt:new Date().toISOString(),status:installedRuntime},null,2));
 writeFileSync(`${evidence}/activation.json`,JSON.stringify({resolution,job,published,head},null,2));
 const cold=await raw('gzip');assert.equal(cold.status,200);assert.equal(cold.headers['content-encoding'],undefined,'first module read is identity while encoding runs');
 if(cold.headers['content-encoding']==='gzip')assert.deepEqual(gunzipSync(cold.body),original);
 else {assert.deepEqual(cold.body,original);assert.equal(cold.headers['cache-control'],'no-cache');}
 let warm=await raw('gzip');for(let i=0;i<100&&!warm.headers['content-encoding'];i++){await new Promise(r=>setTimeout(r,50));warm=await raw('gzip');}
 assert.equal(warm.headers['content-encoding'],'gzip');assert.deepEqual(gunzipSync(warm.body),original);
 assert.equal(Number(warm.headers['content-length']),warm.body.length);
 const identity=await raw('identity');assert.equal(identity.headers['content-encoding'],undefined);assert.deepEqual(identity.body,original);
 const reuse=await raw('gzip');assert.deepEqual(reuse.body,warm.body);
 const range=await raw('gzip',url,{Range:'bytes=0-9'});assert.equal(range.status,200);assert.equal(range.headers['content-encoding'],undefined);assert.deepEqual(range.body,original);
 const html=await raw('gzip',new URL('/operator',baseURL));assert.equal(html.status,200);assert.equal(html.headers['content-encoding'],undefined);
 const api=await raw('gzip',new URL(control,baseURL),{Authorization:`Bearer ${process.env.MTC_E2E_SERVICE_TOKEN}`});assert.equal(api.status,200);assert.equal(api.headers['content-encoding'],undefined);
 writeFileSync(`${evidence}/module.identity.mjs`,identity.body);writeFileSync(`${evidence}/module.gzip`,warm.body);writeFileSync(`${evidence}/module.cold.mjs`,cold.body);
 const wire={observedAt:new Date().toISOString(),moduleSha256:sha(original),identity:{headers:identity.headers,length:identity.body.length,sha256:sha(identity.body)},gzip:{headers:warm.headers,length:warm.body.length,sha256:sha(warm.body),decodedSha256:sha(gunzipSync(warm.body))},cold:{headers:cold.headers,length:cold.body.length,sha256:sha(cold.body)},reuseEqual:true,range:{status:range.status,encoding:range.headers['content-encoding']??null,length:range.body.length},html:{status:html.status,encoding:html.headers['content-encoding']??null},api:{status:api.status,encoding:api.headers['content-encoding']??null}};
 writeFileSync(`${evidence}/wire.json`,JSON.stringify(wire,null,2));
 page=await runtime.requireBrowser().newPage();await page.addInitScript(()=>localStorage.setItem('mtc-locale','en'));const inference:string[]=[];page.on('pageerror',(error:any)=>events.push({kind:'pageerror',message:error.message}));page.on('response',(response:any)=>{if(response.status()>=400)events.push({kind:'http',status:response.status(),path:new URL(response.url()).pathname});});
 page.on('request',r=>{if(new URL(r.url()).pathname.startsWith('/internal/v1/inference/'))inference.push(r.url());});
 await page.goto(new URL('/operator?view=system-settings',baseURL).toString());
 const form=page.locator('form.operator-credential[aria-busy="false"]');
 await form.locator('input[name="credential"]').fill(runtime.requireSeed().serviceCredential);
 const discovery=page.waitForResponse(r=>new URL(r.url()).pathname==='/internal/v1/tenants');
 await form.locator('button[type="submit"]').click();assert.equal((await discovery).status(),200);
 await page.goto(new URL('/operator?view=plugin--mtc-text-playground--text-model',baseURL).toString());
 const model=page.getByRole('combobox',{name:'Model',exact:true});await model.waitFor();await model.click();await page.getByRole('option',{name:/browser-e2e-model.*openai/}).click();
 const timing=await page.evaluate(u=>performance.getEntriesByType('resource').filter(e=>e.name===u).map(e=>({name:e.name,encodedBodySize:(e as PerformanceResourceTiming).encodedBodySize,decodedBodySize:(e as PerformanceResourceTiming).decodedBodySize})),url.toString());
 assert.equal(timing.length,1);assert.equal(timing[0].decodedBodySize,original.length);assert.equal(timing[0].encodedBodySize,warm.body.length);assert.ok(timing[0].encodedBodySize<timing[0].decodedBodySize);
 const loaded=await (await page.request.get(new URL('/internal/v1/plugins',baseURL).toString(),{headers:{Authorization:`Bearer ${runtime.requireSeed().serviceCredential}`}})).json();
 const active=loaded.find((x:any)=>x.id==='mtc-text-playground');assert.equal(active.version,'1.1.4');assert.ok(active.contributions.operator_ui.every((x:any)=>x.module_sha256===`sha256:${sha(original)}`));
 for(const internal of ['mtc-internal-encodings','.mtc-encodings']) assert.equal((await page.request.get(new URL(`/ui-assets/${internal}/manifest.json`,baseURL).toString())).status(),404);
 assert.deepEqual(inference,[]);
 const requests=await (await fetch(new URL('/self/v1/requests?limit=1',baseURL),{headers:{Authorization:`Bearer ${runtime.requireSeed().clientCredential}`}})).json();
 assert.deepEqual(requests,[],'no inference seed or browser call');
 writeFileSync(`${evidence}/signed-browser.json`,JSON.stringify({module_sha256:sha(original),rawBytes:original.length,gzipBytes:warm.body.length,coldEncoding:cold.headers['content-encoding']??'identity',coldCache:cold.headers['cache-control'],active,timing,inference,requests,revisionRetirement:'real uninstall API exercised'},null,2));
 await page.screenshot({path:`${evidence}/playground.png`});
 const retired=await call(control+'/uninstall',{plugin_id:'mtc-text-playground',expected_revision:head.revision});
 assert.equal(retired.revision,head.revision+1);const retiredPublishedAt=new Date().toISOString();const retiredRuntime=await awaitRuntime(retired.revision);const retiredObservedAt=new Date().toISOString();
 assert.equal((await raw('gzip')).status,404);assert.equal((await raw('identity')).status,404);
 const after=(await call(control)).current;assert.equal(after.revision,3);
 writeFileSync(`${evidence}/retirement.json`,JSON.stringify({retired,after,retiredPublishedAt,retiredObservedAt,retiredRuntime,oldModuleGzip:404,oldModuleIdentity:404},null,2));
 } catch(error) {
 if(page){await page.screenshot({path:`${evidence}/failure.png`,fullPage:true}).catch(()=>{});const state=await page.evaluate(()=>({title:document.title,url:location.href,lang:document.documentElement.lang,locale:localStorage.getItem('mtc-locale'),controls:[...document.querySelectorAll('input,textarea,[role="combobox"],h1,h2')].map(e=>({tag:e.tagName,role:e.getAttribute('role'),name:e.getAttribute('aria-label'),placeholder:e.getAttribute('placeholder'),text:e.textContent?.slice(0,120)}))})).catch(()=>null);writeFileSync(`${evidence}/failure.json`,JSON.stringify({message:String(error),state,events},null,2));}
 throw error;
} finally {await runtime.stop();}
