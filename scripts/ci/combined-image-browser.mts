import assert from 'node:assert/strict';
import { readFileSync, writeFileSync, mkdirSync, readdirSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { request } from 'node:http';
import { gunzipSync } from 'node:zlib';
import { runtime, baseURL, tenant } from './support/runtime.js';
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
const assertVary=(headers:any)=>{const dimensions=String(headers.vary).split(',').map(value=>value.trim().toLowerCase());for(const dimension of ['accept-encoding','range'])assert.ok(dimensions.includes(dimension),`missing Vary ${dimension}: ${headers.vary}`);};
let page:any; const events:any[]=[]; const calls:any[]=[];
try {
 await runtime.start();
 // Diagnose the exact ordinary full-entry contract before any raw probe warms the host.
 const burstContext=await runtime.requireBrowser().newContext({locale:'en-US',serviceWorkers:'block'});
 page=await burstContext.newPage();let burstPhase='cold';const burstHeaders:any[]=[];
 page.on('response',(response:any)=>{const path=new URL(response.url()).pathname;if(/^\/ui-assets\/assets\/[^/]+-[A-Za-z0-9_-]{8}\.(?:js|css)$/.test(path)&&burstHeaders.length<128){const headers=response.headers();burstHeaders.push({phase:burstPhase,path,status:response.status(),headers:Object.fromEntries(['cache-control','content-encoding','content-length','vary','content-type'].map(name=>[name,headers[name]??null]))});}});
 const burstTimings=()=>page.evaluate(()=>performance.getEntriesByType('resource').map(entry=>{const timing=entry as PerformanceResourceTiming;return {path:new URL(timing.name).pathname,transfer:timing.transferSize,encoded:timing.encodedBodySize,decoded:timing.decodedBodySize};}));
 const burstColdDocument=await page.goto(new URL('/operator?asset-cache=cold',baseURL).toString());
 const burstEntries=await page.locator('script[type="module"][src], link[rel="stylesheet"][href]').evaluateAll((elements:Element[])=>elements.map(element=>new URL(element.getAttribute('src')??element.getAttribute('href')!,location.href).pathname));
 await page.locator('form.operator-credential').waitFor({state:'visible'});
 const burstCold=await burstTimings();burstPhase='warm';
 const burstWarmDocument=await page.goto(new URL('/operator?asset-cache=warm',baseURL).toString());
 await page.locator('form.operator-credential').waitFor({state:'visible'});
 const burstWarm=await burstTimings();
 const burstReceipt={productHead:process.env.PRODUCT_HEAD,entries:burstEntries,headers:burstHeaders,cold:burstCold,warm:burstWarm,documents:[burstColdDocument?.headers()['cache-control'],burstWarmDocument?.headers()['cache-control']]};
 writeFileSync(`${evidence}/ordinary-full-entry-burst.json`,JSON.stringify(burstReceipt,null,2));
 console.log('Bounded ordinary entry cache evidence',JSON.stringify(burstReceipt));
 assert.equal(burstColdDocument?.status(),200);assert.equal(burstWarmDocument?.status(),200);
 assert.deepEqual(burstReceipt.documents,['no-store','no-store']);
 assert.ok(burstEntries.some((path:string)=>path.endsWith('.js')));assert.ok(burstEntries.some((path:string)=>path.endsWith('.css')));
 const burstOperator=burstCold.find((entry:any)=>/^\/ui-assets\/assets\/Operator-[A-Za-z0-9_-]{8}\.js$/.test(entry.path)&&entry.transfer>0&&entry.decoded>0);assert.ok(burstOperator);
 assert.ok(burstWarm.some((entry:any)=>entry.path===burstOperator.path&&entry.transfer===0&&entry.decoded>0),'ordinary warm Operator zero transfer');
 for(const path of burstEntries){assert.ok(burstCold.some((entry:any)=>entry.path===path&&entry.transfer>0&&entry.decoded>0),`ordinary cold bytes ${path}`);assert.ok(burstWarm.some((entry:any)=>entry.path===path&&entry.transfer===0&&entry.decoded>0),`ordinary warm zero transfer ${path}`);}
 const allColdFingerprints=burstCold.filter((entry:any)=>/^\/ui-assets\/assets\/[^/]+-[A-Za-z0-9_-]{8}\.(?:js|css)$/.test(entry.path));
 assert.ok(allColdFingerprints.length>=burstEntries.length,'full lazy and entry set observed');
 for(const entry of allColdFingerprints){assert.ok(entry.transfer>0&&entry.decoded>0,`cold complete fingerprint ${entry.path}`);assert.ok(burstWarm.some((warm:any)=>warm.path===entry.path&&warm.transfer===0&&warm.decoded>0),`all entry and lazy fingerprint warm zero transfer ${entry.path}`);}
 await burstContext.close();page=undefined;
 const root=process.env.MTC_FINAL_IMAGE_WEB_ROOT!;
 const encodings=JSON.parse(readFileSync(`${root}/mtc-internal-encodings/manifest.json`,'utf8'));
 const targets=readdirSync(`${root}/assets`).filter(name=>/^.+-[A-Za-z0-9_-]{8}\.(?:js|css)$/.test(name)).map(name=>'assets/'+name);
 const absent=targets.filter(path=>!encodings.entries[path]);
 assert.ok(absent.length>0,'real final build includes a permanently unprofitable fingerprint asset');
 const immutable='public, max-age=31536000, immutable';
 const staticReceipts:any[]=[];
 for(const path of absent){
   const response=await raw('gzip',new URL('/ui-assets/'+path,baseURL));
   assert.equal(response.status,200);assert.equal(response.headers['content-encoding'],undefined);
   assert.equal(response.headers['cache-control'],immutable);assertVary(response.headers);
   assert.deepEqual(response.body,readFileSync(`${root}/${path}`));
   staticReceipts.push({kind:'permanent-identity',path,status:response.status,headers:response.headers,sha256:sha(response.body),bytes:response.body.length});
   const refused=await raw('gzip, identity;q=0',new URL('/ui-assets/'+path,baseURL));
   assert.equal(refused.status,406);assert.equal(refused.headers['cache-control'],undefined);
 }
 const operatorPath=Object.keys(encodings.entries).find(path=>/^assets\/Operator-.*\.js$/.test(path));assert.ok(operatorPath);
 const operatorOriginal=readFileSync(`${root}/${operatorPath}`);
 const operatorURL=new URL('/ui-assets/'+operatorPath,baseURL);
 const encoded=await raw('gzip',operatorURL);assert.equal(encoded.status,200);assert.equal(encoded.headers['content-encoding'],'gzip');assert.equal(encoded.headers['cache-control'],immutable);assert.deepEqual(gunzipSync(encoded.body),operatorOriginal);assert.equal(Number(encoded.headers['content-length']),encoded.body.length);
 const plain=await raw('identity',operatorURL);assert.equal(plain.status,200);assert.equal(plain.headers['content-encoding'],undefined);assert.equal(plain.headers['cache-control'],immutable);assert.deepEqual(plain.body,operatorOriginal);
 const partial=await raw('gzip',operatorURL,{Range:'bytes=0-9'});assert.equal(partial.status,200);assert.equal(partial.headers['content-encoding'],undefined);assert.equal(partial.headers['cache-control'],immutable);assert.deepEqual(partial.body,operatorOriginal);
 for(const response of [encoded,plain,partial])assertVary(response.headers);
 const rejected=await raw('gzip;q=0, identity;q=0',operatorURL);assert.equal(rejected.status,406);assert.equal(rejected.headers['cache-control'],undefined);
 const missing=await raw('gzip',new URL('/ui-assets/assets/missing-1234abcd.js',baseURL));assert.equal(missing.status,404);assert.equal(missing.headers['cache-control'],undefined);
 staticReceipts.push({kind:'gzip',path:operatorPath,headers:encoded.headers,bytes:encoded.body.length,sourceSha256:sha(operatorOriginal),decodedSha256:sha(gunzipSync(encoded.body))},{kind:'identity',headers:plain.headers},{kind:'range-complete-200',headers:partial.headers},{kind:'rejected',status:rejected.status,headers:rejected.headers},{kind:'missing',status:missing.status,headers:missing.headers});
 writeFileSync(`${evidence}/final-image-http.json`,JSON.stringify({targets:targets.length,representations:Object.keys(encodings.entries).length,staticReceipts},null,2));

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
 assert.equal(warm.headers['content-encoding'],'gzip');assert.equal(warm.headers['cache-control'],immutable);assert.deepEqual(gunzipSync(warm.body),original);
 assert.equal(Number(warm.headers['content-length']),warm.body.length);
 const identity=await raw('identity');assert.equal(identity.headers['cache-control'],immutable);assert.equal(identity.headers['content-encoding'],undefined);assert.deepEqual(identity.body,original);
 const reuse=await raw('gzip');assert.deepEqual(reuse.body,warm.body);
 const range=await raw('gzip',url,{Range:'bytes=0-9'});assert.equal(range.status,200);assert.equal(range.headers['content-encoding'],undefined);assert.deepEqual(range.body,original);
 for(const response of [cold,warm,identity,reuse,range])assertVary(response.headers);
 const html=await raw('gzip',new URL('/operator',baseURL));assert.equal(html.status,200);assert.equal(html.headers['content-encoding'],undefined);
 const api=await raw('gzip',new URL(control,baseURL),{Authorization:`Bearer ${process.env.MTC_E2E_SERVICE_TOKEN}`});assert.equal(api.status,200);assert.equal(api.headers['content-encoding'],undefined);
 writeFileSync(`${evidence}/module.identity.mjs`,identity.body);writeFileSync(`${evidence}/module.gzip`,warm.body);writeFileSync(`${evidence}/module.cold.mjs`,cold.body);
 const wire={observedAt:new Date().toISOString(),moduleSha256:sha(original),identity:{headers:identity.headers,length:identity.body.length,sha256:sha(identity.body)},gzip:{headers:warm.headers,length:warm.body.length,sha256:sha(warm.body),decodedSha256:sha(gunzipSync(warm.body))},cold:{headers:cold.headers,length:cold.body.length,sha256:sha(cold.body)},reuseEqual:true,range:{status:range.status,encoding:range.headers['content-encoding']??null,length:range.body.length},html:{status:html.status,encoding:html.headers['content-encoding']??null},api:{status:api.status,encoding:api.headers['content-encoding']??null}};
 writeFileSync(`${evidence}/wire.json`,JSON.stringify(wire,null,2));
 // Real Chromium HTTP cache: each ordering shares one context and exactly one URL.
 // No route interception, cache disabling, URL nonce or artificial Accept-Encoding.
 const rangeCache:any[]=[];
 for(const order of [['gzip','gzip','range','gzip'],['range','gzip','gzip','range']]){
   const cacheContext=await runtime.requireBrowser().newContext({locale:'en-US',serviceWorkers:'block'});
   const cachePage=await cacheContext.newPage();
   // Portal establishes same origin without loading the Operator module.
   await cachePage.goto(new URL('/portal',baseURL).toString());await cachePage.waitForLoadState('load');
   const session=await cacheContext.newCDPSession(cachePage);await session.send('Network.enable');
   const network:any[]=[];const cachedIds=new Set<string>();
   session.on('Network.requestServedFromCache',(event:any)=>cachedIds.add(event.requestId));
   session.on('Network.requestWillBeSent',(event:any)=>{if(event.request.url===operatorURL.toString())network.push({kind:'request',requestId:event.requestId,headers:event.request.headers});});
   session.on('Network.responseReceived',(event:any)=>{if(event.response.url===operatorURL.toString())network.push({kind:'response',requestId:event.requestId,status:event.response.status,headers:event.response.headers,fromDiskCache:!!event.response.fromDiskCache});});
   const steps:any[]=[];
   for(const variant of order){
     const observation=await cachePage.evaluate(async({url,range}:{url:string,range:boolean})=>{
       const response=await fetch(url,{headers:range?{Range:'bytes=0-9'}:{}});
       const bytes=await response.arrayBuffer();
       const digest=[...new Uint8Array(await crypto.subtle.digest('SHA-256',bytes))].map(byte=>byte.toString(16).padStart(2,'0')).join('');
       const timings=performance.getEntriesByName(url,'resource') as PerformanceResourceTiming[];
       const timing=timings[timings.length-1];
       return {variant:range?'range':'gzip',url:response.url,status:response.status,headers:Object.fromEntries(response.headers),decodedBytes:bytes.byteLength,sha256:digest,timing:{encodedBodySize:timing.encodedBodySize,decodedBodySize:timing.decodedBodySize,transferSize:timing.transferSize}};
     },{url:operatorURL.toString(),range:variant==='range'});
     steps.push(observation);
     // Save the first failure scene before any assertion, including CDP cache evidence.
     writeFileSync(`${evidence}/range-browser-cache.json`,JSON.stringify([...rangeCache,{order,steps,network,cachedRequestIds:[...cachedIds]}],null,2));
     assert.equal(observation.status,200);assert.equal(observation.url,operatorURL.toString());
     assert.equal(observation.sha256,sha(operatorOriginal));assert.equal(observation.decodedBytes,operatorOriginal.length);
     assert.equal(observation.headers['cache-control'],immutable);assertVary(observation.headers);
     assert.equal(observation.headers['content-encoding'],variant==='range'?undefined:'gzip');
     assert.equal(Number(observation.headers['content-length']),variant==='range'?operatorOriginal.length:encoded.body.length);
     assert.equal(observation.timing.encodedBodySize,variant==='range'?operatorOriginal.length:encoded.body.length);
     if(steps.length>1&&variant==='gzip'&&steps[steps.length-2].variant==='gzip')assert.equal(observation.timing.transferSize,0,'consecutive gzip uses ordinary browser cache');
   }
   assert.ok(steps.some(step=>step.variant==='range'&&step.timing.transferSize>0),'Range must reach real HTTP rather than reuse a cached gzip response');
   rangeCache.push({order,steps,network,cachedRequestIds:[...cachedIds]});
   writeFileSync(`${evidence}/range-browser-cache.json`,JSON.stringify(rangeCache,null,2));
   await cacheContext.close();
 }
 // Cache accounting uses ordinary Chromium cache, without request routing or artificial latency.
 const context=await runtime.requireBrowser().newContext({locale:'en-US',serviceWorkers:'block'});
 await context.addInitScript(({credential,tenant})=>{
   localStorage.setItem('mtc.operator.service-credential.v1',credential);
   localStorage.setItem('mtc.operator.tenant.v1',tenant);
   localStorage.setItem('mtc-locale','en');
 },{credential:runtime.requireSeed().serviceCredential,tenant});
 page=await context.newPage();
 const cdp=await context.newCDPSession(page);await cdp.send('Network.enable');
 const cached=new Set<string>();let phase='cold';const operatorNetwork:any[]=[];
 cdp.on('Network.requestServedFromCache',(event:any)=>cached.add(event.requestId));
 cdp.on('Network.responseReceived',(event:any)=>{if(new URL(event.response.url).pathname==='/ui-assets/'+operatorPath)operatorNetwork.push({phase,requestId:event.requestId,status:event.response.status,fromDiskCache:!!event.response.fromDiskCache,fromPrefetchCache:!!event.response.fromPrefetchCache});});
 const navigation:any[]=[];
 for(const current of ['cold','revisit']){
   phase=current;await page.goto(new URL('/operator?view=system-settings',baseURL).toString());
   await page.locator('form.operator-credential').waitFor();
   const resources=await page.evaluate((path:string)=>(performance.getEntriesByType('resource') as PerformanceResourceTiming[]).filter(e=>new URL(e.name).pathname===path).map(e=>({encoded:e.encodedBodySize,decoded:e.decodedBodySize,transfer:e.transferSize})), '/ui-assets/'+operatorPath);
   assert.equal(resources.length,1,`${current} loads Operator exactly once`);
   const records=operatorNetwork.filter(event=>event.phase===current).map(event=>({...event,cached:cached.has(event.requestId)||event.fromDiskCache||event.fromPrefetchCache}));
   assert.equal(records.filter(event=>!event.cached).length,current==='cold'?1:0,`${current} actual wire Operator fetch count`);
   if(current==='cold'){assert.equal(resources[0].encoded,encoded.body.length);assert.equal(resources[0].decoded,operatorOriginal.length);assert.ok(resources[0].transfer>0);}else assert.equal(resources[0].transfer,0);
   navigation.push({phase:current,resources,records});
   writeFileSync(`${evidence}/navigation.json`,JSON.stringify(navigation,null,2));
 }
 const portalContext=await runtime.requireBrowser().newContext({locale:'en-US',serviceWorkers:'block'});
 const portal=await portalContext.newPage();const portalRequests:string[]=[];
 portal.on('request',(request:any)=>{if(new URL(request.url()).pathname==='/ui-assets/'+operatorPath)portalRequests.push(request.url());});
 await portal.goto(new URL('/portal',baseURL).toString());await portal.locator('main').waitFor();await portal.waitForLoadState('load');
 assert.deepEqual(portalRequests,[],'cold Portal must not fetch Operator');
 const portalResources=await portal.evaluate((path:string)=>performance.getEntriesByType('resource').filter(e=>new URL(e.name).pathname===path).length,'/ui-assets/'+operatorPath);assert.equal(portalResources,0);
 navigation.push({phase:'cold-portal',operatorRequests:portalRequests,operatorResources:portalResources});
 writeFileSync(`${evidence}/navigation.json`,JSON.stringify(navigation,null,2));await portalContext.close();
await page.addInitScript(()=>localStorage.setItem('mtc-locale','en'));const inference:string[]=[];page.on('pageerror',(error:any)=>events.push({kind:'pageerror',message:error.message}));page.on('response',(response:any)=>{if(response.status()>=400)events.push({kind:'http',status:response.status(),path:new URL(response.url()).pathname});});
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
