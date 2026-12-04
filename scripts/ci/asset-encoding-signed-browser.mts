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
const raw=(encoding:string)=>new Promise<{headers:any,body:Buffer,status:number}>((resolve,reject)=>{
 const r=request(url,{headers:{'Accept-Encoding':encoding}},response=>{const parts:Buffer[]=[];response.on('data',b=>parts.push(b));response.on('end',()=>resolve({headers:response.headers,body:Buffer.concat(parts),status:response.statusCode!}));});r.on('error',reject);r.end();
});
try {
 await runtime.start();
 let operation=0; const control='/internal/v1/plugin-runtime';
 const call=async(path:string,data?:any)=>{const response=await fetch(new URL(path,baseURL),{method:data===undefined?'GET':'POST',headers:{Authorization:`Bearer ${process.env.MTC_E2E_SERVICE_TOKEN}`,'Content-Type':'application/json','Idempotency-Key':`encoding-${++operation}`},body:data===undefined?undefined:JSON.stringify(data)});assert.ok(response.ok,`${path} HTTP ${response.status}: ${response.ok?'':await response.text()}`);return response.status===204?null:response.json();};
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
 writeFileSync(`${evidence}/runtime-installed.json`,JSON.stringify(installedRuntime,null,2));
 writeFileSync(`${evidence}/activation.json`,JSON.stringify({resolution,job,published,head},null,2));
 const cold=await raw('gzip');assert.equal(cold.status,200);assert.equal(cold.headers['content-encoding'],undefined,'first module read is identity while encoding runs');
 if(cold.headers['content-encoding']==='gzip')assert.deepEqual(gunzipSync(cold.body),original);
 else {assert.deepEqual(cold.body,original);assert.equal(cold.headers['cache-control'],'no-cache');}
 let warm=await raw('gzip');for(let i=0;i<100&&!warm.headers['content-encoding'];i++){await new Promise(r=>setTimeout(r,50));warm=await raw('gzip');}
 assert.equal(warm.headers['content-encoding'],'gzip');assert.deepEqual(gunzipSync(warm.body),original);
 assert.equal(Number(warm.headers['content-length']),warm.body.length);
 const identity=await raw('identity');assert.equal(identity.headers['content-encoding'],undefined);assert.deepEqual(identity.body,original);
 const reuse=await raw('gzip');assert.deepEqual(reuse.body,warm.body);
 const page=await runtime.requireBrowser().newPage();const inference:string[]=[];
 page.on('request',r=>{if(new URL(r.url()).pathname.startsWith('/internal/v1/inference/'))inference.push(r.url());});
 await page.goto(new URL('/operator?view=system-settings',baseURL).toString());
 const form=page.locator('form.operator-credential[aria-busy="false"]');
 await form.locator('input[name="credential"]').fill(runtime.requireSeed().serviceCredential);
 const discovery=page.waitForResponse(r=>new URL(r.url()).pathname==='/internal/v1/tenants');
 await form.locator('button[type="submit"]').click();assert.equal((await discovery).status(),200);
 await page.getByText('文本模型',{exact:true}).first().click();
 await page.getByRole('textbox',{name:'Type a message',exact:true}).waitFor();
 const timing=await page.evaluate(u=>performance.getEntriesByType('resource').filter(e=>e.name===u).map(e=>({name:e.name,encodedBodySize:(e as PerformanceResourceTiming).encodedBodySize,decodedBodySize:(e as PerformanceResourceTiming).decodedBodySize})),url.toString());
 assert.equal(timing.length,1);assert.equal(timing[0].decodedBodySize,original.length);assert.equal(timing[0].encodedBodySize,warm.body.length);assert.ok(timing[0].encodedBodySize<timing[0].decodedBodySize);
 const loaded=await (await page.request.get(new URL('/internal/v1/plugins',baseURL).toString(),{headers:{Authorization:`Bearer ${runtime.requireSeed().serviceCredential}`}})).json();
 const active=loaded.find((x:any)=>x.id==='mtc-text-playground');assert.equal(active.version,'1.1.4');assert.ok(active.contributions.operator_ui.every((x:any)=>x.module_sha256===`sha256:${sha(original)}`));
 for(const internal of ['mtc-internal-encodings','.mtc-encodings']) assert.equal((await page.request.get(new URL(`/ui-assets/${internal}/manifest.json`,baseURL).toString())).status(),404);
 assert.deepEqual(inference,[]);
 const requests=await (await fetch(new URL('/self/v1/requests?limit=1',baseURL),{headers:{Authorization:`Bearer ${runtime.requireSeed().clientCredential}`}})).json();
 assert.deepEqual(requests,[],'no inference seed or browser call');
 writeFileSync(`${evidence}/signed-browser.json`,JSON.stringify({module_sha256:sha(original),rawBytes:original.length,gzipBytes:warm.body.length,coldEncoding:cold.headers['content-encoding']??'identity',coldCache:cold.headers['cache-control'],active,timing,inference,revisionRetirement:'real uninstall API exercised'},null,2));
 await page.screenshot({path:`${evidence}/playground.png`});
 const retired=await call(control+'/uninstall',{plugin_id:'mtc-text-playground',expected_revision:head.revision});
 assert.equal(retired.revision,head.revision+1);await awaitRuntime(retired.revision);
 assert.equal((await raw('gzip')).status,404);assert.equal((await raw('identity')).status,404);
 const after=(await call(control)).current;assert.equal(after.revision,3);
 writeFileSync(`${evidence}/retirement.json`,JSON.stringify({retired,after,oldModuleGzip:404,oldModuleIdentity:404},null,2));
} finally {await runtime.stop();}
