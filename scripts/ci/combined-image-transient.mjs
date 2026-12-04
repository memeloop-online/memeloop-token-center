// Explicit fault container of the same image. The primary browser container never mounts Web.
import assert from 'node:assert/strict';
import {cpSync,mkdirSync,mkdtempSync,readFileSync,writeFileSync,unlinkSync} from 'node:fs';
import {join} from 'node:path';
import {spawn,spawnSync} from 'node:child_process';
import {request} from 'node:http';
import {gunzipSync} from 'node:zlib';
const image=process.env.MTC_DIAGNOSTIC_IMAGE;
assert.match(image??'',/^sha256:[a-f0-9]{64}$/);
const evidence=process.env.MTC_DIAGNOSTIC_EVIDENCE;
const work=mkdtempSync(join(process.env.RUNNER_TEMP,'combined-transient-'));
const root=join(work,'web');cpSync(process.env.MTC_FINAL_IMAGE_WEB_ROOT,root,{recursive:true});
for(const name of ['plugins','spool','archive'])mkdirSync(join(work,name));
const manifest=JSON.parse(readFileSync(join(root,'mtc-internal-encodings/manifest.json'),'utf8'));
const path=Object.keys(manifest.entries).find(path=>/^assets\/Operator-.*\.js$/.test(path));assert.ok(path);
const entry=manifest.entries[path];const variant=join(root,'mtc-internal-encodings',entry.representation);
const original=readFileSync(join(root,path));const encoded=readFileSync(variant);unlinkSync(variant);
const container='mtc-combined-transient-'+process.pid;
const env={MTC_LISTEN:'127.0.0.1:41741',MTC_DATABASE_URL:`sqlite://${work}/fault.db?mode=rwc`,MTC_DATABASE_MAX_CONNECTIONS:'2',MTC_KEY_PEPPER:'browser-e2e-pepper-is-not-a-real-secret-value',MTC_SERVICE_TOKEN:process.env.MTC_E2E_SERVICE_TOKEN,MTC_PLUGIN_DIR:join(work,'plugins'),MTC_WEB_ROOT:'/usr/share/memeloop-token-center/web',MTC_ARCHIVE_BACKEND:'filesystem',MTC_ARCHIVE_PATH:join(work,'archive'),MTC_RESPONSES_REQUEST_SPOOL_PATH:join(work,'spool'),RUST_LOG:'warn'};
const args=['run','--name',container,'--read-only','--network','host','--cap-drop','ALL','--security-opt','no-new-privileges','--user',process.getuid()+':'+process.getgid(),'--tmpfs','/tmp:rw,nosuid,nodev,size=64m','--mount',`type=bind,src=${work},dst=${work}`,'--mount',`type=bind,src=${root},dst=/usr/share/memeloop-token-center/web,readonly`,...Object.entries(env).flatMap(([key,value])=>['--env',key+'='+value]),image,'serve','--role','all'];
const child=spawn('docker',args,{stdio:'inherit'});
const raw=encoding=>new Promise((resolve,reject)=>{const r=request('http://127.0.0.1:41741/ui-assets/'+path,{headers:{'Accept-Encoding':encoding}},response=>{const parts=[];response.on('data',part=>parts.push(part));response.on('end',()=>resolve({status:response.statusCode,headers:response.headers,body:Buffer.concat(parts)}));});r.on('error',reject);r.end();});
try{
 let ready=false;for(let i=0;i<240;i++){try{ready=(await fetch('http://127.0.0.1:41741/readyz',{signal:AbortSignal.timeout(1000)})).ok;}catch{}if(ready)break;assert.equal(child.exitCode,null,'fault container must remain alive');await new Promise(r=>setTimeout(r,500));}assert.ok(ready,'same-image fault container readiness');
 const cold=await raw('gzip');assert.equal(cold.status,200);assert.equal(cold.headers['content-encoding'],undefined);assert.equal(cold.headers['cache-control'],'no-cache');assert.deepEqual(cold.body,original);
 const refused=await raw('gzip, identity;q=0');assert.equal(refused.status,406);assert.equal(refused.headers['cache-control'],undefined);
 writeFileSync(variant,encoded);
 let recovered;for(let i=0;i<60;i++){recovered=await raw('gzip');if(recovered.headers['content-encoding']==='gzip')break;await new Promise(r=>setTimeout(r,100));}
 assert.equal(recovered.status,200);assert.equal(recovered.headers['content-encoding'],'gzip');assert.equal(recovered.headers['cache-control'],'public, max-age=31536000, immutable');assert.deepEqual(recovered.body,encoded);assert.deepEqual(gunzipSync(recovered.body),original);
 writeFileSync(join(evidence,'same-url-transient.json'),JSON.stringify({image,container,path,fault:'declared gzip temporarily absent in explicitly mounted copy of original image Web tree',fallback:{status:cold.status,headers:cold.headers},refused:{status:refused.status,headers:refused.headers},recovered:{status:recovered.status,headers:recovered.headers},sameURL:true,unchangedOriginal:true},null,2));
}finally{
 const inspection=spawnSync('docker',['inspect',container],{encoding:'utf8'});writeFileSync(join(evidence,'transient-container-inspect.json'),inspection.stdout);
 spawnSync('docker',['logs',container],{stdio:'inherit'});spawnSync('docker',['stop','--time','10',container],{stdio:'inherit'});spawnSync('docker',['rm','--force',container],{stdio:'inherit'});
}
