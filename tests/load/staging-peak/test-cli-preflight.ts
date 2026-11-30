import { test } from "node:test";
import assert from "node:assert/strict";
import { chmodSync, copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";

test("ConfigMap-layout CLI reaches load after exact read-only preflight in the bound runtime", () => {
  const image=process.env.MTC_PREFLIGHT_RUNTIME_IMAGE;
  const version=process.env.MTC_PREFLIGHT_NODE_VERSION;
  const cwd=process.env.MTC_PREFLIGHT_CWD;
  assert.match(image??"",/^ghcr\.io\/memeloop-online\/memeloop-token-center-staging-peak-mock@sha256:[a-f0-9]{64}$/);
  assert.match(version??"",/^v24\.\d+\.\d+$/);
  assert(cwd?.startsWith("/"));
  const root=mkdtempSync(join(tmpdir(),"staging-cli-preflight-"));
  const runner=join(root,"runner"), input=join(root,"input"), evidence=join(root,"evidence");
  const revision="..2026_01_01_00_00_00.000000001";
  const actual=join(runner,revision);
  mkdirSync(actual,{recursive:true});mkdirSync(input);mkdirSync(evidence);chmodSync(root,0o755);chmodSync(runner,0o755);chmodSync(actual,0o755);chmodSync(input,0o755);chmodSync(evidence,0o777);
  for(const file of ["run.ts","fixture-setup.ts","identity.ts","fixture.ts","baseline.ts","capacity-evidence.ts"]){
    copyFileSync(fileURLToPath(new URL(`./${file}`,import.meta.url)),join(actual,file));
    chmodSync(join(actual,file),0o444);symlinkSync(`..data/${file}`,join(runner,file));
  }
  writeFileSync(join(actual,"package.json"),'{"type":"module"}');chmodSync(join(actual,"package.json"),0o444);
  symlinkSync("..data/package.json",join(runner,"package.json"));symlinkSync(revision,join(runner,"..data"));
  const policy={max_concurrency:8,requests_per_minute:600,tokens_per_minute:1000000000,enforcement_mode:"metered_unlimited",daily_budget:null,weekly_budget:null,lifetime_budget:null};
  const fixture={tenant:"synthetic-cli-tenant",principal:"synthetic-cli-principal",alias:"synthetic-cli-key",key_id:"00000000-0000-4000-8000-000000000001",model:"synthetic-cli-model",route_id:"synthetic-route",upstream_id:"synthetic-upstream",policy};
  const candidate=Object.fromEntries(["gateway","control","worker"].map(role=>[role,{source_sha:"a".repeat(40),image_digest:`sha256:${"b".repeat(64)}`}])) as Record<string,{source_sha:string;image_digest:string}>;
  const plan={release_batch:"synthetic-cli-preflight",window_ms:1,drain_timeout_ms:1000,baseline:null,candidate,candidate_evidence:{candidate,observed_at:"2026-01-01T00:00:00Z"},arrivals:[{protocol:"responses",at_ms:0,scenario:"normal",session:"synthetic-one",stream:true,request_padding_bytes:16384,response_fixture_bytes:65536,chunk_delay_ms:5000,client_read_delay_ms:0,expected_status:200}]};
  writeFileSync(join(input,"existing-fixture.json"),JSON.stringify(fixture));writeFileSync(join(input,"plan.json"),JSON.stringify(plan));
  for(const file of ["existing-fixture.json","plan.json"])chmodSync(join(input,file),0o444);
  writeFileSync(join(root,"preload.mjs"),String.raw`
import {appendFileSync,readFileSync,writeFileSync} from 'node:fs';
const fixture=JSON.parse(readFileSync('/input/existing-fixture.json','utf8'));
writeFileSync('/evidence/process.json',JSON.stringify({uid:process.getuid(),gid:process.getgid(),version:process.version,cwd:process.cwd(),argv:process.argv}));
const trace=value=>appendFileSync('/evidence/trace.ndjson',JSON.stringify(value)+'\n');
const endpoints={mock:'mtc-synthetic-cli-mock:18080',control:'mtc-synthetic-cli-control:8080',gateway:'mtc-synthetic-cli-gateway:8080'};
const normal='http://'+endpoints.mock+'/scenario/normal';
globalThis.fetch=async(input,init={})=>{
 const url=new URL(input),method=init.method??'GET';
 trace({method,host:url.host,path:url.pathname,query:Object.fromEntries(url.searchParams)});
 const auth=init.headers?.authorization;
 if(url.host===endpoints.control&&auth!=='Bearer synthetic-only-service-token')throw Error('wrong synthetic service identity');
 if(url.host===endpoints.gateway&&auth!=='Bearer synthetic-only-key')throw Error('wrong synthetic bearer identity');
 if(url.host===endpoints.gateway&&url.pathname==='/v1/responses'&&method==='POST'){
   const body=JSON.parse(init.body);if(body.model!==fixture.model)throw Error('wrong synthetic load model');
   trace({would_load:true});throw Error('synthetic load blocked before all network');
 }
 if(method!=='GET')throw Error('setup or copy POST forbidden');
 let value;
 if(url.host===endpoints.mock&&url.pathname==='/identity')value={run_id:'synthetic-cli',source_sha:'c'.repeat(40)};
 else if(url.host===endpoints.control&&url.pathname==='/version')value={revision:'a'.repeat(40)};
 else if(url.host===endpoints.gateway&&url.pathname==='/self/v1/key')value={key_id:fixture.key_id,alias:fixture.alias,currency:'USD',credential_generation:1,created_at:0,policy:fixture.policy,available_balance:'100'};
 else if(url.host===endpoints.control&&url.searchParams.get('tenant_external_id')===fixture.tenant){
   if(url.pathname==='/internal/v1/upstreams')value=[{id:fixture.upstream_id,tenant_external_id:fixture.tenant,driver:'http-json',auth_kind:'none',status:'active',has_proxy:false,config:{base_url:normal,network_scope:'private'}}];
   else if(url.pathname==='/internal/v1/model-routes')value=[{id:fixture.route_id,public_model:fixture.model,tenant_external_id:fixture.tenant,enabled:true,protocol:'openai',upstream_model:fixture.model,upstream_account_id:fixture.upstream_id,priority:0}];
   else if(url.pathname==='/internal/v1/keys'&&url.searchParams.get('principal_external_id')===fixture.principal)value=[{key_id:fixture.key_id,alias:fixture.alias,tenant_external_id:fixture.tenant,currency:'USD',credential_copy_available:false,policy:fixture.policy}];
   else if(url.pathname==='/internal/v1/keys/'+fixture.key_id+'/routing')value={route_ids:[fixture.route_id],effective_route_ids:[fixture.route_id],route_group_ids:[]};
 }
 if(url.host===endpoints.control&&url.pathname==='/internal/v1/model-prices'&&url.searchParams.get('currency')==='USD')value=[{model:fixture.model,currency:'USD',input_per_million:'0.01',output_per_million:'0.02'}];
 if(value===undefined)throw Error('unknown synthetic URL forbidden');
 return new Response(JSON.stringify(value),{status:200});
};
`);
  chmodSync(join(root,"preload.mjs"),0o444);
  const env={POD_NAMESPACE:"memeloop-token-center-staging",MTC_PEAK_TARGET_PROFILE:"run-owned",MTC_PEAK_RUN_ID:"synthetic-cli",MTC_PEAK_FIXTURE_ID:"synthetic-cli",MTC_HARNESS_SOURCE_SHA:"d".repeat(40),MTC_PEAK_MOCK_SOURCE_SHA:"c".repeat(40),MTC_PEAK_PLAN_FILE:"/input/plan.json",MTC_PEAK_REPORT_FILE:"/evidence/report.json",MTC_PEAK_EXISTING_FIXTURE_FILE:"/input/existing-fixture.json",MTC_PEAK_EXISTING_KEY:"synthetic-only-key",MTC_TEST_SERVICE_TOKEN:"synthetic-only-service-token"};
  try {
    const args=["run","--rm","--network","none","--user","1000:1000","--mount",`type=bind,src=${runner},dst=/runner,readonly`,"--mount",`type=bind,src=${input},dst=/input,readonly`,"--mount",`type=bind,src=${evidence},dst=/evidence`,"--mount",`type=bind,src=${join(root,"preload.mjs")},dst=/preload.mjs,readonly`,...Object.entries(env).flatMap(([key,value])=>["--env",`${key}=${value}`]),"--entrypoint","node",image!,"--import","/preload.mjs","/runner/run.ts"];
    const child=spawnSync("docker",args,{encoding:"utf8",timeout:120000,maxBuffer:1024*1024});
    assert.equal(child.error,undefined);assert.equal(child.status,2,child.stderr);
    const processEvidence=JSON.parse(readFileSync(join(evidence,"process.json"),"utf8"));
    assert.deepEqual({uid:processEvidence.uid,gid:processEvidence.gid,version:processEvidence.version,cwd:processEvidence.cwd},{uid:1000,gid:1000,version,cwd});
    assert.equal(processEvidence.argv[1],"/runner/run.ts");
    const trace=readFileSync(join(evidence,"trace.ndjson"),"utf8").trim().split("\n").map(line=>JSON.parse(line));
    const paths=trace.filter(row=>row.method==='GET').map(row=>row.path);
    assert.deepEqual(paths,["/identity","/version","/self/v1/key","/internal/v1/upstreams","/internal/v1/model-prices","/internal/v1/model-routes","/internal/v1/keys",`/internal/v1/keys/${fixture.key_id}/routing`]);
    assert.equal(trace.filter(row=>row.would_load===true).length,1);
    assert.deepEqual(trace.filter(row=>row.method==='POST').map(row=>[row.host,row.path]),[["mtc-synthetic-cli-gateway:8080","/v1/responses"]]);
    const report=JSON.parse(readFileSync(join(evidence,"report.json"),"utf8"));
    assert.equal(report.started,1);assert.equal(report.failed,1);assert.equal(report.requests[0].error,"transport_or_timeout");
    assert.deepEqual(JSON.parse(child.stdout),report);
    console.log(JSON.stringify({event:"synthetic_configmap_preflight",process:processEvidence,readonly_gets:paths.length,would_load:1,real_network:"disabled",setup_posts:0}));
  } finally {rmSync(root,{recursive:true,force:true});}
});
