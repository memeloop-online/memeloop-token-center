import "./test-cli-preflight.ts";
import { test } from "node:test";
import assert from "node:assert/strict";
import { validateBaseline, baselineIdentity } from "./baseline.ts";
import { createStagingMock } from "./mock.ts";

test("missing natural peak evidence cannot become a passing baseline", () => {
  for (const value of [null, {}, { schema_version: 1, windows: [] }]) assert.throws(() => validateBaseline(value));
  const measured = { schema_version: 1 as const, evidence: { source: "synthetic-unit-contract-only", observed_from: "2026-01-01T00:00:00Z", observed_until: "2026-01-01T01:00:00Z", query_sha256: "a".repeat(64) }, windows: [{ seconds: 60, requests: 120, max_in_flight: 4, input_bytes: 1000, output_bytes: 2000 }], protocol_requests: { chat: 120 } };
  assert.equal(baselineIdentity(measured).length, 64);
  assert.throws(() => validateBaseline({ ...measured, windows: [{ ...measured.windows[0], requests: 0 }] }));
});

test("external staging mock reuses gateway JSON/SSE contracts and isolates failures", async () => {
  const { server } = createStagingMock();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address(); assert(address && typeof address !== "string");
  const url = `http://127.0.0.1:${address.port}`;
  try {
    const json = await fetch(`${url}/scenario/normal/v1/chat/completions`, { method: "POST", body: JSON.stringify({ model: "isolated-mock", messages: [{ role: "user", content: "test" }] }) });
    assert.equal(json.status, 200); assert.equal((await json.json() as any).choices[0].message.content, "ok");
    const sse = await fetch(`${url}/scenario/normal/v1/chat/completions`, { method: "POST", body: JSON.stringify({ model: "isolated-mock", benchmark: { mode: "stream", bytes: 8192, chunk_bytes: 4096 } }) });
    assert.equal(sse.status, 200); assert.match(await sse.text(), /data: \[DONE\]/);
    const failure = await fetch(`${url}/scenario/upstream-error/v1/chat/completions`, { method: "POST", body: "{}" });
    assert.equal(failure.status, 503); await failure.arrayBuffer();
    const unknown = await fetch(`${url}/v1/chat/completions`, { method: "POST", body: "{}" });
    assert.equal(unknown.status, 404);
    const evidence = await (await fetch(`${url}/evidence`)).json() as any;
    assert(evidence.emitted_bytes >= 8192);
    assert(evidence.emitted_chunks > 0);
    const streamed = evidence.streams.find((row: any) => row.scenario === "normal" && row.emitted_chunks > 0);
    assert(streamed?.first_write_at && streamed.last_write_at && streamed.ended_at);
    assert(Date.parse(streamed.accepted_at) <= Date.parse(streamed.first_write_at));
    assert(Date.parse(streamed.last_write_at) <= Date.parse(streamed.ended_at));
  } finally { server.closeAllConnections(); await new Promise<void>((resolve) => server.close(() => resolve())); }
});

import { validatePlan } from "./run.ts";
import { manifests } from "./manifests.ts";
test("TEST-only immutable manifests never mount production secrets or service-account tokens", () => {
  const plan=validatePlan({release_batch:"synthetic-contract-only",window_ms:1000,drain_timeout_ms:1000,baseline:null,arrivals:[{protocol:"chat",at_ms:0,scenario:"normal",session:"unit",stream:false,request_padding_bytes:0,response_fixture_bytes:0,chunk_delay_ms:0,client_read_delay_ms:0,expected_status:200}]});
  const bundle=manifests("contract","example.invalid/test@sha256:"+"a".repeat(64),"b".repeat(40),plan);
  for(const item of bundle.items) assert.equal(item.metadata.namespace,"memeloop-token-center-test");
  const serialized=JSON.stringify(bundle); assert(!serialized.includes("memeloop-token-center-secrets"));
  for(const item of bundle.items.filter(item=>["Job","Deployment"].includes(item.kind))) assert.equal((item as any).spec.template.spec.automountServiceAccountToken,false);
  assert.throws(()=>manifests("contract","example.invalid/test:latest","b".repeat(40),plan));
  assert.throws(()=>validatePlan({...plan,arrivals:[{...plan.arrivals[0],at_ms:1001}]}));
});

test("tool session mock preserves the tool-call identity through its result", async()=>{
  const {server}=createStagingMock(); await new Promise<void>(resolve=>server.listen(0,"127.0.0.1",resolve));
  const address=server.address(); assert(address&&typeof address!=="string"); const url=`http://127.0.0.1:${address.port}/scenario/tool-session/v1/chat/completions`;
  try {
    const first=await fetch(url,{method:"POST",body:JSON.stringify({model:"synthetic",messages:[{role:"user",content:"tool"}]})});
    const message=(await first.json() as any).choices[0].message; assert.equal(message.tool_calls[0].id,"call_staging_echo");
    const second=await fetch(url,{method:"POST",body:JSON.stringify({model:"synthetic",messages:[message,{role:"tool",tool_call_id:message.tool_calls[0].id,content:"synthetic"}]})});
    assert.equal((await second.json() as any).choices[0].message.content,"tool-complete");
  }finally{server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));}
});


test("native Responses SSE exposes completed usage and output",async()=>{
  const {server}=createStagingMock();await new Promise<void>(resolve=>server.listen(0,"127.0.0.1",resolve));
  const address=server.address();assert(address&&typeof address!=="string");
  try{const response:Response=await fetch(`http://127.0.0.1:${address.port}/scenario/normal/v1/responses`,{method:"POST",body:JSON.stringify({model:"synthetic",input:"test",stream:true,benchmark:{bytes:8192}})});const text=await response.text();assert.match(text,/event: response.completed/);assert.match(text,/"input_tokens":2/);assert.match(text,/"output_text"/);}finally{server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));}
});

import { referencePlan } from "./reference-plan.ts";
test("sampled reference phases preserve lower-bound qualification gaps",()=>{
  const plan=referencePlan("synthetic-unit-only",1.7,91);
  assert.equal(plan.arrivals.filter(row=>row.at_ms===0).length,91);
  assert.equal(plan.arrivals.filter(row=>row.at_ms>=30_000&&row.at_ms<90_000).length,102);
  assert.equal(plan.baseline,null);
  assert.throws(()=>referencePlan("",1.7,91));
});

import { qualify } from "./report.ts";
test("missing observer or real baseline cannot qualify the release",()=>{
  const report=qualify({run_id:"contract",source_sha:"a".repeat(40),offered:1,started:1,unissued:0,failed:0,requests:[]},null,null);
  assert.equal(report.qualification,"NOT_EVALUATED");assert(report.missing_evidence.includes("complete_historical_baseline"));
  assert.equal(qualify({run_id:"contract",offered:1,started:1,unissued:0,failed:1},null,null).qualification,"FAILED");
});

import { artifactHash } from "./identity.ts";
import { FixtureVerifier } from "./fixture.ts";
test("qualifier rejects observations from another image, plan or baseline",()=>{
  const candidate=Object.fromEntries(["gateway","control","worker"].map(role=>[role,{source_sha:"b".repeat(40),image_digest:"sha256:"+"c".repeat(64)}]));
  const plan={candidate,candidate_evidence:{candidate,observed_at:"2026-01-01T00:00:00Z"},baseline:null};
  const load={run_id:"bound",source_sha:"a".repeat(40),harness_source_sha:"a".repeat(40),candidate,plan_sha256:artifactHash(plan),baseline_sha256:artifactHash(null),candidate_evidence_sha256:artifactHash(plan.candidate_evidence),offered:0,started:0,unissued:0,failed:0};
  const observer={run_id:load.run_id,source_sha:load.source_sha,harness_source_sha:load.harness_source_sha,candidate_before:candidate,candidate_after:candidate,plan_sha256:load.plan_sha256,baseline_sha256:load.baseline_sha256,candidate_evidence_sha256:load.candidate_evidence_sha256};
  assert.equal(qualify(load,observer,null,plan).qualification,"NOT_EVALUATED");
  for(const patch of [{plan_sha256:"d".repeat(64)},{baseline_sha256:"e".repeat(64)},{candidate_after:{...candidate,gateway:{source_sha:"f".repeat(40),image_digest:"sha256:"+"1".repeat(64)}}}])assert.equal(qualify(load,{...observer,...patch},null,plan).qualification,"FAILED");
});

test("buffered fixture sends actual large JSON and verifies payload size/content",async()=>{
  const {server}=createStagingMock();await new Promise<void>(resolve=>server.listen(0,"127.0.0.1",resolve));const address=server.address();assert(address&&typeof address!=="string");
  try{for(const protocol of ["chat","responses"] as const){const bytes=256*1024;const response: Response=await fetch(`http://127.0.0.1:${address.port}/scenario/normal/v1/${protocol==="chat"?"chat/completions":"responses"}`,{method:"POST",body:JSON.stringify({model:"synthetic",stream:false,benchmark:{mode:"buffered",bytes}})});const wire: Uint8Array=new Uint8Array(await response.arrayBuffer());assert(wire.byteLength>bytes);const verifier=new FixtureVerifier(protocol,false,bytes);verifier.consume(wire);const result=verifier.finish(wire.byteLength);assert.equal(result.verified,true);assert.equal(result.response_payload_bytes,bytes);const wrong=new FixtureVerifier(protocol,false,bytes+1);wrong.consume(wire);assert.equal(wrong.finish(wire.byteLength).verified,false);}}finally{server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));}
});

import { targetEndpoints, existingFixtureInput } from "./run.ts";
test("isolated endpoints bind namespace to exact services", () => {
  const env = { POD_NAMESPACE: "memeloop-token-center-staging", MTC_PEAK_RUN_ID: "tool-fixture-20261118" };
  const endpoints = targetEndpoints(env);
  assert.equal(endpoints.forwarded, false);
  assert.equal(endpoints.gateway.href, "http://mtc-staging-gateway:8080/");
  assert.equal(endpoints.control.href, "http://mtc-staging-control:8080/");
  assert.equal(endpoints.mock.href, "http://mtc-peak-tool-fixture-20261118-mock:18080/");
  assert.equal(targetEndpoints({ ...env, POD_NAMESPACE: "memeloop-token-center-test" }).gateway.hostname, "memeloop-token-center-test-gateway");
  for (const invalid of [
    { ...env, POD_NAMESPACE: "memeloop-token-center" },
    { ...env, POD_NAMESPACE: undefined },
    { ...env, MTC_PEAK_RUN_ID: undefined },
    { ...env, MTC_TEST_GATEWAY_URL: "http://memeloop-token-center-test-gateway:8080" },
    { ...env, MTC_TEST_CONTROL_URL: "http://mtc-staging-control:8080/private" },
    { ...env, MTC_TEST_MOCK_URL: "http://mtc-staging-mock:8080" },
    { ...env, MTC_PEAK_OPERATOR_FORWARD: "1" },
  ]) assert.throws(() => targetEndpoints(invalid));
});

test("operator forwarding remains explicit in report inputs", () => {
  const endpoints = targetEndpoints({ POD_NAMESPACE: "memeloop-token-center-test", MTC_PEAK_RUN_ID: "unit", MTC_PEAK_OPERATOR_FORWARD: "1", MTC_TEST_GATEWAY_URL: "http://127.0.0.1:18090", MTC_TEST_CONTROL_URL: "http://127.0.0.1:18089", MTC_TEST_MOCK_URL: "http://127.0.0.1:18091", MTC_PEAK_UPSTREAM_BASE_URL: "http://10.42.8.1:18080", MTC_PEAK_TEST_GATEWAY_POD_IP: "10.42.8.1" });
  assert.equal(endpoints.forwarded, true);
});

import { reuseFixture, verifyExistingBearer } from "./fixture-setup.ts";
test("existing isolated fixture is verified and copied without creating or rotating entities", async()=>{
  const tenant="staging-peak-run", model="staging-peak-run-normal";
  const upstream={id:"u",name:model,tenant_external_id:tenant,driver:"http-json",auth_kind:"none",status:"active",has_proxy:false,config:{base_url:"http://mock:18080/scenario/normal",network_scope:"private"}};
  const route={id:"r",public_model:model,tenant_external_id:tenant,enabled:true,protocol:"openai",upstream_model:model,upstream_account_id:"u",priority:0};
  const key={key_id:"k",alias:"Isolated run",tenant_external_id:tenant,currency:"USD",credential_copy_available:true,policy:{max_concurrency:198,requests_per_minute:11880,tokens_per_minute:1_000_000_000,enforcement_mode:"metered_unlimited",daily_budget:null,weekly_budget:null,lifetime_budget:null}};
  const calls:string[]=[];
  const request=(async(input:any,init:any)=>{const u=new URL(input);calls.push(`${init?.method??"GET"} ${u.pathname}`);const data=u.pathname.endsWith("/copy")?{key_id:"k",key:"in-memory-fixture"}:u.pathname.endsWith("/routing")?{route_ids:["r"],effective_route_ids:["r"],route_group_ids:[]}:u.pathname.endsWith("/model-prices")?[{model,currency:"USD",input_per_million:"0.01",output_per_million:"0.02",tiers:[]}]:u.pathname.endsWith("/upstreams")?[upstream]:u.pathname.endsWith("/model-routes")?[route]:[key];return new Response(JSON.stringify(data));}) as typeof fetch;
  assert.deepEqual(await reuseFixture("http://control", "token",tenant,"run","http://mock:18080",["normal"],198,request),{routes:{normal:"r"},key:"in-memory-fixture"});
  assert.equal(calls.filter(c=>c.startsWith("POST")).join(),"POST /internal/v1/keys/k/copy");
  key.policy.max_concurrency=undefined as any;
  await assert.rejects(reuseFixture("http://control","token",tenant,"run","http://mock:18080",["normal"],198,request),/differs/);
  key.policy.max_concurrency=198;
  key.policy.daily_budget="1" as any;
  await assert.rejects(reuseFixture("http://control","token",tenant,"run","http://mock:18080",["normal"],198,request),/differs/);
  key.policy.daily_budget=null;
  upstream.config.base_url="http://real-provider.invalid";
  await assert.rejects(reuseFixture("http://control","token",tenant,"run","http://mock:18080",["normal"],198,request),/differs/);
  upstream.config.base_url="http://mock:18080/scenario/normal";
  await assert.rejects(reuseFixture("http://control","token",tenant,"run","http://mock:18080",["normal","tool-session"],198,request),/incomplete/);
});
test("empty isolated fixture preserves first-time setup",async()=>{
  const request=(async()=>new Response("[]")) as typeof fetch;
  assert.equal(await reuseFixture("http://control","token","staging-peak-run","run","http://mock:18080",["normal"],198,request),null);
});

test("staging manifests require verified isolated access metadata",()=>{
  const plan=validatePlan({release_batch:"test-only",window_ms:1000,drain_timeout_ms:1000,baseline:null,arrivals:[{protocol:"chat",at_ms:0,scenario:"normal",session:"unit",stream:false,request_padding_bytes:0,response_fixture_bytes:0,chunk_delay_ms:0,client_read_delay_ms:0,expected_status:200}]});
  const args=["contract","example.invalid/test@sha256:"+"a".repeat(64),"b".repeat(40),plan] as const;
  assert.throws(()=>manifests(...args,"staging"));
  const bundle=manifests(...args,"staging",{secretName:"explicit-stage-only",gatewaySelector:{component:"gateway"},controlSelector:{component:"control"}});
  assert(bundle.items.every(item=>item.metadata.namespace==="memeloop-token-center-staging"));
  assert.equal(bundle.items.filter(item=>item.kind==="Service").length,0);
  assert(JSON.stringify(bundle).includes("explicit-stage-only"));
});


test("run-owned target binds same-run isolated services and independent mock revision", () => {
  const env = { POD_NAMESPACE: "memeloop-token-center-staging", MTC_PEAK_RUN_ID: "synthetic-run", MTC_PEAK_TARGET_PROFILE: "run-owned", MTC_HARNESS_SOURCE_SHA: "a".repeat(40), MTC_PEAK_MOCK_SOURCE_SHA: "b".repeat(40) };
  const endpoints = targetEndpoints(env);
  assert.equal(endpoints.gateway.href, "http://mtc-synthetic-run-gateway:8080/");
  assert.equal(endpoints.control.href, "http://mtc-synthetic-run-control:8080/");
  assert.equal(endpoints.mock.href, "http://mtc-synthetic-run-mock:18080/");
  assert.equal(endpoints.expectedMockSource, "b".repeat(40));
  for (const delta of [{ POD_NAMESPACE: "memeloop-token-center-test" }, { MTC_PEAK_OPERATOR_FORWARD: "1" }, { MTC_PEAK_TARGET_PROFILE: "unknown" }, { MTC_TEST_GATEWAY_URL: "http://mtc-other-gateway:8080" }, { MTC_TEST_CONTROL_URL: "http://mtc-other-control:8080" }, { MTC_TEST_MOCK_URL: "http://mtc-other-mock:18080" }, { MTC_PEAK_MOCK_SOURCE_SHA: "unknown" }]) assert.throws(() => targetEndpoints({ ...env, ...delta }));
});


test("explicit existing fixture is read-only, exact and cannot fall through on missing scope", async()=>{
  const fixture={tenant:"synthetic-tenant",principal:"synthetic-principal",alias:"synthetic-key",key_id:"k",model:"synthetic-model",route_id:"r",upstream_id:"u",policy:{max_concurrency:8,requests_per_minute:8,tokens_per_minute:100000,enforcement_mode:"metered_unlimited",daily_budget:"100",weekly_budget:null,lifetime_budget:null}};
  let absent=false, wrongRoute=false, wrongKeyTenant=false;
  const calls:string[]=[];
  const request=(async(input:any,init:any)=>{
    const path=new URL(input).pathname;calls.push(`${init?.method??"GET"} ${path}`);
    assert.equal(init?.method??"GET","GET");
    const data=path.endsWith("/upstreams")?(absent?[]:[{id:"u",name:"arbitrary-approved-name",tenant_external_id:fixture.tenant,driver:"http-json",auth_kind:"none",status:"active",has_proxy:false,config:{base_url:"http://mock:18080/scenario/normal",network_scope:"private"}}]):path.endsWith("/model-prices")?[{model:fixture.model,currency:"USD",input_per_million:"0.01",output_per_million:"0.02"}]:path.endsWith("/model-routes")?[{id:wrongRoute?"other":"r",public_model:fixture.model,tenant_external_id:fixture.tenant,enabled:true,protocol:"openai",upstream_model:fixture.model,upstream_account_id:"u",priority:0}]:path.endsWith("/routing")?{route_ids:["r"],effective_route_ids:["r"],route_group_ids:[]}:[{key_id:"k",alias:fixture.alias,tenant_external_id:wrongKeyTenant?"other-tenant":fixture.tenant,currency:"USD",credential_copy_available:false,policy:fixture.policy}];
    return new Response(JSON.stringify(data));
  }) as typeof fetch;
  const verify=()=>reuseFixture("http://control","token",fixture.tenant,"run","http://mock:18080",["normal"],8,request,fixture,"synthetic-only-key");
  assert.deepEqual(await verify(),{routes:{normal:"r"},key:"synthetic-only-key"});
  await assert.rejects(reuseFixture("http://control","token",fixture.tenant,"run","http://mock:18080",["normal"],8,request,fixture,"synthetic-only-key",100001),/differs/);
  wrongRoute=true;await assert.rejects(verify(),/identity mismatch/);wrongRoute=false;
  wrongKeyTenant=true;await assert.rejects(verify(),/differs/);wrongKeyTenant=false;
  absent=true;await assert.rejects(verify(),/absent/);
  assert(calls.every(call=>call.startsWith("GET ")));
  await assert.rejects(reuseFixture("http://control","token",fixture.tenant,"run","http://mock:18080",["tool-session"],8,request,fixture,"synthetic-only-key"),/scope/);
});

test("existing RAM bearer resolves to the exact public KeyView id; control binds its tenant",async()=>{
  const fixture={tenant:"tenant",principal:"principal",alias:"alias",key_id:"k",model:"model",route_id:"r",upstream_id:"u",policy:{max_concurrency:8,requests_per_minute:8,tokens_per_minute:100000,enforcement_mode:"metered_unlimited",daily_budget:"100",weekly_budget:null,lifetime_budget:null}};
  for(const value of [{key_id:"k",alias:"alias",currency:"USD",credential_generation:1,created_at:0,policy:fixture.policy,available_balance:"100"},{key_id:"other"},{}]){
    const request=(async(input:any,init:any)=>{assert.equal(new URL(input).pathname,"/self/v1/key");assert.equal(init.method,undefined);return new Response(JSON.stringify(value));}) as typeof fetch;
    if(value.key_id==="k")await verifyExistingBearer("http://gateway",fixture,"synthetic-only",request);
    else await assert.rejects(verifyExistingBearer("http://gateway",fixture,"synthetic-only",request),/mismatch/);
  }
});


test("run-owned missing/null descriptor or missing credential cannot enter setup",()=>{
  const env={MTC_PEAK_TARGET_PROFILE:"run-owned",MTC_PEAK_EXISTING_FIXTURE_FILE:"/synthetic.json",MTC_PEAK_EXISTING_KEY:"synthetic-only"};
  for(const input of [{...env,MTC_PEAK_EXISTING_FIXTURE_FILE:undefined},{...env,MTC_PEAK_EXISTING_KEY:undefined}])assert.throws(()=>existingFixtureInput(input,()=>{throw new Error("must not load");}));
  for(const value of ["null","[]"])assert.throws(()=>existingFixtureInput(env,()=>value));
  assert.equal(targetEndpoints({POD_NAMESPACE:"memeloop-token-center-staging",MTC_PEAK_RUN_ID:"unit",MTC_HARNESS_SOURCE_SHA:"a".repeat(40),MTC_PEAK_MOCK_SOURCE_SHA:"b".repeat(40)}).expectedMockSource,"a".repeat(40));
});


test("direct and ConfigMap-style symlink entry execute main and preserve failure diagnostics", async () => {
  const { mkdtempSync, symlinkSync, rmSync } = await import("node:fs");
  const { tmpdir } = await import("node:os");
  const { join } = await import("node:path");
  const { fileURLToPath } = await import("node:url");
  const { spawnSync } = await import("node:child_process");
  const directory=mkdtempSync(join(tmpdir(),"staging-main-contract-"));
  const actual=fileURLToPath(new URL("./run.ts",import.meta.url));
  const link=join(directory,"run.ts");
  symlinkSync(actual,link);
  try {
    for(const entry of [actual,link]) {
      const result=spawnSync(process.execPath,[entry],{encoding:"utf8",timeout:10000,env:{...process.env,MTC_PEAK_PLAN_FILE:join(directory,"absent-plan.json")}});
      assert.equal(result.error,undefined);
      assert.equal(result.status,3,result.stderr);
      assert.equal(result.stdout,"");
      const diagnostic=JSON.parse(result.stderr.trim());
      assert.equal(diagnostic.event,"staging_peak_failed");
      assert.equal(diagnostic.phase,"plan_read");
    }
  } finally { rmSync(directory,{recursive:true,force:true}); }
});
