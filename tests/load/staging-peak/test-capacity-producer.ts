import { test } from "node:test";
import assert from "node:assert/strict";
import { request } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { MockCapacityProducer, type MockCapacityEvent } from "./capacity-producer.ts";
import { createStagingMock } from "./mock.ts";
const scope={run_id:"synthetic",plan_sha256:"a".repeat(64),producer_instance:"synthetic-pod",allowed_nonces:["one","two"],method:"POST" as const,path:"/scenario/normal/v1/chat/completions" as const};
const binding=(nonce:string)=>({run_id:scope.run_id,plan_sha256:scope.plan_sha256,arrival_nonce:nonce});
const headers=(nonce:string)=>({"x-mtc-capacity-run":scope.run_id,"x-mtc-capacity-plan":scope.plan_sha256,"x-mtc-capacity-nonce":nonce,"x-mtc-request-id":`synthetic-${nonce}`});
const body=(nonce:string)=>JSON.stringify({model:"synthetic",benchmark:{bytes:2,capacity:binding(nonce)}});

test("real concurrent HTTP preserves arrival time when JSON parsing completes in reverse",async()=>{
  const rows:MockCapacityEvent[]=[];
  const producer=new MockCapacityProducer(scope,async batch=>{rows.push(...batch.trim().split("\n").map(line=>JSON.parse(line)));});
  const {server}=createStagingMock(producer);
  await new Promise<void>(resolve=>server.listen(0,"127.0.0.1",resolve));
  try {
    const address=server.address();assert(address&&typeof address!=="string");
    const send=(nonce:string,slow:boolean)=>new Promise<void>((resolve,reject)=>{
      const req=request({host:"127.0.0.1",port:address.port,path:"/scenario/normal/v1/chat/completions",method:"POST",headers:headers(nonce)},res=>{res.resume();res.once("end",resolve);});req.once("error",reject);
      const payload=body(nonce);if(slow){req.write(payload.slice(0,10));setTimeout(()=>req.end(payload.slice(10)),80);}else req.end(payload);
    });
    const first=send("one",true);await delay(30);await send("two",false);await first;
    assert.equal((await producer.seal(1000)).complete,true);
    const starts=rows.filter(row=>row.phase==="accepted");assert.deepEqual(starts.map(row=>row.arrival_nonce),["two","one"]);
    assert(BigInt(starts[1]!.monotonic_ns)<BigInt(starts[0]!.monotonic_ns));
    for(const nonce of scope.allowed_nonces){const events=rows.filter(row=>row.arrival_nonce===nonce);assert.equal(events.length,2);assert.equal(events[1]!.outcome,"completed");}
  } finally {server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));}
});

test("scoped lifecycle emits one cancellation and records retries without retaining unknown nonces",async()=>{
  const rows:MockCapacityEvent[]=[];const producer=new MockCapacityProducer(scope,async batch=>{rows.push(...batch.trim().split("\n").map(line=>JSON.parse(line)));});
  const ignored=producer.capture("POST",scope.path);assert.equal(ignored.bind(binding("unknown"),headers("unknown")),false);ignored.end("completed");
  const cancelled=producer.capture("POST",scope.path);assert.equal(cancelled.bind(binding("one"),headers("one")),true);cancelled.end("cancelled");cancelled.end("completed");
  const retried=producer.capture("POST",scope.path);retried.bind(binding("one"),headers("one"));retried.end("aborted");
  await producer.flush(1000);assert.equal(rows.length,4);assert.equal(rows[1]!.outcome,"cancelled");assert.equal(rows[2]!.attempt,2);
});

test("bounded asynchronous sink exposes drop failure and unfinished tail",async()=>{
  let release!:()=>void;const blocked=new Promise<void>(resolve=>{release=resolve;});
  const producer=new MockCapacityProducer(scope,async()=>blocked,1,1);
  const trace=producer.capture("POST",scope.path);trace.bind(binding("one"),headers("one"));trace.end("completed");
  const pending=await producer.flush(1);assert.equal(pending.complete,false);assert.equal(pending.dropped_events,1);assert.equal(pending.incomplete,true);release();await producer.flush(1000);
  const failing=new MockCapacityProducer(scope,async()=>{throw new Error("synthetic sink failure");});failing.capture("POST",scope.path).bind(binding("one"),headers("one"));
  const failed=await failing.flush(1000);assert.equal(failed.sink_failures,1);assert.equal(failed.complete,false);
});

test("real HTTP client cancellation never becomes a successful end",async()=>{
  const rows:MockCapacityEvent[]=[];const producer=new MockCapacityProducer(scope,async batch=>{rows.push(...batch.trim().split("\n").map(line=>JSON.parse(line)));});
  const {server}=createStagingMock(producer);await new Promise<void>(resolve=>server.listen(0,"127.0.0.1",resolve));
  try {
    const address=server.address();assert(address&&typeof address!=="string");
    await new Promise<void>((resolve,reject)=>{
      const req=request({host:"127.0.0.1",port:address.port,path:"/scenario/normal/v1/chat/completions",method:"POST",headers:headers("one")},res=>{res.once("data",()=>{res.destroy();resolve();});});req.once("error",reject);
      req.end(JSON.stringify({model:"synthetic",stream:true,benchmark:{bytes:65536,chunk_bytes:4096,delay_ms:20,capacity:binding("one")}}));
    });
    await delay(60);await producer.flush(1000);
    const ends=rows.filter(row=>row.phase==="body_closed");assert.equal(ends.length,1);assert.notEqual(ends[0]!.outcome,"completed");
  } finally {server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));}
});

test("unapproved scope or inconsistent transport binding emits no evidence",async()=>{
  const rows:string[]=[];const producer=new MockCapacityProducer(scope,async batch=>{rows.push(batch);});
  for(const value of [null,{},binding("unknown"),{...binding("one"),run_id:"other"}]){const trace=producer.capture("POST",scope.path);assert.equal(trace.bind(value,headers("one")),false);trace.end("completed");}
  const mismatch=producer.capture("POST",scope.path);assert.equal(mismatch.bind(binding("one"),headers("two")),false);mismatch.end("completed");
  assert.equal((await producer.flush(1000)).complete,false);assert.deepEqual(rows,[]);
});

test("exact endpoint scope and sealed final distinguish empty drained and active requests",async()=>{
  const rows:string[]=[];const producer=new MockCapacityProducer(scope,async batch=>{await delay(20);rows.push(batch);});
  assert.equal(producer.snapshot().drained,true);assert.equal(producer.snapshot().complete,false);
  for(const [method,path] of [["GET",scope.path],["POST","/scenario/tool-session/v1/chat/completions"],["POST","/scenario/normal/v1/responses"]]){const trace=producer.capture(method!,path!);assert.equal(trace.bind(binding("one"),headers("one")),false);trace.end("completed");}
  const active=producer.capture("POST",scope.path);active.bind(binding("one"),headers("one"));
  await producer.flush(1000);assert.equal(producer.snapshot().active,1);assert.equal(producer.snapshot().complete,false);
  const final=producer.seal(1000);setTimeout(()=>active.end("completed"),20);
  const receipt=await final;assert.equal(receipt.complete,true);assert.equal(receipt.started,1);assert.equal(receipt.ended,1);assert.equal(receipt.flushed_sequence,2);
  assert.equal(producer.capture("POST",scope.path).bind(binding("two"),headers("two")),false);assert.equal(rows.length,2);
});
