import { test } from "node:test";
import assert from "node:assert/strict";
import { capacityShards, verifyCapacityShards, CapacityProgress, capacityOverlap, type CapacityCollector, type CapacityCorrelation, type CapacityClockEvidence, type CapacityExpectation } from "./capacity-evidence.ts";

const t0="2026-01-01T00:00:00.000Z", start=Date.parse(t0), run="synthetic-capacity";
const clone=<T>(value:T):T=>JSON.parse(JSON.stringify(value));
const plan=(count:number)=>({candidate:{source_sha:"a".repeat(40)},fixture:{tenant:"synthetic-only",key:"synthetic-only"},arrivals:Array.from({length:count},(_,index)=>({at_ms:0,session:`synthetic-${index}`,request_padding_bytes:16384,response_fixture_bytes:65536}))});
const reviewed=(count:number,hash:string):CapacityExpectation=>({run_id:run,common_t0_utc:t0,global_plan_sha256:hash,total_requests:count,shard_count:4,per_shard_counts:Array.from({length:4},()=>count/4),required_overlap_ms:60000,max_clock_error_ms:25});
function evidence(count=4){
  const global=plan(count),shards=capacityShards(global,run,t0,4);
  const correlations:CapacityCorrelation[]=shards.flatMap(s=>s.arrivals).sort((a,b)=>a.global_index-b.global_index).map((a,index)=>({arrival_id:a.arrival_id,request_id:`synthetic-server-request-${index}`}));
  const collectors:CapacityCollector[]=["gateway","mock"].map(source=>({source:source as "gateway"|"mock",run_id:run,dropped_events:0,events:[...correlations.map((row,index)=>({...row,run_id:run,producer_id:source,sequence:index,phase:"accepted" as const,utc_ms:start+(source==="gateway"?1000:2000)+index})),...correlations.map((row,index)=>({...row,run_id:run,producer_id:source,sequence:count+index,phase:"body_closed" as const,utc_ms:start+(source==="gateway"?90000:89000)+index}))]}));
  const commitment=reviewed(count,shards[0]!.global_plan_sha256);
  const clocks:CapacityClockEvidence[]=["gateway","mock"].map(source=>({run_id:run,source:source as "gateway"|"mock",producer_id:source,evidence_sha256:"f".repeat(64),max_error_ms:10,valid_from_ms:start,valid_until_ms:start+200000}));
  const evaluate=()=>capacityOverlap(global,commitment,shards,correlations,collectors,clocks);
  return {global,shards,correlations,collectors,commitment,clocks,evaluate};
}

test("one thousand arrivals freeze into four disjoint 250-arrival shards",()=>{
  const global=plan(1000),shards=capacityShards(global,run,t0,4);
  assert.deepEqual(shards.map(s=>s.arrivals.length),[250,250,250,250]);
  assert.equal(new Set(shards.flatMap(s=>s.arrivals.map(a=>a.arrival_id))).size,1000);
  assert.deepEqual(shards.flatMap(s=>s.arrivals.map(a=>a.global_index)).sort((a,b)=>a-b),Array.from({length:1000},(_,i)=>i));
  assert.deepEqual(verifyCapacityShards(global,reviewed(1000,shards[0]!.global_plan_sha256),[...shards].reverse()),shards);
  const before=clone(shards);global.arrivals[0]!.session="changed-after-freeze";assert.deepEqual(shards,before);
});

test("missing duplicate or changed shard and plan cannot be reconciled as one run",()=>{
  const global=plan(1000),shards=capacityShards(global,run,t0,4);
  assert.throws(()=>verifyCapacityShards(global,reviewed(1000,shards[0]!.global_plan_sha256),shards.slice(1)),/missing/);
  assert.throws(()=>verifyCapacityShards(global,reviewed(1000,shards[0]!.global_plan_sha256),[shards[0]!,shards[0]!,shards[2]!,shards[3]!]),/duplicate/);
  const changed=clone(shards);changed[1]!.arrivals[0]!.global_index=0;assert.throws(()=>verifyCapacityShards(global,reviewed(1000,shards[0]!.global_plan_sha256),changed),/changed/);
  assert.throws(()=>verifyCapacityShards({...global,fixture:{tenant:"different",key:"synthetic-only"}},reviewed(1000,shards[0]!.global_plan_sha256),shards),/changed/);
  assert.throws(()=>verifyCapacityShards(global,{...reviewed(1000,shards[0]!.global_plan_sha256),common_t0_utc:"2026-01-01T00:00:01.000Z"},shards),/changed/);
});

test("offline same-ID gateway and mock interval intersection deducts independent clock bounds",()=>{
  const e=evidence();const result=e.evaluate();
  assert.equal(result.unique_requests,4);assert.equal(result.qualification,"OFFLINE_OVERLAP");assert.equal("meets_target" in result,false);
  assert.equal(result.conservative_overlap_ms,86977);
  assert.equal(result.overlap_from_utc_ms,start+2013);assert.equal(result.overlap_until_utc_ms,start+88990);
});

test("equal peaks in disjoint gateway and mock windows do not satisfy a common platform",()=>{
  const e=evidence();
  for(const c of e.collectors)for(const event of c.events)event.utc_ms=start+(c.source==="gateway"?(event.phase==="accepted"?1000:71000):(event.phase==="accepted"?81000:151000));
  const result=e.evaluate();assert.equal(result.qualification,"OFFLINE_OVERLAP");assert.equal(result.conservative_overlap_ms,0);
});

test("missing close duplicate server ID and unknown event fail instead of lowering the target",()=>{
  {const e=evidence();e.collectors[0]!.events.pop();assert.throws(e.evaluate,/missing/);}
  {const e=evidence();e.correlations[1]!.request_id=e.correlations[0]!.request_id;assert.throws(e.evaluate,/duplicate/);}
  {const e=evidence();e.collectors[0]!.events.push(clone(e.collectors[0]!.events[0]!));assert.throws(e.evaluate,/duplicate/);}
  {const e=evidence();e.collectors[0]!.events[0]!.arrival_id="unknown";assert.throws(e.evaluate,/identity/);}
  {const e=evidence();e.collectors.pop();assert.throws(e.evaluate,/both/);}
});

test("clock violations event disorder and dropped evidence cannot qualify",()=>{
  {const e=evidence();e.clocks[0]!.max_error_ms=26;assert.throws(e.evaluate,/clock/);}
  {const e=evidence();e.clocks[0]!.valid_until_ms=start+1000;assert.throws(e.evaluate,/clock/);}
  {const e=evidence();e.collectors[0]!.events[1]!.sequence=0;assert.throws(e.evaluate,/duplicate/);}
  {const e=evidence();e.collectors[0]!.events[4]!.utc_ms=start+999;assert.throws(e.evaluate,/invalid or uncertain/);}
  {const e=evidence();e.collectors[1]!.dropped_events=1;assert.throws(e.evaluate,/dropped/);}
  {const e=evidence();e.collectors[0]!.events[4]!.producer_id="other";e.clocks.push({...e.clocks[0]!,producer_id:"other"});assert.throws(e.evaluate,/producer/);}
});

test("incremental client progress rejects duplicate transitions and retains exact counters",()=>{
  const counter=new CapacityProgress([{arrival_id:"one",at_ms:0},{arrival_id:"two",at_ms:10}]);
  assert.deepEqual(counter.snapshot(0),{offered:1,started:0,completed:0,client_active:0,received_bytes:0,status_counts:{}});
  assert.equal(counter.start("one"),1);counter.receive("one",42);assert.throws(()=>counter.start("one"),/repeated/);
  assert.equal(counter.start("two"),2);counter.finish("one",200);counter.finish("two",0);
  const result=counter.snapshot(10);assert.deepEqual(result,{offered:2,started:2,completed:2,client_active:0,received_bytes:42,status_counts:{"200":1,"0":1}});
  result.status_counts["200"]=99;assert.equal(counter.snapshot(11).status_counts["200"],1);
  assert.throws(()=>counter.finish("one",200),/repeated/);assert.throws(()=>counter.receive("one",1),/progress/);assert.throws(()=>counter.snapshot(9),/nonmonotonic/);
});

test("one thousand samples advance the arrival schedule once rather than scanning it each second",()=>{
  let reads=0;
  const schedule=new Proxy(Array.from({length:1000},(_,index)=>({arrival_id:String(index),at_ms:index})),{get(target,key,receiver){if(typeof key==="string"&&/^\d+$/.test(key))reads++;return Reflect.get(target,key,receiver);}});
  const counter=new CapacityProgress(schedule);reads=0;
  for(let i=0;i<1000;i++){counter.snapshot(i);counter.start(String(i));counter.receive(String(i),3);}
  for(let i=0;i<1000;i++)counter.finish(String(i),200);
  assert.deepEqual(counter.snapshot(1000),{offered:1000,started:1000,completed:1000,client_active:0,received_bytes:3000,status_counts:{"200":1000}});
  assert(reads<3000,`arrival element reads=${reads}`);
});


test("regenerating every observed input cannot turn four requests into a reviewed one-thousand target",()=>{
  const e=evidence(4);
  const independentlyReviewed=reviewed(1000,e.shards[0]!.global_plan_sha256);
  assert.throws(()=>capacityOverlap(e.global,independentlyReviewed,e.shards,e.correlations,e.collectors,e.clocks),/reviewed target/);
  const mismatchedAllocation={...e.commitment,per_shard_counts:[2,1,1,0]};
  assert.throws(()=>capacityOverlap(e.global,mismatchedAllocation,e.shards,e.correlations,e.collectors,e.clocks),/allocation/);
});

test("self-reported zero-error clocks and forged producers cannot issue a capacity verdict",()=>{
  const e=evidence();
  e.collectors[0]!.events[0]!.producer_id="forged-producer";
  Object.assign(e.collectors[0]!,{clocks:{"forged-producer":{max_error_ms:0,valid_from_ms:start,valid_until_ms:start+200000}}});
  assert.throws(e.evaluate,/clock/);
  const wrongSource=evidence();wrongSource.clocks[0]!.source="mock";assert.throws(wrongSource.evaluate,/clock/);
  const uncertainty=evidence();uncertainty.clocks[0]!.valid_from_ms=start+995;assert.throws(uncertainty.evaluate,/clock/);
  const valid=evidence().evaluate();assert.equal(valid.qualification,"OFFLINE_OVERLAP");assert.equal("meets_target" in valid,false);
});
