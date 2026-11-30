import { artifactHash } from "./identity.ts";

export type CapacityPlan = { arrivals: readonly unknown[]; [field: string]: unknown };
export type CapacityShard = { format_version: 1; run_id: string; global_plan_sha256: string; common_t0_utc: string; shard_index: number; shard_count: number; total: number; arrivals: { global_index: number; arrival_id: string; arrival: unknown }[] };
function requireValue(condition: unknown, message: string): asserts condition { if (!condition) throw new Error(message); }
const instant = (value: string): number => { const time=Date.parse(value);requireValue(Number.isSafeInteger(time)&&/Z$/.test(value),"explicit UTC instant required");return time; };
const arrivalId = (run: string, hash: string, index: number): string => `${run}:${hash}:${index}`;

export function capacityShards(plan: CapacityPlan, run: string, commonT0: string, count = 4): CapacityShard[] {
  requireValue(typeof run==="string"&&run.length>0&&Number.isSafeInteger(count)&&count>0,"run and shard count required");instant(commonT0);
  requireValue(Array.isArray(plan.arrivals)&&plan.arrivals.length>0,"nonempty global arrivals required");
  const frozen=JSON.parse(JSON.stringify(plan)) as CapacityPlan;
  const hash=artifactHash({run_id:run,common_t0_utc:commonT0,plan:frozen});
  return Array.from({length:count},(_,shard_index)=>({format_version:1 as const,run_id:run,global_plan_sha256:hash,common_t0_utc:commonT0,shard_index,shard_count:count,total:frozen.arrivals.length,arrivals:frozen.arrivals.flatMap((arrival,global_index)=>global_index%count===shard_index?[{global_index,arrival_id:arrivalId(run,hash,global_index),arrival}]:[])}));
}

/** Loaded from a separately reviewed commitment, never derived from observed shards. */
export type CapacityExpectation = { run_id:string; common_t0_utc:string; global_plan_sha256:string; total_requests:number; shard_count:number; per_shard_counts:readonly number[]; required_overlap_ms:number; max_clock_error_ms:number };
export function verifyCapacityShards(plan: CapacityPlan, commitment: CapacityExpectation, actual: readonly CapacityShard[]): CapacityShard[] {
  const {run_id:run,common_t0_utc:t0,shard_count:count}=commitment;
  requireValue(Number.isSafeInteger(commitment.total_requests)&&commitment.total_requests>0&&Array.isArray(plan.arrivals)&&plan.arrivals.length===commitment.total_requests,"plan shorter than or different from reviewed target");
  requireValue(Array.isArray(commitment.per_shard_counts)&&commitment.per_shard_counts.length===count&&commitment.per_shard_counts.every(n=>Number.isSafeInteger(n)&&n>=0)&&commitment.per_shard_counts.reduce((a,b)=>a+b,0)===commitment.total_requests,"reviewed shard allocation required");
  const expected=capacityShards(plan,run,t0,count);
  requireValue(expected[0]!.global_plan_sha256===commitment.global_plan_sha256,"global plan commitment changed");
  requireValue(expected.every((shard,index)=>shard.arrivals.length===commitment.per_shard_counts[index]),"plan differs from reviewed per-shard allocation");
  requireValue(actual.length===count,"missing shard");
  const seen=new Set<number>();
  for(const shard of actual){
    requireValue(Number.isSafeInteger(shard.shard_index)&&shard.shard_index>=0&&shard.shard_index<count&&!seen.has(shard.shard_index),"duplicate or unknown shard");seen.add(shard.shard_index);
    requireValue(artifactHash(shard)===artifactHash(expected[shard.shard_index]),"shard identity, order or global plan changed");
  }
  return [...actual].sort((a,b)=>a.shard_index-b.shard_index);
}

/** Client counters only. They never assert that a gateway accepted a request. */
export class CapacityProgress {
  private offered=0; private started=0; private completed=0; private bytes=0; private previous=-1;
  private readonly active=new Set<string>(); private readonly ended=new Set<string>();
  private readonly expected: Set<string>; private readonly statuses: Record<string,number>={};
  private readonly arrivals: readonly { arrival_id: string; at_ms: number }[];
  constructor(arrivals: readonly { arrival_id: string; at_ms: number }[]){
    this.arrivals=arrivals;
    this.expected=new Set(arrivals.map(a=>a.arrival_id));
    requireValue(this.expected.size===arrivals.length,"duplicate arrival identity");
    let last=-1;for(const arrival of arrivals){requireValue(Number.isSafeInteger(arrival.at_ms)&&arrival.at_ms>=0&&arrival.at_ms>=last,"ordered arrivals required");last=arrival.at_ms;}
  }
  start(id: string): number {requireValue(this.expected.has(id)&&!this.active.has(id)&&!this.ended.has(id),"unknown or repeated start");this.active.add(id);this.started++;return this.active.size;}
  receive(id: string, bytes: number): void {requireValue(this.active.has(id)&&Number.isSafeInteger(bytes)&&bytes>=0&&Number.isSafeInteger(this.bytes+bytes),"invalid byte progress");this.bytes+=bytes;}
  finish(id: string, status: number): void {requireValue(this.active.has(id)&&Number.isSafeInteger(status)&&(status===0||status>=100&&status<=599),"unknown or repeated finish");this.active.delete(id);this.ended.add(id);this.completed++;const key=String(status);this.statuses[key]=(this.statuses[key]??0)+1;}
  snapshot(elapsed: number): { offered: number; started: number; completed: number; client_active: number; received_bytes: number; status_counts: Record<string,number> } {
    requireValue(Number.isFinite(elapsed)&&elapsed>=this.previous,"nonmonotonic sample time");this.previous=elapsed;
    while(this.offered<this.arrivals.length&&this.arrivals[this.offered]!.at_ms<=elapsed)this.offered++;
    return {offered:this.offered,started:this.started,completed:this.completed,client_active:this.active.size,received_bytes:this.bytes,status_counts:{...this.statuses}};
  }
}

export type CapacityCorrelation = { arrival_id: string; request_id: string };
export type CapacityEvent = { run_id: string; producer_id: string; sequence: number; arrival_id: string; request_id: string; phase: "accepted"|"body_closed"; utc_ms: number };
export type CapacityCollector = { source: "gateway"|"mock"; run_id: string; dropped_events: number; events: CapacityEvent[] };
/** Independent input. This first slice does not authenticate its provenance. */
export type CapacityClockEvidence = { run_id:string; source:"gateway"|"mock"; producer_id:string; evidence_sha256:string; max_error_ms:number; valid_from_ms:number; valid_until_ms:number };

/** Inputs must come from the real accepted/body-close boundaries, not client fetch counters. */
export function capacityOverlap(plan: CapacityPlan, commitment: CapacityExpectation, shards: readonly CapacityShard[], correlations: readonly CapacityCorrelation[], collectors: readonly CapacityCollector[], clockEvidence: readonly CapacityClockEvidence[]) {
  const {run_id:run,common_t0_utc:t0,required_overlap_ms:requiredMs,max_clock_error_ms:maxClockErrorMs}=commitment;
  const verified=verifyCapacityShards(plan,commitment,shards);
  const clocks=new Map<string,CapacityClockEvidence>();
  for(const proof of clockEvidence){
    requireValue(proof.run_id===run&&["gateway","mock"].includes(proof.source)&&typeof proof.producer_id==="string"&&proof.producer_id.length>0&&/^[a-f0-9]{64}$/.test(proof.evidence_sha256),"independent clock identity required");
    const key=`${proof.source}:${proof.producer_id}`;
    requireValue(!clocks.has(key),"duplicate independent clock proof");clocks.set(key,proof);
  }
  const ids=new Set(verified.flatMap(s=>s.arrivals.map(a=>a.arrival_id)));
  requireValue(correlations.length===ids.size,"missing request correlation");
  const requests=new Map<string,string>(), seenRequests=new Set<string>();
  for(const row of correlations){requireValue(ids.has(row.arrival_id)&&!requests.has(row.arrival_id)&&typeof row.request_id==="string"&&row.request_id.length>0&&!seenRequests.has(row.request_id),"unknown or duplicate request identity");requests.set(row.arrival_id,row.request_id);seenRequests.add(row.request_id);}
  requireValue(Number.isFinite(requiredMs)&&requiredMs>0&&Number.isFinite(maxClockErrorMs)&&maxClockErrorMs>=0,"explicit overlap and clock budgets required");
  requireValue(collectors.length===2&&new Set(collectors.map(c=>c.source)).size===2,"both gateway and mock evidence required");
  let first=-Infinity,last=Infinity;
  for(const collector of collectors){
    requireValue(["gateway","mock"].includes(collector.source)&&collector.run_id===run&&collector.dropped_events===0,"collector identity or dropped events");
    const pairs=new Map<string,{accepted?:number;closed?:number;producer?:string}>(), sequences=new Map<string,{sequence:number;utc:number}>();
    for(const event of collector.events){
      requireValue(event.run_id===run&&ids.has(event.arrival_id)&&requests.get(event.arrival_id)===event.request_id,"event request identity changed");
      const clock=clocks.get(`${collector.source}:${event.producer_id}`);
      requireValue(clock&&Number.isFinite(clock.max_error_ms)&&clock.max_error_ms>=0&&clock.max_error_ms<=maxClockErrorMs&&Number.isSafeInteger(clock.valid_from_ms)&&Number.isSafeInteger(clock.valid_until_ms)&&Number.isSafeInteger(event.utc_ms)&&event.utc_ms-clock.max_error_ms>=clock.valid_from_ms&&event.utc_ms+clock.max_error_ms<=clock.valid_until_ms,"missing or out-of-bound clock proof");
      requireValue(Number.isSafeInteger(event.sequence)&&event.sequence>=0,"event sequence required");
      const previous=sequences.get(event.producer_id);
      requireValue(!previous||event.sequence>previous.sequence&&event.utc_ms>=previous.utc,"duplicate or nonmonotonic producer event");sequences.set(event.producer_id,{sequence:event.sequence,utc:event.utc_ms});
      const pair=pairs.get(event.arrival_id)??{};
      requireValue(pair.producer===undefined||pair.producer===event.producer_id,"request changed producer");pair.producer=event.producer_id;
      if(event.phase==="accepted") {requireValue(pair.accepted===undefined,"duplicate accepted event");requireValue(event.utc_ms+clock.max_error_ms>=instant(t0),"event precedes common T0");pair.accepted=event.utc_ms+clock.max_error_ms;}
      else {requireValue(event.phase==="body_closed"&&pair.closed===undefined,"duplicate or unknown close event");pair.closed=event.utc_ms-clock.max_error_ms;}
      pairs.set(event.arrival_id,pair);
    }
    requireValue(pairs.size===ids.size,"missing accepted/body-close identity");
    for(const id of ids){const pair=pairs.get(id);requireValue(pair?.accepted!==undefined&&pair.closed!==undefined,"missing accepted/body-close event");requireValue(pair!.closed!>=pair!.accepted!,"invalid or uncertain request interval");first=Math.max(first,pair!.accepted!);last=Math.min(last,pair!.closed!);}
  }
  const overlapMs=Math.max(0,last-first);
  return {qualification:"OFFLINE_OVERLAP" as const,run_id:run,global_plan_sha256:verified[0]!.global_plan_sha256,reviewed_target_requests:commitment.total_requests,unique_requests:ids.size,overlap_from_utc_ms:first,overlap_until_utc_ms:last,conservative_overlap_ms:overlapMs,required_overlap_ms:requiredMs,pending_authority:"real producer identity and independent clock provenance verifier"};
}
