import { setTimeout as delay } from "node:timers/promises";

export type MockCapacityScope = { run_id:string; plan_sha256:string; producer_instance:string; allowed_nonces:readonly string[]; method:"POST"; path:"/scenario/normal/v1/chat/completions"|"/scenario/normal/v1/responses" };
export type CapacityStamp = { utc_ms:number; monotonic_ns:string };
export type MockCapacityEvent = { schema_version:1; run_id:string; plan_sha256:string; arrival_nonce:string; producer_instance:string; sequence:number; phase:"accepted"|"body_closed"; utc_ms:number; monotonic_ns:string; attempt:number; gateway_request_id:string; outcome?:"completed"|"cancelled"|"aborted" };
export type CapacitySink = (batch:string)=>Promise<void>;
export const capacityStamp = ():CapacityStamp => ({utc_ms:Date.now(),monotonic_ns:process.hrtime.bigint().toString()});

/** A fixed run allow-list bounds retained nonce state; no request content is retained. */
export class MockCapacityProducer {
  private readonly allowed:Set<string>; private readonly attempts=new Map<string,number>();
  private readonly queue:{event:MockCapacityEvent;line:string}[]=[];
  private scheduled=false; private busy=false; private inFlight=0; private lastSequence=0; private flushedSequence=0;
  private open=0; private sealed=false; private active=0; private started=0; private ended=0;
  private dropped=0; private failures=0; private incomplete=false;
  readonly scope:MockCapacityScope; private readonly sink:CapacitySink; private readonly maxQueuedEvents:number; private readonly batchEvents:number;
  constructor(scope:MockCapacityScope,sink:CapacitySink,maxQueuedEvents=1024,batchEvents=128){
    this.scope=Object.freeze({...scope,allowed_nonces:Object.freeze([...scope.allowed_nonces])});this.sink=sink;this.maxQueuedEvents=maxQueuedEvents;this.batchEvents=batchEvents;
    this.allowed=new Set(scope.allowed_nonces);
    if(scope.method!=="POST"||!["/scenario/normal/v1/chat/completions","/scenario/normal/v1/responses"].includes(scope.path)||!scope.run_id||!/^[a-f0-9]{64}$/.test(scope.plan_sha256)||!scope.producer_instance||!this.allowed.size||this.allowed.size!==scope.allowed_nonces.length||[...this.allowed].some(n=>typeof n!=="string"||!n)||!Number.isSafeInteger(maxQueuedEvents)||maxQueuedEvents<1||!Number.isSafeInteger(batchEvents)||batchEvents<1)throw new Error("explicit bounded capacity scope required");
  }
  capture(method:string,path:string,accepted:CapacityStamp=capacityStamp()) {
    const permitted=!this.sealed&&method===this.scope.method&&path===this.scope.path;
    if(permitted)this.open++;
    let nonce:string|undefined, gatewayRequestId="", attempt=0, ended:{stamp:CapacityStamp;outcome:"completed"|"cancelled"|"aborted"}|undefined;
    const emit=(phase:"accepted"|"body_closed",stamp:CapacityStamp,outcome?:"completed"|"cancelled"|"aborted")=>this.enqueue({schema_version:1,run_id:this.scope.run_id,plan_sha256:this.scope.plan_sha256,arrival_nonce:nonce!,producer_instance:this.scope.producer_instance,phase,...stamp,attempt,gateway_request_id:gatewayRequestId,...(outcome?{outcome}:{})});
    return {
      // Binding occurs after parsing, but preserves the actual request-arrival stamp.
      bind:(value:unknown,headers:Record<string,string|string[]|undefined>):boolean=>{
        if(!permitted||nonce!==undefined||(this.sealed&&ended!==undefined))return false;
        const candidate=value as {run_id?:unknown;plan_sha256?:unknown;arrival_nonce?:unknown}|null;
        if(!candidate||candidate.run_id!==this.scope.run_id||candidate.plan_sha256!==this.scope.plan_sha256||typeof candidate.arrival_nonce!=="string"||!this.allowed.has(candidate.arrival_nonce))return false;
        if(headers["x-mtc-capacity-run"]!==candidate.run_id||headers["x-mtc-capacity-plan"]!==candidate.plan_sha256||headers["x-mtc-capacity-nonce"]!==candidate.arrival_nonce||typeof headers["x-mtc-request-id"]!=="string"||!headers["x-mtc-request-id"])return false;
        gatewayRequestId=headers["x-mtc-request-id"];nonce=candidate.arrival_nonce;attempt=(this.attempts.get(nonce)??0)+1;this.attempts.set(nonce,attempt);
        this.started++;this.active++;emit("accepted",accepted);if(ended){this.active--;this.ended++;emit("body_closed",ended.stamp,ended.outcome);}return true;
      },
      end:(outcome:"completed"|"cancelled"|"aborted",stamp:CapacityStamp=capacityStamp()):void=>{
        if(ended)return;if(permitted)this.open--;ended={outcome,stamp};if(nonce!==undefined){this.active--;this.ended++;emit("body_closed",stamp,outcome);}
      },
    };
  }
  private enqueue(event:Omit<MockCapacityEvent,"sequence">):void {
    const row={...event,sequence:++this.lastSequence};
    if(this.queue.length+this.inFlight>=this.maxQueuedEvents){this.dropped++;return;}
    this.queue.push({event:row,line:JSON.stringify(row)+"\n"});this.schedule();
  }
  private schedule():void {if(this.scheduled||this.busy||!this.queue.length)return;this.scheduled=true;setImmediate(()=>{this.scheduled=false;void this.pump();});}
  private async pump():Promise<void> {
    if(this.busy||!this.queue.length)return;
    this.busy=true;const batch=this.queue.splice(0,this.batchEvents);this.inFlight=batch.length;
    try {await this.sink(batch.map(row=>row.line).join(""));this.flushedSequence=batch.at(-1)!.event.sequence;}
    catch {this.failures++;this.dropped+=batch.length;}
    finally {this.inFlight=0;this.busy=false;this.schedule();}
  }
  snapshot(){return {run_id:this.scope.run_id,plan_sha256:this.scope.plan_sha256,producer_instance:this.scope.producer_instance,sequence_semantics:"output_order_not_event_time",sealed:this.sealed,open_requests:this.open,active:this.active,started:this.started,ended:this.ended,last_sequence:this.lastSequence,flushed_sequence:this.flushedSequence,pending_events:this.queue.length+this.inFlight,dropped_events:this.dropped,sink_failures:this.failures,incomplete:this.incomplete,drained:!this.queue.length&&!this.busy,complete:this.sealed&&this.started>0&&this.open===0&&this.active===0&&!this.incomplete&&this.dropped===0&&this.failures===0&&!this.queue.length&&!this.busy};}
  async seal(timeoutMs:number){
    if(!Number.isFinite(timeoutMs)||timeoutMs<0)throw new Error("seal deadline required");
    this.sealed=true;const deadline=performance.now()+timeoutMs;
    while(this.open>0&&performance.now()<deadline)await delay(Math.min(5,Math.max(0,deadline-performance.now())));
    if(this.open>0)this.incomplete=true;
    return this.flush(Math.max(0,deadline-performance.now()));
  }
  async flush(timeoutMs:number){
    if(!Number.isFinite(timeoutMs)||timeoutMs<0)throw new Error("flush deadline required");
    const deadline=performance.now()+timeoutMs;
    while((this.queue.length||this.busy)&&performance.now()<deadline)await delay(Math.min(5,Math.max(0,deadline-performance.now())));
    if(this.queue.length||this.busy)this.incomplete=true;
    return this.snapshot();
  }
}

/** Pumped asynchronously; the HTTP callback never writes to stdout. */
export const capacityStdoutSink:CapacitySink=batch=>new Promise<void>((resolve,reject)=>{
  process.stdout.write(batch,error=>error?reject(error):resolve());
});
