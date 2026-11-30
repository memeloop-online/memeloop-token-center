export type ExistingFixture = { tenant: string; principal: string; alias: string; key_id: string; model: string; route_id: string; upstream_id: string; policy: {max_concurrency:number;requests_per_minute:number;tokens_per_minute:number;enforcement_mode:string;daily_budget:string|null;weekly_budget:string|null;lifetime_budget:string|null} };
/** Reuse only a completely matching isolated fixture; partial/conflicting setup stays visible. */
export async function reuseFixture(control: URL | string, token: string, tenant: string, runId: string, upstreamBase: URL | string, scenarios: string[], concurrency: number, request: typeof fetch = fetch, existingFixture?: ExistingFixture, existingCredential?: string, requiredTokens = 0) {
  if (existingFixture) {
    const fields=["tenant","principal","alias","key_id","model","route_id","upstream_id"] as const;
    const policyFields=["max_concurrency","requests_per_minute","tokens_per_minute","enforcement_mode","daily_budget","weekly_budget","lifetime_budget"] as const;
    if(scenarios.length!==1||scenarios[0]!=="normal"||existingFixture.tenant!==tenant||!existingCredential||fields.some(field=>typeof existingFixture[field]!=="string"||!existingFixture[field])||!existingFixture.policy||typeof existingFixture.policy!=="object"||policyFields.some(field=>!(field in existingFixture.policy)))throw new Error("invalid existing fixture scope");
  }
  const headers={authorization:`Bearer ${token}`};
  const get=async(path:string)=>{const r=await request(new URL(path,control),{headers,signal:AbortSignal.timeout(30_000)});if(!r.ok)throw new Error("fixture lookup failed");return await r.json() as any;};
  const list=async(path:string,extra:Record<string,string>={})=>{
    const rows:any[]=[];let before:any;
    for(;;){const q=new URLSearchParams({tenant_external_id:tenant,limit:"100",...extra});if(before){q.set("before_created_at",String(before.created_at));q.set("before_id",String(before.id??before.key_id));}const page=await get(`${path}?${q}`);if(!Array.isArray(page))throw new Error("fixture directory malformed");rows.push(...page);if(page.length<100)return rows;const tail=page.at(-1);if(before?.created_at===tail.created_at&&(before.id??before.key_id)===(tail.id??tail.key_id))throw new Error("fixture directory did not advance");before=tail;}
  };
  const upstreams=await list("/internal/v1/upstreams");
  const names=scenarios.map(s=>`staging-peak-${runId}-${s}`);
  const existing=upstreams.filter(row=>existingFixture ? row.id===existingFixture.upstream_id : names.includes(row.name));
  if(!existing.length){if(existingFixture)throw new Error("existing fixture upstream absent");return null;}
  const prices:any[]=[];let afterModel:string|undefined;
  for(;;){const q=new URLSearchParams({currency:"USD",limit:"100"});if(afterModel)q.set("after_model",afterModel);const page=await get(`/internal/v1/model-prices?${q}`);if(!Array.isArray(page))throw new Error("fixture prices malformed");prices.push(...page);if(page.length<100)break;const tail=page.at(-1)?.model;if(typeof tail!=="string"||(afterModel!==undefined&&tail<=afterModel))throw new Error("fixture price page did not advance");afterModel=tail;}
  const routes=await list("/internal/v1/model-routes");const selected:Record<string,string>={};
  for(const scenario of scenarios){
    const model=existingFixture?.model??`staging-peak-${runId}-${scenario}`;
    const matches=existing.filter(row=>existingFixture ? row.id===existingFixture.upstream_id : row.name===model);
    if(matches.length!==1)throw new Error("fixture upstream incomplete or ambiguous");
    const u=matches[0];
    if(u.tenant_external_id!==tenant||u.driver!=="http-json"||u.auth_kind!=="none"||u.status!=="active"||u.has_proxy||u.config?.base_url!==new URL(`/scenario/${scenario}`,upstreamBase).href||u.config?.network_scope!=="private")throw new Error("fixture upstream differs from isolated mock");
    const found=routes.filter(row=>row.public_model===model);
    if(found.length!==1)throw new Error("fixture route incomplete or ambiguous");
    const r=found[0];
    if(existingFixture && r.id!==existingFixture.route_id)throw new Error("existing route identity mismatch");
    if(r.tenant_external_id!==tenant||!r.enabled||r.protocol!=="openai"||r.upstream_model!==model||r.upstream_account_id!==u.id||r.priority!==0||(r.upstream_account_ids??[u.id]).some((id:string)=>id!==u.id)||(r.included_provider_group_ids??[]).length||(r.route_group_ids??[]).length)throw new Error("fixture route differs from isolated mock");
    const price=prices.filter(row=>row.model===model&&row.currency==="USD");
    if(price.length!==1||Number(price[0].input_per_million)!==0.01||Number(price[0].output_per_million)!==0.02||(price[0].tiers??[]).some((tier:any)=>tier.service_tier==="default"&&(Number(tier.input_per_million)!==0.01||Number(tier.output_per_million)!==0.02)))throw new Error("fixture price differs from workload");
    selected[scenario]=String(r.id);
  }
  const keys=(await list("/internal/v1/keys",{principal_external_id:existingFixture?.principal??`staging-peak-${runId}`,status:"active"})).filter(row=>row.alias===(existingFixture?.alias??`Isolated ${runId}`));
  if(keys.length!==1)throw new Error("fixture key incomplete or ambiguous");
  const k=keys[0];if(existingFixture&&k.key_id!==existingFixture.key_id)throw new Error("existing key identity mismatch");if(k.tenant_external_id!==tenant||k.currency!=="USD"||(!existingFixture&&!k.credential_copy_available)||!Number.isSafeInteger(k.policy?.max_concurrency)||k.policy.max_concurrency<concurrency||(existingFixture ? !Object.entries(existingFixture.policy).every(([field,value])=>k.policy?.[field]===value)||!Number.isSafeInteger(k.policy?.requests_per_minute)||k.policy.requests_per_minute<concurrency||!Number.isSafeInteger(k.policy?.tokens_per_minute)||k.policy.tokens_per_minute<Math.max(1,requiredTokens) : !Number.isSafeInteger(k.policy?.requests_per_minute)||k.policy.requests_per_minute<Math.max(1,concurrency*60)||!Number.isSafeInteger(k.policy?.tokens_per_minute)||k.policy.tokens_per_minute<1_000_000_000||k.policy?.enforcement_mode!=="metered_unlimited"||k.policy.daily_budget!==null||k.policy.weekly_budget!==null||k.policy.lifetime_budget!==null))throw new Error("fixture key differs from workload");
  const binding=await get(`/internal/v1/keys/${k.key_id}/routing?${new URLSearchParams({tenant_external_id:tenant})}`);
  const expected=Object.values(selected).sort();
  if((binding.route_group_ids??[]).length||JSON.stringify([...(binding.effective_route_ids??[])].sort())!==JSON.stringify(expected)||JSON.stringify([...(binding.route_ids??[])].sort())!==JSON.stringify(expected))throw new Error("fixture key routing differs from isolated mock");
  if(existingFixture)return {routes:selected,key:existingCredential!};
  const copied=await request(new URL(`/internal/v1/keys/${k.key_id}/copy`,control),{method:"POST",headers,signal:AbortSignal.timeout(30_000)});
  if(!copied.ok)throw new Error("fixture key copy failed");const credential=await copied.json() as any;
  if(credential.key_id!==k.key_id||typeof credential.key!=="string")throw new Error("fixture key copy identity mismatch");
  return {routes:selected,key:credential.key};
}

export async function verifyExistingBearer(gateway: URL|string, fixture: ExistingFixture, credential: string, request: typeof fetch = fetch): Promise<void> {
  const response=await request(new URL("/self/v1/key",gateway),{headers:{authorization:`Bearer ${credential}`},signal:AbortSignal.timeout(10_000)});
  if(!response.ok)throw new Error("existing bearer identity unavailable");
  const actual=await response.json() as any;
  // The public KeyView exposes the globally unique key id, not its tenant.
  // reuseFixture independently binds this exact id to the approved tenant.
  if(actual.key_id!==fixture.key_id)throw new Error("existing bearer identity mismatch");
}
