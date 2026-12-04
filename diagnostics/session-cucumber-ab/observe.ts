import { BeforeStep, AfterStep, After } from '@cucumber/cucumber';
import { mkdir, writeFile } from 'node:fs/promises';
import type { DogfoodWorld } from '../support/world.js';
const traces = new WeakMap<DogfoodWorld, {start:number; phase:string; rows:object[]}>();
BeforeStep(function (this: DogfoodWorld, {pickleStep}) {
  let trace = traces.get(this);
  if (!trace) {
    trace = {start:performance.now(), phase:'start', rows:[]}; traces.set(this, trace);
    const record = (kind:string, urlText:string, status?:number) => {
      const url = new URL(urlText);
      const endpoint = url.pathname === '/internal/v1/sessions' ? 'list' : url.pathname === '/internal/v1/sessions/summaries' ? 'summary' : undefined;
      if (endpoint) trace!.rows.push({at:Math.round(performance.now()-trace!.start), phase:trace!.phase, kind, endpoint, state:url.searchParams.get('state') === 'active' ? 'active' : 'other', ...(status === undefined ? {} : {status})});
    };
    this.requirePage().on('request', request => record('request', request.url()));
    this.requirePage().on('response', response => record('response', response.url(), response.status()));
  }
  trace.phase = pickleStep.text;
  trace.rows.push({at:Math.round(performance.now()-trace.start), kind:'step-start', phase:trace.phase});
});
AfterStep(function (this:DogfoodWorld, {result}) {
  const trace = traces.get(this)!;
  trace.rows.push({at:Math.round(performance.now()-trace.start), kind:'step-end', phase:trace.phase, status:result?.status});
});
After(async function (this:DogfoodWorld) {
  const trace = traces.get(this);
  await mkdir('e2e-artifacts/session-ab', {recursive:true});
  await writeFile(`e2e-artifacts/session-ab/${process.env.MTC_AB_ARM}.json`, JSON.stringify(trace, null, 2));
});
