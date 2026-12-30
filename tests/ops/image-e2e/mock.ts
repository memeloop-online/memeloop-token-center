import {createHash} from 'node:crypto';
import {appendFileSync} from 'node:fs';
import {createStagingMock} from '../../load/staging-peak/mock.ts';
const {server,state}=createStagingMock();
const traffic: Record<string, number> = {};
let firstChat = 0, lastChat = 0, completedChat = 0;
server.prependListener('request',(req,res)=>{
 if(process.env.IMAGE_PRIOR_ARCHIVE==='true' && req.url==='/healthz' && req.headers['x-prior-archive']){
  const action=req.headers['x-prior-archive'];
  if(action==='arm') state.armStreamStartBarrier(3,30_000);
  const gate=state.streamStartBarrier!;
  const prior=gate.evidence();
  // Two real streams and a driver signal, never a third request.
  if(action==='release' && prior.admitted===2 && !prior.released) void gate.arrive();
  res.setHeader('x-prior-archive',JSON.stringify(gate.evidence()));
 }
 // Observe before the shared mock strips /scenario/normal. Never expose raw
 // paths, query strings, credentials or request contents in the histogram.
 if (process.env.IMAGE_WAVE === '64') {
  const path = req.url?.split('?', 1)[0] ?? '';
  if (path === '/evidence') {
   res.setHeader('x-image-traffic', JSON.stringify({ traffic, completedChat, spanMs: lastChat - firstChat }));
  } else if (path !== '/healthz' && path !== '/identity') {
   const route = path.replace(/^\/scenario\/normal(?=\/)/, '').replace(/^\/v1(?=\/)/, '');
   const normalized = route === '/models' || route === '/chat/completions' ? route : 'other';
   const label = `${req.method} ${normalized}`;
   traffic[label] = (traffic[label] ?? 0) + 1;
   if (label !== 'POST /chat/completions') return;
   lastChat = performance.now();
   firstChat ||= lastChat;
   res.once('finish', () => { completedChat++; });
  }
 }
 if (process.env.IMAGE_WAVE === '64' && req.url === '/healthz') {
  if (req.headers['x-image-wave'] === 'arm') {
   const gate = state.armStreamStartBarrier(64, 30_000);
   // Do not contaminate the later single-stream proofs if the driver exits.
   setTimeout(() => { if (state.streamStartBarrier === gate) state.streamStartBarrier = undefined; }, 30_000).unref();
  }
  if (req.headers['x-image-wave'] === 'stop') state.streamStartBarrier = undefined;
 }
 if (!req.url?.includes('/chat/completions')) return;
 const chunks:Buffer[]=[];req.on('data',(c:Buffer)=>chunks.push(Buffer.from(c)));
 req.on('end',()=>{
  const body=Buffer.concat(chunks);let marker='';try{marker=JSON.parse(body.toString()).messages[0].content}catch{}
  appendFileSync('/tmp/mtc-image-e2e-mock.jsonl',JSON.stringify({marker_sha256:createHash('sha256').update(marker).digest('hex'),bytes:body.length})+'\n');
 });
});
server.listen(18082,'127.0.0.1');
