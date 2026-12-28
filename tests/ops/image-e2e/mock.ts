import {createHash} from 'node:crypto';
import {appendFileSync} from 'node:fs';
import {createStagingMock} from '../../load/staging-peak/mock.ts';
const {server,state}=createStagingMock();
server.prependListener('request',(req,res)=>{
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
