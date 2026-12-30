import {createHash} from 'node:crypto';
import {appendFileSync, existsSync, writeFileSync} from 'node:fs';
import {createServer} from 'node:http';
import {setTimeout as delay} from 'node:timers/promises';
import {createStagingMock} from '../../load/staging-peak/mock.ts';
const {server}=createStagingMock();
server.prependListener('request',(req,res)=>{
 if (!req.url?.includes('/chat/completions')) return;
 const chunks:Buffer[]=[];req.on('data',(c:Buffer)=>chunks.push(Buffer.from(c)));
 req.on('end',()=>{
  const body=Buffer.concat(chunks);let marker='';try{marker=JSON.parse(body.toString()).messages[0].content}catch{}
  appendFileSync('/tmp/mtc-image-e2e-mock.jsonl',JSON.stringify({marker_sha256:createHash('sha256').update(marker).digest('hex'),bytes:body.length})+'\n');
 });
});
// Pause only the first real old gateway request, before consuming its bytes.
// The verifier must finish the online prepare while this socket is still live.
let first = process.env.PREPARE_ON_177 === 'true' && !!process.env.RUNNER_TEMP;
createServer(async (req, res) => {
  if (first && req.url?.endsWith('/chat/completions')) {
    first = false;
    const gate = `${process.env.RUNNER_TEMP}/prepare-177`;
    writeFileSync(`${gate}.held`, '', {flag: 'wx'});
    const end = performance.now() + 30_000;
    while (!existsSync(`${gate}.release`)) {
      if (res.destroyed || performance.now() >= end) return res.destroy();
      await delay(25);
    }
    if (res.destroyed) return;
  }
  server.emit('request', req, res);
}).listen(18082,'127.0.0.1');
