// Reuse the signed S3 transport; delay one selected synthetic GET only.
import { createServer } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { createObjectProxy } from '../image-e2e/object_proxy.ts';
const transport = createObjectProxy();
let target = '', entered = 0, completed = 0;
const server = createServer((incoming, outgoing) => {
  const path = incoming.url ?? '/';
  if (path.startsWith('/__slow__/arm/')) {
    target = decodeURIComponent(path.slice('/__slow__/arm/'.length));
    entered = 0; completed = 0; incoming.resume(); outgoing.writeHead(204); outgoing.end(); return;
  }
  if (path === '/__slow__/status') {
    incoming.resume(); outgoing.writeHead(200, {'content-type':'application/json'}); outgoing.end(JSON.stringify({entered,completed})); return;
  }
  if (incoming.method === 'GET' && path.split('?')[0] === target && entered === 0) {
    entered++;
    void delay(35_000).then(() => {
      if (incoming.destroyed || outgoing.destroyed) return;
      outgoing.once('finish', () => { completed++; });
      transport.emit('request', incoming, outgoing);
    });
    return;
  }
  transport.emit('request', incoming, outgoing);
});
server.listen(19001,'127.0.0.1');
for (const signal of ['SIGTERM','SIGINT'] as const) process.once(signal, () => {server.closeAllConnections();server.close();});
