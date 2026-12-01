import { createServer, request } from 'node:http';
import { pipeline } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';

const hopByHop = [
  'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
  'te', 'trailer', 'transfer-encoding', 'upgrade',
];

function forwardedHeaders(headers) {
  const forwarded = { ...headers };
  const connectionFields = (headers.connection ?? '').split(',').map((field) => field.trim().toLowerCase());
  for (const header of [...hopByHop, ...connectionFields]) delete forwarded[header];
  return forwarded;
}

let mode = 'normal';
let faultCount = 0;

createServer(async (incoming, outgoing) => {
  const path = incoming.url;
  if (path.startsWith('/__test__/')) {
    const action = path.slice('/__test__/'.length);
    if (['normal', 'slow', 'fail'].includes(action)) {
      mode = action;
      faultCount = 0;
      outgoing.writeHead(204).end();
    } else {
      outgoing.writeHead(200).end(String(faultCount));
    }
    return;
  }

  if (incoming.method === 'PUT' && mode !== 'normal') {
    faultCount++;
    if (mode === 'fail') {
      incoming.resume();
      outgoing.writeHead(503).end();
      return;
    }
    await delay(3000);
    if (outgoing.destroyed) return;
  }

  // Keep the original request target, Host, and signed object-store headers.
  const upstream = request({
    host: '127.0.0.1',
    port: 19000,
    method: incoming.method,
    path,
    headers: forwardedHeaders(incoming.headers),
    timeout: 30_000,
  }, (response) => {
    outgoing.writeHead(response.statusCode, forwardedHeaders(response.headers));
    pipeline(response, outgoing, () => {});
  });

  upstream.on('timeout', () => upstream.destroy(new Error('Object store timed out')));
  upstream.on('error', () => {
    if (outgoing.headersSent) outgoing.destroy();
    else outgoing.writeHead(502).end();
  });
  outgoing.on('close', () => {
    if (!outgoing.writableFinished) upstream.destroy();
  });
  incoming.on('error', (error) => upstream.destroy(error));
  incoming.pipe(upstream);
}).listen(19001, '127.0.0.1');
