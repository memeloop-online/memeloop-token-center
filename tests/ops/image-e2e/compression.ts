import assert from 'node:assert/strict';
import { zstdDecompressSync } from 'node:zlib';
import { decode } from './image-contract.ts';
import { blake3 } from './retirement-contract.ts';

export const large = 5 * 1024 * 1024;
export const small = 64 * 1024;

// Match the loopback Responses fixture, including its repeated terminal text.
// Frame checks are outside the timed transfer. Never print frame contents.
export function checkStream(body: Buffer, bytes: number) {
  assert(bytes === small || bytes === large);
  const frames = decode(body).trimEnd().split('\n\n');
  const text = 'x'.repeat(bytes);
  let n = 0;
  const take = (type: string) => {
    const prefix = `event: response.${type}\ndata: `;
    const wire = frames[n]!;
    assert(wire.startsWith(prefix));
    const value = JSON.parse(wire.slice(prefix.length));
    assert.equal(value.sequence_number, n++);
    assert.equal(value.type, 'response.' + type);
    return value;
  };
  const responseId = take('created').response.id;
  const itemId = take('output_item.added').item.id;
  assert(responseId && itemId && take('content_part.added').item_id === itemId);
  for (let pos = 0; pos < bytes; pos += 4096) {
    const frame = take('output_text.delta');
    assert(frame.item_id === itemId && frame.delta === text.slice(pos, pos + 4096));
  }
  assert(take('output_text.done').text === text);
  assert(take('content_part.done').part.text === text);
  const item = take('output_item.done').item;
  assert(item.id === itemId && item.content.length === 1 && item.content[0].text === text);
  const completed = take('completed').response;
  assert(completed.id === responseId && completed.status === 'completed' && completed.output.length === 1);
  assert.deepEqual(completed.output[0], item);
  assert.deepEqual(completed.usage, { input_tokens: 2, output_tokens: 1, total_tokens: 3 });
  assert.equal(n, frames.length);
  assert(body.length > 256 * 1024 && body.length < 32 * 1024 * 1024);
}

// Independent decoder for the exact physical response CAS. Bound every
// expansion; compare to the client SSE bytes, not to the compressed digest.
export function checkObject(stored: Buffer, body: Buffer, digest: string, compressed: boolean) {
  if (!compressed) { assert(stored.equals(body)); return; }
  const end = stored.length - 48;
  assert(end > 8 && stored.toString('ascii', 0, 8) === 'MTCZSTD1');
  assert(stored.toString('ascii', end, end + 8) === 'MTCZEND1');
  assert.equal(stored.readBigUInt64LE(end + 8), BigInt(body.length));
  assert.equal(stored.toString('hex', end + 16), digest);
  let offset = 0, pos = 8;
  while (pos < end) {
    assert(pos + 40 <= end);
    const plain = stored.readUInt32LE(pos), encoded = stored.readUInt32LE(pos + 4);
    assert(plain > 0 && plain <= small && encoded > 0 && encoded <= 2 * small);
    const next = pos + 40 + encoded;
    assert(next <= end && offset + plain <= body.length);
    const frame = zstdDecompressSync(stored.subarray(pos + 40, next), { maxOutputLength: small });
    assert(frame.equals(body.subarray(offset, offset + plain)));
    assert.equal(blake3(frame), stored.toString('hex', pos + 8, pos + 40));
    pos = next;
    offset += plain;
  }
  assert.equal(offset, body.length);
  assert(stored.length < body.length); // This synthetic text is intentionally highly compressible.
}
