import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { gunzipSync } from 'node:zlib';
import { gzipRepresentation } from '../build/asset-encodings.js';

test('fingerprinted JS/CSS gzip decodes once to the exact source digest', () => {
  const source = Buffer.from('export const stable = true;\n'.repeat(1024));
  for (const name of ['assets/index-aB12_34-.js', 'assets/index-1234abcd.css']) {
    const result = gzipRepresentation(name, source)!;
    assert.ok(result.gzip.length < source.length);
    assert.deepEqual(gunzipSync(result.gzip), source);
    assert.equal(createHash('sha256').update(gunzipSync(result.gzip)).digest('hex'), result.entry.source_sha256);
  }
});

test('HTML, unversioned files, maps and package gzip are outside representation generation', () => {
  for (const name of ['index.html', 'assets/app.js', 'assets/app-1234abcd.js.map', 'plugins/ui.mjs', 'mtc-internal-encodings/raw.gz']) {
    assert.equal(gzipRepresentation(name, Buffer.from('x'.repeat(2048))), undefined);
  }
});
