import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { gunzipSync } from 'node:zlib';
import { gzipRepresentation, assetEncodings } from '../build/asset-encodings.js';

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


test('actual Vite encodes final dynamic-import preload maps and source map comments', async () => {
  const { mkdtemp, readFile, writeFile, rm } = await import('node:fs/promises');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const { build } = await import('vite');
  const root = await mkdtemp(join(tmpdir(), 'mtc-asset-encoding-vite-'));
  try {
    await writeFile(join(root, 'index.html'), '<script type="module" src="/entry.js"></script><link rel="stylesheet" href="/style.css">');
    await writeFile(join(root, 'entry.js'), `import { shared } from './shared.js'; document.body.textContent = shared + ${JSON.stringify('final written bytes '.repeat(1000))}; window.loadLazy = () => import('./lazy.js').then(module => module.answer);`);
    await writeFile(join(root, 'shared.js'), 'export const shared = "shared dependency";');
    await writeFile(join(root, 'lazy.js'), 'import { shared } from "./shared.js"; import "./lazy.css"; export const answer = shared + "lazy module";');
    await writeFile(join(root, 'lazy.css'), '.lazy-asset-encoding-contract { background: blue; }\n'.repeat(300));
    await writeFile(join(root, 'style.css'), '.asset-encoding-contract { color: red; }\n'.repeat(500));
    await build({ root, configFile: false, logLevel: 'silent', plugins: [assetEncodings()], build: { outDir: 'written-output', sourcemap: true, minify: false } });
    const output = join(root, 'written-output');
    const internal = join(output, 'mtc-internal-encodings');
    const manifest = JSON.parse(await readFile(join(internal, 'manifest.json'), 'utf8'));
    const paths = Object.keys(manifest.entries);
    assert.ok(paths.some(path => path.endsWith('.js')));
    assert.ok(paths.some(path => path.endsWith('.css')));
    let sawFinalPreloadMap = false;
    for (const path of paths) {
      const entry = manifest.entries[path];
      const source = await readFile(join(output, path));
      const gzip = await readFile(join(internal, entry.representation));
      assert.equal(source.length, entry.source_length, path);
      assert.equal(gzip.length, entry.gzip_length, path);
      assert.equal(createHash('sha256').update(source).digest('hex'), entry.source_sha256, path);
      assert.equal(createHash('sha256').update(gzip).digest('hex'), entry.gzip_sha256, path);
      assert.deepEqual(gunzipSync(gzip), source, path);
      if (path.endsWith('.js')) {
        assert.match(source.toString(), /sourceMappingURL=.+\.map/);
        sawFinalPreloadMap ||= source.includes('__vite__mapDeps');
      }
    }
    assert.ok(sawFinalPreloadMap, 'real lazy-module dependency/style preload postprocessing must run');
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
