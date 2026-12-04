import { createHash } from 'node:crypto';
import { gzipSync } from 'node:zlib';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { resolve, join } from 'node:path';
import type { Plugin } from 'vite';

// Only the default Vite fingerprint namespace. HTML, maps and arbitrary public
// files never enter this representation set.
export const fingerprintedTextAsset = /^assets\/[^/\\]+-[A-Za-z0-9_-]{8}\.(?:js|css)$/;
export const encodingDirectory = 'mtc-internal-encodings';

export function gzipRepresentation(name: string, source: Uint8Array) {
  if (!fingerprintedTextAsset.test(name)) return undefined;
  const gzip = gzipSync(source, { level: 6 });
  if (gzip.length >= source.length) return undefined;
  const sha256 = (bytes: Uint8Array) => createHash('sha256').update(bytes).digest('hex');
  const digest = sha256(source);
  return { gzip, entry: { source_sha256: digest, source_length: source.length,
    gzip_sha256: sha256(gzip), gzip_length: gzip.length,
    representation: `${digest}.gz` } };
}

export function assetEncodings(): Plugin {
  return {
    name: 'mtc-fingerprinted-asset-encodings',
    apply: 'build',
    enforce: 'post',
    async writeBundle(output, bundle) {
      // Vite can rewrite chunks after generateBundle (including preload
      // dependency maps). Encode final written files, never earlier item.code.
      if (!output.dir) return;
      const directory = resolve(output.dir);
      const internal = join(directory, encodingDirectory);
      await mkdir(internal, { recursive: true });
      const entries: Record<string, NonNullable<ReturnType<typeof gzipRepresentation>>['entry']> = {};
      const emitted = new Set<string>();
      for (const item of Object.values(bundle)) {
        if (!fingerprintedTextAsset.test(item.fileName)) continue;
        const source = await readFile(join(directory, item.fileName));
        const result = gzipRepresentation(item.fileName, source);
        if (!result) continue;
        entries[item.fileName] = result.entry;
        if (!emitted.has(result.entry.representation)) {
          await writeFile(join(internal, result.entry.representation), result.gzip);
          emitted.add(result.entry.representation);
        }
      }
      await writeFile(join(internal, 'manifest.json'), JSON.stringify({ version: 1, entries }));
    },
  };
}
