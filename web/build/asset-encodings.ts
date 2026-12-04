import { createHash } from 'node:crypto';
import { gzipSync } from 'node:zlib';
import type { Plugin } from 'vite';

// Only the default Vite fingerprint namespace. HTML, maps and arbitrary public
// files never enter this representation set.
export const fingerprintedTextAsset = /^assets\/[^/]+-[A-Za-z0-9_-]{8}\.(?:js|css)$/;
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
    generateBundle(_, bundle) {
      const entries: Record<string, NonNullable<ReturnType<typeof gzipRepresentation>>['entry']> = {};
      const emitted = new Set<string>();
      for (const item of Object.values(bundle)) {
        const source = item.type === 'chunk' ? Buffer.from(item.code)
          : typeof item.source === 'string' ? Buffer.from(item.source) : item.source;
        const result = gzipRepresentation(item.fileName, source);
        if (!result) continue;
        entries[item.fileName] = result.entry;
        if (!emitted.has(result.entry.representation)) {
          this.emitFile({ type: 'asset', fileName: `${encodingDirectory}/${result.entry.representation}`, source: result.gzip });
          emitted.add(result.entry.representation);
        }
      }
      this.emitFile({ type: 'asset', fileName: `${encodingDirectory}/manifest.json`, source: JSON.stringify({ version: 1, entries }) });
    },
  };
}
