import { createHash } from 'node:crypto';

// Full cutover requires staging distinct from all three durable sources.
export const buckets = {
  active: 'image-e2e', historical: 'image-e2e-old', legacy: 'image-e2e-legacy', staging: 'image-e2e-staging',
} as const;
export type Store = keyof typeof buckets;
export const stores = Object.keys(buckets) as Store[];

export function nodeInventory(keys: Iterable<string>) {
  return createHash('sha256').update(JSON.stringify([...keys].sort())).digest('hex');
}

// Physical keys only. Never publish a raw path, bucket or query string.
export function placement(key: string) {
  if (/^(archive-primary\/v1\/)?fixture\//.test(key)) return 'marker';
  if (/^(archive-primary\/v1\/)?readiness\//.test(key)) return 'canary';
  if (key.startsWith('staging/')) return 'staging';
  if (/^tenants\/[^/]+\/cas\/v1\//.test(key)) return 'cas';
  // put_semantic_prefix_node uses the manifest's bound store directly.
  // Publication, raw roots and retirement fences still require the primary prefix.
  if (/^tenants\/[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\/semantic\/v2\/nodes\/[0-9a-f]{64}\.json$/.test(key)) return 'semanticNode';
  if (/^archive-primary\/v1\/tenants\/[^/]+\/semantic\/v2\/nodes\//.test(key)) return 'unqualified';
  if (/^archive-primary\/v1\/(staging\/|tenants\/[^/]+\/cas\/v1\/)/.test(key)) return 'unqualified';
  if (key.startsWith('archive-primary/v1/')) return 'primary';
  if (!key) return 'bucket';
  return 'other';
}
