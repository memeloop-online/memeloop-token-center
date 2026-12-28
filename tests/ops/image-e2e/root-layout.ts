// Full cutover requires staging distinct from all three durable sources.
export const buckets = {
  active: 'image-e2e', historical: 'image-e2e-old', legacy: 'image-e2e-legacy', staging: 'image-e2e-staging',
} as const;
export type Store = keyof typeof buckets;
export const stores = Object.keys(buckets) as Store[];

// Physical keys only. Never publish a raw path, bucket or query string.
export function placement(key: string) {
  if (/^(archive-primary\/v1\/)?fixture\//.test(key)) return 'marker';
  if (/^(archive-primary\/v1\/)?readiness\//.test(key)) return 'canary';
  if (key.startsWith('staging/')) return 'staging';
  if (/^tenants\/[^/]+\/cas\/v1\//.test(key)) return 'cas';
  if (/^archive-primary\/v1\/(staging\/|tenants\/[^/]+\/cas\/v1\/)/.test(key)) return 'unqualified';
  if (key.startsWith('archive-primary/v1/')) return 'primary';
  if (!key) return 'bucket';
  return 'other';
}
