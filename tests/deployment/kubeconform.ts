import { execFileSync } from 'node:child_process';

// Only an explicit empty value from packaging opts out of remote schemas.
export const skipSchemas = process.env.KUBECONFORM_BIN === '';

export function validateSchemas(source: string | string[]) {
  if (skipSchemas) return;
  const files = typeof source === 'string' ? ['-'] : source;
  execFileSync('/tmp/kubeconform', ['-strict', '-summary', '-exit-on-error', ...files], {
    input: typeof source === 'string' ? source : undefined, timeout: 90_000,
  });
}
