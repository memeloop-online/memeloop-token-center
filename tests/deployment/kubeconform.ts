import { execFileSync } from 'node:child_process';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';

// Only an explicit empty value from packaging opts out of remote schemas.
export const skipSchemas = process.env.KUBECONFORM_BIN === '';

export function validateSchemas(source: string | string[]) {
  if (skipSchemas) return;
  const files = typeof source === 'string' ? ['-'] : source;
  const args = ['-strict', '-summary', '-exit-on-error'];
  if (process.env.RUNNER_TEMP) {
    const cache = join(process.env.RUNNER_TEMP, 'kubeconform-schemas');
    mkdirSync(cache, { recursive: true });
    args.push('-cache', cache);
  }
  execFileSync('/tmp/kubeconform', [...args, ...files], {
    input: typeof source === 'string' ? source : undefined, timeout: 90_000, encoding: 'utf8',
  });
}
