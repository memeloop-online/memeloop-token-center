import { spawnSync } from 'node:child_process';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';

// Only an explicit empty value from packaging opts out of remote schemas.
export const skipSchemas = process.env.KUBECONFORM_BIN === '';

// Validator messages can contain manifest values. Emit only fixed categories.
function schemaFailure(stdout: string): string {
  try {
    for (const { status, msg } of JSON.parse(stdout).resources) {
      if (status === 'statusInvalid') return 'invalid manifest';
      if (status !== 'statusError' || typeof msg !== 'string') continue;
      if (/^error (unmarshalling resource|while parsing)/.test(msg)) return 'invalid manifest';
      if (/^(failed|error while) downloading schema at /.test(msg)) return 'schema download failed';
      if (msg.startsWith('could not find schema')) return 'schema not found';
    }
  } catch {
    // Never echo incomplete or malformed reports.
  }
  return 'other validation failure';
}

export function validateSchemas(source: string | string[]) {
  if (skipSchemas) return;
  const files = typeof source === 'string' ? ['-'] : source;
  const args = ['-strict', '-summary', '-exit-on-error', '-output', 'json'];
  if (process.env.RUNNER_TEMP) {
    const cache = join(process.env.RUNNER_TEMP, 'kubeconform-schemas');
    mkdirSync(cache, { recursive: true });
    args.push('-cache', cache);
  }
  const result = spawnSync('/tmp/kubeconform', [...args, ...files], {
    input: typeof source === 'string' ? source : undefined, timeout: 90_000, encoding: 'utf8',
  });
  if (result.error || result.signal || result.status !== 0) {
    throw new Error(`kubeconform: ${schemaFailure(result.stdout)}`);
  }
}
