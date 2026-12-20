import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { lstatSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const [tool, sha, destination, url] = process.argv.slice(2);
const root = process.env.ACTIONS_RUNNER_ACTION_ARCHIVE_CACHE || '/opt/runner-action-archives';
const cached = join(root, 'tools', `${tool}.tar.gz`);
const matches = (bytes: Buffer) => createHash('sha256').update(bytes).digest('hex') === sha;

if (lstatSync(destination, { throwIfNoEntry: false })?.isFile() && matches(readFileSync(destination))) {
  console.log(`Using restored archive for ${tool}`);
  process.exit(0);
}

try {
  if (lstatSync(cached, { throwIfNoEntry: false })?.isFile()) {
    const bytes = readFileSync(cached);
    if (matches(bytes)) {
      writeFileSync(destination, bytes, { mode: 0o600 });
      console.log(`Using runner archive for ${tool}`);
      process.exit(0);
    }
  }
} catch {
  console.warn(`Runner archive unavailable for ${tool}`);
}
// Crane uses the same-run artifact when the mounted archive is unavailable.
if (!url) process.exit(1);
execFileSync('curl', ['--fail', '--location', '--retry', '3', '--retry-all-errors',
  '--connect-timeout', '30', '--speed-limit', '1', '--speed-time', '120',
  '--silent', '--show-error', url, '--output', destination], { stdio: 'inherit' });
if (!matches(readFileSync(destination))) throw new Error(`Digest mismatch for ${tool}`);
