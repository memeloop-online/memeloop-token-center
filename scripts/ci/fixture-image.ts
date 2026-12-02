import { spawnSync } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

// Reviewed linux/amd64 descriptors from the pinned indexes. Docker verifies the
// child manifest and its blobs on pull; its local image ID is the config digest.
export const cnpgIndex = 'ghcr.io/cloudnative-pg/postgresql@sha256:b1deeed2aa998b2f381e39c5cadb9ec06127708c8bd62965743af19abf21628f';
const fixtures = new Map<string, readonly [string, string]>([
  [cnpgIndex, ['e6dd48683234f2b957ca2a18da4fd99e2a39a0534ac33fd2ee77e1ff7732270b', 'd7a5050d981e394a635805f4633d3f97c233c5fa239dfa01a035e95ee07cc933'] as const],
  ['ghcr.io/weftsh/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e', ['a1a8bd4ac40ad7881a245bab97323e18f971e4d4cba2c2007ec1bedd21cbaba2', '69b2ec208575b69597784255eec6fa6a2985ee9e1a47f4411a51f7f5fdd193a9'] as const],
]);

export async function fixtureImage(index: string): Promise<string> {
  const pin = fixtures.get(index);
  if (!pin) throw new Error('Unknown fixture image index');
  const id = `sha256:${pin[1]}`;
  const child = `${index.slice(0, index.indexOf('@'))}@sha256:${pin[0]}`;
  const local = () => {
    const r = spawnSync('docker', ['image', 'inspect', '--format', '{{.Id}} {{.Os}}/{{.Architecture}}', id], { encoding: 'utf8', timeout: 10_000 });
    if (r.status === 0 && r.stdout.trim() !== `${id} linux/amd64`) throw new Error(`Fixture identity mismatch: ${index}`);
    return r.status === 0;
  };
  if (local()) return id;
  for (let attempt = 1; ; attempt++) {
    const r = spawnSync('docker', ['pull', '--platform=linux/amd64', child], { encoding: 'utf8', timeout: 120_000 });
    if (r.status === 0) break;
    const transient = /\b(?:EOF|429|5\d\d)\b|too many requests|connection reset|TLS handshake timeout/i.test(r.stderr ?? '');
    if (!transient || attempt === 3) throw new Error(`Fixture ${child}: pull failed (attempt ${attempt}, exit ${r.status}, transient=${transient})`);
    await delay(1000 * attempt);
  }
  if (!local()) throw new Error(`Fixture ${child} did not supply ${id}`);
  return id;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  console.log(await fixtureImage(process.argv[2] ?? ''));
}
