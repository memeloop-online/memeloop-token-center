import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

// Reviewed linux/amd64 descriptors from the pinned indexes. Docker verifies the
// child manifest and its blobs on pull. The last field hashes the config's
// ordered rootfs.diff_ids joined with LF, without a trailing newline.
export const cnpgIndex = 'ghcr.io/cloudnative-pg/postgresql@sha256:b1deeed2aa998b2f381e39c5cadb9ec06127708c8bd62965743af19abf21628f';
const fixtures = new Map<string, readonly [string, string, string]>([
  [cnpgIndex, ['e6dd48683234f2b957ca2a18da4fd99e2a39a0534ac33fd2ee77e1ff7732270b', 'd7a5050d981e394a635805f4633d3f97c233c5fa239dfa01a035e95ee07cc933', '89c0dd81206fa5828bbf3c52c2eba4893264c9444c6cc6468669e3d5f4ad6fda']],
  ['ghcr.io/weftsh/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e', ['a1a8bd4ac40ad7881a245bab97323e18f971e4d4cba2c2007ec1bedd21cbaba2', '69b2ec208575b69597784255eec6fa6a2985ee9e1a47f4411a51f7f5fdd193a9', '13f676fb9d1e248fcafed02e5d73f1a3b33b462b868655278f7292ebcf3dd1fa']],
]);

export async function fixtureImage(index: string): Promise<string> {
  const pin = fixtures.get(index);
  if (!pin) throw new Error('Unknown fixture image index');
  const id = `sha256:${pin[1]}`;
  const child = `${index.slice(0, index.indexOf('@'))}@sha256:${pin[0]}`;
  const local = () => {
    const r = spawnSync('docker', ['image', 'inspect', child], { encoding: 'utf8', timeout: 10_000 });
    if (r.status !== 0) return false;
    const [image] = JSON.parse(r.stdout);
    // Classic Docker reports the config ID; containerd reports the image target
    // (the pulled child manifest). Both must identify this exact named child.
    if (!image?.RepoDigests?.includes(child) || (image.Id !== id && image.Id !== `sha256:${pin[0]}`)
      || image.Os !== 'linux' || image.Architecture !== 'amd64' || !Array.isArray(image.RootFS?.Layers)
      || createHash('sha256').update(image.RootFS.Layers.join('\n')).digest('hex') !== pin[2]) {
      throw new Error(`Fixture identity, platform or rootfs mismatch: ${child}`);
    }
    return true;
  };
  if (local()) return child;
  for (let attempt = 1; ; attempt++) {
    const r = spawnSync('docker', ['pull', '--platform=linux/amd64', child], { encoding: 'utf8', timeout: 120_000 });
    if (r.status === 0) break;
    const transient = /\b(?:EOF|429|5\d\d)\b|too many requests|connection reset|TLS handshake timeout/i.test(r.stderr ?? '');
    if (!transient || attempt === 3) throw new Error(`Fixture ${child}: pull failed (attempt ${attempt}, exit ${r.status}, transient=${transient})`);
    await delay(1000 * attempt);
  }
  if (!local()) throw new Error(`Fixture ${child} did not supply ${id}`);
  return child;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  console.log(await fixtureImage(process.argv[2] ?? ''));
}
