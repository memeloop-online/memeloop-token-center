import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fail, parseObject, requireCanonicalDirectory, requireDigest, requireRevision } from './release-evidence.ts';

const scope = 'rollback image resolution';
const [directory = '', tag = '', source] = process.argv.slice(2);
requireCanonicalDirectory(directory, scope, 'release assets');
const revision = requireRevision(source, scope);
if (!/^v(?:0|[1-9]\d*)(?:\.(?:0|[1-9]\d*)){2}(?:-rc\.[1-9]\d*)?$/.test(tag)) fail(scope, 'expected a version tag or numbered release candidate');
const sums = readFileSync(join(directory, 'SHA256SUMS'), 'utf8').split('\n');
function verified(name: string): string {
  const data = readFileSync(join(directory, name));
  const expected = `${createHash('sha256').update(data).digest('hex')}  ${name}`;
  const matches = sums.filter((line) => line.endsWith(`  ${name}`));
  if (matches.length !== 1 || matches[0] !== expected) fail(scope, `checksum mismatch for ${name}`);
  return data.toString('utf8');
}

const identity = parseObject(verified('release-identity.json'), scope, 'release identity');
const images = identity.images;
if (identity.schema_version !== 1 || identity.tag !== tag || identity.version !== tag.slice(1) ||
    identity.revision !== revision || !Array.isArray(images) || images.length !== 2 ||
    JSON.stringify(images) !== JSON.stringify(JSON.parse(verified('ghcr-release-manifest.json')))) {
  fail(scope, 'version, revision or image list does not match the release');
}
const service = 'ghcr.io/memeloop-online/memeloop-token-center';
const expected = new Set([service, `${service}-plugin-installer`]);
const references = images.map((record) => {
  if (!record || typeof record !== 'object' || Array.isArray(record) ||
      record.schema_version !== 1 || record.revision !== revision || record.tag !== `sha-${revision}` ||
      typeof record.image !== 'string' || !expected.delete(record.image) || typeof record.digest !== 'string') {
    fail(scope, 'unexpected image identity');
  }
  const reference = `${record.image}@${requireDigest(record.digest, scope, record.image)}`;
  if (record.reference !== reference) fail(scope, 'image reference does not match its digest');
  return reference;
});
console.log(references.join('\n'));
