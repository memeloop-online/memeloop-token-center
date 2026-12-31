import { readFileSync } from 'node:fs';

// The storage job builds and runs these harnesses against its own servers.
type Package = { targets: { kind: string[]; name: string }[] };
const { packages }: { packages: Package[] } = JSON.parse(readFileSync(0, 'utf8'));
const names = packages.flatMap(p => p.targets)
  .filter(t => t.kind.includes('test') && t.name !== 'cucumber' && t.name !== 'archive_s3')
  .map(t => t.name);
if (!names.length) throw new Error('No integration tests selected');
console.log(names.join('\n'));
