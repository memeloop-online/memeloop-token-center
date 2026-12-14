import { appendFileSync, readFileSync } from 'node:fs';

const SCOPE = 'release metadata resolution';
const [ref = '', output = ''] = process.argv.slice(2);
if (output === '') throw new Error(`${SCOPE}: GitHub output path is required`);
const manifest = readFileSync('Cargo.toml', 'utf8');
const packageStart = manifest.search(/^\[package\]\s*$/mu);
if (packageStart < 0) throw new Error(`${SCOPE}: Cargo package section is missing`);
const packageTail = manifest.slice(packageStart + '[package]'.length);
const nextSection = packageTail.search(/^\[/mu);
const packageBlock = nextSection < 0 ? packageTail : packageTail.slice(0, nextSection);
const version = packageBlock.match(/^version\s*=\s*"((?:0|[1-9]\d*)(?:\.(?:0|[1-9]\d*)){2})"\s*$/mu)?.[1];
if (version === undefined) throw new Error(`${SCOPE}: Cargo package version is missing or invalid`);
const check = (source: string, actual: unknown, expected = version): void => {
  if (actual !== expected) throw new Error(`${SCOPE}: ${source} must match ${expected}, got ${JSON.stringify(actual)}`);
};
const read = (path: string): string => readFileSync(path, 'utf8');
check('Cargo.lock', read('Cargo.lock').match(/^name = "memeloop-token-center"\nversion = "([^"]+)"/mu)?.[1]);
for (const prefix of ['', 'web/', 'web/operator-ui-sdk/']) {
  check(`${prefix}package.json`, JSON.parse(read(`${prefix}package.json`)).version);
  if (prefix === 'web/operator-ui-sdk/') continue;
  const lock = JSON.parse(read(`${prefix}package-lock.json`));
  check(`${prefix}package-lock.json`, lock.version);
  check(`${prefix}package-lock.json root`, lock.packages[''].version);
}
const chart = read('charts/memeloop-token-center/Chart.yaml');
check('Helm version', chart.match(/^version: (\S+)$/mu)?.[1]);
check('Helm appVersion', chart.match(/^appVersion: "([^"]+)"$/mu)?.[1]);
check('Helm image tag', read('charts/memeloop-token-center/values.yaml')
  .match(/^image:\n(?:  .*\n)*?  tag: "([^"]+)"$/mu)?.[1], `v${version}`);
check('OpenAPI JSON', JSON.parse(read('openapi/openapi.json')).info.version);
check('OpenAPI YAML', read('openapi/openapi.yaml').match(/^info:\n(?:  .*\n)*?  version: (\S+)$/mu)?.[1]);
let versionTag = '';
if (ref.startsWith('refs/tags/')) {
  versionTag = ref.slice('refs/tags/'.length);
  if (versionTag !== `v${version}`) {
    throw new Error(`${SCOPE}: version tag ${JSON.stringify(versionTag)} must exactly equal v${version}`);
  }
} else if (!ref.startsWith('refs/heads/') && !ref.startsWith('refs/pull/')) {
  throw new Error(`${SCOPE}: unsupported GitHub ref ${JSON.stringify(ref)}`);
}
appendFileSync(output, `version=${version}\nversion_tag=${versionTag}\nis_version_tag=${String(versionTag !== '')}\n`, 'utf8');
console.log(JSON.stringify({ version, version_tag: versionTag, is_version_tag: versionTag !== '' }));
