import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

type Pull = { number: number; title: string; merge_commit_sha: string };
type Release = { tag_name: string; draft: boolean; prerelease: boolean };

export function previousTag(tag: string, releases: Release[]): string | undefined {
  const stable = releases.filter((r) => !r.draft && !r.prerelease && /^v\d+\.\d+\.\d+$/.test(r.tag_name))
    .map((r) => r.tag_name).filter((name) => name !== tag);
  const compare = (a: string, b: string) => a.localeCompare(b, 'en', { numeric: true });
  return stable.filter((name) => compare(name, tag) < 0).sort(compare).at(-1);
}

const categories: [string, RegExp][] = [
  ['开发与文档 / Development & docs', /^(?:ci|test|docs|build|chore)(?:\(|:)|\b(?:workflow|fixture|readme)\b/i],
  ['历史与归档 / History & archives', /archive|history|session|staging|归档|历史|会话/i],
  ['凭据与配额 / Credentials & quotas', /credential|oauth|quota|oidc|凭据|配额/i],
  ['界面与插件 / UI & plugins', /\bui\b|plugin|playground|界面|插件/i],
  ['网关与协议 / Gateway & protocols', /gateway|stream|responses|codex|chat|audio|网关|流式|音频/i],
];

export function renderChanges(repo: string, base: string | undefined, revision: string, commits: Set<string>, pulls: Pull[], summary = '') {
  const url = `https://github.com/${repo}`;
  const range = base ? `${url}/compare/${base}...${revision}` : `${url}/commits/${revision}`;
  const selected = new Map(pulls.filter((pr) => commits.has(pr.merge_commit_sha)).map((pr) => [pr.number, pr]));
  for (const [, number] of summary.matchAll(/#(\d+)\b/g)) {
    if (!selected.has(Number(number))) throw new Error(`Editorial PR #${number} is outside the tagged release range`);
  }
  const groups = Map.groupBy([...selected.values()].sort((a, b) => a.number - b.number),
    (pr) => categories.find(([, pattern]) => pattern.test(pr.title))?.[0] ?? '其他变更 / Other changes');
  const heading = `## 已合入的 PR / Merged pull requests (${selected.size})\n\n[${base ?? '首次发布 / Initial release'} → ${revision.slice(0, 12)}](${range})`;
  const details = [heading];
  const index = [heading, '完整标题与链接见附件 / Full titles and links: `PULL_REQUESTS.md`'];
  for (const [category, items] of groups) {
    index.push(`- ${category} (${items.length}): ${items.map((pr) => `#${pr.number}`).join(', ')}`);
    details.push(`### ${category}`, items.map((pr) => {
      const title = pr.title.replace(/\s+/gu, ' ').replace(/[&<>\\`*_[\]~@#]/gu, (c) => `&#${c.charCodeAt(0)};`);
      return `- [#${pr.number}](${url}/pull/${pr.number}) ${title}`;
    }).join('\n'));
  }
  return { count: selected.size, index: index.join('\n\n'), details: details.join('\n\n') + '\n', short: index.slice(0, 2).join('\n\n') };
}

function run(command: string, ...args: string[]) {
  return execFileSync(command, args, { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 }).trim();
}

function pages<T>(repo: string, endpoint: string, filter: string): T[] {
  const rows = run('gh', 'api', '--paginate', `repos/${repo}/${endpoint}`, '--jq', `.[] | ${filter} | @json`);
  return rows ? rows.split('\n').map((line) => JSON.parse(line) as T) : [];
}

export function checkSummary(summary: string) {
  const sections = summary.split(/^## (?:中文|English)\s*$/mu);
  if (sections.length !== 3 || !summary.includes('## 中文') || !summary.includes('## English') ||
      !/\p{Script=Han}/u.test(sections[1] ?? '') || !/[a-zA-Z]/.test(sections[2] ?? '') || summary.includes('<!-- TODO')) {
    throw new Error('Complete both editorial sections in Chinese and English');
  }
}

function main(args: string[]) {
  const [tag = '', revision = '', directory = '', mode = ''] = args;
  const summaryTag = tag.replace(/-rc\.[1-9]\d*$/u, '');
  if (!/^v\d+\.\d+\.\d+$/.test(summaryTag)) throw new Error('Expected a version tag or numbered release candidate');
  const summary = readFileSync(`docs/releases/${summaryTag}.md`, 'utf8').trim();
  checkSummary(summary);
  if (revision === '--check-summary' && args.length === 2) return;
  const preview = mode === '--preview';
  const repo = process.env.GITHUB_REPOSITORY;
  if (!repo || !/^[a-f0-9]{40}$/.test(revision) || !directory || args.length !== (preview ? 4 : 3)) {
    throw new Error('Expected GITHUB_REPOSITORY, a version tag, revision and release asset directory');
  }
  if (run('git', 'rev-parse', '--is-shallow-repository') !== 'false' ||
      (!preview && run('git', 'rev-parse', `refs/tags/${tag}^{commit}`) !== revision) || run('git', 'rev-parse', 'HEAD') !== revision) {
    throw new Error('Release notes require full history checked out at the tagged revision');
  }
  const base = previousTag(tag, pages<Release>(repo, 'releases?per_page=100', '{tag_name,draft,prerelease}'));
  const commits = new Set(run('git', 'rev-list', base ? `refs/tags/${base}..${revision}` : revision).split('\n'));
  const pulls = pages<Pull>(repo, 'pulls?state=closed&sort=created&direction=asc&per_page=100',
    'select(.merged_at != null) | {number,title,merge_commit_sha}');
  const changes = renderChanges(repo, base, revision, commits, pulls, summary);
  const path = join(directory, 'RELEASE.md');
  const assets = readFileSync(path, 'utf8');
  const label = preview ? `# ${tag} 候选预览，尚未发布 / Candidate preview, not published\n\n` : '';
  const body = (index: string) => `${label}${summary}\n\n${index}\n\n${assets}\n`;
  writeFileSync(join(directory, 'PULL_REQUESTS.md'), changes.details, { flag: 'wx' });
  const digest = createHash('sha256').update(changes.details).digest('hex');
  appendFileSync(join(directory, 'SHA256SUMS'), `${digest}  PULL_REQUESTS.md\n`);
  const full = body(changes.index);
  writeFileSync(path, full.length <= 125000 ? full : body(changes.short));
  console.log(JSON.stringify({ tag, preview, base: base ?? null, revision, merged_pr_count: changes.count }));
  if (preview) console.log(label + summary);
}

if (import.meta.main) main(process.argv.slice(2));
