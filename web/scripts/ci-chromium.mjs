import { execFileSync } from 'node:child_process';
import { appendFileSync, existsSync, readFileSync } from 'node:fs';
import { dirname, join, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

export function browserCache(executable, browsers, exists) {
  const directories = ['chromium', 'chromium-headless-shell', 'ffmpeg'].map(name => {
    const revision = browsers.find(browser => browser.name === name)?.revision;
    if (!/^\d+$/.test(revision)) throw new Error(`Missing Playwright revision for ${name}`);
    return `${name.replaceAll('-', '_')}-${revision}`;
  });
  // Respect Playwright's registry root without caching its .links or other browsers.
  const index = executable.lastIndexOf(`${sep}${directories[0]}${sep}`);
  if (index < 0) throw new Error('Chromium executable does not match its locked revision');
  const paths = directories.map(directory => join(executable.slice(0, index + 1), directory));
  return { paths, complete: paths.every(path => exists(join(path, 'INSTALLATION_COMPLETE'))) };
}

export async function locate() {
  const { chromium } = await import('playwright');
  const core = fileURLToPath(import.meta.resolve('playwright-core/package.json'));
  const { version } = JSON.parse(readFileSync(core, 'utf8'));
  const { browsers } = JSON.parse(readFileSync(join(dirname(core), 'browsers.json'), 'utf8'));
  const { paths, complete } = browserCache(chromium.executablePath(), browsers, existsSync);
  appendFileSync(process.env.GITHUB_OUTPUT,
    `version=${version}\ncomplete=${complete}\npaths<<EOF\n${paths.join('\n')}\nEOF\n`);
}

export function install(runner, execute = execFileSync) {
  const dependencies = runner === 'self-hosted' ? [] : ['--with-deps'];
  execute('npx', ['--no-install', 'playwright', 'install', ...dependencies, 'chromium'], { stdio: 'inherit' });
}
