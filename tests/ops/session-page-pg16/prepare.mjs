// Disposable runner only. One test binary, two original builders, one database.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';

const git = (...args) => execFileSync('git', args, { encoding: 'utf8' }).trimEnd();
const before = 'b55c8058dffa7d4f7988df647fdef21ce56e6ff2';
const after = 'a628d4c11771dbb868318bd992b3dfa8eb59414f';
const path = 'src/db/requests/queries.rs';
assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/session-page-pg16-1230');
assert.equal(process.env.GITHUB_EVENT_NAME, 'workflow_dispatch');
assert.equal(process.env.LAB_RUNNER, 'github-hosted');
assert.equal(git('rev-parse', 'HEAD'), process.env.GITHUB_SHA);
assert.equal(git('rev-parse', 'HEAD^'), after);
assert.equal(git('rev-parse', 'HEAD^^'), before);
assert.equal(git('diff', '--name-only', before, after), `src/db/requests/list_plan_tests.rs\n${path}`);
assert.equal(git('diff', '--name-only', after, '--', 'src', 'migrations', 'Cargo.toml', 'Cargo.lock'), '');
const old = git('show', `${before}:${path}`);
const current = git('show', `${after}:${path}`);
const split = source => {
  const parts = source.split(/(?=^fn (?:build_request_list_query|operational_terminal_view)\()/m);
  assert.equal(parts.length, 3);
  return parts;
};
const [prefix, original, suffix] = split(old);
const [head, candidate, tail] = split(current);
assert.equal(prefix, head);
assert.equal(suffix, tail);
const dispatch = '    build_request_list_query_for_history(scope, filter, None)';
const capture = '        let rows = self.fetch_request_rows(query).await?;\n        self.request_rows_with_egress(rows).await';
assert.equal(candidate.split(dispatch).length, 2);
assert.equal(head.split(capture).length, 2);
const instrumented = head.replace(capture, () => `
        #[cfg(test)]
        let sample = PortableRequestListQuery { statement: query.statement.clone(), binds: query.binds.clone() };
        let rows = self.fetch_request_rows(query).await?;
        #[cfg(test)]
        page_lab::record(sample, rows.len());
        self.request_rows_with_egress(rows).await`) +
  candidate.replace(dispatch, () => `
    #[cfg(test)]
    if page_lab::baseline() { return page_parent::build_request_list_query(scope, filter); }
${dispatch}`) + tail;
writeFileSync(path, `${instrumented}
#[cfg(test)]
mod page_parent {
    use super::*;
    pub(super) ${original}
}
#[cfg(test)]
mod page_lab {
${readFileSync(new URL('compare.rs', import.meta.url), 'utf8')}
}
`);
console.log('Bound list comparison:', before, after);
