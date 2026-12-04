from pathlib import Path
p = Path('web/e2e/step_definitions/session.steps.ts')
s = p.read_text()
anchors = {
 'baseline': '  observation.baselineSessionSummaryRequests = observation.sessionSummaryRequests.length;',
 'business-calls': '  const calls = [0, 1, 2, 3].map(sendCall);',
 'upstream-release': '    const released = await releaseSessionFixture();',
 'bounded-count-assertion': '  assert.ok(listRefreshes + summaryRefreshes >= 1 && listRefreshes + summaryRefreshes <= 6,',
}
for phase, anchor in anchors.items():
 assert s.count(anchor) == 1, phase
 marker = "  console.log('SESSION_AB_PHASE', JSON.stringify({phase:'%s', at:performance.now(), lists:observation.sessionListRequests.length, summaries:observation.sessionSummaryRequests.length}));\n" % phase
 s = s.replace(anchor, marker + anchor if phase != 'baseline' else anchor + '\n' + marker)
p.write_text(s)
