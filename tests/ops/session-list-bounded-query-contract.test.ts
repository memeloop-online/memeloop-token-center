import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

test('PostgreSQL returns the latest metadata directly from each indexed page lookup', async () => {
  const sql = await readFile(new URL('../../src/db/session_analytics.rs', import.meta.url), 'utf8');
  const history = sql.slice(sql.indexOf('const POSTGRES_RECENT_ACTIVITY:'), sql.indexOf('const SQLITE_RECENT_ACTIVITY:'));
  assert.match(history, /FROM seek_page recent\s+CROSS JOIN LATERAL/);
  assert.equal((history.match(/r\.created_at >= recent\.seek_at/g) ?? []).length, 2);
  assert.equal((history.match(/NOT EXISTS \(SELECT 1 FROM candidates\)/g) ?? []).length, 2);
  assert.equal((history.match(/r\.tenant_id = recent\.tenant_id/g) ?? []).length, 4);
  assert.equal((history.match(/a\.tenant_id = recent\.tenant_id/g) ?? []).length, 2);
  assert.equal((history.match(/r\.conversation_cluster_id >= recent\.session_id\s+AND r\.conversation_cluster_id <= recent\.session_id/g) ?? []).length, 2);
  assert.equal((history.match(/r\.key_id >= recent\.key_id AND r\.key_id <= recent\.key_id\s+AND r\.conversation_cluster_id IS NULL/g) ?? []).length, 2);
  assert.match(history, /ORDER BY r\.conversation_cluster_id, r\.created_at DESC, r\.id DESC LIMIT 1/);
  assert.doesNotMatch(history, /JOIN request_records|latest_ids/);
});

test('SQLite resolves IDs once per bounded page before fetching history rows', async () => {
  const sql = await readFile(new URL('../../src/db/session_analytics.rs', import.meta.url), 'utf8');
  const latestIdsStart = sql.indexOf('latest_ids AS MATERIALIZED');
  const recentActivity = sql.indexOf('recent_activity AS (', latestIdsStart);
  assert.ok(latestIdsStart > sql.indexOf('LIMIT $3'));
  assert.ok(recentActivity > latestIdsStart);
  const history = sql.slice(recentActivity, sql.indexOf('latest_activity AS ('));
  assert.equal((history.match(/FROM latest_ids recent/g) ?? []).length, 4);
  assert.doesNotMatch(history, /SELECT latest/);
  assert.match(sql.slice(latestIdsStart, recentActivity), /conversation_cluster_id IS NULL/);
});
