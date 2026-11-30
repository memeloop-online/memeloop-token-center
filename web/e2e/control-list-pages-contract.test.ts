import assert from 'node:assert/strict';
import test from 'node:test';
import { controlListPages, loadAllControlPages } from '../src/controlListPages.js';

type Row = { id?: string; service_id?: string; external_id?: string; created_at?: number };
const families = [
  { resource: 'tenants', key: 'external_id', ascending: true },
  { resource: 'service-tokens', key: 'service_id', ascending: false },
  { resource: 'upstreams', key: 'id', ascending: false },
  { resource: 'model-routes', key: 'id', ascending: false },
] as const;

for (const family of families) {
  test(`${family.resource} complete reads traverse 100+100+56 with the public cursor and original scope`, async () => {
    const rows: Row[] = Array.from({ length: 256 }, (_, index) => ({
      [family.key]: `${family.ascending ? index : 256 - index}`.padStart(6, '0'),
      ...(family.ascending ? {} : { created_at: 42 }),
    }));
    const controller = new AbortController();
    const paths: string[] = [];
    const path = `/internal/v1/${family.resource}?search=synthetic%20%26%25${family.ascending ? '' : '&tenant_external_id=tenant-a'}`;
    const result = await loadAllControlPages(path, controller.signal, async (pagePath, signal) => {
      assert.equal(signal, controller.signal);
      paths.push(pagePath);
      const query = new URL(pagePath, 'https://fixture.invalid').searchParams;
      assert.equal(query.get('limit'), '100');
      assert.equal(query.get('search'), 'synthetic &%');
      assert.equal(query.get('tenant_external_id'), family.ascending ? null : 'tenant-a');
      const cursor = query.get(family.ascending ? 'after_external_id' : 'before_id');
      const start = cursor === null ? 0 : rows.findIndex(row => row[family.key] === cursor) + 1;
      if (cursor !== null && !family.ascending) assert.equal(query.get('before_created_at'), '42');
      return rows.slice(start, start + 100);
    }, 'incomplete control list');
    assert.equal(paths.length, 3);
    assert.deepEqual(result, rows);
    assert.equal(new Set(result.map(row => row[family.key])).size, 256);
  });
}

test('an exact multiple follows the final full page to an empty page for all four resources', async () => {
  for (const family of families) {
    const rows = Array.from({ length: 200 }, (_, index) => ({
      [family.key]: String(family.ascending ? index : 200 - index).padStart(6, '0'),
      ...(family.ascending ? {} : { created_at: 42 }),
    }));
    let calls = 0;
    const result = await loadAllControlPages(`/internal/v1/${family.resource}`, new AbortController().signal, async () => {
      const start = calls++ * 100;
      return rows.slice(start, start + 100);
    }, 'incomplete');
    assert.deepEqual(result, rows);
    assert.equal(calls, 3);
  }
});

test('keysets reject repeated boundary rows, malformed rows and non-monotone UUID pages', async () => {
  for (const family of families) {
    const page = Array.from({ length: 100 }, (_, index) => ({
      [family.key]: String(family.ascending ? index : 100 - index).padStart(6, '0'),
      ...(family.ascending ? {} : { created_at: 42 }),
    }));
    let calls = 0;
    await assert.rejects(loadAllControlPages(`/internal/v1/${family.resource}`, new AbortController().signal,
      async () => ++calls === 1 ? page : [page.at(-1)!], 'incomplete'), /incomplete/);
    assert.equal(calls, 2);
    if (!family.ascending) await assert.rejects(loadAllControlPages(`/internal/v1/${family.resource}`, new AbortController().signal,
      async () => [page[1]!, page[0]!], 'incomplete'), /incomplete/);
    await assert.rejects(loadAllControlPages(`/internal/v1/${family.resource}`, new AbortController().signal,
      async () => [{}], 'incomplete'), /incomplete/);
  }
});

test('complete reads reject page failures and cancellation instead of returning partial success', async () => {
  const page = Array.from({ length: 100 }, (_, index) => ({ service_id: String(100 - index).padStart(6, '0'), created_at: 42 }));
  let calls = 0;
  await assert.rejects(loadAllControlPages('/internal/v1/service-tokens', new AbortController().signal, async () => {
    if (++calls === 1) return page;
    throw new Error('later page unavailable');
  }, 'incomplete'), /later page unavailable/);
  assert.equal(calls, 2);
  const controller = new AbortController();
  calls = 0;
  await assert.rejects(loadAllControlPages('/internal/v1/service-tokens', controller.signal, async () => {
    calls += 1;
    controller.abort();
    return page;
  }, 'incomplete'), { name: 'AbortError' });
  assert.equal(calls, 1);
});

test('a page visitor can stop at the first page without requesting a complete directory', async () => {
  let calls = 0;
  for await (const page of controlListPages('/internal/v1/tenants', new AbortController().signal, async () => {
    calls += 1;
    return Array.from({ length: 100 }, (_, index) => ({ external_id: String(index).padStart(3, '0') }));
  }, 'incomplete')) {
    assert.equal(page.length, 100);
    break;
  }
  assert.equal(calls, 1);
});


test('tenant cursors preserve database locale order while rejecting any repeated identity or starting anchor', async () => {
  const first = Array.from({ length: 100 }, (_, index) => ({ external_id: `a${String(index).padStart(3, '0')}` }));
  const last = [{ external_id: 'B' }, { external_id: 'é' }, { external_id: 'Z' }];
  let calls = 0;
  const result = await loadAllControlPages('/internal/v1/tenants', new AbortController().signal, async path => {
    calls += 1;
    if (calls === 1) return first;
    assert.equal(new URL(path, 'https://fixture.invalid').searchParams.get('after_external_id'), 'a099');
    return last;
  }, 'incomplete');
  assert.deepEqual(result, [...first, ...last], 'valid server locale order is not JavaScript or UTF-8 order');
  assert.equal(calls, 2);
  calls = 0;
  await assert.rejects(loadAllControlPages('/internal/v1/tenants', new AbortController().signal,
    async () => ++calls === 1 ? first : [first[0]!], 'incomplete'), /incomplete/);
  assert.equal(calls, 2, 'a cycle is rejected even when it repeats an earlier row rather than the last cursor');
  await assert.rejects(loadAllControlPages('/internal/v1/tenants?after_external_id=seed', new AbortController().signal,
    async () => [{ external_id: 'seed' }], 'incomplete'), /incomplete/);
});
