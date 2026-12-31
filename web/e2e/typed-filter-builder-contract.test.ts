import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeTypedFilterAst } from '../src/operator/typedFilterContract.js';
import { rememberRequestFilterReload } from '../src/operator/requestFilterReload.js';

test('a failed snapshot write removes the previous applied filter', () => {
  const original = Object.getOwnPropertyDescriptor(globalThis, 'window');
  const values = new Map<string, string>();
  let blocked = false;
  Object.defineProperty(globalThis, 'window', { configurable: true, value: {
    sessionStorage: {
      setItem: (key: string, value: string) => { if (blocked) throw new Error('synthetic quota exceeded'); values.set(key, value); },
      removeItem: (key: string) => { values.delete(key); },
    },
  } });
  try {
    const ast = decodeTypedFilterAst({ logical_operator: 'and', conditions: [{ field: 'model', operator: 'equals', value: { type: 'model', value: 'synthetic-model' } }] });
    assert.ok(ast);
    rememberRequestFilterReload({ cycle: 'synthetic-cycle', tenant: 'synthetic-tenant', ast });
    assert.equal(values.size, 1);
    blocked = true;
    rememberRequestFilterReload({ cycle: 'synthetic-cycle', tenant: 'synthetic-tenant', ast: {
      logical_operator: 'and', conditions: [{ field: 'model', operator: 'equals', value: { type: 'model', value: 'synthetic-replacement-model' } }],
    } });
    assert.equal(values.size, 0, 'a reload must not silently replay the old filter after a quota failure');
  } finally {
    if (original) Object.defineProperty(globalThis, 'window', original);
    else Reflect.deleteProperty(globalThis, 'window');
  }
});

test('reload AST decoding rejects a whole invalid filter without widening its conditions', () => {
  const range = { field: 'created_at', operator: 'between', value: { type: 'timestamp', value: 1000 }, upper: { type: 'timestamp', value: 2000 } };
  const valid = { logical_operator: 'and', conditions: [range, { field: 'model', operator: 'equals', value: { type: 'model', value: 'synthetic-model' } }] };
  assert.deepEqual(decodeTypedFilterAst(valid), valid);
  for (const invalid of [
    { ...range, field: 'unknown-field' },
    { ...range, operator: 'unknown-operator' },
    { ...range, upper: undefined },
    { ...range, upper: { type: 'text', value: '2000' } },
    { ...range, value: { type: 'timestamp', value: Infinity } },
    { field: 'status', operator: 'equals', value: { type: 'status', value: 'unknown' } },
  ]) {
    assert.equal(decodeTypedFilterAst({ logical_operator: 'and', conditions: [...valid.conditions, invalid] }), undefined);
  }
  assert.equal(decodeTypedFilterAst({ ...valid, logical_operator: 'or' }), undefined);
});
