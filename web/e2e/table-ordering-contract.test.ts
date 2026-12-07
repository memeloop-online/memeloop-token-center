import assert from 'node:assert/strict';
import test from 'node:test';
import { compareTableEntries } from '../src/tables/useTableRows.js';

const first = '00000000-0000-4000-8000-a001b0000000';
const second = '00000000-0000-4000-8000-a01b00000000';

test('equal table values retain exact identity order across locale-equivalent IDs and reversed refreshes', () => {
  for (const locale of ['en', 'zh-CN']) {
    const collator = new Intl.Collator(locale, { numeric: true, sensitivity: 'base' });
    assert.notEqual(first, second);
    assert.equal(collator.compare(first, second), 0, 'distinct UUIDs exercise the locale tie');
    for (const direction of ['ascending', 'descending'] as const) {
      for (const keys of [[first, second], [second, first]]) {
        const entries = keys.map(key => ({ key, value: 3 }));
        entries.sort((left, right) => compareTableEntries(left, right, direction, collator));
        assert.deepEqual(entries.map(entry => entry.key), [first, second]);
      }
    }
  }
});

test('table ordering keeps numeric zero ahead of missing values in both directions', () => {
  const collator = new Intl.Collator('en', { numeric: true, sensitivity: 'base' });
  const entries = [{ key: 'missing', value: undefined }, { key: 'zero', value: 0 },
    { key: 'invalid', value: NaN }, { key: 'positive', value: 3 }];
  for (const direction of ['ascending', 'descending'] as const) {
    const ordered = [...entries].sort((left, right) => compareTableEntries(left, right, direction, collator));
    assert.deepEqual(ordered.map(entry => entry.key), direction === 'ascending'
      ? ['zero', 'positive', 'invalid', 'missing'] : ['positive', 'zero', 'invalid', 'missing']);
  }
});
