import assert from 'node:assert/strict';
import test from 'node:test';
import { TableRowHeights } from '../src/tables/TableRowHeights.js';

test('measured row heights preserve exact offsets and lookup boundaries across a large table', () => {
  const keys = Array.from({ length: 100_004 }, (_, index) => String(index));
  const known = new Map<string, number>();
  const rows = new TableRowHeights(keys, known);
  for (const [index, height] of [[0, 40], [49_999, 121], [100_003, 63]]) {
    assert.equal(rows.measure(index, height), true);
    known.set(keys[index], height);
  }
  assert.equal(rows.measure(49_999, 121), false);
  for (const index of [0, 1, 49_999, 50_000, 100_003]) {
    const offset = index * 80 + (index > 0 ? -40 : 0) + (index > 49_999 ? 41 : 0);
    assert.equal(rows.offset(index), offset);
    assert.equal(rows.indexAt(offset), index);
    assert.equal(rows.indexAt(offset + rows.height(index) - 0.01), index);
    if (index) assert.equal(rows.indexAt(offset - 0.01), index - 1);
  }
  assert.equal(rows.offset(keys.length), keys.length * 80 - 40 + 41 - 17);
  assert.equal(rows.indexAt(rows.offset(keys.length)), keys.length - 1);
  const reordered = new TableRowHeights(['100003', '0', '49999'], known);
  assert.equal(reordered.offset(1), 63);
  assert.equal(reordered.offset(2), 103);
  assert.equal(reordered.offset(3), 224);
  assert.equal(new TableRowHeights([], known).offset(0), 0);
});
