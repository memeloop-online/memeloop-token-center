import assert from 'node:assert/strict';
import test from 'node:test';

import { formatElapsedTime } from '../src/format.js';
import { analyticsAge } from '../src/operator/analyticsPresentation.js';

test('monitoring formats elapsed time and relative age in both locales', () => {
  assert.equal(formatElapsedTime(5_534_801, 'en'), '1h 32m 14s');
  assert.equal(formatElapsedTime(5_534_801, 'zh-CN'), '1小时32分14秒');
  assert.equal(formatElapsedTime(999, 'en'), '0h 0m 0s');
  assert.equal(analyticsAge(8_000, 'zh-CN'), '8秒前');
  assert.equal(analyticsAge(5_534_801, 'en'), '1 hr. ago');
});
