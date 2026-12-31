import assert from 'node:assert/strict';
import test from 'node:test';
import { formatCompactCurrency, formatMetricDisplay } from '../src/format.js';

test('large balances remain finite and retain exact decimal precision', () => {
  const value = '9223372036691.748787';
  assert.deepEqual(formatCompactCurrency(value, 'USD', 'zh-CN'), { text: '9.22万亿 USD', title: 'US$9,223,372,036,691.748787' });
  assert.equal(formatCompactCurrency('100000000', 'USD', 'zh-CN').text, '1亿 USD');
  assert.equal(formatCompactCurrency('0.000001', 'USD', 'en').title, '$0.000001');
  assert.equal(formatCompactCurrency(undefined, 'USD', 'en').text, '—');
  assert.equal(formatMetricDisplay(4294967295, 'zh-CN').text, '42.95亿');
});
