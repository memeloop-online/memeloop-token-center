import assert from 'node:assert/strict';
import type { Locator } from 'playwright';
import { eventually } from './runtime.js';

/** Read an off-window record through the table's real keyboard navigation. */
export async function revealWindowedTableRow(table: Locator, target: Locator): Promise<void> {
  await eventually(async () => assert.equal(await table.evaluate(element =>
    element.closest('[aria-busy]')?.getAttribute('aria-busy') !== 'true'), true), 30_000);
  const show = async () => {
    // Measurement or sorting can evict a resident row between a count and
    // Playwright's stability check. Resolve and scroll in one browser turn.
    const found = await target.evaluateAll(rows => {
      if (rows.length > 1) throw new Error('Ambiguous windowed table row');
      if (!rows.length) return false;
      rows[0].scrollIntoView({ block: 'nearest', inline: 'nearest' });
      return true;
    });
    return found && await target.isVisible();
  };
  if (await show()) return;
  const first = table.locator('tbody tr[data-window-key]').first();
  await first.focus();
  const lastIndex = Number(await table.getAttribute('aria-rowcount'));
  assert.ok(Number.isSafeInteger(lastIndex) && lastIndex > 1, 'the loaded table exposes its logical row count');
  const move = async (key: string, index: number) => {
    await table.locator('tbody tr[data-window-key]:focus').press(key);
    await table.locator(`tbody tr[aria-rowindex="${index}"]:focus`).waitFor();
  };
  await move('End', lastIndex);
  if (await show()) return;
  await move('Home', 2);
  for (let index = 2; index <= lastIndex; index++) {
    if (await show()) return;
    if (index < lastIndex) await move('ArrowDown', index + 1);
  }
  assert.fail('the requested record is absent from the complete loaded table');
}

/** Read the complete logical column, rather than comparing changing resident rows. */
export async function readWindowedTableColumn(table: Locator, selector: string): Promise<string[]> {
  await eventually(async () => assert.equal(await table.evaluate(element =>
    element.closest('[aria-busy]')?.getAttribute('aria-busy') !== 'true'), true), 30_000);
  const count = Number(await table.getAttribute('aria-rowcount')) - 1;
  assert.ok(Number.isSafeInteger(count) && count > 0);
  const focused = table.locator('tbody tr[data-window-key]:focus');
  await table.locator('tbody tr[data-window-key]').first().focus();
  await focused.press('Home');
  await table.locator('tbody tr[aria-rowindex="2"]:focus').waitFor();
  const values: string[] = [];
  for (let index = 2; index <= count + 1; index++) {
    const row = table.locator(`tbody tr[aria-rowindex="${index}"]:focus`);
    await row.waitFor();
    const value = await row.locator(selector).textContent();
    assert.equal(typeof value, 'string', 'each logical record exposes the requested column');
    values.push(value!);
    if (index <= count) await row.press('ArrowDown');
  }
  return values;
}

/** Preserve full request-count assertions without counting spacers or only resident rows. */
export async function assertWindowedRequestCount(table: Locator, count: number): Promise<string[]> {
  // A replacement query unmounts its old table while loading. Resolve the
  // locator again on every observation instead of polling a detached node.
  await eventually(async () => assert.equal(await table.getAttribute('aria-rowcount'), String(count + 1)), 30_000);
  const ids = await readWindowedTableColumn(table, '.request-id-control.compact code');
  assert.equal(ids.length, count);
  assert.ok(ids.every(id => id.length > 0), 'each request ID is nonempty');
  assert.equal(new Set(ids).size, count, 'every loaded request has a distinct readable ID');
  return ids;
}
