import assert from 'node:assert/strict';
import type { Locator } from 'playwright';

/** Read an off-window record through the table's real keyboard navigation. */
export async function revealWindowedTableRow(table: Locator, target: Locator): Promise<void> {
  const element = await table.elementHandle();
  assert.ok(element);
  await table.page().waitForFunction(element => element.closest('[aria-busy]')?.getAttribute('aria-busy') !== 'true', element);
  const show = async () => {
    if (!await target.count()) return false;
    await target.scrollIntoViewIfNeeded();
    await target.waitFor({ state: 'visible' });
    return true;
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
