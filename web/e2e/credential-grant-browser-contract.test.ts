import assert from 'node:assert/strict';
import test from 'node:test';
import { useBrowserFixture } from './support/fixture-origin.js';

const fixture = useBrowserFixture('operator-credential-workspace');

test('lost credit receipts replay only the unresolved action in the same credential workspace', { timeout: 60_000 }, async context => {
  const { browser, origin } = fixture();
  if (!browser) return context.skip('Chromium runtime required');
  const page = await browser.newPage();
  try {
    await page.clock.install();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`${origin}/e2e/fixtures/operator-credential-workspace.html?scenario=client-form&retry-grant&multiple-policies&switch-tenant`);
    const form = page.locator('.create-journey');
    const amount = form.getByRole('textbox', { name: /Grant amount/ });
    const source = form.getByRole('textbox', { name: 'Grant source' });
    const submit = form.getByRole('button', { name: 'Confirm grant', exact: true });
    const unknown = form.getByText(/Could not confirm whether credit was granted/);
    const success = page.getByText('Credit granted', { exact: true });
    const attempts = () => page.evaluate(() => window.creditAttempts ?? []);
    const open = async (alias = 'Research workspace') => {
      await page.getByRole('group', { name: alias, exact: true }).getByRole('button', { name: 'Grant credit' }).click();
      assert.equal(await amount.inputValue(), '');
      assert.equal(await source.inputValue(), '');
    };
    const send = async (mode: 'lost' | 'mismatch' | 'empty' | 'late' | 'ok', value = '2', reason = 'campaign') => {
      const before = (await attempts()).length;
      await amount.fill(value);
      await source.fill(reason);
      await page.evaluate(reply => { document.documentElement.dataset.grantReply = reply; }, mode);
      await submit.click();
      await page.getByRole('dialog').getByRole('button', { name: 'Confirm and continue' }).click();
      await page.waitForFunction(n => window.creditAttempts?.length === n + 1, before);
      if (mode === 'late') await form.locator('button:disabled').filter({ hasText: 'Confirm grant' }).waitFor();
      else if (mode === 'ok') await success.waitFor();
      else {
        await unknown.waitFor();
        assert.equal(await success.count(), 0);
        assert.equal(await amount.inputValue(), value);
        assert.equal(await source.inputValue(), reason);
      }
    };

    await open();
    await send('lost', '2.00', ' campaign ');
    await submit.click();
    await page.getByRole('dialog').getByRole('button', { name: 'Cancel', exact: true }).click();
    assert.equal((await attempts()).length, 1, 'no automatic retry or write on cancellation');
    await send('mismatch', '3');
    await send('empty', '2', 'other source');
    await form.locator(':scope > .journey-heading [data-workspace-toggle]').click();
    await open('Other workspace');
    await send('ok');
    await open();
    await send('ok');
    await open();
    await send('ok');
    const writes = await attempts();
    assert.equal(writes.length, 6);
    assert(writes.every(w => w.key));
    assert.equal(new Set(writes.slice(0, 4).map(w => w.key)).size, 4, 'amount, source and target changes are independent');
    assert.equal(writes[3].path, '/internal/v1/accounts/account-key-other/grants');
    assert.equal(writes[4].path, '/internal/v1/accounts/account-key-form/grants');
    assert.equal(writes[0].key, writes[4].key, 'returning to the unresolved action after another successful grant replays it');
    assert.notEqual(writes[4].key, writes[5].key, 'confirmed credit does not absorb the next intentional grant');
    assert.deepEqual(writes.map(w => w.credited), [true, true, true, true, false, true]);

    await open();
    await send('late', '3');
    await page.clock.fastForward(15_000);
    await unknown.waitFor();
    assert.equal((await attempts()).length, 7, 'timeout never replays a POST automatically');
    await page.evaluate(() => window.releaseCredit());
    await send('ok', '3');
    const timed = await attempts();
    assert.equal(timed[6].key, writes[1].key);
    assert.equal(timed[7].key, writes[1].key);
    assert(!timed[6].credited && !timed[7].credited);

    await open();
    await send('late', '2', 'other source');
    assert.equal((await attempts())[8].key, writes[2].key);
    const change = page.getByRole('button', { name: 'Switch tenant' });
    await change.click();
    await page.getByText('Tenant tenant-b', { exact: true }).waitFor();
    await change.click();
    await page.getByText('Tenant tenant-a', { exact: true }).waitFor();
    await open();
    await amount.fill('7');
    await page.evaluate(() => window.releaseCredit());
    await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => resolve())));
    assert.equal(await amount.inputValue(), '7', 'a late ABA response cannot close the replacement form');
    assert.equal(await success.count(), 0);
    await send('ok', '2', 'other source');
    const switched = await attempts();
    assert.equal(switched.length, 10);
    assert.notEqual(switched[9].key, writes[2].key, 'tenant changes discard the previous workspace identity');
  } finally { await page.close(); }
});
