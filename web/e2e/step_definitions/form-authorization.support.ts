import type { Locator } from 'playwright';

export async function waitForIndividualAuthorization(editor: Locator, kind: 'credential' | 'model') {
  await editor.getByRole('combobox', { name: kind === 'credential' ? '授权给具体凭据' : '单独授权的中转模型', exact: true }).waitFor({ state: 'visible' });
}
