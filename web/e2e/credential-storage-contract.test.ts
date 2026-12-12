import assert from 'node:assert/strict';
import test from 'node:test';

import {
  clearRememberedCredential,
  clearLegacyOperatorCredential,
  readRememberedCredential,
  readRememberedOperatorTenant,
  rememberCredential,
  rememberOperatorTenant,
} from '../src/credentialStorage.js';

class MemoryStorage {
  private readonly values = new Map<string, string>();
  get length() { return this.values.size; }
  clear() { this.values.clear(); }
  getItem(key: string) { return this.values.get(key) ?? null; }
  key(index: number) { return [...this.values.keys()][index] ?? null; }
  removeItem(key: string) { this.values.delete(key); }
  setItem(key: string, value: string) { this.values.set(key, value); }
}

test('retired operator secrets are removed without reading them or changing portal credentials', () => {
  const storage = new MemoryStorage() as Storage;
  storage.setItem('mtc.operator.service-credential.v1', 'synthetic-retired-secret');
  storage.setItem('mtc.operator.login-cycle.v1', 'synthetic-retired-cycle');
  rememberCredential('self', '  mtk_client  ', storage);
  clearLegacyOperatorCredential(storage);
  assert.equal(storage.getItem('mtc.operator.service-credential.v1'), null);
  assert.equal(storage.getItem('mtc.operator.login-cycle.v1'), null);
  assert.equal(readRememberedCredential('self', storage), 'mtk_client');
  const unreadable = { getItem() { throw new Error('must not read'); }, removeItem() {} } as unknown as Storage;
  assert.doesNotThrow(() => clearLegacyOperatorCredential(unreadable));
  clearRememberedCredential('self', storage);
  assert.equal(readRememberedCredential('self', storage), '');
});

test('operator tenant selection persists without coupling it to the credential value', () => {
  const storage = new MemoryStorage() as Storage;
  rememberOperatorTenant('  default  ', storage);
  assert.equal(readRememberedOperatorTenant(storage), 'default');

  rememberOperatorTenant('', storage);
  assert.equal(readRememberedOperatorTenant(storage), '');
});

test('empty values and unavailable storage never break login state', () => {
  const storage = new MemoryStorage() as Storage;
  rememberCredential('self', '   ', storage);
  assert.equal(storage.length, 0);

  const blocked = {
    getItem() { throw new Error('blocked'); },
    setItem() { throw new Error('blocked'); },
    removeItem() { throw new Error('blocked'); },
  } as unknown as Storage;
  assert.equal(readRememberedCredential('self', blocked), '');
  assert.doesNotThrow(() => rememberCredential('self', 'mtk_client', blocked));
  assert.doesNotThrow(() => clearRememberedCredential('self', blocked));
  assert.doesNotThrow(() => rememberOperatorTenant('default', blocked));
  assert.equal(readRememberedOperatorTenant(blocked), '');
});
