type PreferenceKey = 'mtc-locale' | 'mtc-theme' | 'mtc-sidebar-collapsed';

// Keep unsaved choices usable for this page when storage is blocked or full.
const unsaved = new Map<PreferenceKey, string | null>();

export function readPreference(key: PreferenceKey): string | null {
  if (unsaved.has(key)) return unsaved.get(key) ?? null;
  try { return localStorage.getItem(key); }
  catch { return null; }
}

export function writePreference(key: PreferenceKey, value: string | null) {
  try {
    if (value === null) localStorage.removeItem(key);
    else localStorage.setItem(key, value);
    unsaved.delete(key);
  } catch {
    unsaved.set(key, value);
  }
}
