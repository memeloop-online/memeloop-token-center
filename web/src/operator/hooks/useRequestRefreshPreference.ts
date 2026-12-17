import { useEffect, useState } from 'react';
import { defaultRequestRefreshInterval, requestRefreshPreference, requestRefreshPreferenceKey } from '../traffic/requestRefresh.js';

export function useRequestRefreshPreference(key = requestRefreshPreferenceKey, fallback = defaultRequestRefreshInterval) {
  const [intervalMs, setInterval] = useState(() => {
    try { return requestRefreshPreference(localStorage.getItem(key), fallback); }
    catch { return fallback; }
  });
  const [paused, setPaused] = useState(() => document.hidden);
  useEffect(() => {
    const visibility = () => setPaused(document.hidden);
    const storage = (event: StorageEvent) => {
      if (event.key === key) setInterval(requestRefreshPreference(event.newValue, fallback));
    };
    document.addEventListener('visibilitychange', visibility);
    window.addEventListener('storage', storage);
    return () => { document.removeEventListener('visibilitychange', visibility); window.removeEventListener('storage', storage); };
  }, [key, fallback]);
  function onIntervalChange(value: number) {
    const next = requestRefreshPreference(String(value), fallback);
    setInterval(next);
    try { localStorage.setItem(key, String(next)); } catch { /* Preference remains usable in private storage contexts. */ }
  }
  return { intervalMs, onIntervalChange, paused };
}
