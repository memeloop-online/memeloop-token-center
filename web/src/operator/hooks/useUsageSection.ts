import { useEffect, useReducer, useRef, useState } from 'react';
import { api } from '../../api';
import type { OperatorUsageAnalysis } from '../../types';

export type UsageSection = 'overview' | 'trends' | 'dimensions' | 'sessions' | 'heatmap' | 'output_rate';
type SectionState = { status: 'loading' } | { status: 'ready'; value: OperatorUsageAnalysis } | { status: 'error'; message: string };

/** Cache only the current credential, tenant, exact period and refresh scope. */
export function useUsageSection(scope: object, token: string, query: string | undefined, section: UsageSection | undefined, fallback: string) {
  const cache = useRef({ scope, values: new Map<UsageSection, OperatorUsageAnalysis>() });
  if (cache.current.scope !== scope) cache.current = { scope, values: new Map() };
  const current = cache.current;
  const [remote, setRemote] = useState<{ scope: object; section: UsageSection; state: SectionState }>();
  const [revision, retry] = useReducer((value: number) => value + 1, 0);
  const fallbackRef = useRef(fallback);
  fallbackRef.current = fallback;

  useEffect(() => {
    if (!token.trim() || !query || !section || current.values.has(section)) return;
    const controller = new AbortController();
    setRemote({ scope, section, state: { status: 'loading' } });
    void api<OperatorUsageAnalysis>(`/internal/v1/usage-analysis${query}&projection=${section}`, token.trim(), { signal: controller.signal })
      .then((value) => {
        if (controller.signal.aborted || cache.current !== current) return;
        current.values.set(section, value);
        setRemote({ scope, section, state: { status: 'ready', value } });
      })
      .catch((reason: unknown) => {
        if (!controller.signal.aborted && cache.current === current) setRemote({ scope, section, state: { status: 'error', message: reason instanceof Error ? reason.message : fallbackRef.current } });
      });
    return () => controller.abort();
  }, [scope, token, query, section, current, revision]);

  const cached = section ? current.values.get(section) : undefined;
  const state: SectionState | undefined = !section || !token.trim() ? undefined
    : cached ? { status: 'ready', value: cached }
      : remote?.scope === scope && remote.section === section ? remote.state : { status: 'loading' };
  return { state, retry: () => { if (section) current.values.delete(section); retry(); } };
}
