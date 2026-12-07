import { useEffect, useState } from 'react';
import { apiRead } from '../api';
import { useOperatorResource } from './hooks/useOperatorResource';
import { indexModelRequestCounts, modelRequestDay, type ModelRequestCounts } from './routeModelRequests';

/** One scoped batch, independent from the route directory's first paint. */
export function useRouteModelRequests(token: string, tenant: string, fallback: string) {
  const [day, setDay] = useState(modelRequestDay);
  useEffect(() => {
    const updateDay = () => {
      const next = modelRequestDay();
      setDay(current => current.from === next.from && current.to === next.to ? current : next);
    };
    const timer = window.setTimeout(updateDay, Math.max(0, day.to + 1 - Date.now()));
    window.addEventListener('focus', updateDay);
    document.addEventListener('visibilitychange', updateDay);
    return () => {
      window.clearTimeout(timer);
      window.removeEventListener('focus', updateDay);
      document.removeEventListener('visibilitychange', updateDay);
    };
  }, [day]);
  const resource = useOperatorResource(Boolean(token), `${token}\0${tenant}\0${day.from}\0${day.to}`, async signal => {
    const query = new URLSearchParams({ from_created_at: String(day.from), to_created_at: String(day.to) });
    if (tenant) query.set('tenant_external_id', tenant);
    const response = await apiRead<ModelRequestCounts>(`/internal/v1/stats/model-requests?${query}`, token, { signal, attempts: 1 });
    return indexModelRequestCounts(response, tenant, day);
  }, fallback);
  return { day, state: resource.state, reload: resource.reload };
}
