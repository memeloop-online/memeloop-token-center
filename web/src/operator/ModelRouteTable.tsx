import { Button, Notice } from '../design-system';
import { useMemo, useState, type ReactNode } from 'react';
import { useI18n } from '../i18n';
import { formatNumber } from '../format';
import { WindowedTableBody } from '../tables/WindowedTableBody';
import { TableColumnHeader } from '../tables/TableColumnHeader';
import { useTableRows, type TableColumn } from '../tables/useTableRows';
import type { GroupView, ModelRouteView, ProviderType, UpstreamAccount } from '../types';
import { tenantDisplayName } from '../tenantDisplayName';
import { RouteListSource } from './RouteListSource';
import { routeSourceIndex } from './routeSourceIndex';
import { routeModelRequestCount } from './routeModelRequests';
import { useRouteModelRequests } from './useRouteModelRequests';
import { displayTimeZone } from '../charts/displayTimeZone';

type Summary = { id: string; members: ModelRouteView[]; open: boolean };
const routeKey = (route: ModelRouteView | Summary) => route.id;
const upstreamNames = (route: ModelRouteView) =>
  [...new Set([route.upstream_model, ...Object.values(route.upstream_models_by_account ?? {})])].join(' · ');

/** Column interaction stays inside the table, independent from the route/group editors. */
export function ModelRouteTable({ token, routes, tenant, upstreams, providers, providerGroups, routeGroups, focusRouteId, busy, canManage, onEdit, onToggle, onArchive, actions }: {
  token: string; routes: ModelRouteView[]; tenant: string; upstreams: UpstreamAccount[]; providers: ProviderType[];
  providerGroups: GroupView[]; routeGroups: GroupView[]; focusRouteId: string; busy: string;
  canManage: (route: ModelRouteView) => boolean; onEdit: (route: ModelRouteView) => void;
  onToggle: (route: ModelRouteView, enabled: boolean) => void; onArchive: (route: ModelRouteView) => void;
  actions?: (route: ModelRouteView) => ReactNode;
}) {
  const { t, locale } = useI18n();
  const todayLabel = locale === 'zh-CN' ? '今日模型调用量' : 'Today’s model requests';
  const todayHint = locale === 'zh-CN'
    ? `按 ${displayTimeZone()} 当地日期统计原始准入模型；同模型路由共享模型合计，并非单路由调用量。— 表示尚无完整统计。`
    : `Native admission model totals for the local day in ${displayTimeZone()}; routes for the same model share its total, not a route-specific count. — means complete counts are unavailable.`;
  const today = useRouteModelRequests(token, tenant, t('common.requestFailed'));
  const todayIndex = today.state.kind === 'ready' ? today.state.value : undefined;
  const countHint = todayHint + (todayIndex?.asOf != null
    ? ` ${locale === 'zh-CN' ? '统计快照' : 'Snapshot'}: ${new Date(todayIndex.asOf).toLocaleString(locale)}` : '');
  const sourceIndex = useMemo(() => routeSourceIndex(upstreams, providerGroups, providers, locale), [upstreams, providerGroups, providers, locale]);
  const routeGroupNames = useMemo(() => new Map(routeGroups.map(group => [group.id, group.name])), [routeGroups]);
  const columns = useMemo<TableColumn<ModelRouteView>[]>(() => [
    ...(!tenant ? [{ id: 'tenant', label: t('credentials.tenant'), value: (route: ModelRouteView) => tenantDisplayName(route.tenant_external_id ?? '—', locale) }] : []),
    { id: 'model', label: t('routes.publicModel'), value: route => route.public_model },
    { id: 'today', label: todayLabel, value: route => routeModelRequestCount(todayIndex, route) },
    { id: 'source', label: t('routes.upstream'), value: route => [...(route.upstream_account_ids ?? (route.upstream_account_id ? [route.upstream_account_id] : [])).map(id => sourceIndex.accountNames.get(id) ?? t('routes.listUnknownAccount')), ...(route.included_provider_group_ids ?? []).map(id => sourceIndex.groupNames.get(id) ?? t('routes.listUnknownGroup'))].join(' · ') },
    { id: 'groups', label: t('routes.groups'), value: route => (route.route_group_ids ?? []).map(id => routeGroupNames.get(id) ?? t('routes.listUnknownGroup')).join(' · ') },
    { id: 'upstreamModel', label: t('routes.upstreamModel'), value: upstreamNames },
    { id: 'protocol', label: t('routes.protocol'), value: route => route.protocol },
    { id: 'priority', label: t('routes.priority'), value: route => route.priority },
    { id: 'status', label: t('request.status'), value: route => t(route.enabled ? 'common.enabled' : 'common.disabled') },
  ], [tenant, locale, t, sourceIndex, routeGroupNames, todayLabel, todayIndex]);
  const table = useTableRows<ModelRouteView>(routes, columns, routeKey, locale, { column: 'today', direction: 'descending' });
  const [expansion, setExpansion] = useState<{ focus: string; id: string }>();
  const rows = useMemo(() => {
    const groups = new Map<string, ModelRouteView[]>();
    for (const route of table.values) {
      const id = JSON.stringify([route.tenant_id ?? route.tenant_external_id, route.public_model, route.protocol]);
      const group = groups.get(id);
      if (group) group.push(route);
      else groups.set(id, [route]);
    }
    const result: (ModelRouteView | Summary)[] = [];
    for (const [id, members] of groups) {
      if (members.length === 1) { result.push(members[0]); continue; }
      const open = expansion?.focus === focusRouteId ? expansion.id === id : members.some(m => m.id === focusRouteId);
      result.push({ id, members, open });
      if (open) result.push(...members);
    }
    return result;
  }, [table.values, expansion, focusRouteId]);
  return <>
    {today.state.kind === 'failed' && <Notice role="status" action={<button type="button" className="secondary" onClick={() => void today.reload()}>{t('common.retry')}</button>}>{todayLabel}: {today.state.message}</Notice>}
    <div className="table-scroll windowed-table-scroll">
    <table className="model-route-list">
      <thead><tr>{columns.map(column => <TableColumnHeader key={column.id} column={column} table={table} hint={column.id === 'today' ? countHint : undefined} />)}<th>{t('routes.actions')}</th></tr></thead>
      <WindowedTableBody rows={rows} rowKey={routeKey} columnCount={columns.length + 1} focusRowKey={focusRouteId}>
        {route => {
          if ('members' in route) {
            const first = route.members[0];
            const count = routeModelRequestCount(todayIndex, first);
            return <tr key={route.id}>
              {!tenant && <td>{tenantDisplayName(first.tenant_external_id ?? '—', locale)}</td>}
              <td><strong>{first.public_model}</strong></td>
              <td title={countHint}>{count === null ? '—' : formatNumber(count, locale)}</td>
              <td colSpan={6}>{first.protocol}</td>
              <td><Button aria-expanded={route.open} onClick={() => setExpansion({ focus: focusRouteId, id: route.open ? '' : route.id })}>
                {route.open ? t('routes.foldSources') : t('routes.expandSources', { count: route.members.length })}
              </Button></td>
            </tr>;
          }
          return <tr key={route.id} tabIndex={focusRouteId === route.id ? -1 : undefined} data-route-id={route.id} className={focusRouteId === route.id ? 'route-focus' : undefined}>
          {!tenant && <td><code>{tenantDisplayName(route.tenant_external_id ?? '—', locale)}</code></td>}
          <td><code className="route-model-name">{route.public_model}</code></td>
          <td data-model-requests-today title={countHint}>{routeModelRequestCount(todayIndex, route) === null ? '—' : formatNumber(routeModelRequestCount(todayIndex, route)!, locale)}</td>
          <td><RouteListSource route={route} groups={providerGroups} accounts={upstreams} providers={providers} sourceIndex={sourceIndex} /></td>
          <td><div className="table-chip-list">{(route.route_group_ids ?? []).map(id => <span key={id}>{routeGroupNames.get(id) ?? t('routes.listUnknownGroup')}</span>)}</div></td>
          <td><code className="route-model-name">{upstreamNames(route)}</code></td>
          <td>{route.protocol}</td><td>{formatNumber(route.priority, locale)}</td>
          <td><span className={`status ${route.enabled ? 'ok' : 'pending'}`}>{t(route.enabled ? 'common.enabled' : 'common.disabled')}</span></td>
          <td><div className="row-actions">
            <button type="button" className="secondary" disabled={busy === route.id || !canManage(route)} onClick={() => onEdit(route)}>{t('routes.edit')}</button>
            <button type="button" className="secondary" disabled={busy === route.id || !canManage(route)} onClick={() => onToggle(route, !route.enabled)}>{t(route.enabled ? 'routes.disable' : 'routes.enable')}</button>
            <button type="button" className="danger" title={route.enabled ? t('routes.disableBeforeDelete') : undefined} disabled={busy === route.id || !canManage(route) || route.enabled} onClick={() => onArchive(route)}>{t('routes.archive')}</button>
            {actions?.(route)}
          </div></td>
        </tr>; }}
      </WindowedTableBody>
    </table>
    {routes.length > 0 && !table.values.length && <div className="empty" role="status">{t('routes.noModelMatches')}</div>}
  </div></>;
}
