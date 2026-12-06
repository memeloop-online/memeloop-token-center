import { useMemo, type ReactNode } from 'react';
import { useI18n } from '../i18n';
import { formatNumber } from '../format';
import { WindowedTableBody } from '../tables/WindowedTableBody';
import { TableColumnHeader } from '../tables/TableColumnHeader';
import { useTableRows, type TableColumn } from '../tables/useTableRows';
import type { GroupView, ModelRouteView, ProviderType, UpstreamAccount } from '../types';
import { tenantDisplayName } from '../tenantDisplayName';
import { RouteListSource } from './RouteListSource';
import { routeSourceIndex } from './routeSourceIndex';

const routeKey = (route: ModelRouteView) => route.id;

/** Column interaction stays inside the table, independent from the route/group editors. */
export function ModelRouteTable({ routes, tenant, upstreams, providers, providerGroups, routeGroups, focusRouteId, busy, canManage, onEdit, onToggle, onArchive, actions }: {
  routes: ModelRouteView[]; tenant: string; upstreams: UpstreamAccount[]; providers: ProviderType[];
  providerGroups: GroupView[]; routeGroups: GroupView[]; focusRouteId: string; busy: string;
  canManage: (route: ModelRouteView) => boolean; onEdit: (route: ModelRouteView) => void;
  onToggle: (route: ModelRouteView, enabled: boolean) => void; onArchive: (route: ModelRouteView) => void;
  actions?: (route: ModelRouteView) => ReactNode;
}) {
  const { t, locale } = useI18n();
  const sourceIndex = useMemo(() => routeSourceIndex(upstreams, providerGroups, providers, locale), [upstreams, providerGroups, providers, locale]);
  const routeGroupNames = useMemo(() => new Map(routeGroups.map(group => [group.id, group.name])), [routeGroups]);
  const columns = useMemo<TableColumn<ModelRouteView>[]>(() => [
    ...(!tenant ? [{ id: 'tenant', label: t('credentials.tenant'), value: (route: ModelRouteView) => tenantDisplayName(route.tenant_external_id ?? '—', locale) }] : []),
    { id: 'model', label: t('routes.publicModel'), value: route => route.public_model },
    { id: 'source', label: t('routes.upstream'), value: route => [...(route.upstream_account_ids ?? (route.upstream_account_id ? [route.upstream_account_id] : [])).map(id => sourceIndex.accountNames.get(id) ?? t('routes.listUnknownAccount')), ...(route.included_provider_group_ids ?? []).map(id => sourceIndex.groupNames.get(id) ?? t('routes.listUnknownGroup'))].join(' · ') },
    { id: 'groups', label: t('routes.groups'), value: route => (route.route_group_ids ?? []).map(id => routeGroupNames.get(id) ?? id).join(' · ') },
    { id: 'upstreamModel', label: t('routes.upstreamModel'), value: route => route.upstream_model },
    { id: 'protocol', label: t('routes.protocol'), value: route => route.protocol },
    { id: 'priority', label: t('routes.priority'), value: route => route.priority },
    { id: 'status', label: t('request.status'), value: route => t(route.enabled ? 'common.enabled' : 'common.disabled') },
  ], [tenant, locale, t, sourceIndex, routeGroupNames]);
  const table = useTableRows(routes, columns, routeKey, locale);
  return <div className="table-scroll windowed-table-scroll">
    <table className="model-route-list">
      <thead><tr>{columns.map(column => <TableColumnHeader key={column.id} column={column} table={table} />)}<th>{t('routes.actions')}</th></tr></thead>
      <WindowedTableBody rows={table.values} rowKey={routeKey} columnCount={columns.length + 1} focusRowKey={focusRouteId}>
        {route => <tr key={route.id} tabIndex={focusRouteId === route.id ? -1 : undefined} data-route-id={route.id} className={focusRouteId === route.id ? 'route-focus' : undefined}>
          {!tenant && <td><code>{tenantDisplayName(route.tenant_external_id ?? '—', locale)}</code></td>}
          <td><code className="route-model-name">{route.public_model}</code></td>
          <td><RouteListSource route={route} groups={providerGroups} accounts={upstreams} providers={providers} sourceIndex={sourceIndex} /></td>
          <td><div className="table-chip-list">{(route.route_group_ids ?? []).map(id => <span key={id}>{routeGroupNames.get(id) ?? id}</span>)}</div></td>
          <td><code className="route-model-name">{route.upstream_model}</code></td>
          <td>{route.protocol}</td><td>{formatNumber(route.priority, locale)}</td>
          <td><span className={`status ${route.enabled ? 'ok' : 'pending'}`}>{t(route.enabled ? 'common.enabled' : 'common.disabled')}</span></td>
          <td><div className="row-actions">
            <button type="button" className="secondary" disabled={busy === route.id || !canManage(route)} onClick={() => onEdit(route)}>{t('routes.edit')}</button>
            <button type="button" className="secondary" disabled={busy === route.id || !canManage(route)} onClick={() => onToggle(route, !route.enabled)}>{t(route.enabled ? 'routes.disable' : 'routes.enable')}</button>
            <button type="button" className="danger" title={route.enabled ? t('routes.disableBeforeDelete') : undefined} disabled={busy === route.id || !canManage(route) || route.enabled} onClick={() => onArchive(route)}>{t('routes.archive')}</button>
            {actions?.(route)}
          </div></td>
        </tr>}
      </WindowedTableBody>
    </table>
    {routes.length > 0 && !table.values.length && <div className="empty" role="status">{t('routes.noModelMatches')}</div>}
  </div>;
}
