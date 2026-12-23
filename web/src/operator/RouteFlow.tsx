import { useEffect, useMemo, useState } from 'react';
import { use } from 'echarts/core';
import { GraphChart } from 'echarts/charts';
import { EChart } from '../charts/EChart';
import { apiRead } from '../api';
import { Button, Field, LoadingState, Notice, Select } from '../design-system';
import { useI18n } from '../i18n';
import type { CredentialRoutingView, GroupView, KeyView, ModelRouteView, UpstreamAccount } from '../types';
import { queryForTenant } from './scope/operatorShared';

use([GraphChart]);

interface Props {
  tenant: string;
  token: string;
  routes: ModelRouteView[];
  upstreams: UpstreamAccount[];
  providers: GroupView[];
  groups: GroupView[];
  clients: KeyView[];
}

export default function RouteFlow({ tenant, token, routes, upstreams, providers, groups, clients }: Props) {
  const { t, locale } = useI18n();
  const [key, setKey] = useState('');
  const [model, setModel] = useState('');
  const [page, setPage] = useState(0);
  const [grant, setGrant] = useState<CredentialRoutingView>();
  const [failed, setFailed] = useState(false);
  const client = clients.find(c => c.key_id === key);
  const clientId = client?.key_id;
  const clientLabel = (c: KeyView) => c.alias?.trim() || t('routes.unnamedCredential');
  useEffect(() => {
    setGrant(undefined);
    setFailed(false);
    if (!clientId) return;
    const controller = new AbortController();
    void apiRead<CredentialRoutingView>(`/internal/v1/keys/${encodeURIComponent(clientId)}/routing${queryForTenant(tenant)}`,
      token, { signal: controller.signal }).then(value => {
      if (!controller.signal.aborted) setGrant(value);
    }).catch(() => { if (!controller.signal.aborted) setFailed(true); });
    return () => controller.abort();
  }, [clientId, tenant, token]);

  const allowed = useMemo(() => {
    const ids = new Set(grant?.key_id === key ? grant.effective_route_ids : []);
    return routes.filter(route => route.enabled && ids.has(route.id));
  }, [routes, grant, key]);
  const models = [...new Set(allowed.map(r => r.public_model))].sort();
  const selected = models.includes(model) ? model : models[0];
  const paths: string[][] = [];
  if (client && grant?.key_id === key) {
    const accounts = new Map(upstreams.map(a => [a.id, a]));
    for (const route of allowed.filter(r => r.public_model === selected)) {
      const grants = groups.filter(g => grant.route_group_ids.includes(g.id) && g.member_ids.includes(route.id))
        .map(g => g.name + (g.routing_strategy ? ` · ${t('routes.flowStrategy')}` : ''));
      if (grant.route_ids.includes(route.id)) grants.unshift(t('routes.flowGrant'));
      for (const id of route.candidate_upstream_account_ids ?? []) {
        const account = accounts.get(id);
        if (!account || account.status !== 'active') continue;
        const sources = providers.filter(g => route.included_provider_group_ids?.includes(g.id) && g.member_ids.includes(id))
          .map(g => g.name);
        if (route.upstream_account_ids?.includes(id) ?? (route.upstream_account_id === id)) sources.unshift(t('routes.flowDirect'));
        for (const source of sources) for (const via of grants) {
          const modelName = route.upstream_models_by_account?.[id] ?? route.upstream_model;
          paths.push([account.name, source, modelName + '\n' + t(route.custom_model_confirmed ? 'routes.flowCustom' : 'routes.flowCatalog'),
            route.public_model, via, clientLabel(client)]);
        }
      }
    }
  }
  const pageSize = 8;
  const pages = Math.ceil(paths.length / pageSize);
  const current = Math.max(0, Math.min(page, pages - 1));
  const visible = paths.slice(current * pageSize, (current + 1) * pageSize);
  const data = visible.flatMap((path, row) => path.map((name, col) => ({
    id: `${row}:${col}`, name, x: col * 180, y: row * 84, category: col,
  })));
  const option = {
    animation: false,
    tooltip: { renderMode: 'richText', formatter: ({ name }: { name: string }) => name },
    series: [{
      type: 'graph', layout: 'none', left: 90, right: 90, top: 24, bottom: 64,
      data, links: data.filter(node => node.category > 0).map(node => ({
        source: `${node.id.split(':')[0]}:${node.category - 1}`, target: node.id,
      })),
      categories: paths[0]?.map((_, index) => ({ name: String(index) })),
      symbolSize: 12, edgeSymbol: ['none', 'arrow'], edgeSymbolSize: 8,
      lineStyle: { width: 2, color: 'source' },
      label: { show: true, position: 'bottom', width: 162, overflow: 'truncate', lineHeight: 18 },
    }],
  };
  return <section aria-label={t('routes.flow')}>
    <p className="muted">{t('routes.flowHint')}</p>
    <div className="routing-group-managers">
      <Field label={t('routes.flowClient')}><Select value={key} onChange={e => { setKey(e.target.value); setModel(''); setPage(0); }}>
        <option value="">{t('routes.flowClient')}</option>
        {clients.map(c => <option key={c.key_id} value={c.key_id}>{clientLabel(c)}</option>)}
      </Select></Field>
      {selected && <Field label={t('routes.flowModel')}><Select value={selected} onChange={e => { setModel(e.target.value); setPage(0); }}>
        {models.map(name => <option key={name}>{name}</option>)}
      </Select></Field>}
    </div>
    {client && (failed ? <Notice>{t('common.requestFailed')}</Notice>
      : grant?.key_id !== key ? <LoadingState label={t('common.loading')} variant="detail" />
      : !paths.length ? <p>{t('routes.flowEmpty')}</p>
      : <>
        {pages > 1 && <div className="row-actions">
          <Button disabled={!current} onClick={() => setPage(current - 1)}>{t('routes.prevPage')}</Button>
          <span aria-live="polite">{selected} · {current + 1} / {pages}</span>
          <Button disabled={current + 1 === pages} onClick={() => setPage(current + 1)}>{t('routes.nextPage')}</Button>
        </div>}
        <div style={{ overflowX: 'auto' }}><EChart ariaLabel={visible.map(path => path.join(' → ')).join('; ')}
          locale={locale} option={option} style={{ minWidth: 1080, height: visible.length * 84 + 12 }} /></div>
      </>)}
  </section>;
}
