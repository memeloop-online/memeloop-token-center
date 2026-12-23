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

const pageSize = 8;
function memberships(groups: GroupView[]) {
  const byMember = new Map<string, GroupView[]>();
  for (const group of groups) for (const id of group.member_ids) {
    const entries = byMember.get(id);
    if (entries) entries.push(group);
    else byMember.set(id, [group]);
  }
  return byMember;
}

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
  const models = useMemo(() => [...new Set(allowed.map(r => r.public_model))].sort(), [allowed]);
  const selected = models.includes(model) ? model : models[0];
  const accounts = useMemo(() => new Map(upstreams.map(a => [a.id, a])), [upstreams]);
  const sourceGroups = useMemo(() => memberships(providers), [providers]);
  const modelGroups = useMemo(() => memberships(groups), [groups]);
  const { spans, count } = useMemo(() => {
    const spans: { start: number; account: string; upstream: string; sources: string[]; grants: string[] }[] = [];
    let count = 0;
    if (!grant || grant.key_id !== key) return { spans, count };
    const grantedGroups = new Set(grant.route_group_ids);
    const directRoutes = new Set(grant.route_ids);
    for (const route of allowed) {
      if (route.public_model !== selected) continue;
      const grants = (modelGroups.get(route.id) ?? []).filter(g => grantedGroups.has(g.id))
        .map(g => g.name + (g.routing_strategy ? ` · ${t('routes.flowStrategy')}` : ''));
      if (directRoutes.has(route.id)) grants.unshift(t('routes.flowGrant'));
      if (!grants.length) continue;
      const included = new Set(route.included_provider_group_ids);
      const direct = new Set(route.upstream_account_ids ?? [route.upstream_account_id]);
      const confirmed = new Set(route.custom_model_confirmed_accounts);
      for (const id of route.candidate_upstream_account_ids ?? []) {
        const account = accounts.get(id);
        if (!account || account.status !== 'active') continue;
        const override = direct.has(id) ? route.upstream_models_by_account?.[id] : undefined;
        const sources = override ? [] : (sourceGroups.get(id) ?? []).filter(g => included.has(g.id)).map(g => g.name);
        if (direct.has(id)) sources.unshift(t('routes.flowDirect'));
        if (!sources.length) continue;
        const custom = override ? confirmed.has(id) : route.custom_model_confirmed;
        const upstream = (override ?? route.upstream_model) + '\n' + t(custom ? 'routes.flowCustom' : 'routes.flowCatalog');
        spans.push({ start: count, account: account.name, upstream, sources, grants });
        count += sources.length * grants.length;
      }
    }
    return { spans, count };
  }, [accounts, allowed, grant, key, modelGroups, selected, sourceGroups, t]);
  const pages = Math.ceil(count / pageSize);
  const current = Math.max(0, Math.min(page, pages - 1));
  const visible: string[][] = [];
  const start = current * pageSize;
  for (const span of spans) {
    if (span.start >= start + pageSize || !client) break;
    const { sources, grants } = span;
    const end = Math.min(sources.length * grants.length, start + pageSize - span.start);
    for (let i = Math.max(0, start - span.start); i < end; i++) {
      visible.push([span.account, sources[Math.floor(i / grants.length)], span.upstream, selected, grants[i % grants.length], clientLabel(client)]);
    }
  }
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
      categories: visible[0]?.map((_, index) => ({ name: String(index) })),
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
      : !count ? <p>{t('routes.flowEmpty')}</p>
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
