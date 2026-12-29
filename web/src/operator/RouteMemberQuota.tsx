import { useMemo, useState } from 'react';
import { Button, Select } from '../design-system';
import { formatPercent } from '../format';
import { useI18n } from '../i18n';
import type { ModelRouteView, UpstreamAccount } from '../types';
import type { ComboboxOption } from './MultiCombobox';
import { useQuotaWindowLabel } from './QuotaSummary';
import { routeAccountModel } from './sharedRouteAccounts';
import { memberQuotaScopes, quotaObservationState, type UpstreamQuotaSnapshot } from './upstreamQuota';
import { useQuotaClock } from './useQuotaClock';
import { useUpstreamQuotaReads } from './useUpstreamQuotaReads';

type Member = { id: string; label: string; account: UpstreamAccount; model: string };

export function RouteMemberQuota({ token, tenant, routes, accounts, members }: {
  token: string; tenant: string; routes: ModelRouteView[]; accounts: ReadonlyMap<string, UpstreamAccount>; members: ComboboxOption[];
}) {
  const { t } = useI18n();
  const [id, setId] = useState('');
  const choices = useMemo(() => {
    const byId = new Map(routes.map(route => [route.id, route]));
    const result: Member[] = [];
    for (const member of members) {
      const route = byId.get(member.value);
      const candidates = route?.candidate_upstream_account_ids;
      if (!route || !candidates?.length || candidates.some(value => value !== candidates[0])) continue;
      const account = accounts.get(candidates[0]);
      if (!account || !Number.isSafeInteger(account.credential_generation) || account.credential_generation <= 0) continue;
      const direct = (route.upstream_account_ids ?? [route.upstream_account_id]).includes(account.id);
      const model = routeAccountModel(tenant, route, account, direct);
      if (model) result.push({ id: route.id, label: `${member.label} · ${account.name}`, account, model });
    }
    return result;
  }, [tenant, routes, accounts, members]);
  const choice = choices.find(item => item.id === id) ?? choices[0];
  if (!choice) return null;
  const { account } = choice;
  return <div className="route-member-quota">
    {choices.length === 1 ? <span>{choice.label}</span> :
      <Select aria-label={t('groups.route.quotaMember')} value={choice.id} onChange={event => setId(event.target.value)}>
        {choices.map(item => <option key={item.id} value={item.id}>{item.label}</option>)}
      </Select>}
    <MemberRead key={`${choice.id}:${choice.model}:${account.id}:${account.credential_generation}:${account.updated_at}`} token={token} tenant={tenant} member={choice} />
  </div>;
}

function MemberRead({ token, tenant, member }: { token: string; tenant: string; member: Member }) {
  const { t } = useI18n();
  const { account } = member;
  const { entries, readSnapshot } = useUpstreamQuotaReads(token, tenant, [account]);
  const entry = entries[account.id];
  return <>
    <Button type="button" appearance="secondary" disabled={entry?.busy} onClick={() => void readSnapshot(account)}>
      {t(entry?.busy ? 'common.loading' : 'quota.view')}
    </Button>
    {entry && !entry.busy && <small role="status" className="field-hint">
      {entry.error || !entry.snapshot || entry.snapshot.provider !== account.driver || entry.snapshot.error_code === 'quota_not_authorized'
        ? t(entry.error ?? 'quota.readFailed')
        : <MemberEvidence snapshot={entry.snapshot} member={member} failed={entry.refreshFailed} />}
    </small>}
  </>;
}

function MemberEvidence({ snapshot, member, failed }: { snapshot: UpstreamQuotaSnapshot; member: Member; failed: boolean }) {
  const { t, locale } = useI18n();
  const label = useQuotaWindowLabel();
  const now = useQuotaClock();
  const { account, model } = member;
  const time = useMemo(() => {
    const options = { dateStyle: 'medium', timeStyle: 'medium', hourCycle: 'h23' } as const;
    const beijing = new Intl.DateTimeFormat(locale, { ...options, timeZone: 'Asia/Shanghai' });
    const local = new Intl.DateTimeFormat(locale, options);
    return (at: number) => {
      const primary = t('groups.route.beijing', { time: beijing.format(at) });
      return local.resolvedOptions().timeZone === 'Asia/Shanghai' ? primary
        : `${primary} / ${t('groups.route.local', { time: local.format(at) })}`;
    };
  }, [locale, t]);
  // The gateway queries scheduling decisions after reading the supplier
  // snapshot. Its timed exclusion has its own scope and expiry.
  const current = snapshot.status === 'ready' && snapshot.freshness === 'fresh' && Number.isSafeInteger(snapshot.observed_at)
    && Number.isSafeInteger(snapshot.stale_after) && quotaObservationState(snapshot, now, failed) === 'current';
  const decision = snapshot.routing_availability?.find(item => item.upstream_model === model
    && item.credential_generation === account.credential_generation && Number.isSafeInteger(account.updated_at)
    && item.transport_revision === account.updated_at);
  const hint = decision?.next_check_hint;
  const restriction = decision?.state === 'exhausted_until' && decision.reason === 'supplier_timed_restriction'
    && decision.dispatch_eligible === false && typeof hint === 'number' && Number.isSafeInteger(hint)
    && hint > now && Number.isFinite(new Date(hint).getTime())
    ? t('groups.route.checkLater', { time: time(hint) })
    : current && decision?.state === 'recoverable' && decision.reason === 'supplier_reset_unknown' && decision.dispatch_eligible
      ? t('groups.route.resetUnknown') : null;
  const scopes = current ? memberQuotaScopes(snapshot, now) : [];
  return <>
    {restriction}
    {failed ? <span>{t('quota.readFailed')}</span> : !restriction && !scopes.length && t('groups.route.quotaUnknown')}
    {scopes.map(({ windows, restriction: reason }) => <span key={windows[0].window.id}>
      {reason && `${t(reason)} · `}{windows.map(({ window, usedPercent, hasBalance }) => {
        const usage = usedPercent !== null ? t('quota.usedPercentValue', { percent: formatPercent(usedPercent / 100, locale) })
          : hasBalance ? t('groups.route.balanceReported') : null;
        const reset = window.reset_at === null || !Number.isFinite(new Date(window.reset_at).getTime()) ? t('quota.resetTimeUnknown')
          : t(window.reset_is_estimated ? 'quota.estimatedResetAt' : 'quota.resetAt', { time: time(window.reset_at) });
        return [label(snapshot.provider, window), usage, reset].filter(Boolean).join(' · ');
      }).join(' · ')}
    </span>)}
  </>;
}
