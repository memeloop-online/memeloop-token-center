import { useEffect, useId, useMemo, useRef, useState, type FormEvent } from 'react';
import { api } from '../api';
import { Buckets, RequestTable } from '../components';
import { Button, Disclosure, Field, Input, LoadingState, Notice, Select } from '../design-system';
import { formatNumber } from '../format';
import { useI18n } from '../i18n';
import { ModelPicker, type ModelPickerOption } from '../ModelPicker';
import { RequestRefreshControl } from '../operator/traffic/RequestRefreshControl';
import type { KeyView, ModelCatalogResponse, RequestView, SelfStats } from '../types';
import { selfErrorMessage } from './errors';
import { emptyRequestFilters, requestPageSize, requestsPath, statsPath, type RequestFilters } from './requestPaths';
import { useSelfRequestRefresh } from './useSelfRequestRefresh';
import { RequestStatistics } from './RequestStatistics';
import './requestFilters.css';

type FetchMode = 'replace' | 'append' | 'refresh';

function activeRequestFilterCount(value: RequestFilters) {
  return Object.values(value).filter((entry) => entry.trim()).length;
}

function ObservedRequestPicker({ requests, field, value, onChange }: {
  requests: RequestView[];
  field: 'upstream_account_id' | 'route_id';
  value: string;
  onChange: (id: string) => void;
}) {
  const { locale, t } = useI18n();
  const label = t(field === 'route_id' ? 'self.observedRoute' : 'self.observedUpstream');
  const options = useMemo(() => {
    const latest = new Map<string, RequestView>();
    for (const request of requests) {
      const id = request[field];
      if (!id) continue;
      const prior = latest.get(id);
      if (!prior || request.created_at > prior.created_at) latest.set(id, request);
    }
    const dates = new Intl.DateTimeFormat(locale, { dateStyle: 'short', timeStyle: 'medium' });
    const seen = new Map<string, number>();
    const choices: ModelPickerOption[] = [{ key: '', value: '', label: t('common.all'), provider: '', upstream: '' }];
    for (const [id, request] of [...latest].sort(([a], [b]) => a.localeCompare(b))) {
      const name = `${request.model} · ${dates.format(request.created_at)} · ${request.protocol}`;
      const occurrence = (seen.get(name) ?? 0) + 1;
      seen.set(name, occurrence);
      choices.push({ key: id, value: id, label: occurrence === 1 ? name : `${name} #${occurrence}`, provider: '', upstream: '' });
    }
    // A manual filter or a selection outside the refreshed list is still active.
    if (value && !latest.has(value)) {
      choices.push({ key: value, value, label: t('self.otherObservedId'), provider: '', upstream: '', disabled: true });
    }
    return choices;
  }, [requests, field, locale, t, value]);
  return <ModelPicker label={label} popupLabel={label} groupBy="none" options={options} value={value} onChange={onChange}
    searchPlaceholder={t('self.searchObserved')} searchAriaLabel={t('self.searchObserved')} emptyText={t('groups.noMatches')} />;
}

export function RequestsPage({ credential, credentialView, onError, onOpenRequest, onOpenSession }: {
  credential: string;
  credentialView: KeyView;
  onError: (message: string) => void;
  onOpenRequest: (request: RequestView) => void;
  onOpenSession: (sessionId: string) => void;
}) {
  const { locale, t } = useI18n();
  const [filters, setFilters] = useState<RequestFilters>(emptyRequestFilters);
  const [requests, setRequests] = useState<RequestView[]>([]);
  const [stats, setStats] = useState<SelfStats>();
  const [statsError, setStatsError] = useState('');
  const statsRead = useRef<{ path: string; controller: AbortController } | undefined>(undefined);
  const nextStatsPoll = useRef(0);
  const [pageReady, setPageReady] = useState(false);
  const [hasOlder, setHasOlder] = useState(false);
  const [loading, setLoading] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [appliedCount, setAppliedCount] = useState(0);
  const appliedFilters = useRef<RequestFilters>(emptyRequestFilters);
  const requestSequence = useRef(0);
  const requestController = useRef<AbortController | undefined>(undefined);
  const inFlight = useRef(false);
  const historyLoaded = useRef(false);
  const [modelNames, setModelNames] = useState<string[]>([]);
  const modelCatalogController = useRef<AbortController | undefined>(undefined);
  const modelCatalogLoaded = useRef(false);
  const modelListId = useId();

  async function loadModelNames() {
    if (modelCatalogLoaded.current || modelCatalogController.current) return;
    const controller = new AbortController();
    modelCatalogController.current = controller;
    try {
      const response = await api<ModelCatalogResponse>('/v1/models', credential, { signal: controller.signal });
      if (controller.signal.aborted) return;
      setModelNames([...new Set(response.data.map((item) => item.id).filter(Boolean))]);
      modelCatalogLoaded.current = true;
    } catch {
      // Exact model entry remains available; focusing the field again retries suggestions.
    } finally {
      if (modelCatalogController.current === controller) modelCatalogController.current = undefined;
    }
  }

  async function refreshStats(filters: RequestFilters) {
    const path = statsPath(filters);
    if (statsRead.current?.path === path) return;
    statsRead.current?.controller.abort();
    const controller = new AbortController();
    statsRead.current = { path, controller };
    // Polling the latest rows must not re-aggregate a month every five seconds.
    nextStatsPoll.current = performance.now() + 30_000;
    try {
      const result = await api<SelfStats>(path, credential, { signal: controller.signal });
      if (controller.signal.aborted) return;
      setStats(result);
      setStatsError('');
    } catch (reason) {
      if (!controller.signal.aborted) setStatsError(selfErrorMessage(reason, t, t('common.requestFailed')));
    } finally {
      if (statsRead.current?.controller === controller) statsRead.current = undefined;
    }
  }

  async function fetchPage(nextFilters: RequestFilters, mode: FetchMode = 'replace', automatic = false) {
    const from = nextFilters.from ? new Date(nextFilters.from).getTime() : Number.NaN;
    const to = nextFilters.to ? new Date(nextFilters.to).getTime() : Number.NaN;
    if (Number.isFinite(from) && Number.isFinite(to) && from > to) {
      onError(t('self.invalidRange'));
      return;
    }
    const sequence = ++requestSequence.current;
    requestController.current?.abort();
    const controller = new AbortController();
    requestController.current = controller;
    inFlight.current = true;
    if (mode === 'refresh') setRefreshing(true);
    else { setLoading(true); onError(''); }
    try {
      if (mode === 'append') {
        const page = await api<RequestView[]>(requestsPath(nextFilters, requests.at(-1)), credential, { signal: controller.signal });
        if (sequence !== requestSequence.current || controller.signal.aborted) return;
        setRequests((current) => {
          const known = new Set(current.map((request) => request.request_id));
          return [...current, ...page.filter((request) => !known.has(request.request_id))];
        });
        setHasOlder(page.length === requestPageSize);
        historyLoaded.current = true;
        return;
      }
      const page = await api<RequestView[]>(requestsPath(nextFilters), credential, { signal: controller.signal });
      if (sequence !== requestSequence.current || controller.signal.aborted) return;
      setPageReady(true);
      if (statsPath(appliedFilters.current) !== statsPath(nextFilters)) {
        setStats(undefined);
        setStatsError('');
      }
      if (!automatic || performance.now() >= nextStatsPoll.current) void refreshStats(nextFilters);
      if (mode === 'refresh') {
        if (historyLoaded.current) {
          // A loaded history window must never gain, lose or reorder rows from a
          // poll; only update rows that the fresh first page still reports.
          const fresh = new Map(page.map((request) => [request.request_id, request]));
          setRequests((current) => current.map((request) => fresh.get(request.request_id) ?? request));
        } else {
          setRequests(page);
          setHasOlder(page.length === requestPageSize);
        }
        // A current successful poll is authoritative for this page and clears
        // a retryable error from an earlier poll. Stale responses returned
        // above, so they can never erase an error from the active identity.
        onError('');
        return;
      }
      setRequests(page);
      setHasOlder(page.length === requestPageSize);
      historyLoaded.current = false;
      appliedFilters.current = nextFilters;
      setAppliedCount(activeRequestFilterCount(nextFilters));
    } catch (reason) {
      if (sequence === requestSequence.current && !controller.signal.aborted) onError(selfErrorMessage(reason, t, t('common.requestFailed')));
    } finally {
      if (requestController.current === controller) inFlight.current = false;
      if (sequence === requestSequence.current) {
        setLoading(false);
        setRefreshing(false);
      }
    }
  }

  useEffect(() => {
    requestSequence.current += 1;
    requestController.current?.abort();
    requestController.current = undefined;
    inFlight.current = false;
    historyLoaded.current = false;
    appliedFilters.current = emptyRequestFilters;
    setFilters(emptyRequestFilters);
    setRequests([]);
    setPageReady(false);
    setStatsError('');
    setStats(undefined);
    setHasOlder(false);
    setAppliedCount(0);
    setRefreshing(false);
    modelCatalogController.current?.abort();
    modelCatalogController.current = undefined;
    modelCatalogLoaded.current = false;
    setModelNames([]);
    void fetchPage(emptyRequestFilters);
    return () => {
      statsRead.current?.controller.abort();
      statsRead.current = undefined;
      requestSequence.current += 1;
      requestController.current?.abort();
      requestController.current = undefined;
      inFlight.current = false;
      modelCatalogController.current?.abort();
      modelCatalogController.current = undefined;
    };
  }, [credential]);

  const { intervalMs, paused, setIntervalMs } = useSelfRequestRefresh(() => {
    // Automatic ticks never interrupt an explicit apply / load-older in flight.
    if (inFlight.current || document.hidden) return;
    void fetchPage(appliedFilters.current, 'refresh', true);
  }, pageReady);

  function applyFilters(event: FormEvent) {
    event.preventDefault();
    void fetchPage(filters);
  }

  function clearFilters() {
    setFilters(emptyRequestFilters);
    void fetchPage(emptyRequestFilters);
  }

  function filterBy(next: Partial<RequestFilters>) {
    const merged = { ...emptyRequestFilters, ...next };
    setFilters(merged);
    void fetchPage(merged);
  }

  function patchFilters(patch: Partial<RequestFilters>) {
    setFilters((current) => ({ ...current, ...patch }));
  }

  const filterTitle = appliedCount > 0
    ? `${t('filter.open')} (${formatNumber(appliedCount, locale)})`
    : t('filter.open');

  return <div className="self-page self-requests-page" data-self-page="requests">
    {statsError && <Notice>{statsError}</Notice>}
    {stats && <RequestStatistics stats={stats} onModelSelect={model => filterBy({ model })} />}
    {stats && stats.errors.length > 0 && <article className="panel self-request-errors"><h2>{t('traffic.errors')}</h2><Buckets values={stats.errors} onSelect={(bucket) => filterBy({ status: 'error', errorCode: bucket.name })} /></article>}
    <article className="panel self-history">
      <div className="panel-title self-request-header">
        <div>
          <h2>{t('self.recent')}</h2>
          {pageReady && <span>{t('self.loadedRequests', { count: formatNumber(requests.length, locale) })}</span>}
        </div>
        <div className="self-request-refresh">
          <RequestRefreshControl intervalMs={intervalMs} onIntervalChange={setIntervalMs} paused={paused} supportsLive={false} refreshing={refreshing} />
          <Button appearance="secondary" type="button" disabled={loading || refreshing}
            onClick={() => void fetchPage(appliedFilters.current, 'refresh')}>{t('usage.refresh')}</Button>
        </div>
      </div>
      <div className="self-request-filter-panel">
        <Disclosure title={filterTitle}>
          <form className="self-request-filter-form" onSubmit={applyFilters}>
            <div className="self-request-filter-grid">
              <Field label={t('traffic.from')}><Input type="datetime-local" value={filters.from} onChange={(event) => patchFilters({ from: event.target.value })} /></Field>
              <Field label={t('traffic.to')}><Input type="datetime-local" value={filters.to} onChange={(event) => patchFilters({ to: event.target.value })} /></Field>
              <Field label={t('request.model')}>
                <Input list={modelListId} value={filters.model} onFocus={() => void loadModelNames()} onChange={(event) => patchFilters({ model: event.target.value })} placeholder={t('self.exactMatch')} />
                <datalist id={modelListId}>{modelNames.map((name) => <option key={name} value={name} />)}</datalist>
              </Field>
              <Field label={t('request.protocol')}><Input value={filters.protocol} onChange={(event) => patchFilters({ protocol: event.target.value })} placeholder={t('self.exactMatch')} /></Field>
              <Field label={t('request.status')} className="self-request-field-narrow">
                <Select value={filters.status} onChange={(event) => patchFilters({ status: event.target.value })}>
                  <option value="">{t('common.all')}</option>
                  <option value="success">{t('traffic.success')}</option>
                  <option value="error">{t('traffic.failure')}</option>
                  <option value="pending">{t('common.running')}</option>
                </Select>
              </Field>
            </div>
            <div className="self-request-filter-grid self-request-assignments">
              <ObservedRequestPicker requests={requests} field="upstream_account_id" value={filters.upstreamAccountId} onChange={upstreamAccountId => patchFilters({ upstreamAccountId })} />
              <ObservedRequestPicker requests={requests} field="route_id" value={filters.routeId} onChange={routeId => patchFilters({ routeId })} />
            </div>
            <p className="muted">{t(requests.some(row => row.upstream_account_id || row.route_id) ? 'self.observedIdHint' : 'self.noObservedIds')}</p>
            <div className="self-request-advanced">
              <Disclosure title={t('self.advancedFilters')}>
                <div className="self-request-filter-grid">
                  <Field label={t('traffic.errorCode')}><Input value={filters.errorCode} onChange={(event) => patchFilters({ errorCode: event.target.value })} placeholder={t('self.exactMatch')} /></Field>
                  <Field label={t('traffic.upstreamId')}><Input value={filters.upstreamAccountId} onChange={(event) => patchFilters({ upstreamAccountId: event.target.value })} placeholder="019f…" /></Field>
                  <Field label={t('traffic.routeId')}><Input value={filters.routeId} onChange={(event) => patchFilters({ routeId: event.target.value })} placeholder="019f…" /></Field>
                  <Field label={t('traffic.minDuration')}><Input type="number" min={0} value={filters.minDurationMs} onChange={(event) => patchFilters({ minDurationMs: event.target.value })} /></Field>
                  <Field label={t('traffic.maxDuration')}><Input type="number" min={0} value={filters.maxDurationMs} onChange={(event) => patchFilters({ maxDurationMs: event.target.value })} /></Field>
                  <Field label={t('traffic.minCost')}><Input inputMode="decimal" value={filters.minCost} onChange={(event) => patchFilters({ minCost: event.target.value })} /></Field>
                  <Field label={t('traffic.maxCost')}><Input inputMode="decimal" value={filters.maxCost} onChange={(event) => patchFilters({ maxCost: event.target.value })} /></Field>
                </div>
              </Disclosure>
            </div>
            <div className="self-request-filter-actions">
              <Button appearance="primary" type="submit" disabled={loading}>{loading ? t('common.loading') : t('traffic.applyFilters')}</Button>
              <Button appearance="secondary" type="button" onClick={clearFilters} disabled={loading}>{t('traffic.clearFilters')}</Button>
            </div>
          </form>
        </Disclosure>
      </div>
      <div aria-busy={loading || refreshing}>
        {loading && requests.length === 0 ? <LoadingState label={t('common.loading')} level="page" /> : <RequestTable requests={requests} sessionAccess={{ token: credential, self: credentialView }} currency={credentialView.currency} credentialAlias={credentialView.alias} onSelect={onOpenRequest} onOpenSession={onOpenSession} />}
      </div>
      {hasOlder && <div className="load-more"><Button appearance="secondary" type="button" disabled={loading} onClick={() => void fetchPage(appliedFilters.current, 'append')}>{loading ? t('common.loading') : t('traffic.loadOlder')}</Button></div>}
    </article>
  </div>;
}
