import { useLayoutEffect, useRef, useState } from 'react';
import { api, ApiError } from '../api';
import { Button } from '../design-system';
import { formatNumber } from '../format';
import { useI18n } from '../i18n';
import { ManagedSyncResponseError, catalogOutcome, type CatalogAction } from './managedModelSync';

interface SyncState {
  scope: string;
  pending?: CatalogAction;
  result?: ReturnType<typeof catalogOutcome>;
  message?: string;
}

export function ManagedModelSync({ accountId, tenant, token, disabled = false, onReconciled, onReviewModels, onReviewPricing, reviewModelsDisabled = false, reviewPricingDisabled = false }: {
  accountId: string;
  tenant: string;
  token: string;
  disabled?: boolean;
  onReconciled?: () => void;
  onReviewModels?: () => void;
  onReviewPricing?: () => void;
  reviewModelsDisabled?: boolean;
  reviewPricingDisabled?: boolean;
}) {
  const { locale, t } = useI18n();
  const scope = JSON.stringify([accountId, tenant, token]);
  const [state, setState] = useState<SyncState>({ scope });
  const request = useRef<AbortController | undefined>(undefined);
  useLayoutEffect(() => {
    setState({ scope });
    return () => {
      request.current?.abort();
      request.current = undefined;
    };
  }, [scope]);

  const { pending, result, message }: SyncState = state.scope === scope ? state : { scope };
  const syncing = Boolean(pending);
  const blocked = disabled || syncing || !token || !tenant || !accountId;
  const zh = locale === 'zh-CN';
  const priceSync = result?.price;
  const priceSummary = priceSync && priceSync.status !== 'deferred' ? t('managedSync.price.summary', {
    imported: formatNumber(priceSync.imported, locale),
    preserved: formatNumber(priceSync.preserved, locale),
    unmatched: formatNumber(priceSync.unmatched, locale),
    ambiguous: formatNumber(priceSync.ambiguous, locale),
  }) : '';
  const failedSources = priceSync && priceSync.status !== 'deferred' && priceSync.failed_sources.length > 0
    ? t('managedSync.price.sources', {
      sources: new Intl.ListFormat(locale, { style: 'long', type: 'conjunction' }).format(priceSync.failed_sources),
    })
    : '';
  const priceHeading = priceSync && priceSync.status !== 'deferred' && priceSync.status !== 'error'
    ? priceSync.unmatched > 0 || priceSync.ambiguous > 0
      ? t(priceSync.unmatched > 0 && priceSync.ambiguous > 0 ? 'managedSync.price.needsReview'
        : priceSync.unmatched > 0 ? 'managedSync.price.unmatchedHeading' : 'managedSync.price.ambiguousHeading', {
        unmatched: formatNumber(priceSync.unmatched, locale), ambiguous: formatNumber(priceSync.ambiguous, locale),
      })
      : t(priceSync.failed_sources.length > 0 ? 'managedSync.price.sourcesUnavailable' : `managedSync.price.${priceSync.status}`)
    : priceSync ? t(`managedSync.price.${priceSync.status}`) : '';
  const warningText = (code: string) => {
    const key = `managedSync.warning.${code}`;
    const translated = t(key);
    if (translated !== key) return translated;
    const catalogKey = `providerCatalog.error.${code}`;
    const catalogTranslated = t(catalogKey);
    return catalogTranslated === catalogKey ? t('managedSync.warning.unknown') : catalogTranslated;
  };

  async function sync(action: CatalogAction) {
    if (blocked || request.current) return;
    const controller = new AbortController();
    request.current = controller;
    setState({ scope, pending: action, result });
    try {
      const query = new URLSearchParams({ tenant_external_id: tenant });
      const response = await api<unknown>(`/internal/v1/upstreams/${encodeURIComponent(accountId)}/models/${action}?${query}`, token, { method: 'POST', signal: controller.signal });
      if (controller.signal.aborted) return;
      setState({ scope, result: catalogOutcome(action, accountId, response) });
      onReconciled?.();
    } catch (reason) {
      if (controller.signal.aborted) return;
      const key = reason instanceof ApiError && reason.code ? `providerCatalog.error.${reason.code}` : '';
      const translated = key ? t(key) : '';
      const message = reason instanceof ManagedSyncResponseError
        ? t('providerCatalog.error.invalid_response')
        : reason instanceof ApiError && (reason.status === 401 || reason.status === 403)
          ? t('managedSync.permissionDenied')
          : translated && translated !== key ? translated : t('managedSync.failed');
      setState({ scope, result, message });
    } finally {
      if (request.current === controller) request.current = undefined;
    }
  }

  return <div className="managed-model-sync" aria-busy={syncing}>
    <div className="managed-model-sync-row">
      <Button appearance="primary" type="button" disabled={blocked} onClick={() => void sync('sync')}>
        {pending === 'sync' ? t('managedSync.pending') : zh ? '同步模型目录' : 'Sync model catalog'}
      </Button>
      <Button appearance="secondary" type="button" disabled={blocked} onClick={() => void sync('sync-routes')}>
        {pending === 'sync-routes' ? (zh ? '正在创建中转模型…' : 'Creating relay models…') : zh ? '创建全部中转模型' : 'Create all relay models'}
      </Button>
      <span className="field-hint">{zh ? '同步目录不会创建中转模型。可在账号详情中勾选创建，或在此全部创建。' : 'Syncing the catalog does not create relay models. Select models in account details or create them all here.'}</span>
    </div>
    {result && <div className="managed-model-sync-result">
      {(pending || message) && <p className="muted">{t('managedSync.previous')}</p>}
      <p role="status"><span className={`status ${result.complete ? 'ok' : 'pending'}`}>
        {result.routes ? (result.complete ? (zh ? '中转模型处理完成' : 'Relay models processed') : (zh ? '请检查中转模型' : 'Review relay models'))
          : `${zh ? '模型目录' : 'Model catalog'} · ${t(`providerCatalog.status.${result.status}`)} · ${formatNumber(result.count, locale)}`}
      </span></p>
      {result.error && <p role="alert" className="error">{t(`providerCatalog.error.${result.error}`)}</p>}
      {result.routes && <p>{t('managedSync.summary', {
        count: formatNumber(result.count, locale),
        added: formatNumber(result.routes.added, locale),
        disabled: formatNumber(result.routes.disabled, locale),
        restored: formatNumber(result.routes.restored, locale),
        unchanged: formatNumber(result.routes.unchanged, locale),
        skipped: formatNumber(result.routes.skipped, locale),
      })}</p>}
      {priceSync?.status === 'deferred'
        ? <p className="muted">{t('managedSync.priceDeferred')}</p>
        : priceSync && <>
          <p className={priceSync.status === 'error' ? 'error' : 'muted'} role={priceSync.status === 'error' ? 'alert' : 'status'}>
            {priceHeading} · {priceSummary}
          </p>
          {failedSources && <p className={priceSync.status === 'error' ? 'error' : 'muted'}>{failedSources}</p>}
        </>}
      {priceSync && result.reviewPrices && <p>{t(priceSync.status === 'deferred' ? 'managedSync.price.deferredHelp' : 'managedSync.price.reviewHelp')}</p>}
      {priceSync && priceSync.status !== 'deferred' && priceSync.preserved > 0 && <p className="muted">{t('managedSync.price.preservedHelp')}</p>}
      <div className="row-actions">
        {onReviewModels && <Button appearance="secondary" type="button" disabled={reviewModelsDisabled || syncing || !token || !tenant} onClick={onReviewModels}>{zh ? '查看模型目录' : 'View model catalog'}</Button>}
        {onReviewPricing && result.reviewPrices && <Button appearance="secondary" type="button" disabled={reviewPricingDisabled || syncing || !token || !tenant} onClick={onReviewPricing}>{t('managedSync.reviewPricing')}</Button>}
      </div>
      {result.routes && result.routes.warnings.length > 0 && <ul className="managed-model-sync-warnings">
        {result.routes.warnings.map((warning) => <li key={warning}>{warningText(warning)}</li>)}
      </ul>}
    </div>}
    {message && <p className="error" role="alert">{message}</p>}
  </div>;
}
