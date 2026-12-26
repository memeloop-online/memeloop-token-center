import { useConfirmDialog } from '../useConfirmDialog';
import { useEffect } from 'react';
import { ApiError } from '../api';
import { formatCurrency, formatNumber } from '../format';
import { useI18n } from '../i18n';
import type { GenerationAsset, GenerationJob, KeyView } from '../types';
import { selfErrorMessage } from './errors';
import { GenerationDrawer } from './SelfDrawers';
import { hasPendingGenerationJobs, startCompletionPolling } from './generationConcurrency';
import { useGenerationJobs } from '../useGenerationJobs';
import { Notice, Button, LoadingState } from '../design-system';
import './generationPages.css';

export function GenerationsPage({ credential, credentialView, onError }: {
  credential: string;
  credentialView: KeyView;
  onError: (message: string) => void;
}) {
  const { locale, t } = useI18n();
  const { confirm, confirmationDialog } = useConfirmDialog([credential, credentialView.key_id]);
  const generationJobs = useGenerationJobs<GenerationJob>({
    identity: credential,
    credential,
    listPath: '/self/v1/generations?limit=100',
    jobPath: (job) => `/self/v1/generations/${job.job_id}`,
    assetPath: (job, asset) => `/self/v1/generations/${job.job_id}/assets/${asset.asset_id}`,
    errorMessage: (reason) => selfErrorMessage(reason, t, t('common.requestFailed')),
  });
  const { jobs, selected, loading, loadError, cancellingIds, lastCancellation } = generationJobs;
  const feedback = lastCancellation
    ? lastCancellation.status === 'cancelling'
      ? t('self.generationCancellationRequested')
      : lastCancellation.status === 'cancelled' ? t('self.generationCancelled') : t(`generationStatus.${lastCancellation.status}`)
    : '';

  useEffect(() => {
    onError('');
  }, [credential]);

  const pending = hasPendingGenerationJobs(jobs);
  useEffect(() => {
    if (!pending) return;
    return startCompletionPolling(generationJobs.refresh, 1_000);
  }, [pending, generationJobs.refresh]);

  async function cancel(job: GenerationJob) {
    if (cancellingIds.has(job.job_id) || !await confirm(t('generations.confirmCancel', { model: job.model }))) return;
    onError('');
    try {
      await generationJobs.cancel(job);
    } catch (reason) {
      onError(reason instanceof ApiError && reason.status === 400
        ? t('self.generationCancelFailed')
        : selfErrorMessage(reason, t, t('self.generationCancelFailed')));
    }
  }

  async function download(job: GenerationJob, asset: GenerationAsset) {
    try {
      await generationJobs.download(job, asset);
    } catch (reason) {
      onError(selfErrorMessage(reason, t, t('self.assetDownloadFailed')));
    }
  }

  return <div className="self-page self-generations-page" data-self-page="generations">{confirmationDialog}
    {feedback && <div className="notice success" role="status">{feedback}</div>}
    <article className="panel self-generations">
      <div className="panel-title"><h2>{t('self.generations')}</h2><Button type="button" appearance="secondary" disabled={loading} onClick={() => void generationJobs.refresh()}>{loading ? t('common.loading') : t('self.refreshGenerations')}</Button></div>
      {loadError && <Notice>{loadError}</Notice>}
      {loading && jobs.length === 0 ? <LoadingState label={t('common.loading')} level="page" /> : <div className="table-scroll"><table><thead><tr><th>{t('request.time')}</th><th>{t('request.model')}</th><th>{t('request.status')}</th><th>{t('self.units')}</th><th>{t('request.cost')}</th><th>{t('request.error')}</th><th>{t('routes.actions')}</th></tr></thead><tbody>{jobs.map((job) => <tr key={job.job_id}><td>{new Date(job.created_at).toLocaleString(locale)}</td><td><button type="button" className="table-link" onClick={() => generationJobs.setSelectedId(job.job_id)} aria-label={t('self.openGeneration', { model: job.model })}><code>{job.model}</code></button></td><td><span className={`status ${job.status === 'succeeded' ? 'ok' : job.status === 'failed' || job.status === 'cancelled' ? 'bad' : 'pending'}`}>{t(`generationStatus.${job.status}`)}</span></td><td>{job.billed_units === null ? `≤ ${formatNumber(job.estimated_units, locale)}` : formatNumber(job.billed_units, locale)}</td><td>{formatCurrency(job.cost, credentialView.currency, locale)}</td><td>{job.error_code ?? '—'}</td><td>{job.can_cancel && <button type="button" className="secondary" disabled={cancellingIds.has(job.job_id)} onClick={() => void cancel(job)}>{cancellingIds.has(job.job_id) ? t('common.loading') : t('self.cancelGeneration')}</button>}</td></tr>)}</tbody></table>{jobs.length === 0 && !loadError && <div className="empty">{t('self.noGenerations')}</div>}</div>}
    </article>
    {selected && <GenerationDrawer job={selected} currency={credentialView.currency} cancelling={cancellingIds.has(selected.job_id)} onDownload={(asset) => void download(selected, asset)} onCancel={() => void cancel(selected)} onClose={() => generationJobs.setSelectedId(undefined)} />}
  </div>;
}
