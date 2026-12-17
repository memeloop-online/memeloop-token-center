import { useRef, useState } from 'react';
import { Button, Input, Switch } from '@fluentui/react-components';
import { api, ApiError } from '../api';
import { Notice, LoadingState } from '../design-system';
import { useI18n } from '../i18n';

const endpoint = '/internal/v1/system-settings/runtime';
const fields = [
  'raw_body_backup_enabled',
  'operator_oidc_session_seconds', 'operator_oidc_membership_seconds', 'operator_oidc_flow_seconds',
  'group_routing_preparation_timeout_millis',
  'oauth_refresh_ahead_seconds',
  'database_max_connections', 'database_aux_pool_max_connections',
  'projection_batch_limit', 'conversation_projection_concurrency',
] as const;

type Policy = {
  min: number; max: number; value: number; inherited_value: number; projector_value?: number;
  source: 'operator' | 'helm' | 'application_default';
};
type Snapshot = { revision: number; settings: Record<string, number>; effective: Record<string, Policy> };

export function RuntimeSettings({ token }: { token: string }) {
  const { t } = useI18n();
  const [snapshot, setSnapshot] = useState<Snapshot>();
  const [drafts, setDrafts] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState<'load' | 'save'>();
  const [error, setError] = useState('');
  const [saved, setSaved] = useState(false);
  const pending = useRef(false);
  const conflict = error === 'settings.requestConfigConflict';
  const settings = { ...snapshot?.settings };
  const rows = fields.flatMap((key) => {
    const policy = snapshot?.effective[key];
    if (!policy) return [];
    const draft = drafts[key] ?? String(settings[key] ?? '');
    const text = draft.trim();
    const value = Number(text);
    const invalid = text !== '' && (!/^\d+$/.test(text) || !Number.isSafeInteger(value) || value < policy.min || value > policy.max);
    if (text === '') delete settings[key];
    else if (!invalid) settings[key] = value;
    return [{ key, policy, draft, invalid }];
  });
  const dirty = rows.some(({ key, invalid }) => invalid || settings[key] !== snapshot?.settings[key]);

  const request = async (action: 'load' | 'save') => {
    if (!token || pending.current) return;
    pending.current = true;
    setBusy(action); setError(''); setSaved(false);
    try {
      const next = await api<Snapshot>(endpoint, token, action === 'save' ? {
        method: 'PUT', body: JSON.stringify({ expected_revision: snapshot?.revision, settings }),
      } : {});
      setSnapshot(next); setDrafts({}); setSaved(action === 'save');
    } catch (reason) {
      const status = reason instanceof ApiError ? reason.status : undefined;
      setError(status === 401 || status === 403 ? 'settings.requestConfigPermission'
        : status === 409 ? 'settings.requestConfigConflict'
          : status === 404 ? 'settings.runtimeUnavailable'
            : action === 'save' ? 'settings.runtimeSaveUnknown' : 'settings.runtimeLoadFailed');
    } finally {
      pending.current = false;
      setBusy(undefined);
    }
  };
  const edit = (key: string, value: string) => {
    setDrafts((current) => ({ ...current, [key]: value }));
    setSaved(false);
  };

  return <article className="settings-card runtime-settings" aria-busy={!!busy} aria-labelledby="runtime-settings-title">
    <div className="settings-card-heading">
      <div>
        <h3 id="runtime-settings-title">{t('settings.runtimeTitle')}</h3>
        <p className="muted">{t('settings.runtimeDescription')}</p>
      </div>
      {snapshot && <span className="status">{t('settings.runtimeRevision', { revision: snapshot.revision })}</span>}
    </div>
    {error && <Notice>{t(error)}</Notice>}
    {saved && <div className="notice success" role="status">{t('settings.runtimeSaved')}</div>}
    {busy === 'load' ? <LoadingState label={t('common.loading')} level="page" /> :
      !snapshot ? <div className="button-row"><Button disabled={!token} onClick={() => void request('load')}>
        {t(error ? 'common.retry' : 'settings.runtimeLoad')}
      </Button></div> :
      !rows.length ? <p className="settings-status-note">{t('settings.runtimeUnavailable')}</p> :
      <div className="request-config-scope">
        <p className="muted">{t('settings.runtimeTiming')}</p>
        {rows.map(({ key, policy, draft, invalid }) => {
          const id = `runtime-${key}`;
          const backup = key === 'raw_body_backup_enabled';
          const enabled = (draft === '' ? policy.inherited_value : Number(draft)) === 1;
          return <div className="request-config-row" key={key}>
            <label className="request-config-name" htmlFor={id}>{t(`settings.runtimeField.${key}`)}</label>
            <div className="request-config-input">
              {backup ? <Switch id={id} checked={enabled} disabled={!!busy} aria-describedby={`${id}-state`}
                onChange={(_, data) => edit(key, data.checked ? '1' : '0')} />
                : <Input id={id} inputMode="numeric" value={draft} placeholder={t('settings.runtimeInherit')}
                aria-invalid={invalid} aria-describedby={`${id}-state${invalid ? ` ${id}-error` : ''}`}
                disabled={!!busy} onChange={(_, data) => edit(key, data.value)} />}
              {backup && draft === '' && policy.source === 'operator' && <small role="status">
                {t(enabled ? 'settings.runtimeBackupInheritOn' : 'settings.runtimeBackupInheritOff')}
              </small>}
              {invalid && <small id={`${id}-error`} className="error-text" role="alert">{t('settings.runtimeRange', { min: policy.min, max: policy.max })}</small>}
              {draft !== '' && <Button appearance="subtle" size="small" disabled={!!busy}
                onClick={() => edit(key, '')}>{t('settings.requestConfigClearOverride')}</Button>}
            </div>
            <div className="request-config-state" id={`${id}-state`}>
              <span className="status">{t(`settings.runtimeSource.${policy.source}`)}</span>
              <small>{backup ? t(policy.value === 1 ? 'settings.runtimeBackupOn' : 'settings.runtimeBackupOff')
                : policy.projector_value === undefined ? t('settings.runtimeValue', { value: policy.value })
                : t('settings.runtimeWorkerValue', { value: policy.value, projector: policy.projector_value })}</small>
              {backup && <small>{t('settings.runtimeBackupHint')}</small>}
              {key === 'group_routing_preparation_timeout_millis' && <small>{t('settings.runtimeRoutingZero')}</small>}
              {key === 'oauth_refresh_ahead_seconds' && <small>{t('settings.runtimeOAuthRefreshHint')}</small>}
            </div>
          </div>;
        })}
        <div className="button-row">
          <Button appearance="primary" disabled={!!busy || !dirty || conflict || rows.some((row) => row.invalid)}
            onClick={() => void request('save')}>{t(busy ? 'common.loading' : 'common.save')}</Button>
          {error && <Button disabled={!!busy} onClick={() => void request('load')}>{t('settings.requestConfigReload')}</Button>}
          {dirty && <small>{t('settings.runtimeUnsaved')}</small>}
        </div>
      </div>}
  </article>;
}
