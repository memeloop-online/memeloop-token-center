import { useEffect, useRef, useState } from 'react';
import { api } from '../api';
import { DrawerFrame } from '../components';
import { Field, Input, Notice, LoadingProgress, LoadingState } from '../design-system';
import { useI18n } from '../i18n';
import { tenantDisplayName } from '../tenantDisplayName';
import type { TenantManagementView } from '../types';
import { ResourceListStatusEmpty, ResourceListStatusFilterControl, useResourceListStatusFilter } from './ResourceListStatusFilter';
import { messageOf } from './scope/operatorShared';
import { TenantDirectoryControls } from './TenantDirectoryControls';
import { managementPath, OperatorSessionChangedError, readTenantPage, type TenantPage, type TenantPosition } from './tenantDirectory';

interface Props {
  token: string;
  epoch: string;
  signingOut: boolean;
  onSessionChanged: () => void;
  onChanged: (renamed?: { from: string; to: string }) => Promise<void>;
}

type TenantDialog = {
  kind: 'rename' | 'archive' | 'restore' | 'delete';
  tenant: TenantManagementView;
};

/**
 * Tenant lifecycle is intentionally separate from client-credential
 * management: callers create a tenant first, then place credentials and
 * routing resources inside it. Archiving preserves history; deletion is
 * rejected while the tenant still owns data.
 */
export function TenantManager({ token, epoch, signingOut, onSessionChanged, onChanged }: Props) {
  const { t, locale } = useI18n();
  const [page, setPage] = useState<TenantPage<TenantManagementView>>();
  const values = page?.rows;
  const paged = Boolean(page?.next || page?.position.after?.length || page?.position.exact);
  const [name, setName] = useState('');
  const [loading, setLoading] = useState(false);
  const [busy, setBusy] = useState('');
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');
  const [dialog, setDialog] = useState<TenantDialog>();
  const [renameDraft, setRenameDraft] = useState('');
  const request = useRef<AbortController | null>(null);
  const tokenRef = useRef(token);
  tokenRef.current = signingOut ? '' : token;

  async function load(position: TenantPosition = {}) {
    if (!token || tokenRef.current !== token) return;
    request.current?.abort();
    const controller = new AbortController();
    request.current = controller;
    const owns = () => !controller.signal.aborted && tokenRef.current === token;
    setLoading(true);
    try {
      const next = await readTenantPage(managementPath, position, {
        token, epoch, signal: controller.signal, failure: t('tenants.loadFailed'),
      });
      if (!owns()) return;
      setPage(next);
      setError('');
    } catch (reason) {
      if (!owns()) return;
      if (reason instanceof OperatorSessionChangedError) return onSessionChanged();
      setError(messageOf(reason, t('tenants.loadFailed')));
    } finally {
      if (owns()) setLoading(false);
    }
  }

  async function refresh(position: TenantPosition = {}, renamed?: { from: string; to: string }) {
    if (tokenRef.current !== token) return;
    await Promise.all([load(position), onChanged(renamed)]);
  }

  async function create() {
    const externalId = name.trim();
    if (!externalId) return;
    setBusy('create'); setMessage(''); setError('');
    try {
      const created = await api<TenantManagementView>(managementPath, token, {
        method: 'POST',
        headers: { 'Idempotency-Key': crypto.randomUUID() },
        body: JSON.stringify({ external_id: externalId }),
      });
      setName('');
      setMessage(t('tenants.created', { tenant: tenantDisplayName(created.external_id, locale) }));
      await refresh(paged ? { exact: created.external_id } : {});
    } catch (reason) {
      setError(messageOf(reason, t('common.requestFailed')));
    } finally {
      setBusy('');
    }
  }

  function openDialog(kind: TenantDialog['kind'], tenant: TenantManagementView) {
    setError('');
    setMessage('');
    if (kind === 'rename') setRenameDraft(tenant.external_id);
    setDialog({ kind, tenant });
  }

  function closeDialog() {
    if (!busy) setDialog(undefined);
  }

  async function rename(value: TenantManagementView, nextExternalId: string) {
    const externalId = nextExternalId.trim();
    if (!externalId || externalId === value.external_id) return;
    setBusy(`rename-${value.external_id}`); setMessage(''); setError('');
    try {
      const updated = await api<TenantManagementView>(`${managementPath}/${encodeURIComponent(value.external_id)}`, token, {
        method: 'PATCH', body: JSON.stringify({ external_id: externalId }),
      });
      setMessage(t('tenants.renamed', { tenant: tenantDisplayName(updated.external_id, locale) }));
      await refresh(paged ? { exact: updated.external_id } : {}, { from: value.external_id, to: updated.external_id });
      setDialog(undefined);
    } catch (reason) {
      setError(messageOf(reason, t('common.requestFailed')));
    } finally {
      setBusy('');
    }
  }

  async function archive(value: TenantManagementView, status: 'active' | 'archived') {
    const action = status === 'archived' ? 'archive' : 'restore';
    setBusy(`${action}-${value.external_id}`); setMessage(''); setError('');
    try {
      const updated = await api<TenantManagementView>(`${managementPath}/${encodeURIComponent(value.external_id)}/${action}`, token, { method: 'POST' });
      setMessage(t(status === 'archived' ? 'tenants.archivedMessage' : 'tenants.restored', { tenant: tenantDisplayName(updated.external_id, locale) }));
      await refresh(page?.position);
      setDialog(undefined);
    } catch (reason) {
      setError(messageOf(reason, t('common.requestFailed')));
    } finally {
      setBusy('');
    }
  }

  async function remove(value: TenantManagementView) {
    setBusy(`delete-${value.external_id}`); setMessage(''); setError('');
    try {
      await api<void>(`${managementPath}/${encodeURIComponent(value.external_id)}`, token, { method: 'DELETE' });
      setMessage(t('tenants.deleted', { tenant: tenantDisplayName(value.external_id, locale) }));
      await refresh();
      setDialog(undefined);
    } catch (reason) {
      setError(messageOf(reason, t('common.requestFailed')));
    } finally {
      setBusy('');
    }
  }

  useEffect(() => {
    setError('');
    setMessage('');
    setDialog(undefined);
    setPage(undefined);
    return () => { request.current?.abort(); request.current = null; tokenRef.current = ''; };
  }, [token, epoch]);

  useEffect(() => {
    tokenRef.current = signingOut ? '' : token;
    if (signingOut) {
      request.current?.abort();
      setLoading(!page);
    } else if (!request.current || (!page && request.current.signal.aborted)) {
      // A failed sign-out can resume a missing first page, never a pending
      // navigation or write. Keep an already validated page and its draft.
      void load();
    }
  }, [token, epoch, signingOut]);

  const statusFilter = useResourceListStatusFilter('tenants', '', values ?? [], (value) => value.status === 'active');
  const visible = page?.position.exact ? page.rows : statusFilter.values;

  function submitDialog() {
    if (!dialog || busy) return;
    if (dialog.kind === 'rename') { void rename(dialog.tenant, renameDraft); return; }
    if (dialog.kind === 'archive') { void archive(dialog.tenant, 'archived'); return; }
    if (dialog.kind === 'restore') { void archive(dialog.tenant, 'active'); return; }
    void remove(dialog.tenant);
  }

  const dialogTitle = dialog?.kind === 'rename'
    ? t('tenants.renameTitle')
    : dialog?.kind === 'archive'
      ? t('tenants.archiveTitle')
      : dialog?.kind === 'restore'
        ? t('tenants.restoreTitle')
        : t('tenants.deleteTitle');
  const dialogImpact = dialog?.kind === 'rename'
    ? t('tenants.renameImpact')
    : dialog?.kind === 'archive'
      ? t('tenants.archiveImpact')
      : dialog?.kind === 'restore'
        ? t('tenants.restoreImpact')
        : t('tenants.deleteImpact');
  const dialogAction = dialog?.kind === 'rename'
    ? t('tenants.rename')
    : dialog?.kind === 'archive'
      ? t('tenants.archive')
      : dialog?.kind === 'restore'
        ? t('tenants.restore')
        : t('tenants.delete');

  return <section className="panel tenant-manager" aria-busy={loading || Boolean(busy)}>
    <div className="panel-title tenant-manager-title"><div><h2>{t('tenants.title')}</h2><p className="muted">{t('tenants.description')}</p></div>{page && !page.position.exact && <>
      {paged && <span className="muted">{t('tenants.pageCount')}</span>}
      <ResourceListStatusFilterControl filter={statusFilter} inactiveLabel={t('tenants.archived')} />
    </>}</div>
    <div className="tenant-manager-body">
      <LoadingProgress active={loading && Boolean(values)} label={t('common.loading')} level="page" />
      {!dialog && error && <Notice>{error}</Notice>}
      {message && <div className="notice success" role="status">{message}</div>}
      <form className="tenant-create-row" onSubmit={(event) => { event.preventDefault(); void create(); }}>
        <Field label={{ children: t('tenants.name'), htmlFor: 'tenant-external-id' }}><Input id="tenant-external-id" name="tenant_external_id" autoComplete="off" value={name} maxLength={200} onChange={(event) => setName(event.target.value)} /></Field>
        <button type="submit" disabled={loading || busy === 'create' || !name.trim()}>{t('tenants.create')}</button>
      </form>
      {page && <TenantDirectoryControls page={page} disabled={loading || Boolean(busy) || signingOut} onRead={position => { setMessage(''); void load(position); }} />}
      {!values ? loading ? <LoadingState label={t('common.loading')} level="page" className="tenant-list-state" /> : <div className="empty tenant-list-state"><button type="button" className="secondary" onClick={() => void load()}>{t('common.retry')}</button></div> : <div className="account-list tenant-list">
        {visible.length === 0 && <ResourceListStatusEmpty totalCount={statusFilter.totalCount} normalLabel={t('tenants.active')} empty={t(page?.position.exact ? 'tenants.notFound' : paged ? 'tenants.noMore' : 'tenants.empty')} />}
        {visible.map((value) => {
          const isDefault = value.external_id === 'default';
          return <div className="managed-resource" key={value.external_id}>
            <div className="managed-resource-header"><div><b>{tenantDisplayName(value.external_id, locale)}</b><span className={`status ${value.status === 'active' ? 'ok' : 'pending'}`}>{t(`tenants.${value.status}`)}</span></div></div>
            {!isDefault && <div className="row-actions">
                <button type="button" className="secondary" disabled={Boolean(busy)} onClick={() => openDialog('rename', value)}>{t('tenants.rename')}</button>
                {value.status === 'active'
                  ? <button type="button" className="secondary" disabled={Boolean(busy)} onClick={() => openDialog('archive', value)}>{t('tenants.archive')}</button>
                  : <><button type="button" className="secondary" disabled={Boolean(busy)} onClick={() => openDialog('restore', value)}>{t('tenants.restore')}</button><button type="button" className="danger" disabled={Boolean(busy)} onClick={() => openDialog('delete', value)}>{t('tenants.delete')}</button></>}
              </div>}
          </div>;
        })}
      </div>}
    </div>
    {dialog && <DrawerFrame title={dialogTitle} eyebrow={t('tenants.title')} onClose={closeDialog}>
      <p className="tenant-dialog-object"><code>{tenantDisplayName(dialog.tenant.external_id, locale)}</code></p>
      <p className="tenant-dialog-impact">{dialogImpact}</p>
      {dialog.kind === 'rename' && <Field className="tenant-dialog-input" label={t('tenants.name')}><Input autoFocus value={renameDraft} maxLength={200} onChange={(event) => setRenameDraft(event.target.value)} /></Field>}
      {error && <Notice>{error}</Notice>}
      <div className="button-row tenant-dialog-actions"><button type="button" className="secondary" disabled={Boolean(busy)} onClick={closeDialog}>{t('common.cancel')}</button><button type="button" className={dialog.kind === 'delete' ? 'danger' : ''} disabled={Boolean(busy) || (dialog.kind === 'rename' && !renameDraft.trim())} onClick={submitDialog}>{busy ? t('common.loading') : dialogAction}</button></div>
    </DrawerFrame>}
  </section>;
}
