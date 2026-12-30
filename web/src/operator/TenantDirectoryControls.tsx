import { useState } from 'react';
import { Button, Input } from '../design-system';
import { useI18n } from '../i18n';
import type { TenantView } from '../types';
import type { TenantPage, TenantPosition } from './tenantDirectory';

export function TenantDirectoryControls({ page, disabled, switchScope, onRead }: {
  page: TenantPage<TenantView>;
  disabled: boolean;
  switchScope?: boolean;
  onRead: (position: TenantPosition) => void;
}) {
  const { t } = useI18n();
  const [id, setId] = useState('');
  const { next, position: { after = [], exact } } = page;
  if (!next && !after.length && !exact) return null;
  const label = t(switchScope ? 'tenants.switch' : 'tenants.find');
  return <form className="tenant-directory-controls" role="search" aria-label={label} onSubmit={event => {
    event.preventDefault();
    if (id.trim() && !disabled) onRead({ exact: id.trim() });
  }}>
    <Input aria-label={label} placeholder={t('tenants.name')} autoComplete="off" maxLength={200} value={id} onChange={event => setId(event.target.value)} />
    <Button type="submit" disabled={disabled || !id.trim()}>{label}</Button>
    {(exact || after.length > 1) && <Button type="button" disabled={disabled} onClick={() => { setId(''); onRead({}); }}>{t('tenants.first')}</Button>}
    {after.length > 0 && <Button type="button" disabled={disabled} onClick={() => onRead({ after: after.slice(0, -1) })}>{t('routes.prevPage')}</Button>}
    {next && <Button type="button" disabled={disabled} onClick={() => onRead({ after: [...after, next] })}>{t('routes.nextPage')}</Button>}
  </form>;
}
