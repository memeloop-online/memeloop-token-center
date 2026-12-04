import { useEffect, useState, type ReactNode } from 'react';
import { configureAppRouting } from './routes';
import { useI18n } from '../i18n';
import { Button, LoadingState } from '../design-system';

export function AppBootstrap({ children }: { children: ReactNode }) {
  const { t } = useI18n();
  const [status, setStatus] = useState<'loading' | 'ready' | 'unavailable'>(location.pathname === '/portal' ? 'ready' : 'loading');
  useEffect(() => {
    if (location.pathname === '/portal') return;
    const controller = new AbortController();
    void (async () => {
      try {
        const response = await fetch('/ui-assets/operator-login-mode', {
          signal: controller.signal, cache: 'no-store', credentials: 'same-origin', redirect: 'error',
        });
        const value: unknown = await response.json();
        if (!value || typeof value !== 'object' || !('unified' in value) || typeof value.unified !== 'boolean'
          || !('operator_origin' in value) || !(value.operator_origin === null || typeof value.operator_origin === 'string')) throw new Error('Invalid operator configuration');
        if (controller.signal.aborted) return;
        configureAppRouting(value.operator_origin, location.origin);
        const operator = value.operator_origin === location.origin || location.pathname === '/operator' || location.pathname.startsWith('/operator/');
        if (operator && (!response.ok || value.unified !== true)) throw new Error('Operator configuration unavailable');
        if (!operator && value.operator_origin === null && (!response.ok || value.unified !== false)) throw new Error('Invalid portal configuration');
        setStatus('ready');
      } catch { if (!controller.signal.aborted) setStatus('unavailable'); }
    })();
    return () => controller.abort();
  }, []);
  if (status === 'loading') return <LoadingState label={t('common.loading')} level="page" />;
  if (status === 'unavailable') return <div className="notice error" role="alert">{t('operator.signInUnavailable')}<Button onClick={() => location.reload()}>{t('operator.retrySignIn')}</Button></div>;
  return <>{children}</>;
}

