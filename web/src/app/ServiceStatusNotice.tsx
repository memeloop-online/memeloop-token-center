import { useEffect, useState } from 'react';
import { Button, Notice } from '../design-system';
import { useI18n } from '../i18n';

const copy = {
  'zh-CN': {
    title: '服务状态', retry: '刷新状态',
    unknown: '暂时无法确认服务状态。',
    initializing: '服务正在启动，暂时无法读取数据或验证权限。请稍后重试。',
    database_storage_full: '数据库存储空间已满，无法保存更改。请联系管理员。',
    database_unavailable: '数据库暂时不可用，无法确认数据和权限。请稍后重试。',
    database_schema_outdated: '数据库结构需要更新，部分数据可能无法访问。请联系管理员。',
    initialization: '服务启动失败，暂时无法读取数据或验证权限。请联系管理员。',
    archive: '归档检查失败，部分会话内容可能延迟显示。请稍后查看。',
    readHealthy: '数据库可读取，写入尚未验证。',
    readUnknown: '当前数据库读取状态尚未确认。',
    history: '最近一次数据库故障', historyFull: '当时数据库报告存储空间已满。', historyUnavailable: '当时数据库连接不可用。',
  },
  en: {
    title: 'Service status', retry: 'Refresh status',
    unknown: 'Service status is temporarily unknown.',
    initializing: 'The service is starting. Data and permission checks are temporarily unavailable. Try again later.',
    database_storage_full: 'Database storage is full. Changes cannot be saved. Contact your administrator.',
    database_unavailable: 'The database is unavailable. Data and permissions cannot be verified. Try again later.',
    database_schema_outdated: 'The database schema needs an update. Some data may be unavailable. Contact your administrator.',
    initialization: 'The service failed to start. Data and permission checks are unavailable. Contact your administrator.',
    archive: 'The archive check failed. Some conversation content may appear later. Check again in a few minutes.',
    readHealthy: 'Database reads are available. Writes have not been verified.',
    readUnknown: 'Current database read status is unknown.',
    history: 'Last database failure', historyFull: 'The database reported full storage at that time.', historyUnavailable: 'The database connection was unavailable at that time.',
  },
} as const;

type Health = {
  status: 'ready' | 'degraded' | 'not_ready';
  error?: { code?: string };
  checks?: { database?: string; archive?: string };
  last_database_error?: { code: string; observed_at: number } | null;
};

export function ServiceStatusNotice() {
  const { locale } = useI18n();
  const text = copy[locale];
  const [health, setHealth] = useState<Health | null>();
  const [refresh, setRefresh] = useState(0);
  useEffect(() => {
    let active = true;
    let request: AbortController | undefined;
    const read = async () => {
      request?.abort();
      const controller = new AbortController();
      request = controller;
      try {
        const response = await fetch('/ui-assets/service-status', {
          cache: 'no-store', credentials: 'same-origin', redirect: 'error', signal: controller.signal,
        });
        const value = await response.json() as Health;
        if (![200, 503].includes(response.status) || !['ready', 'degraded', 'not_ready'].includes(value.status)) throw new Error();
        if (active && !controller.signal.aborted) setHealth(value);
      } catch {
        if (active && !controller.signal.aborted) setHealth(null);
      }
    };
    void read();
    const refreshVisible = () => { if (document.visibilityState === 'visible') void read(); };
    const interval = window.setInterval(refreshVisible, 30_000);
    document.addEventListener('visibilitychange', refreshVisible);
    return () => {
      active = false;
      request?.abort();
      window.clearInterval(interval);
      document.removeEventListener('visibilitychange', refreshVisible);
    };
  }, [refresh]);
  if (health === undefined || health?.status === 'ready' && !health.last_database_error) return null;
  const code = health?.error?.code;
  const message = !health ? text.unknown
    : code === 'service_initializing' ? text.initializing
    : code === 'database_storage_full' || code === 'database_unavailable' || code === 'database_schema_outdated' ? text[code]
    : code === 'database_initialization_failed' || code === 'application_initialization_failed' ? text.initialization
    : health.status === 'degraded' && health.checks?.archive === 'failed' ? text.archive
    : health.status === 'ready' ? undefined : text.unknown;
  const observed = health?.last_database_error;
  const last = observed && ['database_storage_full', 'database_unavailable'].includes(observed.code)
    && Number.isSafeInteger(observed.observed_at) && observed.observed_at >= 0 && observed.observed_at < 8_640_000_000_000
    ? observed : undefined;
  if (!message && !last) return null;
  const lastDate = last && new Date(last.observed_at * 1000);
  return <Notice title={text.title} intent={health?.status === 'not_ready' ? 'error' : message ? 'warning' : 'info'}
    action={<Button appearance="secondary" onClick={() => setRefresh((value) => value + 1)}>{text.retry}</Button>}>
      <p>{message ?? (health?.checks?.database === 'ok' ? text.readHealthy : text.readUnknown)}</p>
      {last && lastDate && <details key={`${last.code}:${last.observed_at}`}>
        <summary>{text.history}</summary>
        <p><time dateTime={lastDate.toISOString()}>{lastDate.toLocaleString(locale)}</time>{' '}
          {last.code === 'database_storage_full' ? text.historyFull : text.historyUnavailable}</p>
      </details>}
  </Notice>;
}
