import { useEffect, useState } from 'react';
import { Button, Notice } from '../design-system';
import { useI18n } from '../i18n';

const copy = {
  'zh-CN': {
    title: '服务状态', retry: '刷新状态',
    unknown: '暂时无法确认服务状态。请稍后刷新状态。',
    initializing: '服务正在启动，暂时无法读取数据或验证权限。请稍后重试。',
    database_storage_full: '数据库存储空间已满，无法保存更改。请联系管理员。',
    database_unavailable: '数据库暂时不可用，无法确认数据和权限。请稍后重试。',
    database_schema_outdated: '数据库结构需要更新，部分数据可能无法访问。请联系管理员。',
    initialization: '服务启动失败，暂时无法读取数据或验证权限。请联系管理员。',
    archive: '归档检查失败，部分会话内容可能延迟显示。请稍后查看。',
    readHealthy: '当前数据库读取正常。若不确定更改是否已保存，请先刷新列表核对，避免重复提交。',
    readUnknown: '当前无法确认数据库读取状态。请稍后刷新状态，重新提交前先核对保存结果。',
    history: '最近一次数据库故障：', timeUnknown: '时间无法确认。', historyFull: '当时数据库报告存储空间已满。', historyUnavailable: '当时数据库连接不可用。',
  },
  en: {
    title: 'Service status', retry: 'Refresh status',
    unknown: 'Service status is temporarily unknown. Refresh the status in a moment.',
    initializing: 'The service is starting. Data and permission checks are temporarily unavailable. Try again later.',
    database_storage_full: 'Database storage is full. Changes cannot be saved. Contact your administrator.',
    database_unavailable: 'The database is unavailable. Data and permissions cannot be verified. Try again later.',
    database_schema_outdated: 'The database schema needs an update. Some data may be unavailable. Contact your administrator.',
    initialization: 'The service failed to start. Data and permission checks are unavailable. Contact your administrator.',
    archive: 'The archive check failed. Some conversation content may appear later. Check again in a few minutes.',
    readHealthy: 'Database reads are working now. If you are unsure whether a change was saved, refresh the list and check before submitting it again.',
    readUnknown: 'Database read status is unknown. Refresh the status in a moment and check your changes before submitting them again.',
    history: 'Last database failure:', timeUnknown: 'Time unknown.', historyFull: 'The database reported full storage at that time.', historyUnavailable: 'The database connection was unavailable at that time.',
  },
} as const;

type Health = {
  status: 'ready' | 'degraded' | 'not_ready';
  error?: { code?: string };
  checks?: { database?: string; database_write?: 'recently_verified' | 'unknown'; archive?: string };
  last_database_error?: { code: string; observed_at: number | null } | null;
};

function recentIncident(value: Health, now: number) {
  const observed = value.last_database_error;
  if (!observed || !['database_storage_full', 'database_unavailable'].includes(observed.code)) return null;
  // Each response may come from a different replica. Never reuse an earlier proof.
  if (value.checks?.database === 'ok' && value.checks.database_write === 'recently_verified') return null;
  const at = observed.observed_at;
  if (!at || !Number.isSafeInteger(at) || at < 0 || !Number.isFinite(now) || at * 1000 > now) {
    return { code: observed.code, observed_at: null };
  }
  return now - at * 1000 < 5 * 60_000 ? observed : null;
}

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
        if (!['ready', 'degraded', 'not_ready'].includes(value.status)
          || response.status !== (value.status === 'not_ready' ? 503 : 200)) throw new Error();
        if (!active || controller.signal.aborted) return;
        const serverTime = Date.parse(response.headers.get('date') ?? '');
        setHealth({ ...value, last_database_error: recentIncident(value, serverTime) });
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
  const code = health?.error?.code;
  const message = !health ? text.unknown
    : code === 'service_initializing' ? text.initializing
    : code === 'database_storage_full' || code === 'database_unavailable' || code === 'database_schema_outdated' ? text[code]
    : code === 'database_initialization_failed' || code === 'application_initialization_failed' ? text.initialization
    : health.checks?.database === 'failed' ? text.database_unavailable
    : health.checks?.archive === 'failed' ? text.archive
    : !code && health.status === 'ready' ? undefined : text.unknown;
  const last = health?.last_database_error;
  if (health === undefined || (!message && !last)) return null;
  const lastDate = last?.observed_at && new Date(last.observed_at * 1000);
  return <Notice title={text.title} intent={health?.status === 'not_ready' ? 'error' : message ? 'warning' : 'info'}
    action={<Button appearance="secondary" onClick={() => setRefresh((value) => value + 1)}>{text.retry}</Button>}>
      <p>{message ?? (health?.checks?.database === 'ok' ? text.readHealthy : text.readUnknown)}</p>
      {last && <p>{text.history} {lastDate ? <time dateTime={lastDate.toISOString()}>{lastDate.toLocaleString(locale)}</time> : text.timeUnknown}{' '}
        {last.code === 'database_storage_full' ? text.historyFull : text.historyUnavailable}</p>}
  </Notice>;
}
