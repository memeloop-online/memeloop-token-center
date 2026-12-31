export class ApiError extends Error {
  constructor(
    message: string,
    public readonly status: number,
    public readonly code?: string,
    public readonly requestId?: string,
    public readonly messageEn?: string,
    public readonly retryableReason?: string,
  ) {
    super(message);
  }
}

function responseRequestId(response: Response): string | undefined {
  const value = response.headers.get('x-mtc-request-id');
  return value && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(value)
    ? value : undefined;
}

/** Safe transport evidence; never include a URL, credentials or response text. */
export function apiDiagnosticMessage(reason: unknown, fallback: string, labels: { requestId: string; streamInterrupted: string }): string {
  if (!(reason instanceof ApiError)) return reason instanceof Error ? reason.message : fallback;
  const status = `HTTP ${reason.status}`;
  const detail = reason.code === 'sse_response_interrupted' ? labels.streamInterrupted : reason.message;
  const message = detail.includes(status) ? detail : `${detail} (${status})`;
  return reason.requestId ? `${message} · ${labels.requestId}: ${reason.requestId}` : message;
}

// This UI fence never authorizes a request; the server still validates its cookie.
let operatorWrites: { owner: object; sessionKey?: string; message: string; pending?: Promise<void>; revalidate?: (key: string) => void } | undefined;
export function registerOperatorSessionWrites(owner: object, message: string, revalidate?: (key: string) => void): void {
  operatorWrites = { owner, message, revalidate };
}
export function unregisterOperatorSessionWrites(owner: object): void {
  if (operatorWrites?.owner === owner) operatorWrites = undefined;
}
export function setOperatorSessionWrites(owner: object, sessionKey?: string, pending?: Promise<void>): void {
  if (operatorWrites?.owner === owner) {
    operatorWrites.sessionKey = sessionKey;
    operatorWrites.pending = pending;
  }
}

const isWrite = (init: RequestInit) => !['GET', 'HEAD', 'OPTIONS'].includes((init.method ?? 'GET').toUpperCase());

/** Keep human operator sessions in same-origin cookies; portal credentials stay owner-scoped. */
export function apiRequestInit(path: string, credential: string, init: RequestInit = {}): RequestInit {
  if (!path.startsWith('/') || path.startsWith('//') || /[\\\r\n\t]/.test(path)) throw new Error('API requests require a same-origin path');
  const url = new URL(path, 'https://mtc.invalid');
  const family = /^\/(internal|self)\/v1(?:\/|$)|^\/(v1)(?:\/|$)/.exec(path);
  const prefix = family?.[1] ? `/${family[1]}/v1` : family?.[2] ? '/v1' : undefined;
  if (!prefix || !(url.pathname === prefix || url.pathname.startsWith(`${prefix}/`))) throw new Error('API path escaped its scope');
  const headers = new Headers(init.headers);
  if (init.body && !headers.has('Content-Type')) headers.set('Content-Type', 'application/json');
  if (url.pathname === '/self/v1/stats' && (init.method ?? 'GET') === 'GET' && init.signal) {
    headers.set('X-MTC-Cancel-On-Close', '1');
  }
  if (prefix === '/internal/v1') {
    if (isWrite(init)
      && (!operatorWrites?.sessionKey || operatorWrites.sessionKey !== credential)) throw new Error(operatorWrites?.message ?? 'Operator session is not confirmed');
    headers.delete('Authorization');
    return { ...init, headers, credentials: 'same-origin', redirect: 'error' };
  }
  headers.set('Authorization', `Bearer ${credential}`);
  return { ...init, headers };
}

export async function apiResponse<T>(
  path: string,
  credential: string,
  init: RequestInit = {},
): Promise<{ data: T; headers: Headers }> {
  if (path.startsWith('/internal/v1/') && isWrite(init) && operatorWrites?.pending) {
    await operatorWrites.pending;
    init.signal?.throwIfAborted();
  }
  const response = await fetch(path, apiRequestInit(path, credential, init));
  // Discovery reads use an empty key. The scope owns identity even while
  // writes are paused, so let it match the rejecting request to its session.
  if (response.status === 401 && path.startsWith('/internal/v1/') && credential && !init.signal?.aborted) {
    operatorWrites?.revalidate?.(credential);
  }
  const requestId = responseRequestId(response);
  const text = await response.text();
  type ErrorEnvelope = { error?: { code?: string; message?: string; message_en?: string; reason?: unknown; retryable?: unknown } };
  let body: T | ErrorEnvelope = {} as T;
  if (text) {
    try { body = JSON.parse(text) as T | ErrorEnvelope; }
    catch {
      if (!response.ok) throw new ApiError(`HTTP ${response.status}`, response.status, undefined, requestId);
      throw new ApiError(`HTTP ${response.status}: invalid JSON response`, response.status, undefined, requestId);
    }
  }
  if (!response.ok) {
    const error = typeof body === 'object' && body && 'error' in body ? body.error : undefined;
    const retryableReason = error?.retryable === true && typeof error.reason === 'string' ? error.reason : undefined;
    throw new ApiError(error?.message ?? `HTTP ${response.status}`, response.status, error?.code, requestId, error?.message_en, retryableReason);
  }
  return { data: body as T, headers: response.headers };
}

export async function api<T>(path: string, credential: string, init: RequestInit = {}): Promise<T> {
  return (await apiResponse<T>(path, credential, init)).data;
}

const retryableReadStatuses = new Set([502, 503, 504]);

function waitForReadRetry(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(signal.reason);
  return new Promise((resolve, reject) => {
    const timeout = window.setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, milliseconds);
    const abort = () => {
      window.clearTimeout(timeout);
      reject(signal?.reason);
    };
    signal?.addEventListener('abort', abort, { once: true });
  });
}

interface ApiReadOptions {
  attempts?: number;
  /** Bounds all attempts and retry backoff as one user-visible operation. */
  totalTimeoutMilliseconds?: number;
  signal?: AbortSignal;
}

/**
 * Retry an idempotent JSON read across a short transient gateway or database
 * outage. Mutating requests intentionally continue to use `api` directly.
 */
export async function apiRead<T>(
  path: string,
  credential: string,
  { attempts = 4, totalTimeoutMilliseconds = 15_000, signal }: ApiReadOptions = {},
): Promise<T> {
  const deadline = AbortSignal.timeout(totalTimeoutMilliseconds);
  const operationSignal = signal ? AbortSignal.any([signal, deadline]) : deadline;
  let lastError: unknown;
  for (let attempt = 0; attempt < attempts; attempt += 1) {
    try {
      return await api<T>(path, credential, { signal: operationSignal });
    } catch (reason) {
      if (operationSignal.aborted) throw reason;
      lastError = reason;
      const retryable = reason instanceof TypeError
        || (reason instanceof DOMException && reason.name === 'TimeoutError')
        || (reason instanceof ApiError && retryableReadStatuses.has(reason.status));
      if (!retryable || attempt + 1 >= attempts) throw reason;
      await waitForReadRetry(150 * (2 ** attempt), operationSignal);
    }
  }
  throw lastError;
}

/**
 * Data-bearing SSE messages emitted by Token Center.
 *
 * Contract: every message has a non-empty `id` field. For request events this is
 * the request-event UUID and must equal `data.event_id`; callers use it together
 * with the JSON `event_at` value as the durable resume cursor.
 */
export interface SseMessage<T> {
  id: string;
  event: string;
  data: T;
}

function normalizeSseLineEndings(value: string): string {
  const trailingCarriageReturn = value.endsWith('\r');
  const complete = trailingCarriageReturn ? value.slice(0, -1) : value;
  return complete.replaceAll('\r\n', '\n').replaceAll('\r', '\n')
    + (trailingCarriageReturn ? '\r' : '');
}

function parseSseMessage<T>(message: string): SseMessage<T> | undefined {
  let id: string | undefined;
  let event = 'message';
  const data: string[] = [];
  for (const line of message.split('\n')) {
    if (!line || line.startsWith(':')) continue;
    const separator = line.indexOf(':');
    const field = separator < 0 ? line : line.slice(0, separator);
    const rawValue = separator < 0 ? '' : line.slice(separator + 1);
    const value = rawValue.startsWith(' ') ? rawValue.slice(1) : rawValue;
    if (field === 'data') data.push(value);
    else if (field === 'event') event = value || 'message';
    else if (field === 'id' && !value.includes('\0')) id = value;
  }
  if (data.length === 0) return undefined;
  if (!id) throw new Error('SSE data event is missing its required id field');
  return { id, event, data: JSON.parse(data.join('\n')) as T };
}

export async function streamSse<T>(
  path: string,
  credential: string,
  signal: AbortSignal,
  onEvent: (message: SseMessage<T>) => void,
  onOpen?: () => void,
): Promise<void> {
  const response = await fetch(path, apiRequestInit(path, credential, { signal }));
  await consumeSseResponse(response, signal, onEvent, onOpen);
}

export async function consumeSseResponse<T>(
  response: Response,
  signal: AbortSignal,
  onEvent: (message: SseMessage<T>) => void,
  onOpen?: () => void,
): Promise<void> {
  if (!response.ok) throw new ApiError(`HTTP ${response.status}`, response.status, undefined, responseRequestId(response));
  if (!response.body) throw new Error('浏览器不支持流式响应');
  onOpen?.();
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffered = '';
  try {
    while (!signal.aborted) {
      let chunk: ReadableStreamReadResult<Uint8Array>;
      try {
        chunk = await reader.read();
      } catch (reason) {
        if (signal.aborted) throw reason;
        throw new ApiError('SSE response interrupted or invalid', response.status, 'sse_response_interrupted', responseRequestId(response));
      }
      const { done, value } = chunk;
      if (done) {
        if (signal.aborted) return;
        throw new ApiError('SSE response interrupted or invalid', response.status, 'sse_response_interrupted', responseRequestId(response));
      }
      buffered = normalizeSseLineEndings(buffered + decoder.decode(value, { stream: true }));
      let boundary = buffered.indexOf('\n\n');
      while (boundary >= 0) {
        const parsed = parseSseMessage<T>(buffered.slice(0, boundary));
        buffered = buffered.slice(boundary + 2);
        if (parsed) onEvent(parsed);
        boundary = buffered.indexOf('\n\n');
      }
    }
  } finally {
    try { await reader.cancel(); } catch { /* Abort and remote close can already release the reader. */ }
    reader.releaseLock();
  }
}
