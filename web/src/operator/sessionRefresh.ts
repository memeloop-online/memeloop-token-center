import type { RequestArchiveState, RequestEventKind, RequestSessionContext } from '../types.js';

// The realtime cadence still yields briefly so a burst of lifecycle events
// becomes one authoritative list/detail read instead of one read per event.
export const sessionEventRefreshDelayMs = 500;
export const defaultSessionRefreshInterval = 300_000;
export const sessionRefreshPreferenceKey = 'mtc.operator.session-refresh-ms.v1';
export const maxSessionSummaryIdentities = 100;

export function sessionRefreshDelayMs(intervalMs: number) {
  return intervalMs <= 0 ? sessionEventRefreshDelayMs : Math.max(sessionEventRefreshDelayMs, intervalMs);
}

export interface SessionIdentity {
  key_id: string;
  session_id: string;
}

export interface SessionEventIdentity {
  key_id: string;
  session_id: string | null;
  association: RequestSessionContext['association'] | null;
  request_id: string;
  event_kind: RequestEventKind;
  status_code: number | null;
  archive_state: RequestArchiveState;
}

function identityKey(identity: SessionEventIdentity) {
  return JSON.stringify(identity);
}

export function sessionIdentityKey(session: SessionIdentity) {
  return JSON.stringify([session.key_id, session.session_id]);
}

export function requestEventSessionIdentity(event: {
  key_id: string;
  request_id: string;
  event_kind: RequestEventKind;
  status_code: number | null;
  archive_state: RequestArchiveState;
  session_context?: {
    association: RequestSessionContext['association'];
    session_id: string | null;
  } | null;
}): SessionEventIdentity | undefined {
  if (!event.key_id) return undefined;
  const context = event.session_context;
  const eventFields = {
    request_id: event.request_id,
    event_kind: event.event_kind,
    status_code: event.status_code,
    archive_state: event.archive_state,
  };
  if (!context) return { key_id: event.key_id, session_id: null, association: null, ...eventFields };
  if (context.association === 'unlinked') {
    return { key_id: event.key_id, session_id: `unlinked:${event.key_id}`, association: 'unlinked', ...eventFields };
  }
  return {
    key_id: event.key_id, session_id: context.session_id || null, association: 'confirmed', ...eventFields,
  };
}

export function enqueueSessionEventIdentity(queue: Set<string>, event: Parameters<typeof requestEventSessionIdentity>[0]) {
  const identity = requestEventSessionIdentity(event);
  if (identity) queue.add(identityKey(identity));
}

export function drainSessionEventIdentities(queue: Set<string>) {
  const drained = new Set(queue);
  queue.clear();
  return drained;
}

/** A real start can add a member to a short, unqualified active page. */
export function sessionEventsStartNewActiveMember(
  eventIdentities: ReadonlySet<string>,
  current: ReadonlyArray<SessionIdentity>,
  keyId: string,
) {
  const loaded = new Set(current.map(sessionIdentityKey));
  return [...eventIdentities].some(value => {
    const event = JSON.parse(value) as SessionEventIdentity;
    return event.event_kind === 'started' && (event.association === 'confirmed' || event.association === 'unlinked')
      && event.session_id !== null
      && (!keyId || keyId === event.key_id) && !loaded.has(sessionIdentityKey({ key_id: event.key_id, session_id: event.session_id }));
  });
}

export function sessionSummaryTargets(
  eventIdentities: ReadonlySet<string>,
  state: '' | 'active' | 'has_errors' = '',
) {
  const targets = new Map<string, SessionIdentity>();
  let unknown = false;
  let activeMembershipChanged = false;
  for (const value of eventIdentities) {
    const event = JSON.parse(value) as SessionEventIdentity;
    // A terminal request can make an otherwise visible active session vanish.
    // The exact-summary endpoint correctly omits it, but cannot supply the
    // row that replaces it in the filtered first page. Refresh that one
    // coalesced terminal batch authoritatively instead of retaining a ghost.
    if (state === 'active' && (event.event_kind === 'finished' || event.event_kind === 'projected')) {
      activeMembershipChanged = true;
    }
    if (!event.session_id) {
      unknown = true;
      continue;
    }
    const target = { key_id: event.key_id, session_id: event.session_id };
    targets.set(sessionIdentityKey(target), target);
    if (event.event_kind === 'projected' && event.association === 'confirmed') {
      const formerUnlinked = { key_id: event.key_id, session_id: `unlinked:${event.key_id}` };
      targets.set(sessionIdentityKey(formerUnlinked), formerUnlinked);
    }
  }
  return {
    identities: [...targets.values()],
    requiresFullReload: unknown || activeMembershipChanged || targets.size > maxSessionSummaryIdentities,
  };
}

/** Select the first read without changing the active page's server filters. */
export function planSessionListRefresh({
  events, current, filters, firstPageSize, firstPageLimit, forceFullList = false,
}: {
  events: ReadonlySet<string>;
  current: ReadonlyArray<SessionIdentity>;
  filters: { state: '' | 'active' | 'has_errors'; q: string; model: string; keyId: string };
  firstPageSize: number;
  firstPageLimit: number;
  forceFullList?: boolean;
}) {
  const targets = sessionSummaryTargets(events, filters.state);
  const newActiveMember = firstPageSize < firstPageLimit && filters.state === 'active'
    && !filters.q.trim() && !filters.model.trim()
    && sessionEventsStartNewActiveMember(events, current, filters.keyId.trim());
  return { identities: targets.identities, requiresFullReload: forceFullList || targets.requiresFullReload || newActiveMember };
}

/** Run the selected read, including the necessary membership fallback. */
export async function readSessionListRefresh<T extends object>(plan: ReturnType<typeof planSessionListRefresh>, reads: {
  list: () => Promise<boolean>;
  summaries: (identities: SessionIdentity[]) => Promise<T | undefined>;
  applySummaries: (response: T) => boolean;
}): Promise<boolean> {
  if (plan.requiresFullReload) return reads.list();
  if (plan.identities.length === 0) return true;
  const response = await reads.summaries(plan.identities);
  if (!response) return false;
  if (reads.applySummaries(response)) return true;
  return reads.list();
}

function compareUtf8(left: string, right: string) {
  const leftBytes = new TextEncoder().encode(left);
  const rightBytes = new TextEncoder().encode(right);
  const length = Math.min(leftBytes.length, rightBytes.length);
  for (let index = 0; index < length; index += 1) {
    if (leftBytes[index] !== rightBytes[index]) return leftBytes[index] - rightBytes[index];
  }
  return leftBytes.length - rightBytes.length;
}

// PostgreSQL orders the cursor's text columns bytewise under the deployment's
// C.UTF-8 collation. Do not use localeCompare here: a locale-dependent merge
// can silently put a refreshed session on the wrong side of that cursor.
function compareSessionOrder(left: SessionIdentity & { last_activity_at: number }, right: SessionIdentity & { last_activity_at: number }) {
  return right.last_activity_at - left.last_activity_at
    || compareUtf8(right.session_id, left.session_id)
    || compareUtf8(right.key_id, left.key_id);
}

export function mergeIncrementalSessionSummaries<T extends SessionIdentity & { last_activity_at: number }>({
  current, updates, requested, firstPageSize, firstPageLimit, loadedOlder, serverHasMore,
}: {
  current: T[];
  updates: T[];
  requested: SessionIdentity[];
  firstPageSize: number;
  firstPageLimit: number;
  /** Older rows are already in `current`, after the authoritative first page. */
  loadedOlder: boolean;
  /** The server cursor still has rows after the loaded window. */
  serverHasMore: boolean;
}): { sessions: T[]; requiresFullReload: boolean } {
  const requestedKeys = new Set(requested.map(sessionIdentityKey));
  const updatesByKey = new Map(updates.map((summary) => [sessionIdentityKey(summary), summary]));
  const currentIndex = new Map(current.map((summary, index) => [sessionIdentityKey(summary), index]));
  if (current.slice(0, firstPageSize)
    .some((summary) => requestedKeys.has(sessionIdentityKey(summary)) && !updatesByKey.has(sessionIdentityKey(summary)))) {
    // An affected visible row disappeared or stopped matching the active
    // server-side filters. Only a new first-page query can fill that vacancy.
    return { sessions: current, requiresFullReload: true };
  }

  const firstPage = current.slice(0, firstPageSize);
  const boundary = firstPage.at(-1);
  const insertedKeys = new Set<string>();
  for (const update of updates) {
    const index = currentIndex.get(sessionIdentityKey(update));
    if (index === undefined) {
      if (firstPageSize < firstPageLimit || !boundary || compareSessionOrder(update, boundary) < 0) {
        return { sessions: current, requiresFullReload: true };
      }
      if (loadedOlder) {
        const tailBoundary = current.at(-1);
        // An unseen identity that belongs inside the loaded tail must be
        // inserted now. The existing cursor remains after `tailBoundary`, so
        // it neither skips this row nor duplicates it on Load older.
        if (!serverHasMore || !tailBoundary || compareSessionOrder(update, tailBoundary) < 0) {
          insertedKeys.add(sessionIdentityKey(update));
        }
        continue;
      }
      // A full first page without a server cursor was exhaustive. An unseen
      // older row needs an authoritative snapshot so it cannot become a
      // permanently inaccessible fifty-first item.
      if (!serverHasMore) return { sessions: current, requiresFullReload: true };
      continue;
    }
    if (index < firstPageSize && (loadedOlder || serverHasMore) && boundary && compareSessionOrder(update, boundary) > 0) {
      // A first-page row moving below the previous boundary can admit an
      // unseen row. Exact summaries cannot prove which row should replace it.
      return { sessions: current, requiresFullReload: true };
    }
    if (index >= firstPageSize && boundary && compareSessionOrder(update, boundary) < 0) {
      // A loaded tail row became recent enough to enter the first page.
      return { sessions: current, requiresFullReload: true };
    }
  }

  const replaced = current
    .filter((summary, index) => index < firstPageSize || !requestedKeys.has(sessionIdentityKey(summary))
      || updatesByKey.has(sessionIdentityKey(summary)))
    .map((summary) => updatesByKey.get(sessionIdentityKey(summary)) ?? summary);
  for (const update of updates) {
    if (insertedKeys.has(sessionIdentityKey(update))) replaced.push(update);
  }
  replaced.sort(compareSessionOrder);
  return { sessions: replaced, requiresFullReload: false };
}

export function sessionEventTargetsSelection(eventIdentities: ReadonlySet<string>, selected?: SessionIdentity) {
  if (!selected) return false;
  return [...eventIdentities].some((value) => {
    const event = JSON.parse(value) as SessionEventIdentity;
    if (event.key_id !== selected.key_id) return false;
    if (event.session_id === selected.session_id) return true;
    // A confirmed update removes the request from its former credential-
    // owned unlinked aggregate. The event exposes only the new identity, so
    // explicitly invalidate the old aggregate without touching another named
    // session on the same credential.
    return event.event_kind === 'projected' && event.association === 'confirmed' && event.session_id !== null
      && selected.session_id === `unlinked:${selected.key_id}`;
  });
}

export function sessionEventsRequireDetailRefresh(
  eventIdentities: ReadonlySet<string>,
  selected: SessionIdentity | undefined,
  detail: {
    session_id: string;
    requests: Array<{
      request_id: string;
      status_code: number | null;
      archive_state?: RequestArchiveState;
      session_context?: RequestSessionContext | null;
    }>;
  } | undefined,
) {
  if (!selected) return false;
  const relevant = [...eventIdentities]
    .map((value) => JSON.parse(value) as SessionEventIdentity)
    .filter((event) => event.key_id === selected.key_id && (event.session_id === selected.session_id
      || (event.event_kind === 'projected' && event.association === 'confirmed' && event.session_id !== null
        && selected.session_id === `unlinked:${selected.key_id}`)));
  if (relevant.length === 0) return false;
  if (!detail || detail.session_id !== selected.session_id) return true;
  return relevant.some((event) => {
    const recorded = detail.requests.find((request) => request.request_id === event.request_id);
    if (!recorded) return true;
    if (event.event_kind === 'started') return false;
    if (event.event_kind === 'archive_bound' || event.event_kind === 'archive_gap') {
      // Request and response spools transition independently. Their combined
      // archive_state can remain `pending` after the first side binds or gaps,
      // so the transition event itself is the convergence signal. The SSE
      // cursor deduplicates replay and each purpose emits only on transition.
      return true;
    }
    if (event.event_kind === 'projected') {
      if (selected.session_id === `unlinked:${selected.key_id}`) return true;
      return recorded.session_context?.association !== 'confirmed'
        || recorded.session_context.session_id !== selected.session_id;
    }
    return recorded.status_code === null || recorded.status_code !== event.status_code;
  });
}

export function mergeSessionPage<T extends SessionIdentity>({
  current, page, firstPageSize, loadedOlder, older, background, state,
}: {
  current: T[];
  page: T[];
  firstPageSize: number;
  loadedOlder: boolean;
  older: boolean;
  background: boolean;
  state: '' | 'active' | 'has_errors';
}) {
  if (background && loadedOlder && state === 'active') {
    // The active result set is volatile. A tail row that just became terminal is
    // no longer returned by the server, so retaining a cached tail would create
    // a ghost. Reset to the authoritative first page and expose its cursor again.
    return { sessions: page, firstPageSize: page.length, loadedOlder: false };
  }
  if (background && loadedOlder) {
    const keys = new Set(page.map((session) => `${session.key_id}:${session.session_id}`));
    const oldTail = current.slice(firstPageSize)
      .filter((session) => !keys.has(`${session.key_id}:${session.session_id}`));
    return { sessions: [...page, ...oldTail], firstPageSize: page.length, loadedOlder: true };
  }
  if (background || !older) {
    return { sessions: page, firstPageSize: page.length, loadedOlder: false };
  }
  const known = new Set(current.map((session) => `${session.key_id}:${session.session_id}`));
  return {
    sessions: [...current, ...page.filter((session) => !known.has(`${session.key_id}:${session.session_id}`))],
    firstPageSize,
    loadedOlder: true,
  };
}
