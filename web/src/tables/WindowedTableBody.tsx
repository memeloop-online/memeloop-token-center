import { cloneElement, useLayoutEffect, useMemo, useRef, useState, type HTMLAttributes, type KeyboardEvent, type ReactElement } from 'react';
import './windowedTable.css';

/** One measured window for native tables. Focused rows remain mounted while scrolling. */
export function WindowedTableBody<T>({ rows, rowKey, columnCount, focusRowKey, children }: {
  rows: readonly T[]; rowKey: (row: T) => string; columnCount: number; focusRowKey?: string;
  children: (row: T) => ReactElement<HTMLAttributes<HTMLTableRowElement>>;
}) {
  const body = useRef<HTMLTableSectionElement>(null);
  const heights = useRef(new Map<string, number>());
  const [measurement, measured] = useState(0);
  const [view, setView] = useState({ top: 0, height: typeof window === 'undefined' ? 600 : window.innerHeight * 0.7, bodyTop: 0 });
  const [focused, setFocused] = useState<string>();
  const pendingFocus = useRef<string | undefined>(undefined);
  const revealed = useRef<string | undefined>(undefined);
  const anchor = useRef<{ key: string; offset: number } | undefined>(undefined);
  const keys = useMemo(() => rows.map(rowKey), [rows, rowKey]);
  const indexes = useMemo(() => new Map(keys.map((key, index) => [key, index])), [keys]);
  const offsets = useMemo(() => {
    const values = [0];
    // An estimate affects only unmeasured scroll geometry, never the total accessible rows.
    const known = [...heights.current.values()];
    const estimate = known.length ? known.reduce((sum, height) => sum + height, 0) / known.length : 80;
    for (const key of keys) values.push(values[values.length - 1] + (heights.current.get(key) ?? estimate));
    return values;
  }, [keys, measurement]);
  const atOffset = (offset: number) => {
    let low = 0; let high = keys.length;
    while (low < high) { const middle = (low + high) >>> 1; if (offsets[middle + 1] <= offset) low = middle + 1; else high = middle; }
    return Math.min(low, Math.max(0, keys.length - 1));
  };
  const top = Math.max(0, view.top - view.bodyTop);
  const first = atOffset(Math.max(0, top - view.height));
  const last = Math.min(keys.length, atOffset(top + view.height * 2) + 1);
  const resident = new Set(Array.from({ length: Math.max(0, last - first) }, (_, index) => first + index));
  if (focused && indexes.has(focused)) resident.add(indexes.get(focused)!);
  const visible = [...resident].sort((a, b) => a - b);

  useLayoutEffect(() => {
    const section = body.current; const viewport = section?.closest<HTMLElement>('.windowed-table-scroll');
    if (!section || !viewport) return;
    const table = section.closest('table')!;
    table.setAttribute('aria-rowcount', String(rows.length + 1));
    table.setAttribute('aria-colcount', String(columnCount));
    const update = () => setView(current => {
      const next = { top: viewport.scrollTop, height: viewport.clientHeight, bodyTop: section.getBoundingClientRect().top - viewport.getBoundingClientRect().top + viewport.scrollTop };
      return current.top === next.top && current.height === next.height && current.bodyTop === next.bodyTop ? current : next;
    });
    const resize = new ResizeObserver(update);
    resize.observe(viewport); viewport.addEventListener('scroll', update, { passive: true }); update();
    return () => { resize.disconnect(); viewport.removeEventListener('scroll', update); };
  }, [rows.length, columnCount]);

  useLayoutEffect(() => {
    const valid = new Set(keys);
    for (const key of heights.current.keys()) if (!valid.has(key)) heights.current.delete(key);
    const viewport = body.current?.closest<HTMLElement>('.windowed-table-scroll');
    if (!viewport) return;
    const saved = anchor.current;
    if (saved) {
      const index = indexes.get(saved.key);
      viewport.scrollTop = index === undefined ? 0 : view.bodyTop + offsets[index] + saved.offset;
    }
  }, [indexes, offsets]);

  useLayoutEffect(() => {
    const section = body.current; if (!section) return;
    const observer = new ResizeObserver(entries => {
      let changed = false;
      for (const entry of entries) {
        const key = (entry.target as HTMLElement).dataset.windowKey;
        const height = entry.target.getBoundingClientRect().height;
        if (key && height > 0 && Math.abs((heights.current.get(key) ?? 0) - height) > 0.5) { heights.current.set(key, height); changed = true; }
      }
      if (changed) measured(value => value + 1);
    });
    for (const row of section.querySelectorAll('tr[data-window-key]')) observer.observe(row);
    const requested = pendingFocus.current;
    if (requested) {
      const row = [...section.querySelectorAll<HTMLElement>('tr[data-window-key]')].find(row => row.dataset.windowKey === requested);
      if (row) { row.focus({ preventScroll: true }); pendingFocus.current = undefined; }
    }
    return () => observer.disconnect();
  }, [keys, first, last, focused]);

  const reveal = (index: number, focus: boolean) => {
    const viewport = body.current?.closest<HTMLElement>('.windowed-table-scroll');
    if (!viewport || !keys[index]) return;
    if (focus) { pendingFocus.current = keys[index]; setFocused(keys[index]); }
    const target = view.bodyTop + offsets[index];
    if (target < viewport.scrollTop || target + offsets[index + 1] - offsets[index] > viewport.scrollTop + viewport.clientHeight) viewport.scrollTop = target;
    setView(current => ({ ...current, top: viewport.scrollTop }));
  };
  useLayoutEffect(() => {
    if (!focusRowKey) { revealed.current = undefined; return; }
    if (revealed.current !== focusRowKey && indexes.has(focusRowKey)) { revealed.current = focusRowKey; reveal(indexes.get(focusRowKey)!, true); }
  }, [focusRowKey, indexes]);
  useLayoutEffect(() => {
    const index = atOffset(top);
    if (keys[index]) anchor.current = { key: keys[index], offset: top - offsets[index] };
  }, [view.top, view.bodyTop, keys]);

  const keyboard = (event: KeyboardEvent<HTMLTableSectionElement>) => {
    // Never intercept arrows/Escape used by a cell's button, input, popover or copy action.
    if (!(event.target instanceof HTMLTableRowElement)) return;
    const index = indexes.get(event.target.dataset.windowKey ?? '');
    if (index === undefined) return;
    const target = event.key === 'ArrowDown' ? index + 1 : event.key === 'ArrowUp' ? index - 1
      : event.key === 'Home' ? 0 : event.key === 'End' ? rows.length - 1 : undefined;
    if (target === undefined) return;
    event.preventDefault(); reveal(Math.max(0, Math.min(rows.length - 1, target)), true);
  };
  const parts: ReactElement[] = [];
  let cursor = 0;
  const spacer = (from: number, to: number) => {
    if (to > from) parts.push(<tr key={`space-${from}`} aria-hidden="true" className="windowed-table-spacer"><td colSpan={columnCount} style={{ height: offsets[to] - offsets[from] }} /></tr>);
  };
  for (const index of visible) {
    spacer(cursor, index);
    const row = children(rows[index]);
    parts.push(cloneElement(row, { key: keys[index], 'aria-rowindex': index + 2, 'data-window-key': keys[index],
      tabIndex: row.props.tabIndex ?? (keys[index] === (focused && indexes.has(focused) ? focused : keys[0]) ? 0 : -1),
    } as HTMLAttributes<HTMLTableRowElement>));
    cursor = index + 1;
  }
  spacer(cursor, rows.length);
  return <tbody ref={body} onKeyDown={keyboard} onFocusCapture={event => {
    const row = (event.target as HTMLElement).closest<HTMLElement>('tr[data-window-key]');
    if (row) setFocused(row.dataset.windowKey);
  }}>{parts}</tbody>;
}
