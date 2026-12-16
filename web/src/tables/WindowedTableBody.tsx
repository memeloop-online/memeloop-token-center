import { cloneElement, useLayoutEffect, useMemo, useRef, useState, type HTMLAttributes, type KeyboardEvent, type ReactElement } from 'react';
import { TableRowHeights } from './TableRowHeights';
import './windowedTable.css';

function geometry(section: HTMLTableSectionElement, viewport: HTMLElement) {
  const page = viewport === document.documentElement;
  const table = section.closest('table')!;
  const header = table.tHead;
  const bar = page ? table.closest('.app-stage')?.querySelector('.app-context-bar') : null;
  const inset = Math.max(0, bar?.getBoundingClientRect().bottom ?? 0);
  const headerHeight = header?.offsetHeight ?? 0;
  if (page && header) {
    // Horizontal overflow captures CSS sticky. Move the original header with
    // the page while keeping its widths and horizontal offset native.
    const rect = table.getBoundingClientRect();
    const shift = Math.max(0, Math.min(inset - rect.top, rect.height - headerHeight));
    header.style.transform = `translateY(${shift}px)`;
    const clearance = `${inset + headerHeight}px`;
    if (table.style.getPropertyValue('--windowed-header-clearance') !== clearance) {
      table.style.setProperty('--windowed-header-clearance', clearance);
    }
  }
  const top = viewport.scrollTop;
  const origin = page ? inset : viewport.getBoundingClientRect().top;
  return { top, height: Math.max(1, viewport.clientHeight - inset - headerHeight),
    bodyTop: section.getBoundingClientRect().top - origin + top - headerHeight };
}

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
  const heightIndex = useMemo(() => new TableRowHeights(keys, heights.current), [keys]);
  const atOffset = (offset: number) => heightIndex.indexAt(offset);
  const top = Math.max(0, view.top - view.bodyTop);
  const first = atOffset(Math.max(0, top - view.height));
  const last = Math.min(keys.length, atOffset(top + view.height * 2) + 1);
  const resident = new Set(Array.from({ length: Math.max(0, last - first) }, (_, index) => first + index));
  if (focused && indexes.has(focused)) resident.add(indexes.get(focused)!);
  const visible = [...resident].sort((a, b) => a - b);

  const syncViewport = (section: HTMLTableSectionElement, viewport: HTMLElement) => {
    const next = geometry(section, viewport);
    const scroll = Math.max(0, next.top - next.bodyTop);
    const index = heightIndex.indexAt(scroll);
    anchor.current = next.top > next.bodyTop && scroll < heightIndex.offset(keys.length) && keys[index]
      ? { key: keys[index], offset: scroll - heightIndex.offset(index) } : undefined;
    setView(current => current.top === next.top && current.height === next.height && current.bodyTop === next.bodyTop ? current : next);
  };

  useLayoutEffect(() => {
    // This cleanup follows collection/order changes, never row measurements.
    for (const key of heights.current.keys()) if (!indexes.has(key)) heights.current.delete(key);
  }, [indexes]);

  useLayoutEffect(() => {
    const section = body.current; if (!section) return;
    const viewport = section.closest<HTMLElement>('.windowed-table-scroll') ?? document.documentElement;
    const saved = anchor.current;
    if (saved) {
      const index = indexes.get(saved.key);
      const { bodyTop } = geometry(section, viewport);
      viewport.scrollTop = bodyTop + (index === undefined ? 0 : heightIndex.offset(index) + saved.offset);
    }
    syncViewport(section, viewport);
  }, [heightIndex, measurement]);

  useLayoutEffect(() => {
    const section = body.current; if (!section) return;
    const viewport = section.closest<HTMLElement>('.windowed-table-scroll') ?? document.documentElement;
    const table = section.closest('table')!;
    table.setAttribute('aria-rowcount', String(keys.length + 1));
    table.setAttribute('aria-colcount', String(columnCount));
    const update = () => syncViewport(section, viewport);
    const resize = new ResizeObserver(update);
    const target = viewport === document.documentElement ? window : viewport;
    resize.observe(viewport);
    if (table.tHead) resize.observe(table.tHead);
    target.addEventListener('scroll', update, { passive: true });
    window.addEventListener('resize', update);
    update();
    return () => {
      resize.disconnect();
      target.removeEventListener('scroll', update);
      window.removeEventListener('resize', update);
    };
  }, [heightIndex, columnCount]);

  useLayoutEffect(() => {
    const section = body.current; if (!section) return;
    const observer = new ResizeObserver(entries => {
      let changed = false;
      for (const entry of entries) {
        const key = (entry.target as HTMLElement).dataset.windowKey;
        const height = entry.target.getBoundingClientRect().height;
        const index = key === undefined ? undefined : indexes.get(key);
        if (key && index !== undefined && height > 0) {
          heights.current.set(key, height);
          if (heightIndex.measure(index, height)) changed = true;
        }
      }
      if (changed) measured(value => value + 1);
    });
    for (const row of section.querySelectorAll('tr[data-window-key]')) observer.observe(row);
    const requested = pendingFocus.current;
    if (requested) {
      const row = [...section.querySelectorAll<HTMLElement>('tr[data-window-key]')].find(row => row.dataset.windowKey === requested);
      if (row) { pendingFocus.current = undefined; row.focus({ preventScroll: true }); }
    }
    return () => observer.disconnect();
  }, [heightIndex, first, last, focused]);

  const reveal = (index: number, focus: boolean) => {
    if (!body.current || !keys[index]) return;
    const viewport = body.current.closest<HTMLElement>('.windowed-table-scroll') ?? document.documentElement;
    if (focus) {
      // End/Home can target an already mounted (even already focused) row.
      // Such a no-op need not render; do not leave a deferred focus behind.
      const mounted = body.current.querySelector<HTMLElement>(`tr[aria-rowindex="${index + 2}"]`);
      pendingFocus.current = mounted ? undefined : keys[index];
      setFocused(keys[index]);
      mounted?.focus({ preventScroll: true });
    }
    const target = view.bodyTop + heightIndex.offset(index);
    if (target < viewport.scrollTop || target + heightIndex.height(index) > viewport.scrollTop + view.height) viewport.scrollTop = target;
    setView(current => ({ ...current, top: viewport.scrollTop }));
  };
  useLayoutEffect(() => {
    if (!focusRowKey) { revealed.current = undefined; return; }
    if (revealed.current !== focusRowKey && indexes.has(focusRowKey)) { revealed.current = focusRowKey; reveal(indexes.get(focusRowKey)!, true); }
  }, [focusRowKey, indexes]);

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
    if (to > from) parts.push(<tr key={`space-${from}`} aria-hidden="true" className="windowed-table-spacer"><td colSpan={columnCount} style={{ height: heightIndex.offset(to) - heightIndex.offset(from) }} /></tr>);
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
    if (row) {
      pendingFocus.current = undefined;
      setFocused(row.dataset.windowKey);
    }
  }}>{parts}</tbody>;
}
