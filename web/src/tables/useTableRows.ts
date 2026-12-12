import { useMemo, useState } from 'react';

export interface TableColumn<T> {
  id: string;
  label: string;
  search?: (row: T) => string;
  value: (row: T) => string | number | null | undefined;
}
export interface TableSort { column: string; direction: 'ascending' | 'descending' }

/** Stable identity order survives API reordering even when locale comparison equates distinct IDs. */
export function compareTableEntries(
  left: { value: string | number | null | undefined; key: string },
  right: { value: string | number | null | undefined; key: string },
  direction: TableSort['direction'], collator: Intl.Collator,
): number {
  const a = left.value; const b = right.value;
  // Missing is never zero, and remains last in either direction.
  const absentA = a == null || (typeof a === 'number' && !Number.isFinite(a));
  const absentB = b == null || (typeof b === 'number' && !Number.isFinite(b));
  if (absentA !== absentB) return absentA ? 1 : -1;
  const order = absentA ? 0 : typeof a === 'number' && typeof b === 'number' ? a - b : collator.compare(String(a), String(b));
  return order * (direction === 'ascending' ? 1 : -1) || collator.compare(left.key, right.key)
    || (left.key < right.key ? -1 : left.key > right.key ? 1 : 0);
}

/** Filters and ordering operate on the complete loaded collection, before its DOM window. */
export function useTableRows<T>(rows: readonly T[], columns: readonly TableColumn<T>[], keyOf: (row: T) => string, locale: string, initialSort?: TableSort) {
  const [filters, setFilters] = useState<Record<string, string>>({});
  const [sort, setSort] = useState<TableSort | undefined>(initialSort);
  const collator = useMemo(() => new Intl.Collator(locale, { numeric: true, sensitivity: 'base' }), [locale]);
  const values = useMemo(() => {
    const active = columns.filter(column => filters[column.id]?.trim());
    const filtered = active.length ? rows.filter(row => active.every(column =>
      String(column.search?.(row) ?? column.value(row) ?? '').toLocaleLowerCase(locale).includes(filters[column.id].trim().toLocaleLowerCase(locale)))) : rows;
    const column = columns.find(column => column.id === sort?.column);
    if (!column || !sort) return filtered;
    return filtered.map(row => ({ row, value: column.value(row), key: keyOf(row) }))
      .sort((left, right) => compareTableEntries(left, right, sort.direction, collator)).map(entry => entry.row);
  }, [rows, columns, keyOf, locale, filters, sort, collator]);
  return {
    values, filters, sort,
    filter: (column: string, value: string) => setFilters(current => ({ ...current, [column]: value })),
    order: (column: string) => setSort(current => current?.column !== column ? { column, direction: 'ascending' }
      : current.direction === 'ascending' ? { column, direction: 'descending' } : undefined),
  };
}
