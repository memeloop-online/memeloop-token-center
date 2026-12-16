import { Button, DetailTooltip, Input } from '../design-system';
import { useI18n } from '../i18n';
import type { TableColumn, useTableRows } from './useTableRows';

export function TableColumnHeader<T>({ column, table, hint, filterLabel, filterHintId }: {
  filterLabel?: string | false; filterHintId?: string;
  column: TableColumn<T>; table: ReturnType<typeof useTableRows<T>>; hint?: string;
}) {
  const { t } = useI18n();
  const direction = table.sort?.column === column.id ? table.sort.direction : 'none';
  const action = <Button appearance="transparent" size="small" onClick={() => table.order(column.id)}>
    {column.label}<span aria-hidden="true">{direction === 'ascending' ? '↑' : direction === 'descending' ? '↓' : '↕'}</span>
  </Button>;
  return <th scope="col" aria-sort={direction}>
    <div className="table-column-controls">
      {hint ? <DetailTooltip content={hint}>{action}</DetailTooltip> : action}
      {filterLabel !== false && <Input size="small" placeholder={filterLabel}
        aria-label={filterLabel ?? `${t('filter.open')}: ${column.label}`} aria-describedby={filterHintId}
        value={table.filters[column.id] ?? ''} onChange={(_, data) => table.filter(column.id, data.value)} />}
    </div>
  </th>;
}
