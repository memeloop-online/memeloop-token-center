import { useEffect, useId, useMemo, useRef, useState, type KeyboardEvent } from 'react';
import { useAnchoredPopover } from '../useAnchoredPopover';
import { DetailTooltip } from '../design-system';
import './multiCombobox.css';

export interface ComboboxOption {
  value: string;
  label: string;
  description?: string;
  created?: boolean;
  disabled?: boolean;
  details?: string;
  chipDescription?: string;
}

interface MultiComboboxProps {
  label: string;
  options: ComboboxOption[];
  value: ComboboxOption[];
  onChange: (value: ComboboxOption[]) => void;
  placeholder: string;
  emptyText: string;
  removeLabel: (label: string) => string;
  allowCreate?: boolean;
  createLabel?: (value: string) => string;
  disabled?: boolean;
  hint?: string;
  onQueryChange?: (query: string) => void;
  loading?: boolean;
  loadingText?: string;
  error?: string;
  retryLabel?: string;
  onRetry?: () => void;
}

function normalized(value: string) {
  return value.trim().toLowerCase();
}

function rowsForQuery(options: ComboboxOption[], value: ComboboxOption[], query: string, allowCreate: boolean) {
  const selected = new Set(value.map((item) => item.value));
  const term = normalized(query);
  const available = options.filter((item) => !selected.has(item.value)
    && (!term || item.value.toLowerCase() === term || `${item.label} ${item.description ?? ''}`.toLowerCase().includes(term)));
  const canCreate = allowCreate && Boolean(term)
    && !options.some((item) => normalized(item.label) === term)
    && !value.some((item) => normalized(item.label) === term);
  return canCreate
    ? [...available, { value: `new:${query.trim()}`, label: query.trim(), created: true }]
    : available;
}

export function MultiCombobox({
  label, options, value, onChange, placeholder, emptyText, removeLabel, allowCreate = false,
  createLabel, disabled = false, hint, onQueryChange, loading = false, loadingText, error = '',
  retryLabel, onRetry,
}: MultiComboboxProps) {
  const id = useId();
  const inputRef = useRef<HTMLInputElement>(null);
  const [query, setQuery] = useState('');
  const [open, setOpen] = useState(false);
  const [activeIndex, setActiveIndex] = useState(-1);
  const expanded = open && !disabled;
  const { anchor, panel, position } = useAnchoredPopover<HTMLDivElement>(expanded, true);
  const rows = useMemo(() => rowsForQuery(options, value, query, allowCreate), [options, value, query, allowCreate]);
  const openFromControl = () => {
    if (disabled) return;
    inputRef.current?.focus();
    setOpen(true);
    // Pointer light-dismiss may close the native layer before React receives its
    // queued toggle event. Reopen the existing panel even when state is still true.
    const element = panel.current;
    if (element && !element.matches(':popover-open')) element.showPopover();
  };
  useEffect(() => { setActiveIndex(-1); }, [options, value]);
  useEffect(() => {
    if (expanded && activeIndex >= 0) panel.current?.querySelector(`#${CSS.escape(`${id}-option-${activeIndex}`)}`)?.scrollIntoView({ block: 'nearest' });
  }, [expanded, activeIndex, id, panel]);

  const choose = (item: ComboboxOption) => {
    if (item.disabled) return;
    onChange([...value, item]);
    setQuery('');
    onQueryChange?.('');
    setActiveIndex(-1);
    setOpen(true);
    inputRef.current?.focus();
  };

  const onKeyDown = (event: KeyboardEvent<HTMLInputElement>) => {
    if (event.nativeEvent.isComposing) return;
    if (event.key === 'ArrowDown') {
      event.preventDefault(); setOpen(true); setActiveIndex((current) => {
        const next = rows.findIndex((item, index) => index > current && !item.disabled);
        return next >= 0 ? next : current;
      });
    } else if (event.key === 'ArrowUp') {
      event.preventDefault(); setOpen(true); setActiveIndex((current) => {
        for (let index = current < 0 ? rows.length - 1 : current - 1; index >= 0; index--) if (!rows[index].disabled) return index;
        return current;
      });
    } else if (event.key === 'Enter' && expanded) {
      // Enter belongs to the open picker even when a search has no matches.
      // Do not let an empty result accidentally submit an enclosing editor.
      event.preventDefault();
      // React may not have committed the input/open state before a fast keyboard user presses Enter.
      const currentRows = rowsForQuery(options, value, event.currentTarget.value, allowCreate);
      const item = activeIndex >= 0 ? currentRows[activeIndex] : currentRows.find(item => !item.disabled);
      if (item) choose(item);
    } else if (event.key === 'Escape') {
      if (expanded) { event.preventDefault(); event.stopPropagation(); setOpen(false); }
    } else if (event.key === 'Backspace' && !query && value.length > 0) {
      onChange(value.slice(0, -1));
    }
  };

  return <div className={`multi-combobox${disabled ? ' disabled' : ''}`}>
    <label id={`${id}-label`} htmlFor={`${id}-input`}>{label}</label>
    {hint && <small className="field-hint" id={`${id}-hint`}>{hint}</small>}
    <div ref={anchor} className="multi-combobox-control" onClick={openFromControl}>
      {value.map((item) => <span className={`selection-chip${item.created ? ' pending' : ''}`} key={item.value}>
        {item.chipDescription && item.details ? <DetailTooltip content={item.details}><span className="selection-chip-label selection-chip-hierarchy" tabIndex={0} onClick={event => event.stopPropagation()}>
          <span>{item.label}</span><small>{item.chipDescription}</small>
        </span></DetailTooltip> : <span className="selection-chip-label" title={item.details}>{item.label}</span>}
        <button type="button" disabled={disabled} aria-label={removeLabel(item.label)} onClick={(event) => {
          event.stopPropagation(); onChange(value.filter((selectedItem) => selectedItem.value !== item.value));
          // The chip button unmounts after removal; retain a useful keyboard
          // position instead of dropping focus onto the document body.
          inputRef.current?.focus();
        }}>×</button>
      </span>)}
      <input
        id={`${id}-input`}
        ref={inputRef}
        role="combobox"
        aria-autocomplete="list"
        aria-expanded={expanded}
        aria-controls={expanded ? `${id}-listbox` : undefined}
        aria-activedescendant={expanded && activeIndex >= 0 && rows[activeIndex] ? `${id}-option-${activeIndex}` : undefined}
        aria-describedby={hint ? `${id}-hint` : undefined}
        autoComplete="off"
        disabled={disabled}
        placeholder={value.length === 0 ? placeholder : ''}
        value={query}
        onFocus={() => setOpen(true)}
        onBlur={(event) => { if (!panel.current?.contains(event.relatedTarget)) setOpen(false); }}
        onChange={(event) => {
          setQuery(event.target.value); setActiveIndex(-1); setOpen(true);
          onQueryChange?.(event.target.value);
        }}
        onKeyDown={onKeyDown}
      />
    </div>
    {expanded && <section ref={panel} className="combobox-popover multi-combobox-popover" popover="auto" tabIndex={-1} style={position}
      onToggle={(event) => {
        // Ignore a queued close from a panel that has since reopened or unmounted.
        if (event.target === event.currentTarget && panel.current === event.currentTarget
          && event.newState === 'closed' && !event.currentTarget.matches(':popover-open')) setOpen(false);
      }}
      onBlur={(event) => { if (!event.currentTarget.contains(event.relatedTarget) && event.relatedTarget !== inputRef.current) setOpen(false); }}>
      <div className="combobox-options" id={`${id}-listbox`} role="listbox" aria-labelledby={`${id}-label`} aria-busy={loading}>
        {rows.map((item, index) => <button
          type="button"
          role="option"
          tabIndex={-1}
          aria-selected={index === activeIndex}
          aria-disabled={item.disabled || undefined}
          disabled={item.disabled}
          title={item.details}
          className={index === activeIndex ? 'active' : ''}
          id={`${id}-option-${index}`}
          key={item.value}
          onMouseDown={(event) => event.preventDefault()}
          onMouseEnter={() => !item.disabled && setActiveIndex(index)}
          onClick={() => choose(item)}
        ><span>{item.created ? createLabel?.(item.label) ?? item.label : item.label}</span>{item.description && <small>{item.description}</small>}</button>)}
      </div>
      {loading && <div className="combobox-state" role="status">{loadingText}</div>}
      {!loading && error && <div className="combobox-state error" role="alert"><span>{error}</span>{onRetry && <button type="button" className="secondary" onMouseDown={(event) => event.preventDefault()} onClick={onRetry}>{retryLabel}</button>}</div>}
      {!loading && !error && rows.length === 0 && <div className="combobox-empty" role="status">{emptyText}</div>}
    </section>}
  </div>;
}
