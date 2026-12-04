import { useId, useLayoutEffect, useRef, type ReactNode } from 'react';
import { Button, PageHeader } from '../design-system';
import { useI18n } from '../i18n';

/** One full-width work surface. Closing keeps the unsaved draft mounted. */
export function CreateJourney({ title, description, children, onOpen, open, onOpenChange, busy = false, className = '', showTrigger = true, closeLabel }: {
  title: string; description: string; children: ReactNode; onOpen?: () => void;
  open: boolean; onOpenChange: (open: boolean) => void; busy?: boolean; className?: string;
  /** False hides the closed-state trigger while keeping the mounted draft subtree. */
  showTrigger?: boolean;
  closeLabel?: string;
  /** @deprecated Shared page headers always place navigation first. */
  closePlacement?: 'start' | 'end';
}) {
  const { locale } = useI18n();
  const id = useId();
  const body = useRef<HTMLDivElement>(null);
  const toggle = useRef<HTMLButtonElement>(null);
  const previousOpen = useRef(open);
  const previousBusy = useRef(busy);
  const lastFocused = useRef<HTMLElement | null>(null);
  useLayoutEffect(() => {
    if (open && !previousOpen.current) body.current?.querySelector<HTMLElement>('input:not([type="hidden"]):not([disabled]), button:not([disabled])')?.focus();
    if (!open && previousOpen.current) toggle.current?.focus();
    previousOpen.current = open;
  }, [open]);
  useLayoutEffect(() => {
    if (open && previousBusy.current && !busy && lastFocused.current?.isConnected) lastFocused.current.focus();
    previousBusy.current = busy;
  }, [open, busy]);
  return <article className={`create-resource create-journey ${className}`} data-open={open} hidden={!open && !showTrigger}>
    {(open || showTrigger) && (open
      ? <PageHeader className="journey-heading" title={title} headingId={`${id}-title`} back={
        <Button ref={toggle} data-workspace-toggle appearance="subtle" disabled={busy} aria-expanded={open} aria-controls={id} onClick={() => onOpenChange(false)}>{closeLabel ?? (locale.startsWith('zh') ? '关闭' : 'Close')}</Button>
      } />
      : <div className="journey-heading"><Button ref={toggle} data-workspace-toggle appearance="primary" disabled={busy} aria-expanded={open} aria-controls={id} onClick={() => { onOpenChange(true); onOpen?.(); }}>{title}</Button></div>)}
    <div ref={body} id={id} hidden={!open} role="region" aria-label={title} onFocusCapture={event => { lastFocused.current = event.target as HTMLElement; }}>
      <p className="create-journey-description">{description}</p>
      <div className="create-resource-body form-panel">{children}</div>
    </div>
  </article>;
}
