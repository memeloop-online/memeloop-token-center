import { cloneElement, useId, useRef, useState, type HTMLAttributes, type ReactElement, type ReactNode, type RefAttributes } from 'react';
import { Accordion, AccordionHeader, AccordionItem, AccordionPanel, Button, MessageBar, MessageBarActions, MessageBarBody, MessageBarTitle, Tooltip, useMergedRefs, type ButtonProps } from '@fluentui/react-components';

export function Notice({ children, title, action, intent = 'error', role = intent === 'error' ? 'alert' : 'status', ...attributes }: {
  children: ReactNode; title?: string; action?: ReactNode;
  intent?: 'error' | 'warning' | 'info'; role?: 'alert' | 'status';
}) {
  return <MessageBar {...attributes} className={`notice ${intent}`} intent={intent} role={role} layout="multiline">
    <MessageBarBody>{title && <MessageBarTitle>{title}</MessageBarTitle>}{children}</MessageBarBody>
    {action && <MessageBarActions>{action}</MessageBarActions>}
  </MessageBar>;
}

/** Layout only: interactive controls remain upstream Fluent components. */
export function DataSurface({ children, className = '', ...props }: HTMLAttributes<HTMLElement>) {
  return <section {...props} className={`mtc-data-surface ${className}`}>{children}</section>;
}

/** Supplemental noninteractive content only. Focus and tap expose the same detail as hover. */
export function DetailTooltip({ children, content }: {
  children: ReactElement<HTMLAttributes<HTMLElement> & RefAttributes<HTMLElement>>; content: ReactNode;
}) {
  const [visible, setVisible] = useState(false);
  const triggerRef = useRef<HTMLElement>(null);
  const explicitlyDismissed = useRef(false);
  const mergedTriggerRef = useMergedRefs(triggerRef, children.props.ref);
  return <Tooltip content={{ children: content, style: { maxWidth: 'min(240px, calc(100vw - 16px))', overflowWrap: 'anywhere' } }}
    positioning={{ strategy: 'fixed', overflowBoundary: 'window', flipBoundary: 'window', overflowBoundaryPadding: 8, autoSize: 'width' }}
    relationship="description" withArrow
    visible={visible} onVisibleChange={(event, data) => {
      // Hover ending must not dismiss a description whose trigger still owns focus.
      // Blur, Escape and document visibility changes retain Fluent's dismissal.
      const trigger = triggerRef.current;
      const focusedPointerLeave = event?.type === 'pointerleave' && trigger !== null
        && trigger.contains(trigger.ownerDocument.activeElement);
      if (data.documentKeyboardEvent?.key === 'Escape') explicitlyDismissed.current = true;
      // Keep an already visible focused description open after Fluent's hide timer.
      setVisible(data.visible || (focusedPointerLeave && !explicitlyDismissed.current));
    }}>
    {cloneElement(children, {
      ref: mergedTriggerRef,
      onFocus: (event) => {
        explicitlyDismissed.current = false;
        children.props.onFocus?.(event);
      },
      onPointerLeave: (event) => {
        children.props.onPointerLeave?.(event);
        const trigger = triggerRef.current;
        // Fluent suppresses false-to-false visibility callbacks when leaving
        // replaces a pending show timer. Preserve focus intent at the trigger.
        if (trigger?.contains(trigger.ownerDocument.activeElement) && !explicitlyDismissed.current) {
          setVisible(true);
        }
      },
      onKeyDown: (event) => {
        children.props.onKeyDown?.(event);
        if (event.key === 'Escape' && visible) {
          explicitlyDismissed.current = true;
          event.preventDefault();
          event.stopPropagation();
          setVisible(false);
        }
      },
      onClick: (event) => {
        children.props.onClick?.(event);
        if (!event.defaultPrevented) {
          explicitlyDismissed.current = false;
          setVisible(true);
        }
      },
    })}
  </Tooltip>;
}

export function FormSection({ title, description, children }: {
  title: string; description?: string; children: ReactNode;
}) {
  const id = useId();
  return <fieldset className="mtc-form-section" aria-describedby={description ? id : undefined}>
    <legend>{title}</legend>
    {description && <p id={id} className="mtc-secondary-text">{description}</p>}
    <div className="mtc-form-fields">{children}</div>
  </fieldset>;
}

/** Localized visible text is mandatory; do not turn ordinary actions into icon puzzles. */
export function ActionButton({ label, ...props }: Omit<Extract<ButtonProps, { as?: 'button' }>, 'children' | 'as'> & { label: string }) {
  return <Button {...props} as="button">{label}</Button>;
}

/** Standard advanced-settings disclosure; no native details/summary triangle styling. */
export function Disclosure({ title, children, defaultOpen = false, open, onOpenChange }: {
  title: string; children: ReactNode; defaultOpen?: boolean;
  open?: boolean; onOpenChange?: (open: boolean) => void;
}) {
  return <Accordion collapsible defaultOpenItems={open === undefined ? (defaultOpen ? ['content'] : []) : undefined}
    openItems={open === undefined ? undefined : open ? ['content'] : []}
    onToggle={(_, data) => onOpenChange?.(data.openItems.includes('content'))}>
    <AccordionItem value="content">
      <AccordionHeader>{title}</AccordionHeader>
      {/* Fluent's default motion unmounts on exit and defers visibility to an
          animation frame. Keep the panel mounted and synchronously hide it so
          validation focus need not wait for an animation duration. */}
      <AccordionPanel collapseMotion={{
        children: (_, props) => cloneElement(props.children, { hidden: !props.visible }),
      }}>{children}</AccordionPanel>
    </AccordionItem>
  </Accordion>;
}
