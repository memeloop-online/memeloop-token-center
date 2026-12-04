import type { ReactNode, Ref } from 'react';
import './pageHeader.css';

export type PageHeaderProps = {
  title: ReactNode;
  description?: ReactNode;
  eyebrow?: ReactNode;
  /** Caller owns the localized button, ref, disabled state and navigation guard. */
  back?: ReactNode;
  actions?: ReactNode;
  headingLevel?: 1 | 2 | 3;
  headingId?: string;
  headingRef?: Ref<HTMLHeadingElement>;
  headingTabIndex?: number;
  className?: string;
};

/** Presentation only. DOM and keyboard order always follow back, title, actions. */
export function PageHeader({ title, description, eyebrow, back, actions, headingLevel = 2, headingId, headingRef, headingTabIndex, className = '' }: PageHeaderProps) {
  const Heading = `h${headingLevel}` as 'h1' | 'h2' | 'h3';
  return <header className={`mtc-page-header ${className}`}>
    {back && <div className="mtc-page-header-back">{back}</div>}
    <div className="mtc-page-header-copy">
      {eyebrow && <span className="eyebrow">{eyebrow}</span>}
      <Heading id={headingId} ref={headingRef} tabIndex={headingTabIndex}>{title}</Heading>
      {description && <p className="mtc-page-header-description">{description}</p>}
    </div>
    {actions && <div className="mtc-page-header-actions">{actions}</div>}
  </header>;
}
