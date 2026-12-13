import { useI18n } from '../i18n';
import { DetailTooltip } from '../design-system';
import './pricingPresentation.css';

/** Namespaced audit records are not provider names or source URLs. */
export function isHistoricalPriceSource(source: string): boolean {
  return /^[a-z][\w-]*:(?!\/\/)/i.test(source);
}

export function PriceSource({ source }: { source: string }) {
  const { t } = useI18n();
  const label = isHistoricalPriceSource(source) ? t('pricing.historicalSource') : source === 'manual' ? t('pricing.manualSource') : source;
  return <DetailTooltip content={`${t('pricing.originalSource')}: ${label}`}><span className="price-provenance" tabIndex={0}>{label}</span></DetailTooltip>;
}
