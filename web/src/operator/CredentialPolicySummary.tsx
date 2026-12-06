import { formatCurrency, formatNumber } from '../format';
import { useI18n } from '../i18n';
import type { KeyView } from '../types';
import { enumLabel } from './scope/operatorShared';

export function CredentialPolicySummary({ policy, currency }: Pick<KeyView, 'policy' | 'currency'>) {
  const { t, locale } = useI18n();
  // Metered-unlimited does not enforce these shared admission limits. Large
  // values on prepaid credentials remain finite and must not read as unlimited.
  const unlimited = policy.enforcement_mode === 'metered_unlimited';
  if (unlimited) return <div className="policy-chips"><span>{t('policy.unlimited')}</span></div>;
  const rate = (value: number) => formatNumber(value, locale);
  const budget = (value: string | null) => value === null ? t('policy.notSet') : formatCurrency(value, currency, locale);
  return <div className="policy-chips">
    <span>{enumLabel(t, 'enforcementMode', policy.enforcement_mode)}</span>
    <span>RPM {rate(policy.requests_per_minute)}</span>
    <span>TPM {rate(policy.tokens_per_minute)}</span>
    <span>{t('self.concurrency')} {rate(policy.max_concurrency)}</span>
    <span>{t('budget.daily')}: {budget(policy.daily_budget)}</span>
    <span>{t('budget.weekly')}: {budget(policy.weekly_budget)}</span>
    <span>{t('budget.lifetime')}: {budget(policy.lifetime_budget)}</span>
  </div>;
}
