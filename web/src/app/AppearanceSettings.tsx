import { Field, Select } from '@fluentui/react-components';
import { useI18n } from '../i18n';

export function AppearanceSettings() {
  const { locale, themePreference, localePreference, setLocale, setTheme } = useI18n();
  const zh = locale === 'zh-CN';
  const automatic = zh ? '跟随浏览器' : 'Use browser preference';
  return <section className="mtc-data-surface app-appearance" aria-labelledby="app-appearance-title">
    <h2 id="app-appearance-title">{zh ? '外观与语言' : 'Appearance and language'}</h2>
    <Field label={zh ? '主题配色' : 'Color theme'}>
      <Select value={themePreference} onChange={(_, { value }) => setTheme(value === 'light' || value === 'dark' ? value : 'auto')}>
        <option value="auto">{automatic}</option>
        <option value="light">{zh ? '浅色' : 'Light'}</option>
        <option value="dark">{zh ? '深色' : 'Dark'}</option>
      </Select>
    </Field>
    <Field label={zh ? '语言' : 'Language'}>
      <Select value={localePreference} onChange={(_, { value }) => setLocale(value === 'zh-CN' || value === 'en' ? value : 'auto')}>
        <option value="auto">{automatic}</option>
        <option value="zh-CN">简体中文</option>
        <option value="en">English</option>
      </Select>
    </Field>
  </section>;
}
