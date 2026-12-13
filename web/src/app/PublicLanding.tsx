import type { ReactNode } from 'react';
import { Button } from '../design-system';
import { useI18n } from '../i18n';
import { landingHtml, siteIconUrl, siteName } from '../siteBrand';
import { appHref, type AppSurface } from './routes';
import './PublicLanding.css';

const copy = {
  'zh-CN': {
    portal: '个人中心',
    operator: '管理中心',
    heading: '每次调用，清晰可见。',
    operatorIntro: '查看服务用量，管理模型路由与访问权限。',
    introduction: '站点介绍',
  },
  en: {
    portal: 'Personal portal',
    operator: 'Operator console',
    heading: 'See every request in context.',
    operatorIntro: 'Review service usage, manage model routing, and control access.',
    introduction: 'Site introduction',
  },
};

// Keep the deployment's presentation separate from the application's sign-in controls.
const introduction = landingHtml.trim() && `<!doctype html>
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; img-src data:; base-uri 'none'; form-action 'none'">
<meta name="color-scheme" content="light dark">${landingHtml}`;

export function PublicLanding({ surface, children }: { surface: AppSurface; children: ReactNode }) {
  const { locale, setLocale, t } = useI18n();
  const text = copy[locale];
  return <div className="public-landing">
    <header className="public-landing-header">
      <img src={siteIconUrl} alt="" width="36" height="36" />
      <strong>{siteName}</strong>
      <Button type="button" appearance="subtle" onClick={() => setLocale(locale === 'zh-CN' ? 'en' : 'zh-CN')}>
        {t(locale === 'zh-CN' ? 'language.en' : 'language.zh')}
      </Button>
    </header>
    <main className="public-landing-main">
      {introduction
        ? <iframe title={text.introduction} sandbox="" referrerPolicy="no-referrer" srcDoc={introduction} />
        : <div className="public-landing-intro">
          <p>{text.heading}</p>
          <span>{surface === 'portal' ? t('self.subtitle') : text.operatorIntro}</span>
        </div>}
      <section className={surface === 'portal' ? 'public-landing-access self-sign-in' : 'public-landing-access'}>
        <h1>{text[surface]}</h1>
        {children}
        {surface === 'operator' && <Button as="a" appearance="subtle" href={appHref('portal', 'overview')}>{text.portal}</Button>}
      </section>
    </main>
  </div>;
}
