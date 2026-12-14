import { useEffect, useRef, useState, type KeyboardEvent, type ReactNode } from 'react';
import { useI18n, type Locale } from '../i18n';
import { appHref, type AppRouteKey, type AppSurface } from './routes';
import { RouteErrorBoundary, type RouteErrorCopy } from './RouteErrorBoundary';
import type { PluginNavigationSection } from '../operator/pluginContributions';
import { NavigationGuardProvider, useGuardedNavigation, type NavigationGuard } from './NavigationGuard';
import { PageLoadingRegion } from '../design-system';
import { ServiceStatusNotice } from './ServiceStatusNotice';
import { siteName, siteIconUrl } from '../siteBrand';
import { identityCopy } from '../operator/identityCopy';
import { transportProxyGroupCopy } from '../operator/transportProxyGroupCopy';

interface NavigationItem {
  route: AppRouteKey;
  label: string;
  icon: IconName;
  primary?: boolean;
}

interface NavigationSection {
  id: string;
  label: string;
  items: NavigationItem[];
}

type IconName = 'overview' | 'requests' | 'sessions' | 'usage' | 'generations' | 'generate'
  | 'providers' | 'routes' | 'pricing' | 'tenants' | 'credentials' | 'service-credentials' | 'plugins' | 'settings'
  | 'activity' | 'chart' | 'database' | 'heart' | 'plug' | 'shield';

const labels = {
  'zh-CN': {
    portal: '个人中心', operator: '管理中心', skip: '跳到主要内容', menu: '打开导航', close: '关闭导航',
    collapse: '收起侧栏', expand: '展开侧栏', appearance: '外观与语言', workspace: '工作区',
    errorEyebrow: '页面加载失败', errorTitle: '暂时无法显示此页面', errorDescription: '页面模块未能完成加载。你可以先重试；如果问题仍然存在，请刷新页面。', errorRetry: '重试', errorRefresh: '刷新页面',
    monitoring: '监控', traffic: '流量配置', identity: '身份与权限', system: '系统', creation: '多模态',
    overview: '总览', requests: '请求', sessions: '会话', usage: '用量分析', generations: '生成任务', generate: '创建任务',
    providers: '上游服务', routes: '模型路由', pricing: '模型计费', credentials: '客户端凭据',
    'service-credentials': '服务凭据', plugins: '插件', 'system-settings': '系统设置',
  },
  en: {
    portal: 'Portal', operator: 'Operator', skip: 'Skip to main content', menu: 'Open navigation', close: 'Close navigation',
    collapse: 'Collapse sidebar', expand: 'Expand sidebar', appearance: 'Appearance and language', workspace: 'Workspace',
    errorEyebrow: 'Page load failed', errorTitle: 'This page cannot be displayed', errorDescription: 'A page module did not finish loading. Try again, or refresh the page if the problem continues.', errorRetry: 'Try again', errorRefresh: 'Refresh page',
    monitoring: 'Monitoring', traffic: 'Traffic configuration', identity: 'Identity and access', system: 'System', creation: 'Multimodal',
    overview: 'Overview', requests: 'Requests', sessions: 'Sessions', usage: 'Usage', generations: 'Generation jobs', generate: 'Create task',
    providers: 'Upstream services', routes: 'Model routes', pricing: 'Model pricing', credentials: 'Client credentials',
    'service-credentials': 'Service credentials', plugins: 'Plugins', 'system-settings': 'System settings',
  },
} as const;

function label(locale: Locale, key: keyof typeof labels.en) {
  return labels[locale][key];
}

function identityEntry(allowedRoutes?: ReadonlySet<string>): 'tenants' | 'service-credentials' {
  return allowedRoutes && !allowedRoutes.has('tenants') ? 'service-credentials' : 'tenants';
}

function navigation(surface: AppSurface, locale: Locale, pluginNavigation: PluginNavigationSection[], allowedRoutes?: ReadonlySet<string>): NavigationSection[] {
  const item = (route: AppRouteKey, icon: IconName = route as IconName, primary = false): NavigationItem => ({
    route,
    icon,
    primary,
    label: route === 'tenants' ? identityCopy(locale).title : route === 'proxy-groups' ? transportProxyGroupCopy(locale).pageTitle : label(locale, route as keyof typeof labels.en),
  });
  if (surface === 'portal') return [
    { id: 'workspace', label: label(locale, 'workspace'), items: [item('overview'), item('requests'), item('sessions'), item('usage')] },
    { id: 'creation', label: label(locale, 'creation'), items: [item('generations'), item('generate', 'generate', true)] },
  ];
  const identity: NavigationItem = { ...item('tenants'), route: identityEntry(allowedRoutes) };
  const sections: NavigationSection[] = [
    { id: 'monitoring', label: label(locale, 'monitoring'), items: [item('overview'), item('requests'), item('sessions'), item('usage')] },
    { id: 'traffic', label: label(locale, 'traffic'), items: [item('providers'), item('proxy-groups', 'plug'), item('routes'), item('pricing')] },
    { id: 'identity', label: label(locale, 'identity'), items: [identity, item('credentials')] },
    { id: 'system', label: label(locale, 'system'), items: [item('plugins'), item('system-settings', 'settings')] },
  ];
  for (const pluginSection of pluginNavigation) {
    const pluginItems = pluginSection.items.map((entry) => ({ route: entry.route as AppRouteKey, label: entry.label, icon: entry.icon as IconName }));
    const existing = sections.find((section) => section.id === pluginSection.id);
    if (existing) existing.items.push(...pluginItems);
    else sections.push({ id: pluginSection.id, label: pluginSection.label, items: pluginItems });
  }
  if (!allowedRoutes) return sections;
  return sections
    .map(section => ({ ...section, items: section.items.filter(entry => allowedRoutes.has(entry.route)) }))
    .filter(section => section.items.length > 0);
}

function NavIcon({ name }: { name: IconName }) {
  const paths: Record<IconName, ReactNode> = {
    overview: <><rect x="3" y="3" width="7" height="7" rx="1" /><rect x="14" y="3" width="7" height="7" rx="1" /><rect x="3" y="14" width="7" height="7" rx="1" /><rect x="14" y="14" width="7" height="7" rx="1" /></>,
    requests: <><path d="M4 7h16M4 12h11M4 17h8" /><path d="m17 15 3 3-3 3" /></>,
    sessions: <><circle cx="8" cy="8" r="3" /><circle cx="17" cy="16" r="3" /><path d="M10.5 9.7 14.5 14M5.5 10.5 4 18h10" /></>,
    usage: <><path d="M4 19V9M10 19V4M16 19v-7M22 19H2" /></>,
    generations: <><path d="M4 5h16v14H4z" /><path d="m7 15 3-3 3 3 3-4 2 3" /><circle cx="9" cy="9" r="1" /></>,
    generate: <><path d="M12 3v18M3 12h18" /><path d="m17 4 .5 1.5L19 6l-1.5.5L17 8l-.5-1.5L15 6l1.5-.5z" /></>,
    providers: <><path d="M12 2v7M12 15v7M4.2 6.5l6.1 3.5M13.7 14l6.1 3.5M19.8 6.5 13.7 10M10.3 14l-6.1 3.5" /><circle cx="12" cy="12" r="3" /></>,
    routes: <><path d="M4 5h7a4 4 0 0 1 4 4v10M20 5h-2a3 3 0 0 0-3 3" /><path d="m11 16 4 4 4-4" /></>,
    pricing: <><path d="M12 3v18M17 7.5C17 5.6 14.8 4 12 4S7 5.6 7 7.5 9.2 11 12 11s5 1.6 5 3.5S14.8 18 12 18s-5-1.6-5-3.5" /></>,
    tenants: <><circle cx="12" cy="8" r="3" /><path d="M5 21v-2a7 7 0 0 1 14 0v2M4 13h4M16 13h4" /></>,
    credentials: <><circle cx="9" cy="8" r="4" /><path d="M3 21v-2a6 6 0 0 1 12 0v2M16 11h5M19 8v6" /></>,
    'service-credentials': <><rect x="3" y="5" width="18" height="14" rx="2" /><path d="M7 10h5M7 14h8M17 9v6" /></>,
    plugins: <><path d="M8 3v5H3v8h5v5h8v-5h5V8h-5V3z" /></>,
    settings: <><circle cx="12" cy="12" r="3" /><path d="M19.4 15a1.7 1.7 0 0 0 .3 1.9l.1.1-2.7 2.7-.1-.1a1.7 1.7 0 0 0-1.9-.3l-.8.4a1.7 1.7 0 0 0-1 1.5v.2H9.5v-.2a1.7 1.7 0 0 0-1-1.5l-.8-.4a1.7 1.7 0 0 0-1.9.3l-.1.1L3 17l.1-.1a1.7 1.7 0 0 0 .3-1.9L3 14.2a1.7 1.7 0 0 0-1.5-1H1.4V9.5h.2a1.7 1.7 0 0 0 1.5-1l.4-.8a1.7 1.7 0 0 0-.3-1.9L3 5.7 5.7 3l.1.1a1.7 1.7 0 0 0 1.9.3l.8-.4a1.7 1.7 0 0 0 1-1.5v-.2h3.8v.2a1.7 1.7 0 0 0 1 1.5l.8.4a1.7 1.7 0 0 0 1.9-.3l.1-.1 2.7 2.7-.1.1a1.7 1.7 0 0 0-.3 1.9l.4.8a1.7 1.7 0 0 0 1.5 1h.2v3.8h-.2a1.7 1.7 0 0 0-1.5 1z" /></>,
    activity: <><path d="M3 12h4l2-6 4 12 2-6h6" /></>,
    chart: <><path d="M4 19V5M4 19h17" /><path d="m7 15 4-4 3 2 5-7" /></>,
    database: <><ellipse cx="12" cy="5" rx="8" ry="3" /><path d="M4 5v7c0 1.7 3.6 3 8 3s8-1.3 8-3V5M4 12v7c0 1.7 3.6 3 8 3s8-1.3 8-3v-7" /></>,
    heart: <><path d="M20.8 8.2c0 6-8.8 11.8-8.8 11.8S3.2 14.2 3.2 8.2A4.3 4.3 0 0 1 12 6.7a4.3 4.3 0 0 1 8.8 1.5Z" /></>,
    plug: <><path d="M8 3v6M16 3v6M6 9h12v3a6 6 0 0 1-12 0V9ZM12 18v3" /></>,
    shield: <><path d="M12 3 20 6v5c0 5-3.4 8.2-8 10-4.6-1.8-8-5-8-10V6l8-3Z" /><path d="m8.5 12 2.2 2.2 4.8-4.8" /></>,
  };
  return <svg aria-hidden="true" className="app-nav-icon" fill="none" viewBox="0 0 24 24" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round">{paths[name]}</svg>;
}

interface AppShellProps {
  surface: AppSurface;
  route: AppRouteKey;
  onNavigate: ((route: AppRouteKey) => void) & { navigationGuard?: NavigationGuard };
  children: ReactNode;
  pluginNavigation?: PluginNavigationSection[];
  allowedRoutes?: ReadonlySet<string>;
  account?: ReactNode;
}

export function AppShell(props: AppShellProps) {
  return <NavigationGuardProvider controller={props.onNavigate.navigationGuard}><AppShellContent {...props} /></NavigationGuardProvider>;
}

function AppShellContent({ surface, route, onNavigate, children, pluginNavigation = [], allowedRoutes, account }: AppShellProps) {
  const { locale, setLocale, t } = useI18n();
  const guardedNavigation = useGuardedNavigation();
  const [collapsed, setCollapsed] = useState(() => localStorage.getItem('mtc-sidebar-collapsed') === 'true');
  const [mobileOpen, setMobileOpen] = useState(false);
  const [theme, setTheme] = useState<'dark' | 'light'>(() => document.documentElement.dataset.theme === 'light' ? 'light' : 'dark');
  const navigationSections = navigation(surface, locale, pluginNavigation, allowedRoutes);
  const navigationItems = navigationSections.flatMap((section) => section.items);
  const navRefs = useRef<Array<HTMLAnchorElement | null>>([]);
  const sidebarRef = useRef<HTMLElement>(null);
  const mobileMenuRef = useRef<HTMLButtonElement>(null);
  const mobileCloseRef = useRef<HTMLButtonElement>(null);
  const restoreMobileFocus = useRef(true);
  const previousRoute = useRef(route);
  const navigationRoute = surface === 'operator' && route === 'service-credentials'
    ? identityEntry(allowedRoutes) : surface === 'operator' && route === 'generations' ? 'requests' : route;
  const activeLabel = navigationItems.find((item) => item.route === navigationRoute)?.label ?? label(locale, surface);
  const routeErrorCopy: RouteErrorCopy = {
    eyebrow: label(locale, 'errorEyebrow'),
    title: label(locale, 'errorTitle'),
    description: label(locale, 'errorDescription'),
    retry: label(locale, 'errorRetry'),
    refresh: label(locale, 'errorRefresh'),
  };

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    localStorage.setItem('mtc-theme', theme);
    document.querySelector<HTMLMetaElement>('meta[name="theme-color"]')?.setAttribute('content', theme === 'light' ? '#f4f7f5' : '#071014');
  }, [theme]);
  useEffect(() => {
    const mobileViewport = window.matchMedia('(max-width: 900px)');
    const closeWhenDesktop = (event: MediaQueryListEvent) => { if (!event.matches) setMobileOpen(false); };
    mobileViewport.addEventListener('change', closeWhenDesktop);
    return () => mobileViewport.removeEventListener('change', closeWhenDesktop);
  }, []);
  useEffect(() => {
    if (!mobileOpen) return;
    const opener = document.activeElement instanceof HTMLElement ? document.activeElement : mobileMenuRef.current;
    const productApp = sidebarRef.current?.closest<HTMLElement>('.product-app');
    const stage = productApp?.querySelector<HTMLElement>(':scope > .app-stage');
    const skipLink = productApp?.querySelector<HTMLElement>(':scope > .app-skip-link');
    const previousOverflow = document.body.style.overflow;
    const stageWasInert = stage?.inert ?? false;
    const skipWasInert = skipLink?.inert ?? false;
    if (stage) stage.inert = true;
    if (skipLink) skipLink.inert = true;
    document.body.style.overflow = 'hidden';
    const focusFrame = requestAnimationFrame(() => mobileCloseRef.current?.focus());
    const keydown = (event: globalThis.KeyboardEvent) => {
      if (event.key === 'Escape') {
        event.preventDefault();
        setMobileOpen(false);
        return;
      }
      if (event.key !== 'Tab' || !sidebarRef.current) return;
      const focusable = Array.from(sidebarRef.current.querySelectorAll<HTMLElement>('button:not([disabled]), a[href], [tabindex]:not([tabindex="-1"])'))
        .filter((element) => !element.inert && element.getAttribute('aria-hidden') !== 'true' && element.getClientRects().length > 0);
      if (!focusable.length) {
        event.preventDefault();
        sidebarRef.current.focus();
        return;
      }
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (event.shiftKey && (document.activeElement === first || !sidebarRef.current.contains(document.activeElement))) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && (document.activeElement === last || !sidebarRef.current.contains(document.activeElement))) {
        event.preventDefault();
        first.focus();
      }
    };
    document.addEventListener('keydown', keydown);
    return () => {
      cancelAnimationFrame(focusFrame);
      document.removeEventListener('keydown', keydown);
      if (stage) stage.inert = stageWasInert;
      if (skipLink) skipLink.inert = skipWasInert;
      document.body.style.overflow = previousOverflow;
      if (restoreMobileFocus.current && opener?.isConnected) opener.focus();
      restoreMobileFocus.current = true;
    };
  }, [mobileOpen]);
  useEffect(() => {
    document.title = `${activeLabel} · ${siteName}`;
    if (previousRoute.current === route) return;
    previousRoute.current = route;
    setMobileOpen(false);
  }, [activeLabel, route]);

  const changeCollapsed = () => setCollapsed((current) => {
    localStorage.setItem('mtc-sidebar-collapsed', String(!current));
    return !current;
  });
  const changeTheme = () => setTheme((current) => current === 'dark' ? 'light' : 'dark');
  const changeLocale = () => setLocale(locale === 'zh-CN' ? 'en' : 'zh-CN');
  const navigate = (nextRoute: AppRouteKey) => {
    if (nextRoute === route) { setMobileOpen(false); return; }
    void guardedNavigation(() => {
      restoreMobileFocus.current = false;
      setMobileOpen(false);
      onNavigate(nextRoute);
      requestAnimationFrame(() => {
        window.scrollTo({ top: 0, left: 0, behavior: 'auto' });
        document.getElementById('app-main-content')?.focus({ preventScroll: true });
      });
    });
  };
  const onNavigationKeyDown = (event: KeyboardEvent<HTMLAnchorElement>, index: number) => {
    let next = index;
    if (event.key === 'ArrowDown' || event.key === 'ArrowRight') next = (index + 1) % navigationItems.length;
    else if (event.key === 'ArrowUp' || event.key === 'ArrowLeft') next = (index - 1 + navigationItems.length) % navigationItems.length;
    else if (event.key === 'Home') next = 0;
    else if (event.key === 'End') next = navigationItems.length - 1;
    else return;
    event.preventDefault();
    navRefs.current[next]?.focus();
  };

  const docsLabel = locale === 'zh-CN' ? '文档' : 'Documentation';
  const docsTitle = locale === 'zh-CN' ? '文档（在新标签页打开）' : 'Documentation (opens in a new tab)';
  let itemIndex = 0;
  return <div className={`product-app ${collapsed ? 'is-sidebar-collapsed' : ''} ${mobileOpen ? 'is-mobile-nav-open' : ''}`}>
    <a className="app-skip-link" href="#app-main-content">{label(locale, 'skip')}</a>
    {mobileOpen && <div className="app-nav-backdrop" aria-hidden="true" onMouseDown={() => setMobileOpen(false)} />}
    <aside className="app-sidebar" id="app-sidebar" aria-label={label(locale, surface)} aria-modal={mobileOpen ? true : undefined} role={mobileOpen ? 'dialog' : undefined} ref={sidebarRef} tabIndex={mobileOpen ? -1 : undefined}>
      <div className="app-brand">
        <img src={siteIconUrl} alt="" />
        <span><b title={siteName}>{siteName}</b><small>{label(locale, surface)}</small></span>
        <button className="app-mobile-close" ref={mobileCloseRef} type="button" aria-label={label(locale, 'close')} onClick={() => setMobileOpen(false)}>×</button>
      </div>
      <nav className="app-navigation" aria-label={label(locale, surface)}>
        {navigationSections.map((section) => <section className="app-nav-section" key={section.id} aria-labelledby={`app-nav-section-${section.id}`}>
          <h2 id={`app-nav-section-${section.id}`}>{section.label}</h2>
          {section.items.map((item) => {
            const index = itemIndex++;
            const selected = item.route === navigationRoute;
            return <a
              href={appHref(surface, item.route)}
              className={`app-nav-item ${item.primary ? 'is-primary' : ''}`}
              aria-current={selected ? 'page' : undefined}
              aria-label={item.label}
              key={item.route}
              ref={(node) => { navRefs.current[index] = node; }}
              title={item.label}
              onClick={(event) => {
                if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                event.preventDefault();
                navigate(item.route);
              }}
              onKeyDown={(event) => onNavigationKeyDown(event, index)}
            ><NavIcon name={item.icon} /><span>{item.label}</span></a>;
          })}
        </section>)}
        <a className="app-nav-item" href={`https://memeloop-online.github.io/memeloop-token-center/${locale === 'zh-CN' ? 'zh' : 'en'}/`} target="_blank" rel="noopener noreferrer" title={docsTitle} aria-label={docsTitle}>
          <svg aria-hidden="true" width="20" height="20" viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth="1.5"><path d="M11 3h6v6M17 3l-9 9M8 4H3v13h13v-5" /></svg>
          <span>{docsLabel}</span>
        </a>
      </nav>
      <div className="app-sidebar-footer" aria-label={label(locale, 'appearance')}>
        <button type="button" onClick={changeTheme} aria-label={theme === 'dark' ? t('theme.light') : t('theme.dark')} title={theme === 'dark' ? t('theme.light') : t('theme.dark')}><span aria-hidden="true">{theme === 'dark' ? '☀' : '☾'}</span><b>{theme === 'dark' ? t('theme.light') : t('theme.dark')}</b></button>
        <button type="button" onClick={changeLocale} aria-label={locale === 'zh-CN' ? t('language.en') : t('language.zh')} title={locale === 'zh-CN' ? t('language.en') : t('language.zh')}><span aria-hidden="true">{locale === 'zh-CN' ? 'EN' : '中'}</span><b>{locale === 'zh-CN' ? t('language.en') : t('language.zh')}</b></button>
        <button className="app-sidebar-collapse" type="button" aria-expanded={!collapsed} onClick={changeCollapsed} aria-label={collapsed ? label(locale, 'expand') : label(locale, 'collapse')} title={collapsed ? label(locale, 'expand') : label(locale, 'collapse')}><span aria-hidden="true">{collapsed ? '›' : '‹'}</span><b>{collapsed ? label(locale, 'expand') : label(locale, 'collapse')}</b></button>
      </div>
      {account}
    </aside>
    <div className="app-stage">
      <header className="app-context-bar">
        <button className="app-mobile-menu" ref={mobileMenuRef} type="button" aria-controls="app-sidebar" aria-expanded={mobileOpen} aria-label={mobileOpen ? label(locale, 'close') : label(locale, 'menu')} onClick={() => setMobileOpen((current) => !current)}><span aria-hidden="true">{mobileOpen ? '×' : '☰'}</span></button>
        <div className="app-breadcrumb"><small>{label(locale, surface)}</small><strong>{activeLabel}</strong></div>
        <div className="app-mobile-preferences">
          <button type="button" onClick={changeTheme} aria-label={theme === 'dark' ? t('theme.light') : t('theme.dark')}>{theme === 'dark' ? '☀' : '☾'}</button>
          <button type="button" onClick={changeLocale} aria-label={locale === 'zh-CN' ? t('language.en') : t('language.zh')}>{locale === 'zh-CN' ? 'EN' : '中'}</button>
        </div>
      </header>
      <p className="app-route-announcement" aria-live="polite" aria-atomic="true">{activeLabel}</p>
      <main className="app-main-content" id="app-main-content" tabIndex={-1} data-surface={surface} data-route={route}>
        <ServiceStatusNotice />
        <RouteErrorBoundary copy={routeErrorCopy} resetKey={`${surface}:${route}`}><PageLoadingRegion scopeKey={surface} label={t('common.loading')}>{children}</PageLoadingRegion></RouteErrorBoundary>
      </main>
    </div>
  </div>;
}
