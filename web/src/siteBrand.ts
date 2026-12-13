const page = typeof document === 'undefined' ? undefined : document;

export const siteName = page?.querySelector<HTMLMetaElement>('meta[name="application-name"]')?.content || 'Token Center';
export const siteIconUrl = page?.querySelector<HTMLLinkElement>('link[rel="icon"]')?.getAttribute('href') || '/ui-assets/token-center-icon-32.png';
export const landingHtml = page?.querySelector<HTMLMetaElement>('meta[name="mtc-landing-html"]')?.content || '';
