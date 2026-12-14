import React, { useEffect } from 'react';
import Head from '@docusaurus/Head';
import { useLocation } from '@docusaurus/router';
import useBaseUrl from '@docusaurus/useBaseUrl';

export default function Root({ children }) {
  const { pathname } = useLocation();
  const base = useBaseUrl('/');
  const language = pathname.slice(base.length).split('/')[0];
  const localized = language === 'zh' || language === 'en';
  useEffect(() => {
    if (localized) {
      try { localStorage.setItem('mtc-docs-locale', language); } catch {}
    }
  }, [language, localized]);
  return <>
    {children}
    {localized && <Head><html lang={language} /></Head>}
  </>;
}
