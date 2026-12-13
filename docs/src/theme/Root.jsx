import React, { useEffect } from 'react';
import { useLocation } from '@docusaurus/router';
import useBaseUrl from '@docusaurus/useBaseUrl';

export default function Root({ children }) {
  const { pathname } = useLocation();
  const base = useBaseUrl('/');
  useEffect(() => {
    const language = pathname.slice(base.length).split('/')[0];
    if (language === 'zh' || language === 'en') {
      document.documentElement.lang = language;
      try { localStorage.setItem('mtc-docs-locale', language); } catch {}
    }
  }, [pathname, base]);
  return children;
}
