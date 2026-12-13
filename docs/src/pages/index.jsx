import React, { useEffect } from 'react';
import Layout from '@theme/Layout';
import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';

export default function Home() {
  const base = useBaseUrl('/');
  useEffect(() => {
    let language;
    try { language = localStorage.getItem('mtc-docs-locale'); } catch {}
    if (!['zh', 'en'].includes(language)) {
      language = (navigator.languages || [navigator.language]).some(x => /^zh/i.test(x)) ? 'zh' : 'en';
    }
    location.replace(`${base}${language}/${location.search}${location.hash}`);
  }, [base]);
  return <Layout title="Documentation · 产品文档">
    <main className="container margin-vert--xl">
      <h1>Memeloop Token Center</h1>
      <Link to="/zh/">中文文档</Link> · <Link to="/en/">English documentation</Link>
    </main>
  </Layout>;
}
