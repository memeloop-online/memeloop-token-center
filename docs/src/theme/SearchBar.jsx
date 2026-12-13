import React, { useState } from 'react';
import Link from '@docusaurus/Link';
import { useLocation } from '@docusaurus/router';
import useBaseUrl from '@docusaurus/useBaseUrl';
import pages from '@site/generated/search.json';

export default function SearchBar() {
  const { pathname } = useLocation();
  const [language, ...parts] = pathname.slice(useBaseUrl('/').length).split('/');
  const zh = language === 'zh';
  const locale = zh ? 'zh' : 'en';
  const other = zh ? 'en' : 'zh';
  const route = parts.filter(Boolean).join('/');
  const samePage = pages[other].some(page => page.route === route);
  const [query, setQuery] = useState('');
  const words = query.toLowerCase().trim().split(/\s+/).filter(Boolean);
  const results = words.length
    ? pages[locale].filter(page => words.every(word => page.text.includes(word))) : [];
  const label = zh ? '搜索指南和 API' : 'Search guides and APIs';
  return <div className="docs-search" role="search"
    onKeyDown={e => { if (e.key === 'Escape') setQuery(''); }}
    onBlur={e => { if (!e.currentTarget.contains(e.relatedTarget)) setQuery(''); }}>
    <Link to={`/${other}/${samePage && route ? `${route}/` : ''}`}>{zh ? 'English' : '中文'}</Link>
    <input type="search" aria-label={label} placeholder={label} value={query}
      onChange={e => setQuery(e.target.value)} />
    {words.length > 0 && <div className="docs-results">
      {!results.length && <p role="status">{zh ? '没有匹配的页面' : 'No matching pages'}</p>}
      {results.map(page => <Link key={page.route} onClick={() => setQuery('')}
        to={`/${locale}/${page.route ? `${page.route}/` : ''}`}>
        {page.title}<small>{page.route}</small>
      </Link>)}
    </div>}
  </div>;
}
