import React, { lazy, StrictMode, Suspense, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { RouteErrorBoundary } from '../../src/app/RouteErrorBoundary';

const UsageRoute = lazy(() => import('./route-error-recovery'));

function Fixture() {
  const [usage, setUsage] = useState(() => new URLSearchParams(window.location.search).get('view') === 'usage');

  return <>
    <button type="button" onClick={() => {
      const url = new URL(window.location.href);
      url.searchParams.set('view', 'usage');
      window.history.pushState(null, '', url);
      setUsage(true);
    }}>Open usage</button>
    <RouteErrorBoundary
      copy={{
        eyebrow: 'Page load failed',
        title: 'This page cannot be displayed',
        description: 'A page module did not finish loading.',
        retry: 'Try again',
        refresh: 'Refresh page',
      }}
      resetKey={usage ? 'operator:usage' : 'operator:overview'}
    >
      <Suspense fallback={<p>Loading route</p>}>{usage ? <UsageRoute /> : <h1>Overview</h1>}</Suspense>
    </RouteErrorBoundary>
  </>;
}

createRoot(document.getElementById('root')!).render(<StrictMode><Fixture /></StrictMode>);
