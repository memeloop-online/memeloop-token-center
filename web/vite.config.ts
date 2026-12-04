import { defineConfig, type Plugin } from 'vite';
import react from '@vitejs/plugin-react';

function operatorDocument(): Plugin {
  let base = '';
  return {
    name: 'operator-document-modulepreload',
    apply: 'build',
    enforce: 'post',
    configResolved(config) { base = config.base; },
    generateBundle(_options, bundle) {
      const entries = Object.values(bundle).filter(entry => entry.type === 'chunk'
        && entry.isDynamicEntry && entry.facadeModuleId?.replaceAll('\\', '/').endsWith('/src/operator/Operator.tsx'));
      if (entries.length !== 1) this.error('Expected one dynamic Operator entry');
      const operator = entries[0];
      const index = bundle['index.html'];
      if (operator.type !== 'chunk' || index?.type !== 'asset' || typeof index.source !== 'string') this.error('Built index.html is required');
      if (!index.source.includes('</head>')) this.error('Built HTML head is required');
      const href = `${base}${operator.fileName}`;
      if (index.source.includes(`href="${href}"`)) this.error('Operator preload must be inserted exactly once');
      this.emitFile({ type: 'asset', fileName: 'operator.html', source: index.source.replace('</head>', `  <link rel="modulepreload" crossorigin href="${href}" />\n  </head>`) });
    },
  };
}

export default defineConfig({
  base: '/ui-assets/',
  plugins: [react(), operatorDocument()],
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    sourcemap: true,
  },
  server: {
    proxy: {
      '/self': 'http://127.0.0.1:8080',
      '/internal': 'http://127.0.0.1:8080',
    },
  },
});
