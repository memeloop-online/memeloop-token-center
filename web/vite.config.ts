import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { defineConfig, type Plugin } from 'vite';
import react from '@vitejs/plugin-react';
import { assetEncodings, fingerprintedTextAsset } from './build/asset-encodings';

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
      this.emitFile({ type: 'asset', fileName: 'operator.html', source: index.source.replace('</head>', `<link rel="modulepreload" crossorigin href="${href}" /></head>`) });
    },
  };
}

export default defineConfig({
  base: '/ui-assets/',
  plugins: [
    react(),
    operatorDocument(),
    {
      name: 'verify-immutable-vite-assets',
      apply: 'build',
      configResolved(config) {
        if (config.publicDir && existsSync(resolve(config.publicDir, 'assets'))) {
          throw new Error('Vite reserves public/assets for fingerprinted build output; move public files elsewhere.');
        }
      },
      generateBundle(_options, bundle) {
        for (const file of Object.keys(bundle)) {
          if (/\.(js|css)$/.test(file) && !fingerprintedTextAsset.test(file)) {
            this.error(`Script or stylesheet does not match the immutable asset naming contract: ${file}`);
          }
        }
      },
    },
    assetEncodings(),
  ],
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
