import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  base: '/ui-assets/',
  plugins: [
    react(),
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
          if (/\.(js|css)$/.test(file) && !/^assets\/[^/\\]+-[A-Za-z0-9_-]{8}\.(js|css)$/.test(file)) {
            this.error(`Script or stylesheet does not match the immutable asset naming contract: ${file}`);
          }
        }
      },
    },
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
