export default {
  paths: ['e2e/features/**/*.feature'],
  tags: process.env.MTC_E2E_OIDC_FIXTURE === '1' ? '@oidc-https' : 'not @oidc-https',
  import: [
    'e2e/tsx-register.js',
    'e2e/support/world.ts',
    'e2e/support/hooks.ts',
    'e2e/step_definitions/**/*.ts',
  ],
  format: ['progress'],
  formatOptions: { includeAttachments: false },
  order: 'defined',
  parallel: 0,
  publish: false,
  retry: 0,
  strict: true,
};
