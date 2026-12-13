const languages = ['en', 'zh'];

module.exports = {
  title: 'Memeloop Token Center',
  url: `https://${process.env.GITHUB_REPOSITORY_OWNER || 'memeloop-online'}.github.io`,
  baseUrl: process.env.DOCS_BASE || '/',
  trailingSlash: true,
  onBrokenLinks: 'throw',
  markdown: { format: 'detect', hooks: { onBrokenMarkdownLinks: 'throw' } },
  staticDirectories: ['public'],
  presets: [['classic', {
    docs: false, blog: false,
    theme: { customCss: './src/css/custom.css' },
  }]],
  plugins: languages.map(locale => ['@docusaurus/plugin-content-docs', {
    id: locale,
    path: `generated/${locale}`,
    routeBasePath: locale,
    sidebarPath: `./generated/${locale}.json`,
    editCurrentVersion: false,
  }]),
  themeConfig: {
    colorMode: { respectPrefersColorScheme: true },
    navbar: {
      title: 'Memeloop Token Center',
      items: [
        { to: '/en/', label: 'English', position: 'right' },
        { to: '/zh/', label: '中文', position: 'right' },
        { href: 'https://github.com/memeloop-online/memeloop-token-center', label: 'GitHub', position: 'right' },
      ],
    },
  },
};
