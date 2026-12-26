import { defineConfig } from 'astro/config';

export default defineConfig({
  site: 'https://velocior.io',
  build: { inlineStylesheets: 'always' },
  // Scripts stay in files, so that the page can forbid all others.
  vite: { build: { assetsInlineLimit: 0 } },
  devToolbar: { enabled: false },
});
