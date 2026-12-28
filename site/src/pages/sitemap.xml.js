import { execFileSync } from 'node:child_process';
import { PAGES } from '../data/pages';
import { RIVALS } from '../data/rivals';

/** The day on which one of these files changed last. A copy without its history has none. */
const changed = (files) => {
  try {
    return execFileSync('git', ['log', '-1', '--format=%cs', '--', ...files.map((f) => `:(top,literal)${f}`)], { encoding: 'utf8' }).trim();
  } catch {
    return '';
  }
};
const home = ['site/src/pages/index.astro', 'site/src/data', 'docs/FEATURES.md'], docs = ['site/src/pages/docs.astro', 'site/src/data/pages.ts'];
const rivals = ['site/src/pages/[name]-alternative.astro', 'site/src/data/rivals.ts', 'docs/BENCHMARKS.md', 'bench/results/2026-12-27.json'];
const pages = [['', home], ['docs', docs], ...PAGES.map((p) => [p.to, [p.file]]), ...RIVALS.map((r) => [r.to, rivals])];

export const GET = ({ site }) => {
  const one = ([to, files]) => {
    const day = changed(files);
    return `  <url><loc>${new URL(to, site)}</loc>${day && `<lastmod>${day}</lastmod>`}</url>\n`;
  };
  return new Response(`<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${pages.map(one).join('')}</urlset>\n`);
};
