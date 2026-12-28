import { PAGES } from '../data/pages';

const paths = ['', 'docs', ...PAGES.map((p) => p.to)];
export const GET = () => new Response(`<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${paths.map((p) => `<url><loc>https://velocior.io/${p}</loc></url>`).join('')}</urlset>
`);
