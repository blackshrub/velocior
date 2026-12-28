import { SERVERS } from '../data/systems';

// Parts of this page that have a page of their own now. Links to them still arrive.
const moved: Record<string, string> = { '#status': '/roadmap#project-status', '#comparison': '/comparison', '#architecture': '/design', '#reliability': '/features#reliability', '#security': '/roadmap#security', '#evaluation': '/install', '#clients': '/migration#tested-client-libraries', '#licences': '/roadmap#features-other-vendors-license-separately' };
if (moved[location.hash]) location.replace(moved[location.hash]!);

// --- the measurements: one field is selected, and the panel shows all five systems for it
const score = document.querySelector<HTMLElement>('.score')!, detail = score.querySelector<HTMLElement>('#detail')!, rows = [...detail.querySelectorAll<HTMLElement>('dl > div')];
const fields = [...score.querySelectorAll<HTMLButtonElement>('.field')], narrow = matchMedia('(max-width: 75em)');

/** Beside the matrix there is room for the panel. On a narrow screen it opens below the row of the selected field. */
const place = (i: number) => {
  const field = fields[i]!, last = fields[i - (i % 7) + 6]!, before = last.closest('.rest > div') ?? last;
  if (!narrow.matches || before.nextElementSibling === detail) return;
  const top = field.getBoundingClientRect().top; before.after(detail);
  scrollBy({ top: field.getBoundingClientRect().top - top, behavior: 'instant' });
  const hidden = detail.getBoundingClientRect().top + detail.firstElementChild!.scrollHeight + 28 - innerHeight;
  if (hidden > 0) scrollBy({ top: hidden, behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'instant' : 'smooth' });
};
narrow.addEventListener('change', () => score.querySelector('.side')!.prepend(detail));

const show = (i: number) => {
  const field = fields[i]!, values: number[] = JSON.parse(field.dataset.values!), shown: string[] = JSON.parse(field.dataset.shown!), more = !!field.dataset.more, top = Math.max(...values);
  fields.forEach((f) => { f.setAttribute('aria-checked', String(f === field)); f.tabIndex = f === field ? 0 : -1; });
  detail.querySelector('h3')!.textContent = field.dataset.name!; detail.querySelector('.about')!.textContent = `${field.dataset.about}. ${more ? 'Higher' : 'Lower'} is better.`;
  const order = values.map((_, k) => k).sort((a, b) => (more ? values[b]! - values[a]! : values[a]! - values[b]!));
  rows.forEach((r, n) => { const k = order[n]!; r.className = k ? '' : 'ours'; r.querySelector('dt')!.textContent = SERVERS[k]!; r.querySelector('i')!.style.setProperty('--w', String(values[k]! / top)); r.querySelector('b')!.textContent = shown[k]!; });
  place(i); history.replaceState({ field: i }, '');
};
fields.forEach((f, i) => {
  f.addEventListener('click', () => show(i));
  f.addEventListener('keydown', (e) => {
    const start = i - (i % 7), to = { ArrowRight: i + 1, ArrowLeft: i - 1, ArrowDown: i + 7, ArrowUp: i - 7, Home: start, End: start + 6 }[e.key]; if (to === undefined) return;
    e.preventDefault(); if (fields[to]) { show(to); fields[to].focus({ preventScroll: narrow.matches }); }
  });
});

// Back from another page, the selected value is still selected.
if (history.state?.field > 0 && fields[history.state.field]) show(history.state.field);

// --- commands
document.querySelectorAll<HTMLButtonElement>('.copy').forEach((b) => b.addEventListener('click', async () => {
  await navigator.clipboard.writeText(b.closest('.code')!.querySelector('pre')!.textContent!); b.textContent = 'Copied'; setTimeout(() => { b.textContent = 'Copy'; }, 1800);
}));

// --- the menu on a phone closes after a choice
const menu = document.querySelector<HTMLDetailsElement>('.menu'); menu?.addEventListener('click', (e) => { if ((e.target as Element).closest('a')) menu.open = false; });
