import { verdict } from '../data/verdict';

// --- the measurements: a selected field shows all five systems
const detail = document.querySelector<HTMLElement>('#detail')!, rows = [...detail.querySelectorAll<HTMLElement>('dl > div')], names = rows.map((r) => r.querySelector('dt')!.textContent!);
const fields = [...document.querySelectorAll<HTMLButtonElement>('.field')];
const show = (field: HTMLButtonElement) => {
  fields.forEach((f) => f.setAttribute('aria-pressed', String(f === field)));
  const values: number[] = JSON.parse(field.dataset.values!), shown: string[] = JSON.parse(field.dataset.shown!), more = !!field.dataset.more, top = Math.max(...values);
  detail.querySelector('h3')!.textContent = field.dataset.name!; detail.querySelector('.about')!.textContent = `${field.dataset.about}. ${more ? 'Higher' : 'Lower'} is better.`;
  rows.forEach((r, i) => { r.querySelector('i')!.style.setProperty('--w', String(values[i]! / top)); r.querySelector('b')!.textContent = shown[i]!; });
  detail.querySelector('.verdict')!.textContent = verdict(names, values, shown, more);
};
fields.forEach((f, i) => {
  f.addEventListener('click', () => show(f));
  f.addEventListener('keydown', (e) => { const to = { ArrowRight: 1, ArrowLeft: -1, ArrowDown: 7, ArrowUp: -7 }[e.key], next = to && fields[i + to]; if (next) { e.preventDefault(); next.focus(); show(next); } });
});

// --- commands
document.querySelectorAll<HTMLButtonElement>('.copy').forEach((b) => b.addEventListener('click', async () => {
  await navigator.clipboard.writeText(b.closest('.code')!.querySelector('pre')!.textContent!); b.textContent = 'Copied'; setTimeout(() => { b.textContent = 'Copy'; }, 1800);
}));

// --- the menu on a phone closes after a choice
const menu = document.querySelector<HTMLDetailsElement>('.menu'); menu?.addEventListener('click', (e) => { if ((e.target as Element).closest('a')) menu.open = false; });
