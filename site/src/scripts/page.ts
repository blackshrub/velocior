import { tape } from './tape3d';

const $ = <T extends Element = HTMLElement>(q: string) => document.querySelector<T>(q)!;
const still = matchMedia('(prefers-reduced-motion: reduce)').matches;

// --- the first screen: cut the log, and it heals
const canvas = $<HTMLCanvasElement>('#tape'), cut = $<HTMLInputElement>('#cut'), said = $('#said');
const scene = tape(canvas, still, () => canvas.classList.add('on'));
if (scene) {
  const tell = (n: number) => { said.textContent = n === 1 ? 'One log, one file to flush' : `Kafka: ${n} logs, ${n} files to flush. velocior: one.`; cut.style.setProperty('--at', String((n - 1) / 11)); };
  let back = 0;
  cut.addEventListener('input', () => { clearInterval(back); const n = Number(cut.value); tell(n); scene.cut(n); });
  canvas.addEventListener('whole', () => {
    clearInterval(back); back = window.setInterval(() => { const n = Number(cut.value) - 1; cut.value = String(Math.max(1, n)); cut.style.setProperty('--at', String((Number(cut.value) - 1) / 11)); if (n <= 1) { clearInterval(back); window.setTimeout(() => { if (cut.value === '1') tell(1); }, 1600); } }, 45);
  });
} else document.documentElement.classList.add('flat');

// --- 49 lines
const detail = $('#detail'), rows = [...detail.querySelectorAll<HTMLElement>('dl > div')], names = rows.map((r) => r.querySelector('dt')!.textContent!);
const holes = [...document.querySelectorAll<HTMLButtonElement>('.hole')];
const show = (hole: HTMLButtonElement) => {
  holes.forEach((h) => h.setAttribute('aria-pressed', String(h === hole)));
  const values: number[] = JSON.parse(hole.dataset.values!), shown: string[] = JSON.parse(hole.dataset.shown!), more = !!hole.dataset.more, top = Math.max(...values);
  const order = values.map((v, i) => ({ v, i })).sort((a, b) => (more ? b.v - a.v : a.v - b.v)), lead = order[0]!, next = order.find((o) => o.i !== 0)!, times = (x: number) => (x < 10 ? x.toFixed(1) : String(Math.round(x)));
  detail.querySelector('h3')!.textContent = hole.dataset.name!; detail.querySelector('.about')!.textContent = `${hole.dataset.about}. ${more ? 'Longer' : 'Shorter'} is better.`;
  rows.forEach((r, i) => { r.querySelector('i')!.style.setProperty('--w', String(values[i]! / top)); r.querySelector('b')!.textContent = shown[i]!; });
  const won = values[0] === lead.v, a = won ? next.v / values[0]! : values[0]! / lead.v;
  detail.querySelector('.verdict')!.textContent = more
    ? (won ? `${names[next.i]} comes next, with ${shown[next.i]}.` : `${names[lead.i]} writes ${Math.round((lead.v / values[0]! - 1) * 100)} percent more. We work on it.`)
    : won ? (a >= 1.05 ? `${names[next.i]} comes next, with ${times(a)} times as much.` : `${names[next.i]} comes next, with ${shown[next.i]}.`) : a >= 1.05 ? `${names[lead.i]} is first. velocior has ${times(a)} times as much. We work on it.` : `${names[lead.i]} is first, with ${shown[lead.i]}. We work on it.`;
};
holes.forEach((h, i) => {
  h.addEventListener('click', () => show(h));
  h.addEventListener('keydown', (e) => { const to = { ArrowRight: 1, ArrowLeft: -1, ArrowDown: 7, ArrowUp: -7 }[e.key]; const next = to && holes[i + to]; if (next) { e.preventDefault(); next.focus(); show(next); } });
});
const once = (box: Element, act: () => void) => new IntersectionObserver(([e], me) => { if (e!.isIntersecting) { act(); me.disconnect(); } }, { threshold: 0.25 }).observe(box);
const board = $('#board'); once(board, () => board.classList.add('seen'));

// --- two servers killed, in real time
const lanes = $('#lanes'), kill = $<HTMLButtonElement>('#kill');
new IntersectionObserver(([e]) => lanes.classList.toggle('on', e!.isIntersecting)).observe(lanes);
kill.addEventListener('click', () => {
  kill.disabled = true; const begin = performance.now();
  const all = [['#ours', Number(lanes.dataset.ours), 2], ['#kafka', Number(lanes.dataset.kafka), 1]].map(([q, end, digits]) => ({ lane: $(q as string), end: end as number, digits: digits as number, done: false }));
  all.forEach((l) => { l.lane.classList.remove('up'); l.lane.classList.add('down'); l.lane.querySelector('.state')!.textContent = 'down'; });
  const run = () => {
    const t = (performance.now() - begin) / 1000;
    for (const l of all) if (!l.done) {
      l.done = t >= l.end; l.lane.querySelector('b')!.textContent = (l.done ? l.end : t).toFixed(l.digits);
      if (l.done) { l.lane.classList.replace('down', 'up'); l.lane.querySelector('.state')!.textContent = 'answers again'; }
    }
    if (all.every((l) => l.done)) { kill.disabled = false; kill.textContent = 'Kill them again'; } else requestAnimationFrame(run);
  };
  requestAnimationFrame(run);
});

// --- moving: the old line is struck out, and the programs go over one after the other
const splice = $('#splice'), steps = [...document.querySelectorAll<HTMLButtonElement>('#steps button')], line = $('#line');
let walk = 0;
const step = (n: number) => { splice.dataset.step = String(n); steps.forEach((s, i) => s.setAttribute('aria-pressed', String(i + 1 === n))); };
steps.forEach((s, i) => s.addEventListener('click', () => { clearInterval(walk); step(i + 1); }));
if (!still) {
  line.classList.add('wait'); once(line, () => line.classList.remove('wait'));
  step(1); once(splice, () => { let n = 1; walk = window.setInterval(() => { step(++n); if (n === 4) clearInterval(walk); }, 2100); });
}

// --- 200 lives of the server
const lives = $('#lives'), pick = $<HTMLInputElement>('#life'), told = $('#told'), runs = lives.dataset.runs!.split(' ').map((r) => r.split(',').map(Number)), halves = [...lives.querySelectorAll('svg')], HALF = runs.length / halves.length;
const mark = document.createElementNS('http://www.w3.org/2000/svg', 'path'); mark.setAttribute('class', 'now');
const live = (n: number) => {
  const run = runs[n - 1]!, svg = halves[Math.floor((n - 1) / HALF)]!, box = svg.viewBox.baseVal, x = ((n - 1) % HALF) * 6 + 3; pick.value = String(n);
  mark.setAttribute('d', `M${x} ${box.height - 6}v${-(run[0]! - 1) * 6 - 0.01}`); svg.append(mark);
  told.querySelectorAll('b').forEach((b) => { b.textContent = String(n); }); told.querySelectorAll('dd').forEach((d, i) => { d.textContent = run[i]!.toLocaleString('en'); });
};
pick.addEventListener('input', () => live(Number(pick.value)));
halves.forEach((svg, k) => { const at = (e: PointerEvent) => { const r = svg.getBoundingClientRect(); live(k * HALF + Math.min(HALF, Math.max(1, Math.ceil(((e.clientX - r.left) / r.width) * HALF)))); }; svg.addEventListener('pointerdown', at); svg.addEventListener('pointermove', (e) => { if (e.pointerType === 'mouse' || e.buttons) at(e); }); });
live(Number(pick.value));

// --- ten systems: tabs beside each other, one under the other on a phone
const ten = $('#ten'), tabs = [...ten.querySelectorAll<HTMLButtonElement>('h3 button')], phone = matchMedia('(max-width: 860px)');
ten.classList.add('js');
const open = (i: number, toggle: boolean) => tabs.forEach((t, j) => { const on = j === i && !(toggle && t.getAttribute('aria-expanded') === 'true'); t.setAttribute('aria-expanded', String(on)); document.getElementById(t.getAttribute('aria-controls')!)!.classList.toggle('open', on); });
tabs.forEach((t, i) => {
  t.addEventListener('click', () => open(i, phone.matches));
  t.addEventListener('keydown', (e) => { const to = { ArrowDown: i + 1, ArrowUp: i - 1, Home: 0, End: tabs.length - 1 }[e.key]; const next = to !== undefined && tabs[to]; if (next) { e.preventDefault(); next.focus(); if (!phone.matches) open(tabs.indexOf(next), false); } });
});
phone.addEventListener('change', () => { if (!tabs.some((t) => t.getAttribute('aria-expanded') === 'true')) open(0, false); });

// --- the receipt: what one of them sells
const who = [...document.querySelectorAll<HTMLButtonElement>('#who button')], receipt = $('#receipt');
who.forEach((b) => b.addEventListener('click', () => {
  const on = b.getAttribute('aria-pressed') !== 'true', name = b.querySelector('span')!.textContent!; who.forEach((o) => o.setAttribute('aria-pressed', String(on && o === b)));
  receipt.classList.toggle('picked', on); receipt.querySelectorAll<HTMLElement>('li[data-by]').forEach((l) => l.classList.toggle('mark', on && l.dataset.by!.split(',').includes(name)));
}));

// --- a chain over the segments, with real hashes
const chain = $('#chain'), proof = $('#proof'), mend = $('#mend');
if (crypto.subtle) {
  const COLUMNS = 11, SPOTS = [10, 22, 46, 58, 70], origin = Array.from({ length: 6 }, (_, s) => Array.from({ length: COLUMNS }, (_, c) => (((s * 37 + c * 23 + 11) * 73) % 31) + 1)); let now = origin.map((s) => [...s]), good: string[] = [];
  const hashes = async (all: number[][]) => { const out: string[] = []; let last = new Uint8Array(48); for (const s of all) { const d = new Uint8Array(last.length + s.length); d.set(last); d.set(s, last.length); last = new Uint8Array(await crypto.subtle.digest('SHA-384', d)); out.push([...last.slice(0, 5)].map((b) => b.toString(16).padStart(2, '0')).join('')); } return out; };
  const picture = (s: number[], was: number[]) => `<svg viewBox="0 0 132 80" aria-hidden="true"><path class="sheet" d="M0 0h132v80H0z"/>${s.map((bits, c) => `<circle cx="${c * 12 + 6}" cy="34" r="2"/>` + SPOTS.map((y, k) => ((bits >> k) & 1 ? `<circle${(was[c]! >> k) & 1 ? '' : ' class="new"'} cx="${c * 12 + 6}" cy="${y}" r="4.3"/>` : (was[c]! >> k) & 1 ? `<circle class="gone" cx="${c * 12 + 6}" cy="${y}" r="3.6"/>` : '')).join('')).join('')}</svg>`;
  const segments = now.map((_, i) => { const b = document.createElement('button'); b.type = 'button'; b.className = 'segment'; b.setAttribute('aria-label', `Segment ${i + 1}: change a record`); chain.append(b); return b; });
  const update = async () => {
    const h = await hashes(now), from = h.findIndex((x, i) => x !== good[i]);
    segments.forEach((b, i) => { b.innerHTML = `${picture(now[i]!, origin[i]!)}<code>${h[i]}</code>`; b.classList.toggle('broken', from >= 0 && i >= from); });
    proof.textContent = from < 0 ? 'The plan, running in your browser: each hash covers its segment and the hash before it. Press a segment to change one record in it.' : `One record in segment ${from + 1} was changed. ${from === 5 ? 'Its hash does' : `The hashes ${from + 1} to 6 do`} not match the signed ones, so everyone with a copy can see it.`; mend.hidden = from < 0;
  };
  segments.forEach((b, i) => b.addEventListener('click', (e) => {
    const box = b.querySelector('svg')!.getBoundingClientRect(), x = e.detail ? (e.clientX - box.left) / box.width : 0.5, y = e.detail ? ((e.clientY - box.top) / box.height) * 80 : 46, c = Math.min(COLUMNS - 1, Math.max(0, Math.floor(x * COLUMNS)));
    const k = SPOTS.reduce((best, s, j) => (Math.abs(s - y) < Math.abs(SPOTS[best]! - y) ? j : best), 0); now[i]![c]! ^= 1 << k; void update();
  }));
  mend.addEventListener('click', () => { now = origin.map((s) => [...s]); void update(); });
  void hashes(origin).then((h) => { good = h; return update(); });
} else document.querySelectorAll('.chain, .chained').forEach((e) => e.remove());

// --- commands
document.querySelectorAll<HTMLButtonElement>('.copy').forEach((b) => b.addEventListener('click', async () => { await navigator.clipboard.writeText(b.closest('div:has(pre)')!.querySelector('pre')!.textContent!); b.textContent = 'Copied'; setTimeout(() => { b.textContent = 'Copy'; }, 1800); }));
