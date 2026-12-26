// The tape at the end of the page takes every key, in ITA2, the five-hole code of the teleprinters of 1963.
// Nothing on it is ever taken back: a deletion is one more row, with all five holes, as it was then.
const letters = '12 145 234 14 1 134 245 35 23 124 1234 25 345 34 45 235 1235 24 13 5 123 2345 125 1345 135 15'.split(' ');
const figures: Record<string, string> = { ...Object.fromEntries([...'1234567890'].map((n, i) => [n, 'QWERTYUIOP'[i]])), '-': 'A', '?': 'B', ':': 'C', '(': 'K', ')': 'L', '.': 'M', ',': 'N', "'": 'S', '’': 'S', '=': 'V', '/': 'X', '+': 'Z' };
const [toFigures, toLetters, erased, space, end] = ['1245', '12345', '12345', '3', ['4', '2']] as const;
const across: Record<string, number> = { 1: 7.8, 2: 19.9, 3: 44, 4: 56.1, 5: 68.2 };

const line = document.querySelector<HTMLInputElement>('#type')!;
const tape = document.querySelector<HTMLElement>('#fed')!;
const said = document.querySelector<HTMLElement>('#punched')!;
const calm = matchMedia('(prefers-reduced-motion: reduce)');
let before = '';
let inFigures = false;

const code = (c: string) => letters[c.charCodeAt(0) - 65];

function rows(text: string) {
  const out: string[] = [];
  // Accents have no code: the plain letter takes their place. What is left without one is skipped.
  for (const c of text.normalize('NFD').toUpperCase()) {
    if (c === ' ') out.push(space);
    else if (c >= 'A' && c <= 'Z') out.push(...(inFigures ? [toLetters] : []), code(c)), (inFigures = false);
    else if (figures[c]) out.push(...(inFigures ? [] : [toFigures]), code(figures[c])), (inFigures = true);
  }
  return out;
}

function punch(add: readonly string[]) {
  if (!add.length) return;
  const at = new DOMMatrix(getComputedStyle(tape).transform).m41;
  const was = tape.offsetWidth;
  tape.insertAdjacentHTML('beforeend', add.map((r) => `<svg viewBox="0 0 12 76"><path d="${[...r].map((t) => `M6 ${across[t]}h0`).join('')}"/><path class="feed" d="M6 32h0"/></svg>`).join(''));
  const grown = tape.offsetWidth - was;
  while (tape.childElementCount > 600) tape.children[1].remove();
  if (!calm.matches) tape.animate([{ transform: `translateX(${at + grown}px)` }, { transform: 'none' }], { duration: 160, easing: 'cubic-bezier(.2, .8, .2, 1)' });
}

line.addEventListener('input', () => {
  const now = line.value;
  let same = 0;
  while (same < before.length && before[same] === now[same]) same++;
  const gone = before.length - same;
  if (gone) inFigures = false;
  punch([...Array(gone).fill(erased), ...rows(now.slice(same))]);
  before = now;
});

document.querySelector('#send')!.addEventListener('submit', (event) => {
  event.preventDefault();
  if (!line.value.trim()) return;
  punch(end);
  said.textContent = `On the tape: ${line.value}`;
  line.value = before = '';
});
