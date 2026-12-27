// Tables of the README and the roadmap, so that a state is written down in one place only.
import readme from '../../../README.md?raw';
import roadmap from '../../../docs/ROADMAP.md?raw';

export const HOME = 'https://github.com/blackshrub/velocior';
const files: Record<string, string> = { README: readme, ROADMAP: roadmap };

export const inline = (text: string) => text.replace(/&/g, '&amp;').replace(/</g, '&lt;')
  .replace(/\[([^\]]+)\]\((https?:[^)]+)\)/g, '<a href="$2">$1</a>').replace(/`([^`]+)`/g, '<code>$1</code>').replace(/\*\*([^*]+)\*\*/g, '<b>$1</b>').replace(/'/g, '’').replace(/"([^"<>]+)"(?![^<]*>)/g, '“$1”');

export function table(file: 'README' | 'ROADMAP', heading: string): string[][] {
  const text = files[file]!, at = text.indexOf(`\n## ${heading}\n`);
  if (at < 0) throw new Error(`${file} has no section "${heading}"`);
  const part = text.slice(at + 4, text.indexOf('\n## ', at + 4)), rows = part.split('\n').filter((l) => l.startsWith('|')).map((l) => l.replace(/^\||\|\s*$/g, '').split('|').map((c) => c.trim()));
  if (rows.some((r) => r.length !== rows[0]!.length)) throw new Error(`${file}, "${heading}": a row has too many or too few cells`);
  return rows.slice(2);
}

/** A row that begins with bold words: the words, the rest, the state. */
export const points = (heading: string) => table('README', heading).map(([text, state]) => {
  const m = text!.match(/^\*\*(.+?)\*\*,?\s*(.*)$/s); if (!m) throw new Error(`no bold words: ${text}`);
  const rest = m[2]!; return { name: m[1]!.replace(/[.,:]$/, ''), text: inline((rest.charAt(0).toUpperCase() + rest.slice(1)).replace(/([^.!?])$/, '$1.')), state: state! };
});
export const sold = table('ROADMAP', 'What others sell').map(([what, by, how, release]) => ({ what: what!, by: by!.split(', '), how: how!, release: release! }));
