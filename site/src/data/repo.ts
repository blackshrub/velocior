// Tables and lists of the README and the roadmap, so that every statement is written down in one place only.
import readme from '../../../README.md?raw';
import roadmap from '../../../docs/ROADMAP.md?raw';

export const HOME = 'https://github.com/blackshrub/velocior';
const files = { README: readme, ROADMAP: roadmap };
type File = keyof typeof files;

export const inline = (text: string) => text.replace(/&(?!\w+;)/g, '&amp;').replace(/<(?!br>)/g, '&lt;')
  .replace(/\[([^\]]+)\]\((https?:[^)]+)\)/g, '<a href="$2">$1</a>').replace(/\[([^\]]+)\]\(([^)]+)\)/g, `<a href="${HOME}/blob/main/$2">$1</a>`)
  .replace(/`([^`]+)`/g, '<code>$1</code>').replace(/\*\*([^*]+)\*\*/g, '<b>$1</b>').replace(/'/g, '’').replace(/"([^"<>]+)"(?![^<]*>)/g, '“$1”');

function section(file: File, heading: string): string {
  const text = files[file], at = text.indexOf(`\n## ${heading}\n`); if (at < 0) throw new Error(`${file} has no section "${heading}"`);
  return text.slice(at + 4, text.indexOf('\n## ', at + 4));
}

/** The first paragraph below a smaller heading. */
export function intro(heading: string, sub: string): string {
  const text = section('README', heading), at = text.indexOf(`\n### ${sub}\n`); if (at < 0) throw new Error(`README, "${heading}": no heading "${sub}"`);
  return inline(text.slice(at).split('\n\n')[1]!.replace(/\s*\n\s*/g, ' '));
}

/** Every table of a section: its heading row and its rows. */
export function tables(file: File, heading: string): { head: string[]; rows: string[][] }[] {
  return section(file, heading).split(/\n(?!\|)/).map((part) => part.split('\n').filter((l) => l.startsWith('|')).map((l) => l.replace(/^\||\|\s*$/g, '').split('|').map((c) => c.trim()))).filter((t) => t.length > 2)
    .map((t) => { if (t.some((r) => r.length !== t[0]!.length)) throw new Error(`${file}, "${heading}": a row has too many or too few cells`); return { head: t[0]!, rows: t.slice(2) }; });
}

/** Bold words and what follows them. */
export function lead(text: string) {
  const m = text.match(/^\*\*(.+?)\*\*,?\s*(.*)$/s); if (!m) throw new Error(`no bold words: ${text}`);
  const rest = m[2]!.replace(/\s*\n\s*/g, ' ').trim(); return { name: m[1]!.replace(/[.,:]$/, ''), text: inline(rest && (rest.charAt(0).toUpperCase() + rest.slice(1)).replace(/([^.!?:])$/, '$1.')) };
}

/** Rows that begin with bold words and end with a state. */
export const points = (heading: string) => tables('README', heading)[0]!.rows.map(([text, state]) => ({ ...lead(text!), state: state! }));
/** A numbered list or a list of points whose entries begin with bold words, with the code that follows an entry. */
export const list = (heading: string) => section('README', heading).split(/\n(?=(?:\d+\.|-) \*\*)/).slice(1).map((e) => {
  const [text, ...rest] = e.replace(/^(?:\d+\.|-) /, '').split('\n\n'), code = rest.join('\n\n').match(/^\s*```\w*\n([\s\S]*?)\n\s*```/);
  return { ...lead(text!), code: code?.[1]!.replace(/^ {3}/gm, '') };
});
/** A paragraph that begins with these bold words, without them. */
export function part(heading: string, name: string): string {
  const p = section('README', heading).split('\n\n').find((t) => t.startsWith(`**${name}`)); if (!p) throw new Error(`README, "${heading}": no paragraph "${name}"`); return lead(p).text;
}
