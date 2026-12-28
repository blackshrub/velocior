// The names, lines and states of the features come from docs/FEATURES.md, so that they stand in one place only.
import text from '../../../docs/FEATURES.md?raw';

export const HOME = 'https://github.com/blackshrub/velocior';
const art = import.meta.glob<string>('../../../brand/files/feature-*.svg', { eager: true, query: '?url', import: 'default' });

/** The small picture of a feature and what it shows, for people who cannot see it. */
const PICTURES: Record<string, [string, string]> = {
  'Disk-First Writes': ['disk', 'First the record is on disk, then it is acknowledged.'],
  'Crash-Tested': ['crash', '65,735 simulated crashes, 0 records lost.'],
  'Gapless Scaling': ['gapless', 'While a topic grew from 1 to 4 partitions, velocior delivered 41 of 41 records and Kafka 16.'],
  'Lean Core': ['lean', 'CPU time for the same load: velocior 7.4 s, Kafka 20.2 s.'],
  'Small Footprint': ['footprint', 'Peak memory for the same load: velocior 92 MB, Kafka 1,007 MB.'],
  'Instant Recovery': ['recovery', 'velocior answers after 0.15 s, Kafka after 15.1 s.'],
  'Drop-In Switch': ['switch', 'Clients for Java, Python, Go, Node.js, .NET and C/C++ work.'],
  'One-Command Migration': ['migration', '18,219 of 18,219 records identical.'],
  'One Edition': ['edition', 'Products of other vendors are partly paid. velocior is free in all parts.'],
};

export interface Feature { name: string; line: string; to: string; picture?: string; alt?: string }
const feature = ([, name, line]: RegExpMatchArray): Feature => {
  const [file, alt] = PICTURES[name!] ?? [];
  return { name: name!, line: line!, to: `/features#${name!.toLowerCase().replace(/ /g, '-')}`, picture: file && art[`../../../brand/files/feature-${file}.svg`], alt };
};
/** The features in the groups of the document. */
export const groups = text.split('\n## ').slice(1).map((part) => ({ name: part.slice(0, part.indexOf('\n')), features: [...part.matchAll(/^### (.+)\n\n\*\*(.+?)\.\*\*/gm)].map(feature) })).filter((g) => g.features.length);
export const features = groups.flatMap((g) => g.features);
const missing = Object.keys(PICTURES).filter((name) => !features.some((f) => f.name === name && f.picture)); if (missing.length) throw new Error(`no feature or no picture: ${missing}`);

/** The table of what comes next. */
export const next = text.slice(text.indexOf('\n## Next\n')).split('\n').filter((l) => l.startsWith('| **')).map((l) => {
  const [name, line, version, state] = l.replace(/^\| | \|$/g, '').split(' | ') as [string, string, string, string]; return { name: name.replace(/\*\*/g, ''), line, first: version === '1.0', state };
});
