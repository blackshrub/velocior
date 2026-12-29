// The pages that set one system beside velocior. Their numbers come from docs/BENCHMARKS.md and from the file with the results, their links from docs/COMPARISON.md and the tests of a switch from docs/MIGRATION.md, so that each stands in one place only.
import benchmarks from '../../../docs/BENCHMARKS.md?raw';
import comparison from '../../../docs/COMPARISON.md?raw';
import migration from '../../../docs/MIGRATION.md?raw';
import { SERVERS, board, others, type Line, type Rank } from './results';

const rows = benchmarks.slice(benchmarks.indexOf('\n## Disk before acknowledgement')).split('\n').filter((l) => l.startsWith('|')).map((l) => l.split('|').slice(1, -1).map((c) => c.replace(/\*\*/g, '').trim()));
/** A value that was measured with every record on disk before its acknowledgement. */
const disk = (what: string, system: string): string => {
  const at = rows.findIndex((r) => r[0] === what), head = rows.slice(0, at).findLast((r) => r[1] === 'velocior'), value = rows[at]?.[head?.indexOf(system) ?? -1];
  if (!value) throw new Error(`docs/BENCHMARKS.md: no value "${what}" for ${system}`);
  return value;
};
/** A value of the 49 measurements. */
const value = (l: Line, system: string) => l.shown[SERVERS.indexOf(system)]!;
const steady = (what: string, system: string) => value(board.find((m) => m.name === what)!.lines[0]!, system);
const other = (short: string, system: string) => value(others.find((l) => l.short.replace(/\u00a0/g, ' ') === short)!, system);
/** The address of a source, by a part of it. */
const source = (part: string): string => { const found = [...comparison.matchAll(/\]\((https:[^)]+)\)/g)].find((m) => m[1]!.includes(part)); if (!found) throw new Error(`docs/COMPARISON.md: no source ${part}`); return found[1]!; };

const number = (v: string) => Number(v.replace(/[^\d.]/g, ''));
const pair = (name: string, system: string, of: (system: string) => string) => {
  const shown = ['velocior', system].map((s) => ({ name: s, shown: of(s) })), top = Math.max(...shown.map((s) => number(s.shown)));
  return { name, rows: shown.map((s) => ({ ...s, w: number(s.shown) / top })) };
};

/** All 49 measurements for velocior and one other system, in the groups of the home page. A difference below 5 percent counts as equal. */
export const duel = (system: string) => {
  const at = SERVERS.indexOf(system);
  const rank = (l: Line): Rank => { const a = l.values[0]!, b = l.values[at]!; return Math.max(a, b) / Math.min(a, b) < 1.05 ? 'equal' : l.more === a > b ? 'first' : 'behind'; };
  const load = (name: string) => name.charAt(0).toUpperCase() + name.slice(1);
  const groups = [...board, { name: 'Throughput, lag, start', lines: others }].map((m) => ({ name: m.name, rows: m.lines.map((l) => ({ name: load(l.name.replace(`${m.name}: `, '')), ours: l.shown[0]!, theirs: l.shown[at]!, rank: rank(l) })) }));
  const count = (r: Rank) => groups.flatMap((m) => m.rows).filter((f) => f.rank === r).length;
  return { groups, won: count('first'), equal: count('equal'), behind: count('behind') };
};

/** A cell is a text, a text with its source, or one of the states of the roadmap. */
export type Cell = string | [text: string, to: string];
export interface Rival {
  name: string; to: string; line: string; title: string; heading: string; description: string; intro: string;
  /** The same five values for every system, also where the other one is better: four at a constant load, with the promise that both keep there, and the maximum throughput. */
  bars: { heading: string; pairs: ReturnType<typeof pair>[]; most: ReturnType<typeof pair>; note: string };
  facts: [string, Cell, Cell][];
  /** The address in the example of the three steps, and the result of the test with this system (docs/MIGRATION.md). Without them, the page says what a change needs today. */
  from?: string; proof?: string;
  better: string[];
}
const missing = 'Replication or transactions are required today.';
const FOUR = ['CPU time', 'Peak memory', 'Latency, 99%', 'Latency, median'], CORES = 'Each server had 8 cores and 8 GB of memory.';
const most = (system: string) => pair('Batches of 128 KB', system, (s) => disk('Batches of 128 KB', s));
const first = (system: string, note = '') => ({ heading: 'Every record on disk first', note: `${CORES}${note}`, pairs: FOUR.map((what) => pair(what, system, (s) => disk(what, s))), most: most(system) });
/** A reason for the other system, with both values. */
const versus = (what: string, system: string, of: (system: string) => string, when = '') => `${what}: ${[system, 'velocior'].map((s) => `${s} ${of(s)}`.replace(/ /g, '\u00a0')).join(', ')}${when}.`;
const full = (what: string) => (system: string) => value(board.find((m) => m.name === what)!.lines.find((l) => l.name.includes('throughput, 128'))!, system);
/** What docs/MIGRATION.md says about the test with one system. */
const moved = (name: string) => { const n = migration.replace(/\s+/g, ' ').match(new RegExp(`${name.replace(/\./g, '\\.')}: ([\\d,]+) of \\1 records`))?.[1]; if (!n) throw new Error(`docs/MIGRATION.md: no test with ${name}`); return `In the test with ${name}, all ${n} records arrived, none twice and none missing.`; };
const both = (what: string, system: string) => [disk(what, 'velocior'), disk(what, system)] as const;

const redpanda = (): Rival => {
  const at = 'Redpanda', [cpu, theirs] = both('CPU time', at), [mb, more] = both('Peak memory', at);
  return {
    name: at, to: 'redpanda-alternative', line: 'Licence, performance, switch', title: 'Redpanda alternative without a limit on cores | velocior', heading: 'Redpanda alternative without a limit on cores',
    description: `Kafka-compatible, free for any number of cores. Same load, records on disk first: CPU time ${cpu} against ${theirs}, memory ${mb} against ${more}.`,
    intro: 'Existing Kafka clients connect without a change to their code. It is free for your business, without a limit on processor cores.',
    bars: first(at, ' Redpanda reserves its memory at the start.'),
    facts: [
      ['Licence', 'PolyForm Perimeter 1.0.1, free for any number of cores', ['Community Edition, free up to 50 cores', source('docs.redpanda.com/current/get-started/licensing')]],
      ['Source code', 'Public', ['Public repository archived on 12 November 2026', source('github.com/redpanda-data/redpanda')]],
      ['Acknowledgement by default', 'After the disk write', 'After the disk write'],
      ['Memory without load', other('Idle memory', 'velocior'), other('Idle memory', at)],
      ['Role-based access', ['Available', '/encryption'], 'Available, paid licence'],
      ['Audit log', 'Planned', 'Available, paid licence'],
      ['Tiered storage', 'Planned', 'Available, paid licence'],
      ['Schema registry', ['Separate program, tested', '/migration#tested-client-libraries'], 'Included'],
      ['TLS', ['Available', '/encryption'], 'Available'],
      ['Sign-in and access control', ['Available', '/encryption'], 'Available'],
      ['Replication on several servers', 'Planned', 'Available'],
      ['Transactions', 'Planned', 'Available'],
      ['Compaction of topics', 'Planned', 'Available'],
    ],
    from: 'redpanda-1:9092', proof: moved('Redpanda 26.2.2'),
    better: [missing, versus('Lowest median latency decides, above all at maximum throughput', at, full('Latency, median')), versus('Consumers that start late have to be up to date as soon as possible', at, (s) => disk('Up to date after', s))],
  };
};
const confluent = (): Rival => {
  const at = 'Confluent', [cpu, theirs] = both('CPU time', at), [mb, more] = both('Peak memory', at);
  return {
    name: at, to: 'confluent-alternative', line: 'Licence, performance, switch', title: 'Confluent alternative in one program | velocior', heading: 'Confluent alternative in one program',
    description: `Kafka-compatible and free for your business, without a licence key or Java runtime. Same load: CPU time ${cpu} against ${theirs}, memory ${mb} against ${more}.`,
    intro: 'Existing Kafka clients connect without a change to their code. One program without a Java runtime, and free for your business.',
    bars: first(at),
    facts: [
      ['Licence', 'PolyForm Perimeter 1.0.1, free without a licence key', ['Community licence, and a paid Enterprise licence', source('docs.confluent.io/platform/current/installation/license')]],
      ['Role-based access', ['Available', '/encryption'], 'Available, paid licence'],
      ['Audit log', 'Planned', 'Available, paid licence'],
      ['Tiered storage, second cluster', 'Planned', 'Available, paid licence'],
      ['Runtime', 'One program', 'Java'],
      ['Memory without load', other('Idle memory', 'velocior'), other('Idle memory', at)],
      ['Kafka Connect, Kafka Streams, Schema Registry', ['Tested with velocior', '/migration#tested-client-libraries'], 'Included'],
      ['TLS', ['Available', '/encryption'], 'Available'],
      ['Sign-in and access control', ['Available', '/encryption'], 'Available'],
      ['Replication on several servers', 'Planned', 'Available'],
      ['Transactions', 'Planned', 'Available'],
      ['Compaction of topics', 'Planned', 'Available'],
    ],
    from: 'broker-1:9092', proof: moved('Confluent Community 8.4.1'),
    better: [missing, versus('Consumers that start late have to be up to date as soon as possible', at, (s) => disk('Up to date after', s))],
  };
};
const nats = (): Rival => {
  const at = 'NATS', [ours, theirs] = both('Batches of 128 KB', at), throughput = (s: string) => other('Throughput, 4 KB', s);
  return {
    name: at, to: 'nats-alternative', line: 'Durability, performance, limits', title: 'NATS JetStream alternative, durable by default | velocior', heading: 'NATS JetStream alternative, durable by default',
    description: `Every record on disk before it is acknowledged, at ${ours} against ${theirs} for NATS JetStream with the same promise. Kafka protocol, free for your business.`,
    intro: `Every record is on disk before it is acknowledged, and velocior writes ${Math.round(number(ours) / number(theirs))} times as much as JetStream with the same promise.`,
    bars: { heading: 'Acknowledged before the disk write', note: `${CORES} With every record on disk first, NATS did not keep up with this load.`, pairs: FOUR.map((what) => pair(what, at, (s) => steady(what, s))), most: most(at) },
    facts: [
      ['Acknowledgement by default', 'After the disk write', ['Before the disk write, flushed every 2 minutes', source('docs.nats.io/learn/clustering')]],
      ['Simulated power failures', ['No acknowledged record lost in 71,808 crashes and power failures, own test', '/features#crash-tested'], ['131,418 of 930,005 messages lost, Jepsen test of version 2.12.1', source('jepsen.io')]],
      ['Licence', 'PolyForm Perimeter 1.0.1: no competing products', 'Apache License 2.0'],
      ['Protocol', 'Kafka', 'NATS'],
      ['NATS clients', 'Planned', 'Available'],
      ['Request and reply, wildcards', 'Planned', 'Available'],
      ['TLS', ['Available', '/encryption'], 'Available'],
      ['Sign-in and access control', ['Available', '/encryption'], 'Available'],
      ['Replication on several servers', 'Planned', 'Available'],
    ],
    better: ['Replication is required today.', 'Applications depend on request and reply, or on subjects with wildcards.', versus('Maximum throughput in batches of 4 KB decides', at, throughput, ', acknowledged before the disk write')],
  };
};
export const RIVALS = [redpanda(), confluent(), nats()];
