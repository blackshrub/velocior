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

/** All 49 measurements for velocior and one other system, in the rows of the home page. A difference below 5 percent counts as equal. */
export const duel = (system: string) => {
  const at = SERVERS.indexOf(system);
  const rank = (l: Line): Rank => { const a = l.values[0]!, b = l.values[at]!; return Math.max(a, b) / Math.min(a, b) < 1.05 ? 'equal' : l.more === a > b ? 'first' : 'behind'; };
  const all = [...board, { name: 'Throughput, start', lines: others }].map((m) => ({ name: m.name, fields: m.lines.map((l) => ({ rank: rank(l), says: `${l.name}. velocior ${l.shown[0]}, ${system} ${l.shown[at]}` })) }));
  const count = (r: Rank) => all.flatMap((m) => m.fields).filter((f) => f.rank === r).length;
  return { rows: all, won: count('first'), equal: count('equal'), behind: count('behind') };
};

/** A cell is a text, a text with its source, or one of the states of the roadmap. */
export type Cell = string | [text: string, to: string];
export interface Rival {
  name: string; to: string; line: string; title: string; heading: string; description: string; intro: string;
  /** The heading above the bars, the bars, and what was the same for both. */
  bars: { heading: string; pairs: ReturnType<typeof pair>[]; note: string };
  facts: [string, Cell, Cell][];
  /** The address in the example of the three steps, and the result of the test with this system (docs/MIGRATION.md). Without them, the page says what a change needs today. */
  from?: string; proof?: string;
  better: string[];
}
const missing = 'Replication, transactions, encryption or access control are required today.';
const first = (system: string) => ({
  heading: 'Every record on disk first', note: 'Constant load of 307 MB per second on the same machine.',
  pairs: [pair('CPU time', system, (s) => disk('CPU time', s)), pair('Peak memory', system, (s) => disk('Peak memory', s))],
});
/** What docs/MIGRATION.md says about the test with one system. */
const moved = (name: string) => { const n = migration.replace(/\s+/g, ' ').match(new RegExp(`${name.replace(/\./g, '\\.')}: ([\\d,]+) of \\1 records`))?.[1]; if (!n) throw new Error(`docs/MIGRATION.md: no test with ${name}`); return `In the test with ${name}, all ${n} records arrived, none twice and none missing.`; };
const both = (what: string, system: string) => [disk(what, 'velocior'), disk(what, system)] as const;

const redpanda = (): Rival => {
  const at = 'Redpanda', bars = first(at), [cpu, theirs] = both('CPU time', at), [mb, more] = both('Peak memory', at);
  return {
    name: at, to: 'redpanda-alternative', line: 'Licence, performance, switch', title: 'Open source Redpanda alternative | velocior', heading: 'Open source Redpanda alternative',
    description: `Kafka-compatible, Apache License 2.0, no limit on cores. Same load, records on disk first: CPU time ${cpu} against ${theirs}, memory ${mb} against ${more}.`,
    intro: 'The same Kafka protocol, with every feature under the Apache License 2.0 and no limit on processor cores.',
    bars: { ...bars, pairs: [...bars.pairs, pair('Latency, 99%', at, (s) => disk('Latency, 99%', s))] },
    facts: [
      ['Licence', 'Apache License 2.0', ['Community Edition, free for up to 50 cores per organization', source('docs.redpanda.com/current/get-started/licensing')]],
      ['Source code', 'Public', ['Public repository archived on 12 November 2026', source('github.com/redpanda-data/redpanda')]],
      ['Acknowledgement by default', 'After the disk write', 'After the disk write'],
      ['Memory without load', other('Idle memory', 'velocior'), other('Idle memory', at)],
      ['Role-based access, audit log', 'Planned', 'Enterprise licence'],
      ['TLS', 'In development', 'Available'],
      ['Sign-in and access control', 'Planned', 'Available'],
      ['Replication on several servers', 'Planned', 'Available'],
      ['Transactions', 'Planned', 'Available'],
    ],
    from: 'redpanda-1:9092', proof: moved('Redpanda 26.2.2'),
    better: [missing, `Median latency decides: ${disk('Latency, median', at)} against ${disk('Latency, median', 'velocior')}.`, `Maximum throughput in batches of 128 KB decides: ${disk('Batches of 128 KB', at)} against ${disk('Batches of 128 KB', 'velocior')}.`],
  };
};
const confluent = (): Rival => {
  const at = 'Confluent', bars = first(at), [cpu, theirs] = both('CPU time', at), [mb, more] = both('Peak memory', at), start = (s: string) => other('Start without data', s);
  return {
    name: at, to: 'confluent-alternative', line: 'Licence, performance, switch', title: 'Open source Confluent alternative | velocior', heading: 'Open source Confluent alternative',
    description: `Kafka-compatible and free in every part, without a licence key or Java runtime. Same load: CPU time ${cpu} against ${theirs}, memory ${mb} against ${more}.`,
    intro: 'The same Kafka protocol in one program, without a Java runtime. There is one edition, and it is free.',
    bars: { ...bars, pairs: [...bars.pairs, pair('First answer after a start', at, start)] },
    facts: [
      ['Licence', 'Apache License 2.0, one edition', ['Community licence, and a paid Enterprise licence', source('docs.confluent.io/platform/current/installation/license')]],
      ['Role-based access, audit log', 'Planned', 'Enterprise licence'],
      ['Tiered storage, second cluster', 'Planned', 'Enterprise licence'],
      ['Runtime', 'One program', 'Java'],
      ['Memory without load', other('Idle memory', 'velocior'), other('Idle memory', at)],
      ['Kafka Connect, Kafka Streams, Schema Registry', ['Tested with velocior', '/migration#tested-client-libraries'], 'Included'],
      ['TLS', 'In development', 'Available'],
      ['Sign-in and access control', 'Planned', 'Available'],
      ['Replication on several servers', 'Planned', 'Available'],
      ['Transactions', 'Planned', 'Available'],
    ],
    from: 'broker-1:9092', proof: moved('Confluent Community 8.4.1'),
    better: [missing, `Latency of 99% decides: ${disk('Latency, 99%', at)} against ${disk('Latency, 99%', 'velocior')} with every record on disk first.`, `Maximum throughput in batches of 128 KB decides: ${disk('Batches of 128 KB', at)} against ${disk('Batches of 128 KB', 'velocior')}.`],
  };
};
const nats = (): Rival => {
  const at = 'NATS', [ours, theirs] = both('Batches of 128 KB', at), throughput = (s: string) => other('Throughput, 4 KB', s);
  return {
    name: at, to: 'nats-alternative', line: 'Durability, performance, limits', title: 'Open source alternative to NATS JetStream | velocior', heading: 'Open source alternative to NATS JetStream',
    description: `Every record on disk before it is acknowledged, at ${ours} against ${theirs} for NATS JetStream with the same promise. Kafka protocol, Apache License 2.0.`,
    intro: `Every record is on disk before it is acknowledged, and velocior writes ${Math.round(number(ours) / number(theirs)) === 6 ? 'six' : (number(ours) / number(theirs)).toFixed(1)} times as much as JetStream with the same promise.`,
    bars: { heading: 'Same machine, same load', note: 'CPU time and memory: 307 MB per second, acknowledged before the disk write by both.', pairs: [pair('Throughput, every record on disk first', at, (s) => disk('Batches of 128 KB', s)), pair('CPU time', at, (s) => steady('CPU time', s)), pair('Peak memory', at, (s) => steady('Peak memory', s))] },
    facts: [
      ['Acknowledgement by default', 'After the disk write', ['Before the disk write, flushed every 2 minutes', source('docs.nats.io/learn/clustering')]],
      ['Simulated power failures', ['No acknowledged record lost in 2,490 crashes, own test', '/features#crash-tested'], ['131,418 of 930,005 messages lost, Jepsen test of version 2.12.1', source('jepsen.io')]],
      ['Licence', 'Apache License 2.0', 'Apache License 2.0'],
      ['Protocol', 'Kafka', 'NATS'],
      ['NATS clients', 'Planned', 'Available'],
      ['Request and reply, wildcards', 'Planned', 'Available'],
      ['TLS', 'In development', 'Available'],
      ['Sign-in and access control', 'Planned', 'Available'],
      ['Replication on several servers', 'Planned', 'Available'],
    ],
    better: [missing, 'Applications depend on request and reply, or on subjects with wildcards.', `Maximum throughput in batches of 4 KB decides, acknowledged before the disk write: ${throughput(at)} against ${throughput('velocior')}.`],
  };
};
export const RIVALS = [redpanda(), confluent(), nats()];
