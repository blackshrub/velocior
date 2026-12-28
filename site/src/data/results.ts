// The numbers of the page come from the file with the measured results, so they cannot say anything else.
import raw from '../../../bench/results/2026-12-27.json';
import { SERVERS } from './systems';

const data = raw as unknown as Record<string, Record<string, Record<string, number>>>;
export { SERVERS };

// A half goes to the even number, as in the tables of the results.
const comma = (v: number) => (Math.round(v) - (v % 1 === 0.5 && Math.round(v) % 2 ? 1 : 0)).toLocaleString('en-US');
const ms = (v: number) => `${v >= 100 ? comma(v) : v.toFixed(v >= 10 ? 1 : 2)} ms`;
const s = (v: number) => `${v.toFixed(1)} s`;
const mb = (v: number) => `${comma(v)} MB`;

const TESTS = [
  { key: 'steady', name: 'Constant load', about: '307 MB per second in batches of 128 KB' },
  { key: 'readers', name: 'Consumers without lag', about: 'Constant load with two consumers that read new records' },
  { key: 'catch up', name: 'Consumers 8\u00a0s late', about: 'Constant load with consumers that start 8 seconds late' },
  { key: 'small', name: 'Small batches', about: '20.5 MB per second in batches of 16 KB' },
  { key: 'burst', name: 'Bursts', about: 'Bursts of one and a half seconds' },
  { key: 'full', name: 'Max. throughput, 128\u00a0KB', about: 'Maximum throughput in batches of 128 KB' },
  { key: 'full, 4 KB', name: 'Max. throughput, 4\u00a0KB', about: 'Maximum throughput in batches of 4 KB' },
];
const MEASURES = [
  { key: 'processor', name: 'CPU time', about: 'seconds of CPU time', show: s },
  { key: 'memory', name: 'Peak memory', about: 'megabytes including cached files. Redpanda reserves its memory at the start', show: mb },
  { key: 'p50', name: 'Latency, median', about: 'half of the records are acknowledged within this time', show: ms },
  { key: 'p99', name: 'Latency, 99%', about: '99 of 100 records are acknowledged within this time', show: ms },
  { key: 'p999', name: 'Latency, 99.9%', about: '999 of 1,000 records are acknowledged within this time', show: ms },
  { key: 'longest', name: 'Latency, maximum', about: 'the slowest acknowledgement in all runs', show: ms },
];

/** Where velocior stands. A difference below 5 percent is no result with up to three runs. */
export type Rank = 'first' | 'equal' | 'behind';
/** `first` is the system with the best value, and `place` the position of velocior among the five. */
export interface Line { name: string; about: string; short: string; values: number[]; shown: string[]; first: number; rank: Rank; place: number; more: boolean }

function line(test: string, key: string, name: string, about: string, short: string, show: (v: number) => string, more = false): Line {
  const values = SERVERS.map((n) => data[test]![n]![key]!), [here, ...rest] = values as [number, ...number[]], other = more ? Math.max(...rest) : Math.min(...rest), ahead = more ? here > other : here < other;
  const rank: Rank = Math.max(here, other) / Math.min(here, other) < 1.05 ? 'equal' : ahead ? 'first' : 'behind';
  return { name, about, short, values, shown: values.map(show), first: values.indexOf(ahead ? here : other), rank, place: 1 + rest.filter((v) => (more ? v > here : v < here)).length, more };
}

export const tests = TESTS.map((t) => t.name);
export const board = MEASURES.map((m) => ({ name: m.name, lines: TESTS.map((t) => line(t.key, m.key, `${m.name}: ${t.name.charAt(0).toLowerCase() + t.name.slice(1)}`, `${t.about}. Value: ${m.about}`, t.name, m.show)) }));
const speed = (v: number) => `${comma(v)} MB/s`, wait = (v: number) => `${comma(v)} ms`;
export const others = [
  line('burst', 'rate', 'Throughput: bursts', 'Bursts of one and a half seconds. Value: megabytes written per second', 'Throughput, bursts', speed, true),
  line('full', 'rate', 'Throughput: batches of 128 KB', 'Maximum throughput in batches of 128 KB. Value: megabytes written per second', 'Throughput, 128\u00a0KB', speed, true),
  line('full, 4 KB', 'rate', 'Throughput: batches of 4 KB', 'Maximum throughput in batches of 4 KB. Value: megabytes written per second', 'Throughput, 4\u00a0KB', speed, true),
  line('catch up', 'behind', 'Time to clear a lag of 8 seconds', 'Consumers that start 8 seconds late. Value: time until they read new records', 'Time to clear a lag of 8\u00a0s', (v) => `${v.toFixed(2)} s`),
  line('start', 'first', 'Start without data', 'First start with an empty data folder. Value: time until the first answer', 'Start without data', wait),
  line('start', 'again', 'Start with data', 'Restart with the data of the previous run. Value: time until the first answer', 'Start with data', wait),
  line('start', 'idle', 'Idle memory', 'Server without load. Value: memory in use', 'Idle memory', mb),
];

/** The five systems for one measurement, the best first. */
export const sorted = (l: Line) => SERVERS.map((name, i) => ({ name, shown: l.shown[i]!, value: l.values[i]!, w: l.values[i]! / Math.max(...l.values) })).sort((a, b) => (l.more ? b.value - a.value : a.value - b.value));

const all = [...board.flatMap((m) => m.lines), ...others];
const count = (rank: Rank) => all.filter((l) => l.rank === rank).length;
export const lines = all.length, won = count('first'), equal = count('equal'), behind = count('behind');
