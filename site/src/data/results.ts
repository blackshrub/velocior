// The numbers of the page come from the file with the measured results, so they cannot say anything else.
import raw from '../../../bench/results/2026-12-27.json';

const data = raw as unknown as Record<string, Record<string, Record<string, number>>>;
export const SERVERS = ['velocior', 'Kafka', 'Confluent', 'NATS', 'Redpanda'];

// A half goes to the even number, as in the tables of the results.
const comma = (v: number) => (Math.round(v) - (v % 1 === 0.5 && Math.round(v) % 2 ? 1 : 0)).toLocaleString('en-US');
const ms = (v: number) => `${v >= 100 ? comma(v) : v.toFixed(v >= 10 ? 1 : 2)} ms`;
const s = (v: number) => `${v.toFixed(1)} s`;
const mb = (v: number) => `${comma(v)} MB`;

const TESTS = [
  { key: 'steady', name: 'Steady stream', about: '307 MB per second in batches of 128 KB' },
  { key: 'readers', name: 'Current consumers', about: 'Steady stream with two consumers that read new records' },
  { key: 'catch up', name: 'Late consumers', about: 'Steady stream with consumers that start 8 seconds late' },
  { key: 'small', name: 'Small batches', about: '20.5 MB per second in batches of 16 KB' },
  { key: 'burst', name: 'Bursts', about: 'Bursts of one and a half seconds' },
  { key: 'full', name: 'Full speed, 128 KB', about: 'Full speed in batches of 128 KB' },
  { key: 'full, 4 KB', name: 'Full speed, 4 KB', about: 'Full speed in batches of 4 KB' },
];
const MEASURES = [
  { key: 'processor', name: 'Processor time', about: 'seconds of one core', show: s },
  { key: 'memory', name: 'Peak memory', about: 'including cached files', show: mb },
  { key: 'p50', name: 'Latency, median', about: 'half of the records are confirmed within this time', show: ms },
  { key: 'p99', name: 'Latency, 99%', about: '99 of 100 records are confirmed within this time', show: ms },
  { key: 'p999', name: 'Latency, 99.9%', about: '999 of 1,000 records are confirmed within this time', show: ms },
  { key: 'longest', name: 'Latency, maximum', about: 'the slowest confirmation in all runs', show: ms },
];

export interface Line { name: string; about: string; short: string; values: number[]; shown: string[]; first: number; won: boolean; more: boolean }

function line(test: string, key: string, name: string, about: string, short: string, show: (v: number) => string, more = false): Line {
  const values = SERVERS.map((n) => data[test]![n]![key]!), best = more ? Math.max(...values) : Math.min(...values);
  return { name, about, short, values, shown: values.map(show), first: values.indexOf(best), won: values[0] === best, more };
}

export const tests = TESTS.map((t) => t.name);
export const board = MEASURES.map((m) => ({ name: m.name, lines: TESTS.map((t) => line(t.key, m.key, `${m.name}: ${t.name.charAt(0).toLowerCase() + t.name.slice(1)}`, `${t.about}. Value: ${m.about}`, t.name, m.show)) }));
const speed = (v: number) => `${comma(v)} MB/s`, wait = (v: number) => `${comma(v)} ms`;
export const others = [
  line('burst', 'rate', 'Throughput: bursts', 'Bursts of one and a half seconds. Value: megabytes written per second', 'Throughput, bursts', speed, true),
  line('full', 'rate', 'Throughput: full speed, 128 KB', 'Batches of 128 KB. Value: megabytes written per second', 'Throughput, 128 KB', speed, true),
  line('full, 4 KB', 'rate', 'Throughput: full speed, 4 KB', 'Batches of 4 KB. Value: megabytes written per second', 'Throughput, 4 KB', speed, true),
  line('catch up', 'behind', 'Catch-up time', 'Consumers that start 8 seconds late. Value: time until they read new records', 'Catch-up time', (v) => `${v.toFixed(2)} s`),
  line('start', 'first', 'First start', 'Start with an empty data folder. Value: time until the first answer', 'First start', wait),
  line('start', 'again', 'Restart', 'Start with the data of the previous run. Value: time until the first answer', 'Restart', wait),
  line('start', 'idle', 'Memory at rest', 'Server without load. Value: memory in use', 'Memory at rest', mb),
];

const all = [...board.flatMap((m) => m.lines), ...others];
export const lines = all.length, won = all.filter((l) => l.won).length;
