// The numbers of the page come from the file with the measured results, so they cannot say anything else.
import raw from '../../../bench/results/2026-12-27.json';

const data = raw as unknown as Record<string, Record<string, Record<string, number>>>;
export const SERVERS = ['velocior', 'Kafka', 'Confluent', 'NATS', 'Redpanda'];

const comma = (v: number) => Math.round(v).toLocaleString('en-US');
const ms = (v: number) => `${v >= 100 ? comma(v) : v.toFixed(2)} ms`;
const s = (v: number) => `${v.toFixed(1)} s`;
const mb = (v: number) => `${comma(v)} MB`;

const TESTS = [
  { key: 'steady', name: 'Steady', about: '307 MB a second in batches of 128 KB' },
  { key: 'readers', name: 'Readers', about: 'The steady stream, with two readers at the front' },
  { key: 'catch up', name: 'Late readers', about: 'The steady stream, with readers who start 8 seconds late' },
  { key: 'small', name: 'Small', about: '20.5 MB a second in batches of 16 KB' },
  { key: 'burst', name: 'Bursts', about: 'Bursts of a second and a half' },
  { key: 'full', name: 'Full, 128 KB', about: 'Full speed, in batches of 128 KB' },
  { key: 'full, 4 KB', name: 'Full, 4 KB', about: 'Full speed, in batches of 4 KB' },
];
const MEASURES = [
  { key: 'processor', name: 'Processor time', about: 'seconds of one core', show: s },
  { key: 'memory', name: 'Memory', about: 'at its highest', show: mb },
  { key: 'p50', name: 'Half confirmed', about: 'half of the records confirmed within', show: ms },
  { key: 'p99', name: '99 of 100', about: '99 of 100 records confirmed within', show: ms },
  { key: 'p999', name: '999 of 1,000', about: '999 of 1,000 records confirmed within', show: ms },
  { key: 'longest', name: 'Longest wait', about: 'of any record in any run', show: ms },
];

export interface Line { name: string; about: string; short: string; values: number[]; shown: string[]; first: number; won: boolean; more: boolean }

function line(test: string, key: string, name: string, about: string, short: string, show: (v: number) => string, more = false): Line {
  const values = SERVERS.map((n) => data[test]![n]![key]!), best = more ? Math.max(...values) : Math.min(...values);
  return { name, about, short, values, shown: values.map(show), first: values.indexOf(best), won: values[0] === best, more };
}

export const tests = TESTS.map((t) => t.name);
export const board = MEASURES.map((m) => ({ name: m.name, lines: TESTS.map((t) => line(t.key, m.key, `${m.name}, ${m.about}`, t.about, t.name, m.show)) }));
const speed = (v: number) => `${comma(v)} MB/s`, wait = (v: number) => `${comma(v)} ms`;
export const others = [
  line('burst', 'rate', 'Written each second', 'Bursts of a second and a half', 'Written in bursts', speed, true),
  line('full', 'rate', 'Written each second', 'Full speed, in batches of 128 KB', 'Written, 128 KB', speed, true),
  line('full, 4 KB', 'rate', 'Written each second', 'Full speed, in batches of 4 KB', 'Written, 4 KB', speed, true),
  line('catch up', 'behind', 'Late readers are up to date after', 'The steady stream, with readers who start 8 seconds late', 'Caught up', (v) => `${v.toFixed(2)} s`),
  line('start', 'first', 'First answer', 'Start with an empty folder', 'First start', wait),
  line('start', 'again', 'First answer', 'Start with the data of the last run', 'Next start', wait),
  line('start', 'idle', 'Memory', 'While nothing happens', 'At rest', mb),
];

const all = [...board.flatMap((m) => m.lines), ...others];
export const lines = all.length, won = all.filter((l) => l.won).length;

/** How often the need of a rival is ours, in the steady stream. */
export const against = (rival: string) => (data.steady![rival] ? ['processor', 'memory', 'longest'].map((k) => data.steady![rival]![k]! / data.steady!.velocior![k]!) : null);
