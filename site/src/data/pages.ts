// Every page: its address, its name in lists and one line about it. Most pages show a file of the repository.
import { HOME } from './repo';
import { RIVALS } from './rivals';

/** A page in the lists of the site. Most of them show a file of the repository. */
export interface Entry { to: string; name: string; line: string }
export interface Page extends Entry { file: string; title: string; description: string }
const page = (to: string, file: string, name: string, line: string, title: string, description: string): Page => ({ to, file, name, line, title, description });
const START = [
  page('install', 'docs/INSTALL.md', 'Installation', 'Build, container, systemd', 'Install a Kafka-compatible server on Linux | velocior', 'Install velocior from source, as a container or as a systemd service. One program, without a Java runtime or ZooKeeper. First start, update and removal.'),
  page('local-development', 'docs/LOCAL.md', 'Local development', 'Docker, tests, laptop', 'Kafka for local development and tests | velocior', 'A Kafka-compatible server for laptops and test runs: 4 MB of memory without load, first answer after 31 ms, no Java runtime and no ZooKeeper.'),
  page('migration', 'docs/MIGRATION.md', 'Migration', 'Three steps, and the way back', 'Migrate from Kafka with one command | velocior', 'Move topics, records and consumer offsets from Kafka, Confluent or Redpanda while the old system keeps running. Three steps, verification and the way back.'),
  page('faq', 'docs/FAQ.md', 'FAQ', 'Compatibility, safety, cost', 'FAQ: replacing Kafka with velocior', 'Is velocior a replacement for Kafka? Do applications change? Can an acknowledged record be lost? Is it ready for production? Short answers with proof.'),
];
const OPERATION = [
  page('configuration', 'docs/CONFIGURATION.md', 'Configuration', 'Options and topic settings', 'Configuration: server options and topic settings | velocior', 'Every option of the velocior server and every Kafka topic setting with its default, its meaning and a reason to change it.'),
  page('encryption', 'docs/ENCRYPTION.md', 'Encryption and access', 'TLS, sign-in, access rules', 'Encryption, sign-in and access rules for Kafka clients | velocior', 'Encrypt connections with TLS 1.3 and a post-quantum key exchange, let clients sign in with SCRAM, and set access rules with kafka-acls.sh.'),
  page('monitoring', 'docs/MONITORING.md', 'Monitoring', 'Metrics, alerts, health checks', 'Monitoring with Prometheus: metrics and alerts | velocior', 'Prometheus metrics, alert rules and health checks of velocior, a Kafka-compatible server: consumer lag, throughput, latency, disk space and errors.'),
  page('troubleshooting', 'docs/TROUBLESHOOTING.md', 'Troubleshooting', 'Messages and what to do', 'Troubleshooting: messages, causes, remedies | velocior', 'Messages of velocior and of Kafka clients that connect to it, with the cause of each message and what to do.'),
];
const COMPARISON = [
  page('benchmarks', 'docs/BENCHMARKS.md', 'Benchmarks', 'Conditions and results', 'Kafka vs Redpanda vs NATS vs velocior: benchmark 2026', 'CPU time, memory, latency and throughput of velocior, Kafka, Confluent, Redpanda and NATS in seven loads on one machine, and where other systems are faster.'),
  page('comparison', 'docs/COMPARISON.md', 'Ten systems', 'One limitation each, with source', 'Kafka alternatives compared: ten systems, with sources', 'Kafka, Confluent, Redpanda, NATS, Pulsar, Iggy, WarpStream, AutoMQ, Aeron and ZeroMQ: one documented limitation of each, with its source.'),
];
const BACKGROUND = [
  page('features', 'docs/FEATURES.md', 'Features', 'Every name with its proof', 'Features: One Log, Disk-First Writes, Lean Core | velocior', 'One Log, Disk-First Writes, Lean Core, One-Command Migration and every other feature of velocior, each with one sentence and its proof.'),
  page('design', 'docs/DESIGN.md', 'Design', 'How one log works', 'Design: one log for all Kafka partitions | velocior', 'Architecture of velocior: one log for all partitions, acknowledgement from disk, and how each part is tested.'),
  page('roadmap', 'docs/ROADMAP.md', 'Roadmap', 'Status of every feature', 'Roadmap to version 1.0 | velocior', 'Project status, the criteria for version 1.0, and every feature with its state: available, in development or planned.'),
];
export const GROUPS: [string, Entry[]][] = [['Start', START], ['Operation', OPERATION], ['Comparison', [...COMPARISON, ...RIVALS]], ['Background', BACKGROUND]];
export const RESULTS = page('results', 'bench/results/2026-12-27.md', 'All results', 'Every value and every run', 'All 49 benchmark results of 27 December 2026 | velocior', 'All 49 measurements of velocior, Kafka, Confluent, NATS and Redpanda, with the test conditions and every individual run.');
export const PAGES = [...START, ...OPERATION, ...COMPARISON, ...BACKGROUND, RESULTS];

/** Where a link of a file leads: to its page here, or into the repository. */
export function lead(to: string, from: string): string {
  if (to.startsWith('https://velocior.io/')) return to.slice(19);
  if (/^(https?:|#|mailto:)/.test(to)) return to;
  const [name, part] = to.split('#'), at = new URL(name!, `file:///${from}`).pathname.slice(1).replace(/\/$/, ''), here = PAGES.find((p) => p.file === at);
  return (at === 'README.md' ? '/' : here ? `/${here.to}` : `${HOME}/blob/main/${at}`) + (part ? `#${part}` : '');
}
