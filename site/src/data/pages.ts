// Every page that shows a file of the repository: its address, its file, its name in lists and one line about it.
import { HOME } from './repo';

export interface Page { to: string; file: string; name: string; line: string; title: string; description: string }
const page = (to: string, file: string, name: string, line: string, title: string, description: string): Page => ({ to, file, name, line, title, description });
export const GROUPS: [string, Page[]][] = [
  ['Start', [
    page('install', 'docs/INSTALL.md', 'Installation', 'Build, container, systemd', 'Installation | velocior', 'Install velocior from source, as a container or as a systemd service: requirements, first start, update and removal.'),
    page('migration', 'docs/MIGRATION.md', 'Migration', 'Three steps, and the way back', 'Migration from Kafka | velocior', 'Move from Kafka, Confluent, Redpanda, WarpStream or AutoMQ to velocior: three steps, verification, compatibility, tested client libraries and the way back.'),
  ]],
  ['Operation', [
    page('configuration', 'docs/CONFIGURATION.md', 'Configuration', 'Options and topic settings', 'Configuration | velocior', 'Every option of the velocior server and every topic setting, with its default.'),
    page('monitoring', 'docs/MONITORING.md', 'Monitoring', 'Metrics, alerts, health checks', 'Monitoring | velocior', 'Metrics for Prometheus, alert rules and health checks of velocior.'),
    page('troubleshooting', 'docs/TROUBLESHOOTING.md', 'Troubleshooting', 'Messages and what to do', 'Troubleshooting | velocior', 'Messages of velocior, their cause and what to do.'),
  ]],
  ['Background', [
    page('features', 'docs/FEATURES.md', 'Features', 'Every name with its proof', 'Features | velocior', 'One Log, Disk-First Writes, Lean Core, One-Command Migration and every other feature of velocior, each with one sentence and its proof.'),
    page('benchmarks', 'docs/BENCHMARKS.md', 'Benchmarks', 'Conditions and results', 'Benchmarks: velocior, Kafka, Confluent, NATS and Redpanda', 'Five event streaming systems under the same seven loads: conditions, result, and where other systems are faster.'),
    page('comparison', 'docs/COMPARISON.md', 'Comparison', 'Ten systems, with sources', 'Comparison with ten systems | velocior', 'One documented limitation of Kafka, Confluent, Redpanda, NATS, Pulsar, Iggy, WarpStream, AutoMQ, Aeron and ZeroMQ, with its source, and the corresponding property of velocior.'),
    page('design', 'docs/DESIGN.md', 'Design', 'How one log works', 'Design | velocior', 'Architecture of velocior: one log for all partitions, acknowledgement from disk, and how each part is tested.'),
    page('roadmap', 'docs/ROADMAP.md', 'Roadmap', 'Status of every feature', 'Roadmap | velocior', 'Project status, the criteria for version 1.0, and every feature with its state: available, in development or planned.'),
  ]],
];
export const RESULTS = page('results', 'bench/results/2026-12-27.md', 'All results', 'Every value and every run', 'Benchmark results of 27 December 2026 | velocior', 'All 49 measurements of velocior, Kafka, Confluent, NATS and Redpanda, with the test conditions and every individual run.');
export const PAGES = [...GROUPS.flatMap(([, pages]) => pages), RESULTS];

/** Where a link of a file leads: to its page here, or into the repository. */
export function lead(to: string, from: string): string {
  if (/^(https?:|#|mailto:)/.test(to)) return to;
  const [name, part] = to.split('#'), at = new URL(name!, `file:///${from}`).pathname.slice(1).replace(/\/$/, ''), here = PAGES.find((p) => p.file === at);
  return (at === 'README.md' ? '/' : here ? `/${here.to}` : `${HOME}/blob/main/${at}`) + (part ? `#${part}` : '');
}
