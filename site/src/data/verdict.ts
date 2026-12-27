export const SERVERS = ['velocior', 'Kafka', 'Confluent', 'NATS', 'Redpanda'];

/** The sentence under the bars of a selected measurement. */
export function verdict(values: number[], shown: string[], more: boolean, names = SERVERS): string {
  const order = values.map((v, i) => ({ v, i })).sort((a, b) => (more ? b.v - a.v : a.v - b.v)), best = order[0]!, other = order.find((o) => o.i !== 0)!, here = values[0]!, times = (x: number) => (x < 10 ? x.toFixed(1) : String(Math.round(x)));
  const ratio = Math.max(here, other.v) / Math.min(here, other.v);
  if (ratio < 1.05) return `Equal. The best value is ${shown[best.i]} (${names[best.i]}), the difference between velocior and ${names[other.i]} is ${((ratio - 1) * 100).toFixed(1)} percent.`;
  if (best.i === 0) return more ? `velocior ranks first. ${names[other.i]} follows with ${shown[other.i]}.` : `velocior ranks first. The next system, ${names[other.i]}, has ${times(ratio)} times this value.`;
  const place = ['second', 'third', 'fourth', 'last'][order.findIndex((o) => o.i === 0) - 1];
  return more ? `${names[best.i]} ranks first and writes ${Math.round((ratio - 1) * 100)} percent more. velocior ranks ${place}.` : `${names[best.i]} ranks first. velocior ranks ${place} with ${times(ratio)} times this value.`;
}
