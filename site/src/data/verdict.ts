/** The sentence under the bars of a selected measurement. */
export function verdict(names: string[], values: number[], shown: string[], more: boolean): string {
  const order = values.map((v, i) => ({ v, i })).sort((a, b) => (more ? b.v - a.v : a.v - b.v)), best = order[0]!, next = order.find((o) => o.i !== 0)!, times = (x: number) => (x < 10 ? x.toFixed(1) : String(Math.round(x)));
  const first = values[0] === best.v, ratio = first ? next.v / values[0]! : values[0]! / best.v;
  if (more) return first ? `velocior ranks first. ${names[next.i]} follows with ${shown[next.i]}.` : `${names[best.i]} ranks first and writes ${Math.round((best.v / values[0]! - 1) * 100)}% more than velocior.`;
  if (first) return ratio >= 1.05 ? `velocior ranks first. The next system, ${names[next.i]}, has ${times(ratio)} times this value.` : `velocior ranks first. ${names[next.i]} follows with ${shown[next.i]}.`;
  return ratio >= 1.05 ? `${names[best.i]} ranks first. The value of velocior is ${times(ratio)} times as high.` : `${names[best.i]} ranks first with ${shown[best.i]}.`;
}
