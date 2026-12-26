// Medians of the runs described in the caption of the table. Change them only together with a new measurement.
export const when = { day: '26 December 2026', kafka: '4.4.0', cores: 8 };
export const start = { ours: '0.06', kafka: '7.4' };
export const memory = { ours: 5, kafka: 407 };
export const table: { what: string; ours: string; kafka: string; behind?: true }[] = [
  { what: 'Written to disk before the answer, each second', ours: '473 MB', kafka: '43 MB' },
  { what: 'Confirmed from memory, as Kafka does by default, each second', ours: '2,207 MB', kafka: '1,688 MB' },
  { what: 'Memory while it does that', ours: '104 MB', kafka: '1,034 MB' },
  { what: 'Back after a crash under load', ours: '0.12 s', kafka: '14.6 s' },
  { what: 'Started again', ours: '0.07 s', kafka: '4.7 s' },
];
