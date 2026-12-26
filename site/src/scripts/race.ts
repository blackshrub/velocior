// Starts both servers in real time: the clocks run as long as the servers really took.
const race = document.querySelector<HTMLElement>('#race')!;
const button = document.querySelector<HTMLButtonElement>('#start')!;
const told = document.querySelector<HTMLElement>('#told')!;
const lanes = [
  { clock: document.querySelector<HTMLElement>('#ours')!, takes: Number(race.dataset.ours), shown: race.dataset.ours! },
  { clock: document.querySelector<HTMLElement>('#kafka')!, takes: Number(race.dataset.kafka), shown: race.dataset.kafka! },
];
const show = (clock: HTMLElement, text: string) => { clock.firstChild!.nodeValue = text; };

button.addEventListener('click', () => {
  if (button.getAttribute('aria-disabled') === 'true') return;
  button.setAttribute('aria-disabled', 'true');
  told.textContent = '';
  race.dataset.run = 'wait';
  let from = 0;
  const tick = (now: number) => {
    from ||= now;
    const past = (now - from) / 1000;
    let left = 0;
    lanes.forEach((lane, i) => {
      if (past >= lane.takes) {
        show(lane.clock, lane.shown);
        if (i === 0 && race.dataset.run === 'wait') race.dataset.run = 'go';
      } else {
        show(lane.clock, past.toFixed(i === 0 ? 2 : 1));
        left++;
      }
    });
    if (left) return void requestAnimationFrame(tick);
    race.dataset.run = 'done';
    button.setAttribute('aria-disabled', 'false');
    button.textContent = 'Once more';
    told.textContent = `velocior was ready after ${lanes[0].shown} seconds, Kafka after ${lanes[1].shown} seconds.`;
  };
  requestAnimationFrame(tick);
});
