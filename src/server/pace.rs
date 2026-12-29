//! How fast groups may go into the memory of the system.
//!
//! It takes them at any speed, up to a limit. After that nobody can go on before the disk has written as much, and a disk does not work evenly:
//! for a moment it does nothing for this file, then a lot at once, and everybody who waits feels that. So the server slows down before the limit
//! comes near. Groups have all their speed until much waits for the disk, and less with every moment after that, until they go exactly as fast as
//! the disk takes them. The rest of the room stays free, for the next burst of the clients and the next pause of the disk.
use super::disk::Load;
use std::time::Duration;

/// How much of the room groups use, and how soon.
struct Law {
    /// Until as much waits as may wait for long, that would take so many seconds at the speed beyond the one of the disk.
    time: f64,
    /// This part of all room stays free, or `CUSHION` if that is less.
    free: f64,
}

/// Files in memory go round, and a segment has to be made of them before they are free again. Many drives are slow for half a second now and then,
/// and nobody should notice it.
const ROUND: Law = Law { time: 0.5, free: 0.7 };
/// What lies in a plain file only waits for the disk. So nearly all of the room is for that.
const PLAIN: Law = Law { time: 0.4, free: 0.17 };
const CUSHION: f64 = 512e6;
/// The speed of the disk is an average over so many seconds of its work. It does not show in less, because no disk works evenly.
const AVERAGE: f64 = 1.0;
/// After a pause it is an average over so many seconds at first.
const AGAIN: f64 = 0.1;
/// The disk works if so many bytes are on their way to it. If nobody has looked for so long, it is not known whether it did.
const WORK: u64 = 1 << 20;
const LONG: Duration = Duration::from_secs(1);

/// So many threads take turns when the system holds back whoever writes: these if groups come as fast as the disk takes them, and those if they
/// come much faster than that.
const FEW: usize = 8;
pub const MANY: usize = 64;
const FAST: f64 = 1.5;

#[derive(Default)]
pub struct Pace {
    /// Bytes that the disk had written at the last look, how long it had worked on them, and which of the two laws that was for.
    last: (u64, Duration),
    plain: bool,
    /// Bytes that it writes every second. That is an average over so many seconds.
    disk: Option<f64>,
    known: f64,
    /// When the last look was that had to do with plain files, and the bytes and the time up to then.
    look: Duration,
    left: (u64, Duration),
}

impl Pace {
    /// Groups come again after a pause. At the end of the last ones the disk had little to do, or it wrote something else at the same time. So what it
    /// does now says more about it.
    pub fn again(&mut self) {
        self.known = self.known.min(AGAIN);
    }

    /// How many bytes can go every second from now on. So many went to files until then.
    pub fn after(&mut self, now: Duration, there: u64, load: &Load) -> f64 {
        let (done, busy) = if load.plain { self.left(now, there, load) } else { (load.done, load.busy) };
        if std::mem::replace(&mut self.plain, load.plain) != load.plain {
            // The two count in different ways.
            self.last = (done, busy);
        }
        let last = std::mem::replace(&mut self.last, (done, busy));
        let time = (busy - last.1).as_secs_f64();
        if time > 0.0 {
            let now = (done - last.0) as f64 / time;
            self.known = (self.known + time).min(AVERAGE);
            self.disk = Some(self.disk.map_or(now, |d| d + (time / self.known).min(1.0) * (now - d)));
        }
        let law = if load.plain { &PLAIN } else { &ROUND };
        let (most, waits) = (load.most as f64, load.waits.min(load.most) as f64);
        let (free, disk) = (CUSHION.min(most * law.free), self.disk.unwrap_or(most / law.time));
        match most - free - waits {
            more @ 0.0.. => disk + more / law.time,
            // The nearer the limit, the slower. It never stops before.
            _ => disk * (most - waits) / free,
        }
    }

    /// The system can have written plain files by itself. But whatever came and does not wait any more is on the disk, whoever wrote it.
    fn left(&mut self, now: Duration, there: u64, load: &Load) -> (u64, Duration) {
        let time = now - std::mem::replace(&mut self.look, now);
        if load.sent >= WORK && time < LONG {
            self.left.1 += time;
        }
        // Others write files too, and it only seems then that something came back.
        self.left.0 = self.left.0.max((there + (1 << 40)).saturating_sub(load.used));
        self.left
    }

    /// Bytes that the disk writes every second, if that is known.
    pub fn disk(&self) -> Option<f64> {
        self.disk
    }

    /// How many threads should take turns at copying groups into files, if they go with this speed. The system holds back each thread for what it
    /// has written itself, and nobody else can go on while one of them stands still. With 0 there is no need for that.
    pub fn writers(&self, speed: f64, load: &Load) -> usize {
        match self.disk {
            _ if !load.holds => 0,
            Some(disk) if speed <= FAST * disk => FEW,
            _ => MANY,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(mb: f64) -> u64 {
        (mb * 1e6) as u64
    }

    /// Clients send as much as they can, up to 2 GB/s. The disk writes as many MB/s as `disk` says for each hundredth of a second. Returns MB/s and
    /// the room that is left in MB, each time.
    fn run(plain: bool, all: f64, steps: usize, disk: impl Fn(usize) -> f64) -> Vec<(f64, f64)> {
        let (mut pace, mut used, mut written, mut seen) = (Pace::default(), 0.0, 0.0, Vec::new());
        let (mut done, mut busy) = (0, Duration::ZERO);
        for i in 0..steps {
            let now = Duration::from_millis(10 * i as u64);
            if bytes(written) >= done + 32_000_000 {
                // One more segment is on the disk. Before that nobody knows how long it takes.
                (done, busy) = (bytes(written), now);
            }
            // The disk begins when a little waits.
            let (waits, there) = (bytes(used), bytes(used + written));
            let sent = if used > all / 10.0 { waits.min(4 << 20) } else { 0 };
            let (done, busy) = if plain { Default::default() } else { (done, busy) };
            let load = Load { plain, used: waits, sent, most: bytes(all), waits, done, busy, holds: false };
            let speed = pace.after(now, there, &load) / 1e6;
            used += speed.min(2000.0) / 100.0;
            let now = if sent == 0 { 0.0 } else { (disk(i) / 100.0).min(used) };
            (used, written) = (used - now, written + now);
            seen.push((speed.min(2000.0), all - used));
        }
        seen
    }

    #[test]
    fn it_ends_at_the_speed_of_the_disk() {
        for (plain, all, free) in [(false, 6000.0, 512.0), (true, 6000.0, 512.0), (true, 1000.0, 170.0)] {
            let seen = run(plain, all, 1500, |_| 500.0);
            let burst = if plain { 6 } else { 200 };
            assert!(seen[..burst].iter().all(|s| s.0 == 2000.0), "there is room for a burst");
            let evenly = |w: &[(f64, f64)]| w[1].0 <= w[0].0 + 1.0 && w[1].0 > w[0].0 * if plain { 0.9 } else { 0.98 };
            // The first look at the disk comes before it has done anything.
            let uneven = seen.windows(2).skip(10).position(|w| !evenly(w));
            assert_eq!(uneven.map(|i| &seen[i + 10..i + 12]), None, "it slows down evenly");
            let (speed, left) = seen[1499];
            assert!((speed - 500.0).abs() < 5.0 && (left - free).abs() < 5.0, "{speed} MB/s, {left} MB left");
        }
    }

    #[test]
    fn it_goes_on_while_there_is_room() {
        // The disk stands still for a fifth of every second.
        let seen = run(false, 6000.0, 3000, |i| if i % 100 < 20 { 0.0 } else { 625.0 });
        let end = &seen[2000..];
        assert!(end.iter().all(|s| s.1 > 0.0), "all room was used up");
        assert!(end.iter().all(|s| s.0 > 200.0), "it stopped, or nearly");
        // A slow disk and a small room. What stays free is what the disk writes in a second, or less.
        for (all, disk) in [(6000.0, 20.0), (40.0, 100.0), (40.0, 5.0)] {
            let (speed, left) = *run(false, all, 3000, |_| disk).last().unwrap();
            assert!((speed / disk - 1.0).abs() < 0.05 && left > all.min(disk) / 5.0, "{speed} MB/s, {left} MB left");
        }
    }

    #[test]
    fn after_a_pause_it_soon_knows_the_disk_again() {
        let (mut pace, mut done, mut busy) = (Pace::default(), 0, Duration::ZERO);
        let mut write = |pace: &mut Pace, mb: u64, looks: u32| {
            for _ in 0..looks {
                (done, busy) = (done + mb * 1_000_000, busy + Duration::from_millis(20));
                pace.after(busy, 0, &Load { most: 1 << 30, done, busy, ..Default::default() });
            }
            (pace.disk().unwrap() / 1e6).round()
        };
        assert_eq!(write(&mut pace, 10, 100), 500.0);
        let low = write(&mut pace, 2, 25);
        assert!(low < 400.0, "the disk had less to do: {low} MB/s");
        pace.again();
        let soon = write(&mut pace, 10, 10);
        assert!(500.0 - soon < (500.0 - low) / 2.0, "{low} and {soon} MB/s, a fifth of a second later");
        let later = write(&mut pace, 2, 5);
        assert!(later > 350.0, "it does not follow every moment: {later} MB/s");
    }

    #[test]
    fn what_leaves_the_memory_says_how_fast_the_disk_is() {
        let (mut pace, mut now) = (Pace::default(), Duration::ZERO);
        // So many MB were written to files, so many wait for the disk, and it works.
        let mut look = |pace: &mut Pace, ms: u64, there: f64, used: f64, works: bool| {
            now += Duration::from_millis(ms);
            let sent = if works { WORK } else { WORK - 1 };
            pace.after(
                now,
                bytes(there),
                &Load { plain: true, used: bytes(used), most: 1 << 30, sent, ..Default::default() },
            );
            pace.disk().map(|d| (d / 1e6).round())
        };
        assert_eq!(look(&mut pace, 10, 0.0, 0.0, false), None);
        assert_eq!(look(&mut pace, 100, 200.0, 200.0, false), None, "nobody has asked the disk for anything");
        assert_eq!(look(&mut pace, 100, 300.0, 250.0, true), Some(500.0));
        assert_eq!(look(&mut pace, 300, 300.0, 130.0, true), Some(425.0), "in the first second it is a plain average");
        assert_eq!(look(&mut pace, 5000, 300.0, 0.0, true), Some(425.0), "it may have had nothing to do");
        assert_eq!(
            look(&mut pace, 500, 300.0, 900.0, true),
            Some(189.0),
            "somebody else writes files, nothing came back"
        );
        // With the other law, the disk says itself what it has done.
        let round = Load { most: 1 << 30, done: 7 << 30, busy: Duration::from_secs(9), ..Default::default() };
        pace.after(Duration::from_secs(9), 0, &round);
        assert_eq!(pace.disk().map(|d| (d / 1e6).round()), Some(189.0), "that says nothing about the time before");
    }

    #[test]
    fn threads_take_turns_when_the_system_holds_them_back() {
        let (pace, holds) =
            (Pace { disk: Some(5e8), ..Default::default() }, Load { holds: true, ..Default::default() });
        assert_eq!(pace.writers(9e8, &Load::default()), 0);
        assert_eq!([7e8, 9e8].map(|speed| pace.writers(speed, &holds)), [FEW, MANY]);
        assert_eq!(Pace::default().writers(1e8, &holds), MANY, "nobody knows the disk yet");
    }
}
