//! How fast groups may go into the memory of the system.
//!
//! It takes them at any speed, up to a limit. After that nobody can go on before the disk has written as much, and a disk does not work evenly:
//! for a moment it does nothing for this file, then a lot at once, and everybody who waits feels that. So the server slows down before the limit
//! comes near. A part of the room stays free, to even out such moments. The rest is used up a little slower with every second, until groups go
//! exactly as fast as the disk takes them.
use std::time::Duration;

/// At this speed the room that is left would be used up in so many seconds.
const TIME: f64 = 1.0;
/// So many bytes stay free, or this part of all room if that is less.
const CUSHION: f64 = 64e6;
const PART: f64 = 0.25;
/// The speed of the disk is an average over so many seconds. It does not show in less, because no disk works evenly.
const AVERAGE: f64 = 1.0;
/// So many seconds a burst can last.
///
/// At some level the system begins to write by itself, with the oldest files. Those are chunks, and most of the small ones are gone before they have
/// to be on the disk. It also sends as much as it can at once, and then everybody else who needs the disk waits behind that. So usually everything
/// stays below that level. A burst is over before any of this matters, and it can have all the room there is.
const BURST: f64 = 3.0;

/// What somebody saw at one moment.
#[derive(Clone, Copy)]
pub struct Look {
    pub time: Duration,
    /// Bytes that went to the disk directly, and have reached it.
    pub landed: u64,
    /// Bytes that it has written from the memory of the system, and how long it worked on them.
    pub done: u64,
    pub busy: Duration,
    /// Bytes in that memory that it does not have yet. From where on the system writes by itself, and from where on it stops programs.
    pub used: u64,
    pub begin: u64,
    pub stop: u64,
}

#[derive(Default)]
pub struct Pace {
    last: Option<Look>,
    /// Bytes a second that reach the disk, from the memory and directly.
    slow: Option<f64>,
    direct: f64,
    /// How much of the time for a burst is over.
    burst: f64,
}

impl Pace {
    /// Up to how many bytes can wait for the disk, and how many can go every second from now on.
    pub fn after(&mut self, look: Look) -> (u64, f64) {
        // If the system does not say how much it takes, nothing goes into its memory, and there is nothing to share out.
        if look.stop == 0 {
            return (0, f64::INFINITY);
        }
        if let Some(last) = self.last.replace(look) {
            let (time, busy) = ((look.time - last.time).as_secs_f64(), (look.busy - last.busy).as_secs_f64());
            let part = |time: f64| (time / AVERAGE).min(1.0);
            // The room would say the same, but in jumps: a segment comes at once, and then its chunk goes at once.
            if busy > 0.0 {
                let now = (look.done - last.done) as f64 / busy;
                self.slow = Some(self.slow.map_or(now, |s| s + part(busy) * (now - s)));
            }
            if time > 0.0 {
                self.direct += part(time) * ((look.landed - last.landed) as f64 / time - self.direct);
            }
            let more = if look.used > look.begin / 2 { time } else { -time };
            self.burst = (self.burst + more / BURST).clamp(0.0, 1.0);
        }
        // Some machines are set to begin with nearly nothing.
        let level = if look.begin < look.stop / 2 { look.stop } else { look.begin };
        let most = look.stop as f64 - self.burst * (look.stop - level) as f64;
        let (left, disk) = ((most - look.used as f64).max(0.0), self.slow.unwrap_or(0.0) + self.direct);
        (most as u64, left / TIME + (disk - CUSHION.min(most * PART) / TIME).max(0.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Clients send as much as they can, up to 2 GB/s. The disk writes as many MB/s as `disk` says for each hundredth of a second. Returns MB/s and
    /// the room that is left in MB, each time.
    fn run(all: f64, steps: usize, disk: impl Fn(usize) -> f64) -> Vec<(f64, f64)> {
        run_with(all, all, steps, disk)
    }

    fn run_with(begin: f64, all: f64, steps: usize, disk: impl Fn(usize) -> f64) -> Vec<(f64, f64)> {
        let (mut pace, mut used, mut written, mut seen) = (Pace::default(), 0.0, 0.0, Vec::new());
        let (mut done, mut busy) = (0, Duration::ZERO);
        for i in 0..steps {
            let time = Duration::from_millis(10 * i as u64);
            let bytes = |mb: f64| (mb * 1e6) as u64;
            if bytes(written) >= done + 32_000_000 {
                // One more segment is on the disk. Before that nobody knows how long it takes.
                (done, busy) = (bytes(written), time);
            }
            let look = Look { time, landed: 0, done, busy, used: bytes(used), begin: bytes(begin), stop: bytes(all) };
            let speed = (pace.after(look).1 / 1e6).min(2000.0);
            used += speed / 100.0;
            let now = (disk(i) / 100.0).min(used);
            (used, written) = (used - now, written + now);
            seen.push((speed, all - used));
        }
        seen
    }

    #[test]
    fn it_ends_at_the_speed_of_the_disk() {
        let seen = run(6000.0, 1500, |_| 500.0);
        assert!(seen[..200].iter().all(|s| s.0 == 2000.0), "there is room for a burst");
        assert!(seen.windows(2).all(|w| w[1].0 <= w[0].0 + 1.0 && w[1].0 > w[0].0 * 0.98), "it slows down evenly");
        let (speed, left) = seen[1499];
        assert!((speed - 500.0).abs() < 5.0 && (left - 64.0).abs() < 5.0, "{speed} MB/s, {left} MB left");
    }

    #[test]
    fn a_burst_has_all_the_room() {
        let seen = run_with(400.0, 600.0, 1500, |_| 500.0);
        let used = |i: usize| 600.0 - seen[i].1;
        assert!(used(100) < 400.0 && (200..300).any(|i| used(i) > 400.0), "it stays below the level at once");
        assert!((600..1500).all(|i| used(i) < 400.0), "it goes on above the level");
        assert!(seen.iter().all(|s| s.0 > 400.0), "it slows down too much on the way back");
        let strange = run_with(10.0, 600.0, 1500, |_| 500.0);
        assert_eq!(strange.last(), run(600.0, 1500, |_| 500.0).last(), "the system begins with nearly nothing");
        // After a rest the next burst has it again.
        let mut pace = Pace::default();
        let mut most = |time, used| {
            let time = Duration::from_secs(time);
            pace.after(Look { time, landed: 0, done: 0, busy: Duration::ZERO, used, begin: 400, stop: 600 }).0
        };
        assert_eq!([most(0, 0), most(5, 390), most(6, 0), most(9, 0)], [600, 400, 466, 600]);
    }

    #[test]
    fn it_goes_on_while_there_is_room() {
        // The disk stands still for a fifth of every second.
        let seen = run(6000.0, 3000, |i| if i % 100 < 20 { 0.0 } else { 625.0 });
        let end = &seen[2000..];
        assert!(end.iter().all(|s| s.1 > 0.0), "all room was used up");
        assert!(end.iter().all(|s| s.0 > 200.0), "it stopped, or nearly");
        // A slow disk and a small room. What stays free is what the disk writes in a second, or less.
        for (all, disk) in [(6000.0, 20.0), (40.0, 100.0), (40.0, 5.0)] {
            let (speed, left) = *run(all, 3000, |_| disk).last().unwrap();
            assert!((speed / disk - 1.0).abs() < 0.05 && left > all.min(disk) / 5.0, "{speed} MB/s, {left} MB left");
        }
    }
}
