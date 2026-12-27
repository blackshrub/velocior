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

/// What somebody saw at one moment.
#[derive(Clone, Copy)]
pub struct Look {
    pub time: Duration,
    /// Bytes that went to the disk directly, and have reached it.
    pub landed: u64,
    /// Bytes that it has written from the memory of the system, and how long it worked on them.
    pub done: u64,
    pub busy: Duration,
    /// Bytes in that memory that it does not have yet, and how many there may be.
    pub used: u64,
    pub most: u64,
}

#[derive(Default)]
pub struct Pace {
    last: Option<Look>,
    /// Bytes a second that reach the disk, from the memory and directly.
    slow: Option<f64>,
    direct: f64,
}

impl Pace {
    /// How many bytes a second can go from now on.
    pub fn after(&mut self, look: Look) -> f64 {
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
        }
        let left = look.most.saturating_sub(look.used) as f64;
        let disk = self.slow.unwrap_or(0.0) + self.direct;
        left / TIME + (disk - CUSHION.min(look.most as f64 * PART) / TIME).max(0.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Clients send as much as they can, up to 2 GB/s. The disk writes as many MB/s as `disk` says for each hundredth of a second. Returns MB/s and
    /// the room that is left in MB, each time.
    fn run(all: f64, steps: usize, disk: impl Fn(usize) -> f64) -> Vec<(f64, f64)> {
        let (mut pace, mut used, mut written, mut seen) = (Pace::default(), 0.0, 0.0, Vec::new());
        let (mut done, mut busy) = (0, Duration::ZERO);
        for i in 0..steps {
            let time = Duration::from_millis(10 * i as u64);
            let bytes = |mb: f64| (mb * 1e6) as u64;
            if bytes(written) >= done + 32_000_000 {
                // One more segment is on the disk. Before that nobody knows how long it takes.
                (done, busy) = (bytes(written), time);
            }
            let look = Look { time, landed: 0, done, busy, used: bytes(used), most: bytes(all) };
            let speed = (pace.after(look) / 1e6).min(2000.0);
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
