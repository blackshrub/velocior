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
/// The speed of the disk is an average over so many seconds.
const AVERAGE: f64 = 0.25;

/// What somebody saw at one moment.
#[derive(Clone, Copy)]
pub struct Look {
    pub time: Duration,
    /// Bytes that were put into the memory of the system so far, and those that reached the disk on another way.
    pub put: u64,
    pub landed: u64,
    /// See `Files::room`.
    pub room: (u64, u64),
}

#[derive(Default)]
pub struct Pace {
    last: Option<Look>,
    /// Bytes a second that reach the disk.
    disk: f64,
}

impl Pace {
    /// How many bytes a second can go from now on.
    pub fn after(&mut self, look: Look) -> f64 {
        let used = |l: &Look| (l.room.1 - l.room.0.min(l.room.1)) as f64;
        if let Some(last) = self.last.replace(look) {
            let time = (look.time - last.time).as_secs_f64();
            // What came into the memory and is not there any more has reached the disk.
            let done = (look.put - last.put) as f64 - (used(&look) - used(&last)) + (look.landed - last.landed) as f64;
            if time > 0.0 {
                self.disk += (time / AVERAGE).min(1.0) * (done / time - self.disk);
            }
        }
        let (left, all) = (look.room.0 as f64, look.room.1 as f64);
        left / TIME + (self.disk - CUSHION.min(all * PART) / TIME).max(0.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Clients send as much as they can, up to 2 GB/s. The disk writes as many MB/s as `disk` says for each hundredth of a second. Returns MB/s and
    /// the room that is left in MB, each time.
    fn run(all: f64, steps: usize, disk: impl Fn(usize) -> f64) -> Vec<(f64, f64)> {
        let (mut pace, mut used, mut put, mut seen) = (Pace::default(), 0.0, 0.0, Vec::new());
        for i in 0..steps {
            let time = Duration::from_millis(10 * i as u64);
            let room = (((all - used) * 1e6) as u64, (all * 1e6) as u64);
            let speed = (pace.after(Look { time, put: (put * 1e6) as u64, landed: 0, room }) / 1e6).min(2000.0);
            let bytes = speed / 100.0;
            (put, used) = (put + bytes, (used + bytes - disk(i) / 100.0).max(0.0));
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
