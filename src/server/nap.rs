//! How a thread waits for its next work.
//!
//! The longer a processor expects to have nothing to do, the deeper it sleeps. From the deepest sleep it needs up to 0.2 ms to wake up, and it runs
//! slowly for a while after that. That is more than all the work for a batch. So a thread that has work again and again naps: it looks up so
//! often that its processor sleeps lightly. That takes less of the processor's time than the slow start, and a thread that has little to do
//! does not nap at all.
use std::{os::fd::AsRawFd, time::Duration};

/// How long it sleeps at once.
const NAP: Duration = Duration::from_micros(250);
/// The next work is expected soon if there is this much time from one to the next on average.
const SOON: Duration = Duration::from_millis(4);
/// It does not nap for longer than this.
const LONG: Duration = Duration::from_millis(8);
/// A thread that always has something to do lets others have its processor this often.
const TURN: Duration = Duration::from_micros(100);

#[derive(Default)]
pub struct Naps {
    /// When it had work for the last time, and how much time there is from one to the next.
    last: Duration,
    distance: Duration,
    /// When it let others have its processor for the last time.
    shared: Duration,
}

impl Naps {
    pub fn work(&mut self, now: Duration) {
        let time = now.saturating_sub(std::mem::replace(&mut self.last, now)).min(2 * LONG);
        self.distance = (self.distance * 7 + time) / 8;
    }

    /// It has more to do and does not wait. The system ends a write to the disk on the processor where it began, with a thread of its own. That one
    /// would have to wait for up to 3 ms until this one has had its turn, and everybody who waits for the write with it.
    pub fn go_on(&mut self, now: Duration) {
        if now.saturating_sub(self.shared) >= TURN {
            self.shared = now;
            std::thread::yield_now();
        }
    }

    /// Until when it naps.
    fn end(&self) -> Duration {
        if self.distance < SOON { self.last + LONG } else { Duration::ZERO }
    }

    /// Naps as long as `waits` says that nothing has come in this time, but only until no work is expected any more. `now` tells the time since the
    /// same moment as for `work`.
    pub fn nap(
        &self,
        now: impl Fn() -> Duration,
        most: Option<Duration>,
        mut waits: impl FnMut(&libc::timespec) -> bool,
    ) {
        let end = self.end().min(most.map_or(Duration::MAX, |m| now() + m));
        let nap = libc::timespec { tv_sec: 0, tv_nsec: NAP.subsec_nanos().into() };
        while now() < end && waits(&nap) {}
    }
}

/// Waits until there is something to read, for so long at most. Returns whether the time is over.
pub fn is_quiet(from: &impl AsRawFd, most: &libc::timespec) -> bool {
    let mut one = libc::pollfd { fd: from.as_raw_fd(), events: libc::POLLIN, revents: 0 };
    // SAFETY: both live as long as the call.
    unsafe { libc::ppoll(&mut one, 1, most, std::ptr::null()) == 0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, io::Write, os::unix::net::UnixStream};

    #[test]
    fn whoever_never_waits_gives_way_now_and_then() {
        let (mut naps, us) = (Naps::default(), Duration::from_micros);
        let times = [100, 150, 199, 200, 450].map(|time| {
            naps.go_on(us(time));
            naps.shared
        });
        assert_eq!(times, [100, 100, 100, 200, 450].map(us));
    }

    #[test]
    fn it_naps_while_work_is_expected_soon() {
        let ms = Duration::from_millis;
        let mut naps = Naps::default();
        naps.work(ms(60_000));
        assert_eq!(naps.end(), ms(60_008), "nobody knows yet that there is little to do");
        for n in 1..100 {
            naps.work(ms(60_000 + 1000 * n));
        }
        assert_eq!(naps.end(), Duration::ZERO, "work comes once a second");
        let begins = (1..100).position(|n| {
            naps.work(ms(160_000 + n));
            naps.end() > Duration::ZERO
        });
        assert!((5..25).contains(&begins.unwrap()), "{begins:?}");
        assert_eq!(naps.end(), naps.last + LONG);
    }

    #[test]
    fn it_ends_when_there_is_something_or_when_the_time_is_over() {
        let (mut here, there) = UnixStream::pair().unwrap();
        let (naps, looks) = (Naps::default(), Cell::new(0));
        // Each look at the clock is a millisecond later than the one before.
        let now = || Duration::from_millis(looks.replace(looks.get() + 1));
        naps.nap(now, None, |time| is_quiet(&there, time));
        assert_eq!(looks.take(), 9, "until no work is expected any more");
        naps.nap(now, Some(Duration::from_millis(3)), |time| is_quiet(&there, time));
        assert_eq!(looks.take(), 4, "until there is something else to do");
        here.write_all(b"x").unwrap();
        naps.nap(now, None, |time| is_quiet(&there, time));
        assert_eq!(looks.take(), 1, "there is something");
    }
}
