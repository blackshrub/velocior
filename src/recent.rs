//! What the server wrote to the disk last, for consumers that are a little behind.
//!
//! Records go to the disk directly, so the system does not have them in its memory, and whoever asks for them a moment later would have to wait for
//! the disk. That is why they stay here for as long as possible: in a ring, where the newest ones take the place of the oldest.
//!
//! This memory is only borrowed. Whatever nobody uses for a moment is offered to the system, and it may take it page by page and without a word as
//! soon as anybody needs memory. A page that was taken is empty as a whole. So whoever comes back can see whether the records are still there.
use crate::buf::{BLOCK, Buf, Bytes, blocks};
use std::{
    collections::BTreeMap,
    ops::{Range, RangeInclusive},
    ptr::NonNull,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{
            AtomicU64,
            Ordering::{AcqRel, Acquire, Relaxed, Release},
        },
    },
    time::Duration,
};

/// The ring is used, offered and made ready in parts of this size, the one of a large page. A small ring has smaller ones.
const PART: usize = 2 << 20;
/// So many parts are ready for the next records. To get memory from the system takes longer than to fill it, so nobody who writes does that.
const AHEAD: u64 = 4;
/// So many parts in a row are offered in one go. Nobody gets at them meanwhile.
const ROW: usize = 32;
/// Records step over so many parts that somebody still uses. After that they do without the ring.
const STEPS: usize = 8;

/// The state of a part. The upper half is its turn: how often records had gone around the ring when they came to lie here. Then come these three,
/// and the rest is how many use it right now.
const TURN: u32 = 32;
/// It is on its way to the system.
const GOES: u64 = 1 << 31;
/// Somebody has used it since it was offered the last time.
const AWAKE: u64 = 1 << 30;
/// Somebody has read it since `tend` came by the last time.
const READ: u64 = 1 << 29;
const USERS: u64 = READ - 1;

pub struct Ring {
    /// What the system gave, and where the first part begins.
    all: (NonNull<u8>, usize),
    start: NonNull<u8>,
    part: u64,
    parts: Box<[AtomicU64]>,
    /// One bit for each page: the system has not taken it, and cannot take it before the part is offered again.
    whole: Box<[AtomicU64]>,
    /// Only one looks at a page at a time, and nobody reads it before that.
    looks: Mutex<()>,
    /// Where the next records go. That only ever grows, and what is left after division by the size of the ring is the place in memory.
    next: Mutex<u64>,
    /// All parts before this one can be filled.
    ready: AtomicU64,
    ahead: u64,
    /// There is work for `tend`.
    asked: Mutex<bool>,
    bell: Condvar,
}

// SAFETY: the state of a part says who may use it, and for what.
unsafe impl Send for Ring {}
unsafe impl Sync for Ring {}

/// Numbers that take no memory as long as they are zero.
fn zeros(count: usize) -> Box<[AtomicU64]> {
    // SAFETY: zero is a number.
    unsafe { Box::new_zeroed_slice(count).assume_init() }
}

impl Ring {
    /// None if it is too small to be of any use, or if the system cannot take back what is offered to it.
    #[cfg(target_os = "linux")]
    pub fn new(size: u64) -> Option<Arc<Ring>> {
        let part = blocks(size as usize / 16).clamp(BLOCK, PART);
        let count = size as usize / part;
        if count < 4 {
            return None;
        }
        let (size, null) = (count * part, std::ptr::null_mut());
        let (access, kind) =
            (libc::PROT_READ | libc::PROT_WRITE, libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE);
        // SAFETY: this makes new memory and touches no other.
        let first = unsafe { libc::mmap(null, size + PART, access, kind, -1, 0) };
        if first == libc::MAP_FAILED {
            return None;
        }
        let first = NonNull::new(first.cast::<u8>()).unwrap();
        // SAFETY: there is one part more than needed.
        let start = unsafe { first.add(first.addr().get().next_multiple_of(PART) - first.addr().get()) };
        let ring = Ring {
            all: (first, size + PART),
            start,
            part: part as u64,
            parts: zeros(count),
            whole: zeros((size / BLOCK).div_ceil(64)),
            looks: Mutex::default(),
            // The first turn is 1, so that nothing seems to be there before.
            next: Mutex::new(size as u64),
            // The first part gets its pages one by one, as records come. So a server without load takes no memory for them.
            ready: AtomicU64::new(count as u64 + 1),
            ahead: AHEAD.min(count as u64 / 4),
            asked: Mutex::default(),
            bell: Condvar::new(),
        };
        if part == PART {
            // It works without large pages, too.
            ring.advise(1..count, libc::MADV_HUGEPAGE);
        }
        ring.advise(0..1, libc::MADV_FREE).then(|| Arc::new(ring))
    }

    #[cfg(not(target_os = "linux"))]
    pub fn new(_: u64) -> Option<Arc<Ring>> {
        None
    }

    /// Tells the system something about these parts. False if it does not know what that means.
    fn advise(&self, parts: Range<usize>, advice: i32) -> bool {
        let part = self.part as usize;
        #[cfg(target_os = "linux")]
        // SAFETY: they lie in the ring, and nobody relies on their content who has not looked at it afterwards.
        return unsafe {
            libc::madvise(self.start.add(parts.start * part).as_ptr().cast(), parts.len() * part, advice)
        } == 0;
        #[cfg(not(target_os = "linux"))]
        return {
            _ = (part, advice);
            false
        };
    }

    fn size(&self) -> u64 {
        self.parts.len() as u64 * self.part
    }

    /// So many bytes were used at some time.
    pub fn used(&self) -> u64 {
        (*self.next.lock().unwrap() - self.size()).min(self.size())
    }

    /// The parts with these bytes. Their numbers grow like places do.
    fn parts(&self, place: u64, len: usize) -> RangeInclusive<u64> {
        place / self.part..=(place + len as u64 - 1) / self.part
    }

    /// Which part of the memory this one is, and its turn.
    fn at(&self, n: u64) -> (usize, u64) {
        let count = self.parts.len() as u64;
        ((n % count) as usize, n / count)
    }

    /// Memory for so many bytes, in place of the oldest records. None if that is not ready, or if somebody still uses it.
    pub fn take(self: &Arc<Ring>, len: usize) -> Option<Buf> {
        let whole = blocks(len);
        if len == 0 || whole as u64 > self.size() / 4 {
            return None;
        }
        let mut next = self.next.lock().unwrap();
        for _ in 0..STEPS {
            // Its end does not lie beside its beginning.
            if self.size() - *next % self.size() < whole as u64 {
                *next = next.next_multiple_of(self.size());
            }
            let parts = self.parts(*next, whole);
            let (ready, is_quiet) = (self.ready.load(Acquire), *next < self.size() + self.part / 8);
            if *parts.end() + if is_quiet { 0 } else { self.ahead / 2 } >= ready {
                *self.asked.lock().unwrap() = true;
                self.bell.notify_one();
            }
            if *parts.end() >= ready {
                return None;
            }
            match parts.clone().find(|n| !self.open(*n)) {
                None => {
                    let place = *next;
                    *next += whole as u64;
                    return Some(self.buf(place, len));
                }
                Some(n) => {
                    (*parts.start()..n).for_each(|n| self.leave(n));
                    *next = (n + 1) * self.part;
                }
            }
        }
        None
    }

    /// Records come into this part, in place of others or beside the last ones. False if somebody else still uses it.
    fn open(&self, n: u64) -> bool {
        let (i, turn) = self.at(n);
        let old = self.parts[i].fetch_update(AcqRel, Acquire, |s| match s {
            s if s & GOES > 0 => None,
            s if s >> TURN == turn => Some((s | AWAKE) + 1),
            s if s & USERS == 0 => Some(turn << TURN | AWAKE | 1),
            _ => None,
        });
        if old.is_ok_and(|s| s >> TURN != turn) {
            self.mark(i, true);
        }
        old.is_ok()
    }

    /// What lies at this place, if it is still there.
    pub fn get(self: &Arc<Ring>, place: u64, len: usize) -> Option<Bytes> {
        let parts = self.parts(place, len);
        if let Some(n) = parts.clone().find(|n| !self.join(*n)) {
            (*parts.start()..n).for_each(|n| self.leave(n));
            return None;
        }
        // From here on nobody changes them, and they are given back whatever comes.
        let buf = Arc::new(self.buf(place, len));
        self.is_whole(place, len).then(|| Bytes::new(&buf, 0, len))
    }

    /// Somebody reads in this part. False if other records lie there by now.
    fn join(&self, n: u64) -> bool {
        let (i, turn) = self.at(n);
        let is_there = |s: u64| s >> TURN == turn && s & GOES == 0;
        self.parts[i].fetch_update(AcqRel, Acquire, |s| is_there(s).then_some((s | AWAKE | READ) + 1)).is_ok()
    }

    /// Somebody has done with this part.
    fn leave(&self, n: u64) {
        self.parts[self.at(n).0].fetch_sub(1, Release);
    }

    /// Bytes in parts that somebody has opened or joined for this.
    fn buf(self: &Arc<Ring>, place: u64, len: usize) -> Buf {
        // SAFETY: the place lies in the ring, and so do all of its bytes: `take` begins again rather than go over the end.
        let start = unsafe { self.start.add((place % self.size()) as usize) };
        // SAFETY: nobody else changes them, and nobody takes them away as long as there are users.
        unsafe { Buf::of_ring(start, len, self.clone(), place) }
    }

    /// The end of a buffer that lay here.
    pub fn give_back(&self, place: u64, len: usize) {
        self.parts(place, len).for_each(|n| self.leave(n));
    }

    /// Whether the system still had all of these bytes. From now on it leaves them alone, because they are in use.
    fn is_whole(&self, place: u64, len: usize) -> bool {
        let (block, pages) = (BLOCK as u64, self.size() / BLOCK as u64);
        let is_known = |p: &usize| self.whole[p / 64].load(Acquire) >> (p % 64) & 1 == 1;
        let all = place / block..=(place + len as u64 - 1) / block;
        let mut others = all.map(|p| (p % pages) as usize).filter(|p| !is_known(p)).peekable();
        if others.peek().is_none() {
            return true;
        }
        let _alone = self.looks.lock().unwrap();
        others.all(|p| {
            // SAFETY: the page lies in the ring, its part is in use, and whoever wants to read it waits or has seen the bit.
            is_known(&p)
                || unsafe { is_left(self.start.add(p * BLOCK)) } && {
                    self.whole[p / 64].fetch_or(1 << (p % 64), Release);
                    true
                }
        })
    }

    /// Notes for a whole part whether the system may have taken pages of it.
    fn mark(&self, part: usize, whole: bool) {
        let pages = self.part as usize / BLOCK;
        let (mut p, end) = (part * pages, (part + 1) * pages);
        while p < end {
            let count = (64 - p % 64).min(end - p);
            let (word, bits) = (&self.whole[p / 64], u64::MAX >> (64 - count) << (p % 64));
            if whole {
                word.fetch_or(bits, Release)
            } else {
                word.fetch_and(!bits, Release)
            };
            p += count;
        }
    }

    /// Offers the system what nobody has used since the last time, and makes the next parts ready. Returns whether there is more to do soon.
    pub fn tend(&self) -> bool {
        let next = *self.next.lock().unwrap() / self.part;
        let (count, last) = (self.parts.len() as u64, next + self.ahead);
        let asked = std::mem::take(&mut *self.asked.lock().unwrap());
        // As long as nobody has asked for memory, there is none to look after.
        if !asked && self.ready.load(Relaxed) == count + 1 {
            return false;
        }
        for n in self.ready.load(Relaxed).max(next)..=last {
            // The old records stay, if they are still there.
            // MADV_POPULATE_WRITE. If the system does not know it, whoever fills the part has to wait for its pages.
            self.advise((n % count) as usize..(n % count) as usize + 1, 23);
            self.ready.store(n + 1, Release);
        }
        let (mut more, mut row) = (asked, 0..0);
        for i in 0..=self.parts.len() {
            // Those that come next are not offered: they are about to be filled.
            let is_next = |i: usize| (i as u64 + count - next % count) % count <= self.ahead;
            let state = (i < self.parts.len() && !is_next(i)).then(|| {
                self.parts[i].fetch_update(AcqRel, Acquire, |s| match s {
                    s if s & AWAKE == 0 || s & USERS > 0 => None,
                    s if s & READ > 0 => Some(s & !READ),
                    s => Some(s | GOES),
                })
            });
            let goes = matches!(state, Some(Ok(s)) if s & READ == 0);
            more |= matches!(state, Some(Ok(_)));
            if goes && row.is_empty() {
                row = i..i;
            }
            row.end += goes as usize;
            if !row.is_empty() && (!goes || row.len() == ROW) {
                self.offer(row);
                row = 0..0;
            }
        }
        more
    }

    /// The system may take these parts. Until then everything stays there.
    fn offer(&self, row: Range<usize>) {
        #[cfg(target_os = "linux")]
        {
            row.clone().for_each(|i| self.mark(i, false));
            self.advise(row.clone(), libc::MADV_FREE);
        }
        row.for_each(|i| _ = self.parts[i].fetch_and(!(GOES | AWAKE), Release));
    }

    /// Waits until there is work for `tend`, or for so long.
    pub fn wait(&self, time: Duration) {
        let asked = self.asked.lock().unwrap();
        drop(self.bell.wait_timeout_while(asked, time, |asked| !*asked).unwrap());
    }

    /// Does what the system may do at any time: some of the pages that were offered are gone. For tests.
    #[doc(hidden)]
    pub fn lose(&self, mut is_lost: impl FnMut() -> bool) {
        for p in 0..self.size() as usize / BLOCK {
            if self.whole[p / 64].load(Relaxed) >> (p % 64) & 1 == 0 && is_lost() {
                #[cfg(target_os = "linux")]
                // SAFETY: the page lies in the ring, and nobody reads it before it was looked at.
                unsafe {
                    libc::madvise(self.start.add(p * BLOCK).as_ptr().cast(), BLOCK, libc::MADV_DONTNEED)
                };
            }
        }
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        // SAFETY: made in `new`, and every buffer in it holds this value, so nobody uses it any more.
        unsafe {
            libc::munmap(self.all.0.as_ptr().cast(), self.all.1)
        };
    }
}

/// Whether the system has left this page of the ring as it was. From now on it does.
///
/// The system may take a page until something is written to it, and one that it took is empty. So first a word is written, the same that was there, and
/// only then does it count what is on the page. This has to be an exchange: anything else that changes nothing is left out by the compiler.
///
/// # Safety
/// This is a page of the ring, and nobody reads or writes it meanwhile.
unsafe fn is_left(page: NonNull<u8>) -> bool {
    // SAFETY: a page begins at a multiple of 8, and its content is always some number.
    let (first, all) = unsafe { (AtomicU64::from_ptr(page.as_ptr().cast()), page.cast::<[u8; BLOCK]>()) };
    let mut word = first.load(Relaxed);
    while let Err(now) = first.compare_exchange_weak(word, word, AcqRel, Relaxed) {
        word = now;
    }
    // SAFETY: as above.
    word != 0 || unsafe { all.as_ref() }.iter().any(|b| *b != 0)
}

/// A file: the number of its segment or chunk, and whether it is a chunk.
pub type File = (u64, bool);

/// Bytes that follow each other in a file, and in the ring too.
struct Extent {
    at: u64,
    len: u64,
    place: u64,
}

/// Which records of which files lie in the ring.
pub struct Recent {
    pub ring: Arc<Ring>,
    /// In the order of their places in the file.
    files: Mutex<BTreeMap<File, Vec<Extent>>>,
}

impl Recent {
    pub fn new(size: u64) -> Option<Recent> {
        Some(Recent { ring: Ring::new(size)?, files: Mutex::default() })
    }

    /// These bytes of the ring are what the file has here, or will have in a moment.
    pub fn put(&self, file: File, at: u64, (place, len): (u64, usize)) {
        let mut files = self.files.lock().unwrap();
        let all = files.entry(file).or_default();
        let (i, len) = (all.partition_point(|e| e.at < at), len as u64);
        match all[..i].last_mut() {
            Some(e) if (e.at + e.len, e.place + e.len) == (at, place) => e.len += len,
            _ => all.insert(i, Extent { at, len, place }),
        }
    }

    fn find(&self, file: File, at: u64, len: u64) -> Option<u64> {
        let files = self.files.lock().unwrap();
        let all = files.get(&file)?;
        let e = all[..all.partition_point(|e| e.at <= at)].last()?;
        (len > 0 && at + len <= e.at + e.len).then(|| e.place + at - e.at)
    }

    /// These bytes of the file, if all of them are here and follow each other.
    pub fn get(&self, file: File, at: u64, len: u64) -> Option<Bytes> {
        self.ring.get(self.find(file, at, len)?, len as usize)
    }

    /// Whether it is likely that `get` has them.
    pub fn has(&self, file: File, at: u64, len: u64) -> bool {
        self.find(file, at, len).is_some()
    }

    /// The file begins anew. Those that are gone need no call: their numbers never come back, and `tend` clears up behind them.
    pub fn forget(&self, file: File) {
        self.files.lock().unwrap().remove(&file);
    }

    /// See `Ring::tend`. What others have taken the place of is forgotten.
    pub fn tend(&self) -> bool {
        let more = self.ring.tend();
        if more {
            let oldest = self.ring.next.lock().unwrap().saturating_sub(self.ring.size());
            self.files.lock().unwrap().retain(|_, all| {
                all.retain(|e| e.place + e.len > oldest);
                !all.is_empty()
            });
        }
        more
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::hash::Random;
    use std::{
        sync::atomic::{AtomicBool, AtomicUsize},
        time::Instant,
    };

    /// Different ones for each place, and none of them zero.
    fn fill(buf: &mut [u8], place: u64) {
        buf.chunks_mut(8).zip(place / 8 + 1..).for_each(|(b, n)| b.copy_from_slice(&n.to_le_bytes()[..b.len()]));
    }

    fn is_right(bytes: &[u8], place: u64) -> bool {
        bytes.chunks(8).zip(place / 8 + 1..).all(|(b, n)| *b == n.to_le_bytes()[..b.len()])
    }

    /// Writes something, and says where it lies.
    fn write(ring: &Arc<Ring>, len: usize) -> Option<u64> {
        let mut buf = ring.take(len)?;
        let place = buf.place().unwrap();
        fill(&mut buf, place);
        Some(place)
    }

    /// 16 parts of 16 blocks each.
    fn small() -> Arc<Ring> {
        let ring = Ring::new(256 * BLOCK as u64).unwrap();
        assert_eq!((ring.parts.len(), ring.part), (16, 16 * BLOCK as u64));
        *ring.asked.lock().unwrap() = true;
        assert!(ring.tend());
        ring
    }

    #[test]
    fn a_server_without_load_makes_nothing_ready() {
        let ring = Ring::new(256 * BLOCK as u64).unwrap();
        assert!(!ring.tend());
        let places: Vec<u64> = (0..3).map(|_| (assert!(!ring.tend()), write(&ring, BLOCK).unwrap()).1).collect();
        assert!(ring.tend(), "the next parts are not ready in time");
        assert!(ring.ready.load(Relaxed) > ring.parts.len() as u64 + ring.ahead);
        assert!(places.iter().all(|p| is_right(&ring.get(*p, BLOCK).unwrap(), *p)));
        // More than the first part holds.
        let ring = Ring::new(256 * BLOCK as u64).unwrap();
        assert!(ring.take(17 * BLOCK).is_none() && ring.tend() && ring.take(17 * BLOCK).is_some());
    }

    #[test]
    fn the_newest_records_take_the_place_of_the_oldest() {
        let ring = small();
        let mut all: Vec<u64> = Vec::new();
        for i in 1..200 {
            let place = write(&ring, 5 * BLOCK - 7).expect("nobody uses anything");
            assert!(place.is_multiple_of(BLOCK as u64) && all.last().is_none_or(|p| *p < place));
            all.push(place);
            ring.tend();
            let there: Vec<bool> =
                all.iter().map(|p| ring.get(*p, 5 * BLOCK - 7).is_some_and(|b| is_right(&b, *p))).collect();
            // One part of 16 blocks gets new ones, and the last one before the end can have too little space.
            let old = there.iter().take_while(|t| !**t).count();
            assert!(there[old..].iter().all(|t| *t), "{there:?}");
            assert!(there.len() - old >= i.min((256 - 2 * 16) / 5), "{} of {i} are left", there.len() - old);
        }
    }

    #[test]
    fn what_somebody_uses_stays_and_the_others_step_over_it() {
        let ring = small();
        let len = 16 * BLOCK;
        let first = write(&ring, len).unwrap();
        let held = ring.get(first, len).unwrap();
        let part = held.part(BLOCK, 10);
        drop(held);
        let places: Vec<u64> = (0..40).map(|_| (ring.tend(), write(&ring, len).unwrap()).1).collect();
        assert!(places.iter().all(|p| !(p - first).is_multiple_of(ring.size())), "somebody else got this memory");
        ring.lose(|| true);
        assert!(is_right(&part, first + BLOCK as u64), "the system got it");
        drop(part);
        assert!((0..16).any(|_| (ring.tend(), write(&ring, len).unwrap()).1 % ring.size() == first % ring.size()));
        assert!(ring.get(first, len).is_none());
        // If somebody uses all of it, nobody waits.
        let all: Vec<_> = (0..20).map(|_| (ring.tend(), ring.take(len)).1).collect();
        assert_eq!(all.iter().flatten().count(), 16);
        assert!(all[16..].iter().all(|b| b.is_none()));
    }

    #[test]
    fn a_page_that_the_system_took_is_noticed() {
        let ring = small();
        // Two parts and a half.
        let (len, count) = (4 * BLOCK, 10);
        let all: Vec<u64> = (0..count).map(|_| write(&ring, len).unwrap()).collect();
        let there = |from: usize, len: usize| {
            let right = |p: u64| ring.get(p, len).is_some_and(|b| is_right(&b, p));
            all.iter().filter(|p| right(**p + from as u64)).count()
        };
        let offer = || (0..3).for_each(|_| _ = ring.tend());
        ring.lose(|| true);
        assert_eq!(there(0, len), count, "nothing was offered yet");
        offer();
        assert_eq!(there(0, len), count, "the system did not take it");
        ring.lose(|| true);
        assert_eq!(there(0, len), count, "somebody uses it again");
        offer();
        let mut n = 0;
        ring.lose(|| (n += 1, n % 4 == 2).1);
        // The second page of each piece in the first two parts. The last one is still being filled.
        assert_eq!(
            [(0, len), (BLOCK, 8), (0, BLOCK), (2 * BLOCK, len / 2)].map(|(at, len)| there(at, len)),
            [2, 2, 10, 10]
        );
        // A page full of zeros could have been taken, so nobody relies on it.
        let mut buf = ring.take(2 * BLOCK).unwrap();
        buf.fill(0);
        buf[BLOCK - 1] = 1;
        let place = buf.place().unwrap();
        drop(buf);
        assert!(ring.get(place, 2 * BLOCK).is_some());
        let part = place / ring.part;
        while ring.next.lock().unwrap().div_euclid(ring.part) <= part {
            write(&ring, len).unwrap();
        }
        (0..3).for_each(|_| _ = ring.tend());
        assert_eq!([ring.get(place, BLOCK), ring.get(place, 2 * BLOCK)].map(|b| b.is_some()), [true, false]);
    }

    /// With the real system, which takes pages at any moment, and all threads at once.
    #[test]
    fn nobody_uses_what_is_on_its_way_to_the_system() {
        let ring = small();
        let first = write(&ring, BLOCK).unwrap();
        ring.tend();
        // As if the thread that offers memory had stopped in the middle of that, for the part with this place and for the next one.
        let here = first / ring.part;
        let goes = |n: u64| &ring.parts[ring.at(n).0];
        [here, here + 1].iter().for_each(|n| _ = goes(*n).fetch_or(GOES, Relaxed));
        assert!(ring.get(first, BLOCK).is_none(), "this page can become empty while somebody reads it");
        let place = write(&ring, BLOCK).unwrap();
        assert_eq!(place / ring.part, here + 2, "what was written here can be gone before it is on the disk");
        goes(here).fetch_and(!GOES, Relaxed);
        assert!(is_right(&ring.get(first, BLOCK).unwrap(), first));
    }

    #[test]
    fn the_system_takes_no_page_that_counts_as_left() {
        let ring = small();
        let page = ring.start;
        let end = AtomicBool::new(false);
        let (mut left, mut gone, mut wrong) = (0, 0, 0);
        std::thread::scope(|s| {
            // MADV_PAGEOUT, as fast as it can
            s.spawn(|| {
                while !end.load(Relaxed) && ring.advise(0..1, 21) {
                    std::hint::spin_loop()
                }
            });
            for n in 1..=100_000 {
                // SAFETY: only this thread uses the page.
                unsafe { page.cast::<[u64; BLOCK / 8]>().write([n; BLOCK / 8]) };
                assert!(ring.advise(0..1, libc::MADV_FREE));
                // SAFETY: as above.
                match unsafe { (is_left(page), page.cast::<[u64; BLOCK / 8]>().read_volatile()) } {
                    (true, all) => (left, wrong) = (left + 1, wrong + (all != [n; BLOCK / 8]) as u32),
                    (false, _) => gone += 1,
                }
            }
            end.store(true, Relaxed);
        });
        assert!(left > 100 && gone > 100, "{left} pages were left, {gone} gone");
        assert_eq!(wrong, 0, "so many of {left} pages went although they counted as left");
    }

    #[test]
    fn nobody_ever_reads_what_the_system_or_somebody_else_has_changed() {
        let ring = Ring::new(64 << 20).unwrap();
        let (places, end) = (Mutex::new(Vec::<(u64, usize)>::new()), AtomicBool::new(false));
        let [right, gone, taken] = [const { AtomicUsize::new(0) }; 3];
        let since = Instant::now();
        // On a machine that has a lot else to do it takes longer until there is enough of everything.
        let enough = || [&right, &gone, &taken].iter().all(|n| n.load(Relaxed) > 100);
        let goes_on = || {
            let time = since.elapsed().as_secs();
            (time < 2 || time < 60 && !enough()) && !end.load(Relaxed)
        };
        std::thread::scope(|s| {
            for seed in 0..2 {
                let (ring, places, taken) = (&ring, &places, &taken);
                s.spawn(move || {
                    let mut random = Random(seed);
                    while goes_on() {
                        let len = 1 + random.below(64 << 10) as usize;
                        match write(ring, len) {
                            Some(place) => {
                                taken.fetch_add(1, Relaxed);
                                let mut all = places.lock().unwrap();
                                all.push((place, len));
                                if all.len() > 2000 {
                                    all.drain(..100);
                                }
                            }
                            None => std::thread::yield_now(),
                        }
                        std::thread::sleep(Duration::from_micros(random.below(100)));
                    }
                });
            }
            for seed in 10..14 {
                let (ring, places, right, gone, end) = (&ring, &places, &right, &gone, &end);
                s.spawn(move || {
                    let mut random = Random(seed);
                    while goes_on() {
                        let found = {
                            let all = places.lock().unwrap();
                            (!all.is_empty()).then(|| all[random.below(all.len() as u64) as usize])
                        };
                        let Some((place, len)) = found else { continue };
                        let from = random.below(len as u64 / 8 + 1) / 2 * 8;
                        let Some(bytes) = ring.get(place + from, len - from as usize) else {
                            gone.fetch_add(1, Relaxed);
                            continue;
                        };
                        std::thread::sleep(Duration::from_micros(random.below(3) * 100));
                        if !is_right(&bytes, place + from) {
                            end.store(true, Relaxed);
                            panic!("{place} {from} of {len} has other bytes");
                        }
                        right.fetch_add(1, Relaxed);
                    }
                });
            }
            s.spawn(|| {
                while goes_on() {
                    ring.tend();
                    std::thread::sleep(Duration::from_micros(300));
                }
            });
            // The system takes what it was offered, without a look at who comes back right now.
            s.spawn(|| {
                while goes_on() {
                    let is_offered = |i: &usize| ring.parts[*i].load(Relaxed) & AWAKE == 0;
                    // MADV_PAGEOUT
                    (0..ring.parts.len()).filter(is_offered).for_each(|i| _ = ring.advise(i..i + 1, 21));
                    std::thread::sleep(Duration::from_micros(200));
                }
            });
        });
        let [right, gone, taken] = [right, gone, taken].map(AtomicUsize::into_inner);
        eprintln!("{taken} written, {right} read again, {gone} gone");
        assert!(right > 100 && gone > 100 && taken > 100, "{right} {gone} {taken}");
    }

    #[test]
    fn a_file_is_found_as_long_as_its_bytes_lie_beside_each_other() {
        let recent = Recent::new(64 << 20).unwrap();
        *recent.ring.asked.lock().unwrap() = true;
        recent.tend();
        let put = |file, at, len| {
            let place = write(&recent.ring, len).unwrap();
            recent.put(file, at, (place, len));
            place
        };
        let block = BLOCK as u64;
        let first = put((7, true), 0, BLOCK);
        put((7, true), block, 2 * BLOCK);
        put((7, false), 0, BLOCK);
        // This one was written before the one in front of it.
        let last = put((7, true), 4 * block, BLOCK);
        put((7, true), 3 * block, BLOCK);
        let get = |at, len: usize| recent.get((7, true), at, len as u64).map(|b| (b.place().unwrap(), b.len()));
        assert_eq!(get(100, 3 * BLOCK - 100), Some((first + 100, 3 * BLOCK - 100)), "two groups, one after the other");
        assert_eq!(get(100, 3 * BLOCK - 99), None, "the next ones lie somewhere else");
        assert_eq!(get(4 * block + 1, 2), Some((last + 1, 2)));
        assert_eq!([get(5 * block, 1), get(0, 0)], [None; 2]);
        assert!(recent.get((7, false), 0, 1).is_some() && recent.get((8, false), 0, 1).is_none());
        recent.forget((7, true));
        assert!(get(0, 1).is_none() && recent.has((7, false), 0, 1));
        // What others have taken the place of goes by itself.
        for i in 0..70 {
            recent.tend();
            let place = write(&recent.ring, 1 << 20).unwrap();
            recent.put((9, true), i << 20, (place, 1 << 20));
        }
        recent.tend();
        assert!(!recent.has((7, false), 0, 1) && recent.has((9, true), 69 << 20, 1 << 20));
    }
}
