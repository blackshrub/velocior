//! What readers of committed records may see of a partition. A batch of a transaction counts once somebody has committed it. So they read up to the
//! first offset that is still undecided, and what was aborted before that is left out.
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
};

/// The offsets of one transaction in one partition. Others write between its batches, so these can be very many short runs. Each takes only as
/// many bytes as its two numbers need.
#[derive(Debug, Clone, PartialEq)]
pub struct Runs {
    pub first: i64,
    /// For each run but the last one: how long it is, and how far it is from its end to the next one.
    before: Vec<u8>,
    last: Range<i64>,
}

impl Runs {
    pub fn new(offsets: Range<i64>) -> Runs {
        Runs { first: offsets.start, before: Vec::new(), last: offsets }
    }

    /// What a snapshot holds of it, and the way back.
    pub fn parts(&self) -> (i64, &[u8], (i64, i64)) {
        (self.first, &self.before, (self.last.start, self.last.end))
    }

    pub fn read((first, before, last): (i64, &[u8], (i64, i64))) -> Runs {
        Runs { first, before: before.into(), last: last.0..last.1 }
    }

    /// The next batch. It comes after all others.
    pub fn add(&mut self, offsets: Range<i64>) {
        debug_assert!(offsets.start >= self.last.end, "a batch at {offsets:?} after {:?}", self.last);
        if offsets.start > self.last.end {
            put(&mut self.before, (self.last.end - self.last.start) as u64);
            put(&mut self.before, (offsets.start - self.last.end) as u64);
            self.last.start = offsets.start;
        }
        self.last.end = offsets.end;
    }

    pub fn all(&self) -> impl Iterator<Item = Range<i64>> {
        let (mut at, mut left) = (self.first, &self.before[..]);
        let before = std::iter::from_fn(move || {
            let (len, gap) = (get(&mut left)?, get(&mut left)?);
            let run = at..at + len as i64;
            at = run.end + gap as i64;
            Some(run)
        });
        before.chain([self.last.clone()])
    }
}

fn put(o: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        o.push(n as u8 | 0x80);
        n >>= 7;
    }
    o.push(n as u8);
}

fn get(b: &mut &[u8]) -> Option<u64> {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let (one, rest) = b.split_first()?;
        *b = rest;
        n |= ((one & 0x7f) as u64) << shift;
        if one & 0x80 == 0 {
            return Some(n);
        }
    }
    None
}

/// What transactions have open in a partition, and what they left behind there. Most partitions have nothing of it, and pay only for a pointer.
pub struct Marks(Option<Box<Inner>>);

#[derive(Default)]
struct Inner {
    /// The first offset of each transaction that is open.
    open: BTreeSet<i64>,
    /// From where to where nothing counts. Between two of these there is always something that does, or is undecided.
    aborted: BTreeMap<i64, i64>,
}

impl Marks {
    pub const NONE: Marks = Marks(None);

    /// A transaction has its first batch here.
    pub fn begin(&mut self, first: i64) {
        self.0.get_or_insert_default().open.insert(first);
    }

    /// A transaction is decided, and everybody may know it.
    pub fn end(&mut self, runs: &Runs, commit: bool) {
        let Some(m) = &mut self.0 else { return };
        m.open.remove(&runs.first);
        if !commit {
            runs.all().for_each(|run| m.abort(run));
        }
        self.tidy();
    }

    /// The same for something that was aborted before the server started.
    pub fn abort(&mut self, run: Range<i64>) {
        self.0.get_or_insert_default().abort(run);
    }

    /// Nobody can read anything before this offset any more.
    pub fn cut(&mut self, start: i64) {
        let Some(m) = &mut self.0 else { return };
        while m.aborted.first_entry().is_some_and(|e| *e.get() <= start) {
            m.aborted.pop_first();
        }
        self.tidy();
    }

    fn tidy(&mut self) {
        self.0.take_if(|m| m.open.is_empty() && m.aborted.is_empty());
    }

    /// The first offset that is undecided, `i64::MAX` if there is none.
    pub fn undecided(&self) -> i64 {
        self.0.as_ref().and_then(|m| m.open.first().copied()).unwrap_or(i64::MAX)
    }

    /// The first offset from this one on that was not aborted.
    pub fn after(&self, offset: i64) -> i64 {
        let before = self.0.as_ref().and_then(|m| m.aborted.range(..=offset).next_back());
        before.map_or(offset, |(_, end)| offset.max(*end))
    }

    /// What was aborted from an offset on, which is not in such a part itself, up to another one.
    pub fn aborted(&self, from: i64, to: i64) -> impl Iterator<Item = Range<i64>> {
        let all = self.0.iter().flat_map(move |m| m.aborted.range(from..to.max(from)));
        all.map(|(start, end)| *start..*end)
    }
}

impl Inner {
    /// What lies side by side becomes one.
    fn abort(&mut self, run: Range<i64>) {
        let end = self.aborted.remove(&run.end).unwrap_or(run.end);
        match self.aborted.range_mut(..run.start).next_back() {
            Some((_, before)) if *before == run.start => *before = end,
            _ => drop(self.aborted.insert(run.start, end)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::Random;

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum State {
        Counts,
        Open(usize),
        Aborted,
    }

    /// Some writers with transactions and one without. The truth is a list with the state of every offset.
    #[test]
    fn readers_see_what_was_decided() {
        let (mut most, mut longest) = (0, 0);
        for seed in 0..200 {
            let mut random = Random(seed);
            let (mut all, mut marks, mut open) = (Vec::new(), Marks::NONE, [const { None::<Runs> }; 4]);
            let (mut start, many) = (0, random.below(3) == 0);
            for _ in 0..300 {
                let who = random.below(5) as usize;
                let (end, len) = (all.len() as i64, 1 + random.below(if many { 60 } else { 4 }) as i64);
                match random.below(10) {
                    0..8 if who == 4 => all.extend((0..len).map(|_| State::Counts)),
                    0..8 => {
                        all.extend((0..len).map(|_| State::Open(who)));
                        match &mut open[who] {
                            Some(runs) => runs.add(end..end + len),
                            none => {
                                *none = Some(Runs::new(end..end + len));
                                marks.begin(end);
                            }
                        }
                    }
                    8 if who < 4
                        && let Some(runs) = open[who].take() =>
                    {
                        let offsets: Vec<_> = runs.all().flatten().collect();
                        let truth = (0..end).filter(|i| all[*i as usize] == State::Open(who));
                        assert_eq!(offsets, truth.collect::<Vec<_>>());
                        longest = longest.max(runs.before.len());
                        let commit = random.below(2) == 0;
                        let state = if commit { State::Counts } else { State::Aborted };
                        offsets.iter().for_each(|i| all[*i as usize] = state);
                        marks.end(&runs, commit);
                    }
                    9 => {
                        start = start.max(random.below(end as u64 / 4 + 1) as i64);
                        marks.cut(start);
                    }
                    _ => {}
                }
                let end = all.len() as i64;
                let is = |i: i64, state: fn(&State) -> bool| state(&all[i as usize]);
                let stable = (0..end).find(|i| is(*i, |s| matches!(s, State::Open(_))));
                assert_eq!(marks.undecided(), stable.unwrap_or(i64::MAX));
                // From any offset on, a reader gets exactly what counts.
                let from = start + random.below((end - start) as u64 + 1) as i64;
                let to = stable.unwrap_or(end);
                if from < to {
                    let at = marks.after(from);
                    let gone: Vec<_> = marks.aborted(at, to).collect();
                    assert!(gone.windows(2).all(|w| w[0].end < w[1].start), "{gone:?} should be fewer");
                    let seen: Vec<_> = (at..to).filter(|i| !gone.iter().any(|g| g.contains(i))).collect();
                    let truth = (from..to).filter(|i| is(*i, |s| *s == State::Counts));
                    assert_eq!(seen, truth.collect::<Vec<_>>());
                    most = most.max(gone.len());
                }
            }
            for runs in open.iter().flatten() {
                marks.end(runs, true);
            }
            marks.cut(i64::MAX);
            assert!(marks.0.is_none(), "something stays for ever");
        }
        assert!(most > 20 && longest > 40, "too easy: {most} parts, {longest} bytes");
    }

    #[test]
    fn many_small_batches_take_little_memory() {
        let mut runs = Runs::new(0..1);
        (1..100_000).for_each(|i| runs.add(i * 10..i * 10 + 1));
        assert_eq!((runs.before.len(), runs.all().count()), (2 * 99_999, 100_000));
    }
}
