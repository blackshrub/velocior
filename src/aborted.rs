//! Which batches belong to transactions that were aborted.
//!
//! The transactions of one producer follow each other. So a batch was aborted if it is one of a transaction and lies between the first and the last
//! batch of an aborted transaction of its producer. That takes a few bytes for each of them, however many batches of others lie in between.
use crate::protocol::batch::Batch;
use std::{
    collections::BTreeMap,
    ops::{
        Bound::{Excluded, Unbounded},
        Range,
    },
    sync::{Arc, RwLock, RwLockReadGuard},
};

/// The aborted transactions of one partition.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Aborted(
    /// Producer and end, and where it begins.
    BTreeMap<(i64, i64), i64>,
);

impl Aborted {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether nobody who reads only what is committed may get this batch.
    pub fn has(&self, b: &Batch) -> bool {
        b.in_transaction() && self.covers(b.producer, &(b.base..b.end()))
    }

    /// The same for a batch of a transaction of this producer with these offsets. One of them is enough: a partition and a read can begin inside of a
    /// batch, and then only its rest is known here. No batch belongs to two transactions.
    pub fn covers(&self, producer: i64, offsets: &Range<i64>) -> bool {
        let next = self.0.range((producer, offsets.start + 1)..).next();
        next.is_some_and(|((of, _), first)| *of == producer && *first < offsets.end)
    }

    /// All of them: the producer, and from where to where.
    pub fn all(&self) -> impl Iterator<Item = (i64, Range<i64>)> {
        self.0.iter().map(|(&(producer, end), &first)| (producer, first..end))
    }

    pub fn add(&mut self, producer: i64, offsets: Range<i64>) {
        if !offsets.is_empty() {
            self.0.insert((producer, offsets.end), offsets.start);
        }
    }

    /// Forgets what a producer has between these offsets, and nothing else.
    pub fn remove(&mut self, producer: i64, offsets: Range<i64>) {
        let mut from = offsets.start.saturating_add(1);
        while let Some((&(_, end), &first)) = self.0.range((producer, from)..=(producer, i64::MAX)).next() {
            if first >= offsets.end || offsets.is_empty() {
                break;
            }
            self.0.remove(&(producer, end));
            self.add(producer, first..offsets.start.min(end));
            self.add(producer, offsets.end.max(first)..end);
            from = end.saturating_add(1);
        }
    }

    /// Forgets everything before this offset.
    pub fn cut(&mut self, start: i64) {
        self.0.retain(|(_, end), first| {
            *first = start.max(*first);
            *first < *end
        });
    }

    /// What it has between these offsets.
    pub fn within(&self, offsets: &Range<i64>) -> Aborted {
        let mut found = Aborted::default();
        self.all().for_each(|(p, o)| found.add(p, o.start.max(offsets.start)..o.end.min(offsets.end)));
        found
    }
}

/// The ones whose batches are in files. Whoever reads from there looks after the read. More can come in the meantime, but what is forgotten is
/// forgotten in a copy, so somebody who still reads the old files goes on seeing it.
#[derive(Debug, Clone, Default)]
pub struct Shared(Arc<RwLock<Aborted>>);

impl Shared {
    pub fn look(&self) -> RwLockReadGuard<'_, Aborted> {
        self.0.read().unwrap()
    }

    pub fn add(&self, producer: i64, offsets: Range<i64>) {
        self.0.write().unwrap().add(producer, offsets);
    }

    pub fn forget(&mut self, change: impl FnOnce(&mut Aborted)) {
        let mut all = self.look().clone();
        change(&mut all);
        self.0 = Arc::new(RwLock::new(all));
    }

    pub fn remove(&mut self, gone: &Aborted) {
        self.forget(|all| gone.all().for_each(|(producer, offsets)| all.remove(producer, offsets)));
    }

    /// Goes through all that there were when it began, until `see` has seen enough. There can be many, and nobody who adds one waits for that.
    fn each(&self, mut see: impl FnMut(i64, Range<i64>) -> bool) {
        let mut from = Unbounded;
        loop {
            let all = self.look();
            let mut last = None;
            for (&(producer, end), &first) in all.0.range((from, Unbounded)).take(1000) {
                if !see(producer, first..end) {
                    return;
                }
                last = Some((producer, end));
            }
            let Some(last) = last else { return };
            from = Excluded(last);
        }
    }

    /// Whether there is something between these offsets.
    pub fn overlaps(&self, offsets: &Range<i64>) -> bool {
        let mut found = false;
        self.each(|_, o| {
            found = o.start < offsets.end && offsets.start < o.end;
            !found
        });
        found
    }

    /// What there is between these offsets.
    pub fn within(&self, offsets: &Range<i64>) -> Aborted {
        let mut found = Aborted::default();
        self.each(|producer, o| {
            found.add(producer, o.start.max(offsets.start)..o.end.min(offsets.end));
            true
        });
        found
    }

    /// Where each of them begins, in order.
    pub fn firsts(&self) -> Vec<i64> {
        let mut all = Vec::new();
        self.each(|_, o| {
            all.push(o.start);
            true
        });
        all.sort_unstable();
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::Random;

    fn batch(producer: i64, base: i64) -> Batch {
        let mut b = Batch::head(&crate::protocol::batch::past(base)).unwrap();
        (b.producer, b.attributes) = (producer, 0x10);
        b
    }

    /// The truth is a list of offsets for each producer.
    #[test]
    fn exactly_what_was_aborted_is_found_and_forgotten() {
        let mut splits = 0;
        for seed in 0..300 {
            let (mut random, mut truth, mut all) = (Random(seed), [[false; 200]; 3], Aborted::default());
            for producer in 0..3 {
                let mut at = 0;
                loop {
                    let first = at + random.below(20) as i64;
                    at = first + 1 + random.below(40) as i64;
                    if at > 200 {
                        break;
                    }
                    all.add(producer, first..at);
                    truth[producer as usize][first as usize..at as usize].fill(true);
                }
            }
            for _ in 0..6 {
                let (a, b) = (random.below(200) as i64, random.below(201) as i64);
                let (producer, offsets, before) = (random.below(3) as i64, a.min(b)..a.max(b), all.len());
                match random.below(4) {
                    0 => {
                        all.cut(a / 4);
                        truth.iter_mut().for_each(|t| t[..a as usize / 4].fill(false));
                    }
                    1 => {
                        let part = all.within(&offsets);
                        let here = |p: i64, i: i64| truth[p as usize][i as usize] && offsets.contains(&i);
                        (0..3).for_each(|p| (0..200).for_each(|i| assert_eq!(part.has(&batch(p, i)), here(p, i))));
                    }
                    _ => {
                        truth[producer as usize][offsets.start as usize..offsets.end as usize].fill(false);
                        all.remove(producer, offsets.clone());
                        splits += (all.len() > before) as u32;
                    }
                }
                for p in 0..3 {
                    (0..200).for_each(|i| assert_eq!(all.has(&batch(p, i)), truth[p as usize][i as usize], "{seed}"));
                    let any = truth[p as usize][offsets.start as usize..offsets.end as usize].contains(&true);
                    assert!(offsets.is_empty() || all.covers(p, &offsets) == any, "{seed}: {p} at {offsets:?}");
                }
            }
            assert!(!all.has(&Batch { attributes: 0, ..batch(0, 100) }), "it is not part of a transaction");
        }
        assert!(splits > 20, "too easy: {splits}");
    }

    /// It takes many turns to go through them, and none may be missing after that.
    #[test]
    fn a_long_list_is_complete() {
        let mut all = Shared::default();
        (0..2500).for_each(|n| all.add(n % 7, 10 * n..10 * n + 5));
        assert_eq!((all.firsts().len(), all.within(&(0..i64::MAX)).len()), (2500, 2500));
        assert!(
            (0..2500).all(|n| all.overlaps(&(10 * n + 4..10 * n + 6)) && !all.overlaps(&(10 * n + 5..10 * n + 10)))
        );
        let some = all.within(&(5000..15_000));
        all.remove(&some);
        assert_eq!((some.len(), all.firsts().len(), all.overlaps(&(5000..15_000))), (1000, 1500, false));
    }

    /// Whoever began to read before something was forgotten still knows it, and hears what is new until then.
    #[test]
    fn a_reader_keeps_what_the_others_forget() {
        let mut now = Shared::default();
        now.add(1, 0..10);
        let reader = now.clone();
        now.forget(|a| a.remove(1, 0..10));
        assert_eq!((now.look().has(&batch(1, 5)), reader.look().has(&batch(1, 5))), (false, true));
    }
}
