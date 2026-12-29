//! Positions of a group that belong to transactions which nobody has decided yet.
//!
//! For each partition, whoever stored a position last wins, with or without a transaction. A position in a transaction only takes part in this
//! once the transaction is committed. So when a later one counts already, an earlier one can never count again, however its transaction ends:
//! it goes at once, and nobody has to wait for it any more.
use super::groups::Offset;
use crate::protocol::wire::Uuid;
use std::collections::BTreeMap;

/// A topic and one of its partitions.
pub(super) type At = (Uuid, i32);

#[derive(Default)]
pub(super) struct Positions {
    /// By the producer of the transaction. None of these lists is empty.
    of: BTreeMap<i64, BTreeMap<At, Offset>>,
    /// The producers that have one for a partition, in the order in which they stored it.
    order: BTreeMap<At, Vec<i64>>,
}

impl Positions {
    pub fn is_empty(&self) -> bool {
        self.of.is_empty()
    }

    /// Whether the position for this partition can still change without anybody storing one.
    pub fn holds(&self, at: &At) -> bool {
        self.order.contains_key(at)
    }

    /// Whether there are any for this topic.
    pub fn about(&self, topic: Uuid) -> bool {
        self.order.range((topic, i32::MIN)..=(topic, i32::MAX)).next().is_some()
    }

    /// A producer stores a position in its transaction. It replaces the one that this transaction had.
    pub fn add(&mut self, producer: i64, at: At, o: Offset) {
        let order = self.order.entry(at).or_default();
        if self.of.entry(producer).or_default().insert(at, o).is_some() {
            order.retain(|p| *p != producer);
        }
        order.push(producer);
    }

    /// Somebody has stored or deleted the position for this partition, and that counts.
    pub fn overtake(&mut self, at: &At) {
        for producer in self.order.remove(at).into_iter().flatten() {
            self.drop_one(producer, at);
        }
    }

    /// The transaction of a producer has ended. Returns what counts from now on if it was committed.
    pub fn end(&mut self, producer: i64, commit: bool) -> BTreeMap<At, Offset> {
        let all = self.of.remove(&producer).unwrap_or_default();
        for at in all.keys() {
            let order = self.order.get_mut(at).unwrap();
            let i = order.iter().position(|p| *p == producer).unwrap();
            // Those before it are too late now.
            let older: Vec<i64> = order.drain(if commit { 0 } else { i }..=i).filter(|p| *p != producer).collect();
            if order.is_empty() {
                self.order.remove(at);
            }
            older.into_iter().for_each(|p| self.drop_one(p, at));
        }
        if commit { all } else { BTreeMap::new() }
    }

    /// The topic is gone.
    pub fn forget(&mut self, topic: Uuid) {
        while let Some(at) = self.order.range((topic, i32::MIN)..=(topic, i32::MAX)).next().map(|o| *o.0) {
            self.overtake(&at);
        }
    }

    /// Everything, so that each one comes after those that were stored before it for the same partition: first the oldest ones of all partitions
    /// by their producers, then the second ones, and so on.
    pub fn all(&self) -> impl Iterator<Item = (i64, Vec<(At, &Offset)>)> {
        let mut all: BTreeMap<(usize, i64), Vec<(At, &Offset)>> = BTreeMap::new();
        for (at, producers) in &self.order {
            for (i, p) in producers.iter().enumerate() {
                all.entry((i, *p)).or_default().push((*at, &self.of[p][at]));
            }
        }
        all.into_iter().map(|((_, producer), list)| (producer, list))
    }

    /// Those who have a transaction with positions here.
    pub fn producers(&self) -> impl Iterator<Item = i64> {
        self.of.keys().copied()
    }

    fn drop_one(&mut self, producer: i64, at: &At) {
        let Some(own) = self.of.get_mut(&producer) else { return };
        own.remove(at);
        if own.is_empty() {
            self.of.remove(&producer);
        }
    }

    /// Fails if the two lists do not fit together.
    pub fn audit(&self) {
        let count = |n: usize, m: usize| assert_eq!(n, m, "positions in transactions");
        count(self.of.values().map(BTreeMap::len).sum(), self.order.values().map(Vec::len).sum());
        assert!(self.order.iter().all(|(at, all)| !all.is_empty() && all.iter().all(|p| self.of[p].contains_key(at))));
        assert!(self.of.values().all(|own| !own.is_empty()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::Random;

    /// What the list has to do, said in the simplest way: every position that was ever stored with a number, and each question goes through all.
    #[derive(Default)]
    struct Plain {
        count: i64,
        open: Vec<(i64, At, i64)>,
        counts: BTreeMap<At, i64>,
    }

    impl Plain {
        fn settle(&mut self, at: At, number: i64) {
            if self.counts.get(&at).is_none_or(|n| *n < number) {
                self.counts.insert(at, number);
            }
        }

        /// Whether some transaction could still change what counts here.
        fn holds(&self, at: At) -> bool {
            let least = self.counts.get(&at).copied().unwrap_or(0);
            self.open.iter().any(|o| o.1 == at && o.2 > least)
        }
    }

    fn offset(offset: i64) -> Offset {
        Offset { offset, epoch: -1, note: "".into(), time: 0 }
    }

    #[test]
    fn the_last_position_that_counts_wins() {
        for seed in 0..500 {
            let (mut r, mut p) = (Random(seed), Plain::default());
            let (mut all, mut counts) = (Positions::default(), BTreeMap::new());
            let topics = [Uuid([1; 16]), Uuid([2; 16])];
            for _ in 0..200 {
                let at = (topics[r.below(2) as usize], r.below(3) as i32);
                let producer = r.below(4) as i64;
                match r.below(10) {
                    0..5 => {
                        p.count += 1;
                        p.open.retain(|o| (o.0, o.1) != (producer, at));
                        p.open.push((producer, at, p.count));
                        all.add(producer, at, offset(p.count));
                    }
                    5 => {
                        p.count += 1;
                        p.settle(at, p.count);
                        counts.insert(at, p.count);
                        all.overtake(&at);
                    }
                    6 if r.below(4) == 0 => {
                        p.open.retain(|o| o.1.0 != at.0);
                        all.forget(at.0);
                        assert!(!all.about(at.0));
                    }
                    n => {
                        let commit = n < 9;
                        for (_, at, number) in p.open.extract_if(.., |o| o.0 == producer).collect::<Vec<_>>() {
                            if commit {
                                p.settle(at, number);
                            }
                        }
                        counts.extend(all.end(producer, commit).into_iter().map(|(at, o)| (at, o.offset)));
                    }
                }
                // What a start finds is the same, also in its order.
                if r.below(20) == 0 {
                    let mut new = Positions::default();
                    for (producer, list) in all.all() {
                        list.into_iter().for_each(|(at, o)| new.add(producer, at, offset(o.offset)));
                    }
                    all = new;
                }
                all.audit();
                assert_eq!(counts, p.counts, "seed {seed}");
                for at in topics.iter().flat_map(|t| (0..3).map(|p| (*t, p))) {
                    assert_eq!(all.holds(&at), p.holds(at), "seed {seed}");
                }
            }
        }
    }
}
