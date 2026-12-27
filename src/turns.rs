//! Whose turn it is when there is more to do than a moment allows.
//!
//! Every address gets the same share, and within it every connection. Each has a tag that grows with the work done for it, and the smallest tag
//! comes first. Whoever comes back after a while starts where the others are now, so nobody can save up turns. The work of one connection stays
//! in order. A turn can be longer than one piece of work: then a connection gets its answers together, which costs both sides less.
use crate::hash::{Map, Seed};
use std::collections::{BTreeSet, VecDeque};

/// Those who wait at one place: addresses in the whole, or connections in an address.
struct Order<T> {
    /// The tag of whoever had the last turn.
    now: u64,
    /// By tag, then by number. Somebody without work stays until its tag is reached, as it is ahead of the others until then.
    order: BTreeSet<(u64, u64)>,
    all: Map<u64, (u64, T)>,
}

impl<T> Order<T> {
    fn new(seed: Seed) -> Order<T> {
        Order { now: 0, order: BTreeSet::new(), all: Map::with_hasher(seed) }
    }

    fn get(&mut self, id: u64, new: impl FnOnce() -> T) -> &mut T {
        let (order, now) = (&mut self.order, self.now);
        let one = self.all.entry(id).or_insert_with(|| {
            order.insert((now, id));
            (now, new())
        });
        &mut one.1
    }

    /// Whoever is next. Those without work are dropped on the way.
    fn first(&mut self, idle: impl Fn(&T) -> bool) -> Option<(u64, &mut T)> {
        loop {
            let (tag, id) = *self.order.first()?;
            if !idle(&self.all[&id].1) {
                self.now = tag;
                return Some((id, &mut self.all.get_mut(&id).unwrap().1));
            }
            self.order.pop_first();
            self.all.remove(&id);
        }
    }

    fn charge(&mut self, id: u64, cost: u64) {
        let Some(one) = self.all.get_mut(&id) else { return };
        let before = one.0;
        one.0 += cost;
        if cost > 0 {
            // In this order, a set with only one in it does not give up its memory for a moment.
            self.order.insert((one.0, id));
            self.order.remove(&(before, id));
        }
    }
}

struct House<T> {
    lines: Order<VecDeque<T>>,
    waiting: usize,
}

/// Work that waits for its turn.
pub struct Turns<T> {
    seed: Seed,
    houses: Order<House<T>>,
    waiting: usize,
    /// Address and connection of the last one.
    last: (u64, u64),
    /// Work of this cost makes a turn, and so much of the present one is left.
    turn: u64,
    left: u64,
}

impl<T> Turns<T> {
    /// The next turn begins when the work of the present one has cost at least `turn`.
    pub fn new(seed: Seed, turn: u64) -> Turns<T> {
        Turns { seed, houses: Order::new(seed), waiting: 0, last: (0, 0), turn, left: 0 }
    }

    pub fn is_empty(&self) -> bool {
        self.waiting == 0
    }

    pub fn push(&mut self, host: u64, connection: u64, work: T) {
        let seed = self.seed;
        let house = self.houses.get(host, || House { lines: Order::new(seed), waiting: 0 });
        house.lines.get(connection, VecDeque::new).push_back(work);
        house.waiting += 1;
        self.waiting += 1;
    }

    /// The next piece of work. Before the one after it, `charge` has to tell what this one cost.
    pub fn next(&mut self) -> Option<T> {
        let same = self.last;
        if self.left > 0
            && let Some((_, house)) = self.houses.all.get_mut(&same.0)
            && let Some(work) = house.lines.all.get_mut(&same.1).and_then(|l| l.1.pop_front())
        {
            house.waiting -= 1;
            self.waiting -= 1;
            return Some(work);
        }
        let (host, house) = self.houses.first(|h| h.waiting == 0)?;
        let (connection, line) = house.lines.first(VecDeque::is_empty).unwrap();
        (self.last, self.left) = ((host, connection), self.turn);
        house.waiting -= 1;
        self.waiting -= 1;
        line.pop_front()
    }

    pub fn charge(&mut self, cost: u64) {
        self.left = self.left.saturating_sub(cost);
        if self.waiting == 0 {
            // Nobody has to be compared with anybody any more.
            *self = Turns::new(self.seed, self.turn);
            return;
        }
        let (host, connection) = self.last;
        self.charge_to(host, connection, cost);
    }

    /// For work that took longer than expected. Whoever has nothing more to do may be forgotten by now.
    pub fn charge_to(&mut self, host: u64, connection: u64, cost: u64) {
        if let Some(house) = self.houses.all.get_mut(&host) {
            house.1.lines.charge(connection, cost);
            self.houses.charge(host, cost);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_flood_does_not_hold_up_the_others() {
        let mut turns = Turns::new(Seed(1), 0);
        let (bad, good) = (1, 2);
        (0..1000).for_each(|n| turns.push(bad, n % 100, n));
        for _ in 0..10 {
            assert!(turns.next().unwrap() < 100);
            turns.charge(50);
        }
        // Whoever comes now is next, once for each time that the others have been.
        (5000..5003).for_each(|n| turns.push(good, 500, n));
        let mut next = |cost| {
            let n = turns.next()?;
            turns.charge(cost);
            Some(n)
        };
        let order: Vec<_> = (0..8).map(|_| next(50).unwrap()).collect();
        assert_eq!(order.iter().copied().filter(|n| *n >= 5000).collect::<Vec<_>>(), [5000, 5001, 5002]);
        assert!(order[..2].contains(&5000));
        // The connections of one address take turns too, and the work of each stays in order.
        let left: Vec<u64> = std::iter::from_fn(|| next(1)).collect();
        assert_eq!(left.len(), 985);
        assert!(left[..85].iter().all(|n| (100..200).contains(n) || *n < 100));
        for c in 0..100 {
            assert!(left.iter().filter(|n| **n % 100 == c).is_sorted());
        }
        assert!(turns.is_empty());
        assert!(turns.next().is_none());
    }

    #[test]
    fn whoever_was_away_has_saved_up_nothing() {
        let mut turns = Turns::new(Seed(1), 0);
        turns.push(1, 1, 'a');
        (0..100).for_each(|_| turns.push(2, 2, 'b'));
        let mut order = String::new();
        for i in 0..60 {
            order.push(turns.next().unwrap());
            turns.charge(10);
            if i >= 40 && i % 2 == 0 {
                turns.push(1, 1, 'a');
            }
        }
        // The first one had its turn, was away for long, and gets every second one at most.
        assert_eq!(order[2..41].matches('a').count(), 0);
        assert!(!order.contains("aa"), "{order}");
        assert!(order[41..].matches('a').count() >= 9, "{order}");
    }

    #[test]
    fn a_turn_can_have_many_pieces() {
        let mut turns = Turns::new(Seed(1), 100);
        (0..24).for_each(|n| turns.push(1, n % 2, n));
        let mut order = Vec::new();
        while let Some(n) = turns.next() {
            order.push(n);
            // Somebody new comes right after a turn that has begun.
            if order.len() == 14 {
                turns.push(2, 5, 99);
            }
            turns.charge(30);
        }
        let first = order[0];
        assert_eq!(order[..4], [first, first + 2, first + 4, first + 6]);
        assert_eq!(order.iter().position(|n| *n == 99), Some(16), "{order:?}");
        order.retain(|n| *n != 99);
        assert_eq!(order.len(), 24);
        assert!(order.chunks(4).all(|four| four.iter().all(|n| n % 2 == four[0] % 2)), "{order:?}");
        assert!(order.chunks(8).all(|two| two[0] % 2 != two[4] % 2), "{order:?}");
        assert!((0..2).all(|c| order.iter().filter(|n| **n % 2 == c).is_sorted()));
    }
}
