//! Whose turn it is when there is more to do than a moment allows.
//!
//! Every address gets the same share, and within it every connection. Each has a tag that grows with the work done for it, and the smallest tag
//! comes first. Whoever comes back after a while starts where the others are now, so nobody can save up turns. The work of one connection stays
//! in order. A turn can be longer than one piece of work: then a connection gets its answers together, which costs both sides less.
//!
//! When all send as much as they can, there is always the same amount of work on its way, and it takes the same time on average however it is
//! shared out. But it can be chosen who waits. If the turns go round quickly, every piece of work waits for all the others. If a few connections
//! keep their turn until they have sent more than what was in line when it began, then only that has waited, and the rest is done at once.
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

/// How long a turn is, and how many have theirs at the same time.
#[derive(Clone, Copy, Debug)]
pub struct Share {
    /// It is over when its work has cost this much.
    pub cost: u64,
    /// It is also over after so many percent of the pieces of work that were in line when it began. See `Turns::hold` for shorter ones.
    pub pieces: usize,
    /// So many connections keep their turn, also while they have nothing to do. As long as one of them has something, no other turn begins.
    pub keep: usize,
}

impl Share {
    /// One turn after the other. Each one is over when there is nothing left to do, or when its work has cost this much.
    pub const fn short(cost: u64) -> Share {
        Share { cost, pieces: usize::MAX, keep: 1 }
    }
}

/// Somebody who has a turn: how much of it is left, and how many pieces of work are in line for it.
struct Owner {
    host: u64,
    connection: u64,
    cost: u64,
    pieces: usize,
    waiting: usize,
}

impl Owner {
    fn is(&self, host: u64, connection: u64) -> bool {
        (self.connection, self.host) == (connection, host)
    }
}

/// While some keep their turn, somebody may come who sends little. Whoever has nothing in line, and has had at most so much more than those who
/// wait for their turn, does not wait with the first piece of work.
const LITTLE: u64 = 2048;

/// Work that waits for its turn.
pub struct Turns<T> {
    seed: Seed,
    share: Share,
    houses: Order<House<T>>,
    waiting: usize,
    /// Those who have a turn. The first one has it for the longest time.
    owners: Vec<Owner>,
    /// Those who go in between with one piece of work.
    between: VecDeque<(u64, u64)>,
    /// Whose piece of work was the last one.
    last: Option<(u64, u64)>,
    held: Option<usize>,
}

impl<T> Turns<T> {
    /// The next turn begins when the work of the present one has cost at least `turn`.
    pub fn new(seed: Seed, turn: u64) -> Turns<T> {
        Turns::with(seed, Share::short(turn))
    }

    pub fn with(seed: Seed, share: Share) -> Turns<T> {
        let houses = Order::new(seed);
        Turns { seed, share, houses, waiting: 0, owners: Vec::new(), between: VecDeque::new(), last: None, held: None }
    }

    /// The work now has to wait for something else after its turn. A round of turns then takes so much longer that the last ones in it would wait
    /// too long. So a turn is over after so many percent of the pieces that were in line, until this is called with `None`.
    pub fn hold(&mut self, pieces: Option<usize>) {
        self.held = pieces;
    }

    pub fn is_empty(&self) -> bool {
        self.waiting == 0
    }

    /// Whether there is work that does not wait for a turn.
    pub fn goes_on(&self) -> bool {
        !self.between.is_empty() || self.owners.iter().any(|o| o.waiting > 0)
    }

    pub fn push(&mut self, host: u64, connection: u64, work: T) {
        let seed = self.seed;
        let house = self.houses.get(host, || House { lines: Order::new(seed), waiting: 0 });
        let line = house.lines.get(connection, VecDeque::new);
        line.push_back(work);
        let alone = line.len() == 1;
        house.waiting += 1;
        self.waiting += 1;
        if let Some(o) = self.owners.iter_mut().find(|o| o.is(host, connection)) {
            o.waiting += 1;
        } else if alone && self.share.keep > 1 && self.has_had_little(host, connection) {
            self.between.push_back((host, connection));
        }
    }

    fn has_had_little(&mut self, host: u64, connection: u64) -> bool {
        self.houses.first(|h| h.waiting == 0);
        let little = self.houses.now + LITTLE;
        let Some((_, house)) = self.houses.all.get_mut(&host).filter(|h| h.0 <= little) else { return false };
        house.lines.first(VecDeque::is_empty);
        let little = house.lines.now + LITTLE;
        house.lines.all.get(&connection).is_some_and(|l| l.0 <= little)
    }

    /// The next piece of work. Before the one after it, `charge` has to tell what this one cost.
    pub fn next(&mut self) -> Option<T> {
        if let Some((host, connection)) = self.between.pop_front() {
            return self.take(host, connection);
        }
        if let Some(o) = self.owners.iter_mut().find(|o| o.waiting > 0) {
            o.waiting -= 1;
            let (host, connection) = (o.host, o.connection);
            return self.take(host, connection);
        }
        let (host, house) = self.houses.first(|h| h.waiting == 0)?;
        let (connection, line) = house.lines.first(VecDeque::is_empty).unwrap();
        let pieces = line.len().saturating_mul(self.held.unwrap_or(self.share.pieces)).div_ceil(100);
        let owner = Owner { host, connection, cost: self.share.cost, pieces, waiting: line.len() - 1 };
        if self.owners.len() == self.share.keep {
            self.owners.remove(0);
        }
        self.owners.push(owner);
        self.take(host, connection)
    }

    fn take(&mut self, host: u64, connection: u64) -> Option<T> {
        let house = &mut self.houses.all.get_mut(&host).unwrap().1;
        house.waiting -= 1;
        self.waiting -= 1;
        self.last = Some((host, connection));
        house.lines.all.get_mut(&connection).unwrap().1.pop_front()
    }

    pub fn charge(&mut self, cost: u64) {
        let Some((host, connection)) = self.last.take() else { return };
        if self.waiting == 0 {
            // Nobody has to be compared with anybody any more.
            *self = Turns::with(self.seed, self.share);
            return;
        }
        if let Some(i) = self.owners.iter().position(|o| o.is(host, connection)) {
            let o = &mut self.owners[i];
            (o.cost, o.pieces) = (o.cost.saturating_sub(cost), o.pieces.saturating_sub(1));
            if o.cost == 0 || o.pieces == 0 {
                self.owners.remove(i);
            }
        }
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

    const KEEP: Share = Share { cost: 16_000, pieces: 400, keep: 4 };

    /// Connections that always have this many pieces of work on their way, each of which costs 500. A new one comes as soon as one is done.
    /// Another one sends a piece that costs this much whenever so many others are done, or as soon as its last one is. Returns for each piece
    /// how many others were done while it waited, without those of the beginning: first for the many, then for that one.
    fn waits(share: Share, connections: u64, each: usize, little: Option<(u64, usize)>) -> [Vec<usize>; 2] {
        waits_held(share, None, connections, each, little)
    }

    fn waits_held(
        share: Share,
        held: Option<usize>,
        connections: u64,
        each: usize,
        little: Option<(u64, usize)>,
    ) -> [Vec<usize>; 2] {
        let mut turns = Turns::with(Seed(1), share);
        turns.hold(held);
        (0..connections).for_each(|c| (0..each).for_each(|_| turns.push(1, c, 0)));
        let mut waits = [Vec::new(), Vec::new()];
        let mut away = true;
        for n in 1..6000 {
            if let Some((_, every)) = little
                && away
                && n % every == 0
            {
                turns.push(1, 99, n);
                away = false;
            }
            let since = turns.next().unwrap();
            let c = turns.last.unwrap().1;
            turns.charge(if c == 99 { little.unwrap().0 } else { 500 });
            if c == 99 {
                away = true;
            } else {
                turns.push(1, c, n);
            }
            if n > 1000 {
                waits[(c == 99) as usize].push(n - since.min(n));
            }
        }
        waits.each_mut().map(|w| {
            w.sort_unstable();
            std::mem::take(w)
        })
    }

    #[test]
    fn more_than_half_of_the_work_does_not_wait() {
        let [old, new] = [Share::short(4000), KEEP].map(|share| waits(share, 16, 5, None)[0].clone());
        let mean = |w: &[usize]| w.iter().sum::<usize>() as f64 / w.len() as f64;
        assert!((mean(&old) - mean(&new)).abs() < 1.0, "{} {}: on average all wait as long", mean(&old), mean(&new));
        let held = waits_held(KEEP, Some(240), 16, 5, None)[0].clone();
        let (old, new) = (old[old.len() / 2], [new, held].map(|w| [w[w.len() * 55 / 100], *w.last().unwrap()]));
        assert!(old > 70 && new[0][0] <= 5 && new[1][0] <= 5, "{old} {new:?}: only for those of the same connection");
        assert!(new[0][1] <= 16 * 20, "{new:?}: nobody waits for longer than until all the others had a turn");
        assert!(new[1][1] <= 16 * 12, "{new:?}: and that is sooner if everybody is held up anyway");
    }

    #[test]
    fn a_new_turn_ends_the_oldest_one() {
        let mut turns = Turns::with(Seed(1), Share { keep: 2, ..KEEP });
        (1..=4).for_each(|c| (0..2).for_each(|_| turns.push(1, c, c)));
        let mut next = |more: Option<u64>| {
            more.iter().for_each(|c| turns.push(1, *c, *c));
            let c = turns.next().unwrap();
            turns.charge(5000);
            c
        };
        assert_eq!([0; 4].map(|_| next(None)), [1, 2, 3, 4], "the first piece of each one is little work");
        assert_eq!([0; 3].map(|_| next(None)), [1, 2, 3], "their turns begin");
        assert_eq!(next(Some(2)), 2, "the turn of the first one is over, and this one still has its own");
    }

    #[test]
    fn little_work_does_not_wait_for_long_turns() {
        let [much, little] = waits(KEEP, 16, 5, Some((20, 8)));
        assert!(little.len() > 500 && *little.last().unwrap() == 0, "{:?}", little.last());
        assert!(much[much.len() * 6 / 10] <= 7, "{}", much[much.len() * 6 / 10]);
        // Whoever sends one after the other without a pause gets no more than the others.
        let [_, again] = waits(KEEP, 16, 5, Some((500, 1)));
        assert!((150..=600).contains(&again.len()), "{} of 5000 for one of 17", again.len());
    }
}
