//! Whose turn it is when there is more to do than a moment allows.
//!
//! Every address gets the same share, and within it every connection. Each has a tag that grows with the work done for it, and the smallest tag
//! comes first. Whoever comes back after a while starts where the others are now, so nobody can save up turns. The requests of one connection
//! stay in order.
use super::{Call, Host, Peer};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

/// How far somebody has come, for each kind of turn. Only the core changes it.
#[derive(Debug, Default)]
pub struct Tag([AtomicU64; 2]);

impl Tag {
    fn get(&self, kind: usize) -> u64 {
        self.0[kind].load(Relaxed)
    }

    fn set(&self, kind: usize, to: u64) {
        self.0[kind].store(to, Relaxed);
    }
}

/// A tag, and the number of whoever it belongs to.
type Key = (u64, u64);

struct Line {
    peer: Arc<Peer>,
    calls: VecDeque<Call>,
}

struct House {
    host: Arc<Host>,
    lines: BTreeMap<Key, Line>,
}

/// Calls that wait for their turn.
pub struct Turns {
    kind: usize,
    /// The tag of the address that had the last turn.
    now: u64,
    houses: BTreeMap<Key, House>,
}

/// The place of somebody in the order. Whoever has none yet starts at the present.
fn place<'a, V>(
    all: &'a mut BTreeMap<Key, V>,
    tag: &Tag,
    kind: usize,
    id: u64,
    now: u64,
    new: impl FnOnce() -> V,
) -> &'a mut V {
    if !all.contains_key(&(tag.get(kind), id)) {
        tag.set(kind, tag.get(kind).max(now));
    }
    all.entry((tag.get(kind), id)).or_insert_with(new)
}

impl Turns {
    pub fn new(kind: usize) -> Turns {
        Turns { kind, now: 0, houses: BTreeMap::new() }
    }

    pub fn is_empty(&self) -> bool {
        self.houses.is_empty()
    }

    pub fn push(&mut self, call: Call) {
        let (kind, now, peer) = (self.kind, self.now, call.peer.clone());
        let host = &peer.host;
        let new = || House { host: host.clone(), lines: BTreeMap::new() };
        let house = place(&mut self.houses, &host.tag, kind, host.id, now, new);
        let new = || Line { peer: peer.clone(), calls: VecDeque::new() };
        let line = place(&mut house.lines, &peer.tag, kind, call.from.connection, host.clock.get(kind), new);
        debug_assert!(Arc::ptr_eq(&line.peer, &peer), "two connections have the same number");
        line.calls.push_back(call);
    }

    /// The next call. Before the one after it, `charge` has to tell what this one cost.
    pub fn next(&mut self) -> Option<Call> {
        let mut house = self.houses.first_entry()?;
        self.now = house.key().0;
        let mut line = house.get_mut().lines.first_entry().unwrap();
        line.get().peer.host.clock.set(self.kind, line.key().0);
        line.get_mut().calls.pop_front()
    }

    pub fn charge(&mut self, cost: u64) {
        let ((tag, id), mut house) = self.houses.pop_first().unwrap();
        let ((own, connection), line) = house.lines.pop_first().unwrap();
        line.peer.tag.set(self.kind, own + cost);
        if !line.calls.is_empty() {
            house.lines.insert((own + cost, connection), line);
        }
        house.host.tag.set(self.kind, tag + cost);
        if !house.lines.is_empty() {
            self.houses.insert((tag + cost, id), house);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        core::Address,
        protocol::{
            messages::ListGroupsRequest,
            request::{Request, ask},
        },
    };

    fn host(id: u64) -> Arc<Host> {
        Arc::new(Host { id, ..Default::default() })
    }

    fn call(host: &Arc<Host>, peers: &mut BTreeMap<u64, Arc<Peer>>, connection: u64, order: u64) -> Call {
        let new = || Arc::new(Peer { host: host.clone(), ..Default::default() });
        let peer = peers.entry(connection).or_insert_with(new).clone();
        let bytes = ask(&ListGroupsRequest::default(), 3, 1, "c");
        let request = Request::read(Arc::new(crate::buf::Buf::copy(&bytes[4..]))).unwrap();
        Call { from: Address { connection, order, ..Default::default() }, peer, request }
    }

    #[test]
    fn a_flood_does_not_hold_up_the_others() {
        let (mut turns, mut peers) = (Turns::new(0), BTreeMap::new());
        let (bad, good) = (host(1), host(2));
        for n in 0..1000 {
            turns.push(call(&bad, &mut peers, n % 100, n));
        }
        for _ in 0..10 {
            assert!(turns.next().unwrap().from.connection < 100);
            turns.charge(50);
        }
        // Whoever comes now is next, once for each time that the others have been.
        (0..3).for_each(|n| turns.push(call(&good, &mut peers, 500, n)));
        let order: Vec<_> = (0..8)
            .map(|_| {
                let c = turns.next().unwrap();
                turns.charge(50);
                (c.from.connection == 500).then_some(c.from.order)
            })
            .collect();
        assert_eq!(order.iter().flatten().copied().collect::<Vec<_>>(), [0, 1, 2]);
        assert!(order[..2].contains(&Some(0)));
        // The connections of one address take turns too.
        let mut left: Vec<u64> = std::iter::from_fn(|| {
            let c = turns.next()?;
            turns.charge(1);
            Some(c.from.order)
        })
        .collect();
        assert_eq!(left.len(), 985);
        left[..90].sort();
        assert!(left[..90].windows(2).all(|w| w[0] / 100 <= w[1] / 100 && w[1] < 200));
        assert!(turns.is_empty());
    }
}
