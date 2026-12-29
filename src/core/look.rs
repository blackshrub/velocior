//! What the metrics tell about the state, in pieces so small that nobody has to wait for them.
use super::{
    Core,
    topics::Part,
    transactions::{Id, Shown},
};
use crate::{hash::Map, protocol::wire::Uuid};
use std::{
    ops::Bound::{Excluded, Included, Unbounded},
    sync::Arc,
};

/// How many partitions, groups and offsets one question is about at most. There can be a hundred thousand of them, and in the time that all
/// of them take nobody else would get an answer.
pub const MOST: usize = 500;

pub enum Look {
    /// Partitions, by slot. No more than `MOST`.
    Parts(Vec<u64>),
    /// Groups and what they have committed, from the first one or from where the last answer stopped.
    Groups(Option<After>),
    Traffic,
    /// Names for transactions in their order, those behind this one.
    Names(Box<str>),
    /// What the transactions of these names are at, from there on.
    Transactions(Arc<[Box<str>]>, Rest),
    /// The producers of some partitions: a number for the slot of each, and how many of all producers are left to look at.
    Writers(Arc<Map<u64, u32>>, usize),
}

/// Where a look at the groups stopped: behind this group, or inside of it behind the offset of this partition.
#[derive(Debug, Clone, PartialEq)]
pub struct After {
    group: Arc<str>,
    offset: Option<(Uuid, i32)>,
}

#[derive(Debug)]
pub enum Seen {
    /// One for each slot, in the same order. None if the partition is gone.
    Parts(Vec<Option<Extent>>),
    /// In the order of their names. With an `After` there is more to ask for.
    Groups(Vec<Group>, Option<After>),
    Traffic(Traffic),
    /// What there is for each name, or a part of it, and where to go on.
    Transactions(Vec<Told>, Option<Rest>),
    /// Also the time of day. If these are fewer than `MOST`, there are no more.
    Names(Vec<Shown>, i64),
    /// Each with the number of its slot, and how many are left to look at. One can come twice, and then the last time counts.
    Writers(Vec<(u32, Writer)>, usize),
}

impl Seen {
    /// Whether this is the end of a list that tells about things which may not be on the disk yet.
    pub(super) fn is_end(&self) -> bool {
        match self {
            Seen::Names(names, _) => names.len() < MOST,
            Seen::Writers(_, left) => *left == 0,
            Seen::Transactions(_, rest) => rest.is_none(),
            _ => false,
        }
    }
}

/// Where a look at transactions stopped: before the name with this number, or behind this partition of the transaction that was open then. That one is
/// known by its producer and by when it began.
pub type Rest = (usize, Option<(Id, i64, u64)>);

/// What a transaction is at.
#[derive(Debug)]
pub struct Told {
    /// The number of its name.
    pub name: usize,
    /// Also how long it may be open. None if nobody has this name.
    pub now: Option<(Shown, i32)>,
    /// This goes on where the last one stopped. Otherwise what was told of this name before is not true any more.
    pub goes_on: bool,
    /// Some of its partitions, by topic. A topic can come again.
    pub parts: Vec<(Arc<str>, Vec<i32>)>,
}

/// What is known of a producer in a partition.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Writer {
    pub id: i64,
    pub epoch: i16,
    /// The number of its last record, and when that came.
    pub sequence: i32,
    pub time: i64,
    /// It has a name, and a transaction was decided under it.
    pub decided: bool,
    /// Where the transaction begins that it has open here.
    pub first: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Extent {
    /// The first offset that can be read, and the one behind the last.
    pub start: i64,
    pub durable: i64,
    /// Bytes ever stored, also those that are deleted by now.
    pub bytes: i64,
}

/// A group, or a piece of one that has many offsets. Then the next answer begins with the same group again.
#[derive(Debug)]
pub struct Group {
    pub name: Arc<str>,
    pub members: usize,
    /// In the order of topics and partitions.
    pub offsets: Vec<Committed>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Committed {
    pub topic: Uuid,
    pub partition: i32,
    pub offset: i64,
    /// How many offsets the group is behind, at one and the same moment. Below zero if it committed one that does not exist yet.
    pub lag: i64,
}

/// Records, and the bytes of their batches.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Amount {
    pub records: u64,
    pub bytes: u64,
}

impl Amount {
    pub(super) fn add(&mut self, records: i64, bytes: usize) {
        self.records += records as u64;
        self.bytes += bytes as u64;
    }
}

/// Since the server started: what producers have stored, and what consumers got from memory. The archive counts what they got from segments.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Traffic {
    pub stored: Amount,
    pub sent: Amount,
}

impl Core {
    pub(super) fn look_at(&mut self, look: Look) -> Seen {
        match look {
            Look::Parts(slots) => {
                debug_assert!(slots.len() <= MOST, "too much for one turn");
                self.spent += slots.len() as u64;
                let extent = |p: &Part| Extent { start: p.start, durable: p.durable, bytes: p.bytes };
                Seen::Parts(slots.iter().map(|slot| self.partition(*slot).map(extent)).collect())
            }
            Look::Groups(after) => self.look_at_groups(after),
            Look::Traffic => Seen::Traffic(self.traffic),
            Look::Names(after) => {
                let names = self.transactions.after(&after, MOST);
                self.spent += names.len() as u64;
                Seen::Names(names, self.now.wall)
            }
            Look::Writers(slots, left) => self.look_at_writers(&slots, left),
            Look::Transactions(names, rest) => self.look_at_transactions(&names, rest),
        }
    }

    /// From the end of the list to its beginning. When one goes, the last one takes its place, so none is missed on this way.
    fn look_at_writers(&mut self, slots: &Map<u64, u32>, left: usize) -> Seen {
        let all = self.producers.all();
        let end = left.min(all.len());
        let start = end.saturating_sub(4 * MOST);
        let old = self.now.wall - self.group_settings.policy.producer_life;
        let found = all[start..end].iter().rev().filter_map(|p| {
            let (n, (epoch, sequence)) = (*slots.get(&p.slot)?, p.last()?);
            let (decided, first) = self.transactions.in_slot(p.id, p.slot);
            let writer = Writer { id: p.id, epoch, sequence, time: p.time, decided, first };
            (p.time > old || first.is_some()).then_some((n, writer))
        });
        let found: Vec<_> = found.collect();
        self.spent += ((end - start) / 8 + found.len()) as u64;
        Seen::Writers(found, start)
    }

    fn look_at_transactions(&mut self, names: &[Box<str>], (from, mut behind): Rest) -> Seen {
        let (mut told, mut rest, mut left) = (Vec::new(), None, 4 * MOST);
        for (name, text) in names.iter().enumerate().skip(from) {
            if left == 0 {
                rest = Some((name, None));
                break;
            }
            // To look for a long name takes longer.
            left = left.saturating_sub(8 + text.len() / 16);
            let (mut one, stopped) = (Told { name, now: None, goes_on: false, parts: Vec::new() }, behind.take());
            if let Some((shown, timeout, open)) = self.transactions.show(text) {
                let (id, began) = (shown.id, shown.began);
                let stopped = stopped.filter(|s| (s.0, s.1) == (id, began)).map(|s| s.2);
                (one.goes_on, one.now) = (stopped.is_some(), Some((shown, timeout)));
                let from = (stopped.map_or(Unbounded, Excluded), Unbounded);
                let (mut run, mut number) = (0..0, 0);
                for (&slot, _) in open.into_iter().flat_map(|open| open.slots.range(from)) {
                    left = left.saturating_sub(1);
                    if !run.contains(&slot) {
                        let Some(topic) = self.topics.at(slot) else { continue };
                        (run, number) = topic.run(slot).unwrap();
                        one.parts.push((topic.name.clone(), Vec::new()));
                    }
                    one.parts.last_mut().unwrap().1.push(number + (slot - run.start) as i32);
                    if left == 0 {
                        rest = Some((name, Some((id, began, slot))));
                        break;
                    }
                }
            }
            told.push(one);
            if rest.is_some() {
                break;
            }
        }
        self.spent += ((4 * MOST - left) / 4) as u64;
        Seen::Transactions(told, rest)
    }

    fn look_at_groups(&mut self, after: Option<After>) -> Seen {
        let (mut groups, mut left, mut next) = (Vec::<Group>::new(), MOST, None);
        let from = match &after {
            None => Unbounded,
            Some(After { group, offset: Some(_) }) => Included(&**group),
            Some(After { group, offset: None }) => Excluded(&**group),
        };
        for name in self.names.range::<str, _>((from, Unbounded)) {
            // A group takes one, and at least one more if it has offsets. So whoever stops inside of it knows an offset to go on from.
            if left < 2 {
                next = groups.last().map(|g| After { group: g.name.clone(), offset: None });
                break;
            }
            left -= 1;
            // The group that the last answer stopped in may be gone, and then this is another one.
            let mut told = after.as_ref().filter(|a| a.group == *name).and_then(|a| a.offset);
            let (members, rest) = self.groups[name].after(told);
            let (mut offsets, mut more) = (Vec::new(), false);
            for ((topic, partition), offset) in rest {
                more = left == 0;
                if more {
                    break;
                }
                left -= 1;
                told = Some((topic, partition));
                let slot = self.topics.with_id(topic).and_then(|t| t.slot(partition));
                if let Some(p) = slot.and_then(|slot| self.partition(slot)) {
                    offsets.push(Committed { topic, partition, offset, lag: p.durable - offset });
                }
            }
            groups.push(Group { name: name.clone(), members, offsets });
            if more {
                next = Some(After { group: name.clone(), offset: told });
                break;
            }
        }
        self.spent += (MOST - left) as u64;
        Seen::Groups(groups, next)
    }
}

#[cfg(test)]
mod tests {
    use super::{super::*, *};
    use crate::{
        buf::Buf,
        core::transactions::{Begin, Next, Place},
        protocol::{batch, request::ask},
    };

    /// The topics a, b and c, and a disk that writes when it is told to.
    struct World {
        core: Core,
        hand: Hand,
        journal: Arc<Journal>,
        out: Out,
    }

    const PARTITIONS: [u32; 3] = [3, 700, 1];
    const A: u64 = 0;
    const B: u64 = 3;
    const C: u64 = 703;

    fn id(topic: usize) -> Uuid {
        Uuid([topic as u8 + 1; 16])
    }

    impl World {
        fn new() -> World {
            let settings = Settings { run: 1, durable: false, ..Settings::default() };
            let shape = settings.shape();
            let signs = Arc::new(journal::Signs::default());
            signs.files.lock().unwrap().insert(1, journal::Way::Write);
            let journal = Arc::new(Journal::new(shape, 1, 0, signs));
            let first = journal::Mark { run: 1, span: shape.span, counts: vec![0; shape.cells as usize] };
            journal
                .start(journal::begin(journal.chunk() + 1, 0, &first, &journal::Mark::default(), false).write(None).1);
            let (core, hand) = (Core::new(settings, journal.clone()), Hand::new(journal.clone()));
            let mut w = World { core, hand, journal, out: Out::default() };
            w.run(|c, _| {
                c.ready(Now::default());
                for (i, first) in [A, B, C].into_iter().enumerate() {
                    let (name, count) = (["a", "b", "c"][i], PARTITIONS[i]);
                    c.change(&Change::NewTopic { id: id(i), name, first, count, configs: Vec::new() });
                }
            });
            w
        }

        fn run(&mut self, f: impl FnOnce(&mut Core, &mut Out)) {
            let out = &mut self.out;
            self.core.with(&mut self.hand, |c| {
                f(c, out);
                c.finish(Now::default(), out);
            });
            self.hand.submit();
            self.core.audit();
        }

        /// Stores a batch with this many records, and returns its bytes. A producer with an id may repeat its batch.
        fn append(&mut self, slot: u64, records: usize, producer: i64) -> usize {
            self.append_in(slot, records, producer, None)
        }

        /// The same in the transaction of this name, if there is one.
        fn append_in(&mut self, slot: u64, records: usize, producer: i64, name: Option<&str>) -> usize {
            let (epoch, sequence) = if producer < 0 { (-1, -1) } else { (0, 0) };
            let mut bytes = batch::build(&vec![(1, &b"key"[..], &b"value"[..]); records], producer, epoch, sequence);
            bytes[22] |= 0x10 * name.is_some() as u8;
            let batch = Batch::read(&bytes).unwrap();
            let a = Append {
                to: Address::default(),
                slot,
                stamp: false,
                lag: i64::MAX,
                placed: false,
                name: name.map(Into::into),
                adds: false,
                batch,
                bytes: Bytes::from(&bytes[..]),
            };
            self.run(|c, out| c.handle(Now::default(), Event::Append(a), out));
            bytes.len()
        }

        /// Everything that waits gets to the disk.
        fn write(&mut self) {
            while let Some(job) = self.journal.take(0) {
                let written = Event::Written(self.journal.done(job.write(None).1));
                self.run(|c, out| c.handle(Now::default(), written, out));
            }
        }

        /// Topic, partition and offset.
        fn commit(&mut self, group: &str, all: &[(usize, i32, i64)]) {
            for some in all.chunks(100) {
                let list = some.iter().map(|&(t, p, offset)| (id(t), vec![(p, offset, -1, "")])).collect();
                self.run(|c, _| c.change(&Change::Offsets { group, time: 0, list }));
            }
        }

        fn ask(&mut self, ask: Ask) -> Answer {
            self.out = Out::default();
            self.run(|c, out| c.handle(Now::default(), Event::Ask(Address::default(), ask), out));
            self.out.replies.pop().expect("an answer in the same round").answer
        }

        fn look(&mut self, look: Look) -> Seen {
            let Answer::Seen(seen) = self.ask(Ask::Look(look)) else { panic!("another answer") };
            seen
        }

        fn groups(&mut self, after: Option<After>) -> (Vec<Group>, Option<After>) {
            let Seen::Groups(groups, next) = self.look(Look::Groups(after)) else { panic!("another answer") };
            let items = groups.iter().map(|g| 1 + g.offsets.len()).sum::<usize>();
            assert!(items <= MOST, "{items} in one turn");
            (groups, next)
        }

        fn traffic(&mut self) -> Traffic {
            let Seen::Traffic(t) = self.look(Look::Traffic) else { panic!("another answer") };
            t
        }
    }

    /// Tools hear bit by bit of a transaction with very many partitions, and everybody sees bit by bit how it ended.
    #[test]
    fn a_wide_transaction_takes_many_turns() {
        let mut w = World::new();
        let (more, count, me) = (C + 10, 9000, 1 << 52);
        let slots: Vec<u64> = [A + 1].into_iter().chain(B..C).chain(more..more + count).collect();
        w.run(|c, _| c.change(&Change::MorePartitions { id: id(1), first: more, count: count as u32 }));
        let begin = |w: &mut World, name: &str, producer: i64, slots: &[u64]| {
            w.run(|c, _| {
                let b = Begin { name, was: None, timeout: 60_000, two_phase: false, keep: false };
                let Next::Change(id, change) = c.transactions.begin(&b, 0, || producer).unwrap() else {
                    unreachable!()
                };
                c.change(&change);
                c.transactions.add(name, id, slots.iter().map(|s| Place::Slot(*s)), Now::default()).unwrap();
            })
        };
        begin(&mut w, "wide", me, &slots);
        begin(&mut w, "small", me + 1, &[C]);
        // Every 90th partition has a batch of it, and one of somebody else behind that.
        let used: Vec<u64> = slots.iter().copied().step_by(90).collect();
        for slot in &used {
            w.append_in(*slot, 1, me, Some("wide"));
            w.append(*slot, 1, -1);
        }
        w.write();
        assert!(used.iter().map(|slot| &w.core.parts[slot]).all(|p| (p.stable(), p.durable) == (0, 2)));

        let names: Arc<[Box<str>]> = ["small", "nobody", "wide", "small"].map(Into::into).into();
        let numbers: Vec<i32> = (0..700 + count as i32).collect();
        for ends in [false, true] {
            let (mut rest, mut turns, mut parts) = ((0, None), 0, Vec::new());
            loop {
                let look = Look::Transactions(names.clone(), rest);
                let Seen::Transactions(told, next) = w.core.look_at(look) else { unreachable!() };
                assert!(told.iter().flat_map(|t| &t.parts).map(|p| p.1.len()).sum::<usize>() <= 4 * MOST);
                for t in told {
                    if t.name != 2 {
                        let shown = t.now.map(|n| (n.0.id, t.parts));
                        let small = Some(((me + 1, 0), vec![("c".into(), vec![0])]));
                        assert_eq!(shown, small.filter(|_| t.name != 1), "{}", t.name);
                        continue;
                    }
                    if !t.goes_on {
                        parts.clear();
                    }
                    assert_eq!(t.now.unwrap().0.id, (me, (ends && turns > 0) as i16));
                    parts.extend(t.parts);
                }
                turns += 1;
                let Some(next) = next else { break };
                rest = next;
                if ends && turns == 1 {
                    // Another one takes the name while the tool looks at it.
                    begin(&mut w, "wide", me, &[A, B + 5]);
                }
            }
            if ends {
                assert_eq!(parts, [("a".into(), vec![0]), ("b".into(), vec![5])]);
                break;
            }
            assert_eq!((turns, &parts[0]), (5, &("a".into(), vec![1])));
            assert!(parts[1..].iter().all(|p| &*p.0 == "b"));
            assert_eq!(parts[1..].iter().flat_map(|p| p.1.clone()).collect::<Vec<_>>(), numbers);
        }

        // Its end is one entry.
        let free = |w: &World| used.iter().filter(|slot| w.core.parts[slot].stable() == 2).count();
        assert_eq!(free(&w), 0, "nobody may know it before it is on the disk");
        w.write();
        let (mut turns, mut before) = (1, free(&w));
        assert!(before > 0);
        while w.core.busy() {
            w.run(|_, _| {});
            let now = free(&w);
            assert!(now - before <= 1 + w.core.settings.slice as usize / 90, "too much for one turn");
            (turns, before) = (turns + 1, now);
        }
        assert!(before == used.len() && turns > 5, "{before} after {turns} turns");
        assert!(w.core.decided.is_empty());
    }

    #[test]
    fn unused_partitions_need_no_state_and_still_exist_after_a_restart() {
        let mut w = World::new();
        let first = C + 10;
        let last = first + 99_999;
        w.run(|c, _| c.change(&Change::MorePartitions { id: id(1), first, count: 100_000 }));
        w.append(last, 3, -1);
        w.write();
        let mut snapshot = w.core.snapshot();
        assert_eq!(snapshot.table.len(), 1);
        assert_eq!(w.core.parts.len(), 1);
        w.run(|c, out| c.check(out));
        let clean = w.out.clean.take().unwrap();
        assert_eq!(clean.starts.len(), 1);
        assert_eq!(clean.start(first), 0);
        assert_eq!(clean.start(first - 1), i64::MAX);
        assert_eq!(clean.start(last + 1), 0);
        // The previous format also stored the untouched partitions.
        snapshot.table.insert(0, Row { slot: first, max_time: -1, ..Row::default() });
        let mut restored = Core::new(Settings::default(), w.journal.clone());
        restored.restore(&snapshot).unwrap();
        assert_eq!(restored.parts.len(), 1);
        assert_eq!(restored.find(first, -1, false).unwrap().at, Some((0, -1)));
        assert_eq!(restored.find(last, -1, false).unwrap().at, Some((3, -1)));
        assert_eq!(restored.cut(first, -1), Ok(0));
        assert_eq!(restored.cut(first, 1), Err(Error::OffsetOutOfRange));
        assert!(restored.find(first - 1, -1, false).is_err());
        assert!(restored.find(last + 1, -1, false).is_err());
        restored.apply(&Change::NoTopic { id: id(1) }).unwrap();
        assert!(restored.find(first, -1, false).is_err());
        assert!(restored.find(last, -1, false).is_err());
        assert!(restored.parts.is_empty());
    }

    #[test]
    fn an_earlier_write_does_not_publish_a_later_group_setting() {
        let mut w = World::new();
        let first = w.journal.take(0).unwrap();
        let enabled =
            |w: &World| w.core.directory.group_settings.read().unwrap().enabled(&w.core.settings.group_config);
        w.run(|c, _| {
            c.change(&Change::GroupSettings {
                kind: configs::OF_SERVER,
                name: "",
                configs: vec![("group.coordinator.rebalance.protocols", "classic")],
            })
        });
        let written = Event::Written(w.journal.done(first.write(None).1));
        w.run(|c, out| c.handle(Now::default(), written, out));
        assert!(enabled(&w));
        w.write();
        assert!(!enabled(&w));
    }

    #[test]
    fn partitions_are_told_as_they_are_on_disk() {
        let mut w = World::new();
        let (five, one) = (w.append(A, 5, -1) as i64, w.append(C, 1, -1) as i64);
        let extent = |start, durable, bytes| Some(Extent { start, durable, bytes });
        let Seen::Parts(all) = w.look(Look::Parts(vec![A])) else { panic!() };
        assert_eq!(all, [extent(0, 0, five)], "nothing is on disk yet");
        w.write();
        w.run(|c, _| assert!(c.cut(A, 2).is_ok()));
        let two = w.append(A, 2, -1) as i64;
        let Seen::Parts(all) = w.look(Look::Parts(vec![C, A, B, 9999])) else { panic!() };
        assert_eq!(all, [extent(0, 1, one), extent(2, 5, five + two), extent(0, 0, 0), None]);
    }

    #[test]
    fn groups_are_told_once_and_with_their_lag() {
        // So the end of a turn falls on every place around the end of the first group.
        for many in (1..4).chain(MOST - 5..MOST + 4) {
            let mut w = World::new();
            w.append(A, 5, -1);
            w.append(B + 1, 4, -1);
            w.append(C, 7, -1);
            w.write();
            // This one is not on disk, so nobody is behind because of it.
            w.append(A, 1, -1);
            let first: Vec<_> = (0..many as i32).map(|p| (1, p, if p == 1 { 3 } else { 0 })).collect();
            w.commit("second", &[(0, 0, 3), (2, 0, 7)]);
            w.commit("first", &first);
            let one = |t, partition, offset, lag| Committed { topic: id(t), partition, offset, lag };
            let first = first.into_iter().map(|(t, p, offset)| one(t, p, offset, (p == 1) as i64)).collect();
            let expected = [("first", first), ("second", vec![one(0, 0, 3, 2), one(2, 0, 7, 0)])];

            let (mut told, mut next) = (BTreeMap::<Arc<str>, Vec<Committed>>::new(), None);
            for turn in 0.. {
                assert!(turn < 5, "a look at {many} offsets has no end");
                let (groups, after) = w.groups(next);
                groups.into_iter().for_each(|g| told.entry(g.name).or_default().extend(g.offsets));
                next = after;
                if next.is_none() {
                    break;
                }
            }
            let told: Vec<_> = told.iter().map(|(name, all)| (&**name, all.clone())).collect();
            assert_eq!(told, expected, "{many} offsets");
        }
    }

    #[test]
    fn a_group_goes_between_two_turns() {
        let mut w = World::new();
        let many: Vec<_> = (0..MOST as i32 + 100).map(|p| (1, p, 0)).collect();
        ["one", "three", "two"].iter().for_each(|name| w.commit(name, &many));
        let (groups, next) = w.groups(None);
        assert_eq!((&*groups[0].name, groups[0].offsets.len(), groups.len()), ("one", MOST - 1, 1));
        w.run(|c, _| c.change(&Change::NoGroup { id: "one" }));
        // The next one is told from its beginning, although the last answer stopped inside of the first.
        let (groups, next) = w.groups(next);
        assert_eq!((&*groups[0].name, groups[0].offsets[0].partition, groups.len()), ("three", 0, 1));
        w.run(|c, _| c.change(&Change::NoGroup { id: "two" }));
        let (groups, next) = w.groups(next);
        assert_eq!((&*groups[0].name, groups[0].offsets.len(), groups.len()), ("three", 101, 1));
        assert_eq!((groups[0].offsets[0].partition, next), (MOST as i32 - 1, None));
    }

    #[test]
    fn traffic_is_what_was_stored_and_sent() {
        let mut w = World::new();
        let (five, two) = (w.append(A, 5, -1) as u64, w.append(A, 2, 7) as u64);
        // The same batch once more is confirmed, but not stored again.
        w.append(A, 2, 7);
        w.append(9999, 3, -1);
        let stored = Amount { records: 7, bytes: five + two };
        assert_eq!(w.traffic(), Traffic { stored, sent: Amount::default() });
        w.write();
        let mut fetch = |fetch_offset| {
            use fetch_request::*;
            let one = FetchPartition { partition: 0, fetch_offset, partition_max_bytes: 1 << 20, ..Default::default() };
            let topics = vec![FetchTopic { topic: "a", partitions: vec![one], ..Default::default() }];
            let r = FetchRequest { max_bytes: 1 << 20, topics, ..Default::default() };
            let peer = Arc::new(Peer::new("client".into(), ("server".into(), 9092)));
            let request = Request::read(Arc::new(Buf::copy(&ask(&r, 12, 1, "test")[4..]))).ok().unwrap();
            let Answer::Fetched(f) = w.ask(Ask::Call(Box::new(Call { from: Address::default(), peer, request })))
            else {
                panic!("another answer")
            };
            let bytes = f.slices().iter().map(|s| s.len() as u64).sum::<u64>();
            (bytes, w.traffic().sent)
        };
        // A batch goes out whole, also to somebody who wants only its end.
        assert_eq!(fetch(3), (five + two, stored));
        assert_eq!(fetch(5), (two, Amount { records: 9, bytes: five + 2 * two }));
        assert_eq!(fetch(7), (0, Amount { records: 9, bytes: five + 2 * two }));
        assert_eq!(w.traffic().stored, stored);
    }
}
