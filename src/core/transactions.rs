//! Transactions. A producer gives itself a name, and under each name at most one transaction is open.
//!
//! ```text
//! begins with a name ──► adds partitions and groups, stores batches and positions ──► commits or aborts all of it
//! ```
//!
//! Two claims must never break. Of all producers that ever used a name, only the last one can still do something: each one gets an epoch of its
//! own, and whoever comes with an older one is refused. And a batch only ever belongs to the transaction in which it was sent: newer clients get a
//! new epoch after each transaction, and from older ones nothing is taken for a partition that they did not add before.
//!
//! The end of a transaction is one change in the journal, for all its partitions and positions together. After a crash it is there or it is not,
//! so there is never half a transaction that somebody has to finish. What is open is not written down at all: it follows from the batches in the
//! journal. Only the list of partitions that were added and got nothing yet is lost with the server, see `Owner::sure`.
//!
//! There is no network, no disk and no clock in here: the caller brings the time, and writes down each change before it takes effect.
use super::{Now, change::Change};
use crate::{
    hash::{Map, Seed},
    protocol::{error::Error, wire::Writer},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::{Bound::*, Range},
    sync::Arc,
};

/// The number of a producer and its epoch.
pub type Id = (i64, i16);
pub const NOBODY: Id = (-1, -1);

/// After this epoch the name gets another number, as with Kafka: the highest one is never given out.
const LAST: i16 = i16::MAX - 1;

/// So many partitions and groups all open transactions can have, for each name that there can be.
const PLACES: usize = 8;
/// So many names are forgotten with one change.
const TOGETHER: usize = 1000;

/// What a name takes of the room for all of them. A very long one counts like several.
fn weight(name: &str) -> usize {
    1 + name.len() / 256
}

/// What a transaction can write to.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Place<'a> {
    Slot(u64),
    Group(&'a str),
}

/// A transaction that is not decided yet.
#[derive(Debug, Clone, PartialEq)]
pub struct Open {
    /// Its batches carry this. The producer can have another epoch by now, if the transaction was kept.
    pub id: Id,
    /// It waits for a decision by a producer that came back for it, and takes nothing more.
    kept: bool,
    /// The partitions, and from where to where its batches are there if there are any yet. Batches of others can lie between them.
    pub slots: BTreeMap<u64, Option<Range<i64>>>,
    /// The groups, and whether it has positions for them.
    pub groups: BTreeMap<Arc<str>, bool>,
}

impl Open {
    fn new(id: Id) -> Open {
        Open { id, kept: false, slots: BTreeMap::new(), groups: BTreeMap::new() }
    }

    fn places(&self) -> usize {
        self.slots.len() + self.groups.len()
    }

    fn holds(&self, place: Place<'_>) -> bool {
        match place {
            Place::Slot(slot) => self.slots.contains_key(&slot),
            Place::Group(group) => self.groups.contains_key(group),
        }
    }

    fn add(&mut self, place: Place<'_>) {
        match place {
            Place::Slot(slot) => drop(self.slots.entry(slot).or_default()),
            Place::Group(group) if !self.groups.contains_key(group) => drop(self.groups.insert(group.into(), false)),
            Place::Group(_) => {}
        }
    }
}

/// Who has a name now.
#[derive(Debug, Clone, PartialEq)]
struct Owner {
    name: Arc<str>,
    id: Id,
    /// What the same producer was before. It may not have heard of its new epoch yet, and is told once more when it asks. If somebody took the name
    /// over, this is `NOBODY`.
    before: Id,
    /// A transaction may be open for so many milliseconds. One in two phases may be open for as long as it takes.
    timeout: i32,
    two_phase: bool,
    /// Whether the last transaction was committed. None if there was none since the name got its owner.
    last: Option<bool>,
    /// All partitions that it added are known. After a start of the server they are not, until something ends. Nothing can be late then: every
    /// connection ended with the server.
    sure: bool,
    /// A power cut may have taken batches and epochs that somebody was told of already. So nothing can be added or committed until the name has
    /// another number.
    doubtful: bool,
    open: Option<Open>,
    /// When the open transaction runs out of time. Without one, when the name was used last.
    at: i64,
    /// The time of day when the transaction began that is open or was decided last, `NEVER` if there is none.
    began: i64,
}

impl Owner {
    /// The next epoch, or the first one of another number.
    fn next(&self, fresh: impl FnOnce() -> i64) -> Id {
        if self.id.1 >= LAST || self.doubtful { (fresh(), 0) } else { (self.id.0, self.id.1 + 1) }
    }

    fn state(&self) -> &'static str {
        match (&self.open, self.last) {
            (Some(_), _) => "Ongoing",
            (None, None) => "Empty",
            (None, Some(true)) => "CompleteCommit",
            (None, Some(false)) => "CompleteAbort",
        }
    }

    fn ends_at(&self, now: i64) -> i64 {
        if self.two_phase { i64::MAX } else { now + self.timeout as i64 }
    }

    fn shown(&self, name: &Arc<str>) -> Shown {
        // A kept transaction is found by who began it, as its batches are.
        let id = self.open.as_ref().map_or(self.id, |open| open.id);
        Shown { name: name.clone(), id, state: self.state(), began: self.began }
    }

    /// Whether this is still the one who has the name, and may add something to its transaction.
    fn may_add(&self, id: Id) -> Result<(), Error> {
        let kept = self.open.as_ref().is_some_and(|o| o.kept);
        if self.id == id && !kept && !self.doubtful { Ok(()) } else { Err(Error::ProducerFenced) }
    }
}

/// What a transaction can be at, in the words of Kafka. Here it is decided in one go, so it is only ever at one of those in `Owner::state`.
pub const STATES: [&str; 8] = [
    "Empty",
    "Ongoing",
    "PrepareCommit",
    "PrepareAbort",
    "CompleteCommit",
    "CompleteAbort",
    "Dead",
    "PrepareEpochFence",
];

/// What the tools show of a name.
#[derive(Debug, Clone, PartialEq)]
pub struct Shown {
    pub name: Arc<str>,
    pub id: Id,
    pub state: &'static str,
    /// See `Owner::began`.
    pub began: i64,
}

/// The time of something that did not happen.
pub const NEVER: i64 = -1;

/// How somebody begins with a name.
#[derive(Debug, Clone, Copy, Default)]
pub struct Begin<'a> {
    pub name: &'a str,
    /// Who it was until now, if it goes on after an error.
    pub was: Option<Id>,
    pub timeout: i32,
    pub two_phase: bool,
    /// The transaction that is open stays open, and this producer decides it.
    pub keep: bool,
}

/// What a request leads to.
#[derive(Debug, Clone, PartialEq)]
pub enum Next<'a> {
    /// Nothing changes. It is a repetition, or there was nothing to decide.
    Same(Id),
    /// This has to be written down and applied before the answer. The producer has this id then.
    Change(Id, Change<'a>),
}

pub struct Transactions {
    owners: Map<i64, Owner>,
    /// The producers of kept transactions whose names have another number by now, and that number.
    moved: Map<i64, i64>,
    /// In their order, so that a tool can ask for them bit by bit.
    names: BTreeMap<Arc<str>, i64>,
    /// Every name is in one of these, by `Owner::at` and the number of its producer.
    open: BTreeSet<(i64, i64)>,
    idle: BTreeSet<(i64, i64)>,
    /// The weight of all names, and how much it can be.
    size: usize,
    most: usize,
    /// How many partitions and groups the open transactions have.
    places: usize,
}

impl Transactions {
    /// `most` is how many names there can be.
    pub fn new(seed: Seed, most: usize) -> Transactions {
        let (open, idle) = (BTreeSet::new(), BTreeSet::new());
        let (owners, moved) = (Map::with_hasher(seed), Map::with_hasher(seed));
        Transactions { owners, moved, names: BTreeMap::new(), open, idle, size: 0, most, places: 0 }
    }

    fn named(&self, name: &str) -> Option<&Owner> {
        self.names.get(name).map(|id| &self.owners[id])
    }

    /// Who decides about the batches of this producer.
    fn decides(&self, producer: i64) -> Option<&Owner> {
        self.owners.get(&producer).or_else(|| self.owners.get(self.moved.get(&producer)?))
    }

    // ---- The questions of tools.

    /// A name, how long its transactions may be open, and the one that is open now.
    pub fn show(&self, name: &str) -> Option<(Shown, i32, Option<&Open>)> {
        let (name, producer) = self.names.get_key_value(name)?;
        let o = &self.owners[producer];
        Some((o.shown(name), o.timeout, o.open.as_ref()))
    }

    /// Names in their order, those behind this one.
    pub fn after(&self, name: &str, most: usize) -> Vec<Shown> {
        let names = self.names.range::<str, _>((Excluded(name), Unbounded));
        names.take(most).map(|(name, producer)| self.owners[producer].shown(name)).collect()
    }

    /// Whether a producer has a name under which something was decided, and where the transaction begins that it has open in a partition.
    pub fn in_slot(&self, producer: i64, slot: u64) -> (bool, Option<i64>) {
        let Some(o) = self.decides(producer) else { return (false, None) };
        let offsets = o.open.as_ref().and_then(|open| open.slots.get(&slot)?.as_ref());
        (o.last.is_some(), offsets.map(|offsets| offsets.start))
    }

    /// The partitions with something undecided, and when the oldest of these transactions began.
    pub fn undecided(&self) -> Map<u64, i64> {
        let mut all: Map<u64, i64> = Map::with_hasher(*self.owners.hasher());
        for o in self.open.iter().map(|(_, producer)| &self.owners[producer]) {
            for (slot, _) in o.open.iter().flat_map(|open| &open.slots).filter(|(_, offsets)| offsets.is_some()) {
                all.entry(*slot).and_modify(|at| *at = o.began.min(*at)).or_insert(o.began);
            }
        }
        all
    }

    /// Somebody wants to end what a producer has open in a partition. All of its transaction ends with that. The producer gets a new epoch, as if
    /// its time was over.
    pub fn abort<'a>(
        &self,
        id: Id,
        slot: u64,
        now: i64,
        fresh: impl FnOnce() -> i64,
    ) -> Result<Option<Change<'a>>, Error> {
        let Some(o) = self.decides(id.0) else { return Ok(None) };
        match o.open.as_ref().filter(|open| open.slots.get(&slot).is_some_and(Option::is_some)) {
            None => Ok(None),
            Some(open) if id.1 < open.id.1 => Err(Error::InvalidProducerEpoch),
            Some(_) => Ok(Some(Change::End { producer: o.id.0, next: o.next(fresh), commit: false, time: now })),
        }
    }

    /// Whether the transaction that this producer began has positions for a group. For tests.
    pub fn has(&self, producer: i64, group: &str) -> bool {
        // Whoever came back for a transaction can have another number than the one who began it.
        let mut open = self.owners.values().filter_map(|o| o.open.as_ref());
        open.any(|o| o.id.0 == producer && o.groups.get(group) == Some(&true))
    }

    // ---- The questions of clients.

    /// Which names have to go so that there is room for this one: those that nobody has used for longest. This comes before `begin`.
    pub fn crowded<'a>(&self, name: &str) -> Option<Change<'a>> {
        let more = if self.names.contains_key(name) { 0 } else { weight(name) };
        let mut over = (self.size + more).saturating_sub(self.most);
        let mut producers = Vec::new();
        for (_, producer) in &self.idle {
            if over == 0 {
                break;
            }
            over = over.saturating_sub(weight(&self.owners[producer].name));
            producers.push(*producer);
        }
        // Each of the others ends by itself after a while.
        (over == 0 && !producers.is_empty()).then_some(Change::NoOwners { producers })
    }

    /// Somebody wants to use a name. Whatever is open under it ends, unless it is to be kept.
    pub fn begin<'a>(&self, b: &Begin<'a>, now: i64, fresh: impl FnOnce() -> i64) -> Result<Next<'a>, Error> {
        let (mut id, mut before, mut keep) = (NOBODY, NOBODY, false);
        let (mut timeout, mut fresh) = (b.timeout, Some(fresh));
        if let Some(o) = self.named(b.name) {
            match b.was {
                Some(was) if was == o.before && !o.doubtful => {
                    // It asks again if it asks the same and has not begun anything since. Everybody else would get what they did not ask for: a
                    // transaction without a time limit, or one that goes on although it was to be kept as it is.
                    let again = b.two_phase == o.two_phase && o.open.as_ref().is_none_or(|open| open.kept && b.keep);
                    return if again { Ok(Next::Same(o.id)) } else { Err(Error::ProducerFenced) };
                }
                Some(was) if was != o.id && was != o.before => return Err(Error::ProducerFenced),
                Some(was) => before = was,
                None => {}
            }
            keep = b.keep && o.open.is_some() && !o.doubtful;
            if keep && b.two_phase != o.two_phase {
                return Err(Error::InvalidTxnState);
            }
            timeout = if keep { o.timeout } else { timeout };
            id = o.next(fresh.take().unwrap());
        } else if self.size + weight(b.name) > self.most {
            return Err(Error::ConcurrentTransactions);
        }
        // Somebody who had a number, but whose name was forgotten, begins again like a new one.
        id = fresh.filter(|_| id == NOBODY).map_or(id, |fresh| (fresh(), 0));
        let Begin { name, two_phase, .. } = *b;
        let (producer, epoch) = id;
        Ok(Next::Change(
            id,
            Change::Owner { name, producer, epoch, before, timeout, two_phase, keep, time: now, began: NEVER },
        ))
    }

    /// Whether what this producer writes next begins a transaction that is open for as long as it takes.
    pub fn begins_without_limit(&self, producer: i64) -> bool {
        self.owners.get(&producer).is_some_and(|o| o.two_phase && o.open.is_none())
    }

    /// A producer names what it is going to write to. Only older clients do that, newer ones do it with each batch.
    pub fn add<'a>(
        &mut self,
        name: &str,
        id: Id,
        places: impl IntoIterator<Item = Place<'a>>,
        now: Now,
    ) -> Result<(), Error> {
        let o = self.named(name).filter(|o| o.id.0 == id.0).ok_or(Error::InvalidProducerIdMapping)?;
        o.may_add(id)?;
        if self.places >= PLACES * self.most {
            return Err(Error::ConcurrentTransactions);
        }
        let open = self.open(id.0, now);
        let before = open.places();
        places.into_iter().for_each(|p| open.add(p));
        let more = open.places() - before;
        self.places += more;
        Ok(())
    }

    /// Whether a batch or a position of a transaction may be stored. `adds` is a request that adds the place at the same time.
    pub fn check(&self, name: &str, id: Id, place: Place<'_>, adds: bool) -> Result<(), Error> {
        let o = self.owners.get(&id.0).filter(|o| *o.name == *name).ok_or(Error::InvalidProducerIdMapping)?;
        o.may_add(id)?;
        if o.open.as_ref().is_some_and(|open| open.holds(place)) {
            Ok(())
        } else if !adds && o.sure {
            Err(Error::InvalidTxnState)
        } else if self.places >= PLACES * self.most {
            Err(Error::ConcurrentTransactions)
        } else {
            Ok(())
        }
    }

    /// A batch was stored, now or before this start of the server. Returns whether it is the first one of its transaction in this partition. One whose
    /// producer has no name here came from another server, which had decided its transaction.
    pub fn took(&mut self, id: Id, slot: u64, offsets: Range<i64>, now: Now) -> bool {
        if !self.owners.get(&id.0).is_some_and(|o| o.may_add(id).is_ok()) {
            return false;
        }
        use std::collections::btree_map::Entry;
        match self.open(id.0, now).slots.entry(slot) {
            Entry::Vacant(e) => {
                e.insert(Some(offsets));
                self.places += 1;
                true
            }
            Entry::Occupied(mut e) => match e.get_mut() {
                Some(all) => {
                    all.end = offsets.end;
                    false
                }
                none => {
                    *none = Some(offsets);
                    true
                }
            },
        }
    }

    /// The same for positions of a group.
    pub fn took_positions(&mut self, id: Id, group: &str, now: Now) {
        if self.owners.get(&id.0).is_some_and(|o| o.may_add(id).is_ok()) {
            let new = self.open(id.0, now).groups.insert(group.into(), true).is_none();
            self.places += new as usize;
        }
    }

    /// A producer decides its transaction. `raise` is a client that gets a new epoch with every answer. It can also decide a transaction in which
    /// nothing happened.
    pub fn end<'a>(
        &mut self,
        name: &str,
        id: Id,
        commit: bool,
        raise: bool,
        now: i64,
        fresh: impl FnOnce() -> i64,
    ) -> Result<Next<'a>, Error> {
        let producer = *self.names.get(name).ok_or(Error::InvalidProducerIdMapping)?;
        let o = self.owners.get_mut(&producer).unwrap();
        // The answer to the same question got lost, or the time was over before the question came.
        if let (true, true, None, Some(last)) = (raise, id == o.before, &o.open, o.last) {
            return match (commit, last) {
                (true, false) => Err(Error::ProducerFenced),
                (false, true) => Err(Error::InvalidTxnState),
                _ => Ok(Next::Same(o.id)),
            };
        }
        if o.id.0 != id.0 {
            return Err(Error::InvalidProducerIdMapping);
        }
        // Whoever came back for a transaction gets a new epoch with its end, so a client that cannot hear of it was there before.
        if o.id != id || o.doubtful && commit || !raise && o.open.as_ref().is_some_and(|open| open.kept) {
            return Err(Error::ProducerFenced);
        }
        if !raise && o.open.is_none() {
            // It is a repetition, or nothing came of what the client had added before the server started. Then it can ask for the same once more.
            if o.sure && o.last.is_some_and(|last| last != commit) {
                return Err(Error::InvalidTxnState);
            }
            (o.sure, o.last) = (true, Some(commit));
            return Ok(Next::Same(id));
        }
        let next = if raise { o.next(fresh) } else { id };
        Ok(Next::Change(next, Change::End { producer, next, commit, time: now }))
    }

    /// The end of the first transaction whose time is over. Its producer gets a new epoch, so nothing that it still sends can count. When it hears
    /// of that, it can go on with `begin`.
    pub fn late<'a>(&self, steady: i64, now: i64, fresh: impl FnOnce() -> i64) -> Option<Change<'a>> {
        let (_, producer) = *self.open.first().filter(|o| o.0 <= steady)?;
        Some(Change::End { producer, next: self.owners[&producer].next(fresh), commit: false, time: now })
    }

    /// When the first one runs out of time.
    pub fn deadline(&self) -> Option<i64> {
        self.open.first().map(|o| o.0).filter(|at| *at < i64::MAX)
    }

    // ---- What takes effect.

    /// Applies one of the changes that are about names. Returns the transaction that ended with it, and whether it was committed.
    pub fn apply(&mut self, change: &Change<'_>) -> Option<(Open, bool)> {
        match *change {
            Change::Doubt {} => {
                self.owners.values_mut().for_each(|o| o.doubtful = true);
                None
            }
            Change::NoOwners { ref producers } => {
                producers.iter().for_each(|producer| drop(self.take(*producer)));
                None
            }
            Change::Opened { producer, id, kept, ref slots, ref groups } => {
                let wall = self.owners.get(&producer)?.began;
                let open = self.open(producer, Now { wall, steady: 0 });
                (open.id, open.kept) = (id, kept);
                open.slots = slots.iter().map(|s| (s.0, Some(s.1..s.2))).collect();
                open.groups = groups.iter().map(|g| ((*g).into(), true)).collect();
                let places = open.places();
                self.places += places;
                self.follow(producer, id);
                None
            }
            Change::Owner { name, producer, epoch, before, timeout, two_phase, keep, time, began } => {
                let id = (producer, epoch);
                let (mut open, mut at, mut since) = (None, time, began);
                if let Some(old) = self.names.get(name).copied().and_then(|old| self.take(old)) {
                    open = old.open;
                    if keep {
                        (at, since) = (old.at, old.began);
                    }
                }
                let ended = open.take_if(|_| !keep);
                if let Some(o) = &mut open {
                    o.kept = true;
                    self.follow(producer, o.id);
                }
                let name = name.into();
                let (last, sure, doubtful, began) = (None, true, false, since);
                self.put(Owner { name, id, before, timeout, two_phase, last, sure, doubtful, open, at, began });
                ended.map(|o| (o, false))
            }
            Change::End { producer, next, commit, time } => {
                let o = self.owners.get_mut(&producer)?;
                let open = o.open.take();
                let list = if open.is_some() { &mut self.open } else { &mut self.idle };
                list.remove(&(o.at, producer));
                self.idle.insert((time, next.0));
                self.places -= open.as_ref().map_or(0, Open::places);
                open.iter().for_each(|o| _ = self.moved.remove(&o.id.0));
                if next != o.id {
                    (o.before, o.doubtful) = (o.id, false);
                }
                (o.id, o.last, o.sure, o.at) = (next, Some(commit), true, time);
                // Its epochs are used up, so it has another number.
                if next.0 != producer {
                    let o = self.owners.remove(&producer).unwrap();
                    self.names.insert(o.name.clone(), next.0);
                    self.owners.insert(next.0, o);
                }
                open.map(|o| (o, commit))
            }
            _ => None,
        }
    }

    /// Everything a start needs to know about the names, and what they have open.
    pub fn write(&self, w: &mut Writer, now: i64) {
        self.write_some(w, now, true);
        Change::Doubt {}.write(w);
        self.write_some(w, now, false);
    }

    fn write_some(&self, w: &mut Writer, now: i64, doubtful: bool) {
        for o in self.owners.values().filter(|o| o.doubtful == doubtful) {
            let ((producer, epoch), time) = (o.id, if o.open.is_some() { now } else { o.at });
            let Owner { ref name, before, timeout, two_phase, began, .. } = *o;
            let keep = false;
            Change::Owner { name, producer, epoch, before, timeout, two_phase, keep, time, began }.write(w);
            if let Some(commit) = o.last {
                Change::End { producer, next: o.id, commit, time }.write(w);
            }
            // What was added and got nothing is not known after a start anyway.
            let used = |o: &&Open| o.slots.values().any(Option::is_some) || o.groups.values().any(|g| *g);
            if let Some(open) = o.open.as_ref().filter(used) {
                let slots = open.slots.iter().filter_map(|(slot, o)| o.as_ref().map(|o| (*slot, o.start, o.end)));
                let groups = open.groups.iter().filter(|g| *g.1).map(|g| &**g.0).collect();
                Change::Opened { producer, id: open.id, kept: open.kept, slots: slots.collect(), groups }.write(w);
            }
        }
    }

    /// The server has started. Every transaction that is open gets its whole time again, because its producer could not reach anybody until now. If
    /// nobody knows whether it is still whole, it is out of time.
    pub fn wake(&mut self, steady: i64) {
        self.open.clear();
        for (producer, o) in &mut self.owners {
            o.sure = false;
            if o.open.is_some() {
                o.at = if o.doubtful { steady } else { o.ends_at(steady) };
                self.open.insert((o.at, *producer));
            }
        }
    }

    /// When the name was used last that nobody has used for longest.
    pub fn idle_since(&self) -> Option<i64> {
        self.idle.first().map(|i| i.0)
    }

    /// Some of the names that nobody has used since this time. Their producers can begin again whenever they want.
    pub fn unused<'a>(&self, since: i64) -> Option<Change<'a>> {
        let old = self.idle.iter().take_while(|(at, _)| *at < since);
        let producers: Vec<i64> = old.take(TOGETHER).map(|(_, producer)| *producer).collect();
        (!producers.is_empty()).then_some(Change::NoOwners { producers })
    }

    /// The transaction of a producer, a new one if there is none.
    fn open(&mut self, producer: i64, now: Now) -> &mut Open {
        let o = self.owners.get_mut(&producer).unwrap();
        if o.open.is_none() {
            self.idle.remove(&(o.at, producer));
            (o.at, o.began) = (o.ends_at(now.steady), now.wall);
            self.open.insert((o.at, producer));
        }
        o.open.get_or_insert_with(|| Open::new(o.id))
    }

    /// A name with this number has the transaction that `id` began.
    fn follow(&mut self, producer: i64, id: Id) {
        if id.0 != producer {
            self.moved.insert(id.0, producer);
        }
    }

    fn put(&mut self, o: Owner) {
        let list = if o.open.is_some() { &mut self.open } else { &mut self.idle };
        list.insert((o.at, o.id.0));
        self.size += weight(&o.name);
        self.places += o.open.as_ref().map_or(0, Open::places);
        self.names.insert(o.name.clone(), o.id.0);
        self.owners.insert(o.id.0, o);
    }

    fn take(&mut self, producer: i64) -> Option<Owner> {
        let o = self.owners.remove(&producer)?;
        self.names.remove(&o.name);
        self.size -= weight(&o.name);
        self.places -= o.open.as_ref().map_or(0, Open::places);
        o.open.iter().for_each(|o| _ = self.moved.remove(&o.id.0));
        let list = if o.open.is_some() { &mut self.open } else { &mut self.idle };
        list.remove(&(o.at, producer));
        Some(o)
    }

    /// Fails if parts of the state do not fit together. For tests.
    #[cfg(test)]
    fn audit(&self) {
        assert_eq!(self.names.len(), self.owners.len(), "a name without a producer");
        assert_eq!(self.open.len() + self.idle.len(), self.owners.len(), "a name that never ends");
        assert_eq!(self.owners.values().map(|o| weight(&o.name)).sum::<usize>(), self.size, "the room for names");
        let places = self.owners.values().filter_map(|o| o.open.as_ref()).map(Open::places).sum::<usize>();
        assert_eq!(places, self.places, "the room for partitions");
        let kept = self.owners.values().filter_map(|o| Some((o.open.as_ref()?.id.0, o.id.0))).filter(|k| k.0 != k.1);
        assert_eq!(kept.collect::<BTreeMap<_, _>>(), self.moved.iter().map(|m| (*m.0, *m.1)).collect(), "who decides");
        for (producer, o) in &self.owners {
            assert_eq!((o.id.0, self.names.get(&o.name)), (*producer, Some(producer)), "the number of {}", o.name);
            let list = if o.open.is_some() { &self.open } else { &self.idle };
            assert!(list.contains(&(o.at, *producer)), "{} is not where it should be", o.name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{hash::Random, protocol::wire::Reader};

    const NAMES: [&str; 3] = ["bills", "orders", "visits"];
    const SLOTS: u64 = 4;
    const TIMEOUT: i32 = 2_000;

    fn write(change: &Change<'_>) -> Vec<u8> {
        let mut w = Writer::default();
        change.write(&mut w);
        w.buf
    }

    /// What the journal holds: changes, and batches or positions with the place they went to.
    #[derive(Clone)]
    enum Entry {
        Change(Vec<u8>),
        Stored(Id, u64),
    }

    /// The last slot stands for a group.
    fn place(slot: u64) -> Place<'static> {
        if slot == SLOTS - 1 { Place::Group("app") } else { Place::Slot(slot) }
    }

    fn at(time: i64) -> Now {
        Now { wall: time, steady: time }
    }

    impl Transactions {
        fn of(&self, name: &str) -> Option<&Open> {
            self.show(name)?.2
        }
    }

    /// Every batch has one offset: its place in the journal of the story.
    fn store(all: &mut Transactions, id: Id, slot: u64, offset: i64, now: i64) {
        match place(slot) {
            Place::Group(group) => all.took_positions(id, group, at(now)),
            Place::Slot(slot) => drop(all.took(id, slot, offset..offset + 1, at(now))),
        }
    }

    /// Something that was sent in a transaction. The number says which one that was.
    #[derive(Debug, Clone, Copy)]
    struct Sent {
        id: Id,
        slot: u64,
        number: usize,
    }

    /// A program that uses one of the names. Others may use the same one, but only the last one that began may do anything.
    #[derive(Default)]
    struct Client {
        name: usize,
        /// It gets a new epoch with every end, and adds partitions with its batches.
        raise: bool,
        two_phase: bool,
        id: Option<Id>,
        /// The transaction that it works on, 0 if none, and what it added to it.
        number: usize,
        added: BTreeSet<u64>,
        /// It came back for this transaction and can only decide it.
        kept: bool,
        /// A batch got lost on the way, so it cannot commit.
        failed: bool,
        /// It has asked for this decision and heard nothing.
        asked: Option<bool>,
        late: Vec<Sent>,
    }

    struct Story {
        seed: u64,
        random: Random,
        now: i64,
        all: Transactions,
        log: Vec<Entry>,
        clients: Vec<Client>,
        /// Which client has a name.
        owner: [Option<usize>; NAMES.len()],
        /// By number: the name of the transaction, where something of it was stored, and how it ended.
        truth: Vec<(usize, BTreeSet<u64>, Option<bool>)>,
        /// Since when the names have a transaction that is open, and whether time ends it.
        since: [Option<i64>; NAMES.len()],
        /// Something of these names may have been lost with the server.
        doubt: [bool; NAMES.len()],
        seen: BTreeSet<&'static str>,
    }

    impl Drop for Story {
        fn drop(&mut self) {
            if std::thread::panicking() {
                eprintln!("The story with the seed {} went wrong after {} ms.", self.seed, self.now);
            }
        }
    }

    impl Story {
        fn new(seed: u64) -> Story {
            let clients = (0..9).map(|n| {
                let (raise, two_phase) = (n % 3 > 0, n >= 6);
                Client { name: n % NAMES.len(), raise: raise || two_phase, two_phase, ..Client::default() }
            });
            Story {
                seed,
                random: Random(seed),
                now: 0,
                all: Transactions::new(Seed(seed), 100),
                log: Vec::new(),
                clients: clients.collect(),
                owner: [None; NAMES.len()],
                truth: vec![(usize::MAX, BTreeSet::new(), None)],
                since: [None; NAMES.len()],
                doubt: [false; NAMES.len()],
                seen: BTreeSet::new(),
            }
        }

        fn chance(&mut self, of: u64) -> bool {
            self.random.below(of) == 0
        }

        /// Writes a change down and applies it. Whatever ends has to be exactly what the name had open.
        fn change(&mut self, change: &Change<'_>) {
            let bytes = write(change);
            let name = match change {
                Change::Owner { name, .. } => NAMES.iter().position(|n| n == name).unwrap(),
                Change::End { producer, .. } => {
                    let name = self.all.owners[producer].name.clone();
                    NAMES.iter().position(|n| **n == *name).unwrap()
                }
                _ => unreachable!(),
            };
            let id = |s: &Story| s.all.named(NAMES[name]).map(|o| o.id);
            let before = id(self);
            let ended = self.all.apply(&Change::read(&mut Reader::new(&bytes)).unwrap());
            self.doubt[name] &= before == id(self);
            self.log.push(Entry::Change(bytes));
            self.all.audit();
            let mut open = self.truth.iter_mut().filter(|t| t.0 == name && t.2.is_none() && !t.1.is_empty());
            let one = open.next();
            assert!(open.next().is_none(), "two transactions of {} were open", NAMES[name]);
            match (ended, one) {
                (Some((o, commit)), one) => {
                    let used = o.slots.iter().filter(|s| s.1.is_some()).map(|s| *s.0);
                    let used: BTreeSet<u64> =
                        used.chain(o.groups.values().filter(|g| **g).map(|_| SLOTS - 1)).collect();
                    let stored = one.as_ref().map(|t| t.1.clone()).unwrap_or_default();
                    assert_eq!(used, stored, "what ends is not what was stored");
                    one.into_iter().for_each(|t| t.2 = Some(commit));
                    self.since[name] = None;
                }
                (None, Some(_)) => {
                    let kept = matches!(change, Change::Owner { keep: true, .. });
                    assert!(kept, "a transaction was forgotten");
                }
                (None, None) => {}
            }
        }

        fn fresh(&mut self) -> i64 {
            1 << 52 | self.random.draw() as i64 >> 12
        }

        /// A client begins, as somebody new or after an error. The answer can get lost.
        fn begin(&mut self, n: usize) {
            let (goes_on, lost, keep, id) = (self.chance(2), self.chance(6), self.chance(2), self.fresh());
            let c = &self.clients[n];
            let was = c.id.filter(|_| goes_on);
            let wish = keep && c.two_phase && was.is_none();
            // One that may not be whole any more is not kept.
            let keep = wish && !self.doubt[c.name];
            let name = NAMES[c.name];
            let b = Begin { name, was, timeout: TIMEOUT, two_phase: c.two_phase, keep: wish };
            let mine = self.owner[c.name] == Some(n);
            let found = self.all.begin(&b, self.now, || id);
            let open = self.all.of(name).cloned();
            let other = open.is_some() && self.all.named(name).unwrap().two_phase != c.two_phase;
            let began = self.all.named(name).map(|o| o.began);
            match found {
                Err(Error::ProducerFenced) => {
                    assert!(was.is_some() && !mine, "the owner of a name cannot go on");
                    self.seen.insert("fenced");
                    let (name, raise, two_phase) = (c.name, c.raise, c.two_phase);
                    self.clients[n] = Client { name, raise, two_phase, ..Client::default() };
                }
                Err(e) => assert!(e == Error::InvalidTxnState && keep && other, "{e:?}"),
                Ok(next) => {
                    assert!(was.is_none() || mine, "somebody who lost its name goes on");
                    assert!(!(keep && other), "a transaction in two phases changed its kind");
                    let id = match &next {
                        Next::Same(id) => {
                            assert!(was.is_some());
                            self.seen.insert("told again");
                            *id
                        }
                        Next::Change(id, change) => {
                            self.change(change);
                            *id
                        }
                    };
                    assert_eq!(self.all.named(name).unwrap().id, id);
                    let c = &mut self.clients[n];
                    self.owner[c.name] = Some(n);
                    // Whoever sends nothing more forgets what it was at.
                    let late = std::mem::take(&mut c.late);
                    let (name, raise, two_phase) = (c.name, c.raise, c.two_phase);
                    let known = if lost { was } else { Some(id) };
                    *c = Client { name, raise, two_phase, id: known, late, ..Client::default() };
                    if keep && let Some(open) = open {
                        let kept = self.truth.iter().rposition(|t| t.0 == name && t.2.is_none());
                        c.number = kept.unwrap_or(0);
                        (c.kept, c.failed) = (true, false);
                        assert!(self.all.of(NAMES[name]).is_some_and(|o| o.id == open.id), "it is told who began it");
                        assert_eq!(self.all.named(NAMES[name]).map(|o| o.began), began, "it is told when it began");
                        self.seen.insert("kept");
                    }
                }
            }
        }

        fn start(&mut self, n: usize) -> usize {
            if self.clients[n].number == 0 {
                self.truth.push((self.clients[n].name, BTreeSet::new(), None));
                self.clients[n].number = self.truth.len() - 1;
            }
            self.clients[n].number
        }

        fn add(&mut self, n: usize) {
            let (slot, lost) = (self.random.below(SLOTS), self.chance(8));
            let c = &self.clients[n];
            let (Some(id), name) = (c.id, c.name) else { return };
            let ok = self.all.add(NAMES[name], id, [place(slot)], at(self.now));
            assert_eq!(ok.is_ok(), self.may(n, id), "{ok:?}");
            if ok.is_ok() {
                self.since[name].get_or_insert(self.now);
                self.start(n);
                if !lost {
                    self.clients[n].added.insert(slot);
                }
            }
        }

        /// Whether this client has the name, and the server has the epoch that it knows.
        fn may(&self, n: usize, id: Id) -> bool {
            let c = &self.clients[n];
            let now = self.all.named(NAMES[c.name]);
            self.owner[c.name] == Some(n) && !c.kept && !self.doubt[c.name] && now.is_some_and(|o| o.id == id)
        }

        fn send(&mut self, n: usize) {
            let slot = self.random.below(SLOTS);
            let c = &self.clients[n];
            let Some(id) = c.id else { return };
            if !c.raise && !c.added.contains(&slot) {
                return self.add(n);
            }
            let number = self.start(n);
            let sent = Sent { id, slot, number };
            if self.chance(8) {
                self.clients[n].late.push(sent);
                self.clients[n].failed = true;
            } else if self.deliver(n, sent).is_err() {
                self.clients[n].failed = true;
            }
        }

        /// A batch arrives. It is taken only if its sender still works on this transaction.
        fn deliver(&mut self, n: usize, s: Sent) -> Result<(), Error> {
            let c = &self.clients[n];
            let (name, raise) = (c.name, c.raise);
            // The number of the batch is what tells an old one from a new one here, see `Producers`.
            let added = self.all.of(NAMES[name]).is_some_and(|open| open.holds(place(s.slot)));
            if !raise && s.number != c.number && c.id == Some(s.id) && added {
                return Err(Error::OutOfOrderSequence);
            }
            let result = self.all.check(NAMES[name], s.id, place(s.slot), raise);
            let right = self.may(n, s.id) && s.number == c.number && c.asked.is_none();
            assert_eq!(result.is_ok(), right, "{result:?} for a batch of {:?}", s);
            if result.is_ok() {
                assert_eq!(self.truth[s.number].2, None, "a batch came after the end of its transaction");
                store(&mut self.all, s.id, s.slot, self.log.len() as i64, self.now);
                self.log.push(Entry::Stored(s.id, s.slot));
                self.truth[s.number].1.insert(s.slot);
                self.since[name].get_or_insert(self.now);
            } else if s.number != self.clients[n].number {
                self.seen.insert("too late");
            }
            result
        }

        fn end(&mut self, n: usize) {
            let (commit, lost, id) = (!self.chance(3), self.chance(5), self.fresh());
            let c = &self.clients[n];
            let Some(me) = c.id.filter(|_| c.number > 0) else { return };
            let (name, number, raise) = (c.name, c.number, c.raise);
            let commit = c.asked.unwrap_or(commit && !c.failed);
            let mine = self.owner[name] == Some(n);
            let answer = self.all.end(NAMES[name], me, commit, raise, self.now, || id);
            if let Ok(Next::Change(_, change)) = &answer {
                assert!(mine, "somebody else decides");
                self.change(change);
            }
            let (c, (_, stored, ended)) = (&self.clients[n], &self.truth[number]);
            match answer {
                Ok(Next::Same(id) | Next::Change(id, _)) => {
                    assert!(stored.is_empty() || *ended == Some(commit), "a yes that is not true");
                    if c.asked.is_some() {
                        self.seen.insert("asked twice");
                    }
                    let c = &mut self.clients[n];
                    if lost {
                        c.asked = Some(commit);
                        return;
                    }
                    // Older clients can go on with the same epoch, although a batch of theirs is still on its way.
                    (c.id, c.number, c.kept, c.failed, c.asked) = (Some(id), 0, false, false, None);
                    c.added.clear();
                    self.seen.insert(if commit { "committed" } else { "aborted" });
                }
                Err(e) => {
                    let doubt = self.doubt[name] && commit;
                    let counts = mine && commit && *ended == Some(true);
                    assert!(doubt || !counts, "a commit counts, but its producer hears {e:?}");
                    let now = self.all.named(NAMES[name]).map(|o| o.id);
                    assert!(doubt || !mine || now != Some(me), "{e:?} for the owner of the name");
                    // It begins again.
                    self.clients[n].failed = true;
                    self.seen.insert("refused");
                    self.begin(n);
                }
            }
        }

        /// Exactly those transactions end whose time is over.
        fn wait(&mut self, time: i64) {
            self.now += time;
            let late = |s: &Story, name: usize| {
                let two_phase = s.all.named(NAMES[name]).is_some_and(|o| o.two_phase);
                let over = |since| s.doubt[name] || s.now - since >= TIMEOUT as i64 && !two_phase;
                s.since[name].is_some_and(over)
            };
            let over: Vec<bool> = (0..NAMES.len()).map(|name| late(self, name)).collect();
            let open: Vec<bool> = NAMES.iter().map(|n| self.all.of(n).is_some()).collect();
            assert_eq!(self.all.deadline().is_some_and(|at| at <= self.now), over.contains(&true));
            while let id = self.fresh()
                && let Some(change) = self.all.late(self.now, self.now, || id)
            {
                self.change(&change);
                self.seen.insert("out of time");
            }
            for (name, over) in over.into_iter().enumerate() {
                assert_eq!(self.all.of(NAMES[name]).is_some(), open[name] && !over, "the time of {}", NAMES[name]);
            }
        }

        /// The server starts again. What nobody heard of can be lost.
        fn restart(&mut self) {
            let before = (self.log.len(), self.truth.clone(), self.owner);
            if self.chance(2) {
                // Somebody asks for something, and the server stops before the answer.
                let n = self.random.below(self.clients.len() as u64) as usize;
                let id = self.fresh();
                let c = &self.clients[n];
                let (name, asked) = (NAMES[c.name], c.asked.is_none() && !c.failed);
                if let (Some(me), true) = (c.id, asked && c.number > 0)
                    && let Ok(Next::Change(_, change)) = self.all.end(name, me, true, c.raise, self.now, || id)
                {
                    self.change(&change);
                    self.clients[n].asked = Some(true);
                    if self.chance(2) {
                        self.log.truncate(before.0);
                        (self.truth, self.owner) = (before.1, before.2);
                        self.seen.insert("lost with the server");
                    }
                }
            }
            let mut all = Transactions::new(Seed(self.seed), 100);
            for (offset, entry) in self.log.iter().enumerate() {
                match entry {
                    Entry::Change(bytes) => drop(all.apply(&Change::read(&mut Reader::new(bytes)).unwrap())),
                    Entry::Stored(id, slot) => store(&mut all, *id, *slot, offset as i64, 0),
                }
            }
            let lost = self.chance(2);
            if lost {
                all.apply(&Change::Doubt {});
                self.log.push(Entry::Change(write(&Change::Doubt {})));
                self.doubt = [true; NAMES.len()];
            }
            all.wake(self.now);
            all.audit();
            self.all = all;
            for (name, since) in self.since.iter_mut().enumerate() {
                *since = self.all.of(NAMES[name]).map(|_| self.now);
            }
            self.clients.iter_mut().for_each(|c| c.late.clear());
        }

        /// A start with what a snapshot holds leads to the same names.
        fn snapshot(&self) {
            let (mut w, mut again) = (Writer::default(), Transactions::new(Seed(1), 100));
            self.all.write(&mut w, self.now);
            let mut r = Reader::new(&w.buf);
            while r.left() > 0 {
                again.apply(&Change::read(&mut r).unwrap());
            }
            again.audit();
            // Places that got nothing are not in there.
            let open = |o: &Owner| {
                let mut open = o.open.clone()?;
                open.slots.retain(|_, offsets| offsets.is_some());
                open.groups.retain(|_, used| *used);
                (open.places() > 0).then_some(open)
            };
            let what =
                |o: &Owner| (o.name.clone(), o.id, o.before, o.timeout, o.two_phase, o.last, o.doubtful, open(o));
            assert_eq!(again.owners.len(), self.all.owners.len());
            self.all.owners.iter().for_each(|(id, o)| assert_eq!(what(&again.owners[id]), what(o)));
        }

        fn run(&mut self, steps: usize) {
            for _ in 0..steps {
                let n = self.random.below(self.clients.len() as u64) as usize;
                let idle = self.clients[n].id.is_none();
                match self.random.below(100) {
                    _ if self.clients[n].asked.is_some() => self.end(n),
                    _ if idle => self.begin(n),
                    0..3 => self.begin(n),
                    3..15 => self.add(n),
                    15..60 => {
                        if !self.clients[n].kept {
                            self.send(n)
                        }
                    }
                    60..75 => self.end(n),
                    75..85 => {
                        if let Some(s) = self.clients[n].late.pop() {
                            let _ = self.deliver(n, s);
                        }
                    }
                    85..97 => {
                        let time = self.random.below(300) as i64;
                        self.wait(time);
                    }
                    97..99 => self.snapshot(),
                    _ => self.restart(),
                }
            }
        }
    }

    #[test]
    fn all_of_a_transaction_counts_or_nothing() {
        let mut seen = BTreeSet::new();
        for seed in 0..2_000 {
            let mut story = Story::new(seed);
            story.run(400);
            seen.append(&mut story.seen);
        }
        let all = "aborted, asked twice, committed, fenced, kept, lost with the server, out of time, refused, told again, too late";
        assert_eq!(seen.into_iter().collect::<Vec<_>>().join(", "), all);
    }

    fn begin(all: &mut Transactions, name: &str, was: Option<Id>, number: i64, now: i64) -> Result<Id, Error> {
        if let Some(change) = all.crowded(name) {
            all.apply(&change);
        }
        let next = all.begin(&Begin { name, was, timeout: TIMEOUT, ..Begin::default() }, now, || number)?;
        if let Next::Change(_, change) = &next {
            all.apply(change);
        }
        all.audit();
        let (Next::Same(id) | Next::Change(id, _)) = next;
        Ok(id)
    }

    fn end(all: &mut Transactions, name: &str, id: Id, commit: bool, raise: bool) -> Result<Id, Error> {
        let next = all.end(name, id, commit, raise, 0, || 77)?;
        if let Next::Change(_, change) = &next {
            all.apply(change);
        }
        all.audit();
        let (Next::Same(id) | Next::Change(id, _)) = next;
        Ok(id)
    }

    /// The highest epoch is never given out, whether a client begins again or decides. Whoever did not hear of its new number is told again.
    #[test]
    fn a_name_gets_another_number_when_its_epochs_are_used_up() {
        for raise in [false, true] {
            let mut all = Transactions::new(Seed(1), 10);
            let mut id = begin(&mut all, "a", None, 5, 0).unwrap();
            while id.1 < LAST {
                id = begin(&mut all, "a", Some(id), 6, 0).unwrap();
                assert_eq!(id.0, 5);
            }
            let next = if raise { end(&mut all, "a", id, true, true) } else { begin(&mut all, "a", Some(id), 77, 0) };
            assert_eq!(next, Ok((77, 0)));
            let again = if raise { end(&mut all, "a", id, true, true) } else { begin(&mut all, "a", Some(id), 78, 0) };
            assert_eq!(again, Ok((77, 0)));
            assert_eq!(all.check("a", id, Place::Slot(1), true), Err(Error::InvalidProducerIdMapping));
            assert_eq!(all.check("a", (77, 0), Place::Slot(1), true), Ok(()));
            // Nobody else uses the number of a name.
            begin(&mut all, "b", None, 99, 0).unwrap();
            assert_eq!(all.check("b", (77, 0), Place::Slot(1), true), Err(Error::InvalidProducerIdMapping));
        }
    }

    /// The batches of a kept transaction still say who began it, also when the name has another number since.
    #[test]
    fn a_kept_transaction_is_found_by_who_began_it() {
        for (end_by_tool, restart) in [(false, false), (true, false), (false, true), (true, true)] {
            let mut all = Transactions::new(Seed(1), 10);
            let mut id = begin(&mut all, "a", None, 5, 0).unwrap();
            while id.1 < LAST {
                id = begin(&mut all, "a", Some(id), 6, 0).unwrap();
            }
            store(&mut all, id, 1, 30, 0);
            // Two programs come back for it, one after the other.
            for (number, next) in [(77, (77, 0)), (78, (77, 1))] {
                let b = Begin { name: "a", timeout: TIMEOUT, keep: true, ..Begin::default() };
                let Ok(Next::Change(new, change)) = all.begin(&b, 0, || number) else { panic!("nothing changes") };
                all.apply(&change);
                all.audit();
                assert_eq!((new, all.of("a").unwrap().id), (next, id));
            }
            if restart {
                let mut w = Writer::default();
                all.write(&mut w, 0);
                let mut r = Reader::new(&w.buf);
                all = Transactions::new(Seed(1), 10);
                while r.left() > 0 {
                    all.apply(&Change::read(&mut r).unwrap());
                }
                all.wake(0);
                all.audit();
            }
            assert_eq!((all.in_slot(5, 1).1, all.in_slot(5, 2).1), (Some(30), None));
            // The tools name it too, or nobody would find the name by what is in the partition.
            assert_eq!((all.show("a").unwrap().0.id, all.after("", 9)[0].id), (id, id));
            if end_by_tool {
                assert_eq!(all.abort((5, 0), 1, 0, || 79), Err(Error::InvalidProducerEpoch));
                let change = all.abort(id, 1, 0, || 79).unwrap().unwrap();
                assert!(all.apply(&change).is_some_and(|(open, commit)| open.id == id && !commit));
            } else {
                assert_eq!(end(&mut all, "a", (77, 1), true, true), Ok((77, 2)));
            }
            all.audit();
            assert_eq!((all.in_slot(5, 1).1, all.named("a").unwrap().id), (None, (77, 2)));
        }
    }

    #[test]
    fn a_decision_cannot_be_turned_around() {
        let mut all = Transactions::new(Seed(1), 10);
        let mut id = begin(&mut all, "a", None, 5, 0).unwrap();
        for (commit, wrong) in [(true, Error::InvalidTxnState), (false, Error::ProducerFenced)] {
            store(&mut all, id, 1, 0, 0);
            let next = end(&mut all, "a", id, commit, true).unwrap();
            assert_eq!(end(&mut all, "a", id, !commit, true), Err(wrong));
            assert_eq!(end(&mut all, "a", id, commit, true), Ok(next));
            id = next;
        }
        // An older client keeps its epoch.
        for commit in [true, false] {
            store(&mut all, id, 1, 0, 0);
            assert_eq!(end(&mut all, "a", id, commit, false), Ok(id));
            assert_eq!(end(&mut all, "a", id, !commit, false), Err(Error::InvalidTxnState));
            assert_eq!(end(&mut all, "a", id, commit, false), Ok(id));
        }
        // After a start of the server it can have added something that nobody knows of.
        all.wake(0);
        for _ in 0..2 {
            assert_eq!(end(&mut all, "a", id, true, false), Ok(id));
        }
        assert_eq!(end(&mut all, "a", id, false, false), Err(Error::InvalidTxnState));
        assert_eq!(all.check("a", id, Place::Slot(1), false), Err(Error::InvalidTxnState));
        assert_eq!(end(&mut all, "b", id, true, true), Err(Error::InvalidProducerIdMapping));
    }

    /// Names come and go, but none with a transaction goes, however many come.
    #[test]
    fn names_that_nobody_uses_are_forgotten() {
        let mut all = Transactions::new(Seed(1), 3);
        let busy = begin(&mut all, "busy", None, 1, 0).unwrap();
        store(&mut all, busy, 1, 0, 0);
        for n in 2..50 {
            begin(&mut all, &format!("name-{n}"), None, n, n).unwrap();
            assert!(all.owners.len() <= 3 && all.of("busy").is_some());
        }
        let others = ["name-48", "name-49"].map(|name| all.named(name).unwrap().id);
        assert_eq!(all.unused(48), None);
        let old = all.unused(49).unwrap();
        all.apply(&old);
        all.audit();
        assert!(all.named("name-48").is_none() && all.named("name-49").is_some());
        assert_eq!(all.check("name-48", others[0], Place::Slot(1), true), Err(Error::InvalidProducerIdMapping));
        // Somebody whose name was forgotten begins with another number.
        assert_eq!(begin(&mut all, "name-48", Some(others[0]), 60, 0), Ok((60, 0)));
        store(&mut all, (60, 0), 1, 0, 0);
        store(&mut all, others[1], 1, 0, 0);
        assert_eq!(begin(&mut all, "one more", None, 61, 0), Err(Error::ConcurrentTransactions));
        end(&mut all, "busy", busy, true, true).unwrap();
        assert_eq!(begin(&mut all, "one more", None, 61, 0), Ok((61, 0)));
        assert!(all.named("busy").is_none());
        // A very long name needs the room of several, and none goes for one that does not fit anyway.
        let mut all = Transactions::new(Seed(1), 6);
        for n in 0..6 {
            begin(&mut all, &format!("name-{n}"), None, n, n).unwrap();
        }
        begin(&mut all, &"x".repeat(1000), None, 100, 0).unwrap();
        assert_eq!((all.owners.len(), all.named("name-3").is_none(), all.named("name-4").is_some()), (3, true, true));
        assert_eq!(begin(&mut all, &"y".repeat(2000), None, 101, 0), Err(Error::ConcurrentTransactions));
        assert_eq!(all.owners.len(), 3);
    }

    /// Whoever adds partitions without end is told to wait, and everybody else goes on with what they have.
    #[test]
    fn open_transactions_can_only_have_so_many_partitions() {
        let mut all = Transactions::new(Seed(1), 2);
        let (a, b) = (begin(&mut all, "a", None, 1, 0).unwrap(), begin(&mut all, "b", None, 2, 0).unwrap());
        store(&mut all, b, 1, 0, 0);
        all.add("a", a, (0..PLACES as u64 * 2).map(Place::Slot), at(0)).unwrap();
        all.audit();
        assert_eq!(all.add("b", b, [Place::Slot(2)], at(0)), Err(Error::ConcurrentTransactions));
        assert_eq!(all.check("b", b, Place::Slot(2), true), Err(Error::ConcurrentTransactions));
        assert_eq!(all.check("b", b, Place::Slot(1), false), Ok(()));
        end(&mut all, "a", a, false, true).unwrap();
        assert_eq!(all.check("b", b, Place::Slot(2), true), Ok(()));
    }

    /// If a power cut takes an epoch back, nobody else gets the same one.
    #[test]
    fn an_epoch_that_may_be_lost_is_not_given_out_again() {
        for raise in [false, true] {
            let mut all = Transactions::new(Seed(1), 10);
            let id = begin(&mut all, "a", None, 5, 0).unwrap();
            store(&mut all, id, 1, 0, 0);
            all.apply(&Change::Doubt {});
            all.wake(0);
            // Some of its batches can be gone.
            assert_eq!(all.check("a", id, Place::Slot(1), true), Err(Error::ProducerFenced));
            assert_eq!(end(&mut all, "a", id, true, raise), Err(Error::ProducerFenced));
            assert_eq!(all.deadline(), Some(0));
            let next = if raise { end(&mut all, "a", id, false, true) } else { begin(&mut all, "a", Some(id), 77, 0) };
            assert_eq!(next, Ok((77, 0)));
            assert_eq!(begin(&mut all, "a", None, 78, 0), Ok((77, 1)));
        }
    }
}
