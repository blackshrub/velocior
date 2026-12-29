//! What everybody may know about topics.
//!
//! The home decides about topics. Once a change is safe it appears here, so nothing that can be read here is ever taken back. All threads read
//! it without asking a cell.
use super::{Now, access::Rules, configs::Limits, quota};
use crate::{
    hash::{Map, Seed},
    protocol::{error::Error, wire::Uuid},
};
use std::{
    collections::BTreeMap,
    hash::BuildHasher,
    ops::Bound::{Excluded, Unbounded},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{
            AtomicBool, AtomicU32, AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
};

/// The longest name of a topic.
pub const NAME: usize = 249;

/// The names and values that somebody has set.
pub type Configs = Vec<(String, String)>;

/// A topic as it was at one moment. A change makes a new one.
#[derive(Debug)]
pub struct Topic {
    pub id: Uuid,
    pub name: Arc<str>,
    pub limits: Limits,
    /// How many partitions it has, and where they are: from this one on, in the slots from this one on.
    count: u32,
    runs: Vec<(u32, u64)>,
    /// Another one has taken its place, or the topic is gone.
    old: AtomicBool,
}

impl AsRef<Topic> for Topic {
    fn as_ref(&self) -> &Topic {
        self
    }
}

impl Topic {
    pub fn new(id: Uuid, name: &str, limits: Limits, first: u64, count: u32) -> Topic {
        Topic { id, name: name.into(), limits, count, runs: vec![(0, first)], old: AtomicBool::new(false) }
    }

    pub fn is_old(&self) -> bool {
        self.old.load(Acquire)
    }

    pub fn count(&self) -> u32 {
        self.count
    }

    pub fn slot(&self, partition: i32) -> Option<u64> {
        let p = u32::try_from(partition).ok().filter(|p| *p < self.count)?;
        let (from, slot) = self.runs[self.runs.partition_point(|r| r.0 <= p) - 1];
        Some(slot + (p - from) as u64)
    }

    /// Partitions that lie next to each other: the slot of the first one, and how many there are.
    pub fn runs(&self) -> impl Iterator<Item = (u64, u32)> {
        let ends = self.runs.iter().skip(1).map(|r| r.0).chain([self.count]);
        self.runs.iter().zip(ends).map(|(r, end)| (r.1, end - r.0))
    }

    /// The partitions that lie together with the one in this slot: their slots, and the number of the first one.
    pub fn run(&self, slot: u64) -> Option<(std::ops::Range<u64>, i32)> {
        let mut from = 0;
        self.runs().find_map(|(first, count)| {
            let (run, number) = (first..first + count as u64, from);
            from += count as i32;
            run.contains(&slot).then_some((run, number))
        })
    }

    pub fn slots(&self) -> impl Iterator<Item = u64> {
        self.runs().flat_map(|(first, count)| first..first + count as u64)
    }

    /// The same topic with more partitions.
    pub fn grown(&self, first: u64, count: u32) -> Topic {
        let mut runs = self.runs.clone();
        let last = self.runs().last().unwrap();
        if last.0 + last.1 as u64 != first {
            runs.push((self.count, first));
        }
        Topic { count: self.count + count, runs, ..self.with(self.limits) }
    }

    /// The same topic with other settings.
    pub fn with(&self, limits: Limits) -> Topic {
        let (name, runs) = (self.name.clone(), self.runs.clone());
        Topic { id: self.id, name, limits, count: self.count, runs, old: AtomicBool::new(false) }
    }
}

/// A topic, and what was set for it. Few need the second part, and those who keep a topic should not keep it too.
pub type Entry = (Arc<Topic>, Arc<Configs>);

struct Tables {
    names: BTreeMap<Arc<str>, Entry>,
    ids: Map<Uuid, Arc<str>>,
    /// Partitions of all topics.
    partitions: usize,
}

pub struct Directory {
    pub(crate) group_settings: RwLock<super::group_settings::View>,
    message_limit: AtomicU32,
    tables: RwLock<Tables>,
    /// So many changes are on disk with everything before them, counted from the start of the server.
    safe: AtomicU64,
    /// Who may do what.
    rules: Shown<Rules>,
    /// How much clients may send and read, and how much of that they have used.
    limits: Shown<quota::Limits>,
    meters: Mutex<quota::Meters>,
}

/// Something that the core changes now and then, and its version.
#[derive(Default)]
struct Shown<T> {
    now: RwLock<Arc<T>>,
    version: AtomicU64,
}

impl<T> Shown<T> {
    fn set(&self, new: Arc<T>, version: u64) {
        *self.now.write().unwrap() = new;
        self.version.store(version, Release);
    }

    /// Replaces what a thread has with what counts now. If that is the same, this touches nothing that others change.
    fn renew(&self, mine: &mut Arc<T>, version: u64) {
        if version != self.version.load(Acquire) {
            *mine = self.now.read().unwrap().clone();
        }
    }
}

impl Directory {
    pub fn new(seed: Seed) -> Directory {
        let tables = Tables { names: BTreeMap::new(), ids: Map::with_hasher(seed), partitions: 0 };
        let (tables, safe) = (RwLock::new(tables), AtomicU64::new(0));
        Directory {
            group_settings: Default::default(),
            message_limit: AtomicU32::new(super::configs::MESSAGE_DEFAULT.parse().unwrap()),
            tables,
            safe,
            rules: Default::default(),
            limits: Default::default(),
            meters: Default::default(),
        }
    }

    pub(super) fn set_message_limit(&self, limit: u32) {
        self.message_limit.store(limit, Release);
    }

    pub(crate) fn message_limit(&self) -> u32 {
        self.message_limit.load(Acquire)
    }

    /// A topic is new, or has changed.
    pub(super) fn put(&self, (topic, configs): Entry) {
        let mut t = self.tables.write().unwrap();
        t.partitions += topic.count as usize;
        t.ids.insert(topic.id, topic.name.clone());
        if let Some(before) = t.names.insert(topic.name.clone(), (topic, configs)) {
            t.partitions -= before.0.count as usize;
            before.0.old.store(true, Release);
        }
    }

    pub(super) fn remove(&self, id: Uuid) {
        let mut t = self.tables.write().unwrap();
        let Some((topic, _)) = t.ids.remove(&id).and_then(|name| t.names.remove(&name)) else { return };
        t.partitions -= topic.count as usize;
        topic.old.store(true, Release);
    }

    pub fn entry(&self, name: &str, id: Uuid) -> Result<Entry, Error> {
        let t = self.tables.read().unwrap();
        if id != Uuid::ZERO {
            t.ids.get(&id).and_then(|name| t.names.get(name)).cloned().ok_or(Error::UnknownTopicId)
        } else {
            t.names.get(name).cloned().ok_or(Error::UnknownTopicOrPartition)
        }
    }

    /// Newer requests name a topic by its id, older ones by its name.
    pub fn find(&self, name: &str, id: Uuid) -> Result<Arc<Topic>, Error> {
        self.entry(name, id).map(|e| e.0)
    }

    /// Topics in the order of their names, after this one. Nobody has to wait while a long list is read in parts.
    pub fn after(&self, name: &str, most: usize) -> Vec<Arc<Topic>> {
        let t = self.tables.read().unwrap();
        t.names.range::<str, _>((Excluded(name), Unbounded)).take(most).map(|e| e.1.0.clone()).collect()
    }

    pub(super) fn set_rules(&self, rules: Arc<Rules>) {
        let version = rules.version();
        self.rules.set(rules, version);
    }

    /// Replaces the rules that a thread has with those that count now.
    pub fn renew(&self, rules: &mut Arc<Rules>) {
        let version = rules.version();
        self.rules.renew(rules, version);
    }

    pub(super) fn set_limits(&self, limits: Arc<quota::Limits>) {
        let version = limits.version();
        self.limits.set(limits, version);
    }

    /// The same for the limits of clients.
    pub fn renew_limits(&self, limits: &mut Arc<quota::Limits>) {
        let version = limits.version();
        self.limits.renew(limits, version);
    }

    /// The meter that all share for whom a limit counts together.
    pub fn meter(&self, what: quota::What, key: quota::Key, rate: f64, now: Now) -> Arc<Mutex<quota::Meter>> {
        self.meters.lock().unwrap().get(what, key, rate, now.steady as u64)
    }

    pub(super) fn set_safe(&self, changes: u64) {
        self.safe.store(changes, Relaxed)
    }

    /// How far the journal has come: so many changes since the start of the server are safe.
    pub fn safe(&self) -> u64 {
        self.safe.load(Relaxed)
    }

    /// How many topics and partitions there are.
    pub fn count(&self) -> usize {
        let t = self.tables.read().unwrap();
        t.names.len() + t.partitions
    }
}

/// How many topics a thread remembers. Each has two places where it can be.
const PLACES: usize = 1024;

/// The topics that a thread has used lately. To look here touches nothing that other threads change.
pub struct Lately {
    directory: Arc<Directory>,
    seed: Seed,
    places: Vec<Option<Arc<Topic>>>,
}

impl Lately {
    pub fn new(directory: Arc<Directory>, seed: Seed) -> Lately {
        Lately { directory, seed, places: vec![None; PLACES] }
    }

    pub fn find(&mut self, name: &str, id: Uuid) -> Result<&Arc<Topic>, Error> {
        let by_id = id != Uuid::ZERO;
        if !by_id && name.len() > NAME {
            return Err(Error::UnknownTopicOrPartition);
        }
        let hash = if by_id { self.seed.hash_one(id) } else { self.seed.hash_one(name) };
        let first = hash as usize % PLACES;
        let is = |t: &Arc<Topic>| !t.is_old() && if by_id { t.id == id } else { *t.name == *name };
        let known = [first, first ^ 1].into_iter().find(|i| self.places[*i].as_ref().is_some_and(is));
        let i = match known {
            Some(i) => i,
            None => {
                let new = self.directory.find(name, id)?;
                self.places[first ^ 1] = self.places[first].take().filter(|t| !t.is_old());
                self.places[first] = Some(new);
                first
            }
        };
        Ok(self.places[i].as_ref().unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(id: u8, name: &str, first: u64, count: u32) -> Entry {
        (Arc::new(Topic::new(Uuid([id; 16]), name, Limits::new(&[]), first, count)), Arc::default())
    }

    #[test]
    fn partitions_keep_their_slots_when_a_topic_grows() {
        let t = topic(1, "a", 10, 3).0.grown(13, 2).grown(40, 4).grown(44, 1);
        assert_eq!(t.runs().collect::<Vec<_>>(), [(10, 5), (40, 5)]);
        let slots: Vec<_> = (-1..11).map(|p| t.slot(p)).collect();
        let there = (10..15).chain(40..45).map(Some);
        assert!([None].into_iter().chain(there).chain([None]).eq(slots.iter().copied()));
        assert!(t.slots().eq((10..15).chain(40..45)));
        assert_eq!(t.count(), 10);
    }

    #[test]
    fn a_thread_never_goes_on_with_an_old_topic() {
        let all = Arc::new(Directory::new(Seed(1)));
        let mut mine = Lately::new(all.clone(), Seed(2));
        let (a, name, id) = (topic(1, "a", 0, 1), "a", Uuid([1; 16]));
        assert_eq!(mine.find(name, Uuid::ZERO).unwrap_err(), Error::UnknownTopicOrPartition);
        all.put(a.clone());
        assert_eq!(mine.find(name, Uuid::ZERO).unwrap().count(), 1);
        assert_eq!(mine.find("", id).unwrap().count(), 1);
        all.put((Arc::new(a.0.grown(5, 1)), a.1));
        assert_eq!(mine.find(name, Uuid::ZERO).unwrap().count(), 2);
        assert_eq!(mine.find("", id).unwrap().slot(1), Some(5));
        assert_eq!(all.count(), 3);
        all.remove(id);
        assert_eq!(mine.find("", id).unwrap_err(), Error::UnknownTopicId);
        // One with the same name is another topic.
        all.put(topic(2, "a", 9, 1));
        assert_eq!(mine.find(name, Uuid::ZERO).unwrap().slot(0), Some(9));
        assert_eq!(mine.find("", id).unwrap_err(), Error::UnknownTopicId);
        // Far more topics than places.
        (0..5000).for_each(|n| {
            all.put((
                Arc::new(Topic::new(Uuid((n + 7u128).to_be_bytes()), &format!("t{n}"), Limits::new(&[]), n as u64, 1)),
                Arc::default(),
            ))
        });
        (0..10_000).for_each(|n| {
            assert_eq!(mine.find(&format!("t{}", n * 7 % 5000), Uuid::ZERO).unwrap().slot(0), Some(n * 7 % 5000))
        });
        let names: Vec<_> = std::iter::successors(Some(all.after("", 700)), |l| Some(all.after(&l.last()?.name, 700)))
            .flat_map(|l| l.into_iter())
            .collect();
        assert!(names.len() == 5001 && names.is_sorted_by(|a, b| a.name < b.name));
    }
}
