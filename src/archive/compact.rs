//! Compaction: a topic that wants it keeps the newest record of every key, and nobody needs the others any more.
//!
//! A segment holds the records of all partitions, so it would have to be written again for all of them whenever one wants to be compacted. Therefore
//! compacted records have files of their own, the *sides*. They look like segments, but everything in them is in the order of partitions and offsets,
//! over all files. Up to some offset the records of a compacted partition are there, and from there on in the segments. For those, everything
//! before that offset counts as deleted, so it goes like all other old records.
//!
//! The *list* names the files that count. It is written anew after every step and gets its name in one moment. So any number of files takes the
//! place of any others at once, also if there is a power cut.
//!
//! A step reads the records that came since the last one, remembers for each key which offset is the newest, and writes the files again without the
//! records that are older. A small partition lies in one file together with others, and one step takes many of those. A large one has files of its own.
//! It needs many steps, and each of them leaves something behind that is right. So nobody else waits for long, and nothing is lost in between.
use super::*;
use crate::hash::Seed;
use std::{
    cell::Cell,
    collections::{HashMap, btree_map::Entry},
    hash::{BuildHasher, BuildHasherDefault, Hasher},
    sync::atomic::Ordering::Relaxed,
};

/// The number of a side has this bit.
pub const SIDE: u64 = 1 << 63;
/// How the list begins: `VLCRSIDE`, and the format.
const LIST: u64 = 0x4544_4953_5243_4c56;
const FORMAT: u64 = 1;

/// What the topic of a partition wants.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Want {
    pub slot: u64,
    /// From this share of new records on, it is worth writing the old ones again.
    pub ratio: f64,
    /// Records from this time on stay as they are.
    pub young: i64,
    /// Records before this time do not wait for others.
    pub old: i64,
    /// From this offset on, records can belong to a transaction that is not decided yet. They stay as they are.
    pub stable: i64,
    /// How long the mark of a deleted key stays, in milliseconds.
    pub marks: i64,
}

/// A file with compacted records.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[repr(C)]
pub(super) struct Side {
    pub id: u64,
    /// The first partition in it, and where its records begin.
    slot: u64,
    base: i64,
    /// The last one, and where they end.
    last: u64,
    end: i64,
    /// The bytes of its records, and of everything else.
    bytes: u64,
    index: u64,
    max_time: i64,
}

impl Side {
    fn size(&self) -> u64 {
        self.bytes + self.index
    }

    /// Nobody else has anything in it.
    fn is_own(&self) -> bool {
        self.slot == self.last
    }
}

/// How far a partition is compacted.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[repr(C)]
pub(super) struct Part {
    slot: u64,
    /// The records before this offset are in the sides.
    pub end: i64,
    /// So many bytes the partition had ever got up to there, and so many of them are in the sides.
    bytes: i64,
    live: i64,
    /// From this time on the mark of a deleted key can go.
    marks: i64,
}

impl Plain for Side {}
impl Plain for Part {}
impl Plain for i64 {}

/// The sides there are, in the order of their records, and the partitions in them.
#[derive(Debug, Clone, PartialEq, Default)]
pub(super) struct Sides {
    pub files: Vec<Side>,
    parts: Vec<Part>,
    /// The number of the next file.
    next: u64,
}

impl Sides {
    fn part(&self, slot: u64) -> Option<&Part> {
        self.parts.binary_search_by_key(&slot, |p| p.slot).ok().map(|i| &self.parts[i])
    }

    /// Where the records of a partition begin that are not in the sides.
    pub fn end(&self, slot: u64) -> i64 {
        self.part(slot).map_or(0, |p| p.end)
    }

    /// The files that a partition from this offset on can be in.
    fn place(&self, slot: u64, offset: i64) -> Range<usize> {
        let from = self.files.partition_point(|f| (f.last, f.end) <= (slot, offset));
        from..self.files.partition_point(|f| f.slot <= slot).max(from)
    }

    pub fn of(&self, slot: u64, offset: i64) -> &[Side] {
        if self.files.is_empty() { &[] } else { &self.files[self.place(slot, offset)] }
    }

    /// Whether nobody else has anything in the files of this partition.
    fn is_alone(&self, slot: u64) -> bool {
        self.files[self.place(slot, i64::MIN)].iter().all(Side::is_own)
    }

    pub fn size(&self) -> u64 {
        self.files.iter().map(Side::size).sum()
    }

    fn write(&self, cluster: Uuid) -> Vec<u8> {
        let mut b = raw(&[LIST, FORMAT, self.next, self.files.len() as u64, self.parts.len() as u64]).to_vec();
        [&cluster.0[..], raw(&self.files), raw(&self.parts)].into_iter().for_each(|x| b.extend_from_slice(x));
        b.extend_from_slice(&(crc32c::crc32c(&b) as u64).to_le_bytes());
        b
    }

    fn read(b: &[u8], cluster: Uuid) -> io::Result<Sides> {
        let kind = io::ErrorKind::InvalidData;
        let bad = || io::Error::new(kind, "the list of compacted records is damaged");
        let (b, crc) = b.split_last_chunk::<8>().ok_or_else(bad)?;
        if u64::from_le_bytes(*crc) != crc32c::crc32c(b) as u64 {
            return Err(bad());
        }
        let (head, rest) = b.split_at_checked(5 * 8).ok_or_else(bad)?;
        let [LIST, format, next, files, parts] = cooked::<u64>(head)[..] else { return Err(bad()) };
        if format != FORMAT {
            let why = "a later version wrote the list of compacted records";
            return Err(io::Error::new(io::ErrorKind::Unsupported, why));
        }
        let (whose, rest) = rest.split_first_chunk::<16>().ok_or_else(bad)?;
        if *whose != cluster.0 {
            let why = format!("the list of compacted records belongs to another cluster, {}", Uuid(*whose));
            return Err(io::Error::new(io::ErrorKind::Unsupported, why));
        }
        let long = files.checked_mul(size_of::<Side>() as u64).ok_or_else(bad)?;
        let (files, rest) = rest.split_at_checked(long as usize).ok_or_else(bad)?;
        if parts.checked_mul(size_of::<Part>() as u64) != Some(rest.len() as u64) {
            return Err(bad());
        }
        Ok(Sides { files: cooked(files), parts: cooked(rest), next })
    }

    /// The same with other files in the place of some, and with the new state of some partitions. One without a state is gone.
    fn with(&self, old: &[u64], new: Vec<Side>, parts: &BTreeMap<u64, Option<Part>>, next: u64) -> Sides {
        let old: BTreeSet<u64> = old.iter().copied().collect();
        let mut files: Vec<Side> = self.files.iter().filter(|f| !old.contains(&f.id)).copied().chain(new).collect();
        files.sort_unstable_by_key(|f| (f.slot, f.base));
        let mut all: Vec<Part> = self.parts.iter().filter(|p| !parts.contains_key(&p.slot)).copied().collect();
        all.extend(parts.values().flatten());
        all.sort_unstable_by_key(|p| p.slot);
        Sides { files, parts: all, next }
    }
}

/// The numbers of the keys are as good as random already.
#[derive(Default)]
pub struct Same(u64);

impl Hasher for Same {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("the numbers of keys come as numbers")
    }

    fn write_u64(&mut self, n: u64) {
        self.0 ^= n;
    }
}

/// One entry per run of a versioned topic. Runs are sorted and never overlap.
#[derive(Default)]
pub(crate) struct Orders {
    pub ranges: Vec<(Range<u64>, Order)>,
    /// Partition ends when the core asked for this cleanup, including records still in the journal.
    pub ends: Vec<(u64, i64)>,
}

impl Orders {
    fn get(&self, slot: u64) -> Option<&Order> {
        let i = self.ranges.partition_point(|(range, _)| range.end <= slot);
        self.ranges.get(i).filter(|(range, _)| range.contains(&slot)).map(|(_, order)| order)
    }
}

/// Absence means offset order. Pin this choice when the pass starts, including every turn of a huge batch.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Order {
    Timestamp,
    Header(Arc<str>),
}

impl Order {
    fn header(&self) -> Option<&[u8]> {
        match self {
            Self::Header(name) => Some(name.as_bytes()),
            Self::Timestamp => None,
        }
    }

    fn rank(&self, k: &batch::Keyed, header: Option<i64>) -> (Option<i64>, i64) {
        let version = match self {
            Self::Timestamp => Some(k.time),
            Self::Header(_) => header,
        };
        (version, k.offset)
    }
}

type KeyIndex = HashMap<(u64, u64), i64, BuildHasherDefault<Same>>;

enum Scratch {
    Offsets(Vec<((u64, u64), i64)>),
    Versions(Box<Versions>),
}

impl Default for Scratch {
    fn default() -> Self {
        Self::Offsets(Vec::new())
    }
}

/// Once all the records through this point have been compared, marks due by this time can go.
/// A restart can safely forget it. The next cleanup will wait for at least as many records.
#[derive(Clone, Copy)]
struct Expiry {
    end: i64,
    time: i64,
}

struct Versions {
    order: Order,
    expiry: Option<Expiry>,
    winners: Vec<Winner>,
    // Positions in a huge batch, across all turns. Sparse offsets cannot enlarge this bitmap.
    lost: Vec<Cell<u64>>,
}

struct Winner {
    rank: (Option<i64>, i64),
    position: usize,
    lost: Cell<bool>,
}

impl Versions {
    fn discard(lost: &[Cell<u64>], pos: usize) {
        if let Some(bits) = lost.get(pos / 64) {
            bits.set(bits.get() | (1 << (pos % 64)));
        }
    }

    fn learn(
        &mut self,
        all: &mut KeyIndex,
        huge: Option<&Huge>,
        bytes: &[u8],
        most: usize,
        opened: &mut u64,
    ) -> Option<usize> {
        // Validate the entire batch before any of its records can displace a previous winner.
        let (mut count, mut records) = (0, 0usize);
        batch::read_keys(bytes, false, opened, |k| {
            count += k.key.is_some() as usize;
            records += 1;
            true
        })
        .ok()?;
        if huge.is_some() {
            self.lost.resize_with(records.div_ceil(64), Cell::default);
        } else if all.len() + count > most {
            return Some(count);
        }
        let header = self.order.header();
        let _ = batch::read_versions(bytes, true, opened, header, |k, version, position| {
            let Some(key) = k.key.map(halves) else { return true };
            if huge.is_some_and(|h| h.seed.hash_one(key.1) % h.turns != h.turn) {
                return true;
            }
            let rank = self.order.rank(&k, version);
            let index = *all.entry(key).or_insert(self.winners.len() as i64) as usize;
            let winner = Winner { rank, position, lost: Cell::new(false) };
            if index == self.winners.len() {
                self.winners.push(winner);
            } else if rank > self.winners[index].rank {
                Self::discard(&self.lost, self.winners[index].position);
                self.winners[index] = winner;
            } else {
                Self::discard(&self.lost, position);
            }
            true
        });
        None
    }
}

/// What a pass knows about the new records.
#[derive(Default)]
struct Keys {
    /// Offset of the newest record, or index of its entry in Versions.
    all: KeyIndex,
    some: Scratch,
    huge: Option<Huge>,
    /// What was aborted. It is nobody's newest record: otherwise it would remove one that counts.
    gone: Option<Shared>,
}

/// One batch can have more keys than fit into memory. Then it is the only one of its pass, and its keys have their turns: in each of them, one part of the
/// keys is in memory, and the older records with these keys go. What remains of the batch itself is known after the last turn.
struct Huge {
    turn: u64,
    turns: u64,
    /// Nobody can choose keys that all have the same turn.
    seed: Seed,
    base: i64,
    /// One bit for each of its records: there is a newer one with the same key.
    old: Vec<u64>,
}

impl Huge {
    fn is_old(&self, offset: i64) -> bool {
        let place = (offset - self.base) as usize;
        self.old.get(place / 64).is_some_and(|bits| bits >> (place % 64) & 1 == 1)
    }

    fn set_old(&mut self, offset: i64) {
        let place = (offset - self.base) as usize;
        if self.old.len() <= place / 64 {
            self.old.resize(place / 64 + 1, 0);
        }
        self.old[place / 64] |= 1 << (place % 64);
    }
}

/// A batch with more records than this is read twice, so that its keys do not take memory twice.
const MANY: usize = 1 << 16;

fn halves(key: u128) -> (u64, u64) {
    (key as u64, (key >> 64) as u64)
}

impl Keys {
    fn new(order: Option<&Order>, expiry: Option<Expiry>, gone: Option<&Shared>) -> Self {
        let gone = gone.cloned();
        let Some(order) = order else { return Self { gone, ..Self::default() } };
        let versions = Versions { order: order.clone(), expiry, winners: Vec::new(), lost: Vec::new() };
        Self { some: Scratch::Versions(Box::new(versions)), gone, ..Self::default() }
    }

    /// Whether a batch has no records for anybody.
    fn is_empty(&self, b: &Batch) -> bool {
        b.is_empty() || self.gone.as_ref().is_some_and(|gone| gone.look().has(b))
    }

    fn header(&self) -> Option<&[u8]> {
        match &self.some {
            Scratch::Offsets(_) => None,
            Scratch::Versions(v) => v.order.header(),
        }
    }

    fn limit(&self, most: usize) -> usize {
        match self.some {
            Scratch::Offsets(_) => most,
            Scratch::Versions(_) => (most / 3).max(1),
        }
    }

    /// Remembers all keys of a batch. If something in it cannot be read, a consumer may get none of its records, so older ones with these keys stay.
    /// With more than `most` keys it remembers none of them, and returns how many there may be in this batch.
    fn learn(&mut self, bytes: &[u8], most: usize, opened: &mut u64) -> Option<usize> {
        let Keys { all, some, huge, .. } = self;
        let some = match some {
            Scratch::Offsets(some) => some,
            Scratch::Versions(v) => return v.learn(all, huge.as_ref(), bytes, most, opened),
        };
        if let Some(h) = huge {
            let _ = batch::read_keys(bytes, true, opened, |k| {
                let Some(key) = k.key.map(halves).filter(|key| h.seed.hash_one(key.1) % h.turns == h.turn) else {
                    return true;
                };
                let newest = all.entry(key).or_insert(k.offset);
                if *newest != k.offset {
                    h.set_old(k.offset.min(*newest));
                    *newest = k.offset.max(*newest);
                }
                true
            });
            return None;
        }
        some.clear();
        let mut count = 0;
        let is_whole = batch::read_keys(bytes, true, opened, |k| {
            count += k.key.is_some() as usize;
            some.extend(k.key.filter(|_| some.len() < MANY).map(|key| (halves(key), k.offset)));
            true
        });
        if is_whole.is_err() {
            return None;
        }
        if all.len() + count > most {
            return Some(count);
        }
        let mut newest =
            |(key, offset): (_, i64)| _ = all.entry(key).and_modify(|o| *o = offset.max(*o)).or_insert(offset);
        if some.len() < MANY {
            some.drain(..).for_each(newest);
        } else {
            let _ = batch::read_keys(bytes, true, opened, |k| {
                k.key.into_iter().for_each(|key| newest((halves(key), k.offset)));
                true
            });
        }
        None
    }
}

/// How to tell what somebody still needs.
struct See<'a> {
    keys: &'a Keys,
    /// Whether these records come from the sides, where no key is there twice.
    clean: bool,
    /// End of the new records actually examined in this pass.
    through: i64,
    now: i64,
    /// Until then the marks of deleted keys stay that are new in the sides.
    until: i64,
}

impl See<'_> {
    /// Whether anybody still needs this record of a batch whose marks can go from `until` on. A record without a key comes from a time when the topic
    /// was not compacted. Kafka removes it as well.
    fn needs(&self, k: &batch::Keyed, version: Option<i64>, pos: usize, until: Option<i64>) -> bool {
        if let Scratch::Versions(v) = &self.keys.some {
            let Some(key) = k.key else { return false };
            if !self.clean && self.keys.huge.is_some() {
                return v.lost.get(pos / 64).is_none_or(|bits| bits.get() >> (pos % 64) & 1 == 0);
            }
            let key = halves(key);
            if self.keys.huge.as_ref().is_some_and(|h| h.seed.hash_one(key.1) % h.turns != h.turn) {
                return true;
            }
            if let Some(index) = self.keys.all.get(&key) {
                let best = &v.winners[*index as usize];
                if !self.clean {
                    return best.rank.1 == k.offset && !best.lost.get();
                }
                if best.rank >= v.order.rank(k, version) {
                    return false;
                }
                // An earlier record can beat a later one. Remember this even if the whole file stays in place.
                best.lost.set(true);
                Versions::discard(&v.lost, best.position);
                // Keep a winning delete until the losing record is durably gone, even across a crash.
                return true;
            }
            return k.value || v.expiry.is_none_or(|e| self.through < e.end || until.is_none_or(|u| e.time < u));
        }
        let is_newest = |key| match &self.keys.huge {
            Some(h) if !self.clean => !h.is_old(k.offset),
            _ => self.keys.all.get(&halves(key)).is_none_or(|newest| *newest <= k.offset),
        };
        k.key.is_some_and(is_newest) && (k.value || until.is_none_or(|until| self.now < until))
    }

    /// Nothing can go from this batch, and nobody has to look into it.
    fn needs_all(&self, b: &Batch) -> bool {
        self.clean && self.keys.all.is_empty() && batch::marks(b).is_none_or(|until| self.now < until)
    }
}

/// The compaction of a large partition, in many steps. Each of them leaves the partition in a state that is right.
struct Pass {
    slot: u64,
    keep: i64,
    keys: Keys,
    /// The new records up to here are in `keys`, and more of them are to be read up to `upto`.
    read: i64,
    upto: i64,
    /// The sides before this offset need nothing any more.
    at: i64,
    /// The first time when one of the marks can go that this pass has left.
    marks: i64,
    over: bool,
}

/// What a step has written. It counts as soon as the list with it is on the disk.
struct Step {
    new: Vec<(u64, Arc<Index>)>,
    old: Vec<u64>,
    sides: Sides,
    /// How far the pass of a large partition is then.
    at: Option<i64>,
    /// These partitions have shown that they are heavy.
    heavy: Vec<u64>,
}

/// How the compaction goes on. Only the thread that cleans needs this.
#[derive(Default)]
pub(super) struct Work {
    /// Written, but it does not count yet.
    step: Option<Step>,
    pass: Option<Pass>,
    /// Something is wrong with the records of these partitions, so they stay as they are.
    bad: BTreeSet<u64>,
    /// Not large, but there is so much in the compressed batches of these that they need many steps, too.
    heavy: BTreeSet<u64>,
    /// At most one fixed target per versioned partition. New writes do not move it further away.
    expiring: BTreeMap<u64, Expiry>,
    /// Nobody knows what is on the disk. The next start finds out.
    stopped: bool,
    /// Who still has older versions in memory may want to know up to where these partitions were compacted.
    moved: Vec<(u64, i64)>,
}

/// A partition that has something to do.
#[derive(Clone, Copy)]
struct Due {
    want: Want,
    /// The new records.
    from: i64,
    upto: i64,
    bytes: u64,
    live: u64,
    /// It does not matter whether it is worth it.
    must: bool,
}

/// Files that are written again together, and the partitions that are the reason.
#[derive(Default)]
struct Group {
    files: Range<usize>,
    due: Vec<Due>,
    cost: u64,
    worth: f64,
}

/// Segments and sides that are open for reading, and how much was read since the last pause.
#[derive(Default)]
struct Shelf {
    open: BTreeMap<u64, Old>,
    /// Others will need the same ones.
    keep: bool,
    rest: usize,
}

/// Gets a batch, its bytes and its moment, and says whether it wants more.
type Look<'a> = dyn FnMut(&Batch, &[u8], u64) -> io::Result<bool> + 'a;

/// Writes sides: the records of one partition after the other.
struct Writer<'a> {
    archive: &'a Archive,
    /// Partitions that have files of their own.
    alone: &'a BTreeSet<u64>,
    next: u64,
    /// At most so many bytes are still to come.
    most: u64,
    sink: Option<(Box<dyn Sink + 'a>, Maker, u64)>,
    /// What `Archive::opened` was when this file began.
    from: u64,
    new: Vec<(Side, Arc<Index>)>,
    /// The offsets that have no records any more, and the moment of the last of them.
    hole: Option<(Range<i64>, u64)>,
    slot: u64,
    /// What the partition has got here, and the first time when a mark can go.
    live: i64,
    marks: i64,
}

impl<'a> Writer<'a> {
    fn new(archive: &'a Archive, alone: &'a BTreeSet<u64>, next: u64, most: u64) -> Writer<'a> {
        let (sink, new, hole) = (None, Vec::new(), None);
        Writer { archive, alone, next, most, sink, from: 0, new, hole, slot: 0, live: 0, marks: i64::MAX }
    }

    /// The next partition, which has at most so many bytes.
    fn begin(&mut self, slot: u64, most: u64) -> io::Result<()> {
        let have = self.sink.as_ref().map_or(0, |s| s.2);
        if have > 0 && (have + most > self.archive.side() || self.alone.range(self.slot..=slot).next().is_some()) {
            self.cut()?;
        }
        (self.slot, self.live, self.marks) = (slot, 0, i64::MAX);
        Ok(())
    }

    /// The next batch, without the records that nobody needs.
    fn add(&mut self, b: &Batch, bytes: &[u8], moment: u64, see: &See<'_>) -> io::Result<()> {
        let rest = if see.keys.is_empty(b) {
            batch::Rest::Nothing
        } else if see.needs_all(b) {
            batch::Rest::All
        } else {
            let mut opened = 0;
            let rest = batch::compact_by(
                bytes,
                see.until,
                &mut opened,
                if see.clean { see.keys.header() } else { None },
                |k, v, n| see.needs(&k, v, n, batch::marks(b)),
            );
            self.archive.opened.fetch_add(opened, Relaxed);
            // What cannot be read stays.
            rest.unwrap_or(batch::Rest::All)
        };
        match rest {
            batch::Rest::All => self.put(b, bytes, moment),
            batch::Rest::Some(less) => self.put(&Batch::head(&less).unwrap(), &less, moment),
            batch::Rest::Nothing => {
                match &mut self.hole {
                    Some((offsets, last)) if offsets.end == b.base && b.end() - offsets.start <= i32::MAX as i64 => {
                        (offsets.end, *last) = (b.end(), moment);
                    }
                    _ => {
                        self.fill()?;
                        self.hole = Some((b.base..b.end(), moment));
                    }
                }
                Ok(())
            }
        }
    }

    /// The offsets of a hole get a batch that is nothing for anybody, so whatever else is missing is known to be lost.
    fn fill(&mut self) -> io::Result<()> {
        let Some((offsets, moment)) = self.hole.take() else { return Ok(()) };
        let b = batch::skip(offsets);
        self.write(&Batch::head(&b).unwrap(), &b, moment)
    }

    fn put(&mut self, b: &Batch, bytes: &[u8], moment: u64) -> io::Result<()> {
        self.fill()?;
        self.marks = batch::marks(b).unwrap_or(i64::MAX).min(self.marks);
        self.write(b, bytes, moment)
    }

    fn write(&mut self, b: &Batch, bytes: &[u8], moment: u64) -> io::Result<()> {
        let most = self.archive.side();
        let is_full = |s: &(_, _, u64)| s.2 >= most || self.archive.is_enough(self.from);
        if self.alone.contains(&self.slot) && self.sink.as_ref().is_some_and(is_full) {
            self.cut()?;
        }
        if self.sink.is_none() {
            self.next += 1;
            let sink = self.archive.store.create_side(SIDE | (self.next - 1), self.most.min(most))?;
            self.sink = Some((sink, self.archive.maker(Vec::new()), 0));
            self.from = self.archive.opened.load(Relaxed);
        }
        let (sink, maker, pos) = self.sink.as_mut().unwrap();
        sink.write(bytes)?;
        maker.add(self.slot, b, bytes.len(), *pos, moment);
        *pos += bytes.len() as u64;
        self.most = self.most.saturating_sub(bytes.len() as u64);
        self.live += bytes.len() as i64;
        Ok(())
    }

    /// The file is complete.
    fn cut(&mut self) -> io::Result<()> {
        self.fill()?;
        let Some((sink, mut maker, pos)) = self.sink.take() else { return Ok(()) };
        for runs in maker.index.runs.chunk_by(|a, b| a.slot == b.slot) {
            let max_time = runs.iter().map(|r| r.max_time).max().unwrap();
            let bytes = runs.iter().map(|r| r.len as i64).sum();
            maker.index.table.push(Row {
                slot: runs[0].slot,
                start: runs[0].first,
                end: runs[runs.len() - 1].end,
                bytes,
                max_time,
            });
        }
        let table = &maker.index.table;
        let (first, last) = (table[0], table[table.len() - 1]);
        let max_time = table.iter().map(|r| r.max_time).max().unwrap();
        let first_moment = maker.moments.iter().copied().min().unwrap();
        let about = About { first: first_moment, cluster: self.archive.cluster.0, ..Default::default() };
        let (index, end) = maker.close(sink, pos, about, (&[], &[], &[]))?;
        let id = SIDE | (self.next - 1);
        let (slot, base, last, to) = (first.slot, first.start, last.slot, last.end);
        let side = Side { id, slot, base, last, end: to, bytes: pos, index: end - pos, max_time };
        self.new.push((side, Arc::new(index)));
        Ok(())
    }
}

impl Archive {
    /// How large a side gets.
    fn side(&self) -> u64 {
        self.large / 4
    }

    /// So many keys fit into the memory of one pass.
    fn most_keys(&self) -> usize {
        (self.large / 64) as usize
    }

    /// Whether a step that began when so much was opened has done enough. A few bytes can hold a lot, and nobody else can clean in the meantime.
    fn is_enough(&self, from: u64) -> bool {
        self.opened.load(Relaxed) - from >= 4 * self.large
    }

    /// Reads the list at a start.
    pub(super) fn open_sides(store: &dyn Store, cluster: Uuid) -> io::Result<Sides> {
        match store.sides()? {
            Some(b) => Sides::read(&b, cluster),
            // There is a list before there is a first file, so somebody has removed it. Without it nobody knows which of them count.
            None if store.has_sides()? => {
                let why = "the list of compacted records is missing. Bring compact.list back from where the data came from: without it these records are lost";
                Err(io::Error::new(io::ErrorKind::InvalidData, why))
            }
            None => Ok(Sides::default()),
        }
    }

    /// Whether something is written that does not count yet.
    pub fn compacts(&self) -> bool {
        self.work.lock().unwrap().step.is_some()
    }

    /// The partitions that were compacted since the last call, and up to which offset.
    pub fn moved(&self) -> Vec<(u64, i64)> {
        std::mem::take(&mut self.work.lock().unwrap().moved)
    }

    pub fn compact(&self, wants: &[Want], now: i64, start: &dyn Fn(u64) -> i64) -> io::Result<Merge> {
        self.compact_by(wants, &Orders::default(), now, start, &Gone::new())
    }

    /// Does the next step of the compaction. `start` is the one of the last cleaning. Everything that was aborted before the ends in `wants` is in
    /// `gone`.
    pub(crate) fn compact_by(
        &self,
        wants: &[Want],
        orders: &Orders,
        now: i64,
        start: &dyn Fn(u64) -> i64,
        gone: &Gone,
    ) -> io::Result<Merge> {
        let mut work = self.work.lock().unwrap();
        if work.stopped {
            return Ok(Merge::Nothing);
        }
        if work.step.is_none() {
            let list = self.segments.read().unwrap().clone();
            // Whoever writes knows the partition it is at, if something is wrong with that one.
            let (mut at, mut begun) = (None, list.sides.next);
            match self.step(&mut work, &list, (wants, orders, gone), now, start, (&mut at, &mut begun)) {
                Ok(Some(None)) => return Ok(Merge::Done),
                Ok(Some(Some(step))) => work.step = Some(step),
                Ok(None) => return Ok(Merge::Nothing),
                Err(e) => {
                    (list.sides.next..begun).for_each(|n| self.store.give_up(SIDE | n));
                    return match (e.kind(), at) {
                        // Another time.
                        _ if is_full(&e) => Ok(Merge::Nothing),
                        (io::ErrorKind::InvalidData | io::ErrorKind::Unsupported, Some(slot)) => {
                            eprintln!("Old records cannot be compacted: {e}");
                            work.bad.insert(slot);
                            work.pass = None;
                            Ok(Merge::Done)
                        }
                        _ => Err(e),
                    };
                }
            }
        }
        let step = work.step.take().unwrap();
        let new: Vec<u64> = step.new.iter().map(|n| n.0).collect();
        let turn = SIDE | step.sides.next;
        // Before the first file has its name there is a list without files, so a list that is missing later was not simply never written.
        let is_first = self.segments.read().unwrap().sides.next == 0;
        let initial = is_first.then(|| Sides::default().write(self.cluster));
        let list = step.sides.write(self.cluster);
        match self.store.commit_sides(&new, turn, initial.as_deref(), &list) {
            Ok(true) => {}
            Ok(false) => {
                work.step = Some(step);
                return Ok(Merge::Waits);
            }
            Err(e) if is_full(&e) => {
                new.iter().for_each(|id| self.store.give_up(*id));
                return Ok(Merge::Nothing);
            }
            Err(e) => {
                work.stopped = true;
                return Err(e);
            }
        }
        if let (Some(at), Some(pass)) = (step.at, &mut work.pass) {
            pass.at = at;
        }
        work.heavy.extend(step.heavy);
        let before = self.segments.read().unwrap().sides.clone();
        let mut before = before.parts.iter().peekable();
        for p in &step.sides.parts {
            while before.next_if(|b| b.slot < p.slot).is_some() {}
            if before.peek().is_none_or(|b| b.slot > p.slot || b.end < p.end) {
                work.moved.push((p.slot, p.end));
            }
        }
        step.new.into_iter().for_each(|(id, index)| self.cache.lock().unwrap().put(id, index));
        let readers = {
            let mut all = self.segments.write().unwrap();
            all.sides = Arc::new(step.sides);
            std::mem::take(&mut all.readers)
        };
        self.remove(readers, &step.old)?;
        Ok(Merge::Done)
    }

    /// Writes something, or reads something for the next steps. Nothing if there is nothing to do.
    fn step(
        &self,
        work: &mut Work,
        list: &List,
        (wants, orders, aborted): (&[Want], &Orders, &Gone),
        now: i64,
        start: &dyn Fn(u64) -> i64,
        (at, begun): (&mut Option<u64>, &mut u64),
    ) -> io::Result<Option<Option<Step>>> {
        // A start needs the last segment for what else is in it, but its records can be in a side as well.
        let (sides, segments) = (&*list.sides, self.flushed(list));
        // Whoever has files of its own can lose them without any work.
        let is_gone = |f: &&Side| f.is_own() && start(f.slot) >= f.end;
        let gone: Vec<&Side> = sides.files.iter().filter(is_gone).collect();
        if !gone.is_empty() {
            let mut parts = BTreeMap::new();
            for f in &gone {
                let part = parts.entry(f.slot).or_insert_with(|| sides.part(f.slot).copied());
                *part = part.map(|p| Part { live: p.live - f.bytes as i64, ..p }).filter(|p| start(f.slot) < p.end);
            }
            let old: Vec<u64> = gone.iter().map(|f| f.id).collect();
            let sides = sides.with(&old, Vec::new(), &parts, sides.next + 1);
            return Ok(Some(Some(Step { new: Vec::new(), old, sides, at: None, heavy: Vec::new() })));
        }
        let most = self.large.min(self.store.room());
        if let Some(pass) = &work.pass {
            // The topic may have changed its mind, or it is gone.
            let slot = pass.slot;
            if wants.binary_search_by_key(&slot, |w| w.slot).is_err() || start(slot) >= pass.upto {
                work.pass = None;
            }
        }
        if let Some(pass) = &mut work.pass {
            *at = Some(pass.slot);
            let step = self.go_on(pass, list, segments, (now, most), start, begun)?;
            if !pass.over {
                return Ok(step);
            }
            work.pass = None;
        }
        let due = self.due(work, list, segments, (wants, orders), now, start)?;
        work.heavy.retain(|slot| sides.part(*slot).is_some() || due.iter().any(|d| d.want.slot == *slot));
        let is_large = |d: &Due| d.live + d.bytes > self.side() || work.heavy.contains(&d.want.slot);
        let is_alone = |p: &&Part| p.live > self.side() as i64 || work.heavy.contains(&p.slot);
        let large = sides.parts.iter().filter(is_alone).map(|p| p.slot);
        let alone: BTreeSet<u64> = due.iter().filter(|d| is_large(d)).map(|d| d.want.slot).chain(large).collect();
        let keys = |slot: u64| Keys::new(orders.get(slot), work.expiring.get(&slot).copied(), aborted.get(&slot));
        let step = self.together(&due, &keys, &alone, list, segments, now, start, (at, begun))?;
        if step.is_some() {
            return Ok(step.map(Some));
        }
        // The one that gains the most comes first. A pass removes the files it has written again, so there must not be anything of others in them. If there
        // was no space to move out, it comes later.
        let is_worth = |d: &&Due| {
            is_large(d)
                && sides.is_alone(d.want.slot)
                && (d.must || d.bytes as f64 >= (d.live + d.bytes) as f64 * d.want.ratio && d.bytes > 0)
        };
        let share = |d: &Due| d.bytes as f64 / (d.live + d.bytes) as f64;
        let Some(d) = due.iter().filter(is_worth).max_by(|a, b| share(a).total_cmp(&share(b))) else { return Ok(None) };
        let (keys, at, marks) = (keys(d.want.slot), i64::MIN, i64::MAX);
        work.pass = Some(Pass {
            slot: d.want.slot,
            keep: d.want.marks,
            keys,
            read: d.from,
            upto: d.upto,
            at,
            marks,
            over: false,
        });
        Ok(Some(None))
    }

    /// Which partitions have records that were not compacted yet, or marks that can go.
    fn due(
        &self,
        work: &mut Work,
        list: &List,
        segments: &[u64],
        (wants, orders): (&[Want], &Orders),
        now: i64,
        start: &dyn Fn(u64) -> i64,
    ) -> io::Result<Vec<Due>> {
        let (sides, mut all) = (&list.sides, BTreeMap::new());
        work.expiring.retain(|&slot, e| {
            orders.get(slot).is_some() && sides.part(slot).is_some_and(|p| p.marks <= e.time && start(slot) < p.end)
        });
        // Nobody needs anything of these any more.
        for p in sides.parts.iter().filter(|p| start(p.slot) >= p.end) {
            let want = Want { slot: p.slot, ratio: 1., young: i64::MIN, old: i64::MIN, stable: 0, marks: 0 };
            all.insert(p.slot, Due { want, from: p.end, upto: p.end, bytes: 0, live: 0, must: false });
        }
        let table = segments.last().map(|id| self.peek(*id)).transpose()?;
        for want in wants.iter().filter(|w| !work.bad.contains(&w.slot)) {
            let (slot, part) = (want.slot, sides.part(want.slot));
            let clean = part.map_or(0, |p| p.end);
            let from = clean.max(start(slot));
            let row = table.as_ref().and_then(|t| t.row(slot)).copied().unwrap_or_default();
            let upto = match want.young {
                i64::MAX => row.end,
                young => self.expired_there(slot, young, -1)?.min(row.end),
            };
            // What is not decided yet can still go away again.
            let upto = upto.min(want.stable);
            let live = part.map_or(0, |p| p.live as u64);
            let mut marks = part.is_some_and(|p| p.marks <= now);
            if marks && orders.get(slot).is_some() {
                let expiry = work.expiring.entry(slot).or_insert_with(|| {
                    let end = orders.ends.binary_search_by_key(&slot, |p| p.0).map_or(row.end, |i| orders.ends[i].1);
                    Expiry { end, time: now }
                });
                // Before all these records can be compared no mark can go, so nothing is written again only for that.
                marks = upto.max(clean) >= expiry.end;
            }
            if from >= upto {
                // Without new records only the marks can go.
                if marks && start(slot) < clean {
                    all.insert(slot, Due { want: *want, from: clean, upto: clean, bytes: 0, live, must: true });
                }
                continue;
            }
            let begin = match part {
                Some(p) if from == clean => p.bytes,
                _ => self.ever(list, slot, from)?,
            };
            let end = if upto == row.end { row.bytes } else { self.ever(list, slot, upto)? };
            let mut late = false;
            // The first record says how old they are. What was left out before it has no time, and can fill whole segments.
            let mut at = if want.old > i64::MIN { from } else { upto };
            while at < upto {
                let Some(id) = list.get(self.first(slot, |r| r.end > at)?.0) else { break };
                let index = self.index(*id)?;
                if let Some(time) = index.pieces(slot, at).map(|p| p.0.max_time).find(|time| *time >= 0) {
                    late = time < want.old;
                    break;
                }
                at = index.row(slot).map_or(upto, |r| r.end);
            }
            let bytes = (end - begin).max(0) as u64;
            all.insert(slot, Due { want: *want, from, upto, bytes, live, must: marks || late });
        }
        Ok(all.into_values().collect())
    }

    /// The bytes that a partition had got before this offset, which is where a piece begins.
    fn ever(&self, list: &List, slot: u64, offset: i64) -> io::Result<i64> {
        let i = self.first(slot, |r| r.end > offset)?.0;
        let Some(id) = list.get(i) else { return Ok(0) };
        let index = self.index(*id)?;
        let rest: u64 = index.pieces(slot, offset).map(|(mark, end)| end - mark.pos).sum();
        Ok(index.row(slot).map_or(0, |r| r.bytes) - rest as i64)
    }

    /// Shows all batches of a partition from `from` up to `to` that are in these files, until `each` has had enough. Returns the file and the place in it
    /// where the last of them ends.
    fn each(
        &self,
        shelf: &mut Shelf,
        ids: &[u64],
        (slot, from, to): (u64, i64, i64),
        each: &mut Look<'_>,
    ) -> io::Result<Option<(u64, u64)>> {
        let (step, mut last) = ((2 * self.long).max(4 << 10), None);
        let ahead = ((4 << 20) / if shelf.keep { ids.len().max(1) } else { 1 }).clamp(16 << 10, 256 << 10);
        for id in ids {
            let old = match shelf.open.entry(*id) {
                Entry::Occupied(old) => old.into_mut(),
                Entry::Vacant(place) => place.insert(self.old(*id)?),
            };
            let index = old.index.clone();
            for (mark, end) in index.pieces(slot, from) {
                if mark.first >= to {
                    return Ok(last);
                }
                let len = (end - mark.pos) as usize;
                let here = old.look(&*self.store, mark.pos, len, ahead)?;
                let mut read = 0;
                for ((b, bytes), moment) in batch::split(&old.buf[here]).zip(&old.moments[mark.batch as usize..]) {
                    read += bytes.len();
                    if b.end() <= from {
                        continue;
                    }
                    if b.base >= to {
                        return Ok(last);
                    }
                    if Batch::whole(bytes).is_err() {
                        return Err(damaged(*id, "a batch does not match its checksum"));
                    }
                    let more = each(&b, bytes, *moment)?;
                    last = Some((*id, mark.pos + read as u64));
                    if !more {
                        return Ok(last);
                    }
                }
                if read != len {
                    return Err(damaged(*id, "a run does not hold what the index says"));
                }
                // Nobody waits for this, so everybody else goes first.
                shelf.rest += len;
                while shelf.rest >= step {
                    shelf.rest -= step;
                    self.store.wait();
                }
            }
            if !shelf.keep {
                shelf.open.remove(id);
            }
        }
        Ok(last)
    }

    /// Learns the keys of new records, and returns up to which offset. There can be more keys than fit: then also how many the next batch has.
    /// `opened`: what it was when the step began.
    fn learn(
        &self,
        shelf: &mut Shelf,
        ids: &[u64],
        (slot, from, to): (u64, i64, i64),
        (most, opened): (u64, u64),
        keys: &mut Keys,
    ) -> io::Result<(i64, Option<usize>)> {
        let (mut end, mut bytes, mut too_many) = (from, 0, None);
        self.each(shelf, ids, (slot, from, to), &mut |b, all, _| {
            if keys.is_empty(b) {
                end = b.end();
                return Ok(true);
            }
            let mut more = 0;
            if let Some(h) = &mut keys.huge {
                h.base = b.base;
            }
            too_many = keys.learn(all, keys.limit(self.most_keys()), &mut more);
            self.opened.fetch_add(more, Relaxed);
            if too_many.is_some() {
                return Ok(false);
            }
            (end, bytes) = (b.end(), bytes + all.len() as u64);
            // A huge one is alone.
            Ok(keys.huge.is_none() && bytes < most && !self.is_enough(opened))
        })?;
        Ok((end, too_many))
    }

    /// The state of a partition after its records up to `end` have come to the sides. `last` is where the last of them ends in the segments.
    fn part_at(&self, slot: u64, end: i64, last: Option<(u64, u64)>, before: Option<&Part>) -> io::Result<Part> {
        let mut bytes = before.map_or(0, |p| p.bytes);
        if let Some((id, pos)) = last {
            let index = self.peek(id)?;
            // The table says how much the partition has after the whole segment. This is what stands behind the last one in there.
            let mut runs = index.runs(slot).map(|r| r.0).skip_while(|r| !(r.pos + 1..=r.pos + r.len).contains(&pos));
            let rest = runs.next().map_or(0, |r| r.pos + r.len - pos) + runs.map(|r| r.len).sum::<u64>();
            bytes = index.row(slot).map_or(0, |r| r.bytes) - rest as i64;
        }
        Ok(Part { slot, end, bytes, live: 0, marks: i64::MAX })
    }

    /// One step for many small partitions. Their files are written again, together with those of whoever else is in there.
    #[allow(clippy::too_many_arguments)]
    fn together(
        &self,
        due: &[Due],
        keys: &dyn Fn(u64) -> Keys,
        alone: &BTreeSet<u64>,
        list: &List,
        segments: &[u64],
        now: i64,
        start: &dyn Fn(u64) -> i64,
        (at, begun): (&mut Option<u64>, &mut u64),
    ) -> io::Result<Option<Step>> {
        let (sides, room) = (&list.sides, self.store.room());
        let mut groups: Vec<Group> = Vec::new();
        for d in due {
            let files = sides.place(d.want.slot, i64::MIN);
            if alone.contains(&d.want.slot) && sides.is_alone(d.want.slot) {
                continue;
            }
            match groups.last_mut() {
                Some(g) if files.start < g.files.end => g.files.end = g.files.end.max(files.end),
                _ => groups.push(Group { files, ..Default::default() }),
            }
            groups.last_mut().unwrap().due.push(*d);
        }
        for g in &mut groups {
            g.cost = sides.files[g.files.clone()].iter().map(Side::size).sum();
            for d in &mut g.due {
                if alone.contains(&d.want.slot) {
                    // It only moves out. Its new records come when it has files of its own.
                    (d.upto, d.bytes) = (d.from, 0);
                    g.worth = f64::INFINITY;
                } else if d.must {
                    g.worth = f64::INFINITY;
                } else if start(d.want.slot) >= d.upto {
                    g.worth += 2. * sides.part(d.want.slot).map_or(0, |p| p.live) as f64;
                } else {
                    g.worth += d.bytes as f64 / d.want.ratio.max(1e-9);
                }
            }
            // Many can want to come into one file at once. Then some come later. A server with other settings may have written files that are larger than
            // a whole step is now.
            let mut left = self.large.saturating_sub(g.cost).max(self.side()).min(room.saturating_sub(g.cost));
            g.due.retain(|d| {
                let fits = d.bytes <= left;
                left -= if fits { d.bytes } else { 0 };
                fits
            });
            g.cost += g.due.iter().map(|d| d.bytes).sum::<u64>();
        }
        groups.retain(|g| !g.due.is_empty() && g.worth >= g.cost as f64);
        // Many small files that follow each other become a large one.
        let mut taken = vec![false; sides.files.len()];
        groups.iter().for_each(|g| taken[g.files.clone()].fill(true));
        let is_small = |i: usize| {
            let f = &sides.files[i];
            f.size() <= self.side() / SMALL as u64 && !taken[i] && alone.range(f.slot..=f.last).next().is_none()
        };
        // Nobody with files of its own comes between them.
        let next = |a: &usize, b: &usize| {
            is_small(*a) && is_small(*b) && alone.range(sides.files[*a].last..sides.files[*b].slot).next().is_none()
        };
        let numbers: Vec<usize> = (0..sides.files.len()).collect();
        for all in numbers.chunk_by(next).flat_map(|all| all.chunks(4 * SMALL)).filter(|all| all.len() >= SMALL) {
            let files = all[0]..all[0] + all.len();
            let cost = sides.files[files.clone()].iter().map(Side::size).sum();
            groups.push(Group { files, cost, ..Default::default() });
        }
        groups.sort_by_key(|g| (g.files.start, g.files.end));
        // The segments with new records that all of them read. The indexes of those are in memory at the same time.
        let mut first = segments.len();
        for d in groups.iter().flat_map(|g| &g.due).filter(|d| d.from < d.upto) {
            first = first.min(self.first(d.want.slot, |r| r.end > d.from)?.0);
        }
        let (mut end, mut index) = (first, 0);
        while end < segments.len() && (end == first || index < self.large / 8) {
            index += self.peek(segments[end])?.bytes() as u64;
            end += 1;
        }
        let window = &segments[first..end];
        let table = window.last().map(|id| self.peek(*id)).transpose()?;
        let (most, mut left) = (self.large.min(room), self.large.min(room));
        groups.retain_mut(|g| {
            let is_reason = g.due.iter().any(|d| d.from >= d.upto);
            for d in &mut g.due {
                d.upto = d.upto.min(table.as_ref().and_then(|t| t.row(d.want.slot)).map_or(0, |r| r.end)).max(d.from);
            }
            let is_worth = is_reason || g.due.is_empty() || g.due.iter().any(|d| d.from < d.upto);
            let fits = is_worth && (g.cost <= left || left == most && g.cost <= room);
            left = left.saturating_sub(if fits { g.cost } else { 0 });
            fits
        });
        if groups.is_empty() {
            return Ok(None);
        }
        let mut writer = Writer::new(self, alone, sides.next, groups.iter().map(|g| g.cost).sum());
        let mut shelf = Shelf { keep: true, ..Default::default() };
        let (mut parts, mut old, mut next, mut heavy) = (BTreeMap::new(), Vec::new(), usize::MAX, Vec::new());
        let opened = self.opened.load(Relaxed);
        let mut write = || -> io::Result<()> {
            for g in &groups {
                // The others come next time.
                if self.is_enough(opened) {
                    break;
                }
                // Somebody else lies between this one and the last one.
                if g.files.start != next {
                    writer.cut()?;
                }
                next = g.files.end;
                let files: Vec<u64> = sides.files[g.files.clone()].iter().map(|f| f.id).collect();
                let mut slots: BTreeMap<u64, Option<&Due>> = BTreeMap::new();
                for id in &files {
                    slots.extend(self.peek(*id)?.table.iter().map(|r| (r.slot, None)));
                }
                slots.extend(g.due.iter().map(|d| (d.want.slot, Some(d))));
                for (slot, due) in slots {
                    *at = Some(slot);
                    let (part, begin) = (sides.part(slot), start(slot));
                    let clean = part.map_or(0, |p| p.end);
                    let (mut to, mut keys) = (clean, keys(slot));
                    let begun = self.opened.load(Relaxed);
                    if let Some(d) = due.filter(|d| d.from < d.upto && !self.is_enough(opened)) {
                        let too_many;
                        (to, too_many) =
                            self.learn(&mut shelf, window, (slot, d.from, d.upto), (u64::MAX, begun), &mut keys)?;
                        if too_many.is_some() {
                            heavy.push(slot);
                        }
                    }
                    if begin >= to {
                        parts.insert(slot, None);
                        continue;
                    }
                    let until = now.saturating_add(due.map_or(0, |d| d.want.marks));
                    let mut see = See { keys: &keys, clean: true, through: to, now, until };
                    writer.begin(slot, part.map_or(0, |p| p.live as u64) + due.map_or(0, |d| d.bytes))?;
                    self.each(&mut shelf, &files, (slot, begin, clean), &mut |b, bytes, moment| {
                        writer.add(b, bytes, moment, &see).map(|_| true)
                    })?;
                    see.clean = false;
                    let from = begin.max(clean);
                    let last = self.each(&mut shelf, window, (slot, from, to), &mut |b, bytes, moment| {
                        writer.add(b, bytes, moment, &see).map(|_| true)
                    })?;
                    writer.fill()?;
                    let state = self.part_at(slot, to, last, part)?;
                    parts.insert(slot, Some(Part { live: writer.live, marks: writer.marks, ..state }));
                    if self.is_enough(begun) {
                        heavy.push(slot);
                    }
                }
                files.iter().for_each(|id| _ = shelf.open.remove(id));
                old.extend(files);
            }
            writer.cut()
        };
        let result = write();
        *begun = writer.next;
        result?;
        Ok(Some(Step { heavy, ..self.written(sides, writer, old, &parts, None) }))
    }

    fn written(
        &self,
        sides: &Sides,
        writer: Writer<'_>,
        old: Vec<u64>,
        parts: &BTreeMap<u64, Option<Part>>,
        at: Option<i64>,
    ) -> Step {
        let sides = sides.with(&old, writer.new.iter().map(|n| n.0).collect(), parts, writer.next.max(sides.next + 1));
        Step {
            new: writer.new.into_iter().map(|(side, index)| (side.id, index)).collect(),
            old,
            sides,
            at,
            heavy: Vec::new(),
        }
    }

    /// The next step for a large partition: it reads more new records, or writes some of its files again, or brings new records to the sides. Nothing
    /// if there is no space, and an empty step if there was nothing to write.
    fn go_on(
        &self,
        pass: &mut Pass,
        list: &List,
        segments: &[u64],
        (now, most): (i64, u64),
        start: &dyn Fn(u64) -> i64,
        begun: &mut u64,
    ) -> io::Result<Option<Option<Step>>> {
        let (sides, slot, mut shelf) = (&list.sides, pass.slot, Shelf::default());
        let opened = self.opened.load(Relaxed);
        let (clean, begin) = (sides.end(slot), start(slot));
        let new = |from: i64| -> io::Result<&[u64]> {
            Ok(&segments[self.first(slot, |r| r.end > from)?.0.min(segments.len())..])
        };
        if pass.read < pass.upto {
            let from = pass.read.max(begin);
            let is_first = pass.keys.all.is_empty() && from == clean.max(begin);
            let (read, too_many) =
                self.learn(&mut shelf, new(from)?, (slot, from, pass.upto), (self.large, opened), &mut pass.keys)?;
            if let Some(count) = too_many {
                if is_first && read == from {
                    let turns = count.div_ceil(pass.keys.limit(self.most_keys())) as u64;
                    pass.keys.huge = Some(Huge { turn: 0, turns, seed: Seed(now as u64), base: 0, old: Vec::new() });
                    return Ok(Some(None));
                }
                pass.upto = read;
            }
            if pass.keys.huge.is_some() {
                // Only this batch.
                pass.upto = read;
            } else if read == from {
                // There is nothing where something should be. Those records were deleted in between.
                pass.upto = read;
            }
            pass.read = read;
            return Ok(Some(None));
        }
        if let Some(h) = pass.keys.huge.as_mut().filter(|h| pass.at >= clean && h.turn + 1 < h.turns) {
            h.turn += 1;
            pass.keys.all.clear();
            if let Scratch::Versions(v) = &mut pass.keys.some {
                v.winners.clear();
            }
            (pass.read, pass.at, pass.marks) = (clean.max(begin), i64::MIN, i64::MAX);
            return Ok(Some(None));
        }
        let (keys, until) = (&pass.keys, now.saturating_add(pass.keep));
        let mut see = See { keys, clean: true, through: pass.upto, now, until };
        let alone = BTreeSet::from([slot]);
        let mut writer = Writer::new(self, &alone, sides.next, most);
        writer.begin(slot, 0)?;
        let part = sides.part(slot);
        if pass.at < clean {
            // Files that nothing goes from stay as they are, unless they are small.
            let (mut files, mut cost, mut at) = (Vec::new(), 0, pass.at);
            for f in sides.of(slot, begin.max(pass.at)) {
                if at > pass.at && self.is_enough(opened) {
                    break;
                }
                let stays = f.size() >= self.side() / 2 && {
                    let (mut dead, mut marks) = (false, i64::MAX);
                    self.each(&mut shelf, &[f.id], (slot, begin, f.end), &mut |b, bytes, _| {
                        let until = batch::marks(b);
                        marks = marks.min(until.unwrap_or(i64::MAX));
                        if !keys.is_empty(b) && !see.needs_all(b) {
                            let mut opened = 0;
                            let _ = batch::read_versions(bytes, true, &mut opened, keys.header(), |k, v, n| {
                                dead = !see.needs(&k, v, n, until);
                                !dead
                            });
                            self.opened.fetch_add(opened, Relaxed);
                        }
                        Ok(!dead)
                    })?;
                    pass.marks = if dead { pass.marks } else { pass.marks.min(marks) };
                    !dead
                };
                if files.is_empty() && stays {
                    at = f.end;
                    continue;
                }
                // One batch alone can be more than what a step is meant to write. Without this it would stop everybody.
                let fits = cost + f.size() <= most || files.is_empty() && f.size() <= self.store.room();
                if stays || !fits {
                    break;
                }
                (cost, at) = (cost + f.size(), f.end);
                files.push(f);
            }
            if files.is_empty() {
                if at == pass.at && at < clean && !sides.of(slot, begin.max(at)).is_empty() {
                    return Ok(None);
                }
                pass.at = if sides.of(slot, begin.max(at)).is_empty() { clean } else { at };
                return Ok(Some(None));
            }
            let mut done = 0;
            let mut write = || -> io::Result<()> {
                for f in &files {
                    self.each(&mut shelf, &[f.id], (slot, begin, f.end), &mut |b, bytes, moment| {
                        writer.add(b, bytes, moment, &see).map(|_| true)
                    })?;
                    done += 1;
                    if self.is_enough(opened) {
                        break;
                    }
                }
                writer.cut()
            };
            let result = write();
            *begun = writer.next;
            result?;
            // The others come next time.
            let at = if done == files.len() { at } else { files[done - 1].end };
            let files = &files[..done];
            let part = part.unwrap();
            let live = part.live - files.iter().map(|f| f.bytes as i64).sum::<i64>() + writer.live;
            pass.marks = pass.marks.min(writer.marks);
            let marks = part.marks.min(writer.marks);
            let parts = BTreeMap::from([(slot, Some(Part { live, marks, ..*part }))]);
            let old = files.iter().map(|f| f.id).collect();
            return Ok(Some(Some(self.written(sides, writer, old, &parts, Some(at)))));
        }
        let from = clean.max(begin);
        if from >= pass.upto {
            // Until now only the first time was known when a mark could go. By now some of them are gone.
            let Some(part) = part.filter(|p| p.marks != pass.marks) else {
                pass.over = true;
                return Ok(Some(None));
            };
            let parts = BTreeMap::from([(slot, Some(Part { marks: pass.marks, ..*part }))]);
            return Ok(Some(Some(self.written(sides, writer, Vec::new(), &parts, None))));
        }
        see.clean = false;
        if most < self.side() {
            return Ok(None);
        }
        let (mut end, mut last) = (from, None);
        let is_done = |live| live >= most as i64 - self.side() as i64 || self.is_enough(opened);
        let mut write = || -> io::Result<()> {
            for id in new(from)? {
                let found = self.each(&mut shelf, &[*id], (slot, from, pass.upto), &mut |b, bytes, moment| {
                    writer.add(b, bytes, moment, &see)?;
                    end = b.end();
                    Ok(!is_done(writer.live))
                })?;
                last = found.or(last);
                if end >= pass.upto || is_done(writer.live) {
                    break;
                }
            }
            writer.cut()
        };
        let result = write();
        *begun = writer.next;
        result?;
        if end == from {
            pass.upto = from;
            return Ok(Some(None));
        }
        let state = self.part_at(slot, end, last, part)?;
        let live = part.map_or(0, |p| p.live) + writer.live;
        pass.marks = pass.marks.min(writer.marks);
        let marks = part.map_or(i64::MAX, |p| p.marks).min(writer.marks);
        let parts = BTreeMap::from([(slot, Some(Part { live, marks, ..state }))]);
        Ok(Some(Some(self.written(sides, writer, Vec::new(), &parts, Some(end)))))
    }

    /// The offset up to which the records of a partition may go that are in the sides: see `expired`.
    pub(super) fn expired_side(&self, sides: &Sides, slot: u64, time: i64, bytes: i64) -> io::Result<i64> {
        let Some(part) = sides.part(slot) else { return Ok(0) };
        // The bytes count from the first one in the sides on, as if nothing had ever been before it.
        let most = bytes.saturating_sub(part.bytes).saturating_add(part.live);
        let (mut end, mut old, mut have) = (0, true, 0);
        for f in sides.of(slot, i64::MIN) {
            let is_far = have + f.bytes as i64 <= most;
            if f.is_own() && (old && f.max_time < time || is_far) {
                end = if is_far || f.max_time >= 0 { f.end } else { end };
                (have, old) = (have + f.bytes as i64, old && f.max_time < time);
                continue;
            }
            let index = self.index(f.id)?;
            for (run, marks) in index.runs(slot) {
                for (i, m) in marks.iter().enumerate() {
                    let next = marks.get(i + 1).map_or((run.end, run.pos + run.len), |n| (n.first, n.pos));
                    have += (next.1 - m.pos) as i64;
                    old &= m.max_time < time;
                    if !old && have > most {
                        return Ok(end);
                    }
                    end = if have <= most || m.max_time >= 0 { next.0 } else { end };
                }
            }
        }
        Ok(end)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::tests::{Memory, OURS, settle},
        *,
    };
    use crate::{hash::Random, protocol::codec::Codec};

    /// One record as a client sent it: its time, its key and its value.
    type Sent = (i64, Option<Vec<u8>>, Option<Vec<u8>>);

    /// Partitions with keys that come again, and what was once written to them.
    struct Story {
        store: Arc<Memory>,
        archive: Archive,
        random: Random,
        /// By slot and offset. Nothing for the records of a batch that nobody can read.
        all: BTreeMap<(u64, i64), Option<Sent>>,
        /// Those batches, by slot and first offset.
        broken: BTreeMap<(u64, i64), Vec<u8>>,
        rows: Vec<Row>,
        starts: Vec<i64>,
        wants: Vec<Want>,
        marks: Vec<i64>,
        /// How many keys each partition has.
        keys: Vec<u64>,
        /// So many bytes a partition had got when it ended at this offset.
        ever: BTreeMap<(u64, i64), i64>,
        /// Up to which offset a partition was compacted, and when.
        moved: Vec<Vec<(i64, i64)>>,
        /// When the last step was written. It can count much later.
        written: i64,
        chunk: u64,
        moment: u64,
        now: i64,
    }

    impl Story {
        fn new(seed: u64) -> Story {
            let mut random = Random(seed);
            let slots = 1 + random.below(12);
            let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
            let archive = Archive::new(store.clone(), List::default(), (300, 1 << (13 + random.below(5))), OURS);
            let row = |slot| Row { slot, max_time: i64::MIN, ..Default::default() };
            let want = |slot| Want {
                slot,
                ratio: [0., 0.01, 0.5][random.below(3) as usize],
                young: i64::MAX,
                old: i64::MIN,
                stable: i64::MAX,
                marks: [0, 100, 100_000][random.below(3) as usize],
            };
            let wants: Vec<Want> = (0..slots).map(want).collect();
            let marks = wants.iter().map(|w| w.marks).collect();
            let keys = (0..slots).map(|_| 1 << random.below(10)).collect();
            Story {
                store,
                archive,
                all: BTreeMap::new(),
                broken: BTreeMap::new(),
                rows: (0..slots).map(row).collect(),
                starts: vec![0; slots as usize],
                wants,
                marks,
                keys,
                ever: BTreeMap::new(),
                moved: vec![Vec::new(); slots as usize],
                written: 0,
                chunk: 0,
                moment: 0,
                now: 1000,
                random,
            }
        }

        /// One more segment.
        fn add(&mut self) {
            let (mut found, slots) = (Vec::new(), self.rows.len() as u64);
            // Often most of it is for the same one.
            let (busy, bombs) = (self.random.below(slots), self.random.below(4) == 0);
            for _ in 0..1 + self.random.below(40) {
                let slot = if self.random.below(3) == 0 { busy } else { self.random.below(slots) };
                if self.starts[slot as usize] == i64::MAX {
                    continue;
                }
                self.now += self.random.below(5) as i64;
                // Sometimes one batch has more keys than there is memory for.
                let most = if self.random.below(100) == 0 { 700 } else { 8 };
                let records: Vec<Sent> = (0..1 + self.random.below(most))
                    .map(|_| {
                        let key = self.random.below(self.keys[slot as usize]).to_string().repeat(1 + slot as usize % 3);
                        let long = if bombs && self.random.below(30) == 0 { 40_000 } else { 120 };
                        let value = vec![self.random.draw() as u8; self.random.below(long) as usize];
                        let (some, any) = (self.random.below(8) > 0, self.random.below(200) > 0);
                        let time = self.now - self.random.below(4) as i64;
                        (time, any.then(|| key.into_bytes()), some.then_some(value))
                    })
                    .collect();
                let texts: Vec<batch::Written> =
                    records.iter().map(|r| (r.0, r.1.as_deref(), r.2.as_deref())).collect();
                let mut one = batch::build_any(&texts, -1, -1, -1);
                let broken = self.random.below(100) == 0;
                if broken {
                    one.truncate(one.len() - 1);
                    let len = one.len() as i32 - 12;
                    one[8..12].copy_from_slice(&len.to_be_bytes());
                    let crc = crc32c::crc32c(&one[batch::COVERED..]);
                    one[17..21].copy_from_slice(&crc.to_be_bytes());
                }
                if self.random.below(3) == 0 || one.len() > 1500 {
                    one = batch::pack(&one, Codec::ALL[self.random.below(4) as usize]).unwrap();
                }
                let row = &mut self.rows[slot as usize];
                one[..8].copy_from_slice(&row.end.to_be_bytes());
                if broken {
                    self.broken.insert((slot, row.end), one.clone());
                }
                found.push((slot, row.end, self.moment, one));
                for r in records {
                    row.max_time = row.max_time.max(r.0);
                    self.all.insert((slot, row.end), (!broken).then_some(r));
                    row.end += 1;
                    self.moment += 1;
                }
                row.bytes += found.last().unwrap().3.len() as i64;
                self.ever.insert((slot, row.end), row.bytes);
            }
            self.chunk += 1;
            let there: Vec<Row> =
                self.rows.iter().filter(|r| self.starts[r.slot as usize] < i64::MAX).copied().collect();
            settle(&self.archive, self.chunk, &found, &there, self.moment);
        }

        fn start(&self) -> impl Fn(u64) -> i64 + use<> {
            let starts = self.starts.clone();
            move |slot| starts[slot as usize]
        }

        fn clean(&mut self) {
            let start = self.start();
            self.archive.clean(&start, self.rows.len() as u64).unwrap();
            while self.random.below(2) == 0 && self.archive.merge(&start, &mut Gone::new()).unwrap() != Merge::Nothing {
            }
        }

        /// So many steps at most. Returns whether there is nothing to do any more.
        fn compact(&mut self, steps: u64) -> bool {
            for _ in 0..steps {
                self.store.late.store(self.random.below(4) == 0, Relaxed);
                self.store.full.store(self.random.below(10) == 0, Relaxed);
                let full = self.store.full.load(Relaxed);
                self.now += 1;
                let opened = self.archive.opened.load(Relaxed);
                self.written = if self.archive.compacts() { self.written } else { self.now };
                let done = self.archive.compact(&self.wants, self.now, &self.start()).unwrap();
                // Old records, new ones twice, and one batch too much each time.
                let opened = self.archive.opened.load(Relaxed) - opened;
                assert!(opened < 3 * 4 * self.archive.large + 6 * 8 * 40_000, "{opened} bytes in one step");
                self.store.full.store(false, Relaxed);
                for (slot, moved) in self.moved.iter_mut().enumerate() {
                    let end = self.archive.compacted(slot as u64);
                    if moved.last().is_none_or(|m| m.0 < end) {
                        moved.push((end, self.written));
                    }
                }
                if done == Merge::Nothing && !full {
                    return true;
                }
                if self.random.below(3) == 0 {
                    self.clean();
                }
            }
            false
        }

        /// All batches of a partition from this offset on, as consumers get them.
        fn read(&mut self, slot: u64, start: i64) -> Vec<u8> {
            let (mut all, mut offset, end) = (Vec::new(), start, self.rows[slot as usize].end);
            while offset < end {
                let limit = 1 + self.random.below(5000) as usize;
                let found = self.archive.read(slot, offset..end, limit).unwrap();
                assert!(!found.is_empty(), "slot {slot} ends at {offset}, not at {end}");
                for piece in found {
                    let Slice::Here(b) = piece else { unreachable!() };
                    for (b, bytes) in batch::split(&b) {
                        assert!(b.base <= offset && b.end() > offset, "slot {slot}: {} comes after {offset}", b.base);
                        assert!(Batch::whole(bytes).is_ok());
                        offset = b.end();
                    }
                    all.extend_from_slice(&b);
                }
            }
            all
        }

        /// Whoever reads from the start gets the newest value of every key, and nothing that was never there.
        fn check(&mut self) {
            for p in &self.archive.segments.read().unwrap().sides.parts {
                assert_eq!(
                    Some(&p.bytes),
                    self.ever.get(&(p.slot, p.end)),
                    "slot {}: the bytes up to {}",
                    p.slot,
                    p.end
                );
            }
            for slot in 0..self.rows.len() as u64 {
                let (start, end) =
                    (self.starts[slot as usize].min(self.rows[slot as usize].end), self.rows[slot as usize].end);
                let read = self.read(slot, start);
                let (mut now, mut whole) = (BTreeMap::new(), BTreeMap::new());
                for (b, bytes) in batch::split(&read) {
                    whole.insert(b.base, bytes);
                    if b.is_empty() {
                        continue;
                    }
                    let codec = crate::protocol::codec::Codec::of(b.attributes).unwrap();
                    let mut plain = bytes[..batch::HEAD].to_vec();
                    let mut opened = crate::protocol::codec::open(codec, &bytes[batch::HEAD..]).unwrap();
                    io::Read::read_to_end(&mut opened, &mut plain).unwrap();
                    plain[22] &= !7;
                    let len = plain.len() as i32 - 12;
                    plain[8..12].copy_from_slice(&len.to_be_bytes());
                    for r in batch::records(&plain) {
                        let sent = self.all[&(slot, r.offset)].as_ref();
                        let Some(sent) = sent else { continue };
                        assert_eq!((r.time, r.key, r.value), (sent.0, sent.1.as_deref(), sent.2.as_deref()));
                        assert!(b.max_time >= r.time);
                        if r.offset >= start
                            && let Some(key) = r.key
                        {
                            now.insert(key.to_vec(), r.value.map(<[u8]>::to_vec));
                        }
                    }
                }
                let mut wanted = BTreeMap::new();
                for (_, sent) in self.all.range((slot, start)..(slot, end)) {
                    if let Some((_, Some(key), value)) = sent {
                        wanted.insert(key.clone(), value.clone());
                    }
                }
                for ((_, base), bytes) in self.broken.range((slot, start)..(slot, end)) {
                    assert_eq!(whole.get(base), Some(&&bytes[..]), "slot {slot}: what nobody can read stays as it is");
                }
                let live = |all: &BTreeMap<Vec<u8>, Option<Vec<u8>>>| -> BTreeMap<_, _> {
                    all.iter().filter(|x| x.1.is_some()).map(|(k, v)| (k.clone(), v.clone())).collect()
                };
                assert_eq!(live(&now), live(&wanted), "slot {slot}");
                // Whoever has read the older record in the last moments can still find out that the key was deleted.
                for key in wanted.iter().filter(|k| k.1.is_none() && !now.contains_key(k.0)).map(|k| k.0) {
                    let is_it = |x: &(&(u64, i64), &Option<Sent>)| {
                        x.1.as_ref().is_some_and(|sent| sent.1.as_ref() == Some(key))
                    };
                    let last = self.all.range((slot, start)..(slot, end)).rfind(is_it).unwrap().0.1;
                    let since =
                        self.moved[slot as usize].iter().find(|m| m.0 > last).expect("it was never compacted").1;
                    let stays = self.marks[slot as usize];
                    assert!(since + stays <= self.now, "slot {slot}: the mark at {last} is gone after {since}");
                }
                // The questions about times get the same answer as from everything that is there.
                let time = self.now - self.random.below(400) as i64;
                let first = |time| batch::split(&read).find_map(|(_, b)| batch::find_time(b, start, time));
                assert_eq!(self.archive.find_time(slot, start, time).unwrap(), first(time), "slot {slot}, {time}");
                let latest = batch::split(&read).filter_map(|(_, b)| batch::latest(b, start)).max();
                assert_eq!(self.archive.find_latest(slot, start).unwrap(), latest.and_then(first), "slot {slot}");
                let old = self.archive.expired(slot, time, -1).unwrap();
                let is_old = |b: &Batch| b.is_empty() || b.max_time < time;
                assert!(batch::split(&read).filter(|b| b.0.base < old).all(|b| is_old(&b.0)), "slot {slot} is too new");
            }
        }

        /// The server starts again, sometimes with other settings. Then its steps are longer or shorter than those that have written the files.
        fn restart(&mut self) {
            let mut sizes = (self.archive.long, self.archive.large);
            if self.random.below(3) == 0 {
                sizes.1 = 1 << (13 + self.random.below(5));
            }
            // A merged segment that does not count yet has another name, and a start does not find it.
            if let Some((new, ..)) = self.archive.tally.lock().unwrap().pending.take() {
                self.store.give_up(new);
            }
            // The same is true of what the compaction has written.
            if let Some(step) = self.archive.work.lock().unwrap().step.take() {
                step.new.iter().for_each(|new| self.store.give_up(new.0));
            }
            let (archive, last) = Archive::open(self.store.clone(), sizes, OURS).unwrap();
            assert_eq!(last.is_some(), self.chunk > 0);
            self.archive = archive;
        }
    }

    #[test]
    fn the_newest_record_of_each_key_stays() {
        let number = |name, other| std::env::var(name).map_or(other, |s| s.parse::<u64>().unwrap());
        let first = number("FIRST", 1);
        let seeds = first..first + number("RUNS", 60);
        let mut gone = 0;
        for seed in seeds {
            let mut s = Story::new(seed);
            for _ in 0..1 + s.random.below(30) {
                match s.random.below(10) {
                    0 => s.restart(),
                    1 => {
                        let slot = s.random.below(s.rows.len() as u64) as usize;
                        let end = s.rows[slot].end;
                        let new = s.starts[slot].max(s.random.below(end as u64 + 1) as i64);
                        s.starts[slot] = if s.random.below(8) == 0 { i64::MAX } else { new };
                        s.wants.retain(|w| s.starts[w.slot as usize] < i64::MAX);
                    }
                    2 => s.now += 1000,
                    3 => s.wants.iter_mut().for_each(|w| w.young = s.now - 50),
                    4 => s.wants.iter_mut().for_each(|w| (w.young, w.old) = (i64::MAX, s.now - 50)),
                    _ => s.add(),
                }
                s.clean();
                let steps = s.random.below(6);
                s.compact(steps);
                s.check();
            }
            // At the end every key is there once, as far as the records came to the sides.
            s.wants.iter_mut().for_each(|w| (w.young, w.ratio) = (i64::MAX, 0.));
            assert!(s.compact(5000), "it never ends, seed {seed}");
            s.check();
            let sides = s.archive.segments.read().unwrap().sides.clone();
            for w in s.wants.clone() {
                let (start, clean) = (s.starts[w.slot as usize], sides.end(w.slot));
                let mut seen = BTreeSet::new();
                for (b, bytes) in batch::split(&s.read(w.slot, start)).filter(|b| b.0.base < clean && !b.0.is_empty()) {
                    let _ = batch::keys(bytes, true, |k| {
                        assert!(s.all[&(w.slot, k.offset)].is_none() || seen.insert(k.key), "seed {seed}, {b:?}");
                        true
                    });
                }
                gone += (clean - start).max(0) - seen.len() as i64;
            }
            // Every number is right, and nobody is left who does not need anything.
            let batches = s.archive.batches().unwrap();
            for p in &sides.parts {
                let live = batches.iter().filter(|b| b.0 == p.slot && Batch::head(&b.1).unwrap().base < p.end);
                assert_eq!(p.live, live.map(|b| b.1.len() as i64).sum::<i64>(), "seed {seed}, slot {}", p.slot);
                // Others in the same file may not be worth it yet.
                let size: u64 = sides.of(p.slot, i64::MIN).iter().map(Side::size).sum();
                let is_there = s.starts[p.slot as usize] < p.end;
                assert!(is_there || 2 * p.live < size as i64, "seed {seed}, slot {} is gone", p.slot);
            }
            let files = s.store.segments.lock().unwrap().keys().filter(|id| **id >= SIDE).count();
            assert_eq!(files, sides.files.len(), "seed {seed}");
            // The segments are not needed any more, and later the marks of deleted keys are not either.
            while s.archive.merge(&s.start(), &mut Gone::new()).unwrap() != Merge::Nothing {}
            s.archive.clean(&s.start(), s.rows.len() as u64).unwrap();
            let left = s.archive.segments.read().unwrap().ids.clone();
            assert!(left.len() <= 1, "seed {seed}: the segments {left:?} are left, {:?}, {:?}", s.rows, sides.parts);
            s.now += 200_000;
            assert!(s.compact(5000), "it never ends, seed {seed}");
            s.check();
            for w in s.wants.clone() {
                let (start, clean) = (s.starts[w.slot as usize], s.archive.compacted(w.slot));
                for (_, bytes) in batch::split(&s.read(w.slot, start)).filter(|b| b.0.base < clean && !b.0.is_empty()) {
                    let is_whole = batch::keys(bytes, false, |_| true).is_ok();
                    let _ = batch::keys(bytes, false, |k| {
                        assert!(k.value || !is_whole, "seed {seed}, slot {}: the mark at {} stays", w.slot, k.offset);
                        true
                    });
                }
            }
        }
        assert!(gone > 100, "{gone}");
    }

    /// One partition with a long batch at the times 10, 20 and so on, each with the same key.
    /// All that is there gets compacted at once.
    const ANY: Want = Want { slot: 0, ratio: 0., young: i64::MAX, old: i64::MIN, stable: i64::MAX, marks: 0 };

    fn plain(batches: i64) -> (Arc<Memory>, Archive) {
        let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
        let archive = Archive::new(store.clone(), List::default(), (300, 1 << 20), OURS);
        let mut row = Row::default();
        for n in 0..batches {
            let mut one = batch::build(&[(10 + 10 * n, b"k", &[n as u8; 5000])], -1, -1, -1);
            one[..8].copy_from_slice(&n.to_be_bytes());
            row = Row { end: n + 1, bytes: row.bytes + one.len() as i64, max_time: 10 + 10 * n, ..row };
            settle(&archive, 1 + n as u64, &[(0, n, n as u64, one)], &[row], 1 + n as u64);
        }
        (store, archive)
    }

    /// A few bytes can be so many when they are opened that nobody else could clean for a long time, and the memory would be gone.
    #[test]
    fn what_opens_to_very_much_takes_many_steps() {
        let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
        let archive = Archive::new(store, List::default(), (300, 64 << 10), OURS);
        let (most, mut row, zeros) = (4 * (64 << 10), Row::default(), vec![0; 60_000]);
        for n in 0..100 {
            let key = n.to_string();
            let one = batch::build(&[(n, key.as_bytes(), &zeros)], -1, -1, -1);
            let mut one = batch::pack(&one, Codec::Zstd).unwrap();
            assert!(one.len() < 200, "{}", one.len());
            one[..8].copy_from_slice(&n.to_be_bytes());
            row = Row { end: n + 1, bytes: row.bytes + one.len() as i64, max_time: n, ..row };
            settle(&archive, 1 + n as u64, &[(0, n, n as u64, one)], &[row], 1 + n as u64);
        }
        let mut steps = 0;
        while archive.compact(&[ANY], 1000, &|_| 0).unwrap() != Merge::Nothing {
            let opened = archive.opened.swap(0, Relaxed);
            assert!(opened <= 2 * most + 4 * 61_000, "{opened} bytes in one step");
            steps += 1;
        }
        assert!(archive.compacted(0) == 100 && steps > 20, "{steps} steps up to {}", archive.compacted(0));
        assert_eq!(archive.moved().last(), Some(&(0, 100)));
        assert!(archive.moved().is_empty());
    }

    fn kept(archive: &Archive, end: i64) -> Vec<i64> {
        let list = archive.segments.read().unwrap().clone();
        let ids: Vec<_> = list.sides.files.iter().map(|f| f.id).collect();
        let mut found = Vec::new();
        archive
            .each(&mut Shelf::default(), &ids, (0, 0, end), &mut |b, bytes, _| {
                if !b.is_empty() {
                    batch::keys(bytes, true, |k| {
                        found.push(k.offset);
                        true
                    })?;
                }
                Ok(true)
            })
            .unwrap();
        found
    }

    fn finish(archive: &Archive, order: &Order, now: i64) -> u64 {
        let orders = Orders { ranges: vec![(0..1, order.clone())], ..Default::default() };
        let mut turns = 0;
        for _ in 0..5000 {
            let want = Want { marks: 100, ..ANY };
            if archive.compact_by(&[want], &orders, now, &|_| 0, &Gone::new()).unwrap() == Merge::Nothing {
                return turns;
            }
            if let Some(pass) = &archive.work.lock().unwrap().pass {
                turns = turns.max(pass.keys.huge.as_ref().map_or(0, |h| h.turn + 1));
            }
        }
        panic!("compaction never finished")
    }

    #[test]
    fn versions_in_a_header_can_override_order_and_time() {
        let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
        let archive = Archive::new(store, List::default(), (300, 64 << 10), OURS);
        let mut row = Row::default();
        let order = Order::Header("v".into());
        let keys = [b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i"];
        for round in 0..2 {
            let records: Vec<batch::Written> = keys
                .iter()
                .enumerate()
                .map(|(i, key)| (100 + round, Some(&key[..]), (i != 7 || round != 0).then_some(&b"value"[..])))
                .collect();
            let long = |n: i64| Some(n.to_be_bytes().to_vec());
            let mut bytes = batch::versions(&records, |i| {
                if round == 0 {
                    return vec![(b"v", long([5, i64::MIN, -2, -3, 4, 6, 3, 20, -3][i]))];
                }
                match i {
                    0 => vec![(b"v", long(5))],
                    1 => vec![(b"vv", long(7))],
                    2 => vec![(b"v", Some(vec![1; 7]))],
                    3 => vec![(b"v", Some(vec![1; 9]))],
                    4 => vec![(b"v", long(-1))],
                    5 => vec![(b"v", long(8)), (b"v", None)],
                    6 => vec![(b"v", long(2)), (b"v", long(4)), (b"x", long(1))],
                    7 => vec![(b"v", long(19))],
                    _ => vec![(b"v", long(-1))],
                }
            });
            let base = row.end;
            bytes[..8].copy_from_slice(&base.to_be_bytes());
            row = Row { end: base + 9, bytes: row.bytes + bytes.len() as i64, max_time: 100 + round, ..row };
            settle(&archive, 1 + round as u64, &[(0, base, 0, bytes)], &[row], 1 + round as u64);
            finish(&archive, &order, 1000 + round);
        }
        assert_eq!(kept(&archive, row.end), [1, 2, 3, 4, 5, 7, 9, 15, 17]);
        finish(&archive, &order, 1101);
        assert_eq!(kept(&archive, row.end), [1, 2, 3, 4, 5, 9, 15, 17]);
    }

    #[test]
    fn versions_in_many_passes_match_a_map_of_the_best_record_of_each_key() {
        for seed in 1..=8 {
            let mut random = Random(seed);
            let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
            let sizes = (300, 16 << 10);
            let mut archive = Archive::new(store.clone(), List::default(), sizes, OURS);
            let mut row = Row::default();
            let mut best = BTreeMap::new();
            let mut turns = 0;
            for (chunk, count) in [6, 12, 310, 280, 9, 390, 128, 60].into_iter().enumerate() {
                let order =
                    if (chunk as u64 + seed).is_multiple_of(3) { Order::Timestamp } else { Order::Header("v".into()) };
                let keys: Vec<_> = (0..count).map(|_| random.below(256).to_be_bytes()).collect();
                let time = |n: i64| (n * 19 + 13) % 53;
                let version = |n: i64| (n % 7 != 0).then_some((n * 17 + 10) % 31 - 15);
                let value = |n: i64| (n % 13 != 1).then_some(&b"long enough to need several files"[..]);
                let base = row.end;
                let records: Vec<batch::Written> = (base..)
                    .zip(&keys)
                    .map(|(n, key)| {
                        let priority = |i| match order {
                            Order::Timestamp => (Some(time(i)), i),
                            _ => (version(i), i),
                        };
                        let old = best.entry(*key).or_insert(n);
                        if priority(n) > priority(*old) {
                            *old = n;
                        }
                        (time(n), Some(&key[..]), value(n))
                    })
                    .collect();
                let plain = batch::versions(&records, |i| {
                    vec![(b"v", version(base + i as i64).map(|x| x.to_be_bytes().to_vec()))]
                });
                let mut bytes = batch::pack(&plain, Codec::ALL[chunk % 4]).unwrap();
                bytes[..8].copy_from_slice(&base.to_be_bytes());
                row = Row { end: base + count, bytes: row.bytes + bytes.len() as i64, max_time: 52, ..row };
                settle(&archive, 1 + chunk as u64, &[(0, base, 0, bytes)], &[row], 1 + chunk as u64);
                turns = turns.max(finish(&archive, &order, 1000));
                assert_eq!(archive.compacted(0), row.end);
                let mut wanted: Vec<_> = best.values().copied().collect();
                wanted.sort_unstable();
                assert_eq!(kept(&archive, row.end), wanted, "seed {seed} chunk {chunk}");
                if chunk == 3 {
                    archive = Archive::open(store.clone(), sizes, OURS).unwrap().0;
                }
            }
            assert!(turns >= 4);
        }
    }

    #[test]
    fn versions_keep_the_order_of_a_pass_until_the_next_one() {
        let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
        let archive = Archive::new(store, List::default(), (300, 8192), OURS);
        let mut row = Row::default();
        let stamp = Order::Timestamp;
        let orders = Orders { ranges: vec![(0..1, stamp)], ..Default::default() };
        let changed = Order::Header("v".into());
        let data = vec![7; 3000];
        for round in 0..2 {
            let mut bytes = batch::versions(&[(20, Some(b"a"), Some(&data)), (10, Some(b"a"), Some(&data))], |i| {
                vec![(b"v", Some((i as i64).to_be_bytes().to_vec()))]
            });
            let base = row.end;
            bytes[..8].copy_from_slice(&base.to_be_bytes());
            row = Row { end: base + 2, bytes: row.bytes + bytes.len() as i64, max_time: 20, ..row };
            settle(&archive, 1 + round, &[(0, base, 0, bytes)], &[row], 1 + round);
            if round == 0 {
                archive.compact_by(&[ANY], &orders, 1000, &|_| 0, &Gone::new()).unwrap();
                assert!(archive.work.lock().unwrap().pass.is_some());
            }
            finish(&archive, &changed, 1000);
            assert_eq!(kept(&archive, row.end), [if round == 0 { 0 } else { 3 }]);
        }
    }

    /// A deleted key with a high version, and later one with a lower version in a batch that makes the partition large. It moves out of the file that it
    /// shares with another one first, and that must not make the server forget that the key was deleted.
    #[test]
    fn a_delete_with_a_high_version_wins_while_its_partition_gets_files_of_its_own() {
        let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
        let sizes = (300, 16 << 10);
        let archive = Archive::new(store.clone(), List::default(), sizes, OURS);
        let version = |n: i64| vec![(&b"v"[..], Some(n.to_be_bytes().to_vec()))];
        let orders = Orders { ranges: vec![(0..2, Order::Header("v".into()))], ..Default::default() };
        let wants = [0, 1].map(|slot| Want { slot, marks: 100, ..ANY });
        let all = |archive: &Archive, now| {
            for _ in 0..100 {
                if archive.compact_by(&wants, &orders, now, &|_| 0, &Gone::new()).unwrap() == Merge::Nothing {
                    return;
                }
            }
            panic!("it never ends");
        };
        let one = batch::versions(&[(10, Some(b"gone"), None), (10, Some(b"here"), Some(b"1"))], |_| version(9));
        let other = batch::versions(&[(10, Some(b"b"), Some(b"1"))], |_| version(1));
        let row = |slot, end, bytes| Row { slot, start: 0, end, bytes, max_time: 10 };
        let rows = [row(0, 2, one.len() as i64), row(1, 1, other.len() as i64)];
        settle(&archive, 1, &[(0, 0, 0, one), (1, 0, 0, other)], &rows, 1);
        all(&archive, 1000);
        assert_eq!(kept(&archive, 2), [0, 1]);
        let mut late = batch::versions(&[(20, Some(b"gone"), Some(&[7; 9000]))], |_| version(8));
        late[..8].copy_from_slice(&2i64.to_be_bytes());
        let rows = [row(0, 3, rows[0].bytes + late.len() as i64), rows[1]];
        settle(&archive, 2, &[(0, 2, 0, late)], &rows, 2);
        // Stop after rewriting the old side, before the losing record moves out of the segment.
        assert!((0..100).any(|_| {
            archive.compact_by(&wants, &orders, 2000, &|_| 0, &Gone::new()).unwrap();
            archive.work.lock().unwrap().pass.as_ref().is_some_and(|p| p.at >= 2 && p.read == 3)
        }));
        assert_eq!(archive.compacted(0), 2);
        drop(archive);
        let archive = Archive::open(store, sizes, OURS).unwrap().0;
        all(&archive, 2000);
        assert_eq!(archive.compacted(0), 3);
        assert_eq!(kept(&archive, 3), [1], "the old version of a deleted key is there again");
    }

    #[test]
    fn a_delete_waits_for_the_journal_and_every_turn_of_a_large_batch() {
        for count in [1, 250] {
            let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
            let sizes = (300, 16 << 10);
            let mut archive = Archive::new(store.clone(), List::default(), sizes, OURS);
            let order = Order::Timestamp;
            let gone = batch::versions(&[(9, Some(b"key"), None)], |_| vec![]);
            let mut row = Row { end: 1, bytes: gone.len() as i64, max_time: 9, ..Default::default() };
            settle(&archive, 1, &[(0, 0, 0, gone)], &[row], 1);
            finish(&archive, &order, 1000);

            // Version 8 arrived before the deadline but its chunk is still open.
            let end = 1 + count;
            let orders = Orders { ranges: vec![(0..1, order.clone())], ends: vec![(0, end)] };
            let want = Want { marks: 100, ..ANY };
            for now in [1100, 2000] {
                assert_eq!(archive.compact_by(&[want], &orders, now, &|_| 0, &Gone::new()).unwrap(), Merge::Nothing);
                assert_eq!(kept(&archive, 1), [0]);
            }
            drop(archive);
            archive = Archive::open(store, sizes, OURS).unwrap().0;
            let keys: Vec<_> = (1..count).map(i64::to_be_bytes).collect();
            let mut records: Vec<batch::Written> = vec![(8, Some(b"key"), Some(b"late"))];
            records.extend(keys.iter().map(|k| (8, Some(&k[..]), Some(&b"ok"[..]))));
            let mut later = batch::versions(&records, |_| vec![]);
            later[..8].copy_from_slice(&1i64.to_be_bytes());
            row = Row { end, bytes: row.bytes + later.len() as i64, ..row };
            settle(&archive, 2, &[(0, 1, 1, later)], &[row], 2);
            let turns = finish(&archive, &order, 3000);
            assert_eq!(turns > 1, count > 1);
            assert_eq!(kept(&archive, end), (2..end).collect::<Vec<_>>());
            assert!(archive.work.lock().unwrap().expiring.is_empty());
        }
    }

    /// Somebody writes to the topic all the time, so there are new records at every step. The marks of deleted keys have to go nevertheless.
    #[test]
    fn marks_go_although_new_records_never_end() {
        for order in [None, Some(Order::Timestamp), Some(Order::Header("v".into()))] {
            for size in [10, 3000] {
                let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
                let archive = Archive::new(store, List::default(), (300, 16 << 10), OURS);
                let mut orders =
                    Orders { ranges: order.iter().map(|o| (0..1, o.clone())).collect(), ..Default::default() };
                let (mut row, value) = (Row::default(), vec![7; size]);
                let gone = (0..120).find(|n: &i64| {
                    let key = (n % 5).to_be_bytes();
                    let record =
                        if *n == 0 { (0, Some(&b"gone"[..]), None) } else { (*n, Some(&key[..]), Some(&value[..])) };
                    let mut one = batch::versions(&[record], |_| vec![(b"v", Some(n.to_be_bytes().to_vec()))]);
                    one[..8].copy_from_slice(&n.to_be_bytes());
                    row = Row { end: n + 1, bytes: row.bytes + one.len() as i64, max_time: *n, ..row };
                    settle(&archive, 1 + *n as u64, &[(0, *n, 0, one)], &[row], 1 + *n as u64);
                    // There is always another record in the open chunk.
                    orders.ends = vec![(0, row.end + 1)];
                    let want = Want { marks: 100, ..ANY };
                    archive.compact_by(&[want], &orders, 1000 + 10 * n, &|_| 0, &Gone::new()).unwrap();
                    archive.compacted(0) > 0 && kept(&archive, archive.compacted(0)).first() != Some(&0)
                });
                assert!(gone.is_some(), "the mark stays for ever: {order:?}, {size} bytes");
            }
        }
    }

    /// New records have to wait here before they may be compacted. The marks of deleted keys go when their time is over, but until the records of that
    /// moment can be compared, nobody writes everything again for each new one. One key gets old versions all the time, and only its own mark may stay.
    #[test]
    fn marks_do_not_make_every_new_record_a_reason_to_write() {
        for (order, lag) in [(None, 400), (Some(Order::Timestamp), 0), (Some(Order::Timestamp), 400)] {
            let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
            let archive = Archive::new(store, List::default(), (300, 16 << 10), OURS);
            let mut orders = Orders { ranges: order.iter().map(|o| (0..1, o.clone())).collect(), ..Default::default() };
            let (mut row, mut most, mut written) = (Row::default(), 0, 0);
            for n in 0..400i64 {
                let (now, key) = (1000 + 10 * n, n.to_be_bytes());
                let old = (if n == 0 { 1 << 40 } else { now }, Some(&b"old"[..]), (n > 0).then_some(&b"value"[..]));
                let mut one = batch::versions(&[old, (now, Some(&key[..]), None)], |_| vec![]);
                one[..8].copy_from_slice(&row.end.to_be_bytes());
                row = Row { end: row.end + 2, bytes: row.bytes + one.len() as i64, max_time: now, ..row };
                settle(&archive, 1 + n as u64, &[(0, row.end - 2, 0, one)], &[row], 1 + n as u64);
                orders.ends = vec![(0, row.end)];
                let young = if lag == 0 { i64::MAX } else { now - lag };
                let want = Want { marks: 100, young, ratio: 0.5, ..ANY };
                let next = || archive.segments.read().unwrap().sides.next;
                let before = next();
                while archive.compact_by(&[want], &orders, now, &|_| 0, &Gone::new()).unwrap() != Merge::Nothing {}
                written += (next() != before) as usize;
                most = most.max(kept(&archive, archive.compacted(0)).len());
            }
            assert!(written <= 100 && most <= 100, "{order:?}, {lag} ms: {written} of 400 times, {most} marks");
        }
    }

    /// The keys of one batch may need more memory than there is for all of them, however it was packed.
    #[test]
    fn a_batch_with_very_many_keys_does_not_take_more_memory() {
        let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
        let archive = Archive::new(store, List::default(), (300, 64 << 10), OURS);
        let (most, mut row, mut all) = (archive.most_keys(), Row::default(), BTreeMap::new());
        let key = |n: i64| (n * n % 7919).to_string();
        for (chunk, count) in [300, 300, 9000, 5, 6000].into_iter().enumerate() {
            let keys: Vec<String> = (row.end..row.end + count).map(key).collect();
            let value = |n: i64| (n % 5 > 0).then_some(&b"value"[..]);
            let texts: Vec<batch::Written> =
                (row.end..).zip(&keys).map(|(n, key)| (n, Some(key.as_bytes()), value(n))).collect();
            let mut one = batch::pack(&batch::build_any(&texts, -1, -1, -1), Codec::Zstd).unwrap();
            one[..8].copy_from_slice(&row.end.to_be_bytes());
            all.extend(keys.into_iter().zip(row.end..));
            let end = row.end + count;
            row = Row { end, bytes: row.bytes + one.len() as i64, max_time: end - 1, ..row };
            settle(&archive, 1 + chunk as u64, &[(0, end - count, 0, one)], &[row], 1 + chunk as u64);
        }
        let mut turns = 0;
        // The marks of deleted keys go with the second look.
        for now in [1000, 1001] {
            while archive.compact(&[ANY], now, &|_| 0).unwrap() != Merge::Nothing {
                if let Some(pass) = &archive.work.lock().unwrap().pass {
                    turns = turns.max(pass.keys.huge.as_ref().map_or(0, |h| h.turn + 1));
                    assert!(pass.keys.all.len() < most * 3 / 2, "{} keys in memory", pass.keys.all.len());
                }
            }
        }
        assert!(archive.compacted(0) == row.end && turns >= 5, "{turns} turns up to {}", archive.compacted(0));
        let mut found = Vec::new();
        let list = archive.segments.read().unwrap().clone();
        let ids: Vec<u64> = list.sides.files.iter().map(|f| f.id).collect();
        let mut look = |b: &Batch, bytes: &[u8], _| {
            if !b.is_empty() {
                batch::read_keys(bytes, true, &mut 0, |k| {
                    found.push(k.offset);
                    true
                })?;
            }
            Ok(true)
        };
        archive.each(&mut Shelf::default(), &ids, (0, 0, row.end), &mut look).unwrap();
        let mut wanted: Vec<i64> = all.into_values().filter(|n| n % 5 > 0).collect();
        wanted.sort();
        assert_eq!(found, wanted);
    }

    /// Somebody has removed the list, or did not copy it. The files that it named hold the only copy of these records.
    #[test]
    fn files_without_their_list_stay() {
        let (store, archive) = plain(5);
        while archive.compact(&[ANY], 1000, &|_| 0).unwrap() != Merge::Nothing {}
        let count = || store.segments.lock().unwrap().keys().filter(|id| **id >= SIDE).count();
        let (before, list) = (count(), store.sides.lock().unwrap().take());
        let open = || Archive::open(store.clone(), (300, 1 << 20), OURS).map(|a| a.0.compacted(0));
        assert!(before > 0 && open().unwrap_err().to_string().contains("compact.list"));
        assert_eq!(count(), before);
        *store.sides.lock().unwrap() = list;
        assert_eq!((open().unwrap(), count()), (5, before));
        // One that no list names goes, but not before the rest of the folder is known to be good.
        let change = |id: u64, bytes| store.segments.lock().unwrap().insert(id, bytes);
        let last = *store.segments.lock().unwrap().keys().rfind(|id| **id < SIDE).unwrap();
        change(SIDE | 99, Vec::new());
        let good = change(last, vec![0; 4096]).unwrap();
        assert!(open().is_err());
        assert_eq!(count(), before + 1);
        change(last, good);
        assert_eq!((open().unwrap(), count()), (5, before));
    }

    /// After a start with smaller chunks, a file that several partitions share can be larger than a whole step. With `size` bytes for each of them, some
    /// move out of it, or new records come to all of them.
    fn leave_a_large_file(slots: u64, size: usize) {
        let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
        let wants: Vec<Want> = (0..slots).map(|slot| Want { slot, ..ANY }).collect();
        let add = |archive: &Archive, n: i64| {
            let one = |slot| {
                // The last partition has the same key again.
                let key = [if slot == slots - 1 { 0 } else { n as u8 }];
                let mut one = batch::build(&[(n, &key, &vec![slot as u8; size])], -1, -1, -1);
                one[..8].copy_from_slice(&n.to_be_bytes());
                (slot, n, n as u64 * slots + slot, one)
            };
            let all: Vec<_> = (0..slots).map(one).collect();
            let row = |b: &(u64, i64, u64, Vec<u8>)| Row {
                slot: b.0,
                end: n + 1,
                bytes: (n + 1) * b.3.len() as i64,
                max_time: n,
                ..Default::default()
            };
            settle(archive, 1 + n as u64, &all, &all.iter().map(row).collect::<Vec<_>>(), (n as u64 + 1) * slots);
        };
        let archive = Archive::new(store.clone(), List::default(), (300, 1 << 20), OURS);
        add(&archive, 0);
        while archive.compact(&wants, 1000, &|_| 0).unwrap() != Merge::Nothing {}
        let large = 1 << 17;
        let files = archive.segments.read().unwrap().sides.files.clone();
        assert!(files.len() == 1 && files[0].size() > large && !files[0].is_own());

        let archive = Archive::open(store.clone(), (300, large), OURS).unwrap().0;
        add(&archive, 1);
        // First there is no space to write such a file again.
        store.taken.store(u64::MAX, Relaxed);
        (0..5).for_each(|_| _ = archive.compact(&wants, 1000, &|_| 0).unwrap());
        store.taken.store(0, Relaxed);
        while archive.compact(&wants, 1000, &|_| 0).unwrap() != Merge::Nothing {}
        for slot in 0..slots {
            assert_eq!(archive.compacted(slot), 2, "partition {slot} waits for ever");
            let found = [0, 1].map(|at| archive.read(slot, at..2, 1).unwrap());
            for (at, found) in found.iter().enumerate() {
                let [Slice::Here(b)] = &found[..] else { panic!("record {at} of partition {slot} is gone") };
                let b = Batch::whole(b).unwrap();
                assert_eq!((b.base, b.is_empty()), (at as i64, (slot, at) == (slots - 1, 0)), "partition {slot}");
            }
        }
    }

    #[test]
    fn who_shares_a_file_larger_than_a_step_moves_out_without_the_records_of_others() {
        leave_a_large_file(4, 60_000);
    }

    #[test]
    fn who_shares_a_file_larger_than_a_step_can_stay() {
        leave_a_large_file(16, 15_000);
    }

    #[test]
    fn a_topic_says_when_its_records_are_compacted() {
        let any = ANY;
        // `ends`: how far each of the wants gets, one after the other.
        let after = |wants: &[Want], ends: &[i64]| {
            let archive = plain(10).1;
            for (want, end) in wants.iter().zip(ends) {
                while archive.compact(&[*want], 1000, &|_| 0).unwrap() != Merge::Nothing {}
                assert_eq!(archive.compacted(0), *end, "{want:?}");
            }
        };
        after(&[any], &[10]);
        // The one from the time 60 on is too young.
        after(&[Want { young: 60, ..any }, Want { young: 61, ..any }], &[5, 6]);
        // One new one to one old one is not enough, and those that are too young do not count.
        after(&[Want { young: 50, ..any }, Want { young: 60, ratio: 0.6, ..any }], &[4, 4]);
        // Four new ones to one old one, and then five to one, are not enough.
        let some = Want { ratio: 0.9, ..any };
        after(&[Want { young: 50, ..any }, Want { young: 91, ..some }, Want { young: 101, ..some }], &[4, 4, 4]);
        after(&[Want { young: 50, ..any }, Want { ratio: 0.8, ..any }], &[4, 10]);
        // The oldest of the new ones, from the time 50, has waited for too long.
        after(&[Want { young: 50, ..any }, Want { old: 50, ..some }, Want { old: 51, ..some }], &[4, 4, 10]);
    }

    /// It makes nothing old, and it does not hide that the records after it are.
    #[test]
    fn what_was_left_out_does_not_say_how_old_the_others_are() {
        for together in [true, false] {
            let archive = plain(4).1;
            while archive.compact(&[ANY], 1000, &|_| 0).unwrap() != Merge::Nothing {}
            let mut one = batch::build(&[(70, b"k", &[7; 5000])], -1, -1, -1);
            one[..8].copy_from_slice(&6i64.to_be_bytes());
            let before = Row { end: 6, bytes: 30_000, max_time: 40, ..Row::default() };
            let after = Row { end: 7, bytes: 30_000 + one.len() as i64, max_time: 70, ..before };
            let (hole, record) = ((0, 4, 4, batch::skip(4..6)), (0, 6, 5, one));
            if together {
                settle(&archive, 5, &[hole, record], &[after], 6);
            } else {
                settle(&archive, 5, &[hole], &[before], 5);
                settle(&archive, 6, &[record], &[after], 6);
            }
            for (old, end) in [(70, 4), (71, 7)] {
                while archive.compact(&[Want { ratio: 0.99, old, ..ANY }], 1000, &|_| 0).unwrap() != Merge::Nothing {}
                assert_eq!(archive.compacted(0), end, "{old}, in one segment: {together}");
            }
        }
    }

    #[test]
    fn a_start_reads_the_list_of_the_sides() {
        let (store, archive) = plain(5);
        while archive.compact(&[ANY], 1000, &|_| 0).unwrap() != Merge::Nothing {}
        let sizes = (300, 1 << 20);
        let open = |cluster| Archive::open(store.clone(), sizes, cluster).map(|a| a.0.compacted(0));
        assert_eq!(open(OURS).unwrap(), 5);
        let list = store.sides.lock().unwrap().clone().unwrap();
        for i in 0..list.len() {
            let mut b = list.clone();
            b[i] ^= 1;
            *store.sides.lock().unwrap() = Some(b);
            assert!(open(OURS).is_err(), "nobody notices that byte {i} is damaged");
            *store.sides.lock().unwrap() = Some(list[..i].to_vec());
            assert!(open(OURS).is_err(), "nobody notices that it ends at {i}");
        }
        let theirs = Sides::read(&list, OURS).unwrap().write(Uuid([8; 16]));
        *store.sides.lock().unwrap() = Some(theirs);
        assert!(open(OURS).err().unwrap().to_string().contains("another cluster"));
    }
}
