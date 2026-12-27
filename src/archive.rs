//! Segments: where records are kept.
//!
//! One chunk of the journal or several that follow each other become a segment. It has the number of the last one, and it never changes. Its layout:
//!
//! ```text
//! records | runs | marks | table | counts | changes | moments | times | about | list | tail
//! ```
//!
//! If the records of each partition already lie together in long pieces, they stay as they are, and only what is missing is made: a sorted copy of
//! the short pieces, and the index. Where writes wait for the disk, such records stay in the file of the chunk, so they are written once.
//! Otherwise the segment begins with a copy of its chunks, right from their memory. Of many short pieces the segment has a copy that is sorted by
//! partition. In both cases it does not need the files of its chunks any more.
//!
//! A *run* says where records of one partition lie next to each other, *marks* point into long runs. The *table* has a row for every partition
//! that existed, with its state after this segment. Rows only ever grow from one segment to the next, so a binary search over the segments finds
//! any offset, any time and any amount of bytes. Nothing about old segments has to be read at the start or kept in memory. The *changes* rebuild
//! the rest of the state: topics, groups, producers. The *counts* say how far each cell has come in the journal. The last segment together with
//! the journal after it is all that a start needs. The *moments* say of each batch how many records and other changes came before it, see `journal`.
//! They are in the order of the runs, as distances from the first moment of the segment, and runs and marks know which of them is theirs. The *times*
//! say when that was, so that the moment of any time can be found.
//!
//! Everything behind the records is a *part*. The *list* has a row for each of them: what it is, where it lies, its checksum, and whether one has to
//! understand it. So a later version can add parts. *About* holds a few numbers on the segment itself. Whoever reads begins with the *tail*:
//!
//! ```text
//! place of the list (8 bytes) | number of parts (4) | checksum of the list and these 12 bytes (4) | zero (8) | MAGIC (8)
//! ```
use crate::{
    buf::{Buf, Bytes},
    journal::{BATCH, CHANGE, Kept, Mark as Position},
    protocol::{
        batch::{self, Batch},
        wire::{Reader, Uuid},
    },
    slice::{Part, Slice, Source},
};
use std::{
    collections::BTreeMap,
    io,
    ops::{Deref, Range, RangeInclusive},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
};

const MAGIC: u64 = 0x3554_4e45_4d47_4553;
const TAIL: usize = 32;
/// One read of so many bytes gets everything from `about` on. No version may need more for that.
const END: u64 = 512;
/// What a part is. No number ever gets another meaning.
const ABOUT: u32 = 1;
const RUNS: u32 = 2;
const MARKS: u32 = 3;
const TABLE: u32 = 4;
const COUNTS: u32 = 5;
const CHANGES: u32 = 6;
const MOMENTS: u32 = 7;
const TIMES: u32 = 8;
/// The flag of a part that one has to understand. Whoever does not know another one skips it.
const MUST: u32 = 1;
/// A flag of the moments: each of them has 8 bytes instead of 4. A batch of a few bytes can claim two billion records, and nobody looks into it.
const WIDE: u32 = 2;
/// The times have a pair for each so many milliseconds in which something came.
const PAIR: i64 = 100;
/// One read of old records gives up after this many segments, once it has something.
const SPAN: usize = 8;
/// Memory for the runs, marks and tables of segments that are read from.
const CACHE: usize = 64 << 20;

/// A position in a segment is one in its own file, or from here on one in the file of its chunk.
pub const IN_CHUNK: u64 = 1 << 48;

/// Where segments are kept: a folder, later also object storage.
pub trait Store: Send + Sync {
    /// The numbers of all complete segments, in order.
    fn list(&self) -> io::Result<Vec<u64>>;
    /// A new file for the segment of these chunks, of about this size. If it is an index, most records stay in the file of its only chunk.
    fn create(&self, chunks: RangeInclusive<u64>, index: bool, size: u64) -> io::Result<Box<dyn Sink + '_>>;
    /// From here on this segment exists, also after a power cut. Before this it does not exist at all. The journal needs its chunks no more.
    fn commit(&self, id: u64) -> io::Result<()>;
    /// Everything in the file of a chunk that is complete, if that is in memory.
    fn whole(&self, chunk: u64) -> Option<Bytes>;
    /// Lets others go on for a moment.
    fn wait(&self);
    /// Does some work for each of the numbers up to `count`, for many of them at once.
    fn all(&self, count: usize, work: &(dyn Fn(usize) -> io::Result<()> + Sync)) -> io::Result<()>;
    /// Up to which segment everything is on disk for certain.
    fn flushed(&self) -> u64;
    /// Whether this one is certainly as complete as it was when it was committed, although it may not have been flushed.
    fn kept(&self, id: u64) -> bool;
    /// The segment is not complete. Its chunk is a part of the journal again.
    fn revert(&self, id: u64) -> io::Result<()>;
    /// Whether the file with these chunks can stay as a part of a segment, if so many bytes of it are used.
    fn stays(&self, chunks: &RangeInclusive<u64>, used: u64) -> bool;
    /// The size of the segment's own file.
    fn size(&self, id: u64) -> io::Result<u64>;
    fn read(&self, id: u64, pos: u64, out: &mut [u8]) -> io::Result<()>;
    /// The file with this part, if the system has all of the part in its memory.
    fn near(&self, id: u64, pos: u64, len: u64) -> io::Result<Option<Arc<dyn Source>>>;
    /// Somebody will read this part soon.
    fn expect(&self, id: u64, pos: u64, len: u64) -> io::Result<()>;
    /// Nobody begins to read from it any more. What `near` has given out can still be read for as long as somebody has it.
    fn remove(&self, id: u64) -> io::Result<()>;
}

pub trait Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()>;
    /// The same for whole blocks that lie in blocks of memory. They come first.
    fn blocks(&mut self, all: &[Bytes]) -> io::Result<()>;
    /// The segment is complete.
    fn close(self: Box<Self>) -> io::Result<()>;
}

/// The state of one partition at some point in the journal.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[repr(C)]
pub struct Row {
    pub slot: u64,
    pub start: i64,
    pub end: i64,
    /// Bytes ever stored and the latest time of any record so far: both never go down. Records without a time count from when they were stored.
    pub bytes: i64,
    pub max_time: i64,
}

/// The whole state at one point in the journal.
#[derive(Debug, Default)]
pub struct Snapshot {
    pub table: Vec<Row>,
    pub changes: Vec<u8>,
    /// The moment of the first change after this point, see `journal`.
    pub moment: u64,
}

/// Chunks of the journal that are complete: all their groups, the state after the last one, and how far each cell has come there.
pub struct Settle {
    pub chunks: RangeInclusive<u64>,
    pub groups: Vec<Arc<Kept>>,
    pub snapshot: Snapshot,
    pub mark: Position,
    /// Somebody has this until the segment is there.
    pub hold: Arc<()>,
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[repr(C)]
struct Run {
    slot: u64,
    /// The first of its marks.
    mark: u32,
    /// The first of its batches, counted over all runs.
    batch: u32,
    first: i64,
    end: i64,
    pos: u64,
    len: u64,
    max_time: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[repr(C)]
struct Mark {
    first: i64,
    pos: u64,
    /// The latest time of the records from here to the next mark.
    max_time: i64,
    /// The batch that begins here, counted over all runs.
    batch: u32,
    zero: u32,
}

/// Fixed-size records are written as they lie in memory, on the machines this runs on always little-endian.
trait Plain: Copy + Default {}
impl Plain for Run {}
impl Plain for Mark {}
impl Plain for Row {}
impl Plain for About {}
impl Plain for Listed {}
impl Plain for u64 {}
impl Plain for u32 {}
impl Plain for u8 {}
const _: () = assert!(cfg!(target_endian = "little"));

fn raw<T: Plain>(x: &[T]) -> &[u8] {
    // SAFETY: the `Plain` types are `repr(C)` integers without padding.
    unsafe { std::slice::from_raw_parts(x.as_ptr().cast(), std::mem::size_of_val(x)) }
}

fn cooked<T: Plain>(b: &[u8]) -> Vec<T> {
    let mut out = vec![T::default(); b.len() / size_of::<T>()];
    // SAFETY: as above, every pattern of bits is a valid value, and `b` is at least as long as `out`.
    unsafe { std::ptr::copy_nonoverlapping(b.as_ptr(), out.as_mut_ptr().cast(), size_of_val(&out[..])) };
    out
}

#[derive(Debug, Default)]
struct Index {
    runs: Vec<Run>,
    marks: Vec<Mark>,
    table: Vec<Row>,
}

impl Index {
    /// The runs of one partition in the order of their offsets, each with its marks.
    fn runs(&self, slot: u64) -> impl Iterator<Item = (&Run, &[Mark])> {
        let from = self.runs.partition_point(|r| r.slot < slot);
        (from..self.runs.len()).take_while(move |i| self.runs[*i].slot == slot).map(|i| {
            let end = self.runs.get(i + 1).map_or(self.marks.len(), |r| r.mark as usize);
            (&self.runs[i], &self.marks[self.runs[i].mark as usize..end])
        })
    }

    /// Where the records of a partition from `start` on lie: a mark, and the position where the next piece begins.
    fn pieces(&self, slot: u64, start: i64) -> impl Iterator<Item = (&Mark, u64)> {
        self.runs(slot).flat_map(move |(run, marks)| {
            let next = |n: usize| marks.get(n + 1).map_or((run.end, run.pos + run.len), |m| (m.first, m.pos));
            marks
                .iter()
                .enumerate()
                .map(move |(n, m)| (m, next(n)))
                .filter(move |x| x.1.0 > start)
                .map(|(m, x)| (m, x.1))
        })
    }

    fn row(&self, slot: u64) -> Option<&Row> {
        self.table.binary_search_by_key(&slot, |r| r.slot).ok().map(|i| &self.table[i])
    }

    fn bytes(&self) -> usize {
        raw(&self.runs).len() + raw(&self.marks).len() + raw(&self.table).len()
    }
}

/// The indexes of segments, the last one that somebody needed first.
#[derive(Default)]
struct Cache(Vec<(u64, Arc<Index>)>);

impl Cache {
    fn get(&mut self, id: u64) -> Option<Arc<Index>> {
        let at = self.0.iter().position(|c| c.0 == id)?;
        self.0[..=at].rotate_right(1);
        Some(self.0[0].1.clone())
    }

    /// Those that nobody needed for the longest time go when there is too much.
    fn put(&mut self, id: u64, index: Arc<Index>) {
        self.0.insert(0, (id, index));
        let mut bytes = 0;
        self.0.retain(|c| {
            bytes += c.1.bytes();
            bytes <= CACHE || c.0 == id
        });
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[repr(C)]
struct About {
    /// How many chunks the segment was made of.
    chunks: u32,
    zero: u32,
    run: u64,
    span: u64,
    /// The first moment in it.
    first: u64,
    /// The one of the snapshot.
    next: u64,
    /// Whose it is, see `server::identity`. Nobody can mix up the files of two clusters.
    cluster: [u8; 16],
}

/// Where a part lies.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[repr(C)]
struct Listed {
    kind: u32,
    flags: u32,
    at: u64,
    len: u64,
    crc: u32,
    zero: u32,
}

impl Listed {
    /// Its content, out of a longer piece that begins at `from`. Nothing if that is not whole.
    fn take<T: Plain>(&self, from: u64, b: &[u8]) -> Option<Vec<T>> {
        let b = b.get(self.at.checked_sub(from)? as usize..)?.get(..self.len as usize)?;
        (crc32c::crc32c(b) == self.crc && b.len().is_multiple_of(size_of::<T>())).then(|| cooked(b))
    }
}

struct Foot {
    about: About,
    /// By their kinds, also those that this version does not know. None up to `CHANGES` is missing.
    parts: Vec<Listed>,
}

impl Foot {
    /// The list and the tail. They begin at the byte `at` of the segment.
    fn write(at: u64, parts: &[Listed]) -> Vec<u8> {
        let mut b = [raw(parts), &at.to_le_bytes(), &(parts.len() as u32).to_le_bytes()].concat();
        b.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
        b.extend_from_slice(raw(&[0, MAGIC]));
        b
    }

    /// `b` is everything from the byte `from` of the segment on.
    fn read(id: u64, from: u64, b: &[u8]) -> io::Result<Foot> {
        let bad = |what| Err(damaged(id, what));
        let Some((body, tail)) = b.split_last_chunk::<TAIL>() else { return bad("it is too short") };
        let [list, more, 0, MAGIC] = cooked::<u64>(tail)[..] else { return bad("it has no valid end") };
        let (count, crc) = (more as u32 as u64, (more >> 32) as u32);
        let fits = (from + body.len() as u64).checked_sub(count * size_of::<Listed>() as u64) == Some(list);
        if fits && list < from {
            return Err(later(id));
        }
        if !fits || crc32c::crc32c(&b[(list - from) as usize..body.len() + 12]) != crc {
            return bad("it has no valid end");
        }
        let mut parts = cooked::<Listed>(&body[(list - from) as usize..]);
        if parts.iter().any(|p| !(ABOUT..=TIMES).contains(&p.kind) && p.flags & MUST != 0) {
            return Err(later(id));
        }
        // They are listed as they lie there, so it is enough to look at the one before.
        let end = parts.iter().try_fold(0, |end, p| p.at.checked_add(p.len).filter(|_| p.at >= end));
        if end.is_none_or(|end| end > list) {
            return bad("its parts overlap or lie outside of it");
        }
        parts.sort_unstable_by_key(|p| p.kind);
        let known = parts.iter().map(|p| p.kind).take(CHANGES as usize).eq(ABOUT..=CHANGES);
        if !known || !parts.is_sorted_by(|a, b| a.kind < b.kind) {
            return bad("a part is missing or there twice");
        }
        if parts[0].at < from {
            return Err(later(id));
        }
        // A later version may have made it longer.
        let about = parts[0].take::<u8>(from, body).and_then(|b| cooked::<About>(&b).first().copied());
        let Some(about) = about else { return bad("what it is about cannot be read") };
        Ok(Foot { about, parts })
    }
}

/// Nothing is wrong with the segment, only this version is too old for it.
fn later(id: u64) -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, format!("segment {id} was written by a later version"))
}

/// Nothing is wrong with this one either, it only is in the wrong place.
fn strange(id: u64, whose: [u8; 16]) -> io::Error {
    let why = format!("segment {id} belongs to another cluster, {}", Uuid(whose));
    io::Error::new(io::ErrorKind::Unsupported, why)
}

fn damaged(id: u64, what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("segment {id} is damaged: {what}"))
}

/// How far the log had come at which time: the latest time in each piece of 100 ms, and the moment that was next then.
///
/// A group holds only what was decided before it was made. So whatever is decided later than the time of a pair has its moment or a later one, and
/// whatever was confirmed before that time has an earlier one. The clock of a computer can be set back, and then a time comes twice.
///
/// `end`: the moment after all of these groups. What an earlier run wrote behind it does not count, and its moments were given again.
fn times(groups: &[Arc<Kept>], end: u64) -> Vec<(i64, u64)> {
    let mut groups: Vec<_> = groups.iter().collect();
    groups.sort_unstable_by_key(|g| (g.place.chunk, g.place.pos));
    let (mut pairs, mut begin, mut next): (Vec<(i64, u64)>, _, _) = (Vec::new(), 0, 0);
    for g in groups {
        let moments = g.parts.iter().filter(|p| matches!(p.0.kind, BATCH | CHANGE)).map(|p| p.0.moment);
        let Some(last) = moments.filter(|m| *m < end).max() else { continue };
        next = next.max(last + 1);
        match pairs.last_mut() {
            Some(pair) if (begin..begin + PAIR).contains(&g.time) => *pair = (pair.0.max(g.time), next),
            _ => {
                begin = g.time;
                pairs.push((begin, next));
            }
        }
    }
    pairs
}

/// Each number as the distance to the one before it, seven bits in a byte, with the sign in the lowest one.
fn pack(pairs: &[(i64, u64)], first: u64) -> Vec<u8> {
    let (mut out, mut before) = (Vec::new(), (0, first));
    for &pair in pairs {
        for far in [pair.0.wrapping_sub(before.0), pair.1.wrapping_sub(before.1) as i64] {
            let mut n = (far << 1 ^ far >> 63) as u64;
            while n >= 0x80 {
                out.push(n as u8 | 0x80);
                n >>= 7;
            }
            out.push(n as u8);
        }
        before = pair;
    }
    out
}

fn unpack(b: &[u8], first: u64) -> Option<Vec<(i64, u64)>> {
    let (mut r, mut pairs, mut before) = (Reader::new(b), Vec::new(), (0i64, first));
    while r.left() > 0 {
        let (time, moment) = (batch::varint(&mut r)?, batch::varint(&mut r)?);
        before = (before.0.wrapping_add(time), before.1.wrapping_add(moment as u64));
        pairs.push(before);
    }
    Some(pairs)
}

/// The moment of a time, out of the pairs of so many segments: the one of the last pair that is earlier. `None` if all of them are earlier.
fn moment_at(
    time: i64,
    segments: usize,
    pairs: impl Fn(usize) -> io::Result<Vec<(i64, u64)>>,
) -> io::Result<Option<u64>> {
    let (mut start, mut low, mut high) = (None, 0, segments);
    while low < high {
        let middle = (low + high) / 2;
        let mut at = middle;
        // Nothing came in some segments, and those have no pairs. Then the one before counts.
        let first = loop {
            match pairs(at)?.first() {
                None if at > low => at -= 1,
                first => break first.map(|p| p.0),
            }
        };
        match first {
            Some(t) if t >= time => high = at,
            Some(_) => (start, low) = (Some(at), middle + 1),
            None => low = middle + 1,
        }
    }
    let Some(start) = start else { return Ok((high < segments).then_some(0)) };
    let pairs = pairs(start)?;
    let last = pairs.iter().rposition(|p| p.0 < time).unwrap_or(0);
    Ok((last + 1 < pairs.len() || high < segments).then_some(pairs[last].1))
}

/// A batch in a chunk: which part of which group it is, and whether it lies in a long piece.
struct Spot {
    slot: u64,
    base: i64,
    end: i64,
    group: u32,
    part: u32,
    long: bool,
}

/// The state after the last segment, the number of that segment, and where the journal goes on.
pub type Last = (Snapshot, u64, Position);

/// The segments there are, in order. Whoever reads from one keeps such a list for as long as it takes.
#[derive(Clone, Default)]
struct List {
    ids: Arc<Vec<u64>>,
    /// Shared by all lists between two cleanings. So a cleaning knows when nobody can read any more what it removes.
    readers: Arc<()>,
}

impl Deref for List {
    type Target = [u64];

    fn deref(&self) -> &[u64] {
        &self.ids
    }
}

pub struct Archive {
    store: Arc<dyn Store>,
    segments: RwLock<List>,
    /// Segments that are complete, but do not count yet: by their first chunk, with the last one.
    made: Mutex<BTreeMap<u64, (u64, Arc<Index>)>>,
    cache: Mutex<Cache>,
    /// See `Settings::long`.
    long: usize,
    cluster: Uuid,
    /// What consumers got from here since the start. Whoever has read an answer adds it once, so producers never touch this.
    pub sent_records: AtomicU64,
    pub sent_bytes: AtomicU64,
}

impl Archive {
    fn new(store: Arc<dyn Store>, list: List, long: usize, cluster: Uuid) -> Archive {
        Archive {
            store,
            segments: RwLock::new(list),
            made: Mutex::default(),
            cache: Mutex::default(),
            long,
            cluster,
            sent_records: 0.into(),
            sent_bytes: 0.into(),
        }
    }

    pub fn open(store: Arc<dyn Store>, long: usize, cluster: Uuid) -> io::Result<(Archive, Option<Last>)> {
        let mut segments = store.list()?;
        // After a power cut the last ones may be incomplete or missing, if nobody waited for the disk. The first of those ends what can be
        // trusted, and the journal goes on from there. If only the server was killed, the system has all of them.
        let flushed = store.flushed();
        let sure = segments.partition_point(|id| *id <= flushed);
        if sure < segments.len() {
            let checked = Archive::new(store.clone(), List::default(), long, cluster);
            let late = &segments[sure..];
            let good = AtomicUsize::new(late.len());
            // One whose chunks do not follow those of the segment before it says that something is missing.
            let follows = |i: usize| {
                let before = if i == 0 { flushed } else { late[i - 1] };
                match checked.foot(late[i]) {
                    // This one is not lost, so it must not go.
                    Err(e) if e.kind() == io::ErrorKind::Unsupported => Err(e),
                    foot => Ok(foot.is_ok_and(|f| before + f.about.chunks as u64 == late[i])),
                }
            };
            store.all(late.len(), &|i| {
                // Whatever comes after a bad one does not matter.
                if i < good.load(Relaxed) && !(follows(i)? && (store.kept(late[i]) || checked.sound(late[i]))) {
                    good.fetch_min(i, Relaxed);
                }
                Ok(())
            })?;
            let end = sure + good.into_inner();
            segments[end..].iter().try_for_each(|id| store.revert(*id))?;
            segments.truncate(end);
        }
        let last = segments.last().copied();
        let list = List { ids: Arc::new(segments), ..Default::default() };
        let archive = Archive::new(store, list, long, cluster);
        let Some(id) = last else { return Ok((archive, None)) };
        let foot = archive.foot(id)?;
        let changes = archive.part(id, &foot.parts[CHANGES as usize - 1])?;
        let (index, counts) = archive.load(id, &foot)?;
        let mark = Position { run: foot.about.run, span: foot.about.span, counts };
        Ok((archive, Some((Snapshot { table: index.table, changes, moment: foot.about.next }, id, mark))))
    }

    /// Reads a whole segment and compares it with its checksums.
    fn sound(&self, id: u64) -> bool {
        let batches = |run: &Run| -> io::Result<bool> {
            let (mut pos, end, mut offset) = (run.pos, run.pos + run.len, run.first);
            while pos < end {
                let mut buf = Buf::new((end - pos).min(4 << 20) as usize);
                self.store.read(id, pos, &mut buf)?;
                let mut read = 0;
                for (b, bytes) in batch::split(&buf) {
                    if b.base != offset || Batch::sound(bytes).is_err() {
                        return Ok(false);
                    }
                    (offset, read) = (b.end(), read + bytes.len() as u64);
                }
                if read == 0 {
                    // One batch that is larger than the buffer.
                    let mut buf = Buf::new((end - pos) as usize);
                    self.store.read(id, pos, &mut buf)?;
                    let Some((b, bytes)) = batch::split(&buf).next().filter(|b| Batch::sound(b.1).is_ok()) else {
                        return Ok(false);
                    };
                    (offset, read) = (b.end(), bytes.len() as u64);
                }
                pos += read;
            }
            Ok(offset == run.end)
        };
        let all = || -> io::Result<bool> {
            let (foot, index) = (self.foot(id)?, self.index(id)?);
            // The index is whole. So has to be the rest, also what only a later version knows.
            for part in &foot.parts[CHANGES as usize - 1..] {
                self.part(id, part)?;
            }
            for run in &index.runs {
                if !batches(run)? {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        all().unwrap_or(false)
    }

    fn foot(&self, id: u64) -> io::Result<Foot> {
        let size = self.store.size(id)?;
        let from = size.saturating_sub(END);
        let mut b = vec![0; (size - from) as usize];
        self.store.read(id, from, &mut b)?;
        let foot = Foot::read(id, from, &b)?;
        if foot.about.cluster != self.cluster.0 {
            return Err(strange(id, foot.about.cluster));
        }
        Ok(foot)
    }

    fn part(&self, id: u64, part: &Listed) -> io::Result<Vec<u8>> {
        let mut b = vec![0; part.len as usize];
        self.store.read(id, part.at, &mut b)?;
        if crc32c::crc32c(&b) != part.crc {
            return Err(damaged(id, &format!("part {} does not match its checksum", part.kind)));
        }
        Ok(b)
    }

    fn index(&self, id: u64) -> io::Result<Arc<Index>> {
        if let Some(index) = self.cache.lock().unwrap().get(id) {
            return Ok(index);
        }
        let index = Arc::new(self.load(id, &self.foot(id)?)?.0);
        self.cache.lock().unwrap().put(id, index.clone());
        Ok(index)
    }

    /// Reads the index of a segment, and how far each cell had come.
    fn load(&self, id: u64, foot: &Foot) -> io::Result<(Index, Vec<u64>)> {
        let parts = &foot.parts[RUNS as usize - 1..COUNTS as usize];
        // They lie next to each other, so one read gets all of them.
        let (from, to) = parts.iter().fold((u64::MAX, 0), |(a, b), p| (a.min(p.at), b.max(p.at + p.len)));
        let mut all = vec![0; (to - from) as usize];
        self.store.read(id, from, &mut all)?;
        let whole = || {
            let (runs, marks) = (parts[0].take(from, &all)?, parts[1].take(from, &all)?);
            Some((Index { runs, marks, table: parts[2].take(from, &all)? }, parts[3].take(from, &all)?))
        };
        whole().ok_or_else(|| damaged(id, "the index does not match its checksum"))
    }

    /// The moments of all batches in a segment, in the order of its runs.
    fn moments(&self, id: u64) -> io::Result<Vec<u64>> {
        let foot = self.foot(id)?;
        let part = foot.parts.iter().find(|p| p.kind == MOMENTS).ok_or_else(|| damaged(id, "it has no moments"))?;
        let b = self.part(id, part)?;
        let wide = part.flags & WIDE != 0;
        let far = if wide { cooked(&b) } else { cooked::<u32>(&b).into_iter().map(u64::from).collect() };
        Ok(far.into_iter().map(|m| foot.about.first + m).collect())
    }

    fn times(&self, id: u64) -> io::Result<Vec<(i64, u64)>> {
        let foot = self.foot(id)?;
        let part = foot.parts.iter().find(|p| p.kind == TIMES).ok_or_else(|| damaged(id, "it has no times"))?;
        unpack(&self.part(id, part)?, foot.about.first).ok_or_else(|| damaged(id, "its times cannot be read"))
    }

    /// The moment of a time. Whatever was decided at that time or later has this moment or a later one, and whatever was confirmed more than 100 ms
    /// before that time has an earlier one. `None`: all segments are older. If the clock was set back, a time came twice, and this is one of the two.
    pub fn moment_at(&self, time: i64) -> io::Result<Option<u64>> {
        let segments = self.segments.read().unwrap().clone();
        moment_at(time, segments.len(), |i| self.times(segments[i]))
    }

    /// Every batch in the segments: its partition, its bytes and its moment. Only tests need this.
    #[doc(hidden)]
    pub fn batches(&self) -> io::Result<Vec<(u64, Bytes, u64)>> {
        let (segments, mut found) = (self.segments.read().unwrap().clone(), Vec::new());
        for &id in segments.iter() {
            let (index, moments, before) = (self.index(id)?, self.moments(id)?, found.len());
            for runs in index.runs.chunk_by(|a, b| a.slot == b.slot) {
                for (mark, end) in index.pieces(runs[0].slot, i64::MIN) {
                    let (buf, mut at) = (Arc::new(self.piece(id, (mark, end))?), 0);
                    for ((_, one), moment) in batch::split(&buf).zip(&moments[mark.batch as usize..]) {
                        found.push((runs[0].slot, Bytes::new(&buf, at, one.len()), *moment));
                        at += one.len();
                    }
                }
            }
            if found.len() - before != moments.len() {
                return Err(damaged(id, "it does not have one moment for each batch"));
            }
        }
        Ok(found)
    }

    // ---- Writing.

    /// Turns chunks into a segment. Several threads can do that at the same time. A segment only exists after the one before it, so somebody else may
    /// have to complete that first, and then this one exists, too. Returns the last chunk whose groups the journal can forget from now on.
    pub fn settle(&self, job: &Settle) -> io::Result<Option<u64>> {
        let index = Arc::new(self.segment(job)?);
        self.made.lock().unwrap().insert(*job.chunks.start(), (*job.chunks.end(), index));
        let mut last = None;
        loop {
            let (id, index) = {
                let mut made = self.made.lock().unwrap();
                let next = self.segments.read().unwrap().last().map_or(1, |id| id + 1);
                // If it is not there, somebody else still writes it, or lets it count just now and then looks for the one after it.
                let Some(next) = made.remove(&next) else { return Ok(last) };
                next
            };
            let result = self.store.commit(id);
            if result.is_ok() {
                self.cache.lock().unwrap().put(id, index);
                let mut segments = self.segments.write().unwrap();
                segments.ids = Arc::new(segments.iter().copied().chain([id]).collect());
            }
            result?;
            last = Some(id);
        }
    }

    /// Writes one segment.
    fn segment(&self, job: &Settle) -> io::Result<Index> {
        let (first, id) = (*job.chunks.start(), *job.chunks.end());
        let part = |s: &Spot| &job.groups[s.group as usize].parts[s.part as usize];
        let batch = |b: &Bytes| Batch::head(b).ok_or_else(|| damaged(id, "a batch cannot be read"));
        let row = |s: u64| job.snapshot.table.binary_search_by_key(&s, |r| r.slot).ok().map(|i| &job.snapshot.table[i]);
        let (mut spots, mut used): (Vec<Spot>, usize) = (Vec::new(), 0);
        for (g, group) in job.groups.iter().enumerate() {
            let first = spots.len();
            for (i, (e, _, bytes)) in group.parts.iter().enumerate().filter(|p| p.1.0.kind == BATCH) {
                // Records of a deleted topic, or deleted ones, are left out. So are those behind the end: an earlier run wrote them, but
                // something before them got lost.
                let Some(r) = row(e.slot) else { continue };
                let b = batch(bytes)?;
                if b.end() > r.start && b.base < r.end {
                    let (group, part) = (g as u32, i as u32);
                    spots.push(Spot { slot: e.slot, base: b.base, end: b.end(), group, part, long: false });
                }
            }
            let next = |a: &Spot, b: &Spot| (a.slot, a.part + 1, a.end) == (b.slot, b.part, b.base);
            for piece in spots[first..].chunk_by_mut(next) {
                let long = piece.iter().map(|s| part(s).0.len as usize).sum::<usize>() >= self.long;
                piece.iter_mut().for_each(|s| s.long = long);
            }
            used += group.len;
        }
        let sum = |long: bool| spots.iter().filter(|s| s.long == long).map(|s| part(s).0.len as usize).sum::<usize>();
        let (long, short) = (sum(true), sum(false));
        let worth = long >= used / 4 * 3;
        let keep = worth && self.store.stays(&job.chunks, used as u64);
        let whole = if worth && !keep { job.chunks.clone().map(|c| self.store.whole(c)).collect() } else { None };
        let (whole, mut pos) = (whole.unwrap_or_else(Vec::new), 0);
        // Where each chunk begins in the segment.
        let place = |c: &Bytes| {
            pos += c.len() as u64;
            pos - c.len() as u64
        };
        let places: Vec<u64> = whole.iter().map(place).collect();
        let copies = short + if keep || !whole.is_empty() { 0 } else { long };
        let size = pos + (copies + job.snapshot.changes.len()) as u64;
        let mut sink = self.store.create(job.chunks.clone(), keep, size)?;
        if !whole.is_empty() {
            sink.blocks(&whole)?;
        }
        spots.sort_unstable_by_key(|s| (s.slot, s.base));
        let mut index = Index { table: job.snapshot.table.clone(), ..Default::default() };
        for (n, s) in spots.iter().enumerate() {
            let (group, one) = (&job.groups[s.group as usize], part(s));
            let (b, place, from, len) = (batch(&one.2)?, &group.place, one.1, one.0.len as u64);
            let at = if keep && s.long {
                IN_CHUNK + place.pos + from as u64
            } else if s.long && !whole.is_empty() {
                places[(place.chunk - first) as usize] + place.pos + from as u64
            } else {
                sink.write(&group.payload(one).read()?)?;
                pos += len;
                pos - len
            };
            if index.runs.last().is_none_or(|r| r.slot != s.slot || r.pos + r.len != at) {
                let mark = index.marks.len() as u32;
                let run = Run {
                    slot: s.slot,
                    mark,
                    batch: n as u32,
                    first: b.base,
                    end: b.base,
                    pos: at,
                    len: 0,
                    max_time: i64::MIN,
                };
                index.runs.push(run);
            }
            let run = index.runs.last_mut().unwrap();
            if run.len == 0 || at - index.marks.last().unwrap().pos >= 2 * self.long as u64 {
                index.marks.push(Mark { first: b.base, pos: at, max_time: i64::MIN, batch: n as u32, zero: 0 });
            }
            let mark = index.marks.last_mut().unwrap();
            mark.max_time = mark.max_time.max(b.max_time);
            (run.end, run.len, run.max_time) = (b.end(), run.len + len, run.max_time.max(b.max_time));
        }
        // How a run begins is an entry, too, but it has no moment.
        let entries = job.groups.iter().flat_map(|g| &g.parts).map(|p| p.0);
        let moments = entries.filter(|e| matches!(e.kind, BATCH | CHANGE)).map(|e| e.moment);
        let start = moments.chain([job.snapshot.moment]).min().unwrap();
        let moments: Vec<u64> = spots.iter().map(|s| part(s).0.moment - start).collect();
        let short: Option<Vec<u32>> = moments.iter().map(|m| u32::try_from(*m).ok()).collect();
        let (wide, moments) = short.as_ref().map_or((WIDE, raw(&moments)), |m| (0, raw(m)));
        let about = [About {
            chunks: (id - first + 1) as u32,
            zero: 0,
            run: job.mark.run,
            span: job.mark.span,
            first: start,
            next: job.snapshot.moment,
            cluster: self.cluster.0,
        }];
        let times = pack(&times(&job.groups, job.snapshot.moment), start);
        let parts = [
            (RUNS, MUST, raw(&index.runs)),
            (MARKS, MUST, raw(&index.marks)),
            (TABLE, MUST, raw(&index.table)),
            (COUNTS, MUST, raw(&job.mark.counts)),
            (CHANGES, MUST, &job.snapshot.changes[..]),
            (MOMENTS, wide, moments),
            (TIMES, 0, &times),
            (ABOUT, MUST, raw(&about)),
        ];
        let mut list = Vec::new();
        for (kind, flags, b) in parts {
            sink.write(b)?;
            list.push(Listed { kind, flags, at: pos, len: b.len() as u64, crc: crc32c::crc32c(b), zero: 0 });
            pos += b.len() as u64;
        }
        sink.write(&Foot::write(pos, &list))?;
        sink.close()?;
        Ok(index)
    }

    // ---- Reading.

    /// Where the first segment is after which the partition satisfies `far`, and the segments it is among: behind the last one if none does. That
    /// works because rows only ever grow. The place counts in this list only, because at any moment there can be more segments.
    fn first(&self, slot: u64, far: impl Fn(&Row) -> bool) -> io::Result<(usize, List)> {
        let segments = self.segments.read().unwrap().clone();
        let (mut low, mut high) = (0, segments.len());
        while low < high {
            let middle = (low + high) / 2;
            if self.index(segments[middle])?.row(slot).is_some_and(&far) { high = middle } else { low = middle + 1 }
        }
        Ok((low, segments))
    }

    /// Whole batches from the one that holds the first of these offsets on: up to `limit` bytes, and at least one batch if there is any.
    ///
    /// They follow each other without a gap. Records can become too old while somebody is on the way to them. Then this ends before the gap, and
    /// the client hears with its next request that they are gone.
    pub fn read(&self, slot: u64, offsets: Range<i64>, limit: usize) -> io::Result<Vec<Slice>> {
        let (mut found, mut bytes, mut offset) = (Vec::new(), 0, offsets.start);
        let (i, segments) = self.first(slot, |r| r.end > offset)?;
        for &id in segments[i..].iter().take(SPAN) {
            let index = self.index(id)?;
            for (run, marks) in index.runs(slot) {
                if run.end <= offset {
                    continue;
                }
                if run.first > offset {
                    return Ok(found);
                }
                let first = marks.partition_point(|m| m.first <= offset).max(1) - 1;
                let (from, most) = (marks[first].pos, marks[first].pos + (limit - bytes) as u64);
                // Batches begin at marks. So nobody has to look at a long piece from one mark to another before it goes out.
                let (to, next) = match marks[first + 1..].partition_point(|m| m.pos <= most) + first {
                    _ if run.pos + run.len <= most => (run.pos + run.len, run.end),
                    last => (marks[last].pos, marks[last].first),
                };
                let long = marks[first].first == offset && next <= offsets.end && to - from >= self.long as u64;
                if long && let Some(file) = self.store.near(id, from, to - from)? {
                    let (at, len) = (from % IN_CHUNK, (to - from) as usize);
                    found.push(Slice::There(Part::new(file, at, len, next - offset)));
                    (bytes, offset) = (bytes + len, next);
                    if bytes >= limit || offset < run.end || offset >= offsets.end {
                        return Ok(found);
                    }
                    continue;
                }
                // Often there is only a little left at the end, and the next batch is too long for that.
                if bytes > 0 && marks[first].first == offset {
                    let mut start = [0; 12];
                    self.store.read(id, from, &mut start)?;
                    if batch::length(&start) > limit - bytes {
                        return Ok(found);
                    }
                }
                // The last byte that is worth reading is known, too.
                let last = first + 1 + marks[first + 1..].partition_point(|m| m.pos < most);
                let to = marks.get(last).map_or(run.pos + run.len, |m| m.pos);
                let mut buf = Buf::new((to - from) as usize);
                self.store.read(id, from, &mut buf)?;
                let (mut start, mut len, mut full) = (0, 0, false);
                for (b, one) in batch::split(&buf) {
                    if b.end() <= offset {
                        start += one.len();
                        continue;
                    }
                    full = bytes + len + one.len() > limit && bytes + len > 0 || b.base >= offsets.end;
                    if full {
                        break;
                    }
                    len += one.len();
                    offset = b.end();
                }
                if len > 0 {
                    found.push(Slice::Here(Bytes::new(&Arc::new(buf), start, len)));
                    bytes += len;
                } else if !full {
                    return Err(damaged(id, "a run does not hold what the index says"));
                }
                if full || bytes >= limit || offset < run.end || offset >= offsets.end {
                    return Ok(found);
                }
            }
        }
        Ok(found)
    }

    /// Asks the disk for so many bytes of a partition from this offset on, and waits for nothing.
    pub fn expect(&self, slot: u64, from: i64, mut bytes: u64) -> io::Result<()> {
        let (i, segments) = self.first(slot, |r| r.end > from)?;
        for &id in segments[i..].iter().take(SPAN) {
            for (mark, end) in self.index(id)?.pieces(slot, from) {
                let len = bytes.min(end - mark.pos);
                self.store.expect(id, mark.pos, len)?;
                bytes -= len;
                if bytes == 0 {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// The batches from a mark up to where the next piece begins.
    fn piece(&self, id: u64, (mark, end): (&Mark, u64)) -> io::Result<Buf> {
        let mut buf = Buf::new((end - mark.pos) as usize);
        self.store.read(id, mark.pos, &mut buf)?;
        Ok(buf)
    }

    /// The first record from `start` on that is at least as new as `time`: its offset and time.
    pub fn find_time(&self, slot: u64, start: i64, time: i64) -> io::Result<Option<(i64, i64)>> {
        let (i, segments) = self.first(slot, |r| r.max_time >= time && r.end > start)?;
        for &id in &segments[i..] {
            let index = self.index(id)?;
            for piece in index.pieces(slot, start).filter(|p| p.0.max_time >= time) {
                let buf = self.piece(id, piece)?;
                let found = batch::split(&buf).find_map(|(_, b)| batch::find_time(b, start, time));
                if found.is_some() {
                    return Ok(found);
                }
            }
        }
        Ok(None)
    }

    /// The latest record from `start` on: its offset and time.
    pub fn find_latest(&self, slot: u64, start: i64) -> io::Result<Option<(i64, i64)>> {
        let segments = self.segments.read().unwrap().clone();
        let Some(&last) = segments.last() else { return Ok(None) };
        // The table counts deleted records too, but nearly always the latest one is still there. Then this finds it at once.
        let Some(newest) = self.index(last)?.row(slot).map(|r| r.max_time) else { return Ok(None) };
        if let Some(found) = self.find_time(slot, start, newest)? {
            return Ok(Some(found));
        }
        let (i, segments) = self.first(slot, |r| r.end > start)?;
        let mut latest = None;
        // From the newest on: nothing up to the end of a segment is later than its table says.
        for &id in segments[i..].iter().rev() {
            let index = self.index(id)?;
            if index.row(slot).is_some_and(|r| latest >= Some(r.max_time)) {
                break;
            }
            for piece in index.pieces(slot, start) {
                let time = if piece.0.first >= start {
                    Some(piece.0.max_time)
                } else {
                    let buf = self.piece(id, piece)?;
                    batch::split(&buf).filter_map(|(_, b)| batch::latest(b, start)).max()
                };
                latest = latest.max(time);
            }
        }
        latest.map_or(Ok(None), |time| self.find_time(slot, start, time))
    }

    // ---- Cleaning.

    /// The offset up to which a partition's settled records may go: those older than `time`, and those before the byte `bytes`.
    pub fn expired(&self, slot: u64, time: i64, bytes: i64) -> io::Result<i64> {
        let mut end = 0;
        for far in [&(|r: &Row| r.max_time >= time) as &dyn Fn(&Row) -> bool, &|r: &Row| r.bytes > bytes] {
            let (kept, segments) = self.first(slot, far)?;
            if let Some(row) =
                kept.checked_sub(1).map(|i| self.index(segments[i])).transpose()?.and_then(|x| x.row(slot).copied())
            {
                end = end.max(row.end);
            }
        }
        Ok(end)
    }

    /// Removes segments nobody needs: every run in them ends before `start` of its partition says the records begin. Returns how many went.
    ///
    /// The last one always stays, because it holds the state. So does the last one that is on disk for certain, and everything after it: a start
    /// after a power cut may have to go back to it, and takes a missing number behind it for a loss.
    pub fn clean(&self, start: impl Fn(u64) -> i64) -> io::Result<usize> {
        let segments = self.segments.read().unwrap().ids.clone();
        let (mut gone, flushed) = (Vec::new(), self.store.flushed());
        for &id in segments.iter().rev().skip(1).rev().filter(|id| **id < flushed) {
            if self.index(id)?.runs.iter().all(|r| r.end <= start(r.slot)) {
                gone.push(id);
            }
        }
        if gone.is_empty() {
            return Ok(0);
        }
        let mut readers = {
            let mut all = self.segments.write().unwrap();
            all.ids = Arc::new(all.iter().copied().filter(|id| !gone.contains(id)).collect());
            std::mem::take(&mut all.readers)
        };
        // Their files are used again, and nobody may look for them then. That does not take long, because no reader waits for a client.
        while Arc::get_mut(&mut readers).is_none() {
            self.store.wait();
        }
        self.cache.lock().unwrap().0.retain(|c| !gone.contains(&c.0));
        gone.iter().try_for_each(|id| self.store.remove(*id))?;
        Ok(gone.len())
    }

    pub fn segments(&self) -> usize {
        self.segments.read().unwrap().len()
    }
}

/// A segment can be deleted while somebody is on the way to it. Then there is nothing to find, and the client asks again.
pub fn unless_gone<T: Default>(found: io::Result<T>) -> io::Result<T> {
    found.or_else(|e| if e.kind() == io::ErrorKind::NotFound { Ok(T::default()) } else { Err(e) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::Random;
    use crate::journal::{Entry, Place};

    /// One segment, and the file of its chunk, where the records stay.
    #[derive(Default)]
    struct Memory {
        segment: Mutex<Option<Vec<u8>>>,
        chunk: Vec<u8>,
        flushed: u64,
        /// Where somebody read, and how much.
        reads: Mutex<Vec<(u64, usize)>>,
    }

    impl Store for Memory {
        fn list(&self) -> io::Result<Vec<u64>> {
            Ok(self.segment.lock().unwrap().iter().map(|_| 1).collect())
        }

        fn create(&self, _: RangeInclusive<u64>, _: bool, _: u64) -> io::Result<Box<dyn Sink + '_>> {
            Ok(Box::new(self))
        }

        fn commit(&self, _: u64) -> io::Result<()> {
            Ok(())
        }

        fn whole(&self, _: u64) -> Option<Bytes> {
            None
        }

        fn wait(&self) {}

        fn all(&self, count: usize, work: &(dyn Fn(usize) -> io::Result<()> + Sync)) -> io::Result<()> {
            (0..count).try_for_each(work)
        }

        fn flushed(&self) -> u64 {
            self.flushed
        }

        fn kept(&self, _: u64) -> bool {
            false
        }

        fn revert(&self, id: u64) -> io::Result<()> {
            self.remove(id)
        }

        fn stays(&self, _: &RangeInclusive<u64>, _: u64) -> bool {
            true
        }

        fn size(&self, _: u64) -> io::Result<u64> {
            Ok(self.segment.lock().unwrap().as_ref().unwrap().len() as u64)
        }

        fn read(&self, _: u64, pos: u64, out: &mut [u8]) -> io::Result<()> {
            self.reads.lock().unwrap().push((pos, out.len()));
            let segment = self.segment.lock().unwrap();
            let file = if pos < IN_CHUNK { segment.as_ref().unwrap() } else { &self.chunk };
            // Nobody may read behind the end.
            out.copy_from_slice(&file[(pos % IN_CHUNK) as usize..][..out.len()]);
            Ok(())
        }

        fn near(&self, _: u64, _: u64, _: u64) -> io::Result<Option<Arc<dyn Source>>> {
            Ok(None)
        }

        fn expect(&self, _: u64, _: u64, _: u64) -> io::Result<()> {
            Ok(())
        }

        fn remove(&self, _: u64) -> io::Result<()> {
            *self.segment.lock().unwrap() = None;
            Ok(())
        }
    }

    impl Sink for &Memory {
        fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
            self.segment.lock().unwrap().get_or_insert_default().extend_from_slice(bytes);
            Ok(())
        }

        fn blocks(&mut self, _: &[Bytes]) -> io::Result<()> {
            unreachable!()
        }

        fn close(self: Box<Self>) -> io::Result<()> {
            Ok(())
        }
    }

    const ROW: Row = Row { slot: 3, start: 0, end: 2, bytes: 90, max_time: 7 };
    /// Where `about` begins in the segment that `made` makes.
    const HERE: usize = 450;
    const OURS: Uuid = Uuid([7; 16]);

    /// A segment with one batch, and the file of its chunk.
    fn made() -> (Vec<u8>, Vec<u8>) {
        let chunk = batch::build(&[(5, b"a", b"one"), (7, b"b", b"two")], -1, -1, -1);
        let mut buf = Buf::new(chunk.len());
        buf.copy_from_slice(&chunk);
        let entry = Entry { kind: BATCH, slot: 3, number: 0, moment: 40, base: 0, len: chunk.len() as u32, crc: 0 };
        // How a run begins is an entry, too. It has no moment.
        let (start, buf) = (Entry { kind: 3, moment: 0, ..entry }, Arc::new(buf));
        let parts = vec![(start, 0, Bytes::new(&buf, 0, 0)), (entry, 0, Bytes::new(&buf, 0, chunk.len()))];
        let group = Arc::new(Kept::new(Place { chunk: 1, pos: 0 }, chunk.len(), 0, 1, parts, vec![1], 1));
        let snapshot = Snapshot { table: vec![ROW], changes: vec![5; 300], moment: 42 };
        let mark = Position { run: 9, span: 8, counts: vec![6, 7] };
        let store = Arc::new(Memory::default());
        let archive = Archive::new(store.clone(), List::default(), 1, OURS);
        archive.settle(&Settle { chunks: 1..=1, groups: vec![group], snapshot, mark, hold: Arc::default() }).unwrap();
        (store.segment.lock().unwrap().take().unwrap(), chunk)
    }

    /// Starts with this segment.
    fn open(segment: &[u8], chunk: &[u8], flushed: u64) -> (io::Result<(Archive, Option<Last>)>, Arc<Memory>) {
        let segment = Mutex::new(Some(segment.to_vec()));
        let store = Arc::new(Memory { segment, chunk: chunk.to_vec(), flushed, ..Default::default() });
        (Archive::open(store.clone(), 1, OURS), store)
    }

    /// The segment as another program could have written it.
    fn other(segment: &[u8], change: &dyn Fn(&mut Vec<u8>, &mut Vec<Listed>)) -> Vec<u8> {
        let (body, end) = segment.split_at(HERE + size_of::<About>());
        let (mut body, mut parts) = (body.to_vec(), cooked(&end[..end.len() - TAIL]));
        change(&mut body, &mut parts);
        let end = Foot::write(body.len() as u64, &parts);
        [body, end].concat()
    }

    fn add(body: &mut Vec<u8>, parts: &mut Vec<Listed>, kind: u32, flags: u32, b: &[u8]) {
        let (at, len) = (body.len() as u64, b.len() as u64);
        parts.push(Listed { kind, flags, at, len, crc: crc32c::crc32c(b), zero: 0 });
        body.extend_from_slice(b);
    }

    #[test]
    fn a_start_finds_what_was_written() {
        let (segment, chunk) = made();
        assert!(segment.ends_with(b"SEGMENT5"));
        let (found, store) = open(&segment, &chunk, 1);
        let (archive, last) = found.unwrap();
        // The end, the state, the index.
        assert_eq!(store.reads.lock().unwrap()[..], [(segment.len() as u64 - END, 512), (144, 300), (0, 144)]);
        let (snapshot, id, mark) = last.unwrap();
        assert_eq!((id, &snapshot.table[..], snapshot.moment), (1, &[ROW][..], 42));
        assert_eq!((snapshot.changes, mark.run, mark.span, mark.counts), (vec![5; 300], 9, 8, vec![6, 7]));
        let about = About { chunks: 1, zero: 0, run: 9, span: 8, first: 40, next: 42, cluster: OURS.0 };
        assert_eq!(archive.foot(1).unwrap().about, about);
        let read = archive.read(3, 0..2, 1 << 20).unwrap();
        assert!(matches!(&read[..], [Slice::Here(b)] if b[..] == chunk[..]));
        assert!(open(&segment, &chunk, 0).0.unwrap().1.is_some());
    }

    #[test]
    fn whatever_is_damaged_is_found() {
        let (segment, chunk) = made();
        // The records are in the other file, so each byte of this one belongs to a part, to the list or to the tail.
        for i in 0..segment.len() {
            let mut bad = segment.clone();
            bad[i] ^= 1 << (i % 8);
            for bad in [&bad[..], &segment[..i]] {
                let found = open(bad, &chunk, 1).0;
                // A start does not need the moments and the times. Whoever reads them sees the damage.
                assert_eq!(found.is_ok(), bad.len() > i && (HERE - 6..HERE).contains(&i), "byte {i}");
                let e = found.and_then(|f| f.0.batches().and(f.0.moment_at(0))).err().unwrap();
                assert_eq!(e.kind(), io::ErrorKind::InvalidData, "byte {i}: {e}");
                // If nobody has waited for the disk, the journal goes on from there.
                let (found, store) = open(bad, &chunk, 0);
                assert!(found.unwrap().1.is_none() && store.list().unwrap().is_empty(), "byte {i}");
            }
        }
    }

    /// A segment of these batches with two records each: partition, first offset, moment. In the chunk they lie one after the other.
    fn of(batches: &[(u64, i64, u64)], long: usize) -> Archive {
        let one = batch::build(&[(5, b"a", b"one"), (7, b"b", b"two")], -1, -1, -1);
        let mut buf = Buf::new(one.len() * batches.len());
        for (b, out) in batches.iter().zip(buf.chunks_exact_mut(one.len())) {
            out.copy_from_slice(&one);
            out[..8].copy_from_slice(&b.1.to_be_bytes());
        }
        let (chunk, buf, len) = (buf.to_vec(), Arc::new(buf), one.len() as u32);
        let part = |(i, b): (usize, &(u64, i64, u64))| {
            let entry = Entry { kind: BATCH, slot: b.0, number: 0, moment: b.2, base: b.1, len, crc: 0 };
            (entry, i as u32 * len, Bytes::new(&buf, i * one.len(), one.len()))
        };
        let (parts, order) = (batches.iter().enumerate().map(part).collect(), (0..batches.len() as u32).collect());
        let group = Arc::new(Kept::new(Place { chunk: 1, pos: 0 }, chunk.len(), 0, 1, parts, order, 1));
        let mut table: Vec<Row> = batches.iter().map(|b| Row { slot: b.0, end: 100, ..ROW }).collect();
        table.sort_by_key(|r| r.slot);
        table.dedup();
        let moment = batches.iter().map(|b| b.2 + 2).max().unwrap();
        let snapshot = Snapshot { table, changes: Vec::new(), moment };
        let archive = Archive::new(Arc::new(Memory { chunk, ..Default::default() }), List::default(), long, OURS);
        let mark = Position::default();
        archive.settle(&Settle { chunks: 1..=1, groups: vec![group], snapshot, mark, hold: Arc::default() }).unwrap();
        // Whoever reads from it now has to look at the segment itself.
        archive.cache.lock().unwrap().clear();
        archive
    }

    #[test]
    fn each_batch_has_its_moment() {
        let most = 40 + u32::MAX as u64;
        for (last, flags, len) in [(56, 0, 32), (most, 0, 32), (most + 1, WIDE, 64), (1 << 50, WIDE, 64)] {
            let mut all =
                [(7, 0, 42), (3, 0, 40), (3, 2, 44), (3, 4, 46), (7, 2, 48), (3, 6, 50), (3, 8, 54), (7, 4, last)];
            // Each batch has a mark, every second one, or only the first one of a sorted run.
            let archives = [1, 70, 1 << 30].map(|long| of(&all, long));
            all.sort_unstable();
            for archive in archives {
                let seen = archive.batches().unwrap();
                let seen: Vec<_> = seen.iter().map(|(s, b, m)| (*s, Batch::read(b).unwrap().base, *m)).collect();
                assert_eq!(seen, all);
                let part = archive.foot(1).unwrap().parts[MOMENTS as usize - 1];
                assert_eq!((part.flags, part.len), (flags, len));
                let index = archive.index(1).unwrap();
                for (run, marks) in [3, 7].iter().flat_map(|slot| index.runs(*slot)) {
                    let place = |first| all.iter().position(|b| (b.0, b.1) == (run.slot, first)).unwrap() as u32;
                    assert_eq!(run.batch, place(run.first));
                    assert!(marks.iter().all(|m| m.batch == place(m.first)));
                }
            }
        }
    }

    #[test]
    fn a_segment_without_moments_says_so() {
        let (segment, chunk) = made();
        let without = other(&segment, &|_, parts| parts.retain(|p| p.kind != MOMENTS));
        let archive = open(&without, &chunk, 1).0.unwrap().0;
        assert_eq!(archive.batches().err().unwrap().to_string(), "segment 1 is damaged: it has no moments");
        let without = other(&segment, &|_, parts| parts.retain(|p| p.kind != TIMES));
        let archive = open(&without, &chunk, 1).0.unwrap().0;
        assert_eq!(archive.moment_at(5).err().unwrap().to_string(), "segment 1 is damaged: it has no times");
    }

    #[test]
    fn a_segment_of_another_cluster_is_left_alone() {
        let (segment, chunk) = made();
        for flushed in [0, 1] {
            let (segment, theirs) = (Mutex::new(Some(segment.clone())), Uuid([8; 16]));
            let store = Arc::new(Memory { segment, chunk: chunk.clone(), flushed, ..Default::default() });
            let e = Archive::open(store.clone(), 1, theirs).err().unwrap().to_string();
            assert_eq!(e, "segment 1 belongs to another cluster, BwcHBwcHBwcHBwcHBwcHBw");
            assert_eq!(store.list().unwrap(), [1], "it is still there");
        }
    }

    /// Groups that were made at these times, one after the other, each with these moments. They are handed over in another order.
    fn came(all: &[(i64, Vec<u64>)]) -> Vec<Arc<Kept>> {
        let buf = Arc::new(Buf::new(0));
        let group = |(i, (time, moments)): (usize, &(i64, Vec<u64>))| {
            // What has no moment does not count.
            let parts = moments.iter().map(|m| (BATCH, *m)).chain([(3, 1 << 40)]).map(|(kind, moment)| {
                (Entry { kind, slot: 3, number: 0, moment, base: 0, len: 0, crc: 0 }, 0, Bytes::new(&buf, 0, 0))
            });
            let place = Place { chunk: 1 + i as u64 / 5, pos: i as u64 % 5 };
            let order = (0..=moments.len() as u32).collect();
            Arc::new(Kept::new(place, 0, *time, 1, parts.collect(), order, 1))
        };
        all.iter().enumerate().rev().map(group).collect()
    }

    #[test]
    fn a_time_has_its_moment() {
        // The latest time of each 100 ms, and what was next then. A later group can hold less, and the clock may be set back.
        let all =
            [(1000, vec![3]), (1040, vec![9, 5]), (1099, vec![7]), (1100, vec![]), (1100, vec![12]), (1250, vec![11])];
        let back = [(900, vec![14]), (950, vec![20, 21]), (1251, vec![22])];
        let groups = came(&[&all[..], &back].concat());
        let pairs = times(&groups, 23);
        assert_eq!(pairs, [(1099, 10), (1100, 13), (1250, 13), (950, 22), (1251, 23)]);
        assert_eq!(times(&came(&[]), 23), []);
        // What does not count any more says nothing about the time.
        assert_eq!(times(&groups, 21), [(1099, 10), (1100, 13), (1250, 13), (950, 21)]);
        let at = |time| {
            moment_at(time, 3, |i| Ok([vec![(1099, 10), (1100, 13)], vec![], vec![(1250, 14)]][i].clone())).unwrap()
        };
        let found = [5, 1099, 1100, 1101, 1250, 1251].map(at);
        assert_eq!(found, [Some(0), Some(0), Some(10), Some(13), Some(13), None]);

        let far = [(i64::MAX, 7), (i64::MIN, u64::MAX), (0, 0), (-1, 1), (1_700_000_000_000, 1 << 50)];
        for (pairs, first) in [(&pairs[..], 3), (&far, 7), (&far, 0), (&far[..1], u64::MAX)] {
            let packed = pack(pairs, first);
            assert_eq!(unpack(&packed, first).unwrap(), pairs);
            assert_eq!(unpack(&packed[..packed.len() - 1], first), None);
        }
        assert_eq!(unpack(&pack(&[], 3), 3).unwrap(), []);
        // About three bytes for each 100 ms in which something came.
        let busy: Vec<_> = (0..1000).map(|i| (1_700_000_000_000 + i * 100, i as u64 * 60)).collect();
        assert_eq!(pack(&busy, 0).len(), 7 + 999 * 3);
    }

    #[test]
    fn a_time_parts_what_was_confirmed_from_what_came_later() {
        let mut random = Random(5);
        for _ in 0..400 {
            // Something is decided, waits, and gets into a group later than what was decided after it.
            let (mut time, mut segments, mut decided, mut made) = (500, Vec::new(), Vec::new(), Vec::new());
            for _ in 0..random.below(12) {
                let (mut segment, mut waits, much) = (Vec::new(), Vec::new(), random.below(3) * 5);
                for _ in 0..random.below(1 + much) {
                    for _ in 0..random.below(4) {
                        waits.push(decided.len() as u64);
                        decided.push(time);
                    }
                    time += random.below(3) as i64 * random.below(90) as i64;
                    let part = waits.extract_if(.., |_| random.below(3) > 0).collect::<Vec<_>>();
                    segment.push((time, part));
                }
                // A segment is complete once nothing waits any more.
                segment.push((time, waits));
                made.extend(segment.iter().flat_map(|(time, all)| all.iter().map(|m| (*m, *time))));
                segments.push(times(&came(&segment), decided.len() as u64));
            }
            for time in 400..time + 3 {
                let from = moment_at(time, segments.len(), |i| Ok(segments[i].clone())).unwrap();
                let from = from.unwrap_or(if made.is_empty() { 0 } else { u64::MAX });
                assert!(
                    from == u64::MAX
                        || decided.iter().skip_while(|t| **t < time).count() + from as usize <= decided.len(),
                    "{time} begins at {from}: {decided:?}"
                );
                assert!(from < u64::MAX || made.iter().all(|m| m.1 < time), "{time} is not later than everything");
                assert!(made.iter().all(|(m, t)| *t > time - PAIR || *m < from), "{time} begins at {from}: {made:?}");
            }
        }
    }

    #[test]
    fn a_later_version_can_add_parts() {
        let (segment, chunk) = made();
        let mut more = other(&segment, &|b, p| {
            let longer = [&b[HERE..], &[1; 8]].concat();
            p.pop();
            add(b, p, 9, 0, b"new");
            add(b, p, ABOUT, MUST, &longer);
        });
        // So many parts that one read is just enough, or not any more.
        let empty = |end| other(&segment, &|b, p| (20..end).for_each(|kind| add(b, p, kind, 0, b"")));
        for (segment, flushed) in [(&more, 0), (&more, 1), (&empty(25), 0), (&empty(25), 1)] {
            let last = open(segment, &chunk, flushed).0.unwrap().1.unwrap();
            assert_eq!((last.0.moment, last.2.run), (42, 9));
        }
        // Nobody here reads the new part, but a segment that may have been lost has to be whole.
        more[HERE + size_of::<About>()] ^= 1;
        assert!(open(&more, &chunk, 1).0.unwrap().1.is_some());
        assert!(open(&more, &chunk, 0).0.unwrap().1.is_none());
        let must = other(&segment, &|b, p| add(b, p, 9, MUST, b"new"));
        for segment in [must, empty(26), empty(40)] {
            for flushed in [0, 1] {
                let (found, store) = open(&segment, &chunk, flushed);
                assert_eq!(found.err().unwrap().to_string(), "segment 1 was written by a later version");
                assert_eq!(store.list().unwrap(), [1], "it is still there");
            }
        }
    }

    #[test]
    fn a_wrong_list_is_an_error() {
        let (segment, chunk) = made();
        let fails = |what: &str, segment: &[u8]| {
            let e = open(segment, &chunk, 1).0.err().unwrap();
            assert!(e.kind() == io::ErrorKind::InvalidData && e.to_string().contains(what), "{what}, but: {e}");
        };
        let check = |what: &str, change: &dyn Fn(&mut Vec<u8>, &mut Vec<Listed>)| fails(what, &other(&segment, change));
        // As they lie there: from the runs to the times, then what it is about. Only the moments and the times may be missing.
        for i in 0..TIMES as usize {
            if ![MOMENTS, TIMES].contains(&(i as u32 + RUNS)) {
                check("missing", &|_, p| _ = p.remove(i));
            }
            check("twice", &|b, p| {
                let kind = p[i].kind;
                add(b, p, kind, MUST, b"");
            });
            check("overlap", &|_, p| p[i].len += 1);
            for far in [1 << 63, u64::MAX - 1, u64::MAX] {
                check("overlap", &|_, p| p[i].at = far);
                check("overlap", &|_, p| p[i].len = far);
            }
        }
        check("twice", &|b, p| (0..2).for_each(|_| add(b, p, 9, 0, b"")));
        check("overlap", &|_, p| p.swap(0, 1));
        check("about", &|b, p| {
            let short = b[HERE..].split_last().unwrap().1.to_vec();
            p.pop();
            add(b, p, ABOUT, MUST, &short);
        });
        // A part of a mark, although the checksum is right.
        check("index", &|b, p| (p[1].len, p[1].crc) = (23, crc32c::crc32c(&b[56..79])));
        for part in [0..8, 8..12, 0..12] {
            let (mut bad, tail) = (segment.clone(), segment.len() - TAIL);
            bad[tail..][part].fill(0xff);
            fails("no valid end", &bad);
        }
    }

    /// A server that runs for months writes many segments, and maybe nobody ever asks for one that it has to read again.
    #[test]
    fn the_indexes_in_memory_do_not_grow_with_the_segments() {
        let large = |tenths| {
            Arc::new(Index { table: vec![Row::default(); tenths * CACHE / 10 / size_of::<Row>()], ..Index::default() })
        };
        let mut cache = Cache::default();
        for id in 1..=100 {
            cache.put(id, large(1));
            assert!(cache.get(1).is_some(), "it was needed just before");
        }
        let ids = |cache: &Cache| cache.0.iter().map(|c| c.0).collect::<Vec<_>>();
        assert_eq!(ids(&cache), [&[1], &(92..=100).rev().collect::<Vec<_>>()[..]].concat());
        // Whoever needs one gets it, however large it is.
        cache.put(101, large(11));
        assert_eq!(ids(&cache), [101]);
    }
}
