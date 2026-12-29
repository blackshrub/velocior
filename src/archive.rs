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
//! that has received a batch, with its state after this segment. Rows only ever grow from one segment to the next, so a binary search over the segments finds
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
    aborted::{Aborted, Shared},
    buf::{Buf, Bytes},
    journal::{BATCH, CHANGE, Kept, Mark as Position},
    protocol::{
        batch::{self, Batch},
        wire::{Reader, Uuid},
    },
    server::files::is_full,
    slice::{Part, Slice, Source},
};
pub(crate) use compact::{Order, Orders};
pub use compact::{SIDE, Want};
use compact::{Sides, Work};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    ops::{Deref, Range, RangeInclusive},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
};

mod compact;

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
/// The number of a segment is the one of its last chunk. Above that a merged segment has how often its records were merged.
pub const TURN: u32 = 48;
/// So many small segments that follow each other are merged, also if all of their records are needed.
const SMALL: usize = 8;
/// A merged segment has at most so many times, or one for each of its batches.
const MOST_TIMES: usize = 1 << 16;

/// The last chunk of a segment.
pub fn last_chunk(id: u64) -> u64 {
    id & ((1 << TURN) - 1)
}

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
    /// A new file for a segment that is merged from others, with so many chunks up to its last one.
    fn create_merged(&self, id: u64, chunks: u64, size: u64) -> io::Result<Box<dyn Sink + '_>>;
    /// The most that a merged segment may take now. It needs space before it gives any back.
    fn room(&self) -> u64;
    /// Lets this merged segment exist, also after a power cut. Before that everything has to be on disk that was decided before the first call. As long
    /// as it is not, the answer is false.
    fn commit_merged(&self, id: u64) -> io::Result<bool>;
    /// Nobody needs what was written for this merged segment.
    fn give_up(&self, id: u64);
    /// The list of the sides, see `compact`. Nothing if there never was one.
    fn sides(&self) -> io::Result<Option<Vec<u8>>>;
    /// Whether there are sides, whatever a list says.
    fn has_sides(&self) -> io::Result<bool>;
    /// Removes all other sides.
    fn only_sides(&self, ids: &BTreeSet<u64>) -> io::Result<()>;
    /// A new side of at most about this size.
    fn create_side(&self, id: u64, size: u64) -> io::Result<Box<dyn Sink + '_>>;
    /// Lets these sides and this list count, also after a power cut. As with a merged segment, everything has to be on disk that was decided before the
    /// first call with this `turn`. If this fails and the disk is not full, nobody knows which list counts after a start.
    /// On the first turn, make the initial empty list durable before giving any file its name.
    fn commit_sides(&self, new: &[u64], turn: u64, initial: Option<&[u8]>, list: &[u8]) -> io::Result<bool>;
    /// The size of the segment's own file.
    fn size(&self, id: u64) -> io::Result<u64>;
    /// How much of the disk goes free with this segment.
    fn takes(&self, id: u64) -> io::Result<u64>;
    fn read(&self, id: u64, pos: u64, out: &mut [u8]) -> io::Result<()>;
    /// The same, if all of the part is in memory anyway.
    fn recent(&self, id: u64, pos: u64, len: u64) -> Option<Bytes>;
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
    /// What the segment with this state leaves out of each partition, because it was aborted. Nothing of that is stored.
    pub aborted: BTreeMap<u64, Aborted>,
}

/// What was aborted in each partition and is in files.
pub type Gone = BTreeMap<u64, Shared>;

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

    /// The first offset of this partition that is not older than `time`, and not among the first `bytes` that it ever got. Where there are no records
    /// nobody knows how old it is. That goes with the first record after it, so nobody has to begin elsewhere only because something was left out.
    fn expired(&self, slot: u64, time: i64, bytes: i64) -> i64 {
        let Some(row) = self.row(slot) else { return 0 };
        let (mut end, mut old, mut rest) = (0, true, self.runs(slot).map(|r| r.0.len as i64).sum::<i64>());
        for (run, marks) in self.runs(slot) {
            for (i, m) in marks.iter().enumerate() {
                let next = marks.get(i + 1).map_or((run.end, run.pos + run.len), |n| (n.first, n.pos));
                rest -= (next.1 - m.pos) as i64;
                old &= m.max_time < time;
                let is_far = row.bytes - rest <= bytes;
                if !old && !is_far {
                    return end;
                }
                end = if is_far || m.max_time >= 0 { next.0 } else { end };
            }
        }
        end
    }

    /// The bytes that are still needed, in whole pieces.
    fn live(&self, start: &dyn Fn(u64) -> i64) -> u64 {
        let live = |(i, run): (usize, &Run)| match start(run.slot) {
            start if start <= run.first => run.len,
            start if start >= run.end => 0,
            start => {
                let end = self.runs.get(i + 1).map_or(self.marks.len(), |r| r.mark as usize);
                let marks = &self.marks[run.mark as usize..end];
                run.pos + run.len - marks[marks.partition_point(|m| m.first <= start).max(1) - 1].pos
            }
        };
        self.runs.iter().enumerate().map(live).sum()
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

/// Offsets whose batches are left out, until it is known where they end: the partition, and the moment of the last one. In their place the segment
/// gets one short batch, so whatever else is missing is known to be lost.
#[derive(Default)]
struct Hole(Option<(u64, Range<i64>, u64)>);

impl Hole {
    /// What comes next in a segment: a batch of this partition that is left out, or anything else. Writes the one before if that is complete.
    fn next(
        &mut self,
        slot: u64,
        gone: Option<(&Batch, u64)>,
        (maker, sink, pos): (&mut Maker, &mut dyn Sink, &mut u64),
    ) -> io::Result<()> {
        if let (Some((of, offsets, last)), Some((b, moment))) = (&mut self.0, gone)
            && (*of, offsets.end) == (slot, b.base)
            && b.end() - offsets.start <= i32::MAX as i64
        {
            (offsets.end, *last) = (b.end(), moment);
            return Ok(());
        }
        if let Some((of, offsets, moment)) = self.0.take() {
            let b = batch::skip(offsets);
            sink.write(&b)?;
            maker.add(of, &Batch::head(&b).unwrap(), b.len(), *pos, moment);
            *pos += b.len() as u64;
        }
        self.0 = gone.map(|(b, moment)| (slot, b.base..b.end(), moment));
        Ok(())
    }
}

/// A batch in a chunk: which part of which group it is, and whether it lies in a long piece.
struct Spot {
    /// It was aborted, so only its offsets count.
    gone: bool,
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
    /// Compacted records, see there.
    sides: Arc<Sides>,
    /// Shared by all lists between two cleanings. So a cleaning knows when nobody can read any more what it removes.
    readers: Arc<()>,
}

impl Deref for List {
    type Target = [u64];

    fn deref(&self) -> &[u64] {
        &self.ids
    }
}

impl List {
    /// The files in which a partition goes on from this offset, `i` segments after the first one.
    fn way(&self, slot: u64, offset: i64, i: usize) -> impl DoubleEndedIterator<Item = u64> {
        self.sides.of(slot, offset).iter().map(|s| s.id).chain(self.ids[i..].iter().copied())
    }
}

pub struct Archive {
    store: Arc<dyn Store>,
    segments: RwLock<List>,
    /// Segments that are complete, but do not count yet: by their first chunk, with the last one.
    made: Mutex<BTreeMap<u64, (u64, Arc<Index>)>>,
    cache: Mutex<Cache>,
    tally: Mutex<Tally>,
    work: Mutex<Work>,
    /// See `Settings::long`.
    long: usize,
    /// How many bytes a merged segment has at most.
    large: u64,
    cluster: Uuid,
    /// What consumers got from here since the start. Whoever has read an answer adds it once, so producers never touch this.
    pub sent_records: AtomicU64,
    pub sent_bytes: AtomicU64,
    /// Of those, the bytes from the journal in replies that also needed a segment.
    pub sent_hot: AtomicU64,
    left: Mutex<Vec<(u64, Aborted)>>,
    /// So many of these bytes came from the memory for recent records.
    pub sent_recent: AtomicU64,
    /// The bytes of the records that the compaction has read, without compression.
    pub opened: AtomicU64,
}

/// What `Archive::merge` has done.
#[derive(Debug, PartialEq)]
pub enum Merge {
    /// There was nothing that is worth it.
    Nothing,
    /// A segment is written, but does not count yet.
    Waits,
    Done,
}

/// A merged segment that does not count yet: its number, those it stands for, its index, and what was left out of each partition.
type Pending = (u64, Vec<u64>, Index, Vec<(u64, Aborted)>);

/// How much each segment weighs. Only the thread that cleans needs this.
#[derive(Default)]
struct Tally {
    pending: Option<Pending>,
    /// Last start of each partition with runs in the archive. Slot numbers are never reused.
    starts: BTreeMap<u64, i64>,
    weights: BTreeMap<u64, Weight>,
    /// Something is wrong with these, so they stay as they are.
    bad: Vec<u64>,
    /// The partitions whose records no limit removes, see `Archive::beyond`.
    stays: Vec<u64>,
    /// Somebody was told that there is too much, and that nothing can be done.
    over: bool,
}

#[derive(Clone, Copy)]
struct Weight {
    /// Everything the segment has on the disk.
    all: u64,
    /// The records in it that are still needed.
    live: u64,
    /// What its own file has besides records.
    index: u64,
    /// How much of what is needed no limit removes. Counted when somebody asks.
    stays: Option<u64>,
}

impl Weight {
    /// At least half of it goes in a merge. So whatever is written frees at least as much, and nothing is merged for ever.
    fn half(&self) -> bool {
        2 * (self.live + self.index) <= self.all
    }
}

impl Tally {
    /// Segments that follow each other and that are worth being merged into one of at most `large` bytes.
    fn choose(&self, segments: &[u64], large: u64) -> Option<Vec<u64>> {
        let weigh = |id: &u64| self.weights.get(id).filter(|_| !self.bad.contains(id)).copied();
        // Neighbours with this property. All of their indexes are in memory at the same time.
        let groups = |fits: &dyn Fn(&Weight) -> bool| {
            let (mut all, mut live, mut index) = (vec![Vec::new()], 0, 0);
            for id in segments {
                let w = weigh(id).filter(|w| fits(w));
                if w.is_none_or(|w| live + index + w.live + w.index > large || index + w.index > large / 8) {
                    all.push(Vec::new());
                    (live, index) = (0, 0);
                }
                if let Some(w) = w {
                    all.last_mut().unwrap().push(*id);
                    (live, index) = (live + w.live, index + w.index);
                }
            }
            all
        };
        let gain = |ids: &Vec<u64>| ids.iter().filter_map(weigh).map(|w| w.all - w.live - w.index).sum::<u64>();
        let half = groups(&Weight::half).into_iter().max_by_key(gain).filter(|g| !g.is_empty());
        // Many small ones make reading slow, and each has a table of all partitions.
        half.or_else(|| groups(&|w| w.live + w.index <= large / SMALL as u64).into_iter().find(|g| g.len() >= SMALL))
    }
}

/// The index of a segment, while its records get their places.
struct Maker {
    index: Index,
    moments: Vec<u64>,
    long: u64,
}

impl Maker {
    /// The next batch of this partition lies at the byte `at`.
    fn add(&mut self, slot: u64, b: &Batch, len: usize, at: u64, moment: u64) {
        let (index, batch) = (&mut self.index, self.moments.len() as u32);
        if index.runs.last().is_none_or(|r| r.slot != slot || r.pos + r.len != at || r.end != b.base) {
            let mark = index.marks.len() as u32;
            index.runs.push(Run { slot, mark, batch, first: b.base, end: b.base, pos: at, len: 0, max_time: i64::MIN });
        }
        let run = index.runs.last_mut().unwrap();
        if run.len == 0 || at - index.marks.last().unwrap().pos >= 2 * self.long {
            index.marks.push(Mark { first: b.base, pos: at, max_time: i64::MIN, batch, zero: 0 });
        }
        let mark = index.marks.last_mut().unwrap();
        mark.max_time = mark.max_time.max(b.max_time);
        (run.end, run.len, run.max_time) = (b.end(), run.len + len as u64, run.max_time.max(b.max_time));
        self.moments.push(moment);
    }

    /// Writes everything that comes behind the records. Those end at the byte `pos`. Returns the size of the file, too.
    fn close(
        self,
        mut sink: Box<dyn Sink + '_>,
        mut pos: u64,
        about: About,
        (counts, changes, times): (&[u64], &[u8], &[(i64, u64)]),
    ) -> io::Result<(Index, u64)> {
        let Maker { index, moments, .. } = self;
        let moments: Vec<u64> = moments.iter().map(|m| m - about.first).collect();
        let short: Option<Vec<u32>> = moments.iter().map(|m| u32::try_from(*m).ok()).collect();
        let (wide, moments) = short.as_ref().map_or((WIDE, raw(&moments)), |m| (0, raw(m)));
        let (times, about) = (pack(times, about.first), [about]);
        let parts = [
            (RUNS, MUST, raw(&index.runs)),
            (MARKS, MUST, raw(&index.marks)),
            (TABLE, MUST, raw(&index.table)),
            (COUNTS, MUST, raw(counts)),
            (CHANGES, MUST, changes),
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
        let foot = Foot::write(pos, &list);
        sink.write(&foot)?;
        sink.close()?;
        Ok((index, pos + foot.len() as u64))
    }
}

/// A segment that goes into a merged one.
struct Old {
    id: u64,
    foot: Foot,
    index: Arc<Index>,
    moments: Vec<u64>,
    /// What was read last, and where that begins.
    buf: Vec<u8>,
    from: u64,
}

impl Old {
    /// Makes sure that these bytes are in `buf`, and says where. It reads ahead, because short runs lie in the order in which they are needed.
    fn look(&mut self, store: &dyn Store, pos: u64, len: usize, ahead: usize) -> io::Result<Range<usize>> {
        let have = self.from..self.from + self.buf.len() as u64;
        if !(have.contains(&pos) && pos + len as u64 <= have.end) {
            let end = if pos < IN_CHUNK { self.foot.parts[RUNS as usize - 1].at } else { 0 };
            self.buf.resize((end.saturating_sub(pos) as usize).min(ahead).max(len), 0);
            store.read(self.id, pos, &mut self.buf)?;
            self.from = pos;
        }
        let at = (pos - self.from) as usize;
        Ok(at..at + len)
    }
}

impl Archive {
    fn new(store: Arc<dyn Store>, list: List, (long, large): (usize, u64), cluster: Uuid) -> Archive {
        let segments = RwLock::new(list);
        let (made, cache, tally, work, sent_records, sent_bytes, sent_recent, opened) = Default::default();
        Archive {
            store,
            segments,
            made,
            cache,
            tally,
            work,
            long,
            large,
            cluster,
            sent_records,
            sent_bytes,
            sent_hot: AtomicU64::new(0),
            left: Mutex::default(),
            sent_recent,
            opened,
        }
    }

    /// `sizes`: from how many bytes on a piece is long, and how large a merged segment gets.
    pub fn open(store: Arc<dyn Store>, sizes: (usize, u64), cluster: Uuid) -> io::Result<(Archive, Option<Last>)> {
        let mut segments = store.list()?;
        // After a power cut the last ones may be incomplete or missing, if nobody waited for the disk. The first of those ends what can be
        // trusted, and the journal goes on from there. If only the server was killed, the system has all of them.
        let flushed = store.flushed();
        let sure = segments.partition_point(|id| last_chunk(*id) <= flushed);
        if sure < segments.len() {
            let checked = Archive::new(store.clone(), List::default(), sizes, cluster);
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
        let sides = Arc::new(Archive::open_sides(&*store, cluster)?);
        let ids = sides.files.iter().map(|f| f.id).collect();
        let list = List { ids: Arc::new(segments), sides, ..Default::default() };
        let archive = Archive::new(store, list, sizes, cluster);
        // Nothing is removed before it is certain that all of this belongs together.
        let foot = last.map(|id| archive.foot(id)).transpose()?;
        archive.store.only_sides(&ids)?;
        let Some((id, foot)) = last.zip(foot) else { return Ok((archive, None)) };
        let changes = archive.part(id, &foot.parts[CHANGES as usize - 1])?;
        let (index, counts) = archive.load(id, &foot)?;
        let mark = Position { run: foot.about.run, span: foot.about.span, counts };
        let snapshot = Snapshot { table: index.table, changes, moment: foot.about.next, ..Default::default() };
        Ok((archive, Some((snapshot, id, mark))))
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
                    if b.base != offset || Batch::whole(bytes).is_err() {
                        return Ok(false);
                    }
                    (offset, read) = (b.end(), read + bytes.len() as u64);
                }
                if read == 0 {
                    // One batch that is larger than the buffer.
                    let mut buf = Buf::new((end - pos) as usize);
                    self.store.read(id, pos, &mut buf)?;
                    let Some((b, bytes)) = batch::split(&buf).next().filter(|b| Batch::whole(b.1).is_ok()) else {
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
    /// This is about the segments there are. A compacted record can come from one that is gone, so it may be older than its moment says.
    pub fn moment_at(&self, time: i64) -> io::Result<Option<u64>> {
        let segments = self.segments.read().unwrap().clone();
        moment_at(time, segments.len(), |i| self.times(segments[i]))
    }

    /// The records of a partition before this offset are compacted.
    pub fn compacted(&self, slot: u64) -> i64 {
        self.segments.read().unwrap().sides.end(slot)
    }

    /// Every batch in the segments: its partition, its bytes and its moment. Only tests need this.
    #[doc(hidden)]
    pub fn batches(&self) -> io::Result<Vec<(u64, Bytes, u64)>> {
        let (list, mut found) = (self.segments.read().unwrap().clone(), Vec::new());
        for id in list.sides.files.iter().map(|s| s.id).chain(list.iter().copied()) {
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
            if id < SIDE {
                // The others are in the sides.
                let mut i = 0;
                found.retain(|(slot, bytes, _)| {
                    i += 1;
                    i <= before || Batch::head(bytes).is_none_or(|b| b.base >= list.sides.end(*slot))
                });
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
                    let gone = job.snapshot.aborted.get(&e.slot).is_some_and(|a| a.has(&b));
                    spots.push(Spot { gone, slot: e.slot, base: b.base, end: b.end(), group, part, long: false });
                }
            }
            let next = |a: &Spot, b: &Spot| {
                (a.slot, a.part + 1, a.end, a.gone, false) == (b.slot, b.part, b.base, false, b.gone)
            };
            for piece in spots[first..].chunk_by_mut(next) {
                let long = piece.iter().map(|s| part(s).0.len as usize).sum::<usize>() >= self.long;
                piece.iter_mut().for_each(|s| s.long = long && !s.gone);
            }
            used += group.len;
        }
        let some = |long: bool| spots.iter().filter(move |s| s.long == long && !s.gone);
        let sum = |long: bool| some(long).map(|s| part(s).0.len as usize).sum::<usize>();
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
        let holes = spots.iter().filter(|s| s.gone).count() * 2 * batch::HEAD;
        let copies = holes + short + if keep || !whole.is_empty() { 0 } else { long };
        let size = pos + (copies + job.snapshot.changes.len()) as u64;
        let mut sink = self.store.create(job.chunks.clone(), keep, size)?;
        if !whole.is_empty() {
            sink.blocks(&whole)?;
        }
        spots.sort_unstable_by_key(|s| (s.slot, s.base));
        // How a run begins is an entry, too, but it has no moment.
        let entries = job.groups.iter().flat_map(|g| &g.parts).map(|p| p.0);
        let moments = entries.filter(|e| matches!(e.kind, BATCH | CHANGE)).map(|e| e.moment);
        let start = moments.chain([job.snapshot.moment]).min().unwrap();
        let mut maker = self.maker(job.snapshot.table.clone());
        let mut hole = Hole::default();
        for s in &spots {
            let (group, one) = (&job.groups[s.group as usize], part(s));
            let b = batch(&one.2)?;
            hole.next(s.slot, s.gone.then_some((&b, one.0.moment)), (&mut maker, &mut *sink, &mut pos))?;
            if s.gone {
                continue;
            }
            let (place, from, len) = (&group.place, one.1, one.0.len as u64);
            let at = if keep && s.long {
                IN_CHUNK + place.pos + from as u64
            } else if s.long && !whole.is_empty() {
                places[(place.chunk - first) as usize] + place.pos + from as u64
            } else {
                sink.write(&group.payload(one).read()?)?;
                pos += len;
                pos - len
            };
            maker.add(s.slot, &b, len as usize, at, one.0.moment);
        }
        hole.next(0, None, (&mut maker, &mut *sink, &mut pos))?;
        let about = About {
            chunks: (id - first + 1) as u32,
            zero: 0,
            run: job.mark.run,
            span: job.mark.span,
            first: start,
            next: job.snapshot.moment,
            cluster: self.cluster.0,
        };
        let times = times(&job.groups, job.snapshot.moment);
        Ok(maker.close(sink, pos, about, (&job.mark.counts, &job.snapshot.changes, &times))?.0)
    }

    fn maker(&self, table: Vec<Row>) -> Maker {
        Maker { index: Index { table, ..Default::default() }, moments: Vec::new(), long: self.long as u64 }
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

    /// The same for the first segment behind the sides that has records from this offset on.
    fn first_from(&self, slot: u64, offset: i64, far: impl Fn(&Row) -> bool) -> io::Result<(usize, List)> {
        // If more is compacted in the meantime, a few segments too many are looked at.
        let clean = self.compacted(slot);
        self.first(slot, |r| r.end > offset.max(clean) && far(r))
    }

    /// Whole batches from the one that holds the first of these offsets on: up to `limit` bytes, and at least one batch if there is any.
    ///
    /// They follow each other without a gap. Records can become too old while somebody is on the way to them. Then this ends before the gap, and
    /// the client hears with its next request that they are gone.
    pub fn read(&self, slot: u64, offsets: Range<i64>, limit: usize) -> io::Result<Vec<Slice>> {
        self.read_part(slot, offsets, limit, true)
    }

    /// A fetch shares a byte limit across partitions. Only its first batch may exceed it.
    pub(crate) fn read_part(
        &self,
        slot: u64,
        offsets: Range<i64>,
        limit: usize,
        first_batch: bool,
    ) -> io::Result<Vec<Slice>> {
        let (mut found, mut bytes, mut offset) = (Vec::new(), 0, offsets.start);
        let (i, list) = self.first_from(slot, offset, |_| true)?;
        for id in list.way(slot, offset, i).take(SPAN) {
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
                let here = if long { self.store.recent(id, from, to - from).map(Slice::Here) } else { None };
                let there = match here {
                    None if long => self.store.near(id, from, to - from)?.map(|file| {
                        Slice::There(Part::new(file, from % IN_CHUNK, (to - from) as usize, next - offset))
                    }),
                    here => here,
                };
                if let Some(slice) = there {
                    (bytes, offset) = (bytes + slice.len(), next);
                    found.push(slice);
                    if bytes >= limit || offset < run.end || offset >= offsets.end {
                        return Ok(found);
                    }
                    continue;
                }
                // Often there is only a little left at the end, and the next batch is too long for that.
                if (!first_batch || bytes > 0) && marks[first].first == offset {
                    let mut start = [0; 12];
                    match self.store.recent(id, from, 12) {
                        Some(b) => start.copy_from_slice(&b),
                        None => self.store.read(id, from, &mut start)?,
                    }
                    if batch::length(&start) > limit - bytes {
                        return Ok(found);
                    }
                }
                // The last byte that is worth reading is known, too.
                let last = first + 1 + marks[first + 1..].partition_point(|m| m.pos < most);
                let to = marks.get(last).map_or(run.pos + run.len, |m| m.pos);
                let all = match self.store.recent(id, from, to - from) {
                    Some(b) => b,
                    None => {
                        let mut buf = Buf::new((to - from) as usize);
                        self.store.read(id, from, &mut buf)?;
                        Bytes::new(&Arc::new(buf), 0, (to - from) as usize)
                    }
                };
                let (mut start, mut len, mut full) = (0, 0, false);
                for (b, one) in batch::split(&all) {
                    if b.end() <= offset {
                        start += one.len();
                        continue;
                    }
                    full =
                        bytes + len + one.len() > limit && (!first_batch || bytes + len > 0) || b.base >= offsets.end;
                    if full {
                        break;
                    }
                    len += one.len();
                    offset = b.end();
                }
                if len > 0 {
                    found.push(Slice::Here(all.part(start, len)));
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
        let (i, list) = self.first_from(slot, from, |_| true)?;
        for id in list.way(slot, from, i).take(SPAN) {
            let from = if id < SIDE { from.max(list.sides.end(slot)) } else { from };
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
        let (i, list) = self.first_from(slot, start, |r| r.max_time >= time)?;
        for id in list.way(slot, start, i) {
            let start = if id < SIDE { start.max(list.sides.end(slot)) } else { start };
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
        let last = self.segments.read().unwrap().last().copied();
        let Some(last) = last else { return Ok(None) };
        // The table counts deleted records too, but nearly always the latest one is still there. Then this finds it at once.
        let Some(newest) = self.index(last)?.row(slot).map(|r| r.max_time) else { return Ok(None) };
        if let Some(found) = self.find_time(slot, start, newest)? {
            return Ok(Some(found));
        }
        let (i, list) = self.first_from(slot, start, |_| true)?;
        let (mut latest, mut over) = (None, false);
        // From the newest on: nothing up to the end of a segment is later than its table says. The one of a side only speaks for that side.
        for id in list.way(slot, start, i).rev() {
            if id < SIDE && over {
                continue;
            }
            let start = if id < SIDE { start.max(list.sides.end(slot)) } else { start };
            let index = self.index(id)?;
            if index.row(slot).is_some_and(|r| latest >= Some(r.max_time)) {
                over = true;
                continue;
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
        let end = self.expired_there(slot, time, bytes)?;
        let sides = self.segments.read().unwrap().sides.clone();
        // What the segments say about records in the sides was true before those were compacted.
        if end > sides.end(slot) { Ok(end) } else { self.expired_side(&sides, slot, time, bytes) }
    }

    /// The same, if none of them were compacted.
    fn expired_there(&self, slot: u64, time: i64, bytes: i64) -> io::Result<i64> {
        let mut end = 0;
        for far in [&(|r: &Row| r.max_time >= time) as &dyn Fn(&Row) -> bool, &|r: &Row| r.bytes > bytes] {
            let (kept, segments) = self.first(slot, far)?;
            if let Some(row) =
                kept.checked_sub(1).map(|i| self.index(segments[i])).transpose()?.and_then(|x| x.row(slot).copied())
            {
                end = end.max(row.end);
            }
            // A merged one can have the records of a long time.
            if let Some(id) = segments.get(kept).filter(|id| **id >> TURN > 0) {
                end = end.max(self.index(*id)?.expired(slot, time, bytes));
            }
        }
        Ok(end)
    }

    /// Removes segments nobody needs: every run in them ends before `start` of its partition says the records begin. Slots from `known` on are left
    /// alone. Returns how many went.
    ///
    /// The last one always stays, because it holds the state. So does the last one that is on disk for certain, and everything after it: a start
    /// after a power cut may have to go back to it, and takes a missing number behind it for a loss.
    pub fn clean(&self, start: &dyn Fn(u64) -> i64, known: u64) -> io::Result<usize> {
        let (segments, start) = self.begin(start);
        let start = &start;
        let mut tally = self.tally.lock().unwrap();
        let mut look: BTreeSet<usize> =
            (0..segments.len()).filter(|i| !tally.weights.contains_key(&segments[*i])).collect();
        let mut changed = Vec::new();
        for (&slot, &old) in tally.starts.range(..known) {
            let new = start(slot);
            if old == new {
                continue;
            }
            changed.push((slot, new));
            if look.len() == segments.len() {
                continue;
            }
            if new == i64::MAX {
                // A deleted partition has no rows any more that lead to its records.
                look = (0..segments.len()).collect();
                continue;
            }
            // There can be more segments by now, but these are still the first ones.
            let place = |offset| Ok::<_, io::Error>(self.first(slot, |r| r.end > offset)?.0);
            look.extend((place(old)?..=place(new)?).filter(|i| *i < segments.len()));
        }
        for id in look.into_iter().map(|i| segments[i]) {
            let index = self.peek(id)?;
            tally.weights.insert(id, self.weigh(id, &index, start)?);
            for runs in index.runs.chunk_by(|a, b| a.slot == b.slot) {
                let slot = runs[0].slot;
                if let std::collections::btree_map::Entry::Vacant(entry) = tally.starts.entry(slot) {
                    let from = if slot < known { start(slot) } else { 0 };
                    if from != i64::MAX {
                        entry.insert(from);
                    }
                }
            }
            self.store.wait();
        }
        // Publish new starts only after every affected segment has been weighed. An I/O error must leave the work for the next pass.
        for (slot, new) in changed {
            if new == i64::MAX {
                tally.starts.remove(&slot);
            } else {
                tally.starts.insert(slot, new);
            }
        }
        let busy = |id: &u64| tally.pending.as_ref().is_some_and(|p| p.1.contains(id));
        let is_gone = |id: &u64| tally.weights[id].live == 0 && !busy(id);
        let gone: Vec<u64> = self.settled(&segments).iter().copied().filter(is_gone).collect();
        if !gone.is_empty() {
            gone.iter().for_each(|id| _ = tally.weights.remove(id));
            self.swap(&gone, None)?;
        }
        Ok(gone.len())
    }

    /// If all segments together take more than `most`: up to which one the records have to go, except those of the partitions in `stays`. The oldest
    /// go first, until a little less than `most` is left, so that this does not come again at once. The newest quarter never goes: what stays could
    /// take all the space, and then nobody else would have any records.
    pub fn beyond(&self, most: u64, stays: &[u64]) -> io::Result<Option<u64>> {
        let mut tally = self.tally.lock().unwrap();
        let (segments, sides) = {
            let list = self.segments.read().unwrap();
            (list.ids.clone(), list.sides.size())
        };
        let Tally { starts, weights, bad, stays: before, over, .. } = &mut *tally;
        if before != stays {
            *before = stays.to_vec();
            weights.values_mut().for_each(|w| w.stays = None);
        }
        // What a merge frees counts as free already.
        let size = |id: &u64, w: &Weight| if w.half() && !bad.contains(id) { w.live + w.index } else { w.all };
        let newer: u64 = segments.iter().filter_map(|id| Some(size(id, weights.get(id)?))).sum();
        let all = newer + sides;
        if all <= most {
            *over = false;
            return Ok(None);
        }
        let (mut left, mut newer, mut last) = (all, newer, None);
        let start = |slot| match stays.binary_search(&slot) {
            Ok(_) => starts.get(&slot).copied().unwrap_or(0),
            Err(_) => i64::MAX,
        };
        for id in self.settled(&segments) {
            let Some(w) = weights.get_mut(id) else { break };
            newer -= size(id, w);
            if newer < most / 4 || left <= most - most / 32 {
                break;
            }
            if w.stays.is_none() {
                w.stays = Some(self.peek(*id)?.live(&start));
                self.store.wait();
            }
            let stays = w.stays.unwrap();
            if stays < w.live {
                last = Some(*id);
                left -= size(id, w) - if stays == 0 { 0 } else { (stays + w.index).min(size(id, w)) };
            }
        }
        if last.is_none() && !std::mem::replace(over, true) {
            eprintln!(
                "The records on disk take {all} bytes, and only {most} are allowed. The rest belongs to topics without a limit or is too new."
            );
        }
        Ok(last)
    }

    /// Where the records of this partition end in this segment. Zero if it has none up to there.
    pub fn end(&self, id: u64, slot: u64) -> io::Result<i64> {
        Ok(self.index(id)?.row(slot).map_or(0, |r| r.end))
    }

    /// The segments, and where the records of each partition begin in them. Those before that are in the sides.
    fn begin<'a>(&self, start: &'a dyn Fn(u64) -> i64) -> (Arc<Vec<u64>>, impl Fn(u64) -> i64 + use<'a>) {
        let list = self.segments.read().unwrap();
        let sides = list.sides.clone();
        (list.ids.clone(), move |slot| start(slot).max(sides.end(slot)))
    }

    fn weigh(&self, id: u64, index: &Index, start: &dyn Fn(u64) -> i64) -> io::Result<Weight> {
        let records: u64 = index.runs.iter().filter(|r| r.pos < IN_CHUNK).map(|r| r.len).sum();
        Ok(Weight {
            all: self.store.takes(id)?,
            live: index.live(start),
            index: self.store.size(id)? - records,
            stays: None,
        })
    }

    /// The segments that may go: a start never needs them.
    fn settled<'a>(&self, segments: &'a [u64]) -> &'a [u64] {
        let flushed = self.store.flushed();
        let end = segments.partition_point(|id| last_chunk(*id) < flushed);
        &segments[..end.min(segments.len().saturating_sub(1))]
    }

    /// The segments that are on the disk for good.
    fn flushed<'a>(&self, segments: &'a [u64]) -> &'a [u64] {
        let flushed = self.store.flushed();
        &segments[..segments.partition_point(|id| last_chunk(*id) <= flushed)]
    }

    /// Like `index`, but whoever goes through all segments does not push out what others need.
    fn peek(&self, id: u64) -> io::Result<Arc<Index>> {
        let known = self.cache.lock().unwrap().0.iter().find(|c| c.0 == id).map(|c| c.1.clone());
        known.map_or_else(|| Ok(Arc::new(self.load(id, &self.foot(id)?)?.0)), Ok)
    }

    /// From now on nobody finds these segments, and maybe finds this one in their place. Then their files go.
    fn swap(&self, old: &[u64], new: Option<u64>) -> io::Result<()> {
        let is_old = |id: &u64| old.binary_search_by_key(&last_chunk(*id), |o| last_chunk(*o)).is_ok();
        let readers = {
            let mut all = self.segments.write().unwrap();
            let at = all.partition_point(|id| last_chunk(*id) < last_chunk(old[0]));
            let mut ids: Vec<u64> = all.iter().copied().filter(|id| !is_old(id)).collect();
            new.into_iter().for_each(|id| ids.insert(at, id));
            all.ids = Arc::new(ids);
            std::mem::take(&mut all.readers)
        };
        self.remove(readers, old)
    }

    /// Nobody finds these files any more. As soon as nobody reads from them, they go.
    fn remove(&self, mut readers: Arc<()>, old: &[u64]) -> io::Result<()> {
        // Their files are used again, and nobody may look for them then. That does not take long, because no reader waits for a client.
        while Arc::get_mut(&mut readers).is_none() {
            self.store.wait();
        }
        self.cache.lock().unwrap().0.retain(|c| !old.contains(&c.0));
        old.iter().try_for_each(|id| self.store.remove(*id))
    }

    // ---- Merging.

    /// One partition whose records stay would hold back the segments of all others. So segments that follow each other become one that has only
    /// the records somebody still needs. `start` is the one of the last cleaning.
    ///
    /// Batches that are known to be aborted are left out, see `left`. They are not in `gone` after that: they are no reason to write a segment again.
    pub fn merge(&self, start: &dyn Fn(u64) -> i64, gone: &mut Gone) -> io::Result<Merge> {
        let mut tally = self.tally.lock().unwrap();
        let (segments, start) = self.begin(start);
        let start = &start;
        if tally.pending.is_none() {
            let large = self.large.min(self.store.room());
            let settled = self.settled(&segments);
            let old = match tally.choose(settled, large) {
                None => self.crowded(&tally, settled, gone)?,
                some => some,
            };
            let Some(old) = old else { return Ok(Merge::Nothing) };
            let turn = old.iter().map(|id| id >> TURN).max().unwrap() + 1;
            let new = last_chunk(old[old.len() - 1]) | turn << TURN;
            let live = old.iter().map(|id| tally.weights[id].live).sum();
            let before = segments.iter().take_while(|id| **id != old[0]).last();
            match self.write_merged(before, &old, new, live, start, gone) {
                Ok((index, left)) => tally.pending = Some((new, old, index, left)),
                Err(e) => {
                    self.store.give_up(new);
                    return match e.kind() {
                        // Another time.
                        _ if is_full(&e) => Ok(Merge::Nothing),
                        // They stay as they are, and others can still be merged.
                        io::ErrorKind::InvalidData | io::ErrorKind::Unsupported => {
                            eprintln!("Old segments cannot be merged: {e}");
                            tally.bad.extend(old);
                            Ok(Merge::Done)
                        }
                        _ => Err(e),
                    };
                }
            }
        }
        let (new, old, index, left) = tally.pending.take().unwrap();
        match self.store.commit_merged(new) {
            Ok(true) => {}
            Ok(false) => {
                tally.pending = Some((new, old, index, left));
                return Ok(Merge::Waits);
            }
            Err(e) => {
                self.store.give_up(new);
                return if is_full(&e) { Ok(Merge::Nothing) } else { Err(e) };
            }
        }
        old.iter().for_each(|id| _ = tally.weights.remove(id));
        tally.weights.insert(new, self.weigh(new, &index, start)?);
        self.cache.lock().unwrap().put(new, Arc::new(index));
        self.swap(&old, Some(new))?;
        for (slot, all) in &left {
            gone.entry(*slot).and_modify(|files| files.remove(all));
        }
        self.left.lock().unwrap().extend(left);
        Ok(Merge::Done)
    }

    /// What merging has left out since the last call, for each partition. No file has it any more.
    pub fn left(&self) -> Vec<(u64, Aborted)> {
        std::mem::take(&mut self.left.lock().unwrap())
    }

    /// The segment that holds most of what was aborted, if there is so much that it is worth writing it again only for that. This is what limits how
    /// much of it somebody has to remember.
    fn crowded(&self, tally: &Tally, segments: &[u64], gone: &Gone) -> io::Result<Option<Vec<u64>>> {
        let many = (self.large >> 20).max(1) as usize;
        if gone.values().map(|g| g.look().len()).sum::<usize>() < many {
            return Ok(None);
        }
        let mut counts: BTreeMap<u64, usize> = BTreeMap::new();
        for (&slot, gone) in gone {
            let all = gone.firsts();
            let mut rest = &all[..];
            while let Some(first) = rest.first() {
                let (i, list) = self.first(slot, |r| r.end > *first)?;
                let Some(id) = list.get(i) else { break };
                let end = self.index(*id)?.row(slot).map_or(0, |r| r.end);
                let here = rest.partition_point(|first| *first < end);
                *counts.entry(*id).or_default() += here;
                rest = &rest[here..];
            }
        }
        let fits = |id: &u64| {
            let is_free = segments.contains(id) && !tally.bad.contains(id);
            is_free && tally.weights.get(id).is_some_and(|w| w.live + w.index <= self.store.room())
        };
        let most = counts.into_iter().filter(|(id, n)| *n >= many && fits(id)).max_by_key(|c| c.1);
        Ok(most.map(|(id, _)| vec![id]))
    }

    fn old(&self, id: u64) -> io::Result<Old> {
        let (foot, index, moments) = (self.foot(id)?, self.peek(id)?, self.moments(id)?);
        Ok(Old { id, foot, index, moments, buf: Vec::new(), from: 0 })
    }

    /// The state after these segments is the one after the last of them, so everything that says so is taken from there as it is.
    /// Returns what was left out as well. `before` is the segment before them.
    fn write_merged(
        &self,
        before: Option<&u64>,
        old: &[u64],
        new: u64,
        size: u64,
        start: &dyn Fn(u64) -> i64,
        gone: &Gone,
    ) -> io::Result<(Index, Vec<(u64, Aborted)>)> {
        let before = before.map(|id| self.peek(*id)).transpose()?;
        let mut old = old.iter().map(|id| self.old(*id)).collect::<io::Result<Vec<Old>>>()?;
        if let Some(o) = old.iter().find(|o| o.foot.parts.iter().any(|p| p.kind > TIMES)) {
            return Err(later(o.id));
        }
        let last = old.last().unwrap();
        let (foot, begin) = (&last.foot, last_chunk(old[0].id) + 1 - old[0].foot.about.chunks as u64);
        let chunks = last_chunk(new) + 1 - begin;
        let first = old.iter().map(|o| o.foot.about.first).min().unwrap();
        let about = About { chunks: chunks as u32, first, ..foot.about };
        let counts = cooked::<u64>(&self.part(last.id, &foot.parts[COUNTS as usize - 1])?);
        let changes = self.part(last.id, &foot.parts[CHANGES as usize - 1])?;
        let mut times = Vec::new();
        for o in &old {
            times.extend(self.times(o.id)?);
        }
        let mut maker = self.maker(last.index.table.clone());
        let slots: Vec<(u64, i64)> = maker.index.table.iter().map(|r| (r.slot, r.end)).collect();
        let (mut hole, mut left) = (Hole::default(), Vec::new());
        let (mut sink, mut pos, mut rest) = (self.store.create_merged(new, chunks, size + changes.len() as u64)?, 0, 0);
        let (ahead, step) = (((4 << 20) / old.len()).clamp(16 << 10, 256 << 10), (2 * self.long).max(4 << 10));
        for (slot, end) in slots {
            let from = start(slot);
            let first = before.as_ref().and_then(|b| b.row(slot)).map_or(0, |r| r.end);
            let gone = gone.get(&slot).map_or_else(Aborted::default, |g| g.within(&(first..end)));
            for o in &mut old {
                let index = o.index.clone();
                for (mark, end) in index.pieces(slot, from) {
                    let len = (end - mark.pos) as usize;
                    let here = o.look(&*self.store, mark.pos, len, ahead)?;
                    let mut read = 0;
                    for ((b, bytes), moment) in batch::split(&o.buf[here]).zip(&o.moments[mark.batch as usize..]) {
                        read += bytes.len();
                        if b.end() <= from {
                            continue;
                        }
                        if Batch::whole(bytes).is_err() {
                            return Err(damaged(o.id, "a batch does not match its checksum"));
                        }
                        let is_gone = b.is_control() || gone.has(&b);
                        hole.next(slot, is_gone.then_some((&b, *moment)), (&mut maker, &mut *sink, &mut pos))?;
                        if is_gone {
                            continue;
                        }
                        sink.write(bytes)?;
                        maker.add(slot, &b, bytes.len(), pos, *moment);
                        pos += bytes.len() as u64;
                    }
                    if read != len {
                        return Err(damaged(o.id, "a run does not hold what the index says"));
                    }
                    // Nobody waits for this, so everybody else goes first.
                    rest += len;
                    while rest >= step {
                        rest -= step;
                        self.store.wait();
                    }
                }
            }
            if !gone.is_empty() {
                left.push((slot, gone));
            }
        }
        hole.next(0, None, (&mut maker, &mut *sink, &mut pos))?;
        // The times of records that are gone would add up over the years.
        let (step, last) = (times.len().div_ceil(MOST_TIMES.max(maker.moments.len())), times.len().saturating_sub(1));
        let times: Vec<_> =
            (0..times.len()).filter(|i| i.is_multiple_of(step) || *i == last).map(|i| times[i]).collect();
        Ok((maker.close(sink, pos, about, (&counts, &changes, &times))?.0, left))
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
    use crate::core::stable::Marks;
    use crate::hash::Random;
    use crate::journal::{Entry, Place};
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

    /// Segments, and the file of a chunk where the records stay unless there is none.
    #[derive(Default)]
    pub(super) struct Memory {
        pub segments: Mutex<BTreeMap<u64, Vec<u8>>>,
        pub(super) chunk: Vec<u8>,
        pub(super) sides: Mutex<Option<Vec<u8>>>,
        /// There is no space for a merged segment.
        pub full: AtomicBool,
        /// So much of the disk belongs to others.
        pub taken: AtomicU64,
        /// The next one has to wait before it counts.
        pub late: AtomicBool,
        pub flushed: u64,
        /// Where somebody read, and how much.
        pub(super) reads: Mutex<Vec<(u64, usize)>>,
        /// Somebody who still reads from some segments, and how often the others have to wait for that.
        pub(super) reader: Mutex<Option<(u32, List)>>,
    }

    /// Lets an archive make a segment of one chunk with these batches: slot, first offset, moment and bytes. `rows` is the state after them.
    pub(super) fn settle(archive: &Archive, chunk: u64, all: &[(u64, i64, u64, Vec<u8>)], rows: &[Row], next: u64) {
        settle_without(archive, chunk, all, rows, next, BTreeMap::new());
    }

    /// The same without what was aborted.
    fn settle_without(
        archive: &Archive,
        chunk: u64,
        all: &[(u64, i64, u64, Vec<u8>)],
        rows: &[Row],
        next: u64,
        aborted: BTreeMap<u64, Aborted>,
    ) {
        let bytes: Vec<u8> = all.iter().flat_map(|b| &b.3).copied().collect();
        let mut buf = Buf::new(bytes.len());
        buf.copy_from_slice(&bytes);
        let (buf, mut at) = (Arc::new(buf), 0);
        let part = |(slot, base, moment, b): &(u64, i64, u64, Vec<u8>)| {
            let len = b.len() as u32;
            let entry = Entry { kind: BATCH, slot: *slot, number: 0, moment: *moment, base: *base, len, crc: 0 };
            at += b.len();
            (entry, (at - b.len()) as u32, Bytes::new(&buf, at - b.len(), b.len()))
        };
        let (parts, order) = (all.iter().map(part).collect(), (0..all.len() as u32).collect());
        let group = Arc::new(Kept::new(Place { chunk, pos: 0 }, bytes.len(), next as i64 * 10, 1, parts, order, 1));
        let changes = chunk.to_le_bytes().to_vec();
        let snapshot = Snapshot { table: rows.to_vec(), changes, moment: next, aborted };
        let mark = Position { run: 1, span: chunk, counts: vec![chunk; 2] };
        let chunks = chunk..=chunk;
        archive.settle(&Settle { chunks, groups: vec![group], snapshot, mark, hold: Arc::default() }).unwrap();
    }

    impl Store for Memory {
        fn list(&self) -> io::Result<Vec<u64>> {
            let mut all: Vec<u64> = self.segments.lock().unwrap().keys().copied().filter(|id| *id < SIDE).collect();
            all.sort_by_key(|id| last_chunk(*id));
            Ok(all)
        }

        fn create(&self, chunks: RangeInclusive<u64>, _: bool, _: u64) -> io::Result<Box<dyn Sink + '_>> {
            Ok(Box::new(Writing(self, *chunks.end())))
        }

        fn room(&self) -> u64 {
            u64::MAX - self.taken.load(Relaxed)
        }

        fn create_merged(&self, id: u64, _: u64, _: u64) -> io::Result<Box<dyn Sink + '_>> {
            if self.full.load(Relaxed) {
                Err(io::ErrorKind::StorageFull.into())
            } else {
                Ok(Box::new(Writing(self, id)))
            }
        }

        fn commit_merged(&self, _: u64) -> io::Result<bool> {
            self.reader.lock().unwrap().iter_mut().for_each(|r| r.0 = 3);
            Ok(!self.late.swap(false, Relaxed))
        }

        fn give_up(&self, id: u64) {
            self.segments.lock().unwrap().remove(&id);
        }

        fn takes(&self, id: u64) -> io::Result<u64> {
            self.size(id)
        }

        fn sides(&self) -> io::Result<Option<Vec<u8>>> {
            Ok(self.sides.lock().unwrap().clone())
        }

        fn has_sides(&self) -> io::Result<bool> {
            Ok(self.segments.lock().unwrap().keys().any(|id| *id >= SIDE))
        }

        fn only_sides(&self, ids: &BTreeSet<u64>) -> io::Result<()> {
            self.segments.lock().unwrap().retain(|id, _| *id < SIDE || ids.contains(id));
            Ok(())
        }

        fn create_side(&self, id: u64, _: u64) -> io::Result<Box<dyn Sink + '_>> {
            self.create_merged(id, 0, 0)
        }

        fn commit_sides(&self, _: &[u64], turn: u64, initial: Option<&[u8]>, list: &[u8]) -> io::Result<bool> {
            let counts = self.commit_merged(turn)?;
            if counts {
                let mut sides = self.sides.lock().unwrap();
                assert!(sides.is_some() || initial.is_some());
                *sides = Some(list.to_vec());
            }
            Ok(counts)
        }

        fn commit(&self, _: u64) -> io::Result<()> {
            Ok(())
        }

        fn whole(&self, _: u64) -> Option<Bytes> {
            None
        }

        fn wait(&self) {
            let mut reader = self.reader.lock().unwrap();
            match reader.as_mut() {
                Some((0, _)) => *reader = None,
                Some((left, _)) => *left -= 1,
                None => {}
            }
        }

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
            !self.chunk.is_empty()
        }

        fn size(&self, id: u64) -> io::Result<u64> {
            Ok(self.segments.lock().unwrap()[&id].len() as u64)
        }

        fn read(&self, id: u64, pos: u64, out: &mut [u8]) -> io::Result<()> {
            self.reads.lock().unwrap().push((pos, out.len()));
            let segments = self.segments.lock().unwrap();
            let file = if pos < IN_CHUNK { &segments[&id] } else { &self.chunk };
            // Nobody may read behind the end.
            out.copy_from_slice(&file[(pos % IN_CHUNK) as usize..][..out.len()]);
            Ok(())
        }

        fn recent(&self, _: u64, _: u64, _: u64) -> Option<Bytes> {
            None
        }

        fn near(&self, _: u64, _: u64, _: u64) -> io::Result<Option<Arc<dyn Source>>> {
            Ok(None)
        }

        fn expect(&self, _: u64, _: u64, _: u64) -> io::Result<()> {
            Ok(())
        }

        fn remove(&self, id: u64) -> io::Result<()> {
            assert!(self.reader.lock().unwrap().is_none(), "somebody still reads from it");
            self.segments.lock().unwrap().remove(&id).expect("it is there");
            Ok(())
        }
    }

    struct Writing<'a>(&'a Memory, u64);

    impl Sink for Writing<'_> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
            self.0.segments.lock().unwrap().entry(self.1).or_default().extend_from_slice(bytes);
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
    pub(super) const OURS: Uuid = Uuid([7; 16]);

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
        let snapshot = Snapshot { table: vec![ROW], changes: vec![5; 300], moment: 42, ..Default::default() };
        let mark = Position { run: 9, span: 8, counts: vec![6, 7] };
        let store = Arc::new(Memory { chunk: chunk.clone(), ..Default::default() });
        let archive = Archive::new(store.clone(), List::default(), (1, 0), OURS);
        archive.settle(&Settle { chunks: 1..=1, groups: vec![group], snapshot, mark, hold: Arc::default() }).unwrap();
        let segment = store.segments.lock().unwrap().remove(&1).unwrap();
        (segment, chunk)
    }

    /// Starts with this segment.
    fn open(segment: &[u8], chunk: &[u8], flushed: u64) -> (io::Result<(Archive, Option<Last>)>, Arc<Memory>) {
        let segments = Mutex::new([(1, segment.to_vec())].into());
        let store = Arc::new(Memory { segments, chunk: chunk.to_vec(), flushed, ..Default::default() });
        (Archive::open(store.clone(), (1, 0), OURS), store)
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
        let snapshot = Snapshot { table, moment, ..Default::default() };
        let archive = Archive::new(Arc::new(Memory { chunk, ..Default::default() }), List::default(), (long, 0), OURS);
        let mark = Position::default();
        archive.settle(&Settle { chunks: 1..=1, groups: vec![group], snapshot, mark, hold: Arc::default() }).unwrap();
        // Whoever reads from it now has to look at the segment itself.
        archive.cache.lock().unwrap().0.clear();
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
            let (segments, theirs) = (Mutex::new([(1, segment.clone())].into()), Uuid([8; 16]));
            let store = Arc::new(Memory { segments, chunk: chunk.clone(), flushed, ..Default::default() });
            let e = Archive::open(store.clone(), (1, 0), theirs).err().unwrap().to_string();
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

    /// Segments with random batches of some partitions. They are what a disk would have after a while.
    struct Story {
        store: Arc<Memory>,
        archive: Archive,
        random: Random,
        /// By slot and first offset: the moment, the time of the records, and the bytes.
        all: BTreeMap<(u64, i64), (u64, i64, Vec<u8>)>,
        rows: Vec<Row>,
        starts: Vec<i64>,
        moment: u64,
        segments: u64,
        /// A batch has at most so many records.
        records: u64,
        /// Nothing expires while a merge waits.
        calm: bool,
    }

    impl Story {
        fn new(seed: u64, slots: u64, large: u64) -> Story {
            let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
            let archive = Archive::new(store.clone(), List::default(), (300, large), OURS);
            let rows = (0..slots).map(|slot| Row { slot, start: 0, end: 0, bytes: 0, max_time: i64::MIN }).collect();
            let (all, starts) = (BTreeMap::new(), vec![0; slots as usize]);
            Story {
                store,
                archive,
                random: Random(seed),
                all,
                rows,
                starts,
                moment: 0,
                segments: 0,
                records: 1,
                calm: false,
            }
        }

        /// One more segment with batches of these partitions, in this order.
        fn add(&mut self, slots: &[u64]) {
            self.segments += 1;
            let mut found = Vec::new();
            for &slot in slots {
                let (row, time) = (&mut self.rows[slot as usize], self.moment as i64 * 10);
                let value = vec![slot as u8; 1 + self.random.below(200) as usize];
                let count = 1 + self.random.below(self.records);
                let mut one = batch::build(&vec![(time, &b"k"[..], &value[..]); count as usize], -1, -1, -1);
                one[..8].copy_from_slice(&row.end.to_be_bytes());
                let base = row.end;
                (row.end, row.bytes, row.max_time) = (base + count as i64, row.bytes + one.len() as i64, time);
                found.push((slot, base, self.moment, one.clone()));
                self.all.insert((slot, base), (self.moment, time, one));
                self.moment += count;
            }
            settle(&self.archive, self.segments, &found, &self.rows, self.moment);
        }

        fn clean(&self) -> usize {
            self.archive.clean(&|slot| self.starts[slot as usize], self.starts.len() as u64).unwrap()
        }

        /// Returns how often, and how many went as a whole meanwhile.
        fn merge_all(&mut self) -> (usize, usize) {
            let (mut count, mut gone) = (0, 0);
            loop {
                self.store.late.store(self.random.below(4) == 0, Relaxed);
                match self.archive.merge(&|slot| self.starts[slot as usize], &mut Gone::new()).unwrap() {
                    Merge::Nothing => return (count, gone),
                    // More can expire until then.
                    Merge::Waits if self.calm => {}
                    Merge::Waits => {
                        let slot = self.random.below(self.rows.len() as u64) as usize;
                        self.starts[slot] = self.starts[slot].max(self.rows[slot].end - 100);
                        gone += self.clean();
                    }
                    Merge::Done => count += 1,
                }
            }
        }

        fn merge(&mut self) -> usize {
            self.merge_all().0
        }

        fn size(&self) -> u64 {
            self.store.segments.lock().unwrap().values().map(|s| s.len() as u64).sum()
        }

        /// Everything that is still needed is there, once, in order, with its moment, and nothing else than what was once there.
        fn check(&mut self, archive: &Archive) {
            let mut found = BTreeMap::new();
            for (slot, bytes, moment) in archive.batches().unwrap() {
                let base = Batch::read(&bytes).unwrap().base;
                let all = &self.all[&(slot, base)];
                assert!(all.0 == moment && all.2 == bytes[..], "slot {slot}, offset {base}");
                assert!(found.insert((slot, base), ()).is_none(), "slot {slot}, offset {base} is there twice");
            }
            let end = |bytes: &[u8]| Batch::read(bytes).unwrap().end();
            for ((slot, base), (.., one)) in &self.all {
                assert!(
                    end(one) <= self.starts[*slot as usize] || found.contains_key(&(*slot, *base)),
                    "{slot} {base}"
                );
            }
            // Each says which chunks it stands for. If something is needed of all of them, none is missing.
            let (mut before, whole) = (0, self.calm && self.starts.contains(&0));
            for id in archive.segments.read().unwrap().iter() {
                let first = last_chunk(*id) + 1 - archive.foot(*id).unwrap().about.chunks as u64;
                assert!(first > before && (!whole || first == before + 1), "{first} comes after {before}");
                before = last_chunk(*id);
            }
            for (slot, row) in self.rows.iter().enumerate() {
                let start = self.starts[slot].min(row.end);
                let from = start + self.random.below((row.end - start) as u64 + 1) as i64;
                let (limit, slot) = (1 + self.random.below(3000) as usize, slot as u64);
                let mut read = Vec::new();
                for piece in archive.read(slot, from..row.end, limit).unwrap() {
                    let Slice::Here(b) = piece else { unreachable!() };
                    read.extend_from_slice(&b);
                }
                let mut wanted: Vec<u8> = Vec::new();
                for (_, (.., one)) in self.all.range((slot, 0)..(slot, row.end)).filter(|a| end(&a.1.2) > from) {
                    wanted.extend_from_slice(one);
                }
                assert!(wanted.starts_with(&read) && read.is_empty() == wanted.is_empty(), "slot {slot} from {from}");
            }
        }
    }

    #[test]
    fn merged_segments_have_what_is_needed_and_nothing_else() {
        let (mut merged, mut gone) = (0, 0);
        for seed in 0..150 {
            let mut s = Story { records: 1 + seed % 3, ..Story::new(seed, 5, 1 << (12 + seed % 4)) };
            for _ in 0..40 {
                let slots: Vec<u64> =
                    (0..1 + s.random.below(30)).map(|_| s.random.below(5).min(s.random.below(5))).collect();
                s.add(&slots);
                if s.random.below(4) == 0 {
                    let slot = s.random.below(5) as usize;
                    if s.random.below(20) == 0 && s.starts.iter().filter(|s| **s == i64::MAX).count() < 3 {
                        s.starts[slot] = i64::MAX;
                    } else if s.starts[slot] < i64::MAX {
                        let far = s.rows[slot].end - s.starts[slot];
                        s.starts[slot] += s.random.below(far as u64 + 1) as i64;
                    }
                    gone += s.clean();
                    let (size, times) = (s.size(), [0, 50, 200, 900, 3000, 9000]);
                    let moments = times.map(|t| s.archive.moment_at(t).unwrap());
                    let (count, others) = s.merge_all();
                    assert!(count == 0 || s.size() < size + 4096, "{} bytes were {size}", s.size());
                    // The times of a segment that is gone are not known any more.
                    assert!(others > 0 || times.map(|t| s.archive.moment_at(t).unwrap()) == moments);
                    merged += count;
                    let archive = std::mem::replace(
                        &mut s.archive,
                        Archive::open(s.store.clone(), (300, 1 << (12 + seed % 4)), OURS).unwrap().0,
                    );
                    s.check(&archive);
                    let again = std::mem::replace(&mut s.archive, archive);
                    s.check(&again);
                }
            }
        }
        assert!(merged > 500 && gone > 300, "merged {merged} times, {gone} went as a whole");
    }

    /// One partition as the core knows it, and what is really in it.
    struct Told {
        marks: Marks,
        row: Row,
        /// In the order of their offsets: first offset, producer or -1, key, and bytes. All of them have three records.
        all: Vec<(i64, i64, u8, Vec<u8>)>,
        /// What was aborted.
        gone: BTreeSet<i64>,
        /// What each producer has open.
        open: BTreeMap<i64, Range<i64>>,
        /// From here on, batches are in memory.
        near: i64,
        compact: bool,
    }

    impl Told {
        fn stable(&self) -> i64 {
            self.marks.undecided().min(self.row.end)
        }

        fn end(&mut self, producer: i64, commit: bool) {
            let Some(offsets) = self.open.remove(&producer) else { return };
            self.marks.end(producer, &offsets, commit, self.row.start);
            let ours: Vec<i64> = self.between(offsets).filter(|b| b.1 == producer).map(|b| b.0).collect();
            self.gone.extend(ours.into_iter().filter(|_| !commit));
        }

        /// The batches with some of these offsets.
        fn between(&self, offsets: Range<i64>) -> impl Iterator<Item = &(i64, i64, u8, Vec<u8>)> {
            self.all.iter().filter(move |b| b.0 < offsets.end && offsets.start < b.0 + 3)
        }

        /// What somebody gets who reads from the files like `core::data`.
        fn check(&self, archive: &Archive, from: i64, clean: i64) {
            let near = self.marks.aborted();
            // Nobody reads the ones before that from memory.
            for (base, producer, ..) in self.between(self.near.max(clean).max(self.row.start)..i64::MAX) {
                let gone = near.as_ref().is_some_and(|n| n.has(*producer, &(*base..base + 3)));
                assert_eq!(gone, self.gone.contains(base), "{base} in memory");
            }
            drop(near);
            let (files, end) = (self.marks.files().cloned().unwrap_or_default(), self.stable().min(self.near));
            let (mut at, mut found) = (from, Vec::new());
            while at < end {
                let read = archive.read(self.row.slot, at..end, 700).unwrap();
                assert!(!read.is_empty(), "{at} is not there, and {end} is the end");
                for piece in read {
                    let Slice::Here(all) = piece else { unreachable!() };
                    for (b, bytes) in batch::split(&all) {
                        assert!(b.base <= at && at < b.end(), "{} comes after {at}", b.base);
                        at = b.end();
                        if !b.is_empty() && !files.look().has(&b) {
                            assert_eq!(self.all[b.base as usize / 3].3, bytes);
                            found.push(b.base);
                        }
                    }
                }
            }
            let counts = |b: &&(i64, i64, u8, Vec<u8>)| !self.gone.contains(&b.0);
            // Of a compacted partition a record can be missing if there is a later one with its key.
            let last: BTreeMap<u8, i64> = self.between(0..self.stable()).filter(counts).map(|b| (b.2, b.0)).collect();
            let all = self.between(from..end).filter(counts);
            let wanted = all.filter(|b| b.0 >= clean || last[&b.2] == b.0 || found.binary_search(&b.0).is_ok());
            assert!(wanted.map(|b| b.0).eq(found.iter().copied()), "from {from} to {end}, clean {clean}: {found:?}");
        }
    }

    /// Whatever is aborted is in no answer, and goes from the files and from the memory. What was committed stays.
    #[test]
    fn what_was_aborted_goes_from_the_files_and_then_from_the_memory() {
        let [mut merged, mut compacted, mut written, mut left, mut late] = [0; 5];
        for seed in 0..120 {
            let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
            let archive = Archive::new(store.clone(), List::default(), (300, 1 << (11 + seed % 5)), OURS);
            let mut random = Random(seed);
            let new = |slot| Told {
                marks: Marks::NONE,
                row: Row { slot, max_time: -1, ..Default::default() },
                all: Vec::new(),
                gone: BTreeSet::new(),
                open: BTreeMap::new(),
                near: 0,
                compact: slot == 1,
            };
            let mut parts = [new(0), new(1), new(2)];
            let (mut young, mut moment, mut chunk) = (Vec::new(), 0, 0);
            let busy = [30, 5][seed as usize % 2];
            for round in 0..60 {
                for _ in 0..random.below(busy) {
                    let p = &mut parts[random.below(3) as usize];
                    // Half of the producers take a long time.
                    let (producer, base) = (random.below(9) as i64 - 1, p.row.end);
                    if random.below(if producer < 4 { 3 } else { 30 }) == 0 {
                        p.end(producer, random.below(2) == 0);
                        continue;
                    }
                    let (key, value) = (random.below(6) as u8, base.to_be_bytes());
                    let mut one = batch::build(
                        &[0, 1, 2].map(|n| (round, [key, n], value)).each_ref().map(|(t, k, v)| (*t, &k[..], &v[..])),
                        producer,
                        0,
                        0,
                    );
                    if producer >= 0 {
                        one[22] |= 0x10;
                        let crc = crc32c::crc32c(&one[batch::COVERED..]);
                        one[17..21].copy_from_slice(&crc.to_be_bytes());
                        let offsets = p.open.entry(producer).or_insert_with(|| {
                            p.marks.begin(base);
                            base..base
                        });
                        offsets.end = base + 3;
                    }
                    one[..8].copy_from_slice(&base.to_be_bytes());
                    (p.row.end, p.row.max_time, p.row.bytes) = (base + 3, round, p.row.bytes + one.len() as i64);
                    young.push((p.row.slot, base, moment, one.clone()));
                    p.all.push((base, producer, key, one));
                    moment += 1;
                }
                if round == 55 {
                    parts.iter_mut().for_each(|p| (0..8).for_each(|n| p.end(n, random.below(2) == 0)));
                }
                if random.below(3) == 0 || round > 55 {
                    let rows: Vec<Row> = parts.iter().map(|p| p.row).collect();
                    let gone = parts.iter_mut().map(|p| (p.row.slot, p.marks.settle(p.row.end))).collect();
                    chunk += 1;
                    settle_without(&archive, chunk, &std::mem::take(&mut young), &rows, moment, gone);
                    let ends: Vec<i64> = rows.iter().map(|r| r.end).collect();
                    for (p, end) in parts.iter_mut().zip(&ends) {
                        // The memory goes back bit by bit, and not always up to the end of a segment.
                        p.near = match random.below(3) {
                            _ if round > 55 => *end,
                            0 => p.near,
                            1 => p.near + random.below((end - p.near) as u64 / 3 + 1) as i64 * 3,
                            _ => *end,
                        };
                        p.marks.let_go(p.near);
                    }
                }
                if random.below(3) == 0 || round > 55 {
                    let clean = parts.each_ref().map(|p| archive.compacted(p.row.slot));
                    for (p, clean) in parts.iter_mut().zip(clean) {
                        if p.row.slot == 2 && random.below(8) == 0 {
                            // Also into a batch, and into a transaction that is open.
                            p.row.start += random.below((p.row.end - p.row.start) as u64 + 1) as i64;
                        }
                        p.marks.cut(p.row.start.max(clean));
                    }
                    let mut gone: Gone =
                        parts.iter().filter_map(|p| Some((p.row.slot, p.marks.files()?.clone()))).collect();
                    let any = |p: &Told| Want {
                        slot: p.row.slot,
                        ratio: 0.,
                        young: i64::MAX,
                        old: i64::MIN,
                        stable: p.marks.undecided().min(p.row.end),
                        marks: 0,
                    };
                    let wants: Vec<Want> = parts.iter().filter(|p| p.compact).map(any).collect();
                    let starts = parts.each_ref().map(|p| p.row.start);
                    let start = |slot: u64| starts[slot as usize];
                    archive.clean(&start, 3).unwrap();
                    // In the meantime more is decided, and somebody reads.
                    let mut told = BTreeSet::new();
                    for step in 0..if round > 55 { 1000 } else { random.below(6) } {
                        let size = || {
                            (archive.segments(), store.segments.lock().unwrap().values().map(Vec::len).sum::<usize>())
                        };
                        let before = size();
                        let first = archive.merge(&start, &mut gone).unwrap();
                        let (after, mut news) = (size(), first != Merge::Done);
                        let second = archive.compact_by(&wants, &Orders::default(), 1000, &start, &gone).unwrap();
                        (merged, compacted) =
                            (merged + (first == Merge::Done) as u64, compacted + (second == Merge::Done) as u64);
                        if random.below(3) == 0 {
                            let p = &mut parts[random.below(3) as usize];
                            let n = random.below(8) as i64;
                            late += p.open.get(&n).is_some_and(|o| o.start < p.near) as u64;
                            p.end(n, random.below(2) == 0);
                        }
                        if second == Merge::Done {
                            archive.clean(&start, 3).unwrap();
                        }
                        for (slot, all) in archive.left() {
                            all.all().for_each(|(producer, o)| news |= told.insert((slot, producer, o.end)));
                            let p = &mut parts[slot as usize];
                            left += all.len() as u64;
                            p.marks.left(&all, p.near);
                        }
                        news |= after.0 < before.0 || after.1 < before.1;
                        assert!(news, "seed {seed}: written again for what has gone already");
                        for p in &parts {
                            let far = (p.stable() - p.row.start).max(0) as u64;
                            let from = p.row.start + random.below(far + 1) as i64;
                            p.check(&archive, from, archive.compacted(p.row.slot));
                        }
                        if first == Merge::Nothing && second == Merge::Nothing {
                            break;
                        }
                        assert!(step < 900, "seed {seed}: it never ends");
                    }
                }
            }
            // The last segment always stays as it is. Nothing else is worth keeping anything in mind.
            assert_eq!(parts.iter().map(|p| p.marks.young()).sum::<usize>(), 0, "seed {seed}: nothing is in memory");
            let rest: usize = parts.iter().filter_map(|p| Some(p.marks.files()?.look().len())).sum();
            assert!(rest <= 8, "seed {seed}: {rest} are not forgotten");
            written += parts.iter().map(|p| p.gone.len() as u64).sum::<u64>();
        }
        let all = (merged, compacted, written, left, late);
        assert!(merged > 500 && compacted > 200 && written > 5000 && left > 500 && late > 100, "too easy: {all:?}");
    }

    #[test]
    fn a_topic_that_stays_does_not_keep_the_others() {
        let mut s = Story { calm: true, ..Story::new(1, 2, 1 << 16) };
        for _ in 0..200 {
            // One record in a hundred stays for good. The others go after a while.
            let mut slots = vec![0; 100];
            slots[50] = 1;
            s.add(&slots);
            s.starts[0] = 0.max(s.rows[0].end - 500);
            s.clean();
            s.merge();
        }
        let live: u64 = s
            .all
            .iter()
            .filter(|((slot, base), _)| *base >= s.starts[*slot as usize])
            .map(|a| a.1.2.len() as u64)
            .sum();
        let all: u64 = s.all.values().map(|a| a.2.len() as u64).sum();
        assert!(s.size() < live + all / 20, "{} bytes for {live} that are needed", s.size());
        assert!(s.archive.segments() < 40, "{} segments", s.archive.segments());
        let archive = Archive::open(s.store.clone(), (300, 1 << 16), OURS).unwrap().0;
        s.check(&archive);
    }

    #[test]
    fn records_in_a_merged_segment_expire_one_after_the_other() {
        let mut s = Story::new(2, 2, 1 << 20);
        (0..20).for_each(|_| s.add(&[&[0; 50][..], &[1; 3]].concat()));
        s.starts[0] = s.rows[0].end;
        assert_eq!((s.clean(), s.merge()), (0, 1));
        // All but the last segment are one now.
        assert_eq!(s.archive.segments(), 2);
        let ends: Vec<_> =
            s.all.range((1, 0)..).map(|((_, base), (_, time, b))| (*base, *time, b.len() as i64)).collect();
        let (mut bytes, mut before) = (0, Vec::new());
        for (base, time, len) in &ends[..57] {
            // Between two marks there are up to 600 bytes, and those can only go together.
            for end in [s.archive.expired(1, *time, -1).unwrap(), s.archive.expired(1, i64::MIN, bytes).unwrap()] {
                let left = before.get(end as usize..).unwrap_or(&[]).iter().sum::<i64>();
                assert!(end <= *base && left < 900, "from {end} to {base} there are {left} bytes");
            }
            before.push(*len);
            bytes += len;
        }
        assert!(s.archive.expired(1, ends[56].1, -1).unwrap() > 50);
    }

    #[test]
    fn a_fault_stops_no_other_merge() {
        let story = || {
            let mut s = Story::new(3, 2, 24_000);
            (0..40).for_each(|_| s.add(&[&[0; 20][..], &[1; 4]].concat()));
            s.starts[0] = s.rows[0].end;
            s.clean();
            s
        };
        let mut s = story();
        s.store.full.store(true, Relaxed);
        let before = s.store.list().unwrap();
        assert_eq!((s.merge(), s.store.list().unwrap()), (0, before));
        s.store.full.store(false, Relaxed);
        assert!(s.merge() > 2);
        let archive = Archive::open(s.store.clone(), (300, 24_000), OURS).unwrap().0;
        s.check(&archive);
        // A batch of a segment in the middle is damaged. It stays as it is, together with those it would have been merged with.
        let mut s = story();
        let index = s.archive.index(20).unwrap();
        let at = index.pieces(1, 0).next().unwrap().0.pos as usize + 70;
        s.store.segments.lock().unwrap().get_mut(&20).unwrap()[at] ^= 1;
        assert!(s.merge() > 2);
        let left = s.store.list().unwrap();
        assert!(left.contains(&20) && left.len() < 30, "{left:?}");
        assert!(left.iter().any(|id| last_chunk(*id) > 20 && id >> TURN > 0), "{left:?}");
        assert!(left.iter().any(|id| last_chunk(*id) < 20 && id >> TURN > 0), "{left:?}");
    }

    #[test]
    fn what_another_server_has_compacted_is_merged_as_well() {
        let store = Arc::new(Memory { flushed: u64::MAX, ..Default::default() });
        let archive = Archive::new(store.clone(), List::default(), (300, 24_000), OURS);
        let mut rows: Vec<Row> = (0..2).map(|slot| Row { slot, max_time: 1, ..Default::default() }).collect();
        for chunk in 1..=40 {
            let mut old = batch::build(&[(1, b"k", &[0; 2000])], -1, -1, -1);
            old[..8].copy_from_slice(&rows[0].end.to_be_bytes());
            let hole = batch::hole(rows[1].end..rows[1].end + 3, 1);
            let all = [(0, rows[0].end, 4 * chunk, old), (1, rows[1].end, 4 * chunk + 1, hole)];
            for (row, b) in rows.iter_mut().zip(&all) {
                (row.end, row.bytes) = (row.end + [1, 3][row.slot as usize], row.bytes + b.3.len() as i64);
            }
            settle(&archive, chunk, &all, &rows, 4 * chunk + 4);
        }
        let start = |slot| [40, 0][slot as usize];
        archive.clean(&start, 2).unwrap();
        while archive.merge(&start, &mut Gone::new()).unwrap() != Merge::Nothing {}
        assert!(archive.segments() < 20, "{} segments are left", archive.segments());
        let found = archive.batches().unwrap();
        let left: Vec<i64> = found.iter().filter(|b| b.0 == 1).map(|b| Batch::sound(&b.1).unwrap().base).collect();
        assert!(left.into_iter().eq((0..120).step_by(3)));
    }

    #[test]
    fn a_merge_waits_for_those_who_read() {
        let mut s = Story::new(4, 2, 24_000);
        (0..20).for_each(|_| s.add(&[&[0; 20][..], &[1; 4]].concat()));
        s.starts[0] = s.rows[0].end;
        s.clean();
        // `Memory::remove` fails if somebody still has the list.
        *s.store.reader.lock().unwrap() = Some((u32::MAX, s.archive.segments.read().unwrap().clone()));
        assert!(s.merge() > 0);
        assert!(s.store.reader.lock().unwrap().is_none());
    }

    #[test]
    fn a_limit_for_all_removes_the_oldest_records_first() {
        for seed in 0..60 {
            let mut s = Story { records: 1 + seed % 3, calm: true, ..Story::new(seed, 5, 1 << (13 + seed % 3)) };
            // The records of these stay, and are a small or a large part of everything.
            let stays: Vec<u64> = (0..5).filter(|_| s.random.below(3) == 0).collect();
            let (most, much) = (60_000 + 20_000 * (seed % 3), [2, 8, 22][s.random.below(3) as usize]);
            let mut gone = 0;
            for _ in 0..80 {
                let any = |s: &mut Story| match s.random.below(30) < much && !stays.is_empty() {
                    true => stays[s.random.below(stays.len() as u64) as usize],
                    false => s.random.below(5),
                };
                let slots: Vec<u64> = (0..20).map(|_| any(&mut s)).collect();
                s.add(&slots);
                s.clean();
                s.merge();
                while let Some(last) = s.archive.beyond(most, &stays).unwrap() {
                    let before = s.starts.clone();
                    for slot in (0..5).filter(|slot| !stays.contains(slot)) {
                        let end = s.archive.end(last, slot).unwrap();
                        s.starts[slot as usize] = s.starts[slot as usize].max(end);
                    }
                    assert_ne!(s.starts, before, "it asks for the same once more");
                    gone += 1;
                    s.clean();
                    s.merge();
                }
                let needed = |(slot, base): &(u64, i64), one: &[u8]| {
                    let start = s.starts[*slot as usize];
                    if Batch::read(one).unwrap().base.max(*base) >= start { one.len() as u64 } else { 0 }
                };
                let sum = |all: bool| -> u64 {
                    s.all.iter().filter(|a| stays.contains(&a.0.0) == all).map(|a| needed(a.0, &a.1.2)).sum()
                };
                let (fixed, others, size) = (sum(true), sum(false), s.size());
                // The indexes and the last segments come on top. If the others keep more than that, all of it is too new.
                let new = most / 4 + s.archive.large + 12_000;
                assert!(
                    size <= most + 12_000 || others <= new,
                    "{size} bytes are left, {fixed} of them stay, {most} are allowed"
                );
                // Whoever has a limit keeps the newest records, and all of them lose what is older than the same moment.
                let limited = |slot: &u64| !stays.contains(slot);
                let there = s.all.iter().filter(|a| limited(&a.0.0) && needed(a.0, &a.1.2) > 0);
                let removed = s.all.iter().filter(|a| limited(&a.0.0) && needed(a.0, &a.1.2) == 0);
                let (oldest, newest) = (there.map(|a| a.1.0).min(), removed.map(|a| a.1.0).max());
                assert!(newest.is_none() || newest < oldest, "{newest:?} is gone, and {oldest:?} is still there");
            }
            assert!(gone > 3 || stays.len() == 5, "seed {seed}: the limit was passed {gone} times");
        }
    }

    #[test]
    fn cleaning_forgets_deleted_partitions_and_skips_unused_slots() {
        let mut s = Story::new(5, 2, 1 << 16);
        s.add(&[0]);
        s.add(&[1]);
        let clean = |gone| s.archive.clean(&|slot| if gone && slot == 0 { i64::MAX } else { 0 }, 100_000).unwrap();
        assert_eq!(clean(false), 0);
        assert_eq!(s.archive.tally.lock().unwrap().starts.len(), 2);
        assert_eq!(clean(true), 1);
        assert_eq!(s.archive.tally.lock().unwrap().starts.len(), 1);
        assert_eq!(clean(true), 0);
    }

    #[test]
    fn what_a_merge_frees_costs_nobody_any_records() {
        let mut s = Story { calm: true, ..Story::new(5, 2, 1 << 16) };
        (0..60).for_each(|_| s.add(&[&[0; 20][..], &[1; 4]].concat()));
        s.clean();
        let size = s.size();
        assert!(s.archive.beyond(size / 2, &[]).unwrap().is_some());
        // Most of it can go, but it is still there.
        s.starts[0] = s.rows[0].end;
        s.clean();
        assert!(s.size() > size * 9 / 10);
        assert_eq!(s.archive.beyond(size / 2, &[]).unwrap(), None);
        assert!(s.merge() > 0 && s.size() < size / 2);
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
