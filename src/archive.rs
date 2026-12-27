//! Segments: where records are kept.
//!
//! One chunk of the journal or several that follow each other become a segment. It has the number of the last one, and it never changes. Its layout:
//!
//! ```text
//! records | runs | marks | table | counts | changes | foot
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
//! the journal after it is all that a start needs.
use crate::{
    buf::{Buf, Bytes},
    journal::{BATCH, Kept, Mark as Position},
    protocol::batch::{self, Batch},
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

const MAGIC: u64 = 0x3454_4e45_4d47_4553;
const FOOT: usize = 88;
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
    spare: u32,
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
}

/// Fixed-size records are written as they lie in memory, on the machines this runs on always little-endian.
trait Plain: Copy + Default {}
impl Plain for Run {}
impl Plain for Mark {}
impl Plain for Row {}
impl Plain for u64 {}
const _: () = assert!(cfg!(target_endian = "little"));

fn raw<T: Plain>(x: &[T]) -> &[u8] {
    // SAFETY: the `Plain` types are `repr(C)` integers without padding.
    unsafe { std::slice::from_raw_parts(x.as_ptr().cast(), std::mem::size_of_val(x)) }
}

fn cooked<T: Plain>(b: &[u8]) -> Vec<T> {
    let mut out = vec![T::default(); b.len() / size_of::<T>()];
    // SAFETY: as above, every pattern of bits is a valid value, and the lengths are equal.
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

struct Foot {
    /// How many chunks it was made of.
    chunks: u32,
    run: u64,
    span: u64,
    index: u64,
    /// Runs, marks, rows and cells.
    counts: [u32; 4],
    index_crc: u32,
    changes: u64,
    len: u64,
    changes_crc: u32,
    /// The one of the snapshot.
    moment: u64,
}

impl Foot {
    fn write(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(FOOT);
        [MAGIC, self.run, self.span, self.index, self.changes, self.len, self.moment]
            .iter()
            .for_each(|x| b.extend_from_slice(&x.to_le_bytes()));
        let [runs, marks, rows, cells] = self.counts;
        // Earlier versions had a zero there, and always one chunk.
        [runs, marks, rows, cells, self.index_crc, self.changes_crc, self.chunks - 1]
            .iter()
            .for_each(|x| b.extend_from_slice(&x.to_le_bytes()));
        b.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
        b
    }

    fn read(b: &[u8]) -> Option<Foot> {
        let (long, int) = (
            |i: usize| u64::from_le_bytes(b[i * 8..][..8].try_into().unwrap()),
            |i: usize| u32::from_le_bytes(b[56 + i * 4..][..4].try_into().unwrap()),
        );
        (b.len() == FOOT && long(0) == MAGIC && int(7) == crc32c::crc32c(&b[..FOOT - 4])).then(|| Foot {
            chunks: int(6).saturating_add(1),
            run: long(1),
            span: long(2),
            index: long(3),
            counts: [int(0), int(1), int(2), int(3)],
            index_crc: int(4),
            changes: long(4),
            len: long(5),
            changes_crc: int(5),
            moment: long(6),
        })
    }
}

fn damaged(id: u64, what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("segment {id} is damaged: {what}"))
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
    /// What consumers got from here since the start. Whoever has read an answer adds it once, so producers never touch this.
    pub sent_records: AtomicU64,
    pub sent_bytes: AtomicU64,
}

impl Archive {
    fn new(store: Arc<dyn Store>, list: List, long: usize) -> Archive {
        Archive {
            store,
            segments: RwLock::new(list),
            made: Mutex::default(),
            cache: Mutex::default(),
            long,
            sent_records: 0.into(),
            sent_bytes: 0.into(),
        }
    }

    pub fn open(store: Arc<dyn Store>, long: usize) -> io::Result<(Archive, Option<Last>)> {
        let mut segments = store.list()?;
        // After a power cut the last ones may be incomplete or missing, if nobody waited for the disk. The first of those ends what can be
        // trusted, and the journal goes on from there. If only the server was killed, the system has all of them.
        let flushed = store.flushed();
        let sure = segments.partition_point(|id| *id <= flushed);
        if sure < segments.len() {
            let checked = Archive::new(store.clone(), List::default(), long);
            let late = &segments[sure..];
            let good = AtomicUsize::new(late.len());
            // One whose chunks do not follow those of the segment before it says that something is missing.
            let follows = |i: usize| {
                let before = if i == 0 { flushed } else { late[i - 1] };
                checked.foot(late[i]).is_ok_and(|f| before + f.chunks as u64 == late[i])
            };
            store.all(late.len(), &|i| {
                // Whatever comes after a bad one does not matter.
                if i < good.load(Relaxed) && !(follows(i) && (store.kept(late[i]) || checked.sound(late[i]))) {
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
        let archive = Archive::new(store, list, long);
        let Some(id) = last else { return Ok((archive, None)) };
        let foot = archive.foot(id)?;
        let mut changes = vec![0; foot.len as usize];
        archive.store.read(id, foot.changes, &mut changes)?;
        if crc32c::crc32c(&changes) != foot.changes_crc {
            return Err(damaged(id, "the state does not match its checksum"));
        }
        let (index, counts) = archive.load(id, &foot)?;
        let mark = Position { run: foot.run, span: foot.span, counts };
        Ok((archive, Some((Snapshot { table: index.table, changes, moment: foot.moment }, id, mark))))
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
            let mut changes = vec![0; foot.len as usize];
            self.store.read(id, foot.changes, &mut changes)?;
            if crc32c::crc32c(&changes) != foot.changes_crc {
                return Ok(false);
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
        let mut b = [0; FOOT];
        let size = self.store.size(id)?;
        self.store.read(id, size.checked_sub(FOOT as u64).ok_or_else(|| damaged(id, "it is too short"))?, &mut b)?;
        Foot::read(&b).ok_or_else(|| damaged(id, "it has no valid end"))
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
        let [runs, marks, rows, cells] = foot.counts.map(|n| n as usize);
        let sizes = [runs * size_of::<Run>(), marks * size_of::<Mark>(), rows * size_of::<Row>(), cells * 8];
        let mut all = vec![0; sizes.iter().sum()];
        self.store.read(id, foot.index, &mut all)?;
        if crc32c::crc32c(&all) != foot.index_crc {
            return Err(damaged(id, "the index does not match its checksum"));
        }
        let (runs, all) = all.split_at(sizes[0]);
        let (marks, all) = all.split_at(sizes[1]);
        let (table, counts) = all.split_at(sizes[2]);
        Ok((Index { runs: cooked(runs), marks: cooked(marks), table: cooked(table) }, cooked(counts)))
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
        for s in &spots {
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
                    spare: 0,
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
                index.marks.push(Mark { first: b.base, pos: at, max_time: i64::MIN });
            }
            let mark = index.marks.last_mut().unwrap();
            mark.max_time = mark.max_time.max(b.max_time);
            (run.end, run.len, run.max_time) = (b.end(), run.len + len, run.max_time.max(b.max_time));
        }
        let counts = &job.mark.counts;
        let parts = [raw(&index.runs), raw(&index.marks), raw(&index.table), raw(counts)];
        let foot = Foot {
            chunks: (id - first + 1) as u32,
            run: job.mark.run,
            span: job.mark.span,
            index: pos,
            counts: [index.runs.len(), index.marks.len(), index.table.len(), counts.len()].map(|n| n as u32),
            index_crc: parts.iter().fold(0, |c, p| crc32c::crc32c_append(c, p)),
            changes: pos + parts.iter().map(|p| p.len() as u64).sum::<u64>(),
            len: job.snapshot.changes.len() as u64,
            changes_crc: crc32c::crc32c(&job.snapshot.changes),
            moment: job.snapshot.moment,
        };
        for p in parts.into_iter().chain([&job.snapshot.changes[..], &foot.write()]) {
            sink.write(p)?;
        }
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
