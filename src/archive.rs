//! Segments: where records go after the journal.
//!
//! A segment holds everything that gathered in the journal for a while, sorted by partition. It never changes. Its layout:
//!
//! ```text
//! records, partition by partition | runs | marks | table | changes | foot
//! ```
//!
//! A *run* says where the records of one partition lie, *marks* point into long runs. The *table* has a row for every partition that existed, with
//! its state after this segment. Rows only ever grow from one segment to the next, so a binary search over the segments finds any offset, any
//! time and any amount of bytes. Nothing about old segments has to be read at the start or kept in memory. The *changes* rebuild the rest of the
//! state: topics, groups, producers. The last segment together with the journal after it is all that a start needs.
use crate::{
    buf::Buf,
    core::Slice,
    journal::{self, BATCH, Cursor},
    protocol::batch::{self, Batch},
};
use std::{
    io,
    sync::{Arc, Mutex, RwLock},
};

const MAGIC: u64 = 0x3154_4e45_4d47_4553;
const FOOT: usize = 80;
/// One mark for at least this many bytes of a run.
const STEP: u64 = 64 << 10;
/// Memory for the runs, marks and tables of segments that are read from.
const CACHE: usize = 64 << 20;

/// Where segments are kept: a folder, later also object storage.
pub trait Store: Send + Sync {
    /// The numbers of all complete segments, in order.
    fn list(&self) -> io::Result<Vec<u64>>;
    fn create(&self, id: u64, size: u64) -> io::Result<Box<dyn Sink>>;
    fn size(&self, id: u64) -> io::Result<u64>;
    fn read(&self, id: u64, pos: u64, out: &mut [u8]) -> io::Result<()>;
    fn remove(&self, id: u64) -> io::Result<()>;
}

pub trait Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()>;
    /// From here on the segment exists, also after a power cut. Before this it does not exist at all.
    fn finish(self: Box<Self>) -> io::Result<()>;
}

/// The state of one partition at some point in the journal.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[repr(C)]
pub struct Row {
    pub slot: u32,
    spare: u32,
    pub start: i64,
    pub end: i64,
    /// Bytes ever stored and the latest time of any record so far: both never go down.
    pub bytes: i64,
    pub max_time: i64,
}

impl Row {
    pub fn new(slot: u32, start: i64, end: i64, bytes: i64, max_time: i64) -> Row {
        Row { slot, spare: 0, start, end, bytes, max_time }
    }
}

/// The whole state at one point in the journal.
#[derive(Debug, Default)]
pub struct Snapshot {
    pub table: Vec<Row>,
    pub changes: Vec<u8>,
}

/// Groups that leave the journal, and the state after the last of them.
pub struct Settle {
    pub groups: Vec<Arc<Buf>>,
    pub snapshot: Snapshot,
    pub cursor: Cursor,
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[repr(C)]
struct Run {
    slot: u32,
    /// The first of its marks.
    mark: u32,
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
    fn run(&self, slot: u32) -> Option<(&Run, &[Mark])> {
        let i = self.runs.binary_search_by_key(&slot, |r| r.slot).ok()?;
        let end = self.runs.get(i + 1).map_or(self.marks.len(), |r| r.mark as usize);
        Some((&self.runs[i], &self.marks[self.runs[i].mark as usize..end]))
    }

    fn row(&self, slot: u32) -> Option<&Row> {
        self.table.binary_search_by_key(&slot, |r| r.slot).ok().map(|i| &self.table[i])
    }

    fn bytes(&self) -> usize {
        raw(&self.runs).len() + raw(&self.marks).len() + raw(&self.table).len()
    }
}

struct Foot {
    cursor: Cursor,
    index: u64,
    counts: [u32; 3],
    index_crc: u32,
    changes: u64,
    len: u64,
    changes_crc: u32,
}

impl Foot {
    fn write(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(FOOT);
        [MAGIC, self.cursor.seq, self.cursor.pos, self.index, self.changes, self.len]
            .iter()
            .for_each(|x| b.extend_from_slice(&x.to_le_bytes()));
        let [runs, marks, rows] = self.counts;
        [self.cursor.crc, runs, marks, rows, self.index_crc, self.changes_crc, 0]
            .iter()
            .for_each(|x| b.extend_from_slice(&x.to_le_bytes()));
        b.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
        b
    }

    fn read(b: &[u8]) -> Option<Foot> {
        let (long, int) = (
            |i: usize| u64::from_le_bytes(b[i * 8..][..8].try_into().unwrap()),
            |i: usize| u32::from_le_bytes(b[48 + i * 4..][..4].try_into().unwrap()),
        );
        (b.len() == FOOT && long(0) == MAGIC && int(7) == crc32c::crc32c(&b[..FOOT - 4])).then(|| Foot {
            cursor: Cursor { seq: long(1), pos: long(2), crc: int(0) },
            index: long(3),
            counts: [int(1), int(2), int(3)],
            index_crc: int(4),
            changes: long(4),
            len: long(5),
            changes_crc: int(5),
        })
    }
}

fn damaged(id: u64, what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("segment {id} is damaged: {what}"))
}

pub struct Archive {
    store: Box<dyn Store>,
    segments: RwLock<Arc<Vec<u64>>>,
    /// Recently used first.
    cache: Mutex<Vec<(u64, Arc<Index>)>>,
}

impl Archive {
    /// Returns also the state after the last segment, if there is one.
    pub fn open(store: Box<dyn Store>) -> io::Result<(Archive, Option<(Snapshot, Cursor)>)> {
        let segments = store.list()?;
        let last = segments.last().copied();
        let archive = Archive { store, segments: RwLock::new(Arc::new(segments)), cache: Mutex::default() };
        let Some(id) = last else { return Ok((archive, None)) };
        let foot = archive.foot(id)?;
        let mut changes = vec![0; foot.len as usize];
        archive.store.read(id, foot.changes, &mut changes)?;
        if crc32c::crc32c(&changes) != foot.changes_crc {
            return Err(damaged(id, "the state does not match its checksum"));
        }
        let table = archive.index(id)?.table.clone();
        Ok((archive, Some((Snapshot { table, changes }, foot.cursor))))
    }

    fn foot(&self, id: u64) -> io::Result<Foot> {
        let mut b = [0; FOOT];
        let size = self.store.size(id)?;
        self.store.read(id, size.checked_sub(FOOT as u64).ok_or_else(|| damaged(id, "it is too short"))?, &mut b)?;
        Foot::read(&b).ok_or_else(|| damaged(id, "it has no valid end"))
    }

    fn index(&self, id: u64) -> io::Result<Arc<Index>> {
        {
            let mut cache = self.cache.lock().unwrap();
            if let Some(i) = cache.iter().position(|c| c.0 == id) {
                let hit = cache.remove(i);
                cache.insert(0, hit);
                return Ok(cache[0].1.clone());
            }
        }
        let foot = self.foot(id)?;
        let [runs, marks, rows] = foot.counts.map(|n| n as usize);
        let (a, b) = (runs * size_of::<Run>(), marks * size_of::<Mark>());
        let mut all = vec![0; a + b + rows * size_of::<Row>()];
        self.store.read(id, foot.index, &mut all)?;
        if crc32c::crc32c(&all) != foot.index_crc {
            return Err(damaged(id, "the index does not match its checksum"));
        }
        let index =
            Arc::new(Index { runs: cooked(&all[..a]), marks: cooked(&all[a..a + b]), table: cooked(&all[a + b..]) });
        let mut cache = self.cache.lock().unwrap();
        cache.insert(0, (id, index.clone()));
        let mut bytes = 0;
        cache.retain(|c| {
            bytes += c.1.bytes();
            bytes <= CACHE || c.0 == id
        });
        Ok(index)
    }

    // ---- Writing.

    /// Writes one segment. When it returns, the journal can forget the groups.
    pub fn settle(&self, job: &Settle) -> io::Result<()> {
        let id = self.segments.read().unwrap().last().map_or(1, |x| x + 1);
        let row =
            |slot: u32| job.snapshot.table.binary_search_by_key(&slot, |r| r.slot).ok().map(|i| &job.snapshot.table[i]);
        let mut batches: Vec<(u32, u32, u32, u32)> = Vec::new();
        for (g, group) in job.groups.iter().enumerate() {
            batches.extend(
                journal::entries(group).filter(|(e, _)| e.kind == BATCH).map(|(e, at)| (e.slot, g as u32, at, e.len)),
            );
        }
        // Within a partition they are in order already, and this sort leaves equal slots as they are.
        batches.sort_by_key(|b| b.0);
        let size: u64 = batches.iter().map(|b| b.3 as u64).sum::<u64>() + job.snapshot.changes.len() as u64;
        let mut sink = self.store.create(id, size)?;
        let (mut index, mut pos) = (Index { table: job.snapshot.table.clone(), ..Default::default() }, 0u64);
        for (slot, g, at, len) in batches {
            let bytes = &job.groups[g as usize][at as usize..(at + len) as usize];
            let b = Batch::read(bytes).ok_or_else(|| damaged(id, "a batch cannot be read"))?;
            // Records of a deleted topic, or deleted ones, are left out.
            if row(slot).is_none_or(|r| b.end() <= r.start) {
                continue;
            }
            if index.runs.last().is_none_or(|r| r.slot != slot) {
                let mark = index.marks.len() as u32;
                index.runs.push(Run { slot, mark, first: b.base, end: b.base, pos, len: 0, max_time: i64::MIN });
            }
            let run = index.runs.last_mut().unwrap();
            if run.len == 0 || pos - index.marks.last().unwrap().pos >= STEP {
                index.marks.push(Mark { first: b.base, pos, max_time: i64::MIN });
            }
            let mark = index.marks.last_mut().unwrap();
            mark.max_time = mark.max_time.max(b.max_time);
            (run.end, run.len, run.max_time) = (b.end(), run.len + len as u64, run.max_time.max(b.max_time));
            sink.write(bytes)?;
            pos += len as u64;
        }
        let parts = [raw(&index.runs), raw(&index.marks), raw(&index.table)];
        let foot = Foot {
            cursor: job.cursor,
            index: pos,
            counts: [index.runs.len() as u32, index.marks.len() as u32, index.table.len() as u32],
            index_crc: parts.iter().fold(0, |c, p| crc32c::crc32c_append(c, p)),
            changes: pos + index.bytes() as u64,
            len: job.snapshot.changes.len() as u64,
            changes_crc: crc32c::crc32c(&job.snapshot.changes),
        };
        for p in parts.into_iter().chain([&job.snapshot.changes[..], &foot.write()]) {
            sink.write(p)?;
        }
        sink.finish()?;
        self.cache.lock().unwrap().insert(0, (id, Arc::new(index)));
        let mut segments = self.segments.write().unwrap();
        *segments = Arc::new(segments.iter().copied().chain([id]).collect());
        Ok(())
    }

    // ---- Reading.

    /// The first segment after which the partition satisfies `far`. That works because rows only ever grow.
    fn first(&self, slot: u32, far: impl Fn(&Row) -> bool) -> io::Result<Option<(usize, Arc<Vec<u64>>)>> {
        let segments = self.segments.read().unwrap().clone();
        let (mut low, mut high) = (0, segments.len());
        while low < high {
            let middle = (low + high) / 2;
            if self.index(segments[middle])?.row(slot).is_some_and(&far) { high = middle } else { low = middle + 1 }
        }
        Ok((low < segments.len()).then_some((low, segments)))
    }

    /// Whole batches from the one that holds `offset` on. At least one, and otherwise not more than `limit` bytes.
    pub fn read(&self, slot: u32, offset: i64, limit: usize) -> io::Result<Option<Slice>> {
        let Some((i, segments)) = self.first(slot, |r| r.end > offset)? else { return Ok(None) };
        for &id in &segments[i..] {
            let index = self.index(id)?;
            let Some((run, marks)) = index.run(slot).filter(|r| r.0.end > offset) else { continue };
            let from = marks[marks.partition_point(|m| m.first <= offset).max(1) - 1].pos;
            let left = run.pos + run.len - from;
            // Enough for the way from the mark to the offset, and for the limit after it.
            let mut want = left.min(limit as u64 + STEP + (1 << 20)) as usize;
            loop {
                let mut buf = Buf::new(want);
                self.store.read(id, from, &mut buf)?;
                let (mut start, mut len) = (0, 0);
                for (b, bytes) in batch::split(&buf) {
                    if b.end() <= offset {
                        start += bytes.len();
                    } else if len == 0 || len + bytes.len() <= limit {
                        len += bytes.len();
                    } else {
                        break;
                    }
                }
                if len > 0 {
                    return Ok(Some(Slice { buf: Arc::new(buf), at: start as u32, len: len as u32 }));
                }
                if want as u64 == left {
                    return Err(damaged(id, "a run does not hold what the index says"));
                }
                want = left.min(want as u64 * 4) as usize;
            }
        }
        Ok(None)
    }

    /// The first record from `start` on that is at least as new as `time`: its offset and time.
    pub fn find_time(&self, slot: u32, start: i64, time: i64) -> io::Result<Option<(i64, i64)>> {
        let Some((i, segments)) = self.first(slot, |r| r.max_time >= time && r.end > start)? else { return Ok(None) };
        for &id in &segments[i..] {
            let index = self.index(id)?;
            let Some((run, marks)) = index.run(slot).filter(|r| r.0.max_time >= time && r.0.end > start) else {
                continue;
            };
            for (n, m) in marks.iter().enumerate().filter(|m| m.1.max_time >= time) {
                let end = marks.get(n + 1).map_or(run.pos + run.len, |m| m.pos);
                let mut buf = Buf::new((end - m.pos) as usize);
                self.store.read(id, m.pos, &mut buf)?;
                if let Some((b, bytes)) = batch::split(&buf).find(|(b, _)| b.max_time >= time && b.end() > start) {
                    let exact = (!b.compressed()).then(|| batch::find_time(bytes, time)).flatten();
                    return Ok(Some(exact.unwrap_or((b.base, b.max_time))));
                }
            }
        }
        Ok(None)
    }

    /// The latest time of any record from `start` on.
    pub fn latest(&self, slot: u32, start: i64) -> io::Result<Option<i64>> {
        let Some((i, segments)) = self.first(slot, |r| r.end > start)? else { return Ok(None) };
        let mut latest = None;
        for &id in &segments[i..] {
            latest = latest.max(self.index(id)?.run(slot).filter(|r| r.0.end > start).map(|r| r.0.max_time));
        }
        Ok(latest)
    }

    // ---- Cleaning.

    /// The offset up to which a partition's settled records may go: those older than `time`, and those before the byte `bytes`.
    pub fn expired(&self, slot: u32, time: i64, bytes: i64) -> io::Result<i64> {
        let segments = self.segments.read().unwrap().clone();
        let mut end = 0;
        for far in [&(|r: &Row| r.max_time >= time) as &dyn Fn(&Row) -> bool, &|r: &Row| r.bytes > bytes] {
            let kept = self.first(slot, far)?.map_or(segments.len(), |f| f.0);
            if let Some(row) =
                kept.checked_sub(1).map(|i| self.index(segments[i])).transpose()?.and_then(|x| x.row(slot).copied())
            {
                end = end.max(row.end);
            }
        }
        Ok(end)
    }

    /// Removes segments nobody needs: every run in them ends before `start` of its partition says the records begin. The last one always stays,
    /// because it holds the state. Returns how many went.
    pub fn clean(&self, start: impl Fn(u32) -> i64) -> io::Result<usize> {
        let segments = self.segments.read().unwrap().clone();
        let mut gone = Vec::new();
        for &id in segments.iter().rev().skip(1).rev() {
            if self.index(id)?.runs.iter().all(|r| r.end <= start(r.slot)) {
                gone.push(id);
            }
        }
        {
            let mut all = self.segments.write().unwrap();
            *all = Arc::new(all.iter().copied().filter(|id| !gone.contains(id)).collect());
        }
        self.cache.lock().unwrap().retain(|c| !gone.contains(&c.0));
        gone.iter().try_for_each(|id| self.store.remove(*id))?;
        Ok(gone.len())
    }

    pub fn segments(&self) -> usize {
        self.segments.read().unwrap().len()
    }
}
