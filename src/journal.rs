//! The journal: where every change goes first.
//!
//! It is a chain of *chunks*. A chunk that is full turns into a segment, see `archive`. The changes that a thread has made since its last write
//! form a *group*, and a group goes to its file as a whole. It starts at a disk block:
//!
//! ```text
//! head (80 bytes) | one entry of 32 bytes for each change | the payloads, one after the other | zeros up to the next block
//! ```
//!
//! The checksum of a group covers its head and entries. Each entry holds the checksum of its payload, which for a record batch is the one the
//! producer calculated. So the payload is never summed a second time.
//!
//! Every change has a *moment*: how many records and other changes came before it, over all topics and partitions. The head holds the first
//! number and the first moment of the group, and an entry only how far its own are from there.
//!
//! Groups do not wait for each other, and in a crash any of those that were on their way can get lost. The numbers make one order out of them.
//! Every change has the next number of its *cell*, and what counts after a crash is an unbroken beginning of every cell. Whoever hears that a
//! change is safe can rely on everything that came before it in the same cell.
//!
//! The head says where the group belongs: which run of the server, chunk and place. The number of a run is random, and nobody outside gets to
//! know it. So nothing that lies in a file from an earlier use is mistaken for a group, not even a record that somebody made to look like one.
use crate::{
    archive::{Row, Settle, Snapshot},
    buf::{BLOCK, Buf, Bytes, blocks},
    protocol::{
        batch::{self, Batch, COVERED},
        wire::{Malformed, Reader, Writer},
    },
    slice::{Part, Slice, Source},
};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    ops::Range,
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::{
            AtomicBool, AtomicU8, AtomicU64, AtomicUsize,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    time::Duration,
};

const MAGIC: u32 = 0x324e_524a;
const HEAD: usize = 80;
const ENTRY: usize = 32;
/// Behind so many bytes that were put into a file one after the other, a block stays empty.
///
/// The system writes them later, and then the file system has to record that their space is used. If the disk is busy at that moment, it waits with
/// this half done, and nobody can change anything in the file system for as long, which can be seconds. It does not wait for a row that fits into
/// one request to the disk.
const ROW: u64 = 1 << 20;

/// So many bytes one thread puts into files by itself, if no more can go at the moment.
const ALONE: u64 = 1 << 20;

/// Payloads of this size are not copied before the system does it.
const LARGE: usize = 8 << 10;

/// A batch that is shorter always stays in memory, so there is something to gain with all others.
const LEAST: u64 = 2 * batch::HEAD as u64;

/// What an entry holds.
pub const BATCH: u8 = 1;
pub const CHANGE: u8 = 2;
/// The first group of a run: how much of the run before it counts.
const RUN: u8 = 3;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Entry {
    pub kind: u8,
    /// For a batch the partition, as a number of up to 56 bits. For a change the cell.
    pub slot: u64,
    /// The cell counts its changes.
    pub number: u64,
    /// So many records and other changes came before it, over all partitions. A batch covers one moment for each of its offsets, and any other
    /// change covers one.
    pub moment: u64,
    /// For a batch the offset of its first record.
    pub base: i64,
    pub len: u32,
    pub crc: u32,
}

impl Entry {
    fn cell(&self, cells: u64) -> u32 {
        match self.kind {
            BATCH if cells == 1 => 0,
            BATCH => (self.slot % cells) as u32,
            _ => self.slot as u32,
        }
    }
}

/// How far the changes of each cell go: the state of a run at one point.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Mark {
    pub run: u64,
    /// The `span` of this run, see `Shape`. Later runs may have another one.
    pub span: u64,
    pub counts: Vec<u64>,
}

/// Changes that will go to the disk together.
#[derive(Debug, Default)]
pub struct Group {
    pub chunk: u64,
    pub payload: usize,
    pub changes: Vec<(Entry, Bytes)>,
}

impl Group {
    /// Bytes on disk, once a payload of `more` bytes is added.
    fn size_with(&self, more: usize) -> usize {
        length(self.changes.len() + 1, self.payload + more)
    }

    fn size(&self) -> usize {
        length(self.changes.len(), self.payload)
    }

    pub fn add(&mut self, entry: Entry, payload: Bytes) {
        self.payload += entry.len as usize;
        self.changes.push((entry, payload));
    }
}

/// Where a group lies.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Place {
    pub chunk: u64,
    pub pos: u64,
}

/// How a group gets into its file. It counts once it is there.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Way {
    /// With a write of its own, past the memory of the system.
    #[default]
    Write,
    /// The file lies in memory. The group is put together right there, and the system has it from then on.
    Put,
    /// The system copies it from where the payloads lie. This file can stay and become a part of a segment as it is.
    Copy,
}

/// A group with its place. The next step is to begin its write.
pub struct Job {
    pub place: Place,
    pub way: Way,
    /// Always whole blocks.
    pub len: usize,
    time: i64,
    run: u64,
    cells: u64,
    head: Vec<u8>,
    changes: Vec<(Entry, Bytes)>,
    /// How they lie on the disk: a partition, a number, and which change that is.
    places: Vec<((u64, u64), u32)>,
}

/// One write, for whoever looks after the disk.
pub struct Write {
    pub place: Place,
    pub len: usize,
    /// They go into the file one after the other.
    pub pieces: Vec<Bytes>,
}

/// A group on disk, as it stays in memory.
#[derive(Clone)]
pub struct Kept {
    pub place: Place,
    pub len: usize,
    /// When the group was made.
    pub time: i64,
    run: u64,
    /// In the order in which the writes ended.
    pub seq: u64,
    /// Each entry with its payload, and where in the group that begins. Of records that are read from the file, only the header of the batch is here.
    pub parts: Vec<(Entry, u32, Bytes)>,
    file: Option<Arc<dyn Source>>,
    /// The parts by cell and number, and which of these belong to each cell.
    order: Vec<u32>,
    cells: Vec<(u32, Range<u32>)>,
}

impl Kept {
    /// `order` has all parts, probably by cell and number already.
    pub(crate) fn new(
        place: Place,
        len: usize,
        time: i64,
        run: u64,
        parts: Vec<(Entry, u32, Bytes)>,
        mut order: Vec<u32>,
        cells: u64,
    ) -> Kept {
        let key = |i: &u32| (parts[*i as usize].0.cell(cells), parts[*i as usize].0.number);
        order.retain(|i| parts[*i as usize].0.kind != RUN);
        order.sort_unstable_by_key(key);
        let (mut each, mut at) = (Vec::new(), 0);
        for c in order.chunk_by(|a, b| key(a).0 == key(b).0) {
            each.push((key(&c[0]).0, at..at + c.len() as u32));
            at += c.len() as u32;
        }
        Kept { place, len, time, run, seq: 0, parts, file: None, order, cells: each }
    }

    /// If a run begins with this group: how that run begins, how far the one before it had come, and whether something can be missing there that
    /// was confirmed.
    pub fn begins(&self) -> Result<Option<([Mark; 2], bool)>, Malformed> {
        // Only the server itself writes to the start of a file, so no record can pretend to be that.
        let first = self.parts.first().filter(|p| self.place.pos == 0 && p.0.kind == RUN);
        first.map(|p| beginning(self.run, &p.2)).transpose()
    }

    /// The payload of one of the parts, from wherever it is now.
    pub fn payload(&self, (e, at, here): &(Entry, u32, Bytes)) -> Slice {
        let Some(file) = self.file.as_ref().filter(|_| here.len() < e.len as usize) else {
            return Slice::Here(here.clone());
        };
        let records = Batch::head(here).map_or(0, |b| b.end() - b.base);
        Slice::There(Part::new(file.clone(), self.place.pos + *at as u64, e.len as usize, records))
    }

    /// The system has copied the group into this file. From there it can send batches of at least so many bytes, so they need not stay in the memory
    /// of this program as well. The next request gets that, while the processor still has it at hand.
    pub fn leave(&mut self, file: &Arc<dyn Source>, long: u64) {
        let end = self.place.pos + self.len as u64;
        let is_long = |p: &&mut (Entry, u32, Bytes)| p.0.kind == BATCH && p.0.len as u64 >= long.max(LEAST);
        let mut parts = self.parts.iter_mut().filter(is_long).peekable();
        // Where the system does not say what it has in its memory, whoever sends them would have to expect the disk every time.
        if parts.peek().is_some() && file.is_near(&(end - 1..end)) {
            parts.for_each(|p| p.2 = Bytes::from(&p.2[..batch::HEAD]));
            self.file = Some(file.clone());
        }
    }

    /// The cells with changes in this group, and where their changes are. See `change`.
    pub fn cells(&self) -> &[(u32, Range<u32>)] {
        &self.cells
    }

    /// One of the changes, by cell and then by number.
    pub fn change(&self, i: u32) -> &(Entry, u32, Bytes) {
        &self.parts[self.order[i as usize] as usize]
    }
}

/// How long a group with this many entries and bytes of payload is on disk.
pub fn length(entries: usize, payload: usize) -> usize {
    blocks(HEAD + ENTRY * entries + payload)
}

/// Finishes a group: the write that brings it to the disk.
fn close(run: u64, cells: u64, time: i64, (place, way): (Place, Way), group: Group) -> Job {
    let len = group.size();
    let changes = group.changes;
    // The batches of a partition lie next to each other, so that they can later be read in one go. Only their numbers are sorted, because
    // moving the changes themselves takes several times as long.
    let key = |e: &Entry| ((e.kind as u64) << 56 | e.slot, e.number);
    let mut places: Vec<_> = changes.iter().map(|c| key(&c.0)).zip(0..).collect();
    places.sort_unstable();
    let first = |f: fn(&Entry) -> u64| changes.iter().map(|c| f(&c.0)).min().unwrap_or(0);
    let (number, moment) = (first(|e| e.number), first(|e| e.moment));
    let mut h = Vec::with_capacity(HEAD + ENTRY * changes.len());
    h.extend_from_slice(&MAGIC.to_le_bytes());
    h.extend_from_slice(&[0; 4]);
    h.extend_from_slice(&run.to_le_bytes());
    h.extend_from_slice(&place.chunk.to_le_bytes());
    h.extend_from_slice(&place.pos.to_le_bytes());
    h.extend_from_slice(&time.to_le_bytes());
    h.extend_from_slice(&(len as u64).to_le_bytes());
    h.extend_from_slice(&(changes.len() as u64).to_le_bytes());
    h.extend_from_slice(&cells.to_le_bytes());
    h.extend_from_slice(&number.to_le_bytes());
    h.extend_from_slice(&moment.to_le_bytes());
    for (_, i) in &places {
        let e = &changes[*i as usize].0;
        h.extend_from_slice(&(e.kind as u64 | e.slot << 8).to_le_bytes());
        h.extend_from_slice(&distance(e.number, number).to_le_bytes());
        h.extend_from_slice(&distance(e.moment, moment).to_le_bytes());
        h.extend_from_slice(&e.base.to_le_bytes());
        h.extend_from_slice(&e.len.to_le_bytes());
        h.extend_from_slice(&e.crc.to_le_bytes());
    }
    let crc = crc32c::crc32c(&h[8..]);
    h[4..8].copy_from_slice(&crc.to_le_bytes());
    Job { place, way, len, time, run, cells, head: h, changes, places }
}

/// How far a number of an entry is from the first one of its group. A hand submits its group before that could need more than 32 bits.
fn distance(number: u64, first: u64) -> u32 {
    let d = number - first;
    debug_assert!(d <= u32::MAX as u64, "changes in one group are too far apart");
    d as u32
}

impl Job {
    /// Puts the group together as it goes to the disk, in this memory if there is some. If the system copies it anyway, large payloads stay where
    /// they are.
    pub fn write(self, memory: Option<Buf>) -> (Write, Kept) {
        let apart = self.apart();
        // In the order in which they lie on the disk.
        let placed = || self.places.iter().map(|p| (&self.changes[p.1 as usize], apart[p.1 as usize]));
        let others: usize = placed().filter(|c| c.1).map(|c| c.0.1.len()).sum();
        let mut buf = memory.unwrap_or_else(|| Buf::new(self.len - others));
        buf[..self.head.len()].copy_from_slice(&self.head);
        let mut end = self.head.len();
        // The first offset and the leader epoch are not part of the producer's checksum: they are for the server to fill in.
        for ((e, b), apart) in placed() {
            if !apart {
                let to = &mut buf[end..end + b.len()];
                to.copy_from_slice(b);
                if e.kind == BATCH {
                    to[..8].copy_from_slice(&e.base.to_be_bytes());
                    to[12..16].fill(0);
                }
                end += b.len();
            } else if e.kind == BATCH {
                // SAFETY: the request that brought the batch is done, and nobody gets to see the batch before it is written.
                unsafe {
                    b.patch(0, &e.base.to_be_bytes());
                    b.patch(12, &[0; 4]);
                }
            }
        }
        buf[end..].fill(0);
        let (buf, mut pieces, mut parts) = (Arc::new(buf), Vec::new(), Vec::with_capacity(self.changes.len()));
        // What was copied and is in no piece yet, and where the next payload begins in the group.
        let (mut from, mut to, mut at) = (0, self.head.len(), self.head.len());
        for ((e, b), apart) in placed() {
            let bytes = if apart {
                if to > from {
                    pieces.push(Bytes::new(&buf, from, to - from));
                    from = to;
                }
                pieces.push(b.clone());
                b.clone()
            } else {
                to += b.len();
                Bytes::new(&buf, to - b.len(), b.len())
            };
            parts.push((*e, at as u32, bytes));
            at += b.len();
        }
        if buf.len() > from {
            pieces.push(Bytes::new(&buf, from, buf.len() - from));
        }
        // A thread makes its changes in the order of their numbers.
        let mut order = vec![0; parts.len()];
        self.places.iter().zip(0..).for_each(|((_, i), place)| order[*i as usize] = place);
        let group = Kept::new(self.place, self.len, self.time, self.run, parts, order, self.cells);
        (Write { place: self.place, len: self.len, pieces }, group)
    }

    /// Which payloads can stay where they are, until they are in the file and later in memory.
    fn apart(&self) -> Vec<bool> {
        if self.way != Way::Copy {
            return vec![false; self.changes.len()];
        }
        // Those from one request come one after the other, and the whole request stays in memory with them. That should not be much more than what
        // counts as being there.
        let requests = self.changes.chunk_by(|a, b| a.1.is_beside(&b.1));
        let each = requests.flat_map(|r| {
            let many = r.iter().map(|c| c.1.len()).sum::<usize>() >= r[0].1.whole() / 4;
            r.iter().map(move |c| many && c.1.len() >= LARGE)
        });
        each.collect()
    }
}

// ---- Reading it back.

fn u32_at(b: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(b[i..i + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().unwrap())
}

fn entry(group: &[u8], i: usize) -> Entry {
    let at = HEAD + ENTRY * i;
    Entry {
        kind: group[at],
        slot: u64_at(group, at) >> 8,
        // `sound` has made sure that these fit.
        number: u64_at(group, 64).wrapping_add(u32_at(group, at + 8) as u64),
        moment: u64_at(group, 72).wrapping_add(u32_at(group, at + 12) as u64),
        base: u64_at(group, at + 16) as i64,
        len: u32_at(group, at + 24),
        crc: u32_at(group, at + 28),
    }
}

/// The entries of a group and where the payload of each one starts.
fn entries(group: &[u8]) -> impl Iterator<Item = (Entry, u32)> {
    let count = u64_at(group, 48) as usize;
    let mut at = HEAD + ENTRY * count;
    (0..count).map(move |i| {
        let (e, start) = (entry(group, i), at as u32);
        at += e.len as usize;
        (e, start)
    })
}

fn sound(group: &[u8]) -> bool {
    let count = u64_at(group, 48);
    let start = count.saturating_mul(ENTRY as u64).saturating_add(HEAD as u64);
    if start > group.len() as u64 || crc32c::crc32c(&group[8..start as usize]) != u32_at(group, 4) {
        return false;
    }
    // No number and no moment may go beyond what 64 bits can hold.
    let fits = |first: usize, by: usize| {
        let mut ends = (0..count as usize).map(|i| u32_at(group, HEAD + ENTRY * i + by) as u64);
        ends.all(|d| u64_at(group, first).checked_add(d).is_some())
    };
    if !fits(64, 8) || !fits(72, 12) {
        return false;
    }
    // A record can look like a group. If it could also say that it is longer than it is, the groups behind it would be skipped.
    let payload = entries(group).map(|e| e.0.len as usize).sum();
    if length(count as usize, payload) != group.len() {
        return false;
    }
    entries(group).all(|(e, at)| match group.get(at as usize..at as usize + e.len as usize) {
        // The part that the producer's checksum leaves out has to say what the entry says.
        Some(p) if e.kind == BATCH => {
            let stated = [
                &e.base.to_be_bytes()[..],
                &(e.len.wrapping_sub(12)).to_be_bytes(),
                &[0, 0, 0, 0, 2],
                &e.crc.to_be_bytes(),
            ];
            p.len() > COVERED && p[..COVERED] == *stated.concat() && crc32c::crc32c(&p[COVERED..]) == e.crc
        }
        Some(p) => crc32c::crc32c(p) == e.crc,
        None => false,
    })
}

/// Reads the group at a place, in a file of `size` bytes, if a complete one lies there. `read` fills a buffer from a position.
pub fn read(
    place: Place,
    size: u64,
    mut read: impl FnMut(u64, &mut [u8]) -> io::Result<()>,
) -> io::Result<Option<Kept>> {
    if place.pos + BLOCK as u64 > size {
        return Ok(None);
    }
    let mut first = Buf::new(BLOCK);
    read(place.pos, &mut first)?;
    let len = u64_at(&first, 40);
    let here = [(16, place.chunk), (24, place.pos)].iter().all(|x| u64_at(&first, x.0) == x.1);
    if u32_at(&first, 0) != MAGIC || !here || len == 0 || !len.is_multiple_of(BLOCK as u64) || len > size - place.pos {
        return Ok(None);
    }
    let mut group = if len as usize == BLOCK { first } else { Buf::new(len as usize) };
    if len as usize > BLOCK {
        read(place.pos, &mut group)?;
    }
    if !sound(&group) {
        return Ok(None);
    }
    let (run, time, cells) = (u64_at(&group, 8), u64_at(&group, 32) as i64, u64_at(&group, 56).max(1));
    let group = Arc::new(group);
    let part = |(e, at): (Entry, u32)| (e, at, Bytes::new(&group, at as usize, e.len as usize));
    let parts: Vec<_> = entries(&group).map(part).collect();
    let order = (0..parts.len() as u32).collect();
    Ok(Some(Kept::new(place, len as usize, time, run, parts, order, cells)))
}

/// A chunk that an earlier run has left, with only those changes in it that count.
pub struct Old {
    pub chunk: u64,
    pub groups: Vec<Kept>,
    /// Which changes these are, in an order that every cell can follow: the group and the number for `Kept::change`.
    pub order: Vec<(u32, u32)>,
    /// How far every cell has come at the end of the chunk.
    pub mark: Mark,
    /// A run begins here, and something can be missing before it that was confirmed.
    pub doubt: bool,
}

/// Finds out what counts of the chunks behind the last segment: an unbroken beginning of every cell. A later run goes on from what the start
/// before it has found, so it says how much that was.
///
/// If nobody waits for the disk, a run can begin before the disk has what it goes on from. Should some of that be missing after a power cut,
/// the journal ends before this run.
pub fn assemble(mut mark: Mark, chunks: Vec<(u64, Vec<Kept>)>) -> Result<Vec<Old>, Malformed> {
    let mut all: Vec<Old> = Vec::with_capacity(chunks.len());
    let mut chunks = chunks.into_iter().peekable();
    while chunks.peek().is_some() {
        let mut doubt = false;
        // The chunks of one run. Its first one may say where it began.
        let begins = |c: &[Kept]| c.first().map_or(Ok(None), Kept::begins);
        if let Some(([run, before], lost)) = begins(&chunks.peek().unwrap().1)? {
            if before != mark {
                return if run.is_sure() { Err(Malformed) } else { Ok(all) };
            }
            (mark, doubt) = (run, lost);
        }
        let mut own = vec![chunks.next().unwrap()];
        let (mut limit, mut sure) = (vec![u64::MAX; mark.counts.len()], true);
        while let Some(c) = chunks.peek() {
            if let Some(([run, before], _)) = begins(&c.1)? {
                sure = run.is_sure();
                match before.run == mark.run && before.counts.len() == limit.len() {
                    true => limit = before.counts,
                    false if sure => return Err(Malformed),
                    false => {}
                }
                break;
            }
            own.push(chunks.next().unwrap());
        }
        own.iter_mut().for_each(|c| c.1.retain(|g| g.run == mark.run));
        // How far each cell goes without a gap.
        let mut numbers: Vec<Vec<u64>> = vec![Vec::new(); limit.len()];
        for group in own.iter().flat_map(|c| &c.1) {
            for (cell, range) in group.cells() {
                let numbers = numbers.get_mut(*cell as usize).ok_or(Malformed)?;
                numbers.extend(range.clone().map(|i| group.change(i).0.number));
            }
        }
        let there = |(numbers, from): (&mut Vec<u64>, &u64)| {
            numbers.sort_unstable();
            let new = numbers.iter().skip_while(|n| *n <= from);
            from + new.zip(from + 1..).take_while(|(a, b)| *a == b).count() as u64
        };
        let found: Vec<u64> = numbers.iter_mut().zip(&mark.counts).map(there).collect();
        // The run after it was there when this much could be read.
        let less = limit.iter().zip(&found).any(|(l, f)| *l != u64::MAX && l > f);
        if less && sure {
            return Err(Malformed);
        }
        limit.iter_mut().zip(found).for_each(|(l, f)| *l = f.min(*l));
        for (chunk, groups) in own {
            let mut order: Vec<(u32, u64, u32, u32)> = Vec::new();
            for (g, group) in groups.iter().enumerate() {
                for (cell, range) in group.cells() {
                    let counts = mark.counts[*cell as usize] + 1..=limit[*cell as usize];
                    let numbers = range.clone().map(|i| (*cell, group.change(i).0.number, g as u32, i));
                    order.extend(numbers.filter(|x| counts.contains(&x.1)));
                }
            }
            order.sort_unstable();
            order.iter().for_each(|x| mark.counts[x.0 as usize] = mark.counts[x.0 as usize].max(x.1));
            let order = order.into_iter().map(|x| (x.2, x.3)).collect();
            all.push(Old { chunk, groups, order, mark: mark.clone(), doubt: std::mem::take(&mut doubt) });
        }
        if limit != mark.counts {
            return Err(Malformed);
        }
    }
    Ok(all)
}

impl Mark {
    /// Whether this run waited for the disk: before it began, and with each write.
    fn is_sure(&self) -> bool {
        self.span != u64::MAX
    }
}

/// The first group of a run. It has to be on disk before anything else is written. With `doubt`, something can be missing before it that was
/// confirmed.
pub fn begin(chunk: u64, time: i64, run: &Mark, before: &Mark, doubt: bool) -> Job {
    let mut w = Writer::default();
    w.u32(run.counts.len() as u32);
    w.u64(run.span);
    w.u64(before.run);
    w.u64(before.span);
    w.list(Some(&before.counts), true, |w, n| w.u64(*n));
    w.bool(doubt);
    let mut group = Group { chunk, ..Default::default() };
    let (len, crc) = (w.buf.len() as u32, crc32c::crc32c(&w.buf));
    group.add(Entry { kind: RUN, slot: 0, number: 0, moment: 0, base: 0, len, crc }, w.buf[..].into());
    close(run.run, run.counts.len() as u64, time, (Place { chunk, pos: 0 }, Way::Write), group)
}

fn beginning(run: u64, b: &[u8]) -> Result<([Mark; 2], bool), Malformed> {
    let mut r = Reader::new(b);
    let (cells, span) = (r.u32()?, r.u64()?);
    let before = Mark { run: r.u64()?, span: r.u64()?, counts: r.list(true, |r| r.u64())? };
    if cells == 0 || cells > 1 << 16 {
        return Err(Malformed);
    }
    Ok(([Mark { run, span, counts: vec![0; cells as usize] }, before], r.bool()?))
}

// ---- Writing it.

/// What the journal looks like.
#[derive(Debug, Clone, Copy)]
pub struct Shape {
    /// A write is on disk before it counts. If not, it counts as soon as the system has it.
    pub durable: bool,
    /// Bytes in one chunk, and how many chunks may wait to become segments. Then writes wait too.
    pub chunk: u64,
    pub chunks: u64,
    /// With so many bytes in it a chunk is over. The groups that are still in somebody's hand should fit in too: a file that has to grow is slower.
    pub turn: u64,
    /// Chunks with at least so many bytes together become one segment. Files for the journal should be small, because they stay in memory, and
    /// those for segments large, because there are many of them. With 0 every chunk becomes a segment.
    pub segment: u64,
    /// Writes on their way at the same time, and their bytes. More than the disk needs to be busy only wait there, and none of them knows for how
    /// long. See `Signs::far` for a disk that needs more. Small ones use only half of them, because they gain more from being gathered.
    pub flights: usize,
    pub flying: u64,
    /// Most bytes in one write, unless a single batch is larger.
    pub write: usize,
    /// No write starts further than this behind the oldest one that is on its way in the same file. So a start knows where to stop looking.
    /// `u64::MAX` if the system brings writes to the disk whenever it likes, and in any order.
    pub span: u64,
    /// Groups stay in memory up to this many bytes once they are in a segment, for consumers that are a little behind.
    pub cache: u64,
    /// See `Settings::recent`.
    pub recent: u64,
    /// See `Settings::long`. If the changes in a chunk have half of it on average, its file is probably worth keeping as it is.
    pub long: u64,
    /// The load is heavy from so many bytes a second on, until it was less than half of that for some time. If the changes are short then, the files of
    /// the next chunks lie in memory and go round.
    pub heavy: u64,
    /// See `Settings::queue`.
    pub queue: u64,
    pub cells: u32,
}

impl Shape {
    /// The files of the journal always have room for so many bytes in memory, whatever else is there.
    pub fn least(&self) -> u64 {
        4 * self.turn
    }
}

/// What the journal and whoever looks after the disk tell each other.
#[derive(Default)]
pub struct Signs {
    /// Chunks wait to become segments, so work in the background has to be done soon.
    pub hurry: AtomicBool,
    /// Producers wait, because the disk takes no more.
    pub short: AtomicBool,
    /// How long the turn of a producer is then, see `Turns::hold`. Otherwise 0.
    pub turn: AtomicUsize,
    /// The changes of the last chunk were long. See `Shape::long`.
    pub long: AtomicBool,
    /// So many bytes the disk writes in a second, or 0 if nobody knows it yet.
    pub disk: AtomicU64,
    /// So many writes more can be on their way, because the disk takes long to answer: it may lie behind a network.
    pub far: AtomicUsize,
    /// Chunks whose file is there, and how groups get into it.
    pub files: Mutex<BTreeMap<u64, Way>>,
    /// The last one of them that was asked for. While nobody has locked the list, the files after it can go again.
    pub at: AtomicU64,
    space: AtomicU8,
}

/// How much space the disk has left.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Space {
    #[default]
    Enough,
    /// Old records should go now, and nobody has to wait for that.
    Little,
    /// The rest is needed for what is stored already.
    Nothing,
}

impl Signs {
    pub fn space(&self) -> Space {
        [Space::Enough, Space::Little, Space::Nothing][self.space.load(Relaxed) as usize]
    }

    /// Returns whether it was different before.
    pub fn set_space(&self, space: Space) -> bool {
        self.space.swap(space as u8, Relaxed) != space as u8
    }
}

/// The state of one cell at the end of a chunk.
pub struct End {
    pub cell: u32,
    /// It has not changed since the first of these.
    pub chunks: Range<u64>,
    pub count: u64,
    pub state: Arc<Snapshot>,
}

/// A group on its way into its file.
struct Begun {
    pos: u64,
    len: u64,
    way: Way,
}

/// A chunk that is not in a segment yet.
#[derive(Default)]
struct Chunk {
    /// How many groups for it are still in somebody's hand, or wait for their write.
    hands: u32,
    waiting: u32,
    /// How far its file is used, how many bytes before that were put there one after the other, and the writes in the order of their places.
    end: u64,
    row: u64,
    writes: Vec<Begun>,
    written: Vec<Arc<Kept>>,
    /// The state of every cell at its end, if a segment ends there too. Otherwise nobody has to know it.
    ends: Vec<Option<(u64, Arc<Snapshot>)>>,
    /// The cells were asked for their ends, and somebody makes a segment out of it.
    asked: bool,
    settling: bool,
}

impl Chunk {
    /// All its groups are in its file.
    fn is_complete(&self) -> bool {
        self.hands + self.waiting == 0 && self.writes.is_empty()
    }

    /// The write at this place is over.
    fn over(&mut self, pos: u64) -> Begun {
        let i = self.writes.iter().position(|w| w.pos == pos).unwrap();
        self.writes.remove(i)
    }
}

struct State {
    /// The chunk for new groups, and how many bytes and changes the others have there. With so many bytes it is over, and with so many in its chunks
    /// a segment.
    chunk: u64,
    used: u64,
    changes: u64,
    turn: u64,
    whole: u64,
    /// So many bytes are in the chunks since the last one that ends a segment, without the present one.
    since: u64,
    last: u64,
    /// The present chunk ends a segment as soon as there is something in it.
    closes: bool,
    /// Those that are not in a segment yet. The first one comes right after the last segment.
    chunks: VecDeque<Chunk>,
    segment: u64,
    /// Chunks of earlier runs, for the settlers.
    old: VecDeque<Settle>,
    /// Everybody who makes a segment has one more of it.
    settles: Arc<()>,
    /// In the order of their chunks.
    queue: VecDeque<Group>,
    /// Writes that are on their way, and their bytes. And how many groups the system copies.
    flights: usize,
    flying: u64,
    copies: usize,
    /// Bytes for which groups got a place in the memory of a file, those that are there, and how many it may be before all room is used up. All of
    /// them count from the start of the run.
    put: u64,
    there: u64,
    most: u64,
    /// Up to how many bytes may get a place now, even if there is room for more. Without this limit groups would use that up at once, and then come
    /// in jumps. One had to wait because of it.
    pace: u64,
    short: bool,
    /// A group began since somebody asked for this.
    busy: bool,
    /// Groups on disk whose content is still in memory: their chunk and size. The last one has the number `seq`.
    memory: VecDeque<(u64, u64)>,
    seq: u64,
    cached: u64,
    /// Somebody sleeps until there are groups, and others until a chunk is complete.
    asleep: bool,
    settlers: usize,
}

pub struct Journal {
    pub run: u64,
    pub shape: Shape,
    state: Mutex<State>,
    /// There are groups again. Something happened that may make a chunk complete.
    begun: Condvar,
    complete: Condvar,
    pub signs: Arc<Signs>,
    /// Bytes that wait for their write.
    queued: AtomicUsize,
    /// Bytes that are on their way into files.
    leaving: AtomicUsize,
    /// Groups up to this one do not have to stay in memory.
    forget: AtomicU64,
}

/// What a settler has to do next.
pub enum Next {
    Nothing,
    /// The chunks of a segment are complete, but these cells have not said yet what their state after the last one is.
    Ask(u64, Vec<u32>),
    Settle(Settle),
}

impl Journal {
    /// Goes on in the first chunk after `segment` and what earlier runs have left.
    pub fn new(shape: Shape, run: u64, segment: u64, signs: Arc<Signs>) -> Journal {
        let state = State {
            chunk: segment,
            used: 0,
            changes: 0,
            turn: shape.turn,
            whole: shape.segment,
            since: 0,
            last: segment,
            closes: false,
            chunks: VecDeque::new(),
            segment,
            old: VecDeque::new(),
            settles: Arc::default(),
            queue: VecDeque::new(),
            flights: 0,
            copies: 0,
            flying: 0,
            put: 0,
            there: 0,
            most: shape.least(),
            pace: u64::MAX,
            short: false,
            busy: false,
            memory: VecDeque::new(),
            seq: 0,
            cached: 0,
            asleep: false,
            settlers: 0,
        };
        Journal {
            run,
            shape,
            state: Mutex::new(state),
            begun: Condvar::new(),
            complete: Condvar::new(),
            signs,
            queued: AtomicUsize::new(0),
            leaving: AtomicUsize::new(0),
            forget: AtomicU64::new(0),
        }
    }

    /// Takes over the next chunk of an earlier run. Everything in it is on disk. Returns its groups with their numbers.
    pub fn adopt(&self, chunk: u64, groups: Vec<Kept>) -> Vec<Arc<Kept>> {
        let mut s = self.state();
        assert_eq!(chunk, s.chunk + 1, "a chunk of the journal is missing");
        s.chunk = chunk;
        s.chunks.push_back(Chunk { hands: 1, ..Default::default() });
        groups.into_iter().map(|g| self.keep(&mut s, g)).collect()
    }

    /// The state after a chunk of an earlier run. Now it can become a segment.
    pub fn adopted(&self, chunk: u64, mark: Mark, snapshot: Snapshot) {
        let mut s = self.state();
        let c = s.of(chunk);
        (c.hands, c.settling) = (0, true);
        let groups = std::mem::take(&mut c.written);
        s.old.push_back(Settle { chunks: chunk..=chunk, groups, snapshot, mark, hold: Arc::default() });
    }

    /// Goes on in the next chunk. Its first group lies there already.
    pub fn start(&self, first: Kept) {
        let mut s = self.state();
        self.turn(&mut s);
        s.used = first.len as u64;
        s.of(first.place.chunk).end = first.len as u64;
        self.keep(&mut s, first);
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    fn keep(&self, s: &mut State, mut group: Kept) -> Arc<Kept> {
        s.seq += 1;
        group.seq = s.seq;
        s.cached += group.len as u64;
        s.memory.push_back((group.place.chunk, group.len as u64));
        let group = Arc::new(group);
        s.of(group.place.chunk).written.push(group.clone());
        self.trim(s);
        group
    }

    /// Groups that are in a segment do not have to stay in memory, once there are enough of them.
    fn trim(&self, s: &mut State) {
        let segment = s.segment;
        while s.cached > self.shape.cache
            && let Some((_, len)) = s.memory.pop_front_if(|m| m.0 <= segment)
        {
            s.cached -= len;
        }
        self.forget.store(s.seq - s.memory.len() as u64, Release);
    }

    /// Records that came with groups up to this one can leave the memory.
    pub fn forget(&self) -> u64 {
        self.forget.load(Acquire)
    }

    /// Bytes that wait for their write.
    pub fn queued(&self) -> usize {
        self.queued.load(Relaxed)
    }

    /// Bytes that wait for their write or are on their way into files.
    pub fn unwritten(&self) -> usize {
        self.queued.load(Relaxed) + self.leaving.load(Relaxed)
    }

    /// The chunk for new groups.
    pub fn chunk(&self) -> u64 {
        self.state().chunk
    }

    /// Turns to the next chunk, if this is still the present one.
    pub fn leave(&self, chunk: u64) {
        let mut s = self.state();
        if s.chunk == chunk && s.used > 0 {
            self.turn(&mut s);
        }
    }

    /// Whatever is there becomes a segment as soon as one more group comes, however little it is.
    pub fn close(&self) {
        self.state().closes = true;
    }

    fn turn(&self, s: &mut State) {
        s.since += s.used;
        let (long, whole) = (s.is_long(self.shape.long / 2), s.whole(self.shape.long / 2));
        self.signs.long.store(long, Relaxed);
        // A file that can stay as it is becomes a segment of its own.
        let alone = long && (self.stays(s.chunk) || self.stays(s.chunk + 1));
        // Without an end, nothing that waits could become a segment.
        let many = s.chunk - s.last >= self.shape.chunks / 2;
        if (s.since >= whole || alone || many || s.closes)
            && let Some(c) = s.chunks.back_mut().filter(|c| !c.settling)
        {
            c.ends = vec![None; self.shape.cells as usize];
            (s.since, s.last, s.closes) = (0, s.chunk, false);
        }
        (s.chunk, s.used, s.changes) = (s.chunk + 1, 0, 0);
        s.chunks.push_back(Chunk::default());
        self.changed(s);
    }

    /// Whether the file of this chunk can become a part of a segment as it is.
    fn stays(&self, chunk: u64) -> bool {
        self.signs.files.lock().unwrap().get(&chunk) == Some(&Way::Copy)
    }

    /// The present chunk has as many bytes as it should. A file that stays is worth it only if it is large: every segment is another file.
    fn is_over(&self, s: &State) -> bool {
        let large = self.shape.chunk / 8 * 7;
        s.closes
            || s.is_whole(self.shape.long / 2)
            || s.used >= s.turn && (s.used >= large || !s.is_long(self.shape.long / 2) || !self.stays(s.chunk))
    }

    /// Whether a segment ends with one of these chunks. Then the cells say what their state is at its end. They are over.
    pub fn ends(&self, mut chunks: Range<u64>) -> bool {
        let mut s = self.state();
        chunks.any(|c| !s.of(c).ends.is_empty())
    }

    /// A chunk may be complete now.
    fn changed(&self, s: &State) {
        self.signs.hurry.store(s.chunk - s.segment > self.shape.chunks / 2, Relaxed);
        if s.settlers > 0 && s.is_ready() {
            self.complete.notify_one();
        }
    }

    fn open(&self, len: usize) -> Group {
        let mut s = self.state();
        if s.used > 0 && s.used + length(1, len) as u64 > self.shape.chunk {
            self.turn(&mut s);
        }
        let chunk = s.chunk;
        s.of(chunk).hands += 1;
        Group { chunk, ..Default::default() }
    }

    /// Queues a group. The caller asks for the next write after that.
    fn submit(&self, group: Group) {
        let (chunk, size, payload, changes) = (group.chunk, group.size(), group.payload, group.changes.len());
        let mut s = self.state();
        s.of(chunk).hands -= 1;
        if group.changes.is_empty() {
            return self.changed(&s);
        }
        // The groups of an older chunk come first: until all of them are on disk, no later one can become a segment.
        let place = s.queue.partition_point(|g| g.chunk <= chunk);
        match place.checked_sub(1).and_then(|i| s.queue.get_mut(i)) {
            Some(last) if last.chunk == chunk && last.size() + size <= self.shape.write => {
                last.payload += payload;
                last.changes.extend(group.changes);
            }
            _ => {
                s.queue.insert(place, group);
                s.of(chunk).waiting += 1;
            }
        }
        if chunk == s.chunk {
            (s.used, s.changes) = (s.used + size as u64, s.changes + changes as u64);
            if self.is_over(&s) {
                self.turn(&mut s);
            }
        }
    }

    /// The next write, if one can start now. There is no waiting time to set: whatever arrives while all writes are on their way goes out
    /// together in the next one.
    pub fn take(&self, time: i64) -> Option<Job> {
        if self.queued() == 0 {
            return None;
        }
        let mut s = self.state();
        let next = self.place(&mut s);
        s.busy = true;
        if std::mem::take(&mut s.asleep) {
            self.begun.notify_one();
        }
        let (place, way) = next?;
        let group = s.queue.pop_front().unwrap();
        let len = group.size() as u64;
        if way != Way::Write {
            s.put += len;
        }
        match way {
            Way::Put => {}
            Way::Copy => s.copies += 1,
            _ => (s.flights, s.flying) = (s.flights + 1, s.flying + len),
        }
        let c = s.of(place.chunk);
        c.row = if way != Way::Put {
            0
        } else if place.pos == c.end {
            c.row + len
        } else {
            len
        };
        (c.waiting, c.end) = (c.waiting - 1, place.pos + len);
        c.writes.push(Begun { pos: place.pos, len, way });
        drop(s);
        self.leaving.fetch_add(len as usize, Relaxed);
        self.queued.fetch_sub(group.payload, Relaxed);
        Some(close(self.run, self.shape.cells as u64, time, (place, way), group))
    }

    /// Whether a write could start now.
    pub fn has_job(&self) -> bool {
        self.queued() > 0 && self.place(&mut self.state()).is_some()
    }

    /// Whether somebody should be woken up for what can start now. That takes a while, and until then one thread has put a lot into memory.
    pub fn needs_help(&self) -> bool {
        let mut s = self.state();
        match self.place(&mut s) {
            Some((_, Way::Put)) => s.pace.saturating_sub(s.put) > ALONE,
            write => write.is_some(),
        }
    }

    /// Where the next group goes and how, if it can go now.
    fn place(&self, s: &mut State) -> Option<(Place, Way)> {
        let (group, shape, flights, flying) = (s.queue.front()?, &self.shape, s.flights, s.flying);
        let (chunk, size, small) = (group.chunk, group.size() as u64, group.payload < shape.write / 4);
        // A start stops looking at the first chunk with nothing in it.
        let before = chunk == s.segment + 1 || !s.of(chunk - 1).written.is_empty() || s.of(chunk - 1).settling;
        if chunk > s.segment + shape.chunks || !before {
            return None;
        }
        let way = {
            let files = self.signs.files.lock().unwrap();
            let way = *files.get(&chunk)?;
            self.signs.at.fetch_max(chunk, Relaxed);
            way
        };
        let within = s.put < s.pace;
        let can = within && s.put + size <= s.most || s.needs(chunk);
        let c = s.of(chunk);
        let behind = c.end + if c.row > 0 && c.row + size > ROW { BLOCK as u64 } else { 0 };
        let put = way == Way::Put && behind + size <= shape.chunk;
        let most = if small { shape.flights.div_ceil(2) } else { shape.flights } + self.signs.far.load(Relaxed);
        let near = c.writes.first().is_none_or(|w| c.end <= w.pos.saturating_add(shape.span));
        let pos = if put { behind } else { c.end };
        if put || way == Way::Copy {
            if !within && !std::mem::replace(&mut s.short, true) {
                self.begun.notify_one();
            }
            // The system copies for one group at a time anyway. Whatever comes meanwhile goes out together in the next one.
            let way = if put { Way::Put } else { Way::Copy };
            return (can && (put || s.copies == 0)).then_some((Place { chunk, pos }, way));
        }
        (flights < most && flying < shape.flying && near).then_some((Place { chunk, pos }, Way::Write))
    }

    /// Waits until there are groups. From then on it matters how much the system takes into its memory.
    pub fn wait_until_busy(&self) {
        let mut s = self.state();
        while !std::mem::take(&mut s.busy) {
            s.asleep = true;
            s = self.begun.wait(s).unwrap();
        }
    }

    /// Whether a group began since somebody asked for it.
    pub fn was_busy(&self) -> bool {
        std::mem::take(&mut self.state().busy)
    }

    /// Bytes that were put into files so far.
    pub fn there(&self) -> u64 {
        self.state().there
    }

    /// As long as there is room, groups with so many more bytes can go, but never more than `burst` at once: whoever was slower has saved up
    /// nothing. The last one may be longer than what is left, and the next ones have as much less then. If it had to wait instead, what is left would
    /// be lost. Without a number they are free to go. True if one can go now.
    pub fn pace(&self, more: Option<u64>, burst: u64) -> bool {
        let mut s = self.state();
        let before = if s.pace == u64::MAX { s.put } else { s.pace };
        s.pace = more.map_or(u64::MAX, |m| before.saturating_add(m).min(s.put.saturating_add(burst)));
        s.short = false;
        self.place(&mut s).is_some()
    }

    /// Waits for this long, or until a group has to wait for `pace`. True in that case.
    pub fn is_short_within(&self, time: Duration) -> bool {
        let s = self.state();
        self.begun.wait_timeout_while(s, time, |s| !s.short).unwrap().0.short
    }

    /// After the first `there` bytes there is room for so many more. All files of the journal together can have `all` bytes in memory, and that says
    /// how large a chunk and a segment should be. True if a group can go now.
    pub fn allow(&self, there: u64, room: u64, all: u64) -> bool {
        let mut s = self.state();
        s.most = there + room;
        s.turn = (all / 32).clamp(self.shape.turn / 4, self.shape.turn);
        s.whole = (all / 4).min(self.shape.segment);
        // There may be no room for one more group before this is a segment.
        if s.used > 0 && s.is_whole(self.shape.long / 2) {
            self.turn(&mut s);
        }
        self.place(&mut s).is_some()
    }

    /// From now on nobody looks how much room there is. So a little can go, and then somebody has to.
    pub fn leave_alone(&self) {
        let mut s = self.state();
        (s.most, s.pace, s.short) = (s.put + self.shape.least(), u64::MAX, false);
    }

    /// The write of this group is over. It counts from now on.
    pub fn done(&self, group: Kept) -> Arc<Kept> {
        let mut s = self.state();
        let Begun { len, way, .. } = s.of(group.place.chunk).over(group.place.pos);
        self.leaving.fetch_sub(len as usize, Relaxed);
        if way != Way::Write {
            s.there += len;
        }
        match way {
            Way::Put => {}
            Way::Copy => s.copies -= 1,
            _ => (s.flights, s.flying) = (s.flights - 1, s.flying - len),
        }
        let group = self.keep(&mut s, group);
        self.changed(&s);
        group
    }

    /// A cell says what its state was at the end of some chunks.
    pub fn end(&self, end: End) {
        let mut s = self.state();
        for chunk in end.chunks {
            if let Some(e) = s.of(chunk).ends.get_mut(end.cell as usize) {
                *e = Some((end.count, end.state.clone()));
            }
        }
        self.changed(&s);
    }

    /// Which segment can be made now, or what is missing for that.
    pub fn settle(&self) -> Next {
        self.settling(&mut self.state())
    }

    /// Waits until there is something to do for a settler.
    pub fn next_settle(&self) -> Next {
        let mut s = self.state();
        loop {
            match self.settling(&mut s) {
                Next::Nothing => {
                    s.settlers += 1;
                    s = self.complete.wait(s).unwrap();
                    s.settlers -= 1;
                }
                next => {
                    // There can be something for the others as well.
                    self.changed(&s);
                    return next;
                }
            }
        }
    }

    fn settling(&self, s: &mut State) -> Next {
        // The halves of two segments would take the space that the first one needs to give some back.
        if self.signs.space() != Space::Enough && Arc::strong_count(&s.settles) > 1 {
            return Next::Nothing;
        }
        if let Some(old) = s.old.pop_front() {
            return Next::Settle(Settle { hold: s.settles.clone(), ..old });
        }
        let mut first = 0;
        for i in 0..(s.chunk - s.segment).saturating_sub(1) as usize {
            let c = &mut s.chunks[i];
            if c.settling {
                first = i + 1;
                continue;
            }
            if !c.is_complete() {
                break;
            }
            if c.ends.is_empty() {
                continue;
            }
            let missing: Vec<u32> = (0..).zip(&c.ends).filter(|e| e.1.is_none()).map(|e| e.0).collect();
            if !missing.is_empty() {
                let asked = std::mem::replace(&mut c.asked, true);
                return if asked { Next::Nothing } else { Next::Ask(s.segment + 1 + i as u64, missing) };
            }
            let ends: Vec<_> = c.ends.drain(..).flatten().collect();
            let mark = Mark { run: self.run, span: self.shape.span, counts: ends.iter().map(|e| e.0).collect() };
            let snapshot = together(ends.into_iter().map(|e| e.1));
            let mut groups = Vec::new();
            for c in s.chunks.range_mut(first..=i) {
                c.settling = true;
                groups.append(&mut c.written);
            }
            let chunks = s.segment + 1 + first as u64..=s.segment + 1 + i as u64;
            return Next::Settle(Settle { chunks, groups, snapshot, mark, hold: s.settles.clone() });
        }
        Next::Nothing
    }

    /// Everything up to this chunk is in segments.
    pub fn settled(&self, segment: u64) {
        let mut s = self.state();
        while s.segment < segment {
            s.segment += 1;
            s.chunks.pop_front();
        }
        self.trim(&mut s);
        self.changed(&s);
    }

    /// Whether a segment can be made. For tests: if nobody has anything to do any more, there should be none.
    #[doc(hidden)]
    pub fn is_ready(&self) -> bool {
        self.state().is_ready()
    }

    /// Fails if parts of the state do not fit together. `held` are the bytes that threads have in their hands. For tests.
    #[doc(hidden)]
    pub fn audit(&self, held: usize) {
        let s = self.state();
        assert_eq!(s.cached, s.memory.iter().map(|m| m.1).sum::<u64>(), "the bytes in memory");
        assert_eq!(self.queued(), held + s.queue.iter().map(|g| g.payload).sum::<usize>(), "the bytes that wait");
        assert_eq!(s.chunks.iter().map(|c| c.waiting as usize).sum::<usize>(), s.queue.len(), "the groups that wait");
        let writes = |ways: &'static [Way]| {
            let all = s.chunks.iter().flat_map(|c| &c.writes).filter(|w| ways.contains(&w.way));
            (all.clone().count(), all.map(|w| w.len).sum::<u64>())
        };
        assert_eq!(writes(&[Way::Write]), (s.flights, s.flying), "the writes on their way");
        assert_eq!(writes(&[Way::Copy]).0, s.copies, "the groups that the system copies");
        assert_eq!(writes(&[Way::Put, Way::Copy]).1, s.put - s.there, "the bytes on their way into files");
        assert!(s.queue.iter().is_sorted_by_key(|g| g.chunk), "a group waits behind one of a later chunk");
    }
}

impl State {
    fn of(&mut self, chunk: u64) -> &mut Chunk {
        &mut self.chunks[(chunk - self.segment - 1) as usize]
    }

    /// All chunks of the next segment are complete, and nobody makes it yet.
    fn is_ready(&self) -> bool {
        let over = self.chunks.iter().take((self.chunk - self.segment).saturating_sub(1) as usize);
        over.take_while(|c| c.is_complete()).any(|c| !c.ends.is_empty())
    }

    /// The changes in the present chunk have at least so many bytes on average.
    fn is_long(&self, each: u64) -> bool {
        self.changes > 0 && self.used >= self.changes * each
    }

    /// So many bytes make a segment. Short batches are in memory until it is written, so they do not wait for as many others.
    fn whole(&self, long: u64) -> u64 {
        if self.is_long(long) { self.whole } else { self.whole / 2 }
    }

    /// The next segment has all its bytes.
    fn is_whole(&self, long: u64) -> bool {
        self.whole > 0 && self.since + self.used >= self.whole(long)
    }

    /// Without the groups of this chunk that still wait, no segment can be made, and only that makes room.
    fn needs(&self, chunk: u64) -> bool {
        let mut before = self.chunks.iter().take((chunk - self.segment - 1) as usize);
        chunk < self.chunk && !self.chunks[0].settling && before.all(|c| c.ends.is_empty())
    }
}

/// The state of all cells as one.
fn together(all: impl Iterator<Item = Arc<Snapshot>>) -> Snapshot {
    let mut sum = Snapshot::default();
    for s in all {
        sum.table.extend_from_slice(&s.table);
        sum.changes.extend_from_slice(&s.changes);
        sum.moment = sum.moment.max(s.moment);
        sum.aborted.extend(s.aborted.iter().map(|(slot, gone)| (*slot, gone.clone())));
    }
    sum.table.sort_unstable_by_key(|r: &Row| r.slot);
    sum
}

/// The changes that a thread has made since its last write.
pub struct Hand {
    pub journal: Arc<Journal>,
    group: Option<Group>,
}

impl Hand {
    pub fn new(journal: Arc<Journal>) -> Hand {
        Hand { journal, group: None }
    }

    /// Takes a change into a group for this chunk or a later one. It waits for its write from now on, although only this thread has it so far:
    /// whoever takes in batches at the same moment has to know how many wait already.
    pub fn add(&mut self, chunk: u64, entry: Entry, payload: Bytes) {
        let len = entry.len as usize;
        self.group(len, chunk).add(entry, payload);
        self.journal.queued.fetch_add(len, Relaxed);
    }

    /// A group with a place for a payload of this length, in this chunk or a later one.
    pub fn group(&mut self, len: usize, chunk: u64) -> &mut Group {
        let fits =
            |g: &Group| g.chunk >= chunk && (g.changes.is_empty() || g.size_with(len) <= self.journal.shape.write);
        if !self.group.as_ref().is_some_and(fits) {
            self.submit();
            self.group = Some(self.journal.open(len));
        }
        self.group.as_mut().unwrap()
    }

    /// Queues what there is. Whoever calls this asks for the next write afterwards.
    pub fn submit(&mut self) {
        if let Some(g) = self.group.take() {
            self.journal.submit(g);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.group.is_none()
    }

    /// Bytes that only this thread has. For tests.
    #[doc(hidden)]
    pub fn held(&self) -> usize {
        self.group.as_ref().map_or(0, |g| g.payload)
    }

    /// Submits the group if a change at this moment would be too far from its first one. Moments only grow, and numbers grow no faster.
    pub fn close_before(&mut self, moment: u64) {
        let far = |g: &Group| g.changes.first().is_some_and(|c| moment.saturating_sub(c.0.moment) > u32::MAX as u64);
        if self.group.as_ref().is_some_and(far) {
            self.submit();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{core::Settings, protocol::batch};
    use std::ops::RangeInclusive;

    const RUN_1: u64 = 0x1234_5678_9abc;

    fn change(cell: u64, number: u64, b: Vec<u8>) -> (Entry, Bytes) {
        let (len, crc) = (b.len() as u32, crc32c::crc32c(&b));
        (Entry { kind: CHANGE, slot: cell, number, moment: 3 * number, base: 0, len, crc }, b[..].into())
    }

    fn records(slot: u64, number: u64, base: i64, value: &[u8]) -> (Entry, Bytes) {
        let b = batch::build(&[(1, b"key", value)], -1, -1, -1);
        let (len, crc) = (b.len() as u32, batch::Batch::check(&b).unwrap().crc);
        (Entry { kind: BATCH, slot, number, moment: 3 * number, base, len, crc }, b[..].into())
    }

    fn at(chunk: u64, pos: usize) -> Place {
        Place { chunk, pos: pos as u64 }
    }

    /// The bytes of a group on disk.
    fn written(run: u64, cells: u64, place: Place, changes: Vec<(Entry, Bytes)>) -> Vec<u8> {
        let mut group = Group { chunk: place.chunk, ..Default::default() };
        changes.into_iter().for_each(|c| group.add(c.0, c.1));
        close(run, cells, 5, (place, Way::Write), group).write(None).0.pieces[0].to_vec()
    }

    fn found(disk: &[u8], place: Place) -> Option<Kept> {
        let read = |p: u64, b: &mut [u8]| {
            b.copy_from_slice(&disk[p as usize..][..b.len()]);
            Ok(())
        };
        super::read(place, disk.len() as u64, read).unwrap()
    }

    #[test]
    fn every_bit_of_a_group_is_covered() {
        let all = vec![records(3, 7, 40, &[1; 5000]), change(0, 8, vec![2; 9]), records(1, 6, 9, b"x")];
        let mut disk = vec![0; BLOCK];
        disk.extend(written(RUN_1, 1, at(4, BLOCK), all));
        let group = found(&disk, at(4, BLOCK)).unwrap();
        let seen: Vec<_> = group.parts.iter().map(|(e, ..)| (e.kind, e.slot, e.number, e.base)).collect();
        assert_eq!(
            seen,
            [(BATCH, 1, 6, 9), (BATCH, 3, 7, 40), (CHANGE, 0, 8, 0)],
            "a partition's batches lie together"
        );
        assert_eq!((group.run, group.time, group.len), (RUN_1, 5, disk.len() - BLOCK));
        let batch = batch::Batch::read(&group.parts[1].2).unwrap();
        assert_eq!((batch.base, batch.count), (40, 1));
        assert!(batch::Batch::check(&group.parts[1].2).is_ok(), "filling in the offset keeps the producer's checksum");
        let end = HEAD + 3 * ENTRY + group.parts.iter().map(|p| p.2.len()).sum::<usize>();
        for i in 0..end {
            disk[BLOCK + i] ^= 4;
            assert!(found(&disk, at(4, BLOCK)).is_none(), "byte {i}");
            disk[BLOCK + i] ^= 4;
        }
        // It belongs to its place, so that nothing from an earlier use of a file is taken for something new.
        disk.splice(0..BLOCK, []);
        assert!(found(&disk, at(4, 0)).is_none());
        assert!(found(&written(RUN_1, 1, at(4, 0), vec![change(0, 1, vec![1])]), at(5, 0)).is_none());
    }

    #[test]
    fn a_group_keeps_the_moments_of_its_changes() {
        // Several partitions, and a change that came before all of them. On disk it lies last, so the first number and moment are not those of the
        // first entry.
        let mut all =
            vec![records(9, 101, 7, b"a"), change(0, 100, vec![1]), records(2, 103, 0, b"b"), records(9, 104, 8, b"c")];
        let moments = [5_000_000_001, 5_000_000_000, 5_000_004_001, 5_000_004_002];
        all.iter_mut().zip(moments).for_each(|(c, m)| c.0.moment = m);
        let disk = written(RUN_1, 1, at(4, 0), all);
        let group = found(&disk, at(4, 0)).unwrap();
        let seen: Vec<_> = group.parts.iter().map(|p| (p.0.slot, p.0.number, p.0.moment)).collect();
        let right = [(2, 103, moments[2]), (9, 101, moments[0]), (9, 104, moments[3]), (0, 100, moments[1])];
        assert_eq!(seen, right);
        // The first number or moment of a file that nobody wrote can lead beyond 64 bits.
        let spoiled = |from: usize, first: u64| {
            let mut disk = disk.clone();
            disk[from..from + 8].copy_from_slice(&first.to_le_bytes());
            let crc = crc32c::crc32c(&disk[8..HEAD + 4 * ENTRY]);
            disk[4..8].copy_from_slice(&crc.to_le_bytes());
            found(&disk, at(4, 0)).is_some()
        };
        assert!(spoiled(64, u64::MAX - 4) && spoiled(72, u64::MAX - 4002), "the last one still fits");
        assert!(!spoiled(64, u64::MAX - 3) && !spoiled(72, u64::MAX - 4001));
    }

    #[test]
    fn changes_that_are_too_far_apart_come_into_two_groups() {
        let journal = memory_first();
        let mut hand = Hand::new(journal.clone());
        let far = 1 + u32::MAX as u64;
        for (number, moment) in [(1, 10), (2, 11), (3, 10 + far), (4, 9 + 2 * far)] {
            hand.close_before(moment);
            let (mut e, b) = change(0, number, vec![number as u8; 9]);
            e.moment = moment;
            hand.add(0, e, b);
        }
        // A batch can say that it covers two thousand million offsets, so this happens after three of them.
        assert_eq!(hand.group.as_ref().unwrap().changes.iter().map(|c| c.0.number).collect::<Vec<_>>(), [3, 4]);
    }

    #[test]
    fn a_record_that_looks_like_a_group_changes_nothing() {
        // Whoever sends records can know everything about a group except for the number of the run.
        let fake = |pos, run, kind| {
            let (mut e, b) = change(0, 2, vec![0; 20]);
            e.kind = kind;
            written(run, 1, at(1, pos), vec![(e, b)])
        };
        // It says that it is longer than it is, so that whatever comes after it would be skipped.
        let mut long = fake(BLOCK, 9, CHANGE);
        long.resize(3 * BLOCK, 0);
        long[40..48].copy_from_slice(&(3 * BLOCK as u64).to_le_bytes());
        let crc = crc32c::crc32c(&long[8..HEAD + ENTRY]);
        long[4..8].copy_from_slice(&crc.to_le_bytes());
        assert!(found(&[vec![0; BLOCK], long].concat(), at(1, BLOCK)).is_none());

        let run = Mark { run: RUN_1, span: 9, counts: vec![0] };
        let first = begin(1, 0, &run, &Mark::default(), false).write(None).1;
        let mut groups = vec![first];
        for (i, kind) in [CHANGE, RUN].into_iter().enumerate() {
            let disk = [vec![0; (i + 1) * BLOCK], fake((i + 1) * BLOCK, 9, kind)].concat();
            groups.push(found(&disk, at(1, (i + 1) * BLOCK)).unwrap());
        }
        let real = [vec![0; 3 * BLOCK], written(RUN_1, 1, at(1, 3 * BLOCK), vec![change(0, 1, vec![7])])].concat();
        groups.push(found(&real, at(1, 3 * BLOCK)).unwrap());
        let all = assemble(Mark::default(), vec![(1, groups)]).unwrap();
        assert_eq!(all[0].groups.iter().map(|g| g.place.pos).collect::<Vec<_>>(), [0, 3 * BLOCK as u64]);
        assert_eq!((&all[0].order[..], &all[0].mark), (&[(1, 0)][..], &Mark { counts: vec![1], ..run }));
    }

    /// Room for 2048 blocks in a file and for two writes at a time. A chunk is over after 1000 blocks, and four of them make a segment. The first block
    /// has the beginning of the run.
    fn memory_first() -> Arc<Journal> {
        let shape = Settings { durable: false, ..Default::default() }.shape();
        let (turn, segment) = (1000 * BLOCK as u64, 4000 * BLOCK as u64);
        let shape = Shape { chunk: 2048 * BLOCK as u64, turn, segment, flights: 2, ..shape };
        let journal = Arc::new(Journal::new(shape, RUN_1, 0, Arc::default()));
        journal.signs.files.lock().unwrap().extend((1..100).map(|n| (n, Way::Put)));
        let run = Mark { run: RUN_1, span: shape.span, counts: vec![0] };
        journal.start(begin(1, 0, &run, &Mark::default(), false).write(None).1);
        journal
    }

    /// Hands in a group of so many blocks, and takes one if it can go. Returns its way, its chunk and its first block.
    fn next(journal: &Arc<Journal>, blocks: usize) -> Option<(Way, u64, u64)> {
        let (mut hand, len) = (Hand::new(journal.clone()), blocks * BLOCK - HEAD - ENTRY);
        let (e, b) = change(0, 1, vec![1; len]);
        hand.add(1, e, b);
        hand.submit();
        take(journal)
    }

    /// Takes the next group if it can go. It is in its file at once, unless it needs a write of its own.
    fn take(journal: &Arc<Journal>) -> Option<(Way, u64, u64)> {
        let job = journal.take(0)?;
        let seen = (job.way, job.place.chunk, job.place.pos / BLOCK as u64);
        if job.way != Way::Write {
            journal.done(job.write(None).1);
        }
        Some(seen)
    }

    /// There is no limit for how much goes at once, and room for so many blocks after what is there, of so many in all.
    fn allow(journal: &Journal, room: usize, all: usize) -> bool {
        journal.allow(journal.there(), (room * BLOCK) as u64, (all * BLOCK) as u64)
    }

    #[test]
    fn a_group_goes_into_memory_while_there_is_room() {
        let journal = memory_first();
        assert_eq!(next(&journal, 200), Some((Way::Put, 1, 1)), "there is always room for a few chunks");
        assert!(!allow(&journal, 0, 1 << 20) && journal.was_busy() && !journal.was_busy());
        assert_eq!(next(&journal, 200), None);
        assert!(!allow(&journal, 199, 1 << 20) && allow(&journal, 200, 1 << 20));
        assert_eq!(take(&journal), Some((Way::Put, 1, 202)), "a block stays empty after about a megabyte");
        // Where the file cannot be in memory, a write goes there, and at most two of them.
        allow(&journal, 1 << 20, 1 << 20);
        journal.signs.files.lock().unwrap().insert(1, Way::Write);
        assert_eq!(next(&journal, 300), Some((Way::Write, 1, 402)));
        assert_eq!(next(&journal, 299), Some((Way::Write, 1, 702)));
        // Now the chunk is full, and in the next one the first group has to be there before others can follow.
        assert_eq!(
            [next(&journal, 9), next(&journal, 9), next(&journal, 1)],
            [Some((Way::Put, 2, 0)), Some((Way::Put, 2, 9)), Some((Way::Put, 2, 18))]
        );
        // A batch that is larger than the rest of the file begins a new chunk.
        assert_eq!(next(&journal, 2030), Some((Way::Put, 3, 0)));
        assert_eq!(next(&journal, 5), Some((Way::Put, 4, 0)));
        journal.audit(0);
    }

    #[test]
    fn more_writes_are_on_their_way_if_the_disk_answers_late() {
        let journal = memory_first();
        allow(&journal, 1 << 20, 1 << 20);
        journal.signs.files.lock().unwrap().insert(1, Way::Write);
        let goes = || next(&journal, 100).is_some();
        assert_eq!([goes(), goes(), goes()], [true, true, false]);
        journal.signs.far.store(2, Relaxed);
        assert!(take(&journal).is_some(), "it has waited for this");
        assert_eq!([goes(), goes()], [true, false]);
    }

    #[test]
    fn groups_go_with_their_share_of_the_room() {
        let (journal, size) = (memory_first(), 10 * BLOCK as u64);
        let way = |j: Option<(Way, u64, u64)>| j.map(|j| j.0);
        assert!(!allow(&journal, 1 << 20, 1 << 20));
        assert_eq!(way(next(&journal, 10)), Some(Way::Put), "there is no limit yet");
        assert!(!journal.pace(Some(0), size) && !journal.is_short_within(Duration::ZERO));
        assert_eq!(way(next(&journal, 10)), None);
        assert!(journal.is_short_within(Duration::MAX), "it would go faster if it could");
        assert!(journal.pace(Some(1), size) && !journal.is_short_within(Duration::ZERO), "any rest is enough");
        assert_eq!([way(take(&journal)), way(next(&journal, 10))], [Some(Way::Put), None]);
        assert!(!journal.pace(Some(size - 1), size), "what was too much has to come back first");
        assert!(journal.pace(Some(1), size));
        assert_eq!(way(take(&journal)), Some(Way::Put));
        // What nobody has used does not add up.
        (0..9).for_each(|_| assert!(!journal.pace(Some(size), size)));
        assert_eq!([way(next(&journal, 10)), way(next(&journal, 10))], [Some(Way::Put), None]);
        // A group can be larger than what may go at once.
        assert!(journal.pace(Some(1), 1));
        assert_eq!([way(take(&journal)), way(next(&journal, 10))], [Some(Way::Put), None]);
        journal.leave_alone();
        assert_eq!([way(take(&journal)), way(next(&journal, 10))], [Some(Way::Put); 2]);
        journal.audit(0);
    }

    /// The chunks of the segments that can be made now. The cell answers at once if somebody asks.
    fn settled(journal: &Arc<Journal>) -> Vec<RangeInclusive<u64>> {
        let mut all = Vec::new();
        loop {
            match journal.settle() {
                Next::Settle(job) => all.push(job.chunks),
                Next::Ask(chunk, cells) => {
                    assert_eq!(cells, [0]);
                    journal.end(End { cell: 0, chunks: chunk..chunk + 1, count: 1, state: Arc::default() });
                }
                Next::Nothing => break all,
            }
        }
    }

    #[test]
    fn chunks_become_a_segment_together() {
        let journal = memory_first();
        allow(&journal, 1 << 20, 1 << 20);
        let chunk = |blocks| next(&journal, blocks).unwrap().1;
        assert_eq!([chunk(999), chunk(1000), chunk(1000), chunk(999)], [1, 2, 3, 4]);
        assert_eq!((journal.chunk(), settled(&journal)), (4, vec![]), "one block is missing");
        assert!([1, 2, 3].into_iter().all(|n| !journal.ends(n..n + 1)), "nobody needs to know the state there");
        assert_eq!((chunk(1), settled(&journal)), (4, vec![1..=4]));
        assert_eq!(settled(&journal), [], "it is being made");
        // With less room, chunks and segments are smaller.
        assert!(!allow(&journal, 8000, 8000));
        assert_eq!([chunk(249), chunk(1), chunk(1749), chunk(1), chunk(250)], [5, 5, 6, 7, 8]);
        assert!(journal.ends(5..9) && !journal.ends(8..9), "a cell can say it for several chunks at once");
        assert_eq!(settled(&journal), [5..=7]);
        // Then there may be enough for a segment already.
        assert_eq!(chunk(1), 9);
        assert!(!allow(&journal, 400, 400));
        assert_eq!((journal.chunk(), settled(&journal)), (10, vec![8..=9]));
        journal.settled(9);
        journal.audit(0);
    }

    #[test]
    fn short_changes_do_not_wait_long_for_their_segment() {
        let journal = memory_first();
        allow(&journal, 1 << 20, 1 << 20);
        let first = (1..).find_map(|n| {
            next(&journal, 3).unwrap();
            settled(&journal).pop().map(|chunks| (n, chunks))
        });
        // Half as many blocks as for long ones, and the first one is from the start.
        assert_eq!(first, Some((667, 1..=2)));
        journal.audit(0);
    }

    #[test]
    fn a_file_that_can_stay_is_a_segment_of_its_own() {
        let journal = memory_first();
        allow(&journal, 1 << 20, 1 << 20);
        journal.signs.files.lock().unwrap().extend((2..100).map(|n| (n, Way::Copy)));
        let (chunk, signs) = (|blocks| next(&journal, blocks).unwrap().1, &journal.signs);
        // The changes are long, and all but the first file can stay. So those are over when they are nearly full.
        assert_eq!([chunk(999), chunk(1000), chunk(791), chunk(1), chunk(1792)], [1, 2, 2, 2, 3]);
        assert_eq!(settled(&journal), [1..=1, 2..=2, 3..=3]);
        assert!(signs.long.load(Relaxed), "the next files should be like that too");
        // Short changes have to be sorted, so such a file is over as soon as any other, and several become a segment.
        assert!((0..334).all(|_| chunk(3) == 4) && !signs.long.load(Relaxed));
        assert_eq!((chunk(1), settled(&journal)), (5, vec![]));
        assert_eq!((chunk(1791), settled(&journal)), (5, vec![4..=5]));
        journal.audit(0);
    }

    #[test]
    fn the_system_copies_for_one_group_at_a_time() {
        let journal = memory_first();
        journal.signs.files.lock().unwrap().insert(1, Way::Copy);
        assert_eq!(next(&journal, 10), Some((Way::Copy, 1, 1)));
        assert!(!allow(&journal, 5, 1 << 20));
        assert_eq!(next(&journal, 6), None, "there is no room");
        allow(&journal, 1 << 20, 1 << 20);
        let job = journal.take(0).unwrap();
        journal.audit(0);
        assert_eq!([next(&journal, 7), next(&journal, 8)], [None; 2]);
        journal.done(job.write(None).1);
        assert_eq!(take(&journal), Some((Way::Copy, 1, 17)), "what came meanwhile goes together");
        assert_eq!((take(&journal), next(&journal, 1)), (None, Some((Way::Copy, 1, 32))));
        journal.audit(0);
    }

    /// Batches that came with one request of so many bytes.
    fn request(size: usize, all: &[(Entry, Bytes)]) -> Vec<(Entry, Bytes)> {
        let (mut buf, mut at) = (Buf::new(size), 0);
        buf.fill(9);
        for (_, b) in all {
            buf[at..at + b.len()].copy_from_slice(b);
            at += b.len();
        }
        let buf = Arc::new(buf);
        let place = |(e, b): &(Entry, Bytes)| {
            at -= b.len();
            (*e, Bytes::new(&buf, at, b.len()))
        };
        let mut all: Vec<_> = all.iter().rev().map(place).collect();
        all.reverse();
        all
    }

    #[test]
    fn long_payloads_go_into_a_file_from_where_they_lie() {
        let one = |slot, number, len| records(slot, number, 40, &vec![slot as u8; len]);
        let all = || {
            // The second request is mostly something else, and all of it would stay in memory.
            let first = request(60_000, &[one(3, 1, 9000), one(1, 1, 8200), one(2, 1, 100)]);
            [first, request(80_000, &[one(3, 2, 19_000)]), request(3000, &[one(1, 2, 2000)])].concat()
        };
        let mut group = Group { chunk: 1, ..Default::default() };
        all().into_iter().for_each(|c| group.add(c.0, c.1));
        let (Write { pieces, .. }, group) = close(RUN_1, 1, 5, (at(1, 0), Way::Copy), group).write(None);
        let disk: Vec<u8> = pieces.iter().flat_map(|p| p.to_vec()).collect();
        assert!(disk == written(RUN_1, 1, at(1, 0), all()), "the file does not depend on the way");
        assert_eq!(pieces.iter().map(Bytes::whole).filter(|n| *n == 60_000).count(), 2);
        assert_eq!(pieces.len(), 5, "the head, a long payload, two short ones, a long one, and the rest");
        let kept: Vec<_> = group.parts.iter().map(|p| (p.0.slot, p.0.number, p.2.whole() == 60_000)).collect();
        assert_eq!(kept, [(1, 1, true), (1, 2, false), (2, 1, false), (3, 1, true), (3, 2, false)]);
        let again = found(&disk, at(1, 0)).unwrap();
        assert!(again.parts.iter().zip(&group.parts).all(|(a, b)| a.1 == b.1 && a.2 == b.2));

        // From the file consumers get the same, and the memory of the requests is free for the next ones.
        for (near, there) in [(true, [(3, 1), (3, 2)].as_slice()), (false, &[])] {
            let (mut group, file) = (group.clone(), Arc::new(Taken { all: disk.clone(), near }) as Arc<dyn Source>);
            group.leave(&file, 9000);
            for (p, before) in group.parts.iter().zip(&again.parts) {
                assert!(group.payload(p).read().unwrap() == before.2, "{:?}", p.0);
                let in_file = matches!(group.payload(p), Slice::There(_));
                assert_eq!((in_file, p.2.whole() == batch::HEAD), [there.contains(&(p.0.slot, p.0.number)); 2].into());
            }
        }
    }

    /// A file after everything was written to it.
    struct Taken {
        all: Vec<u8>,
        near: bool,
    }

    impl Source for Taken {
        fn copy(&self, at: u64, out: &mut [u8]) -> io::Result<()> {
            out.copy_from_slice(&self.all[at as usize..][..out.len()]);
            Ok(())
        }

        fn is_near(&self, part: &Range<u64>) -> bool {
            self.near && part.end <= self.all.len() as u64
        }

        fn file(&self) -> Option<&std::fs::File> {
            None
        }
    }

    #[test]
    fn a_segment_does_not_wait_for_the_room_it_makes() {
        let journal = memory_first();
        let (mut one, mut two) = (Hand::new(journal.clone()), Hand::new(journal.clone()));
        let fill = |hand: &mut Hand, blocks: usize| {
            let len = blocks * BLOCK - HEAD - ENTRY;
            let (e, b) = change(0, 1, vec![1; len]);
            hand.add(1, e, b);
        };
        allow(&journal, 1 << 20, 1 << 20);
        // Both have a group for the first chunk. After the second one there is enough for a segment.
        fill(&mut one, 900);
        fill(&mut two, 100);
        two.submit();
        assert_eq!(take(&journal), Some((Way::Put, 1, 1)));
        assert!(!allow(&journal, 0, 400));
        assert_eq!(settled(&journal), [], "a group for it is in somebody's hand");
        assert_eq!(next(&journal, 7), None, "there is no room for others");
        one.submit();
        assert_eq!(take(&journal), Some((Way::Put, 1, 102)), "without this one there will never be any");
        assert_eq!((take(&journal), settled(&journal)), (None, vec![1..=1]));
        assert_eq!(take(&journal), None, "somebody makes room now");
        journal.settled(1);
        assert!(allow(&journal, 7, 400));
        assert_eq!(take(&journal), Some((Way::Put, 2, 0)));
        journal.audit(0);
    }

    /// A chunk with groups of these changes, each a cell and a number. The first group of a run says what came before it.
    fn chunk(number: u64, run: u64, cells: u32, before: Option<&Mark>, groups: &[&[(u64, u64)]]) -> (u64, Vec<Kept>) {
        let own = Mark { counts: vec![0; cells as usize], ..mark(run, &[]) };
        let first = before.map(|m| begin(number, 0, &own, m, false).write(None).1);
        let others = groups.iter().enumerate().map(|(i, g)| {
            let changes = g.iter().map(|(cell, n)| change(*cell, *n, vec![1])).collect();
            let place = at(number, (i + 1) * BLOCK);
            found(&[vec![0; place.pos as usize], written(run, cells as u64, place, changes)].concat(), place).unwrap()
        });
        (number, first.into_iter().chain(others).collect())
    }

    fn mark(run: u64, counts: &[u64]) -> Mark {
        Mark { run, span: run * 100, counts: counts.to_vec() }
    }

    fn orders(all: &[Old]) -> Vec<Vec<(u64, u64)>> {
        let numbers = |o: &Old| {
            let entry = |(g, i): &(u32, u32)| o.groups[*g as usize].change(*i).0;
            o.order.iter().map(|x| (entry(x).slot, entry(x).number)).collect()
        };
        all.iter().map(numbers).collect()
    }

    #[test]
    fn every_cell_counts_up_to_its_first_gap() {
        let none = Mark::default();
        let one = || {
            let first = chunk(1, 5, 2, Some(&none), &[&[(1, 2), (0, 3)], &[(0, 1), (0, 2), (1, 1)]]);
            // Of cell 0 the fifth change got lost, of cell 1 the third.
            vec![first, chunk(2, 5, 2, None, &[&[(1, 5), (0, 6)], &[(0, 4), (1, 4)]])]
        };
        let found = mark(5, &[4, 2]);
        let all = assemble(none.clone(), one()).unwrap();
        assert_eq!(orders(&all), [vec![(0, 1), (0, 2), (0, 3), (1, 1), (1, 2)], vec![(0, 4)]]);
        assert_eq!((&all[0].mark.counts[..], &all[1].mark), (&[3, 2][..], &found));

        // The next run begins again with 1. It says what it has found, and that is what counts from then on.
        let two = |before: &Mark| {
            let mut all = one();
            all.push(chunk(4, 6, 1, Some(before), &[&[(0, 2)], &[(0, 1)]]));
            all.insert(2, (3, Vec::new()));
            all
        };
        let all = assemble(none.clone(), two(&found)).unwrap();
        assert_eq!(orders(&all)[1..], [vec![(0, 4)], vec![], vec![(0, 1), (0, 2)]]);
        assert_eq!(all[3].mark, mark(6, &[2]));
        // If it has found more than there is now, something is missing, and the same if the run before it is.
        assert!(assemble(none.clone(), two(&mark(5, &[4, 3]))).is_err());
        assert!(assemble(none.clone(), two(&mark(7, &[4, 2]))).is_err());

        // What is in a segment already does not count again.
        let all = assemble(mark(5, &[1, 1]), one().split_off(1)).unwrap();
        assert_eq!(orders(&all), [vec![]], "the changes of the first chunk are missing");
        let all = assemble(mark(5, &[3, 2]), one().split_off(1)).unwrap();
        assert_eq!((orders(&all), &all[0].mark), (vec![vec![(0, 4)]], &found));
    }
}
