//! The journal: where every change goes first.
//!
//! It is a chain of *chunks*. A chunk that is full turns into a segment, see `archive`. The changes that a thread has made since its last write
//! form a *group*, and a group goes to its file as a whole. It starts at a disk block:
//!
//! ```text
//! head (64 bytes) | one entry of 32 bytes for each change | the payloads, one after the other | zeros up to the next block
//! ```
//!
//! The checksum of a group covers its head and entries. Each entry holds the checksum of its payload, which for a record batch is the one the
//! producer calculated. So the payload is never summed a second time.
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
        batch::COVERED,
        wire::{Malformed, Reader, Writer},
    },
};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    ops::Range,
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::{
            AtomicBool, AtomicU64, AtomicUsize,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    time::Duration,
};

const MAGIC: u32 = 0x4c4e_524a;
const HEAD: usize = 64;
const ENTRY: usize = 32;
/// Behind so many bytes that were put into a file one after the other, a block stays empty.
///
/// The system writes them later, and then the file system has to record that their space is used. If the disk is busy at that moment, it waits with
/// this half done, and nobody can change anything in the file system for as long, which can be seconds. It does not wait for a row that fits into
/// one request to the disk.
const ROW: u64 = 1 << 20;
/// Groups go into the memory of the system first, where consumers that come later find them without the disk. When only this part of the room there
/// is left, the disk is behind, and it is faster to leave as many as possible out of that.
const RESERVE: u64 = 8;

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

/// How a group gets into its file, and from when on it counts.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Way {
    /// With a write of its own. It counts once that is over.
    Wait,
    /// The same, but it counts as soon as the write was sent: the system carries it out, whatever happens to this program.
    Send,
    /// The file lies in memory. The group is put together right there, and then it counts. The system writes it when it likes.
    Put,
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
    pub way: Way,
    pub bytes: Bytes,
    /// Its group, for as long as that does not count.
    pub group: Option<Kept>,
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
    /// Each entry with its payload, and where in the group that begins.
    pub parts: Vec<(Entry, u32, Bytes)>,
    /// The parts by cell and number, and which of these belong to each cell.
    order: Vec<u32>,
    cells: Vec<(u32, Range<u32>)>,
}

impl Kept {
    /// `order` has all parts, probably by cell and number already.
    fn new(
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
        Kept { place, len, time, run, seq: 0, parts, order, cells: each }
    }

    /// If a run begins with this group: how that run begins, and how far the one before it had come.
    pub fn begins(&self) -> Result<Option<[Mark; 2]>, Malformed> {
        // Only the server itself writes to the start of a file, so no record can pretend to be that.
        let first = self.parts.first().filter(|p| self.place.pos == 0 && p.0.kind == RUN);
        first.map(|p| beginning(self.run, &p.2)).transpose()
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
    for (_, i) in &places {
        let e = &changes[*i as usize].0;
        h.extend_from_slice(&(e.kind as u64 | e.slot << 8).to_le_bytes());
        h.extend_from_slice(&e.number.to_le_bytes());
        h.extend_from_slice(&e.base.to_le_bytes());
        h.extend_from_slice(&e.len.to_le_bytes());
        h.extend_from_slice(&e.crc.to_le_bytes());
    }
    let crc = crc32c::crc32c(&h[8..]);
    h[4..8].copy_from_slice(&crc.to_le_bytes());
    Job { place, way, len, time, run, cells, head: h, changes, places }
}

impl Job {
    /// Puts the group together as it goes to the disk, in this memory if there is some.
    pub fn write(self, memory: Option<Buf>) -> Write {
        let mut buf = memory.unwrap_or_else(|| Buf::new(self.len));
        buf[..self.head.len()].copy_from_slice(&self.head);
        let mut end = self.head.len();
        for (e, b) in self.placed() {
            let to = &mut buf[end..end + b.len()];
            to.copy_from_slice(b);
            // The first offset and the leader epoch are not part of the producer's checksum: they are for the server to fill in.
            if e.kind == BATCH {
                to[..8].copy_from_slice(&e.base.to_be_bytes());
                to[12..16].fill(0);
            }
            end += b.len();
        }
        buf[end..].fill(0);
        let (buf, mut end) = (Arc::new(buf), self.head.len());
        let part = |(e, b): &(Entry, Bytes)| {
            let at = end;
            end += b.len();
            (*e, at as u32, Bytes::new(&buf, at, b.len()))
        };
        let parts: Vec<_> = self.placed().map(part).collect();
        // A thread makes its changes in the order of their numbers.
        let mut order = vec![0; parts.len()];
        self.places.iter().zip(0..).for_each(|((_, i), place)| order[*i as usize] = place);
        let group = Kept::new(self.place, self.len, self.time, self.run, parts, order, self.cells);
        Write { place: self.place, way: self.way, bytes: Bytes::new(&buf, 0, buf.len()), group: Some(group) }
    }

    /// The changes as they lie on the disk.
    fn placed(&self) -> impl Iterator<Item = &(Entry, Bytes)> {
        self.places.iter().map(|p| &self.changes[p.1 as usize])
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
        number: u64_at(group, at + 8),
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
        // The chunks of one run. Its first one may say where it began.
        let begins = |c: &[Kept]| c.first().map_or(Ok(None), Kept::begins);
        if let Some([run, before]) = begins(&chunks.peek().unwrap().1)? {
            if before != mark {
                return if run.is_sure() { Err(Malformed) } else { Ok(all) };
            }
            mark = run;
        }
        let mut own = vec![chunks.next().unwrap()];
        let (mut limit, mut sure) = (vec![u64::MAX; mark.counts.len()], true);
        while let Some(c) = chunks.peek() {
            if let Some([run, before]) = begins(&c.1)? {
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
            all.push(Old { chunk, groups, order, mark: mark.clone() });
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

/// The first group of a run. It has to be on disk before anything else is written.
pub fn begin(chunk: u64, time: i64, run: &Mark, before: &Mark) -> Job {
    let mut w = Writer::default();
    w.u32(run.counts.len() as u32);
    w.u64(run.span);
    w.u64(before.run);
    w.u64(before.span);
    w.list(Some(&before.counts), true, |w, n| w.u64(*n));
    let mut group = Group { chunk, ..Default::default() };
    let (len, crc) = (w.buf.len() as u32, crc32c::crc32c(&w.buf));
    group.add(Entry { kind: RUN, slot: 0, number: 0, base: 0, len, crc }, w.buf[..].into());
    close(run.run, run.counts.len() as u64, time, (Place { chunk, pos: 0 }, Way::Wait), group)
}

fn beginning(run: u64, b: &[u8]) -> Result<[Mark; 2], Malformed> {
    let mut r = Reader::new(b);
    let (cells, span) = (r.u32()?, r.u64()?);
    let before = Mark { run: r.u64()?, span: r.u64()?, counts: r.list(true, |r| r.u64())? };
    if cells == 0 || cells > 1 << 16 {
        return Err(Malformed);
    }
    Ok([Mark { run, span, counts: vec![0; cells as usize] }, before])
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
    /// Writes on their way at the same time, and their bytes. Small ones use only half of them, because they gain more from being gathered.
    pub flights: usize,
    pub flying: u64,
    /// Most bytes in one write, unless a single batch is larger.
    pub write: usize,
    /// No write starts further than this behind the oldest one that is on its way in the same file. So a start knows where to stop looking.
    /// `u64::MAX` if the system brings writes to the disk whenever it likes, and in any order.
    pub span: u64,
    /// Groups stay in memory up to this many bytes once they are in a segment, for consumers that are a little behind.
    pub cache: u64,
    pub cells: u32,
}

/// Which ways into the file of a chunk are open. A write that its group waits for is always possible.
#[derive(Debug, Clone, Copy, Default)]
pub struct Open {
    pub send: bool,
    pub put: bool,
}

/// What the journal and whoever looks after the disk tell each other.
#[derive(Default)]
pub struct Signs {
    /// Chunks wait to become segments, so work in the background has to be done soon.
    pub hurry: AtomicBool,
    /// The last chunk went into its segment as a whole. If the next ones do so too, whatever reaches the disk with them gets there twice.
    pub twice: AtomicBool,
    /// Chunks whose file is there.
    pub files: Mutex<BTreeMap<u64, Open>>,
}

/// The state of one cell at the end of a chunk.
pub struct End {
    pub cell: u32,
    /// It has not changed since the first of these.
    pub chunks: Range<u64>,
    pub count: u64,
    pub state: Arc<Snapshot>,
}

/// A write that is not over, or whose group does not count yet. Either can come first.
#[derive(Clone, Copy, PartialEq)]
struct Begun {
    pos: u64,
    len: u64,
    way: Way,
    over: bool,
    counts: bool,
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
    ends: Vec<Option<(u64, Arc<Snapshot>)>>,
    /// The cells were asked for their ends, and somebody makes a segment out of it.
    asked: bool,
    settling: bool,
}

impl Chunk {
    /// All its groups count, and none of its writes is on its way.
    fn is_complete(&self) -> bool {
        self.hands + self.waiting == 0 && self.writes.is_empty()
    }
}

struct State {
    /// The chunk for new groups, and how many bytes the others have there.
    chunk: u64,
    used: u64,
    /// Those that are not in a segment yet. The first one comes right after the last segment.
    chunks: VecDeque<Chunk>,
    segment: u64,
    /// Chunks of earlier runs, for the settler.
    old: Vec<Settle>,
    /// In the order of their chunks.
    queue: VecDeque<Group>,
    /// Writes that are on their way, and their bytes.
    flights: usize,
    flying: u64,
    /// Bytes for which groups got a place in the memory of a file, those that are there, how many it may be before the system holds up somebody,
    /// and up to how many there is plenty of room. All of them count from the start of the run.
    put: u64,
    there: u64,
    most: u64,
    plenty: u64,
    /// Bytes of all groups that got a place, and up to how many it may be now as long as there is room for them. Without this limit they would use
    /// that up at once, and then come in jumps. A group had to wait because of it.
    gone: u64,
    pace: u64,
    short: bool,
    /// Bytes that were sent and have reached the disk.
    landed: u64,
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
    /// Groups up to this one do not have to stay in memory.
    forget: AtomicU64,
}

/// What the settler has to do next.
pub enum Next {
    Nothing,
    /// A chunk is complete, but these cells have not said yet what their state after it is.
    Ask(u64, Vec<u32>),
    Settle(Vec<Settle>),
}

impl Journal {
    /// Goes on in the first chunk after `segment` and what earlier runs have left.
    pub fn new(shape: Shape, run: u64, segment: u64, signs: Arc<Signs>) -> Journal {
        let state = State {
            chunk: segment,
            used: 0,
            chunks: VecDeque::new(),
            segment,
            old: Vec::new(),
            queue: VecDeque::new(),
            flights: 0,
            flying: 0,
            put: 0,
            there: 0,
            most: 0,
            gone: 0,
            pace: u64::MAX,
            short: false,
            landed: 0,
            plenty: 0,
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
        s.old.push(Settle { chunk, groups, snapshot, mark });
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

    fn turn(&self, s: &mut State) {
        (s.chunk, s.used) = (s.chunk + 1, 0);
        s.chunks.push_back(Chunk { ends: vec![None; self.shape.cells as usize], ..Default::default() });
        self.changed(s);
    }

    /// A chunk may be complete now.
    fn changed(&self, s: &State) {
        self.signs.hurry.store(s.chunk - s.segment > self.shape.chunks / 2, Relaxed);
        let mut before = s.chunks.iter().take((s.chunk - s.segment - 1) as usize);
        if s.settlers > 0 && before.find(|c| !c.settling).is_some_and(Chunk::is_complete) {
            self.complete.notify_all();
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
        let (chunk, size, payload) = (group.chunk, group.size(), group.payload);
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
        self.queued.fetch_add(payload, Relaxed);
        if chunk == s.chunk {
            s.used += size as u64;
            // The groups that are still in somebody's hand should fit in too: a file that has to grow is slower.
            if s.used >= self.shape.chunk / 16 * 15 {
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
        s.gone += len;
        if way == Way::Put {
            s.put += len;
        } else {
            (s.flights, s.flying) = (s.flights + 1, s.flying + len);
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
        c.writes.push(Begun { pos: place.pos, len, way, over: false, counts: false });
        drop(s);
        self.queued.fetch_sub(group.payload, Relaxed);
        Some(close(self.run, self.shape.cells as u64, time, (place, way), group))
    }

    /// Whether a write could start now.
    pub fn has_job(&self) -> bool {
        self.queued() > 0 && self.place(&mut self.state()).is_some()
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
        let open = *self.signs.files.lock().unwrap().get(&chunk)?;
        let (room, plenty) = (s.put + size <= s.most, s.put + size <= s.plenty);
        // On any way: what goes around the memory takes the disk away from what is in it.
        if s.gone + size > s.pace {
            if !std::mem::replace(&mut s.short, true) {
                self.begun.notify_one();
            }
            return None;
        }
        let c = s.of(chunk);
        let behind = c.end + if c.row > 0 && c.row + size > ROW { BLOCK as u64 } else { 0 };
        let put =
            (open.put && room && behind + size <= shape.chunk).then_some((Place { chunk, pos: behind }, Way::Put));
        if plenty && put.is_some() {
            return put;
        }
        // The chunk may be gone before the system has written it, but not before a write that was sent.
        if put.is_some() && self.signs.twice.load(Relaxed) {
            return put;
        }
        let most = if small { shape.flights.div_ceil(2) } else { shape.flights };
        if flights < most && flying < shape.flying {
            let near = c.writes.first().is_none_or(|w| c.end <= w.pos.saturating_add(shape.span));
            // A write that was sent can still fail if it needs space that its file has not got.
            let way = if open.send && c.end + size <= shape.chunk { Way::Send } else { Way::Wait };
            return near.then_some((Place { chunk, pos: c.end }, way));
        }
        // The disk is behind. This group does not have to wait for it as long as the system has memory for it.
        put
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

    /// Bytes that were put into files so far, and those that were sent and have reached the disk.
    pub fn done_so_far(&self) -> (u64, u64) {
        let s = self.state();
        (s.there, s.landed)
    }

    /// As long as the system has room, groups with so many more bytes can go, but never more than `burst` at once: whoever was slower has saved up
    /// nothing. Without a number they are free to go. True if one can go now.
    pub fn pace(&self, more: Option<u64>, burst: u64) -> bool {
        let mut s = self.state();
        let next = s.queue.front().map_or(0, |g| g.size() as u64);
        let before = if s.pace == u64::MAX { s.gone } else { s.pace.max(s.gone) };
        s.pace = more.map_or(u64::MAX, |m| before.saturating_add(m).min(s.gone.saturating_add(burst.max(next))));
        s.short = false;
        self.place(&mut s).is_some()
    }

    /// Waits for this long, or until a group has to wait for `pace`. True in that case.
    pub fn is_short_within(&self, time: Duration) -> bool {
        let s = self.state();
        self.begun.wait_timeout_while(s, time, |s| !s.short).unwrap().0.short
    }

    /// After the first `there` bytes, the system takes so many more before it holds up somebody, and so many if everything was on the disk. True if
    /// a group can go now.
    pub fn allow(&self, there: u64, (room, all): (u64, u64)) -> bool {
        let mut s = self.state();
        (s.most, s.plenty) = (there + room, there + room.saturating_sub(all / RESERVE));
        self.place(&mut s).is_some()
    }

    /// The system has a write and will carry it out, whatever happens to this program. That is enough for its group, if writes do not wait for the
    /// disk.
    pub fn sent(&self, group: Kept) -> Arc<Kept> {
        let mut s = self.state();
        self.find(&mut s, group.place, |w| w.counts = true);
        let group = self.keep(&mut s, group);
        self.changed(&s);
        group
    }

    /// A write is over, and its group counts since it was sent.
    pub fn landed(&self, place: Place) {
        let mut s = self.state();
        self.find(&mut s, place, |w| w.over = true);
        self.changed(&s);
    }

    /// A write is over, and from now on its group counts.
    pub fn done(&self, group: Kept) -> Arc<Kept> {
        let mut s = self.state();
        self.find(&mut s, group.place, |w| (w.over, w.counts) = (true, true));
        let group = self.keep(&mut s, group);
        self.changed(&s);
        group
    }

    /// Something happens to a write.
    fn find(&self, s: &mut State, place: Place, change: impl FnOnce(&mut Begun)) {
        let writes = &mut s.of(place.chunk).writes;
        let i = writes.iter().position(|w| w.pos == place.pos).unwrap();
        let before = writes[i];
        change(&mut writes[i]);
        let after = writes[i];
        if after.over && after.counts {
            writes.remove(i);
        }
        if after.over && !before.over {
            if after.way == Way::Put {
                s.there += after.len;
            } else {
                s.flights -= 1;
                s.flying -= after.len;
                s.landed += after.len;
            }
        }
    }

    /// A cell says what its state was at the end of some chunks.
    pub fn end(&self, end: End) {
        let mut s = self.state();
        for chunk in end.chunks {
            s.of(chunk).ends[end.cell as usize] = Some((end.count, end.state.clone()));
        }
        self.changed(&s);
    }

    /// Which chunks can become segments now, or what is missing for that.
    pub fn settle(&self) -> Next {
        self.settling(&mut self.state())
    }

    /// Waits until there is something for the settler to do.
    pub fn next_settle(&self) -> Next {
        let mut s = self.state();
        loop {
            match self.settling(&mut s) {
                Next::Nothing => {
                    s.settlers += 1;
                    s = self.complete.wait(s).unwrap();
                    s.settlers -= 1;
                }
                next => return next,
            }
        }
    }

    fn settling(&self, s: &mut State) -> Next {
        let (mut ready, mut asked) = (std::mem::take(&mut s.old), None);
        for (i, chunk) in (s.segment + 1..s.chunk).enumerate() {
            let c = &mut s.chunks[i];
            if c.settling {
                continue;
            }
            if !c.is_complete() {
                break;
            }
            let missing: Vec<u32> = (0..).zip(&c.ends).filter(|e| e.1.is_none()).map(|e| e.0).collect();
            if !missing.is_empty() {
                asked = (!std::mem::replace(&mut c.asked, true)).then_some(Next::Ask(chunk, missing));
                break;
            }
            c.settling = true;
            let ends: Vec<_> = c.ends.drain(..).flatten().collect();
            let mark = Mark { run: self.run, span: self.shape.span, counts: ends.iter().map(|e| e.0).collect() };
            let snapshot = together(ends.into_iter().map(|e| e.1));
            ready.push(Settle { chunk, groups: std::mem::take(&mut c.written), snapshot, mark });
        }
        if ready.is_empty() { asked.unwrap_or(Next::Nothing) } else { Next::Settle(ready) }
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

    /// Fails if parts of the state do not fit together. For tests.
    #[doc(hidden)]
    pub fn audit(&self) {
        let s = self.state();
        assert_eq!(s.cached, s.memory.iter().map(|m| m.1).sum::<u64>(), "the bytes in memory");
        assert_eq!(self.queued(), s.queue.iter().map(|g| g.payload).sum::<usize>(), "the bytes that wait");
        assert_eq!(s.chunks.iter().map(|c| c.waiting as usize).sum::<usize>(), s.queue.len(), "the groups that wait");
        let writes = s.chunks.iter().flat_map(|c| &c.writes).filter(|w| !w.over);
        let (put, flying): (Vec<&Begun>, Vec<_>) = writes.partition(|w| w.way == Way::Put);
        assert_eq!(
            (flying.len(), flying.iter().map(|w| w.len).sum()),
            (s.flights, s.flying),
            "the writes on their way"
        );
        assert_eq!(put.iter().map(|w| w.len).sum::<u64>(), s.put - s.there, "the bytes on their way into files");
        assert!(s.queue.iter().is_sorted_by_key(|g| g.chunk), "a group waits behind one of a later chunk");
    }
}

impl State {
    fn of(&mut self, chunk: u64) -> &mut Chunk {
        &mut self.chunks[(chunk - self.segment - 1) as usize]
    }
}

/// The state of all cells as one.
fn together(all: impl Iterator<Item = Arc<Snapshot>>) -> Snapshot {
    let mut sum = Snapshot::default();
    for s in all {
        sum.table.extend_from_slice(&s.table);
        sum.changes.extend_from_slice(&s.changes);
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{core::Settings, protocol::batch};

    const RUN_1: u64 = 0x1234_5678_9abc;

    fn change(cell: u64, number: u64, b: Vec<u8>) -> (Entry, Bytes) {
        let (len, crc) = (b.len() as u32, crc32c::crc32c(&b));
        (Entry { kind: CHANGE, slot: cell, number, base: 0, len, crc }, b[..].into())
    }

    fn records(slot: u64, number: u64, base: i64, value: &[u8]) -> (Entry, Bytes) {
        let b = batch::build(&[(1, b"key", value)], -1, -1, -1);
        let (len, crc) = (b.len() as u32, batch::Batch::check(&b).unwrap().crc);
        (Entry { kind: BATCH, slot, number, base, len, crc }, b[..].into())
    }

    fn at(chunk: u64, pos: usize) -> Place {
        Place { chunk, pos: pos as u64 }
    }

    /// The bytes of a group on disk.
    fn written(run: u64, cells: u64, place: Place, changes: Vec<(Entry, Bytes)>) -> Vec<u8> {
        let mut group = Group { chunk: place.chunk, ..Default::default() };
        changes.into_iter().for_each(|c| group.add(c.0, c.1));
        close(run, cells, 5, (place, Way::Wait), group).write(None).bytes.to_vec()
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
        let first = begin(1, 0, &run, &Mark::default()).write(None).group.unwrap();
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

    /// Room for 1024 blocks and for two writes at a time. The first block has the beginning of the run.
    fn memory_first() -> Arc<Journal> {
        let shape = Settings { durable: false, chunk: 8 << 20, ..Default::default() }.shape();
        let journal = Arc::new(Journal::new(Shape { flights: 2, ..shape }, RUN_1, 0, Arc::default()));
        journal.signs.files.lock().unwrap().insert(1, Open { send: true, put: true });
        let run = Mark { run: RUN_1, span: shape.span, counts: vec![0] };
        journal.start(begin(1, 0, &run, &Mark::default()).write(None).group.unwrap());
        journal
    }

    /// Hands in groups of so many blocks, one after the other, and takes one each time if it can go.
    fn groups(journal: &Arc<Journal>, blocks: usize) -> impl FnMut(u64) -> Option<Job> {
        let (journal, mut hand, len) = (journal.clone(), Hand::new(journal.clone()), blocks * BLOCK - HEAD - ENTRY);
        move |number| {
            let (e, b) = change(0, number, vec![1; len]);
            hand.group(len, 1).add(e, b);
            hand.submit();
            journal.take(0)
        }
    }

    #[test]
    fn a_group_goes_wherever_it_does_not_have_to_wait() {
        let journal = memory_first();
        let mut next = groups(&journal, 75);
        let seen = |j: Option<Job>| j.map(|j| (j.way, j.place.pos / BLOCK as u64));
        let first = next(1).unwrap();
        assert_eq!((first.way, first.place.pos, first.len), (Way::Send, BLOCK as u64, 75 * BLOCK));
        assert_eq!(seen(next(2)), Some((Way::Send, 76)));
        assert_eq!(seen(next(3)), None, "nobody has said how much room there is");
        assert!(journal.was_busy() && !journal.was_busy());
        // Nearly all the room there is was used.
        let allow = |there, bytes| journal.allow(there, (bytes, u64::MAX));
        assert!(!allow(0, 74 * BLOCK as u64) && allow(0, 7 * 75 * BLOCK as u64));
        assert_eq!(seen(journal.take(0)), Some((Way::Put, 151)));
        assert_eq!([seen(next(4)), seen(next(5))], [Some((Way::Put, 226)), Some((Way::Put, 301))]);
        assert_eq!(seen(next(6)), Some((Way::Put, 377)), "a block stays empty after about a megabyte");
        // One of the writes is over. The next group goes the same way, and begins a new row.
        journal.done(first.write(None).group.unwrap());
        let seventh = next(7).unwrap();
        assert_eq!((seventh.way, seventh.place.pos), (Way::Send, 452 * BLOCK as u64));
        assert_eq!([seen(next(8)), seen(next(9))], [Some((Way::Put, 527)), Some((Way::Put, 602))]);
        assert_eq!([seen(next(10)), seen(next(11))], [Some((Way::Put, 677)), None], "there was room for seven");
        // What is there after a look counts, and what is on its way counts as if the system did not know it yet.
        assert_eq!(journal.done_so_far(), (0, 75 * BLOCK as u64));
        assert!(!allow(0, 8 * 75 * BLOCK as u64 - 1) && allow(1, 8 * 75 * BLOCK as u64 - 1));
        // With plenty of room a group goes into memory although a write could start.
        journal.done(seventh.write(None).group.unwrap());
        assert!(journal.allow(0, (9 * 75 * BLOCK as u64, 0)));
        assert_eq!(seen(journal.take(0)), Some((Way::Put, 753)));
        assert_eq!(seen(next(12)), Some((Way::Put, 828)));
        assert_eq!(seen(next(13)), Some((Way::Send, 903)), "the memory has no room any more");
        journal.audit();
    }

    #[test]
    fn groups_go_with_their_share_of_the_room() {
        let (journal, size) = (memory_first(), 10 * BLOCK as u64);
        let mut next = groups(&journal, 10);
        let way = |j: Option<Job>| j.map(|j| j.way);
        journal.allow(0, (u64::MAX / 2, u64::MAX / 2));
        assert_eq!(way(next(1)), Some(Way::Put), "there is no limit yet");
        assert!(!journal.pace(Some(size - 1), size) && !journal.is_short_within(Duration::ZERO));
        assert_eq!(way(next(2)), None);
        assert!(journal.is_short_within(Duration::MAX), "it would go faster if it could");
        assert!(journal.pace(Some(1), size) && !journal.is_short_within(Duration::ZERO));
        assert_eq!(way(journal.take(0)), Some(Way::Put));
        // What nobody has used does not add up.
        (0..9).for_each(|_| assert!(!journal.pace(Some(size), size)));
        assert_eq!([way(next(3)), way(next(4))], [Some(Way::Put), None]);
        // A group can be larger than what may go at once.
        assert!(!journal.pace(Some(size - 1), 1) && journal.pace(Some(1), 1));
        assert_eq!([way(journal.take(0)), way(next(5))], [Some(Way::Put), None]);
        // Without room the group goes around the memory, but it needs its share as well.
        assert!(!journal.allow(0, (0, 0)) && journal.pace(Some(size), size));
        assert_eq!([way(journal.take(0)), way(next(6))], [Some(Way::Send), None]);
        journal.allow(0, (u64::MAX / 2, u64::MAX / 2));
        assert_eq!(way(journal.take(0)), None);
        assert!(journal.pace(None, 0));
        assert_eq!([way(journal.take(0)), way(next(7))], [Some(Way::Put); 2]);
        journal.audit();
    }

    /// A chunk with groups of these changes, each a cell and a number. The first group of a run says what came before it.
    fn chunk(number: u64, run: u64, cells: u32, before: Option<&Mark>, groups: &[&[(u64, u64)]]) -> (u64, Vec<Kept>) {
        let own = Mark { counts: vec![0; cells as usize], ..mark(run, &[]) };
        let first = before.map(|m| begin(number, 0, &own, m).write(None).group.unwrap());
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
