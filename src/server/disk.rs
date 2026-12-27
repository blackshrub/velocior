//! The files. Chunks of the journal and segments lie in one folder, and the names say what they are:
//!
//! - `12-0.chunk`, `12-1.chunk`: the lanes of chunk 12.
//! - `12.index`: chunk 12 is a segment now. Most records stay in the files of the chunk, this file has the rest.
//! - `12.segment`: the same, but with all records in this file. Those of the chunk can go.
//!
//! So a chunk turns into a segment at the moment when one small file gets its name.
//!
//! There are two promises. With the first, a write is on disk before it counts. Then a chunk is one file, and is only used once all its blocks
//! were written before. A write into fresh space would make the file system record that the space is taken now, which costs a second write and a
//! second flush each time. So a thread makes the next chunks ready ahead of time, and files that are not needed any more are used again.
//!
//! With the second promise, a write counts once the system has it, as with Kafka. It survives a crash of this program but not of the machine.
//! There are two ways to get it there:
//!
//! - Through the page cache. This only copies, and the system brings it to the disk later. Whoever reads it soon finds it in memory. But the
//!   system stops everybody who writes, often for seconds, once too much of it is not on disk yet.
//! - Around the page cache. The system takes such a write and carries it out by itself, so nobody waits for the disk here either. It costs less
//!   work, and the disk gets it at once.
//!
//! As long as little comes in, everything goes the first way. With a heavy load everything goes the second way, but only so much is on its way at
//! the same time. When the disk is slow or stands still, groups have to wait for that. Those that have waited too long take the first way then,
//! and the page cache is empty enough to hold them.
//!
//! A thread flushes behind the writes. The file `flushed` says up to which segment everything is on disk, and a start checks what comes after it.
use super::files::{File, Files};
use crate::{
    archive::{FILE, Sink, Store},
    buf::{BLOCK, Buf, blocks},
    journal::{self, Kept, Place, Shape, Signs, Write},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
};

/// Chunks that are made ready ahead of time, and how many files wait at most for their next use.
const READY: u64 = 2;
const SPARE: usize = 8;
/// With a heavy load there are more ahead: for each one that it has used so many, up to this many in all and to this part of the free space. The
/// file system can stand still for seconds, and then nobody can make one.
const FACTOR: u64 = 4;
const MOST: u64 = 512;
const PART: u64 = 20;
/// A chunk never has more lanes than this.
const LANES: u32 = 16;
/// Files that stay open for reading.
const OPEN: usize = 512;
/// One write in the background, the pause after it, and how much may gather in the memory of the disk itself.
///
/// Written in one go, a segment keeps the disk busy for a tenth of a second or two, and the journal waits behind it. In small steps nobody
/// notices it.
const STEP: usize = 1 << 20;
const PAUSE: Duration = Duration::from_millis(8);
const FLUSH: u64 = 4 << 20;
/// A chunk that lasted at least this long leaves enough time to make the next one slowly.
const LONG: Duration = Duration::from_secs(2);
/// After a deletion the disk gets time for others. Many disks do nothing else while they give space back.
const BREAK: Duration = Duration::from_millis(20);
/// Files that are ahead without need go one by one, each after this long.
const QUIET: Duration = Duration::from_secs(1);
/// Without the promise that everything is on disk before it is confirmed: the shortest and the longest time between two flushes.
const REST: Duration = Duration::from_millis(100);
const LONG_REST: Duration = Duration::from_secs(10);
/// A write that only copies is done long before this time, unless the system holds it up because too much is not on disk yet.
const SLOW: Duration = Duration::from_millis(30);
/// If more than this waits in the page cache, the load is heavy. It is light again once a chunk lasts this long.
const HEAVY: u64 = 64 << 20;
const LIGHT: Duration = Duration::from_millis(500);
/// A group waits at least this long for the better way before it takes the other one.
const PATIENCE: Duration = Duration::from_millis(4);

/// A chunk and one of its files.
type Lane = (u64, u32);

struct Chunk {
    path: PathBuf,
    file: Arc<dyn File>,
    /// The same file for writes through the page cache, if the first one goes around it.
    cached: Option<Arc<dyn File>>,
    /// It takes direct writes. If a group counts as soon as such a write was sent, the system has to carry it out whatever happens to this
    /// program, and there has to be space for it.
    direct: bool,
    /// Writes went up to here.
    end: AtomicU64,
}

#[derive(Default)]
struct Chunks {
    /// The files of the journal, and those made ready for it.
    files: BTreeMap<Lane, Arc<Chunk>>,
    /// The last chunk that got a file for direct writes ahead of time, those for which that failed, and the one whose file is made right now.
    made: u64,
    again: BTreeSet<u64>,
    coming: Option<u64>,
    /// The first chunk of this run, if its file was not made ahead of time. Writes there take longer.
    fresh: Option<u64>,
    /// The last chunk that was written to, since when, and how long the one before it lasted.
    newest: u64,
    since: Option<Instant>,
    pace: Duration,
    /// Where the load became heavy.
    heavy: Option<u64>,
    /// Files that can be used again, those that can go, and the one with which that happens right now.
    spare: Vec<Lane>,
    waste: Vec<Lane>,
    hand: Option<Lane>,
}

/// Direct writes that are on their way, and all writes that have to be done again. The last one has the number `count`.
#[derive(Default)]
struct Flights {
    all: BTreeMap<u64, Arc<Write>>,
    count: u64,
}

/// What became of a write.
pub enum Begun {
    /// Its group counts from now on.
    Counts(Kept),
    /// It is on its way, and its group counts once it is over.
    Sent,
    /// It has to be done again: see `Disk::again`.
    Failed(u64, io::Error),
}

/// A segment that is complete, but not known to be on disk yet.
struct Closed {
    id: u64,
    index: bool,
    file: Arc<Chunk>,
    /// The files of its chunk that can go then.
    old: Vec<Lane>,
}

/// A file of a segment that is open for reading. The second number is 0 for the segment's own file, then come the lanes.
type Opened = ((u64, u32), Arc<dyn File>);

/// What the disk may not have yet, if writes do not wait for it.
#[derive(Default)]
pub struct Behind {
    /// Files of the journal. Those of older chunks go first: a start stops at the first chunk with nothing in it.
    files: BTreeMap<Lane, Arc<Chunk>>,
    /// Segments that are complete.
    segments: Vec<Closed>,
    /// Segments that nobody needs any more, and the last write that was on its way when that was clear.
    unused: Vec<(u64, u64)>,
    /// Files got a name.
    names: bool,
}

impl Behind {
    fn is_empty(&self) -> bool {
        self.files.is_empty() && self.segments.is_empty() && self.unused.is_empty() && !self.names
    }
}

/// What lies in the page cache only.
#[derive(Default)]
struct Copies {
    /// In the order they were made.
    parts: VecDeque<(Arc<Chunk>, Place, u64)>,
    bytes: u64,
    /// So many bytes the system takes before it stops whoever writes: what it says, and what showed.
    most: u64,
}

pub struct Disk {
    /// How many threads wait for space.
    pub full: AtomicUsize,
    files: Arc<dyn Files>,
    data: PathBuf,
    /// Where all chunks and segments are.
    log: PathBuf,
    /// Bytes in a chunk.
    size: u64,
    /// A write is on disk before it counts.
    pub durable: bool,
    /// Every segment up to this one is on disk for certain.
    flushed: AtomicU64,
    chunks: Mutex<Chunks>,
    changed: Condvar,
    flights: Mutex<Flights>,
    copies: Mutex<Copies>,
    copied: Condvar,
    /// What the system says that it takes, see `Copies`.
    limit: u64,
    behind: Mutex<Behind>,
    written: Condvar,
    /// Complete segments that still have to get their name.
    closed: Mutex<Vec<Closed>>,
    /// Recently read files, the last one first.
    open: Mutex<Vec<Opened>>,
    pub signs: Arc<Signs>,
}

/// What a file is, from its name.
enum Kind {
    Lane(u32),
    Index,
    Segment,
}

fn kind(path: &Path) -> Option<(u64, Kind)> {
    let (name, end) = path.file_name()?.to_str()?.split_once('.')?;
    match (end, name.split_once('-')) {
        ("chunk", Some((id, lane))) => Some((id.parse().ok()?, Kind::Lane(lane.parse().ok()?))),
        ("index", None) => Some((name.parse().ok()?, Kind::Index)),
        ("segment", None) => Some((name.parse().ok()?, Kind::Segment)),
        _ => None,
    }
}

/// Reads a lane at the start of the server. It reads ahead, because groups can be small and there can be many.
struct Reader {
    chunk: Arc<Chunk>,
    place: Place,
    size: u64,
    ahead: Buf,
    from: u64,
    have: usize,
}

impl Reader {
    /// The group at the present place, if one lies there.
    fn group(&mut self) -> io::Result<Option<Kept>> {
        let Reader { chunk, place, size, ahead, from, have } = self;
        journal::read(*place, *size, |at, out| {
            if at < *from || at + out.len() as u64 > *from + *have as u64 {
                if out.len() > ahead.len() {
                    return chunk.file.read(at, out);
                }
                *have = ((*size - at) as usize).min(ahead.len());
                *from = at;
                chunk.file.read(at, &mut ahead[..*have])?;
            }
            let start = (at - *from) as usize;
            out.copy_from_slice(&ahead[start..start + out.len()]);
            Ok(())
        })
    }

    /// All groups in the file, and where the last one ends. Any of the last writes can be missing, and others behind it are there. Whatever lies
    /// between them is skipped. Where nothing comes for `span` bytes, nothing comes any more. A run that begins here has its own span.
    fn all(mut self, span: &mut u64, found: &mut Vec<Kept>) -> io::Result<u64> {
        let mut end = 0;
        while self.place.pos < self.size && self.place.pos - end <= *span {
            match self.group()? {
                Some(group) => {
                    if let Ok(Some([run, _])) = group.begins() {
                        *span = run.span;
                    }
                    self.place.pos += group.len as u64;
                    end = self.place.pos;
                    found.push(group);
                }
                None => self.place.pos += BLOCK as u64,
            }
        }
        Ok(end)
    }
}

/// Holds the number of the last segment that is on disk for certain. Without the file all of them are.
const FLUSHED: &str = "flushed";

impl Disk {
    pub fn open(files: Arc<dyn Files>, data: &Path, shape: &Shape) -> io::Result<Disk> {
        let path = data.join(FLUSHED);
        let flushed = match files.size(&path)? {
            Some(_) => {
                let mut b = [0; 12];
                files.look(&path)?.read(0, &mut b)?;
                let (number, crc) = b.split_at(8);
                if crc32c::crc32c(number).to_le_bytes() != crc {
                    let why = format!("the file {} is damaged", path.display());
                    return Err(io::Error::new(io::ErrorKind::InvalidData, why));
                }
                u64::from_le_bytes(number.try_into().unwrap())
            }
            None => u64::MAX,
        };
        let limit = files.limit().unwrap_or(1 << 30);
        let disk = Disk {
            full: AtomicUsize::new(0),
            files,
            data: data.into(),
            log: data.join("log"),
            size: shape.chunk,
            durable: shape.durable,
            flushed: AtomicU64::new(flushed),
            chunks: Mutex::default(),
            changed: Condvar::new(),
            flights: Mutex::default(),
            copies: Mutex::new(Copies { most: limit, ..Default::default() }),
            copied: Condvar::new(),
            limit,
            behind: Mutex::default(),
            written: Condvar::new(),
            closed: Mutex::default(),
            open: Mutex::default(),
            signs: Arc::default(),
        };
        disk.signs.room.store(!disk.durable, Relaxed);
        disk.files.make_folder(&disk.log)?;
        // What an interrupted run left half written.
        for p in disk.files.list(&disk.log)?.iter().filter(|p| p.extension().is_some_and(|x| x == "new")) {
            disk.files.remove(p)?;
        }
        disk.files.sync_folder(data)?;
        Ok(disk)
    }

    fn lane(&self, lane: Lane) -> PathBuf {
        self.log.join(format!("{:020}-{}.chunk", lane.0, lane.1))
    }

    /// The segment's own file.
    fn own(&self, id: u64, index: bool) -> PathBuf {
        self.log.join(format!("{id:020}.{}", if index { "index" } else { "segment" }))
    }

    fn file_for_writes(&self, path: PathBuf, direct: bool) -> io::Result<Chunk> {
        let file = self.files.open(&path, direct)?;
        let cached = if file.direct() && !self.durable { Some(self.files.open(&path, false)?) } else { None };
        Ok(Chunk { file, cached, path, direct: false, end: AtomicU64::new(0) })
    }

    /// Finds out whether a chunk's first file takes direct writes.
    fn look(&self, mut chunk: Chunk) -> Chunk {
        chunk.direct = self.durable || chunk.file.keeps() && chunk.file.reserve(self.size).unwrap_or(false);
        chunk
    }

    // ---- The journal.

    /// Reads the journal from behind the last segment on: every chunk with all groups in it that are complete. `span` is that of the run that
    /// wrote the end of this segment.
    ///
    /// What is found may only depend on what lies there, never on the settings of today. Earlier starts have read the same, and the runs after
    /// them were built on that.
    pub fn recover(&self, segment: u64, mut span: u64) -> io::Result<Vec<(u64, Vec<Kept>)>> {
        let (mut lanes, mut indexes) = (BTreeSet::new(), BTreeSet::new());
        for path in self.files.list(&self.log)? {
            match kind(&path) {
                Some((id, Kind::Lane(lane))) => drop(lanes.insert((id, lane))),
                Some((id, Kind::Index)) => drop(indexes.insert(id)),
                _ => {}
            }
        }
        // Up to the last segment, only an index still needs the files of its chunk.
        let later = lanes.split_off(&(segment + 1, 0));
        let old: Vec<Lane> = lanes.into_iter().filter(|l| !indexes.contains(&l.0)).collect();
        let mut chunks = Chunks { newest: segment, ..Default::default() };
        for lane in later {
            chunks.files.insert(lane, Arc::new(self.file_for_writes(self.lane(lane), lane.1 == 0)?));
        }
        let mut found = Vec::new();
        for number in segment + 1..=chunks.files.keys().last().map_or(segment, |l| l.0) {
            let mut groups = Vec::new();
            for (lane, c) in chunks.files.range((number, 0)..(number + 1, 0)) {
                let (place, size) = (Place { chunk: number, lane: lane.1, pos: 0 }, c.file.size()?);
                let reader = Reader { chunk: c.clone(), place, size, ahead: Buf::new(STEP), from: 0, have: 0 };
                c.end.store(reader.all(&mut span, &mut groups)?, Relaxed);
            }
            // No write goes to a chunk before something is in the one before it, and a flush takes the older one first.
            if groups.is_empty() {
                break;
            }
            found.push((number, groups));
            chunks.newest = number;
        }
        // What an earlier run wrote may still be on its way to the disk, and from now on more is built on it.
        chunks.files.range(..(chunks.newest + 1, 0)).try_for_each(|c| c.1.file.sync())?;
        // Nothing lies behind the end of the journal. Such files are as good as new, if they have the right size and no number is missing. The
        // others cannot wait for their next use: a chunk with the same number will be made soon. Neither can those of a run that did not write
        // their blocks, if that is needed now.
        chunks.made = chunks.newest;
        let good = !self.durable || self.flushed.load(Relaxed) == u64::MAX;
        for (lane, c) in chunks.files.split_off(&(chunks.newest + 1, 0)) {
            if good && lane == (chunks.made + 1, 0) && c.file.size()? == self.size {
                chunks.made += 1;
                chunks.files.insert(lane, Arc::new(self.look(Arc::into_inner(c).unwrap())));
            } else {
                self.files.remove(&self.lane(lane))?;
            }
        }
        // Without a file from an earlier run the first writes go to one whose blocks were not written before, so that nobody has to wait for that.
        if chunks.made == chunks.newest {
            chunks.made += 1;
            chunks.fresh = self.durable.then_some(chunks.made);
            let file = self.file_for_writes(self.lane((chunks.made, 0)), true)?;
            // Even if there is no space, everybody can still read, and old records can go.
            let _ = file.file.reserve(self.size);
            chunks.files.insert((chunks.made, 0), Arc::new(self.look(file)));
        }
        let mut last = segment;
        for id in self.list()?.into_iter().filter(|id| *id > self.flushed.load(Relaxed)) {
            self.file(id, 0)?.sync()?;
            self.lanes(id)?.iter().try_for_each(|l| self.files.look(&self.lane(*l))?.sync())?;
            last = id;
        }
        self.files.sync_folder(&self.log)?;
        if self.durable {
            self.flushed.store(u64::MAX, Relaxed);
            if self.files.size(&self.data.join(FLUSHED))?.is_some() {
                self.files.remove(&self.data.join(FLUSHED))?;
                self.files.sync_folder(&self.data)?;
            }
        } else {
            self.mark(last)?;
        }
        let ready = chunks.files.range((chunks.newest + 1, 0)..).map(|(lane, c)| (lane.0, c.direct));
        self.signs.files.lock().unwrap().extend(ready);
        *self.chunks.lock().unwrap() = chunks;
        self.discard(old)?;
        Ok(found)
    }

    /// The bytes that all files of the log take.
    pub fn log_size(&self) -> io::Result<u64> {
        // Files come and go all the time.
        let sizes = self.files.list(&self.log)?.into_iter().map(|p| Ok(self.files.size(&p)?.unwrap_or(0)));
        sizes.sum()
    }

    pub fn free(&self) -> Option<u64> {
        self.files.free(&self.log)
    }

    /// The first chunk of the run, as soon as a better one is ready. There is no reason to stay in it any longer. Says it once.
    pub fn stale(&self) -> Option<u64> {
        let mut c = self.chunks.lock().unwrap();
        let made = c.made;
        c.fresh.take_if(|f| made > *f)
    }

    /// The files of the journal that belong to a segment, if it has not got all records in its own file.
    fn lanes(&self, id: u64) -> io::Result<Vec<Lane>> {
        let mut all = Vec::new();
        if self.files.size(&self.own(id, false))?.is_none() {
            for lane in (0..=LANES).map(|l| (id, l)) {
                if self.files.size(&self.lane(lane))?.is_some() {
                    all.push(lane);
                }
            }
        }
        Ok(all)
    }

    /// Files of chunks that nobody needs any more are kept for the next chunks, or can go.
    fn discard(&self, old: Vec<Lane>) -> io::Result<()> {
        for lane in old {
            let is_free = |c: &Chunks| c.hand == Some(lane) || c.spare.contains(&lane) || c.waste.contains(&lane);
            // A first file with nothing in it can go before its segment does. Until its next use it still has its name.
            if is_free(&self.chunks.lock().unwrap()) {
                continue;
            }
            let Some(size) = self.files.size(&self.lane(lane))? else { continue };
            let good = lane.1 == 0 && size >= self.size;
            // The last writes of a chunk can go beyond its end.
            if good && size > self.size {
                self.files.open(&self.lane(lane), true)?.resize(self.size)?;
            }
            let mut c = self.chunks.lock().unwrap();
            if good && c.spare.len() < SPARE.max(self.ahead(&c) as usize) {
                c.spare.push(lane);
            } else {
                c.waste.push(lane);
            }
        }
        self.changed.notify_all();
        Ok(())
    }

    /// Records that everything up to this segment is on disk.
    fn mark(&self, segment: u64) -> io::Result<()> {
        let mut b = segment.to_le_bytes().to_vec();
        b.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
        let path = self.data.join(FLUSHED);
        // So few bytes are written completely or not at all. Only the first time needs care, because the file could exist without them.
        let first = self.files.size(&path)?.is_none();
        let to = if first { path.with_extension("new") } else { path.clone() };
        let file = self.files.open(&to, false)?;
        file.write(0, &[&b], false)?;
        file.sync()?;
        if first {
            self.files.rename(&to, &path)?;
            self.files.sync_folder(&self.data)?;
        }
        self.flushed.store(segment, Relaxed);
        Ok(())
    }

    /// How many chunks after the newest one should have a file.
    fn ahead(&self, c: &Chunks) -> u64 {
        match c.heavy.map_or(0, |from| c.newest - from) * FACTOR {
            0..=READY => READY,
            many => many.min(MOST).min(self.files.free(&self.log).unwrap_or(0) / PART / self.size).max(READY),
        }
    }

    /// The load is light again, unless the page cache is still full of it.
    fn lighten(&self, c: &mut Chunks) {
        if self.copies.lock().unwrap().bytes < HEAVY / 2 {
            self.signs.heavy.store(false, Relaxed);
            c.heavy = None;
        }
    }

    /// The next chunk that needs a file.
    fn missing(&self, c: &Chunks) -> Option<u64> {
        let next = c.made.max(c.newest) + 1;
        c.again.first().copied().or_else(|| (next <= c.newest + self.ahead(c)).then_some(next))
    }

    /// Makes the file for a chunk from an old one, or a new one. If writes wait for the disk, all its blocks are written once.
    fn make(&self, number: u64, old: Option<Lane>, slowly: impl Fn() -> bool) -> io::Result<Chunk> {
        let path = self.lane((number, 0));
        if let Some(old) = old {
            self.name(&self.lane(old), &path)?;
            return Ok(self.look(self.file_for_writes(path, true)?));
        }
        let new = path.with_extension("new");
        let file = self.files.open(&new, true)?;
        file.reserve(self.size)?;
        if self.durable {
            let mut zeros = Buf::new(STEP);
            zeros.fill(0);
            for at in (0..self.size).step_by(STEP) {
                let n = (self.size - at).min(STEP as u64) as usize;
                file.write(at, &[&zeros[..n]], false)?;
                if slowly() {
                    if (at + n as u64).is_multiple_of(FLUSH) {
                        file.sync()?;
                    }
                    self.files.wait(PAUSE);
                }
            }
            file.sync()?;
        }
        self.name(&new, &path)?;
        Ok(self.look(self.file_for_writes(path, true)?))
    }

    /// Gives a file of the journal its name.
    fn name(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.files.rename(from, to)?;
        if self.durable {
            return self.files.sync_folder(&self.log);
        }
        self.behind.lock().unwrap().names = true;
        Ok(())
    }

    /// Looks after the files of the journal for as long as the server runs, and calls `made` after each new one.
    pub fn make_ready(&self, made: impl Fn()) {
        let (mut told, mut quiet, mut waits) = (false, false, 0);
        loop {
            let result = self.tend(quiet);
            let full = |e: &io::Error| matches!(e.kind(), io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded);
            let waited = std::mem::replace(&mut waits, result.as_ref().is_err_and(full).into());
            self.full.fetch_add(waits, Relaxed);
            self.full.fetch_sub(waited, Relaxed);
            match result {
                Ok(true) => {
                    (told, quiet) = (false, false);
                    made();
                }
                Ok(false) => {
                    let c = self.chunks.lock().unwrap();
                    let busy = c.heavy.is_some() || c.made > c.newest + self.ahead(&c);
                    let time = if busy { QUIET } else { Duration::MAX };
                    let nothing = |c: &mut Chunks| self.missing(c).is_none() && c.waste.is_empty();
                    quiet = self.changed.wait_timeout_while(c, time, nothing).unwrap().1.timed_out();
                }
                Err(e) => {
                    if !std::mem::replace(&mut told, true) {
                        eprintln!("No new file for the journal: {e}. Producers wait once the last one is full.");
                    }
                    thread::sleep(Duration::from_secs(1));
                }
            }
        }
    }

    /// Whether there is something to do for `tend`.
    pub fn is_untidy(&self) -> bool {
        let c = self.chunks.lock().unwrap();
        self.missing(&c).is_some() || !c.waste.is_empty()
    }

    /// Makes one more chunk ready, or deletes a file that nobody needs. After a quiet time one of those goes that are ahead without need. False if
    /// there is nothing to do.
    pub fn tend(&self, quiet: bool) -> io::Result<bool> {
        let mut c = self.chunks.lock().unwrap();
        if quiet {
            self.lighten(&mut c);
        }
        if let Some(number) = self.missing(&c) {
            let old = c.spare.pop();
            c.again.remove(&number);
            (c.made, c.coming, c.hand) = (c.made.max(number), Some(number), old);
            drop(c);
            let slowly = || {
                let c = self.chunks.lock().unwrap();
                !self.signs.hurry.load(Relaxed) && number > c.newest + 1 && c.pace > LONG
            };
            let result = self.make(number, old, slowly);
            c = self.chunks.lock().unwrap();
            (c.coming, c.hand) = (None, None);
            match result {
                Ok(chunk) => {
                    self.signs.files.lock().unwrap().insert(number, chunk.direct);
                    c.files.insert((number, 0), Arc::new(chunk));
                    return Ok(true);
                }
                Err(e) => {
                    c.again.insert(number);
                    drop(c);
                    let _ = self.files.remove(&self.lane((number, 0)).with_extension("new"));
                    self.discard(old.into_iter().collect())?;
                    c = self.chunks.lock().unwrap();
                    // Whatever nobody needs can make room for it.
                    if c.waste.is_empty() {
                        return Err(e);
                    }
                }
            }
        }
        let lane = match c.waste.pop() {
            Some(lane) => lane,
            None if quiet && c.made > c.newest + self.ahead(&c) => {
                let last = c.made;
                c.made -= 1;
                self.signs.files.lock().unwrap().remove(&last);
                if c.files.remove(&(last, 0)).is_none() {
                    return Ok(true);
                }
                (last, 0)
            }
            None => return Ok(false),
        };
        c.hand = Some(lane);
        drop(c);
        let result = self.files.remove(&self.lane(lane));
        let mut c = self.chunks.lock().unwrap();
        c.hand = None;
        if let Err(e) = result {
            c.waste.push(lane);
            return Err(e);
        }
        drop(c);
        self.files.wait(BREAK);
        Ok(true)
    }

    /// The file for a write of this length.
    fn chunk(&self, place: Place, len: u64) -> io::Result<Arc<Chunk>> {
        let lane = (place.chunk, place.lane);
        let mut c = self.chunks.lock().unwrap();
        if place.chunk > c.newest {
            c.newest = place.chunk;
            c.pace = c.since.replace(Instant::now()).map_or(Duration::ZERO, |t| t.elapsed());
            c.heavy = self.signs.heavy.load(Relaxed).then(|| c.heavy.unwrap_or(place.chunk));
            if c.pace > LIGHT {
                self.lighten(&mut c);
            }
            self.changed.notify_all();
        }
        let file = match c.files.get(&lane) {
            Some(file) => file.clone(),
            None => {
                drop(c);
                assert!(lane.1 > 0, "a write to a file that is not there");
                // Nobody else makes the same file, because such a lane has only one write at a time.
                let file = Arc::new(self.file_for_writes(self.lane(lane), false)?);
                self.chunks.lock().unwrap().files.insert(lane, file.clone());
                self.behind.lock().unwrap().names = true;
                file
            }
        };
        file.end.fetch_max(place.pos + len, Relaxed);
        Ok(file)
    }

    // ---- Writes.

    /// Begins a write. A direct one goes on by itself, and `back` says when it is over.
    pub fn begin(&self, mut write: Write) -> Begun {
        if !write.direct {
            return match self.write(&write) {
                Ok(()) => Begun::Counts(write.group.take().unwrap()),
                Err(e) => Begun::Failed(self.enter(write), e),
            };
        }
        let (at, bytes, group) = (write.place.pos, write.pieces[0].clone(), write.group.take_if(|_| !self.durable));
        let chunk = self.chunk(write.place, bytes.len() as u64);
        let number = self.enter(write);
        match (chunk.and_then(|c| c.file.clone().send(at, bytes, self.durable, number)), group) {
            (Ok(()), Some(group)) => Begun::Counts(group),
            (Ok(()), None) => Begun::Sent,
            (Err(e), None) => Begun::Failed(number, e),
            (Err(e), group) => Begun::Failed(self.enter(Write { group, ..self.leave(number) }), e),
        }
    }

    fn enter(&self, write: Write) -> u64 {
        let mut f = self.flights.lock().unwrap();
        f.count += 1;
        let number = f.count;
        f.all.insert(number, Arc::new(write));
        number
    }

    fn leave(&self, number: u64) -> Write {
        Arc::into_inner(self.flights.lock().unwrap().all.remove(&number).unwrap()).unwrap()
    }

    /// Waits until some direct writes are over. Those that have failed have to be done again.
    pub fn back(&self) -> Vec<Result<Write, u64>> {
        let over = |(number, result): (u64, io::Result<()>)| {
            result.map_err(|_| number)?;
            let place = self.flights.lock().unwrap().all[&number].place;
            let chunk = self.chunks.lock().unwrap().files[&(place.chunk, place.lane)].clone();
            self.wrote(place, chunk);
            Ok(self.leave(number))
        };
        self.files.back().into_iter().map(over).collect()
    }

    /// Does a write once more that has failed.
    pub fn again(&self, number: u64) -> io::Result<Write> {
        let write = self.flights.lock().unwrap().all[&number].clone();
        self.write(&write)?;
        drop(write);
        Ok(self.leave(number))
    }

    /// Carries out a write from beginning to end.
    pub fn write(&self, write: &Write) -> io::Result<()> {
        let (place, pieces) = (write.place, write.pieces.iter().map(|p| &p[..]).collect::<Vec<_>>());
        let len = pieces.iter().map(|p| p.len() as u64).sum::<u64>();
        let chunk = self.chunk(place, len)?;
        if write.direct {
            chunk.file.write(place.pos, &pieces, self.durable)?;
            self.wrote(place, chunk);
            return Ok(());
        }
        let begin = Instant::now();
        chunk.cached.as_ref().unwrap_or(&chunk.file).write(place.pos, &pieces, false)?;
        let slow = begin.elapsed() > SLOW;
        let mut c = self.copies.lock().unwrap();
        c.bytes += len;
        if slow {
            c.most = (c.bytes / 4 * 3).max(HEAVY.min(self.limit));
        }
        if c.bytes > HEAVY.min(self.limit / 2) {
            self.signs.heavy.store(true, Relaxed);
        }
        self.signs.room.store(c.bytes < c.most, Relaxed);
        c.parts.push_back((chunk.clone(), place, len));
        if c.parts.len() == 1 {
            self.copied.notify_one();
        }
        drop(c);
        self.wrote(place, chunk);
        Ok(())
    }

    /// The next flush has to take this file, if writes do not wait for the disk.
    fn wrote(&self, place: Place, chunk: Arc<Chunk>) {
        if !self.durable {
            let mut b = self.behind.lock().unwrap();
            b.files.insert((place.chunk, place.lane), chunk);
            self.written.notify_one();
        }
    }

    /// How long a group waits for the better way now before it takes the other one. The less room there is in the page cache, the more of it is
    /// kept for worse times.
    pub fn patience(&self) -> Duration {
        let c = self.copies.lock().unwrap();
        let full = c.bytes.min(c.most) as f64 / c.most as f64;
        PATIENCE.mul_f64((1.0 + full) / (1.0 - full).max(1e-3))
    }

    /// Has the system bring to the disk what was copied, for as long as the server runs, and calls `room` when it takes more again.
    pub fn hand_over(&self, room: impl Fn()) {
        loop {
            drop(self.copied.wait_while(self.copies.lock().unwrap(), |c| c.parts.is_empty()).unwrap());
            let before = self.signs.room.load(Relaxed);
            let bytes = self.hand_over_some();
            if !before && self.signs.room.load(Relaxed) {
                room();
            }
            if bytes < HEAVY / 8 {
                thread::sleep(REST);
            }
        }
    }

    /// Has the system bring some of what was copied to the disk. Returns how many bytes that were.
    pub fn hand_over_some(&self) -> u64 {
        // Not everything at once, so that others can go on writing in the meantime.
        let (mut parts, mut bytes) = (Vec::new(), 0);
        let mut c = self.copies.lock().unwrap();
        let most = c.most / 16;
        while let Some(p) = c.parts.pop_front_if(|p| bytes == 0 || bytes + p.2 <= most) {
            bytes += p.2;
            parts.push(p);
        }
        drop(c);
        // First all writes begin, so that the disk has as much as possible to do at the same time.
        parts.iter().for_each(|(chunk, place, len)| chunk.file.hand_over(place.pos, *len, false));
        parts.iter().for_each(|(chunk, place, len)| chunk.file.hand_over(place.pos, *len, true));
        let mut c = self.copies.lock().unwrap();
        c.bytes -= bytes;
        // Bit by bit it tries whether the system takes more by now.
        c.most = (c.most + c.most / 16).min(self.limit);
        self.signs.room.store(c.bytes < c.most, Relaxed);
        bytes
    }

    /// Flushes behind the writes for as long as the server runs. Only for those that do not wait for the disk.
    pub fn flush(&self) -> io::Result<()> {
        let (mut taken, mut told) = (Behind::default(), false);
        loop {
            if taken.is_empty() {
                drop(self.written.wait_while(self.behind.lock().unwrap(), |b| b.is_empty()).unwrap());
            }
            let begin = Instant::now();
            match self.flush_now(&mut taken) {
                Err(e) if e.kind() == io::ErrorKind::StorageFull => {
                    if !std::mem::replace(&mut told, true) {
                        eprintln!("The disk is full, so the last records are only safe while the system runs.");
                    }
                }
                result => {
                    result?;
                    told = false;
                }
            }
            // It takes a tenth of the time at most.
            thread::sleep((begin.elapsed() * 9).clamp(REST, LONG_REST));
        }
    }

    /// Makes certain that everything is on disk that was written before. What is left if this fails stays in `taken`.
    pub fn flush_now(&self, taken: &mut Behind) -> io::Result<()> {
        // All writes before this one are over.
        let first = {
            let f = self.flights.lock().unwrap();
            f.all.keys().next().copied().unwrap_or(f.count + 1)
        };
        {
            let mut b = self.behind.lock().unwrap();
            taken.files.append(&mut b.files);
            taken.segments.append(&mut b.segments);
            taken.unused.append(&mut b.unused);
            taken.names |= std::mem::take(&mut b.names);
        }
        while let Some(f) = taken.files.first_entry() {
            f.get().file.sync()?;
            f.remove();
        }
        taken.segments.iter().try_for_each(|s| s.file.file.sync())?;
        if taken.names {
            self.files.sync_folder(&self.log)?;
            taken.names = false;
        }
        if let Some(last) = taken.segments.last() {
            self.mark(last.id)?;
            self.discard(taken.segments.drain(..).flat_map(|s| s.old).collect())?;
        }
        // The journal says that nobody needs them, but after a power cut that could be missing while it is not on the disk.
        let unused: Vec<u64> = taken.unused.iter().filter(|u| u.1 < first).map(|u| u.0).collect();
        self.delete(&unused)?;
        taken.unused.retain(|u| u.1 >= first);
        Ok(())
    }

    // ---- Segments.

    /// Deletes segments. The files of their chunks are kept for others.
    fn delete(&self, ids: &[u64]) -> io::Result<()> {
        let mut lanes = Vec::new();
        for id in ids {
            lanes.extend(self.lanes(*id)?);
            for own in [self.own(*id, false), self.own(*id, true)] {
                if self.files.size(&own)?.is_some() {
                    self.files.remove(&own)?;
                }
            }
        }
        if lanes.is_empty() {
            return Ok(());
        }
        // The index has to be gone for good before anything new is written to the files it points to.
        self.files.sync_folder(&self.log)?;
        self.discard(lanes)
    }

    /// A file of a segment, for reading.
    fn file(&self, id: u64, which: u32) -> io::Result<Arc<dyn File>> {
        let known = {
            let mut open = self.open.lock().unwrap();
            open.iter().position(|o| o.0 == (id, which)).map(|i| open.remove(i).1)
        };
        let f = match known {
            Some(f) => f,
            None if which > 0 => self.files.look(&self.lane((id, which - 1)))?,
            None => self.files.look(&self.own(id, false)).or_else(|_| self.files.look(&self.own(id, true)))?,
        };
        let mut open = self.open.lock().unwrap();
        open.retain(|o| o.0 != (id, which));
        open.insert(0, ((id, which), f.clone()));
        open.truncate(OPEN);
        Ok(f)
    }
}

impl Store for Disk {
    fn list(&self) -> io::Result<Vec<u64>> {
        let files = self.files.list(&self.log)?;
        let own = files.iter().filter_map(|p| kind(p)).filter(|k| !matches!(k.1, Kind::Lane(_)));
        let mut all: Vec<u64> = own.map(|k| k.0).collect();
        all.sort_unstable();
        Ok(all)
    }

    fn create(&self, id: u64, index: bool, size: u64) -> io::Result<Box<dyn Sink + '_>> {
        // An earlier try may have stopped after this segment, because the disk was full.
        self.closed.lock().unwrap().retain(|c| c.id != id);
        let file = self.file_for_writes(self.own(id, index).with_extension("new"), self.durable)?;
        if self.durable {
            // If it does not work, the writes still can.
            let _ = file.file.reserve(size);
        }
        Ok(Box::new(Growing { disk: self, file: Arc::new(file), id, index, buf: Buf::new(STEP), have: 0, at: 0 }))
    }

    fn commit(&self, ids: &[u64]) -> io::Result<()> {
        let mut closed = std::mem::take(&mut *self.closed.lock().unwrap());
        if self.durable {
            self.files.sync(&closed.iter().map(|c| &*c.file.file).collect::<Vec<_>>())?;
        }
        // A file that comes only now would stay without an owner.
        while self.chunks.lock().unwrap().coming.is_some_and(|n| ids.contains(&n)) {
            self.wait();
        }
        for c in closed.iter().filter(|c| c.index && !self.durable && ids.contains(&c.id)) {
            let file = self.chunks.lock().unwrap().files.get(&(c.id, 0)).cloned();
            // The rest would stay empty for as long as the segment exists.
            if let Some((end @ 1.., f)) = file.map(|f| (f.end.load(Relaxed), f))
                && end < self.size / 4 * 3
            {
                f.file.resize(end)?;
            }
        }
        for c in &closed {
            self.files.rename(&c.file.path, &self.own(c.id, c.index))?;
        }
        if self.durable {
            self.files.sync_folder(&self.log)?;
        }
        let mut chunks = self.chunks.lock().unwrap();
        chunks.again.retain(|n| !ids.contains(n));
        self.signs.files.lock().unwrap().retain(|n, _| !ids.contains(n));
        for c in closed.iter_mut().filter(|c| ids.contains(&c.id)) {
            // A file that came too late has nothing in it.
            let files = chunks.files.extract_if((c.id, 0)..(c.id + 1, 0), |_, _| true);
            c.old = files.filter(|f| !c.index || f.1.end.load(Relaxed) == 0).map(|f| f.0).collect();
        }
        drop(chunks);
        if self.durable {
            self.discard(closed.into_iter().flat_map(|c| c.old).collect())?;
        } else {
            let mut b = self.behind.lock().unwrap();
            b.segments.extend(closed);
            b.names = true;
            self.written.notify_one();
        }
        Ok(())
    }

    fn wait(&self) {
        self.files.wait(Duration::from_millis(1))
    }

    fn flushed(&self) -> u64 {
        self.flushed.load(Relaxed)
    }

    fn revert(&self, id: u64) -> io::Result<()> {
        self.open.lock().unwrap().retain(|o| o.0.0 != id);
        self.files.remove(&self.own(id, false)).or_else(|_| self.files.remove(&self.own(id, true)))
    }

    fn chunk(&self) -> u64 {
        if self.durable { self.size } else { 0 }
    }

    fn size(&self, id: u64) -> io::Result<u64> {
        self.file(id, 0)?.size()
    }

    fn read(&self, id: u64, pos: u64, out: &mut [u8]) -> io::Result<()> {
        self.file(id, (pos >> FILE) as u32)?.read(pos & ((1 << FILE) - 1), out)
    }

    fn remove(&self, id: u64) -> io::Result<()> {
        self.open.lock().unwrap().retain(|o| o.0.0 != id);
        if self.durable {
            return self.delete(&[id]);
        }
        let last = self.flights.lock().unwrap().count;
        self.behind.lock().unwrap().unused.push((id, last));
        self.written.notify_one();
        Ok(())
    }
}

/// The segment's own file while it is being written.
struct Growing<'a> {
    disk: &'a Disk,
    file: Arc<Chunk>,
    id: u64,
    index: bool,
    buf: Buf,
    have: usize,
    at: u64,
}

impl Sink for Growing<'_> {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let n = bytes.len().min(STEP - self.have);
            self.buf[self.have..self.have + n].copy_from_slice(&bytes[..n]);
            (self.have, bytes) = (self.have + n, &bytes[n..]);
            if self.have == STEP {
                self.file.file.write(self.at, &[&self.buf], false)?;
                (self.at, self.have) = (self.at + STEP as u64, 0);
                if self.disk.durable && self.at.is_multiple_of(FLUSH) {
                    self.file.file.sync()?;
                }
                if self.disk.durable && !self.disk.signs.hurry.load(Relaxed) {
                    self.disk.files.wait(PAUSE);
                }
            }
        }
        Ok(())
    }

    fn close(mut self: Box<Self>) -> io::Result<()> {
        // Direct writes come in whole blocks. The extra zeros at the end are cut off again.
        let end = if self.file.file.direct() { blocks(self.have) } else { self.have };
        self.buf[self.have..end].fill(0);
        self.file.file.write(self.at, &[&self.buf[..end]], false)?;
        self.file.file.resize(self.at + self.have as u64)?;
        let Growing { disk, file, id, index, .. } = *self;
        disk.closed.lock().unwrap().push(Closed { id, index, file, old: Vec::new() });
        Ok(())
    }
}
