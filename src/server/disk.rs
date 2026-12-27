//! The files. Chunks of the journal and segments lie in one folder, and the names say what they are:
//!
//! - `12.chunk`: chunk 12.
//! - `12.index`: chunk 12 is a segment now. Most records stay in the file of the chunk, this one has the rest.
//! - `12.segment`: the same, but with all records in this file. The one of the chunk can go.
//!
//! So a chunk turns into a segment at the moment when one small file gets its name.
//!
//! There are two promises. With the first, a write is on disk before it counts. With the second, a group counts once the system has it, as with
//! Kafka. It survives a crash of this program but not of the machine.
//!
//! With the first one, all writes of groups go around the page cache. The system carries them out by itself.
//!
//! With the second one, a group is put together right in the memory of its file, the page cache. Consumers that come later find it there. If that is
//! nearly full, the disk is behind. Then groups go around it too, as many as the disk can take at the same time, and only the others into it. Once it
//! is full, the system stops everybody who writes, often for seconds. So it never gets there, see `room`: groups wait here before that.
//!
//! A group that counts must not find its file without space. With the first promise a chunk is even only used once all its blocks were written
//! before: a write into fresh space would make the file system record that the space is taken now, which costs a second write and a second flush
//! each time. So a thread makes the next chunks ready ahead of time, and files that are not needed any more are used again. Under a heavy load it
//! is far ahead: while the disk flushes, the file system can stand still for seconds, and then nobody can make a file.
//!
//! Where the system cannot do all that, a write goes on in a thread, and counts once it is over.
//!
//! With the second promise a thread flushes behind the writes. The file `flushed` says up to which segment everything is on disk, and a start
//! checks what comes after it.
use super::files::{File, Files};
use crate::{
    archive::{IN_CHUNK, Sink, Source, Store},
    buf::{BLOCK, Buf, Map, blocks},
    journal::{self, Job, Kept, Open, Place, Shape, Signs, Way, Write},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, Weak,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    thread,
    time::Duration,
};

/// Chunks that are made ready ahead of time, and how many files wait at most for their next use.
const READY: u64 = 2;
const SPARE: usize = 8;
/// The load is heavy as long as a chunk does not even last this long. Then there are more ahead: for each one that it has used so many, up to
/// this many in all and to this part of the free space.
const HEAVY: Duration = Duration::from_millis(500);
const FACTOR: u64 = 4;
const MOST: u64 = 512;
const PART: u64 = 20;
/// The file system may forget its maps of free space after this time.
const MAPS: Duration = Duration::from_secs(600);
/// Files that stay open for reading.
const OPEN: usize = 512;
/// One write in the background, the pause after it, and how much may gather in the memory of the disk itself.
///
/// Written in one go, a segment keeps the disk busy for a tenth of a second or two, and the journal waits behind it. In small steps nobody
/// notices it. Where writes do not wait for the disk there is no pause: the sooner the segment is there, the sooner the chunk can go.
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
/// If this part of what the system takes into its memory is used, the disk has to begin with it. The system itself waits for seconds before that,
/// or until there is so much that it holds up everybody who writes.
const EARLY: u64 = 8;
/// While chunks go into segments as a whole, a flush leaves those out that were not written to before this time. A moment later they would be
/// gone, and the disk had their records twice.
const YOUNG: Duration = Duration::from_secs(2);

struct Chunk {
    path: PathBuf,
    file: Arc<dyn File>,
    /// Groups can go there without waiting for the disk, because there is space for them and nothing else.
    open: Open,
    /// Groups went up to here.
    end: AtomicU64,
}

#[derive(Default)]
struct Chunks {
    /// The files of the journal, and those made ready for it.
    files: BTreeMap<u64, Arc<Chunk>>,
    /// The last chunk that got a file, and those for which that has failed.
    made: u64,
    again: BTreeSet<u64>,
    /// The first chunk of this run, if its file was not made ahead of time. Writes there take longer.
    fresh: Option<u64>,
    /// The last chunk that was written to, since when, and how long the one before it lasted.
    newest: u64,
    since: Option<Duration>,
    pace: Duration,
    /// Where the load became heavy.
    heavy: Option<u64>,
    /// When the file system has read its maps of free space.
    maps: Option<Duration>,
    /// Chunks that nobody needs any more, but the system still has what was in them. It would write that to the disk.
    full: Vec<u64>,
    /// Chunks whose files can be used again, those whose files can go, and the one with which that happens right now.
    spare: Vec<u64>,
    waste: Vec<u64>,
    hand: Option<u64>,
    /// Files that are in memory, because a group was put there. Some of these groups can stay long after the chunk is a segment, and until then a
    /// file cannot be used again. Whoever lets go of it last may have to wait for the file system, so that is always the thread that looks after
    /// the files.
    memory: BTreeMap<u64, Arc<Map>>,
    /// The memory of chunks before this one rests.
    warm: u64,
}

/// Writes that are on their way, and those that have to be done again. The last one has the number `count`.
#[derive(Default)]
struct Flights {
    all: BTreeMap<u64, Arc<Write>>,
    count: u64,
}

/// What became of a group.
pub enum Begun {
    /// It lies in its file.
    Over(Kept),
    /// Its write is on its way, and it counts from now on.
    Counts(Kept),
    /// Its write is on its way, and it counts once that is over.
    Sent,
    /// It has to be done again: see `Disk::again`.
    Failed(u64, io::Error),
}

/// A segment that is complete, but not known to be on disk yet.
struct Closed {
    id: u64,
    index: bool,
    path: PathBuf,
    file: Arc<dyn File>,
    /// The file of its chunk can go then.
    all: bool,
    /// When it was complete, and how many bytes of the journal it has.
    since: Duration,
    len: u64,
}

/// A file of a segment that is open for reading, and whether that is the one of its chunk.
type Opened = ((u64, bool), Arc<dyn File>);

/// What the disk may not have yet, if writes do not wait for it.
#[derive(Default)]
pub struct Behind {
    /// Files of chunks that were written to, and since when. Only the files: a chunk also has its memory, and seconds can pass before a flush.
    files: BTreeMap<u64, (Duration, Arc<dyn File>)>,
    /// Segments that are complete.
    segments: Vec<Closed>,
    /// Segments that nobody needs any more, with the last write that was on its way when that was clear, and the last chunk.
    unused: Vec<(u64, u64, u64)>,
    /// Chunks from an earlier run whose files can go, once everything else is on disk.
    old: Vec<u64>,
    /// Files got a name.
    names: bool,
    /// Chunks that a flush has taken, or that an earlier run may have flushed. What they have is not lost any more, whatever happens. So their
    /// files are needed until their segments are on disk.
    sure: BTreeSet<u64>,
    /// So long much has been waiting for the disk.
    much: Option<Duration>,
    /// The first chunk that the last flush has left out. Everything before it is on disk.
    pub left: Option<u64>,
}

impl Behind {
    fn is_empty(&self) -> bool {
        self.files.is_empty()
            && self.segments.is_empty()
            && self.unused.is_empty()
            && self.old.is_empty()
            && !self.names
    }

    /// The next segment after this one, if the disk should begin with it. Nothing will be written to its files any more.
    fn next(&self, last: u64) -> Option<&Closed> {
        self.much.and_then(|_| self.segments.iter().find(|s| s.id > last))
    }
}

/// What the disk was told to write before a flush: segments up to this one, and when it was done with that.
#[derive(Default)]
pub struct Early {
    last: u64,
    end: Duration,
}

/// How much waits for the disk, and what it does.
pub struct Load {
    /// Bytes that the system has in its memory and the disk does not have yet, and how many there may be.
    pub used: u64,
    pub most: u64,
    /// So many bytes of the journal the disk has written, and so long it took. Only while it always had more to write.
    pub done: u64,
    pub busy: Duration,
}

pub struct Disk {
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
    behind: Mutex<Behind>,
    written: Condvar,
    /// `Behind::next` has something.
    early: Condvar,
    /// See `Load`. The time in microseconds.
    done: AtomicU64,
    busy: AtomicU64,
    /// Complete segments that still have to get their name.
    closed: Mutex<Vec<Closed>>,
    /// Recently read files, the last one first, and all others that somebody still has.
    open: Mutex<Vec<Opened>>,
    /// Files of chunks that nobody needs any more. But some of their records can be on their way to a client.
    lent: Mutex<BTreeMap<u64, Weak<dyn File>>>,
    pub signs: Arc<Signs>,
}

/// What a file is, from its name.
#[derive(PartialEq)]
enum Kind {
    Chunk,
    Index,
    Segment,
}

fn kind(path: &Path) -> Option<(u64, Kind)> {
    let (number, end) = path.file_name()?.to_str()?.split_once('.')?;
    let kind = match end {
        "chunk" => Kind::Chunk,
        "index" => Kind::Index,
        "segment" => Kind::Segment,
        _ => return None,
    };
    Some((number.parse().ok()?, kind))
}

/// Reads a chunk at the start of the server. It reads ahead, because groups can be small and there can be many.
struct Reader {
    file: Arc<dyn File>,
    place: Place,
    size: u64,
    /// Everything else in the file is empty.
    parts: Vec<Range<u64>>,
    ahead: Buf,
    from: u64,
    have: usize,
}

impl Reader {
    /// The group at the present place, if one lies there.
    fn group(&mut self) -> io::Result<Option<Kept>> {
        let Reader { file, place, size, ahead, from, have, .. } = self;
        journal::read(*place, *size, |at, out| {
            if at < *from || at + out.len() as u64 > *from + *have as u64 {
                if out.len() > ahead.len() {
                    return file.read(at, out);
                }
                *have = ((*size - at) as usize).min(ahead.len());
                *from = at;
                file.read(at, &mut ahead[..*have])?;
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
                None => {
                    // A group begins with a block, and not in an empty one.
                    let after = self.place.pos + BLOCK as u64;
                    let next = self.parts.iter().find(|p| p.end > after).map_or(self.size, |p| p.start);
                    self.place.pos = after.max(next & !(BLOCK as u64 - 1));
                }
            }
        }
        Ok(end)
    }
}

/// Holds the number of the last segment that is on disk for certain. Without the file all of them are.
const FLUSHED: &str = "flushed";

impl Disk {
    pub fn open(files: Arc<dyn Files>, data: &Path, shape: &Shape) -> io::Result<Disk> {
        let flushed = match files.size(&data.join(FLUSHED))? {
            Some(_) => {
                let mut b = [0; 12];
                files.look(&data.join(FLUSHED))?.read(0, &mut b)?;
                let (number, crc) = b.split_at(8);
                if crc32c::crc32c(number).to_le_bytes() != crc {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "the file `flushed` is damaged"));
                }
                u64::from_le_bytes(number.try_into().unwrap())
            }
            None => u64::MAX,
        };
        let disk = Disk {
            files,
            data: data.into(),
            log: data.join("log"),
            size: shape.chunk,
            durable: shape.durable,
            flushed: AtomicU64::new(flushed),
            chunks: Mutex::default(),
            changed: Condvar::new(),
            flights: Mutex::default(),
            behind: Mutex::default(),
            written: Condvar::new(),
            early: Condvar::new(),
            done: AtomicU64::new(0),
            busy: AtomicU64::new(0),
            closed: Mutex::default(),
            open: Mutex::default(),
            lent: Mutex::default(),
            signs: Arc::default(),
        };
        disk.files.make_folder(&disk.log)?;
        // What an interrupted run left half written.
        for p in disk.files.list(&disk.log)?.iter().filter(|p| p.extension().is_some_and(|x| x == "new")) {
            disk.files.remove(p)?;
        }
        disk.files.sync_folder(data)?;
        Ok(disk)
    }

    fn path(&self, id: u64, kind: Kind) -> PathBuf {
        let end = match kind {
            Kind::Chunk => "chunk",
            Kind::Index => "index",
            Kind::Segment => "segment",
        };
        self.log.join(format!("{id:020}.{end}"))
    }

    fn open_chunk(&self, number: u64) -> io::Result<Chunk> {
        let path = self.path(number, Kind::Chunk);
        let (file, open) = (self.files.open(&path, true)?, Open::default());
        file.mark(true);
        Ok(Chunk { path, file, open, end: AtomicU64::new(0) })
    }

    /// Prepares a file for groups that do not wait for the disk, if the file system can do that.
    fn prepare(&self, mut chunk: Chunk) -> Chunk {
        if !self.durable && chunk.file.reserve(self.size, true).unwrap_or(false) {
            chunk.open = Open { send: chunk.file.keeps(), put: true };
        }
        chunk
    }

    // ---- The journal.

    /// Reads the journal from behind the last segment on: every chunk with all groups in it that are complete. `span` is that of the run that
    /// wrote the end of this segment. Not all of it has to count, and `go_on` wants to know how much does.
    ///
    /// What is found may only depend on what lies there, never on the settings of today. Earlier starts have read the same, and the runs after
    /// them were built on that.
    pub fn recover(&self, segment: u64, mut span: u64) -> io::Result<Vec<(u64, Vec<Kept>)>> {
        // What was not flushed is read from the memory of the system. A direct read would wait until the disk has it.
        let direct = self.flushed() == u64::MAX;
        let look = |number| {
            let path = self.path(number, Kind::Chunk);
            let Some(size) = self.files.size(&path)? else { return Ok(None) };
            self.files.settle(&path)?;
            let file = if direct { self.files.open(&path, true)? } else { self.files.look(&path)? };
            let parts = file.parts()?;
            if !direct {
                parts.iter().for_each(|p| file.expect(p));
            }
            io::Result::Ok(Some((file, size, parts)))
        };
        let (mut next, mut found) = (look(segment + 1)?, Vec::new());
        for number in segment + 1.. {
            let Some((file, size, parts)) = next else { break };
            // Meanwhile the disk can work on the one behind it.
            next = look(number + 1)?;
            let place = Place { chunk: number, pos: 0 };
            let reader = Reader { file, place, size, parts, ahead: Buf::new(STEP), from: 0, have: 0 };
            let mut groups = Vec::new();
            let end = reader.all(&mut span, &mut groups)?;
            // No write goes to a chunk before something is in the one before it.
            if groups.is_empty() {
                break;
            }
            let chunk = self.open_chunk(number)?;
            chunk.end.store(end, Relaxed);
            self.chunks.lock().unwrap().files.insert(number, Arc::new(chunk));
            found.push((number, groups));
        }
        Ok(found)
    }

    /// After `recover`: the journal ends with the chunk `last`, and the next run begins behind it.
    pub fn go_on(&self, segment: u64, last: u64) -> io::Result<()> {
        let mut chunks = std::mem::take(&mut *self.chunks.lock().unwrap());
        // Behind the end there may be a run that does not count.
        chunks.files.retain(|number, _| *number <= last);
        (chunks.newest, chunks.made) = (last, last + 1);
        let (mut files, mut indexes) = (BTreeSet::new(), BTreeSet::new());
        for path in self.files.list(&self.log)? {
            match kind(&path) {
                Some((id, Kind::Chunk)) => drop(files.insert(id)),
                Some((id, Kind::Index)) => drop(indexes.insert(id)),
                _ => {}
            }
        }
        // Such files are as good as new, if they have the right size. The others cannot wait for their next use, because soon there will be chunks
        // with their numbers. Neither can those of a run that did not write all blocks before, if that is needed now.
        let flushed = self.flushed();
        let good = !self.durable || flushed == u64::MAX;
        for number in files.split_off(&(last + 1)) {
            let path = self.path(number, Kind::Chunk);
            if !good || self.files.size(&path)? != Some(self.size) {
                self.files.remove(&path)?;
            } else if number == last + 1 {
                files.insert(number);
            } else {
                chunks.spare.push(number);
            }
        }
        let next = self.open_chunk(last + 1)?;
        if !files.contains(&(last + 1)) {
            // The first writes go to a file whose blocks were not written before, so that nobody has to wait for that. Even if there is no space,
            // everybody can still read, and old records can go.
            chunks.fresh = self.durable.then_some(last + 1);
            let _ = next.file.reserve(self.size, false);
        }
        let next = self.prepare(next);
        self.signs.files.lock().unwrap().insert(last + 1, next.open);
        chunks.files.insert(last + 1, Arc::new(next));
        // Whatever an earlier run wrote may still be on its way to the disk. More is built on it now, so all of it has to be there before anything
        // else is on disk for certain.
        let mut behind = Behind { names: true, ..Default::default() };
        let zero = Duration::ZERO;
        behind.files.extend(chunks.files.range(..=last).map(|(number, c)| (*number, (zero, c.file.clone()))));
        behind.sure.extend(behind.files.keys());
        for id in self.list()?.into_iter().filter(|id| *id > flushed) {
            let index = indexes.contains(&id);
            if index {
                behind.files.insert(id, (zero, self.open_chunk(id)?.file));
            }
            let path = self.path(id, if index { Kind::Index } else { Kind::Segment });
            let file = self.files.open(&path, false)?;
            // It was found to be sound.
            file.mark(true);
            behind.segments.push(Closed { id, index, path, file, all: false, since: zero, len: 0 });
        }
        // Up to the last segment, only an index still needs the file of its chunk.
        behind.old = files.range(..=segment).filter(|id| !indexes.contains(id)).copied().collect();
        *self.chunks.lock().unwrap() = chunks;
        if !self.durable {
            if flushed == u64::MAX {
                self.mark(segment)?;
            }
            *self.behind.lock().unwrap() = behind;
            return Ok(());
        }
        self.flush_all(&mut behind)?;
        self.flushed.store(u64::MAX, Relaxed);
        if self.files.size(&self.data.join(FLUSHED))?.is_some() {
            self.files.remove(&self.data.join(FLUSHED))?;
            self.files.sync_folder(&self.data)?;
        }
        Ok(())
    }

    /// The first chunk of the run, as soon as a better one is ready. There is no reason to stay in it any longer. Says it once.
    pub fn stale(&self) -> Option<u64> {
        let mut c = self.chunks.lock().unwrap();
        let made = c.made;
        c.fresh.take_if(|f| made > *f)
    }

    /// Whether records of this segment are in the file of its chunk.
    fn needs_chunk(&self, id: u64) -> io::Result<bool> {
        Ok(self.files.size(&self.path(id, Kind::Segment))?.is_none())
    }

    /// Files of chunks that nobody needs any more are kept for the next chunks, or can go.
    fn discard(&self, old: impl IntoIterator<Item = u64>) -> io::Result<()> {
        for number in old {
            let path = self.path(number, Kind::Chunk);
            let is_free = |c: &Chunks| {
                c.hand == Some(number) || [&c.full, &c.spare, &c.waste].iter().any(|l| l.contains(&number))
            };
            // An earlier try can have come this far.
            if is_free(&self.chunks.lock().unwrap()) {
                continue;
            }
            let Some(size) = self.files.size(&path)? else { continue };
            let lent = self.lent.lock().unwrap().get(&number).is_some_and(|f| f.strong_count() > 0);
            if lent {
                // Without its name the file stays only for those who have it.
                self.files.remove(&path)?;
            }
            self.lent.lock().unwrap().remove(&number);
            if lent {
                continue;
            }
            // The last writes of a chunk can go beyond its end.
            if size > self.size {
                self.files.open(&path, true)?.resize(self.size)?;
            }
            let mut c = self.chunks.lock().unwrap();
            if size >= self.size && c.full.len() + c.spare.len() < SPARE.max(self.ahead(&c) as usize) {
                if self.durable { &mut c.spare } else { &mut c.full }.push(number);
            } else {
                c.waste.push(number);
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
        file.write(0, &b, false)?;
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

    /// The next chunk that needs a file.
    fn missing(&self, c: &Chunks) -> Option<u64> {
        let next = c.made.max(c.newest) + 1;
        c.again.first().copied().or_else(|| (next <= c.newest + self.ahead(c)).then_some(next))
    }

    /// Makes the file for a chunk from an old one, or a new one. If writes wait for the disk, all its blocks are written once.
    fn make(&self, number: u64, old: Option<u64>, slowly: impl Fn() -> bool) -> io::Result<Chunk> {
        let path = self.path(number, Kind::Chunk);
        if let Some(old) = old {
            if old != number {
                self.name(&self.path(old, Kind::Chunk), &path)?;
            }
            return Ok(self.prepare(self.open_chunk(number)?));
        }
        let new = path.with_extension("new");
        let file = self.files.open(&new, true)?;
        file.reserve(self.size, false)?;
        if self.durable {
            let mut zeros = Buf::new(STEP);
            zeros.fill(0);
            for at in (0..self.size).step_by(STEP) {
                let n = (self.size - at).min(STEP as u64) as usize;
                file.write(at, &zeros[..n], false)?;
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
        Ok(self.prepare(self.open_chunk(number)?))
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
        let (mut told, mut quiet) = (false, false);
        loop {
            match self.tend(quiet) {
                Ok(true) => {
                    (told, quiet) = (false, false);
                    made();
                }
                Ok(false) => {
                    let c = self.chunks.lock().unwrap();
                    let ahead = self.ahead(&c);
                    let many = c.made > c.newest + ahead || c.spare.len() > SPARE.max(ahead as usize);
                    let time = match c.heavy.is_some() || many {
                        true => QUIET,
                        false if c.memory.is_empty() => Duration::MAX,
                        false => LONG_REST,
                    };
                    let nothing = |c: &mut Chunks| {
                        self.missing(c).is_none()
                            && c.waste.is_empty()
                            && c.full.iter().all(|n| c.memory.contains_key(n))
                    };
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
        self.missing(&c).is_some() || !c.waste.is_empty() || c.full.iter().any(|n| !c.memory.contains_key(n))
    }

    /// Makes one more chunk ready, or deletes a file that nobody needs. After a quiet time one of those goes that are ahead without need. False if
    /// there is nothing to do.
    pub fn tend(&self, quiet: bool) -> io::Result<bool> {
        let mut c = self.chunks.lock().unwrap();
        // Somebody can still be putting a group into the chunk before the newest one.
        let full = ..c.newest.saturating_sub(1);
        let unused: Vec<_> = c.memory.extract_if(full, |_, m| Arc::strong_count(m) == 1).collect();
        let warm = std::mem::replace(&mut c.warm, full.end);
        let rests: Vec<_> = c.memory.range(warm.min(full.end)..full.end).map(|m| m.1.clone()).collect();
        if !unused.is_empty() || !rests.is_empty() {
            drop(c);
            drop(unused);
            rests.iter().for_each(|m| m.rest());
            c = self.chunks.lock().unwrap();
        }
        if quiet {
            c.heavy = None;
        }
        if c.made > c.newest
            && let Some(i) = c.full.iter().position(|n| !c.memory.contains_key(n))
        {
            let number = c.full.remove(i);
            c.hand = Some(number);
            drop(c);
            let result =
                self.files.open(&self.path(number, Kind::Chunk), true).and_then(|f| f.reserve(self.size, true));
            c = self.chunks.lock().unwrap();
            c.hand = None;
            if result.is_ok() { &mut c.spare } else { &mut c.waste }.push(number);
            return Ok(true);
        }
        if let Some(number) = self.missing(&c) {
            // A file that an earlier run has made ahead of time has its number already.
            let own = c.spare.iter().position(|n| *n == number);
            let free = own.or(c.spare.len().checked_sub(1));
            let (old, now) = (free.map(|i| c.spare.remove(i)), self.files.clock());
            c.again.remove(&number);
            (c.made, c.hand) = (c.made.max(number), old);
            let maps = old.is_none() && c.maps.is_none_or(|t| now - t > MAPS);
            if maps {
                c.maps = Some(now);
            }
            drop(c);
            if maps {
                self.files.read_maps(&self.log);
            }
            let slowly = || {
                let c = self.chunks.lock().unwrap();
                !self.signs.hurry.load(Relaxed) && number > c.newest + 1 && c.pace > LONG
            };
            let result = self.make(number, old, slowly);
            c = self.chunks.lock().unwrap();
            c.hand = None;
            match result {
                Ok(chunk) => {
                    self.signs.files.lock().unwrap().insert(number, chunk.open);
                    c.files.insert(number, Arc::new(chunk));
                    return Ok(true);
                }
                Err(e) => {
                    c.again.insert(number);
                    drop(c);
                    let _ = self.files.remove(&self.path(number, Kind::Chunk).with_extension("new"));
                    self.discard(old.filter(|n| *n != number))?;
                    c = self.chunks.lock().unwrap();
                    c.spare.extend(old.filter(|n| *n == number));
                    // Whatever nobody needs can make room for it.
                    if c.waste.is_empty() {
                        return Err(e);
                    }
                }
            }
        }
        let number = match c.waste.pop() {
            Some(number) => number,
            None if quiet && c.spare.len() > SPARE.max(self.ahead(&c) as usize) => c.spare.pop().unwrap(),
            None if quiet && c.made > c.newest + self.ahead(&c) => {
                let last = c.made;
                c.made -= 1;
                self.signs.files.lock().unwrap().remove(&last);
                if c.files.remove(&last).is_none() {
                    return Ok(true);
                }
                last
            }
            None => return Ok(false),
        };
        c.hand = Some(number);
        drop(c);
        let result = self.files.remove(&self.path(number, Kind::Chunk));
        let mut c = self.chunks.lock().unwrap();
        c.hand = None;
        if let Err(e) = result {
            c.waste.push(number);
            return Err(e);
        }
        drop(c);
        self.files.wait(BREAK);
        Ok(true)
    }

    /// The file for a write of this length.
    fn chunk(&self, place: Place, len: u64) -> Arc<Chunk> {
        let mut c = self.chunks.lock().unwrap();
        if place.chunk > c.newest {
            let now = self.files.clock();
            let pace = c.since.replace(now).map(|t| now - t);
            (c.newest, c.pace) = (place.chunk, pace.unwrap_or_default());
            // With the first promise it costs as much to make a file as to fill it, so there it stays at a few.
            let heavy = !self.durable && pace.is_some_and(|p| p < HEAVY);
            c.heavy = heavy.then(|| c.heavy.unwrap_or(place.chunk));
            self.changed.notify_all();
        }
        let chunk = c.files.get(&place.chunk).expect("a write to a chunk without a file").clone();
        chunk.end.fetch_max(place.pos + len, Relaxed);
        chunk
    }

    // ---- Writes.

    pub fn load(&self) -> Load {
        let room = self.files.room();
        let mut b = self.behind.lock().unwrap();
        b.much = (room.used > room.stop / EARLY).then(|| b.much.unwrap_or_else(|| self.files.clock()));
        if b.much.is_some() {
            self.early.notify_one();
        }
        drop(b);
        // The system would begin with the oldest files. Those are chunks, and most of the small ones are gone before they have to be on the disk. It
        // would also send as much as it can at once, and then everybody else who needs the disk waits behind that.
        let most = if room.begin >= room.stop / 2 { room.begin } else { room.stop };
        let (done, busy) = (self.done.load(Relaxed), Duration::from_micros(self.busy.load(Relaxed)));
        Load { used: room.used, most, done, busy }
    }

    /// Puts a group together in its file, or begins to write it. That goes on by itself, and `back` says when it is over.
    pub fn begin(&self, job: Job) -> Begun {
        let (place, way) = (job.place, job.way);
        let chunk = self.chunk(place, job.len as u64);
        let memory = if way == Way::Put { self.memory(&chunk, place, job.len) } else { None };
        let there = memory.is_some();
        let mut write = job.write(memory);
        if there {
            return match chunk.file.filled(place.pos, &write.bytes) {
                Ok(()) => {
                    self.wrote(place, &chunk);
                    Begun::Over(write.group.take().unwrap())
                }
                Err(e) => Begun::Failed(self.enter(write), e),
            };
        }
        let (bytes, group) = (write.bytes.clone(), write.group.take_if(|_| way == Way::Send));
        let number = self.enter(write);
        match (chunk.file.clone().send(place.pos, bytes, self.durable, number), group) {
            (Ok(()), Some(group)) => Begun::Counts(group),
            (Ok(()), None) => Begun::Sent,
            (Err(e), None) => Begun::Failed(number, e),
            (Err(e), group) => Begun::Failed(self.enter(Write { group, ..self.leave(number) }), e),
        }
    }

    /// The memory for a group in its file.
    fn memory(&self, chunk: &Chunk, place: Place, len: usize) -> Option<Buf> {
        let known = self.chunks.lock().unwrap().memory.get(&place.chunk).cloned();
        let map = known.or_else(|| {
            let new = chunk.file.map(self.size)?;
            Some(self.chunks.lock().unwrap().memory.entry(place.chunk).or_insert(new).clone())
        });
        // SAFETY: the journal gives a place to one group only.
        let part = map.and_then(|m| unsafe { m.part(place.pos as usize, len) });
        if part.is_none()
            && let Some(open) = self.signs.files.lock().unwrap().get_mut(&place.chunk)
        {
            // The others need not try it.
            open.put = false;
        }
        part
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

    /// Waits until some writes are over. Those that have failed have to be done again.
    pub fn back(&self) -> Vec<Result<Write, u64>> {
        let over = |(number, result): (u64, io::Result<()>)| {
            result.map_err(|_| number)?;
            let place = self.flights.lock().unwrap().all[&number].place;
            let chunk = self.chunks.lock().unwrap().files[&place.chunk].clone();
            self.wrote(place, &chunk);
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
        let chunk = self.chunk(write.place, write.bytes.len() as u64);
        chunk.file.write(write.place.pos, &write.bytes, self.durable)?;
        self.wrote(write.place, &chunk);
        Ok(())
    }

    /// The first group of a run. Nobody can do anything before it is there, so it does not wait in the queue of the disk.
    pub fn begin_run(&self, write: &Write) -> io::Result<()> {
        if self.durable {
            return self.write(write);
        }
        let chunk = self.chunk(write.place, write.bytes.len() as u64);
        self.files.open(&chunk.path, false)?.write(write.place.pos, &write.bytes, false)?;
        self.wrote(write.place, &chunk);
        Ok(())
    }

    /// The next flush has to take this file, if writes do not wait for the disk.
    fn wrote(&self, place: Place, chunk: &Chunk) {
        if !self.durable {
            let new = || (self.files.clock(), chunk.file.clone());
            self.behind.lock().unwrap().files.entry(place.chunk).or_insert_with(new);
            self.written.notify_one();
        }
    }

    /// Flushes behind the writes for as long as the server runs. Only for those that do not wait for the disk.
    pub fn flush(&self) -> io::Result<()> {
        let (mut taken, mut told, mut early) = (Behind::default(), false, Early::default());
        loop {
            if taken.is_empty() {
                drop(self.written.wait_while(self.behind.lock().unwrap(), |b| b.is_empty()).unwrap());
            }
            let begin = self.files.clock();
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
            let now = self.files.clock();
            let end = now + ((now - begin) * 9).clamp(REST, LONG_REST);
            while let left = end.saturating_sub(self.files.clock())
                && !left.is_zero()
            {
                let behind = self.behind.lock().unwrap();
                drop(self.early.wait_timeout_while(behind, left, |b| b.next(early.last).is_none()).unwrap());
                self.write_early(&mut early)?;
            }
        }
    }

    /// Has the disk write the next segment if much waits. Nothing is certain after that, but it is done.
    pub fn write_early(&self, early: &mut Early) -> io::Result<()> {
        let (files, begin, len) = {
            let b = self.behind.lock().unwrap();
            let Some(s) = b.next(early.last) else { return Ok(()) };
            early.last = s.id;
            let files: Vec<_> =
                [Some(&s.file), b.files.get(&s.id).map(|f| &f.1)].into_iter().flatten().cloned().collect();
            // Since then the disk could have worked on it.
            (files, early.end.max(s.since).max(b.much.unwrap()), s.len)
        };
        let files: Vec<&dyn File> = files.iter().map(|f| &**f).collect();
        let (mut size, mut behind) = (0, 0);
        for f in &files {
            let all = f.size()?;
            (size, behind) = (size + all, behind + f.behind().unwrap_or(all));
        }
        self.on_disk(&files, |all| self.files.bring(all))?;
        early.end = self.files.clock();
        // If somebody else had written most of it, this says nothing about the disk.
        if behind > size / 2 {
            self.done.fetch_add((len as f64 * behind as f64 / size as f64) as u64, Relaxed);
            self.busy.fetch_add(early.end.saturating_sub(begin).as_micros() as u64, Relaxed);
        }
        Ok(())
    }

    fn on_disk(&self, files: &[&dyn File], work: impl Fn(&[&dyn File]) -> io::Result<()>) -> io::Result<()> {
        // The system can drop what it could not write, so its notes say nothing any more.
        work(files).inspect_err(|_| files.iter().for_each(|f| f.mark(false)))
    }

    /// Makes certain that everything is on disk that was written before. What is left if this fails stays in `taken`.
    pub fn flush_now(&self, taken: &mut Behind) -> io::Result<()> {
        // All writes before this one are over, or their groups do not count yet and so were no reason for anything.
        let first = {
            let f = self.flights.lock().unwrap();
            f.all.iter().find(|w| w.1.group.is_none()).map_or(f.count + 1, |w| *w.0)
        };
        let (now, twice) = (self.files.clock(), self.signs.twice.load(Relaxed));
        {
            let mut b = self.behind.lock().unwrap();
            let b = &mut *b;
            // The files up to the last segment are those that belong to one.
            let last = b.segments.last().map_or(0, |s| s.id);
            for (number, file) in b.files.extract_if(.., |n, f| !twice || *n <= last || now - f.0 >= YOUNG) {
                b.sure.insert(number);
                taken.files.insert(number, file);
            }
            taken.segments.append(&mut b.segments);
            taken.unused.append(&mut b.unused);
            taken.old.append(&mut b.old);
            taken.names |= std::mem::take(&mut b.names);
            taken.left = b.files.first_key_value().map(|f| *f.0);
        }
        self.flush_all(taken)?;
        // The journal says that nobody needs them, but after a power cut that could be missing while it is not on the disk.
        let left = taken.left.unwrap_or(u64::MAX);
        let sure = |u: &(u64, u64, u64)| u.1 < first && u.2 < left;
        let unused: Vec<u64> = taken.unused.iter().filter(|u| sure(u)).map(|u| u.0).collect();
        self.delete(&unused)?;
        taken.unused.retain(|u| !sure(u));
        Ok(())
    }

    /// Has all chunks, segments and names on disk. Then the files go that were only kept in case of a power cut before that.
    fn flush_all(&self, taken: &mut Behind) -> io::Result<()> {
        let all = taken.files.values().map(|f| &f.1).chain(taken.segments.iter().map(|s| &s.file));
        let all: Vec<&dyn File> = all.map(|f| &**f).collect();
        self.on_disk(&all, |all| self.files.sync(all))?;
        taken.files.clear();
        if taken.names {
            self.files.sync_folder(&self.log)?;
            taken.names = false;
        }
        if let Some(last) = taken.segments.last().filter(|_| !self.durable) {
            self.mark(last.id)?;
        }
        self.discard(taken.segments.drain(..).filter(|s| s.all).map(|s| s.id))?;
        self.discard(taken.old.drain(..))
    }

    // ---- Segments.

    /// Deletes segments. The files of their chunks are kept for others.
    fn delete(&self, ids: &[u64]) -> io::Result<()> {
        let mut old = Vec::new();
        for id in ids {
            if self.needs_chunk(*id)? {
                old.push(*id);
            }
            for own in [self.path(*id, Kind::Segment), self.path(*id, Kind::Index)] {
                if self.files.size(&own)?.is_some() {
                    self.files.remove(&own)?;
                }
            }
        }
        if old.is_empty() {
            return Ok(());
        }
        // The index has to be gone for good before anything new is written to the file it points to.
        self.files.sync_folder(&self.log)?;
        self.discard(old)
    }

    /// The segment's own file or the one of its chunk, for reading. Everybody gets the same one. So it is known whether somebody has it.
    fn file(&self, id: u64, chunk: bool) -> io::Result<Arc<dyn File>> {
        let known = |new: Option<Arc<dyn File>>| {
            let mut open = self.open.lock().unwrap();
            let old = open.iter().position(|o| o.0 == (id, chunk)).map(|i| open.remove(i));
            open.insert(0, old.or(new.map(|f| ((id, chunk), f)))?);
            let mut count = 0;
            open.retain(|o| {
                count += 1;
                count <= OPEN || Arc::strong_count(&o.1) > 1
            });
            Some(open[0].1.clone())
        };
        if let Some(f) = known(None) {
            return Ok(f);
        }
        let look = |kind| self.files.look(&self.path(id, kind));
        let new = if chunk { look(Kind::Chunk)? } else { look(Kind::Segment).or_else(|_| look(Kind::Index))? };
        Ok(known(Some(new)).unwrap())
    }
}

impl Store for Disk {
    fn list(&self) -> io::Result<Vec<u64>> {
        let files = self.files.list(&self.log)?;
        let own = files.iter().filter_map(|p| kind(p)).filter(|k| k.1 != Kind::Chunk);
        let mut all: Vec<u64> = own.map(|k| k.0).collect();
        all.sort_unstable();
        Ok(all)
    }

    fn create(&self, id: u64, index: bool, size: u64) -> io::Result<Box<dyn Sink + '_>> {
        // An earlier try may have stopped after this segment, because the disk was full.
        self.closed.lock().unwrap().retain(|c| c.id != id);
        let path = self.path(id, if index { Kind::Index } else { Kind::Segment }).with_extension("new");
        // Nobody waits for a segment. So without the first promise it is good enough if the system brings it to the disk when it likes.
        let file = self.files.open(&path, self.durable)?;
        file.mark(true);
        // If it does not work, the writes still can.
        let _ = file.reserve(size, false);
        Ok(Box::new(Growing { disk: self, path, file, id, index, buf: Buf::new(STEP), have: 0, at: 0 }))
    }

    fn commit(&self, ids: &[u64]) -> io::Result<()> {
        let mut closed = std::mem::take(&mut *self.closed.lock().unwrap());
        if self.durable {
            self.files.sync(&closed.iter().map(|c| &*c.file).collect::<Vec<_>>())?;
        }
        for c in closed.iter().filter(|c| c.index && !self.durable) {
            // The rest would stay empty for as long as the segment exists.
            let chunk = self.chunks.lock().unwrap().files.get(&c.id).cloned();
            if let Some((end, chunk)) = chunk.map(|c| (c.end.load(Relaxed), c))
                && end < self.size / 4 * 3
            {
                chunk.file.resize(end)?;
            }
        }
        for c in &closed {
            self.files.rename(&c.path, &self.path(c.id, if c.index { Kind::Index } else { Kind::Segment }))?;
        }
        if self.durable {
            self.files.sync_folder(&self.log)?;
        }
        self.signs.files.lock().unwrap().retain(|n, _| !ids.contains(n));
        self.signs.twice.store(closed.last().is_some_and(|c| !c.index), Relaxed);
        let mut chunks = self.chunks.lock().unwrap();
        for c in closed.iter_mut().filter(|c| ids.contains(&c.id)) {
            let chunk = chunks.files.remove(&c.id);
            c.len = chunk.as_ref().map_or(0, |c| c.end.load(Relaxed));
            c.all = chunk.is_some() && !c.index;
        }
        drop(chunks);
        if self.durable {
            return self.discard(closed.iter().filter(|c| c.all).map(|c| c.id));
        }
        let mut free = Vec::new();
        {
            let mut b = self.behind.lock().unwrap();
            for c in &mut closed {
                // Until something is flushed, a power cut may take it, and then it does not matter whether it was in the chunk or in the segment.
                // So most small records only reach the disk once: the chunk goes before anybody has written it.
                if !c.index {
                    b.files.remove(&c.id);
                }
                if !b.sure.remove(&c.id) && std::mem::take(&mut c.all) {
                    free.push(c.id);
                }
            }
            b.segments.extend(closed);
            b.names = true;
            self.written.notify_one();
            self.early.notify_one();
        }
        self.discard(free)
    }

    fn wait(&self) {
        self.files.wait(Duration::from_millis(1))
    }

    fn all(&self, count: usize, work: &(dyn Fn(usize) -> io::Result<()> + Sync)) -> io::Result<()> {
        self.files.all(count, work)
    }

    fn flushed(&self) -> u64 {
        self.flushed.load(Relaxed)
    }

    fn kept(&self, id: u64) -> bool {
        // It was made after its chunk was complete, so the note is about both.
        self.file(id, false).is_ok_and(|f| f.marked())
    }

    fn revert(&self, id: u64) -> io::Result<()> {
        self.open.lock().unwrap().retain(|o| o.0.0 != id);
        let remove = |kind| self.files.remove(&self.path(id, kind));
        remove(Kind::Segment).or_else(|_| remove(Kind::Index))
    }

    fn chunk(&self) -> u64 {
        if self.durable { self.size } else { 0 }
    }

    fn size(&self, id: u64) -> io::Result<u64> {
        self.file(id, false)?.size()
    }

    fn read(&self, id: u64, pos: u64, out: &mut [u8]) -> io::Result<()> {
        self.file(id, pos >= IN_CHUNK)?.read(pos % IN_CHUNK, out)
    }

    fn near(&self, id: u64, pos: u64, len: u64) -> io::Result<Option<Arc<dyn Source>>> {
        let (file, at) = (self.file(id, pos >= IN_CHUNK)?, pos % IN_CHUNK);
        Ok(if file.is_near(&(at..at + len)) { Some(file) } else { None })
    }

    fn remove(&self, id: u64) -> io::Result<()> {
        let files: Vec<_> = self.open.lock().unwrap().extract_if(.., |o| o.0.0 == id).collect();
        if let Some((_, chunk)) = files.iter().find(|f| f.0.1) {
            self.lent.lock().unwrap().insert(id, Arc::downgrade(chunk));
        }
        drop(files);
        if self.durable {
            return self.delete(&[id]);
        }
        let (last, chunk) = (self.flights.lock().unwrap().count, self.chunks.lock().unwrap().newest);
        self.behind.lock().unwrap().unused.push((id, last, chunk));
        self.written.notify_one();
        Ok(())
    }
}

/// The segment's own file while it is being written.
struct Growing<'a> {
    disk: &'a Disk,
    path: PathBuf,
    file: Arc<dyn File>,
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
                self.file.write(self.at, &self.buf, false)?;
                (self.at, self.have) = (self.at + STEP as u64, 0);
                if self.disk.durable && self.at.is_multiple_of(FLUSH) {
                    self.file.sync()?;
                }
                if self.disk.durable && !self.disk.signs.hurry.load(Relaxed) {
                    self.disk.files.wait(PAUSE);
                }
            }
        }
        Ok(())
    }

    fn close(mut self: Box<Self>) -> io::Result<()> {
        // Direct writes come in whole blocks. The extra zeros at the end are cut off again, and so is what an earlier try has left.
        let end = if self.file.direct() { blocks(self.have) } else { self.have };
        self.buf[self.have..end].fill(0);
        self.file.write(self.at, &self.buf[..end], false)?;
        let size = self.at + self.have as u64;
        if self.file.size()? != size {
            self.file.resize(size)?;
        }
        let Growing { disk, path, file, id, index, .. } = *self;
        let since = disk.files.clock();
        disk.closed.lock().unwrap().push(Closed { id, index, path, file, all: false, since, len: 0 });
        Ok(())
    }
}
