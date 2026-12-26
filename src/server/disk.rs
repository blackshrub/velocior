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
//! With the second promise, a write counts once the system has it, as with Kafka. It survives a crash of this program but not of the machine. A
//! thread flushes behind the writes. The file `flushed` says up to which segment everything is on disk, and a start checks what comes after it.
use super::files::{File, Files};
use crate::{
    archive::{FILE, Sink, Store},
    buf::{BLOCK, Buf, blocks},
    journal::{self, Job, Kept, Place, Shape},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
};

/// Chunks that are made ready ahead of time, and how many files wait at most for their next use.
const READY: u64 = 2;
const SPARE: usize = 8;
/// Files that stay open for reading.
const OPEN: usize = 512;
/// Payloads from this size on are written from where they are, if the file takes any address.
const LARGE: usize = 8 << 10;
/// One write in the background, the pause after it, and how much may gather in the memory of the disk itself.
///
/// Written in one go, a segment keeps the disk busy for a tenth of a second or two, and the journal waits behind it. In small steps nobody
/// notices it.
const STEP: usize = 1 << 20;
const PAUSE: Duration = Duration::from_millis(8);
const FLUSH: u64 = 4 << 20;
/// A chunk that lasted at least this long leaves enough time to make the next one slowly.
const LONG: Duration = Duration::from_secs(2);
/// Without the promise that everything is on disk before it is confirmed: the time between two flushes.
const REST: Duration = Duration::from_millis(100);
/// The same while the disk cannot keep up. On many disks nothing else gets through during a flush, so that it costs a lot of speed then.
const BUSY_REST: Duration = Duration::from_secs(10);
/// A write that only copies is done long before this time, unless the system holds it up because too much is not on disk yet.
const SLOW: Duration = Duration::from_millis(30);
/// The speed of the disk is an average over about this many seconds, because many disks take a lot at first and then nothing for a while.
const LONG_RUN: f64 = 5.0;

/// A chunk and one of its lanes.
type Lane = (u64, u32);

struct Chunk {
    path: PathBuf,
    file: Arc<dyn File>,
}

#[derive(Default)]
struct Chunks {
    /// The files of the journal, and those made ready for it.
    files: BTreeMap<Lane, Arc<Chunk>>,
    /// The last chunk that has a file.
    made: u64,
    /// The first chunk of this run, if its file was not made ahead of time. Writes there take longer.
    fresh: Option<u64>,
    /// The last chunk that was written to, since when, and how long the one before it lasted.
    newest: u64,
    since: Option<Instant>,
    pace: Duration,
    /// Files that can be used again.
    spare: Vec<Lane>,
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

/// What the system has but the disk may not have yet, if writes do not wait for the disk.
#[derive(Default)]
struct Behind {
    /// Writes in the order they were done, and how many there were before them.
    parts: VecDeque<(Arc<Chunk>, Place, u64)>,
    taken: u64,
    segments: Vec<Closed>,
    /// Segments that nobody needs, and how many writes there were before that was known.
    unused: Vec<(u64, u64)>,
    /// Files got a name.
    names: bool,
}

/// What the thread that flushes has to do next.
pub struct Flusher {
    open: Vec<Arc<Chunk>>,
    done: Vec<Closed>,
    unused: Vec<u64>,
    names: bool,
    /// The last flush, and how long to wait until the next.
    last: Instant,
    rest: Duration,
}

impl Default for Flusher {
    fn default() -> Self {
        let (open, done, unused) = (Vec::new(), Vec::new(), Vec::new());
        Flusher { open, done, unused, names: false, last: Instant::now(), rest: REST }
    }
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
    behind: Mutex<Behind>,
    written: Condvar,
    /// How many bytes are behind, and how many it may be before the system stops whoever writes: what the system says, and what showed.
    bytes: AtomicU64,
    limit: u64,
    most: AtomicU64,
    /// New writes always go on if less than this is behind.
    least: u64,
    /// How many bytes the disk takes in a second, and since when it works on the current ones.
    speed: Mutex<(f64, Option<Instant>)>,
    /// Complete segments that still have to get their name.
    closed: Mutex<Vec<Closed>>,
    /// Recently read files, the last one first.
    open: Mutex<Vec<Opened>>,
    /// Chunks wait to become segments, so work in the background has to be done soon.
    pub hurry: Arc<AtomicBool>,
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

    /// All groups in the file. Any of the last writes can be missing, and others behind it are there. Whatever lies between them is skipped.
    /// Where nothing comes for `span` bytes, nothing comes any more. A run that begins here has its own.
    fn all(mut self, span: &mut u64, found: &mut Vec<Kept>) -> io::Result<()> {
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
        Ok(())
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
        let limit = files.limit().unwrap_or(1 << 30);
        let disk = Disk {
            files,
            data: data.into(),
            log: data.join("log"),
            size: shape.chunk,
            durable: shape.durable,
            flushed: AtomicU64::new(flushed),
            chunks: Mutex::default(),
            changed: Condvar::new(),
            behind: Mutex::default(),
            written: Condvar::new(),
            bytes: AtomicU64::new(0),
            limit,
            most: AtomicU64::new(limit),
            least: limit.min(64 << 20),
            speed: Mutex::new((1e9, None)),
            closed: Mutex::default(),
            open: Mutex::default(),
            hurry: Arc::default(),
        };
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

    fn file_for_writes(&self, path: PathBuf) -> io::Result<Chunk> {
        Ok(Chunk { file: self.files.open(&path, self.durable)?, path })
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
            chunks.files.insert(lane, Arc::new(self.file_for_writes(self.lane(lane))?));
        }
        let mut found = Vec::new();
        for number in segment + 1..=chunks.files.keys().last().map_or(segment, |l| l.0) {
            let mut groups = Vec::new();
            for (&(chunk, lane), c) in chunks.files.range((number, 0)..(number + 1, 0)) {
                let (place, size) = (Place { chunk, lane, pos: 0 }, c.file.size()?);
                let reader = Reader { chunk: c.clone(), place, size, ahead: Buf::new(STEP), from: 0, have: 0 };
                reader.all(&mut span, &mut groups)?;
            }
            // No write goes to a chunk before something is in the one before it. But where the system decides when a write gets to the disk, a
            // chunk can be lost with the power and the next one be there.
            if groups.is_empty() && span < u64::MAX {
                break;
            }
            found.push((number, groups));
            chunks.newest = number;
        }
        // Nothing lies behind the end of the journal. Such files are as good as new, if they have the right size and no number is missing. The
        // others cannot wait for their next use: a chunk with the same number will be made soon.
        chunks.made = chunks.newest;
        for (lane, c) in chunks.files.split_off(&(chunks.newest + 1, 0)) {
            if self.durable && lane == (chunks.made + 1, 0) && c.file.size()? == self.size {
                chunks.made += 1;
                chunks.files.insert(lane, c);
            } else {
                self.files.remove(&self.lane(lane))?;
            }
        }
        // Without a file from an earlier run the first writes go to one that is not made ready, so that nobody has to wait for that.
        if self.durable && chunks.made == chunks.newest {
            chunks.made += 1;
            chunks.fresh = Some(chunks.made);
            let file = self.file_for_writes(self.lane((chunks.made, 0)))?;
            file.file.reserve(self.size);
            chunks.files.insert((chunks.made, 0), Arc::new(file));
        }
        // What an earlier run wrote may still be on its way to the disk, and from now on more is built on it.
        let mut last = segment;
        for id in self.list()?.into_iter().filter(|id| *id > self.flushed.load(Relaxed)) {
            self.files(id)?.iter().try_for_each(|p| self.files.look(p)?.sync())?;
            last = id;
        }
        chunks.files.values().try_for_each(|c| c.file.sync())?;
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
        *self.chunks.lock().unwrap() = chunks;
        self.discard(old)?;
        Ok(found)
    }

    /// The first chunk of the run, as soon as a better one is ready. There is no reason to stay in it any longer. Says it once.
    pub fn stale(&self) -> Option<u64> {
        let mut c = self.chunks.lock().unwrap();
        let made = c.made;
        c.fresh.take_if(|f| made > *f)
    }

    /// All files of a segment.
    fn files(&self, id: u64) -> io::Result<Vec<PathBuf>> {
        let own = self.own(id, false);
        if self.files.size(&own)?.is_some() {
            return Ok(vec![own]);
        }
        let mut all = vec![self.own(id, true)];
        for lane in 0.. {
            let path = self.lane((id, lane));
            if self.files.size(&path)?.is_none() {
                break;
            }
            all.push(path);
        }
        Ok(all)
    }

    /// Files of chunks that nobody needs any more are kept for the next chunks or deleted.
    fn discard(&self, old: Vec<Lane>) -> io::Result<()> {
        for lane in old {
            let (path, room) = (self.lane(lane), self.chunks.lock().unwrap().spare.len() < SPARE);
            match self.files.size(&path)? {
                Some(size) if self.durable && size >= self.size && room => {
                    // The last writes of a chunk can go beyond its end.
                    if size > self.size {
                        self.file_for_writes(path)?.file.resize(self.size)?;
                    }
                    self.chunks.lock().unwrap().spare.push(lane);
                }
                _ => self.files.remove(&path)?,
            }
        }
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

    /// Makes the file for a chunk: from an old one, or a new one whose blocks are all written once.
    fn make(&self, number: u64, old: Option<Lane>, slowly: impl Fn() -> bool) -> io::Result<Chunk> {
        let path = self.lane((number, 0));
        if let Some(old) = old {
            self.files.rename(&self.lane(old), &path)?;
            self.files.sync_folder(&self.log)?;
            return self.file_for_writes(path);
        }
        let new = path.with_extension("new");
        let mut chunk = self.file_for_writes(new.clone())?;
        chunk.file.reserve(self.size);
        chunk.file.resize(self.size)?;
        let mut zeros = Buf::new(STEP);
        zeros.fill(0);
        for at in (0..self.size).step_by(STEP) {
            let n = (self.size - at).min(STEP as u64) as usize;
            chunk.file.write(at, &[&zeros[..n]], false)?;
            if slowly() {
                if (at + n as u64).is_multiple_of(FLUSH) {
                    chunk.file.sync()?;
                }
                self.files.wait(PAUSE);
            }
        }
        chunk.file.sync()?;
        self.files.rename(&new, &path)?;
        self.files.sync_folder(&self.log)?;
        chunk.path = path;
        Ok(chunk)
    }

    /// Keeps chunks ready for the journal, for as long as the server runs, and calls `made` after each. Only for writes that wait for the disk.
    pub fn make_ready(&self, made: impl Fn()) {
        let mut told = false;
        loop {
            match self.make_next() {
                Ok(true) => {
                    told = false;
                    made();
                }
                Ok(false) => {
                    let enough = |c: &mut Chunks| c.made >= c.newest + READY;
                    drop(self.changed.wait_while(self.chunks.lock().unwrap(), enough).unwrap());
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

    /// Whether another chunk should be made ready.
    pub fn wants_file(&self) -> bool {
        let c = self.chunks.lock().unwrap();
        c.made < c.newest + READY
    }

    /// Makes one more chunk ready. False if there are enough.
    pub fn make_next(&self) -> io::Result<bool> {
        if !self.wants_file() {
            return Ok(false);
        }
        let (number, old) = {
            let mut c = self.chunks.lock().unwrap();
            (c.made + 1, c.spare.pop())
        };
        let slowly = || {
            let c = self.chunks.lock().unwrap();
            !self.hurry.load(Relaxed) && number > c.newest + 1 && c.pace > LONG
        };
        let chunk = self.make(number, old, slowly).inspect_err(|_| {
            let _ = self.files.remove(&self.lane((number, 0)).with_extension("new"));
        })?;
        let mut c = self.chunks.lock().unwrap();
        c.files.insert((number, 0), Arc::new(chunk));
        c.made = number;
        self.changed.notify_all();
        Ok(true)
    }

    /// Whether a write to this chunk would have to wait for its file.
    pub fn has_file(&self, chunk: u64) -> bool {
        !self.durable || self.chunks.lock().unwrap().files.contains_key(&(chunk, 0))
    }

    /// The file for a write.
    fn chunk(&self, place: Place) -> io::Result<Arc<Chunk>> {
        let lane = (place.chunk, place.lane);
        let mut c = self.chunks.lock().unwrap();
        if place.chunk > c.newest {
            c.newest = place.chunk;
            c.pace = c.since.replace(Instant::now()).map_or(Duration::ZERO, |t| t.elapsed());
            self.changed.notify_all();
        }
        loop {
            match c.files.get(&lane) {
                Some(f) => return Ok(f.clone()),
                None if self.durable => c = self.changed.wait(c).unwrap(),
                None => break,
            }
        }
        drop(c);
        // Nobody else makes the same file, because a lane has only one write at a time.
        let f = Arc::new(self.file_for_writes(self.lane(lane))?);
        self.chunks.lock().unwrap().files.insert(lane, f.clone());
        self.behind.lock().unwrap().names = true;
        Ok(f)
    }

    /// Carries out one write. Returns the group as it stays in memory for consumers.
    pub fn run(&self, job: &Job) -> io::Result<Kept> {
        let chunk = self.chunk(job.place)?;
        let (pieces, kept) = job.gather(if chunk.file.direct() { usize::MAX } else { LARGE });
        let pieces: Vec<&[u8]> = pieces.iter().map(|p| &p[..]).collect();
        let begin = Instant::now();
        chunk.file.write(job.place.pos, &pieces, self.durable)?;
        if !self.durable {
            let bytes = self.bytes.fetch_add(job.len as u64, Relaxed) + job.len as u64;
            if begin.elapsed() > SLOW {
                self.most.store((bytes / 4 * 3).max(self.least), Relaxed);
            }
            self.behind.lock().unwrap().parts.push_back((chunk, job.place, job.len as u64));
            self.written.notify_all();
        }
        Ok(kept)
    }

    /// Whether a write would be done at once: far less is behind than what the system accepts.
    pub fn has_room(&self) -> bool {
        self.bytes.load(Relaxed) < self.most.load(Relaxed) / 2
    }

    /// Waits until it is the turn of a write of this size. The more is behind, the slower they go, and at three quarters of what the system
    /// accepts they are as fast as the disk. So producers see a steady pace, where the system alone would let them run and then stand still.
    pub fn wait_turn(&self, len: usize) {
        const LOOK: f64 = 0.005;
        let mut missing = len as f64;
        while !self.has_room() {
            let (most, bytes) = (self.most.load(Relaxed) as f64, self.bytes.load(Relaxed) as f64);
            // A little always goes on, so that nobody waits for seconds.
            let room = (most - bytes).max(most / 32.0);
            // If the disk has not finished anything for a while, it can take as long again. So much time has to be filled with what is left.
            let silent = self.speed.lock().unwrap().1.map_or(0.0, |t| t.elapsed().as_secs_f64());
            let speed = (self.speed(0) * 4.0 * room / most).min(room / silent.max(LOOK));
            thread::sleep(Duration::from_secs_f64((missing / speed).min(LOOK)));
            missing -= speed * LOOK;
            if missing <= 0.0 {
                return;
            }
        }
    }

    /// The average speed of the disk, after it took this many bytes more.
    fn speed(&self, bytes: u64) -> f64 {
        let mut s = self.speed.lock().unwrap();
        let Some(begin) = s.1 else { return s.0 };
        let time = begin.elapsed().as_secs_f64().max(1e-6);
        let old = (-time / LONG_RUN).exp();
        let now = s.0 * old + bytes as f64 / time * (1.0 - old);
        if bytes > 0 {
            *s = (now, None);
        }
        now
    }

    /// Hands written data to the disk without a pause, and flushes from time to time. Only for writes that do not wait for the disk.
    pub fn flush(&self) -> io::Result<()> {
        let mut f = Flusher::default();
        loop {
            let none = |b: &mut Behind| {
                b.parts.is_empty() && b.segments.is_empty() && b.unused.is_empty() && f.open.is_empty()
            };
            drop(self.written.wait_while(self.behind.lock().unwrap(), none).unwrap());
            let bytes = self.take_written(&mut f);
            if f.last.elapsed() >= if self.has_room() { f.rest } else { BUSY_REST } {
                self.flush_now(&mut f)?;
            }
            if bytes > 0 {
                self.speed(bytes);
                self.bytes.fetch_sub(bytes, Relaxed);
                // Bit by bit it tries whether the system takes more by now.
                let most = self.most.load(Relaxed);
                self.most.store((most + most / 16).min(self.limit), Relaxed);
            }
            if bytes < self.least / 8 {
                thread::sleep(REST);
            }
        }
    }

    /// Has the system write some of what is behind to the disk. Returns how many bytes that were.
    pub fn take_written(&self, f: &mut Flusher) -> u64 {
        // Not everything at once, so that others can go on writing in the meantime.
        let most = self.most.load(Relaxed) / 16;
        let (parts, bytes) = {
            let mut b = self.behind.lock().unwrap();
            let (mut count, mut bytes) = (0, 0);
            while let Some(p) = b.parts.get(count).filter(|p| count == 0 || bytes + p.2 <= most) {
                (count, bytes) = (count + 1, bytes + p.2);
            }
            let parts: Vec<_> = b.parts.drain(..count).collect();
            b.taken += count as u64;
            let taken = b.taken;
            f.unused.extend(b.unused.extract_if(.., |u| u.0 <= taken).map(|u| u.1));
            let first = b.parts.iter().map(|p| p.1.chunk).min().unwrap_or(u64::MAX);
            f.done.extend(b.segments.extract_if(.., |s| s.id < first));
            f.names |= std::mem::take(&mut b.names);
            (parts, bytes)
        };
        if bytes > 0 {
            self.speed.lock().unwrap().1 = Some(Instant::now());
        }
        // First all writes begin, so that the disk has as much as possible to do at the same time.
        parts.iter().for_each(|(chunk, place, len)| chunk.file.hand_over(place.pos, *len, false));
        parts.iter().for_each(|(chunk, place, len)| chunk.file.hand_over(place.pos, *len, true));
        for (chunk, ..) in parts {
            if !f.open.iter().any(|c| Arc::ptr_eq(c, &chunk)) {
                f.open.push(chunk);
            }
        }
        bytes
    }

    /// Makes certain that what was taken is on disk.
    pub fn flush_now(&self, f: &mut Flusher) -> io::Result<()> {
        let begin = Instant::now();
        f.open.drain(..).try_for_each(|c| c.file.sync())?;
        f.done.iter().try_for_each(|s| s.file.file.sync())?;
        if std::mem::take(&mut f.names) {
            self.files.sync_folder(&self.log)?;
        }
        if let Some(last) = f.done.last() {
            self.mark(last.id)?;
            let old = f.done.drain(..).flat_map(|s| s.old).collect();
            self.discard(old)?;
        }
        while let Some(&id) = f.unused.last() {
            self.delete(id)?;
            f.unused.pop();
        }
        // It takes a tenth of the time at most.
        (f.last, f.rest) = (Instant::now(), (begin.elapsed() * 9).clamp(REST, BUSY_REST));
        Ok(())
    }

    // ---- Segments.

    /// Deletes the files of a segment, or keeps those of its chunk for another one.
    fn delete(&self, id: u64) -> io::Result<()> {
        let files = self.files(id)?;
        self.files.remove(&files[0])?;
        let lanes: Vec<Lane> = files[1..].iter().enumerate().map(|(i, _)| (id, i as u32)).collect();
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
        let file = self.file_for_writes(self.own(id, index).with_extension("new"))?;
        if self.durable {
            file.file.reserve(size);
        }
        Ok(Box::new(Growing { disk: self, file: Arc::new(file), id, index, buf: Buf::new(STEP), have: 0, at: 0 }))
    }

    fn commit(&self, ids: &[u64]) -> io::Result<()> {
        let mut closed = std::mem::take(&mut *self.closed.lock().unwrap());
        if self.durable {
            self.files.sync(&closed.iter().map(|c| &*c.file.file).collect::<Vec<_>>())?;
        }
        for c in &closed {
            self.files.rename(&c.file.path, &self.own(c.id, c.index))?;
        }
        if self.durable {
            self.files.sync_folder(&self.log)?;
        }
        let mut chunks = self.chunks.lock().unwrap();
        for c in closed.iter_mut().filter(|c| ids.contains(&c.id)) {
            let lanes: Vec<Lane> = chunks.files.range((c.id, 0)..(c.id + 1, 0)).map(|f| *f.0).collect();
            lanes.iter().for_each(|l| drop(chunks.files.remove(l)));
            if !c.index {
                c.old = lanes;
            }
        }
        drop(chunks);
        if self.durable {
            self.discard(closed.into_iter().flat_map(|c| c.old).collect())?;
        } else {
            let mut b = self.behind.lock().unwrap();
            b.segments.extend(closed);
            b.names = true;
            self.written.notify_all();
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
            return self.delete(id);
        }
        // The journal says that nobody needs it, but the disk may not know that yet. After a power cut its records would be missing.
        let mut b = self.behind.lock().unwrap();
        let writes = b.taken + b.parts.len() as u64;
        b.unused.push((writes, id));
        self.written.notify_all();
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
                if self.disk.durable && !self.disk.hurry.load(Relaxed) {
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

/// Jobs for a few threads.
pub struct Queue<T> {
    jobs: Mutex<VecDeque<T>>,
    more: Condvar,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Queue { jobs: Mutex::default(), more: Condvar::new() }
    }
}

impl<T> Queue<T> {
    pub fn push(&self, job: T) {
        self.jobs.lock().unwrap().push_back(job);
        self.more.notify_one();
    }

    /// Waits for a job.
    pub fn next(&self) -> T {
        let jobs = self.jobs.lock().unwrap();
        self.more.wait_while(jobs, |j| j.is_empty()).unwrap().pop_front().unwrap()
    }
}
