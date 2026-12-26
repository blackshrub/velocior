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
use crate::{
    archive::{FILE, Sink, Store},
    buf::{BLOCK, Buf, blocks},
    journal::{self, Cursor, Job, Kept, Place},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{File, OpenOptions},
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
/// New writes always go on if less than this is behind.
const LEAST: u64 = 64 << 20;
/// The speed of the disk is an average over about this many seconds, because many disks take a lot at first and then nothing for a while.
const LONG_RUN: f64 = 5.0;

/// A chunk and one of its lanes.
type Lane = (u64, u32);

struct Chunk {
    path: PathBuf,
    file: File,
    /// The file goes around the page cache, so a write can carry its own promise to be on disk.
    direct: bool,
}

#[derive(Default)]
struct Chunks {
    /// The files of the journal, and those made ready for it.
    files: BTreeMap<Lane, Arc<Chunk>>,
    /// The last chunk that has a file.
    made: u64,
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
type Opened = ((u64, u32), Arc<File>);

/// What the system has but the disk may not have yet, if writes do not wait for the disk.
#[derive(Default)]
struct Behind {
    /// Writes in the order they were done.
    parts: VecDeque<(Arc<Chunk>, Place, u64)>,
    segments: Vec<Closed>,
    /// Files got a name.
    names: bool,
}

pub struct Disk {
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
    /// How many bytes the disk takes in a second, and since when it works on the current ones.
    speed: Mutex<(f64, Option<Instant>)>,
    /// Complete segments that still have to get their name.
    closed: Mutex<Vec<Closed>>,
    /// Recently read files, the last one first.
    open: Mutex<Vec<Opened>>,
    /// Chunks wait to become segments, so work in the background has to be done soon.
    pub hurry: AtomicBool,
}

#[cfg(target_os = "linux")]
fn open(path: &Path, direct: bool) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .custom_flags(if direct { libc::O_DIRECT } else { 0 })
        .open(path)
}

#[cfg(not(target_os = "linux"))]
fn open(path: &Path, direct: bool) -> io::Result<File> {
    if direct {
        Err(io::ErrorKind::Unsupported.into())
    } else {
        OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)
    }
}

#[cfg(unix)]
fn put(file: &File, at: u64, bytes: &[u8]) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, bytes, at)
}

#[cfg(windows)]
fn put(file: &File, mut at: u64, mut bytes: &[u8]) -> io::Result<()> {
    while !bytes.is_empty() {
        let n = std::os::windows::fs::FileExt::seek_write(file, bytes, at)?;
        (at, bytes) = (at + n as u64, &bytes[n..]);
    }
    Ok(())
}

#[cfg(unix)]
fn get(file: &File, at: u64, bytes: &mut [u8]) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, bytes, at)
}

#[cfg(windows)]
fn get(file: &File, mut at: u64, mut bytes: &mut [u8]) -> io::Result<()> {
    while !bytes.is_empty() {
        let n = std::os::windows::fs::FileExt::seek_read(file, bytes, at)?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        (at, bytes) = (at + n as u64, &mut bytes[n..]);
    }
    Ok(())
}

/// Asks for one piece of the disk instead of many. If the file system cannot do it, the writes still can.
fn reserve(file: &File, size: u64) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: a plain system call on an open file.
        unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, size as i64) };
    }
    let _ = (file, size);
}

/// Has the system write this part of a file to the disk now, or waits until it has done so. This is no flush: the disk may still have it in a
/// memory of its own.
#[cfg(target_os = "linux")]
fn hand_over(file: &File, pos: u64, len: u64, wait: bool) {
    use std::os::fd::AsRawFd;
    let flags = if wait { libc::SYNC_FILE_RANGE_WAIT_BEFORE } else { libc::SYNC_FILE_RANGE_WRITE };
    // SAFETY: no memory is involved. An error is of no interest here, because the flush reports it too.
    unsafe { libc::sync_file_range(file.as_raw_fd(), pos as i64, len as i64, flags) };
}

#[cfg(not(target_os = "linux"))]
fn hand_over(_: &File, _: u64, _: u64, _: bool) {}

/// How many bytes the system keeps in memory for the disk before it starts to hold up whoever writes. It can be less, if this program may only
/// use a part of the memory. That shows once a write takes long.
fn system_limit() -> Option<u64> {
    let all = std::fs::read_to_string("/proc/vmstat").ok()?;
    let value = |name: &str| all.lines().find_map(|l| l.strip_prefix(name)?.trim().parse::<u64>().ok());
    Some((value("nr_dirty_threshold ")? + value("nr_dirty_background_threshold ")?) / 2 * 4096 / 4 * 3)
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

/// A new name is only there for good when its folder is on disk too.
fn sync_folder(folder: &Path) -> io::Result<()> {
    if cfg!(unix) { File::open(folder)?.sync_all() } else { Ok(()) }
}

impl Chunk {
    /// Writes the pieces one after the other. Returns when they are on disk, if that is wanted, or when the system has them.
    #[cfg(target_os = "linux")]
    fn write(&self, mut at: u64, pieces: &[&[u8]], durable: bool) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        let flags = if durable && self.direct { libc::RWF_DSYNC } else { 0 };
        let (mut first, mut done) = (0, 0);
        while first < pieces.len() {
            let mut v: Vec<_> = pieces[first..].iter().take(1024).map(|p| (p.as_ptr(), p.len())).collect();
            v[0] = (pieces[first][done..].as_ptr(), pieces[first].len() - done);
            let v: Vec<_> = v.iter().map(|p| libc::iovec { iov_base: p.0 as *mut _, iov_len: p.1 }).collect();
            // SAFETY: `v` describes memory that is borrowed for the whole call.
            let n = unsafe { libc::pwritev2(self.file.as_raw_fd(), v.as_ptr(), v.len() as i32, at as i64, flags) };
            if n < 0 {
                match io::Error::last_os_error() {
                    e if e.kind() == io::ErrorKind::Interrupted => continue,
                    e => return Err(e),
                }
            }
            if n == 0 || self.direct && !(n as usize).is_multiple_of(BLOCK) {
                return Err(io::ErrorKind::WriteZero.into());
            }
            at += n as u64;
            done += n as usize;
            while first < pieces.len() && done >= pieces[first].len() {
                done -= pieces[first].len();
                first += 1;
            }
        }
        if durable && !self.direct { self.file.sync_data() } else { Ok(()) }
    }

    #[cfg(not(target_os = "linux"))]
    fn write(&self, mut at: u64, pieces: &[&[u8]], durable: bool) -> io::Result<()> {
        for p in pieces {
            put(&self.file, at, p)?;
            at += p.len() as u64;
        }
        if durable { self.file.sync_data() } else { Ok(()) }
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
    fn next(&mut self, after: Cursor) -> io::Result<Option<(Kept, Cursor)>> {
        let Reader { chunk, place, size, ahead, from, have } = self;
        let found = journal::next(*place, *size, after, |at, out| {
            if at < *from || at + out.len() as u64 > *from + *have as u64 {
                if out.len() > ahead.len() {
                    return get(&chunk.file, at, out);
                }
                *have = ((*size - at) as usize).min(ahead.len());
                *from = at;
                get(&chunk.file, at, &mut ahead[..*have])?;
            }
            let start = (at - *from) as usize;
            out.copy_from_slice(&ahead[start..start + out.len()]);
            Ok(())
        })?;
        if let Some((group, _)) = &found {
            place.pos += group.len as u64;
        }
        Ok(found)
    }
}

/// Holds the number of the last segment that is on disk for certain. Without the file all of them are.
const FLUSHED: &str = "flushed";

impl Disk {
    pub fn open(data: &Path, size: u64, durable: bool) -> io::Result<Disk> {
        let flushed = match std::fs::read(data.join(FLUSHED)) {
            Ok(b) => {
                let sound = b.split_at_checked(8).filter(|(n, crc)| crc32c::crc32c(n).to_le_bytes() == **crc);
                let number = sound.map(|(n, _)| u64::from_le_bytes(n.try_into().unwrap()));
                number.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "the file `flushed` is damaged"))?
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => u64::MAX,
            Err(e) => return Err(e),
        };
        let limit = system_limit().unwrap_or(1 << 30).max(LEAST);
        let disk = Disk {
            data: data.into(),
            log: data.join("log"),
            size,
            durable,
            flushed: AtomicU64::new(flushed),
            chunks: Mutex::default(),
            changed: Condvar::new(),
            behind: Mutex::default(),
            written: Condvar::new(),
            bytes: AtomicU64::new(0),
            limit,
            most: AtomicU64::new(limit),
            speed: Mutex::new((1e9, None)),
            closed: Mutex::default(),
            open: Mutex::default(),
            hurry: AtomicBool::new(false),
        };
        std::fs::create_dir_all(&disk.log)?;
        // What an interrupted run left half written.
        for e in std::fs::read_dir(&disk.log)? {
            let p = e?.path();
            if p.extension().is_some_and(|x| x == "new") {
                std::fs::remove_file(p)?;
            }
        }
        sync_folder(data)?;
        Ok(disk)
    }

    fn lane(&self, lane: Lane) -> PathBuf {
        self.log.join(format!("{:020}-{}.chunk", lane.0, lane.1))
    }

    /// The segment's own file.
    fn own(&self, id: u64, index: bool) -> PathBuf {
        self.log.join(format!("{id:020}.{}", if index { "index" } else { "segment" }))
    }

    /// Opens a file to write to: around the page cache if a write has to be on disk at once and the system can do that, else through it.
    fn file_for_writes(&self, path: PathBuf) -> io::Result<Chunk> {
        let (file, direct) = match open(&path, self.durable) {
            Ok(f) => (f, self.durable),
            Err(_) => (open(&path, false)?, false),
        };
        Ok(Chunk { path, file, direct })
    }

    // ---- The journal.

    /// Reads the journal from behind the last segment on, and hands over every group.
    pub fn recover(
        &self,
        segment: u64,
        mut cursor: Cursor,
        mut take: impl FnMut(Kept, Cursor) -> io::Result<()>,
    ) -> io::Result<()> {
        let (mut lanes, mut indexes) = (BTreeSet::new(), BTreeSet::new());
        for e in std::fs::read_dir(&self.log)? {
            match kind(&e?.path()) {
                Some((id, Kind::Lane(lane))) => drop(lanes.insert((id, lane))),
                Some((id, Kind::Index)) => drop(indexes.insert(id)),
                _ => {}
            }
        }
        // Up to the last segment, only an index still needs the files of its chunk.
        let later = lanes.split_off(&(segment + 1, 0));
        let mut old: Vec<Lane> = lanes.into_iter().filter(|l| !indexes.contains(&l.0)).collect();
        let mut chunks = Chunks { newest: segment, ..Default::default() };
        for lane in later {
            chunks.files.insert(lane, Arc::new(self.file_for_writes(self.lane(lane))?));
        }
        loop {
            let number = chunks.newest + 1;
            let mut readers = Vec::new();
            for (&(chunk, lane), c) in chunks.files.range((number, 0)..(number + 1, 0)) {
                let place = Place { chunk, lane, pos: 0 };
                let size = c.file.metadata()?.len();
                readers.push(Reader { chunk: c.clone(), place, size, ahead: Buf::new(STEP), from: 0, have: 0 });
            }
            let before = cursor.seq;
            'chain: loop {
                for r in &mut readers {
                    if let Some((group, after)) = r.next(cursor)? {
                        cursor = after;
                        take(group, after)?;
                        continue 'chain;
                    }
                }
                break;
            }
            if cursor.seq == before {
                break;
            }
            chunks.newest = number;
        }
        // What lies behind the end of the journal was never confirmed. Such files are as good as new, if they have the right size.
        for (lane, c) in chunks.files.split_off(&(chunks.newest + 1, 0)) {
            if self.durable && c.file.metadata()?.len() == self.size && lane.1 == 0 && lane.0 <= chunks.newest + READY {
                chunks.files.insert(lane, c);
            } else {
                old.push(lane);
            }
        }
        chunks.made = chunks.files.last_key_value().map_or(chunks.newest, |f| f.0.0);
        // What an earlier run wrote may still be on its way to the disk, and from now on more is built on it.
        let mut last = segment;
        for id in self.list()?.into_iter().filter(|id| *id > self.flushed.load(Relaxed)) {
            self.files(id)?.iter().try_for_each(|p| File::open(p)?.sync_all())?;
            last = id;
        }
        chunks.files.values().try_for_each(|c| c.file.sync_all())?;
        sync_folder(&self.log)?;
        if self.durable {
            self.flushed.store(u64::MAX, Relaxed);
            if std::fs::remove_file(self.data.join(FLUSHED)).is_ok() {
                sync_folder(&self.data)?;
            }
        } else {
            self.mark(last)?;
        }
        self.discard(old, &mut chunks)?;
        *self.chunks.lock().unwrap() = chunks;
        Ok(())
    }

    /// All files of a segment.
    fn files(&self, id: u64) -> io::Result<Vec<PathBuf>> {
        let own = self.own(id, false);
        if own.try_exists()? {
            return Ok(vec![own]);
        }
        let mut all = vec![self.own(id, true)];
        for lane in 0.. {
            let path = self.lane((id, lane));
            if !path.try_exists()? {
                break;
            }
            all.push(path);
        }
        Ok(all)
    }

    /// Files of chunks that nobody needs any more are kept for the next chunks or deleted.
    fn discard(&self, old: Vec<Lane>, chunks: &mut Chunks) -> io::Result<()> {
        for lane in old {
            let path = self.lane(lane);
            if self.durable && chunks.spare.len() < SPARE && std::fs::metadata(&path)?.len() == self.size {
                chunks.spare.push(lane);
            } else {
                std::fs::remove_file(path)?;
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
        let first = !path.exists();
        let to = if first { path.with_extension("new") } else { path.clone() };
        let file = OpenOptions::new().write(true).create(true).truncate(false).open(&to)?;
        put(&file, 0, &b)?;
        file.sync_all()?;
        if first {
            std::fs::rename(to, path)?;
            sync_folder(&self.data)?;
        }
        self.flushed.store(segment, Relaxed);
        Ok(())
    }

    /// Makes the file for a chunk: from an old one, or a new one whose blocks are all written once.
    fn make(&self, number: u64, old: Option<Lane>, slowly: impl Fn() -> bool) -> io::Result<Chunk> {
        let path = self.lane((number, 0));
        if let Some(old) = old {
            std::fs::rename(self.lane(old), &path)?;
            sync_folder(&self.log)?;
            return self.file_for_writes(path);
        }
        let new = path.with_extension("new");
        let mut chunk = self.file_for_writes(new.clone())?;
        reserve(&chunk.file, self.size);
        chunk.file.set_len(self.size)?;
        let mut zeros = Buf::new(STEP);
        zeros.fill(0);
        for at in (0..self.size).step_by(STEP) {
            let n = (self.size - at).min(STEP as u64) as usize;
            chunk.write(at, &[&zeros[..n]], false)?;
            if slowly() {
                if (at + n as u64).is_multiple_of(FLUSH) {
                    chunk.file.sync_data()?;
                }
                thread::sleep(PAUSE);
            }
        }
        chunk.file.sync_all()?;
        std::fs::rename(&new, &path)?;
        sync_folder(&self.log)?;
        chunk.path = path;
        Ok(chunk)
    }

    /// Keeps chunks ready for the journal, for as long as the server runs. Only for writes that wait for the disk.
    pub fn make_ready(&self) {
        let mut told = false;
        loop {
            let (number, old) = {
                let mut c = self.chunks.lock().unwrap();
                loop {
                    if c.made < c.newest + READY {
                        break (c.made + 1, c.spare.pop());
                    }
                    c = self.changed.wait(c).unwrap();
                }
            };
            let slowly = || {
                let c = self.chunks.lock().unwrap();
                !self.hurry.load(Relaxed) && number > c.newest + 1 && c.pace > LONG
            };
            match self.make(number, old, slowly) {
                Ok(chunk) => {
                    told = false;
                    let mut c = self.chunks.lock().unwrap();
                    c.files.insert((number, 0), Arc::new(chunk));
                    c.made = number;
                    self.changed.notify_all();
                }
                Err(e) => {
                    if !std::mem::replace(&mut told, true) {
                        eprintln!("No new file for the journal: {e}. Producers wait once the last one is full.");
                    }
                    let _ = std::fs::remove_file(self.lane((number, 0)).with_extension("new"));
                    thread::sleep(Duration::from_secs(1));
                }
            }
        }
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
        let (pieces, kept) = job.gather(if chunk.direct { usize::MAX } else { LARGE });
        let pieces: Vec<&[u8]> = pieces.iter().map(|p| &p[..]).collect();
        let begin = Instant::now();
        chunk.write(job.place.pos, &pieces, self.durable)?;
        if !self.durable {
            let bytes = self.bytes.fetch_add(job.len as u64, Relaxed) + job.len as u64;
            if begin.elapsed() > SLOW {
                self.most.store((bytes / 4 * 3).max(LEAST), Relaxed);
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
        let (mut open, mut done, mut names) = (Vec::<Arc<Chunk>>::new(), Vec::<Closed>::new(), false);
        let (mut last, mut rest) = (Instant::now(), REST);
        loop {
            // Not everything at once, so that others can go on writing in the meantime.
            let most = self.most.load(Relaxed) / 16;
            let (parts, bytes) = {
                let none = |b: &mut Behind| b.parts.is_empty() && b.segments.is_empty() && open.is_empty();
                let mut b = self.written.wait_while(self.behind.lock().unwrap(), none).unwrap();
                let (mut count, mut bytes) = (0, 0);
                while let Some(p) = b.parts.get(count).filter(|p| count == 0 || bytes + p.2 <= most) {
                    (count, bytes) = (count + 1, bytes + p.2);
                }
                let parts: Vec<_> = b.parts.drain(..count).collect();
                let first = b.parts.iter().map(|p| p.1.chunk).min().unwrap_or(u64::MAX);
                done.extend(b.segments.extract_if(.., |s| s.id < first));
                names |= std::mem::take(&mut b.names);
                (parts, bytes)
            };
            if bytes > 0 {
                self.speed.lock().unwrap().1 = Some(Instant::now());
            }
            // First all writes begin, so that the disk has as much as possible to do at the same time.
            parts.iter().for_each(|(chunk, place, len)| hand_over(&chunk.file, place.pos, *len, false));
            parts.iter().for_each(|(chunk, place, len)| hand_over(&chunk.file, place.pos, *len, true));
            for (chunk, ..) in parts {
                if !open.iter().any(|c| Arc::ptr_eq(c, &chunk)) {
                    open.push(chunk);
                }
            }
            if last.elapsed() >= if self.has_room() { rest } else { BUSY_REST } {
                let begin = Instant::now();
                open.drain(..).try_for_each(|c| c.file.sync_data())?;
                done.iter().try_for_each(|s| s.file.file.sync_all())?;
                if std::mem::take(&mut names) {
                    sync_folder(&self.log)?;
                }
                if let Some(last) = done.last() {
                    self.mark(last.id)?;
                    let old = done.drain(..).flat_map(|s| s.old).collect();
                    self.discard(old, &mut self.chunks.lock().unwrap())?;
                }
                // It takes a tenth of the time at most.
                (last, rest) = (Instant::now(), (begin.elapsed() * 9).clamp(REST, BUSY_REST));
            }
            if bytes > 0 {
                self.speed(bytes);
                self.bytes.fetch_sub(bytes, Relaxed);
                // Bit by bit it tries whether the system takes more by now.
                let most = self.most.load(Relaxed);
                self.most.store((most + most / 16).min(self.limit), Relaxed);
            }
            if bytes < LEAST / 8 {
                thread::sleep(REST);
            }
        }
    }

    // ---- Segments.

    /// A file of a segment, for reading.
    fn file(&self, id: u64, which: u32) -> io::Result<Arc<File>> {
        let mut open = self.open.lock().unwrap();
        let f = match open.iter().position(|o| o.0 == (id, which)) {
            Some(i) => open.remove(i).1,
            None if which > 0 => Arc::new(File::open(self.lane((id, which - 1)))?),
            None => Arc::new(File::open(self.own(id, false)).or_else(|_| File::open(self.own(id, true)))?),
        };
        open.insert(0, ((id, which), f.clone()));
        open.truncate(OPEN);
        Ok(f)
    }
}

impl Store for Disk {
    fn list(&self) -> io::Result<Vec<u64>> {
        let mut all = Vec::new();
        for e in std::fs::read_dir(&self.log)? {
            all.extend(kind(&e?.path()).filter(|k| !matches!(k.1, Kind::Lane(_))).map(|k| k.0));
        }
        all.sort_unstable();
        Ok(all)
    }

    fn create(&self, id: u64, index: bool, size: u64) -> io::Result<Box<dyn Sink + '_>> {
        let file = self.file_for_writes(self.own(id, index).with_extension("new"))?;
        if self.durable {
            reserve(&file.file, size);
        }
        Ok(Box::new(Growing { disk: self, file: Arc::new(file), id, index, buf: Buf::new(STEP), have: 0, at: 0 }))
    }

    fn commit(&self, ids: &[u64]) -> io::Result<()> {
        let mut closed = std::mem::take(&mut *self.closed.lock().unwrap());
        if self.durable {
            // All at once, because the disk can then answer them with one flush.
            thread::scope(|s| {
                let all: Vec<_> = closed.iter().map(|c| s.spawn(|| c.file.file.sync_all())).collect();
                all.into_iter().try_for_each(|t| t.join().unwrap())
            })?;
        }
        for c in &closed {
            std::fs::rename(&c.file.path, self.own(c.id, c.index))?;
        }
        if self.durable {
            sync_folder(&self.log)?;
        }
        let mut chunks = self.chunks.lock().unwrap();
        for c in closed.iter_mut().filter(|c| ids.contains(&c.id)) {
            let lanes: Vec<Lane> = chunks.files.range((c.id, 0)..(c.id + 1, 0)).map(|f| *f.0).collect();
            lanes.iter().for_each(|l| drop(chunks.files.remove(l)));
            if !c.index {
                c.old = lanes;
            }
        }
        if self.durable {
            self.discard(closed.into_iter().flat_map(|c| c.old).collect(), &mut chunks)?;
            self.changed.notify_all();
        } else {
            let mut b = self.behind.lock().unwrap();
            b.segments.extend(closed);
            b.names = true;
            self.written.notify_all();
        }
        Ok(())
    }

    fn flushed(&self) -> u64 {
        self.flushed.load(Relaxed)
    }

    fn revert(&self, id: u64) -> io::Result<()> {
        self.open.lock().unwrap().retain(|o| o.0.0 != id);
        std::fs::remove_file(self.own(id, false)).or_else(|_| std::fs::remove_file(self.own(id, true)))
    }

    fn size(&self, id: u64) -> io::Result<u64> {
        Ok(self.file(id, 0)?.metadata()?.len())
    }

    fn read(&self, id: u64, pos: u64, out: &mut [u8]) -> io::Result<()> {
        get(&*self.file(id, (pos >> FILE) as u32)?, pos & ((1 << FILE) - 1), out)
    }

    fn remove(&self, id: u64) -> io::Result<()> {
        let files = self.files(id)?;
        std::fs::remove_file(&files[0])?;
        self.open.lock().unwrap().retain(|o| o.0.0 != id);
        let lanes: Vec<Lane> = files[1..].iter().enumerate().map(|(i, _)| (id, i as u32)).collect();
        if lanes.is_empty() {
            return Ok(());
        }
        // The index has to be gone for good before anything new is written to the files it points to.
        sync_folder(&self.log)?;
        self.discard(lanes, &mut self.chunks.lock().unwrap())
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
                self.file.write(self.at, &[&self.buf], false)?;
                (self.at, self.have) = (self.at + STEP as u64, 0);
                if self.disk.durable && self.at.is_multiple_of(FLUSH) {
                    self.file.file.sync_data()?;
                }
                if self.disk.durable && !self.disk.hurry.load(Relaxed) {
                    thread::sleep(PAUSE);
                }
            }
        }
        Ok(())
    }

    fn close(mut self: Box<Self>) -> io::Result<()> {
        // Direct writes come in whole blocks. The extra zeros at the end are cut off again.
        let end = if self.file.direct { blocks(self.have) } else { self.have };
        self.buf[self.have..end].fill(0);
        self.file.write(self.at, &[&self.buf[..end]], false)?;
        self.file.file.set_len(self.at + self.have as u64)?;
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

    pub fn is_empty(&self) -> bool {
        self.jobs.lock().unwrap().is_empty()
    }

    /// One job, if there is any right now.
    pub fn take(&self) -> Option<T> {
        self.jobs.lock().unwrap().pop_front()
    }

    /// Waits for a job.
    pub fn next(&self) -> T {
        let jobs = self.jobs.lock().unwrap();
        self.more.wait_while(jobs, |j| j.is_empty()).unwrap().pop_front().unwrap()
    }

    /// Everything there is, at least one.
    pub fn all(&self) -> Vec<T> {
        let jobs = self.jobs.lock().unwrap();
        self.more.wait_while(jobs, |j| j.is_empty()).unwrap().drain(..).collect()
    }
}
