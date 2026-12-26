//! The files: chunks of the journal in one folder, segments in another.
//!
//! There are two promises. With the first, a write is on disk before it counts. Then a chunk is only used once all its blocks were written
//! before. A write into fresh space would make the file system record that the space is taken now, which costs a second write and a second flush
//! each time. So a thread makes the next chunks ready ahead of time, and the files of deleted segments are used again.
//!
//! With the second promise, a write counts once the system has it, as with Kafka. It survives a crash of this program but not of the machine. A
//! thread flushes behind the writes. The file `flushed` says up to which segment everything is on disk, and a start checks what comes after it.
use crate::{
    archive::{Sink, Store},
    buf::{BLOCK, Buf, blocks},
    journal::{self, Cursor, Job},
};
use std::{
    collections::VecDeque,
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

/// Chunks that are made ready ahead of time, and how many files of deleted segments wait at most for their next use.
const READY: usize = 2;
const SPARE: usize = 8;
/// Segments that stay open for reading.
const OPEN: usize = 128;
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

struct Chunk {
    path: PathBuf,
    file: File,
    /// The file goes around the page cache, so a write can carry its own promise to be on disk.
    direct: bool,
}

#[derive(Default)]
struct Chunks {
    /// Those in the journal, by number.
    used: Vec<(u64, Arc<Chunk>)>,
    ready: Vec<Arc<Chunk>>,
    /// When the last one was taken into use, and how long after the one before it.
    taken: Option<Instant>,
    pace: Duration,
    /// The name for the next file. It says nothing about its place in the journal, the content does.
    name: u64,
}

/// What has to be flushed, if writes do not wait for it.
#[derive(Default)]
struct Unflushed {
    chunks: Vec<Arc<Chunk>>,
    segments: Vec<(u64, Arc<Chunk>)>,
    /// Chunks that can be used again once the segments are on disk.
    free: Vec<Arc<Chunk>>,
}

pub struct Disk {
    data: PathBuf,
    journal: PathBuf,
    segments: PathBuf,
    /// Bytes in a chunk.
    size: u64,
    /// A write is on disk before it counts.
    pub durable: bool,
    /// Every segment up to this one is on disk for certain.
    flushed: AtomicU64,
    chunks: Mutex<Chunks>,
    changed: Condvar,
    unflushed: Mutex<Unflushed>,
    written: Condvar,
    /// Complete segments that still have to get their name.
    closed: Mutex<Vec<(u64, Arc<Chunk>)>>,
    /// Recently read segments, the last one first.
    open: Mutex<Vec<(u64, Arc<File>)>>,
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

/// The number in the name of a file for a chunk.
fn chunk_name(path: &Path) -> Option<u64> {
    path.file_name()?.to_str()?.strip_suffix(".chunk")?.parse().ok()
}

/// A new file is only there for good when its folder is on disk too.
fn sync_folder(folder: &Path) -> io::Result<()> {
    if cfg!(unix) { File::open(folder)?.sync_all() } else { Ok(()) }
}

impl Chunk {
    /// Returns when the bytes are on disk, if that is wanted, or when the disk has them.
    #[allow(unused_mut)]
    fn write(&self, mut at: u64, mut bytes: &[u8], durable: bool) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        while self.direct && !bytes.is_empty() {
            use std::os::fd::AsRawFd;
            let v = libc::iovec { iov_base: bytes.as_ptr() as *mut _, iov_len: bytes.len() };
            let flags = if durable { libc::RWF_DSYNC } else { 0 };
            // SAFETY: `v` describes memory that is borrowed for the whole call.
            let n = unsafe { libc::pwritev2(self.file.as_raw_fd(), &v, 1, at as i64, flags) };
            match n {
                1.. if (n as usize).is_multiple_of(BLOCK) => (at, bytes) = (at + n as u64, &bytes[n as usize..]),
                0.. => return Err(io::ErrorKind::WriteZero.into()),
                _ => match io::Error::last_os_error() {
                    e if e.kind() == io::ErrorKind::Interrupted => {}
                    e => return Err(e),
                },
            }
        }
        if bytes.is_empty() {
            return Ok(());
        }
        put(&self.file, at, bytes)?;
        if durable { self.file.sync_data() } else { Ok(()) }
    }

    /// A reader for the start of the server. It reads ahead, because groups can be small and there can be many.
    fn reader(&self, size: u64) -> impl FnMut(u64, &mut [u8]) -> io::Result<()> + '_ {
        let (mut ahead, mut from, mut have) = (Buf::new(4 << 20), 0u64, 0usize);
        move |at, out| {
            if at < from || at + out.len() as u64 > from + have as u64 {
                if out.len() > ahead.len() {
                    return get(&self.file, at, out);
                }
                have = ((size - at) as usize).min(ahead.len());
                from = at;
                get(&self.file, at, &mut ahead[..have])?;
            }
            let start = (at - from) as usize;
            out.copy_from_slice(&ahead[start..start + out.len()]);
            Ok(())
        }
    }
}

/// Holds the number of the last segment that is on disk for certain. Without the file all of them are.
const FLUSHED: &str = "flushed";

impl Disk {
    /// Opens a file to write to: around the page cache if a write has to be on disk at once and the system can do that, else through it.
    fn file_for_writes(&self, path: &Path) -> io::Result<Chunk> {
        let (file, direct) = match open(path, self.durable) {
            Ok(f) => (f, self.durable),
            Err(_) => (open(path, false)?, false),
        };
        Ok(Chunk { path: path.into(), file, direct })
    }

    pub fn open(data: &Path, size: u64, durable: bool) -> io::Result<Disk> {
        let flushed = match std::fs::read(data.join(FLUSHED)) {
            Ok(b) => {
                let sound = b.split_at_checked(8).filter(|(n, crc)| crc32c::crc32c(n).to_le_bytes() == **crc);
                sound.map_or(0, |(n, _)| u64::from_le_bytes(n.try_into().unwrap()))
            }
            Err(_) => u64::MAX,
        };
        let disk = Disk {
            data: data.into(),
            flushed: AtomicU64::new(flushed),
            journal: data.join("journal"),
            segments: data.join("segments"),
            size,
            durable,
            chunks: Mutex::default(),
            changed: Condvar::new(),
            unflushed: Mutex::default(),
            written: Condvar::new(),
            closed: Mutex::default(),
            open: Mutex::default(),
            hurry: AtomicBool::new(false),
        };
        for folder in [&disk.journal, &disk.segments] {
            std::fs::create_dir_all(folder)?;
            // What an interrupted run left half written.
            for e in std::fs::read_dir(folder)? {
                let p = e?.path();
                if p.extension().is_some_and(|x| x == "new") {
                    std::fs::remove_file(p)?;
                }
            }
        }
        sync_folder(data)?;
        Ok(disk)
    }

    // ---- The journal.

    /// Reads the journal from behind the last segment on, and hands over every group with the number of its chunk. Files that are not part of
    /// it are free for new chunks.
    pub fn recover(
        &self,
        segment: u64,
        mut cursor: Cursor,
        mut take: impl FnMut(u64, Arc<Buf>, Cursor) -> io::Result<()>,
    ) -> io::Result<()> {
        let (mut files, mut chunks) = (Vec::new(), Chunks::default());
        for e in std::fs::read_dir(&self.journal)? {
            let path = e?.path();
            let Some(name) = chunk_name(&path) else { continue };
            chunks.name = chunks.name.max(name + 1);
            let c = self.file_for_writes(&path)?;
            let size = c.file.metadata()?.len();
            files.push((c, size.min(self.size)));
        }
        let mut number = segment;
        loop {
            let mut next = None;
            for (i, (c, size)) in files.iter().enumerate() {
                if let Some(first) = journal::next(*size, 0, cursor, |at, out| get(&c.file, at, out))? {
                    next = Some((i, first));
                    break;
                }
            }
            let Some((i, first)) = next else { break };
            let (chunk, size) = files.swap_remove(i);
            number += 1;
            {
                let (mut pos, mut next, mut read) = (0, Some(first), chunk.reader(size));
                while let Some((group, after)) = next {
                    (pos, cursor) = (pos + group.len() as u64, after);
                    take(number, group, after)?;
                    next = journal::next(size, pos, cursor, &mut read)?;
                }
            }
            chunks.used.push((number, Arc::new(chunk)));
        }
        for (c, size) in files {
            if size == self.size && chunks.ready.len() < SPARE {
                c.file.set_len(size)?;
                chunks.ready.push(Arc::new(c));
            } else {
                std::fs::remove_file(&c.path)?;
            }
        }
        if chunks.used.is_empty() && chunks.ready.is_empty() {
            chunks.ready.push(Arc::new(self.make(chunks.name, || false)?));
            chunks.name += 1;
        }
        // What an earlier run wrote may still be on its way to the disk, and from now on more is built on it.
        let unsure = self.list()?.into_iter().filter(|id| *id > self.flushed.load(Relaxed));
        let last = unsure.map(|id| File::open(self.name(id))?.sync_all().map(|_| id)).last().transpose()?;
        chunks.used.iter().try_for_each(|c| c.1.file.sync_all())?;
        sync_folder(&self.segments)?;
        sync_folder(&self.journal)?;
        *self.chunks.lock().unwrap() = chunks;
        if self.durable {
            self.flushed.store(u64::MAX, Relaxed);
            if std::fs::remove_file(self.data.join(FLUSHED)).is_ok() {
                sync_folder(&self.data)?;
            }
            return Ok(());
        }
        self.mark(last.unwrap_or(segment))
    }

    /// Records that everything up to this segment is on disk.
    fn mark(&self, segment: u64) -> io::Result<()> {
        let path = self.data.join(FLUSHED);
        let new = !path.exists();
        let mut b = segment.to_le_bytes().to_vec();
        b.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
        let file = OpenOptions::new().write(true).create(true).truncate(false).open(path)?;
        put(&file, 0, &b)?;
        file.sync_all()?;
        self.flushed.store(segment, Relaxed);
        if new { sync_folder(&self.data) } else { Ok(()) }
    }

    /// Makes a file for a chunk. Every block of it is written once, unless writes do not wait for the disk anyway.
    fn make(&self, name: u64, slowly: impl Fn() -> bool) -> io::Result<Chunk> {
        let path = self.journal.join(format!("{name:010}.chunk"));
        let mut chunk = self.file_for_writes(&path.with_extension("new"))?;
        reserve(&chunk.file, self.size);
        chunk.file.set_len(self.size)?;
        if self.durable {
            let mut zeros = Buf::new(STEP);
            zeros.fill(0);
            for at in (0..self.size).step_by(STEP) {
                let n = (self.size - at).min(STEP as u64) as usize;
                chunk.write(at, &zeros[..n], false)?;
                if slowly() {
                    if (at + n as u64).is_multiple_of(FLUSH) {
                        chunk.file.sync_data()?;
                    }
                    thread::sleep(PAUSE);
                }
            }
        }
        if self.durable {
            chunk.file.sync_all()?;
        }
        std::fs::rename(&chunk.path, &path)?;
        if self.durable {
            sync_folder(&self.journal)?;
        }
        chunk.path = path;
        Ok(chunk)
    }

    /// Keeps chunks ready for the journal, for as long as the server runs.
    pub fn make_ready(&self) {
        let mut told = false;
        loop {
            let name = {
                let mut c = self.chunks.lock().unwrap();
                while c.ready.len() >= READY {
                    c = self.changed.wait(c).unwrap();
                }
                c.name += 1;
                c.name - 1
            };
            let slowly = || {
                let c = self.chunks.lock().unwrap();
                !self.hurry.load(Relaxed) && c.ready.len() + 1 >= READY && c.pace > LONG
            };
            match self.make(name, slowly) {
                Ok(chunk) => {
                    told = false;
                    self.chunks.lock().unwrap().ready.push(Arc::new(chunk));
                    self.changed.notify_all();
                }
                Err(e) => {
                    if !std::mem::replace(&mut told, true) {
                        eprintln!("No new file for the journal: {e}. Producers wait once the last ones are full.");
                    }
                    let _ = std::fs::remove_file(self.journal.join(format!("{name:010}.new")));
                    thread::sleep(Duration::from_secs(1));
                }
            }
        }
    }

    /// The file of a chunk. The first group of a chunk decides which file that is.
    fn chunk(&self, number: u64) -> Arc<Chunk> {
        let mut c = self.chunks.lock().unwrap();
        loop {
            if let Some(u) = c.used.iter().find(|u| u.0 == number) {
                return u.1.clone();
            }
            if let Some(r) = c.ready.pop() {
                c.pace = c.taken.replace(Instant::now()).map_or(Duration::MAX, |t| t.elapsed());
                c.used.push((number, r));
                self.changed.notify_all();
            } else {
                c = self.changed.wait(c).unwrap();
            }
        }
    }

    /// Carries out one job and returns the group, which stays in memory for consumers.
    pub fn run(&self, job: &Job) -> io::Result<Buf> {
        let mut group = Buf::new(job.len);
        job.fill(&mut group);
        let chunk = self.chunk(job.chunk);
        if self.durable {
            chunk.write(job.pos, &group, true)?;
            return Ok(group);
        }
        chunk.write(job.pos, &group, false)?;
        let mut u = self.unflushed.lock().unwrap();
        if !u.chunks.iter().any(|c| Arc::ptr_eq(c, &chunk)) {
            u.chunks.push(chunk);
            self.written.notify_all();
        }
        Ok(group)
    }

    /// Flushes behind the writes, again and again.
    pub fn flush(&self) -> io::Result<()> {
        let mut last = 0;
        loop {
            let todo = {
                let u = self.unflushed.lock().unwrap();
                let none = |u: &mut Unflushed| u.chunks.is_empty() && u.segments.is_empty();
                std::mem::take(&mut *self.written.wait_while(u, none).unwrap())
            };
            let begin = Instant::now();
            todo.chunks.iter().try_for_each(|c| c.file.sync_data())?;
            todo.segments.iter().try_for_each(|c| c.1.file.sync_all())?;
            // A file made since the last time also has to be found again.
            let name = self.chunks.lock().unwrap().name;
            if std::mem::replace(&mut last, name) != name {
                sync_folder(&self.journal)?;
            }
            if let Some((last, _)) = todo.segments.last() {
                sync_folder(&self.segments)?;
                self.mark(*last)?;
                self.chunks.lock().unwrap().ready.extend(todo.free);
                self.changed.notify_all();
            }
            thread::sleep(REST.saturating_sub(begin.elapsed()));
        }
    }

    // ---- Segments.

    fn name(&self, id: u64) -> PathBuf {
        self.segments.join(format!("{id:020}.segment"))
    }

    fn file(&self, id: u64) -> io::Result<Arc<File>> {
        let mut open = self.open.lock().unwrap();
        let f = match open.iter().position(|o| o.0 == id) {
            Some(i) => open.remove(i).1,
            None => Arc::new(File::open(self.name(id))?),
        };
        open.insert(0, (id, f.clone()));
        open.truncate(OPEN);
        Ok(f)
    }

    /// Uses the file of a deleted segment for the journal, if it is large enough and nobody reads from it.
    fn reuse(&self, id: u64) -> io::Result<bool> {
        let mut open = self.open.lock().unwrap();
        let old = self.name(id);
        let read = open.iter().position(|o| o.0 == id).is_some_and(|i| Arc::strong_count(&open.remove(i).1) > 1);
        let mut chunks = self.chunks.lock().unwrap();
        if read || chunks.ready.len() >= SPARE || std::fs::metadata(&old)?.len() < self.size {
            return Ok(false);
        }
        let path = self.journal.join(format!("{:010}.chunk", chunks.name));
        chunks.name += 1;
        drop(chunks);
        std::fs::rename(&old, &path)?;
        drop(open);
        // Before anything new is written, the file must be gone from the segments for good.
        sync_folder(&self.segments)?;
        sync_folder(&self.journal)?;
        let chunk = self.file_for_writes(&path)?;
        chunk.file.set_len(self.size)?;
        self.chunks.lock().unwrap().ready.push(Arc::new(chunk));
        self.changed.notify_all();
        Ok(true)
    }
}

impl Store for Disk {
    fn list(&self) -> io::Result<Vec<u64>> {
        let mut all = Vec::new();
        for e in std::fs::read_dir(&self.segments)? {
            all.extend(e?.file_name().to_str().and_then(|n| n.strip_suffix(".segment")?.parse::<u64>().ok()));
        }
        all.sort_unstable();
        Ok(all)
    }

    fn create(&self, id: u64, size: u64) -> io::Result<Box<dyn Sink + '_>> {
        let to = Arc::new(self.file_for_writes(&self.name(id).with_extension("new"))?);
        reserve(&to.file, size);
        Ok(Box::new(Growing { disk: self, to, id, buf: Buf::new(STEP), have: 0, at: 0 }))
    }

    fn keep(&self, id: u64) -> io::Result<(Box<dyn Sink + '_>, u64)> {
        let to = self.chunk(id);
        Ok((Box::new(Growing { disk: self, to, id, buf: Buf::new(STEP), have: 0, at: self.size }), self.size))
    }

    fn commit(&self, ids: &[u64]) -> io::Result<()> {
        let closed = std::mem::take(&mut *self.closed.lock().unwrap());
        if self.durable {
            // All at once, because the disk can then answer them with one flush.
            thread::scope(|s| {
                let all: Vec<_> = closed.iter().map(|(_, c)| s.spawn(|| c.file.sync_all())).collect();
                all.into_iter().try_for_each(|t| t.join().unwrap())
            })?;
        }
        for (id, c) in &closed {
            std::fs::rename(&c.path, self.name(*id))?;
        }
        if self.durable {
            sync_folder(&self.segments)?;
            sync_folder(&self.journal)?;
        }
        let mut chunks = self.chunks.lock().unwrap();
        let (done, used): (Vec<_>, _) = std::mem::take(&mut chunks.used).into_iter().partition(|u| ids.contains(&u.0));
        chunks.used = used;
        // Those that did not turn into a segment themselves are still in their folder and can be used again.
        let free = done.into_iter().map(|u| u.1).filter(|c| c.path.exists());
        if self.durable {
            chunks.ready.extend(free);
            self.changed.notify_all();
        } else {
            let mut u = self.unflushed.lock().unwrap();
            u.free.extend(free);
            u.segments.extend(closed);
            self.written.notify_all();
        }
        Ok(())
    }

    fn flushed(&self) -> u64 {
        self.flushed.load(Relaxed)
    }

    fn revert(&self, id: u64) -> io::Result<()> {
        self.open.lock().unwrap().retain(|o| o.0 != id);
        let highest = std::fs::read_dir(&self.journal)?.flatten().filter_map(|e| chunk_name(&e.path())).max();
        std::fs::rename(self.name(id), self.journal.join(format!("{:010}.chunk", highest.map_or(0, |n| n + 1))))
    }

    fn size(&self, id: u64) -> io::Result<u64> {
        Ok(self.file(id)?.metadata()?.len())
    }

    fn read(&self, id: u64, pos: u64, out: &mut [u8]) -> io::Result<()> {
        get(&*self.file(id)?, pos, out)
    }

    fn remove(&self, id: u64) -> io::Result<()> {
        if self.reuse(id)? { Ok(()) } else { std::fs::remove_file(self.name(id)) }
    }
}

/// A segment that is being written.
struct Growing<'a> {
    disk: &'a Disk,
    to: Arc<Chunk>,
    id: u64,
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
                self.to.write(self.at, &self.buf, false)?;
                (self.at, self.have) = (self.at + STEP as u64, 0);
                if self.disk.durable && self.at.is_multiple_of(FLUSH) {
                    self.to.file.sync_data()?;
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
        let end = if self.to.direct { blocks(self.have) } else { self.have };
        self.buf[self.have..end].fill(0);
        self.to.write(self.at, &self.buf[..end], false)?;
        self.to.file.set_len(self.at + self.have as u64)?;
        self.disk.closed.lock().unwrap().push((self.id, self.to.clone()));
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
