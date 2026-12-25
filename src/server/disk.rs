//! The files: the journal ring and the folder with the segments.
use crate::{
    archive::{Sink, Store},
    buf::{BLOCK, Buf, blocks},
    journal::Job,
};
use std::{
    collections::VecDeque,
    fs::{File, OpenOptions},
    io,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    thread,
    time::Duration,
};

pub struct Journal {
    file: File,
    pub size: u64,
    /// The file goes around the page cache, so a write can carry its own promise to be on disk.
    direct: bool,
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

impl Journal {
    /// Opens the ring, or makes one of `size` bytes. A ring that exists keeps its size.
    pub fn open(path: &Path, size: u64) -> io::Result<Journal> {
        let (file, direct) = match open(path, true) {
            Ok(f) => (f, true),
            Err(_) => (open(path, false)?, false),
        };
        let mut journal = Journal { size: file.metadata()?.len(), file, direct };
        if journal.size < size && !path.with_extension("ready").exists() {
            // Every block is written once before it is used. A write into fresh space would make the file system record that the space is
            // taken now, which costs a second write and a second flush each time.
            let step = 1 << 20;
            let mut zeros = Buf::new(step);
            zeros.fill(0);
            for at in (0..size).step_by(step) {
                let n = (size - at).min(step as u64) as usize;
                put(&journal.file, at, &zeros[..n])?;
            }
            journal.file.sync_all()?;
            File::create(path.with_extension("ready"))?.sync_all()?;
            sync_folder(path)?;
            journal.size = size;
        }
        Ok(journal)
    }

    /// Returns when the bytes are on disk, not before.
    #[allow(unused_mut)]
    fn write(&self, mut at: u64, mut bytes: &[u8]) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        while self.direct && !bytes.is_empty() {
            use std::os::fd::AsRawFd;
            let v = libc::iovec { iov_base: bytes.as_ptr() as *mut _, iov_len: bytes.len() };
            // SAFETY: `v` describes memory that is borrowed for the whole call.
            let n = unsafe { libc::pwritev2(self.file.as_raw_fd(), &v, 1, at as i64, libc::RWF_DSYNC) };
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
        self.file.sync_data()
    }

    /// A reader for the start of the server. It reads ahead, because groups can be small and there can be many.
    pub fn reader(&self) -> impl FnMut(u64, &mut [u8]) -> io::Result<()> + '_ {
        let (mut ahead, mut from, mut have) = (Buf::new(4 << 20), 0u64, 0usize);
        move |at, out| {
            if at < from || at + out.len() as u64 > from + have as u64 {
                if out.len() > ahead.len() {
                    return get(&self.file, at, out);
                }
                have = ((self.size - at) as usize).min(ahead.len());
                from = at;
                get(&self.file, at, &mut ahead[..have])?;
            }
            let start = (at - from) as usize;
            out.copy_from_slice(&ahead[start..start + out.len()]);
            Ok(())
        }
    }

    /// Carries out one job and returns the group, which stays in memory for consumers.
    pub fn run(&self, job: &Job) -> io::Result<Buf> {
        let mut group = Buf::new(job.len);
        job.fill(&mut group);
        self.write(job.pos, &group)?;
        Ok(group)
    }
}

/// Segments as files in a folder.
pub struct Folder {
    path: PathBuf,
    /// Recently read files, the last one first.
    open: Mutex<Vec<(u64, Arc<File>)>>,
    /// The journal fills up, so the next segment has to be done soon.
    hurry: Arc<AtomicBool>,
}

/// Files that stay open for reading.
const OPEN: usize = 128;
/// One write to a segment, the pause after it, and how much may gather in the memory of the disk itself.
///
/// Written in one go, a segment keeps the disk busy for a tenth of a second or two, and the journal waits behind it. In small steps nobody
/// notices it.
const STEP: usize = 1 << 20;
const PAUSE: Duration = Duration::from_millis(8);
const FLUSH: u64 = 4 << 20;

impl Folder {
    pub fn new(path: PathBuf, hurry: Arc<AtomicBool>) -> io::Result<Folder> {
        std::fs::create_dir_all(&path)?;
        // What an interrupted run left half written.
        for e in std::fs::read_dir(&path)? {
            let p = e?.path();
            if p.extension().is_some_and(|x| x == "new") {
                std::fs::remove_file(p)?;
            }
        }
        Ok(Folder { path, open: Mutex::default(), hurry })
    }

    fn name(&self, id: u64) -> PathBuf {
        self.path.join(format!("{id:020}.segment"))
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
}

impl Store for Folder {
    fn list(&self) -> io::Result<Vec<u64>> {
        let mut all = Vec::new();
        for e in std::fs::read_dir(&self.path)? {
            all.extend(e?.file_name().to_str().and_then(|n| n.strip_suffix(".segment")?.parse::<u64>().ok()));
        }
        all.sort_unstable();
        Ok(all)
    }

    fn create(&self, id: u64, size: u64) -> io::Result<Box<dyn Sink>> {
        let done = self.name(id);
        let path = done.with_extension("new");
        let (file, direct) =
            open(&path, true).map(|f| (f, true)).or_else(|_| open(&path, false).map(|f| (f, false)))?;
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            // One piece on disk instead of many. If the file system cannot do it, the writes still can.
            // SAFETY: a plain system call on an open file.
            unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, size as i64) };
        }
        let _ = size;
        Ok(Box::new(Growing {
            file,
            direct,
            path,
            done,
            buf: Buf::new(STEP),
            have: 0,
            at: 0,
            hurry: self.hurry.clone(),
        }))
    }

    fn size(&self, id: u64) -> io::Result<u64> {
        Ok(self.file(id)?.metadata()?.len())
    }

    fn read(&self, id: u64, pos: u64, out: &mut [u8]) -> io::Result<()> {
        get(&*self.file(id)?, pos, out)
    }

    fn remove(&self, id: u64) -> io::Result<()> {
        self.open.lock().unwrap().retain(|o| o.0 != id);
        std::fs::remove_file(self.name(id))
    }
}

struct Growing {
    file: File,
    direct: bool,
    path: PathBuf,
    done: PathBuf,
    buf: Buf,
    have: usize,
    at: u64,
    hurry: Arc<AtomicBool>,
}

impl Sink for Growing {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let n = bytes.len().min(STEP - self.have);
            self.buf[self.have..self.have + n].copy_from_slice(&bytes[..n]);
            (self.have, bytes) = (self.have + n, &bytes[n..]);
            if self.have == STEP {
                put(&self.file, self.at, &self.buf)?;
                (self.at, self.have) = (self.at + STEP as u64, 0);
                if self.at.is_multiple_of(FLUSH) {
                    self.file.sync_data()?;
                }
                if !self.hurry.load(Relaxed) {
                    thread::sleep(PAUSE);
                }
            }
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> io::Result<()> {
        // Direct writes come in whole blocks. The extra zeros at the end are cut off again.
        let end = if self.direct { blocks(self.have) } else { self.have };
        self.buf[self.have..end].fill(0);
        put(&self.file, self.at, &self.buf[..end])?;
        self.file.set_len(self.at + self.have as u64)?;
        self.file.sync_all()?;
        std::fs::rename(&self.path, &self.done)?;
        sync_folder(&self.done)
    }
}

/// A new file is only there for good when its folder is on disk too.
pub fn sync_folder(file: &Path) -> io::Result<()> {
    if cfg!(unix) { File::open(file.parent().unwrap_or(Path::new(".")))?.sync_all() } else { Ok(()) }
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
        let mut jobs = self.jobs.lock().unwrap();
        loop {
            match jobs.pop_front() {
                Some(j) => return j,
                None => jobs = self.more.wait(jobs).unwrap(),
            }
        }
    }
}
