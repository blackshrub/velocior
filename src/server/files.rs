//! What the server needs from a file system. There are two of them: the one of the machine, and one in the tests that forgets everything that was
//! not flushed when the power goes.
use super::flights::Flights;
use crate::buf::{BLOCK, Bytes};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    thread,
    time::Duration,
};

pub trait Files: Send + Sync {
    /// Opens a file for reading and writing. If there is none, there is an empty one now.
    ///
    /// A direct one goes around the page cache, so that a write can carry its own promise to be on disk. Not every file system can do that.
    fn open(&self, path: &Path, direct: bool) -> io::Result<Arc<dyn File>>;
    /// Opens a file for reading.
    fn look(&self, path: &Path) -> io::Result<Arc<dyn File>>;
    /// The size of a file, if it exists.
    fn size(&self, path: &Path) -> io::Result<Option<u64>>;
    fn list(&self, folder: &Path) -> io::Result<Vec<PathBuf>>;
    fn make_folder(&self, folder: &Path) -> io::Result<()>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn remove(&self, path: &Path) -> io::Result<()>;
    /// New names, and files that are gone, are only certain when their folder is on disk too.
    fn sync_folder(&self, folder: &Path) -> io::Result<()>;
    /// Has these files on disk when it returns. All at once, because the disk can then answer them with one flush.
    fn sync(&self, files: &[&dyn File]) -> io::Result<()>;
    /// Waits until some of the writes are over that began with `File::send`. Returns their numbers, and how they ended.
    fn back(&self) -> Vec<(u64, io::Result<()>)>;
    /// Lets others go on for a while.
    fn wait(&self, time: Duration);
    /// Bytes that are free on the disk with this folder, if the system says it.
    fn free(&self, folder: &Path) -> Option<u64>;
    /// How many bytes the system keeps in memory for the disk before it starts to hold up whoever writes. It can be less, if this program may
    /// only use a part of the memory. That shows once a write takes long.
    fn limit(&self) -> Option<u64>;
}

pub trait File: Send + Sync {
    /// It takes whole blocks from whole blocks of memory only.
    fn direct(&self) -> bool;
    fn size(&self) -> io::Result<u64>;
    fn resize(&self, size: u64) -> io::Result<()>;
    /// Makes the file this long and gives it all the space for that, best in one piece. False if the file system cannot do it.
    fn reserve(&self, size: u64) -> io::Result<bool>;
    fn read(&self, at: u64, out: &mut [u8]) -> io::Result<()>;
    /// Writes the pieces one after the other. Returns when they are on disk, if that is wanted, or when the system has them.
    fn write(&self, at: u64, pieces: &[&[u8]], durable: bool) -> io::Result<()>;
    /// Begins a write and does not wait for it. `Files::back` says when it is over.
    fn send(self: Arc<Self>, at: u64, bytes: Bytes, durable: bool, number: u64) -> io::Result<()>;
    /// Whatever was sent to this file reaches it, even if this program is killed right after that.
    fn keeps(&self) -> bool;
    /// Has the system write this part to the disk now, or waits until it has done so. This is no flush: the disk may still have it in a memory of
    /// its own.
    fn hand_over(&self, at: u64, len: u64, wait: bool);
    /// Everything that was written to it is on disk, together with its size.
    fn sync(&self) -> io::Result<()>;
}

/// The file system of the machine.
#[derive(Default)]
pub struct System {
    /// The writes that go on by themselves. How they do that shows with the first one.
    flights: Arc<OnceLock<Flights>>,
}

pub struct Open {
    pub file: fs::File,
    direct: bool,
    flights: Arc<OnceLock<Flights>>,
}

impl System {
    fn file(&self, file: fs::File, direct: bool) -> Arc<dyn File> {
        Arc::new(Open { file, direct, flights: self.flights.clone() })
    }
}

impl Files for System {
    fn open(&self, path: &Path, direct: bool) -> io::Result<Arc<dyn File>> {
        let mut options = fs::OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(target_os = "linux")]
        if direct {
            use std::os::unix::fs::OpenOptionsExt;
            if let Ok(file) = options.clone().custom_flags(libc::O_DIRECT).open(path) {
                return Ok(self.file(file, true));
            }
        }
        let _ = direct;
        Ok(self.file(options.open(path)?, false))
    }

    fn look(&self, path: &Path) -> io::Result<Arc<dyn File>> {
        Ok(self.file(fs::File::open(path)?, false))
    }

    fn size(&self, path: &Path) -> io::Result<Option<u64>> {
        match fs::metadata(path) {
            Ok(m) => Ok(Some(m.len())),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn list(&self, folder: &Path) -> io::Result<Vec<PathBuf>> {
        fs::read_dir(folder)?.map(|e| Ok(e?.path())).collect()
    }

    fn make_folder(&self, folder: &Path) -> io::Result<()> {
        fs::create_dir_all(folder)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }

    fn sync_folder(&self, folder: &Path) -> io::Result<()> {
        if cfg!(unix) { fs::File::open(folder)?.sync_all() } else { Ok(()) }
    }

    fn sync(&self, files: &[&dyn File]) -> io::Result<()> {
        if let [one] = files {
            return one.sync();
        }
        thread::scope(|s| {
            let all: Vec<_> = files.iter().map(|f| s.spawn(|| f.sync())).collect();
            all.into_iter().try_for_each(|t| t.join().unwrap())
        })
    }

    fn back(&self) -> Vec<(u64, io::Result<()>)> {
        self.flights.wait().back()
    }

    fn wait(&self, time: Duration) {
        thread::sleep(time)
    }

    fn free(&self, folder: &Path) -> Option<u64> {
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            let path = std::ffi::CString::new(folder.as_os_str().as_bytes()).ok()?;
            // SAFETY: the call gets a valid path and only writes into `s`.
            let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
            if unsafe { libc::statvfs(path.as_ptr(), &mut s) } == 0 {
                return Some(s.f_bavail as u64 * s.f_frsize as u64);
            }
        }
        let _ = folder;
        None
    }

    fn limit(&self) -> Option<u64> {
        // Less than this is never worth waiting for.
        const LEAST: u64 = 64 << 20;
        let all = fs::read_to_string("/proc/vmstat").ok()?;
        let value = |name: &str| all.lines().find_map(|l| l.strip_prefix(name)?.trim().parse::<u64>().ok());
        let pages = (value("nr_dirty_threshold ")? + value("nr_dirty_background_threshold ")?) / 2;
        Some((pages * 4096 / 4 * 3).max(LEAST))
    }
}

impl File for Open {
    fn direct(&self) -> bool {
        self.direct
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn resize(&self, size: u64) -> io::Result<()> {
        self.file.set_len(size)
    }

    fn reserve(&self, size: u64) -> io::Result<bool> {
        #[cfg(target_os = "linux")]
        loop {
            use std::os::fd::AsRawFd;
            // SAFETY: a plain system call on an open file.
            if unsafe { libc::fallocate(self.file.as_raw_fd(), 0, 0, size as i64) } == 0 {
                return Ok(true);
            }
            let e = io::Error::last_os_error();
            match e.kind() {
                io::ErrorKind::Interrupted => {}
                io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => return Err(e),
                _ => return Ok(false),
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = size;
            Ok(false)
        }
    }

    #[cfg(unix)]
    fn read(&self, at: u64, out: &mut [u8]) -> io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(&self.file, out, at)
    }

    #[cfg(windows)]
    fn read(&self, mut at: u64, mut out: &mut [u8]) -> io::Result<()> {
        while !out.is_empty() {
            let n = std::os::windows::fs::FileExt::seek_read(&self.file, out, at)?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            (at, out) = (at + n as u64, &mut out[n..]);
        }
        Ok(())
    }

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

    #[cfg(all(unix, not(target_os = "linux")))]
    fn write(&self, mut at: u64, pieces: &[&[u8]], durable: bool) -> io::Result<()> {
        for p in pieces {
            std::os::unix::fs::FileExt::write_all_at(&self.file, p, at)?;
            at += p.len() as u64;
        }
        if durable { self.file.sync_data() } else { Ok(()) }
    }

    #[cfg(windows)]
    fn write(&self, mut at: u64, pieces: &[&[u8]], durable: bool) -> io::Result<()> {
        for p in pieces {
            let mut p = *p;
            while !p.is_empty() {
                let n = std::os::windows::fs::FileExt::seek_write(&self.file, p, at)?;
                (at, p) = (at + n as u64, &p[n..]);
            }
        }
        if durable { self.file.sync_data() } else { Ok(()) }
    }

    fn send(self: Arc<Self>, at: u64, bytes: Bytes, durable: bool, number: u64) -> io::Result<()> {
        self.flights.get_or_init(|| Flights::new(self.direct)).clone().send(self, at, bytes, durable, number)
    }

    fn keeps(&self) -> bool {
        self.direct && self.flights.get_or_init(|| Flights::new(self.direct)).keep()
    }

    fn hand_over(&self, at: u64, len: u64, wait: bool) {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let flags = if wait { libc::SYNC_FILE_RANGE_WAIT_BEFORE } else { libc::SYNC_FILE_RANGE_WRITE };
            // SAFETY: no memory is involved. An error is of no interest here, because the flush reports it too.
            unsafe { libc::sync_file_range(self.file.as_raw_fd(), at as i64, len as i64, flags) };
        }
        let _ = (at, len, wait);
    }

    fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }
}
