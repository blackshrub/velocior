//! What the server needs from a file system. There are two of them: the one of the machine, and one in the tests that forgets everything that was
//! not flushed when the power goes.
use crate::buf::BLOCK;
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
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
    /// Lets others go on for a while.
    fn wait(&self, time: Duration);
    /// How many bytes the system keeps in memory for the disk before it starts to hold up whoever writes. It can be less, if this program may
    /// only use a part of the memory. That shows once a write takes long.
    fn limit(&self) -> Option<u64>;
}

pub trait File: Send + Sync {
    /// It takes whole blocks from whole blocks of memory only.
    fn direct(&self) -> bool;
    fn size(&self) -> io::Result<u64>;
    fn resize(&self, size: u64) -> io::Result<()>;
    /// Asks for one piece of the disk instead of many. If the file system cannot do it, the writes still can.
    fn reserve(&self, size: u64);
    fn read(&self, at: u64, out: &mut [u8]) -> io::Result<()>;
    /// Writes the pieces one after the other. Returns when they are on disk, if that is wanted, or when the system has them.
    fn write(&self, at: u64, pieces: &[&[u8]], durable: bool) -> io::Result<()>;
    /// Has the system write this part to the disk now, or waits until it has done so. This is no flush: the disk may still have it in a memory of
    /// its own.
    fn hand_over(&self, at: u64, len: u64, wait: bool);
    /// Everything that was written to it is on disk, together with its size.
    fn sync(&self) -> io::Result<()>;
}

/// The file system of the machine.
pub struct System;

struct Open {
    file: fs::File,
    direct: bool,
}

impl Files for System {
    fn open(&self, path: &Path, direct: bool) -> io::Result<Arc<dyn File>> {
        let mut options = fs::OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(target_os = "linux")]
        if direct {
            use std::os::unix::fs::OpenOptionsExt;
            if let Ok(file) = options.clone().custom_flags(libc::O_DIRECT).open(path) {
                return Ok(Arc::new(Open { file, direct }));
            }
        }
        let _ = direct;
        Ok(Arc::new(Open { file: options.open(path)?, direct: false }))
    }

    fn look(&self, path: &Path) -> io::Result<Arc<dyn File>> {
        Ok(Arc::new(Open { file: fs::File::open(path)?, direct: false }))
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

    fn wait(&self, time: Duration) {
        thread::sleep(time)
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

    fn reserve(&self, size: u64) {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            // SAFETY: a plain system call on an open file.
            unsafe { libc::fallocate(self.file.as_raw_fd(), 0, 0, size as i64) };
        }
        let _ = size;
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
