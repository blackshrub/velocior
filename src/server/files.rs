//! What the server needs from a file system. There are two of them: the one of the machine, and one in the tests that forgets everything that was
//! not flushed when the power goes.
pub use super::room::Room;
use super::{crew::Crew, flights::Flights, room::Gauge};
use crate::{
    buf::{BLOCK, Bytes, Map},
    slice::Source,
};
#[cfg(target_os = "linux")]
use std::io::IoSlice;
use std::{
    collections::VecDeque,
    fs, io,
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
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
    /// Waits until nobody can change this file any more. The system carries out what a program has sent to the disk even if that program was
    /// killed, and in rare cases everybody else hears of its end before that is over.
    fn settle(&self, path: &Path) -> io::Result<()>;
    /// Does some work for each of the numbers up to `count`, for many of them at once.
    fn all(&self, count: usize, work: &(dyn Fn(usize) -> io::Result<()> + Sync)) -> io::Result<()>;
    /// Has these files on disk when it returns. All at once, because the disk can then answer them with one flush. The file system has a journal
    /// too, and it would write to that for each file that still has something to bring. If all the content is there before, once is enough.
    fn sync(&self, files: &[&dyn File]) -> io::Result<()> {
        self.bring(files)?;
        self.all(files.len(), &|i| files[i].sync())
    }
    /// Has the disk write what the system still has of these files, and waits for that. Only a few pieces are on their way at a time: everybody
    /// else who needs the disk has to wait behind them. After a power cut the file system may still not find them.
    fn bring(&self, files: &[&dyn File]) -> io::Result<()> {
        // The system wakes whoever waits for a piece again and again while it comes to an end, one page after the other. The last page is among the
        // last, and once it is there the rest takes no time.
        let over = |(file, at): (&dyn File, u64)| {
            file.bring(at + PIECE - PAGE..at + PIECE, true)?;
            file.bring(at..at + PIECE, true)
        };
        let mut begun = VecDeque::new();
        for file in files {
            for at in (0..file.size()?).step_by(PIECE as usize) {
                if begun.len() == PIECES {
                    over(begun.pop_front().unwrap())?;
                }
                file.bring(at..at + PIECE, false)?;
                begun.push_back((*file, at));
            }
        }
        begun.into_iter().try_for_each(over)
    }
    /// Waits until some of the writes are over that began with `File::send`. Returns their numbers, and how they ended.
    fn back(&self) -> Vec<(u64, io::Result<()>)>;
    /// Lets others go on for a while.
    fn wait(&self, time: Duration);
    /// A clock that never jumps.
    fn clock(&self) -> Duration;
    /// Bytes that are free on the disk with this folder, and all that it has, if the system says it.
    fn space(&self, folder: &Path) -> Option<(u64, u64)>;
    /// How much the system has in its memory that is not on the disk yet, and how much that can be. All zero if it does not say it.
    fn room(&self) -> Room;
    /// Has the file system read its maps of free space, while the caller goes on. It would read one when it looks for space, too. But then
    /// everybody else has to wait until the disk answers, and that takes seconds if it is busy with a flush.
    fn read_maps(&self, folder: &Path);
}

pub trait File: Source {
    /// It takes whole blocks from whole blocks of memory only.
    fn direct(&self) -> bool;
    fn size(&self) -> io::Result<u64>;
    fn resize(&self, size: u64) -> io::Result<()>;
    /// Makes the file this long and gives it all the space for that, best in one piece. With `empty` it has only zeros then, and the system knows
    /// that without a look at the disk. False if the file system cannot do it.
    fn reserve(&self, size: u64, empty: bool) -> io::Result<bool>;
    fn read(&self, at: u64, out: &mut [u8]) -> io::Result<()>;
    /// Returns when the bytes are on disk, if that is wanted, or when the system has them.
    fn write(&self, at: u64, bytes: &[u8], durable: bool) -> io::Result<()>;
    /// The same for several pieces, one after the other in the file.
    fn gather(&self, mut at: u64, pieces: &[Bytes], durable: bool) -> io::Result<()> {
        for p in pieces {
            self.write(at, p, durable)?;
            at += p.len() as u64;
        }
        Ok(())
    }
    /// Begins a write and does not wait for it. `Files::back` says when it is over.
    fn send(self: Arc<Self>, at: u64, bytes: Bytes, durable: bool, number: u64) -> io::Result<()>;
    /// The first bytes of the file as memory, if the system can do that.
    fn map(&self, size: u64) -> Option<Arc<Map>>;
    /// Somebody has filled a part of that memory. A real system does not have to be told, it is the same memory.
    fn filled(&self, at: u64, bytes: &[u8]) -> io::Result<()>;
    /// About so many bytes were written to it and are not on the disk yet, if the system says it.
    fn behind(&self) -> Option<u64> {
        None
    }
    /// What was written to this part is on its way to the disk, or it is there if `wait`.
    fn bring(&self, _part: Range<u64>, _wait: bool) -> io::Result<()> {
        Ok(())
    }
    /// Everything that was written to it is on disk, together with its size.
    fn sync(&self) -> io::Result<()>;
    /// Has the system note something about the file where it also has what has not reached the disk yet: in its memory. It loses both together.
    /// Or takes the note away.
    fn mark(&self, sound: bool);
    /// Whether that note is still there. Then the file has everything that was written to it since, even if the writer was killed.
    fn marked(&self) -> bool;
    /// The parts of the file that may have more than zeros, in order. The system can know them without a look at the disk.
    fn parts(&self) -> io::Result<Vec<Range<u64>>>;
    /// Has the system read this part, all of it at the same time, while the caller goes on.
    fn expect(&self, part: &Range<u64>);
}

/// There is no space on the disk, or the user of the server may not have more of it.
pub fn is_full(e: &io::Error) -> bool {
    matches!(e.kind(), io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded)
}

/// So many threads work at the same time, or wait for flushes.
const HANDS: usize = 16;
/// See `Files::bring`. For a longer piece ext4 can wait for the disk in the middle of a change to its own records.
const PIECE: u64 = 1 << 20;
const PIECES: usize = 4;
/// So long somebody else may still be writing to a file.
const PATIENCE: Duration = Duration::from_secs(10);

/// A program can tell the kernel how long the content of a file will live, `F_SET_RW_HINT`, and ask for that again. It is advice for the disk, and
/// no file system writes it down: the kernel has it beside the pages of the file, and a power cut takes it along with them. So does everything else
/// that could cost pages, such as a disk that is taken away, or a copy of it that is looked at instead.
#[cfg(target_os = "linux")]
const SET_HINT: i32 = 1036;
#[cfg(target_os = "linux")]
const GET_HINT: i32 = 1035;
const LONG_LIFE: u64 = 4;
/// How file systems call themselves.
#[cfg(target_os = "linux")]
const EXT4: i64 = 0xef53;
#[cfg(target_os = "linux")]
const XFS: i64 = 0x5846_5342;

/// The file system of the machine.
pub struct System {
    begin: Instant,
    /// The writes that go on by themselves. How they do that shows with the first one.
    flights: Arc<OnceLock<Flights>>,
    room: Mutex<Gauge>,
    crew: Crew,
}

pub struct Open {
    pub file: fs::File,
    direct: bool,
    flights: Arc<OnceLock<Flights>>,
}

impl Default for System {
    fn default() -> System {
        System { begin: Instant::now(), flights: Arc::default(), room: Mutex::default(), crew: Crew::default() }
    }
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

    fn settle(&self, path: &Path) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let (file, begin) = (fs::File::open(path)?, Instant::now());
            // The system lends out a file for reading only as long as nobody has it open for writing, and an unfinished write keeps it open.
            // SAFETY: two plain system calls on an open file.
            while unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETLEASE, libc::F_RDLCK) } != 0 {
                if io::Error::last_os_error().kind() != io::ErrorKind::WouldBlock {
                    // This file system cannot say it.
                    return Ok(());
                }
                if begin.elapsed() > PATIENCE {
                    return Err(io::Error::other(format!("somebody else writes to {}", path.display())));
                }
                thread::sleep(Duration::from_millis(1));
            }
            unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETLEASE, libc::F_UNLCK) };
        }
        let _ = (path, PATIENCE);
        Ok(())
    }

    fn all(&self, count: usize, work: &(dyn Fn(usize) -> io::Result<()> + Sync)) -> io::Result<()> {
        let (next, result) = (AtomicUsize::new(0), Mutex::new(Ok(())));
        self.crew.work(count.min(HANDS) - count.min(1), &|| {
            let mut own = (0..).map(|_| next.fetch_add(1, Relaxed)).take_while(|i| *i < count);
            if let Err(e) = own.try_for_each(work) {
                *result.lock().unwrap() = Err(e);
            }
        });
        result.into_inner().unwrap()
    }

    fn back(&self) -> Vec<(u64, io::Result<()>)> {
        self.flights.wait().back()
    }

    fn wait(&self, time: Duration) {
        thread::sleep(time)
    }

    fn clock(&self) -> Duration {
        self.begin.elapsed()
    }

    fn space(&self, folder: &Path) -> Option<(u64, u64)> {
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            let path = std::ffi::CString::new(folder.as_os_str().as_bytes()).ok()?;
            // SAFETY: the call gets a valid path and only writes into `s`.
            let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
            if unsafe { libc::statvfs(path.as_ptr(), &mut s) } == 0 {
                let bytes = |blocks: libc::fsblkcnt_t| blocks * s.f_frsize as u64;
                return Some((bytes(s.f_bavail), bytes(s.f_blocks)));
            }
        }
        let _ = folder;
        None
    }

    fn room(&self) -> Room {
        self.room.lock().unwrap().now().unwrap_or_default()
    }

    fn read_maps(&self, folder: &Path) {
        #[cfg(target_os = "linux")]
        if let Ok(folder) = fs::File::open(folder) {
            use std::os::fd::AsRawFd;
            // It asks how many pieces of free and used space there are, and to count them the file system has to look at all maps. That is
            // `FS_IOC_GETFSMAP`: 64 bytes about the question, then the first place and the last one, both with 64 bytes.
            let ask = move || {
                let mut question = [0u32; 48];
                question[32..40].fill(u32::MAX);
                // SAFETY: with room for no answers, the call only writes into `question`. An error is of no interest: not all file systems can do it.
                unsafe { libc::ioctl(folder.as_raw_fd(), 0xc0c0_583b, question.as_mut_ptr()) };
            };
            let _ = thread::Builder::new().name("maps".into()).spawn(ask);
        }
        let _ = folder;
    }
}

impl Source for Open {
    fn copy(&self, at: u64, out: &mut [u8]) -> io::Result<()> {
        self.read(at, out)
    }

    fn file(&self) -> Option<&fs::File> {
        Some(&self.file)
    }

    fn is_near(&self, part: &Range<u64>) -> bool {
        let (from, to) = (part.start / PAGE, part.end.div_ceil(PAGE));
        self.pages(from..to).is_some_and(|p| p[0] == to - from)
    }
}

const PAGE: u64 = 4096;
/// Linux takes no more pieces than this in one call.
#[cfg(target_os = "linux")]
const AT_ONCE: usize = 1024;

impl Open {
    /// Writes all of these pieces, with as few calls as possible.
    #[cfg(target_os = "linux")]
    fn write_all(&self, mut at: u64, mut pieces: &mut [IoSlice<'_>], durable: bool) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        let flags = if durable && self.direct { libc::RWF_DSYNC } else { 0 };
        // Empty ones at the beginning are gone after that.
        IoSlice::advance_slices(&mut pieces, 0);
        while !pieces.is_empty() {
            let (first, count) = (pieces.as_ptr().cast(), pieces.len().min(AT_ONCE));
            // SAFETY: an `IoSlice` is what this call wants, and all of that memory is borrowed as long as it runs.
            let n = unsafe { libc::pwritev2(self.file.as_raw_fd(), first, count as i32, at as i64, flags) };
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
            IoSlice::advance_slices(&mut pieces, n as usize);
        }
        if durable && !self.direct { self.file.sync_data() } else { Ok(()) }
    }

    /// How many of these pages the system has in its memory, how many of those were changed since they were on the disk, and how many are on their way
    /// there. Linux before 6.5 does not say it.
    fn pages(&self, part: Range<u64>) -> Option<[u64; 3]> {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            /// The number of `cachestat`, the same on all machines this runs on.
            const CACHESTAT: libc::c_long = 451;
            let (question, mut answer) = ([part.start * PAGE, (part.end - part.start) * PAGE], [0u64; 5]);
            // SAFETY: the call reads two numbers and writes five.
            let done = unsafe { libc::syscall(CACHESTAT, self.file.as_raw_fd(), &question, &mut answer, 0) } == 0;
            done.then_some([answer[0], answer[1], answer[2]])
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = part;
            None
        }
    }
}

/// Sends a part of a file to a socket, and this program has no work with the bytes. Returns how many the socket has taken.
#[cfg(target_os = "linux")]
pub fn pass(file: &fs::File, at: u64, len: usize, to: &impl std::os::fd::AsRawFd) -> io::Result<usize> {
    use std::os::fd::AsRawFd;
    let mut at = at as i64;
    // SAFETY: both are open, and the call changes nothing but `at`.
    match unsafe { libc::sendfile(to.as_raw_fd(), file.as_raw_fd(), &mut at, len) } {
        n if n < 0 => Err(io::Error::last_os_error()),
        0 => Err(io::ErrorKind::UnexpectedEof.into()),
        n => Ok(n as usize),
    }
}

#[cfg(not(target_os = "linux"))]
pub fn pass<T>(_: &fs::File, _: u64, _: usize, _: &T) -> io::Result<usize> {
    Err(io::ErrorKind::Unsupported.into())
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

    fn reserve(&self, size: u64, empty: bool) -> io::Result<bool> {
        #[cfg(target_os = "linux")]
        loop {
            use std::os::fd::AsRawFd;
            let kind = if empty { libc::FALLOC_FL_ZERO_RANGE } else { 0 };
            // SAFETY: a plain system call on an open file.
            if unsafe { libc::fallocate(self.file.as_raw_fd(), kind, 0, size as i64) } == 0 {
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
            let _ = (size, empty);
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
    fn write(&self, at: u64, bytes: &[u8], durable: bool) -> io::Result<()> {
        self.write_all(at, &mut [IoSlice::new(bytes)], durable)
    }

    #[cfg(target_os = "linux")]
    fn gather(&self, at: u64, pieces: &[Bytes], durable: bool) -> io::Result<()> {
        let mut all: Vec<_> = pieces.iter().map(|p| IoSlice::new(p)).collect();
        self.write_all(at, &mut all, durable)
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    fn write(&self, at: u64, bytes: &[u8], durable: bool) -> io::Result<()> {
        std::os::unix::fs::FileExt::write_all_at(&self.file, bytes, at)?;
        if durable { self.file.sync_data() } else { Ok(()) }
    }

    #[cfg(windows)]
    fn write(&self, mut at: u64, mut bytes: &[u8], durable: bool) -> io::Result<()> {
        while !bytes.is_empty() {
            let n = std::os::windows::fs::FileExt::seek_write(&self.file, bytes, at)?;
            (at, bytes) = (at + n as u64, &bytes[n..]);
        }
        if durable { self.file.sync_data() } else { Ok(()) }
    }

    fn send(self: Arc<Self>, at: u64, bytes: Bytes, durable: bool, number: u64) -> io::Result<()> {
        self.flights.get_or_init(|| Flights::new(self.direct)).clone().send(self, at, bytes, durable, number)
    }

    fn map(&self, size: u64) -> Option<Arc<Map>> {
        Map::new(Some(&self.file), size as usize)
    }

    fn filled(&self, _: u64, _: &[u8]) -> io::Result<()> {
        Ok(())
    }

    fn behind(&self) -> Option<u64> {
        // The system looks at every page it is asked about, so for a long file these are some in each part of it.
        const PART: u64 = PIECE / PAGE;
        const SOME: u64 = PART / 8;
        let all = self.size().ok()?.div_ceil(PAGE);
        let some = if all > PART { SOME } else { PART };
        let mut waits = 0;
        for at in (0..all).step_by(PART as usize) {
            let p = self.pages(at..(at + some).min(all))?;
            waits += (p[1] + p[2]) * (PART / some);
        }
        Some(waits.min(all) * PAGE)
    }

    #[cfg(target_os = "linux")]
    fn bring(&self, part: Range<u64>, wait: bool) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        let (at, len) = (part.start as i64, (part.end - part.start) as i64);
        let how = if wait { libc::SYNC_FILE_RANGE_WAIT_AFTER } else { libc::SYNC_FILE_RANGE_WRITE };
        // SAFETY: a plain system call on an open file.
        match unsafe { libc::sync_file_range(self.file.as_raw_fd(), at, len, how) } {
            0 => Ok(()),
            // The system tells an error only once, so this one counts. Some file systems do not have the call.
            _ => Err(io::Error::last_os_error()).or_else(|e| match e.kind() {
                io::ErrorKind::Unsupported | io::ErrorKind::InvalidInput => Ok(()),
                _ => Err(e),
            }),
        }
    }

    fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    fn mark(&self, sound: bool) {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            // SAFETY: the call only reads the number. An error means that there is no note.
            unsafe { libc::fcntl(self.file.as_raw_fd(), SET_HINT, if sound { &LONG_LIFE } else { &0 }) };
        }
    }

    fn marked(&self) -> bool {
        let hint = &mut 0u64;
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            // SAFETY: the call only writes the number.
            unsafe { libc::fcntl(self.file.as_raw_fd(), GET_HINT, &raw mut *hint) };
        }
        *hint == LONG_LIFE
    }

    fn parts(&self) -> io::Result<Vec<Range<u64>>> {
        let all = 0..self.size()?;
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let fd = self.file.as_raw_fd();
            // SAFETY: `kind` is only written to. All of these are plain system calls on an open file, and nobody uses its position.
            let mut kind: libc::statfs = unsafe { std::mem::zeroed() };
            // Only from file systems that are known to say it right while data is still on its way to the disk. Others had mistakes there, such as
            // ZFS, and records would be lost.
            if unsafe { libc::fstatfs(fd, &mut kind) } == 0 && [EXT4, XFS].contains(&(kind.f_type as i64)) {
                let (mut parts, mut at) = (Vec::new(), 0);
                // Behind the last part there is an error instead of a place.
                while let start @ 0.. = unsafe { libc::lseek(fd, at, libc::SEEK_DATA) }
                    && let end @ 0.. = unsafe { libc::lseek(fd, start, libc::SEEK_HOLE) }
                {
                    parts.push(start as u64..end as u64);
                    at = end;
                }
                if at == all.end as i64 || io::Error::last_os_error().raw_os_error() == Some(libc::ENXIO) {
                    return Ok(parts);
                }
            }
        }
        Ok(vec![all])
    }

    fn expect(&self, part: &Range<u64>) {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            // The system reads no more than this much for one call.
            const MOST: u64 = 128 << 10;
            for at in part.clone().step_by(MOST as usize) {
                let (at, len) = (at as i64, MOST.min(part.end - at) as i64);
                // SAFETY: a plain system call on an open file. It is only advice.
                unsafe { libc::posix_fadvise(self.file.as_raw_fd(), at, len, libc::POSIX_FADV_WILLNEED) };
            }
        }
        let _ = part;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buf::Buf;

    #[test]
    fn a_file_is_the_same_on_all_ways() {
        const SIZE: usize = 8 * BLOCK;
        let (files, path) = (System::default(), std::env::temp_dir().join(format!("velocior-{}", std::process::id())));
        let blocks = |n: usize, with: u8| {
            let mut b = Buf::new(n * BLOCK);
            b.fill(with);
            Arc::new(b)
        };
        let file = files.open(&path, true).unwrap();
        file.write(0, &blocks(8, 9), false).unwrap();
        let mut all = blocks(8, 9).to_vec();
        // Not every file system can do what comes now.
        if file.reserve(SIZE as u64, true).unwrap() {
            all.fill(0);
            let map = file.map(SIZE as u64);
            // SAFETY: nobody else has a part.
            if let Some(mut part) = map.and_then(|m| unsafe { m.part(BLOCK, 2 * BLOCK) }) {
                assert!(part.iter().all(|b| *b == 0), "what the file had before is gone");
                part.fill(1);
                all[BLOCK..3 * BLOCK].fill(1);
            }
        }
        // The note is about the file and not about who has opened it.
        assert!(!file.marked());
        file.mark(true);
        assert_eq!(files.look(&path).unwrap().marked(), cfg!(target_os = "linux"));
        file.mark(false);
        assert!(!files.look(&path).unwrap().marked());
        // Beside that go direct writes, and pieces from different places, more of them than fit into one call.
        file.write(0, &blocks(1, 2), false).unwrap();
        let (some, mut pieces) = (blocks(3, 4), vec![Bytes::new(&blocks(1, 5), 0, 0)]);
        pieces.extend((0..3 * 1024).map(|i| Bytes::new(&some, i * BLOCK / 1024, BLOCK / 1024)));
        pieces.insert(7, Bytes::new(&blocks(1, 6), 9, 0));
        files.open(&path, false).unwrap().gather(5 * BLOCK as u64, &pieces, false).unwrap();
        all[5 * BLOCK..].fill(4);
        file.clone().send(3 * BLOCK as u64, Bytes::new(&blocks(2, 3), 0, 2 * BLOCK), false, 7).unwrap();
        assert!(matches!(files.back()[..], [(7, Ok(()))]));
        all[..BLOCK].fill(2);
        all[3 * BLOCK..5 * BLOCK].fill(3);
        for step in ["in memory", "on the disk"] {
            let (mut found, look) = (vec![0; SIZE], files.look(&path).unwrap());
            let parts = look.parts().unwrap();
            parts.iter().for_each(|p| look.expect(p));
            look.read(0, &mut found).unwrap();
            // Outside of these parts there may only be zeros.
            let (is_in, end) = (|at| parts.iter().any(|p| p.contains(&(at as u64))), parts.last().unwrap().end);
            assert!(
                all.iter().enumerate().all(|(at, b)| *b == 0 || is_in(at)) && end <= SIZE as u64,
                "{parts:?}, {step}"
            );
            assert!(found == all, "{step}");
            let mut found = Buf::new(SIZE);
            files.sync(&[&*file]).unwrap();
            file.read(0, &mut found).unwrap();
            assert!(found[..] == all, "{step}, read directly");
        }
        files.remove(&path).unwrap();
    }
}
