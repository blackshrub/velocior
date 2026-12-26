//! Memory for requests and for what goes to the disk. Larger pieces start at a disk block, which direct disk access needs, and are kept for
//! the next use instead of going back to the system. A piece can also be a part of a file.
use std::{
    alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error},
    ops::{Deref, DerefMut},
    ptr::NonNull,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

/// The smallest piece the disk reads or writes at once.
pub const BLOCK: usize = 4096;
/// Sizes from one block up to 16 MiB are kept, at most this many bytes of each size and of all together.
const SIZES: usize = 24;
const KEEP: usize = 48 << 20;
const KEEP_ALL: usize = 96 << 20;

static FREE: [Mutex<Vec<Start>>; SIZES] = [const { Mutex::new(Vec::new()) }; SIZES];
static KEPT: AtomicUsize = AtomicUsize::new(0);

struct Start(NonNull<u8>);
// SAFETY: it is the only handle to memory that nobody uses.
unsafe impl Send for Start {}

pub struct Buf {
    start: NonNull<u8>,
    len: usize,
    /// The file that it is a part of. Without one the memory belongs to it alone.
    map: Option<Arc<Map>>,
}

/// A file as memory: whatever is put there is in the file.
///
/// It stays as it is when the file is deleted. But as long as there is a part of it, nobody may cut the file or use it for something else.
pub struct Map {
    start: NonNull<u8>,
    len: usize,
}

// SAFETY: it hands out every part only once, and does nothing else with its memory.
unsafe impl Send for Map {}
unsafe impl Sync for Map {}

impl Map {
    /// The first bytes of a file. Without a file it is plain memory, for tests. None if the system cannot do that.
    #[cfg(target_os = "linux")]
    pub fn new(file: Option<&std::fs::File>, len: usize) -> Option<Arc<Map>> {
        use std::os::fd::AsRawFd;
        let (file, kind) = file.map_or((-1, libc::MAP_ANONYMOUS), |f| (f.as_raw_fd(), 0));
        let (access, null) = (libc::PROT_READ | libc::PROT_WRITE, std::ptr::null_mut());
        // SAFETY: this makes new memory and touches no other. The advice is that nothing around a part should come from the disk with it.
        let start = unsafe {
            let start = libc::mmap(null, len, access, libc::MAP_SHARED | kind, file, 0);
            if start == libc::MAP_FAILED {
                return None;
            }
            libc::madvise(start, len, libc::MADV_RANDOM);
            start
        };
        Some(Arc::new(Map { start: NonNull::new(start.cast()).unwrap(), len }))
    }

    #[cfg(not(target_os = "linux"))]
    pub fn new(_: Option<&std::fs::File>, _: usize) -> Option<Arc<Map>> {
        None
    }

    /// A part of it, in whole blocks, for somebody who fills all of it. None if the system cannot do that.
    ///
    /// All its pages are made at once. That takes less time than to make each one when it is used first, and tells about an error that would end
    /// the program there.
    ///
    /// # Safety
    /// Nobody had this part before.
    pub unsafe fn part(self: &Arc<Map>, at: usize, len: usize) -> Option<Buf> {
        assert!(at + len <= self.len);
        // SAFETY: the part lies in the memory.
        let start = unsafe { self.start.add(at) };
        #[cfg(target_os = "linux")]
        // SAFETY: as above. The number is that of MADV_POPULATE_WRITE. Before version 5.14, Linux says that it does not know it.
        let made = unsafe { libc::madvise(start.as_ptr().cast(), len, 23) } == 0;
        #[cfg(not(target_os = "linux"))]
        let made = false;
        made.then(|| Buf { start, len, map: Some(self.clone()) })
    }

    /// Its pages do not belong to this process any more, only to the system, like everything else that the system remembers of a file. Whoever
    /// uses them again gets them from there.
    pub fn rest(&self) {
        #[cfg(target_os = "linux")]
        // SAFETY: the memory of a file keeps its content.
        unsafe {
            libc::madvise(self.start.as_ptr().cast(), self.len, libc::MADV_DONTNEED)
        };
    }
}

impl Drop for Map {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        // SAFETY: made in `new`, and every part holds this value, so nobody uses it any more.
        unsafe {
            libc::munmap(self.start.as_ptr().cast(), self.len)
        };
    }
}

// SAFETY: a `Buf` owns its memory like a `Vec` does.
unsafe impl Send for Buf {}
unsafe impl Sync for Buf {}

/// Rounds up to whole blocks.
pub const fn blocks(n: usize) -> usize {
    n.div_ceil(BLOCK) * BLOCK
}

/// Two sizes for each doubling (4, 8, 12, 16, 24, 32, 48 KiB...), so that little is wasted.
fn size(len: usize) -> (usize, usize) {
    let mut class = 0;
    loop {
        let n = match class {
            0 => BLOCK,
            c if c % 2 == 1 => (BLOCK * 2) << (c / 2),
            c => (BLOCK * 3) << (c / 2 - 1),
        };
        if n >= len {
            return (class, n);
        }
        class += 1;
    }
}

/// What is really taken from the system. Less than a block needs no special place.
fn layout(len: usize) -> Layout {
    if len < BLOCK {
        Layout::from_size_align(len.max(1), 16).unwrap()
    } else {
        Layout::from_size_align(size(len).1, BLOCK).unwrap()
    }
}

/// Memory of the right size that was used before, or the list where it goes.
fn kept(len: usize) -> Option<&'static Mutex<Vec<Start>>> {
    if len < BLOCK { None } else { FREE.get(size(len).0) }
}

impl Buf {
    /// The content is whatever was there before, so the caller fills all of it.
    pub fn new(len: usize) -> Buf {
        let layout = layout(len);
        let start = match kept(len).and_then(|f| f.lock().unwrap().pop()) {
            Some(s) => {
                KEPT.fetch_sub(layout.size(), Relaxed);
                s.0
            }
            None => {
                // SAFETY: the size is not zero. The memory is cleared once, so it never holds anything undefined.
                let p = unsafe { alloc_zeroed(layout) };
                NonNull::new(p).unwrap_or_else(|| handle_alloc_error(layout))
            }
        };
        Buf { start, len, map: None }
    }

    pub fn copy(b: &[u8]) -> Buf {
        let mut buf = Buf::new(b.len());
        buf.copy_from_slice(b);
        buf
    }
}

impl Drop for Buf {
    fn drop(&mut self) {
        if self.map.is_some() {
            return;
        }
        let layout = layout(self.len);
        if let Some(f) = kept(self.len)
            && KEPT.load(Relaxed) + layout.size() <= KEEP_ALL
        {
            let mut f = f.lock().unwrap();
            if (f.len() + 1) * layout.size() <= KEEP {
                KEPT.fetch_add(layout.size(), Relaxed);
                return f.push(Start(self.start));
            }
        }
        // SAFETY: allocated in `new` with the same layout, which depends on `len` alone.
        unsafe { dealloc(self.start.as_ptr(), layout) }
    }
}

impl Deref for Buf {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: `len` bytes from `start` belong to this value and are initialized.
        unsafe { std::slice::from_raw_parts(self.start.as_ptr(), self.len) }
    }
}

impl DerefMut for Buf {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as above, and `self` is borrowed exclusively.
        unsafe { std::slice::from_raw_parts_mut(self.start.as_ptr(), self.len) }
    }
}

impl std::fmt::Debug for Buf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Buf({} bytes)", self.len)
    }
}

/// A part of a buffer. The buffer stays as long as any part of it is in use.
#[derive(Debug, Clone)]
pub struct Bytes {
    buf: Arc<Buf>,
    at: u32,
    len: u32,
}

impl Bytes {
    pub fn new(buf: &Arc<Buf>, at: usize, len: usize) -> Bytes {
        assert!(at + len <= buf.len);
        Bytes { buf: buf.clone(), at: at as u32, len: len as u32 }
    }

    /// Replaces bytes where they are.
    ///
    /// # Safety
    /// Nobody else may look at these bytes or change them at the same time.
    pub unsafe fn patch(&self, at: usize, bytes: &[u8]) {
        assert!(at + bytes.len() <= self.len as usize);
        // SAFETY: the place lies in the buffer, and the caller makes sure that nobody else uses it.
        unsafe {
            let to = self.buf.start.as_ptr().add(self.at as usize + at);
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), to, bytes.len());
        }
    }
}

impl Deref for Bytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: `new` checked the bounds. This looks at no byte outside of this part, because those may be patched right now.
        unsafe { std::slice::from_raw_parts(self.buf.start.as_ptr().add(self.at as usize), self.len as usize) }
    }
}

impl PartialEq for Bytes {
    fn eq(&self, other: &Bytes) -> bool {
        **self == **other
    }
}

impl From<&[u8]> for Bytes {
    fn from(b: &[u8]) -> Self {
        Bytes { buf: Arc::new(Buf::copy(b)), at: 0, len: b.len() as u32 }
    }
}
