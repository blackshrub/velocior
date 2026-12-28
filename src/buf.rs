//! Memory for requests and for what goes to the disk. Larger pieces start at a disk block, which direct disk access needs, and are kept for
//! the next use instead of going back to the system. A piece can also be a part of a file, or of the ring in `recent`.
use crate::recent::Ring;
use std::{
    alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error},
    ops::{Deref, DerefMut},
    ptr::NonNull,
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicUsize,
            Ordering::{Acquire, Relaxed},
            fence,
        },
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
    owner: Owner,
}

/// Whose memory it is.
enum Owner {
    Itself,
    File {
        _map: Arc<Map>,
    },
    /// And the place there.
    Ring(Arc<Ring>, u64),
}

/// A file as memory: whatever is put there is in the file.
///
/// It stays as it is when the file is deleted. But as long as there is a part of it, nobody may cut the file or use it for something else.
pub struct Map {
    start: NonNull<u8>,
    len: usize,
    /// Nearly all pages before this byte belong to this process already.
    there: AtomicUsize,
}

// SAFETY: whoever asks for a part makes sure that nobody else changes it, and nothing else happens with the memory.
unsafe impl Send for Map {}
unsafe impl Sync for Map {}

impl Map {
    /// The first bytes of a file. Without a file it is plain memory, for tests. None if the system cannot do that.
    #[cfg(target_os = "linux")]
    pub fn new(file: Option<&std::fs::File>, len: usize) -> Option<Arc<Map>> {
        use std::os::fd::AsRawFd;
        let (file, kind) = file.map_or((-1, libc::MAP_ANONYMOUS), |f| (f.as_raw_fd(), 0));
        let (access, null) = (libc::PROT_READ | libc::PROT_WRITE, std::ptr::null_mut());
        // Without any advice about how it is used. After MADV_RANDOM the system does not see that a page is in use. It would take those away before
        // all others when it is short of memory, and then everybody has to wait until they come back from the disk.
        // SAFETY: this makes new memory and touches no other.
        let start = unsafe { libc::mmap(null, len, access, libc::MAP_SHARED | kind, file, 0) };
        if start == libc::MAP_FAILED {
            return None;
        }
        Some(Arc::new(Map { start: NonNull::new(start.cast()).unwrap(), len, there: AtomicUsize::new(0) }))
    }

    #[cfg(not(target_os = "linux"))]
    pub fn new(_: Option<&std::fs::File>, _: usize) -> Option<Arc<Map>> {
        None
    }

    /// A part of it, in whole blocks, for somebody who fills all of it. None if the system cannot do that.
    ///
    /// All pages that are not there are made at once. That takes less time than to make each one when it is used first, and tells about an error
    /// that would end the program there.
    ///
    /// # Safety
    /// Nobody else has any of it.
    pub unsafe fn part(self: &Arc<Map>, at: usize, len: usize) -> Option<Buf> {
        // MADV_POPULATE_WRITE
        self.get(at, len, 23)
    }

    /// The same for its first bytes, and for somebody who only reads them.
    ///
    /// # Safety
    /// Nobody changes any of them as long as this is there.
    pub unsafe fn look(self: &Arc<Map>, len: usize) -> Option<Buf> {
        // MADV_POPULATE_READ
        self.get(0, len, 22)
    }

    fn get(self: &Arc<Map>, at: usize, len: usize, advice: i32) -> Option<Buf> {
        assert!(at + len <= self.len);
        // SAFETY: the part lies in the memory.
        let start = unsafe { self.start.add(at) };
        #[cfg(target_os = "linux")]
        // SAFETY: as above. Before version 5.14, Linux says that it does not know this advice.
        let made =
            at + len <= self.there.load(Relaxed) || unsafe { libc::madvise(start.as_ptr().cast(), len, advice) } == 0;
        #[cfg(not(target_os = "linux"))]
        let made = {
            let _ = advice;
            false
        };
        made.then(|| Buf { start, len, owner: Owner::File { _map: self.clone() } })
    }

    /// Nobody has a part of it any more, so all of it can be given out again.
    pub fn is_free(self: &Arc<Map>) -> bool {
        // Whoever had one has done with it whatever they wanted before this sees that it is gone.
        Arc::strong_count(self) == 1 && {
            fence(Acquire);
            true
        }
    }

    /// It was filled up to here.
    pub fn keep(&self, len: usize) {
        self.there.fetch_max(len, Relaxed);
    }

    /// The system has brought its pages to the disk, so it wants to know about each one that is changed again. `part` tells it about all of them at once.
    pub fn renew(&self) {
        self.there.store(0, Relaxed);
    }

    /// Its pages do not belong to this process any more, only to the system, like everything else that the system remembers of a file. Whoever
    /// uses them again gets them from there.
    pub fn rest(&self) {
        self.renew();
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
        Buf { start, len, owner: Owner::Itself }
    }

    pub fn copy(b: &[u8]) -> Buf {
        let mut buf = Buf::new(b.len());
        buf.copy_from_slice(b);
        buf
    }

    /// A piece of the ring. It gives the place back when it goes.
    ///
    /// # Safety
    /// The bytes lie in the ring, and nobody else changes them or takes them away as long as this is there. If somebody else reads them, nobody may
    /// write here.
    pub unsafe fn of_ring(start: NonNull<u8>, len: usize, ring: Arc<Ring>, place: u64) -> Buf {
        Buf { start, len, owner: Owner::Ring(ring, place) }
    }

    /// Where it lies in the ring, if it does.
    pub fn place(&self) -> Option<u64> {
        if let Owner::Ring(_, place) = &self.owner { Some(*place) } else { None }
    }
}

impl Drop for Buf {
    fn drop(&mut self) {
        match &self.owner {
            Owner::Itself => {}
            Owner::File { .. } => return,
            Owner::Ring(ring, place) => return ring.give_back(*place, self.len),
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

    /// A part of this part.
    pub fn part(&self, at: usize, len: usize) -> Bytes {
        assert!(at + len <= self.len as usize);
        Bytes::new(&self.buf, self.at as usize + at, len)
    }

    /// Where it lies in the ring, if it does.
    pub fn place(&self) -> Option<u64> {
        self.buf.place().map(|p| p + self.at as u64)
    }

    /// Bytes in the whole buffer. All of them stay in memory because of this part.
    pub fn whole(&self) -> usize {
        self.buf.len
    }

    /// Whether the other one is a part of the same buffer.
    pub fn is_beside(&self, other: &Bytes) -> bool {
        Arc::ptr_eq(&self.buf, &other.buf)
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
