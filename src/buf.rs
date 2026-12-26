//! Memory for requests and for what goes to the disk. Larger pieces start at a disk block, which direct disk access needs, and are kept for
//! the next use instead of going back to the system.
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
        Buf { start, len }
    }

    pub fn copy(b: &[u8]) -> Buf {
        let mut buf = Buf::new(b.len());
        buf.copy_from_slice(b);
        buf
    }
}

impl Drop for Buf {
    fn drop(&mut self) {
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
