//! Memory for direct disk access. It starts at a disk block, and is kept for the next use instead of going back to the system.
use std::{
    alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error},
    ops::{Deref, DerefMut},
    ptr::NonNull,
    sync::Mutex,
};

/// The smallest piece the disk reads or writes at once.
pub const BLOCK: usize = 4096;
/// Sizes up to 16 MiB are kept, at most this many bytes for each size.
const SIZES: usize = 24;
const KEEP: usize = 32 << 20;

static FREE: [Mutex<Vec<Start>>; SIZES] = [const { Mutex::new(Vec::new()) }; SIZES];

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

impl Buf {
    /// The content is whatever was there before, so the caller fills all of it.
    pub fn new(len: usize) -> Buf {
        let (class, bytes) = size(len.max(1));
        let kept = FREE.get(class).and_then(|f| f.lock().unwrap().pop());
        let start = kept.map_or_else(
            || {
                let layout = Layout::from_size_align(bytes, BLOCK).unwrap();
                // SAFETY: the size is not zero. The memory is cleared once, so it never holds anything undefined.
                let p = unsafe { alloc_zeroed(layout) };
                NonNull::new(p).unwrap_or_else(|| handle_alloc_error(layout))
            },
            |s| s.0,
        );
        Buf { start, len }
    }
}

impl Drop for Buf {
    fn drop(&mut self) {
        let (class, bytes) = size(self.len.max(1));
        if let Some(f) = FREE.get(class) {
            let mut f = f.lock().unwrap();
            if (f.len() + 1) * bytes <= KEEP {
                return f.push(Start(self.start));
            }
        }
        // SAFETY: allocated in `new` with the same layout, which depends on `len` alone.
        unsafe { dealloc(self.start.as_ptr(), Layout::from_size_align(bytes, BLOCK).unwrap()) }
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
