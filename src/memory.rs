//! The memory allocator: mimalloc, called the short way.
//!
//! A server like this one asks for a few small pieces of memory for each request. The usual binding goes the way for unusual alignments
//! each time, and that is several times as long.
use libmimalloc_sys::*;
use std::alloc::{GlobalAlloc, Layout};

pub struct Memory;

/// Whether a plain piece of this size begins where it has to. mimalloc hands out blocks of whole words, and from 16 bytes on each one begins at a
/// multiple of 16.
fn is_plain(size: usize, align: usize) -> bool {
    align <= size_of::<usize>() || align <= 16 && size >= 16
}

// SAFETY: mimalloc keeps to these rules itself, and `is_plain` says when it needs to know the alignment for that.
unsafe impl GlobalAlloc for Memory {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        // SAFETY: any size and any power of two are fine, and these come from a valid layout.
        unsafe {
            if is_plain(l.size(), l.align()) { mi_malloc(l.size()) } else { mi_malloc_aligned(l.size(), l.align()) }
                .cast()
        }
    }

    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        // SAFETY: as above.
        unsafe {
            if is_plain(l.size(), l.align()) { mi_zalloc(l.size()) } else { mi_zalloc_aligned(l.size(), l.align()) }
                .cast()
        }
    }

    unsafe fn dealloc(&self, p: *mut u8, _: Layout) {
        // SAFETY: the caller gives back what one of the others has returned.
        unsafe { mi_free(p.cast()) }
    }

    unsafe fn realloc(&self, p: *mut u8, l: Layout, size: usize) -> *mut u8 {
        // SAFETY: as above. What stays where it is was aligned before.
        unsafe {
            if is_plain(size, l.align()) {
                mi_realloc(p.cast(), size)
            } else {
                mi_realloc_aligned(p.cast(), size, l.align())
            }
            .cast()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_piece_begins_where_it_has_to() {
        let mut all = Vec::new();
        for align in [1, 2, 4, 8, 16, 32, 64, 4096] {
            for size in (1..300).chain([1000, 4095, 4096, 5000, 70_000, 3 << 20]) {
                let l = Layout::from_size_align(size, align).unwrap();
                let larger = Layout::from_size_align(size * 3 + 1, align).unwrap();
                // SAFETY: each piece is given back once, with the layout it has at that time.
                unsafe {
                    let (a, b) = (Memory.alloc(l), Memory.alloc_zeroed(l));
                    assert!(std::slice::from_raw_parts(b, size).iter().all(|x| *x == 0));
                    a.write_bytes(1, size);
                    b.write_bytes(2, size);
                    let a = Memory.realloc(a, l, larger.size());
                    assert!(std::slice::from_raw_parts(a, size).iter().all(|x| *x == 1));
                    assert!(a.addr().is_multiple_of(align) && b.addr().is_multiple_of(align), "{size} {align}");
                    all.extend([(a, larger), (b, l)]);
                }
            }
        }
        // SAFETY: as above.
        all.into_iter().for_each(|(p, l)| unsafe { Memory.dealloc(p, l) });
    }
}
