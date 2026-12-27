#![no_main]
use libfuzzer_sys::fuzz_target;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use velocior::protocol::batch::{self, Batch, COVERED, HEAD};

/// Counts what is really allocated.
struct Counted;

static NOW: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static COUNTED: Counted = Counted;

// SAFETY: all of it is done by the allocator of the system.
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        MOST.fetch_max(NOW.fetch_add(layout.size(), Relaxed) + layout.size(), Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        NOW.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(at, layout) }
    }
}

/// What comes out, and the most memory it took on the way.
fn measured<T>(run: impl FnOnce() -> T) -> (T, usize) {
    let before = NOW.load(Relaxed);
    MOST.store(before, Relaxed);
    let out = run();
    (out, MOST.load(Relaxed) - before)
}

/// What the server reads from a batch lies in it and keeps to what it says, and takes no memory. `check` knows the header and the checksum only, so
/// there can be fewer records than the header says, or later ones. Not in what compaction leaves: the server writes that header after it has read them.
fn look(b: &[u8]) {
    let ((batch, count), memory) = measured(|| (Batch::check(b), batch::records(b).count()));
    assert!(memory == 0, "{memory} bytes of memory to read a batch");
    let Ok(batch) = batch else { return };
    let all = b[HEAD..].as_ptr_range();
    let inside = |part: Option<&[u8]>| part.is_none_or(|p| all.start <= p.as_ptr() && p.as_ptr_range().end <= all.end);
    for r in batch::records(b) {
        assert!(inside(r.key) && inside(r.value), "a record outside of {batch:?}");
        assert!((batch.base..batch.end()).contains(&r.offset), "offset {} in {batch:?}", r.offset);
    }
    assert!(batch::records(b).eq(batch::records(b)), "{batch:?} is read twice, and not the same");
    assert!(count <= if batch.compressed() { 0 } else { batch.records as usize }, "{count} records in {batch:?}");
    if batch.compressed() {
        return;
    }
    let left = batch::thin(b, |_| true);
    let head = Batch::sound(&left).unwrap_or_else(|e| panic!("{e:?} for what is left of {batch:?}"));
    assert!(batch::records(&left).eq(batch::records(b)), "other records are left of {batch:?}");
    assert!(count == head.records as usize, "{count} records in {head:?}");
    assert!(batch::records(&left).all(|r| r.time <= head.max_time), "a later record in {head:?}");
}

fuzz_target!(|data: &[u8]| {
    look(data);
    if data.len() < HEAD {
        return;
    }
    // The same with the right length, format and checksum, to get to what lies behind them.
    let mut b = data.to_vec();
    b[8..12].copy_from_slice(&(data.len() as i32 - 12).to_be_bytes());
    b[16] = 2;
    let crc = crc32c::crc32c(&b[COVERED..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
    look(&b);
});
