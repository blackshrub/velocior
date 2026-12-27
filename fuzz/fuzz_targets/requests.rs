#![no_main]
use libfuzzer_sys::fuzz_target;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use velocior::buf::Buf;
use velocior::protocol::messages::{self, APIS};
use velocior::protocol::request::Request;
use velocior::protocol::wire::{Message, Reader, Writer};

/// Counts what is really allocated, to hold it against what the server believes.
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

/// Reads a body and writes it again: how many bytes were read, and those that were written. Nothing if the server refuses it.
fn again<'a, M: Message<'a>>(v: i16, body: &'a [u8]) -> Option<(usize, Vec<u8>)> {
    let mut r = Reader::limited(body);
    let (message, memory) = measured(|| M::decode(&mut r, v));
    assert!(memory <= r.taken, "{memory} bytes of memory, {} counted", r.taken);
    let mut w = Writer::default();
    message.ok()?.encode(&mut w, v);
    Some((body.len() - r.left(), w.buf))
}

/// What was read is what is written. A yes may look different (every number but 0 is one), and so may a message of another length: a number was longer
/// than it has to be, or there was a field that this server does not know. What was written itself has to come out the same again in any case.
fn same<'a, M: Message<'a>>(name: &str, v: i16, read: &[u8], written: &'a [u8]) {
    let differs = |(a, b): (&u8, &u8)| a != b && !(*a > 1 && *b == 1);
    let at = read.iter().zip(written).position(differs).filter(|_| read.len() == written.len());
    if let Some(at) = at {
        let [a, b] = [read, written].map(|all| &all[at..all.len().min(at + 6)]);
        panic!("{name} {v} is written differently at {at} of {}: {a:02x?} became {b:02x?}", read.len());
    }
    let (length, second) =
        again::<M>(v, written).unwrap_or_else(|| panic!("{name} {v} cannot read what it wrote: {written:02x?}"));
    assert!(length == written.len() && second == written, "{name} {v} wrote {written:02x?} and then {second:02x?}");
}

fuzz_target!(|data: &[u8]| {
    let [api, version, body @ ..] = data else { return };
    let api = &APIS[*api as usize % APIS.len()];
    let (key, v) = (api.0, api.2 + *version as i16 % (api.3 - api.2 + 1));

    macro_rules! find {
        ($($m:ident),*) => {
            $(if <messages::$m as Message>::REQUEST && <messages::$m as Message>::KEY == key {
                if let Some((read, written)) = again::<messages::$m>(v, body) {
                    same::<messages::$m>(stringify!($m), v, &body[..read], &written);
                }
            })*
        };
    }
    velocior::every_message!(find);

    let mut w = Writer::default();
    w.i16(key);
    w.i16(v);
    w.i32(1);
    w.maybe_str(Some("fuzz"), false);
    if v >= api.4 {
        w.uvarint(0);
    }
    w.buf.extend_from_slice(body);
    let frame = Arc::new(Buf::copy(&w.buf));
    let (request, memory) = measured(|| Request::read(frame));
    if let Ok(request) = request {
        let counted = request.size() - request.len();
        assert!(memory <= counted, "{memory} bytes of memory, {counted} counted");
    }
});
