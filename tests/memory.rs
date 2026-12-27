//! What a request is counted with is the memory it takes: anything more would get past the limit for the memory of the server.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use velocior::buf::Buf;
use velocior::protocol::messages::ProduceRequest;
use velocior::protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use velocior::protocol::request::Request;
use velocior::protocol::wire::{Message, Records, Writer};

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

#[test]
fn a_request_takes_no_more_memory_than_it_is_counted_with() {
    for (topics, partitions) in [(1, 1), (1, 5), (3, 7), (40, 33)] {
        let partition = |index| PartitionProduceData { index, records: Records::Here(b"batch") };
        let topic = || TopicProduceData {
            name: "t",
            partition_data: (0..partitions).map(partition).collect(),
            ..Default::default()
        };
        let mut w = Writer::default();
        w.i16(ProduceRequest::KEY);
        w.i16(7);
        w.i32(1);
        w.maybe_str(None, false);
        ProduceRequest { topic_data: (0..topics).map(|_| topic()).collect(), ..Default::default() }.encode(&mut w, 7);
        let frame = Arc::new(Buf::copy(&w.buf));

        let before = NOW.load(Relaxed);
        MOST.store(before, Relaxed);
        let request = Request::read(frame).unwrap();
        let (taken, counted) = (MOST.load(Relaxed) - before, request.size() - request.len());
        assert!(
            taken > 0 && taken <= counted,
            "{topics} topics with {partitions}: {taken} bytes taken, {counted} counted"
        );
    }
}
