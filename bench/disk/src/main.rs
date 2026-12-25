//! Which way of writing a journal is fastest on this disk?
//! Every way gets the same promise: a write counts only when it survives a power cut.
use std::{
    ffi::CString,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    thread,
    time::{Duration, Instant},
};

const SEGMENT: u64 = 1 << 30;

struct Way {
    name: &'static str,
    direct: bool,
    dsync: bool,
    fdatasync: bool,
    written: bool,
    in_flight: usize,
}

const WAYS: [Way; 8] = [
    Way { name: "page cache + fdatasync", direct: false, dsync: false, fdatasync: true, written: false, in_flight: 1 },
    Way { name: "page cache + DSYNC", direct: false, dsync: true, fdatasync: false, written: false, in_flight: 4 },
    Way { name: "direct + DSYNC", direct: true, dsync: true, fdatasync: false, written: false, in_flight: 1 },
    Way { name: "direct + DSYNC", direct: true, dsync: true, fdatasync: false, written: false, in_flight: 4 },
    Way { name: "direct + DSYNC", direct: true, dsync: true, fdatasync: false, written: false, in_flight: 8 },
    Way {
        name: "direct + DSYNC, recycled file",
        direct: true,
        dsync: true,
        fdatasync: false,
        written: true,
        in_flight: 1,
    },
    Way {
        name: "direct + DSYNC, recycled file",
        direct: true,
        dsync: true,
        fdatasync: false,
        written: true,
        in_flight: 4,
    },
    Way { name: "direct, no promise", direct: true, dsync: false, fdatasync: false, written: false, in_flight: 4 },
];

fn check(r: i64, what: &str) -> i64 {
    if r < 0 {
        panic!("{what}: {}", std::io::Error::last_os_error())
    }
    r
}

fn aligned(len: usize) -> &'static mut [u8] {
    let mut p = std::ptr::null_mut();
    check(-(unsafe { libc::posix_memalign(&mut p, 4096, len) } as i64), "memalign");
    let b = unsafe { std::slice::from_raw_parts_mut(p as *mut u8, len) };
    for (i, x) in b.iter_mut().enumerate() {
        *x = (i * 31 + i / 7) as u8
    }
    b
}

fn cpu() -> f64 {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    (u.ru_utime.tv_sec + u.ru_stime.tv_sec) as f64 + (u.ru_utime.tv_usec + u.ru_stime.tv_usec) as f64 / 1e6
}

fn run(dir: &str, w: &Way, size: usize, time: Duration) {
    let path = CString::new(format!("{dir}/trial-{}.log", if w.written { "written" } else { "fresh" })).unwrap();
    if !w.written {
        unsafe { libc::unlink(path.as_ptr()) };
    }
    let flags = libc::O_RDWR | libc::O_CREAT | if w.direct { libc::O_DIRECT } else { 0 };
    let fd = check(unsafe { libc::open(path.as_ptr(), flags, 0o644) } as i64, "open") as i32;
    check(unsafe { libc::fallocate(fd, 0, 0, SEGMENT as i64) } as i64, "fallocate");
    if !w.written {
        check(unsafe { libc::fsync(fd) } as i64, "fsync");
    }
    let (at, bytes) = (AtomicU64::new(0), AtomicU64::new(0));
    let (start, c0) = (Instant::now(), cpu());
    let mut lat: Vec<u64> = thread::scope(|s| {
        let hands: Vec<_> = (0..w.in_flight)
            .map(|_| {
                s.spawn(|| {
                    let b = aligned(size);
                    let mut lat = Vec::new();
                    while start.elapsed() < time {
                        let pos = at.fetch_add(size as u64, Relaxed);
                        if pos + size as u64 > SEGMENT {
                            break;
                        }
                        let t = Instant::now();
                        let v = libc::iovec { iov_base: b.as_mut_ptr() as _, iov_len: size };
                        let n = check(
                            unsafe { libc::pwritev2(fd, &v, 1, pos as i64, if w.dsync { libc::RWF_DSYNC } else { 0 }) }
                                as i64,
                            "write",
                        );
                        assert_eq!(n as usize, size);
                        if w.fdatasync {
                            check(unsafe { libc::fdatasync(fd) } as i64, "sync");
                        }
                        lat.push(t.elapsed().as_nanos() as u64);
                        bytes.fetch_add(size as u64, Relaxed);
                    }
                    lat
                })
            })
            .collect();
        hands.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    let (secs, gb) = (start.elapsed().as_secs_f64(), bytes.load(Relaxed) as f64 / 1e9);
    lat.sort_unstable();
    let p = |q: f64| lat[((lat.len() - 1) as f64 * q) as usize] as f64 / 1e6;
    println!(
        "| {} | {} | {} | {:.0} | {:.0} | {:.2} | {:.2} | {:.2} | {:.2} |",
        w.name,
        w.in_flight,
        size >> 10,
        lat.len() as f64 / secs,
        gb * 1000.0 / secs,
        p(0.5),
        p(0.99),
        p(0.999),
        (cpu() - c0) / gb
    );
    unsafe { libc::close(fd) };
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (dir, ms) = (&a[1], a.get(2).map_or(1000, |x| x.parse().unwrap()));
    // A file whose blocks were all written before, as a recycled journal file would be.
    let path = CString::new(format!("{dir}/trial-written.log")).unwrap();
    let fd = check(
        unsafe { libc::open(path.as_ptr(), libc::O_RDWR | libc::O_CREAT | libc::O_DIRECT, 0o644) } as i64,
        "open",
    ) as i32;
    let b = aligned(4 << 20);
    for i in 0..SEGMENT / b.len() as u64 {
        check(unsafe { libc::pwrite(fd, b.as_ptr() as _, b.len(), (i * b.len() as u64) as i64) } as i64, "fill");
    }
    check(unsafe { libc::fsync(fd) } as i64, "fsync");
    println!(
        "| Way | In flight | KB per write | Writes/s | MB/s | p50 ms | p99 ms | p99.9 ms | CPU s/GB |\n|---|---|---|---|---|---|---|---|---|"
    );
    for size in [4 << 10, 64 << 10, 512 << 10] {
        for w in &WAYS {
            run(dir, w, size, Duration::from_millis(ms))
        }
    }
    for f in ["written", "fresh"] {
        let _ = std::fs::remove_file(format!("{dir}/trial-{f}.log"));
    }
}
