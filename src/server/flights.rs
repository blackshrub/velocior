//! Writes that go on by themselves, while the thread that began them does something else.
//!
//! On Linux the kernel does that. This is its older interface for it. The newer one, io_uring, is closed in most containers, and may leave a write
//! to a thread that ends when the program is killed. Here a write that the kernel has taken reaches the file whatever happens to the program, and
//! the next program that opens the file finds it there.
//!
//! Everywhere else there are threads that wait for one write each.
use super::{
    Queue,
    files::{File, Open},
};
use crate::buf::Bytes;
use std::{
    io,
    sync::{Arc, OnceLock},
    thread,
};

/// So many writes go on at the same time where threads carry them out.
const THREADS: usize = 8;

#[derive(Clone)]
pub enum Flights {
    #[cfg(all(target_os = "linux", target_endian = "little"))]
    Kernel(Arc<kernel::Kernel>),
    Threads(Arc<Threads>),
}

/// A write, its number, and whether it has to be on disk at its end.
type Job = (Arc<Open>, u64, Bytes, bool, u64);

#[derive(Default)]
pub struct Threads {
    /// They are there.
    begun: OnceLock<()>,
    jobs: Queue<Job>,
    over: Queue<(u64, io::Result<()>)>,
}

impl Flights {
    /// The kernel only takes care of direct writes by itself.
    pub fn new(direct: bool) -> Flights {
        #[cfg(all(target_os = "linux", target_endian = "little"))]
        if direct && let Some(kernel) = kernel::Kernel::new() {
            return Flights::Kernel(Arc::new(kernel));
        }
        let _ = direct;
        Flights::Threads(Arc::default())
    }

    pub fn send(self, file: Arc<Open>, at: u64, bytes: Bytes, durable: bool, number: u64) -> io::Result<()> {
        match self {
            #[cfg(all(target_os = "linux", target_endian = "little"))]
            Flights::Kernel(kernel) => kernel.send(&file.file, at, bytes, durable, number),
            Flights::Threads(threads) => {
                threads.begun.get_or_init(|| {
                    for _ in 0..THREADS {
                        let t = threads.clone();
                        thread::spawn(move || {
                            loop {
                                let (file, at, bytes, durable, number) = t.jobs.next();
                                t.over.push((number, file.write(at, &bytes, durable)));
                            }
                        });
                    }
                });
                threads.jobs.push((file, at, bytes, durable, number));
                Ok(())
            }
        }
    }

    pub fn back(&self) -> Vec<(u64, io::Result<()>)> {
        match self {
            #[cfg(all(target_os = "linux", target_endian = "little"))]
            Flights::Kernel(kernel) => kernel.back(),
            Flights::Threads(threads) => vec![threads.over.next()],
        }
    }
}

#[cfg(all(target_os = "linux", target_endian = "little"))]
mod kernel {
    use crate::{buf::Bytes, server::nap::Naps};
    use std::{fs, io, os::fd::AsRawFd, ptr, sync::Mutex, time::Instant};

    /// So many writes can be on their way. The journal never has as many.
    const MOST: usize = 256;
    /// `IOCB_CMD_PWRITE`.
    const WRITE: u16 = 1;

    /// `struct iocb`.
    #[repr(C)]
    #[derive(Default)]
    struct Call {
        number: u64,
        key: u32,
        flags: i32,
        what: u16,
        priority: i16,
        file: u32,
        from: u64,
        len: u64,
        at: i64,
        rest: [u32; 4],
    }

    /// `struct io_event`.
    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct Over {
        number: u64,
        call: u64,
        result: i64,
        more: i64,
    }

    pub struct Kernel {
        context: libc::c_ulong,
        /// The kernel reads from this memory for as long as the write is on its way.
        flying: Mutex<Vec<(u64, Bytes)>>,
        since: Instant,
        naps: Mutex<Naps>,
    }

    impl Kernel {
        /// None if the kernel cannot do it, or not for one more program.
        pub fn new() -> Option<Kernel> {
            let mut context: libc::c_ulong = 0;
            // SAFETY: the call only writes into `context`.
            let done = unsafe { libc::syscall(libc::SYS_io_setup, MOST as libc::c_uint, &mut context) } == 0;
            done.then(|| Kernel { context, flying: Mutex::default(), since: Instant::now(), naps: Mutex::default() })
        }

        pub fn send(&self, file: &fs::File, at: u64, bytes: Bytes, durable: bool, number: u64) -> io::Result<()> {
            let mut call = Call {
                number,
                flags: if durable { libc::RWF_DSYNC } else { 0 },
                what: WRITE,
                file: file.as_raw_fd() as u32,
                from: bytes.as_ptr() as u64,
                len: bytes.len() as u64,
                at: at as i64,
                ..Default::default()
            };
            self.flying.lock().unwrap().push((number, bytes));
            let mut calls = [ptr::from_mut(&mut call)];
            // SAFETY: the kernel is done with `calls` when this returns, and `flying` holds the bytes until the write is over.
            if unsafe { libc::syscall(libc::SYS_io_submit, self.context, 1, calls.as_mut_ptr()) } == 1 {
                return Ok(());
            }
            let e = io::Error::last_os_error();
            self.landed(number);
            Err(e)
        }

        fn landed(&self, number: u64) -> Bytes {
            let mut flying = self.flying.lock().unwrap();
            let i = flying.iter().position(|f| f.0 == number).unwrap();
            flying.swap_remove(i).1
        }

        /// Only one thread at a time can ask for it.
        pub fn back(&self) -> Vec<(u64, io::Result<()>)> {
            let (mut over, mut n, mut waits) = ([Over::default(); 32], 0, true);
            let mut wait = |most: *const libc::timespec| {
                // SAFETY: `over` has room for as many as the call may return, and `most` is null or lives as long as the call.
                n = unsafe {
                    libc::syscall(libc::SYS_io_getevents, self.context, 1, over.len(), over.as_mut_ptr(), most)
                };
                n == 0
            };
            let (mut naps, now) = (self.naps.lock().unwrap(), || self.since.elapsed());
            naps.nap(now, None, |time| {
                waits = wait(time);
                waits
            });
            if waits {
                wait(ptr::null());
            }
            naps.work(now());
            let result = |o: &Over| {
                let len = self.landed(o.number).len() as i64;
                let result = match o.result {
                    n if n == len => Ok(()),
                    n if n < 0 => Err(io::Error::from_raw_os_error(-n as i32)),
                    _ => Err(io::ErrorKind::WriteZero.into()),
                };
                (o.number, result)
            };
            over[..n.max(0) as usize].iter().map(result).collect()
        }
    }

    impl Drop for Kernel {
        fn drop(&mut self) {
            // SAFETY: a plain system call. It returns when all writes are over.
            unsafe { libc::syscall(libc::SYS_io_destroy, self.context) };
        }
    }
}

#[cfg(all(test, target_os = "linux", target_endian = "little"))]
mod tests {
    use super::*;

    #[test]
    fn whoever_asks_waits_until_a_write_is_over() {
        let path = std::env::temp_dir().join(format!("velocior-flights-{}", std::process::id()));
        let file = std::fs::File::create(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        // Some systems for containers do not have this part of the kernel.
        let Some(kernel) = kernel::Kernel::new().map(Arc::new) else { return };
        let other = kernel.clone();
        let back = thread::spawn(move || other.back());
        // This is longer than any nap.
        thread::sleep(std::time::Duration::from_millis(50));
        assert!(!back.is_finished(), "nothing is on its way");
        kernel.send(&file, 0, Bytes::from(&[7; 100][..]), false, 5).unwrap();
        let back = back.join().unwrap();
        assert!(matches!(back[..], [(5, Ok(()))]), "{back:?}");
    }
}
