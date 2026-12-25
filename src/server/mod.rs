//! The running server: threads for sockets, threads for the disk, and the core between them.
//!
//! No thread belongs to the core. Whoever has events for it runs it, and takes along what others have left in the meantime. At low load an
//! event therefore never waits for another thread to wake up, and at high load the events of all threads are handled in one go.
pub mod disk;
mod net;

use crate::{
    archive::{Archive, Settle},
    core::{Answer, Clean, Core, Event, Now, Out, Reply, Settings},
    journal::{self, Job},
};
use disk::{Folder, Journal, Queue};
use std::{
    fs, io,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicBool, AtomicI64, AtomicUsize,
            Ordering::{Relaxed, SeqCst},
        },
    },
    thread,
    time::{Duration, Instant, SystemTime},
};

pub struct Options {
    pub listen: SocketAddr,
    pub data: PathBuf,
    pub threads: usize,
    /// Requests that are being worked on may use this much memory. Beyond it the server stops reading from sockets for a moment.
    pub memory: usize,
    pub settings: Settings,
}

pub struct Shared {
    core: Mutex<Core>,
    inbox: Mutex<Vec<Event>>,
    mail: Vec<net::Mail>,
    jobs: Queue<Job>,
    chores: Queue<Chore>,
    cold: Queue<Reply>,
    archive: Archive,
    hurry: Arc<AtomicBool>,
    clock: Instant,
    /// When the first network thread wakes up to let time pass in the core.
    alarm: AtomicI64,
    /// Bytes of requests that are not answered yet.
    load: AtomicUsize,
    memory: usize,
    request: usize,
}

/// Work on segments that nobody waits for.
enum Chore {
    Settle(Settle),
    Clean(Clean),
}

/// Threads that get old records from segments.
const READERS: usize = 4;

/// Rounds in a row that a thread works for others before it looks after its own sockets again.
const ROUNDS: usize = 8;

impl Shared {
    fn now(&self) -> Now {
        let wall = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_millis() as i64;
        Now { wall, steady: self.clock.elapsed().as_millis() as i64 }
    }

    /// Hands events to the core. Replies for the calling thread go to `mine`, everything else to where it belongs.
    ///
    /// Returns true if events may be left that nobody works on. The caller then has to come back soon.
    fn run(
        &self,
        events: &mut Vec<Event>,
        me: Option<u32>,
        mine: &mut Vec<Reply>,
        mut job: Option<&mut Option<Job>>,
    ) -> bool {
        if !events.is_empty() {
            self.inbox.lock().unwrap().append(events);
        }
        for _ in 0..ROUNDS {
            // Taken: whoever has it looks into the inbox once more after giving it back, so nothing is left behind.
            let Ok(mut core) = self.core.try_lock() else { return false };
            let todo = std::mem::take(&mut *self.inbox.lock().unwrap());
            let mut out = Out::default();
            for event in todo {
                core.handle(self.now(), event, &mut out);
            }
            core.finish(self.now(), &mut out);
            let deadline = core.deadline().unwrap_or(i64::MAX);
            self.hurry.store(core.filling(), Relaxed);
            drop(core);
            self.deliver(out, me, mine, job.as_deref_mut());
            if deadline < self.alarm.fetch_min(deadline, SeqCst) && me != Some(0) {
                self.mail[0].wake();
            }
            if self.inbox.lock().unwrap().is_empty() {
                return false;
            }
        }
        true
    }

    fn deliver(&self, out: Out, me: Option<u32>, mine: &mut Vec<Reply>, job: Option<&mut Option<Job>>) {
        let mut jobs = out.jobs.into_iter();
        // A disk thread keeps one job for itself instead of waking another thread for it.
        if let Some(own) = job.filter(|j| j.is_none()) {
            *own = jobs.next();
        }
        jobs.for_each(|j| self.jobs.push(j));
        out.cold.into_iter().for_each(|r| self.cold.push(r));
        out.clean.into_iter().for_each(|c| self.chores.push(Chore::Clean(c)));
        out.settle.into_iter().for_each(|s| self.chores.push(Chore::Settle(s)));
        let mut others: Vec<Vec<Reply>> = Vec::new();
        for r in out.replies {
            if Some(r.to.thread) == me {
                mine.push(r);
            } else {
                others.resize_with(self.mail.len().max(others.len()), Vec::new);
                others[r.to.thread as usize].push(r);
            }
        }
        for (mail, replies) in self.mail.iter().zip(others).filter(|x| !x.1.is_empty()) {
            mail.post(|p| p.replies.extend(replies));
        }
    }

    fn write_jobs(&self, journal: &Journal) {
        let mut own = None;
        loop {
            let job = own.take().unwrap_or_else(|| self.jobs.next());
            let group = journal.run(&job).unwrap_or_else(|e| {
                // After a failed write nobody knows what is on disk. Going on would mean to promise what cannot be kept.
                eprintln!("The journal cannot be written: {e}. The server stops, so that nothing is confirmed that is not on disk.");
                std::process::exit(1);
            });
            let seq = job.seq;
            drop(job);
            let written = Event::Written { seq, group: Arc::new(group) };
            if self.run(&mut vec![written], None, &mut Vec::new(), Some(&mut own)) {
                self.mail[0].wake();
            }
        }
    }
}

impl Shared {
    fn read_cold(&self) {
        loop {
            let mut reply = self.cold.next();
            let result = match &mut reply.answer {
                Answer::Fetched(f) => f.fill(&self.archive),
                Answer::Listed(l) => l.fill(&self.archive),
                _ => Ok(()),
            };
            if let Err(e) = result {
                eprintln!("Old records cannot be read: {e}");
                reply.answer = Answer::Close;
            }
            self.mail[reply.to.thread as usize].post(|p| p.replies.push(reply));
        }
    }

    fn do_chores(&self) {
        loop {
            let event = match self.chores.next() {
                Chore::Settle(s) => {
                    if let Err(e) = self.archive.settle(&s) {
                        eprintln!(
                            "A segment cannot be written: {e}. The server stops, because the journal has no more room soon."
                        );
                        std::process::exit(1);
                    }
                    Event::Settled { seq: s.cursor.seq }
                }
                Chore::Clean(c) => match self.clean(&c) {
                    Ok(starts) => Event::Expired(starts),
                    Err(e) => {
                        eprintln!("Old segments cannot be removed: {e}");
                        continue;
                    }
                },
            };
            if self.run(&mut vec![event], None, &mut Vec::new(), None) {
                self.mail[0].wake();
            }
        }
    }

    fn clean(&self, c: &Clean) -> io::Result<Vec<(u32, i64)>> {
        self.archive.clean(|slot| c.start(slot))?;
        let mut starts = Vec::new();
        for &(slot, time, bytes) in &c.checks {
            starts.push((slot, self.archive.expired(slot, time, bytes)?));
        }
        Ok(starts)
    }
}

/// Opens the data directory, reads the journal and starts all threads. Returns the address the server listens on.
pub fn start(options: Options) -> io::Result<SocketAddr> {
    let Options { listen, data, threads, memory, mut settings } = options;
    fs::create_dir_all(&data)?;
    let lock = fs::OpenOptions::new().create(true).truncate(false).write(true).open(data.join("lock"))?;
    lock.try_lock().map_err(|_| io::Error::other(format!("another server uses {}", data.display())))?;
    let journal = Arc::new(Journal::open(&data.join("journal"), settings.ring)?);
    settings.ring = journal.size;
    let flights = settings.flights;
    let request = settings.request();
    let hurry = Arc::new(AtomicBool::new(false));
    let (archive, last) = Archive::open(Box::new(Folder::new(data.join("segments"), hurry.clone())?))?;
    let strange = |_| io::Error::other("the data comes from a newer version of this program, or is damaged");
    let mut core = Core::new(settings);
    if let Some((snapshot, cursor)) = last {
        core.restore(&snapshot, cursor).map_err(strange)?;
    }
    let mut read = journal.reader();
    while let Some((group, after)) = journal::next(journal.size, core.cursor(), &mut read)? {
        core.replay(group, after).map_err(strange)?;
    }
    drop(read);
    let listener = mio::net::TcpListener::bind(listen)?;
    let address = listener.local_addr()?;
    let (polls, mail): (Vec<_>, Vec<_>) =
        (0..threads.max(1)).map(|_| net::Mail::new()).collect::<io::Result<Vec<_>>>()?.into_iter().unzip();
    let shared = Arc::new(Shared {
        core: Mutex::new(core),
        inbox: Mutex::default(),
        mail,
        jobs: Queue::default(),
        chores: Queue::default(),
        cold: Queue::default(),
        archive,
        hurry,
        clock: Instant::now() - Duration::from_millis(1),
        alarm: AtomicI64::new(i64::MAX),
        load: AtomicUsize::new(0),
        memory,
        request,
    });
    shared.core.lock().unwrap().ready(shared.now());
    for i in 0..flights {
        let (shared, journal) = (shared.clone(), journal.clone());
        thread::Builder::new().name(format!("journal-{i}")).spawn(move || shared.write_jobs(&journal))?;
    }
    for i in 0..READERS {
        let shared = shared.clone();
        thread::Builder::new().name(format!("reader-{i}")).spawn(move || shared.read_cold())?;
    }
    let settler = shared.clone();
    thread::Builder::new().name("settler".into()).spawn(move || settler.do_chores())?;
    let mut listener = Some(listener);
    for (i, poll) in polls.into_iter().enumerate() {
        let (shared, listener) = (shared.clone(), listener.take());
        thread::Builder::new().name(format!("net-{i}")).spawn(move || net::run(shared, i as u32, poll, listener))?;
    }
    // Held until the process ends.
    std::mem::forget(lock);
    Ok(address)
}
