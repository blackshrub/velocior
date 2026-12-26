//! The running server: threads for sockets, threads for the disk, and the core between them.
//!
//! No thread belongs to the core. Whoever has events for it runs it, and takes along what others have left in the meantime. At low load an
//! event therefore never waits for another thread to wake up, and at high load the events of all threads are handled in one go.
pub mod disk;
pub mod files;
mod net;
pub mod talk;

use crate::{
    archive::{Archive, Settle},
    core::{Answer, Clean, Core, Event, Host, Now, Out, Reply, Settings},
    journal::{Cursor, Job},
};
use disk::{Disk, Queue};
use files::Files;
use std::{
    collections::HashMap,
    fs, io,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, Weak,
        atomic::{
            AtomicBool, AtomicI64, AtomicU64, AtomicUsize,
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
    /// Writes that have to wait.
    later: Queue<Job>,
    settles: Queue<Settle>,
    cleans: Queue<Clean>,
    cold: Queue<Reply>,
    archive: Archive,
    disk: Arc<Disk>,
    clock: Instant,
    /// When the first network thread wakes up to let time pass in the core.
    alarm: AtomicI64,
    /// The core has more to do right now.
    busy: AtomicBool,
    hosts: Mutex<Hosts>,
    /// How many connections there were so far. This is where they get their numbers from.
    connections: AtomicU64,
    /// Bytes of requests that are not answered yet.
    load: AtomicUsize,
    memory: usize,
}

/// Threads that get old records from segments.
const READERS: usize = 4;

/// Files in a chunk, if writes only copy. As many threads can then write at the same time.
const LANES: usize = 4;

/// Rounds in a row that a thread works for others before it looks after its own sockets again, and how long that may take.
const ROUNDS: usize = 8;
const ROUND_TIME: Duration = Duration::from_millis(2);

/// The machines that clients run on, each once for all threads.
#[derive(Default)]
struct Hosts {
    all: HashMap<IpAddr, Weak<Host>>,
    count: u64,
    /// Those without a connection go when there are twice as many as after the last time.
    sweep: usize,
}

impl Shared {
    /// Everybody behind one address shares one place in the order of who comes next. A home or a company gets a whole network of IPv6
    /// addresses, so there it is the network that counts.
    fn host(&self, address: IpAddr) -> Arc<Host> {
        let key = match address.to_canonical() {
            IpAddr::V6(a) => IpAddr::V6((u128::from(a) >> 64 << 64).into()),
            v4 => v4,
        };
        let mut hosts = self.hosts.lock().unwrap();
        if let Some(h) = hosts.all.get(&key).and_then(Weak::upgrade) {
            return h;
        }
        if hosts.all.len() >= hosts.sweep {
            hosts.all.retain(|_, h| h.strong_count() > 0);
            hosts.sweep = 1024.max(2 * hosts.all.len());
        }
        hosts.count += 1;
        let host = Arc::new(Host::new(hosts.count));
        hosts.all.insert(key, Arc::downgrade(&host));
        host
    }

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
        let begin = self.clock.elapsed();
        for round in 0..ROUNDS {
            if round > 0 && self.clock.elapsed() - begin > ROUND_TIME {
                return true;
            }
            // Taken: whoever has it looks into the inbox once more after giving it back, so nothing is left behind.
            let core = self.core.try_lock();
            let free = core.is_ok();
            let mut busy = false;
            if let Ok(mut core) = core {
                let todo = std::mem::take(&mut *self.inbox.lock().unwrap());
                let mut out = Out::default();
                for event in todo {
                    core.handle(self.now(), event, &mut out);
                }
                core.finish(self.now(), &mut out);
                let deadline = core.deadline().unwrap_or(i64::MAX);
                busy = core.busy();
                self.busy.store(busy, SeqCst);
                self.disk.hurry.store(core.filling(), Relaxed);
                drop(core);
                self.deliver(out, me, mine, job.as_deref_mut());
                if deadline < self.alarm.fetch_min(deadline, SeqCst) && me != Some(0) {
                    self.mail[0].wake();
                }
            }
            if !self.disk.durable
                && let Some(job) = self.jobs.take()
            {
                // Such a write only copies, so it would take longer to wake up a thread for it. If there are more, somebody else can help.
                if !self.jobs.is_empty() {
                    self.mail.iter().any(|m| m.is_asleep() && m.wake());
                }
                if self.disk.has_room() {
                    self.write(job).into_iter().for_each(|w| self.inbox.lock().unwrap().push(w));
                } else {
                    self.later.push(job);
                }
            } else if !free || !busy && self.inbox.lock().unwrap().is_empty() {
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
        out.clean.into_iter().for_each(|c| self.cleans.push(c));
        out.settle.into_iter().for_each(|s| self.settles.push(s));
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

    /// Carries out a write. Returns nothing if the disk is full: then another thread tries again until it works.
    fn write(&self, job: Job) -> Option<Event> {
        match self.disk.run(&job) {
            Ok(group) => Some(Event::Written(group)),
            Err(e) if e.kind() == io::ErrorKind::StorageFull => {
                self.later.push(job);
                None
            }
            Err(e) => {
                // After a failed write nobody knows what is on disk. Going on would mean to promise what cannot be kept.
                eprintln!(
                    "The journal cannot be written: {e}. The server stops, so that nothing is confirmed that is not there."
                );
                std::process::exit(1);
            }
        }
    }

    fn write_jobs(&self) {
        let mut own = None;
        loop {
            let job = own.take().unwrap_or_else(|| self.jobs.next());
            let mut written: Vec<Event> = self.write(job).into_iter().collect();
            if self.run(&mut written, None, &mut Vec::new(), Some(&mut own)) {
                self.mail[0].wake();
            }
        }
    }

    /// Does the writes that cannot be done right away, because the disk is too slow for them or full. Producers wait and consumers go on.
    fn write_later(&self) {
        let mut full = false;
        loop {
            let job = self.later.next();
            self.disk.wait_turn(job.len);
            loop {
                match self.disk.run(&job) {
                    Ok(group) => break self.tell(Event::Written(group)),
                    Err(e) if e.kind() == io::ErrorKind::StorageFull => {
                        if !std::mem::replace(&mut full, true) {
                            eprintln!("The disk is full. Producers wait until there is space again.");
                        }
                        thread::sleep(Duration::from_secs(1));
                    }
                    Err(e) => {
                        eprintln!("The journal cannot be written: {e}. The server stops.");
                        std::process::exit(1);
                    }
                }
            }
            full = false;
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

    /// For threads that own no connection.
    fn tell(&self, event: Event) {
        if self.run(&mut vec![event], None, &mut Vec::new(), None) {
            self.mail[0].wake();
        }
    }

    fn settle(&self) {
        loop {
            let jobs = self.settles.all();
            while let Err(e) = self.archive.settle(&jobs) {
                eprintln!("A segment cannot be written: {e}.");
                if e.kind() != io::ErrorKind::StorageFull {
                    // What is on disk is not known after a failed write.
                    eprintln!("The server stops. Nothing that was confirmed is lost, a start continues here.");
                    std::process::exit(1);
                }
                thread::sleep(Duration::from_secs(1));
            }
            let last = jobs.last().unwrap();
            self.tell(Event::Settled { seq: last.cursor.seq, segment: last.chunk });
        }
    }

    fn remove_old(&self) {
        loop {
            match self.cleans.next().run(&self.archive) {
                Ok(starts) => self.tell(Event::Expired(starts)),
                Err(e) => eprintln!("Old segments cannot be removed: {e}"),
            }
        }
    }
}

/// Every connection and every open file has a place in a table that the system keeps for this process. This allows as many as the system gives,
/// and makes the table large enough for thousands now: once there are threads, whoever needs a larger one waits for many milliseconds.
#[cfg(unix)]
fn make_room_for_files(any: &fs::File) {
    use std::os::fd::AsRawFd;
    // SAFETY: the calls get a valid file and a structure of the right type. If one fails, everything stays as it was.
    unsafe {
        let mut limit: libc::rlimit = std::mem::zeroed();
        libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit);
        limit.rlim_cur = limit.rlim_max;
        libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
        let far = libc::fcntl(any.as_raw_fd(), libc::F_DUPFD_CLOEXEC, limit.rlim_cur.clamp(1, 8192) as i32 - 1);
        if far >= 0 {
            libc::close(far);
        }
    }
}

/// Reads what an earlier run left: the state after the last segment, and the journal behind it.
pub fn open(files: Arc<dyn Files>, data: &Path, settings: Settings) -> io::Result<(Arc<Disk>, Archive, Core, Out)> {
    let disk = Arc::new(Disk::open(files, data, settings.chunk, settings.durable)?);
    let (archive, last) = Archive::open(disk.clone())?;
    let strange = |_| io::Error::other("the data comes from a newer version of this program, or is damaged");
    let (mut core, mut out) = (Core::new(settings), Out::default());
    if let Some(last) = &last {
        core.restore(last).map_err(strange)?;
    }
    let (segment, cursor) = last.map_or((0, Cursor::default()), |l| (l.1, l.2));
    disk.recover(segment, cursor, |group, after| core.replay(group, after, &mut out).map_err(strange))?;
    Ok((disk, archive, core, out))
}

/// Opens the data directory and starts all threads. Returns the address the server listens on.
pub fn start(options: Options) -> io::Result<SocketAddr> {
    let Options { listen, data, threads, memory, mut settings } = options;
    if !settings.durable {
        settings.lanes = LANES;
    }
    fs::create_dir_all(&data)?;
    let lock = fs::OpenOptions::new().create(true).truncate(false).write(true).open(data.join("lock"))?;
    lock.try_lock().map_err(|_| io::Error::other(format!("another server uses {}", data.display())))?;
    #[cfg(unix)]
    make_room_for_files(&lock);
    let (flights, durable) = (settings.flights, settings.durable);
    let (disk, archive, core, out) = open(Arc::new(files::System), &data, settings)?;
    let listener = mio::net::TcpListener::bind(listen)?;
    let address = listener.local_addr()?;
    let (polls, mail): (Vec<_>, Vec<_>) =
        (0..threads.max(1)).map(|_| net::Mail::new()).collect::<io::Result<Vec<_>>>()?.into_iter().unzip();
    let shared = Arc::new(Shared {
        core: Mutex::new(core),
        inbox: Mutex::default(),
        mail,
        jobs: Queue::default(),
        later: Queue::default(),
        settles: Queue::default(),
        cleans: Queue::default(),
        cold: Queue::default(),
        archive,
        disk,
        clock: Instant::now() - Duration::from_millis(1),
        alarm: AtomicI64::new(i64::MAX),
        busy: AtomicBool::new(false),
        hosts: Mutex::default(),
        connections: AtomicU64::new(0),
        load: AtomicUsize::new(0),
        memory,
    });
    shared.core.lock().unwrap().ready(shared.now());
    shared.deliver(out, None, &mut Vec::new(), None);
    let spawn = |name: String, work: fn(&Shared)| {
        let shared = shared.clone();
        thread::Builder::new().name(name).spawn(move || work(&shared)).map(drop)
    };
    if durable {
        for i in 0..flights {
            spawn(format!("journal-{i}"), Shared::write_jobs)?;
        }
        spawn("maker".into(), |s| s.disk.make_ready())?;
    } else {
        spawn("flusher".into(), |s| {
            if let Err(e) = s.disk.flush() {
                eprintln!("The journal cannot be flushed: {e}. The server stops.");
                std::process::exit(1);
            }
        })?;
    }
    for i in 0..READERS {
        spawn(format!("reader-{i}"), Shared::read_cold)?;
    }
    spawn("settler".into(), Shared::settle)?;
    spawn("cleaner".into(), Shared::remove_old)?;
    spawn("later".into(), Shared::write_later)?;
    let mut listener = Some(listener);
    for (i, poll) in polls.into_iter().enumerate() {
        let (shared, listener) = (shared.clone(), listener.take());
        thread::Builder::new().name(format!("net-{i}")).spawn(move || net::run(shared, i as u32, poll, listener))?;
    }
    // Held until the process ends.
    std::mem::forget(lock);
    Ok(address)
}
