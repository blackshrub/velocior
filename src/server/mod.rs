//! The running server: threads for sockets, threads for the disk, and the core between them.
//!
//! No thread belongs to the core. Whoever has events for it runs it, and takes along what others have left in the meantime. At low load an
//! event therefore never waits for another thread to wake up, and at high load the events of all threads are handled in one go. What the core
//! changes goes into the hand of that thread, and from there to the journal once the core is free again.
mod crew;
pub mod disk;
pub mod files;
mod flights;
mod identity;
mod nap;
mod net;
mod pace;
mod room;
mod tls;
mod watcher;

use crate::{
    archive::{Archive, Merge},
    core::{Answer, Clean, Core, Event, Now, Out, Reply, Settings, directory::Directory, pass::Roles},
    front::{Front, Helped, Slow},
    hash::Seed,
    journal::{self, Hand, Job, Journal, Mark, Next, Space, Way, assemble},
    protocol::pieces::PIECE,
    turns::Turns,
};
use disk::{Begun, Disk};
use files::Files;
use pace::Pace;
pub use room::memory;
use std::{
    collections::VecDeque,
    fs,
    hash::{BuildHasher, Hash, RandomState},
    io,
    net::{IpAddr, SocketAddr, TcpListener},
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, RwLock,
        atomic::{
            AtomicBool, AtomicI64, AtomicU64, AtomicUsize,
            Ordering::{Relaxed, SeqCst},
        },
    },
    thread,
    time::{Duration, Instant, SystemTime},
};
pub use tls::Tls;

use crate::front::{scram, users::Users};

pub struct Options {
    pub listen: SocketAddr,
    pub tls: Option<Tls>,
    pub users: Option<UserFile>,
    pub data: PathBuf,
    pub threads: usize,
    /// Requests that are being worked on may use this much memory. Beyond it the server stops reading from sockets for a moment.
    pub memory: usize,
    pub settings: Settings,
    /// Where `/live`, `/ready` and `/metrics` answer over HTTP, if they shall.
    pub metrics: Option<TcpListener>,
}

/// The file with those who may sign in. With it, everybody has to.
pub struct UserFile {
    pub path: PathBuf,
    /// How often to look whether it has changed.
    pub look: Duration,
    /// How long it may take until a client has signed in. After that it has to go.
    pub patience: Duration,
}

pub struct Shared {
    core: Mutex<Core>,
    inbox: Mutex<Vec<Event>>,
    mail: Vec<net::Mail>,
    /// The thread that says how the server is. It has no connections of clients, so it is not one of the others.
    watcher: Option<Arc<net::Mail>>,
    directory: Arc<Directory>,
    journal: Arc<Journal>,
    /// Threads that take turns at copying groups into files: how many do that now, how many turns there were, and what each one has to do.
    writers: AtomicUsize,
    turns: AtomicUsize,
    copies: Vec<Queue<Job>>,
    /// Writes that have failed and have to be done again.
    later: Queue<u64>,
    cleans: Queue<Clean>,
    readers: Pool,
    helpers: Pool,
    archive: Archive,
    disk: Arc<Disk>,
    clock: Instant,
    /// When the first network thread wakes up to let time pass in the core.
    alarm: AtomicI64,
    /// The core has more to do right now.
    busy: AtomicBool,
    seed: Seed,
    /// How many connections there were so far. This is where they get their numbers from.
    connections: AtomicU64,
    /// How many there are now.
    open: AtomicUsize,
    /// Bytes of requests that are not answered yet.
    load: AtomicUsize,
    memory: usize,
    /// Its number, and the address it tells clients if it was given one.
    node: i32,
    advertised: Option<String>,
    /// When it started, in seconds since 1970.
    begun: i64,
    /// For the encrypted port, if there is one.
    keys: Option<tls::Keys>,
    users: Option<Guests>,
}

/// Threads that get old records from segments.
const READERS: usize = 4;
/// One thread that reads large requests and writes long answers for so many that own sockets.
const NETS_PER_HELPER: usize = 4;
/// What the work of such a thread counts at first, in microseconds. The rest is known when it is done.
const HELP: u64 = 200;
/// As long as there are groups, somebody looks again and again how much the system still takes into its memory: often enough that nobody can use it
/// up in between, even with so many bytes a second. That ends after a while without groups.
const LOOK: Duration = Duration::from_millis(5);
const LONG_LOOK: Duration = Duration::from_millis(100);
const FASTEST: f64 = 4e9;
const QUIET: Duration = Duration::from_secs(1);

/// If groups go faster than the system can take them for long, they get their share in steps, and each one is so many times as long as it takes to
/// write what waits. Clients have a limit for what they send without an answer. So in each step all that wait go first, and then the same clients go
/// on for a while without any waiting. In shorter steps everybody would always wait equally long, and be woken up for every single request.
const STEPS: f64 = 2.4;
const SHORT_STEP: Duration = Duration::from_micros(250);
const LONG_STEP: Duration = Duration::from_millis(100);
/// At first a step is not longer than this, and later than this part of the time that has passed. A short burst is over before some have to wait
/// longer than others.
const STEP: Duration = Duration::from_millis(4);
const SLOWLY: u32 = 48;
/// Then a turn is as long as a step has room for, so that everybody has one in each step: so many times what a client has in line goes in it. But it
/// is never shorter than this, so that half of the batches go on without any waiting also while steps are short.
const SHORT_TURN: f64 = 2.0;

/// Rounds in a row that a thread works for others before it looks after its own sockets again, and how long that may take.
const ROUNDS: usize = 8;
const ROUND_TIME: Duration = Duration::from_millis(2);

fn now(clock: Instant) -> Now {
    let wall = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_millis() as i64;
    Now { wall, steady: clock.elapsed().as_millis() as i64 }
}

/// Work for some threads. The addresses it comes from take turns.
struct Pool(Mutex<Turns<Slow>>, Condvar);

/// Work for some threads, in the order it came.
struct Queue<T>(Mutex<VecDeque<T>>, Condvar);

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Queue(Mutex::default(), Condvar::new())
    }
}

impl<T> Queue<T> {
    fn push(&self, work: T) {
        self.0.lock().unwrap().push_back(work);
        self.1.notify_one();
    }

    /// Waits until there is some.
    fn next(&self) -> T {
        let waiting = self.0.lock().unwrap();
        self.1.wait_while(waiting, |w| w.is_empty()).unwrap().pop_front().unwrap()
    }
}

impl Shared {
    /// Everybody behind one address shares one place in the order of who comes next. A home or a company gets a whole network of IPv6
    /// addresses, so there it is the network that counts.
    fn host(&self, address: IpAddr) -> u64 {
        self.seed.hash_one(match address.to_canonical() {
            IpAddr::V6(a) => IpAddr::V6((u128::from(a) >> 64 << 64).into()),
            v4 => v4,
        })
    }

    fn now(&self) -> Now {
        now(self.clock)
    }

    /// Hands events to the core. Replies for the calling thread go to `mine`, everything else to where it belongs.
    ///
    /// Returns true if events may be left that nobody works on. The caller then has to come back soon.
    fn run(&self, events: &mut Vec<Event>, hand: &mut Hand, me: Option<u32>, mine: &mut Vec<Reply>) -> bool {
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
                let now = self.now();
                core.with(hand, |core| {
                    todo.into_iter().for_each(|event| core.handle(now, event, &mut out));
                    core.finish(now, &mut out);
                });
                let deadline = core.deadline().unwrap_or(i64::MAX);
                busy = core.busy();
                self.busy.store(busy, SeqCst);
                drop(core);
                hand.submit();
                self.deliver(out, me, mine);
                if deadline < self.alarm.fetch_min(deadline, SeqCst) && me != Some(0) {
                    self.mail[0].wake();
                }
            }
            if let Some(job) = self.journal.take(self.now().wall) {
                // To begin a write takes less time than to wake up a thread for it. If there are more, somebody else can help.
                if self.journal.needs_help() {
                    self.wake_one();
                }
                self.write(job).into_iter().for_each(|w| self.inbox.lock().unwrap().push(w));
            } else if !free || !busy && self.inbox.lock().unwrap().is_empty() {
                return false;
            }
        }
        true
    }

    /// Wakes a network thread, if one sleeps.
    fn wake_one(&self) -> bool {
        self.mail.iter().any(|m| m.is_asleep() && m.wake())
    }

    fn deliver(&self, out: Out, me: Option<u32>, mine: &mut Vec<Reply>) {
        self.leave(out.slow.into_iter().map(Slow::Read));
        out.clean.into_iter().for_each(|c| self.cleans.push(c));
        let mut others: Vec<Vec<Reply>> = Vec::new();
        for r in out.replies {
            if Some(r.to.thread) == me {
                mine.push(r);
            } else {
                others.resize_with(self.mail.len() + 1, Vec::new);
                others[r.to.thread as usize].push(r);
            }
        }
        for (mail, replies) in self.mail.iter().chain(self.watcher.as_deref()).zip(others).filter(|x| !x.1.is_empty()) {
            mail.post(|p| p.replies.extend(replies));
        }
    }

    /// Brings a group to its file, or begins to, or leaves it to the thread whose turn it is. Returns something if it counts from now on.
    fn write(&self, job: Job) -> Option<Event> {
        let count = self.writers.load(Relaxed);
        if count == 0 || job.way != Way::Copy {
            return self.write_now(job);
        }
        self.copies[self.turns.fetch_add(1, Relaxed) % count].push(job);
        None
    }

    fn write_now(&self, job: Job) -> Option<Event> {
        match self.disk.begin(job) {
            Begun::Over(group) => Some(Event::Written(self.journal.done(group))),
            Begun::Sent => None,
            Begun::Failed(number, _) => {
                self.later.push(number);
                None
            }
        }
    }

    /// Takes the writes that are over.
    fn collect(&self) {
        let (mut hand, mut events) = (Hand::new(self.journal.clone()), Vec::new());
        loop {
            for result in self.disk.back() {
                match result {
                    Ok(group) => events.push(Event::Written(self.journal.done(group))),
                    Err(number) => self.later.push(number),
                }
            }
            let more = !events.is_empty() || self.journal.has_job();
            if more && self.run(&mut events, &mut hand, None, &mut Vec::new()) {
                self.mail[0].wake();
            }
        }
    }

    /// Ends the server, unless the disk is only full. After a failed write nobody knows what is on disk. Going on would mean to promise what cannot
    /// be kept.
    fn check(&self, e: io::Error) {
        if !files::is_full(&e) {
            eprintln!(
                "The journal cannot be written: {e}. The server stops, so that nothing is confirmed that is not there."
            );
            std::process::exit(1);
        }
    }

    /// Tries a write until there is space for it. Producers wait and consumers go on.
    fn insist<T>(&self, write: impl Fn() -> io::Result<T>) -> T {
        for i in 0.. {
            match write() {
                Ok(done) => {
                    self.disk.full.fetch_sub(usize::from(i > 0), Relaxed);
                    return done;
                }
                Err(e) => self.check(e),
            }
            self.disk.full.fetch_add(usize::from(i == 0), Relaxed);
            self.wait_for_space();
        }
        unreachable!()
    }

    /// Waits a bit until there may be space for something that is accepted already, unless some can be made at once.
    fn wait_for_space(&self) {
        match self.disk.give_back() {
            Ok(true) => return,
            Ok(false) => {}
            Err(e) => self.check(e),
        }
        self.look_for_space();
        thread::sleep(Duration::from_secs(1));
    }

    /// Whether somebody waits for space on the disk.
    fn is_full(&self) -> bool {
        self.disk.full.load(Relaxed) > 0 || self.journal.signs.space() == Space::Nothing
    }

    /// Has the core make space when there is little, and lets producers go on when there is enough again.
    fn look_for_space(&self) {
        let before = self.journal.signs.space();
        if self.disk.look_for_space() {
            match self.journal.signs.space() {
                Space::Nothing => eprintln!(
                    "The disk is full. New records are refused until there is space again, and old ones are deleted if their topic allows it."
                ),
                _ if before == Space::Nothing => eprintln!("There is space on the disk again."),
                _ => {}
            }
            self.tell(Some(Event::Space));
        }
    }

    /// Gives writes that have failed another try.
    fn write_later(&self) {
        loop {
            let number = self.later.next();
            let group = self.insist(|| self.disk.again(number));
            self.tell(Some(Event::Written(self.journal.done(group))));
        }
    }

    /// Tells the journal how much the system takes into its memory, for as long as there are groups.
    fn watch(self: &Arc<Self>) {
        let (mut pace, mut started) = (Pace::default(), 0);
        loop {
            self.journal.wait_until_busy();
            pace.again();
            let (mut quiet, mut share) = (Duration::ZERO, Share::default());
            while quiet < QUIET {
                // Whatever comes between the two looks counts twice, so it is never too much.
                let (there, load) = (self.journal.there(), self.disk.load());
                let left = load.most.saturating_sub(load.used);
                self.journal.allow(there, left, load.most);
                let rest = Duration::from_secs_f64(left as f64 / FASTEST).clamp(LOOK, LONG_LOOK);
                let speed = pace.after(self.clock.elapsed(), there, &load);
                self.journal.signs.disk.store(pace.disk().unwrap_or(0.0) as u64, Relaxed);
                self.take_turns(pace.writers(speed, &load), &mut started);
                self.share_out(&mut share, speed, self.clock.elapsed() + rest);
                self.journal.signs.short.store(share.short, Relaxed);
                self.journal.signs.turn.store(if share.short { share.turn } else { 0 }, Relaxed);
                // Whoever waits for room only hears from here when there is some.
                let busy = self.journal.was_busy() || self.journal.queued() > 0;
                quiet = if busy { Duration::ZERO } else { quiet + rest };
            }
            self.writers.store(0, Relaxed);
            self.journal.leave_alone();
        }
    }

    /// So many threads take turns at copying groups from now on. Each one starts when it is needed for the first time.
    fn take_turns(self: &Arc<Self>, count: usize, started: &mut usize) {
        while *started < count {
            let (shared, i) = (self.clone(), *started);
            let work = move || {
                loop {
                    shared.tell(shared.write_now(shared.copies[i].next()));
                }
            };
            if thread::Builder::new().name(format!("write-{i}")).spawn(work).is_err() {
                break;
            }
            *started += 1;
        }
        self.writers.store(count.min(*started), Relaxed);
    }

    /// Until that time groups go with so many bytes a second.
    fn share_out(&self, share: &mut Share, speed: f64, end: Duration) {
        let bytes = |time: Duration| (speed * time.as_secs_f64()) as u64;
        while let now = self.clock.elapsed()
            && now < end
        {
            let more = if !share.short {
                // Nobody has to wait, so all of it can be given at once.
                (share.last, share.next) = (now, end);
                bytes(end - now)
            } else if now < share.next {
                thread::sleep(share.next.min(end) - now);
                continue;
            } else {
                let time = now - std::mem::replace(&mut share.last, now);
                share.time += time;
                bytes(time)
            };
            // Right now everybody waits who has to, and most of them still outside the journal. A few may be on their way.
            share.waits = self.journal.queued().max(self.load.load(Relaxed)).max(share.waits / 10 * 9);
            // Whether somebody had to wait since the last time.
            share.short = self.journal.is_short_within(Duration::ZERO);
            if self.journal.pace(Some(more), more) {
                self.tell(None);
            }
            share.short = share.short || self.journal.is_short_within(end - now);
            if share.short {
                let waits = Duration::from_secs_f64((share.waits as f64 / speed.max(1.0)).min(1.0));
                let step = step(waits, share.time);
                (share.next, share.turn) = (now + step, turn(waits, step));
            }
        }
    }
}

/// How groups get their part of what the system can take.
#[derive(Default)]
struct Share {
    /// They would go faster if they could, and so long that has been so since the last time when nobody sent anything.
    short: bool,
    time: Duration,
    /// So many bytes wait at the end of a step.
    waits: usize,
    /// How long a turn is, in percent of what is in line when it begins.
    turn: usize,
    /// When they got something the last time, and when they get more.
    last: Duration,
    next: Duration,
}

/// How long a step is if it takes so long to write what waits, and if groups have been in steps for this long.
fn step(waits: Duration, time: Duration) -> Duration {
    waits.mul_f64(STEPS).min(STEP.max(time / SLOWLY)).clamp(SHORT_STEP, LONG_STEP)
}

/// How long a turn is in such a step, in percent of what is in line.
fn turn(waits: Duration, step: Duration) -> usize {
    ((step.as_secs_f64() / waits.as_secs_f64()).clamp(SHORT_TURN, STEPS) * 100.0) as usize
}

impl Shared {
    /// Leaves work to others who may take their time.
    fn leave(&self, work: impl Iterator<Item = Slow>) {
        for s in work {
            let (to, pool) =
                (s.to(), if let Slow::Read(_) | Slow::Load(..) = s { &self.readers } else { &self.helpers });
            pool.0.lock().unwrap().push(to.host, to.connection, s);
            pool.1.notify_one();
        }
    }

    fn help(&self, pool: &Pool, mut front: Front) {
        loop {
            let waiting = pool.0.lock().unwrap();
            let mut waiting = pool.1.wait_while(waiting, |w| w.is_empty()).unwrap();
            let work = waiting.next().unwrap();
            waiting.charge(HELP);
            drop(waiting);
            let (to, begin) = (work.to(), Instant::now());
            front.now = self.now();
            let done = front.help(work, &self.archive).unwrap_or_else(|e| {
                eprintln!("Old records cannot be read: {e}");
                Helped::Answer(Reply { to, answer: Answer::Close })
            });
            self.mail[to.thread as usize].post(|p| p.helped.push((done, begin.elapsed())));
            self.leave(front.slow.drain(..));
            let spent = begin.elapsed().as_micros() as u64;
            pool.0.lock().unwrap().charge_to(to.host, to.connection, spent);
        }
    }

    /// For threads that own no connection.
    fn tell(&self, event: Option<Event>) {
        if self.run(&mut event.into_iter().collect(), &mut Hand::new(self.journal.clone()), None, &mut Vec::new()) {
            self.mail[0].wake();
        }
    }

    fn settle(&self) {
        loop {
            let job = match self.journal.next_settle() {
                Next::Settle(job) => job,
                Next::Ask(chunk, _) => {
                    self.tell(Some(Event::End(chunk)));
                    continue;
                }
                Next::Nothing => continue,
            };
            let mut waits = 0;
            let last = loop {
                let e = match self.archive.settle(&job) {
                    Ok(last) => break last,
                    Err(e) => e,
                };
                eprintln!("A segment cannot be written: {e}.");
                if !files::is_full(&e) {
                    // What is on disk is not known after a failed write.
                    eprintln!("The server stops. Nothing that was confirmed is lost, a start continues here.");
                    std::process::exit(1);
                }
                self.disk.full.fetch_add(1 - waits, Relaxed);
                waits = 1;
                self.wait_for_space();
            };
            self.disk.full.fetch_sub(waits, Relaxed);
            last.into_iter().for_each(|id| self.journal.settled(id));
            drop(job);
            // Records can leave the memory now, and a write may have waited for this.
            self.tell(None);
            self.look_for_space();
        }
    }

    fn remove_old(&self) {
        let mut clean = self.cleans.next();
        loop {
            match clean.run(&self.archive) {
                Ok((starts, again)) => self.tell(Some(Event::Expired(starts, again))),
                Err(e) => eprintln!("Old segments cannot be removed: {e}"),
            }
            self.look_for_space();
            // Until there is nothing to gain any more, or something new to remove.
            let next = loop {
                match clean.merge(&self.archive) {
                    Ok(Merge::Done) => {
                        let left = self.archive.left();
                        if !left.is_empty() {
                            self.tell(Some(Event::Left(left)));
                        }
                        self.archive.moved().chunks(1000).for_each(|c| self.tell(Some(Event::Compacted(c.to_vec()))));
                        self.look_for_space()
                    }
                    Ok(Merge::Waits) => thread::sleep(Duration::from_millis(10)),
                    Ok(Merge::Nothing) => break None,
                    Err(e) => {
                        eprintln!("Old segments cannot be merged: {e}");
                        break None;
                    }
                }
                if let next @ Some(_) = self.cleans.0.lock().unwrap().pop_front() {
                    break next;
                }
            };
            clean = next.unwrap_or_else(|| self.cleans.next());
        }
    }
}

/// Every connection and every open file has a place in a table that the system keeps for this process. This allows as many as the system gives,
/// and makes the table large enough for thousands now: once there are threads, whoever needs a larger one waits for many milliseconds. So a program
/// that starts a server does this first of all.
#[cfg(unix)]
pub fn make_room_for_files() {
    use std::os::fd::AsRawFd;
    let Ok(any) = fs::File::open("/") else { return };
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

/// A program that reads from a file in memory gets a signal if the disk cannot give it, and that would end it without a word.
#[cfg(unix)]
fn explain_a_broken_disk() {
    extern "C" fn end(_: libc::c_int) {
        let text = b"A file of the journal cannot be read. The server stops, so that nothing is confirmed that is not there.\n";
        // SAFETY: a signal can interrupt anything, and these two calls are allowed then.
        unsafe {
            libc::write(2, text.as_ptr().cast(), text.len());
            libc::_exit(1);
        }
    }
    // SAFETY: the function above only does what is allowed.
    unsafe { libc::signal(libc::SIGBUS, end as extern "C" fn(libc::c_int) as libc::sighandler_t) };
}

/// The parts of a server that is about to run.
pub struct Opened {
    pub disk: Arc<Disk>,
    pub archive: Archive,
    pub journal: Arc<Journal>,
    pub core: Core,
}

/// Reads what earlier runs left: the state after the last segment, and the journal behind it. Then begins a new run.
pub fn open(files: Arc<dyn Files>, data: &Path, settings: Settings, now: Now) -> io::Result<Opened> {
    let strange = |_| {
        let why = "a newer version wrote it, or it is damaged. Start the newest version of velocior";
        io::Error::other(format!("cannot read the data in {}: {why}", data.display()))
    };
    crate::core::group_settings::validate(&settings.group_config).map_err(io::Error::other)?;
    let (shape, run) = (settings.shape(), settings.run);
    let disk = Arc::new(Disk::open(files, data, &shape)?);
    let (archive, last) = Archive::open(disk.clone(), (settings.long, 4 * settings.chunk), settings.cluster)?;
    let (snapshot, segment, mut mark) = last.unwrap_or_default();
    let journal = Arc::new(Journal::new(shape, run, segment, disk.signs.clone()));
    let mut core = Core::new(settings, journal.clone());
    core.restore(&snapshot).map_err(strange)?;
    for old in assemble(mark.clone(), disk.recover(segment, mark.span)?).map_err(strange)? {
        if old.doubt {
            core.doubt();
        }
        let groups = journal.adopt(old.chunk, old.groups);
        old.order.iter().try_for_each(|(g, i)| core.replay(&groups[*g as usize], *i)).map_err(strange)?;
        mark = old.mark;
        journal.adopted(old.chunk, mark.clone(), core.snapshot());
    }
    core.check_group_settings().map_err(io::Error::other)?;
    let doubt = disk.doubt();
    if doubt {
        core.doubt();
    }
    disk.go_on(segment, journal.chunk())?;
    let first = Mark { run, span: shape.span, counts: vec![0; shape.cells as usize] };
    let (write, group) = journal::begin(journal.chunk() + 1, now.wall, &first, &mark, doubt).write(None);
    disk.start(write)?;
    journal.start(group);
    core.ready(now);
    Ok(Opened { disk, archive, journal, core })
}

/// What a start would find now. Only tests need this.
#[doc(hidden)]
pub struct Left {
    /// Every batch in the segments: its partition, its bytes and its moment.
    pub settled: Vec<(u64, crate::buf::Bytes, u64)>,
    /// The first moment behind the segments, and every change there that counts, with the time when its group was made.
    pub moment: u64,
    pub changes: Vec<(journal::Entry, i64, crate::buf::Bytes)>,
    pub archive: Archive,
}

#[doc(hidden)]
pub fn left(disk: &Arc<Disk>, settings: &Settings) -> io::Result<Left> {
    let (archive, last) = Archive::open(disk.clone(), (settings.long, 4 * settings.chunk), settings.cluster)?;
    let (snapshot, segment, mark) = last.unwrap_or_default();
    let strange = |_| io::Error::other("the journal cannot be read");
    let mut changes = Vec::new();
    for old in assemble(mark.clone(), disk.recover(segment, mark.span)?).map_err(strange)? {
        for (g, i) in &old.order {
            let group = &old.groups[*g as usize];
            let (e, _, bytes) = group.change(*i);
            changes.push((*e, group.time, bytes.clone()));
        }
    }
    Ok(Left { settled: archive.batches()?, moment: snapshot.moment, changes, archive })
}

/// For a name that is not there the server makes up a salt from a secret. The secret has to stay the same, or whoever asks again after a restart
/// sees which names are real.
fn read_secret(data: &Path, files: &dyn Files) -> io::Result<[u8; 32]> {
    let path = data.join("secret");
    match fs::read(&path) {
        Ok(b) => b.try_into().map_err(|_| io::Error::other(format!("{} is damaged", path.display()))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let (secret, new) = (scram::random(), data.join("secret.new"));
            let mut options = fs::OpenOptions::new();
            options.create(true).truncate(true).write(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
            let mut f = options.open(&new)?;
            io::Write::write_all(&mut f, &secret)?;
            f.sync_all()?;
            fs::rename(new, path)?;
            files.sync_folder(data)?;
            Ok(secret)
        }
        Err(e) => Err(e),
    }
}

/// Those who may sign in now. Whoever has done so stays, whatever the file says later, but its roles change with the file.
struct Guests {
    file: UserFile,
    secret: [u8; 32],
    now: Arc<Mutex<Arc<Users>>>,
    roles: Arc<Roles>,
    hasher: RandomState,
    seen: u64,
}

impl Guests {
    fn new(file: UserFile, secret: [u8; 32]) -> Result<Guests, String> {
        let (hasher, text) = (RandomState::new(), file.read());
        let seen = hasher.hash_one(&text);
        let users = file.users(text, &secret)?;
        let roles = Arc::new(RwLock::new(users.roles.clone()));
        Ok(Guests { now: Arc::new(Mutex::new(users)), roles, file, secret, hasher, seen })
    }

    fn watch(&self) {
        let take = |text| {
            let users = self.file.users(text, &self.secret)?;
            *self.roles.write().unwrap() = users.roles.clone();
            *self.now.lock().unwrap() = users;
            Ok(())
        };
        watch("file of users", self.file.look, &self.hasher, self.seen, || self.file.read(), take)
    }
}

impl UserFile {
    fn read(&self) -> Result<Vec<u8>, String> {
        fs::read(&self.path).map_err(|e| format!("{}: {e}", self.path.display()))
    }

    fn users(&self, text: Result<Vec<u8>, String>, secret: &[u8; 32]) -> Result<Arc<Users>, String> {
        Users::read(&text?, secret).map(Arc::new).map_err(|e| format!("{}: {e}", self.path.display()))
    }
}

/// Looks for new files again and again, and takes them if they are right. If they are broken, that is said once, and what was there before stays.
fn watch<F: Hash>(
    what: &str,
    look: Duration,
    hasher: &RandomState,
    mut seen: u64,
    read: impl Fn() -> F,
    take: impl Fn(F) -> Result<(), String>,
) {
    loop {
        thread::sleep(look);
        let files = read();
        let now = hasher.hash_one(&files);
        if std::mem::replace(&mut seen, now) != now {
            match take(files) {
                Ok(()) => println!("The new {what} counts from now on."),
                Err(why) => eprintln!("The new {what} is not used, and the one from before stays: {why}."),
            }
        }
    }
}

/// Opens the data directory and starts all threads. Returns the address the server listens on, and the one for encrypted connections.
pub fn start(options: Options) -> io::Result<(SocketAddr, Option<SocketAddr>)> {
    let Options { listen, tls, users, data, threads, memory, settings, metrics } = options;
    let keys = tls.map(tls::Keys::new).transpose().map_err(io::Error::other)?;
    // The system only says what went wrong, not where.
    let with = |what: String| move |e: io::Error| io::Error::new(e.kind(), format!("{what}: {e}"));
    let folder = || with(format!("cannot use the folder {}", data.display()));
    identity::make_folder(&data).map_err(folder())?;
    let lock =
        fs::OpenOptions::new().create(true).truncate(false).write(true).open(data.join("lock")).map_err(folder())?;
    lock.try_lock().map_err(|e| match e {
        fs::TryLockError::WouldBlock => io::Error::other(format!("another server uses {}", data.display())),
        fs::TryLockError::Error(e) => with(format!("cannot lock {}", data.display()))(e),
    })?;
    #[cfg(unix)]
    {
        make_room_for_files();
        explain_a_broken_disk();
    }
    let settings = Settings { cluster: identity::identity(&data)?, ..settings };
    let (durable, seed) = (settings.durable, settings.hashes());
    let clock = Instant::now() - Duration::from_millis(1);
    let (node, begun) = (settings.node, now(clock).wall / 1000);
    let advertised = settings.advertised.as_ref().map(|(host, port)| format!("{host}:{port}"));
    let files = Arc::new(files::System::default());
    let started = watcher::Started::default();
    // Before the journal is read, because that can take long.
    let watcher = metrics.map(|listener| watcher::start(listener, started.clone())).transpose()?;
    let wrong = |e| io::Error::other(format!("--users {e}"));
    let users = users.map(|file| Guests::new(file, read_secret(&data, &*files)?).map_err(wrong)).transpose()?;
    for name in settings.admins.iter().filter(|name| users.as_ref().is_some_and(|u| !u.now.lock().unwrap().has(name))) {
        eprintln!("--admin {name}: there is no such user yet, so it takes a line for {name} in the file of users.");
    }
    let Opened { disk, archive, journal, core } = open(files, &data, settings, now(clock))?;
    let bind = |address: SocketAddr, option| {
        mio::net::TcpListener::bind(address).map_err(with(format!("cannot listen on {address} for {option}")))
    };
    let listener = bind(listen, "--listen")?;
    let secure = keys.as_ref().map(|k| bind(k.tls.listen, "--tls")).transpose()?;
    let address = (listener.local_addr()?, secure.as_ref().map(|l| l.local_addr()).transpose()?);
    let (polls, mail): (Vec<_>, Vec<_>) =
        (0..threads.max(1)).map(|_| net::Mail::new()).collect::<io::Result<Vec<_>>>()?.into_iter().unzip();
    let front = |poll| {
        let mut front = core.front(PIECE);
        if let Some(u) = &users {
            (front.users, front.roles) = (Some(u.now.clone()), u.roles.clone());
        }
        (front, poll)
    };
    let fronts: Vec<_> = polls.into_iter().map(front).collect();
    let helpers = READERS + fronts.len().div_ceil(NETS_PER_HELPER);
    let helpers: Vec<_> = (0..helpers).map(|_| core.front(PIECE).of_helper()).collect();
    let shared = Arc::new(Shared {
        watcher,
        directory: core.directory.clone(),
        core: Mutex::new(core),
        inbox: Mutex::default(),
        mail,
        journal,
        writers: AtomicUsize::new(0),
        turns: AtomicUsize::new(0),
        copies: (0..pace::MANY).map(|_| Queue::default()).collect(),
        later: Queue::default(),
        cleans: Queue::default(),
        readers: Pool(Mutex::new(Turns::new(seed, 0)), Condvar::new()),
        helpers: Pool(Mutex::new(Turns::new(seed, 0)), Condvar::new()),
        archive,
        disk,
        clock,
        alarm: AtomicI64::new(i64::MAX),
        busy: AtomicBool::new(false),
        seed,
        connections: AtomicU64::new(0),
        open: AtomicUsize::new(0),
        load: AtomicUsize::new(0),
        memory,
        node,
        advertised,
        begun,
        keys,
        users,
    });
    let spawn = |name: String, work: fn(&Arc<Shared>)| {
        let shared = shared.clone();
        thread::Builder::new().name(name).spawn(move || work(&shared)).map(drop)
    };
    spawn("collector".into(), |s| s.collect())?;
    spawn("maker".into(), |s| {
        let made = || {
            s.disk.stale().into_iter().for_each(|chunk| s.journal.leave(chunk));
            // Groups may have waited for this file.
            s.tell(None);
        };
        s.disk.make_ready(made, || s.look_for_space())
    })?;
    if !durable {
        spawn("watcher".into(), |s| s.watch())?;
        spawn("flusher".into(), |s| {
            if let Err(e) = s.disk.flush() {
                eprintln!("The journal cannot be flushed: {e}. The server stops.");
                std::process::exit(1);
            }
        })?;
    }
    for (i, front) in helpers.into_iter().enumerate() {
        let shared = shared.clone();
        let (name, reads) = (if i < READERS { "reader" } else { "helper" }, i < READERS);
        thread::Builder::new()
            .name(format!("{name}-{i}"))
            .spawn(move || shared.help(if reads { &shared.readers } else { &shared.helpers }, front))?;
    }
    // One segment can be on its way to the disk while the last pieces of another one are. But if groups have to wait for the disk, they come first.
    for i in 0..if durable { 1 } else { 2 } {
        spawn(format!("settler-{i}"), |s| s.settle())?;
    }
    spawn("cleaner".into(), |s| s.remove_old())?;
    if durable {
        spawn("keeper".into(), |s| s.disk.keep())?;
    }
    spawn("later".into(), |s| s.write_later())?;
    if shared.keys.is_some() {
        spawn("certificates".into(), |s| s.keys.iter().for_each(|k| k.watch()))?;
    }
    if shared.users.is_some() {
        spawn("users".into(), |s| s.users.iter().for_each(|u| u.watch()))?;
    }
    let mut listeners = [Some(listener), secure];
    for (i, (front, poll)) in fronts.into_iter().enumerate() {
        let (shared, listeners) = (shared.clone(), std::mem::take(&mut listeners));
        thread::Builder::new()
            .name(format!("net-{i}"))
            .spawn(move || net::run(shared, front, i as u32, poll, listeners))?;
    }
    // Held until the process ends.
    std::mem::forget(lock);
    let _ = started.set(shared);
    Ok(address)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steps_grow_slowly_and_nobody_waits_long_for_them() {
        let ms = Duration::from_millis;
        assert_eq!(step(ms(25), ms(100)), STEP, "a short burst is over soon");
        assert_eq!(step(ms(25), ms(960)), ms(20));
        let evenly = "those who wait are less than half of all";
        assert_eq!(step(ms(20), ms(60_000)), ms(48), "{evenly}");
        assert_eq!(step(ms(1) / 2, ms(100)), ms(1) * 6 / 5, "{evenly}, and with little to write nobody waits long");
        assert_eq!(step(ms(1000), ms(60_000)), LONG_STEP, "the disk is slow");
        assert_eq!(step(ms(0), ms(60_000)), SHORT_STEP);
    }

    #[test]
    fn a_turn_is_as_long_as_a_step() {
        let ms = Duration::from_millis;
        let turns = [4, 40, 45, 48, 100].map(|step| turn(ms(20), ms(step)));
        assert_eq!(turns, [200, 200, 225, 240, 240]);
        assert_eq!(turn(ms(0), SHORT_STEP), 240, "nothing waits any more");
    }
}
