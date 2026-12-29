//! The server as it is, but its threads take turns, time passes when the test says so, and the disk is one in memory.
//!
//! Clients talk over connections, as they do with the real one. Whoever sends requests one after the other uses the same one for all.
use crate::{
    files::{self, End, Model},
    turns::Turns,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    io,
    ops::Range,
    path::Path,
    sync::{Arc, Mutex, RwLock, atomic::Ordering::Relaxed},
    time::Duration,
};
use velocior::{
    archive::{Archive, Merge, Settle},
    buf::{BLOCK, Buf, Bytes},
    core::{Address, Answer, Ask, Clean, Core, Event, Now, Out, Peer, Reply, Settings, Share, pass::User},
    front::{Front, Helped, Slow, talk::Talk},
    hash::Random,
    journal::{BATCH, CHANGE, Hand, Job, Journal, Kept, Next, Way},
    protocol::{
        batch::Batch,
        request::{Frame, Refused, Request, ask},
        wire::Message,
    },
    server::{
        self, Left, Opened,
        disk::{Begun, Behind, Disk, Load},
        files::is_full,
    },
};

/// What a thread of the server does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Role {
    Writer,
    Settler,
    Cleaner,
    Helper,
    Maker,
    Flusher,
    Collector,
}

/// Where `World::speeds` has the threads that run the core.
const CORE: usize = 7;

enum Done {
    /// Whether that was a direct write.
    Begun(Begun),
    Back(Vec<Result<Kept, u64>>),
    Again(u64, io::Result<Kept>),
    Settled(Settle, io::Result<Option<u64>>),
    /// And how often segments were merged.
    Cleaned(io::Result<(Vec<(u64, i64)>, bool)>, u64),
    Helped(Front, io::Result<Helped>),
    Made(io::Result<bool>),
    Flushed(Behind, io::Result<()>),
}

/// Everybody else waits for as long as one step takes.
const MOST: Duration = Duration::from_millis(50);
/// After this long the server forgets the number of a producer.
const DAY: i64 = 86_400_000;

/// The machines that clients run on.
pub const HONEST: usize = 0;
pub const HOSTILE: usize = 1;
pub const GUEST: usize = 2;
/// Who works there, if the server has access rules. The first one is an administrator.
pub const USERS: [&str; 3] = ["User:admin", "User:evil", "User:guest"];

pub fn user(host: usize) -> User {
    let name: Box<str> = USERS[host].into();
    let roles = HashMap::from([(USERS[GUEST].into(), vec!["Role:visitors".into()])]);
    User { name, admin: host == HONEST, roles: Arc::new(RwLock::new(roles)) }
}

/// One connection.
struct Line {
    talk: Talk,
    /// The numbers of the requests on it: those that wait for an answer, and those that the server has not looked at.
    started: VecDeque<u64>,
    behind: VecDeque<(u64, Frame)>,
    /// How many of them are over.
    over: u64,
    /// It ends with its last answer.
    once: bool,
    /// The client is gone.
    gone: bool,
}

struct Server {
    core: Core,
    journal: Arc<Journal>,
    /// Those of the threads that run the core. One that is not empty belongs to a thread that stopped just before it could hand it over.
    hands: Vec<Hand>,
    /// Those of two threads with connections. What they have for the core stays there until such a thread goes on.
    fronts: [Front; 2],
    /// Events that the core has not seen yet.
    inbox: Vec<Event>,
    lines: BTreeMap<u64, Line>,
    /// Connections whose client has not taken the last answer.
    slow: BTreeSet<u64>,
    disk: Arc<Disk>,
    archive: Arc<Archive>,
    /// What the last flush has left.
    behind: Option<Behind>,
    /// Writes that nobody has begun yet, and those that have failed. Segments that wait for space on the disk.
    jobs: VecDeque<Job>,
    /// Bytes that went into the memory of the system, and how many it may be.
    put: (u64, u64),
    again: Vec<u64>,
    settles: Vec<Settle>,
    cleans: VecDeque<Clean>,
    outside: VecDeque<Slow>,
    /// Those of the helpers that have nothing to do.
    helpers: Vec<Front>,
    /// Connections that have used up their turn.
    tired: BTreeSet<u64>,
    /// Those that have used more than they may, and until when they are quiet.
    quiet: BTreeSet<(i64, u64)>,
    tasks: BTreeMap<u64, Role>,
}

pub struct World {
    pub random: Random,
    pub model: Arc<Model>,
    pub now: Now,
    /// Answers that arrived at the clients: the number of the request, and the bytes.
    pub answers: Vec<(u64, Answer)>,
    /// When the server gave each of its answers. Its clients may hear them much later.
    pub given: BTreeMap<u64, i64>,
    /// How often everything that was confirmed up to some point went to the disk: counts begun and ended flushes.
    pub flushes: (u64, u64),
    /// How often old segments were merged.
    pub merges: u64,
    /// How many batches had lost some of their records, or all of them, in all starts together.
    pub compacted: u64,
    /// Segments that were made of the journal.
    settled: u64,
    /// There are compacted topics.
    pub compacts: bool,
    /// How often records went because all topics together were too large.
    pub full: u64,
    /// Everything that the server has found at its start is on the disk.
    pub solid: bool,
    /// So much time has passed since a flush began that the next one is certain.
    late: bool,
    flushed: i64,
    /// The same for the files that are ahead without need.
    quiet: bool,
    pub starts: u64,
    /// How often a server ended that acknowledges nothing before it is on the disk. The others may lose something when the power goes.
    pub crashes: u64,
    /// How often the core had its turn.
    pub rounds: u64,
    /// What the last start has found: every batch that counts, with its moment.
    pub batches: Vec<(Bytes, u64)>,
    /// The moment of each of them by its partition and first offset, and of those that were written since then.
    moments: BTreeMap<(u64, i64), (u64, Option<i64>)>,
    /// From when on which moments were given.
    came: Vec<(i64, u64)>,
    /// When the group of each change was made, by the moment of the change.
    made: BTreeMap<u64, i64>,
    turns: Arc<Turns>,
    /// Whether the server has the same options at every start.
    pub same: bool,
    /// How often each role has its turn, and at the end the threads that run the core.
    speeds: [u64; CORE + 1],
    hands: u64,
    pub settings: Settings,
    chunk: u64,
    server: Option<Server>,
    done: Arc<Mutex<Vec<(u64, Done)>>>,
    number: u64,
    /// Requests with more entries than this are cut.
    pub piece: usize,
}

impl World {
    pub fn new(seed: u64) -> World {
        let mut random = Random(seed);
        let turns = Turns::new();
        let model = Model::new(random.draw(), turns.clone(), random.below(3) > 0, random.below(4) > 0);
        // In some runs one kind of thread is much slower than the others.
        let mut speeds = [1; CORE + 1];
        speeds.iter_mut().for_each(|s| *s = [1, 10, 100][random.below(3) as usize]);
        let settings = Settings {
            auto_create: random.below(2) == 0,
            partitions: 1 + random.below(3) as u32,
            most_partitions: 1000,
            check: [50, 500, 5000][random.below(3) as usize],
            most: (random.below(3) == 0).then(|| 50_000 << random.below(6)),
            slice: [1, 30, 1000, 4000][random.below(4) as usize],
            ..Default::default()
        };
        let settings = shape(&mut random, settings);
        let chunk = settings.chunk;
        let piece = [1, 3, 50, 1000][random.below(4) as usize];
        World {
            hands: 1 + random.below(3),
            random,
            model,
            now: Now { wall: 1_700_000_000_000, steady: 1 },
            answers: Vec::new(),
            given: BTreeMap::new(),
            flushes: (0, 0),
            merges: 0,
            compacted: 0,
            settled: 0,
            compacts: false,
            full: 0,
            solid: true,
            late: false,
            flushed: 1,
            quiet: false,
            starts: 0,
            crashes: 0,
            rounds: 0,
            batches: Vec::new(),
            moments: BTreeMap::new(),
            came: Vec::new(),
            made: BTreeMap::new(),
            turns,
            speeds,
            settings,
            same: false,
            chunk,
            server: None,
            done: Arc::default(),
            number: 0,
            piece,
        }
    }

    /// From the next start on the server is a copy, and only who knows the word can store something.
    pub fn follow(&mut self, word: &str) {
        self.settings.follower = Some(word.into());
    }

    pub fn durable(&self) -> bool {
        self.settings.durable
    }

    pub fn disk(&self) -> Arc<Disk> {
        self.server.as_ref().unwrap().disk.clone()
    }

    /// Whether the server has memory for recent records.
    pub fn remembers(&self) -> bool {
        self.settings.recent > 0 && self.durable() && self.model.direct
    }

    /// The largest batch that has a place in the journal.
    pub fn batch(&self) -> usize {
        self.settings.batch()
    }

    /// If the server confirms before the disk has something: how connections take turns, and while how much waits for its write no new turn begins.
    pub fn turns(&self) -> (Share, usize) {
        (self.settings.turns, self.settings.few)
    }

    /// Bytes that were taken in and are not in a file yet.
    pub fn unwritten(&self) -> usize {
        self.server.as_ref().map_or(0, |s| s.journal.unwritten())
    }

    /// Records only go because of the limits of their own topic.
    pub fn without_most(mut self) -> World {
        self.settings.most = None;
        self
    }

    /// How much of the disk all topics together may take.
    pub fn most(&self) -> Option<u64> {
        self.settings.most
    }

    /// The log had at most so many bytes so far.
    pub fn written(&self) -> u64 {
        self.server.as_ref().map_or(0, |s| s.journal.chunk() * self.chunk)
    }

    /// The largest chunk that any run of the server had.
    pub fn chunk(&self) -> usize {
        self.chunk as usize
    }

    /// How much work the core may do in one round.
    pub fn slice(&self) -> u64 {
        self.settings.slice
    }

    pub fn runs(&self) -> bool {
        self.server.is_some()
    }

    /// So many segments were made of the journal until now.
    pub fn made(&self) -> u64 {
        self.settled
    }

    /// See `Core::aborted`.
    pub fn aborted(&self) -> usize {
        self.server.as_ref().unwrap().core.aborted()
    }

    pub fn segments(&self) -> usize {
        self.server.as_ref().map_or(0, |s| s.archive.segments())
    }

    /// Starts the server for the first time, with the options that the story has chosen. So whatever it confirms is as safe as they say.
    pub fn first_start(&mut self) {
        self.same = true;
        self.start(true);
        self.same = false;
    }

    /// Starts the server, again after it ended. It may end on the way, and is then started once more. True if something confirmed can be lost:
    /// the power went, and only the system had it.
    pub fn start(&mut self, calm: bool) -> bool {
        let (mut lost, durable) = (false, self.durable());
        self.solid = false;
        loop {
            if let Some(end) = self.model.ended() {
                self.crashes += self.settings.durable as u64;
                lost |= self.model.restart() || end == End::Power;
                // After a power cut there is only what the disk has.
                self.solid |= end == End::Power;
            }
            if !calm && self.random.below(3) == 0 {
                let end = self.any_end();
                self.model.end_after(self.random.below(40), end);
            }
            self.starts += 1;
            (self.settings.seed, self.settings.run) = (self.random.draw(), self.random.draw());
            // Another version, or other options.
            if !self.same && self.random.below(4) == 0 {
                self.settings = shape(&mut self.random, self.settings.clone());
                self.chunk = self.chunk.max(self.settings.chunk);
            }
            trace!("START {}, {:?}, confirmed on the disk: {}", self.starts, self.now, self.settings.durable);
            (self.now.steady, self.flushed) = (1, 1);
            self.model.clock.store(1, Relaxed);
            let disk = Arc::new(files::Disk(self.model.clone()));
            match server::open(disk, Path::new("/data"), self.settings.clone(), self.now) {
                Ok(Opened { disk, archive, journal, core }) => {
                    self.look_at_moments(&disk, core.moment());
                    self.server = Some(Server {
                        fronts: [(); 2].map(|_| core.front(self.piece)),
                        helpers: Vec::from([(); 4].map(|_| core.front(self.piece).of_helper())),
                        tired: BTreeSet::new(),
                        quiet: BTreeSet::new(),
                        core,
                        hands: (0..self.hands).map(|_| Hand::new(journal.clone())).collect(),
                        journal,
                        inbox: Vec::new(),
                        lines: BTreeMap::new(),
                        slow: BTreeSet::new(),
                        disk,
                        archive: Arc::new(archive),
                        behind: Some(Behind::default()),
                        jobs: VecDeque::new(),
                        put: (0, self.settings.shape().least()),
                        again: Vec::new(),
                        settles: Vec::new(),
                        cleans: VecDeque::new(),
                        outside: VecDeque::new(),
                        tasks: BTreeMap::new(),
                    });
                    // Who waits for the disk with each write has it flush the rest first.
                    self.solid |= self.settings.durable;
                    self.begin();
                    return lost && !durable;
                }
                Err(_) if self.model.ended().is_some() => {}
                // The note that not everything is on the disk takes one block, once. A disk that had none from the first day on has to get one, or the
                // server could not know after a power cut what to look at.
                Err(_) if !self.settings.durable && self.model.make_room_for("/data/flushed") => {}
                Err(e) => panic!("the server does not start: {e}"),
            }
        }
    }

    /// The next server has other options, and makes this promise.
    pub fn change(&mut self, durable: bool) {
        self.settings.durable = !durable;
        while self.settings.durable != durable {
            self.settings = shape(&mut self.random, self.settings.clone());
        }
        self.chunk = self.chunk.max(self.settings.chunk);
    }

    /// No two changes share a moment, later offsets of a partition have later ones, and the server goes on right behind the last change that counts.
    /// Whatever was in the journal when it was confirmed still has the moment it had there, also in a segment.
    fn look_at_moments(&mut self, disk: &Arc<Disk>, next: u64) {
        self.batches.clear();
        if self.model.ended().is_some() {
            return;
        }
        let found = self.model.aside(|| server::left(disk, &self.settings));
        let Left { settled, moment, changes, archive } = found.expect("what the start has read can be read again");
        // Also of those that were on their way at the end. Nobody has heard of them, and they count now.
        self.made.extend(changes.iter().map(|(e, time, _)| (e.moment, *time)));
        let old: Vec<_> = settled.into_iter().map(|(slot, bytes, at)| (at, Some((slot, bytes)))).collect();
        let new: Vec<_> =
            changes.into_iter().map(|(e, _, bytes)| (e.moment, (e.kind == BATCH).then_some((e.slot, bytes)))).collect();
        let (mut end, mut ends, mut seen, mut hole) = (0, BTreeMap::new(), BTreeMap::new(), false);
        for (from, mut all) in [(0, old), (moment, new)] {
            assert!(end <= from, "the last segment says that {from} comes next, but its batches end at {end}");
            end = from;
            all.sort_by_key(|c| c.0);
            for (at, batch) in all {
                assert!(at >= end, "a change begins at {at}, before {end}, where the one before it ends");
                end = at + 1;
                let Some((slot, bytes)) = batch else { continue };
                let b = Batch::read(&bytes).unwrap();
                end = at + b.count as u64;
                let before = ends.insert(slot, b.end());
                assert!(
                    before.is_none_or(|x| x <= b.base),
                    "{slot} has at {at} a later moment than the offsets behind it"
                );
                self.compacted += (b.is_empty() || b.records != b.count) as u64;
                hole = b.is_empty();
                if hole {
                    // Many batches were here that count for nobody, and this is the moment of the last one.
                    let last = self.moments.range((slot, b.base)..(slot, b.end())).next_back();
                    let known = last.filter(|_| b.base >= archive.compacted(slot)).map_or(at, |l| l.1.0);
                    assert!(at >= known, "the hole at {} of {slot} has the moment {at}, before {known}", b.base);
                    end = at + 1;
                    continue;
                }
                let (known, time) = self.moments.get(&(slot, b.base)).copied().unwrap_or((at, None));
                assert_eq!(at, known, "{slot} has another moment at {} than when it was written", b.base);
                seen.insert((slot, b.base), (at, time));
                self.batches.push((bytes, at));
            }
        }
        // Nothing is left of a batch that is deleted or was aborted, and that can be the last one.
        let right = next == end || next > end && (self.compacts || hole);
        assert!(right, "the server goes on at {next}, and the last change that counts ends at {end}");
        trace!(
            "{} of {} batches have the moment they had",
            seen.keys().filter(|k| self.moments.contains_key(*k)).count(),
            seen.len()
        );
        // A time parts what was confirmed from what came later. What is lost gives back its moments.
        self.came.iter_mut().for_each(|(_, moment)| *moment = next.min(*moment));
        self.made.split_off(&next);
        // A group can be made before the one in front of it, but it does not count before that one.
        let mut most = i64::MIN;
        let made = |(moment, time): (&u64, &i64)| {
            most = most.max(*time);
            (*moment, most)
        };
        let made: BTreeMap<_, _> = self.made.iter().map(made).collect();
        let front = |moment: u64| made.range(..moment).next_back().map_or(i64::MIN, |m| *m.1);
        let times: BTreeSet<_> =
            seen.values().filter_map(|(_, time)| *time).flat_map(|t| [t, t + 1, t + 200]).collect();
        let from = |time: &i64| (*time, archive.moment_at(*time).expect("the times can be read"));
        let from: Vec<_> = self.model.aside(|| times.iter().map(from).collect());
        for (time, from) in from.into_iter().filter_map(|(time, from)| Some((time, from?))) {
            let came = self.came.iter().find(|c| c.0 >= time).map_or(next, |c| c.1);
            assert!(from <= came, "the time {time} begins at {from}, but {came} came then");
            let is_late =
                |(at, made): (u64, Option<i64>)| at >= from && made.is_some_and(|t| t.max(front(at)) <= time - 100);
            // Nobody knows any more when the compacted ones came.
            let late = seen.iter().find(|s| is_late(*s.1) && s.0.1 >= archive.compacted(s.0.0));
            assert!(late.is_none(), "the time {time} begins at {from}, but {late:?} was made before it");
        }
        // What is lost comes back with another one.
        self.moments = seen;
    }

    /// Every request that is sent from now on has a higher number.
    pub fn last(&self) -> u64 {
        self.number
    }

    fn any_end(&mut self) -> End {
        if self.random.below(3) == 0 { End::Kill } else { End::Power }
    }

    /// The server ends during one of the next calls to the disk.
    pub fn end_soon(&mut self) {
        let (calls, end) = (self.random.below(60), self.any_end());
        self.model.end_after(calls, end);
    }

    /// Sends a request on a connection of its own. The answer comes later, with the number that is returned.
    pub fn send<'a, M: Message<'a>>(&mut self, message: &M, version: i16) -> u64 {
        self.send_from(HONEST, message, version)
    }

    /// Sends a request from one of the machines, on a connection of its own.
    pub fn send_from<'a, M: Message<'a>>(&mut self, host: usize, message: &M, version: i16) -> u64 {
        let line = self.connect(host);
        if let Some(l) = self.line(line) {
            l.once = true;
        }
        self.send_on(line, message, version)
    }

    /// Sends a request and waits for the answer. Nothing may go wrong with the server until then.
    pub fn ask<'a, M: Message<'a>>(&mut self, message: &M, version: i16) -> Vec<u8> {
        let number = self.send(message, version);
        self.hear(number)
    }

    /// The answer to a request.
    pub fn hear(&mut self, number: u64) -> Vec<u8> {
        for _ in 0..200_000 {
            if let Some((_, answer)) = self.answers.extract_if(.., |a| a.0 == number).next() {
                return answer.bytes().expect("no answer")[4..].to_vec();
            }
            if !self.turn() {
                self.pass(1);
            }
        }
        panic!("no answer to request {number}: {}", self.state());
    }

    /// A thread gets no further, or goes on.
    pub fn hold(&mut self, role: Role, hold: bool) {
        self.speeds[role as usize] = !hold as u64;
    }

    pub fn send_on<'a, M: Message<'a>>(&mut self, line: u64, message: &M, version: i16) -> u64 {
        self.send_as("test", line, message, version)
    }

    /// Sends a request from a client with this name.
    pub fn send_as<'a, M: Message<'a>>(&mut self, client: &str, line: u64, message: &M, version: i16) -> u64 {
        let bytes = ask(message, version, 7, client);
        self.hand(line, vec![frame(&bytes[4..])]).start
    }

    fn line(&mut self, id: u64) -> Option<&mut Line> {
        self.server.as_mut()?.lines.get_mut(&id)
    }

    /// Opens a connection. It lasts until one of its ends goes.
    pub fn connect(&mut self, host: usize) -> u64 {
        self.number += 1;
        let peer = Peer::new("/test".into(), Default::default());
        if self.settings.guarded() {
            peer.user.set(user(host)).unwrap();
        }
        let here = Address { connection: self.number, host: host as u64, ..Default::default() };
        let talk = Talk::new(here, Arc::new(peer), false);
        let line = Line { talk, started: VecDeque::new(), behind: VecDeque::new(), over: 0, once: false, gone: false };
        if let Some(s) = &mut self.server {
            s.lines.insert(self.number, line);
        }
        self.number
    }

    /// Sends requests that arrive at the same moment. Returns their numbers.
    pub fn hand(&mut self, line: u64, requests: Vec<Frame>) -> Range<u64> {
        let first = self.number + 1;
        self.number += requests.len() as u64;
        if let Some(l) = self.line(line) {
            l.behind.extend((first..).zip(requests));
            self.go_on(line);
            // Mostly the core looks at once, and sometimes it has something else to do.
            if self.random.below(4) > 0 {
                self.round();
            }
        }
        first..self.number + 1
    }

    /// The client is gone, and hears nothing any more. What it asked for is still done.
    pub fn hang_up(&mut self, line: u64) {
        let Some(s) = &mut self.server else { return };
        let Some(l) = s.lines.get_mut(&line) else { return };
        l.gone = true;
        let front = &mut s.fronts[line as usize % 2];
        front.now = self.now;
        l.talk.hang_up(front);
        s.slow.remove(&line);
        self.go_on(line);
    }

    /// The connection on which somebody asked this breaks, and the server notices.
    pub fn break_off(&mut self, number: u64) {
        let has = |l: &Line| l.started.contains(&number) || l.behind.iter().any(|b| b.0 == number);
        let line = self.server.as_ref().and_then(|s| s.lines.iter().find(|l| has(l.1)).map(|l| *l.0));
        line.into_iter().for_each(|l| self.hang_up(l));
    }

    /// Starts the requests on a connection that do not have to wait any more, and gives the client the answers that are there.
    fn go_on(&mut self, id: u64) {
        let Some(s) = &mut self.server else { return };
        let Some(l) = s.lines.get_mut(&id) else { return };
        let front = &mut s.fronts[id as usize % 2];
        (front.now, front.spent) = (self.now, 0);
        loop {
            let (quiet, begin) = (!s.slow.contains(&id), worked());
            l.talk.go_on(quiet, front);
            while !l.talk.waits()
                && !front.is_tired()
                && let Some((number, request)) = l.behind.pop_front()
            {
                l.started.push_back(number);
                l.talk.hear(request, quiet, front).expect("the server cannot read a request");
            }
            assert!(worked() - begin < MOST, "the front took {:?}", worked() - begin);
            let before = l.started.len();
            while let Some((_, answer)) = l.talk.next_answer(front) {
                let number = l.started.pop_front().unwrap();
                l.over += 1;
                if !l.gone {
                    self.answers.push((number, answer));
                    self.given.entry(number).or_insert(self.now.steady);
                    if self.random.below(8) == 0 {
                        s.slow.insert(id);
                    }
                }
            }
            if front.is_tired() {
                s.tired.insert(id);
                break;
            }
            if l.started.len() == before {
                break;
            }
        }
        s.quiet.extend(front.quiet.drain(..).map(|(at, to)| (at, to.connection)));
        if (l.once || l.gone) && l.started.is_empty() && l.behind.is_empty() {
            s.lines.remove(&id);
        }
    }

    /// Lets the connections go on that were quiet for long enough.
    fn wake(&mut self) {
        while let Some(s) = &mut self.server
            && s.quiet.first().is_some_and(|q| q.0 <= self.now.steady)
        {
            let (_, id) = s.quiet.pop_first().unwrap();
            if let Some(l) = s.lines.get_mut(&id) {
                let front = &mut s.fronts[id as usize % 2];
                front.now = self.now;
                l.talk.wake(front);
                self.go_on(id);
            }
        }
    }

    /// The server has an answer.
    fn arrive(&mut self, reply: Reply) {
        let s = self.server.as_mut().unwrap();
        let id = reply.to.connection;
        let l = s.lines.get_mut(&id).expect("an answer for a connection that is not there");
        // For the server it is given now, also if the client has to wait for it.
        self.given.insert(l.started[(reply.to.order - l.over) as usize], self.now.steady);
        l.talk.answer(reply.to, reply.answer, &mut s.fronts[id as usize % 2]);
        self.go_on(id);
    }

    /// Hands everything that came in to the core, like a thread of the server.
    fn round(&mut self) {
        self.rounds += 1;
        let Some(server) = &mut self.server else { return };
        std::mem::take(&mut server.tired).into_iter().for_each(|id| self.go_on(id));
        let Some(server) = &mut self.server else { return };
        let mut out = Out::default();
        let hand = &mut server.hands[self.random.below(self.hands) as usize];
        hand.submit();
        for f in &mut server.fronts {
            if self.random.below(4) > 0 {
                server.inbox.append(&mut f.events);
            }
            server.outside.extend(f.slow.drain(..));
        }
        let events = std::mem::take(&mut server.inbox);
        server.core.with(hand, |core| {
            for e in events {
                let what = match &e {
                    Event::Ask(_, Ask::Call(c)) => (c.request.key, c.request.len()),
                    Event::Append(a) => (-1, a.bytes.len()),
                    _ => (-2, 0),
                };
                let begin = worked();
                core.handle(self.now, e, &mut out);
                let time = worked() - begin;
                assert!(time < MOST, "a request {what:?} (kind and size) took {time:?}");
            }
            let begin = worked();
            core.finish(self.now, &mut out);
            assert!(worked() - begin < MOST, "the end of a round took {:?}", worked() - begin);
        });
        // The thread can stop right here, while others go on.
        if self.random.below(4) > 0 {
            hand.submit();
        }
        if self.random.below(50) == 0 {
            server.core.audit();
            server.journal.audit(server.hands.iter().map(Hand::held).sum());
        }
        server.cleans.extend(out.clean);
        server.outside.extend(out.slow.into_iter().map(Slow::Read));
        out.replies.into_iter().for_each(|r| self.arrive(r));
        self.begin();
    }

    /// The memory for recent records is looked after, and the system may take some of it.
    fn keep(&mut self) {
        let Some(recent) = self.server.as_ref().and_then(|s| s.disk.recent.as_ref()) else { return };
        if self.random.below(4) == 0 {
            recent.tend();
        }
        if self.random.below(20) == 0 {
            let part = 1 + self.random.below(8);
            recent.ring.lose(|| self.random.below(part) == 0);
        }
    }

    /// Gives work to every thread that has nothing to do.
    fn begin(&mut self) {
        self.keep();
        loop {
            let s = self.server.as_mut().unwrap();
            while let Some(j) = s.journal.take(self.now.wall) {
                trace!("  a group for {:?}, {} bytes, {:?}", j.place, j.len, j.way);
                if j.way != Way::Write {
                    s.put.0 += j.len as u64;
                    let waits = s.settles.is_empty() && !s.tasks.values().any(|r| *r == Role::Settler);
                    assert!(s.put.0 <= s.put.1 || waits, "the system gets more into its memory than it takes");
                }
                s.jobs.push_back(j);
            }
            let busy = |role| s.tasks.values().filter(|r| **r == role).count();
            let settlers = if self.settings.durable { 1 } else { 2 };
            if s.settles.len() + busy(Role::Settler) < settlers {
                match s.journal.settle() {
                    Next::Nothing => {}
                    Next::Ask(chunk, _) => s.inbox.push(Event::End(chunk)),
                    Next::Settle(job) => s.settles.push(job),
                }
            }
            if !self.settings.durable && self.random.below(5) == 0 && s.journal.was_busy() {
                let (there, Load { used, most, .. }) = (s.journal.there(), s.disk.load());
                s.put.1 = there + most.saturating_sub(used);
                s.journal.allow(there, most.saturating_sub(used), most);
                // Whether the disk is what everybody waits for.
                let short = self.random.below(3) == 0;
                s.journal.signs.short.store(short, Relaxed);
                s.journal.signs.turn.store(if short { 160 + self.random.below(81) as usize } else { 0 }, Relaxed);
                let share = (self.random.below(3) > 0).then(|| 1 << self.random.below(24));
                if s.journal.pace(share, 1 << self.random.below(24)) {
                    continue;
                }
            }
            let (disk, archive) = (s.disk.clone(), s.archive.clone());
            let (role, work): (Role, Box<dyn FnOnce() -> Done + Send>) = if let Some(job) = s.jobs.pop_front() {
                (Role::Writer, Box::new(move || Done::Begun(disk.begin(job))))
            } else if let Some(number) = s.again.pop() {
                (Role::Writer, Box::new(move || Done::Again(number, disk.again(number))))
            } else if self.model.flies() && busy(Role::Collector) == 0 {
                (Role::Collector, Box::new(move || Done::Back(disk.back())))
            } else if let Some(job) = s.settles.pop() {
                let run = move || {
                    let result = archive.settle(&job);
                    Done::Settled(job, result)
                };
                (Role::Settler, Box::new(run))
            } else if !s.cleans.is_empty() && busy(Role::Cleaner) == 0 {
                let (mut clean, merges) = (s.cleans.pop_front().unwrap(), self.random.below(4));
                let run = move || {
                    let (mut found, mut done) = (clean.run(&archive), 0);
                    while found.is_ok() && done < merges {
                        match clean.merge(&archive) {
                            Ok(Merge::Done) => done += 1,
                            Ok(_) => break,
                            Err(e) => found = Err(e),
                        }
                    }
                    Done::Cleaned(found, done)
                };
                (Role::Cleaner, Box::new(run))
            } else if !s.outside.is_empty()
                && let Some(mut front) = s.helpers.pop()
            {
                let work = s.outside.pop_front().unwrap();
                front.now = self.now;
                let run = move || {
                    let done = front.help(work, &archive);
                    Done::Helped(front, done)
                };
                (Role::Helper, Box::new(run))
            } else if busy(Role::Maker) == 0 && (s.disk.is_untidy() || self.quiet) {
                let quiet = self.quiet;
                (Role::Maker, Box::new(move || Done::Made(disk.tend(quiet))))
            } else if !self.settings.durable && s.behind.is_some() && (self.late || self.random.below(20) == 0) {
                let mut behind = s.behind.take().unwrap();
                (self.late, self.flushed) = (false, self.now.steady);
                // A flush does not wait for the writes that are on their way, or that nobody has noted yet.
                let calm = self.model.is_calm() && busy(Role::Collector) == 0;
                self.flushes.0 += calm as u64;
                let early = self.random.below(4) == 0;
                let run = move || {
                    let result =
                        if early { disk.write_early(&mut 0) } else { Ok(()) }.and_then(|_| disk.flush_now(&mut behind));
                    Done::Flushed(behind, result)
                };
                (Role::Flusher, Box::new(run))
            } else {
                return;
            };
            self.number += 1;
            trace!("  {role:?} begins");
            s.tasks.insert(self.number, role);
            let (done, number) = (self.done.clone(), self.number);
            self.turns.start(number, move || {
                let result = work();
                done.lock().unwrap().push((number, result));
            });
        }
    }

    /// One of the threads goes on until its next call to the disk, or the core goes on. False if all have nothing to do.
    pub fn turn(&mut self) -> bool {
        let waiting = self.turns.waiting();
        let speed = |n: &u64| self.server.as_ref().map_or(1, |s| self.speeds[s.tasks[n] as usize]);
        let threads = waiting.iter().map(speed).sum();
        let (core, slow) = self.server.as_ref().map_or((0, 0), |s| {
            let asks = !s.tired.is_empty() || s.fronts.iter().any(|f| !f.events.is_empty() || !f.slow.is_empty());
            let ready = asks || s.core.busy() || !s.inbox.is_empty() || s.hands.iter().any(|h| !h.is_empty());
            (if ready { self.speeds[CORE] } else { 0 }, s.slow.len() as u64)
        });
        if threads + core + slow == 0 {
            // A group can still wait for its share of the room, and the server gives it one after a while.
            let short = self.server.as_mut().is_some_and(|s| {
                s.journal.leave_alone();
                s.put.1 = s.put.0 + s.journal.shape.least();
                s.journal.has_job()
            });
            // The last look at the room can have ended a segment.
            let ready = |w: &World| {
                let rests = |s: &Server| s.tasks.is_empty() && s.settles.is_empty() && s.inbox.is_empty();
                w.server.as_ref().is_some_and(|s| rests(s) && s.journal.is_ready())
            };
            let more = short || ready(self);
            if more {
                self.begin();
                assert!(!ready(self), "a segment could be made, and nobody does it");
            }
            return more;
        }
        let mut left = self.random.below(threads + core + slow);
        if left >= threads + core {
            // A client takes the answers that wait for it.
            let s = self.server.as_mut().unwrap();
            let line = *s.slow.iter().nth((left - threads - core) as usize).unwrap();
            s.slow.remove(&line);
            self.go_on(line);
            return true;
        }
        if left >= threads {
            let s = self.server.as_mut().unwrap();
            match s.hands.iter_mut().find(|h| !h.is_empty()) {
                Some(h) if self.random.below(2) == 0 => {
                    h.submit();
                    self.begin();
                }
                _ => self.round(),
            }
            return true;
        }
        let next = waiting.iter().find(|n| {
            let s = speed(n);
            let found = left < s;
            left = left.saturating_sub(s);
            found
        });
        self.turns.go(*next.unwrap());
        if self.model.ended().is_some() {
            self.fall();
            return true;
        }
        let done = std::mem::take(&mut *self.done.lock().unwrap());
        for (number, done) in done {
            self.finished(number, done);
        }
        true
    }

    fn finished(&mut self, number: u64, done: Done) {
        let s = self.server.as_mut().unwrap();
        trace!("  {:?} is done", s.tasks[&number]);
        let role = s.tasks.remove(&number).unwrap();
        if matches!(role, Role::Maker | Role::Settler | Role::Cleaner) && s.disk.look_for_space() {
            trace!("  the disk has {:?}, free {:?}", s.journal.signs.space(), s.disk.free());
            s.inbox.push(Event::Space);
        }
        // Before anything is confirmed.
        let mut written = |group: Kept| {
            let path = format!("/data/log/{:020}.chunk", group.place.chunk);
            let safe = self.model.has_space(Path::new(&path), group.place.pos, group.len);
            assert!(safe, "a group counts, and then there may be no space for it");
            let batches = group.parts.iter().map(|p| p.0).filter(|e| e.kind == BATCH);
            self.moments.extend(batches.map(|e| ((e.slot, e.base), (e.moment, Some(group.time)))));
            let changes = group.parts.iter().map(|p| p.0).filter(|e| matches!(e.kind, BATCH | CHANGE));
            self.made.extend(changes.map(|e| (e.moment, group.time)));
            Event::Written(s.journal.done(group))
        };
        let events = match done {
            Done::Begun(Begun::Over(group)) => vec![written(group)],
            Done::Begun(Begun::Sent) => Vec::new(),
            Done::Begun(Begun::Failed(number, _)) => {
                s.again.push(number);
                Vec::new()
            }
            Done::Back(writes) => {
                let failed = writes.iter().filter_map(|w| w.as_ref().err());
                s.again.extend(failed);
                writes.into_iter().flatten().map(written).collect()
            }
            Done::Again(_, Ok(group)) => vec![written(group)],
            // The next try comes when there is space.
            Done::Again(number, Err(e)) if is_full(&e) => {
                s.again.push(number);
                return self.make_space();
            }
            Done::Again(_, Err(e)) => panic!("the journal cannot be written: {e}"),
            Done::Settled(_, Ok(last)) => {
                self.settled += last.is_some() as u64;
                last.into_iter().for_each(|id| s.journal.settled(id));
                Vec::new()
            }
            Done::Settled(job, Err(e)) if is_full(&e) => {
                s.settles.push(job);
                return self.make_space();
            }
            Done::Settled(_, Err(e)) => panic!("a segment cannot be written: {e}"),
            Done::Cleaned(Ok((starts, again)), merges) => {
                self.merges += merges;
                self.full += again as u64;
                trace!("  merged {merges} times");
                trace!("  too old, by slot: {:?}", starts.iter().filter(|s| s.1 > 0).collect::<Vec<_>>());
                let left = Event::Left(s.archive.left());
                vec![Event::Expired(starts, again), left, Event::Compacted(s.archive.moved())]
            }
            Done::Cleaned(Err(e), _) => panic!("old segments cannot be removed: {e}"),
            Done::Helped(mut front, Ok(helped)) => {
                s.outside.extend(front.slow.drain(..));
                s.helpers.push(front);
                match helped {
                    Helped::Answer(reply) => self.arrive(reply),
                    Helped::Loaded(..) | Helped::Checked(..) => unreachable!("only sockets ask for that"),
                    Helped::Begun(to, state, events) => {
                        s.lines
                            .get_mut(&to.connection)
                            .expect("the connection waits for its request")
                            .talk
                            .begun(*state);
                        s.fronts[to.connection as usize % 2].events.extend(events);
                        self.go_on(to.connection);
                    }
                }
                return self.begin();
            }
            Done::Helped(_, Err(e)) => panic!("old records cannot be read: {e}"),
            Done::Made(Ok(more)) => {
                self.quiet &= more;
                s.disk.stale().into_iter().for_each(|chunk| s.journal.leave(chunk));
                return self.begin();
            }
            Done::Made(Err(e)) if is_full(&e) => return,
            Done::Made(Err(e)) => panic!("no new file for the journal: {e}"),
            Done::Flushed(behind, result) => {
                let whole = behind.left.is_none();
                s.behind = Some(behind);
                match result {
                    // What is in a chunk that was left out can still get lost.
                    Ok(()) if whole => self.flushes.1 = self.flushes.0,
                    Ok(()) => {}
                    Err(e) if is_full(&e) => {}
                    Err(e) => panic!("the journal cannot be flushed: {e}"),
                }
                return;
            }
        };
        for e in events {
            // Whoever brings it is not the only one who has something for the core.
            s.inbox.insert(self.random.below(s.inbox.len() as u64 + 1) as usize, e);
        }
        if self.random.below(4) > 0 { self.round() } else { self.begin() }
    }

    /// The server has ended. Whatever its threads were doing at that moment may still have an effect.
    fn fall(&mut self) {
        loop {
            let waiting = self.turns.waiting();
            if waiting.is_empty() {
                break;
            }
            self.turns.go(waiting[self.random.below(waiting.len() as u64) as usize]);
        }
        self.done.lock().unwrap().clear();
        self.answers.clear();
        self.server = None;
    }

    /// Fails if something that the server keeps does not fit together.
    pub fn audit(&self) {
        self.server.as_ref().unwrap().core.audit();
    }

    /// The server ends now.
    pub fn end(&mut self) {
        let end = self.any_end();
        self.end_with(end);
    }

    pub fn end_with(&mut self, end: End) {
        self.model.end_after(0, end);
        while self.runs() && self.turn() {}
        if self.runs() {
            // No thread was at work.
            self.server = None;
            self.answers.clear();
            self.model.end_now();
        }
    }

    /// The server has not begun with everything that it was asked.
    fn is_at_work(&self) -> bool {
        self.server.as_ref().is_some_and(|s| {
            let helps = !s.outside.is_empty() || s.tasks.values().any(|t| *t == Role::Helper);
            let asks = !s.tired.is_empty() || s.fronts.iter().any(|f| !f.events.is_empty() || !f.slow.is_empty());
            helps || asks || !s.inbox.is_empty() || !s.core.is_idle()
        })
    }

    /// Time passes, and what waited for it happens.
    pub fn pass(&mut self, mut time: i64) {
        // What was asked before is done by then, if the disk has room.
        while time > 1000 && self.is_at_work() && self.turn() {}
        if self.is_at_work() {
            time = time.min(DAY / 2);
        }
        if let Some(s) = &mut self.server {
            s.fronts.iter_mut().for_each(|f| s.inbox.append(&mut f.events));
            if s.disk.look_for_space() {
                trace!("  the disk has {:?}, free {:?}", s.journal.signs.space(), s.disk.free());
                s.inbox.push(Event::Space);
            }
        }
        (self.now.wall, self.now.steady) = (self.now.wall + time, self.now.steady + time);
        self.came.extend(self.server.as_ref().map(|s| (self.now.wall, s.core.moment())));
        self.late |= self.now.steady - self.flushed > 10_000;
        self.quiet |= time > 10_000;
        self.model.clock.store(self.now.steady, Relaxed);
        crate::CLOCK.store(self.now.steady, Relaxed);
        self.wake();
        if self.server.as_ref().and_then(|s| s.core.deadline()).is_some_and(|d| d <= self.now.steady) {
            self.round();
        }
    }

    /// What the server is doing, for the message of a failed check.
    pub fn state(&self) -> String {
        let Some(s) = &self.server else { return format!("the server does not run, durable {}", self.durable()) };
        let (jobs, settles, cleans, cold) = (s.jobs.len(), s.settles.len(), s.cleans.len(), s.outside.len());
        let (time, next) = (self.now.steady, s.core.deadline());
        let places: Vec<_> = s.jobs.iter().map(|j| (j.place.chunk, j.place.pos, j.len)).collect();
        let c = &self.settings;
        format!(
            "{:?}, {jobs} writes, {settles} settles, {cleans} cleans, {cold} reads, time {time}, next {next:?}, {places:?}, {} segments, \
             durable {}, chunk {}, chunks {}, flights {}, write {}, span {}, cache {}, long {}, queue {}, check {}",
            s.tasks,
            s.archive.segments(),
            c.durable,
            c.chunk,
            c.chunks,
            c.flights,
            c.write,
            c.span,
            c.cache,
            c.long,
            c.queue,
            c.check
        ) + &format!(", slice {}, pieces of {}, {} events, ", c.slice, self.piece, s.inbox.len())
            + &format!("tired {:?}, full hands {}, ", s.tired, s.hands.iter().filter(|h| !h.is_empty()).count())
            + &format!("fronts {:?}, ", s.fronts.iter().map(|f| (f.events.len(), f.slow.len())).collect::<Vec<_>>())
            + &format!(
                "space {:?} {:?} in blocks of {BLOCK}, {:?}",
                s.journal.signs.space(),
                s.disk.free().map(|f| f as usize / BLOCK),
                self.model.sizes()
            )
    }

    /// Something has failed for lack of space, and the next try comes at once if there can be some.
    fn make_space(&mut self) {
        let disk = &self.server.as_ref().unwrap().disk;
        // The server can end in the middle of it.
        if disk.give_back().unwrap_or(false) {
            trace!("  a file that was made ahead of time is gone, free {:?}", disk.free());
            self.begin();
        }
    }

    /// Gives threads another try that stopped because the disk was full.
    pub fn retry(&mut self) {
        if self.runs() {
            self.begin();
        }
    }
}

/// Everything about the journal that may be another at the next start.
fn shape(random: &mut Random, settings: Settings) -> Settings {
    let durable = random.below(2) == 0;
    Settings {
        durable,
        // Without that promise a chunk is only half as large as it says here.
        chunk: [64, 128, 256, 512][random.below(4) as usize] << if durable { 10 } else { 11 },
        chunks: 1 + random.below(4),
        flights: 1 + random.below(8) as usize,
        flying: 4096 << random.below(8),
        write: 4096 << random.below(6),
        span: 4096 << random.below(8),
        cache: [0, 64 << 10, 1 << 20][random.below(3) as usize],
        recent: [0, 256 << 10, 1 << 20, 4 << 20][random.below(4) as usize],
        long: [1, 500, 5000, 32 << 10, 32 << 10, 1 << 20][random.below(6) as usize],
        // Short batches go through files that lie in memory, nearly always or hardly ever.
        heavy: [0, 0, 60_000_000][random.below(3) as usize],
        queue: 16384 << random.below(5),
        few: [1, 4096, 65536, 1 << 20][random.below(4) as usize],
        turns: Share {
            cost: [0, 1000, 10_000][random.below(3) as usize],
            pieces: [100, 250, 1000][random.below(3) as usize],
            keep: 1 + random.below(4) as usize,
        },
        ..settings
    }
}

pub fn frame(bytes: &[u8]) -> Frame {
    let mut frame = Buf::new(bytes.len());
    frame.copy_from_slice(bytes);
    Arc::new(frame)
}

/// What the server makes of these bytes.
pub fn read(bytes: &[u8]) -> Result<Request, Refused> {
    Request::read(frame(bytes))
}

/// How long this thread has been at work. What else goes on in the machine does not count.
fn worked() -> Duration {
    let mut t = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: the call only writes into `t`.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
    Duration::new(t.tv_sec as u64, t.tv_nsec as u32)
}

impl Drop for World {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", self.state());
        }
    }
}
