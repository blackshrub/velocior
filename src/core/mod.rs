//! The core: every decision the server makes.
//!
//! Events go in, actions come out. The core never touches a socket, a file or a clock, and one thread at a time runs it. That makes it quick,
//! because nothing in it waits for a lock, and it makes it testable: the same events always lead to the same result.
mod change;
pub mod configs;
mod data;
mod groups;
mod producers;
mod topics;
mod turns;

use crate::{
    archive::{Archive, Last, Row, Settle, Snapshot},
    buf::Bytes,
    hash::{Map, Random, Seed},
    journal::{self, BATCH, CHANGE, Cursor, Entry, Group, Job, Kept, Place},
    protocol::{
        batch::Batch,
        messages::*,
        request::{Body, Request, respond},
        wire::{Malformed, Message, Reader, Uuid, Writer},
    },
};
use change::Change;
pub use data::{Fetched, Listed};
use producers::{Producer, Producers};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
};
use topics::{Part, Span, Topics};
use turns::{Tag, Turns};

/// A producer that was silent for this many milliseconds is forgotten.
const FORGET: i64 = 86_400_000;
/// The work that comes with every call and every timer, in the steps of `Settings::slice`.
const EVENT: u64 = 4;

#[derive(Clone)]
pub struct Settings {
    pub node: i32,
    pub cluster: String,
    /// The address clients are told to use. Without it they get the one they already reached the server at.
    pub advertised: Option<(String, i32)>,
    /// Random, and another one for each start.
    pub seed: u64,
    /// A record is on disk before it is confirmed. Otherwise it is on its way there, as with Kafka, and a power cut takes back the last moments.
    pub durable: bool,
    /// Bytes in one chunk of the journal, and how many chunks may wait to become segments. Then producers wait too.
    pub chunk: u64,
    pub chunks: u64,
    /// Files that a chunk may lie in. With one, all writes go there. With more, no two writes on their way go to the same.
    pub lanes: usize,
    /// Journal writes on their way at the same time. Small ones use only half of them.
    pub flights: usize,
    /// Most bytes in one journal write, unless a single batch is larger.
    pub write: usize,
    /// Settled groups stay in memory up to this many bytes, for consumers that are a little behind.
    pub cache: u64,
    /// Producers wait while more than this is queued for the journal.
    pub queue: usize,
    pub auto_create: bool,
    pub partitions: u32,
    /// The server holds at most this many partitions.
    pub most_partitions: u32,
    /// The server remembers so many producers that number their batches. One counts for each partition it writes to.
    pub most_producers: usize,
    /// How often old records are looked for, in milliseconds.
    pub check: i64,
    /// How much work is done in one go, in steps of about a quarter of a microsecond. After that the results go out and new events come in.
    pub slice: u64,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            node: 1,
            cluster: "local".into(),
            advertised: None,
            seed: 1,
            durable: true,
            chunk: 64 << 20,
            chunks: 4,
            lanes: 1,
            flights: 8,
            write: 1 << 20,
            cache: 64 << 20,
            queue: 32 << 20,
            auto_create: true,
            partitions: 1,
            most_partitions: 200_000,
            most_producers: 200_000,
            check: 300_000,
            slice: 4000,
        }
    }
}

impl Settings {
    /// The largest batch: it has to fit into a chunk.
    pub fn batch(&self) -> usize {
        self.chunk as usize - journal::length(1, 0)
    }
}

/// The largest request, the same as in Kafka.
pub const REQUEST: usize = 100 << 20;

/// Milliseconds: the time of day for records, and a clock that never jumps for everything that waits.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Now {
    pub wall: i64,
    pub steady: i64,
}

/// Who sent a request and where the answer goes. `order` counts the requests of a connection, because answers have to keep that order. A large
/// request comes in several pieces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Address {
    /// The network thread, and the place of the connection in its list.
    pub thread: u32,
    pub place: u32,
    /// No other connection ever has the same number, on no thread.
    pub connection: u64,
    pub order: u64,
    pub piece: u32,
}

/// A machine that clients run on. All its connections share one.
#[derive(Debug, Default)]
pub struct Host {
    /// No other one has the same number.
    id: u64,
    tag: Tag,
    /// The tag of its connection that had the last turn.
    clock: Tag,
}

impl Host {
    pub fn new(id: u64) -> Host {
        Host { id, ..Default::default() }
    }
}

/// The two ends of a connection.
#[derive(Debug, Default)]
pub struct Peer {
    host: Arc<Host>,
    /// The address of the client, and the one it reached the server at.
    address: String,
    reached_at: (String, i32),
    /// The connection has ended, and nobody waits for answers any more.
    gone: AtomicBool,
    tag: Tag,
}

impl Peer {
    pub fn new(host: Arc<Host>, address: String, reached_at: (String, i32)) -> Peer {
        Peer { host, address, reached_at, ..Default::default() }
    }

    /// Has to come before the event of the same name.
    pub fn is_gone(&self) {
        self.gone.store(true, SeqCst);
    }
}

#[derive(Debug)]
pub struct Call {
    pub from: Address,
    pub peer: Arc<Peer>,
    pub request: Request,
}

/// What is still needed of a request to answer it later.
#[derive(Debug, Clone, Copy)]
struct Asked {
    from: Address,
    version: i16,
    correlation: i32,
}

impl Asked {
    fn answer<'a, M: Message<'a>>(self, message: &M) -> Answer {
        Answer::Bytes(self.bytes(message))
    }

    fn bytes<'a, M: Message<'a>>(self, message: &M) -> Vec<u8> {
        respond(message, self.version, self.correlation).buf
    }
}

impl Call {
    fn asked(&self) -> Asked {
        Asked { from: self.from, version: self.request.version, correlation: self.request.correlation }
    }
}

pub enum Event {
    Call(Call),
    /// A connection has ended.
    Gone(u64),
    /// A journal write is done.
    Written(Kept),
    /// Everything up to this group is in segments. The last one has this number.
    Settled {
        seq: u64,
        segment: u64,
    },
    /// Records before these offsets are too old.
    Expired(Vec<(u64, i64)>),
}

pub enum Answer {
    Bytes(Vec<u8>),
    /// To write it down takes time, so that happens outside too.
    Later(Box<dyn FnOnce() -> Vec<u8> + Send>),
    Fetched(Box<Fetched>),
    Listed(Box<Listed>),
    /// The producer asked for no answer.
    Nothing,
    /// The connection has to end.
    Close,
}

impl Answer {
    /// The bytes to send. None if there is nothing to say.
    pub fn bytes(self) -> Option<Vec<u8>> {
        match self {
            Answer::Bytes(b) => Some(b),
            Answer::Later(f) => Some(f()),
            Answer::Fetched(f) => Some(f.bytes()),
            Answer::Listed(l) => Some(l.encode()),
            Answer::Nothing | Answer::Close => None,
        }
    }
}

pub struct Reply {
    pub to: Address,
    pub answer: Answer,
}

/// What has to happen outside.
#[derive(Default)]
pub struct Out {
    pub replies: Vec<Reply>,
    /// Answers that need records from a segment first.
    pub cold: Vec<Reply>,
    pub jobs: Vec<Job>,
    pub settle: Vec<Settle>,
    pub clean: Option<Clean>,
    /// Memory that is not needed any more. To give it back takes time, so that happens outside too.
    pub freed: Vec<Arc<Kept>>,
}

/// Work for the archive: which partitions to check for old records, and where the records of every partition begin.
pub struct Clean {
    /// Slot, the time and the number of bytes before which records may go.
    checks: Vec<(u64, i64, i64)>,
    starts: Map<u64, i64>,
    /// Slots from here on did not exist when this was put together.
    known: u64,
}

impl Clean {
    /// Where the records of a partition begin. For one that was deleted, nothing is left to begin.
    fn start(&self, slot: u64) -> i64 {
        if slot < self.known { self.starts.get(&slot).copied().unwrap_or(i64::MAX) } else { 0 }
    }

    /// Removes the segments nobody needs, and finds out which records are too old: for each slot, up to which offset.
    pub fn run(&self, archive: &Archive) -> io::Result<Vec<(u64, i64)>> {
        archive.clean(|slot| self.start(slot))?;
        self.checks.iter().map(|&(slot, time, bytes)| Ok((slot, archive.expired(slot, time, bytes)?))).collect()
    }
}

/// What waits until the journal has reached some entry.
enum Held {
    Reply(Reply),
    Clean(Clean),
}

/// The end of a chunk. The state at that point is stored once the last entry before it is on disk.
struct Fence {
    chunk: u64,
    last: u64,
    snapshot: Snapshot,
    /// Known once the group that ends with this entry is closed.
    cursor: Option<Cursor>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Timer {
    Fetch(u64),
    Check,
    /// A group that everybody has to join, or where a member decides.
    Joining(Arc<str>),
    Assigning(Arc<str>),
    /// A group and a member that may have fallen silent, or that got an id and may not come back with it.
    Session(Arc<str>, Arc<str>),
    Invited(Arc<str>, Arc<str>),
}

/// When a timer goes off, and a number of its own. Whoever does not need it any more takes it back, so that none is left behind.
type At = (i64, u64);

/// The journal, as the core sees it.
struct Log {
    /// After the last group that was closed.
    cursor: Cursor,
    /// The chunk that is being filled, and how many bytes all groups in it have.
    chunk: u64,
    used: u64,
    /// The chunk that was last written to, and for each of its lanes the end and whether a write is on its way there.
    open: u64,
    lanes: Vec<(u64, bool)>,
    /// Groups that wait for their write. Only the last one still grows.
    queue: VecDeque<Group>,
    queued: usize,
    /// Counts entries: ever added, in a closed group, and on disk with everything before them.
    added: u64,
    closed: u64,
    durable: u64,
    /// Writes on their way: number, the count of entries up to its end, and the content once it is on disk.
    flights: VecDeque<(u64, u64, Option<Arc<Kept>>)>,
    /// Groups on disk whose content is still in memory. Their numbers have no gaps.
    memory: VecDeque<Arc<Kept>>,
    first: u64,
    cached: u64,
    fences: VecDeque<Fence>,
    /// The last group that is on its way to a segment, and the last one that is in a segment, with the number of that segment.
    handed: u64,
    settled: u64,
    segment: u64,
}

pub struct Core {
    settings: Settings,
    now: Now,
    random: Random,
    topics: Topics,
    /// By slot. A slot is one partition, for as long as the data directory exists, and the next one gets this number.
    parts: Map<u64, Box<Part>>,
    slots: u64,
    producers: Producers,
    groups: Map<Arc<str>, groups::Group>,
    /// The entry in the journal that last removed a group.
    groups_gone: u64,
    log: Log,
    /// Answers that wait until the journal has reached an entry. The second number keeps those for the same entry in order.
    held: BTreeMap<(u64, u64), Held>,
    /// Calls that wait for their turn: those with records, which also wait while too much is on its way to the disk, and all others.
    records: Turns,
    others: Turns,
    /// The work done in this round, and whether there is more to do at once.
    spent: u64,
    busy: bool,
    /// Partitions with records that are too old, and from where on they are not.
    old: VecDeque<(u64, i64)>,
    waits: Map<u64, data::Wait>,
    /// The fetch that waits, by connection. There is one at most.
    fetching: Map<u64, u64>,
    timers: BTreeMap<At, Timer>,
    counter: u64,
    /// The next producer id, and the end of this run of numbers. See `producer_id`.
    ids: (i64, i64),
}

impl Core {
    pub fn new(settings: Settings) -> Core {
        let seed = Seed(settings.seed);
        Core {
            now: Now::default(),
            random: Random(settings.seed),
            topics: Topics::new(seed),
            parts: Map::with_hasher(seed),
            slots: 0,
            producers: Producers::new(seed, settings.most_producers),
            groups: Map::with_hasher(seed),
            groups_gone: 0,
            log: Log {
                cursor: Cursor::default(),
                chunk: 1,
                used: 0,
                open: 1,
                lanes: vec![(0, false); settings.lanes],
                queue: VecDeque::new(),
                queued: 0,
                added: 0,
                closed: 0,
                durable: 0,
                flights: VecDeque::new(),
                memory: VecDeque::new(),
                first: 1,
                cached: 0,
                fences: VecDeque::new(),
                handed: 0,
                settled: 0,
                segment: 0,
            },
            held: BTreeMap::new(),
            records: Turns::new(0),
            others: Turns::new(1),
            spent: 0,
            busy: false,
            old: VecDeque::new(),
            waits: Map::with_hasher(seed),
            fetching: Map::with_hasher(seed),
            timers: BTreeMap::new(),
            counter: 0,
            ids: (0, 0),
            settings,
        }
    }

    // ---- Starting: the state after the last segment, then the journal, group by group.

    pub fn restore(&mut self, (snapshot, segment, cursor): &Last) -> Result<(), Malformed> {
        let mut r = Reader::new(&snapshot.changes);
        while r.left() > 0 {
            self.apply(&Change::read(&mut r)?);
        }
        for row in &snapshot.table {
            let p = self.part(row.slot).ok_or(Malformed)?;
            (p.start, p.end, p.durable, p.bytes, p.max_time) = (row.start, row.end, row.end, row.bytes, row.max_time);
        }
        let log = &mut self.log;
        (log.segment, log.chunk, log.open, log.cursor) = (*segment, segment + 1, segment + 1, *cursor);
        (log.settled, log.handed, log.first) = (cursor.seq, cursor.seq, cursor.seq + 1);
        Ok(())
    }

    /// The whole state, written as the changes that lead to it.
    fn snapshot(&mut self) -> Snapshot {
        let mut w = Writer::default();
        let old = self.now.wall - FORGET;
        Change::Slots { next: self.slots }.write(&mut w);
        for t in self.topics.sorted() {
            let configs = t.configs.iter().map(|c| (c.0.as_str(), c.1.as_str())).collect();
            let mut runs = t.slots.chunk_by(|a, b| a + 1 == *b);
            let first = runs.next().unwrap_or(&[]);
            Change::NewTopic {
                id: t.id,
                name: &t.name,
                first: first.first().copied().unwrap_or(0),
                count: first.len() as u32,
                configs,
            }
            .write(&mut w);
            runs.for_each(|r| Change::MorePartitions { id: t.id, first: r[0], count: r.len() as u32 }.write(&mut w));
        }
        let mut table = Vec::new();
        let mut parts: Vec<_> = self.parts.iter_mut().map(|(slot, p)| (*slot, p)).collect();
        parts.sort_unstable_by_key(|p| p.0);
        for (slot, p) in parts {
            table.push(Row { slot, start: p.start, end: p.end, bytes: p.bytes, max_time: p.max_time });
        }
        self.producers.keep(|p| p.time > old && self.parts.contains_key(&p.slot));
        for p in self.producers.all() {
            Change::Producer { slot: p.slot, id: p.id, epoch: p.epoch, time: p.time, batches: p.batches().to_vec() }
                .write(&mut w);
        }
        self.write_groups(&mut w);
        Snapshot { table, changes: w.buf }
    }

    pub fn cursor(&self) -> Cursor {
        self.log.cursor
    }

    /// The chunk that is being filled, or the next one if nothing is in it yet.
    pub fn chunk(&self) -> u64 {
        self.log.chunk
    }

    /// Takes over a group that an earlier run of the server wrote, from the same chunk as the last one or from the one after it.
    pub fn replay(&mut self, group: Kept, after: Cursor, out: &mut Out) -> Result<(), Malformed> {
        if group.place.chunk != self.log.chunk {
            self.next_chunk();
            self.pass_fences(out);
        }
        for (e, _, payload) in &group.parts {
            match e.kind {
                BATCH => {
                    let batch = Batch::read(payload).ok_or(Malformed)?;
                    if let Some(p) = self.part(e.slot) {
                        p.took(&batch);
                        self.producers.took(e.slot, &batch, group.time, &mut self.random);
                    }
                }
                _ => self.apply(&Change::read(&mut Reader::new(payload))?),
            }
            self.log.added += 1;
        }
        let log = &mut self.log;
        (log.closed, log.durable, log.cursor) = (log.added, log.added, after);
        log.used += group.len as u64;
        log.open(group.place.chunk);
        // An earlier run may have used more lanes.
        if let Some(l) = log.lanes.get_mut(group.place.lane as usize) {
            l.0 = group.place.pos + group.len as u64;
        }
        self.index(Arc::new(group));
        Ok(())
    }

    /// Everything is read back.
    pub fn ready(&mut self, now: Now) {
        self.now = now;
        self.timer(self.settings.check, Timer::Check);
        self.wake_groups();
    }

    // ---- Running.

    pub fn handle(&mut self, now: Now, event: Event, out: &mut Out) {
        self.now = now;
        match event {
            Event::Call(call) => {
                let records = matches!(call.request.body(), Body::Produce(_));
                let full = self.spent >= self.settings.slice || records && self.log.queued >= self.settings.queue;
                let turns = if records { &mut self.records } else { &mut self.others };
                if full || !turns.is_empty() { turns.push(call) } else { self.call(call, out) }
            }
            Event::Gone(connection) => {
                // Nobody waits for it any more, but the requests behind it do.
                if let Some(w) = self.fetching.get(&connection).copied().and_then(|id| self.stop_waiting(id)) {
                    self.reply(w.call.from, Answer::Nothing, out);
                }
            }
            Event::Written(group) => self.written(group, out),
            Event::Settled { seq, segment } => (self.log.settled, self.log.segment) = (seq, segment),
            Event::Expired(starts) => self.old.extend(starts),
        }
    }

    /// Ends a round of events: whatever waited for its time or its turn happens, and the next writes start.
    pub fn finish(&mut self, now: Now, out: &mut Out) {
        self.now = now;
        let due = |t: &BTreeMap<At, Timer>| t.first_key_value().is_some_and(|t| t.0.0 <= now.steady);
        // A part of every round belongs to these two, however much came in.
        let until = self.spent + self.settings.slice.div_ceil(4);
        while self.spent < until && due(&self.timers) {
            self.spent += EVENT;
            match self.timers.pop_first().unwrap().1 {
                Timer::Fetch(id) => self.end_wait(id, out),
                Timer::Check => self.check(out),
                Timer::Joining(group) => self.joining_ends(&group, out),
                Timer::Assigning(group) => self.assigning_ends(&group, out),
                Timer::Session(group, member) => self.session_ends(&group, &member, out),
                Timer::Invited(group, member) => self.invitation_ends(&group, &member, out),
            }
        }
        let until = self.spent + self.settings.slice.div_ceil(4);
        while self.spent < until
            && let Some((slot, offset)) = self.old.pop_front()
        {
            self.spent += 1;
            if self.part(slot).is_some_and(|p| p.start < offset && offset <= p.durable) {
                self.spent += EVENT;
                self.change(&Change::Start { slot, offset });
            }
        }
        self.launch(out);
        self.take_turns(out);
        self.evict(out);
        // Mostly this happens after a write. But the last chunk that has a place may end without one, and then no other write can begin.
        self.pass_fences(out);
        self.busy = due(&self.timers)
            || !self.old.is_empty()
            || !self.others.is_empty()
            || !self.records.is_empty() && self.log.queued < self.settings.queue
            || self.log.full(&self.settings);
        self.spent = 0;
    }

    /// Works on the calls that wait, at least on one. Both kinds get the same share of the time.
    fn take_turns(&mut self, out: &mut Out) {
        let mut done = [0; 2];
        loop {
            let ready = [!self.records.is_empty() && self.log.queued < self.settings.queue, !self.others.is_empty()];
            if ready == [false; 2] || self.spent >= self.settings.slice && done != [0; 2] {
                return;
            }
            let records = ready[0] && (!ready[1] || done[0] <= done[1]);
            let call = if records { self.records.next() } else { self.others.next() }.unwrap();
            let (before, bytes) = (self.spent, if records { call.request.size() as u64 } else { 0 });
            self.call(call, out);
            // A disk takes about as long for these bytes as one step of work.
            let cost = self.spent - before + bytes / 256;
            done[!records as usize] += cost;
            if records {
                self.records.charge(cost);
                self.launch(out);
            } else {
                self.others.charge(cost);
            }
        }
    }

    /// There is more to do: `finish` wants to run again as soon as the results of this round are out.
    pub fn busy(&self) -> bool {
        self.busy
    }

    /// Fails if parts of the state do not fit together. For tests.
    #[doc(hidden)]
    pub fn audit(&self) {
        for (id, w) in &self.waits {
            assert_eq!(self.timers.get(&w.timer), Some(&Timer::Fetch(*id)), "a fetch without its timer");
            assert_eq!(self.fetching.get(&w.call.from.connection), Some(id), "a fetch that its connection lost");
            let known = |slot: &u64| self.parts.get(slot).is_none_or(|p| p.waiting.contains(id));
            assert!(w.slots.iter().all(known), "a partition forgot who waits for it");
        }
        assert_eq!(self.fetching.len(), self.waits.len(), "a connection waits for a fetch that is not there");
        let waiting = self.parts.values().flat_map(|p| &p.waiting);
        assert!(waiting.into_iter().all(|id| self.waits.contains_key(id)), "a partition is waited for by nobody");
        let timers = 1 + self.waits.len() + self.audit_groups();
        assert_eq!(self.timers.len(), timers, "timers that belong to nobody: {:?}", self.timers);
        let log = &self.log;
        assert_eq!(log.queued, log.queue.iter().map(|g| g.payload).sum::<usize>(), "the bytes that wait");
        assert_eq!(log.cached, log.memory.iter().map(|g| g.len as u64).sum::<u64>(), "the bytes in memory");
    }

    /// When `finish` has to run again even if nothing happens.
    pub fn deadline(&self) -> Option<i64> {
        self.timers.first_key_value().map(|t| t.0.0)
    }

    /// Chunks wait to become segments.
    pub fn filling(&self) -> bool {
        self.log.chunk - self.log.segment > self.settings.chunks / 2
    }

    fn timer(&mut self, after: i64, timer: Timer) -> At {
        self.counter += 1;
        let at = (self.now.steady + after, self.counter);
        self.timers.insert(at, timer);
        at
    }

    fn call(&mut self, call: Call, out: &mut Out) {
        self.spent += EVENT + call.request.work() as u64;
        match call.request.body() {
            Body::Produce(r) => self.produce(&call, r, out),
            // What it changes has to fit into a chunk.
            _ if call.request.len() > self.settings.batch() / 2 => self.reply(call.from, Answer::Close, out),
            Body::Fetch(_) => self.fetch(call, out),
            Body::ListOffsets(r) => self.list_offsets(&call, r, out),
            Body::Metadata(r) => self.metadata(&call, r, out),
            Body::ApiVersions(_) => {
                let answer = answer(&call, &api_versions(0));
                self.reply(call.from, answer, out)
            }
            Body::FindCoordinator(r) => self.find_coordinator(&call, r, out),
            Body::DescribeCluster(_) => self.describe_cluster(&call, out),
            Body::CreateTopics(r) => self.create_topics(&call, r, out),
            Body::DeleteTopics(r) => self.delete_topics(&call, r, out),
            Body::CreatePartitions(r) => self.create_partitions(&call, r, out),
            Body::DeleteRecords(r) => self.delete_records(&call, r, out),
            Body::DescribeConfigs(r) => self.describe_configs(&call, r, out),
            Body::AlterConfigs(r) => self.alter_configs(&call, r, out),
            Body::IncrementalAlterConfigs(r) => self.change_configs(&call, r, out),
            Body::InitProducerId(r) => self.init_producer(&call, r, out),
            Body::JoinGroup(r) => self.join_group(&call, r, out),
            Body::SyncGroup(r) => self.sync_group(&call, r, out),
            Body::Heartbeat(r) => self.heartbeat(&call, r, out),
            Body::LeaveGroup(r) => self.leave_group(&call, r, out),
            Body::OffsetCommit(r) => self.commit_offsets(&call, r, out),
            Body::OffsetFetch(r) => self.fetch_offsets(&call, r, out),
            Body::OffsetDelete(r) => self.delete_offsets(&call, r, out),
            Body::ListGroups(r) => self.list_groups(&call, r, out),
            Body::DescribeGroups(r) => self.describe_groups(&call, r, out),
            Body::DeleteGroups(r) => self.delete_groups(&call, r, out),
        }
    }

    /// For an answer that tells nothing the journal could still lose.
    fn reply(&mut self, to: Address, answer: Answer, out: &mut Out) {
        out.replies.push(Reply { to, answer });
    }

    /// Answers once the journal is on disk up to this entry: the last change that the answer tells about. It does not wait for what others
    /// write at the same time, so consumers go on even while the disk is full.
    fn reply_after(&mut self, entry: u64, to: Address, answer: Answer, out: &mut Out) {
        if entry <= self.log.durable {
            self.reply(to, answer, out)
        } else {
            self.hold(entry, Held::Reply(Reply { to, answer }))
        }
    }

    fn hold(&mut self, entry: u64, held: Held) {
        self.counter += 1;
        self.held.insert((entry, self.counter), held);
    }

    /// Looks for records that are older than their topic allows.
    fn check(&mut self, out: &mut Out) {
        self.timer(self.settings.check, Timer::Check);
        let (mut checks, mut gone, mut starts) = (Vec::new(), Vec::new(), Map::with_hasher(Seed(self.settings.seed)));
        for t in self.topics.sorted().into_iter().filter(|t| t.limits.delete) {
            let time = if t.limits.retention_ms < 0 { i64::MIN } else { self.now.wall - t.limits.retention_ms };
            for slot in &t.slots {
                let Some(p) = self.parts.get(slot) else { continue };
                let bytes = if t.limits.retention_bytes < 0 { -1 } else { p.bytes - t.limits.retention_bytes };
                if p.recent.front().map_or(p.durable, |s| s.base) > p.start {
                    checks.push((*slot, time, bytes));
                } else {
                    // Everything it has is still in memory.
                    let old = p.recent.iter().take_while(|s| s.max_time < time).last().map_or(0, |s| s.end);
                    let many = if bytes > 0 { p.newest(t.limits.retention_bytes) } else { 0 };
                    if old.max(many) > p.start {
                        gone.push((*slot, old.max(many)));
                    }
                }
            }
        }
        for (slot, offset) in gone {
            self.change(&Change::Start { slot, offset });
        }
        starts.extend(self.parts.iter().map(|(slot, p)| (*slot, p.start)));
        // A segment may only go when a start of the server would find the same offsets, so this waits for the journal too.
        let clean = Clean { checks, starts, known: self.slots };
        if self.log.durable == self.log.added {
            out.clean = Some(clean)
        } else {
            self.hold(self.log.added, Held::Clean(clean))
        }
        self.check_groups();
    }

    // ---- Changing the state.

    /// Whether the last group in the queue may take a payload of this length.
    fn grows(&self, len: usize) -> bool {
        self.log.queue.back().is_some_and(|g| {
            let size = g.size_with(len);
            let used = self.log.used + (size - g.size()) as u64;
            g.chunk == self.log.chunk && size <= self.settings.write && used <= self.settings.chunk
        })
    }

    /// Makes sure that a payload of this length has a place in the journal. This comes before the change takes effect, because the end of a
    /// chunk is also a point at which the state is stored.
    fn make_room(&mut self, len: usize) {
        if !self.grows(len) && self.log.used + journal::length(1, len) as u64 > self.settings.chunk {
            self.next_chunk();
        }
    }

    fn next_chunk(&mut self) {
        let snapshot = self.snapshot();
        let log = &mut self.log;
        // With nothing in the queue the last closed group is the end already.
        let cursor = (log.closed == log.added).then_some(log.cursor);
        log.fences.push_back(Fence { chunk: log.chunk, last: log.added, snapshot, cursor });
        (log.chunk, log.used) = (log.chunk + 1, 0);
    }

    fn push(&mut self, entry: Entry, payload: Bytes) {
        let len = entry.len as usize;
        let grows = self.grows(len);
        let log = &mut self.log;
        if !grows {
            log.queue.push_back(Group::new(log.chunk));
        }
        let group = log.queue.back_mut().unwrap();
        let before = if grows { group.size() } else { 0 };
        group.add(entry, payload);
        log.used += (group.size() - before) as u64;
        debug_assert!(log.used <= self.settings.chunk, "a change was added without a place for it");
        log.queued += len;
        log.added += 1;
    }

    /// Writes a change to the journal and applies it.
    fn change(&mut self, change: &Change<'_>) {
        let mut w = Writer::default();
        change.write(&mut w);
        let fits = self.record(&w.buf);
        debug_assert!(fits, "a change that is longer than a chunk");
    }

    /// The same for a change that is written down already. False if it is too long.
    fn record(&mut self, bytes: &[u8]) -> bool {
        if bytes.len() > self.settings.batch() {
            return false;
        }
        self.make_room(bytes.len());
        let len = bytes.len() as u32;
        self.push(Entry { kind: CHANGE, slot: 0, base: 0, len, crc: crc32c::crc32c(bytes) }, bytes.into());
        // What takes effect is what a start of the server would read.
        self.apply(&Change::read(&mut Reader::new(bytes)).expect("a change was written that cannot be read"));
        true
    }

    /// A random id in the usual form, such as 3f2504e0-4f89-41d3-9a0c-0305e82c3301.
    fn fresh_id(&mut self) -> String {
        let (a, b) = (self.random.draw(), self.random.draw());
        let (c, d) = (a >> 16 & 0xffff, a & 0xffff);
        format!("{:08x}-{c:04x}-{d:04x}-{:04x}-{:012x}", a >> 32, b >> 48, b & 0xffff_ffff_ffff)
    }

    /// The only place where a change takes effect, now and after a start.
    fn apply(&mut self, change: &Change<'_>) {
        let entry = self.log.added;
        match change {
            Change::NewTopic { id, name, first, count, configs } => {
                let own = configs.iter().map(|c| (c.0.to_string(), c.1.to_string())).collect();
                self.topics.add(*id, name, own);
                self.add_parts(*id, *first, *count);
                self.topics.changed(*id, entry);
            }
            Change::MorePartitions { id, first, count } => {
                self.add_parts(*id, *first, *count);
                self.topics.changed(*id, entry);
            }
            Change::NoTopic { id } => {
                for slot in self.topics.remove(*id, entry) {
                    self.parts.remove(&slot);
                }
                self.forget_topic(*id);
            }
            Change::Configs { id, configs } => {
                self.topics.configure(*id, configs.iter().map(|c| (c.0.to_string(), c.1.to_string())).collect());
                self.topics.changed(*id, entry);
            }
            Change::Start { slot, offset } => {
                if let Some(p) = self.part(*slot) {
                    p.start = p.start.max(*offset);
                }
            }
            Change::Slots { next } => self.slots = self.slots.max(*next),
            Change::Producer { slot, id, epoch, time, batches } => {
                let mut p = Producer::new(*slot, *id, *epoch, *time);
                batches.iter().for_each(|b| p.add(*b));
                self.producers.put(p, &mut self.random);
            }
            Change::Group { .. } | Change::NoGroup { .. } | Change::Offsets { .. } | Change::NoOffsets { .. } => {
                self.apply_group(change, entry)
            }
        }
    }

    fn part(&mut self, slot: u64) -> Option<&mut Part> {
        self.parts.get_mut(&slot).map(|p| &mut **p)
    }

    fn add_parts(&mut self, id: Uuid, first: u64, count: u32) {
        let end = first + count as u64;
        self.slots = self.slots.max(end);
        for slot in first..end {
            if self.topics.grow(id, slot) {
                self.parts.insert(slot, Box::new(Part::new()));
            }
        }
    }

    // ---- Group commit.

    /// Starts writes while there is something to write, a free place among the flights, and room in the journal.
    ///
    /// There is no waiting time to set: whatever arrives while all flights are on their way goes out together in the next one.
    fn launch(&mut self, out: &mut Out) {
        while let Some(g) = self.log.queue.front() {
            let chunk = g.chunk;
            // Small writes gain more from being gathered, large ones from travelling together.
            let small = g.payload < self.settings.write / 4;
            let most = if small { self.settings.flights.div_ceil(2) } else { self.settings.flights };
            if self.log.flights.len() >= most || chunk > self.log.segment + self.settings.chunks {
                return;
            }
            self.log.open(chunk);
            let Some(lane) = self.log.lanes.iter().position(|l| !l.1) else { return };
            let group = self.log.queue.pop_front().unwrap();
            self.log.queued -= group.payload;
            self.log.closed += group.changes.len() as u64;
            let place = Place { chunk: group.chunk, lane: lane as u32, pos: self.log.lanes[lane].0 };
            let (job, cursor) = journal::close(self.log.cursor, self.settings.seed as u32, self.now.wall, place, group);
            self.log.lanes[lane] = (place.pos + job.len as u64, self.log.lanes.len() > 1);
            self.log.cursor = cursor;
            if let Some(f) = self.log.fences.iter_mut().find(|f| f.last == self.log.closed) {
                f.cursor = Some(cursor);
            }
            self.log.flights.push_back((job.seq, self.log.closed, None));
            out.jobs.push(job);
        }
    }

    /// A write counts once every write before it is on disk too, so what survives a crash never has a hole.
    fn written(&mut self, group: Kept, out: &mut Out) {
        if group.place.chunk == self.log.open {
            self.log.lanes[group.place.lane as usize].1 = false;
        }
        if let Some(f) = self.log.flights.iter_mut().find(|f| f.0 == group.seq) {
            f.2 = Some(Arc::new(group));
        }
        while let Some((last, Some(group))) = self.log.flights.front_mut().map(|f| (f.1, f.2.take())) {
            self.log.flights.pop_front();
            self.log.durable = last;
            for id in self.index(group) {
                self.end_wait(id, out);
            }
        }
        while let Some(e) = self.held.first_entry().filter(|e| e.key().0 <= self.log.durable) {
            match e.remove() {
                Held::Reply(r) => out.replies.push(r),
                Held::Clean(c) => out.clean = Some(c),
            }
        }
        self.pass_fences(out);
    }

    /// A chunk with everything in it on disk can become a segment.
    fn pass_fences(&mut self, out: &mut Out) {
        let log = &mut self.log;
        while let Some(f) = log.fences.pop_front_if(|f| f.last <= log.durable && f.cursor.is_some()) {
            let cursor = f.cursor.unwrap();
            let groups = (log.handed + 1 - log.first) as usize..(cursor.seq + 1 - log.first) as usize;
            let groups = log.memory.range(groups).cloned().collect();
            out.settle.push(Settle { chunk: f.chunk, groups, snapshot: f.snapshot, cursor });
            log.handed = cursor.seq;
        }
    }

    /// Lets go of the oldest groups in memory once they are in a segment.
    fn evict(&mut self, out: &mut Out) {
        let mut parts = 0;
        while self.log.full(&self.settings) && parts < 4 * self.settings.slice {
            let Some(group) = self.log.memory.pop_front() else { return };
            parts += 1 + group.parts.len() as u64;
            for (e, ..) in group.parts.iter().filter(|p| p.0.kind == BATCH) {
                if let Some(p) = self.parts.get_mut(&e.slot)
                    && p.recent.front().is_some_and(|s| s.group == self.log.first)
                {
                    p.recent.pop_front();
                }
            }
            self.log.cached -= group.len as u64;
            self.log.first += 1;
            out.freed.push(group);
        }
    }

    /// Makes the records of a group on disk visible. Returns the fetches that now have enough.
    fn index(&mut self, group: Arc<Kept>) -> Vec<u64> {
        let mut ready = Vec::new();
        for (e, _, bytes) in group.parts.iter().filter(|p| p.0.kind == BATCH) {
            let Some(p) = self.parts.get_mut(&e.slot) else { continue };
            let Some(batch) = Batch::read(bytes) else { continue };
            p.recent.push_back(Span {
                base: batch.base,
                end: batch.end(),
                max_time: batch.max_time,
                group: group.seq,
                bytes: bytes.clone(),
            });
            p.durable = batch.end();
            for id in &p.waiting {
                if let Some(w) = self.waits.get_mut(id) {
                    let before = w.have;
                    w.have += bytes.len();
                    if before < w.need && w.have >= w.need {
                        ready.push(*id);
                    }
                }
            }
        }
        if self.log.memory.is_empty() {
            self.log.first = group.seq;
        }
        self.log.cached += group.len as u64;
        self.log.memory.push_back(group);
        ready
    }
}

impl Log {
    /// More groups stay in memory than should, and some of them may go.
    fn full(&self, settings: &Settings) -> bool {
        self.cached > settings.cache && self.first <= self.settled && !self.memory.is_empty()
    }

    /// Turns to a chunk, if it is not the one that was written to last. All lanes of a new one are empty.
    fn open(&mut self, chunk: u64) {
        if self.open != chunk {
            self.open = chunk;
            self.lanes.fill((0, false));
        }
    }
}

fn answer<'a, M: Message<'a>>(call: &Call, message: &M) -> Answer {
    call.asked().answer(message)
}

/// Which requests the server understands.
pub fn api_versions(error: i16) -> ApiVersionsResponse<'static> {
    let one = |a: &(i16, &str, i16, i16, i16)| api_versions_response::ApiVersion {
        api_key: a.0,
        min_version: a.2,
        max_version: a.3,
    };
    ApiVersionsResponse { error_code: error, api_keys: APIS.iter().map(one).collect(), ..Default::default() }
}
