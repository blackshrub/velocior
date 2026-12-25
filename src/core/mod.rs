//! The core: every decision the server makes.
//!
//! Events go in, actions come out. The core never touches a socket, a file or a clock, and one thread at a time runs it. That makes it quick,
//! because nothing in it waits for a lock, and it makes it testable: the same events always lead to the same result.
mod change;
pub mod configs;
mod data;
mod topics;

use crate::{
    archive::{Row, Settle, Snapshot},
    buf::Buf,
    hash::{Map, Random, Seed},
    journal::{self, BATCH, CHANGE, Cursor, Entry, Job, Ring},
    protocol::{
        batch::Batch,
        messages::*,
        request::{Body, Bytes, Request, respond},
        wire::{Malformed, Message, Reader, Uuid, Writer},
    },
};
use change::Change;
pub use data::{Fetched, Listed, Slice};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};
use topics::{Part, Producer, Span, Topics};

/// A producer that was silent for this many milliseconds is forgotten.
const FORGET: i64 = 86_400_000;

#[derive(Clone)]
pub struct Settings {
    pub node: i32,
    pub cluster: String,
    /// The address clients are told to use. Without it they get the one they already reached the server at.
    pub advertised: Option<(String, i32)>,
    /// Random, and another one for each start.
    pub seed: u64,
    /// Bytes in the journal ring.
    pub ring: u64,
    /// Journal writes on their way at the same time.
    pub flights: usize,
    /// Most bytes in one journal write, unless a single batch is larger.
    pub write: usize,
    /// When this much has gathered in the journal it moves to a segment.
    pub segment: u64,
    /// Settled groups stay in memory up to this many bytes, for consumers that are a little behind.
    pub cache: u64,
    /// Producers wait while more than this is queued for the journal.
    pub queue: usize,
    pub auto_create: bool,
    pub partitions: u32,
    /// How often old records are looked for, in milliseconds.
    pub check: i64,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            node: 1,
            cluster: "local".into(),
            advertised: None,
            seed: 1,
            ring: 256 << 20,
            flights: 4,
            write: 4 << 20,
            segment: 64 << 20,
            cache: 64 << 20,
            queue: 32 << 20,
            auto_create: true,
            partitions: 1,
            check: 300_000,
        }
    }
}

impl Settings {
    /// The largest request. The ring has to hold what is queued and one request more while an older part of it is settled.
    pub fn request(&self) -> usize {
        (self.ring / 4).min(100 << 20) as usize
    }

    /// Room that ordinary writes leave free, so that everything up to the next snapshot always fits.
    fn reserve(&self) -> u64 {
        (self.queue + self.request() + 2 * self.write) as u64
    }
}

/// Milliseconds: the time of day for records, and a clock that never jumps for everything that waits.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Now {
    pub wall: i64,
    pub steady: i64,
}

/// Who sent a request and where the answer goes. `order` counts the requests of a connection, because answers have to keep that order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Address {
    pub thread: u32,
    pub connection: u64,
    pub order: u64,
}

/// The two ends of a connection.
#[derive(Debug, Default)]
pub struct Peer {
    pub host: String,
    pub reached_at: (String, i32),
}

#[derive(Debug)]
pub struct Call {
    pub from: Address,
    pub peer: Arc<Peer>,
    pub request: Request,
}

pub enum Event {
    Call(Call),
    /// A journal write is on disk.
    Written {
        seq: u64,
        group: Arc<Buf>,
    },
    /// Everything up to this group is in a segment.
    Settled {
        seq: u64,
    },
    /// Records before these offsets are too old.
    Expired(Vec<(u32, i64)>),
}

pub enum Answer {
    Bytes(Vec<u8>),
    Fetched(Box<Fetched>),
    Listed(Box<Listed>),
    /// The producer asked for no answer.
    Nothing,
    /// The connection has to end.
    Close,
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
    pub settle: Option<Settle>,
    pub clean: Option<Clean>,
}

/// Work for the archive: which partitions to check for old records, and where the records of every partition begin.
pub struct Clean {
    /// Slot, the time and the number of bytes before which records may go.
    pub checks: Vec<(u32, i64, i64)>,
    starts: Map<u32, i64>,
    /// Slots from here on did not exist when this was put together.
    known: u32,
}

impl Clean {
    /// Where the records of a partition begin. For one that was deleted, nothing is left to begin.
    pub fn start(&self, slot: u32) -> i64 {
        if slot < self.known { self.starts.get(&slot).copied().unwrap_or(i64::MAX) } else { 0 }
    }
}

/// What waits until the journal has reached some entry.
enum Held {
    Reply(Reply),
    Clean(Clean),
}

/// A snapshot that waits for the last entry it contains to be written.
struct Fence {
    last: u64,
    snapshot: Snapshot,
    /// Known once the group that ends with this entry is closed.
    cursor: Option<Cursor>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Timer {
    Fetch(u64),
    Check,
}

/// The journal, as the core sees it.
struct Log {
    cursor: Cursor,
    ring: Ring,
    /// Changes that wait for the next write.
    queue: VecDeque<(Entry, Bytes)>,
    queued: usize,
    /// Counts entries: ever added, and on disk with everything before them.
    added: u64,
    durable: u64,
    /// Writes on their way: number, the count of entries up to its end, and the content once it is on disk.
    flights: VecDeque<(u64, u64, Option<Arc<Buf>>)>,
    closed: u64,
    /// Groups on disk whose content is still in memory. Their numbers have no gaps.
    memory: VecDeque<Arc<Buf>>,
    first: u64,
    cached: u64,
    /// Bytes that went to the journal since the last snapshot.
    fresh: u64,
    fence: Option<Fence>,
    settling: bool,
    settled: u64,
}

pub struct Core {
    settings: Settings,
    now: Now,
    random: Random,
    topics: Topics,
    /// By slot. A slot is one partition, for as long as the data directory exists.
    parts: Vec<Option<Box<Part>>>,
    log: Log,
    /// Answers that wait until the journal reached the entry they are based on.
    held: VecDeque<(u64, Held)>,
    /// Produce requests that wait because too much is queued.
    stalled: VecDeque<Call>,
    waits: Map<u64, data::Wait>,
    timers: BTreeMap<(i64, u64), Timer>,
    counter: u64,
    /// Producer ids: the next one, and up to where they are reserved in the journal.
    producers: (i64, i64),
}

impl Core {
    pub fn new(settings: Settings) -> Core {
        let seed = Seed(settings.seed);
        let ring = Ring::new(settings.ring);
        Core {
            now: Now::default(),
            random: Random(settings.seed),
            topics: Topics::new(seed),
            parts: Vec::new(),
            log: Log {
                cursor: Cursor::default(),
                ring,
                queue: VecDeque::new(),
                queued: 0,
                added: 0,
                durable: 0,
                flights: VecDeque::new(),
                closed: 0,
                memory: VecDeque::new(),
                first: 1,
                cached: 0,
                fresh: 0,
                fence: None,
                settling: false,
                settled: 0,
            },
            held: VecDeque::new(),
            stalled: VecDeque::new(),
            waits: Map::with_hasher(seed),
            timers: BTreeMap::new(),
            counter: 0,
            producers: (0, 0),
            settings,
        }
    }

    // ---- Starting: the state after the last segment, then the journal, group by group.

    pub fn restore(&mut self, snapshot: &Snapshot, cursor: Cursor) -> Result<(), Malformed> {
        let mut r = Reader::new(&snapshot.changes);
        while r.left() > 0 {
            self.apply(&Change::read(&mut r)?);
        }
        for row in &snapshot.table {
            let p = self.part(row.slot).ok_or(Malformed)?;
            (p.start, p.end, p.durable, p.bytes, p.max_time) = (row.start, row.end, row.end, row.bytes, row.max_time);
        }
        self.log.cursor = cursor;
        (self.log.settled, self.log.first) = (cursor.seq, cursor.seq + 1);
        Ok(())
    }

    /// The whole state, written as the changes that lead to it.
    fn snapshot(&mut self) -> Snapshot {
        let mut w = Writer::default();
        let old = self.now.wall - FORGET;
        Change::Slots { next: self.parts.len() as u32 }.write(&mut w);
        Change::Producers { next: self.producers.1 }.write(&mut w);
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
        for (slot, p) in self.parts.iter_mut().enumerate().filter_map(|(i, p)| Some((i as u32, p.as_deref_mut()?))) {
            table.push(Row::new(slot, p.start, p.end, p.bytes, p.max_time));
            p.producers.retain(|_, x| x.time > old);
            for (id, x) in &p.producers {
                Change::Producer {
                    slot,
                    id: *id,
                    epoch: x.epoch,
                    time: x.time,
                    batches: x.batches.iter().copied().collect(),
                }
                .write(&mut w);
            }
        }
        Snapshot { table, changes: w.buf }
    }

    pub fn cursor(&self) -> Cursor {
        self.log.cursor
    }

    /// Takes over a group that an earlier run of the server wrote.
    pub fn replay(&mut self, group: Arc<Buf>, after: Cursor) -> Result<(), Malformed> {
        for (e, at) in journal::entries(&group) {
            let payload = &group[at as usize..(at + e.len) as usize];
            match e.kind {
                BATCH => {
                    let batch = Batch::read(payload).ok_or(Malformed)?;
                    if let Some(p) = self.part(e.slot) {
                        p.took(&batch, journal::time(&group));
                    }
                }
                _ => self.apply(&Change::read(&mut Reader::new(payload))?),
            }
            self.log.added += 1;
        }
        (self.log.closed, self.log.durable) = (self.log.added, self.log.added);
        self.log.ring.take(after.seq, after.pos - group.len() as u64, group.len() as u64);
        self.log.cursor = after;
        self.log.fresh += group.len() as u64;
        self.index(after.seq, group);
        Ok(())
    }

    /// Everything is read back.
    pub fn ready(&mut self, now: Now) {
        self.now = now;
        // Which ids of the last block were given out is not known, so the whole block is skipped.
        self.producers.0 = self.producers.1;
        self.timer(self.settings.check, Timer::Check);
    }

    // ---- Running.

    pub fn handle(&mut self, now: Now, event: Event, out: &mut Out) {
        self.now = now;
        match event {
            Event::Call(call) => self.call(call, out),
            Event::Written { seq, group } => self.written(seq, group, out),
            Event::Settled { seq } => {
                self.log.ring.release(seq);
                (self.log.settled, self.log.settling) = (seq, false);
                self.evict();
            }
            Event::Expired(starts) => {
                for (slot, offset) in starts {
                    if self.part(slot).is_some_and(|p| p.start < offset && offset <= p.durable) {
                        self.change(&Change::Start { slot, offset });
                    }
                }
            }
        }
    }

    /// Ends a round of events: whatever waited for its time happens, and the next writes start.
    pub fn finish(&mut self, now: Now, out: &mut Out) {
        self.now = now;
        while let Some(e) = self.timers.first_entry() {
            if e.key().0 > now.steady {
                break;
            }
            match e.remove() {
                Timer::Fetch(id) => self.end_wait(id, out),
                Timer::Check => self.check(out),
            }
        }
        if self.log.fence.is_none()
            && !self.log.settling
            && self.log.fresh + self.log.queued as u64 >= self.settings.segment
        {
            let snapshot = self.snapshot();
            // With nothing queued the last closed group is the end already.
            let cursor = (self.log.closed == self.log.added).then_some(self.log.cursor);
            self.log.fence = Some(Fence { last: self.log.added, snapshot, cursor });
            self.log.fresh = 0;
            self.pass_fence(out);
        }
        self.launch(out);
        while self.log.queued < self.settings.queue
            && let Some(call) = self.stalled.pop_front()
        {
            self.call(call, out);
            self.launch(out);
        }
    }

    /// When `finish` has to run again even if nothing happens.
    pub fn deadline(&self) -> Option<i64> {
        self.timers.first_key_value().map(|t| t.0.0)
    }

    /// More than half of the journal is in use.
    pub fn filling(&self) -> bool {
        self.log.ring.used > self.settings.ring / 2
    }

    fn timer(&mut self, after: i64, timer: Timer) {
        self.counter += 1;
        self.timers.insert((self.now.steady + after, self.counter), timer);
    }

    fn call(&mut self, call: Call, out: &mut Out) {
        match call.request.body() {
            Body::Produce(_) if self.log.queued >= self.settings.queue || !self.stalled.is_empty() => {
                self.stalled.push_back(call)
            }
            Body::Produce(r) => self.produce(&call, r, out),
            Body::Fetch(_) => self.fetch(call, out),
            Body::ListOffsets(r) => self.list_offsets(&call, r, out),
            Body::Metadata(r) => self.metadata(&call, r, out),
            Body::ApiVersions(_) => {
                let answer = answer(&call, &api_versions(0));
                self.send(call.from, answer, out)
            }
            Body::FindCoordinator(r) => self.find_coordinator(&call, r, out),
            Body::DescribeCluster(_) => self.describe_cluster(&call, out),
            Body::CreateTopics(r) => self.create_topics(&call, r, out),
            Body::DeleteTopics(r) => self.delete_topics(&call, r, out),
            Body::InitProducerId(r) => self.init_producer(&call, r, out),
            _ => self.send(call.from, Answer::Close, out),
        }
    }

    /// Answers once everything the answer is based on is on disk.
    fn send(&mut self, to: Address, answer: Answer, out: &mut Out) {
        let reply = Reply { to, answer };
        if self.log.durable == self.log.added {
            out.replies.push(reply);
        } else {
            self.held.push_back((self.log.added, Held::Reply(reply)));
        }
    }

    /// Looks for records that are older than their topic allows.
    fn check(&mut self, out: &mut Out) {
        self.timer(self.settings.check, Timer::Check);
        let (mut checks, mut gone, mut starts) = (Vec::new(), Vec::new(), Map::with_hasher(Seed(self.settings.seed)));
        for t in self.topics.sorted().into_iter().filter(|t| t.limits.delete) {
            let time = if t.limits.retention_ms < 0 { i64::MIN } else { self.now.wall - t.limits.retention_ms };
            for slot in &t.slots {
                let Some(p) = self.parts[*slot as usize].as_deref() else { continue };
                let bytes = if t.limits.retention_bytes < 0 { -1 } else { p.bytes - t.limits.retention_bytes };
                if p.recent.front().map_or(p.durable, |s| s.base) > p.start {
                    checks.push((*slot, time, bytes));
                } else if let Some(end) =
                    p.recent.iter().take_while(|s| s.max_time < time).last().map(|s| s.end).filter(|e| *e > p.start)
                {
                    // Everything it has is still in memory.
                    gone.push((*slot, end));
                }
            }
        }
        for (slot, offset) in gone {
            self.change(&Change::Start { slot, offset });
        }
        starts.extend(self.parts.iter().enumerate().filter_map(|(i, p)| Some((i as u32, p.as_deref()?.start))));
        // A segment may only go when a start of the server would find the same offsets, so this waits for the journal too.
        let clean = Clean { checks, starts, known: self.parts.len() as u32 };
        if self.log.durable == self.log.added {
            out.clean = Some(clean)
        } else {
            self.held.push_back((self.log.added, Held::Clean(clean)))
        }
    }

    // ---- Changing the state.

    fn push(&mut self, entry: Entry, payload: Bytes) {
        self.log.queued += entry.len as usize;
        self.log.queue.push_back((entry, payload));
        self.log.added += 1;
    }

    /// Writes a change to the journal and applies it.
    fn change(&mut self, change: &Change<'_>) {
        let mut w = Writer::default();
        change.write(&mut w);
        self.push(
            Entry { kind: CHANGE, slot: 0, base: 0, len: w.buf.len() as u32, crc: crc32c::crc32c(&w.buf) },
            w.buf.into(),
        );
        self.apply(change);
    }

    /// The only place where a change takes effect, now and after a start.
    fn apply(&mut self, change: &Change<'_>) {
        match change {
            Change::NewTopic { id, name, first, count, configs } => {
                let own = configs.iter().map(|c| (c.0.to_string(), c.1.to_string())).collect();
                self.topics.add(*id, name, own);
                self.add_parts(*id, *first, *count);
            }
            Change::MorePartitions { id, first, count } => self.add_parts(*id, *first, *count),
            Change::NoTopic { id } => {
                for slot in self.topics.remove(*id) {
                    self.parts[slot as usize] = None;
                }
            }
            Change::Configs { id, configs } => {
                self.topics.configure(*id, configs.iter().map(|c| (c.0.to_string(), c.1.to_string())).collect());
            }
            Change::Start { slot, offset } => {
                if let Some(p) = self.part(*slot) {
                    p.start = p.start.max(*offset);
                }
            }
            Change::Producers { next } => self.producers.1 = *next,
            Change::Slots { next } => self.parts.resize_with(self.parts.len().max(*next as usize), || None),
            Change::Producer { slot, id, epoch, time, batches } => {
                if let Some(p) = self.part(*slot) {
                    p.producers.insert(
                        *id,
                        Producer { epoch: *epoch, time: *time, batches: batches.iter().copied().collect() },
                    );
                }
            }
            _ => {}
        }
    }

    fn part(&mut self, slot: u32) -> Option<&mut Part> {
        self.parts.get_mut(slot as usize)?.as_deref_mut()
    }

    fn add_parts(&mut self, id: Uuid, first: u32, count: u32) {
        let end = (first + count) as usize;
        if self.parts.len() < end {
            self.parts.resize_with(end, || None);
        }
        for slot in first..first + count {
            if self.topics.grow(id, slot) {
                self.parts[slot as usize] = Some(Box::new(Part::new()));
            }
        }
    }

    // ---- Group commit.

    /// Starts writes while there is something to write, a free place among the flights, and room in the ring.
    ///
    /// There is no waiting time to set: whatever arrives while all flights are on their way goes out together in the next one.
    fn launch(&mut self, out: &mut Out) {
        while !self.log.queue.is_empty() && self.log.flights.len() < self.settings.flights {
            let (mut count, mut bytes) = (0, 0);
            for (e, _) in &self.log.queue {
                let full = bytes + e.len as usize > self.settings.write;
                if count > 0
                    && (full || self.log.fence.as_ref().is_some_and(|f| f.last == self.log.closed + count as u64))
                {
                    break;
                }
                count += 1;
                bytes += e.len as usize;
            }
            let len = journal::length(count, bytes) as u64;
            let urgent = self.log.fence.as_ref().is_some_and(|f| f.cursor.is_none());
            let most = if urgent { self.settings.ring } else { self.settings.ring - self.settings.reserve() };
            let Some(pos) = self.log.ring.room(self.log.cursor.pos, len).filter(|_| self.log.ring.used + len <= most)
            else {
                return;
            };
            let group = self.log.queue.drain(..count).collect();
            let run = self.settings.seed as u32;
            let (job, cursor) = journal::close(self.log.cursor, pos, run, self.now.wall, group);
            self.log.ring.take(job.seq, pos, len);
            self.log.queued -= bytes;
            self.log.closed += count as u64;
            self.log.cursor = cursor;
            self.log.fresh += len;
            if let Some(f) = self.log.fence.as_mut().filter(|f| f.last == self.log.closed) {
                f.cursor = Some(cursor);
                self.log.fresh = 0;
            }
            self.log.flights.push_back((job.seq, self.log.closed, None));
            out.jobs.push(job);
        }
    }

    /// A write counts once every write before it is on disk too, so what survives a crash never has a hole.
    fn written(&mut self, seq: u64, group: Arc<Buf>, out: &mut Out) {
        if let Some(f) = self.log.flights.iter_mut().find(|f| f.0 == seq) {
            f.2 = Some(group);
        }
        while let Some((seq, last, Some(group))) = self.log.flights.front_mut().map(|f| (f.0, f.1, f.2.take())) {
            self.log.flights.pop_front();
            self.log.durable = last;
            for id in self.index(seq, group) {
                self.end_wait(id, out);
            }
        }
        while self.held.front().is_some_and(|h| h.0 <= self.log.durable) {
            match self.held.pop_front().unwrap().1 {
                Held::Reply(r) => out.replies.push(r),
                Held::Clean(c) => out.clean = Some(c),
            }
        }
        self.pass_fence(out);
        self.evict();
    }

    /// Once everything up to a snapshot is on disk, those groups can move to a segment.
    fn pass_fence(&mut self, out: &mut Out) {
        let Some(cursor) = self.log.fence.as_ref().filter(|f| f.last <= self.log.durable).and_then(|f| f.cursor) else {
            return;
        };
        let snapshot = self.log.fence.take().unwrap().snapshot;
        let from = (self.log.settled + 1).saturating_sub(self.log.first) as usize;
        let to = (cursor.seq + 1 - self.log.first) as usize;
        out.settle = Some(Settle { groups: self.log.memory.range(from..to).cloned().collect(), snapshot, cursor });
        self.log.settling = true;
    }

    /// Lets go of the oldest groups in memory once they are in a segment.
    fn evict(&mut self) {
        while self.log.cached > self.settings.cache && self.log.first <= self.log.settled {
            let Some(group) = self.log.memory.pop_front() else { return };
            for (e, _) in journal::entries(&group).filter(|(e, _)| e.kind == BATCH) {
                if let Some(p) = self.parts.get_mut(e.slot as usize).and_then(|p| p.as_deref_mut())
                    && p.recent.front().is_some_and(|s| s.group == self.log.first)
                {
                    p.recent.pop_front();
                }
            }
            self.log.cached -= group.len() as u64;
            self.log.first += 1;
        }
    }

    /// Makes the records of a group on disk visible. Returns the fetches that now have enough.
    fn index(&mut self, seq: u64, group: Arc<Buf>) -> Vec<u64> {
        let mut ready = Vec::new();
        for (e, at) in journal::entries(&group).filter(|(e, _)| e.kind == BATCH) {
            let Some(p) = self.parts.get_mut(e.slot as usize).and_then(|p| p.as_deref_mut()) else { continue };
            let Some(batch) = Batch::read(&group[at as usize..]) else { continue };
            p.recent.push_back(Span {
                base: batch.base,
                end: batch.end(),
                group: seq,
                at,
                len: e.len,
                max_time: batch.max_time,
            });
            p.durable = batch.end();
            for id in &p.waiting {
                if let Some(w) = self.waits.get_mut(id) {
                    let before = w.have;
                    w.have += e.len as usize;
                    if before < w.need && w.have >= w.need {
                        ready.push(*id);
                    }
                }
            }
        }
        if self.log.memory.is_empty() {
            self.log.first = seq;
        }
        self.log.cached += group.len() as u64;
        self.log.memory.push_back(group);
        ready
    }
}

fn answer<'a, M: Message<'a>>(call: &Call, message: &M) -> Answer {
    Answer::Bytes(respond(message, call.request.version, call.request.correlation).buf)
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
