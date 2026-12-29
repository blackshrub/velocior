//! The core: every decision the server makes.
//!
//! Events go in, actions come out. The core never touches a socket, a file or a clock, and one thread at a time runs it. That makes it quick,
//! because nothing in it waits for a lock, and it makes it testable: the same events always lead to the same result.
pub mod access;
mod change;
pub mod configs;
mod data;
mod decisions;
pub mod directory;
pub mod group_settings;
pub mod groups;
mod limits;
pub mod look;
#[allow(dead_code, reason = "the server does not answer the new heartbeat yet")]
mod members;
pub mod pass;
mod positions;
mod producers;
pub mod quota;
mod rules;
pub(crate) mod stable;
mod topics;
pub mod transactions;

pub use crate::turns::Share;
use crate::{
    aborted::Aborted,
    archive::{Archive, Gone, Merge, Orders, Row, Snapshot, Want},
    buf::Bytes,
    front::Front,
    hash::{Map, Random, Seed},
    journal::{self, BATCH, CHANGE, End, Entry, Hand, Journal, Kept, Shape, Space},
    protocol::{
        batch::Batch,
        error::Error,
        messages::*,
        request::{Body, Request, answered, respond},
        wire::{Malformed, Message, Reader, Uuid, Writer},
    },
    slice::Slice,
    turns::Turns,
};
use change::Change;
pub use data::Fetched;
use directory::Directory;
pub use groups::Listed;
use look::{Look, Seen, Traffic};
use pass::{Pass, User};
use producers::{Producer, Producers};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io,
    ops::Range,
    sync::{
        Arc,
        atomic::{
            AtomicI64, AtomicUsize,
            Ordering::{Relaxed, SeqCst},
        },
    },
};
pub use topics::allowed;
use topics::{Part, Span, Topics};
use transactions::{Open, Transactions};

/// The work that comes with every call and every timer, in the steps of `Settings::slice`.
const EVENT: u64 = 4;

/// Records that may not wait for long are looked at this often at most, in milliseconds.
const LATE: i64 = 10_000;

/// While the disk has little space, everything that can go is looked for again after so many milliseconds.
const LOOK: i64 = 5000;

#[derive(Clone)]
pub struct Settings {
    /// What stands in place of a transaction in requests that place batches. Nobody outside of this process knows it. While there is one, nobody
    /// else can store records.
    pub follower: Option<String>,
    pub node: i32,
    /// Which cluster this is, see `server::identity`.
    pub cluster: Uuid,
    /// The address clients are told to use. Without it they get the one they already reached the server at.
    pub advertised: Option<(String, i32)>,
    /// Random, and another one for each start. Whoever sees many ids may find out the first one. Nobody may ever learn the second.
    pub seed: u64,
    pub run: u64,
    /// A record is on disk before it is confirmed. Otherwise it is on its way there, as with Kafka, and a power cut takes back the last moments.
    pub durable: bool,
    /// Bytes in one chunk of the journal, and how many chunks may wait to become segments. Then producers wait too.
    pub chunk: u64,
    pub chunks: u64,
    /// See `journal::Shape`.
    pub flights: usize,
    pub flying: u64,
    pub write: usize,
    pub span: u64,
    pub cache: u64,
    /// Bytes of memory for what went directly to the disk, for consumers that are a little behind. The system may take it back at any time.
    pub recent: u64,
    /// Batches of a partition that lie next to each other are a long piece from this many bytes on. Finding a piece costs a disk about as much
    /// time as reading this many bytes.
    pub long: usize,
    /// The load is heavy from so many bytes a second on. See `journal::Shape`.
    pub heavy: u64,
    /// While more than this is queued for the journal, batches wait outside, and those who sent them take turns.
    pub queue: usize,
    /// The turns of connections that send batches, if those are confirmed before the disk has them.
    pub turns: Share,
    /// While more than this waits for its write or is being written, no such turn begins.
    pub few: usize,
    pub group_config: directory::Configs,
    pub auto_create: bool,
    pub partitions: u32,
    /// The server holds at most this many partitions.
    pub most_partitions: u32,
    /// The server remembers so many producers that number their batches. One counts for each partition it writes to.
    pub most_producers: usize,
    /// How often old records are looked for, in milliseconds.
    pub check: i64,
    /// All topics together may take so much of the disk. Then the oldest records go, except those of topics without any limit.
    pub most: Option<u64>,
    /// The users who may do everything. If there are any, all others may do only what a rule allows.
    pub admins: Vec<String>,
    /// What no rule is about is open to everybody, as with `allow.everyone.if.no.acl.found` of Kafka.
    pub open: bool,
    /// How much work is done in one go, in steps of about a quarter of a microsecond. After that the results go out and new events come in.
    pub slice: u64,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            node: 1,
            cluster: Uuid::ZERO,
            follower: None,
            advertised: None,
            seed: 1,
            run: 1,
            durable: true,
            chunk: 64 << 20,
            chunks: 4,
            flights: 4,
            flying: 32 << 20,
            write: 1 << 20,
            span: 8 << 20,
            cache: 64 << 20,
            recent: 256 << 20,
            long: 32 << 10,
            heavy: 60_000_000,
            queue: 2 << 20,
            // A connection has a few batches on their way at a time, five with most clients. The first five of a turn have waited for it, and the
            // others are done at once. So more than half of all batches do not wait, also when groups get their room in steps, see `server::STEPS`.
            turns: Share { cost: 16_000, pieces: 400, keep: 4 },
            few: 256 << 10,
            group_config: Vec::new(),
            auto_create: true,
            partitions: 1,
            most_partitions: 200_000,
            most_producers: 200_000,
            check: 300_000,
            most: None,
            admins: Vec::new(),
            open: false,
            slice: 4000,
        }
    }
}

impl Settings {
    /// Whether there are rules about who may do what.
    pub fn guarded(&self) -> bool {
        !self.admins.is_empty()
    }

    /// The largest batch: it has to fit into a chunk.
    pub fn batch(&self) -> usize {
        self.shape().chunk as usize - journal::length(1, 0)
    }

    /// For everything that hashes what comes from outside. Whoever knew it could choose names that make the server slow.
    pub fn hashes(&self) -> Seed {
        Seed(Random(!self.run).draw())
    }

    pub fn shape(&self) -> Shape {
        let shape = Shape {
            durable: self.durable,
            chunk: self.chunk,
            turn: self.chunk / 16 * 15,
            segment: 0,
            chunks: self.chunks,
            flights: self.flights,
            flying: self.flying,
            write: self.write,
            span: self.span,
            // What goes to the disk directly stays in the memory for recent records anyway, if there is any.
            cache: if self.recent > 0 { self.cache / 4 } else { self.cache },
            recent: self.recent,
            long: self.long as u64,
            heavy: self.heavy,
            queue: self.queue as u64,
            cells: 1,
        };
        if self.durable {
            return shape;
        }
        // Without that, the files of the journal are memory that goes round and round. The smaller each one is, the sooner it is free again. So it
        // is when less of the journal stays there for consumers: they find the rest in the segments.
        Shape {
            chunk: self.chunk / 2,
            turn: self.chunk / 16,
            segment: self.chunk / 2,
            chunks: self.chunks * 64,
            cache: self.cache / 8,
            // The system has everything in its own memory already.
            recent: 0,
            span: u64::MAX,
            ..shape
        }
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
    /// Where the client runs. Everybody there shares one place in the order of who comes next.
    pub host: u64,
    pub order: u64,
    pub piece: u32,
}

/// The two ends of a connection.
#[derive(Debug)]
pub struct Peer {
    /// The address of the client, and the one it reached the server at.
    address: String,
    pub reached_at: (String, i32),
    /// Its connection is encrypted.
    pub secure: bool,
    /// Who has signed in. Stays empty if nobody has to.
    pub user: std::sync::OnceLock<User>,
    /// When the connection ended. From then on nobody waits for answers.
    end: AtomicI64,
    /// So many bytes of records it gets with one answer at most.
    pub most: AtomicUsize,
    /// What the core has worked for it, until somebody counts that.
    pub steps: AtomicUsize,
}

impl Peer {
    pub fn new(address: String, reached_at: (String, i32)) -> Peer {
        let (end, most) = (AtomicI64::new(i64::MAX), AtomicUsize::new(usize::MAX));
        Peer { address, reached_at, secure: false, user: Default::default(), end, most, steps: Default::default() }
    }

    /// The connection has ended. Has to be known here before the core hears of it.
    pub fn hang_up(&self, now: Now) {
        self.end.store(now.steady, SeqCst);
    }

    pub fn is_gone(&self) -> bool {
        self.end.load(SeqCst) < i64::MAX
    }

    /// The name of the user in a limit. The part of this server that copies from another one has none, because nobody limits that.
    pub fn account(&self) -> Option<&str> {
        match self.user.get() {
            None => Some("ANONYMOUS"),
            Some(user) => user.name.strip_prefix("User:"),
        }
    }

    /// The last moment until now at which somebody was there.
    fn last_seen(&self, now: i64) -> i64 {
        self.end.load(SeqCst).min(now)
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

/// One batch for a partition.
pub struct Append {
    pub to: Address,
    pub slot: u64,
    /// The server sets the time of its records.
    pub stamp: bool,
    /// How long older records with the same keys may stay at most, `i64::MAX` if nobody says.
    pub lag: i64,
    /// The batch goes to the offsets it carries. Only for the copy of another server.
    pub placed: bool,
    /// For a batch of a transaction: the name of its producer, and whether this adds the partition to it.
    pub name: Option<Arc<str>>,
    pub adds: bool,
    pub batch: Batch,
    /// Nobody else has these bytes, so what the server decides about the batch is written right there.
    pub bytes: Bytes,
}

/// What a request needs the core for.
pub enum Ask {
    /// Everything.
    Call(Box<Call>),
    /// To find offsets by time. Each has the place of the partition in the request, its slot, and the time. Whether only what is committed counts.
    Find(Vec<(u32, u64, i64)>, bool),
    /// To delete all records before an offset, although they are not old yet. Place, slot and offset.
    Cut(Vec<(u32, u64, i64)>),
    /// To create topics, because somebody asked for them.
    Make(Vec<Box<str>>, u32),
    /// The first group names, or more between the last name seen and the last one at the start.
    ListGroups(Option<(Arc<str>, Arc<str>)>),
    /// To tell what there is, for the metrics.
    Look(Look),
}

/// Nearly all events are batches, so to put these somewhere else would only cost time.
#[allow(clippy::large_enum_variant)]
pub enum Event {
    Append(Append),
    Ask(Address, Ask),
    /// A connection has ended.
    Gone(u64),
    /// A journal write is done.
    Written(Arc<Kept>),
    /// The settler wants to know the state after this chunk. No change can get into it any more.
    End(u64),
    /// Records before these offsets are too old. True if the next check comes as soon as they are gone.
    Expired(Vec<(u64, i64)>, bool),
    /// Records before these offsets were compacted.
    Compacted(Vec<(u64, i64)>),
    /// What was aborted and is in no file any more, for each partition.
    Left(Vec<(u64, Aborted)>),
    /// The disk has more or less space than before, see `Signs`.
    Space,
}

type Outside = dyn FnOnce(&Archive) -> io::Result<Answer> + Send;

pub enum Answer {
    Bytes(Vec<u8>),
    /// To write it down takes time, so that happens outside too.
    Later(Box<dyn FnOnce() -> Vec<u8> + Send>),
    /// It takes so long that nobody else should have to wait for it, or it needs old records.
    Outside(Box<Outside>),
    Fetched(Box<Fetched>),
    /// The producer asked for no answer.
    Nothing,
    /// The connection has to end.
    Close,
    /// These are parts of an answer, and the front knows the rest: about a batch, about what `Ask::Find` and `Ask::Cut` say, and how many topics
    /// were looked at.
    Stored(Result<Stored, Error>),
    Found(Vec<(u32, Result<Found, Error>)>),
    Cut(Vec<(u32, Result<i64, Error>)>),
    Made(usize),
    Listed(Vec<Listed>, Option<(Arc<str>, Arc<str>)>),
    /// About what `Ask::Look` says.
    Seen(Seen),
    /// The client has to wait for so many milliseconds until it changes more partitions.
    Wait(u64, Box<Answer>),
}

/// A batch is stored: its first offset, the time of its records if the server set it, and the first offset the partition still has.
#[derive(Debug, Clone, Copy)]
pub struct Stored {
    pub base: i64,
    pub time: i64,
    pub start: i64,
}

pub struct Found {
    /// An offset and its time, as far as the records in memory tell.
    pub at: Option<(i64, i64)>,
    /// An offset from here on is none for whoever asked.
    pub end: i64,
    /// Where a better answer can be. Whoever looks there may have to wait for the disk.
    pub rest: Option<Rest>,
}

/// A search by time that is not over yet.
pub struct Rest {
    pub slot: u64,
    /// The first offset that can be read, and the time to look for.
    pub start: i64,
    pub time: i64,
    /// The batches that decide it, if one of them is only in its file.
    pub near: Vec<Slice>,
    /// Older records are in segments.
    pub older: bool,
}

impl Answer {
    /// The bytes to send. None if there is nothing to say.
    pub fn bytes(self) -> Option<Vec<u8>> {
        match self {
            Answer::Bytes(b) => Some(b),
            Answer::Later(f) => Some(f()),
            Answer::Fetched(f) => Some(f.bytes()),
            _ => None,
        }
    }

    /// Does what takes a while.
    pub fn outside(self, archive: &Archive) -> io::Result<Answer> {
        Ok(match self {
            Answer::Outside(f) => f(archive)?,
            Answer::Fetched(mut f) => {
                f.fill(archive)?;
                Answer::Fetched(f)
            }
            other => other,
        })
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
    pub slow: Vec<Reply>,
    pub clean: Option<Clean>,
    /// Memory that is not needed any more. To give it back takes time, so that happens outside too.
    pub freed: Vec<Slice>,
}

// Keep the usual plan as one vector. Only topics with versioned keys need a choice of order.
enum Compaction {
    Offsets(Vec<Want>),
    Ordered(Box<(Vec<Want>, Orders)>),
}

/// Work for the archive: which partitions to check for old records, and where the records of every partition begin.
pub struct Clean {
    /// Slot, and the time and the number of bytes before which records may go.
    checks: Vec<(u64, i64, i64)>,
    starts: Map<u64, i64>,
    reserved: Vec<Range<u64>>,
    /// See `Settings::most`, and the slots whose records stay nevertheless, in order.
    most: Option<(u64, Vec<u64>)>,
    /// What was aborted and has to go from the files.
    gone: Gone,
    /// The partitions of compacted topics, in order, and what time it is.
    compact: Compaction,
    now: i64,
    /// Slots from here on did not exist when this was put together.
    known: u64,
}

impl Clean {
    /// Where the records of a partition begin. For one that was deleted, nothing is left to begin.
    fn start(&self, slot: u64) -> i64 {
        if slot >= self.known {
            return 0;
        }
        self.starts.get(&slot).copied().unwrap_or_else(|| {
            let i = self.reserved.partition_point(|r| r.end <= slot);
            if self.reserved.get(i).is_some_and(|r| r.start <= slot) { 0 } else { i64::MAX }
        })
    }

    /// Removes the segments nobody needs, and finds out which records are too old: for each slot, up to which offset. True if there are too many
    /// of all topics together, so that this has to go on as soon as those are gone.
    pub fn run(&self, archive: &Archive) -> io::Result<(Vec<(u64, i64)>, bool)> {
        archive.clean(&|slot| self.start(slot), self.known)?;
        let (last, stays) = match &self.most {
            Some((most, stays)) => (archive.beyond(*most, stays)?, &stays[..]),
            None => (None, &[][..]),
        };
        let mut again = false;
        let end = |&(slot, time, bytes)| {
            let mut end = archive.expired(slot, time, bytes)?;
            if let Some(id) = last.filter(|_| stays.binary_search(&slot).is_err()) {
                end = end.max(archive.end(id, slot)?);
                again |= end > self.start(slot);
            }
            Ok((slot, end))
        };
        Ok((self.checks.iter().map(end).collect::<io::Result<_>>()?, again))
    }

    /// Merges a few segments, or compacts some records if no segments are worth it.
    pub fn merge(&mut self, archive: &Archive) -> io::Result<Merge> {
        // Whoever waits for the disk already comes first.
        if !archive.compacts() {
            let mut gone = std::mem::take(&mut self.gone);
            let merged = archive.merge(&|slot| self.start(slot), &mut gone);
            self.gone = gone;
            if !matches!(merged, Ok(Merge::Nothing)) {
                return merged;
            }
        }
        let start = |slot| self.start(slot);
        let done = match &self.compact {
            Compaction::Offsets(wants) => archive.compact_by(wants, &Orders::default(), self.now, &start, &self.gone),
            Compaction::Ordered(plan) => archive.compact_by(&plan.0, &plan.1, self.now, &start, &self.gone),
        }?;
        if done == Merge::Done {
            // The segments may not need these records any more.
            archive.clean(&start, self.known)?;
        }
        Ok(done)
    }
}

/// What waits until the journal has reached some entry.
enum Held {
    Reply(Reply),
    Clean(Clean),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Timer {
    Fetch(u64),
    Check,
    /// The disk had little space the last time.
    Space,
    /// Something can go now that was needed before.
    Clean,
    /// A transaction is out of time.
    Overdue,
    /// Some records have waited nearly as long as they may until their topic is compacted.
    Late,
    /// A group that everybody has to join, or where a member decides.
    Joining(Arc<str>),
    Assigning(Arc<str>),
    /// A group and a member that may have fallen silent, or that got an id and may not come back with it.
    Session(Arc<str>, Arc<str>),
    Invited(Arc<str>, Arc<str>),
    /// A group in which the server shares out the partitions. Somebody in it may have fallen silent.
    Silent(Arc<str>),
}

/// When a timer goes off, and a number of its own. Whoever does not need it any more takes it back, so that none is left behind.
type At = (i64, u64);

/// The changes of the core in the journal.
#[derive(Default)]
struct Log {
    /// Counts changes: ever made, and on disk with everything before them.
    added: u64,
    durable: u64,
    /// The moment of the next change: how many records and other changes came before it, over all partitions and all runs.
    moment: u64,
    /// What is on disk although something before it is not: the first number, the group, and which changes of the group are left.
    early: BTreeMap<u64, (Arc<Kept>, Range<u32>)>,
    /// The chunk of the last change.
    chunk: u64,
    /// The batches in memory, by the group that they came with, and their partitions.
    recent: VecDeque<(u64, u64)>,
}

pub struct Core {
    settings: Arc<Settings>,
    /// Where changes go. It belongs to whoever runs the core at the moment.
    hand: Hand,
    now: Now,
    random: Random,
    topics: Topics,
    /// The regular expressions that members of all groups subscribe with.
    patterns: groups::patterns::Patterns,
    /// What the others know about topics.
    pub directory: Arc<Directory>,
    /// By slot. A slot is one partition, for as long as the data directory exists, and the next one gets this number.
    parts: Map<u64, Box<Part>>,
    slots: u64,
    producers: Producers,
    transactions: Transactions,
    /// Transactions that ended, by the entry in the journal that says so. Nobody may see that before it is on the disk. The first one can have fewer
    /// partitions than it had, see `show_decided`.
    decided: VecDeque<(u64, Open, bool)>,
    /// When the next one is out of time. This timer can be too early, but never too late.
    overdue: Option<At>,
    groups: Map<Arc<str>, groups::Group>,
    /// Positions of the migration itself, outside the namespace of client groups.
    followed: groups::Group,
    /// Their names in order, so that a look at all of them can go on where it stopped.
    names: BTreeSet<Arc<str>>,
    /// The entry in the journal that last removed a group.
    groups_gone: u64,
    /// Who may do what.
    group_settings: group_settings::Book,
    rules: rules::Book,
    /// How much clients may send and read.
    limits: limits::Book,
    log: Log,
    /// Answers that wait until the journal has reached an entry. The second number keeps those for the same entry in order.
    held: BTreeMap<(u64, u64), Held>,
    /// The same for batches. Their entries only grow, so this needs no sorting.
    stored: VecDeque<(u64, Address, Stored)>,
    /// What waits for its turn: batches, which also wait while too much is on its way to the disk, and all others.
    records: Turns<Append>,
    others: Turns<(Address, Ask)>,
    /// The work done in this round, and whether there is more to do at once.
    spent: u64,
    busy: bool,
    /// Partitions with records that are too old, and from where on they are not.
    old: VecDeque<(u64, i64)>,
    /// Whether segments may have become useless since the last look at them.
    loose: bool,
    /// When records are looked at that may not wait any longer, and how soon again after that. Whether some of them can still be in the last chunk.
    late: Option<At>,
    later: i64,
    open: bool,
    /// How much space there is on the disk, whether `Timer::Space` runs, and whether batches are refused.
    space: Space,
    watched: bool,
    refuses: bool,
    /// The next check does not wait for its time. And the chunk at the last one.
    again: bool,
    checked: u64,
    waits: Map<u64, data::Wait>,
    /// The fetch that waits, by connection. There is one at most.
    fetching: Map<u64, u64>,
    timers: BTreeMap<At, Timer>,
    counter: u64,
    /// The next producer id, and the end of this run of numbers. See `producer_id`.
    ids: (i64, i64),
    traffic: Traffic,
}

impl Core {
    pub fn new(settings: Settings, journal: Arc<Journal>) -> Core {
        let seed = settings.hashes();
        Core {
            now: Now::default(),
            random: Random(settings.seed),
            topics: Topics::new(seed),
            patterns: Default::default(),
            directory: Arc::new(Directory::new(seed)),
            parts: Map::with_hasher(seed),
            slots: 0,
            producers: Producers::new(seed, settings.most_producers),
            transactions: Transactions::new(seed, settings.most_producers),
            decided: VecDeque::new(),
            overdue: None,
            groups: Map::with_hasher(seed),
            followed: Default::default(),
            names: BTreeSet::new(),
            groups_gone: 0,
            group_settings: group_settings::Book::new(&settings.group_config),
            rules: Default::default(),
            limits: Default::default(),
            log: Log::default(),
            hand: Hand::new(journal),
            held: BTreeMap::new(),
            stored: VecDeque::new(),
            records: Turns::with(seed, if settings.durable { Share::short(settings.slice) } else { settings.turns }),
            others: Turns::new(seed, 0),
            spent: 0,
            busy: false,
            old: VecDeque::new(),
            loose: false,
            late: None,
            later: i64::MAX,
            open: false,
            space: Space::Enough,
            watched: false,
            refuses: false,
            again: false,
            checked: 0,
            waits: Map::with_hasher(seed),
            fetching: Map::with_hasher(seed),
            timers: BTreeMap::new(),
            counter: 0,
            ids: (0, 0),
            traffic: Traffic::default(),
            settings: Arc::new(settings),
        }
    }

    /// The part of the server that one thread has for itself. It asks the core questions that are at most `piece` work.
    pub fn front(&self, piece: usize) -> Front {
        Front::new(self.settings.clone(), self.directory.clone(), piece)
    }

    // ---- Starting: the state after the last segment, then the journal, group by group.

    pub fn restore(&mut self, snapshot: &Snapshot) -> Result<(), Malformed> {
        let mut r = Reader::new(&snapshot.changes);
        while r.left() > 0 {
            self.apply(&Change::read(&mut r)?)?;
        }
        for row in &snapshot.table {
            // Older snapshots have a row even for partitions that never received a batch.
            if row.end == 0 && row.start == 0 && row.bytes == 0 && row.max_time == -1 {
                self.topics.at(row.slot).ok_or(Malformed)?;
                continue;
            }
            let p = self.part_mut(row.slot).ok_or(Malformed)?;
            (p.start, p.end, p.durable, p.bytes, p.max_time) = (row.start, row.end, row.end, row.bytes, row.max_time);
            p.marks.cut(p.start);
            p.marks.settle(p.end);
        }
        self.log.moment = snapshot.moment;
        Ok(())
    }

    /// The whole state, written as the changes that lead to it.
    pub fn snapshot(&mut self) -> Snapshot {
        let mut w = Writer::default();
        let old = self.now.wall - self.group_settings.policy.producer_life;
        Change::Slots { next: self.slots }.write(&mut w);
        for (t, configs) in self.topics.sorted() {
            let configs = configs.iter().map(|c| (c.0.as_str(), c.1.as_str())).collect();
            let mut runs = t.runs();
            let (first, count) = runs.next().unwrap();
            Change::NewTopic { id: t.id, name: &t.name, first, count, configs }.write(&mut w);
            runs.for_each(|(first, count)| Change::MorePartitions { id: t.id, first, count }.write(&mut w));
        }
        let mut table: Vec<_> = self
            .parts
            .iter()
            .filter(|(_, p)| p.end > 0)
            .map(|(&slot, p)| Row { slot, start: p.start, end: p.end, bytes: p.bytes, max_time: p.max_time })
            .collect();
        table.sort_unstable_by_key(|r| r.slot);
        // Whoever has a transaction open is still there, however long it takes.
        let is_open = |p: &Producer| self.transactions.in_slot(p.id, p.slot).1.is_some();
        self.producers.keep(|p| {
            (p.time > old || is_open(p)) && (self.parts.contains_key(&p.slot) || self.topics.at(p.slot).is_some())
        });
        for p in self.producers.all() {
            Change::Producer { slot: p.slot, id: p.id, epoch: p.epoch, time: p.time, batches: p.batches().to_vec() }
                .write(&mut w);
        }
        self.write_transactions(&mut w);
        self.group_settings.write(&mut w, self.settings.node);
        self.write_groups(&mut w);
        self.rules.write(&mut w);
        self.limits.write(&mut w);
        let all = self.parts.iter_mut().map(|(slot, p)| (*slot, p.marks.settle(p.end)));
        let aborted = all.filter(|a| !a.1.is_empty()).collect();
        Snapshot { table, changes: w.buf, moment: self.log.moment, aborted }
    }

    /// Takes over one of the changes in a group that an earlier run of the server wrote.
    pub fn replay(&mut self, group: &Kept, i: u32) -> Result<(), Malformed> {
        let part @ (e, _, payload) = group.change(i);
        let batch = if e.kind == BATCH { Some(Batch::read(payload).ok_or(Malformed)?) } else { None };
        // Those of several cells do not come back in the order of their moments.
        self.log.moment = self.log.moment.max(e.moment.saturating_add(moments(batch.as_ref())));
        let Some(batch) = batch else {
            self.apply(&Change::read(&mut Reader::new(payload))?)?;
            return Ok(());
        };
        if let Some(p) = self.part_mut(e.slot) {
            p.took(&batch, group.time);
            self.producers.took(e.slot, &batch, group.time, &mut self.random);
            self.note(e.slot, &batch, group.time);
            self.show(group, part, &mut Vec::new());
        }
        Ok(())
    }

    /// The moment of the next change. Only tests need this.
    #[doc(hidden)]
    pub fn moment(&self) -> u64 {
        self.log.moment
    }

    /// The next run begins behind one that did not wait for the disk, so something that was confirmed can be missing here. The journal says that
    /// with the beginning of the run.
    pub fn doubt(&mut self) {
        self.transactions.apply(&Change::Doubt {});
    }

    /// Everything is read back.
    pub fn ready(&mut self, now: Now) {
        self.now = now;
        self.log.chunk = self.hand.journal.chunk();
        self.topics.publish(u64::MAX, &self.directory);
        self.rules.publish(u64::MAX, &self.directory);
        self.limits.publish(u64::MAX, &self.directory);
        self.group_settings.publish(u64::MAX, &self.directory);
        self.timer(self.settings.check, Timer::Check);
        self.wake_groups();
        self.transactions.wake(now.steady);
        self.watch_transactions();
        // What is there already becomes a segment by itself.
        if let Some(lag) = self.topics.sorted().iter().map(|t| t.0.limits.lag()).min() {
            self.hurry(lag);
            self.open = false;
        }
    }

    // ---- Running.

    /// Runs the core with somebody's group in hand.
    pub fn with(&mut self, hand: &mut Hand, run: impl FnOnce(&mut Core)) {
        std::mem::swap(&mut self.hand, hand);
        run(self);
        std::mem::swap(&mut self.hand, hand);
    }

    /// Too much waits for the disk, or there is no space for more.
    fn stuck(&self) -> bool {
        let (journal, s) = (&self.hand.journal, &self.settings);
        let goes_on = s.durable || self.records.goes_on();
        let full = journal.queued() >= s.queue || !goes_on && journal.unwritten() >= s.few;
        !self.refuses && (self.space == Space::Nothing || full)
    }

    pub fn handle(&mut self, now: Now, event: Event, out: &mut Out) {
        self.now = now;
        match event {
            Event::Append(a) => {
                if self.spent >= self.settings.slice || self.stuck() || !self.records.is_empty() {
                    self.records.push(a.to.host, a.to.connection, a)
                } else {
                    self.take_batch(a, out)
                }
            }
            Event::Ask(from, ask) => {
                if self.spent >= self.settings.slice || !self.others.is_empty() {
                    self.others.push(from.host, from.connection, (from, ask))
                } else {
                    self.ask(from, ask, out)
                }
            }
            Event::Gone(connection) => {
                // Nobody waits for it any more, but the requests behind it do.
                if let Some(w) = self.fetching.get(&connection).copied().and_then(|id| self.stop_waiting(id)) {
                    self.reply(w.call.from, Answer::Nothing, out);
                }
            }
            Event::Written(group) => self.written(group, out),
            Event::End(chunk) => {
                if chunk >= self.log.chunk {
                    self.end_chunks(chunk + 1);
                }
            }
            Event::Expired(starts, again) => {
                self.old.extend(starts);
                self.again |= again;
            }
            Event::Compacted(all) => {
                for (slot, offset) in all {
                    self.spent += 1;
                    if let Some(p) = self.parts.get_mut(&slot) {
                        p.clean = p.clean.max(offset);
                    }
                }
            }
            Event::Left(all) => {
                for (slot, gone) in all {
                    self.spent += gone.len() as u64;
                    if let Some(p) = self.parts.get_mut(&slot) {
                        p.marks.left(&gone, p.near());
                    }
                }
            }
            Event::Space => {
                // Two threads can have looked, so this only asks for the newest answer.
                let before = std::mem::replace(&mut self.space, self.hand.journal.signs.space());
                self.refuses &= self.space == Space::Nothing;
                if self.space > before {
                    self.check(out);
                }
                if self.space != Space::Enough && !std::mem::replace(&mut self.watched, true) {
                    self.timer(LOOK, Timer::Space);
                }
            }
        }
    }

    /// Segments can go now, and somebody may wait for their space. Whatever else comes soon goes with them.
    fn loosen(&mut self) {
        self.clean_within(if self.space == Space::Enough { 10_000 } else { 1000 });
    }

    fn clean_within(&mut self, time: i64) {
        if !std::mem::replace(&mut self.loose, true) {
            self.timer(time, Timer::Clean);
        }
    }

    /// So much earlier than a topic asks for it its records are looked at. Until then they have to be in a segment, and then the next look comes in
    /// time for those that were a little younger.
    fn ahead(&self, lag: i64) -> i64 {
        (lag / 2).min(2 * self.settings.check)
    }

    /// Records came whose topic says how long older ones with the same keys may stay. The last chunk would keep them until others have filled it, and
    /// maybe nobody writes any more.
    fn hurry(&mut self, lag: i64) {
        if lag == i64::MAX {
            return;
        }
        let after = (lag - self.ahead(lag)).max(LATE);
        (self.open, self.later) = (true, self.later.min(after));
        match self.late {
            Some(at) if at.0 <= self.now.steady + after => return,
            Some(at) => drop(self.timers.remove(&at)),
            None => {}
        }
        self.late = Some(self.timer(after, Timer::Late));
    }

    /// Everything that is there becomes a segment now, and soon somebody compacts it.
    fn too_late(&mut self) {
        let later = std::mem::replace(&mut self.later, i64::MAX);
        self.late = None;
        if std::mem::take(&mut self.open) {
            self.hand.journal.close();
            // A chunk ends with a group, and there may be no other one.
            self.change(&Change::Slots { next: self.slots });
            // Some of them were not old enough yet, or the disk is slow.
            if later < self.settings.check {
                self.late = Some(self.timer(later, Timer::Late));
            }
        }
        self.clean_within(1000);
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
                Timer::Check => {
                    self.timer(self.settings.check, Timer::Check);
                    self.check(out);
                }
                Timer::Space => {
                    self.watched = self.space != Space::Enough;
                    if self.watched {
                        // Clients can wait a moment. After that it is better if they know why, and try it again. Only a server that copies
                        // another one waits for as long as it takes.
                        self.refuses = self.space == Space::Nothing && self.settings.follower.is_none();
                        self.check(out);
                        self.timer(LOOK, Timer::Space);
                    }
                }
                Timer::Clean => {
                    self.loose = false;
                    self.clean(Vec::new(), None, out);
                }
                Timer::Late => self.too_late(),
                Timer::Overdue => self.abort_overdue(),
                Timer::Joining(group) => self.joining_ends(&group, out),
                Timer::Assigning(group) => self.assigning_ends(&group, out),
                Timer::Session(group, member) => self.session_ends(&group, &member, out),
                Timer::Invited(group, member) => self.invitation_ends(&group, &member, out),
                Timer::Silent(group) => self.silence_ends(&group),
            }
        }
        let until = self.spent + self.settings.slice.div_ceil(4);
        while self.spent < until
            && let Some((slot, offset)) = self.old.pop_front()
        {
            self.spent += 1;
            if self.parts.get(&slot).is_some_and(|p| p.start < offset && offset <= p.durable) {
                self.spent += EVENT;
                self.change(&Change::Start { slot, offset });
                self.loosen();
            }
        }
        if self.has_decided() {
            let mut ready = Vec::new();
            self.show_decided(&mut ready);
            ready.into_iter().for_each(|id| self.end_wait(id, out));
        }
        if self.old.is_empty() && std::mem::take(&mut self.again) {
            self.check(out);
        }
        self.take_turns(out);
        self.evict(out);
        self.watch_transactions();
        self.busy = due(&self.timers)
            || !self.old.is_empty()
            || self.has_decided()
            || self.again
            || !self.others.is_empty()
            || !self.records.is_empty() && !self.stuck()
            || self.log.recent.front().is_some_and(|r| r.0 <= self.hand.journal.forget());
        self.spent = 0;
    }

    /// Works on what waits, at least on one thing. Both kinds get the same share of the time.
    fn take_turns(&mut self, out: &mut Out) {
        self.records.hold(Some(self.hand.journal.signs.turn.load(Relaxed)).filter(|t| *t > 0));
        let mut done = [0; 2];
        loop {
            let ready = [!self.records.is_empty() && !self.stuck(), !self.others.is_empty()];
            if ready == [false; 2] || self.spent >= self.settings.slice && done != [0; 2] {
                return;
            }
            let before = self.spent;
            if ready[0] && (!ready[1] || done[0] <= done[1]) {
                let a = self.records.next().unwrap();
                let bytes = a.bytes.len() as u64;
                self.take_batch(a, out);
                // A disk takes about as long for these bytes as one step of work.
                let cost = self.spent - before + bytes / 256;
                self.records.charge(cost);
                done[0] += cost;
            } else {
                let (from, ask) = self.others.next().unwrap();
                self.ask(from, ask, out);
                self.others.charge(self.spent - before);
                done[1] += self.spent - before;
            }
        }
    }

    /// There is more to do: `finish` wants to run again as soon as the results of this round are out.
    pub fn busy(&self) -> bool {
        self.busy
    }

    /// Whether everything is begun that was asked. For tests.
    #[doc(hidden)]
    pub fn is_idle(&self) -> bool {
        self.records.is_empty() && self.others.is_empty()
    }

    /// Fails if parts of the state do not fit together. For tests.
    #[doc(hidden)]
    pub fn audit(&self) {
        for (slot, p) in &self.parts {
            assert!(self.topics.at(*slot).is_some(), "state for a deleted partition");
            assert!(p.end > 0 || !p.waiting.is_empty(), "state for an empty partition with no waiting fetch");
            assert!(!p.recent.is_empty() || p.marks.young() == 0, "notes about batches that are gone from memory");
        }
        for (id, w) in &self.waits {
            assert_eq!(self.timers.get(&w.timer), Some(&Timer::Fetch(*id)), "a fetch without its timer");
            assert_eq!(self.fetching.get(&w.call.from.connection), Some(id), "a fetch that its connection lost");
            let known = |slot: &u64| self.parts.get(slot).is_none_or(|p| p.waiting.contains(id));
            assert!(w.slots.iter().all(known), "a partition forgot who waits for it");
        }
        assert_eq!(self.fetching.len(), self.waits.len(), "a connection waits for a fetch that is not there");
        let waiting = self.parts.values().flat_map(|p| &p.waiting);
        assert!(waiting.into_iter().all(|id| self.waits.contains_key(id)), "a partition is waited for by nobody");
        let own = 1 + usize::from(self.watched) + usize::from(self.loose) + usize::from(self.late.is_some());
        let own = own + usize::from(self.overdue.is_some());
        let timers = own + self.waits.len() + self.audit_groups();
        assert_eq!(self.timers.len(), timers, "timers that belong to nobody: {:?}", self.timers);
        let spans = self.parts.values().map(|p| p.recent.len()).sum::<usize>();
        let gone = |r: &&(u64, u64)| !self.parts.contains_key(&r.1);
        assert_eq!(spans + self.log.recent.iter().filter(gone).count(), self.log.recent.len(), "the batches in memory");
        assert!(self.log.early.keys().all(|n| *n > self.log.durable + 1), "a change waits for nothing");
    }

    /// How many notes there are about transactions that were aborted. For tests.
    pub fn aborted(&self) -> usize {
        self.parts.values().map(|p| p.marks.len()).sum()
    }

    /// When `finish` has to run again even if nothing happens.
    pub fn deadline(&self) -> Option<i64> {
        self.timers.first_key_value().map(|t| t.0.0)
    }

    fn timer(&mut self, after: i64, timer: Timer) -> At {
        self.counter += 1;
        let at = (self.now.steady + after, self.counter);
        self.timers.insert(at, timer);
        at
    }

    fn ask(&mut self, from: Address, ask: Ask, out: &mut Out) {
        self.spent += EVENT;
        match ask {
            Ask::Call(call) => self.call(*call, out),
            Ask::Find(all, committed) => {
                self.spent += all.len() as u64;
                let find = |(place, slot, time)| (place, self.find(slot, time, committed));
                let found = all.into_iter().map(find).collect();
                self.reply(from, Answer::Found(found), out)
            }
            Ask::Cut(all) => {
                self.spent += EVENT * all.len() as u64;
                let starts = all.into_iter().map(|(place, slot, offset)| (place, self.cut(slot, offset))).collect();
                self.reply_after(self.log.added, from, Answer::Cut(starts), out)
            }
            Ask::Make(names, count) => {
                self.spent += 10 * EVENT * names.len() as u64;
                self.make(from, &names, count, out)
            }
            Ask::ListGroups(range) => self.list_groups(from, range, out),
            Ask::Look(look) => {
                let seen = self.look_at(look);
                // Whoever hears the end hears it when everything before it is on the disk.
                let after = if seen.is_end() { self.log.added } else { 0 };
                self.reply_after(after, from, Answer::Seen(seen), out)
            }
        }
    }

    /// Does what a client asks for, and notes how much work that was if somebody may count it.
    fn call(&mut self, call: Call, out: &mut Out) {
        let peer = (!self.limits.now.is_empty()).then(|| call.peer.clone());
        let before = self.spent;
        self.work(call, out);
        if let Some(peer) = peer {
            peer.steps.fetch_add((self.spent - before) as usize, Relaxed);
        }
    }

    fn work(&mut self, call: Call, out: &mut Out) {
        self.spent += call.request.work() as u64;
        match call.request.body() {
            // What it changes has to fit into a chunk.
            _ if call.request.len() > self.settings.batch() / 2 => self.reply(call.from, Answer::Close, out),
            Body::Fetch(_) => self.fetch(call, out),
            Body::CreateTopics(r) => self.create_topics(&call, r, out),
            Body::DeleteTopics(r) => self.delete_topics(&call, r, out),
            Body::CreatePartitions(r) => self.create_partitions(&call, r, out),
            Body::AlterConfigs(r) => self.alter_configs(&call, r, out),
            Body::IncrementalAlterConfigs(r) => self.change_configs(&call, r, out),
            Body::InitProducerId(r) => self.init_producer(&call, r, out),
            Body::AddPartitionsToTxn(r) => self.add_partitions(&call, r, out),
            Body::EndTxn(r) => self.end_transaction(&call, r, out),
            Body::AddOffsetsToTxn(r) => self.add_group(&call, r, out),
            Body::TxnOffsetCommit(r) => self.commit_in_transaction(&call, r, out),
            Body::WriteTxnMarkers(r) => self.write_markers(&call, r, out),
            Body::JoinGroup(r) => self.join_group(&call, r, out),
            Body::SyncGroup(r) => self.sync_group(&call, r, out),
            Body::Heartbeat(r) => self.heartbeat(&call, r, out),
            Body::LeaveGroup(r) => self.leave_group(&call, r, out),
            Body::OffsetCommit(r) => self.commit_offsets(&call, r, out),
            Body::OffsetFetch(r) => self.fetch_offsets(&call, r, out),
            Body::OffsetDelete(r) => self.delete_offsets(&call, r, out),
            Body::DescribeGroups(r) => self.describe_groups(&call, r, out),
            Body::DeleteGroups(r) => self.delete_groups(&call, r, out),
            Body::ConsumerGroupHeartbeat(r) => self.consumer_heartbeat(&call, r, out),
            Body::ConsumerGroupDescribe(r) => self.describe_consumers(&call, r, out),
            Body::DescribeAcls(r) => self.describe_rules(&call, r, out),
            Body::CreateAcls(r) => self.create_rules(&call, r, out),
            Body::DeleteAcls(r) => self.delete_rules(&call, r, out),
            Body::DescribeClientQuotas(r) => self.describe_limits(&call, r, out),
            Body::AlterClientQuotas(r) => self.change_limits(&call, r, out),
            Body::Produce(_)
            | Body::ListGroups(_)
            | Body::ListOffsets(_)
            | Body::DeleteRecords(_)
            | Body::ListTransactions(_)
            | Body::DescribeTransactions(_)
            | Body::DescribeProducers(_)
            | Body::Metadata(_)
            | Body::ApiVersions(_)
            | Body::FindCoordinator(_)
            | Body::DescribeCluster(_)
            | Body::DescribeQuorum(_)
            | Body::DescribeUserScramCredentials(_)
            | Body::ListConfigResources(_)
            | Body::DescribeConfigs(_)
            | Body::SaslHandshake(_)
            | Body::SaslAuthenticate(_) => unreachable!("the front takes care of these"),
        }
    }

    /// What this client may do.
    fn pass<'a>(&'a self, call: &'a Call) -> Pass<'a> {
        Pass::new(&call.peer, self.settings.guarded().then_some(&*self.rules.now), self.settings.open)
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
        let (mut checks, mut gone) = (Vec::new(), Vec::new());
        let mut most = self.max_log().map(|most| (most, Vec::new()));
        let undecided = self.transactions.undecided();
        for (&slot, p) in &self.parts {
            if p.end == 0 {
                continue;
            }
            let l = self.topics.at(slot).unwrap().limits;
            if !l.delete || l.retention_ms < 0 && l.retention_bytes < 0 {
                if let Some((_, stays)) = &mut most {
                    stays.push(slot);
                }
                continue;
            }
            let old = self.now.wall.saturating_sub(l.retention_ms);
            // A transaction that is older than its records may be: they stay until somebody decides, or it could commit only a part of them.
            let waits = undecided.get(&slot).is_some_and(|began| *began <= old);
            let time = if l.retention_ms < 0 || waits { i64::MIN } else { old };
            let bytes = if l.retention_bytes < 0 { -1 } else { p.bytes - l.retention_bytes };
            if p.near() > p.start {
                checks.push((slot, time, bytes));
            } else {
                // Everything it has is still in memory.
                let old = p.recent.iter().take_while(|s| s.since < time).last().map_or(0, |s| s.end);
                let many = if bytes > 0 { p.newest(l.retention_bytes) } else { 0 };
                if old.max(many) > p.start {
                    gone.push((slot, old.max(many)));
                }
            }
        }
        for (slot, offset) in gone {
            self.change(&Change::Start { slot, offset });
        }
        if let Some((_, stays)) = &mut most {
            stays.sort_unstable();
        }
        self.checked = self.log.chunk;
        self.clean(checks, most, out);
        // That can wait. An answer about a group may tell nothing that is not on the disk yet, so its consumers would wait for the space too.
        if self.space != Space::Nothing {
            self.check_groups();
        }
    }

    /// Has somebody look at these partitions in the segments, and delete the segments that nobody needs.
    fn clean(&mut self, checks: Vec<(u64, i64, i64)>, most: Option<(u64, Vec<u64>)>, out: &mut Out) {
        let mut starts = Map::with_hasher(self.settings.hashes());
        let (mut compact, mut gone, now) = (Vec::new(), Gone::new(), self.now.wall);
        self.parts.values_mut().for_each(|p| p.marks.cut(p.start.max(p.clean)));
        for (&slot, p) in &self.parts {
            if p.end == 0 {
                continue;
            }
            starts.insert(slot, p.start);
            if let Some(files) = p.marks.files() {
                gone.insert(slot, files.clone());
            }
            let l = self.topics.at(slot).unwrap().limits;
            if l.compact {
                let young = if l.least_lag == 0 { i64::MAX } else { now.saturating_sub(l.least_lag) };
                let old = if l.most_lag == i64::MAX { i64::MIN } else { now - l.most_lag + self.ahead(l.most_lag) };
                // The start can lie in a transaction that is open. Nothing is compacted then, because this begins at the start.
                compact.push(Want { slot, ratio: l.ratio, young, old, stable: p.stable(), marks: l.marks });
            }
        }
        compact.sort_unstable_by_key(|w| w.slot);
        let (mut end, mut orders) = (0, Orders::default());
        for want in &compact {
            if want.slot >= end {
                let (next, configs) = self.topics.config_run(want.slot);
                end = next;
                if let Some(order) = self.group_settings.order(configs) {
                    orders.ranges.push((want.slot..end, order));
                }
            }
            if orders.ranges.last().is_some_and(|(r, _)| r.contains(&want.slot)) {
                orders.ends.push((want.slot, self.parts[&want.slot].end));
            }
        }
        let compact = if orders.ranges.is_empty() {
            Compaction::Offsets(compact)
        } else {
            Compaction::Ordered(Box::new((compact, orders)))
        };
        let reserved = self.topics.reserved();
        let clean = Clean { checks, starts, reserved, most, gone, compact, now, known: self.slots };
        // A segment may only go when a start of the server would find the same offsets, so this waits for the journal too.
        if self.log.durable == self.log.added {
            out.clean = Some(clean)
        } else {
            self.hold(self.log.added, Held::Clean(clean))
        }
    }

    // ---- Changing the state.

    /// Makes sure that a payload of this length has a place in the journal. This comes before the change takes effect, because the first change
    /// in another chunk is also a point at which the state is stored.
    fn make_room(&mut self, len: usize) {
        self.hand.close_before(self.log.moment);
        let chunk = self.hand.group(len, self.log.chunk).chunk;
        if chunk > self.log.chunk {
            self.end_chunks(chunk);
        }
    }

    /// The state is the one after all chunks before `next`.
    fn end_chunks(&mut self, next: u64) {
        let chunks = std::mem::replace(&mut self.log.chunk, next)..next;
        // At full speed, a limit for all topics can be passed by far until the next check.
        self.again |= self.max_log().is_some_and(|most| next > self.checked + most / 32 / self.settings.chunk);
        if self.hand.journal.ends(chunks.clone()) {
            let state = Arc::new(self.snapshot());
            self.hand.journal.end(End { cell: 0, chunks, count: self.log.added, state });
        }
    }

    /// Needs a place, see `make_room`. A batch comes with its header.
    fn push(&mut self, kind: u8, slot: u64, batch: Option<&Batch>, crc: u32, payload: Bytes) {
        self.log.added += 1;
        let (number, moment, base) = (self.log.added, self.log.moment, batch.map_or(0, |b| b.base));
        let entry = Entry { kind, slot, number, moment, base, len: payload.len() as u32, crc };
        self.log.moment += moments(batch);
        self.hand.add(self.log.chunk, entry, payload);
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
        self.push(CHANGE, 0, None, crc32c::crc32c(bytes), bytes.into());
        // What takes effect is what a start of the server would read.
        self.apply(&Change::read(&mut Reader::new(bytes)).expect("a change was written that cannot be read"))
            .expect("an invalid change was written");
        true
    }

    /// A random id in the usual form, such as 3f2504e0-4f89-41d3-9a0c-0305e82c3301.
    fn fresh_id(&mut self) -> String {
        let (a, b) = (self.random.draw(), self.random.draw());
        let (c, d) = (a >> 16 & 0xffff, a & 0xffff);
        format!("{:08x}-{c:04x}-{d:04x}-{:04x}-{:012x}", a >> 32, b >> 48, b & 0xffff_ffff_ffff)
    }

    /// The only place where a change takes effect, now and after a start.
    fn apply(&mut self, change: &Change<'_>) -> Result<(), Malformed> {
        let entry = self.log.added;
        match change {
            Change::NewTopic { id, name, first, count, configs } => {
                let own = configs.iter().map(|c| (c.0.to_string(), c.1.to_string())).collect();
                self.topics.add(*id, name, own, (*first, *count), entry);
                self.patterns.made(name);
                self.slots = self.slots.max(*first + *count as u64);
            }
            Change::MorePartitions { id, first, count } => {
                if self.topics.grow(*id, (*first, *count), entry) {
                    self.slots = self.slots.max(*first + *count as u64);
                }
            }
            Change::NoTopic { id } => {
                if let Some(topic) = self.topics.remove(*id, entry) {
                    self.patterns.gone(&topic.name);
                    if topic.count() as usize > self.parts.len() {
                        self.parts.retain(|&slot, _| self.topics.at(slot).is_some());
                    } else {
                        topic.slots().for_each(|slot| drop(self.parts.remove(&slot)));
                    }
                }
                self.forget_topic(*id);
            }
            Change::GroupSettings { kind, name, configs } => {
                self.group_settings.apply(&self.settings.group_config, *kind, name, configs, entry)?;
                // During recovery, do not queue every historical revision until the end of the log.
                if entry == 0 {
                    self.group_settings.publish(0, &self.directory);
                }
            }
            Change::Configs { id, configs } => {
                let own = configs.iter().map(|c| (c.0.to_string(), c.1.to_string())).collect();
                self.topics.configure(*id, own, entry);
            }
            Change::Start { slot, offset } => {
                if let Some(p) = self.parts.get_mut(slot) {
                    p.start = p.start.max(*offset);
                }
            }
            Change::Owner { .. }
            | Change::End { .. }
            | Change::NoOwners { .. }
            | Change::Doubt {}
            | Change::Opened { .. }
            | Change::Aborted { .. } => self.apply_transaction(change, entry),
            Change::Slots { next } => self.slots = self.slots.max(*next),
            Change::Rules { .. } | Change::NoRules { .. } => self.rules.apply(change, entry),
            Change::Limits { list } => self.limits.apply(list, entry),
            Change::Producer { slot, id, epoch, time, batches } => {
                let mut p = Producer::new(*slot, *id, *epoch, *time);
                batches.iter().for_each(|b| p.add(*b));
                self.producers.put(p, &mut self.random);
            }
            Change::Group { .. }
            | Change::NoGroup { .. }
            | Change::Offsets { .. }
            | Change::Positions { .. }
            | Change::NoOffsets { .. }
            | Change::Consumer { .. }
            | Change::NoConsumer { .. } => self.apply_group(change, entry),
        }
        Ok(())
    }

    fn partition(&self, slot: u64) -> Option<&Part> {
        static EMPTY: Part = Part::new();
        self.parts.get(&slot).map(Box::as_ref).or_else(|| self.topics.at(slot).map(|_| &EMPTY))
    }

    /// A partition needs state only when its first batch arrives or a fetch waits on it.
    fn part_mut(&mut self, slot: u64) -> Option<&mut Part> {
        use std::collections::hash_map::Entry;
        match self.parts.entry(slot) {
            Entry::Occupied(e) => Some(e.into_mut()),
            Entry::Vacant(e) => {
                self.topics.at(slot)?;
                Some(e.insert(Box::new(Part::new())))
            }
        }
    }

    // ---- What is on disk.

    /// A change counts once every change before it is on disk too, so what survives a crash never has a hole.
    fn written(&mut self, group: Arc<Kept>, out: &mut Out) {
        let mut ready = Vec::new();
        for (_, range) in group.cells() {
            self.log.early.insert(group.change(range.start).0.number, (group.clone(), range.clone()));
        }
        while let Some(e) = self.log.early.first_entry().filter(|e| *e.key() == self.log.durable + 1) {
            let (group, mut range) = e.remove();
            while let Some(i) = range.next() {
                let part @ (e, ..) = group.change(i);
                if e.number != self.log.durable + 1 {
                    self.log.early.insert(e.number, (group.clone(), i..range.end));
                    break;
                }
                self.log.durable = e.number;
                if e.kind == BATCH {
                    self.show(&group, part, &mut ready);
                }
            }
        }
        self.show_decided(&mut ready);
        // Before anybody hears that a topic exists, everybody can know it.
        self.topics.publish(self.log.durable, &self.directory);
        self.rules.publish(self.log.durable, &self.directory);
        self.limits.publish(self.log.durable, &self.directory);
        self.again |= self.group_settings.publish(self.log.durable, &self.directory);
        self.directory.set_safe(self.log.durable);
        ready.into_iter().for_each(|id| self.end_wait(id, out));
        while let Some((_, to, stored)) = self.stored.pop_front_if(|s| s.0 <= self.log.durable) {
            out.replies.push(Reply { to, answer: Answer::Stored(Ok(stored)) });
        }
        while let Some(e) = self.held.first_entry().filter(|e| e.key().0 <= self.log.durable) {
            match e.remove() {
                Held::Reply(r) => out.replies.push(r),
                Held::Clean(c) => out.clean = Some(c),
            }
        }
    }

    /// Makes a batch visible that is on disk now. The fetches that have enough with it go to `ready`.
    fn show(&mut self, group: &Kept, part: &(Entry, u32, Bytes), ready: &mut Vec<u64>) {
        let slot = part.0.slot;
        let (Some(p), Some(batch)) = (self.parts.get_mut(&slot), Batch::head(&part.2)) else { return };
        let (base, end, since) = (batch.base, batch.end(), batch.since(group.time));
        let newest = (!batch.is_empty()).then_some(batch.max_time);
        let producer = if batch.in_transaction() { batch.producer } else { -1 };
        p.recent.push_back(Span { base, end, newest, since, producer, bytes: group.payload(part) });
        self.log.recent.push_back((group.seq, slot));
        p.durable = end;
        // Who reads only what is committed hears of this batch when nothing before it is open any more.
        let stable = p.stable() == end;
        for id in &p.waiting {
            if let Some(w) = self.waits.get_mut(id).filter(|w| stable || !w.committed)
                && w.more(part.0.len as usize)
            {
                ready.push(*id);
            }
        }
    }

    /// Lets go of the oldest batches in memory once they are in a segment.
    fn evict(&mut self, out: &mut Out) {
        let last = self.hand.journal.forget();
        for _ in 0..4 * self.settings.slice {
            let Some((_, slot)) = self.log.recent.pop_front_if(|r| r.0 <= last) else { return };
            // They leave in the order in which they came, so this one is the first of its partition.
            let Some(p) = self.parts.get_mut(&slot) else { continue };
            out.freed.extend(p.recent.pop_front().map(|s| s.bytes));
            p.marks.let_go(p.near());
        }
    }
}

/// How many moments a change covers: a batch one for each of its offsets, and any other change one. A batch always covers at least one, so that no
/// two changes have the same moment.
fn moments(batch: Option<&Batch>) -> u64 {
    batch.map_or(1, |b| b.count.max(1) as u64)
}

fn answer<'a, M: Message<'a>>(call: &Call, message: &M) -> Answer {
    call.asked().answer(message)
}

/// The version of Kafka that its tools show for this server, 4.4-IV2, that groups can use the new consumer protocol, and that a producer gets a new
/// epoch with the end of each transaction and adds partitions with the first batch.
///
/// Kafka names more features here, for queues. A client uses such a feature as soon as it is named, so each one is added
/// together with what it stands for.
const FEATURES: [(&str, i16); 3] = [("group.version", 1), ("metadata.version", 33), ("transaction.version", 2)];

/// Which requests the server understands.
pub fn api_versions(error: i16) -> ApiVersionsResponse<'static> {
    use api_versions_response::*;
    let one = |a: &(i16, &str, i16, i16, i16)| ApiVersion { api_key: a.0, min_version: a.2, max_version: a.3 };
    ApiVersionsResponse {
        error_code: error,
        api_keys: APIS.iter().filter(|a| answered(a.0)).map(one).collect(),
        supported_features: FEATURES
            .map(|(name, n)| SupportedFeatureKey { name, min_version: n, max_version: n })
            .into(),
        finalized_features_epoch: 0,
        finalized_features: FEATURES
            .map(|(name, n)| FinalizedFeatureKey { name, max_version_level: n, min_version_level: n })
            .into(),
        ..Default::default()
    }
}
