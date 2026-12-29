//! The files. Chunks of the journal and segments lie in one folder, and the names say what they are:
//!
//! - `12.chunk`: chunk 12.
//! - `12.index`: chunk 12 is a segment now. Most records stay in the file of the chunk, this one has the rest.
//! - `12.segment`: chunk 12 is a segment now, perhaps together with some before it. All records are in this file, and those of the chunks can go.
//!
//! So chunks turn into a segment at the moment when one file gets its name.
//!
//! There are two promises. With the first, a write is on disk before it counts. With the second, a group counts once the system has it, as with
//! Kafka. It survives a crash of this program but not of the machine.
//!
//! With the first one, all writes of groups go around the page cache. The system carries them out by itself.
//!
//! With the second one, groups go to the page cache, and every new chunk gets its file in one of two ways. What the last chunks were like decides it:
//!
//! - The system copies each group into the file from where the payloads lie. If the batches are long, that file stays as it is, and the chunk becomes a
//!   segment with nothing but an index. So everything is copied once and written once. The disk can be behind by as much as the system takes before
//!   it stops whoever writes.
//! - Many short batches have to be sorted into a segment, so that those of a partition lie together. Then a group is put together right in the memory
//!   of its file, and the disk never has to see that: a moment later the chunk is part of a segment, and its file is used again for a new chunk, with
//!   everything that lies there. So a few files go round and round, and only segments are written. They come from the memory of their chunks without a
//!   copy, and go around the page cache if that has no room for them. If the disk is behind, more and more files wait for that. There may be as many
//!   as the system keeps in memory without writing them by itself.
//!
//! See `room` for both limits. Before there is too much, groups wait.
//!
//! A group that counts must not find its file without space. So a thread makes the next chunks ready ahead of time, and files that are not needed any
//! more are used again. With the first promise, a write into fresh space makes the file system record that the space is taken now, which costs a
//! second write and a second flush. So all blocks of a new file are written once before it is used, as long as there is time for that. Under load it
//! would be half of all that the disk has to do. Groups are large then, and it is less work to record the space together with each of them.
//!
//! Where the system cannot do all that, a write goes on in a thread, and counts once it is over.
//!
//! With the second promise a thread flushes behind the segments, and also chunks that wait long for theirs. The file `flushed` says up to which
//! segment everything is on disk, and a start checks what comes after it.
use super::files::{File, Files, Room, is_full};
use crate::{
    archive::{IN_CHUNK, SIDE, Sink, Store, TURN, last_chunk},
    buf::{BLOCK, Buf, Bytes, Map},
    journal::{self, Job, Kept, Place, Shape, Signs, Space, Way, Write},
    recent::{self, Recent},
    slice::Source,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    ops::{Range, RangeInclusive, RangeTo},
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    thread,
    time::Duration,
};

/// How many empty files wait at most for their next use.
const SPARE: usize = 8;
/// So many pieces of a segment are written at the same time if nobody waits for the disk.
const PIECES: usize = 4;
/// The file system may forget its maps of free space after this time.
const MAPS: Duration = Duration::from_secs(600);
/// Files that stay open for reading.
const OPEN: usize = 512;
/// One write in the background, the pause after it, and how much may gather in the memory of the disk itself.
///
/// Written in one go, a segment keeps the disk busy for a tenth of a second or two, and the journal waits behind it. In small steps nobody
/// notices it. Where writes do not wait for the disk there is no pause: the sooner the segment is there, the sooner the chunk can go.
const STEP: usize = 1 << 20;
const PAUSE: Duration = Duration::from_millis(8);
const FLUSH: u64 = 4 << 20;
/// A chunk that lasts at least this long leaves enough time to write all blocks of the next one.
const LONG: Duration = Duration::from_secs(2);
/// After a deletion the disk gets time for others. Many disks do nothing else while they give space back.
const BREAK: Duration = Duration::from_millis(20);
/// A file that nobody has needed for this long can go.
const QUIET: Duration = Duration::from_secs(1);
/// Memory of the ring that nobody has needed for this long goes back to the system. To get it again takes longer than to fill it.
const KEEP: Duration = Duration::from_secs(10);
/// Without the promise that everything is on disk before it is confirmed: the shortest and the longest time between two flushes.
const REST: Duration = Duration::from_millis(100);
const LONG_REST: Duration = Duration::from_secs(10);
/// If segments use this part of what the system keeps in memory without writing it, the disk has to begin with them. The system itself would wait for
/// seconds.
const EARLY: u64 = 8;
/// The disk keeps up as long as no more than so many chunks wait for it.
const LITTLE: u64 = 4;
/// The disk begins with every segment at once if so many times as much comes as it can write. As long as nobody knows that, it is a guess.
const FAST: f64 = 1.5;
const DISK: f64 = 400e6;
/// If as much as this many segments waits for the disk, the next one goes there directly, right from the memory of its chunks.
const MANY: u64 = 3;
/// The journal uses all but this part of it. For everybody else it is there as well.
const FREE: u64 = 8;
/// Pieces of this size go into a segment without a stop in between.
const LARGE: usize = 64 << 10;
/// A flush leaves chunks out that were not written to before this time. A moment later they would be gone, and the disk had their records twice.
const YOUNG: Duration = Duration::from_secs(2);
/// A write up to this size, all alone, tells how long the disk takes to answer. For each of these times one more can be on its way, up to so many.
const SMALL: usize = 256 << 10;
const FAR: Duration = Duration::from_micros(250);
const MORE: u128 = 12;
/// Between two looks at the memory for recent records, while somebody uses it and otherwise.
const SOON: Duration = Duration::from_millis(25);
const LATER: Duration = Duration::from_secs(1);

struct Chunk {
    file: Arc<dyn File>,
    /// How groups get into it. Up to here the disk has space for them.
    way: Way,
    space: AtomicU64,
    /// Groups went up to here, and some of them around the memory.
    end: AtomicU64,
    around: AtomicBool,
}

/// A file that is in memory, because a group was put there.
struct Memory {
    map: Arc<Map>,
    /// The system has it up to here.
    full: u64,
    /// It is longer than others, or not all of its content came there through the memory. So it cannot be used again as it is.
    odd: bool,
}

#[derive(Default)]
struct Chunks {
    /// The files of the journal, and those made ready for it.
    files: BTreeMap<u64, Arc<Chunk>>,
    /// The last chunk that got a file, and those for which that has failed.
    made: u64,
    again: BTreeSet<u64>,
    /// The first chunk of this run, if its file was not made ahead of time. Writes there take longer.
    fresh: Option<u64>,
    /// The last chunk that was written to, since when, and how long the one before it lasted. When the load was heavy the last time, if it still counts
    /// as heavy: the chunk that was in use during a pause says nothing about the load.
    newest: u64,
    since: Option<Duration>,
    pace: Duration,
    heavy: Option<Duration>,
    /// Groups are copied into the newest one, and the last one was full much sooner than the disk can write it.
    plain: bool,
    fast: bool,
    /// When the file system has read its maps of free space.
    maps: Option<Duration>,
    /// Chunks that nobody needs any more, but the system still has what was in them. It would write that to the disk.
    full: Vec<u64>,
    /// Those of them that are the next to be used again as they are. A group that lies there is not mistaken for a new one, and pages that are there
    /// need not be made. Together with those in use they form a ring. Since that time there were always at least so many of them.
    ring: Vec<u64>,
    low: (Duration, usize),
    /// Chunks whose files can be used again, those whose files can go, and the one with which that happens right now.
    spare: Vec<u64>,
    waste: Vec<u64>,
    hand: Option<u64>,
    /// Some groups can stay long after the chunk is a segment, and until then its file cannot be used again. Whoever lets go of it last may have to
    /// wait for the file system, so that is always the thread that looks after the files.
    memory: BTreeMap<u64, Memory>,
    /// The memory of chunks before this one rests.
    cold: u64,
}

impl Chunks {
    /// How many bytes of the files are in memory, and how many of them no segment has yet.
    fn there(&self) -> (u64, u64) {
        let used = |n| self.files.get(n).map_or(0, |c| c.end.load(Relaxed));
        self.memory.iter().fold((0, 0), |sum, (n, m)| (sum.0 + used(n).max(m.full), sum.1 + used(n)))
    }
}

/// Writes that are on their way, and those that have to be done again. The last one has the number `count`.
#[derive(Default)]
struct Flights {
    all: BTreeMap<u64, (Arc<Write>, Kept)>,
    count: u64,
    /// A small one that was alone when it began, and that time.
    lone: Option<(u64, Duration)>,
    /// The shortest time that such a write took. So long the disk needs for an answer, and whatever took longer had to wait for something else.
    least: Option<Duration>,
}

impl Flights {
    /// Returns how many writes more the disk needs, so that it has something to do while an answer is on its way.
    fn learn(&mut self, time: Duration) -> usize {
        let least = self.least.map_or(time, |l| l.min(time));
        self.least = Some(least);
        (least.as_micros() / FAR.as_micros()).min(MORE) as usize
    }
}

/// What became of a group.
pub enum Begun {
    /// It lies in its file, and it counts from now on.
    Over(Kept),
    /// Its write is on its way, and it counts once that is over.
    Sent,
    /// It has to be done again: see `Disk::again`.
    Failed(u64, io::Error),
}

/// A segment that is complete, but not known to be on disk yet.
struct Closed {
    chunks: RangeInclusive<u64>,
    index: bool,
    path: PathBuf,
    file: Arc<dyn File>,
    /// Those of its chunks whose files can go then.
    old: Vec<u64>,
    /// When it was complete.
    since: Duration,
}

impl Closed {
    fn id(&self) -> u64 {
        *self.chunks.end()
    }
}

/// A file of a segment that is open for reading, and whether that is the one of its chunk.
type Opened = ((u64, bool), Arc<dyn File>);

/// What the disk may not have yet, if writes do not wait for it.
#[derive(Default)]
pub struct Behind {
    /// Files of chunks that were written to, and since when. Only the files: a chunk also has its memory, and seconds can pass before a flush.
    files: BTreeMap<u64, (Duration, Arc<dyn File>)>,
    /// Segments that are complete.
    segments: Vec<Closed>,
    /// Segments that nobody needs any more, with the last write that was on its way when that was clear, and the last chunk.
    unused: Vec<(u64, u64, u64)>,
    /// Who waits for a flush: the last write and the last chunk that it has to have, and where it says so.
    waiting: Vec<(u64, u64, Arc<AtomicBool>)>,
    /// Chunks from an earlier run whose files can go, once everything else is on disk.
    old: Vec<u64>,
    /// Files got a name.
    names: bool,
    /// Chunks that a flush has taken, or that an earlier run may have flushed. What they have is not lost any more, whatever happens. So their
    /// files are needed until their segments are on disk.
    sure: BTreeSet<u64>,
    /// So long much has been waiting for the disk.
    much: Option<Duration>,
    /// The first chunk that the last flush has left out. Everything before it is on disk.
    pub left: Option<u64>,
}

impl Behind {
    fn is_empty(&self) -> bool {
        self.files.is_empty()
            && self.segments.is_empty()
            && self.unused.is_empty()
            && self.waiting.is_empty()
            && self.old.is_empty()
            && !self.names
    }

    /// The next segment after this one, if the disk should begin with it. Nothing will be written to its files any more.
    fn next(&self, last: u64) -> Option<&Closed> {
        self.much.and_then(|_| self.segments.iter().find(|s| s.id() > last))
    }
}

/// What the disk has written, and how long that took. Up to `until` the time is counted.
#[derive(Default)]
struct Work {
    done: u64,
    busy: Duration,
    until: Duration,
    /// So much of that belongs to segments that do not exist yet, by their number. Their chunks still count.
    ahead: BTreeMap<u64, u64>,
}

/// How much waits for the disk, and what it does.
#[derive(Debug, Clone, Copy, Default)]
pub struct Load {
    /// Groups are copied into plain files. Then everything that waits for the disk counts here, whoever wrote it. If not, it is the bytes in files of
    /// the journal that no segment has yet.
    pub plain: bool,
    /// So many bytes there are, and so many there may be.
    pub used: u64,
    pub most: u64,
    /// So many of them the disk does not have yet, and so many are on their way there.
    pub waits: u64,
    pub sent: u64,
    /// Soon the system holds back whoever writes to a file.
    pub holds: bool,
    /// So many bytes the disk has written, and so long it took.
    pub done: u64,
    pub busy: Duration,
}

pub struct Disk {
    /// How many threads wait for space.
    pub full: AtomicUsize,
    files: Arc<dyn Files>,
    data: PathBuf,
    /// Where all chunks and segments are.
    log: PathBuf,
    /// The size of a file for a chunk, and how long it can get while groups are put into its memory.
    size: u64,
    longest: u64,
    /// Batches from so many bytes on do not stay in the memory of this program once the system has copied them.
    long: u64,
    /// The files of the journal always have room for so many bytes in memory. A segment has about so many, and the load is heavy with so many a second.
    least: u64,
    segment: u64,
    /// So many bytes can wait for the journal, and one more batch.
    queue: u64,
    heavy: f64,
    /// A write is on disk before it counts.
    pub durable: bool,
    /// Every segment up to this one is on disk for certain.
    flushed: AtomicU64,
    /// Something can be missing that was confirmed, and no run that waits for the disk has written that down yet.
    doubt: AtomicBool,
    chunks: Mutex<Chunks>,
    changed: Condvar,
    /// The first group of the run, for as long as there is no space for its file.
    first: Mutex<Option<Write>>,
    flights: Mutex<Flights>,
    behind: Mutex<Behind>,
    written: Condvar,
    /// `Behind::next` has something.
    early: Condvar,
    work: Mutex<Work>,
    /// Complete segments that still have to get their name.
    closed: Mutex<Vec<Closed>>,
    /// How many chunks each merged segment stands for.
    merged: Mutex<BTreeMap<u64, u64>>,
    /// The merged segment that waits for a flush, and whether that has ended.
    waits: Mutex<Option<(u64, Arc<AtomicBool>)>>,
    /// Recently read files, the last one first, and all others that somebody still has.
    open: Mutex<Vec<Opened>>,
    /// Files of chunks that nobody needs any more. But some of their records can be on their way to a client.
    lent: Mutex<BTreeMap<u64, Weak<dyn File>>>,
    pub signs: Arc<Signs>,
    /// So many bytes of files can stay in memory for the next use.
    ring: AtomicU64,
    /// What went directly to the disk, for consumers that are a little behind.
    pub recent: Option<Recent>,
}

/// What a file is, from its name.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Chunk,
    Index,
    Segment,
    /// Merged from others, with so many chunks up to its last one.
    Merged(u64),
    /// Compacted records. The last letters are those of a segment, so a version that knows nothing about compaction leaves the folder alone.
    Side,
}

fn kind(path: &Path) -> Option<(u64, Kind)> {
    let (number, end) = path.file_name()?.to_str()?.split_once('.')?;
    let kind = match end {
        "chunk" => Kind::Chunk,
        "index" => Kind::Index,
        "segment" => Kind::Segment,
        "compact.segment" => return Some((number.parse::<u64>().ok()? | SIDE, Kind::Side)),
        _ => {
            let (turn, chunks) = end.strip_suffix(".merged")?.split_once('.')?;
            let id = number.parse::<u64>().ok()? | turn.parse::<u64>().ok()? << TURN;
            return Some((id, Kind::Merged(chunks.parse().ok()?)));
        }
    };
    Some((number.parse().ok()?, kind))
}

/// Is it one of our files, from its last letters?
fn is_ours(path: &Path) -> bool {
    path.extension().is_some_and(|x| x == "chunk" || x == "index" || x == "segment")
}

/// Reads a chunk at the start of the server. It reads ahead, because groups can be small and there can be many.
struct Reader {
    file: Arc<dyn File>,
    place: Place,
    size: u64,
    /// Everything else in the file is empty.
    parts: Vec<Range<u64>>,
    ahead: Buf,
    from: u64,
    have: usize,
}

impl Reader {
    /// The group at the present place, if one lies there.
    fn group(&mut self) -> io::Result<Option<Kept>> {
        let Reader { file, place, size, ahead, from, have, .. } = self;
        journal::read(*place, *size, |at, out| {
            if at < *from || at + out.len() as u64 > *from + *have as u64 {
                if out.len() > ahead.len() {
                    return file.read(at, out);
                }
                *have = ((*size - at) as usize).min(ahead.len());
                *from = at;
                file.read(at, &mut ahead[..*have])?;
            }
            let start = (at - *from) as usize;
            out.copy_from_slice(&ahead[start..start + out.len()]);
            Ok(())
        })
    }

    /// All groups in the file, and where the last one ends. Any of the last writes can be missing, and others behind it are there. Whatever lies
    /// between them is skipped. Where nothing comes for `span` bytes, nothing comes any more. A run that begins here has its own span.
    fn all(mut self, span: &mut u64, found: &mut Vec<Kept>) -> io::Result<u64> {
        let mut end = 0;
        while self.place.pos < self.size && self.place.pos - end <= *span {
            match self.group()? {
                Some(group) => {
                    if let Ok(Some(([run, _], _))) = group.begins() {
                        *span = run.span;
                    }
                    self.place.pos += group.len as u64;
                    end = self.place.pos;
                    found.push(group);
                }
                None => {
                    // A group begins with a block, and not in an empty one.
                    let after = self.place.pos + BLOCK as u64;
                    let next = self.parts.iter().find(|p| p.end > after).map_or(self.size, |p| p.start);
                    self.place.pos = after.max(next & !(BLOCK as u64 - 1));
                }
            }
        }
        Ok(end)
    }
}

/// So much is left for others on a large disk, and a fiftieth of a smaller one.
const OTHERS: u64 = 1 << 30;

/// Old records go when there is a twentieth left above what is needed, but not earlier than this.
const EARLIER: u64 = 16 << 30;

/// Holds the number of the last segment that is on disk for certain. Without the file all of them are.
const FLUSHED: &str = "flushed";
/// What this file says when all is on the disk by now, but a power cut may have taken something before that, and the journal does not say so yet.
const DOUBT: u64 = u64::MAX - 1;
/// The list of the sides, in the folder of the log.
const SIDES: &str = "compact.list";

impl Disk {
    pub fn open(files: Arc<dyn Files>, data: &Path, shape: &Shape) -> io::Result<Disk> {
        let log = data.join("log");
        files.make_folder(&log)?;
        // Without this, a folder of a version with other names would look empty, and its records would be gone without a word.
        if files.list(&log)?.iter().any(|p| is_ours(p) && kind(p).is_none()) {
            let why = "an older version wrote it in another format. Start that version again, and copy the data to a new folder with --follow";
            return Err(io::Error::other(format!("cannot read the data in {}: {why}", data.display())));
        }
        let path = data.join(FLUSHED);
        let note = match files.size(&path)? {
            Some(_) => {
                let mut b = [0; 12];
                let file = files.look(&path)?;
                file.read(0, &mut b)?;
                let (number, crc) = b.split_at(8);
                if crc32c::crc32c(number).to_le_bytes() != crc {
                    let why = format!("the file {} is damaged", path.display());
                    return Err(io::Error::new(io::ErrorKind::InvalidData, why));
                }
                // The last run can have been killed before it was on the disk. Old segments go because of it, and after a power cut nothing would count
                // any more if the number before it came back.
                file.sync()?;
                u64::from_le_bytes(number.try_into().unwrap())
            }
            None => u64::MAX,
        };
        let disk = Disk {
            full: AtomicUsize::new(0),
            files,
            data: data.into(),
            log,
            // More than a chunk usually has, and still no large part of the disk when there are many.
            size: if shape.durable { shape.chunk } else { shape.chunk.min(2 * shape.turn) },
            longest: shape.chunk,
            long: shape.long,
            least: shape.least(),
            segment: shape.segment,
            queue: shape.queue,
            heavy: shape.heavy as f64,
            durable: shape.durable,
            flushed: AtomicU64::new(if note == DOUBT { u64::MAX } else { note }),
            doubt: AtomicBool::new(note != u64::MAX),
            chunks: Mutex::default(),
            changed: Condvar::new(),
            first: Mutex::default(),
            flights: Mutex::default(),
            behind: Mutex::default(),
            written: Condvar::new(),
            early: Condvar::new(),
            work: Mutex::default(),
            closed: Mutex::default(),
            merged: Mutex::default(),
            waits: Mutex::default(),
            open: Mutex::default(),
            lent: Mutex::default(),
            signs: Arc::default(),
            ring: AtomicU64::new(0),
            recent: Recent::new(shape.recent),
        };
        // What an interrupted run left half written.
        for p in disk.files.list(&disk.log)?.iter().filter(|p| p.extension().is_some_and(|x| x == "new")) {
            disk.files.remove(p)?;
        }
        disk.files.sync_folder(data)?;
        disk.remove_replaced()?;
        Ok(disk)
    }

    /// The server may have stopped after a merged segment began to count, and before those were gone that it stands for.
    fn remove_replaced(&self) -> io::Result<()> {
        let files = self.files.list(&self.log)?;
        let all = || files.iter().filter_map(|p| kind(p).map(|k| (p, k)));
        let merged: BTreeMap<u64, u64> = all()
            .filter_map(|(_, k)| if let Kind::Merged(chunks) = k.1 { Some((k.0, chunks)) } else { None })
            .collect();
        let is_in = |id: u64, m: (&u64, &u64)| {
            let (chunk, last) = (last_chunk(id), last_chunk(*m.0));
            id >> TURN < m.0 >> TURN && chunk <= last && chunk + m.1 > last
        };
        let old: Vec<_> = all().filter(|(_, k)| k.1 != Kind::Chunk && merged.iter().any(|m| is_in(k.0, m))).collect();
        if !old.is_empty() {
            // Its name has to be there for good before.
            self.files.sync_folder(&self.log)?;
            old.iter().try_for_each(|(path, _)| self.files.remove(path))?;
            self.files.sync_folder(&self.log)?;
        }
        let gone = |id: &u64| old.iter().any(|(_, k)| k.0 == *id);
        *self.merged.lock().unwrap() = merged.into_iter().filter(|m| !gone(&m.0)).collect();
        Ok(())
    }

    fn path(&self, id: u64, kind: Kind) -> PathBuf {
        let end = match kind {
            Kind::Chunk => "chunk",
            Kind::Index => "index",
            Kind::Segment => "segment",
            Kind::Side => return self.log.join(format!("{:020}.compact.segment", id & !SIDE)),
            Kind::Merged(chunks) => {
                return self.log.join(format!("{:020}.{}.{chunks}.merged", last_chunk(id), id >> TURN));
            }
        };
        self.log.join(format!("{id:020}.{end}"))
    }

    /// The names the segment's own file can have.
    fn own(&self, id: u64) -> Vec<PathBuf> {
        match self.merged.lock().unwrap().get(&id) {
            _ if id >= SIDE => vec![self.path(id, Kind::Side)],
            Some(chunks) => vec![self.path(id, Kind::Merged(*chunks))],
            None => vec![self.path(id, Kind::Segment), self.path(id, Kind::Index)],
        }
    }

    /// A new file for old records. Nobody reads them now, so they do not take the memory of others.
    fn create_quietly(&self, id: u64, path: PathBuf, size: u64) -> io::Result<Box<dyn Sink + '_>> {
        let path = path.with_extension("new");
        let file = self.files.open(&path, true)?;
        file.reserve(size, false)?;
        let (index, recent, buf, chunks) = (false, false, Buf::new(STEP), id..=id);
        Ok(Box::new(Growing { disk: self, path, file, chunks, index, pieces: 1, recent, buf, have: 0, at: 0 }))
    }

    /// Replaces the list atomically. Its name has to survive a power cut before any more files change.
    fn save_sides(&self, list: &[u8]) -> io::Result<()> {
        let (path, whole) = (self.log.join(SIDES), self.log.join(SIDES).with_extension("new"));
        let file = self.files.open(&whole, false)?;
        file.write(0, list, false)?;
        if file.size()? != list.len() as u64 {
            file.resize(list.len() as u64)?;
        }
        file.sync()?;
        drop(file);
        self.files.rename(&whole, &path)?;
        // From here on it may count, so nothing can be given up any more, whatever the reason is.
        self.files.sync_folder(&self.log).map_err(|e| io::Error::other(e.to_string()))?;
        Ok(())
    }

    /// Whether everything is on disk for certain that was decided before the first of these calls.
    fn is_flushed(&self, id: u64) -> bool {
        let mut waits = self.waits.lock().unwrap();
        if self.durable || waits.as_ref().is_some_and(|w| w.0 == id && w.1.load(Relaxed)) {
            *waits = None;
            return true;
        }
        if waits.as_ref().is_none_or(|w| w.0 != id) {
            let (last, chunk) = (self.flights.lock().unwrap().count, self.chunks.lock().unwrap().newest);
            let there = Arc::new(AtomicBool::new(false));
            self.behind.lock().unwrap().waiting.push((last, chunk, there.clone()));
            *waits = Some((id, there));
            self.written.notify_one();
        }
        false
    }

    /// Opens the file of a chunk, if there is one, for groups that get there in this way.
    fn open_chunk(&self, number: u64, way: Way) -> io::Result<Chunk> {
        let file = self.files.open(&self.path(number, Kind::Chunk), way != Way::Copy)?;
        file.mark(true);
        let (space, end) = (AtomicU64::new(self.size), AtomicU64::new(0));
        Ok(Chunk { file, way, space, end, around: AtomicBool::new(false) })
    }

    /// A file for new groups that is not in memory. Even if there is no space for it, everybody can still read, and old records can go.
    fn open_plain(&self, number: u64) -> io::Result<Chunk> {
        let chunk = self.open_chunk(number, self.plain())?;
        if !chunk.file.reserve(self.size, false).unwrap_or(false) {
            chunk.space.store(0, Relaxed);
        }
        Ok(chunk)
    }

    /// How groups get into a file that is not in memory.
    fn plain(&self) -> Way {
        if self.durable { Way::Write } else { Way::Copy }
    }

    // ---- The journal.

    /// Reads the journal from behind the last segment on: every chunk with all groups in it that are complete. `span` is that of the run that
    /// wrote the end of this segment. Not all of it has to count, and `go_on` wants to know how much does.
    ///
    /// What is found may only depend on what lies there, never on the settings of today. Earlier starts have read the same, and the runs after
    /// them were built on that.
    pub fn recover(&self, segment: u64, mut span: u64) -> io::Result<Vec<(u64, Vec<Kept>)>> {
        // What was not flushed is read from the memory of the system. A direct read would wait until the disk has it.
        let direct = self.flushed() == u64::MAX;
        let look = |number| {
            let path = self.path(number, Kind::Chunk);
            let Some(size) = self.files.size(&path)? else { return Ok(None) };
            self.files.settle(&path)?;
            let file = if direct { self.files.open(&path, true)? } else { self.files.look(&path)? };
            let parts = file.parts()?;
            if !direct {
                parts.iter().for_each(|p| file.expect(p));
            }
            io::Result::Ok(Some((file, size, parts)))
        };
        let (mut next, mut found) = (look(segment + 1)?, Vec::new());
        for number in segment + 1.. {
            let Some((file, size, parts)) = next else { break };
            // Meanwhile the disk can work on the one behind it.
            next = look(number + 1)?;
            let place = Place { chunk: number, pos: 0 };
            let reader = Reader { file, place, size, parts, ahead: Buf::new(STEP), from: 0, have: 0 };
            let mut groups = Vec::new();
            let end = reader.all(&mut span, &mut groups)?;
            // No write goes to a chunk before something is in the one before it.
            if groups.is_empty() {
                break;
            }
            let chunk = self.open_chunk(number, self.plain())?;
            chunk.end.store(end, Relaxed);
            self.chunks.lock().unwrap().files.insert(number, Arc::new(chunk));
            found.push((number, groups));
        }
        Ok(found)
    }

    /// After `recover`: the journal ends with the chunk `last`, and the next run begins behind it.
    pub fn go_on(&self, segment: u64, last: u64) -> io::Result<()> {
        let mut chunks = std::mem::take(&mut *self.chunks.lock().unwrap());
        // Behind the end there may be a run that does not count.
        chunks.files.retain(|number, _| *number <= last);
        (chunks.newest, chunks.made) = (last, last + 1);
        let (mut files, mut indexes) = (BTreeSet::new(), BTreeSet::new());
        for path in self.files.list(&self.log)? {
            match kind(&path) {
                Some((id, Kind::Chunk)) => drop(files.insert(id)),
                Some((id, Kind::Index)) => drop(indexes.insert(id)),
                _ => {}
            }
        }
        // Such files are as good as new, if they have the right size. The others cannot wait for their next use, because soon there will be chunks
        // with their numbers. Neither can those of a run that did not write all blocks before, if that is needed now.
        let flushed = self.flushed();
        let good = !self.durable || flushed == u64::MAX;
        for number in files.split_off(&(last + 1)) {
            let path = self.path(number, Kind::Chunk);
            // The last run can have sent records right from this file, and a slow client still waits for them: see `discard`.
            let is_free = || {
                let file = self.files.open(&path, self.durable)?;
                Ok::<_, io::Error>(file.direct() || file.reserve(self.size, true).unwrap_or(false))
            };
            if !good || self.files.size(&path)? != Some(self.size) || !is_free()? {
                self.files.remove(&path)?;
            } else if number == last + 1 {
                files.insert(number);
            } else {
                chunks.spare.push(number);
            }
        }
        // Nothing is ever written behind the end of the last run. Without this every start would take the space of a whole chunk, and on a full disk a
        // few of them in a row would leave none for the next one.
        if let Some(c) = chunks.files.get(&last) {
            let end = c.end.load(Relaxed).next_multiple_of(BLOCK as u64);
            if end < self.files.size(&self.path(last, Kind::Chunk))?.unwrap_or(0) {
                self.files.open(&self.path(last, Kind::Chunk), true)?.resize(end)?;
            }
        }
        match self.open_plain(last + 1) {
            Err(e) if is_full(&e) => {}
            next => {
                if !files.contains(&(last + 1)) {
                    // The first writes go to a file whose blocks were not written before, so that nobody has to wait for that.
                    chunks.fresh = self.durable.then_some(last + 1);
                }
                chunks.files.insert(last + 1, Arc::new(next?));
            }
        }
        // Nobody knows yet how much will come, unless every load counts as heavy.
        chunks.heavy = (!self.durable && self.heavy == 0.0).then(|| self.files.clock());
        // Whatever an earlier run wrote may still be on its way to the disk. More is built on it now, so all of it has to be there before anything
        // else is on disk for certain.
        let mut behind = Behind { names: true, ..Default::default() };
        let zero = Duration::ZERO;
        behind.files.extend(chunks.files.range(..=last).map(|(number, c)| (*number, (zero, c.file.clone()))));
        behind.sure.extend(behind.files.keys());
        for id in self.list()?.into_iter().filter(|id| last_chunk(*id) > flushed) {
            let index = indexes.contains(&id);
            if index {
                behind.files.insert(id, (zero, self.open_chunk(id, self.plain())?.file));
            }
            let path = self.path(id, if index { Kind::Index } else { Kind::Segment });
            let file = self.files.open(&path, false)?;
            // It was found to be sound.
            file.mark(true);
            behind.segments.push(Closed { chunks: id..=id, index, path, file, old: Vec::new(), since: zero });
        }
        // Up to the last segment, only an index still needs the file of its chunk.
        behind.old = files.range(..=segment).filter(|id| !indexes.contains(id)).copied().collect();
        *self.chunks.lock().unwrap() = chunks;
        if !self.durable {
            if flushed == u64::MAX {
                // The last run waited for the disk, but it can have been killed before it had the names of its last files.
                self.files.sync_folder(&self.log)?;
                self.mark(segment)?;
            }
            *self.behind.lock().unwrap() = behind;
            return Ok(());
        }
        self.flush_all(&mut behind)?;
        // The note says that too, or there is none. It stays, because a later run with the other promise has to write one, also when the disk is full.
        let is_there = self.files.size(&self.data.join(FLUSHED))?.is_some();
        if flushed < u64::MAX || !is_there {
            self.mark(if self.doubt() { DOUBT } else { u64::MAX })
                .or_else(|e| if is_there || !is_full(&e) { Err(e) } else { Ok(()) })?;
        }
        Ok(())
    }

    /// Begins the run with its first group. If there is no space for it, it waits until `tend` can make its file, and all other groups wait for that
    /// file too. So the server also starts on a full disk: consumers need that, and only then can old records go.
    pub fn start(&self, first: Write) -> io::Result<()> {
        let number = first.place.chunk;
        let chunk = self.chunks.lock().unwrap().files.get(&number).cloned();
        let result = match &chunk {
            Some(_) => self.write(&first).and_then(|_| self.begun()),
            None => Err(io::ErrorKind::StorageFull.into()),
        };
        let c = &mut *self.chunks.lock().unwrap();
        match (result, chunk) {
            (Ok(()), Some(chunk)) => drop(self.signs.files.lock().unwrap().insert(number, chunk.way)),
            (Err(e), _) if !is_full(&e) => return Err(e),
            (_, chunk) => {
                if chunk.is_some() {
                    self.files.remove(&self.path(number, Kind::Chunk))?;
                }
                (c.newest, c.since, c.fresh) = (number - 1, None, None);
                c.files.remove(&number);
                c.again.insert(number);
                *self.first.lock().unwrap() = Some(first);
            }
        }
        Ok(())
    }

    /// Whether something can be missing that was confirmed, because of a run that did not wait for the disk.
    pub fn doubt(&self) -> bool {
        self.doubt.load(Relaxed)
    }

    /// The first group of the run is there. If the run waits for the disk, that group has settled the doubt for good.
    fn begun(&self) -> io::Result<()> {
        if self.durable && self.doubt.swap(false, Relaxed) {
            // Without that, the next start only has the same doubt again.
            return self.mark(u64::MAX).or_else(|e| if is_full(&e) { Ok(()) } else { Err(e) });
        }
        Ok(())
    }

    /// Nobody gets to know the first file of the run before its first group is in it.
    fn lead(&self, number: u64, chunk: Chunk) -> io::Result<Chunk> {
        let mut first = self.first.lock().unwrap();
        if let Some(write) = first.as_ref().filter(|w| w.place.chunk == number) {
            chunk.around.store(true, Relaxed);
            chunk.end.store(write.len as u64, Relaxed);
            chunk.file.gather(0, &write.pieces, self.durable)?;
            self.wrote(write.place, &chunk);
            *first = None;
            self.begun()?;
        }
        Ok(chunk)
    }

    /// The bytes that all files of the log take.
    pub fn log_size(&self) -> io::Result<u64> {
        // Files come and go all the time.
        let sizes = self.files.list(&self.log)?.into_iter().map(|p| Ok(self.files.size(&p)?.unwrap_or(0)));
        sizes.sum()
    }

    pub fn free(&self) -> Option<u64> {
        Some(self.files.space(&self.log)?.0)
    }

    /// The most that one segment can take while the files of its chunks are still there.
    fn whole(&self) -> u64 {
        self.segment + self.longest
    }

    /// Looks how much space is left, and returns whether that has changed what may go on.
    ///
    /// Records in the journal need space once more, for their segment. Without it their chunks cannot go, and then there is soon no place for any
    /// change, not even for those that let old records go: the server could never help itself. So the last space is not for new records. It is for
    /// the chunks of those that are taken already, for one segment after the other, and for what each of them leaves behind.
    pub fn look_for_space(&self) -> bool {
        let before = self.signs.space();
        // Going back takes a bit more, so that it does not change all the time.
        let more = |space| if before >= space { self.longest } else { 0 };
        let space = match self.files.space(&self.log) {
            _ if self.full.load(Relaxed) > 0 => Space::Nothing,
            None => Space::Enough,
            Some((free, all)) => {
                let c = self.chunks.lock().unwrap();
                let space = |(_, chunk): (&u64, &Arc<Chunk>)| chunk.space.load(Relaxed);
                let ready: u64 = c.files.range(c.newest + 1..).map(space).sum();
                let waits: u64 = c.files.range(..=c.newest).map(space).sum();
                // What waits for the journal, the batch that made it so much, and as much again for what stays empty at the ends of chunks.
                let next = (2 * (self.queue + self.longest)).saturating_sub(ready);
                let least = next + self.whole() + waits / 4 + (all / 50).min(OTHERS);
                let little = least + (all / 20).clamp(2 * self.longest, (2 * self.longest).max(EARLIER));
                match free {
                    f if f < least + more(Space::Nothing) => Space::Nothing,
                    f if f < little + more(Space::Little) => Space::Little,
                    _ => Space::Enough,
                }
            }
        };
        self.signs.set_space(space)
    }

    /// The first chunk of the run, as soon as a better one is ready. There is no reason to stay in it any longer. Says it once.
    pub fn stale(&self) -> Option<u64> {
        let mut c = self.chunks.lock().unwrap();
        let (made, better) = (c.made, !self.is_loaded(&c));
        c.fresh.take_if(|f| better && made > *f)
    }

    /// Whether the present chunk is full sooner than the disk should have to write all blocks of the next one.
    fn is_loaded(&self, c: &Chunks) -> bool {
        let Some(since) = c.since else { return false };
        let (time, used) = (self.files.clock() - since, c.files.get(&c.newest).map_or(0, |c| c.end.load(Relaxed)));
        // A few groups say nothing yet, but the last chunk does.
        let soon = used > self.size / 16 && used as f64 / time.as_secs_f64() > self.size as f64 / LONG.as_secs_f64();
        time < LONG && (soon || !c.pace.is_zero() && c.pace < LONG)
    }

    /// Whether records of this segment are in the file of its chunk.
    fn needs_chunk(&self, id: u64) -> io::Result<bool> {
        Ok(id >> TURN == 0 && self.files.size(&self.path(id, Kind::Segment))?.is_none())
    }

    /// Files of chunks that nobody needs any more are kept for the next chunks, or can go.
    fn discard(&self, old: impl IntoIterator<Item = u64>) -> io::Result<()> {
        for number in old {
            let path = self.path(number, Kind::Chunk);
            let is_free = |c: &Chunks| {
                c.hand == Some(number) || [&c.full, &c.ring, &c.spare, &c.waste].iter().any(|l| l.contains(&number))
            };
            // An earlier try can have come this far.
            if is_free(&self.chunks.lock().unwrap()) {
                continue;
            }
            let Some(size) = self.files.size(&path)? else { continue };
            let lent = self.lent.lock().unwrap().get(&number).is_some_and(|f| f.strong_count() > 0);
            if lent {
                // Without its name the file stays only for those who have it.
                self.files.remove(&path)?;
            }
            self.lent.lock().unwrap().remove(&number);
            if lent {
                continue;
            }
            // The last writes of a chunk can go beyond its end. If somebody can still have its memory, that has to wait.
            let file = if self.durable { Some(self.files.open(&path, true)?) } else { None };
            if size > self.size
                && let Some(f) = &file
            {
                f.resize(self.size)?;
            }
            let mut c = self.chunks.lock().unwrap();
            // Records that were sent right from the file can wait a while for a slow client, and until then nobody may change these pages of the
            // system. A direct write takes them out of the file. For all others somebody has to do it first: see `tend`.
            let list = match file.map(|f| f.direct()) {
                _ if size < self.size => &mut c.waste,
                Some(true) if c.spare.len() < SPARE => &mut c.spare,
                Some(true) => &mut c.waste,
                _ => &mut c.full,
            };
            list.push(number);
        }
        self.changed.notify_all();
        Ok(())
    }

    /// Records that everything up to this segment is on disk.
    fn mark(&self, note: u64) -> io::Result<()> {
        let mut b = note.to_le_bytes().to_vec();
        b.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
        let path = self.data.join(FLUSHED);
        // So few bytes are written completely or not at all. Only the first time needs care, because the file could exist without them.
        let first = self.files.size(&path)?.is_none();
        let to = if first { path.with_extension("new") } else { path.clone() };
        let file = self.files.open(&to, false)?;
        file.write(0, &b, false)?;
        file.sync()?;
        if first {
            self.files.rename(&to, &path)?;
            self.files.sync_folder(&self.data)?;
        }
        self.flushed.store(if note == DOUBT { u64::MAX } else { note }, Relaxed);
        Ok(())
    }

    /// The next chunk that needs a file.
    fn missing(&self, c: &Chunks) -> Option<u64> {
        let (next, ahead) = (c.made.max(c.newest) + 1, if self.durable { 2 } else { 3 });
        c.again.first().copied().or_else(|| (next <= c.newest + ahead).then_some(next))
    }

    /// Makes the file for a chunk from an old one, that may be one of the ring, or a new one. Groups will get into it in this way, or are copied if
    /// they cannot be put there. If writes wait for the disk, all its blocks are written once.
    fn make(
        &self,
        number: u64,
        old: Option<u64>,
        ring: bool,
        way: Way,
        pause: impl Fn() -> Option<Duration>,
    ) -> io::Result<Chunk> {
        let path = self.path(number, Kind::Chunk);
        match old {
            Some(old) if old == number => {}
            Some(old) => self.name(&self.path(old, Kind::Chunk), &path)?,
            None => self.make_new(&path, pause)?,
        }
        if way == Way::Put {
            let chunk = self.open_chunk(number, way)?;
            if ring || chunk.file.reserve(self.size, true).unwrap_or(false) {
                return Ok(chunk);
            }
        }
        let chunk = self.open_plain(number)?;
        self.lengthen(&chunk);
        Ok(chunk)
    }

    /// Whether long batches would fill more of the file than there is space for.
    fn is_short(&self, chunk: &Chunk) -> bool {
        chunk.way == Way::Copy && chunk.space.load(Relaxed) < self.longest
    }

    /// Long batches fill the whole of a file that stays. Without space for all of it, the file system would look for some page by page while they
    /// are written, and every write would take a quarter longer.
    fn lengthen(&self, chunk: &Chunk) {
        if !self.is_tight()
            && self.signs.long.load(Relaxed)
            && self.is_short(chunk)
            && chunk.file.reserve(self.longest, false).unwrap_or(false)
        {
            chunk.space.store(self.longest, Relaxed);
        }
    }

    /// `pause` says how long to wait after each step, or that the disk has no time for this. See the head of this file.
    fn make_new(&self, path: &Path, pause: impl Fn() -> Option<Duration>) -> io::Result<()> {
        let new = path.with_extension("new");
        let file = self.files.open(&new, true)?;
        file.reserve(self.size, false)?;
        if self.durable {
            let mut zeros = Buf::new(STEP);
            zeros.fill(0);
            for at in (0..self.size).step_by(STEP) {
                let Some(pause) = pause() else { break };
                let n = (self.size - at).min(STEP as u64) as usize;
                file.write(at, &zeros[..n], false)?;
                if !pause.is_zero() {
                    if (at + n as u64).is_multiple_of(FLUSH) {
                        file.sync()?;
                    }
                    self.files.wait(pause);
                }
            }
            file.sync()?;
        }
        self.name(&new, path)
    }

    /// Gives a file of the journal its name.
    fn name(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.files.rename(from, to)?;
        if self.durable {
            return self.files.sync_folder(&self.log);
        }
        self.behind.lock().unwrap().names = true;
        Ok(())
    }

    /// Looks after the files of the journal for as long as the server runs, and calls `made` after each new one.
    pub fn make_ready(&self, made: impl Fn(), looked: impl Fn()) {
        let (mut told, mut quiet, mut waits) = (false, false, 0);
        loop {
            let result = self.tend(quiet);
            let waited = std::mem::replace(&mut waits, result.as_ref().is_err_and(is_full).into());
            self.full.fetch_add(waits, Relaxed);
            self.full.fetch_sub(waited, Relaxed);
            looked();
            match result {
                Ok(true) => {
                    (told, quiet) = (false, false);
                    made();
                }
                Ok(false) => {
                    let c = self.chunks.lock().unwrap();
                    let time = match c.heavy.is_some() || !c.ring.is_empty() {
                        // Somebody else can have made room.
                        _ if self.signs.space() != Space::Enough => Duration::from_secs(1),
                        true => KEEP,
                        false if c.spare.len() > SPARE => QUIET,
                        false if c.memory.is_empty() => Duration::MAX,
                        false => LONG_REST,
                    };
                    let nothing = |c: &mut Chunks| {
                        self.missing(c).is_none()
                            && c.waste.is_empty()
                            && c.full.iter().all(|n| c.memory.contains_key(n))
                    };
                    quiet = self.changed.wait_timeout_while(c, time, nothing).unwrap().1.timed_out();
                }
                Err(e) => {
                    if !std::mem::replace(&mut told, true) {
                        eprintln!("No new file for the journal: {e}. Producers wait once the last one is full.");
                    }
                    thread::sleep(Duration::from_secs(1));
                }
            }
        }
    }

    /// Whether there is something to do for `tend`.
    pub fn is_untidy(&self) -> bool {
        let c = self.chunks.lock().unwrap();
        let there = c.full.iter().any(|n| !c.memory.contains_key(n)) || self.is_tight() && !c.spare.is_empty();
        self.missing(&c).is_some() || !c.waste.is_empty() || there
    }

    /// Whether files that wait for their next use should give their space back.
    fn is_tight(&self) -> bool {
        self.signs.space() != Space::Enough
    }

    /// Makes one more chunk ready, or deletes a file that nobody needs. After a quiet time one of those goes that are there without need. False if there
    /// is nothing to do.
    pub fn tend(&self, quiet: bool) -> io::Result<bool> {
        let mut c = self.chunks.lock().unwrap();
        let spare = if self.is_tight() { 0 } else { SPARE };
        let now = self.files.clock();
        c.heavy = c.heavy.filter(|t| !quiet && now - *t < KEEP);
        // Somebody can still be putting a group into the chunk before the newest one. Whatever goes round does not rest.
        let full = ..c.newest.saturating_sub(1);
        if c.heavy.is_none() && c.cold < full.end {
            let from = std::mem::replace(&mut c.cold, full.end);
            let rests: Vec<_> = c.memory.range(from..full.end).map(|m| m.1.map.clone()).collect();
            drop(c);
            rests.iter().for_each(|m| m.rest());
            drop(rests);
            c = self.chunks.lock().unwrap();
        }
        if self.signs.long.load(Relaxed) {
            // Those that were made before it was known how long the batches are.
            let ready: Vec<_> = c.files.range(c.newest..).map(|f| f.1.clone()).filter(|f| self.is_short(f)).collect();
            if !ready.is_empty() {
                drop(c);
                ready.iter().for_each(|f| self.lengthen(f));
                c = self.chunks.lock().unwrap();
            }
        }
        let unused = self.go_round(&mut c, full);
        if !unused.is_empty() {
            drop(c);
            drop(unused);
            c = self.chunks.lock().unwrap();
        }
        // An earlier run can have made a file with this number ahead of time. If that one has to go, it goes first, or it would take the new one with it.
        let missing = self.missing(&c).filter(|n| !c.waste.contains(n));
        // The next chunk can still come first, if there is a file for it.
        if (missing.is_none() || c.made > c.newest && c.ring.is_empty() && c.spare.is_empty())
            && let Some(i) = c.full.iter().position(|n| !c.memory.contains_key(n))
        {
            let number = c.full.remove(i);
            if c.spare.len() >= spare {
                c.waste.push(number);
                return Ok(true);
            }
            c.hand = Some(number);
            drop(c);
            let empty = || {
                let file = self.files.open(&self.path(number, Kind::Chunk), true)?;
                if file.size()? > self.size {
                    file.resize(self.size)?;
                }
                file.reserve(self.size, true)
            };
            let result = empty();
            c = self.chunks.lock().unwrap();
            c.hand = None;
            // If the system could not take its pages out of the file, nobody may write there: see `discard`.
            if result.unwrap_or(false) { &mut c.spare } else { &mut c.waste }.push(number);
            return Ok(true);
        }
        if let Some(number) = missing {
            // A file that an earlier run has made ahead of time has its number already.
            let own = c.spare.iter().position(|n| *n == number);
            let free = own.or(c.spare.len().checked_sub(1));
            // Long batches need not be copied once more. And when little comes, it is not worth it to keep files in memory.
            let is_plain = self.durable || self.signs.long.load(Relaxed) || c.heavy.is_none();
            let way = if is_plain { self.plain() } else { Way::Put };
            let from = if own.is_none() && !is_plain { c.ring.pop() } else { None };
            c.low.1 = c.low.1.min(c.ring.len());
            let (old, now) = (from.or_else(|| free.map(|i| c.spare.remove(i))), self.files.clock());
            c.again.remove(&number);
            (c.made, c.hand) = (c.made.max(number), old);
            let waits = c.files.range(..=c.newest).next().is_some();
            let maps = old.is_none() && c.maps.is_none_or(|t| now - t > MAPS);
            if maps {
                c.maps = Some(now);
            }
            drop(c);
            if maps {
                self.files.read_maps(&self.log);
            }
            let pause = || {
                let c = self.chunks.lock().unwrap();
                let soon = number <= c.newest + 1 || self.signs.hurry.load(Relaxed);
                (!self.is_loaded(&c)).then_some(if soon { Duration::ZERO } else { PAUSE })
            };
            // While a chunk waits for its segment, the space for that is not for the next chunk. Without the segment nothing could go. If there is too
            // little for both, a file that nobody needs is worth more as space. If nothing waits, the next chunk has the change that lets old records go.
            let own = if old.is_some() { self.size } else { 0 };
            let hold = if waits { self.whole() } else { 0 };
            let space = match self.files.space(&self.log) {
                Some((free, _)) if free + own < self.size + hold => Err(io::ErrorKind::StorageFull.into()),
                _ => Ok(()),
            };
            let result = space.and_then(|_| self.make(number, old, from.is_some(), way, pause));
            let result = result.and_then(|chunk| self.lead(number, chunk));
            // After a pause its pages are on the disk.
            let clean = |c: &Chunk| c.file.behind().is_some_and(|b| b < self.size / 4);
            let clean = from.is_some() && result.as_ref().is_ok_and(clean);
            c = self.chunks.lock().unwrap();
            c.hand = None;
            match result {
                Ok(chunk) => {
                    if let Some(memory) = from.and_then(|n| c.memory.remove(&n)) {
                        if clean {
                            memory.map.renew();
                        }
                        c.memory.insert(number, memory);
                    }
                    self.signs.files.lock().unwrap().insert(number, chunk.way);
                    c.files.insert(number, Arc::new(chunk));
                    return Ok(true);
                }
                Err(e) => {
                    c.again.insert(number);
                    drop(c);
                    let _ = self.files.remove(&self.path(number, Kind::Chunk).with_extension("new"));
                    self.discard(old.filter(|n| *n != number))?;
                    c = self.chunks.lock().unwrap();
                    c.spare.extend(old.filter(|n| *n == number));
                    // Whatever nobody needs can make room for it.
                    if is_full(&e) {
                        let c = &mut *c;
                        c.waste.append(&mut c.spare);
                        c.waste.extend(c.full.extract_if(.., |n| !c.memory.contains_key(n)));
                    }
                    if c.waste.is_empty() {
                        return Err(e);
                    }
                }
            }
        }
        let number = match c.waste.pop() {
            Some(number) => number,
            None if (quiet || spare == 0) && c.spare.len() > spare => c.spare.pop().unwrap(),
            None => return Ok(false),
        };
        c.hand = Some(number);
        drop(c);
        let result = self.files.remove(&self.path(number, Kind::Chunk));
        let mut c = self.chunks.lock().unwrap();
        c.hand = None;
        if let Err(e) = result {
            c.waste.push(number);
            return Err(e);
        }
        drop(c);
        // Without the first promise nobody waits for the disk. But somebody may need the next file.
        if self.durable {
            self.files.wait(BREAK);
        }
        Ok(true)
    }

    /// Whatever is accepted already comes before files for what may come. If there is no space for it, the last file goes that was made ahead of time.
    /// False if there is none.
    pub fn give_back(&self) -> io::Result<bool> {
        let mut c = self.chunks.lock().unwrap();
        let last = {
            let mut files = self.signs.files.lock().unwrap();
            let last = files.last_key_value().map_or(0, |f| *f.0);
            if last <= self.signs.at.load(Relaxed).max(c.newest) {
                return Ok(false);
            }
            files.remove(&last);
            last
        };
        c.again.insert(last);
        // The space comes back when nobody has the file any more. And its name has to be gone before there is a new one.
        drop((c.files.remove(&last), c.memory.remove(&last)));
        self.files.remove(&self.path(last, Kind::Chunk))?;
        Ok(true)
    }

    /// Files whose memory nobody has any more go back into the ring. If it does not need as many, the memory of the others is returned.
    fn go_round(&self, c: &mut Chunks, full: RangeTo<u64>) -> Vec<Memory> {
        let Chunks { full: old, ring, memory, .. } = c;
        for (number, _) in memory.range(full).filter(|m| !m.1.odd && m.1.map.is_free()) {
            if let Some(i) = old.iter().position(|n| n == number) {
                ring.push(old.remove(i));
            }
        }
        let now = self.files.clock();
        let mut rest = if c.heavy.is_none() || self.is_tight() { c.ring.len() } else { 0 };
        if now - c.low.0 >= KEEP {
            rest = rest.max(c.low.1);
            c.low = (now, c.ring.len());
        }
        // Everything together can also be too much.
        let (mut there, most) = (c.there().0, self.ring.load(Relaxed));
        while rest < c.ring.len() && there > most {
            there -= c.memory[&c.ring[rest]].full;
            rest += 1;
        }
        c.low.1 = c.low.1.min(c.ring.len() - rest);
        c.full.extend(c.ring.drain(..rest));
        let unused = |n: &u64, m: &mut Memory| m.map.is_free() && c.full.contains(n);
        c.memory.extract_if(full, unused).map(|m| m.1).collect()
    }

    /// The file for a write of this length.
    fn chunk(&self, place: Place, len: u64) -> Arc<Chunk> {
        let mut c = self.chunks.lock().unwrap();
        if place.chunk > c.newest {
            let (now, last) = (self.files.clock(), c.files.get(&c.newest).map_or(0, |c| c.end.load(Relaxed)));
            let pace = c.since.replace(now).map(|t| now - t);
            (c.newest, c.pace) = (place.chunk, pace.unwrap_or_default());
            let speed = pace.map_or(0.0, |p| last as f64 / p.as_secs_f64());
            if !self.durable && speed > if c.heavy.is_some() { self.heavy / 2.0 } else { self.heavy } {
                c.heavy = Some(now);
            }
            let disk = Some(self.signs.disk.load(Relaxed) as f64).filter(|d| *d > 0.0).unwrap_or(DISK);
            c.plain = c.files.get(&place.chunk).is_some_and(|c| c.way == Way::Copy);
            c.fast = c.plain && speed > FAST * disk;
            self.changed.notify_all();
            if c.fast {
                drop(c);
                // The next segment need not wait until somebody looks how much there is.
                self.behind.lock().unwrap().much.get_or_insert(now);
                c = self.chunks.lock().unwrap();
            }
        }
        let chunk = c.files.get(&place.chunk).expect("a write to a chunk without a file").clone();
        chunk.end.fetch_max(place.pos + len, Relaxed);
        chunk
    }

    // ---- Writes.

    pub fn load(&self) -> Load {
        let room = self.files.room();
        let chunks = self.chunks.lock().unwrap();
        let ((there, mut used), ahead) = (chunks.there(), self.work.lock().unwrap().ahead.values().sum());
        let (plain, fast) = (chunks.plain, chunks.fast);
        drop(chunks);
        // What everybody else has written waits for the disk too, and so do segments. Files in memory do not, as long as all of it together stays
        // below the level where the system begins to write.
        let others = room.used.saturating_sub(there);
        let mut most = (room.most - room.most / FREE).saturating_sub(others).max(self.least);
        self.ring.store(most, Relaxed);
        let mut much = others > room.most / EARLY;
        let holds = plain && room.used > room.most + (room.high - room.most) / 4;
        if plain {
            used = used.max(room.used);
            // Somebody else can have filled all of it. A little can always go, and then the system decides who has to wait.
            most = if room.high == 0 { u64::MAX / 2 } else { room.high.max(used + self.least / 4) };
            // From some level on the system writes by itself, but that is too late if much comes at once.
            much = fast || room.used > LITTLE * self.size;
        }
        let mut b = self.behind.lock().unwrap();
        b.much = much.then(|| b.much.unwrap_or_else(|| self.files.clock()));
        if b.much.is_some() {
            self.early.notify_one();
        }
        drop(b);
        let (done, busy) = {
            let w = self.work.lock().unwrap();
            (w.done, w.busy)
        };
        Load { plain, used, most, waits: used.saturating_sub(ahead), sent: room.sent, holds, done, busy }
    }

    /// The disk has written so many bytes since this time, for this segment if that does not exist yet. If it wrote for others as well, their time
    /// counts only once.
    fn wrote_since(&self, begin: Duration, bytes: u64, segment: Option<u64>) {
        let now = self.files.clock();
        let w = &mut *self.work.lock().unwrap();
        w.busy += now.saturating_sub(begin.max(w.until));
        (w.done, w.until) = (w.done + bytes, w.until.max(now));
        if let Some(id) = segment {
            *w.ahead.entry(id).or_default() += bytes;
        }
    }

    /// Puts a group together in its file, has the system copy it there, or begins to write it. That goes on by itself, and `back` says when it is over.
    pub fn begin(&self, job: Job) -> Begun {
        let (place, way) = (job.place, job.way);
        let chunk = self.chunk(place, job.len as u64);
        let in_file = if way == Way::Put { self.memory(&chunk, place, job.len) } else { None };
        let there = in_file.is_some();
        chunk.around.fetch_or(!there, Relaxed);
        let recent = way == Way::Write && chunk.file.direct();
        let memory = in_file.or_else(|| self.recent.as_ref().filter(|_| recent)?.ring.take(job.len));
        let (write, mut group) = job.write(memory);
        if there || way == Way::Copy {
            let done = match way {
                Way::Copy => chunk.file.gather(place.pos, &write.pieces, false),
                _ => chunk.file.filled(place.pos, &write.pieces[0]),
            };
            return match done {
                Ok(()) => {
                    self.wrote(place, &chunk);
                    if way == Way::Copy {
                        let file: Arc<dyn Source> = chunk.file.clone();
                        group.leave(&file, self.long);
                    }
                    Begun::Over(group)
                }
                Err(e) => Begun::Failed(self.enter(write, group), e),
            };
        }
        let bytes = write.pieces[0].clone();
        self.remember((place.chunk, true), place.pos, bytes.place(), bytes.len());
        let number = self.enter(write, group);
        match chunk.file.clone().send(place.pos, bytes, self.durable, number) {
            Ok(()) => Begun::Sent,
            Err(e) => Begun::Failed(number, e),
        }
    }

    /// These bytes of a file lie in the ring, if they have a place there.
    fn remember(&self, file: recent::File, at: u64, place: Option<u64>, len: usize) {
        if let (Some(recent), Some(place)) = (&self.recent, place) {
            recent.put(file, at, (place, len));
        }
    }

    /// Memory for what goes to a file, in the ring if somebody may soon ask for it.
    fn buffer(&self, len: usize, recent: bool) -> Buf {
        let ring = self.recent.as_ref().filter(|_| recent).map(|r| &r.ring);
        ring.and_then(|r| r.take(len)).unwrap_or_else(|| Buf::new(len))
    }

    fn forget(&self, file: recent::File) {
        self.recent.iter().for_each(|r| r.forget(file));
    }

    /// Looks after the memory for recent records until the server ends.
    pub fn keep(&self) {
        let Some(recent) = &self.recent else { return };
        loop {
            recent.ring.wait(if recent.tend() { SOON } else { LATER });
        }
    }

    /// The memory for a group in its file.
    fn memory(&self, chunk: &Chunk, place: Place, len: usize) -> Option<Buf> {
        let known = self.chunks.lock().unwrap().memory.get(&place.chunk).map(|m| m.map.clone());
        let map = known.or_else(|| {
            let new = Memory { map: chunk.file.map(self.longest)?, full: 0, odd: false };
            Some(self.chunks.lock().unwrap().memory.entry(place.chunk).or_insert(new).map.clone())
        });
        // Those that come last, and large batches, can need more space than a chunk usually has.
        let end = place.pos + len as u64;
        let more = || {
            let size = end.next_multiple_of(self.size).min(self.longest);
            let done = chunk.file.reserve(size, false).unwrap_or(false);
            if done {
                chunk.space.fetch_max(size, Relaxed);
            }
            done
        };
        let map = map.filter(|_| end <= chunk.space.load(Relaxed) || more());
        // SAFETY: the journal gives a place to one group only, and a file is used again once nobody has its memory any more.
        let part = map.and_then(|m| unsafe { m.part(place.pos as usize, len) });
        if part.is_none()
            && let Some(way) = self.signs.files.lock().unwrap().get_mut(&place.chunk)
        {
            // The others need not try it.
            *way = Way::Write;
        }
        part
    }

    fn enter(&self, write: Write, group: Kept) -> u64 {
        let mut f = self.flights.lock().unwrap();
        f.count += 1;
        let number = f.count;
        if write.len <= SMALL && f.all.is_empty() {
            f.lone = Some((number, self.files.clock()));
        }
        f.all.insert(number, (Arc::new(write), group));
        number
    }

    fn leave(&self, number: u64) -> Kept {
        self.flights.lock().unwrap().all.remove(&number).unwrap().1
    }

    /// Waits until some writes are over, and returns their groups. Those that have failed have to be done again.
    pub fn back(&self) -> Vec<Result<Kept, u64>> {
        let over = |(number, result): (u64, io::Result<()>)| {
            result.map_err(|_| number)?;
            let place = {
                let mut f = self.flights.lock().unwrap();
                if let Some((_, begin)) = f.lone.take_if(|l| l.0 == number) {
                    let far = f.learn(self.files.clock().saturating_sub(begin));
                    self.signs.far.store(far, Relaxed);
                }
                f.all[&number].0.place
            };
            let chunk = self.chunks.lock().unwrap().files[&place.chunk].clone();
            self.wrote(place, &chunk);
            Ok(self.leave(number))
        };
        self.files.back().into_iter().map(over).collect()
    }

    /// Does a write once more that has failed.
    pub fn again(&self, number: u64) -> io::Result<Kept> {
        let write = self.flights.lock().unwrap().all[&number].0.clone();
        self.write(&write)?;
        Ok(self.leave(number))
    }

    /// Carries out a write from beginning to end.
    pub fn write(&self, write: &Write) -> io::Result<()> {
        let chunk = self.chunk(write.place, write.len as u64);
        chunk.around.store(true, Relaxed);
        chunk.file.gather(write.place.pos, &write.pieces, self.durable)?;
        self.wrote(write.place, &chunk);
        Ok(())
    }

    /// The next flush has to take this file, if writes do not wait for the disk.
    fn wrote(&self, place: Place, chunk: &Chunk) {
        if !self.durable {
            let new = || (self.files.clock(), chunk.file.clone());
            self.behind.lock().unwrap().files.entry(place.chunk).or_insert_with(new);
            self.written.notify_one();
        }
    }

    /// Flushes behind the writes for as long as the server runs. Only for those that do not wait for the disk.
    pub fn flush(&self) -> io::Result<()> {
        let (mut taken, mut told, mut early) = (Behind::default(), false, 0);
        loop {
            if taken.is_empty() {
                drop(self.written.wait_while(self.behind.lock().unwrap(), |b| b.is_empty()).unwrap());
            }
            let begin = self.files.clock();
            match self.flush_now(&mut taken) {
                Err(e) if is_full(&e) => {
                    if !std::mem::replace(&mut told, true) {
                        eprintln!("The disk is full, so the last records are only safe while the system runs.");
                    }
                }
                result => {
                    result?;
                    told = false;
                }
            }
            // It takes a tenth of the time at most.
            let now = self.files.clock();
            let end = now + ((now - begin) * 9).clamp(REST, LONG_REST);
            while let left = end.saturating_sub(self.files.clock())
                && !left.is_zero()
            {
                let behind = self.behind.lock().unwrap();
                drop(self.early.wait_timeout_while(behind, left, |b| b.next(early).is_none()).unwrap());
                self.write_early(&mut early)?;
            }
        }
    }

    /// Has the disk write the next segment after this one if much waits. Nothing is certain after that, but it is done.
    pub fn write_early(&self, last: &mut u64) -> io::Result<()> {
        let (files, begin) = {
            let b = self.behind.lock().unwrap();
            let Some(s) = b.next(*last) else { return Ok(()) };
            *last = s.id();
            // If it is an index, most of the segment is in the file of its chunk.
            let chunk = b.files.get(last).map(|f| f.1.clone());
            // Since then the disk could have worked on it.
            (Vec::from_iter(chunk.into_iter().chain([s.file.clone()])), s.since.max(b.much.unwrap()))
        };
        let files: Vec<&dyn File> = files.iter().map(|f| &**f).collect();
        let (mut size, mut behind) = (0, 0);
        for file in &files {
            let all = file.size()?;
            (size, behind) = (size + all, behind + file.behind().unwrap_or(all));
        }
        self.on_disk(&files, |all| self.files.bring(all))?;
        // If somebody else had written most of it, this says nothing about the disk.
        if behind > size / 2 {
            self.wrote_since(begin, behind, None);
        }
        Ok(())
    }

    fn on_disk(&self, files: &[&dyn File], work: impl Fn(&[&dyn File]) -> io::Result<()>) -> io::Result<()> {
        // The system can drop what it could not write, so its notes say nothing any more.
        work(files).inspect_err(|_| files.iter().for_each(|f| f.mark(false)))
    }

    /// Makes certain that everything is on disk that was written before. What is left if this fails stays in `taken`.
    pub fn flush_now(&self, taken: &mut Behind) -> io::Result<()> {
        // All writes before this one are over, or their groups do not count yet and so were no reason for anything.
        let first = {
            let f = self.flights.lock().unwrap();
            f.all.first_key_value().map_or(f.count + 1, |w| *w.0)
        };
        {
            let mut b = self.behind.lock().unwrap();
            let b = &mut *b;
            // Not before the lock: while this waits for it, somebody can have noted a later time.
            let now = self.files.clock();
            // The files up to the last segment are those that belong to one.
            let last = b.segments.last().map_or(0, Closed::id);
            for (number, file) in b.files.extract_if(.., |n, f| *n <= last || now - f.0 >= YOUNG) {
                if number > last {
                    b.sure.insert(number);
                }
                taken.files.insert(number, file);
            }
            taken.segments.append(&mut b.segments);
            taken.unused.append(&mut b.unused);
            taken.waiting.append(&mut b.waiting);
            taken.old.append(&mut b.old);
            taken.names |= std::mem::take(&mut b.names);
            taken.left = b.files.first_key_value().map(|f| *f.0);
        }
        self.flush_all(taken)?;
        // The journal says that nobody needs them, but after a power cut that could be missing while it is not on the disk.
        let left = taken.left.unwrap_or(u64::MAX);
        let sure = |last, chunk| last < first && chunk < left;
        let unused: Vec<u64> = taken.unused.iter().filter(|u| sure(u.1, u.2)).map(|u| u.0).collect();
        self.delete(&unused)?;
        taken.unused.retain(|u| !sure(u.1, u.2));
        taken.waiting.extract_if(.., |w| sure(w.0, w.1)).for_each(|w| w.2.store(true, Relaxed));
        Ok(())
    }

    /// Has all chunks, segments and names on disk. Then the files go that were only kept in case of a power cut before that.
    fn flush_all(&self, taken: &mut Behind) -> io::Result<()> {
        let all = taken.files.values().map(|f| &f.1).chain(taken.segments.iter().map(|s| &s.file));
        let all: Vec<&dyn File> = all.map(|f| &**f).collect();
        self.on_disk(&all, |all| self.files.sync(all))?;
        taken.files.clear();
        if taken.names {
            self.files.sync_folder(&self.log)?;
            taken.names = false;
        }
        if let Some(last) = taken.segments.last().filter(|_| !self.durable) {
            self.mark(last.id())?;
        }
        self.discard(taken.segments.drain(..).flat_map(|s| s.old))?;
        self.discard(taken.old.drain(..))
    }

    // ---- Segments.

    /// Deletes segments. The files of their chunks are kept for others.
    fn delete(&self, ids: &[u64]) -> io::Result<()> {
        let mut old = Vec::new();
        for id in ids {
            if self.needs_chunk(*id)? {
                old.push(*id);
            }
            for own in self.own(*id) {
                if self.files.size(&own)?.is_some() {
                    self.files.remove(&own)?;
                }
            }
            self.merged.lock().unwrap().remove(id);
        }
        if old.is_empty() {
            return Ok(());
        }
        // The index has to be gone for good before anything new is written to the file it points to.
        self.files.sync_folder(&self.log)?;
        self.discard(old)
    }

    /// A file that is open for reading, or this one from now on. Everybody gets the same. So it is known whether somebody has it.
    fn known(&self, which: (u64, bool), new: Option<Arc<dyn File>>) -> Option<Arc<dyn File>> {
        let mut open = self.open.lock().unwrap();
        let old = open.iter().position(|o| o.0 == which).map(|i| open.remove(i));
        open.insert(0, old.or(new.map(|f| (which, f)))?);
        let mut count = 0;
        open.retain(|o| {
            count += 1;
            count <= OPEN || Arc::strong_count(&o.1) > 1
        });
        Some(open[0].1.clone())
    }

    /// The segment's own file or the one of its chunk, for reading.
    fn file(&self, id: u64, chunk: bool) -> io::Result<Arc<dyn File>> {
        if let Some(f) = self.known((id, chunk), None) {
            return Ok(f);
        }
        let names = if chunk { vec![self.path(id, Kind::Chunk)] } else { self.own(id) };
        let mut tries = names.iter().map(|p| self.files.look(p));
        let first = tries.next().unwrap();
        let new = first.or_else(|e| tries.next().unwrap_or(Err(e)))?;
        Ok(self.known((id, chunk), Some(new)).unwrap())
    }
}

impl Store for Disk {
    fn list(&self) -> io::Result<Vec<u64>> {
        let files = self.files.list(&self.log)?;
        let own = files.iter().filter_map(|p| kind(p)).filter(|k| !matches!(k.1, Kind::Chunk | Kind::Side));
        let mut all: Vec<u64> = own.map(|k| k.0).collect();
        all.sort_unstable_by_key(|id| last_chunk(*id));
        Ok(all)
    }

    fn create(&self, chunks: RangeInclusive<u64>, index: bool, size: u64) -> io::Result<Box<dyn Sink + '_>> {
        // An earlier try may have stopped after this segment, because the disk was full.
        self.closed.lock().unwrap().retain(|c| c.chunks != chunks);
        self.work.lock().unwrap().ahead.remove(chunks.end());
        let path = self.path(*chunks.end(), if index { Kind::Index } else { Kind::Segment }).with_extension("new");
        // Nobody waits for a segment. So without the first promise it is good enough if the system brings it to the disk when it likes, and until then
        // consumers find it in memory. But that is one more copy, which takes longer than all other work on a record. If the disk is what everybody waits
        // for, or if much waits for it already, the segment goes there directly.
        // An index is small, and until it is there all groups of its chunk stay in memory.
        let (Room { used, most, .. }, (there, waits)) = (self.files.room(), self.chunks.lock().unwrap().there());
        let many = (MANY * self.segment).min(most / 8 * 3);
        let short = self.signs.short.load(Relaxed);
        let direct = !index && (short || most < 4 * self.segment || waits + used.saturating_sub(there) > many);
        let file = self.files.open(&path, self.durable || direct)?;
        file.mark(true);
        // If the system knows no such thing, the writes still can work. Without space nothing stays that somebody else could need.
        if let Err(e) = file.reserve(size, false)
            && is_full(&e)
        {
            drop(file);
            self.files.remove(&path)?;
            return Err(e);
        }
        let pieces = if file.direct() && !self.durable { PIECES } else { 1 };
        // An earlier try may have written something else.
        self.forget((*chunks.end(), false));
        let recent = file.direct();
        let buf = self.buffer(pieces * STEP, recent);
        Ok(Box::new(Growing { disk: self, path, file, chunks, index, pieces, recent, buf, have: 0, at: 0 }))
    }

    fn whole(&self, chunk: u64) -> Option<Bytes> {
        let c = self.chunks.lock().unwrap();
        let (chunk, map) = (c.files.get(&chunk)?.clone(), c.memory.get(&chunk)?.map.clone());
        drop(c);
        if chunk.around.load(Relaxed) {
            return None;
        }
        let len = chunk.end.load(Relaxed) as usize;
        // SAFETY: the chunk is complete, so from now on everybody only reads there.
        let all = unsafe { map.look(len) }?;
        Some(Bytes::new(&Arc::new(all), 0, len))
    }

    fn commit(&self, id: u64) -> io::Result<()> {
        let mut c = self.closed.lock().unwrap().extract_if(.., |c| c.id() == id).next().expect("nobody has made it");
        if self.durable {
            self.files.sync(&[&*c.file])?;
        }
        let path = self.path(id, if c.index { Kind::Index } else { Kind::Segment });
        while let Err(e) = self.files.rename(&c.path, &path) {
            // Maybe there is no space for a longer list of names. Whoever made it can be at the next one already, so this has to work.
            if !is_full(&e) {
                return Err(e);
            }
            self.files.wait(Duration::from_secs(1));
        }
        if self.durable {
            self.files.sync_folder(&self.log)?;
        }
        let mut stays = None;
        let mut held = self.chunks.lock().unwrap();
        self.work.lock().unwrap().ahead.remove(&id);
        let chunks = &mut *held;
        for number in c.chunks.clone() {
            self.signs.files.lock().unwrap().remove(&number);
            let Some(chunk) = chunks.files.remove(&number) else { continue };
            let end = chunk.end.load(Relaxed);
            if let Some(memory) = chunks.memory.get_mut(&number) {
                memory.odd = chunk.around.load(Relaxed) || chunk.space.load(Relaxed) > self.size;
                memory.full = memory.full.max(end);
                memory.map.keep(end as usize);
            }
            if c.index {
                stays = Some((chunk, end));
            } else {
                // Consumers can still get records from there.
                self.lent.lock().unwrap().insert(number, Arc::downgrade(&chunk.file));
                c.old.push(number);
            }
        }
        drop(held);
        if self.durable {
            return self.discard(c.old);
        }
        if let Some((chunk, end)) = stays {
            if chunk.file.size().is_ok_and(|s| s > end) {
                // Others can have the space that nobody has used.
                let _ = chunk.file.resize(end);
            }
            // From now on everybody reads with this one, because consumers can still get records from there.
            self.known((id, true), Some(chunk.file.clone()));
        }
        let mut b = self.behind.lock().unwrap();
        // Until something is flushed, a power cut may take it, and then it does not matter whether it was in a chunk or in a segment. So most records
        // only reach the disk once: the chunk goes before anybody has written it, or it stays, and the next flush takes it together with its index.
        if c.index {
            b.sure.remove(&id);
        } else {
            c.chunks.clone().for_each(|n| drop(b.files.remove(&n)));
        }
        let free: Vec<u64> = c.old.extract_if(.., |n| !b.sure.remove(n)).collect();
        b.segments.push(c);
        b.names = true;
        self.written.notify_one();
        self.early.notify_one();
        drop(b);
        self.discard(free)
    }

    fn wait(&self) {
        self.files.wait(Duration::from_millis(1))
    }

    fn all(&self, count: usize, work: &(dyn Fn(usize) -> io::Result<()> + Sync)) -> io::Result<()> {
        self.files.all(count, work)
    }

    fn flushed(&self) -> u64 {
        self.flushed.load(Relaxed)
    }

    fn kept(&self, id: u64) -> bool {
        // With an index, most of it is in the file of the chunk, and that has a note of its own.
        let is_marked = |chunk| self.file(id, chunk).is_ok_and(|f| f.marked());
        is_marked(false) && (self.needs_chunk(id).is_ok_and(|n| !n) || is_marked(true))
    }

    fn revert(&self, id: u64) -> io::Result<()> {
        self.open.lock().unwrap().retain(|o| o.0.0 != id);
        let remove = |kind| self.files.remove(&self.path(id, kind));
        remove(Kind::Segment).or_else(|_| remove(Kind::Index))
    }

    fn stays(&self, chunks: &RangeInclusive<u64>, used: u64) -> bool {
        // Its file is as large as all others, however little is in it.
        if self.durable {
            return used >= self.size / 2;
        }
        let c = self.chunks.lock().unwrap();
        chunks.start() == chunks.end() && c.files.get(chunks.end()).is_some_and(|c| c.way == Way::Copy)
    }

    fn room(&self) -> u64 {
        // The last space is for what is stored already: the next chunk, and the segment of those before it.
        self.files.space(&self.log).map_or(u64::MAX, |(free, _)| free.saturating_sub(self.size + self.whole()))
    }

    fn create_merged(&self, id: u64, chunks: u64, size: u64) -> io::Result<Box<dyn Sink + '_>> {
        self.merged.lock().unwrap().insert(id, chunks);
        self.create_quietly(id, self.path(id, Kind::Merged(chunks)), size)
    }

    fn commit_merged(&self, id: u64) -> io::Result<bool> {
        // After a power cut a partition must not begin earlier than its records in here.
        if !self.is_flushed(id) {
            return Ok(false);
        }
        let c = self.closed.lock().unwrap().extract_if(.., |c| c.id() == id).next().expect("nobody has made it");
        self.files.sync(&[&*c.file])?;
        self.files.rename(&c.path, &self.own(id)[0])?;
        self.files.sync_folder(&self.log)?;
        Ok(true)
    }

    fn give_up(&self, id: u64) {
        self.closed.lock().unwrap().retain(|c| c.id() != id);
        for own in self.own(id) {
            let _ = self.files.remove(&own.with_extension("new"));
            if id >= SIDE {
                // It can have its name already, but no list names it.
                let _ = self.files.remove(&own);
            }
        }
    }

    fn sides(&self) -> io::Result<Option<Vec<u8>>> {
        let path = self.log.join(SIDES);
        let Some(size) = self.files.size(&path)? else { return Ok(None) };
        let mut b = vec![0; size as usize];
        self.files.look(&path)?.read(0, &mut b)?;
        // The last run may have been killed before this was the list for good. From now on records go because it names others.
        self.files.sync_folder(&self.log)?;
        Ok(Some(b))
    }

    fn has_sides(&self) -> io::Result<bool> {
        Ok(self.files.list(&self.log)?.iter().any(|p| kind(p).is_some_and(|k| k.1 == Kind::Side)))
    }

    fn only_sides(&self, ids: &BTreeSet<u64>) -> io::Result<()> {
        let files = self.files.list(&self.log)?;
        let sides: BTreeMap<u64, &PathBuf> =
            files.iter().filter_map(|p| kind(p).filter(|k| k.1 == Kind::Side).map(|k| (k.0, p))).collect();
        if let Some(id) = ids.iter().find(|id| !sides.contains_key(id)) {
            let why = format!("the file {} is missing", self.path(*id, Kind::Side).display());
            return Err(io::Error::new(io::ErrorKind::InvalidData, why));
        }
        sides.iter().filter(|s| !ids.contains(s.0)).try_for_each(|s| self.files.remove(s.1))
    }

    fn create_side(&self, id: u64, size: u64) -> io::Result<Box<dyn Sink + '_>> {
        self.create_quietly(id, self.path(id, Kind::Side), size)
    }

    fn commit_sides(&self, new: &[u64], turn: u64, initial: Option<&[u8]>, list: &[u8]) -> io::Result<bool> {
        if !self.is_flushed(turn) {
            return Ok(false);
        }
        // A successful flush is consumed once. Both lists belong to this same turn.
        if let Some(empty) = initial {
            self.save_sides(empty)?;
        }
        for id in new {
            let c = self.closed.lock().unwrap().extract_if(.., |c| c.id() == *id).next().expect("nobody has made it");
            self.files.sync(&[&*c.file])?;
            self.files.rename(&c.path, &self.own(*id)[0])?;
        }
        // Their names have to be there for good before the list says that they count.
        self.files.sync_folder(&self.log)?;
        self.save_sides(list)?;
        Ok(true)
    }

    fn size(&self, id: u64) -> io::Result<u64> {
        self.file(id, false)?.size()
    }

    fn takes(&self, id: u64) -> io::Result<u64> {
        let chunk = if self.needs_chunk(id)? { self.file(id, true)?.size()? } else { 0 };
        Ok(self.size(id)? + chunk)
    }

    fn read(&self, id: u64, pos: u64, out: &mut [u8]) -> io::Result<()> {
        self.file(id, pos >= IN_CHUNK)?.read(pos % IN_CHUNK, out)
    }

    fn recent(&self, id: u64, pos: u64, len: u64) -> Option<Bytes> {
        self.recent.as_ref()?.get((id, pos >= IN_CHUNK), pos % IN_CHUNK, len)
    }

    fn near(&self, id: u64, pos: u64, len: u64) -> io::Result<Option<Arc<dyn Source>>> {
        let (file, at) = (self.file(id, pos >= IN_CHUNK)?, pos % IN_CHUNK);
        Ok(if file.is_near(&(at..at + len)) { Some(file) } else { None })
    }

    fn expect(&self, id: u64, pos: u64, len: u64) -> io::Result<()> {
        let (in_chunk, at) = (pos >= IN_CHUNK, pos % IN_CHUNK);
        if !self.recent.as_ref().is_some_and(|r| r.has((id, in_chunk), at, len)) {
            self.file(id, in_chunk)?.expect(&(at..at + len));
        }
        Ok(())
    }

    fn remove(&self, id: u64) -> io::Result<()> {
        let files: Vec<_> = self.open.lock().unwrap().extract_if(.., |o| o.0.0 == id).collect();
        if let Some((_, chunk)) = files.iter().find(|f| f.0.1) {
            self.lent.lock().unwrap().insert(id, Arc::downgrade(chunk));
        }
        drop(files);
        // The list on the disk does not name an old side any more.
        if self.durable || id >= SIDE {
            return self.delete(&[id]);
        }
        let (last, chunk) = (self.flights.lock().unwrap().count, self.chunks.lock().unwrap().newest);
        self.behind.lock().unwrap().unused.push((id, last, chunk));
        self.written.notify_one();
        Ok(())
    }
}

/// The segment's own file while it is being written.
struct Growing<'a> {
    disk: &'a Disk,
    path: PathBuf,
    file: Arc<dyn File>,
    chunks: RangeInclusive<u64>,
    index: bool,
    /// How many are written at the same time.
    pieces: usize,
    /// Consumers may soon ask for these records.
    recent: bool,
    buf: Buf,
    have: usize,
    at: u64,
}

impl Growing<'_> {
    /// Writes this, and says how long the disk has taken for it if it had nothing else to do for the server.
    fn put(&self, all: &[(u64, &[u8])]) -> io::Result<()> {
        self.disk.files.all(self.pieces.min(all.len()), &|i| {
            all.iter().skip(i).step_by(self.pieces).try_for_each(|(at, bytes)| {
                let begin = self.disk.files.clock();
                self.file.write(*at, bytes, false)?;
                if self.file.direct() {
                    self.disk.wrote_since(begin, bytes.len() as u64, Some(*self.chunks.end()));
                }
                Ok(())
            })
        })
    }

    fn put_buf(&self, len: usize) -> io::Result<()> {
        self.put(&pieces(self.at, &self.buf[..len]).collect::<Vec<_>>())
    }

    /// The first bytes of the buffer are in the file now.
    fn go_on(&mut self) {
        if self.recent {
            self.disk.remember((*self.chunks.end(), false), self.at, self.buf.place(), self.have);
            self.buf = self.disk.buffer(self.buf.len(), true);
        }
        (self.at, self.have) = (self.at + self.have as u64, 0);
    }
}

/// Where each piece of these bytes goes.
fn pieces(at: u64, bytes: &[u8]) -> impl Iterator<Item = (u64, &[u8])> {
    (at..).step_by(STEP).zip(bytes.chunks(STEP))
}

impl Sink for Growing<'_> {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        if bytes.len() >= LARGE && !self.file.direct() {
            // It does not get better if it is copied once more before.
            self.file.write(self.at, &self.buf[..self.have], false)?;
            self.file.write(self.at + self.have as u64, bytes, false)?;
            (self.at, self.have) = (self.at + (self.have + bytes.len()) as u64, 0);
            return Ok(());
        }
        while !bytes.is_empty() {
            let n = bytes.len().min(self.buf.len() - self.have);
            self.buf[self.have..self.have + n].copy_from_slice(&bytes[..n]);
            (self.have, bytes) = (self.have + n, &bytes[n..]);
            if self.have == self.buf.len() {
                self.put_buf(self.have)?;
                self.go_on();
                if self.disk.durable && self.at.is_multiple_of(FLUSH) {
                    self.file.sync()?;
                }
                if self.disk.durable && !self.disk.signs.hurry.load(Relaxed) {
                    self.disk.files.wait(PAUSE);
                }
            }
        }
        Ok(())
    }

    fn blocks(&mut self, all: &[Bytes]) -> io::Result<()> {
        let mut parts = Vec::new();
        for bytes in all {
            parts.extend(pieces(self.at, bytes));
            self.at += bytes.len() as u64;
        }
        self.put(&parts)
    }

    fn close(self: Box<Self>) -> io::Result<()> {
        // Direct writes come in whole blocks, so the last one goes through the memory of the system if it is not full. It could also be filled up with
        // zeros that are cut off again. But then the file system reads that block from the disk first, and has its journal open until it is there:
        // everybody who waits for that would wait 2 ms more.
        let whole = if self.file.direct() { self.have / BLOCK * BLOCK } else { self.have };
        self.put_buf(whole)?;
        if whole < self.have {
            self.disk.files.open(&self.path, false)?.write(
                self.at + whole as u64,
                &self.buf[whole..self.have],
                false,
            )?;
        }
        let size = self.at + self.have as u64;
        self.disk.remember((*self.chunks.end(), false), self.at, self.buf.place(), self.have);
        // An earlier try can have left more.
        if self.file.size()? != size {
            self.file.resize(size)?;
        }
        let Growing { disk, path, file, chunks, index, .. } = *self;
        let since = disk.files.clock();
        disk.closed.lock().unwrap().push(Closed { chunks, index, path, file, old: Vec::new(), since });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{super::files::System, *};
    use crate::core::Settings;

    #[test]
    fn a_disk_that_answers_late_gets_more_writes_at_a_time() {
        let after = |times: &[u64]| {
            let mut f = Flights::default();
            times.iter().map(|t| f.learn(Duration::from_micros(*t))).last().unwrap()
        };
        assert_eq!(after(&[90]), 0, "it is in the same machine");
        assert_eq!(after(&[9_000, 90]), 0, "the first write after a start takes longer");
        assert_eq!(after(&[90, 40_000]), 0, "and so do those that have to wait for something else");
        assert_eq!(after(&[1_900, 1_000, 1_200]), 4, "it lies behind a network");
        assert_eq!(after(&[100_000]), 12);
    }

    #[test]
    fn a_chunk_can_be_younger_than_the_flush() {
        let folder = std::env::temp_dir().join(format!("velocior-young-{}", std::process::id()));
        let files = Arc::new(System::default());
        let disk = Disk::open(files.clone(), &folder, &Settings::default().shape()).unwrap();
        let file = files.open(&folder.join("chunk"), false).unwrap();
        thread::scope(|s| {
            let mut behind = disk.behind.lock().unwrap();
            let flush = s.spawn(|| disk.flush_now(&mut Behind::default()));
            // The flush has begun and waits for the others, and one of them writes to a chunk for the first time.
            thread::sleep(Duration::from_millis(50));
            behind.files.insert(1, (disk.files.clock(), file));
            drop(behind);
            flush.join().expect("a time before zero ends the server").unwrap();
        });
        assert!(disk.behind.lock().unwrap().files.contains_key(&1), "the next flush brings it to the disk");
        std::fs::remove_dir_all(&folder).unwrap();
    }
}
