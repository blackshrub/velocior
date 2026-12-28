//! A disk in memory. It knows two things about every file: what programs see, and what is on the disk for certain.
//!
//! When the power goes, each sector that was written since the last flush is there or not, on its own. Names of files are there up to some point:
//! file systems keep their order. When only the server is killed, everything stays that was written.
use crate::turns::Turns;
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    io,
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, Weak,
        atomic::{AtomicI64, Ordering::Relaxed},
    },
    time::Duration,
};
use velocior::{
    buf::{BLOCK, Bytes, Map},
    hash::Random,
    server::files::{File, Files, Room, is_full},
    slice::Source,
};

const SECTOR: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum End {
    /// The power goes. What was not flushed may be lost.
    Power,
    /// The server is killed.
    Kill,
}

#[derive(Default)]
struct Node {
    now: Vec<u8>,
    sure: Vec<u8>,
    /// Everything that was written to a sector since the last flush.
    late: BTreeMap<usize, Vec<[u8; SECTOR]>>,
    sizes: Vec<usize>,
    /// Which of its blocks have space on the disk.
    space: Vec<bool>,
    /// Blocks that only the disk has, because they were written around the memory of the system.
    away: BTreeSet<usize>,
    /// Parts that the system may still be sending to a client, right from its memory. Whoever writes there changes them on their way.
    sent: Vec<Range<usize>>,
    /// The system knows that there is nothing in it.
    empty: bool,
    /// Those who have it in memory, and how far they have filled that.
    maps: Vec<Weak<Map>>,
    filled: usize,
    /// The note of the server that the system has beside the content.
    mark: bool,
    /// How many handles of the present run it has.
    open: usize,
}

/// A write that goes on by itself.
struct Sent {
    number: u64,
    node: u64,
    at: usize,
    /// The memory it comes from, and what was in there at first. Nobody may change that now.
    from: Bytes,
    bytes: Vec<u8>,
    direct: bool,
    durable: bool,
}

#[derive(Clone)]
enum Name {
    New(PathBuf, u64),
    Moved(PathBuf, PathBuf),
    Gone(PathBuf),
}

impl Name {
    fn folder(&self) -> &Path {
        let (Name::New(p, _) | Name::Moved(p, _) | Name::Gone(p)) = self;
        p.parent().unwrap()
    }

    fn apply(self, names: &mut BTreeMap<PathBuf, u64>) {
        match self {
            Name::New(p, node) => drop(names.insert(p, node)),
            Name::Moved(from, to) => {
                let node = names.remove(&from).expect("a file that is moved exists");
                names.insert(to, node);
            }
            Name::Gone(p) => drop(names.remove(&p)),
        }
    }
}

struct State {
    random: Random,
    /// What the system says when the disk is full: there is no space, or this user may not have more.
    no_space: io::ErrorKind,
    nodes: BTreeMap<u64, Node>,
    names: BTreeMap<PathBuf, u64>,
    sure: BTreeMap<PathBuf, u64>,
    late: Vec<Name>,
    sent: Vec<Sent>,
    /// Writes of a server that was killed. They can still be on their way when the next one begins.
    last: Vec<Sent>,
    /// Where such a write has failed, and nobody has done it again.
    failed: BTreeSet<(u64, usize)>,
    /// How many calls still work, and what happens then.
    left: Option<(u64, End)>,
    ended: Option<End>,
    full: bool,
    was_full: bool,
    /// How many blocks the disk has.
    blocks: usize,
    /// Counts the starts of the server. Whatever an earlier one had open is closed.
    run: u64,
    /// Files that were deleted so far.
    gone: u64,
}

pub struct Model {
    state: Mutex<State>,
    turns: Arc<Turns>,
    pub direct: bool,
    /// Files can get their space before anything is written to them.
    reserves: bool,
    /// Milliseconds since the server began.
    pub clock: AtomicI64,
}

/// What happens to a call.
enum Fate {
    Done,
    /// It was on its way when the server ended. It may have an effect, but nobody hears of it.
    Last(End),
}

thread_local! {
    /// This thread already had its last call.
    static LATE: Cell<bool> = const { Cell::new(false) };
}

fn over() -> io::Error {
    io::Error::other("the server has ended")
}

impl Model {
    pub fn new(seed: u64, turns: Arc<Turns>, direct: bool, reserves: bool) -> Arc<Model> {
        let state = State {
            random: Random(seed),
            no_space: if seed.is_multiple_of(2) { io::ErrorKind::StorageFull } else { io::ErrorKind::QuotaExceeded },
            nodes: BTreeMap::new(),
            names: BTreeMap::new(),
            sure: BTreeMap::new(),
            late: Vec::new(),
            sent: Vec::new(),
            last: Vec::new(),
            failed: BTreeSet::new(),
            left: None,
            ended: None,
            full: false,
            was_full: false,
            blocks: usize::MAX,
            run: 0,
            gone: 0,
        };
        Arc::new(Model { state: Mutex::new(state), turns, direct, reserves, clock: AtomicI64::new(1) })
    }

    /// Lets the server end after this many more calls.
    pub fn end_after(&self, calls: u64, end: End) {
        self.state.lock().unwrap().left = Some((calls, end));
    }

    /// The end comes while nobody uses the disk.
    pub fn end_now(&self) {
        let mut s = self.state.lock().unwrap();
        s.ended = s.left.take().map(|l| l.1);
    }

    pub fn ended(&self) -> Option<End> {
        self.state.lock().unwrap().ended
    }

    /// No end is near any more.
    pub fn go_on(&self) {
        self.state.lock().unwrap().left = None;
    }

    /// The test looks at the files itself. That does not bring the end any nearer.
    pub fn aside<T>(&self, look: impl FnOnce() -> T) -> T {
        let left = self.state.lock().unwrap().left.take();
        let found = look();
        self.state.lock().unwrap().left = left;
        found
    }

    /// Whether anything new still has a place.
    pub fn set_full(&self, full: bool) {
        let mut s = self.state.lock().unwrap();
        s.full = full;
        s.was_full |= full;
    }

    /// From now on the disk has only this many blocks.
    pub fn set_size(&self, blocks: usize) {
        let mut s = self.state.lock().unwrap();
        s.was_full |= s.blocks < usize::MAX;
        s.blocks = blocks;
    }

    /// Makes room for one block if this file does not exist and could not be made, because no block was ever free.
    pub fn make_room_for(&self, path: &str) -> bool {
        let mut s = self.state.lock().unwrap();
        let first = s.blocks < usize::MAX && s.room() == 0 && !s.names.contains_key(Path::new(path));
        s.blocks += first as usize;
        first
    }

    /// Whether the disk can be full, or was it once. The server sees only after a while that it has space again.
    pub fn has_an_end(&self) -> bool {
        let s = self.state.lock().unwrap();
        s.blocks < usize::MAX || s.was_full
    }

    /// Whether these bytes of a file have their place, however full the disk is.
    pub fn has_space(&self, path: &Path, at: u64, len: usize) -> bool {
        let (s, at) = (self.state.lock().unwrap(), at as usize);
        let space = s.names.get(path).and_then(|n| s.nodes[n].space.get(at / BLOCK..(at + len).div_ceil(BLOCK)));
        space.is_some_and(|b| b.iter().all(|b| *b))
    }

    /// How many files were deleted so far.
    pub fn gone(&self) -> u64 {
        self.state.lock().unwrap().gone
    }

    /// All files with the blocks that they take, also deleted ones that are still open.
    pub fn sizes(&self) -> Vec<(String, usize)> {
        let s = self.state.lock().unwrap();
        let name = |id: &u64| s.names.iter().find(|n| n.1 == id).map(|n| n.0.file_name().unwrap().to_string_lossy());
        let there = s.nodes.iter().map(|(id, n)| (name(id), n.open, n.space.iter().filter(|b| **b).count()));
        let there = there.filter(|n| n.2 > 0 && (n.1 > 0 || n.0.is_some()));
        there.map(|(name, open, size)| (format!("{} open {open}", name.unwrap_or("deleted".into())), size)).collect()
    }

    pub fn names(&self) -> Vec<PathBuf> {
        self.state.lock().unwrap().names.keys().cloned().collect()
    }

    /// The server does not run, and the file system has lost this name.
    pub fn lose(&self, name: &Path) {
        let s = &mut *self.state.lock().unwrap();
        s.names.remove(name);
        s.sure.remove(name);
    }

    /// Whether writes go on by themselves.
    pub fn flies(&self) -> bool {
        !self.state.lock().unwrap().sent.is_empty()
    }

    /// Whether the system has everything that was given to it.
    pub fn is_calm(&self) -> bool {
        let s = self.state.lock().unwrap();
        s.sent.is_empty() && s.failed.is_empty()
    }

    /// What the next start of the server finds. True if the disk has failed at the wrong moment: only the server still had what was in the write.
    pub fn restart(&self) -> bool {
        LATE.set(false);
        let mut s = self.state.lock().unwrap();
        let s = &mut *s;
        s.left = None;
        s.run += 1;
        s.nodes.values_mut().for_each(|n| (n.maps, n.filled, n.open) = (Vec::new(), 0, 0));
        let broken = !std::mem::take(&mut s.failed).is_empty();
        let end = s.ended.take();
        // The system carries out what it has. If those were threads of the server, they stopped somewhere.
        let mut sent = std::mem::take(&mut s.last);
        sent.append(&mut s.sent);
        for mut w in sent {
            if w.direct && end == Some(End::Kill) && s.random.below(3) == 0 {
                trace!("  write {} is still on its way", w.number);
                s.last.push(w);
                continue;
            }
            if !w.direct {
                w.bytes.truncate(s.random.below((w.bytes.len() / SECTOR) as u64 + 1) as usize * SECTOR);
            }
            trace!("  write {} was on its way", w.number);
            let _ = s.write(w.node, w.at, w.bytes, w.direct);
        }
        // The system may also forget a file when it has nothing that the disk does not have.
        s.nodes.values_mut().for_each(|n| n.mark &= end != Some(End::Power) && s.random.below(10) > 0);
        if end != Some(End::Power) {
            return broken;
        }
        // Nothing is on its way any more.
        s.nodes.values_mut().for_each(|n| n.sent.clear());
        let mood = [0, 5, 50, 95, 100][s.random.below(5) as usize];
        trace!("  of what was not flushed, {mood} percent is there");
        // Names, folder by folder.
        let mut folders: Vec<PathBuf> = s.late.iter().map(|n| n.folder().to_path_buf()).collect();
        folders.sort();
        folders.dedup();
        for f in folders {
            let all: Vec<Name> = s.late.iter().filter(|n| n.folder() == f).cloned().collect();
            let kept = match mood {
                0 => 0,
                100 => all.len(),
                _ => s.random.below(all.len() as u64 + 1) as usize,
            };
            all.into_iter().take(kept).for_each(|n| n.apply(&mut s.sure));
        }
        s.late.clear();
        s.names = s.sure.clone();
        let names = &s.names;
        s.nodes.retain(|id, _| names.values().any(|n| n == id));
        for n in s.nodes.values_mut() {
            let sizes = std::mem::take(&mut n.sizes);
            if !sizes.is_empty() && (mood == 100 || s.random.below(100) < mood) {
                let size = if mood == 100 { sizes.len() - 1 } else { s.random.below(sizes.len() as u64) as usize };
                n.sure.resize(sizes[size], 0);
            }
            for (sector, versions) in std::mem::take(&mut n.late) {
                if s.random.below(100) >= mood {
                    continue;
                }
                let version =
                    if mood == 100 { versions.len() - 1 } else { s.random.below(versions.len() as u64) as usize };
                let at = sector * SECTOR;
                if at < n.sure.len() {
                    let len = SECTOR.min(n.sure.len() - at);
                    n.sure[at..at + len].copy_from_slice(&versions[version][..len]);
                }
            }
            n.now = n.sure.clone();
            n.space.truncate(n.now.len().div_ceil(BLOCK));
        }
        broken
    }

    /// Every call begins here: somebody else may go on first, and the server may end.
    fn call(&self) -> io::Result<(MutexGuard<'_, State>, Fate)> {
        self.turns.pass();
        let mut s = self.state.lock().unwrap();
        if !s.last.is_empty() && s.random.below(10) == 0 {
            s.finish(|_| true);
        }
        if let Some(end) = s.ended {
            // A call of another thread may have been on its way at the same time.
            if LATE.replace(true) || s.random.below(2) == 0 {
                return Err(over());
            }
            return Ok((s, Fate::Last(end)));
        }
        if let Some((left, end)) = &mut s.left {
            if *left == 0 {
                let end = *end;
                trace!("THE END: {end:?}");
                s.ended = Some(end);
                LATE.set(true);
                return Ok((s, Fate::Last(end)));
            }
            *left -= 1;
        }
        Ok((s, Fate::Done))
    }

    /// The same for a call that either happens or not.
    fn simple(&self, act: impl FnOnce(&mut State) -> io::Result<()>) -> io::Result<()> {
        let (mut s, fate) = self.call()?;
        match fate {
            Fate::Done => act(&mut s),
            Fate::Last(_) => {
                if s.random.below(2) == 0 {
                    let _ = act(&mut s);
                }
                Err(over())
            }
        }
    }

    fn ask<T>(&self, look: impl FnOnce(&State) -> io::Result<T>) -> io::Result<T> {
        match self.call()? {
            (s, Fate::Done) => look(&s),
            _ => Err(over()),
        }
    }
}

struct Handle {
    model: Arc<Model>,
    node: u64,
    direct: bool,
    /// The run of the server that opened it.
    run: u64,
}

impl Drop for Handle {
    fn drop(&mut self) {
        // After a failed check the lock is poisoned, and another panic here would hide the first.
        let Ok(mut s) = self.model.state.lock() else { return };
        if s.run == self.run
            && let Some(n) = s.nodes.get_mut(&self.node)
        {
            n.open -= 1;
        }
    }
}

/// The same disk for the server, which wants to own it.
pub struct Disk(pub Arc<Model>);

impl Files for Disk {
    fn open(&self, path: &Path, direct: bool) -> io::Result<Arc<dyn File>> {
        let (mut node, mut run) = (0, 0);
        self.0.simple(|s| {
            node = match s.names.get(path) {
                Some(n) => *n,
                // The folder may still have a place for a name when there is no room for another block.
                None if s.full || (s.room() == 0 && s.random.below(2) == 0) => {
                    return Err(s.no_space.into());
                }
                None => {
                    trace!("    new file {path:?}");
                    let id = s.nodes.last_key_value().map_or(1, |n| n.0 + 1);
                    s.nodes.insert(id, Node::default());
                    s.names.insert(path.into(), id);
                    s.late.push(Name::New(path.into(), id));
                    id
                }
            };
            s.nodes.get_mut(&node).unwrap().open += 1;
            run = s.run;
            Ok(())
        })?;
        Ok(Arc::new(Handle { model: self.0.clone(), node, direct: direct && self.0.direct, run }))
    }

    fn look(&self, path: &Path) -> io::Result<Arc<dyn File>> {
        let (mut s, Fate::Done) = self.0.call()? else { return Err(over()) };
        let node = *s.names.get(path).ok_or(io::ErrorKind::NotFound)?;
        s.nodes.get_mut(&node).unwrap().open += 1;
        Ok(Arc::new(Handle { model: self.0.clone(), node, direct: false, run: s.run }))
    }

    fn size(&self, path: &Path) -> io::Result<Option<u64>> {
        self.0.ask(|s| Ok(s.names.get(path).map(|n| s.nodes[n].now.len() as u64)))
    }

    fn list(&self, folder: &Path) -> io::Result<Vec<PathBuf>> {
        self.0.ask(|s| Ok(s.names.keys().filter(|p| p.parent() == Some(folder)).cloned().collect()))
    }

    fn make_folder(&self, _: &Path) -> io::Result<()> {
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.0.simple(|s| {
            if !s.names.contains_key(from) {
                return Err(io::ErrorKind::NotFound.into());
            }
            trace!("    {from:?} becomes {to:?}");
            let name = Name::Moved(from.into(), to.into());
            name.clone().apply(&mut s.names);
            s.late.push(name);
            Ok(())
        })
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.0.simple(|s| {
            trace!("    {path:?} is deleted");
            s.names.remove(path).ok_or(io::ErrorKind::NotFound)?;
            s.gone += 1;
            s.late.push(Name::Gone(path.into()));
            Ok(())
        })
    }

    fn sync_folder(&self, folder: &Path) -> io::Result<()> {
        self.0.simple(|s| {
            trace!("    flush of the names in {folder:?}");
            for n in s.late.extract_if(.., |n| n.folder() == folder).collect::<Vec<_>>() {
                n.apply(&mut s.sure);
            }
            Ok(())
        })
    }

    fn settle(&self, path: &Path) -> io::Result<()> {
        self.0.simple(|s| {
            let node = s.names[path];
            s.finish(|n| n == node);
            Ok(())
        })
    }

    fn all(&self, count: usize, work: &(dyn Fn(usize) -> io::Result<()> + Sync)) -> io::Result<()> {
        // In no particular order.
        let mut rest: Vec<usize> = (0..count).collect();
        while !rest.is_empty() {
            let next = self.0.state.lock().unwrap().random.below(rest.len() as u64) as usize;
            work(rest.swap_remove(next))?;
        }
        Ok(())
    }

    fn wait(&self, _: Duration) {
        self.0.turns.pass();
    }

    fn clock(&self) -> Duration {
        Duration::from_millis(self.0.clock.load(Relaxed) as u64)
    }

    fn space(&self, _: &Path) -> Option<(u64, u64)> {
        let s = self.0.state.lock().unwrap();
        (s.blocks < usize::MAX).then(|| ((s.room() * BLOCK) as u64, (s.blocks * BLOCK) as u64))
    }

    fn room(&self) -> Room {
        let random = &mut self.0.state.lock().unwrap().random;
        let most = (4096 << random.below(12)) * random.below(3);
        let high = most * (1 + random.below(3));
        let used = random.below(high + 1) >> random.below(4);
        Room { used, sent: random.below(used + 1), most, high }
    }

    fn read_maps(&self, _: &Path) {}

    fn back(&self) -> Vec<(u64, io::Result<()>)> {
        let Ok((mut s, Fate::Done)) = self.0.call() else { return Vec::new() };
        let (s, mut over) = (&mut *s, Vec::new());
        for _ in 0..s.random.below(s.sent.len() as u64) + 1 {
            // In any order.
            let i = s.random.below(s.sent.len() as u64) as usize;
            let mut w = s.sent.swap_remove(i);
            assert!(w.from[..] == w.bytes[..], "the memory of a write changes while it is on its way");
            let fails = s.random.below(100) == 0;
            if fails {
                w.bytes.truncate(s.random.below((w.bytes.len() / SECTOR) as u64 + 1) as usize * SECTOR);
            }
            trace!("    write {} is over, failed {fails}", w.number);
            let result = s.write(w.node, w.at, w.bytes.clone(), w.direct);
            if w.durable && result.is_ok() && !fails {
                s.make_sure(w.node, w.direct.then_some((w.at, &w.bytes)));
            }
            if fails {
                s.failed.insert((w.node, w.at));
            } else if result.is_ok() {
                s.failed.remove(&(w.node, w.at));
            }
            over.push((w.number, if fails { Err(io::Error::other("the disk has failed once")) } else { result }));
        }
        over
    }
}

impl State {
    /// Some of the last writes of a server that was killed are over now.
    fn finish(&mut self, which: impl Fn(u64) -> bool) {
        for w in self.last.extract_if(.., |w| which(w.node)).collect::<Vec<_>>() {
            trace!("    write {} of the last server is over", w.number);
            if self.nodes.contains_key(&w.node) {
                let _ = self.write(w.node, w.at, w.bytes, w.direct);
            }
        }
    }

    /// How many blocks are taken. As on Linux, a deleted file keeps its own until the last one closes it.
    fn used(&self) -> usize {
        let named = self.names.values().collect::<BTreeSet<_>>();
        let there = self.nodes.iter().filter(|(id, n)| n.open > 0 || named.contains(id));
        there.map(|(_, n)| n.space.iter().filter(|s| **s).count()).sum()
    }

    /// How many more blocks have a place.
    fn room(&self) -> usize {
        match self.blocks {
            _ if self.full => 0,
            usize::MAX => usize::MAX,
            blocks => blocks.saturating_sub(self.used()),
        }
    }

    /// Writes as much as there is space for.
    fn write(&mut self, node: u64, at: usize, mut bytes: Vec<u8>, direct: bool) -> io::Result<()> {
        let room = self.room();
        let n = self.nodes.get_mut(&node).unwrap();
        // Before a direct write the system takes the pages out of its memory, and whatever is on its way keeps them.
        let changes = !direct && n.sent.iter().any(|p| p.start < at + bytes.len() && at < p.end);
        assert!(!changes, "records change while they are on their way to a client");
        let missing = n.take(at / BLOCK..(at + bytes.len()).div_ceil(BLOCK), room);
        if let Some(m) = missing {
            bytes.truncate((m * BLOCK).saturating_sub(at));
        }
        n.write(at, &bytes, false);
        for block in at / BLOCK..(at + bytes.len()).div_ceil(BLOCK) {
            if direct {
                n.away.insert(block)
            } else {
                n.away.remove(&block)
            };
        }
        if missing.is_some() { Err(self.no_space.into()) } else { Ok(()) }
    }

    /// These bytes are on the disk for certain, or everything that the file has.
    fn make_sure(&mut self, node: u64, part: Option<(usize, &[u8])>) {
        let n = self.nodes.get_mut(&node).unwrap();
        if let Some((at, bytes)) = part {
            return n.write(at, bytes, true);
        }
        n.sure = n.now.clone();
        n.late.clear();
        n.sizes.clear();
    }
}

impl Node {
    /// Gives these blocks their space in their order, as far as there is room. Returns the first one without.
    fn take(&mut self, blocks: Range<usize>, room: usize) -> Option<usize> {
        let none = |b: &usize| !self.space.get(*b).is_some_and(|s| *s);
        let missing = if room < usize::MAX { blocks.clone().filter(none).nth(room) } else { None };
        let end = missing.unwrap_or(blocks.end);
        self.space.resize(self.space.len().max(end), false);
        self.space[blocks.start..end].fill(true);
        missing
    }

    /// Somebody still uses the file as memory.
    fn is_held(&self) -> bool {
        self.maps.iter().any(|m| m.strong_count() > 0)
    }

    fn write(&mut self, at: usize, bytes: &[u8], sure: bool) {
        let end = at + bytes.len();
        if bytes.is_empty() {
            return;
        }
        if end > self.now.len() {
            self.now.resize(end, 0);
            self.sizes.push(end);
        }
        self.now[at..end].copy_from_slice(bytes);
        for sector in at / SECTOR..end.div_ceil(SECTOR) {
            let from = sector * SECTOR;
            let len = SECTOR.min(self.now.len() - from);
            let mut content = [0; SECTOR];
            content[..len].copy_from_slice(&self.now[from..from + len]);
            if sure {
                self.sizes.clear();
                self.late.remove(&sector);
                self.sure.resize(self.now.len(), 0);
                self.sure[from..from + len].copy_from_slice(&content[..len]);
            } else {
                self.late.entry(sector).or_default().push(content);
            }
        }
    }
}

impl Source for Handle {
    fn copy(&self, at: u64, out: &mut [u8]) -> io::Result<()> {
        // The system does this, whatever the server does meanwhile.
        let mut s = self.model.state.lock().unwrap();
        let (n, part) = (s.nodes.get_mut(&self.node).unwrap(), at as usize..at as usize + out.len());
        out.copy_from_slice(&n.now[part.clone()]);
        n.sent.push(part);
        Ok(())
    }

    fn file(&self) -> Option<&std::fs::File> {
        None
    }

    fn is_near(&self, _: &Range<u64>) -> bool {
        self.model.state.lock().unwrap().random.below(3) > 0
    }
}

impl File for Handle {
    fn direct(&self) -> bool {
        self.direct
    }

    fn size(&self) -> io::Result<u64> {
        self.model.ask(|s| Ok(s.nodes[&self.node].now.len() as u64))
    }

    fn resize(&self, size: u64) -> io::Result<()> {
        self.model.simple(|s| {
            let n = s.nodes.get_mut(&self.node).unwrap();
            assert!(!n.is_held() || size as usize >= n.filled, "a file is cut where somebody still uses its memory");
            let reads = !(size as usize).is_multiple_of(BLOCK) && n.away.contains(&(size as usize / BLOCK));
            assert!(!reads, "everybody who writes waits until the file system has read the block where a file is cut");
            n.now.resize(size as usize, 0);
            n.sizes.push(size as usize);
            n.space.resize((size as usize).div_ceil(BLOCK), false);
            Ok(())
        })
    }

    fn reserve(&self, size: u64, empty: bool) -> io::Result<bool> {
        if self.model.reserves {
            self.model.simple(|s| {
                let room = s.room();
                let (n, blocks) = (s.nodes.get_mut(&self.node).unwrap(), (size as usize).div_ceil(BLOCK));
                assert!(!empty || !n.is_held(), "a file is used again while somebody still uses its memory");
                // As on ext4, the file keeps what it got before the disk was full.
                if n.take(0..blocks.max(n.space.len()), room).is_some() {
                    return Err(s.no_space.into());
                }
                if size as usize > n.now.len() {
                    n.now.resize(size as usize, 0);
                    n.sizes.push(size as usize);
                }
                if empty {
                    (n.empty, n.filled) = (true, 0);
                    n.sent.clear();
                    n.write(0, &vec![0; size as usize], false);
                }
                Ok(())
            })?;
        }
        Ok(self.model.reserves)
    }

    fn read(&self, at: u64, out: &mut [u8]) -> io::Result<()> {
        self.model.ask(|s| {
            let from = s.nodes[&self.node].now.get(at as usize..at as usize + out.len());
            out.copy_from_slice(from.ok_or(io::ErrorKind::UnexpectedEof)?);
            Ok(())
        })
    }

    fn gather(&self, at: u64, pieces: &[Bytes], durable: bool) -> io::Result<()> {
        match pieces {
            [one] => self.write(at, one, durable),
            // The system takes all of them with one call.
            _ => self.write(at, &pieces.iter().map(|p| &p[..]).collect::<Vec<_>>().concat(), durable),
        }
    }

    fn write(&self, at: u64, bytes: &[u8], durable: bool) -> io::Result<()> {
        self.check(at, bytes);
        let mut bytes = bytes.to_vec();
        let (mut s, fate) = self.model.call()?;
        let s = &mut *s;
        if matches!(fate, Fate::Last(End::Kill)) {
            // It stops somewhere, but never within a sector.
            let sectors = (at as usize % SECTOR + bytes.len()).div_ceil(SECTOR) as u64;
            let end = s.random.below(sectors + 1) as usize * SECTOR;
            bytes.truncate(end.saturating_sub(at as usize % SECTOR));
        }
        let done = matches!(fate, Fate::Done);
        trace!("    file {} gets {} bytes at {at}, durable {durable}, done {done}", self.node, bytes.len());
        let result = s.write(self.node, at as usize, bytes.clone(), self.direct);
        if !done {
            return Err(over());
        }
        if result.is_ok() {
            s.failed.remove(&(self.node, at as usize));
        }
        if durable && result.is_ok() {
            // For a direct write, the promise covers this one only.
            s.make_sure(self.node, self.direct.then_some((at as usize, &bytes)));
        }
        result
    }

    fn send(self: Arc<Self>, at: u64, from: Bytes, durable: bool, number: u64) -> io::Result<()> {
        self.check(at, &from);
        let (mut s, fate) = self.model.call()?;
        let (done, taken) = (matches!(fate, Fate::Done), s.random.below(50) > 0);
        trace!("    write {number} for file {}: {} bytes at {at}, taken {taken}", self.node, from.len());
        if taken {
            let (node, at, bytes, direct) = (self.node, at as usize, from.to_vec(), self.direct);
            s.sent.push(Sent { number, node, at, from, bytes, direct, durable });
        }
        drop(s);
        if !done {
            return Err(over());
        }
        // It can be over before this thread goes on.
        self.model.turns.pass();
        if taken { Ok(()) } else { Err(io::ErrorKind::WouldBlock.into()) }
    }

    fn map(&self, size: u64) -> Option<Arc<Map>> {
        let mut s = self.model.state.lock().unwrap();
        if s.random.below(10) == 0 {
            return None;
        }
        let (map, n) = (Map::new(None, size as usize)?, s.nodes.get_mut(&self.node).unwrap());
        assert!(n.empty, "what the file had before would come from the disk first");
        n.maps.push(Arc::downgrade(&map));
        Some(map)
    }

    fn filled(&self, at: u64, bytes: &[u8]) -> io::Result<()> {
        // It takes a while, and all that time the system can bring to the disk what is there.
        let some = {
            let mut s = self.model.state.lock().unwrap();
            let space = s.nodes[&self.node].space.get(at as usize / BLOCK..(at as usize + bytes.len()).div_ceil(BLOCK));
            assert!(
                space.is_some_and(|b| b.iter().all(|b| *b)),
                "the file has no space there, and that ends the server"
            );
            s.random.below(bytes.len() as u64 + 1) as usize
        };
        for bytes in [&bytes[..some], bytes] {
            let (mut s, fate) = self.model.call()?;
            trace!("    memory of file {}: {} bytes are there at {at}", self.node, bytes.len());
            s.write(self.node, at as usize, bytes.to_vec(), false)?;
            let n = s.nodes.get_mut(&self.node).unwrap();
            n.filled = n.filled.max(at as usize + bytes.len());
            if let Fate::Last(_) = fate {
                return Err(over());
            }
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let (mut s, fate) = self.model.call()?;
        trace!("    flush of file {}", self.node);
        match fate {
            Fate::Done => s.make_sure(self.node, None),
            Fate::Last(_) => return Err(over()),
        }
        Ok(())
    }

    fn mark(&self, sound: bool) {
        self.model.state.lock().unwrap().nodes.get_mut(&self.node).unwrap().mark = sound;
    }

    fn marked(&self) -> bool {
        self.model.state.lock().unwrap().nodes[&self.node].mark
    }

    fn parts(&self) -> io::Result<Vec<Range<u64>>> {
        self.model.ask(|s| {
            let n = &s.nodes[&self.node].now;
            let all = 0..n.len() as u64;
            // Not every file system can say it.
            if !self.model.reserves {
                return Ok(vec![all]);
            }
            let all = n.chunks(SECTOR).enumerate().filter(|(_, c)| c.iter().any(|b| *b != 0));
            Ok(all.map(|(i, c)| (i * SECTOR) as u64..(i * SECTOR + c.len()) as u64).collect())
        })
    }

    fn expect(&self, part: &Range<u64>) {
        let s = self.model.state.lock().unwrap();
        assert!(part.end <= s.nodes[&self.node].now.len() as u64, "nothing can be expected behind the end of a file");
    }
}

impl Handle {
    fn check(&self, at: u64, bytes: &[u8]) {
        let right = [at as usize, bytes.as_ptr() as usize, bytes.len()].iter().all(|n| n.is_multiple_of(BLOCK));
        assert!(right || !self.direct, "a direct write takes whole blocks");
    }
}

mod tests {
    use super::*;

    #[test]
    fn a_disk_has_an_end() {
        let model = Model::new(1, Turns::new(), false, true);
        model.set_size(4);
        let (disk, block) = (Disk(model.clone()), BLOCK as u64);
        let (first, second) = (Path::new("first"), Path::new("second"));
        let (a, b) = (disk.open(first, false).unwrap(), disk.open(second, false).unwrap());
        assert!(a.reserve(3 * block, false).unwrap());
        assert!(is_full(&b.reserve(2 * block, false).unwrap_err()));
        assert!(model.has_space(second, 0, BLOCK) && !model.has_space(second, block, BLOCK));
        assert_eq!(disk.space(second).map(|s| s.0), Some(0));
        disk.remove(first).unwrap();
        assert_eq!(disk.space(second).map(|s| s.0), Some(0), "the first one is still open");
        drop(a);
        assert_eq!(disk.space(second).map(|s| s.0), Some(3 * block));
        b.write(block, &vec![1; 3 * BLOCK], false).unwrap();
    }
}
