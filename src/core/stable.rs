//! What readers of committed records may see of a partition. A batch of a transaction counts once somebody has committed it. So they read up to the
//! first offset that is still undecided, and what was aborted before that is left out.
//!
//! What is known to be aborted when a segment begins its life does not get into it, and merging and compaction leave out the rest. As soon as neither a
//! file nor the memory has such a batch, it is forgotten. So the memory does not grow with the number of transactions that were ever aborted.
use crate::aborted::{Aborted, Shared};
use std::{
    collections::{BTreeSet, VecDeque},
    ops::Range,
    sync::RwLockReadGuard,
};

/// What transactions have open in a partition, and what they left behind there. Most partitions have nothing of it, and pay only for a pointer.
pub struct Marks(Option<Box<Inner>>);

/// Producers, and from where to where something of them was aborted.
type Parts = Vec<(i64, Range<i64>)>;

#[derive(Default)]
struct Inner {
    /// The first offset of each transaction that is open.
    open: BTreeSet<i64>,
    /// Aborted, and in a segment or on the way into one.
    files: Shared,
    /// Aborted, and only in memory and in the journal.
    young: Aborted,
    /// Everything before this offset is in a segment or on the way into one.
    settled: i64,
    /// The part of `young` that the next segment will leave out.
    next: Parts,
    /// The parts of `young` that a segment has left out. The batches can still be in memory, which begins to let go of them after this offset.
    left: VecDeque<(i64, Parts)>,
}

impl Marks {
    pub const NONE: Marks = Marks(None);

    /// A transaction has its first batch here.
    pub fn begin(&mut self, first: i64) {
        // Whatever there was before belongs to nobody any more.
        let new = || Box::new(Inner { settled: first, ..Default::default() });
        self.0.get_or_insert_with(new).open.insert(first);
    }

    /// A transaction of this producer is decided, and everybody may know it. The partition begins at `start`.
    pub fn end(&mut self, producer: i64, offsets: &Range<i64>, commit: bool, start: i64) {
        let Some(m) = &mut self.0 else { return };
        m.open.remove(&offsets.start);
        let (first, end) = (offsets.start.max(start), offsets.end);
        if !commit && first < end {
            m.files.add(producer, first..end.min(m.settled));
            let young = first.max(m.settled)..end;
            if !young.is_empty() {
                m.young.add(producer, young.clone());
                m.next.push((producer, young));
            }
        }
        self.tidy();
    }

    /// What a start finds: something that was aborted, with batches in the segments.
    pub fn abort(&mut self, producer: i64, offsets: Range<i64>) {
        self.0.get_or_insert_default().files.add(producer, offsets);
    }

    /// The next segment gets everything before `end`. Returns what it leaves out.
    pub fn settle(&mut self, end: i64) -> Aborted {
        let (mut out, Some(m)) = (Aborted::default(), &mut self.0) else { return Aborted::default() };
        m.settled = end;
        let next = std::mem::take(&mut m.next);
        if !next.is_empty() {
            next.iter().for_each(|(producer, offsets)| out.add(*producer, offsets.clone()));
            m.left.push_back((end, next));
        }
        out
    }

    /// These are in no file any more. From `near` on, batches are still read from memory.
    pub fn left(&mut self, gone: &Aborted, near: i64) {
        let Some(m) = &mut self.0 else { return };
        m.files.forget(|files| gone.all().for_each(|(producer, offsets)| files.remove(producer, offsets)));
        let still: Vec<_> = gone.within(&(near..i64::MAX)).all().collect();
        if let Some(end) = still.iter().map(|s| s.1.end).max() {
            still.iter().for_each(|(producer, offsets)| m.young.add(*producer, offsets.clone()));
            let place = m.left.partition_point(|l| l.0 <= end);
            m.left.insert(place, (end, still));
        }
        self.tidy();
    }

    /// Batches before this offset are not read from memory any more.
    pub fn let_go(&mut self, near: i64) {
        let Some(m) = &mut self.0 else { return };
        if m.left.front().is_none_or(|l| l.0 > near) {
            return;
        }
        while let Some((_, all)) = m.left.pop_front_if(|l| l.0 <= near) {
            all.into_iter().for_each(|(producer, offsets)| m.young.remove(producer, offsets));
        }
        self.tidy();
    }

    /// Nobody asks the files for anything before this offset any more, or nothing there was aborted.
    pub fn cut(&mut self, start: i64) {
        let Some(m) = &mut self.0 else { return };
        if m.files.overlaps(&(0..start)) {
            m.files.forget(|files| files.cut(start));
        }
        self.tidy();
    }

    fn tidy(&mut self) {
        self.0.take_if(|m| m.open.is_empty() && m.young.is_empty() && m.files.look().is_empty());
    }

    /// The first offset that is undecided, `i64::MAX` if there is none.
    pub fn undecided(&self) -> i64 {
        self.0.as_ref().and_then(|m| m.open.first().copied()).unwrap_or(i64::MAX)
    }

    /// What was aborted of the batches in memory, if there is anything.
    pub fn aborted(&self) -> Option<Near<'_>> {
        let near = self.0.as_ref().map(|m| Near { young: &m.young, files: m.files.look() })?;
        (!near.young.is_empty() || !near.files.is_empty()).then_some(near)
    }

    /// How much of what was aborted it keeps for the batches in memory.
    pub fn young(&self) -> usize {
        self.0.as_ref().map_or(0, |m| m.young.len() + m.next.len() + m.left.iter().map(|l| l.1.len()).sum::<usize>())
    }

    /// Everything that it keeps because of something that was aborted.
    pub fn len(&self) -> usize {
        self.young() + self.0.as_ref().map_or(0, |m| m.files.look().len())
    }

    /// What was aborted and is in files.
    pub fn files(&self) -> Option<&Shared> {
        self.0.as_ref().map(|m| &m.files).filter(|files| !files.look().is_empty())
    }
}

/// See `Marks::aborted`.
pub struct Near<'a> {
    young: &'a Aborted,
    files: RwLockReadGuard<'a, Aborted>,
}

impl Near<'_> {
    /// A batch of a transaction of this producer that begins here.
    pub fn has(&self, producer: i64, base: i64) -> bool {
        producer >= 0 && (self.young.covers(producer, base) || self.files.covers(producer, base))
    }
}
