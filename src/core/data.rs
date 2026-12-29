//! Records go in and come out.
use super::{
    Address, Answer, Append, At, Call, Change, Core, EVENT, Found, Out, Reply, Rest, Stored, Timer,
    access::Action,
    answer,
    directory::Topic,
    look::Amount,
    topics::{Part, Span},
    transactions::Place as Target,
};
use crate::{
    aborted::Shared,
    archive::{Archive, unless_gone},
    buf::Bytes,
    journal::BATCH,
    protocol::{
        batch,
        error::Error,
        messages::*,
        request::{Body, respond},
        wire::{Records, Uuid, Writer},
    },
    slice::Slice,
};
use std::{
    cmp::Reverse,
    io,
    ops::Range,
    sync::{Arc, atomic::Ordering::Relaxed},
};

/// A fetch that waits for more records.
pub(super) struct Wait {
    pub call: Call,
    /// It asks only for what is committed.
    pub committed: bool,
    pub slots: Vec<u64>,
    pub need: usize,
    pub have: usize,
    pub timer: At,
}

impl Wait {
    /// So many bytes came. Returns whether that is enough now.
    pub fn more(&mut self, bytes: usize) -> bool {
        let before = self.have;
        self.have = before.saturating_add(bytes);
        before < self.need && self.have >= self.need
    }
}

/// The answer to a fetch. It is written out by the thread that sends it, not by the core.
pub struct Fetched {
    version: i16,
    correlation: i32,
    /// The client has to wait for so many milliseconds until it asks again.
    pub wait: i32,
    committed: bool,
    topics: Vec<(Option<Arc<str>>, Uuid, Range<usize>)>,
    parts: Vec<Place>,
    slices: Vec<Slice>,
    /// How much `slices` holds from memory.
    hot: Amount,
    cold: Vec<Cold>,
    limit: usize,
}

/// So many bytes of records may be in the answer.
fn most(call: &Call, r: &FetchRequest<'_>) -> usize {
    (r.max_bytes.max(0) as usize).min(call.peer.most.load(Relaxed))
}

/// Records that have to come from a segment, and for which part of the answer.
struct Cold {
    part: usize,
    slot: u64,
    /// Up to what is confirmed now. More can be there by the time this is read, but the answer says already where the end is.
    offsets: Range<i64>,
    /// What was aborted in the files and has to be left out.
    aborted: Option<Shared>,
    limit: usize,
}

struct Place {
    index: i32,
    error: Error,
    high: i64,
    stable: i64,
    start: i64,
    slices: Range<usize>,
}

impl Fetched {
    /// The bytes of the response with gaps where the slices belong, in the same order.
    pub fn encode(&self) -> Writer {
        use fetch_response::*;
        let part = |p: &Place| PartitionData {
            partition_index: p.index,
            error_code: p.error.code(),
            high_watermark: p.high,
            last_stable_offset: p.stable,
            log_start_offset: p.start,
            // There is nothing for the client to leave out, see `leave_out`.
            aborted_transactions: self.committed.then(Vec::new),
            records: match self.slices[p.slices.clone()].iter().map(|s| s.len()).sum() {
                0 => Records::Here(&[]),
                n => Records::Later(n),
            },
            ..Default::default()
        };
        let topic = |t: &(Option<Arc<str>>, Uuid, Range<usize>)| FetchableTopicResponse {
            topic: "",
            topic_id: t.1,
            partitions: self.parts[t.2.clone()].iter().map(part).collect(),
        };
        let mut responses: Vec<_> = self.topics.iter().map(topic).collect();
        for (r, t) in responses.iter_mut().zip(&self.topics) {
            r.topic = t.0.as_deref().unwrap_or("");
        }
        let response = FetchResponse { throttle_time_ms: self.wait, responses, ..Default::default() };
        respond(&response, self.version, self.correlation)
    }

    /// Gets the records that are not in memory any more.
    pub fn fill(&mut self, archive: &Archive) -> io::Result<()> {
        let mut read = std::mem::take(&mut self.cold).into_iter().peekable();
        let old = std::mem::take(&mut self.slices);
        let (mut cold, mut recent) = (Amount::default(), 0);
        let (mut left, mut hot) = (self.limit, Amount::default());
        for (i, p) in self.parts.iter_mut().enumerate() {
            let from = self.slices.len();
            // A first batch from a segment can be larger than the space reserved for its partition.
            for slice in &old[p.slices.clone()] {
                if slice.len() > left && !self.slices.is_empty() {
                    break;
                }
                // The control batch that advances past an abort takes space but carries no user records.
                if !matches!(slice, Slice::Here(b) if batch::Batch::read(b).is_some_and(|h| h.is_control())) {
                    hot.add(slice.records(), slice.len());
                }
                left = left.saturating_sub(slice.len());
                self.slices.push(slice.clone());
            }
            while let Some(c) = read.next_if(|c| c.part == i) {
                let first_batch = self.slices.is_empty();
                let limit = left.min(c.limit);
                if limit == 0 && !first_batch {
                    continue;
                }
                let (mut next, first) = (c.offsets.start, self.slices.len());
                let gone = c.aborted.as_ref();
                for slice in unless_gone(archive.read_part(c.slot, c.offsets.clone(), limit, first_batch))? {
                    let offsets = next..slice.end(next);
                    next = offsets.end;
                    match gone {
                        Some(gone) => leave_out(slice, offsets, gone, &mut self.slices)?,
                        None => self.slices.push(slice),
                    }
                }
                // Nothing in there counts. The client has to get past it.
                if next > c.offsets.start && self.slices.len() == first {
                    let past = batch::past(next - 1);
                    if first_batch || past.len() <= limit {
                        left = left.saturating_sub(past.len());
                        self.slices.push(Slice::Here(Bytes::from(&past[..])));
                    }
                    continue;
                }
                for slice in &self.slices[first..] {
                    left = left.saturating_sub(slice.len());
                    cold.add(slice.records(), slice.len());
                    recent +=
                        if matches!(&slice, Slice::Here(b) if b.place().is_some()) { slice.len() as u64 } else { 0 };
                }
                // The next request will ask for what follows. The disk carries out many reads at the same time, so it can have that in memory by
                // then. This is only advice: if something is wrong with these files, the next read says so.
                if next < c.offsets.end {
                    let _ = archive.expect(c.slot, next, c.limit as u64);
                }
            }
            p.slices = from..self.slices.len();
        }
        archive.sent_records.fetch_add(cold.records + hot.records, Relaxed);
        archive.sent_bytes.fetch_add(cold.bytes + hot.bytes, Relaxed);
        archive.sent_hot.fetch_add(hot.bytes, Relaxed);
        archive.sent_recent.fetch_add(recent, Relaxed);
        Ok(())
    }

    pub fn slices(&self) -> &[Slice] {
        &self.slices
    }

    /// All of it in one piece. Only tests need it like this.
    pub fn bytes(&self) -> Vec<u8> {
        let (w, mut slices, mut at) = (self.encode(), self.slices.iter(), 0);
        let mut out = Vec::new();
        for (pos, mut len) in w.gaps {
            out.extend_from_slice(&w.buf[at..pos]);
            at = pos;
            while len > 0 {
                let s = slices.next().unwrap();
                match s {
                    Slice::Here(b) => out.extend_from_slice(b),
                    Slice::There(p) => out.extend_from_slice(&p.read().expect("records that were there")),
                }
                len -= s.len();
            }
        }
        out.extend_from_slice(&w.buf[at..]);
        out
    }
}

/// Adds the batches of a slice with these offsets, but not the aborted ones. Kafka sends all of them, with a list of those that the client has to
/// throw away.
fn leave_out(slice: Slice, offsets: Range<i64>, gone: &Shared, out: &mut Vec<Slice>) -> io::Result<()> {
    if !gone.overlaps(&offsets) {
        out.push(slice);
        return Ok(());
    }
    let aborted = gone.within(&offsets);
    let (all, mut at, mut keep) = (slice.read()?, 0, 0..0);
    for (b, bytes) in batch::split(&all) {
        let counts = !aborted.has(&b);
        if counts && keep.end != at {
            out.extend((!keep.is_empty()).then(|| Slice::Here(all.part(keep.start, keep.len()))));
            keep.start = at;
        }
        at += bytes.len();
        keep.end = if counts { at } else { keep.end };
    }
    out.extend((!keep.is_empty()).then(|| Slice::Here(all.part(keep.start, keep.len()))));
    Ok(())
}

/// The batches in memory that decide a search by time. The headers say enough about all others.
fn decide(part: &Part, time: i64) -> Vec<Slice> {
    let start = part.start;
    let live = || part.recent.iter().filter(|s| s.end > start && s.base >= part.clean && s.newest.is_some());
    // Some records of the first batch can be deleted, so only a look at the others tells how new they are.
    let mut all: Vec<&Span> = live().take(1).filter(|s| s.base < start).collect();
    let whole = || live().filter(|s| s.base >= start);
    if time == -3 {
        // Of two that are equally new, the one that comes first counts.
        all.extend(whole().min_by_key(|s| Reverse(s.newest)));
    } else {
        all.extend(whole().find(|s| s.newest >= Some(time)));
        all.retain(|s| s.newest >= Some(time));
    }
    all.into_iter().map(|s| s.bytes.clone()).collect()
}

impl Core {
    /// A partition of a topic, and its slot.
    fn place(&self, topic: &Topic, number: i32) -> Result<(u64, &Part), Error> {
        let slot = topic.slot(number).ok_or(Error::UnknownTopicOrPartition)?;
        Ok((slot, self.partition(slot).ok_or(Error::UnknownTopicOrPartition)?))
    }

    // ---- Produce.

    pub(super) fn take_batch(&mut self, a: Append, out: &mut Out) {
        self.spent += EVENT;
        let to = a.to;
        if self.refuses {
            self.producers.refused(a.slot, &a.batch, self.now.wall, &mut self.random);
            return self.reply(to, Answer::Stored(Err(Error::KafkaStorageError)), out);
        }
        match self.append(a) {
            // It may be one that came before and is still on its way to the disk, so this waits for everything.
            Ok(stored) if self.log.added > self.log.durable => self.stored.push_back((self.log.added, to, stored)),
            result => self.reply(to, Answer::Stored(result), out),
        }
    }

    fn append(&mut self, a: Append) -> Result<Stored, Error> {
        let (slot, mut b, now) = (a.slot, a.batch, self.now.wall);
        self.hurry(a.lag);
        let start = self.partition(slot).ok_or(Error::UnknownTopicOrPartition)?.start;
        if a.placed {
            return self.put(slot, b, a.bytes);
        }
        if b.in_transaction() {
            let name = a.name.as_deref().ok_or(Error::TransactionNotAllowed)?;
            self.transactions.check(name, (b.producer, b.epoch), Target::Slot(slot), a.adds)?;
            self.may_begin(b.producer)?;
        }
        let time = if a.stamp { now } else { -1 };
        if let Some(base) = self.producers.check(slot, &b)? {
            return Ok(Stored { base, time, start });
        }
        if a.stamp {
            // SAFETY: a batch that is not stored yet belongs to this event alone.
            b = unsafe { batch::stamp(&a.bytes, &b, now) };
        }
        self.make_room(b.len as usize);
        let part = self.part_mut(slot).ok_or(Error::UnknownTopicOrPartition)?;
        b.base = part.end;
        part.took(&b, now);
        self.note(slot, &b, now);
        self.traffic.stored.add(b.end() - b.base, b.len as usize);
        self.producers.took(slot, &b, now, &mut self.random);
        self.push(BATCH, slot, Some(&b), b.crc, a.bytes);
        Ok(Stored { base: b.base, time, start })
    }

    /// Stores a batch at the offsets it carries. They have to be the next ones, because the log never has a hole: where the source has none, the
    /// copy brings a batch without records. Only the first batch of a partition may begin anywhere.
    fn put(&mut self, slot: u64, b: batch::Batch, bytes: Bytes) -> Result<Stored, Error> {
        let part = self.partition(slot).ok_or(Error::UnknownTopicOrPartition)?;
        let (stored, end) = (Stored { base: b.base, time: -1, start: part.start }, part.end);
        if !(0..i64::MAX - i32::MAX as i64).contains(&b.base) {
            return Err(Error::InvalidRecord);
        }
        // It came before. One below the start may never have been here, so it is not confirmed.
        if b.end() <= end && b.base >= part.start {
            return Ok(stored);
        }
        if b.base != end && end > 0 {
            return Err(Error::OffsetOutOfRange);
        }
        self.make_room(b.len as usize);
        let now = self.now.wall;
        let part = self.part_mut(slot).ok_or(Error::UnknownTopicOrPartition)?;
        part.took(&b, now);
        let start = part.start;
        self.producers.took(slot, &b, now, &mut self.random);
        self.push(BATCH, slot, Some(&b), b.crc, bytes);
        Ok(Stored { start, ..stored })
    }

    pub(super) fn init_producer(&mut self, call: &Call, r: &InitProducerIdRequest<'_>, out: &mut Out) {
        if let Some(name) = r.transactional_id {
            return self.begin_named(call, r, name, out);
        }
        let pass = self.pass(call);
        let refused = if pass.some_topic(Action::Write) { None } else { pass.cluster(Action::IdempotentWrite).err() };
        let (error_code, producer_id, producer_epoch) = match refused {
            Some(e) => (e.code(), -1, -1),
            None => (0, self.producer_id(), 0),
        };
        let message = InitProducerIdResponse { error_code, producer_id, producer_epoch, ..Default::default() };
        let answer = answer(call, &message);
        self.reply(call.from, answer, out);
    }

    /// Every start takes a run of numbers at random, and another one when it is used up.
    ///
    /// Two producers with one id would be worse than a lost record: the batches of the second look like repeated ones of the first, and are
    /// confirmed without being stored. Numbers that go on from the last one need a note in the journal, and that can be lost in a power cut.
    /// The highest bit is always set, so none is ever one that Kafka gave out, which counts from 0: its batches may have been copied here.
    /// They stay below 2^53, because some clients keep them in a floating point number.
    pub(super) fn producer_id(&mut self) -> i64 {
        const RUN: u32 = 20;
        if self.ids.0 == self.ids.1 {
            let first = ((self.random.draw() >> (64 - 52 + RUN)) << RUN | 1 << 52) as i64;
            self.ids = (first, first + (1 << RUN));
        }
        self.ids.0 += 1;
        self.ids.0 - 1
    }

    // ---- Fetch.

    /// Collects what there is right now. Returns also how many bytes that is, the slots to wait on, and whether an error makes waiting useless.
    fn look(&self, call: &Call, r: &FetchRequest<'_>) -> (Fetched, usize, Vec<u64>, bool) {
        let count = r.topics.iter().map(|t| t.partitions.len()).sum();
        let mut found = Fetched {
            version: call.request.version,
            correlation: call.request.correlation,
            wait: 0,
            committed: r.isolation_level == 1,
            topics: Vec::with_capacity(r.topics.len()),
            parts: Vec::with_capacity(count),
            slices: Vec::new(),
            hot: Amount::default(),
            cold: Vec::new(),
            limit: most(call, r),
        };
        let (mut slots, mut bytes, mut done) = (Vec::with_capacity(count), 0, false);
        // So many aborted batches are passed for one answer. With more of them it ends earlier.
        let mut steps = 4096usize;
        let pass = self.pass(call);
        for t in &r.topics {
            let first = found.parts.len();
            let topic = pass.check(Action::Read, t.topic, self.topics.find(t.topic, t.topic_id));
            for p in &t.partitions {
                let from = found.slices.len();
                let (index, slices) = (p.partition, from..from);
                let mut one = Place { index, error: Error::None, high: -1, stable: -1, start: -1, slices };
                match topic.and_then(|t| self.place(t, p.partition)) {
                    Ok((slot, part)) => {
                        (one.high, one.stable, one.start) = (part.durable, part.stable(), part.start);
                        slots.push(slot);
                        if p.current_leader_epoch > 0 {
                            one.error = Error::UnknownLeaderEpoch;
                        } else if p.fetch_offset < part.start || p.fetch_offset > part.end {
                            one.error = Error::OffsetOutOfRange;
                            (one.high, one.stable) = (-1, -1);
                        } else {
                            let left = found.limit.saturating_sub(bytes);
                            let limit = left.min(p.partition_max_bytes.max(0) as usize);
                            let end = if found.committed { part.stable() } else { part.durable };
                            let at = p.fetch_offset;
                            if at < end && at < part.near() {
                                if limit > 0 || bytes == 0 {
                                    let aborted = part.marks.files().filter(|_| found.committed).cloned();
                                    let (part, offsets) = (found.parts.len(), at..end);
                                    found.cold.push(Cold { part, slot, offsets, aborted, limit });
                                    bytes += limit.max(1);
                                }
                            } else {
                                let first = bytes == 0;
                                let (more, full) = self.collect(part, at..end, limit, first, &mut steps, &mut found);
                                bytes += more;
                                // Nothing that comes later would still fit.
                                done |= full && limit == left;
                                one.slices.end = found.slices.len();
                            }
                        }
                    }
                    Err(e) => one.error = e,
                }
                done |= one.error != Error::None;
                found.parts.push(one);
            }
            let name = (found.version < 13).then(|| topic.map_or_else(|_| t.topic.into(), |x| x.name.clone()));
            found.topics.push((name, t.topic_id, first..found.parts.len()));
        }
        (found, bytes, slots, done)
    }

    /// Adds the batches with these offsets, up to `limit` bytes. The first batch of an answer may be larger, or a consumer could get stuck. Returns
    /// how many bytes that are, and whether the next batch did not fit.
    fn collect(
        &self,
        part: &Part,
        offsets: Range<i64>,
        limit: usize,
        first: bool,
        steps: &mut usize,
        found: &mut Fetched,
    ) -> (usize, bool) {
        // A partition can begin inside of a batch that nobody has decided about yet.
        if offsets.is_empty() {
            return (0, false);
        }
        let gone = part.marks.aborted().filter(|_| found.committed);
        let (mut bytes, mut full, mut past) = (0, false, None);
        let from = part.recent.partition_point(|s| s.end <= offsets.start);
        for s in part.recent.range(from..).take_while(|s| s.base < offsets.end) {
            if gone.as_ref().is_some_and(|gone| gone.has(s.producer, &(s.base..s.end))) {
                past = Some(s.end - 1);
                if *steps == 0 {
                    break;
                }
                *steps -= 1;
                continue;
            }
            if bytes + s.bytes.len() > limit && !(first && bytes == 0) {
                full = true;
                break;
            }
            found.slices.push(s.bytes.clone());
            found.hot.add(s.end - s.base, s.bytes.len());
            bytes += s.bytes.len();
        }
        // Nothing of it counts. The client has to get past it.
        if bytes == 0
            && let Some(last) = past
        {
            let past = batch::past(last);
            if past.len() > limit && !first {
                return (0, true);
            }
            bytes = past.len();
            found.slices.push(Slice::Here(Bytes::from(&past[..])));
        }
        (bytes, full)
    }

    pub(super) fn fetch(&mut self, call: Call, out: &mut Out) {
        let Body::Fetch(r) = call.request.body() else { return };
        let (found, bytes, slots, done) = self.look(&call, r);
        let need = most(&call, r).min(r.min_bytes.max(0) as usize);
        let (wait, committed) = (r.max_wait_ms, found.committed);
        if done || bytes >= need || wait <= 0 || slots.is_empty() || call.peer.is_gone() {
            return self.fetched(call.from, found, out);
        }
        let timer = self.timer(wait as i64, Timer::Fetch(self.counter + 1));
        let id = timer.1;
        for slot in &slots {
            if let Some(p) = self.part_mut(*slot) {
                p.waiting.insert(id);
            }
        }
        self.fetching.insert(call.from.connection, id);
        self.waits.insert(id, Wait { call, committed, slots, need, have: bytes, timer });
    }

    pub(super) fn stop_waiting(&mut self, id: u64) -> Option<Wait> {
        let w = self.waits.remove(&id)?;
        self.fetching.remove(&w.call.from.connection);
        self.timers.remove(&w.timer);
        for slot in &w.slots {
            if let Some(p) = self.parts.get_mut(slot) {
                p.waiting.remove(&id);
                if p.end == 0 && p.waiting.is_empty() {
                    self.parts.remove(slot);
                }
            }
        }
        Some(w)
    }

    /// Answers a fetch that has waited, with whatever there is by now.
    pub(super) fn end_wait(&mut self, id: u64, out: &mut Out) {
        let Some(w) = self.stop_waiting(id) else { return };
        self.spent += w.slots.len() as u64;
        if let Body::Fetch(r) = w.call.request.body() {
            let found = self.look(&w.call, r).0;
            self.fetched(w.call.from, found, out);
        }
    }

    fn fetched(&mut self, to: Address, found: Fetched, out: &mut Out) {
        let list = if found.cold.is_empty() {
            self.traffic.sent.records += found.hot.records;
            self.traffic.sent.bytes += found.hot.bytes;
            &mut out.replies
        } else {
            &mut out.slow
        };
        list.push(Reply { to, answer: Answer::Fetched(Box::new(found)) });
    }

    // ---- List offsets.

    /// Somebody who reads only what is committed finds nothing beyond that, and the end is there.
    pub(super) fn find(&self, slot: u64, time: i64, committed: bool) -> Result<Found, Error> {
        let part = self.partition(slot).ok_or(Error::UnknownTopicOrPartition)?;
        // What is looked for in the files later can be newer than this moment. Only readers of what is committed may not hear of it.
        let (start, end) = (part.start, if committed { part.stable() } else { i64::MAX });
        let at = match time {
            -1 => Some((end.min(part.durable), -1)),
            -2 | -4 => Some((start, -1)),
            _ => None,
        };
        if time < 0 && time != -3 {
            return Ok(Found { at, rest: None, end: i64::MAX });
        }
        let (mut near, older) = (decide(part, time), start < part.near());
        let here = |s: &Slice| if let Slice::Here(b) = s { Some(b.clone()) } else { None };
        let at = near.iter().map(here).collect::<Option<Vec<_>>>().map(|all| {
            near.clear();
            batch::search(&all, start, time)
        });
        let rest = (older || !near.is_empty()).then_some(Rest { slot, start, time, near, older });
        Ok(Found { at: at.flatten(), rest, end })
    }

    /// Records before an offset go, although they are not old yet. Returns where the partition begins now. -1 stands for everything there is.
    pub(super) fn cut(&mut self, slot: u64, offset: i64) -> Result<i64, Error> {
        let part = self.partition(slot).ok_or(Error::UnknownTopicOrPartition)?;
        let offset = if offset == -1 { part.durable } else { offset };
        if offset < 0 || offset > part.durable {
            return Err(Error::OffsetOutOfRange);
        }
        let start = part.start.max(offset);
        if start > part.start {
            self.change(&Change::Start { slot, offset });
            self.loosen();
        }
        Ok(start)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{hash::Random, slice};

    struct File(Vec<u8>);

    impl slice::Source for File {
        fn copy(&self, at: u64, to: &mut [u8]) -> io::Result<()> {
            to.copy_from_slice(&self.0[at as usize..][..to.len()]);
            Ok(())
        }

        fn is_near(&self, _: &Range<u64>) -> bool {
            true
        }

        fn file(&self) -> Option<&std::fs::File> {
            None
        }
    }

    /// Batches in memory and in files, and everywhere between them some that were aborted.
    #[test]
    fn what_was_aborted_is_left_out() {
        let (mut whole, mut parts) = (0, 0);
        for seed in 0..2_000 {
            let mut random = Random(seed);
            let first = random.below(1_000) as i64;
            let (mut slices, aborted, mut truth) = (Vec::new(), Shared::default(), Vec::new());
            let mut next = first;
            for _ in 0..1 + random.below(4) {
                let (mut bytes, start) = (Vec::new(), next);
                for _ in 0..1 + random.below(6) {
                    let records = vec![(5, &b"key"[..], &b"value"[..]); 1 + random.below(3) as usize];
                    // One half of the producers never abort anything.
                    let producer = random.below(8) as i64;
                    let mut b = batch::build(&records, producer, 0, 0);
                    b[22] |= 0x10 * (random.below(5) > 0) as u8;
                    b[..8].copy_from_slice(&next.to_be_bytes());
                    let offsets = next..next + records.len() as i64;
                    next = offsets.end;
                    if producer < 4 && random.below(2) == 0 {
                        aborted.add(producer, offsets);
                        // What is no part of a transaction counts at once.
                        truth.extend((b[22] & 0x10 == 0).then(|| b.clone()));
                    } else {
                        truth.push(b.clone());
                    }
                    bytes.extend_from_slice(&b);
                }
                slices.push(match random.below(2) {
                    0 => Slice::Here(Bytes::from(&bytes[..])),
                    _ => {
                        let (at, len) = (random.below(100), bytes.len());
                        let file = File([&vec![0; at as usize][..], &bytes].concat());
                        Slice::There(slice::Part::new(Arc::new(file), at, len, next - start))
                    }
                });
            }
            let (mut at, mut out) = (first, Vec::new());
            for slice in slices {
                let offsets = at..slice.end(at);
                at = offsets.end;
                leave_out(slice, offsets, &aborted, &mut out).unwrap();
            }
            assert_eq!(at, next);
            assert!(out.iter().all(|s| s.len() > 0), "a slice with nothing in it");
            whole += out.iter().filter(|s| matches!(s, Slice::There(_))).count();
            parts += out.len();
            let out: Vec<u8> = out.iter().flat_map(|s| s.read().unwrap().to_vec()).collect();
            assert_eq!(out, truth.concat(), "seed {seed}");
        }
        assert!(whole > 500 && parts > 5_000, "too easy: {whole} of {parts} straight from a file");
    }

    #[test]
    fn what_brings_a_client_past_an_offset_is_a_whole_batch() {
        for offset in [0, 7, 1 << 40] {
            let b = batch::past(offset);
            let head = batch::Batch::read(&b).unwrap();
            assert_eq!((head.base, head.end(), head.len as usize), (offset, offset + 1, b.len()));
            assert_eq!((head.attributes, head.producer, head.crc), (0x30, -1, crc32c::crc32c(&b[batch::COVERED..])));
            let one = batch::records(&b).next().unwrap();
            assert_eq!((one.offset, one.key), (offset, Some(&[0, 0, 0, 1][..])));
        }
    }
}
