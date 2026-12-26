//! Records go in and come out: produce, fetch and list offsets.
use super::{
    Answer, At, Call, Core, Out, Reply, Timer, answer,
    topics::{Part, Topic},
};
use crate::{
    archive::Archive,
    buf::Bytes,
    journal::{BATCH, Entry},
    protocol::{
        batch::{self, Batch},
        error::Error,
        messages::*,
        request::{Body, respond},
        wire::{Records, Uuid, Writer},
    },
};
use std::{
    io,
    ops::Range,
    sync::{Arc, atomic::Ordering::SeqCst},
};

/// A fetch that waits for more records.
pub(super) struct Wait {
    pub call: Call,
    pub slots: Vec<u64>,
    pub need: usize,
    pub have: usize,
    pub timer: At,
}

/// The answer to a fetch. It is written out by the thread that sends it, not by the core.
pub struct Fetched {
    version: i16,
    correlation: i32,
    committed: bool,
    topics: Vec<(Option<Arc<str>>, Uuid, Range<usize>)>,
    parts: Vec<Found>,
    slices: Vec<Bytes>,
    cold: Vec<Cold>,
}

/// Records that have to come from a segment, and for which part of the answer.
struct Cold {
    part: usize,
    slot: u64,
    /// Up to what is confirmed now. More can be there by the time this is read, but the answer says already where the end is.
    offsets: Range<i64>,
    limit: usize,
}

struct Found {
    index: i32,
    error: Error,
    high: i64,
    start: i64,
    slices: Range<usize>,
}

impl Fetched {
    /// The bytes of the response with gaps where the slices belong, in the same order.
    pub fn encode(&self) -> Writer {
        use fetch_response::*;
        let part = |p: &Found| PartitionData {
            partition_index: p.index,
            error_code: p.error.code(),
            high_watermark: p.high,
            last_stable_offset: p.high,
            log_start_offset: p.start,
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
        respond(&FetchResponse { responses, ..Default::default() }, self.version, self.correlation)
    }

    /// Gets the records that are not in memory any more.
    pub fn fill(&mut self, archive: &Archive) -> io::Result<()> {
        let mut read = std::mem::take(&mut self.cold).into_iter().peekable();
        let old = std::mem::take(&mut self.slices);
        for (i, p) in self.parts.iter_mut().enumerate() {
            let from = self.slices.len();
            self.slices.extend_from_slice(&old[p.slices.clone()]);
            while let Some(c) = read.next_if(|c| c.part == i) {
                self.slices.extend(unless_gone(archive.read(c.slot, c.offsets, c.limit))?);
            }
            p.slices = from..self.slices.len();
        }
        Ok(())
    }

    pub fn slices(&self) -> &[Bytes] {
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
                out.extend_from_slice(s);
                len -= s.len();
            }
        }
        out.extend_from_slice(&w.buf[at..]);
        out
    }
}

impl Core {
    /// A partition of a topic, and its slot.
    fn place(&self, topic: &Topic, number: i32) -> Result<(u64, &Part), Error> {
        let slot = usize::try_from(number).ok().and_then(|n| topic.slots.get(n));
        slot.and_then(|s| Some((*s, &**self.parts.get(s)?))).ok_or(Error::UnknownTopicOrPartition)
    }

    // ---- Produce.

    pub(super) fn produce(&mut self, call: &Call, r: &ProduceRequest<'_>, out: &mut Out) {
        use produce_response::*;
        let mut batches = call.request.batches.iter();
        let (mut stored, mut failed) = (false, false);
        let mut responses = Vec::with_capacity(r.topic_data.len());
        for t in &r.topic_data {
            let mut partition_responses = Vec::with_capacity(t.partition_data.len());
            for p in &t.partition_data {
                let result = match (batches.next(), &p.records) {
                    _ if !(-1..=1).contains(&r.acks) => Err(Error::InvalidRequiredAcks),
                    (Some(Ok(batch)), Records::Here(bytes)) => {
                        self.append(call, t.name, t.topic_id, p.index, *batch, bytes)
                    }
                    (Some(Err(e)), _) => Err(*e),
                    _ => Err(Error::InvalidRecord),
                };
                stored |= result.is_ok();
                failed |= result.is_err();
                partition_responses.push(match result {
                    Ok((base_offset, log_append_time_ms, log_start_offset)) => PartitionProduceResponse {
                        index: p.index,
                        base_offset,
                        log_append_time_ms,
                        log_start_offset,
                        ..Default::default()
                    },
                    Err(e) => PartitionProduceResponse {
                        index: p.index,
                        error_code: e.code(),
                        base_offset: -1,
                        error_message: e.message(),
                        ..Default::default()
                    },
                });
            }
            responses.push(TopicProduceResponse { name: t.name, topic_id: t.topic_id, partition_responses });
        }
        // A batch may be one that came before and is still on its way to the disk, so this waits for everything.
        let after = if stored { self.log.added } else { 0 };
        if r.acks == 0 {
            // Closing is the only way to tell a producer that listens to nothing.
            // Until its records are on disk the request counts as unanswered, which keeps such a producer from filling the memory.
            let answer = if failed { Answer::Close } else { Answer::Nothing };
            return self.reply_after(after, call.from, answer, out);
        }
        let answer = answer(call, &ProduceResponse { responses, ..Default::default() });
        self.reply_after(after, call.from, answer, out);
    }

    /// Returns the first offset, the time if the server set it, and the first offset the partition still has.
    fn append(
        &mut self,
        call: &Call,
        name: &str,
        id: Uuid,
        number: i32,
        mut b: Batch,
        bytes: &[u8],
    ) -> Result<(i64, i64, i64), Error> {
        let topic = self.topics.find(name, id)?;
        let (slot, part) = self.place(topic, number)?;
        let limits = &topic.limits;
        if b.len > limits.message || b.len as usize > self.settings.batch() {
            return Err(Error::MessageTooLarge);
        }
        if !limits.stamp
            && (b.max_time > self.now.wall.saturating_add(limits.late)
                || b.first_time < self.now.wall.saturating_sub(limits.early))
        {
            return Err(Error::InvalidTimestamp);
        }
        let stamp = if limits.stamp { self.now.wall } else { -1 };
        if let Some(base) = self.producers.check(slot, &b)? {
            return Ok((base, stamp, part.start));
        }
        let payload: Bytes = if limits.stamp {
            let mut own = bytes.to_vec();
            batch::stamp(&mut own, self.now.wall);
            b = Batch::read(&own).ok_or(Error::InvalidRecord)?;
            own[..].into()
        } else {
            call.request.keep(bytes)
        };
        let wall = self.now.wall;
        self.make_room(b.len as usize);
        let part = self.part(slot).ok_or(Error::UnknownTopicOrPartition)?;
        b.base = part.end;
        part.took(&b);
        let start = part.start;
        self.producers.took(slot, &b, wall, &mut self.random);
        self.push(Entry { kind: BATCH, slot, base: b.base, len: b.len, crc: b.crc }, payload);
        Ok((b.base, stamp, start))
    }

    pub(super) fn init_producer(&mut self, call: &Call, r: &InitProducerIdRequest<'_>, out: &mut Out) {
        let message = if r.transactional_id.is_some() {
            InitProducerIdResponse {
                error_code: Error::InvalidRequest.code(),
                producer_id: -1,
                producer_epoch: -1,
                ..Default::default()
            }
        } else {
            InitProducerIdResponse { producer_id: self.producer_id(), producer_epoch: 0, ..Default::default() }
        };
        let answer = answer(call, &message);
        self.reply(call.from, answer, out);
    }

    /// Every start takes a run of numbers at random, and another one when it is used up.
    ///
    /// Two producers with one id would be worse than a lost record: the batches of the second look like repeated ones of the first, and are
    /// confirmed without being stored. Numbers that go on from the last one need a note in the journal, and that can be lost in a power cut.
    /// They stay below 2^53, because some clients keep them in a floating point number.
    fn producer_id(&mut self) -> i64 {
        const RUN: u32 = 20;
        if self.ids.0 == self.ids.1 {
            let first = ((self.random.draw() >> (64 - 53 + RUN)) << RUN) as i64;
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
            committed: r.isolation_level == 1,
            topics: Vec::with_capacity(r.topics.len()),
            parts: Vec::with_capacity(count),
            slices: Vec::new(),
            cold: Vec::new(),
        };
        let (mut slots, mut bytes, mut failed) = (Vec::with_capacity(count), 0, false);
        for t in &r.topics {
            let first = found.parts.len();
            let topic = self.topics.find(t.topic, t.topic_id);
            for p in &t.partitions {
                let from = found.slices.len();
                let mut one = Found { index: p.partition, error: Error::None, high: -1, start: -1, slices: from..from };
                match topic.and_then(|t| self.place(t, p.partition)) {
                    Ok((slot, part)) => {
                        (one.high, one.start) = (part.durable, part.start);
                        slots.push(slot);
                        if p.current_leader_epoch > 0 {
                            one.error = Error::UnknownLeaderEpoch;
                        } else if p.fetch_offset < part.start || p.fetch_offset > part.end {
                            one.error = Error::OffsetOutOfRange;
                            one.high = -1;
                        } else {
                            let left = (r.max_bytes.max(0) as usize).saturating_sub(bytes);
                            let limit = left.min(p.partition_max_bytes.max(0) as usize);
                            if p.fetch_offset < part.recent.front().map_or(part.durable, |s| s.base) {
                                if limit > 0 || bytes == 0 {
                                    found.cold.push(Cold {
                                        part: found.parts.len(),
                                        slot,
                                        offsets: p.fetch_offset..part.durable,
                                        limit,
                                    });
                                    bytes += limit.max(1);
                                }
                            } else {
                                bytes += self.collect(part, p.fetch_offset, limit, bytes == 0, &mut found.slices);
                                one.slices.end = found.slices.len();
                            }
                        }
                    }
                    Err(e) => one.error = e,
                }
                failed |= one.error != Error::None;
                found.parts.push(one);
            }
            let name = (found.version < 13).then(|| topic.map_or_else(|_| t.topic.into(), |x| x.name.clone()));
            found.topics.push((name, t.topic_id, first..found.parts.len()));
        }
        (found, bytes, slots, failed)
    }

    /// Adds the batches from `offset` on, up to `limit` bytes. The first batch of an answer may be larger, or a consumer could get stuck.
    fn collect(&self, part: &Part, offset: i64, limit: usize, first: bool, slices: &mut Vec<Bytes>) -> usize {
        let mut bytes = 0;
        let start = part.recent.partition_point(|s| s.end <= offset);
        for s in part.recent.range(start..) {
            if bytes + s.bytes.len() > limit && !(first && bytes == 0) {
                break;
            }
            slices.push(s.bytes.clone());
            bytes += s.bytes.len();
        }
        bytes
    }

    pub(super) fn fetch(&mut self, call: Call, out: &mut Out) {
        let Body::Fetch(r) = call.request.body() else { return };
        let (found, bytes, slots, failed) = self.look(&call, r);
        let need = r.min_bytes.min(r.max_bytes).max(0) as usize;
        let wait = r.max_wait_ms;
        if failed || bytes >= need || wait <= 0 || slots.is_empty() || call.peer.gone.load(SeqCst) {
            return fetched(call.from, found, out);
        }
        let timer = self.timer(wait as i64, Timer::Fetch(self.counter + 1));
        let id = timer.1;
        for slot in &slots {
            if let Some(p) = self.part(*slot) {
                p.waiting.insert(id);
            }
        }
        self.fetching.insert(call.from.connection, id);
        self.waits.insert(id, Wait { call, slots, need, have: bytes, timer });
    }

    pub(super) fn stop_waiting(&mut self, id: u64) -> Option<Wait> {
        let w = self.waits.remove(&id)?;
        self.fetching.remove(&w.call.from.connection);
        self.timers.remove(&w.timer);
        for slot in &w.slots {
            if let Some(p) = self.part(*slot) {
                p.waiting.remove(&id);
            }
        }
        Some(w)
    }

    /// Answers a fetch that has waited, with whatever there is by now.
    pub(super) fn end_wait(&mut self, id: u64, out: &mut Out) {
        let Some(w) = self.stop_waiting(id) else { return };
        self.spent += w.slots.len() as u64;
        if let Body::Fetch(r) = w.call.request.body() {
            fetched(w.call.from, self.look(&w.call, r).0, out);
        }
    }

    // ---- List offsets.

    pub(super) fn list_offsets(&mut self, call: &Call, r: &ListOffsetsRequest<'_>, out: &mut Out) {
        type Topic<'a> = Result<&'a super::topics::Topic, Error>;
        let one = |t: Topic, p: &list_offsets_request::ListOffsetsPartition| match t
            .and_then(|t| self.place(t, p.partition_index))
        {
            Err(error) => Listing { index: p.partition_index, error, found: None, search: None },
            Ok((slot, part)) => Listing {
                index: p.partition_index,
                error: Error::None,
                found: self.find_offset(part, p.timestamp),
                search: (p.timestamp >= 0 || p.timestamp == -3)
                    .then_some((slot, part.start, p.timestamp))
                    .filter(|_| part.start < part.recent.front().map_or(part.durable, |s| s.base)),
            },
        };
        let topics: Vec<_> = r
            .topics
            .iter()
            .map(|t| {
                let topic = self.topics.find(t.name, Uuid::ZERO);
                (t.name.into(), t.partitions.iter().map(|p| one(topic, p)).collect::<Vec<_>>())
            })
            .collect();
        let cold = topics.iter().any(|t: &(String, _)| t.1.iter().any(|p| p.search.is_some()));
        let listed = Listed { version: call.request.version, correlation: call.request.correlation, topics };
        if cold {
            out.cold.push(Reply { to: call.from, answer: Answer::Listed(Box::new(listed)) });
        } else {
            self.reply(call.from, Answer::Bytes(listed.encode()), out);
        }
    }

    /// An offset and its time, for one of the protocol's special values or for a time of day. Looks only at what is in memory.
    fn find_offset(&self, part: &Part, time: i64) -> Option<(i64, i64)> {
        let exact = |s: &super::topics::Span, time| {
            let b = &s.bytes;
            // Records in a compressed batch are not looked at one by one: the consumer skips to the right one itself.
            let found = Batch::read(b).filter(|b| !b.compressed()).and_then(|_| batch::find_time(b, time));
            found.unwrap_or((s.base, s.max_time))
        };
        let visible = || part.recent.iter().filter(|s| s.end > part.start);
        match time {
            -1 => Some((part.durable, -1)),
            -2 | -4 => Some((part.start, -1)),
            -3 => visible().max_by_key(|s| (s.max_time, std::cmp::Reverse(s.base))).map(|s| exact(s, s.max_time)),
            0.. => visible().find(|s| s.max_time >= time).map(|s| exact(s, time)),
            _ => None,
        }
    }
}

fn fetched(to: super::Address, found: Fetched, out: &mut Out) {
    let list = if found.cold.is_empty() { &mut out.replies } else { &mut out.cold };
    list.push(Reply { to, answer: Answer::Fetched(Box::new(found)) });
}

/// A segment can be deleted while somebody is on the way to it. Then there is nothing to find, and the client asks again.
fn unless_gone<T: Default>(found: io::Result<T>) -> io::Result<T> {
    found.or_else(|e| if e.kind() == io::ErrorKind::NotFound { Ok(T::default()) } else { Err(e) })
}

/// The answer to list offsets.
pub struct Listed {
    version: i16,
    correlation: i32,
    topics: Vec<(String, Vec<Listing>)>,
}

struct Listing {
    index: i32,
    error: Error,
    /// Offset and time, as far as the records in memory tell.
    found: Option<(i64, i64)>,
    /// Older records may hold a better answer: slot, first offset and time to look for.
    search: Option<(u64, i64, i64)>,
}

impl Listed {
    pub fn fill(&mut self, archive: &Archive) -> io::Result<()> {
        for p in self.topics.iter_mut().flat_map(|t| &mut t.1) {
            let Some((slot, start, time)) = p.search.take() else { continue };
            let time = if time == -3 {
                let Some(latest) =
                    unless_gone(archive.latest(slot, start))?.filter(|t| p.found.is_none_or(|f| f.1 <= *t))
                else {
                    continue;
                };
                latest
            } else {
                time
            };
            p.found = unless_gone(archive.find_time(slot, start, time))?.or(p.found);
        }
        Ok(())
    }

    pub fn encode(&self) -> Vec<u8> {
        use list_offsets_response::*;
        let one = |p: &Listing| {
            let (offset, timestamp) = p.found.unwrap_or((-1, -1));
            let leader_epoch = if p.found.is_some() { 0 } else { -1 };
            ListOffsetsPartitionResponse {
                partition_index: p.index,
                error_code: p.error.code(),
                offset,
                timestamp,
                leader_epoch,
            }
        };
        let topics = self
            .topics
            .iter()
            .map(|t| ListOffsetsTopicResponse { name: &t.0, partitions: t.1.iter().map(one).collect() })
            .collect();
        respond(&ListOffsetsResponse { topics, ..Default::default() }, self.version, self.correlation).buf
    }
}
