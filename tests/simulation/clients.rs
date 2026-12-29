//! Clients that remember every promise of the server, and check that it keeps them.
//!
//! What a client heard is a fact, and facts are numbered. After a power cut all of them still have to hold, if a record is on disk before it is
//! confirmed. If not, those hold that were known before the last flush began, and what is left is an earlier state without holes.
use crate::world::{HONEST, World};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use velocior::protocol::{
    batch::{self, Batch},
    error::Error,
    messages::*,
    request::hear,
    wire::{Message, Records, Uuid},
};

/// Milliseconds: a client does not send a batch again that is older. The server forgets a producer after a day.
const GIVE_UP: i64 = 80_000_000;

/// What a client sent: enough to recognize it, and to say when it may go.
struct Sent {
    count: i32,
    max_time: i64,
    len: usize,
    /// Where it lies, once that is known.
    base: Option<i64>,
    /// It was on its way for so long that the server had forgotten its producer, and took it for a new one. The same happens in Kafka.
    late: bool,
}

struct Known {
    end: i64,
    batch: u64,
    fact: u64,
    removed: bool,
}

#[derive(Default)]
pub struct Part {
    fact: u64,
    sent: BTreeMap<u64, Sent>,
    known: BTreeMap<i64, Known>,
    /// Records before these offsets are deleted for certain.
    starts: Vec<(i64, u64)>,
    /// The furthest offset that somebody wanted to delete records up to.
    cut: i64,
    /// The highest offset that consumers may read up to.
    pub high: i64,
}

pub struct Topic {
    pub name: String,
    fact: u64,
    pub parts: Vec<Part>,
    /// For each partition that somebody asked for the last fact and the time then. The first ones are as old as the topic.
    pub asked: Vec<(u64, i64)>,
    retention: Option<i64>,
    bytes: Option<i64>,
    compact: bool,
    /// Records only go because there are newer ones with their keys.
    only: bool,
    /// Somebody wants to delete it, and since when it is deleted.
    pub ending: bool,
    gone: Option<u64>,
}

#[derive(Clone)]
struct Wanted {
    name: String,
    parts: usize,
    retention: Option<i64>,
    bytes: Option<i64>,
    compact: bool,
    only: bool,
}

/// The key of a record, which follows from its batch and its place in it. There are few of them, so each one comes again soon.
fn key(batch: u64, i: usize) -> Vec<u8> {
    format!("key-{}", batch.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(20 + 5 * i as u32) % 9).into_bytes()
}

struct Flight {
    batch: u64,
    /// When it was sent first.
    time: i64,
    bytes: Vec<u8>,
    request: Option<u64>,
}

/// A producer that sends a batch again until it is confirmed, always with the same number.
struct Producer {
    topic: Uuid,
    part: i32,
    id: Option<i64>,
    /// Its connection. Batches with numbers only stay in order if they come on one.
    line: Option<u64>,
    asked: Option<u64>,
    sequence: i32,
    flights: VecDeque<Flight>,
}

enum Asked {
    Create(Wanted),
    Delete(Uuid),
    /// So many partitions a topic shall have.
    Grow(Uuid, usize),
    /// Which topics there are, and the last fact when that was asked.
    Topics(u64),
    Cut(Uuid, i32, i64),
    Produce(Uuid, Vec<(i32, u64)>),
    Again(usize, u64),
    /// From this offset on, up to so many bytes.
    Fetch(Uuid, i32, i64, i32),
    /// The offset for a time, and the last fact when that was asked.
    Offset(Uuid, i32, i64, u64),
    Id(usize),
}

/// The number of a batch that these clients made: it is at the start of the first value, see `Clients::batch`.
fn made(bytes: &[u8]) -> Option<u64> {
    let value = batch::records(bytes).next()?.value?;
    Some(u64::from_le_bytes(value.get(..8)?.try_into().unwrap()))
}

pub struct Clients {
    pub topics: BTreeMap<Uuid, Topic>,
    wanted: Vec<Wanted>,
    producers: Vec<Producer>,
    /// Requests with a batch that has a number, also those of connections that are gone: when it was made, and where it goes.
    again: Vec<(u64, i64, Uuid, i32, u64)>,
    asked: BTreeMap<u64, (i16, Asked)>,
    batches: u64,
    /// For each batch the number of the first request with it. Once it is confirmed, the last request at that time, and its offset.
    order: BTreeMap<u64, (u64, Option<(u64, i64)>)>,
    names: u64,
    ids: BTreeSet<i64>,
    facts: u64,
    /// The last fact that no crash can take away.
    pub sure: u64,
    /// After a start: the last one that has to be there now.
    pub expected: u64,
    /// Topic, partition, the time that was asked for, and where a better answer begins. It must be deleted by now.
    suspects: Vec<(Uuid, i32, i64, i64)>,
    /// The flush that was begun last, and the facts at that time.
    flush: (u64, u64),
    /// How large the batches are, for the whole run.
    pub size: u64,
    /// Something that was confirmed may be lost, as this server does not promise more.
    lost: bool,
    /// There was a power cut, and what it took is not known yet.
    unsure: bool,
    pub checked: u64,
    /// Batches that were not taken because the disk had no space.
    pub refusals: u64,
    /// All bytes that were confirmed.
    pub stored: u64,
    /// How many bytes each partition may keep, if it is the same for all of them.
    pub most: Option<i64>,
    /// The offsets of the records that were read last from a compacted partition.
    there: BTreeSet<i64>,
}

pub fn read<'a, M: Message<'a>>(bytes: &'a [u8], version: i16) -> M {
    hear::<M>(&bytes[4..], version).expect("an answer cannot be read").1
}

/// Any version of a request that the server knows, from `least` on.
pub fn version<'a, M: Message<'a>>(w: &mut World, least: i16) -> i16 {
    let (_, _, low, high, _) = *APIS.iter().find(|a| a.0 == M::KEY).unwrap();
    let low = low.max(least);
    low + w.random.below((high - low + 1) as u64) as i16
}

pub const UNKNOWN: [i16; 2] = [Error::UnknownTopicOrPartition as i16, Error::UnknownTopicId as i16];

impl Clients {
    pub fn new(w: &mut World) -> Clients {
        Clients {
            topics: BTreeMap::new(),
            wanted: Vec::new(),
            producers: Vec::new(),
            again: Vec::new(),
            asked: BTreeMap::new(),
            batches: 0,
            order: BTreeMap::new(),
            names: 0,
            ids: BTreeSet::new(),
            facts: 0,
            sure: 0,
            expected: 0,
            suspects: Vec::new(),
            flush: (0, 0),
            size: [200, 3000, 60_000][w.random.below(3) as usize],
            lost: false,
            unsure: false,
            checked: 0,
            refusals: 0,
            stored: 0,
            most: None,
            there: BTreeSet::new(),
        }
    }

    pub fn open(&self) -> usize {
        self.asked.len()
    }

    pub fn asks(&self, number: u64) -> bool {
        self.asked.contains_key(&number)
    }

    pub fn facts(&self) -> u64 {
        self.facts
    }

    pub fn fact(&mut self) -> u64 {
        self.facts += 1;
        self.facts
    }

    /// The topic that has this name now.
    pub fn named(&self, name: &str) -> Option<(Uuid, &Topic)> {
        self.topics.iter().find(|t| t.1.name == name && !t.1.ending).map(|t| (*t.0, t.1))
    }

    /// The first offset that can be read. None if the server ends first.
    pub fn first(&mut self, w: &mut World, id: Uuid, part: i32) -> Option<i64> {
        let (number, version) = self.send_offset(w, id, part, -2);
        let bytes = self.wait(w, number)?;
        let r: ListOffsetsResponse = read(&bytes, version);
        Some(r.topics[0].partitions[0].offset)
    }

    /// A topic nobody wants to delete.
    fn any_topic(&self, w: &mut World) -> Option<Uuid> {
        let all: Vec<Uuid> = self.topics.iter().filter(|t| !t.1.ending).map(|t| *t.0).collect();
        (!all.is_empty()).then(|| all[w.random.below(all.len() as u64) as usize])
    }

    // ---- Asking.

    /// One of the clients does something.
    pub fn act(&mut self, w: &mut World) {
        match w.random.below(100) {
            0..45 => self.produce(w),
            45..60 => self.produce_again(w),
            60..80 => self.fetch(w),
            80..86 => self.find_offset(w),
            86..90 => self.create(w),
            90..92 => self.grow(w),
            92..95 => self.cut(w),
            95 => self.delete(w),
            96..98 => self.look_at_topics(w),
            _ => {}
        }
    }

    pub fn create(&mut self, w: &mut World) {
        if self.topics.values().filter(|t| !t.ending).count() >= 6 {
            return;
        }
        // Sometimes a name comes back that a deleted topic had.
        let name = |t: &Topic| t.gone.map(|_| t.name.clone());
        let taken = |n: &String| self.topics.values().any(|t| t.name == *n && t.gone.is_none());
        let asked = |n: &String| self.asked.values().any(|a| matches!(&a.1, Asked::Create(w) if w.name == *n));
        let old = self.topics.values().filter_map(name).find(|n| !taken(n) && !asked(n));
        let name = old.filter(|_| w.random.below(2) == 0).unwrap_or_else(|| {
            self.names += 1;
            format!("topic-{}", self.names)
        });
        // One that is only compacted keeps its records, whatever it says about their age and size.
        let policy = w.random.below(6);
        let only = policy == 0 && self.most.is_none();
        let mut wanted = Wanted {
            name: name.clone(),
            // Every partition keeps at least one batch, and with it a whole segment.
            parts: if self.most.is_some() { 1 } else { [1, 1, 3, 40][w.random.below(4) as usize] },
            retention: (w.random.below(3) == 0).then(|| 1000 << w.random.below(12)),
            bytes: self.most.or_else(|| (w.random.below(4) == 0).then(|| 10_000 << w.random.below(8))),
            compact: policy < 3,
            only,
        };
        if only {
            (wanted.retention, wanted.bytes) = (None, None);
        }
        self.send_create(w, wanted);
    }

    fn send_create(&mut self, w: &mut World, wanted: Wanted) {
        use create_topics_request::*;
        let only = wanted.only;
        w.compacts |= wanted.compact;
        let texts = [("retention.ms", wanted.retention), ("retention.bytes", wanted.bytes)];
        let most = if only { 1 } else { -1 };
        let mut texts: Vec<(&str, String)> = texts.iter().map(|t| (t.0, t.1.unwrap_or(most).to_string())).collect();
        if wanted.compact {
            texts.push(("cleanup.policy", if only { "compact" } else { "compact,delete" }.into()));
            texts.push(("min.cleanable.dirty.ratio", ["0", "0.1", "0.5"][w.random.below(3) as usize].into()));
            if w.random.below(4) == 0 {
                texts.push(("min.compaction.lag.ms", w.random.below(5000).to_string()));
            }
            if w.random.below(4) == 0 {
                texts.push(("max.compaction.lag.ms", [100, 30_000, 100_000][w.random.below(3) as usize].to_string()));
            }
        }
        let configs = texts.iter().map(|(name, v)| CreatableTopicConfig { name, value: Some(v) }).collect();
        let topic = CreatableTopic {
            name: &wanted.name.clone(),
            num_partitions: wanted.parts as i32,
            replication_factor: 1,
            configs,
            ..Default::default()
        };
        let number = w.send(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 7);
        self.asked.insert(number, (7, Asked::Create(wanted)));
    }

    fn delete(&mut self, w: &mut World) {
        if let Some(id) = self.any_topic(w) {
            self.send_delete(w, id);
        }
    }

    fn send_delete(&mut self, w: &mut World, id: Uuid) {
        use delete_topics_request::*;
        self.topics.get_mut(&id).unwrap().ending = true;
        let topics = vec![DeleteTopicState { name: None, topic_id: id }];
        let number = w.send(&DeleteTopicsRequest { topics, timeout_ms: 1000, ..Default::default() }, 6);
        trace!("{id:?} shall be deleted, request {number}");
        self.asked.insert(number, (6, Asked::Delete(id)));
    }

    fn grow(&mut self, w: &mut World) {
        use create_partitions_request::*;
        if self.most.is_some() {
            return; // the disk of such a story has room for one segment of each topic
        }
        let Some(id) = self.any_topic(w) else { return };
        let t = self.topics.get_mut(&id).unwrap();
        (0..1 + w.random.below(3)).for_each(|_| t.asked.push((self.facts, w.now.wall)));
        let topic = CreatePartitionsTopic { name: &t.name, count: t.asked.len() as i32, assignments: None };
        let version = version::<CreatePartitionsRequest>(w, 0);
        let r = CreatePartitionsRequest { topics: vec![topic], timeout_ms: 1000, validate_only: false };
        let number = w.send(&r, version);
        trace!("{id:?} shall have {} partitions, request {number}", t.asked.len());
        let count = t.asked.len();
        self.asked.insert(number, (version, Asked::Grow(id, count)));
    }

    fn look_at_topics(&mut self, w: &mut World) {
        let number = w.send(&MetadataRequest { topics: None, ..Default::default() }, 13);
        self.asked.insert(number, (13, Asked::Topics(self.facts)));
    }

    fn cut(&mut self, w: &mut World) {
        use delete_records_request::*;
        let Some(id) = self.any_topic(w) else { return };
        let t = self.topics.get_mut(&id).unwrap();
        if t.only {
            // The server refuses that.
            return;
        }
        let part = w.random.below(t.parts.len() as u64) as usize;
        let p = &mut t.parts[part];
        let offset = p.known.last_key_value().map_or(0, |k| w.random.below(k.1.end as u64 + 1) as i64);
        p.cut = p.cut.max(offset);
        let partitions = vec![DeleteRecordsPartition { partition_index: part as i32, offset }];
        let topics = vec![DeleteRecordsTopic { name: &t.name, partitions }];
        let version = version::<DeleteRecordsRequest>(w, 0);
        let number = w.send(&DeleteRecordsRequest { topics, timeout_ms: 1000 }, version);
        self.asked.insert(number, (version, Asked::Cut(id, part as i32, offset)));
    }

    /// A batch whose records say which one it is.
    fn batch(&mut self, w: &mut World, most: usize) -> (u64, i32, i64, Vec<(i64, Vec<u8>)>) {
        self.batches += 1;
        let batch = self.batches;
        let count = 1 + w.random.below(5) as i32;
        let size = (w.random.below(self.size) as usize).min(most.saturating_sub(500)) / count as usize;
        let old = if w.random.below(10) == 0 { 1_000_000 } else { 1000 };
        let one = |i: i32, time| {
            let mut value = batch.to_le_bytes().to_vec();
            value.extend_from_slice(&i.to_le_bytes());
            value.resize(12 + size, batch as u8 ^ i as u8);
            (time, value)
        };
        let records: Vec<_> = (0..count).map(|i| one(i, w.now.wall - w.random.below(old) as i64)).collect();
        (batch, count, records.iter().map(|r| r.0).max().unwrap(), records)
    }

    fn build(records: &[(i64, Vec<u8>)], id: i64, sequence: i32) -> Vec<u8> {
        let number = |value: &[u8]| u64::from_le_bytes(value[..8].try_into().unwrap());
        let keys: Vec<_> = records.iter().enumerate().map(|(i, r)| key(number(&r.1), i)).collect();
        let all: Vec<(i64, &[u8], &[u8])> = records.iter().zip(&keys).map(|(r, k)| (r.0, &k[..], &r.1[..])).collect();
        batch::build(&all, id, if id < 0 { -1 } else { 0 }, sequence)
    }

    /// Without numbers: such a batch is sent once, and lost if the server ends.
    pub fn produce(&mut self, w: &mut World) {
        use produce_request::*;
        let Some(id) = self.any_topic(w) else { return };
        let parts = self.topics[&id].parts.len() as u64;
        let mut data: BTreeMap<i32, (u64, Vec<u8>)> = BTreeMap::new();
        for _ in 0..1 + w.random.below(4) {
            let part = w.random.below(parts) as i32;
            let (batch, count, max_time, records) = self.batch(w, w.batch());
            let bytes = Clients::build(&records, -1, -1);
            let sent = Sent { count, max_time, len: bytes.len(), base: None, late: false };
            if let std::collections::btree_map::Entry::Vacant(e) = data.entry(part) {
                e.insert((batch, bytes));
                self.topics.get_mut(&id).unwrap().parts[part as usize].sent.insert(batch, sent);
            }
        }
        let partition_data = data
            .iter()
            .map(|(index, d)| PartitionProduceData { index: *index, records: Records::Here(&d.1) })
            .collect();
        let acks = [-1, -1, 1, 0][w.random.below(4) as usize];
        data.iter().for_each(|d| trace!("batch {} goes to {id:?} {}, acks {acks}", d.1.0, d.0));
        let r = ProduceRequest {
            acks,
            timeout_ms: 1000,
            topic_data: vec![TopicProduceData { name: "", topic_id: id, partition_data }],
            ..Default::default()
        };
        let number = w.send(&r, 13);
        self.order.extend(data.iter().map(|d| (d.1.0, (number, None))));
        if acks != 0 {
            let parts = data.iter().map(|d| (*d.0, d.1.0)).collect();
            self.asked.insert(number, (13, Asked::Produce(id, parts)));
        }
    }

    fn produce_again(&mut self, w: &mut World) {
        if self.producers.len() < 3 {
            let Some(topic) = self.any_topic(w) else { return };
            let part = w.random.below(self.topics[&topic].parts.len() as u64) as i32;
            let p = Producer { topic, part, id: None, line: None, asked: None, sequence: 0, flights: VecDeque::new() };
            self.producers.push(p);
        }
        let i = w.random.below(self.producers.len() as u64) as usize;
        // The server forgets a producer after a day, and clients give up long before that.
        let old = self.producers[i].flights.front().is_some_and(|f| f.time < w.now.wall - GIVE_UP);
        if old || self.topics.get(&self.producers[i].topic).is_none_or(|t| t.ending) {
            if self.producers[i].flights.iter().all(|f| f.request.is_none()) && self.producers[i].asked.is_none() {
                self.forget_producer(i);
            }
            return;
        }
        let line = *self.producers[i].line.get_or_insert_with(|| w.connect(HONEST));
        let Some(id) = self.producers[i].id else {
            if self.producers[i].asked.is_none() {
                let version = version::<InitProducerIdRequest>(w, 0);
                let r = InitProducerIdRequest { transactional_id: None, ..Default::default() };
                let number = w.send_on(line, &r, version);
                self.producers[i].asked = Some(number);
                self.asked.insert(number, (version, Asked::Id(i)));
            }
            return;
        };
        let flight = match self.producers[i].flights.iter().position(|f| f.request.is_none()) {
            // First again what got no answer, in the same order.
            Some(n) => n,
            None if self.producers[i].flights.len() < 5 => {
                let (batch, count, max_time, records) = self.batch(w, w.batch());
                let p = &mut self.producers[i];
                let bytes = Clients::build(&records, id, p.sequence);
                p.sequence += count;
                let sent = Sent { count, max_time, len: bytes.len(), base: None, late: false };
                self.topics.get_mut(&p.topic).unwrap().parts[p.part as usize].sent.insert(batch, sent);
                p.flights.push_back(Flight { batch, time: w.now.wall, bytes, request: None });
                p.flights.len() - 1
            }
            None => return,
        };
        use produce_request::*;
        let p = &self.producers[i];
        let f = &p.flights[flight];
        let partition_data = vec![PartitionProduceData { index: p.part, records: Records::Here(&f.bytes) }];
        let r = ProduceRequest {
            acks: -1,
            timeout_ms: 1000,
            topic_data: vec![TopicProduceData { name: "", topic_id: p.topic, partition_data }],
            ..Default::default()
        };
        let batch = f.batch;
        trace!("batch {batch} goes to {:?} {}, producer {id}, {:?}", p.topic, p.part, Batch::read(&f.bytes).unwrap());
        let number = w.send_on(line, &r, 13);
        self.again.push((number, f.time, p.topic, p.part, batch));
        self.order.entry(batch).or_insert((number, None));
        self.producers[i].flights[flight].request = Some(number);
        self.asked.insert(number, (13, Asked::Again(i, batch)));
    }

    /// So much time is about to pass. What the server has not read by then can come after it has forgotten the producer.
    pub fn grow_old(&mut self, w: &World, time: i64) {
        self.again.retain(|a| !w.given.contains_key(&a.0));
        for (_, _, topic, part, batch) in self.again.iter().filter(|a| a.1 < w.now.wall + time - GIVE_UP) {
            let sent = self.topics.get_mut(topic).and_then(|t| t.parts[*part as usize].sent.get_mut(batch));
            sent.into_iter().for_each(|s| s.late = true);
        }
    }

    /// Whether a batch was not taken because the disk has no space. That may only happen if it has an end.
    fn refused(&mut self, w: &World, error: i16) -> bool {
        let is = error == Error::KafkaStorageError.code();
        assert!(!is || w.model.has_an_end(), "there is enough space");
        self.refusals += is as u64;
        is
    }

    /// Removes one and keeps the numbers of the others.
    fn forget_producer(&mut self, i: usize) {
        self.producers.remove(i);
        for (_, a) in self.asked.values_mut() {
            if let Asked::Again(n, _) | Asked::Id(n) = a
                && *n > i
            {
                *n -= 1;
            }
        }
    }

    fn fetch(&mut self, w: &mut World) {
        let Some(id) = self.any_topic(w) else { return };
        let parts = &self.topics[&id].parts;
        let part = w.random.below(parts.len() as u64) as usize;
        let known = &parts[part].known;
        let offset = match w.random.below(4) {
            0 => known.last_key_value().map_or(0, |k| k.1.end),
            _ => w.random.below(known.last_key_value().map_or(1, |k| k.1.end) as u64) as i64,
        };
        let wait = w.random.below(300) as i32;
        let limit = 1 << w.random.below(20);
        let number = self.send_fetch(w, id, part as i32, offset, limit, wait);
        self.asked.insert(number, (13, Asked::Fetch(id, part as i32, offset, limit)));
    }

    fn send_fetch(&mut self, w: &mut World, id: Uuid, part: i32, offset: i64, limit: i32, wait: i32) -> u64 {
        use fetch_request::*;
        let partition = FetchPartition {
            partition: part,
            current_leader_epoch: -1,
            fetch_offset: offset,
            partition_max_bytes: limit,
            ..Default::default()
        };
        let r = FetchRequest {
            max_wait_ms: wait,
            min_bytes: 1 + w.random.below(1000) as i32,
            max_bytes: 50 << 20,
            topics: vec![FetchTopic { topic: "", topic_id: id, partitions: vec![partition] }],
            session_epoch: -1,
            ..Default::default()
        };
        w.send(&r, 13)
    }

    fn find_offset(&mut self, w: &mut World) {
        let Some(id) = self.any_topic(w) else { return };
        let part = w.random.below(self.topics[&id].parts.len() as u64) as i32;
        let p = &self.topics[&id].parts[part as usize];
        let time = match w.random.below(8) {
            0 => -1,
            1 => -2,
            2 | 3 => -3,
            4 | 5 if !p.known.is_empty() => {
                let k = p.known.values().nth(w.random.below(p.known.len() as u64) as usize).unwrap();
                p.sent[&k.batch].max_time - 1 + w.random.below(3) as i64
            }
            _ => w.now.wall - w.random.below(100_000) as i64,
        };
        let (number, version) = self.send_offset(w, id, part, time);
        self.asked.insert(number, (version, Asked::Offset(id, part, time, self.facts)));
    }

    fn send_offset(&mut self, w: &mut World, id: Uuid, part: i32, time: i64) -> (u64, i16) {
        use list_offsets_request::*;
        let partition = ListOffsetsPartition { partition_index: part, current_leader_epoch: -1, timestamp: time };
        let topics = vec![ListOffsetsTopic { name: &self.topics[&id].name, partitions: vec![partition] }];
        let version = version::<ListOffsetsRequest>(w, 7);
        (w.send(&ListOffsetsRequest { replica_id: -1, topics, ..Default::default() }, version), version)
    }

    // ---- Hearing.

    /// Looks at which flushes began and ended. This comes before anything new becomes a fact.
    pub fn look(&mut self, w: &World) {
        let (begun, ended) = w.flushes;
        if begun > self.flush.0 {
            self.flush = (begun, self.facts);
        }
        if ended == self.flush.0 && self.flush.1 > self.sure {
            self.sure = self.flush.1;
            trace!("sure of all facts up to {}", self.sure);
        }
    }

    /// Takes the answers that have arrived.
    pub fn hear(&mut self, w: &mut World) {
        self.look(w);
        let mine: Vec<_> = w.answers.extract_if(.., |a| self.asks(a.0)).collect();
        for (number, answer) in mine {
            // One of the answers before may have made this one meaningless.
            let Some((version, asked)) = self.asked.remove(&number) else { continue };
            let bytes = answer.bytes().expect("the server closed a connection");
            self.answer(w, number, version, asked, &bytes);
        }
        for (id, part, time, base) in std::mem::take(&mut self.suspects) {
            if self.topics.get(&id).is_some_and(|t| !t.ending) {
                let Some(start) = self.first(w, id, part) else { return };
                assert!(base < start, "the records at {base} fit {time} better, and the partition begins at {start}");
            }
        }
        if w.durable() {
            self.sure = self.facts;
        }
    }

    fn answer(&mut self, w: &mut World, number: u64, version: i16, asked: Asked, bytes: &[u8]) {
        match asked {
            Asked::Create(wanted) => {
                let r: CreateTopicsResponse = read(bytes, version);
                assert_eq!(r.topics[0].error_code, 0, "a topic could not be created: {:?}", r.topics[0]);
                if !self.topics.contains_key(&r.topics[0].topic_id) {
                    self.new_topic(r.topics[0].topic_id, wanted);
                }
            }
            Asked::Delete(id) => {
                let r: DeleteTopicsResponse = read(bytes, version);
                assert_eq!(r.responses[0].error_code, 0, "a topic could not be deleted: {:?}", r.responses[0]);
                let fact = self.fact();
                trace!("fact {fact}: {id:?} is deleted");
                self.topics.get_mut(&id).unwrap().gone = Some(fact);
            }
            Asked::Grow(id, count) => {
                let r: CreatePartitionsResponse = read(bytes, version);
                let fact = self.fact();
                let t = self.topics.get_mut(&id).unwrap();
                let error = r.results[0].error_code;
                let more = error == Error::InvalidPartitions.code() && t.asked.len() > count;
                assert!(error == 0 || t.ending || more, "no new partitions: {:?}", r.results[0]);
                if r.results[0].error_code == 0 {
                    // Another request may have asked for even more in the meantime, but at least one more is certain.
                    t.parts.push(Part { fact, ..Default::default() });
                }
            }
            Asked::Topics(before) => self.saw(&read(bytes, version), before),
            Asked::Cut(id, part, offset) => {
                let r: DeleteRecordsResponse = read(bytes, version);
                let p = &r.topics[0].partitions[0];
                let fact = self.fact();
                let t = self.topics.get_mut(&id).unwrap();
                assert!(p.error_code == 0 || t.ending, "records could not be deleted: {p:?}");
                if p.error_code == 0 {
                    assert!(p.low_watermark >= offset, "fewer records were deleted than asked for");
                    t.parts[part as usize].starts.push((p.low_watermark, fact));
                }
            }
            Asked::Produce(id, parts) => {
                let r: ProduceResponse = read(bytes, version);
                let answers = &r.responses[0].partition_responses;
                assert_eq!(answers.len(), parts.len());
                for (a, (part, batch)) in answers.iter().zip(parts) {
                    assert_eq!(a.index, part);
                    if UNKNOWN.contains(&a.error_code) && self.topics[&id].ending {
                        continue;
                    }
                    if self.refused(w, a.error_code) {
                        self.topics.get_mut(&id).unwrap().parts[part as usize].sent.remove(&batch);
                        continue;
                    }
                    assert_eq!(a.error_code, 0, "a batch was refused: {a:?}");
                    self.confirmed(w, id, part, a.base_offset, batch);
                }
            }
            Asked::Again(i, batch) => {
                let r: ProduceResponse = read(bytes, version);
                let a = &r.responses[0].partition_responses[0];
                let (id, part) = (self.producers[i].topic, self.producers[i].part);
                let ending = self.topics[&id].ending;
                if a.error_code == 0 {
                    let at = self.producers[i].flights.iter().position(|f| f.batch == batch).unwrap();
                    assert_eq!(self.producers[i].flights.remove(at).unwrap().request, Some(number));
                    self.confirmed(w, id, part, a.base_offset, batch);
                    return;
                }
                let at = self.producers[i].flights.iter().position(|f| f.batch == batch).unwrap();
                // After one was refused, those behind it are too early.
                if self.refused(w, a.error_code) || at > 0 && a.error_code == Error::OutOfOrderSequence.code() {
                    self.producers[i].flights[at].request = None;
                } else {
                    let allowed = UNKNOWN.contains(&a.error_code) && ending
                        || self.lost && a.error_code == Error::OutOfOrderSequence.code();
                    assert!(allowed, "a batch with a number was refused: {a:?}");
                    // Nobody waits for the others either.
                    self.asked.retain(|_, a| !matches!(a.1, Asked::Again(n, _) if n == i));
                    self.forget_producer(i);
                }
            }
            Asked::Fetch(id, part, offset, limit) => {
                let r: FetchResponse = read(bytes, version);
                self.fetched(id, part, (offset, limit), &r);
            }
            Asked::Offset(id, part, time, before) => {
                let r: ListOffsetsResponse = read(bytes, version);
                let a = &r.topics[0].partitions[0];
                assert_eq!(a.partition_index, part);
                assert!(a.error_code == 0 || self.topics[&id].ending, "no offset: {a:?}");
                if a.error_code == 0 && time >= 0 && a.offset >= 0 {
                    // Nothing before it may be as new, as far as anybody knows.
                    let p = &self.topics[&id].parts[part as usize];
                    let new = |k: &Known| p.sent[&k.batch].max_time >= time;
                    let found = p.known.range(..=a.offset).next_back().filter(|k| k.1.end > a.offset);
                    assert!(found.is_none_or(|k| new(k.1)), "an offset whose records are older than asked for");
                    assert!(a.timestamp >= time, "the time of the offset is too old");
                }
                if a.error_code == 0 {
                    let p = &self.topics[&id].parts[part as usize];
                    let deleted = p.starts.iter().filter(|s| s.1 <= before).map(|s| s.0).max().unwrap_or(0);
                    assert!(a.offset < 0 || a.offset >= deleted, "{} is the answer to {time}, and deleted", a.offset);
                    // Batches that were there when somebody asked, and would have been a better answer.
                    let compact = self.topics[&id].compact;
                    let better = |(_, k): &(&i64, &Known)| match (p.sent[&k.batch].max_time, time) {
                        // A better one may be gone, because a later one has its key.
                        _ if k.fact > before || compact && time != -1 => false,
                        (_, -1) => k.end > a.offset,
                        (_, -2) => false,
                        (new, -3) => new > a.timestamp,
                        (new, _) => new >= time && (a.offset < 0 || k.end <= a.offset),
                    };
                    let better = p.known.iter().rfind(better).map(|k| (id, part, time, *k.0));
                    self.suspects.extend(better);
                }
            }
            Asked::Id(i) => {
                let r: InitProducerIdResponse = read(bytes, version);
                assert_eq!(r.error_code, 0);
                assert!(self.ids.insert(r.producer_id), "a producer id was given out twice");
                self.producers[i].id = Some(r.producer_id);
                self.producers[i].asked = None;
            }
        }
        let _ = w;
    }

    fn new_topic(&mut self, id: Uuid, wanted: Wanted) {
        let fact = self.fact();
        let parts = (0..wanted.parts).map(|_| Part { fact, ..Default::default() }).collect();
        let topic = Topic {
            name: wanted.name,
            fact,
            parts,
            asked: vec![(0, 0); wanted.parts],
            retention: wanted.retention,
            bytes: wanted.bytes,
            compact: wanted.compact,
            only: wanted.only,
            ending: false,
            gone: None,
        };
        assert!(self.topics.insert(id, topic).is_none(), "a topic id was given out twice");
    }

    /// Everything that was confirmed before somebody asked is in the answer, and whatever is in it counts from then on.
    fn saw(&mut self, r: &MetadataResponse, before: u64) {
        let there: BTreeMap<Uuid, _> =
            r.topics.iter().map(|t| (t.topic_id, (t.name.unwrap(), t.partitions.len()))).collect();
        let fact = self.fact();
        for (id, t) in &mut self.topics {
            let certain = t.parts.iter().filter(|p| p.fact <= before).count();
            match there.get(id) {
                Some((name, count)) => {
                    assert!(t.gone.is_none_or(|g| g > before), "{name} is deleted, and somebody sees it");
                    assert!(*count >= certain, "somebody sees {count} partitions of {name}, and there are {certain}");
                    assert!(*count <= t.asked.len(), "somebody sees partitions of {name} that nobody asked for");
                    t.parts.resize_with(t.parts.len().max(*count), || Part { fact, ..Default::default() });
                }
                None if t.fact > before => {}
                None => {
                    assert!(t.ending, "somebody does not see {}", t.name);
                    if t.gone.is_none() {
                        trace!("fact {fact}: {id:?} is gone, as somebody does not see it");
                        t.gone = Some(fact);
                    }
                }
            }
        }
        for (id, (name, count)) in there.into_iter().filter(|t| t.1.0.starts_with("topic-")) {
            if !self.topics.contains_key(&id) {
                // Whoever wanted it has not heard back yet.
                let wanted = self.asked.values().find_map(|a| match &a.1 {
                    Asked::Create(w) if w.name == name => Some(w.clone()),
                    _ => None,
                });
                self.new_topic(id, wanted.unwrap_or_else(|| panic!("nobody asked for the topic {name}")));
                assert_eq!(self.topics[&id].parts.len(), count);
            }
        }
    }

    /// A batch lies here, says the server. That must never change.
    /// The server has said where a batch is. Every request from now on is sent after that.
    fn confirmed(&mut self, w: &World, id: Uuid, part: i32, base: i64, batch: u64) {
        self.order.get_mut(&batch).unwrap().1.get_or_insert((w.last(), base));
        self.learn(id, part, base, batch);
    }

    fn learn(&mut self, id: Uuid, part: i32, base: i64, batch: u64) {
        let fact = self.fact();
        trace!("fact {fact}: batch {batch} is at {base} in {id:?} {part}");
        let p = &mut self.topics.get_mut(&id).unwrap().parts[part as usize];
        let sent = p.sent.get_mut(&batch).unwrap_or_else(|| panic!("batch {batch} was never sent to this partition"));
        let end = base + sent.count as i64;
        assert!(sent.late || sent.base.is_none_or(|b| b == base), "batch {batch} is at {:?} and at {base}", sent.base);
        sent.base = Some(base);
        if let Some(k) = p.known.get(&base) {
            assert_eq!((k.batch, k.end), (batch, end), "another batch has taken the place of one at {base}");
            return;
        }
        let before = p.known.range(..base).next_back().is_none_or(|k| k.1.end <= base);
        let after = p.known.range(base..).next().is_none_or(|k| *k.0 >= end);
        assert!(before && after, "batches overlap at {base}");
        p.known.insert(base, Known { end, batch, fact, removed: false });
        p.high = p.high.max(end);
        self.stored += sent.len as u64;
        self.checked += 1;
    }

    /// Checks records and returns the offset after them, together with the end and the start of the partition.
    fn fetched(&mut self, id: Uuid, part: i32, from: (i64, i32), r: &FetchResponse) -> Option<(i64, i64, i64)> {
        let (offset, limit) = from;
        assert_eq!(r.error_code, 0);
        let a = &r.responses[0].partitions[0];
        let topic = &self.topics[&id];
        if UNKNOWN.contains(&a.error_code) && topic.ending {
            return None;
        }
        if a.error_code == Error::OffsetOutOfRange.code() {
            assert!(offset < a.log_start_offset, "offset {offset} is refused, and the first is {}", a.log_start_offset);
            return Some((a.log_start_offset, a.high_watermark, a.log_start_offset));
        }
        assert_eq!(a.error_code, 0, "a fetch failed: {a:?}");
        let Records::Here(bytes) = a.records else { panic!() };
        let one = batch::split(bytes).next().map_or(0, |b| b.1.len());
        assert!(bytes.len() <= one.max(limit as usize), "{} bytes are more than {limit}", bytes.len());
        let mut next = offset;
        for (n, (b, one)) in batch::split(bytes).enumerate() {
            let right = if n == 0 { b.base <= offset && offset < b.end() } else { b.base == next };
            assert!(right, "wanted records from {next} on, got {} to {}", b.base, b.end());
            assert!(b.end() <= a.high_watermark, "records that are not confirmed yet");
            next = b.end();
            if self.topics[&id].compact {
                assert!(Batch::whole(one).is_ok(), "a damaged batch at {}", b.base);
                for r in batch::records(one).filter(|_| !b.is_empty()) {
                    let value = r.value.unwrap();
                    let batch = u64::from_le_bytes(value[..8].try_into().unwrap());
                    let i = u32::from_le_bytes(value[8..12].try_into().unwrap()) as usize;
                    assert_eq!(r.key, Some(&key(batch, i)[..]), "a record has the key of another one");
                    assert!(value[12..].iter().all(|x| *x == batch as u8 ^ i as u8), "a record has changed");
                    self.learn(id, part, r.offset - i as i64, batch);
                    self.there.insert(r.offset);
                }
                continue;
            }
            assert!(Batch::check(one).is_ok(), "a damaged batch at {}", b.base);
            let mut number = None;
            for (i, r) in batch::records(one).enumerate() {
                let value = r.value.unwrap();
                let batch = u64::from_le_bytes(value[..8].try_into().unwrap());
                assert_eq!(*number.get_or_insert(batch), batch);
                assert_eq!(value[8..12], (i as i32).to_le_bytes());
                assert!(value[12..].iter().all(|x| *x == batch as u8 ^ i as u8), "a record has changed");
            }
            self.learn(id, part, b.base, number.expect("a batch without records"));
        }
        Some((next, a.high_watermark, a.log_start_offset))
    }

    // ---- At the end.

    /// Lets the server finish what it has to do. Every request has to get its answer.
    pub fn settle(&mut self, w: &mut World) {
        for _ in 0..1_000_000 {
            if !w.turn() {
                if self.asked.is_empty() {
                    return;
                }
                w.pass(1);
            }
            self.hear(w);
        }
        panic!("{} requests got no answer", self.asked.len());
    }

    /// Time passes with nothing to do, and records that are too old have to go. Then all topics are deleted, and their files have to go too.
    pub fn leave(&mut self, w: &mut World) {
        self.settle(w);
        self.expected = self.facts;
        self.check(w);
        self.quiet(w);
        let there: Vec<Uuid> = self.topics.iter().filter(|t| !t.1.ending).map(|t| *t.0).collect();
        for &id in &there {
            for part in 0..self.topics[&id].parts.len() {
                let (start, high) = self.check_part(w, id, part as i32).unwrap();
                let t = &self.topics[&id];
                assert!(t.retention.is_none() || start == high, "old records are still there, from {start} to {high}");
                let p = &t.parts[part];
                let left: usize = p.known.values().filter(|k| k.end > start).map(|k| p.sent[&k.batch].len).sum();
                // Of the last chunks, which are no segments yet, and of the oldest segment that is still needed, more may be left.
                let most = t.bytes.map_or(usize::MAX, |b| b as usize + 2 * w.chunk());
                assert!(left <= most, "{left} bytes are left, but only {most} should be");
            }
        }
        for id in there {
            self.send_delete(w, id);
        }
        self.quiet(w);
        assert!(w.segments() <= 2, "nothing is left, but there are {} segments", w.segments());
        let files = w.model.names();
        // The last segment and the journal, chunks that are ready, and files that wait for their next use.
        assert!(files.len() <= 24, "nothing is left, but there are {} files: {files:?}", files.len());
    }

    fn quiet(&mut self, w: &mut World) {
        for _ in 0..12 {
            w.pass(10_000_000);
            self.settle(w);
            // The others have left. What still arrives for them would keep the memory of old files.
            w.answers.retain(|a| self.asks(a.0));
        }
    }

    // ---- After a start of the server.

    /// All connections are gone.
    pub fn disconnect(&mut self, w: &World) {
        for (_, a) in std::mem::take(&mut self.asked).into_values() {
            if let Asked::Create(wanted) = a {
                self.wanted.push(wanted);
            }
        }
        for p in &mut self.producers {
            (p.asked, p.line) = (None, None);
            p.flights.iter_mut().for_each(|f| f.request = None);
        }
        self.flush = (w.flushes.0, 0);
        self.again.clear();
    }

    /// The server runs again. Did a power cut take something with it? Returns whether everything that was heard has to be there.
    pub fn lost(&mut self, unsure: bool) -> bool {
        self.unsure |= unsure;
        self.lost |= self.unsure;
        self.expected = if self.unsure { self.sure } else { self.facts };
        !self.unsure
    }

    /// Reads everything there is, and compares it with everything that was promised. Stops if the server ends again.
    /// If a batch was confirmed before another one was sent, it has the smaller moment, whatever partitions they are in. The numbers of the requests
    /// are the clock.
    pub fn check_order(&self, w: &World) {
        let (mut heard, mut sent) = (Vec::new(), Vec::new());
        for (bytes, moment) in &w.batches {
            let Some(order) = made(bytes).and_then(|n| self.order.get(&n)) else { continue };
            let base = Batch::read(bytes).unwrap().base;
            sent.push((order.0, *moment));
            heard.extend(order.1.filter(|h| h.1 == base).map(|h| (h.0, *moment)));
        }
        heard.sort_unstable();
        sent.sort_unstable();
        trace!("{} batches found, {} of them confirmed", sent.len(), heard.len());
        let (mut heard, mut latest) = (heard.into_iter().peekable(), None);
        for (at, moment) in sent {
            while let Some(h) = heard.next_if(|h| h.0 < at) {
                latest = latest.max(Some(h.1));
            }
            assert!(
                latest < Some(moment),
                "the batch at moment {moment} was sent after the one at {latest:?} was confirmed"
            );
        }
    }

    pub fn check(&mut self, w: &mut World) {
        self.check_order(w);
        let number = w.send(&MetadataRequest { topics: None, ..Default::default() }, 13);
        let Some(bytes) = self.wait(w, number) else { return };
        let r: MetadataResponse = read(&bytes, 13);
        let mut there = BTreeSet::new();
        for t in &r.topics {
            let (id, name) = (t.topic_id, t.name.unwrap());
            if !name.starts_with("topic-") {
                continue;
            }
            there.insert(id);
            assert_eq!(t.error_code, 0);
            if !self.topics.contains_key(&id) {
                // Somebody asked for it and never heard back.
                let known = self.wanted.iter().position(|w| w.name == name);
                let wanted = self.wanted.remove(known.unwrap_or_else(|| panic!("nobody asked for the topic {name}")));
                self.new_topic(id, wanted);
            }
            let (sure, fact) = (self.expected, self.facts + 1);
            let x = self.topics.get_mut(&id).unwrap();
            assert_eq!(x.name, name);
            assert!(x.gone.is_none_or(|g| g > sure), "{name} is back, {id:?}, deleted as fact {:?} of {sure}", x.gone);
            (x.gone, x.ending) = (None, false);
            let certain = x.parts.iter().filter(|p| p.fact <= sure).count();
            assert!(t.partitions.len() >= certain, "{name} has {} partitions, not {certain}", t.partitions.len());
            assert!(t.partitions.len() <= x.asked.len(), "{name} has more partitions than anybody asked for");
            x.parts.resize_with(t.partitions.len(), || Part { fact, ..Default::default() });
            x.asked.truncate(t.partitions.len());
            self.facts = fact;
        }
        self.wanted.clear();
        let there_is = |p: &Producer| self.topics.get(&p.topic).is_some_and(|t| t.parts.len() > p.part as usize);
        self.producers.retain(there_is);
        self.facts += 1;
        for (id, t) in self.topics.iter_mut().filter(|t| !there.contains(t.0) && t.1.gone.is_none()) {
            assert!(t.ending || t.fact > self.expected, "the topic {} is lost: {id:?}", t.name);
            (t.ending, t.gone) = (true, Some(self.facts));
        }
        for id in there {
            for part in 0..self.topics[&id].parts.len() {
                if self.check_part(w, id, part as i32).is_none() {
                    return;
                }
            }
        }
        self.unsure = false;
        if w.solid {
            self.sure = self.facts;
        }
        // A flush that began after the start takes all that was found there.
        self.flush = (w.flushes.0, if w.flushes.0 > self.flush.0 { self.facts } else { 0 });
    }

    /// Reads a partition from its start to its end, and returns both offsets.
    fn check_part(&mut self, w: &mut World, id: Uuid, part: i32) -> Option<(i64, i64)> {
        let sure = self.expected;
        let of =
            |c: &Clients| c.topics[&id].parts[part as usize].starts.iter().filter(|s| s.1 <= sure).map(|s| s.0).max();
        let deleted = of(self).unwrap_or(0);
        let (mut next, mut found) = (0, BTreeSet::new());
        let (mut high, mut start, mut empty) = (0, 0, 0);
        self.there.clear();
        for round in 0.. {
            assert!(round < 1_000_000, "the partition never ends");
            let limit = 1 << (10 + w.random.below(12));
            let number = self.send_fetch(w, id, part, next, limit, 0);
            let bytes = self.wait(w, number)?;
            let r: FetchResponse = read(&bytes, 13);
            let Some((after, end, first)) = self.fetched(id, part, (next, limit), &r) else {
                panic!("the topic is gone")
            };
            // Old records can go while this goes on.
            start = start.max(first);
            if end >= 0 {
                high = end;
            }
            let p = &self.topics[&id].parts[part as usize];
            found.extend(p.known.range(next.min(after)..after).map(|k| *k.0));
            if end >= 0 && after >= end {
                next = after;
                break;
            }
            // Then an answer ends before those that are gone, and the next one says so.
            empty = if after > next { 0 } else { empty + 1 };
            let most = if w.most().is_some() { 2 } else { 0 };
            assert!(empty <= most, "records from {next} to {end} are missing");
            next = after;
        }
        assert_eq!(next, high);
        assert!(start >= deleted, "deleted records are back: the first is {start}, not {deleted}");
        let now = w.now.wall;
        let t = self.topics.get_mut(&id).unwrap();
        let (retention, bytes) = (t.retention, t.bytes);
        let p = &mut t.parts[part as usize];
        // What is not there now may only be missing at the end, and only if nobody could be sure of it.
        for (base, k) in p.known.range(high..) {
            assert!(
                k.fact > sure,
                "batch {} at {base} was confirmed and is lost, the partition ends at {high}",
                k.batch
            );
        }
        for (_, k) in p.known.split_off(&high) {
            // A producer that has heard nothing of it can send it once more.
            p.sent.get_mut(&k.batch).unwrap().base = None;
        }
        let mut newest = BTreeMap::new();
        if t.compact {
            let records = p
                .known
                .iter()
                .flat_map(|(&base, k)| (base..k.end).map(move |o| (o, key(k.batch, (o - base) as usize))));
            newest.extend(records.map(|(offset, key)| (key, offset)));
            let lost = newest.iter().find(|k| *k.1 >= start && !self.there.contains(k.1));
            assert!(lost.is_none(), "the newest record of a key is lost: {lost:?}, from {start} to {high}");
        } else {
            let mut last = start;
            for (base, k) in p.known.iter().filter(|k| k.1.end > start) {
                assert!(*base <= last, "a hole from {last} to {base}");
                last = k.end;
            }
            assert!(last >= high, "a hole from {last} to {high}");
        }
        // All topics together can be too large, and then everybody with a limit loses the oldest records. An index can be as large as its chunk.
        let full = (retention.is_some() || bytes.is_some()) && w.most().is_some_and(|most| 2 * w.written() > most);
        // Records may only be gone for a reason.
        for (base, k) in p.known.iter_mut().filter(|k| k.1.end <= start && !k.1.removed) {
            // Compaction may empty a batch before it expires. Every key then has a later offset.
            // That batch in turn must still be there or pass this same check, even below start.
            if t.compact && (*base..k.end).all(|o| newest[&key(k.batch, (o - *base) as usize)] > o) {
                continue;
            }
            let old = retention.is_some_and(|r| p.sent[&k.batch].max_time < now - r);
            // As much as can ever have been there after it.
            let size = |s: &Sent| s.len as i64 * (1 + s.late as i64);
            let after = p.sent.values().filter(|s| s.base.is_none_or(|b| b >= k.end)).map(size).sum::<i64>();
            let many = bytes.is_some_and(|b| after >= b);
            assert!(k.end <= p.cut || old || many || full, "batch {} at {base} is gone for no reason", k.batch);
            k.removed = true;
        }
        p.high = high;
        p.starts.retain(|s| s.1 <= sure);
        Some((start, high))
    }

    /// Lets the server work until this request has its answer. None if it ends before.
    #[track_caller]
    pub fn wait(&mut self, w: &mut World, number: u64) -> Option<Vec<u8>> {
        for _ in 0..1_000_000 {
            if let Some(i) = w.answers.iter().position(|a| a.0 == number) {
                return Some(w.answers.remove(i).1.bytes().expect("the server closed a connection"));
            }
            if !w.runs() {
                return None;
            }
            if !w.turn() {
                w.pass(1);
            }
        }
        panic!("a request got no answer: {}", w.state());
    }
}
