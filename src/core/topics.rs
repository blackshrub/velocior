//! Topics and partitions, and the requests that create, describe and delete them.
use super::{
    Call, Core, Out, answer,
    change::Change,
    configs::{self, Limits},
};
use crate::{
    buf::Bytes,
    hash::{Map, Seed},
    protocol::{batch::Batch, error::Error, messages::*, wire::Uuid},
};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

/// Most partitions one request may ask for.
const MOST: i32 = 100_000;
/// How many batches of a producer the server remembers, to recognize one that is sent again. Kafka's clients rely on five.
const REMEMBERED: usize = 5;

pub struct Topic {
    pub id: Uuid,
    pub name: Arc<str>,
    pub slots: Vec<u32>,
    pub configs: Vec<(String, String)>,
    pub limits: Limits,
    /// The entry in the journal that last changed it.
    changed: u64,
}

pub struct Topics {
    list: Vec<Option<Topic>>,
    free: Vec<u32>,
    by_name: Map<Arc<str>, u32>,
    by_id: Map<Uuid, u32>,
    /// The entries in the journal that last changed any topic, and that last deleted one.
    pub last: u64,
    pub(super) deleted: u64,
}

impl Topics {
    pub fn new(seed: Seed) -> Topics {
        Topics {
            list: Vec::new(),
            free: Vec::new(),
            by_name: Map::with_hasher(seed),
            by_id: Map::with_hasher(seed),
            last: 0,
            deleted: 0,
        }
    }

    pub fn named(&self, name: &str) -> Option<&Topic> {
        self.by_name.get(name).and_then(|i| self.list[*i as usize].as_ref())
    }

    pub fn with_id(&self, id: Uuid) -> Option<&Topic> {
        self.by_id.get(&id).and_then(|i| self.list[*i as usize].as_ref())
    }

    /// Newer requests name a topic by its id, older ones by its name.
    pub fn find(&self, name: &str, id: Uuid) -> Result<&Topic, Error> {
        if id != Uuid::ZERO {
            self.with_id(id).ok_or(Error::UnknownTopicId)
        } else {
            self.named(name).ok_or(Error::UnknownTopicOrPartition)
        }
    }

    /// The entry in the journal that an answer about this topic is based on. If there is no such topic, it may have been deleted just now.
    pub fn based_on(&self, name: &str, id: Uuid) -> u64 {
        self.find(name, id).map_or(self.deleted, |t| t.changed)
    }

    pub fn changed(&mut self, id: Uuid, entry: u64) {
        self.last = entry;
        if let Some(t) = self.by_id.get(&id).and_then(|i| self.list[*i as usize].as_mut()) {
            t.changed = entry;
        }
    }

    pub fn sorted(&self) -> Vec<&Topic> {
        let mut all: Vec<&Topic> = self.list.iter().flatten().collect();
        all.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        all
    }

    pub fn add(&mut self, id: Uuid, name: &str, configs: Vec<(String, String)>) {
        let name: Arc<str> = name.into();
        let limits = Limits::new(&configs);
        let topic = Some(Topic { id, name: name.clone(), slots: Vec::new(), configs, limits, changed: 0 });
        let i = self.free.pop().unwrap_or(self.list.len() as u32);
        if i as usize == self.list.len() {
            self.list.push(topic);
        } else {
            self.list[i as usize] = topic;
        }
        self.by_name.insert(name, i);
        self.by_id.insert(id, i);
    }

    /// Returns the slots of its partitions.
    pub fn remove(&mut self, id: Uuid, entry: u64) -> Vec<u32> {
        (self.last, self.deleted) = (entry, entry);
        let Some(i) = self.by_id.remove(&id) else { return Vec::new() };
        self.free.push(i);
        let topic = self.list[i as usize].take().unwrap();
        self.by_name.remove(&topic.name);
        topic.slots
    }

    pub fn configure(&mut self, id: Uuid, configs: Vec<(String, String)>) {
        if let Some(t) = self.by_id.get(&id).and_then(|i| self.list[*i as usize].as_mut()) {
            t.limits = Limits::new(&configs);
            t.configs = configs;
        }
    }

    /// Adds a partition. False if there is no such topic.
    pub fn grow(&mut self, id: Uuid, slot: u32) -> bool {
        let topic = self.by_id.get(&id).and_then(|i| self.list[*i as usize].as_mut());
        topic.map(|t| t.slots.push(slot)).is_some()
    }
}

/// One batch that is still in memory.
pub struct Span {
    pub base: i64,
    pub end: i64,
    pub max_time: i64,
    /// The journal group it came with. It leaves the memory together with that.
    pub group: u64,
    pub bytes: Bytes,
}

pub struct Producer {
    pub epoch: i16,
    pub time: i64,
    /// First sequence number, number of records and first offset of its last batches.
    pub batches: VecDeque<(i32, i32, i64)>,
}

pub struct Part {
    /// The first offset that can be read, the next one to give out, and how far records are on disk. Consumers see nothing beyond the last.
    pub start: i64,
    pub end: i64,
    pub durable: i64,
    /// Bytes ever stored, and the latest time any record had.
    pub bytes: i64,
    pub max_time: i64,
    pub recent: VecDeque<Span>,
    /// Fetches that wait for records in this partition.
    pub waiting: Vec<u64>,
    pub producers: BTreeMap<i64, Producer>,
}

impl Part {
    pub fn new() -> Part {
        Part {
            start: 0,
            end: 0,
            durable: 0,
            bytes: 0,
            max_time: -1,
            recent: VecDeque::new(),
            waiting: Vec::new(),
            producers: BTreeMap::new(),
        }
    }

    /// The offset from which on the newest records in memory are at least this many bytes, or 0 if they are fewer.
    pub fn newest(&self, bytes: i64) -> i64 {
        let mut left = bytes;
        let mut from = self.recent.iter().rev().skip_while(|s| {
            left -= s.bytes.len() as i64;
            left > 0
        });
        from.next().map_or(0, |s| s.base)
    }

    /// Whether a producer that numbers its batches may add this one. Returns the first offset if the batch is here already.
    pub fn check(&self, b: &Batch) -> Result<Option<i64>, Error> {
        let Some(p) = (b.producer >= 0).then(|| self.producers.get(&b.producer)).flatten() else { return Ok(None) };
        if b.epoch != p.epoch {
            return if b.epoch < p.epoch {
                Err(Error::InvalidProducerEpoch)
            } else if b.sequence != 0 {
                Err(Error::OutOfOrderSequence)
            } else {
                Ok(None)
            };
        }
        if let Some(same) = p.batches.iter().find(|x| (x.0, x.1) == (b.sequence, b.count)) {
            return Ok(Some(same.2));
        }
        let last = p.batches.back().map(|x| ((x.0 as i64 + x.1 as i64) & i32::MAX as i64) as i32);
        if last.is_none_or(|next| next == b.sequence) { Ok(None) } else { Err(Error::OutOfOrderSequence) }
    }

    /// Counts a batch in. Its first offset has to be set.
    pub fn took(&mut self, b: &Batch, time: i64) {
        self.end = b.end();
        self.bytes += b.len as i64;
        self.max_time = self.max_time.max(b.max_time);
        if b.producer >= 0 {
            let p = self.producers.entry(b.producer).or_insert_with(|| Producer {
                epoch: b.epoch,
                time,
                batches: VecDeque::new(),
            });
            if p.epoch != b.epoch {
                p.epoch = b.epoch;
                p.batches.clear();
            }
            p.time = time;
            if p.batches.len() == REMEMBERED {
                p.batches.pop_front();
            }
            p.batches.push_back((b.sequence, b.count, b.base));
        }
    }
}

fn allowed(name: &str) -> bool {
    let letters = |c: u8| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-');
    (1..=249).contains(&name.len()) && name != "." && name != ".." && name.bytes().all(letters)
}

type Refusal = (Error, String);

impl Core {
    /// The address this client should use for the server.
    pub(super) fn address<'a>(&'a self, call: &'a Call) -> (&'a str, i32) {
        let a = self.settings.advertised.as_ref().unwrap_or(&call.peer.reached_at);
        (&a.0, a.1)
    }

    fn new_topic(&mut self, name: &str, count: u32, configs: Vec<(&str, &str)>) -> Uuid {
        let id = loop {
            let id = Uuid((((self.random.draw() as u128) << 64) | self.random.draw() as u128).to_be_bytes());
            // A leading hyphen looks like an option to command line tools.
            if id != Uuid::ZERO && !id.to_string().starts_with('-') {
                break id;
            }
        };
        self.change(&Change::NewTopic { id, name, first: self.parts.len() as u32, count, configs });
        id
    }

    pub(super) fn metadata(&mut self, call: &Call, r: &MetadataRequest<'_>, out: &mut Out) {
        use metadata_response::*;
        let version = call.request.version;
        let create = self.settings.auto_create && (version < 4 || r.allow_auto_topic_creation);
        let wanted = r.topics.as_deref().filter(|t| !(t.is_empty() && version == 0));
        for name in wanted.unwrap_or(&[]).iter().filter(|_| create).filter_map(|t| t.name) {
            if allowed(name) && self.topics.named(name).is_none() {
                self.new_topic(name, self.settings.partitions, Vec::new());
            }
        }
        let node = self.settings.node;
        let describe = |t| describe(t, node);
        let topics = match wanted {
            None => self.topics.sorted().into_iter().map(describe).collect(),
            Some(list) => list
                .iter()
                .map(|t| {
                    let error = |e: Error| MetadataResponseTopic {
                        error_code: e.code(),
                        name: t.name,
                        topic_id: t.topic_id,
                        ..Default::default()
                    };
                    match self.topics.find(t.name.unwrap_or(""), t.topic_id) {
                        Ok(t) => describe(t),
                        Err(_) if t.name.is_some_and(|n| !allowed(n)) => error(Error::InvalidTopic),
                        Err(e) => error(e),
                    }
                })
                .collect(),
        };
        let after = wanted.map_or(self.topics.last, |list| {
            list.iter().map(|t| self.topics.based_on(t.name.unwrap_or(""), t.topic_id)).max().unwrap_or(0)
        });
        let (host, port) = self.address(call);
        let message = MetadataResponse {
            brokers: vec![MetadataResponseBroker { node_id: node, host, port, rack: None }],
            cluster_id: Some(&self.settings.cluster),
            controller_id: node,
            topics,
            ..Default::default()
        };
        let answer = answer(call, &message);
        self.reply_after(after, call.from, answer, out);
    }

    pub(super) fn describe_cluster(&mut self, call: &Call, out: &mut Out) {
        use describe_cluster_response::*;
        let (host, port) = self.address(call);
        let message = DescribeClusterResponse {
            cluster_id: &self.settings.cluster,
            controller_id: self.settings.node,
            brokers: vec![DescribeClusterBroker { broker_id: self.settings.node, host, port, ..Default::default() }],
            ..Default::default()
        };
        let answer = answer(call, &message);
        self.reply(call.from, answer, out);
    }

    /// One server is the coordinator of every group.
    pub(super) fn find_coordinator(&mut self, call: &Call, r: &FindCoordinatorRequest<'_>, out: &mut Out) {
        use find_coordinator_response::*;
        let (host, port) = self.address(call);
        let node_id = self.settings.node;
        let one = |key| Coordinator { key, node_id, host, port, ..Default::default() };
        let coordinators = r.coordinator_keys.iter().map(|k| one(*k)).collect();
        let answer = answer(call, &FindCoordinatorResponse { node_id, host, port, coordinators, ..Default::default() });
        self.reply(call.from, answer, out);
    }

    fn plan(&self, t: &create_topics_request::CreatableTopic<'_>) -> Result<u32, Refusal> {
        let node = self.settings.node;
        let bad = |e: Error, text: &str| Err((e, text.to_string()));
        if !allowed(t.name) {
            return bad(Error::InvalidTopic, Error::InvalidTopic.text());
        }
        if self.topics.named(t.name).is_some() {
            return Err((Error::TopicAlreadyExists, format!("Topic '{}' already exists.", t.name)));
        }
        for c in &t.configs {
            if let Some(problem) = c
                .value
                .and_then(|v| configs::check(c.name, v))
                .or_else(|| configs::check(c.name, configs::find(c.name)?.default))
            {
                return Err((Error::InvalidConfig, problem));
            }
            if configs::find(c.name).is_none() {
                return Err((Error::InvalidConfig, format!("Unknown topic config name: {}", c.name)));
            }
        }
        if !t.assignments.is_empty() {
            if t.num_partitions != -1 || t.replication_factor != -1 {
                return bad(
                    Error::InvalidRequest,
                    "Give either a replica assignment, or a number of partitions and a replication factor.",
                );
            }
            let mut numbers: Vec<i32> = t.assignments.iter().map(|a| a.partition_index).collect();
            numbers.sort_unstable();
            if t.assignments.iter().any(|a| a.broker_ids != [node])
                || !numbers.iter().copied().eq(0..numbers.len() as i32)
            {
                return bad(Error::InvalidReplicaAssignment, Error::InvalidReplicaAssignment.text());
            }
            return Ok(numbers.len() as u32);
        }
        match t.replication_factor {
            -1 | 1 => {}
            n if n < 1 => {
                return bad(
                    Error::InvalidReplicationFactor,
                    "Replication factor must be larger than 0, or -1 to use the default value.",
                );
            }
            n => return Err((Error::InvalidReplicationFactor, too_many_copies(n))),
        }
        match t.num_partitions {
            -1 => Ok(self.settings.partitions),
            n @ 1..=MOST => Ok(n as u32),
            n if n > MOST => {
                Err((Error::InvalidPartitions, format!("One request can create up to {MOST} partitions.")))
            }
            _ => bad(Error::InvalidPartitions, "Number of partitions was set to an invalid non-positive value."),
        }
    }

    pub(super) fn create_topics(&mut self, call: &Call, r: &CreateTopicsRequest<'_>, out: &mut Out) {
        use create_topics_response::*;
        let results: Vec<(Uuid, Result<u32, Refusal>)> = r
            .topics
            .iter()
            .map(|t| {
                if r.topics.iter().filter(|x| x.name == t.name).count() > 1 {
                    return (
                        Uuid::ZERO,
                        Err((Error::InvalidRequest, "The request names this topic twice.".to_string())),
                    );
                }
                match self.plan(t) {
                    Ok(count) if !r.validate_only => {
                        let own = t.configs.iter().filter_map(|c| Some((c.name, c.value?))).collect();
                        (self.new_topic(t.name, count, own), Ok(count))
                    }
                    other => (Uuid::ZERO, other),
                }
            })
            .collect();
        let topics = r
            .topics
            .iter()
            .zip(&results)
            .map(|(t, (id, result))| {
                let base = CreatableTopicResult { name: t.name, topic_id: *id, ..Default::default() };
                match result {
                    Ok(count) => CreatableTopicResult {
                        num_partitions: *count as i32,
                        replication_factor: 1,
                        configs: Some(
                            configs::TOPIC
                                .iter()
                                .map(|k| {
                                    let own = t.configs.iter().find(|c| c.name == k.name).and_then(|c| c.value);
                                    let config_source = if own.is_some() { 1 } else { 5 };
                                    CreatableTopicConfigs {
                                        name: k.name,
                                        value: own.or(Some(k.default)),
                                        config_source,
                                        ..Default::default()
                                    }
                                })
                                .collect(),
                        ),
                        ..base
                    },
                    Err((e, text)) => CreatableTopicResult { error_code: e.code(), error_message: Some(text), ..base },
                }
            })
            .collect();
        let after = r.topics.iter().map(|t| self.topics.based_on(t.name, Uuid::ZERO)).max().unwrap_or(0);
        let answer = answer(call, &CreateTopicsResponse { topics, ..Default::default() });
        self.reply_after(after, call.from, answer, out);
    }

    pub(super) fn create_partitions(&mut self, call: &Call, r: &CreatePartitionsRequest<'_>, out: &mut Out) {
        use create_partitions_response::*;
        let mut results = Vec::new();
        for t in &r.topics {
            let twice = r.topics.iter().filter(|x| x.name == t.name).count() > 1;
            let plan = if twice {
                Err((Error::InvalidRequest, "The request names this topic twice.".to_string()))
            } else {
                self.plan_more(t)
            };
            if let (Ok((id, old)), false) = (&plan, r.validate_only) {
                let (id, old, first) = (*id, *old, self.parts.len() as u32);
                self.change(&Change::MorePartitions { id, first, count: (t.count - old) as u32 });
                self.welcome(id, t.name, old..t.count);
            }
            results.push((t.name, plan.err()));
        }
        let results = results.iter().map(|(name, error)| CreatePartitionsTopicResult {
            name,
            error_code: error.as_ref().map_or(0, |e| e.0.code()),
            error_message: error.as_ref().map(|e| &e.1[..]),
        });
        let answer = answer(call, &CreatePartitionsResponse { results: results.collect(), ..Default::default() });
        self.reply_after(self.topics.last, call.from, answer, out);
    }

    /// Which topic gets more partitions, and how many it has.
    fn plan_more(&self, t: &create_partitions_request::CreatePartitionsTopic<'_>) -> Result<(Uuid, i32), Refusal> {
        let topic = self.topics.find(t.name, Uuid::ZERO).map_err(|e| (e, e.text().to_string()))?;
        let old = topic.slots.len() as i32;
        let more = t.count - old;
        if more <= 0 {
            let text = format!("The topic has {old} partitions already, and a topic cannot get fewer.");
            return Err((Error::InvalidPartitions, text));
        }
        if more > MOST {
            return Err((Error::InvalidPartitions, format!("One request can create up to {MOST} partitions.")));
        }
        if let Some(a) = &t.assignments
            && (a.len() as i32 != more || a.iter().any(|a| a.broker_ids != [self.settings.node]))
        {
            return Err((Error::InvalidReplicaAssignment, Error::InvalidReplicaAssignment.text().into()));
        }
        Ok((topic.id, old))
    }

    /// Records before an offset go, although they are not old yet.
    pub(super) fn delete_records(&mut self, call: &Call, r: &DeleteRecordsRequest<'_>, out: &mut Out) {
        use delete_records_response::*;
        let mut after = 0;
        let mut topics = Vec::new();
        for t in &r.topics {
            let mut partitions = Vec::new();
            for p in &t.partitions {
                let result = self.cut(t.name, p.partition_index, p.offset);
                after = if result.is_ok() { self.log.added } else { after };
                partitions.push(DeleteRecordsPartitionResult {
                    partition_index: p.partition_index,
                    low_watermark: *result.as_ref().unwrap_or(&-1),
                    error_code: result.err().unwrap_or(Error::None).code(),
                });
            }
            topics.push(DeleteRecordsTopicResult { name: t.name, partitions });
        }
        let answer = answer(call, &DeleteRecordsResponse { topics, ..Default::default() });
        self.reply_after(after, call.from, answer, out);
    }

    /// Returns where the partition begins now. -1 stands for everything that is there.
    fn cut(&mut self, name: &str, number: i32, offset: i64) -> Result<i64, Error> {
        let topic = self.topics.find(name, Uuid::ZERO)?;
        if !topic.limits.delete {
            return Err(Error::PolicyViolation);
        }
        let slot = usize::try_from(number).ok().and_then(|n| topic.slots.get(n)).copied();
        let part = slot.and_then(|s| self.parts[s as usize].as_deref()).ok_or(Error::UnknownTopicOrPartition)?;
        let offset = if offset == -1 { part.durable } else { offset };
        if offset < 0 || offset > part.durable {
            return Err(Error::OffsetOutOfRange);
        }
        let start = part.start.max(offset);
        if start > part.start {
            self.change(&Change::Start { slot: slot.unwrap(), offset });
        }
        Ok(start)
    }

    pub(super) fn delete_topics(&mut self, call: &Call, r: &DeleteTopicsRequest<'_>, out: &mut Out) {
        use delete_topics_response::*;
        let old = r.topic_names.iter().map(|n| (Some(*n), Uuid::ZERO));
        let named: Vec<_> = old.chain(r.topics.iter().map(|t| (t.name, t.topic_id))).collect();
        let mut responses = Vec::new();
        let mut waiting = Vec::new();
        for (name, id) in named {
            let found = self.topics.find(name.unwrap_or(""), id).map(|t| (t.id, t.name.clone(), t.slots.clone()));
            responses.push(match found {
                Ok((id, text, slots)) => {
                    slots
                        .iter()
                        .filter_map(|s| self.parts[*s as usize].as_ref())
                        .for_each(|p| waiting.extend_from_slice(&p.waiting));
                    self.change(&Change::NoTopic { id });
                    (Some(text), id, Error::None)
                }
                Err(e) => (name.map(Into::into), id, e),
            });
        }
        let responses = responses.iter().map(|(name, topic_id, e)| DeletableTopicResult {
            name: name.as_deref(),
            topic_id: *topic_id,
            error_code: e.code(),
            error_message: e.message(),
        });
        let answer = answer(call, &DeleteTopicsResponse { responses: responses.collect(), ..Default::default() });
        self.reply_after(self.topics.deleted, call.from, answer, out);
        // Consumers that wait for records of the topic learn about it now.
        waiting.into_iter().for_each(|id| self.end_wait(id, out));
    }
}

fn too_many_copies(n: i16) -> String {
    format!(
        "Unable to replicate the partition {n} time(s): The target replication factor of {n} cannot be reached because only 1 broker(s) are registered."
    )
}

fn describe(t: &Topic, node: i32) -> metadata_response::MetadataResponseTopic<'_> {
    use metadata_response::*;
    let one = |partition_index| MetadataResponsePartition {
        partition_index,
        leader_id: node,
        leader_epoch: 0,
        replica_nodes: vec![node],
        isr_nodes: vec![node],
        ..Default::default()
    };
    MetadataResponseTopic {
        name: Some(&t.name),
        topic_id: t.id,
        partitions: (0..t.slots.len() as i32).map(one).collect(),
        ..Default::default()
    }
}
