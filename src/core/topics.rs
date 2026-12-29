//! The home: topics, and the requests that create, change and delete them. What it has decided appears in the directory once it is safe.
use super::{
    Address, Answer, Call, Core, Out,
    access::Action,
    answer,
    change::Change,
    configs::{self, Limits},
    directory::{Configs, Directory, Entry, NAME, Topic},
    pass::Pass,
    stable::Marks,
};
use crate::{
    hash::{Map, Seed},
    protocol::{batch::Batch, error::Error, messages::*, wire::Uuid},
    slice::Slice,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    ops::Range,
    sync::Arc,
};

/// Most partitions one request may ask for.
pub(super) const MOST: i32 = 100_000;

/// What the home knows about a topic.
struct Known {
    entry: Entry,
    /// The change that last had to do with it.
    changed: u64,
    /// Slots that are kept free for more partitions.
    room: Range<u64>,
}

/// All topics, with changes that are not safe yet.
pub struct Topics {
    names: Map<Arc<str>, Uuid>,
    all: Map<Uuid, Known>,
    /// First slot of a run to its exclusive end and its topic, including partitions with no records.
    runs: BTreeMap<u64, (u64, Uuid)>,
    partitions: u64,
    /// The changes that last had to do with any topic, and that last deleted one.
    pub last: u64,
    pub(super) deleted: u64,
    /// What the directory does not know yet, and the change with which it may: a topic, or the id of one that is gone.
    news: VecDeque<(u64, Result<Entry, Uuid>)>,
}

impl Topics {
    pub fn new(seed: Seed) -> Topics {
        let (names, all) = (Map::with_hasher(seed), Map::with_hasher(seed));
        Topics { names, all, runs: BTreeMap::new(), partitions: 0, last: 0, deleted: 0, news: VecDeque::new() }
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.names.keys().map(|n| &**n)
    }

    pub fn named(&self, name: &str) -> Option<&Topic> {
        if name.len() > NAME {
            return None;
        }
        self.names.get(name).and_then(|id| self.with_id(*id))
    }

    pub fn with_id(&self, id: Uuid) -> Option<&Topic> {
        self.all.get(&id).map(|k| &*k.entry.0)
    }

    pub fn configs(&self, id: Uuid) -> Option<&Configs> {
        self.all.get(&id).map(|k| &*k.entry.1)
    }

    /// Newer requests name a topic by its id, older ones by its name.
    pub fn find(&self, name: &str, id: Uuid) -> Result<&Topic, Error> {
        if id != Uuid::ZERO {
            self.with_id(id).ok_or(Error::UnknownTopicId)
        } else {
            self.named(name).ok_or(Error::UnknownTopicOrPartition)
        }
    }

    /// The change that an answer about this topic is based on. If there is no such topic, it may have been deleted just now.
    fn based_on(&self, name: &str) -> u64 {
        self.names.get(name).and_then(|id| self.all.get(id)).map_or(self.deleted, |k| k.changed)
    }

    pub fn at(&self, slot: u64) -> Option<&Topic> {
        let (_, &(end, id)) = self.runs.range(..=slot).next_back()?;
        if slot < end { self.with_id(id) } else { None }
    }

    /// The settings of an existing slot and the first slot beyond its run.
    pub(super) fn config_run(&self, slot: u64) -> (u64, &Configs) {
        let (_, &(end, id)) = self.runs.range(..=slot).next_back().unwrap();
        debug_assert!(slot < end);
        (end, self.configs(id).unwrap())
    }

    /// Include the slots kept for growth. A partition can appear there while a cleaner is still on its way.
    pub fn reserved(&self) -> Vec<Range<u64>> {
        let mut ranges: Vec<_> = self.runs.iter().map(|(&first, &(end, _))| first..end).collect();
        ranges.extend(self.all.values().filter(|k| !k.room.is_empty()).map(|k| k.room.clone()));
        ranges.sort_unstable_by_key(|r| r.start);
        ranges
    }

    pub fn sorted(&self) -> Vec<&Entry> {
        let mut all: Vec<&Entry> = self.all.values().map(|k| &k.entry).collect();
        all.sort_unstable_by(|a, b| a.0.name.cmp(&b.0.name));
        all
    }

    fn put(&mut self, topic: Topic, configs: Arc<Configs>, change: u64) {
        let (id, entry) = (topic.id, (Arc::new(topic), configs));
        self.last = change;
        self.news.push_back((change, Ok(entry.clone())));
        self.names.insert(entry.0.name.clone(), id);
        let room = self.all.remove(&id).map_or(0..0, |k| k.room);
        self.all.insert(id, Known { entry, changed: change, room });
    }

    pub fn add(&mut self, id: Uuid, name: &str, configs: Configs, slots: (u64, u32), change: u64) {
        self.runs.insert(slots.0, (slots.0 + slots.1 as u64, id));
        self.partitions += slots.1 as u64;
        self.put(Topic::new(id, name, Limits::new(&configs), slots.0, slots.1), Arc::new(configs), change);
    }

    /// Changes one thing about a topic. False if there is no such topic.
    pub fn grow(&mut self, id: Uuid, slots: (u64, u32), change: u64) -> bool {
        let Some((topic, configs)) = self.all.get(&id).map(|k| k.entry.clone()) else { return false };
        let grown = topic.grown(slots.0, slots.1);
        let (first, count) = grown.runs().last().unwrap();
        self.runs.insert(first, (first + count as u64, id));
        self.partitions += slots.1 as u64;
        self.put(grown, configs, change);
        true
    }

    pub fn configure(&mut self, id: Uuid, configs: Configs, change: u64) {
        if let Some(topic) = self.with_id(id).map(|t| t.with(Limits::new(&configs))) {
            self.put(topic, Arc::new(configs), change);
        }
    }

    pub fn remove(&mut self, id: Uuid, change: u64) -> Option<Arc<Topic>> {
        (self.last, self.deleted) = (change, change);
        let topic = self.all.remove(&id)?.entry.0;
        for (first, _) in topic.runs() {
            self.runs.remove(&first);
        }
        self.partitions -= topic.count() as u64;
        self.names.remove(&topic.name);
        self.news.push_back((change, Err(id)));
        Some(topic)
    }

    /// Tells everybody about the changes up to this one.
    pub fn publish(&mut self, change: u64, to: &Directory) {
        while let Some((_, news)) = self.news.pop_front_if(|n| n.0 <= change) {
            match news {
                Ok(entry) => to.put(entry),
                Err(id) => to.remove(id),
            }
        }
    }
}

/// One batch that is still in memory.
pub struct Span {
    pub base: i64,
    pub end: i64,
    /// The latest time of its records, or nothing if compaction has left none of them.
    pub newest: Option<i64>,
    /// When its age begins to count. A search by time must not see it: a batch without a time has none to find.
    pub since: i64,
    /// Whose transaction it belongs to, -1 if to none.
    pub producer: i64,
    pub bytes: Slice,
}

pub struct Part {
    /// The first offset that can be read, the next one to give out, and how far records are on disk. Consumers see nothing beyond the last.
    pub start: i64,
    pub end: i64,
    pub durable: i64,
    /// Bytes ever stored, and the latest time any record had.
    pub bytes: i64,
    pub max_time: i64,
    /// Records before this offset were compacted. Those that are still in memory may be older versions, so they are read from the segments.
    pub clean: i64,
    pub recent: VecDeque<Span>,
    /// What transactions have open or have aborted here.
    pub marks: Marks,
    /// Fetches that wait for records in this partition.
    pub waiting: BTreeSet<u64>,
}

impl Part {
    pub const fn new() -> Part {
        let recent = VecDeque::new();
        let waiting = BTreeSet::new();
        Part { start: 0, end: 0, durable: 0, bytes: 0, max_time: -1, clean: 0, recent, marks: Marks::NONE, waiting }
    }

    /// How far readers of committed records may read.
    pub fn stable(&self) -> i64 {
        self.marks.undecided().min(self.durable).max(self.start)
    }

    /// How many bytes between these two offsets count for readers of committed records. It is a very high number if nobody has to know exactly.
    pub fn counting(&self, offsets: Range<i64>) -> usize {
        const MANY: usize = usize::MAX / 2;
        if offsets.start < self.near() {
            return MANY;
        }
        let from = self.recent.partition_point(|s| s.end <= offsets.start);
        let mut all = self.recent.range(from..).take_while(|s| s.base < offsets.end);
        let gone = self.marks.aborted();
        let count = all
            .by_ref()
            .take(1000)
            .filter(|s| gone.as_ref().is_none_or(|gone| !gone.has(s.producer, &(s.base..s.end))));
        let bytes = count.map(|s| s.bytes.len()).sum();
        if all.next().is_some() { MANY } else { bytes }
    }

    /// From this offset on, records are read from memory.
    pub fn near(&self) -> i64 {
        self.recent.front().map_or(self.durable, |s| s.base).max(self.clean)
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

    /// Counts a batch in that was stored at this time. Its first offset has to be set. A partition begins where its first batch does, which is not 0 in a copy.
    pub fn took(&mut self, b: &Batch, stored: i64) {
        if self.end == 0 {
            (self.start, self.durable) = (b.base, b.base);
        }
        self.end = b.end();
        self.bytes += b.len as i64;
        self.max_time = self.max_time.max(b.since(stored));
    }
}

pub fn allowed(name: &str) -> bool {
    let letters = |c: u8| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-');
    (1..=NAME).contains(&name.len()) && name != "." && name != ".." && name.bytes().all(letters)
}

type Refusal = (Error, String);

/// What a list holds more than once.
pub(super) fn twice<T: Ord + Copy>(all: impl Iterator<Item = T>) -> BTreeSet<T> {
    let mut seen = BTreeSet::new();
    all.filter(|x| !seen.insert(*x)).collect()
}

impl Core {
    fn new_topic(&mut self, name: &str, count: u32, configs: Vec<(&str, &str)>) -> Uuid {
        let id = loop {
            let id = Uuid((((self.random.draw() as u128) << 64) | self.random.draw() as u128).to_be_bytes());
            // A leading hyphen looks like an option to command line tools.
            if id != Uuid::ZERO && !id.to_string().starts_with('-') {
                break id;
            }
        };
        self.change(&Change::NewTopic { id, name, first: self.slots, count, configs });
        id
    }

    /// Creates topics because somebody has asked for them. The answer does not say which of them could not be created.
    pub(super) fn make(&mut self, from: Address, names: &[Box<str>], count: u32, out: &mut Out) {
        for name in names {
            if allowed(name) && self.topics.named(name).is_none() && self.room_for(count as i64).is_ok() {
                self.new_topic(name, count, Vec::new());
            }
        }
        let after = names.iter().map(|n| self.topics.based_on(n)).max().unwrap_or(0);
        self.reply_after(after, from, Answer::Made(names.len()), out);
    }

    /// Slots for new partitions of a topic. If it needs a new run of them, that is as long as all it has. So it has only a few, however it grows.
    fn slots_for(&mut self, id: Uuid, more: u32) -> u64 {
        let t = self.topics.all.get_mut(&id).unwrap();
        if t.room.end - t.room.start < more as u64 {
            t.room = self.slots..self.slots + more.max(t.entry.0.count()) as u64;
            self.slots = t.room.end;
        }
        t.room.start += more as u64;
        t.room.start - more as u64
    }

    /// Whether the server may hold so many more partitions. Even an empty partition has to appear in metadata and assignments. A client must not stop
    /// the server for the others.
    fn room_for(&self, more: i64) -> Result<(), Refusal> {
        let (count, most) = (self.topics.partitions, self.settings.most_partitions);
        if count as i64 + more <= most as i64 {
            return Ok(());
        }
        Err((
            Error::PolicyViolation,
            format!("This server holds {most} partitions at most, and it has {count} already."),
        ))
    }

    fn plan(&self, pass: Pass<'_>, t: &create_topics_request::CreatableTopic<'_>, count: u32) -> Result<u32, Refusal> {
        let node = self.settings.node;
        let bad = |e: Error, text: &str| Err((e, text.to_string()));
        pass.create(t.name).map_err(|e| (e, e.text().to_string()))?;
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
            let count = t.assignments.len();
            let mut seen = vec![false; count];
            for assignment in &t.assignments {
                let index = assignment.partition_index;
                let Some(used) = seen.get_mut(index as usize) else {
                    return bad(
                        Error::InvalidReplicaAssignment,
                        "partitions should be a consecutive 0-based integer sequence",
                    );
                };
                if std::mem::replace(used, true) {
                    return Err((
                        Error::InvalidReplicaAssignment,
                        format!("Found multiple manual partition assignments for partition {index}"),
                    ));
                }
            }
            if t.assignments.iter().any(|a| a.broker_ids != [node]) {
                return bad(Error::InvalidReplicaAssignment, Error::InvalidReplicaAssignment.text());
            }
            return self.room_for(count as i64).map(|_| count as u32);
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
            -1 => self.room_for(count as i64).map(|_| count),
            n @ 1..=MOST => self.room_for(n as i64).map(|_| n as u32),
            n if n > MOST => {
                Err((Error::InvalidPartitions, format!("One request can create up to {MOST} partitions.")))
            }
            _ => bad(Error::InvalidPartitions, "Number of partitions was set to an invalid non-positive value."),
        }
    }

    pub(super) fn create_topics(&mut self, call: &Call, r: &CreateTopicsRequest<'_>, out: &mut Out) {
        use create_topics_response::*;
        let count = self.directory.group_settings.read().unwrap().partitions(self.settings.partitions);
        let twice = twice(r.topics.iter().map(|t| t.name));
        let mut changes = self.changes(call, 6);
        let results: Vec<(Uuid, Result<u32, Refusal>)> = r
            .topics
            .iter()
            .map(|t| {
                if twice.contains(t.name) {
                    return (
                        Uuid::ZERO,
                        Err((Error::InvalidRequest, "The request names this topic twice.".to_string())),
                    );
                }
                let plan = self.plan(self.pass(call), t, count);
                match plan.and_then(|n| if r.validate_only { Ok(n) } else { changes.take(n as usize).map(|_| n) }) {
                    Ok(count) if !r.validate_only => {
                        let own = t.configs.iter().filter_map(|c| Some((c.name, c.value?))).collect();
                        (self.new_topic(t.name, count, own), Ok(count))
                    }
                    other => (Uuid::ZERO, other),
                }
            })
            .collect();
        let pass = self.pass(call);
        let settings = self.directory.group_settings.read().unwrap();
        let topics = r
            .topics
            .iter()
            .zip(&results)
            .map(|(t, (id, result))| {
                let base = CreatableTopicResult { name: t.name, topic_id: *id, ..Default::default() };
                let shown = pass.topic(Action::DescribeConfigs, t.name);
                match result {
                    // Whoever may create a topic does not have to be somebody who may see how it is set.
                    Ok(_) if shown.is_err() => {
                        let topic_config_error_code = Error::TopicNotAllowed.code();
                        CreatableTopicResult { topic_config_error_code, configs: None, ..base }
                    }
                    Ok(count) => CreatableTopicResult {
                        num_partitions: *count as i32,
                        replication_factor: 1,
                        configs: Some(
                            configs::TOPIC
                                .iter()
                                .map(|k| {
                                    let own = t.configs.iter().find(|c| c.name == k.name).and_then(|c| c.value);
                                    let (value, config_source) = own
                                        .map(|v| (v, configs::SET))
                                        .or_else(|| {
                                            super::group_settings::parent(k.name).map(|p| settings.inherited(p))
                                        })
                                        .unwrap_or((k.default, configs::DEFAULT));
                                    CreatableTopicConfigs {
                                        name: k.name,
                                        value: Some(value),
                                        config_source,
                                        ..Default::default()
                                    }
                                })
                                // Kafka clients can check the creation result against their known topic keys.
                                // Report extensions here only when configured. DescribeConfigs shows all defaults.
                                .filter(|c| {
                                    c.config_source != configs::DEFAULT
                                        || !matches!(c.name, "compaction.strategy" | "compaction.strategy.header")
                                })
                                .collect(),
                        ),
                        ..base
                    },
                    Err((e, text)) => CreatableTopicResult { error_code: e.code(), error_message: Some(text), ..base },
                }
            })
            .collect();
        let after = r.topics.iter().map(|t| self.topics.based_on(t.name)).max().unwrap_or(0);
        let answer = changes.tell(answer(call, &CreateTopicsResponse { topics, ..Default::default() }));
        drop(settings);
        self.reply_after(after, call.from, answer, out);
    }

    pub(super) fn create_partitions(&mut self, call: &Call, r: &CreatePartitionsRequest<'_>, out: &mut Out) {
        use create_partitions_response::*;
        let mut results = Vec::new();
        let twice = twice(r.topics.iter().map(|t| t.name));
        let mut changes = self.changes(call, 3);
        for t in &r.topics {
            let plan = if twice.contains(t.name) {
                Err((Error::InvalidRequest, "The request names this topic twice.".to_string()))
            } else {
                self.plan_more(self.pass(call), t)
            };
            let mut more = |old: i32| if r.validate_only { Ok(()) } else { changes.take((t.count - old) as usize) };
            let plan = plan.and_then(|(id, old)| more(old).map(|_| (id, old)));
            if let (Ok((id, old)), false) = (&plan, r.validate_only) {
                let (id, old, more) = (*id, *old, (t.count - *old) as u32);
                let first = self.slots_for(id, more);
                self.change(&Change::MorePartitions { id, first, count: more });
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
        let answer = changes.tell(answer);
        self.reply_after(self.topics.last, call.from, answer, out);
    }

    /// Which topic gets more partitions, and how many it has.
    fn plan_more(
        &self,
        pass: Pass<'_>,
        t: &create_partitions_request::CreatePartitionsTopic<'_>,
    ) -> Result<(Uuid, i32), Refusal> {
        let topic = pass.check(Action::Alter, t.name, self.topics.find(t.name, Uuid::ZERO));
        let topic = topic.map_err(|e| (e, e.text().to_string()))?;
        let old = topic.count() as i32;
        let more = t.count.saturating_sub(old);
        if more <= 0 {
            let text = format!("The topic has {old} partitions already, and a topic cannot get fewer.");
            return Err((Error::InvalidPartitions, text));
        }
        if more > MOST {
            return Err((Error::InvalidPartitions, format!("One request can create up to {MOST} partitions.")));
        }
        if let Some(a) = &t.assignments {
            if a.len() != more as usize {
                let text = format!(
                    "Attempted to add {more} additional partition(s), but only {} assignment(s) were specified.",
                    a.len()
                );
                return Err((Error::InvalidReplicaAssignment, text));
            }
            if a.iter().any(|a| a.broker_ids != [self.settings.node]) {
                return Err((Error::InvalidReplicaAssignment, Error::InvalidReplicaAssignment.text().into()));
            }
        }
        self.room_for(more as i64)?;
        Ok((topic.id, old))
    }

    pub(super) fn delete_topics(&mut self, call: &Call, r: &DeleteTopicsRequest<'_>, out: &mut Out) {
        use delete_topics_response::*;
        let old = r.topic_names.iter().map(|n| (Some(*n), Uuid::ZERO));
        let named: Vec<_> = old.chain(r.topics.iter().map(|t| (t.name, t.topic_id))).collect();
        let mut responses = Vec::new();
        let mut waiting = Vec::new();
        let mut changes = self.changes(call, 5);
        for (name, id) in named {
            let found = self.topics.find(name.unwrap_or(""), id);
            let found = self.pass(call).delete(name.unwrap_or(""), found).and_then(|t| {
                changes.take(t.count() as usize).map_err(|e| e.0)?;
                if !self.waits.is_empty() {
                    t.slots().filter_map(|s| self.parts.get(&s)).for_each(|p| waiting.extend(&p.waiting));
                }
                Ok((t.id, t.name.clone()))
            });
            responses.push(match found {
                Ok((id, text)) => {
                    self.change(&Change::NoTopic { id });
                    self.loosen();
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
        let answer = changes.tell(answer);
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
