//! Somebody who wants to do harm, or whose program is broken: requests with absurd contents, damaged ones, and far too many at once.
//!
//! The others must not notice anything of it, and every request gets an answer, or the connection ends. What it may do to its own topics and
//! groups it does. Whoever may delete the topics of others has the right to do so, and such requests are left out.
use crate::{
    any,
    clients::Clients,
    world::{HOSTILE, World, frame, read},
};
use std::collections::{BTreeMap, BTreeSet};
use velocior::{
    hash::Random,
    protocol::{
        batch,
        messages::*,
        request::{Body, Request, ask, hear},
        wire::{Message, Records, Uuid},
    },
};

/// What can be made up.
pub trait Any<'a> {
    fn any(p: &mut Pool<'a>) -> Self;
}

/// What a request can be about.
struct Things {
    topics: Vec<String>,
    /// Those of them that are there, or were.
    made: Vec<String>,
    groups: Vec<String>,
    members: Vec<String>,
    ids: Vec<Uuid>,
    producers: Vec<i64>,
    /// Names for transactions, with the number and the epoch that each has now.
    owners: Vec<Owner>,
    words: Vec<String>,
    batches: Vec<Vec<u8>>,
}

#[derive(Clone)]
struct Owner {
    name: String,
    producer: i64,
    epoch: i16,
}

pub struct Pool<'a> {
    random: Random,
    things: &'a Things,
    /// Everything in a request comes from the same producer.
    owner: Option<&'a Owner>,
    /// Nobody in a request is a member of a group.
    alone: bool,
    /// So many of a hundred values make no sense.
    mad: u64,
    /// How long lists get, and how many entries are left for all of them.
    long: u64,
    room: u64,
}

impl<'a> Pool<'a> {
    fn mad(&mut self) -> bool {
        self.random.below(100) < self.mad
    }

    fn one<T>(&mut self, from: &'a [T]) -> Option<&'a T> {
        from.get(self.random.below(from.len() as u64) as usize)
    }

    pub fn list<T>(&mut self, mut item: impl FnMut(&mut Self) -> T) -> Vec<T> {
        let most = [1, 1, 1, 3, 3, self.long][self.random.below(6) as usize];
        let n = self.random.below(most + 1).max((self.random.below(10) > 0) as u64).min(self.room);
        self.room -= n;
        (0..n).map(|_| item(self)).collect()
    }

    pub fn maybe<T>(&mut self, item: impl FnOnce(&mut Self) -> T) -> Option<T> {
        (self.random.below(5) > 0).then(|| item(self))
    }

    pub fn bool(&mut self) -> bool {
        self.random.below(5) == 0
    }

    pub fn number(&mut self, field: &str) -> i64 {
        if self.mad() {
            let far = [0, 1, -1, -2, -3, -5, i64::MIN, i64::MAX, i32::MIN as i64, i32::MAX as i64, i16::MAX as i64];
            let far = far[self.random.below(far.len() as u64) as usize];
            return if self.random.below(4) == 0 { self.random.draw() as i64 } else { far };
        }
        let r = &mut self.random;
        match field {
            "acks" => [-1, -1, 1, 0][r.below(4) as usize],
            "timeout_ms" | "max_wait_ms" => r.below(3000) as i64,
            "session_timeout_ms" | "rebalance_timeout_ms" => 6000 + r.below(20_000) as i64,
            "min_bytes" => r.below(3) as i64,
            "max_bytes" | "partition_max_bytes" => 1 << r.below(24),
            "num_partitions" | "count" => 1 + r.below(12) as i64,
            "replication_factor" => 1,
            "broker_ids" => 1,
            "partition" | "partitions" | "partition_index" | "partition_indexes" | "index" => r.below(3) as i64,
            "generation_id" if self.alone => -1,
            "generation_id" | "generation_id_or_member_epoch" => r.below(6) as i64 - 1,
            "transaction_timeout_ms" => 1 + r.below(60_000) as i64,
            "resource_type" => [2, 2, 4][r.below(3) as usize],
            "config_operation" => r.below(4) as i64,
            "producer_id" | "producer_id_filters" | "v3_and_below_producer_id" => {
                self.owner.map_or(self.things.producers.last().copied().unwrap_or(-1), |o| o.producer)
            }
            "producer_epoch" | "v3_and_below_producer_epoch" => self.owner.map_or(-1, |o| o.epoch as i64),
            "offset" | "fetch_offset" | "committed_offset" => r.below(20) as i64,
            "timestamp" => [-1, -2, -3, -4, 0, 1_700_000_000_000][r.below(6) as usize],
            _ => -1,
        }
    }

    pub fn str(&mut self, of: &str, field: &str) -> &'a str {
        let t = self.things;
        if let (Some(o), "transactional_id" | "v3_and_below_transactional_id") = (self.owner, field)
            && !self.mad()
        {
            return &o.name;
        }
        if matches!(field, "transactional_ids" | "transactional_id_pattern") && !self.mad() && !t.owners.is_empty() {
            return &t.owners[self.random.below(t.owners.len() as u64) as usize].name;
        }
        let list = match (of, field) {
            _ if self.mad() => &t.words,
            ("JoinGroupRequestProtocol", _) | (_, "protocol_name") => &t.words[..1],
            (_, "protocol_type") => &t.words[1..2],
            ("AlterableConfig" | "CreatableTopicConfig", "name") => &t.words[2..8],
            (_, "value") => &t.words[4..16],
            ("TxnOffsetCommitRequestTopic", "name") if !t.made.is_empty() => &t.made,
            (_, "name" | "topic" | "topic_names" | "resource_name") => &t.topics,
            (_, "group_id" | "groups" | "groups_names" | "coordinator_keys" | "key") => &t.groups,
            (_, "member_id") if self.alone => return "",
            (_, "member_id") => &t.members,
            _ => &t.words[..20],
        };
        self.one(list).map_or("", |s| s)
    }

    pub fn uuid(&mut self) -> Uuid {
        let all = if self.random.below(3) == 0 { &[] } else { &self.things.ids[..] };
        self.one(all).copied().unwrap_or(Uuid::ZERO)
    }

    pub fn bytes(&mut self) -> &'a [u8] {
        let things = self.things;
        if self.random.below(3) == 0 {
            self.str("", "").as_bytes()
        } else {
            self.one(&things.batches).map_or(&[], |b| b)
        }
    }

    pub fn records(&mut self) -> Records<'a> {
        if self.random.below(20) == 0 { Records::Null } else { Records::Here(self.bytes()) }
    }

    pub fn ask<M: Message<'a> + Any<'a>>(&mut self) -> (i16, Vec<u8>) {
        let (first, last) = M::VERSIONS;
        let version = first + self.random.below((last - first) as u64 + 1) as i16;
        let client = if self.mad() { self.str("", "") } else { "evil" };
        (version, ask(&M::any(self), version, 7, client))
    }
}

pub fn check<'a, M: Message<'a> + std::fmt::Debug>(bytes: &'a [u8], version: i16) {
    let kind = std::any::type_name::<M>();
    hear::<M>(bytes, version).unwrap_or_else(|_| panic!("a {kind} in version {version} cannot be read"));
}

/// Names that belong to the others.
fn honest(name: &str) -> bool {
    ["topic-", "group-", "name-"].iter().any(|n| name.starts_with(n))
}

pub struct Hostile {
    things: Things,
    /// Requests without an answer: their connection, kind and version, and the name for transactions.
    asked: BTreeMap<u64, (u64, i16, i16, Option<String>)>,
    /// Connections that stay open for more than one request.
    lines: Vec<u64>,
    /// The bytes of the last requests.
    sent: Vec<Vec<u8>>,
    pub answers: u64,
    /// The positions that it has stored in transactions.
    pub placed: u64,
}

impl Hostile {
    pub fn new() -> Hostile {
        let word = |s: &str| s.to_string();
        let mut words: Vec<String> = [
            "range",
            "consumer",
            "cleanup.policy",
            "retention.ms",
            "retention.bytes",
            "max.message.bytes",
            "label.team",
            "message.timestamp.type",
            "0",
            "1",
            "-1",
            "1000",
            "compact",
            "delete",
            "CreateTime",
            "LogAppendTime",
            "true",
            "9223372036854775807",
            "-9223372036854775808",
            "99999999999999999999",
            "",
            "a",
            ".",
            "..",
            "a/b",
            "\0",
            "\n",
            "漢字🙂",
            "topic-1",
            "group-1",
            "name-1",
        ]
        .map(word)
        .into();
        words.extend([249, 250, 5000, 32767].map(|n| "x".repeat(n)));
        let own = |n: std::ops::Range<u32>| n.map(|i| format!("evil-{i}")).collect::<Vec<_>>();
        let things = Things {
            topics: own(0..6),
            made: Vec::new(),
            groups: own(0..4),
            members: vec![String::new()],
            ids: Vec::new(),
            producers: Vec::new(),
            owners: Vec::new(),
            words,
            batches: Vec::new(),
        };
        Hostile { things, asked: BTreeMap::new(), lines: Vec::new(), sent: Vec::new(), answers: 0, placed: 0 }
    }

    pub fn act(&mut self, w: &mut World, c: &Clients) {
        let mut random = Random(w.random.draw());
        let r = &mut random;
        let i = r.below(self.things.owners.len() as u64 + 1) as usize;
        let owner = self.things.owners.get(i).cloned();
        self.things.batches = (0..4).map(|_| batch(r, w.now.wall, &self.things.producers, owner.as_ref())).collect();
        let bytes = if r.below(8) == 0 && !self.sent.is_empty() {
            let i = r.below(self.sent.len() as u64) as usize;
            damaged(r, self.sent[i].clone())
        } else if let Some(o) = owner.filter(|_| r.below(8) == 0 && !self.things.made.is_empty()) {
            self.position(r, &o)
        } else {
            // For a producer with a name, those of transactions come more often.
            let transactions = [0, 0, 1, 24, 25, 26, 28, 28];
            let keys = [0, 0, 1, 1, 8, 8, 9, 11, 11, 11, 14, 14, 12, 3, 19, 22, 22];
            let all = APIS.len() as u64;
            let key = match r.below(4) {
                0 if self.things.owners.get(i).is_some() => transactions[r.below(8) as usize],
                0 | 1 => keys[r.below(keys.len() as u64) as usize],
                _ => APIS[r.below(all) as usize].0,
            };
            let mad = [0, 5, 20, 90][r.below(4) as usize];
            // So many that a request comes in some hundred pieces, but not in thousands.
            // Where the core takes one batch in a round, each of them can be a group and a chunk of its own.
            let most = if w.settings.slice == 1 { 1000 } else { 200 * w.piece as u64 };
            let long = [5, 5, 100, 20_000][r.below(4) as usize].min(most);
            let mut p = Pool {
                random: Random(r.draw()),
                things: &self.things,
                owner: self.things.owners.get(i),
                alone: r.below(3) == 0,
                mad,
                long,
                room: 20_000,
            };
            any::request(&mut p, key).1[4..].to_vec()
        };
        let Some(first) = read(&bytes).ok().filter(|r| fair(r, c)) else { return };
        let (key, version) = (first.key, first.version);
        let name = match first.body() {
            Body::InitProducerId(r) => r.transactional_id,
            Body::EndTxn(r) => Some(r.transactional_id),
            Body::TxnOffsetCommit(r) => Some(r.transactional_id),
            _ => None,
        }
        .map(String::from);
        // Pieces of one entry, and a hundred requests with ten thousand each, would take the whole day.
        let times = if r.below(20) == 0 { 1 + r.below(100) } else { 1 };
        let times = times.min(2_000_000 / first.work().max(1) as u64);
        // Where the core takes one batch in a round, each of them is a piece, also in a list that is long only as a whole.
        let round = if w.settings.slice == 1 { 1 } else { w.piece };
        let parts = first.untaken() / round + first.pieces(w.piece).len();
        let times = times.min(10_000 / parts as u64);
        if times == 0 {
            return;
        }
        if self.lines.is_empty() || r.below(4) == 0 {
            self.lines.push(w.connect(HOSTILE));
        }
        let line = self.lines[r.below(self.lines.len() as u64) as usize];
        let numbers = w.hand(line, (0..times).map(|_| frame(&bytes)).collect());
        trace!("evil {key} in version {version}, {} bytes, requests {numbers:?} on {line}", bytes.len());
        self.asked.extend(numbers.map(|n| (n, (line, key, version, name.clone()))));
        if r.below(10) == 0 {
            // Gone without waiting for anything.
            let line = self.lines.swap_remove(r.below(self.lines.len() as u64) as usize);
            trace!("evil hangs up {line}");
            w.hang_up(line);
            self.asked.retain(|_, a| a.0 != line);
        }
        self.sent.push(bytes);
        if self.sent.len() > 20 {
            self.sent.remove(0);
        }
    }

    /// Nothing is wrong with this one: it stores a position in the transaction of `o`, for whatever comes after that.
    fn position(&self, r: &mut Random, o: &Owner) -> Vec<u8> {
        use txn_offset_commit_request::*;
        let one = |r: &mut Random, list: &[String]| list[r.below(list.len() as u64) as usize].clone();
        let (group, topic) = (one(r, &self.things.groups), one(r, &self.things.made));
        let place = TxnOffsetCommitRequestPartition { committed_offset: r.below(20) as i64, ..Default::default() };
        let topics = vec![TxnOffsetCommitRequestTopic { name: &topic, partitions: vec![place], ..Default::default() }];
        let question = TxnOffsetCommitRequest {
            transactional_id: &o.name,
            group_id: &group,
            producer_id: o.producer,
            producer_epoch: o.epoch,
            topics,
            ..Default::default()
        };
        ask(&question, 5, 7, "evil")[4..].to_vec()
    }

    pub fn hear(&mut self, w: &mut World) {
        for (number, answer) in w.answers.extract_if(.., |a| self.asked.contains_key(&a.0)).collect::<Vec<_>>() {
            let (_, key, version, name) = self.asked.remove(&number).unwrap();
            self.answers += 1;
            let Some(bytes) = answer.bytes() else { continue };
            any::answer(key, version, &bytes[4..]);
            self.learn(key, version, name, &bytes[4..]);
        }
    }

    /// Some answers hold what is needed to get further with the next request.
    fn learn(&mut self, key: i16, version: i16, name: Option<String>, bytes: &[u8]) {
        fn read<'a, M: Message<'a>>(bytes: &'a [u8], version: i16) -> M {
            hear(bytes, version).ok().unwrap().1
        }
        fn keep<T: PartialEq>(list: &mut Vec<T>, x: T) {
            if !list.contains(&x) {
                list.push(x);
            }
            if list.len() > 12 {
                list.remove(1);
            }
        }
        match key {
            JoinGroupRequest::KEY => {
                let r: JoinGroupResponse = read(bytes, version);
                keep(&mut self.things.members, r.member_id.into());
            }
            InitProducerIdRequest::KEY => {
                let r: InitProducerIdResponse = read(bytes, version);
                self.things.producers.push(r.producer_id);
                self.owns(name, r.producer_id, r.producer_epoch, r.error_code);
            }
            EndTxnRequest::KEY if version >= 5 => {
                let r: EndTxnResponse = read(bytes, version);
                self.owns(name, r.producer_id, r.producer_epoch, r.error_code);
            }
            TxnOffsetCommitRequest::KEY => {
                let r: TxnOffsetCommitResponse = read(bytes, version);
                let all = r.topics.iter().flat_map(|t| &t.partitions);
                self.placed += all.clone().filter(|p| p.error_code == 0).count() as u64;
                // Somebody else has the name now, or nobody.
                if all.into_iter().any(|p| [49, 90].contains(&p.error_code)) {
                    self.things.owners.retain(|o| Some(&o.name) != name.as_ref());
                }
            }
            CreateTopicsRequest::KEY => {
                let r: CreateTopicsResponse = read(bytes, version);
                let new = r.topics.iter().filter(|t| t.error_code == 0);
                new.for_each(|t| keep(&mut self.things.ids, t.topic_id));
            }
            // What is gone would only be refused.
            DeleteTopicsRequest::KEY => {
                let r: DeleteTopicsResponse = read(bytes, version);
                for t in r.responses.iter().filter(|t| t.error_code == 0) {
                    self.things.made.retain(|name| Some(&**name) != t.name);
                    self.things.ids.retain(|id| *id != t.topic_id);
                }
            }
            MetadataRequest::KEY => {
                let r: MetadataResponse = read(bytes, version);
                for t in r.topics.iter().filter(|t| t.error_code == 0) {
                    let name = t.name.unwrap();
                    if !honest(name) {
                        keep(&mut self.things.made, name.into());
                    }
                }
            }
            _ => {}
        }
    }

    /// A name has this producer now.
    fn owns(&mut self, name: Option<String>, producer: i64, epoch: i16, error: i16) {
        let Some(name) = name.filter(|_| error == 0) else { return };
        self.things.owners.retain(|o| o.name != name);
        self.things.owners.push(Owner { name, producer, epoch });
        if self.things.owners.len() > 6 {
            self.things.owners.remove(0);
        }
    }

    /// The server has ended.
    pub fn disconnect(&mut self) {
        self.asked.clear();
        self.lines.clear();
    }

    /// Everything that it made goes, and that has to be possible.
    pub fn leave(&mut self, w: &mut World) {
        self.lines.drain(..).for_each(|l| w.hang_up(l));
        self.asked.clear();
        for _ in 0..200 {
            let r = MetadataRequest { topics: None, ..Default::default() };
            let bytes = w.ask(&r, 13);
            let r: MetadataResponse = hear(&bytes, 13).unwrap().1;
            let old = r.topics.iter().filter(|t| !honest(t.name.unwrap()));
            let topics: Vec<_> =
                old.map(|t| delete_topics_request::DeleteTopicState { name: None, topic_id: t.topic_id }).collect();
            let bytes = w.ask(&ListGroupsRequest::default(), 5);
            let r: ListGroupsResponse = hear(&bytes, 5).unwrap().1;
            // If the chunks were larger before, the longest names can be more than a request may have now.
            let most = w.batch() / 2 - 100;
            let old = |g: &&str| !honest(g) && g.len() < most;
            let groups: BTreeSet<&str> = r.groups.iter().map(|g| g.group_id).filter(old).collect();
            if topics.is_empty() && groups.is_empty() {
                return;
            }
            w.ask(&DeleteTopicsRequest { topics, timeout_ms: 1000, ..Default::default() }, 6);
            // Together they can be more than that, too.
            let (long, short): (Vec<_>, Vec<_>) = groups.into_iter().partition(|g| g.len() > 1000);
            for groups_names in [short].into_iter().chain(long.into_iter().map(|g| vec![g])) {
                w.ask(&DeleteGroupsRequest { groups_names }, 2);
            }
            // Members that say nothing any more are out after half an hour at the latest, and a group waits a month for nobody.
            w.pass(1_900_000);
        }
        panic!("what somebody made cannot be deleted");
    }
}

/// Whether a request only does what its sender may do.
fn fair(r: &Request, c: &Clients) -> bool {
    let topic = |name: &str, id: Uuid| !honest(name) && !c.topics.contains_key(&id);
    let named = |name: &str| !honest(name);
    match r.body() {
        Body::Produce(r) => r.topic_data.iter().all(|t| topic(t.name, t.topic_id)),
        Body::Metadata(r) => r.topics.iter().flatten().all(|t| t.name.is_none_or(named)),
        Body::CreateTopics(r) => r.topics.iter().all(|t| named(t.name)),
        Body::DeleteTopics(r) => {
            r.topic_names.iter().all(|n| named(n)) && r.topics.iter().all(|t| topic(t.name.unwrap_or(""), t.topic_id))
        }
        Body::DeleteRecords(r) => r.topics.iter().all(|t| named(t.name)),
        Body::CreatePartitions(r) => r.topics.iter().all(|t| named(t.name)),
        Body::AlterConfigs(r) => r.resources.iter().all(|t| named(t.resource_name)),
        Body::IncrementalAlterConfigs(r) => r.resources.iter().all(|t| named(t.resource_name)),
        Body::OffsetCommit(r) => named(r.group_id),
        Body::OffsetDelete(r) => named(r.group_id),
        Body::TxnOffsetCommit(r) => named(r.group_id),
        Body::JoinGroup(r) => named(r.group_id),
        Body::ConsumerGroupHeartbeat(r) => named(r.group_id),
        Body::DeleteGroups(r) => r.groups_names.iter().all(|n| named(n)),
        // Whoever knows the fixed name of a member may say that it leaves.
        Body::LeaveGroup(r) => r.members.iter().all(|m| m.group_instance_id.is_none_or(named)),
        _ => true,
    }
}

/// A batch of records, in most cases with something wrong in it.
fn batch(r: &mut Random, now: i64, producers: &[i64], owner: Option<&Owner>) -> Vec<u8> {
    let records = vec![(now, &b"key"[..], &b"value"[..]); 1 + r.below(5) as usize];
    let producer = if r.below(2) == 0 { -1 } else { producers.last().copied().unwrap_or(5) };
    let owner = owner.filter(|_| r.below(3) > 0);
    let (producer, epoch) = owner.map_or((producer, 0), |o| (o.producer, o.epoch));
    let mut b = batch::build(&records, producer, epoch, r.below(4) as i32);
    if owner.is_some() {
        // The bit for transactions.
        b[22] |= 0x10;
    }
    // Each number in the head, by its place and length.
    let fields = [
        (0, 8),
        (8, 4),
        (12, 4),
        (16, 1),
        (17, 4),
        (21, 2),
        (23, 4),
        (27, 8),
        (35, 8),
        (43, 8),
        (51, 2),
        (53, 4),
        (57, 4),
        (61, 1),
    ];
    for _ in 0..r.below(3) {
        let (at, len) = fields[r.below(fields.len() as u64) as usize];
        let far =
            [0, 1, -1, i64::MIN, i64::MAX, i32::MAX as i64, i32::MIN as i64, r.draw() as i64][r.below(8) as usize];
        b[at..at + len].copy_from_slice(&far.to_be_bytes()[8 - len..]);
    }
    if r.below(5) > 0 {
        let crc = crc32c::crc32c(&b[21..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
    }
    if r.below(20) == 0 {
        b.truncate(r.below(b.len() as u64) as usize);
    }
    b
}

fn damaged(r: &mut Random, mut b: Vec<u8>) -> Vec<u8> {
    for _ in 0..1 + r.below(4) {
        if b.is_empty() {
            break;
        }
        // The head mostly stays, or the server would look no further.
        let at = if r.below(10) == 0 { 0 } else { r.below(b.len() as u64) as usize };
        match r.below(6) {
            0 => b[at] ^= 1 << r.below(8),
            1 => b[at] = [0, 1, 127, 128, 255][r.below(5) as usize],
            2 => b[at..].iter_mut().take(4).for_each(|x| *x = 255),
            3 => b[at..].iter_mut().take(8).zip(i64::MAX.to_be_bytes()).for_each(|(x, y)| *x = y),
            4 => b.truncate(at),
            _ => {
                let some = b[at..].iter().copied().take(40).collect::<Vec<_>>();
                b.splice(at..at, some);
            }
        }
    }
    b
}
