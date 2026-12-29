//! Transactions: whatever goes wrong, each one is there as a whole or not at all, and nobody who reads only what is committed sees anything else.
//!
//! Several producers use the same few names, lose their patience, and come back. Others write without transactions in between. A transaction can
//! also hold positions of a group, and those count together with its batches.
use crate::{
    tools,
    world::{HONEST, Role, World},
};
use std::collections::{BTreeMap, BTreeSet};
use velocior::protocol::{
    batch,
    messages::*,
    request,
    wire::{Message, Records, Uuid},
};

pub const TOPIC: &str = "book";
pub const PARTS: i32 = 3;
const GROUP: &str = "ledger";
const NAMES: [&str; 3] = ["bills", "orders", "visits"];
/// Errors that somebody hears whose name belongs to somebody else by now, or whose time is over.
const OVER: [i16; 5] = [47, 48, 49, 90, 120];

/// Which transaction a batch belongs to, and its own number. Those of the first one belong to none.
pub type Mark = (u64, u64);

/// The batches that somebody can read, by partition and offset.
type Seen = BTreeMap<(i32, i64), Mark>;

/// A position of the group. Its number is the offset that it says.
#[derive(Clone, Copy)]
struct Stored {
    deal: usize,
    part: i32,
    /// The request that brought it, and the last request before somebody heard that it is stored.
    sent: u64,
    heard: Option<u64>,
    /// A power cut may have taken it.
    lost: bool,
}

/// The positions that somebody can read, and the partitions where a transaction can still change them.
type Places = (BTreeMap<i32, usize>, BTreeSet<i32>);

/// What is known about a transaction.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Commit {
    /// Nobody asked for it, or it was refused. Nobody may ever see it.
    No,
    /// Its producer does not know.
    Asked,
    Yes,
}

struct Deal {
    /// All that was confirmed: partition and number.
    batches: Vec<(i32, u64)>,
    commit: Commit,
}

impl Deal {
    fn new(commit: Commit) -> Deal {
        Deal { batches: Vec::new(), commit }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Asked {
    Begin,
    Add(i32),
    Send(i32, u64),
    AddGroup,
    Store(usize),
    /// Whether to commit, and whether it asks for the first time.
    End(bool, bool),
}

/// A producer that sends one request at a time.
struct Teller {
    name: usize,
    /// It gets a new epoch with every end, and adds partitions with its batches.
    newer: bool,
    id: Option<(i64, i16)>,
    /// It has to begin again with the id that it has.
    renew: bool,
    line: Option<u64>,
    asked: Option<(u64, i16, Asked)>,
    next: [i32; PARTS as usize],
    added: BTreeSet<i32>,
    group_added: bool,
    deal: usize,
    failed: bool,
    /// It has asked for this and heard nothing.
    ending: Option<bool>,
    /// Nothing that it has sent can arrive any more.
    alone: bool,
}

/// Somebody who reads on from where it was.
struct Reader {
    asked: Option<(u64, i32)>,
    /// The same for the positions, and what they were the last time.
    asked_places: Option<u64>,
    places: BTreeMap<i32, usize>,
    next: [i64; PARTS as usize],
    seen: Seen,
}

pub struct Story {
    tellers: Vec<Teller>,
    readers: Vec<Reader>,
    deals: Vec<Deal>,
    batches: u64,
    /// Batches without a transaction that are on their way: request, partition and number.
    plain: BTreeMap<u64, (i32, u64)>,
    /// All positions by their numbers, and the requests on their way with one that belongs to no transaction.
    stored: Vec<Stored>,
    plain_places: BTreeMap<u64, usize>,
    topic: Uuid,
    /// Who has a name, and the last request before that was known.
    owners: [Option<(usize, u64)>; NAMES.len()],
    commits: u64,
    aborts: u64,
    refused: u64,
    fetched: u64,
    /// So many transactions a tool has ended.
    freed: u64,
    /// Somebody waits for this answer alone.
    waits: Option<u64>,
}

pub fn read<'a, M: Message<'a>>(bytes: &'a [u8], version: i16) -> M {
    request::hear(bytes, version).expect("an answer that cannot be read").1
}

/// Waits for the answer. There is none if the server ends.
pub fn ask<'a>(w: &mut World, message: &impl Message<'a>, version: i16) -> Option<Vec<u8>> {
    let number = w.send(message, version);
    for _ in 0..200_000 {
        if let Some((_, answer)) = w.answers.extract_if(.., |a| a.0 == number).next() {
            return Some(answer.bytes().expect("no answer")[4..].to_vec());
        }
        if !w.runs() {
            return None;
        }
        if !w.turn() {
            w.pass(1);
        }
    }
    panic!("no answer: {}", w.state());
}

/// So many records are in each batch.
pub const RECORDS: i32 = 3;

/// A batch whose first record says what it belongs to.
pub fn build(w: &mut World, mark: Mark, id: Option<((i64, i16), i32)>) -> Vec<u8> {
    let mut value = [mark.0.to_le_bytes(), mark.1.to_le_bytes()].concat();
    value.resize(16 + w.random.below(3000) as usize, 7);
    // Each has a key of its own, so compaction leaves out only what was aborted.
    let (time, mut keys) = (w.now.wall, vec![value[..16].to_vec(); RECORDS as usize]);
    (0..).zip(&mut keys).for_each(|(n, key)| key.push(n));
    let records: Vec<_> =
        keys.iter().map(|key| (time, &key[..], if key[16] == 0 { &value[..] } else { b"" })).collect();
    let Some(((producer, epoch), sequence)) = id else { return batch::build(&records, -1, -1, -1) };
    let mut b = batch::build(&records, producer, epoch, sequence);
    // The bit for transactions, and the checksum over it.
    b[22] |= 0x10;
    let crc = crc32c::crc32c(&b[21..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
    b
}

pub fn produce<'a>(name: Option<&'a str>, part: i32, bytes: &'a [u8]) -> ProduceRequest<'a> {
    use produce_request::*;
    let data = PartitionProduceData { index: part, records: Records::Here(bytes) };
    let topic_data = vec![TopicProduceData { name: TOPIC, partition_data: vec![data], ..Default::default() }];
    ProduceRequest { transactional_id: name, acks: -1, timeout_ms: 1000, topic_data }
}

pub fn fetch(part: i32, offset: i64, committed: bool, bytes: i32, wait: i32) -> FetchRequest<'static> {
    use fetch_request::*;
    let p = FetchPartition { partition: part, fetch_offset: offset, partition_max_bytes: bytes, ..Default::default() };
    let topics = vec![FetchTopic { topic: TOPIC, partitions: vec![p], ..Default::default() }];
    let isolation_level = committed as i8;
    FetchRequest { max_wait_ms: wait, min_bytes: 1, max_bytes: 1 << 20, isolation_level, topics, ..Default::default() }
}

fn store<'a>(name: &'a str, id: (i64, i16), topic_id: Uuid, part: i32, number: usize) -> TxnOffsetCommitRequest<'a> {
    use txn_offset_commit_request::*;
    let p = TxnOffsetCommitRequestPartition {
        partition_index: part,
        committed_offset: number as i64,
        committed_metadata: Some("a note"),
        ..Default::default()
    };
    let topics = vec![TxnOffsetCommitRequestTopic { name: TOPIC, topic_id, partitions: vec![p] }];
    let (producer_id, producer_epoch) = id;
    TxnOffsetCommitRequest {
        transactional_id: name,
        group_id: GROUP,
        producer_id,
        producer_epoch,
        topics,
        ..Default::default()
    }
}

/// The same without a transaction.
fn plain(part: i32, number: usize) -> OffsetCommitRequest<'static> {
    use offset_commit_request::*;
    let p = OffsetCommitRequestPartition {
        partition_index: part,
        committed_offset: number as i64,
        committed_metadata: Some("a note"),
        ..Default::default()
    };
    let topics = vec![OffsetCommitRequestTopic { name: TOPIC, partitions: vec![p], ..Default::default() }];
    OffsetCommitRequest { group_id: GROUP, generation_id_or_member_epoch: -1, topics, ..Default::default() }
}

fn places(stable: bool) -> OffsetFetchRequest<'static> {
    use offset_fetch_request::*;
    let topic = OffsetFetchRequestTopic { name: TOPIC, partition_indexes: (0..PARTS).collect() };
    OffsetFetchRequest { group_id: GROUP, topics: Some(vec![topic]), require_stable: stable, ..Default::default() }
}

/// The positions in an answer.
fn places_in(bytes: &[u8]) -> Places {
    let r: OffsetFetchResponse<'_> = read(bytes, 7);
    let (mut found, mut open) = (BTreeMap::new(), BTreeSet::new());
    for p in &r.topics[0].partitions {
        match (p.error_code, p.committed_offset) {
            (0, -1) => {}
            (0, n) => {
                assert_eq!(p.metadata, Some("a note"));
                found.insert(p.partition_index, n as usize);
            }
            (88, -1) => drop(open.insert(p.partition_index)),
            other => panic!("a position is {other:?}"),
        }
    }
    (found, open)
}

/// The batches in an answer with their offsets, and where to go on. The batch that only brings a client past an aborted part holds nothing.
pub fn batches(bytes: &[u8], from: i64) -> (Vec<(i64, Mark)>, i64, i64, i64) {
    let r: FetchResponse<'_> = read(bytes, 11);
    let p = &r.responses[0].partitions[0];
    assert_eq!(p.error_code, 0, "at {from}");
    let (mut all, mut next) = (Vec::new(), from);
    if let Records::Here(records) = p.records {
        for (b, bytes) in batch::split(records) {
            assert!(b.end() > next, "a batch at {} comes after {next}", b.base);
            next = b.end();
            if b.attributes & 0x20 == 0 {
                let value = batch::records(bytes).next().unwrap().value.unwrap().to_vec();
                let number = |i: usize| u64::from_le_bytes(value[i..i + 8].try_into().unwrap());
                all.push((b.base, (number(0), number(8))));
            }
        }
    }
    (all, next, p.last_stable_offset, p.high_watermark)
}

impl Story {
    pub fn new(w: &mut World) -> Story {
        let teller = |n: usize| Teller {
            name: n % NAMES.len(),
            newer: n.is_multiple_of(2),
            id: None,
            renew: false,
            line: None,
            asked: None,
            next: [0; PARTS as usize],
            added: BTreeSet::new(),
            group_added: false,
            deal: 0,
            failed: false,
            ending: None,
            alone: false,
        };
        let reader = || Reader {
            asked: None,
            asked_places: None,
            places: BTreeMap::new(),
            next: [0; PARTS as usize],
            seen: BTreeMap::new(),
        };
        Story {
            // Sometimes nobody has to share a name.
            tellers: (0..3 + w.random.below(4) as usize).map(teller).collect(),
            readers: vec![reader(), reader()],
            deals: vec![Deal::new(Commit::Yes)],
            batches: 0,
            plain: BTreeMap::new(),
            stored: Vec::new(),
            plain_places: BTreeMap::new(),
            topic: Uuid::ZERO,
            owners: [None; NAMES.len()],
            commits: 0,
            aborts: 0,
            refused: 0,
            fetched: 0,
            freed: 0,
            waits: None,
        }
    }

    /// Without a disk that is waited for, a power cut can take the topic too.
    pub fn create(&mut self, w: &mut World) -> Option<()> {
        use create_topics_request::*;
        let compact = w.random.below(2) == 0;
        let text = |name, value| CreatableTopicConfig { name, value: Some(value) };
        let configs = [text("cleanup.policy", "compact,delete"), text("min.cleanable.dirty.ratio", "0")];
        let configs = configs.into_iter().filter(|_| compact).collect();
        let topic =
            CreatableTopic { name: TOPIC, num_partitions: PARTS, replication_factor: 1, configs, ..Default::default() };
        let bytes = ask(w, &CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 7)?;
        let r: CreateTopicsResponse<'_> = read(&bytes, 7);
        let error = r.topics[0].error_code;
        w.compacts |= compact && error == 0;
        if error == 0 {
            self.topic = r.topics[0].topic_id;
        }
        assert!([0, 36].contains(&error), "the topic could not be created: {error}");
        Some(())
    }

    /// Something of a teller goes to the server.
    fn say<'a, M: Message<'a>>(&mut self, w: &mut World, n: usize, message: &M, version: i16, what: Asked) {
        let line = *self.tellers[n].line.get_or_insert_with(|| w.connect(HONEST));
        let number = w.send_on(line, message, version);
        trace!("teller {n} asks {what:?} with {:?}, request {number}", self.tellers[n].id);
        self.tellers[n].asked = Some((number, version, what));
    }

    fn begin(&mut self, w: &mut World, n: usize) {
        let t = &self.tellers[n];
        let was = t.id.filter(|_| t.renew);
        let version = if was.is_some() { 3 } else { 0 } + w.random.below(3) as i16;
        let (producer_id, producer_epoch) = was.unwrap_or((-1, -1));
        let r = InitProducerIdRequest {
            transactional_id: Some(NAMES[t.name]),
            transaction_timeout_ms: [500, 5000, 60_000][w.random.below(3) as usize],
            producer_id,
            producer_epoch,
            ..Default::default()
        };
        self.say(w, n, &r, version, Asked::Begin);
    }

    fn end(&mut self, w: &mut World, n: usize, commit: bool) {
        let t = &mut self.tellers[n];
        let first = t.ending.replace(commit).is_none();
        if commit && first && t.deal > 0 {
            self.deals[t.deal].commit = Commit::Asked;
        }
        let (producer_id, producer_epoch) = t.id.unwrap();
        let version = if t.newer { 5 } else { w.random.below(5) as i16 };
        let r = EndTxnRequest { transactional_id: NAMES[t.name], producer_id, producer_epoch, committed: commit };
        self.say(w, n, &r, version, Asked::End(commit, first));
    }

    /// One batch of the open transaction, or of a new one.
    fn send(&mut self, w: &mut World, n: usize) {
        use add_partitions_to_txn_request::*;
        let part = w.random.below(PARTS as u64) as i32;
        let t = &mut self.tellers[n];
        let id = t.id.unwrap();
        if !t.newer && !t.added.contains(&part) {
            let r = AddPartitionsToTxnRequest {
                v3_and_below_transactional_id: NAMES[t.name],
                v3_and_below_producer_id: id.0,
                v3_and_below_producer_epoch: id.1,
                v3_and_below_topics: vec![AddPartitionsToTxnTopic { name: TOPIC, partitions: vec![part] }],
                ..Default::default()
            };
            let version = w.random.below(4) as i16;
            return self.say(w, n, &r, version, Asked::Add(part));
        }
        self.new_deal(n);
        let t = &mut self.tellers[n];
        self.batches += 1;
        let (number, sequence) = (self.batches, t.next[part as usize]);
        t.next[part as usize] += RECORDS;
        let (name, version) = (NAMES[t.name], if t.newer { 12 } else { 3 + w.random.below(9) as i16 });
        let bytes = build(w, (t.deal as u64, number), Some((id, sequence)));
        self.say(w, n, &produce(Some(name), part, &bytes), version, Asked::Send(part, number));
    }

    /// The next thing of this teller belongs to a transaction.
    fn new_deal(&mut self, n: usize) {
        let t = &mut self.tellers[n];
        if t.deal == 0 {
            self.deals.push(Deal::new(Commit::No));
            t.deal = self.deals.len() - 1;
        }
    }

    /// A new position on its way in the next request. Returns its number.
    fn place(&mut self, w: &mut World, deal: usize, part: i32) -> usize {
        self.stored.push(Stored { deal, part, sent: w.last() + 1, heard: None, lost: false });
        self.stored.len() - 1
    }

    /// One position of the group as a part of the open transaction, or of a new one.
    fn store(&mut self, w: &mut World, n: usize, part: i32) {
        let t = &self.tellers[n];
        let (name, id) = (NAMES[t.name], t.id.unwrap());
        if !t.newer && !t.group_added {
            let (producer_id, producer_epoch) = id;
            let r = AddOffsetsToTxnRequest { transactional_id: name, producer_id, producer_epoch, group_id: GROUP };
            let version = w.random.below(5) as i16;
            return self.say(w, n, &r, version, Asked::AddGroup);
        }
        // Version 6 names the topic by its id.
        let version = if t.newer { 5 + w.random.below(2) } else { w.random.below(5) } as i16;
        self.new_deal(n);
        self.tellers[n].line.get_or_insert_with(|| w.connect(HONEST));
        let number = self.place(w, self.tellers[n].deal, part);
        self.say(w, n, &store(name, id, self.topic, part, number), version, Asked::Store(number));
    }

    /// Somebody without a transaction stores a position.
    fn store_plain(&mut self, w: &mut World) {
        let part = w.random.below(PARTS as u64) as i32;
        let n = self.place(w, 0, part);
        let number = w.send(&plain(part, n), 7);
        self.plain_places.insert(number, n);
    }

    /// Whether the position `n` can count although `old` did: nobody knew of it before `old` was sent.
    fn follows(&self, n: usize, old: usize) -> bool {
        n == old || self.stored[n].heard.is_none_or(|heard| heard >= self.stored[old].sent)
    }

    fn act(&mut self, w: &mut World) {
        let n = w.random.below(self.tellers.len() as u64 + 1) as usize;
        let Some(t) = self.tellers.get(n) else {
            if w.random.below(4) == 0 {
                return self.store_plain(w);
            }
            let part = w.random.below(PARTS as u64) as i32;
            self.batches += 1;
            let bytes = build(w, (0, self.batches), None);
            let number = w.send(&produce(None, part, &bytes), 9);
            self.plain.insert(number, (part, self.batches));
            return;
        };
        let chance = w.random.below(100);
        match (t.asked, t.id) {
            (Some(_), _) if chance < 3 => self.give_up(w, n),
            (Some(_), _) => {}
            (None, None) => self.begin(w, n),
            _ if t.renew => self.begin(w, n),
            // It does not know how its last transaction ended, and asks again or forgets it. With an epoch that stays the same, only a server that
            // has started since then can be asked again: the first question could still arrive, and end the next transaction. Kafka has that too.
            _ if t.ending.is_some() && (t.newer || t.line.is_none() && t.alone) && chance < 80 => {
                self.end(w, n, t.ending.unwrap())
            }
            _ if t.ending.is_some() || chance < 2 => self.forget(n),
            _ if t.failed => self.end(w, n, false),
            _ if chance < 15 => {
                let part = w.random.below(PARTS as u64) as i32;
                self.store(w, n, part)
            }
            _ if chance < 60 => self.send(w, n),
            _ if chance < 90 => self.end(w, n, chance < 85),
            _ => {}
        }
    }

    /// The next thing it does is to begin like somebody new.
    fn forget(&mut self, n: usize) {
        let t = &mut self.tellers[n];
        (t.id, t.renew, t.ending, t.deal, t.failed) = (None, false, None, 0, false);
    }

    /// It does not wait any longer. What it has sent can still arrive.
    fn give_up(&mut self, w: &mut World, n: usize) {
        let t = &mut self.tellers[n];
        t.alone = !w.runs();
        let line = t.line.take();
        if let Some(line) = line.filter(|_| w.runs() && w.random.below(2) == 0) {
            w.hang_up(line);
        }
        if let Some((_, _, Asked::Send(..) | Asked::Store(_))) = t.asked.take() {
            t.failed = true;
        }
    }

    fn read_on(&mut self, w: &mut World) {
        let r = &mut self.readers[w.random.below(2) as usize];
        if r.asked.is_none() {
            let part = w.random.below(PARTS as u64) as i32;
            let (bytes, wait) = (1 << w.random.below(16), w.random.below(500) as i32);
            let number = w.send(&fetch(part, r.next[part as usize], true, bytes, wait), 11);
            r.asked = Some((number, part));
        }
        if r.asked_places.is_none() && w.random.below(3) == 0 {
            let stable = w.random.below(2) == 0;
            r.asked_places = Some(w.send(&places(stable), 7));
        }
    }

    /// A tool looks at who writes to a partition, and ends one of the transactions that are open there. None if the server ends.
    fn free(&mut self, w: &mut World) -> Option<()> {
        let part = w.random.below(PARTS as u64) as i32;
        let all = tools::producers(w, part)?;
        let Some(p) = all.iter().find(|p| p.current_txn_start_offset >= 0) else { return Some(()) };
        let error = tools::end(w, part, (p.producer_id, p.producer_epoch as i16), false)?;
        trace!("a tool ends the transaction of {} at {part}/{}: {error}", p.producer_id, p.current_txn_start_offset);
        // It can have ended before, and then its producer has another epoch.
        assert!([0, 47].contains(&error), "a tool hears {error}");
        let same = |now: &&tools::Producer| {
            (now.producer_id, now.current_txn_start_offset) == (p.producer_id, p.current_txn_start_offset)
        };
        assert!(tools::producers(w, part)?.iter().find(same).is_none(), "it is still open");
        self.freed += (error == 0) as u64;
        Some(())
    }

    /// The server ends while a commit is on its way to the disk. Until then everybody reads, and nobody may have seen what is gone after that.
    fn cut_off(&mut self, w: &mut World) {
        if !self.tellers.iter().any(|t| matches!(t.asked, Some((_, _, Asked::End(true, _))))) {
            return;
        }
        w.hold(Role::Writer, true);
        for _ in 0..60 {
            self.read_on(w);
            w.turn();
            self.hear(w);
        }
        w.hold(Role::Writer, false);
        w.end();
    }

    /// What was read has to be something that its producer wanted.
    fn may_be_seen(&self, mark: Mark, offset: i64) {
        let deal = &self.deals[mark.0 as usize];
        assert_ne!(deal.commit, Commit::No, "{mark:?} at {offset} was never committed");
    }

    fn may_count(&self, n: usize) {
        let s = &self.stored[n];
        assert!(s.deal == 0 || self.deals[s.deal].commit != Commit::No, "position {n} was never committed");
    }

    fn hear(&mut self, w: &mut World) {
        for (number, answer) in std::mem::take(&mut w.answers) {
            if self.waits == Some(number) {
                w.answers.push((number, answer));
                continue;
            }
            let bytes = answer.bytes();
            if let Some((part, mark)) = self.plain.remove(&number) {
                let bytes = bytes.expect("the server closed a connection");
                let r: ProduceResponse<'_> = read(&bytes[4..], 9);
                assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
                self.deals[0].batches.push((part, mark));
            } else if let Some(n) = self.plain_places.remove(&number) {
                let bytes = bytes.expect("the server closed a connection");
                let r: OffsetCommitResponse<'_> = read(&bytes[4..], 7);
                assert_eq!(r.topics[0].partitions[0].error_code, 0);
                self.stored[n].heard = Some(w.last());
            } else if let Some(i) = self.readers.iter().position(|r| r.asked_places == Some(number)) {
                self.readers[i].asked_places = None;
                let (found, open) = places_in(&bytes.expect("the server closed a connection")[4..]);
                // What counted once can only be replaced.
                let there = |part: &i32| found.contains_key(part) || open.contains(part);
                assert!(self.readers[i].places.keys().all(there), "a position is gone");
                for (part, n) in found {
                    self.may_count(n);
                    let last = self.readers[i].places.insert(part, n);
                    assert!(last.is_none_or(|last| self.follows(n, last)), "{n} comes back after {last:?} in {part}");
                }
            } else if let Some(n) = self.tellers.iter().position(|t| t.asked.is_some_and(|a| a.0 == number)) {
                let (_, version, what) = self.tellers[n].asked.take().unwrap();
                self.told(w, n, number, version, what, &bytes.expect("the server closed a connection")[4..]);
            } else if let Some(i) = self.readers.iter().position(|r| r.asked.is_some_and(|a| a.0 == number)) {
                let part = self.readers[i].asked.take().unwrap().1;
                let from = self.readers[i].next[part as usize];
                let (all, next, ..) = batches(&bytes.expect("the server closed a connection")[4..], from);
                for (offset, mark) in all {
                    self.may_be_seen(mark, offset);
                    self.readers[i].seen.insert((part, offset), mark);
                    self.fetched += 1;
                }
                self.readers[i].next[part as usize] = next;
            }
        }
    }

    fn told(&mut self, w: &mut World, n: usize, number: u64, version: i16, what: Asked, bytes: &[u8]) {
        let mine = |s: &Story| s.owners[s.tellers[n].name].is_none_or(|o| o.0 == n || number < o.1);
        let ours = mine(self);
        let error = match what {
            Asked::Begin => {
                let r: InitProducerIdResponse = read(bytes, version);
                if r.error_code == 0 {
                    let t = &mut self.tellers[n];
                    (t.id, t.renew) = (Some((r.producer_id, r.producer_epoch)), false);
                    (t.next, t.deal, t.failed, t.ending) = ([0; PARTS as usize], 0, false, None);
                    t.added.clear();
                    t.group_added = false;
                    self.owners[t.name] = Some((n, w.last()));
                }
                r.error_code
            }
            Asked::Add(part) => {
                let r: AddPartitionsToTxnResponse<'_> = read(bytes, version);
                let error = r.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code;
                if error == 0 {
                    self.tellers[n].added.insert(part);
                }
                error
            }
            Asked::Send(part, batch) => {
                let r: ProduceResponse<'_> = read(bytes, version);
                let error = r.responses[0].partition_responses[0].error_code;
                let t = &mut self.tellers[n];
                if error == 0 {
                    self.deals[t.deal].batches.push((part, batch));
                } else {
                    assert!(OVER.contains(&error), "a batch hears {error}");
                    t.failed = true;
                    self.refused += 1;
                    trace!("teller {n} hears {error}");
                    return;
                }
                error
            }
            Asked::AddGroup => {
                let r: AddOffsetsToTxnResponse = read(bytes, version);
                self.tellers[n].group_added |= r.error_code == 0;
                r.error_code
            }
            Asked::Store(place) => {
                let r: TxnOffsetCommitResponse<'_> = read(bytes, version);
                let error = r.topics[0].partitions[0].error_code;
                if error == 0 {
                    self.stored[place].heard = Some(w.last());
                } else {
                    assert!(OVER.contains(&error), "a position hears {error}");
                    self.tellers[n].failed = true;
                    self.refused += 1;
                    trace!("teller {n} hears {error}");
                    return;
                }
                error
            }
            Asked::End(commit, first) => {
                let r: EndTxnResponse = read(bytes, version);
                let t = &mut self.tellers[n];
                if r.error_code == 0 {
                    assert!(ours, "teller {n} ends a transaction, but somebody else has its name");
                    if commit && t.deal > 0 {
                        self.deals[t.deal].commit = Commit::Yes;
                        self.commits += 1;
                    }
                    self.aborts += !commit as u64;
                    if t.newer {
                        (t.id, t.next) = (Some((r.producer_id, r.producer_epoch)), [0; PARTS as usize]);
                    }
                    // Nobody knows which number comes next after a batch that failed.
                    t.renew = t.failed && !t.newer;
                    (t.deal, t.failed, t.ending) = (0, false, None);
                    t.added.clear();
                    t.group_added = false;
                } else if commit && first && t.deal > 0 {
                    self.deals[t.deal].commit = Commit::No;
                }
                r.error_code
            }
        };
        trace!("teller {n} hears {error}");
        if error != 0 {
            assert!(OVER.contains(&error), "{what:?} hears {error}");
            self.refused += 1;
            self.forget(n);
        }
    }

    /// The server starts again, until it runs.
    fn restart(&mut self, w: &mut World, calm: bool) {
        while !w.runs() {
            w.answers.clear();
            self.plain.clear();
            self.plain_places.clear();
            for n in 0..self.tellers.len() {
                self.give_up(w, n);
            }
            self.readers.iter_mut().for_each(|r| (r.asked, r.asked_places) = (None, None));
            if w.start(calm) {
                // Whatever was confirmed can be gone. But a transaction is still there as a whole or not at all.
                self.deals[0].batches.clear();
                self.deals
                    .iter_mut()
                    .skip(1)
                    .filter(|d| d.commit == Commit::Yes)
                    .for_each(|d| d.commit = Commit::Asked);
                self.owners = [None; NAMES.len()];
                self.readers.iter_mut().for_each(|r| (r.next, r.seen, r.places) = Default::default());
                self.stored.iter_mut().for_each(|s| s.lost = true);
            }
            if w.runs() {
                self.create(w);
            }
        }
    }

    /// Everything that somebody can read now, and the partitions where more waits for a transaction that is open. None if the server ends.
    fn all(&self, w: &mut World, committed: bool) -> Option<(Seen, BTreeSet<i32>)> {
        let (mut found, mut held) = (BTreeMap::new(), BTreeSet::new());
        for part in 0..PARTS {
            let mut at = 0;
            loop {
                let bytes = ask(w, &fetch(part, at, committed, 1 << 20, 0), 11)?;
                let (all, next, stable, high) = batches(&bytes, at);
                found.extend(all.into_iter().map(|(offset, mark)| ((part, offset), mark)));
                let end = if committed { stable } else { high };
                assert!(next > at || at == end, "a reader gets no further than {at} of {part}, and the end is {end}");
                at = next;
                if at >= end {
                    if stable < high {
                        held.insert(part);
                    }
                    break;
                }
            }
        }
        Some((found, held))
    }

    /// Whoever begins in the middle, maybe inside of a batch, gets what the others get from there on.
    fn look_inside(&self, w: &mut World, seen: &Seen) {
        for _ in 0..20 {
            let part = w.random.below(PARTS as u64) as i32;
            let end = batches(&ask(w, &fetch(part, 0, true, 1, 0), 11).unwrap(), 0).2;
            let from = w.random.below(end as u64 + 1) as i64;
            let mut at = from;
            let mut found = Vec::new();
            while at < end {
                let bytes = 1 << w.random.below(16);
                let (all, next, ..) = batches(&ask(w, &fetch(part, at, true, bytes, 0), 11).unwrap(), at);
                assert!(next > at, "a reader gets no further than {at} of {part}");
                (at, found) = (next, [found, all].concat());
            }
            let all = seen.range((part, 0)..(part + 1, 0)).filter(|((_, base), _)| base + RECORDS as i64 > from);
            assert!(all.map(|((_, base), mark)| (*base, *mark)).eq(found), "from {from} of {part} on");
        }
    }

    /// All positions that count now.
    fn places(&self, w: &mut World, stable: bool) -> Option<Places> {
        let found = places_in(&ask(w, &places(stable), 7)?);
        found.0.values().for_each(|n| self.may_count(*n));
        Some(found)
    }

    /// Looks at everything twice: a transaction of which something was there at first is there as a whole after that, except where an older one
    /// that is open holds it back.
    fn check(&self, w: &mut World) -> Option<Seen> {
        let (first, early) = (self.all(w, true)?.0, self.places(w, false)?.0);
        let (second, held) = self.all(w, true)?;
        let late = self.places(w, false)?.0;
        let numbers: BTreeSet<Mark> = second.values().copied().collect();
        assert_eq!(numbers.len(), second.len(), "a batch is there twice");
        second.iter().for_each(|((_, offset), mark)| self.may_be_seen(*mark, *offset));
        let deals = early.values().map(|n| self.stored[*n].deal as u64);
        let seen: BTreeSet<u64> = first.values().map(|m| m.0).chain(deals).filter(|deal| *deal > 0).collect();
        for (n, s) in self.stored.iter().enumerate().filter(|(_, s)| s.heard.is_some()) {
            let counts = if s.deal == 0 {
                !s.lost
            } else {
                self.deals[s.deal].commit == Commit::Yes || seen.contains(&(s.deal as u64))
            };
            let now = late.get(&s.part);
            let fits = !counts || now.is_some_and(|now| self.follows(*now, n));
            assert!(fits, "position {n} of {} in {} counts, but it is {now:?}", s.deal, s.part);
        }
        for (i, deal) in (0..).zip(&self.deals) {
            if deal.commit == Commit::Yes || seen.contains(&i) {
                for (part, number) in &deal.batches {
                    let there = held.contains(part) || numbers.contains(&(i, *number));
                    assert!(there, "batch {number} of {i} in {part} is missing, {:?}", deal.commit);
                }
            }
        }
        Some(second)
    }

    /// Everybody finishes what they are at, and every transaction gets its end.
    fn settle(&mut self, w: &mut World) {
        w.model.go_on();
        self.restart(w, true);
        for _ in 0..200 {
            while w.turn() {}
            self.hear(w);
            // Together that is longer than any transaction may take.
            w.pass(400);
        }
        assert!(self.tellers.iter().all(|t| t.asked.is_none()) && self.plain.is_empty(), "no answer: {}", w.state());
        let (every, held) = self.all(w, false).unwrap();
        assert!(held.is_empty(), "a transaction is open for ever in {held:?}");
        let open = self.places(w, true).unwrap().1;
        assert!(open.is_empty() && self.plain_places.is_empty(), "nobody decides about positions in {open:?}");
        let ongoing = ListTransactionsRequest { state_filters: vec!["Ongoing"], ..tools::everything() };
        assert_eq!(tools::list(w, &ongoing).unwrap(), Vec::new());
        let all = (0..PARTS).flat_map(|part| tools::producers(w, part).unwrap());
        assert!(all.into_iter().all(|p| p.current_txn_start_offset == -1), "a tool sees a transaction that is over");
        let seen = self.check(w).unwrap();
        assert!(seen.iter().all(|(place, mark)| every.get(place) == Some(mark)), "readers see different batches");
        self.look_inside(w, &seen);
        // Whoever has read all the time has missed nothing.
        for i in 0..self.readers.len() {
            for part in 0..PARTS {
                let from = self.readers[i].next[part as usize];
                let mut at = from;
                loop {
                    let (all, next, stable, _) = batches(&ask(w, &fetch(part, at, true, 1 << 20, 0), 11).unwrap(), at);
                    self.readers[i].seen.extend(all.into_iter().map(|(offset, mark)| ((part, offset), mark)));
                    at = next;
                    if at >= stable {
                        break;
                    }
                }
            }
            assert!(self.readers[i].seen == seen, "somebody who read on has seen something else");
        }
    }

    /// Everybody can go on, and somebody who waits hears of a commit at once, and of nothing before.
    fn go_on(&mut self, w: &mut World) {
        for n in 0..self.tellers.len() {
            self.forget(n);
            let done = |s: &mut Story, w: &mut World| {
                for _ in 0..10_000 {
                    s.hear(w);
                    if s.tellers[n].asked.is_none() {
                        return;
                    }
                    if !w.turn() {
                        w.pass(1);
                    }
                }
                panic!("teller {n} gets no answer: {}", w.state());
            };
            self.begin(w, n);
            done(self, w);
            let (commits, began, segments) = (self.commits, w.now.wall, w.made());
            // The first time an older one only adds the partition.
            while self.deals[self.tellers[n].deal].batches.is_empty() || self.tellers[n].deal == 0 {
                self.send(w, n);
                done(self, w);
            }
            let deal = self.tellers[n].deal;
            assert!(self.tellers[n].asked.is_none());
            let (place, old) = (n as i32 % PARTS, self.places(w, true).unwrap().0);
            while self.stored.last().is_none_or(|s| s.deal != deal) {
                self.store(w, n, place);
                done(self, w);
            }
            let ours = self.stored.len() - 1;
            assert_eq!(self.places(w, false).unwrap(), (old.clone(), BTreeSet::new()), "it counts already");
            let (found, open) = self.places(w, true).unwrap();
            assert!(open.into_iter().eq([place]) && !found.contains_key(&place), "nobody hears that it is open");
            let part = self.deals[deal].batches[0].0;
            let (_, _, stable, high) = batches(&ask(w, &fetch(part, 0, true, 1, 0), 11).unwrap(), 0);
            assert!(stable < high, "nobody has decided yet");
            let (id, last) = (self.tellers[n].id.unwrap(), self.tellers[n].next[part as usize] - 1);
            let shown = tools::describe(w, &[NAMES[n % NAMES.len()]]).unwrap().remove(0);
            assert_eq!((shown.error, &*shown.state, shown.id), (0, "Ongoing", id));
            assert!(shown.parts.contains(&part), "{part} is not in {:?}", shown.parts);
            assert!((began..=w.now.wall).contains(&shown.began), "{} is not when it began", shown.began);
            let all = tools::producers(w, part).unwrap();
            let me = all.iter().find(|p| p.producer_id == id.0).expect("nobody writes here");
            assert_eq!((me.producer_epoch, me.last_sequence, me.current_txn_start_offset), (id.1 as i32, last, stable));
            let waiting = w.send(&fetch(part, stable, true, 1 << 20, 400), 11);
            self.waits = Some(waiting);
            // Until it really waits.
            while w.turn() {}
            w.pass(1);
            while w.turn() {}
            assert!(w.answers.iter().all(|a| a.0 != waiting), "somebody hears of a transaction that is open");
            let since = w.now.steady;
            let commit = n % 2 == 0 || self.tellers.len() < 4;
            self.end(w, n, commit);
            done(self, w);
            assert_eq!(self.commits, commits + commit as u64);
            let shown = tools::describe(w, &[NAMES[n % NAMES.len()]]).unwrap().remove(0);
            let state = if commit { "CompleteCommit" } else { "CompleteAbort" };
            assert_eq!((&*shown.state, shown.id, shown.parts.len()), (state, self.tellers[n].id.unwrap(), 0));
            let (found, open) = self.places(w, true).unwrap();
            let now = if commit { Some(&ours) } else { old.get(&place) };
            assert!(open.is_empty() && found.get(&place) == now, "{found:?} counts after the end");
            let bytes = w.hear(waiting);
            let (all, ..) = batches(&bytes, stable);
            assert_eq!(all.len(), commit as usize);
            // Nobody knows what counts in a segment without a look at it, so there it does wake them.
            let quick = w.now.steady - since < 300;
            assert!(quick == commit || quick && w.made() > segments, "a commit wakes those who wait, an abort nobody");
        }
    }
}

pub fn run(seed: u64) -> [u64; 9] {
    let mut w = World::new(seed).without_most();
    let mut s = Story::new(&mut w);
    w.start(true);
    s.create(&mut w);
    let steps = [300, 1500, 4000][w.random.below(3) as usize];
    for _ in 0..steps {
        match w.random.below(100) {
            0..50 => drop(w.turn()),
            50..80 => {
                s.act(&mut w);
                if w.runs() && w.random.below(30) == 0 {
                    s.cut_off(&mut w);
                }
            }
            80 if w.random.below(2) == 0 && w.runs() => drop(s.free(&mut w)),
            80..88 => s.read_on(&mut w),
            88..96 => {
                let time = w.random.below(4) as i64;
                w.pass(time);
            }
            96 => {
                let time = w.random.below(3000) as i64;
                w.pass(time);
            }
            97 if w.random.below(4) == 0 => w.end_soon(),
            98 if w.random.below(4) == 0 => w.end(),
            99 if w.random.below(8) == 0 && w.runs() => drop(s.check(&mut w)),
            _ => {}
        }
        if w.runs() {
            s.hear(&mut w);
        }
        s.restart(&mut w, false);
    }
    s.settle(&mut w);
    s.go_on(&mut w);
    // And what the next start finds.
    w.end();
    s.restart(&mut w, true);
    s.settle(&mut w);
    [w.starts, w.crashes, s.batches, s.commits, s.aborts, s.refused, s.fetched, s.stored.len() as u64, s.freed]
}

/// A full disk leaves the first record of the next run waiting. If the power goes out then,
/// a producer from the run that confirmed before flushing must still be unable to commit.
#[test]
fn a_second_crash_before_the_first_record_keeps_the_old_producer_fenced() {
    use crate::files::End;

    let mut w = World::new(1).without_most();
    w.same = true;
    w.change(false);
    w.start(true);
    Story::new(&mut w).create(&mut w).unwrap();
    let name = NAMES[0];
    let init = InitProducerIdRequest {
        transactional_id: Some(name),
        transaction_timeout_ms: 60_000,
        producer_id: -1,
        producer_epoch: -1,
        ..Default::default()
    };
    let r = read::<InitProducerIdResponse>(&w.ask(&init, 4), 4);
    assert_eq!(r.error_code, 0);
    let (producer_id, producer_epoch) = (r.producer_id, r.producer_epoch);
    let bytes = build(&mut w, (1, 1), Some(((producer_id, producer_epoch), 0)));
    let reply = w.ask(&produce(Some(name), 0, &bytes), 12);
    assert_eq!(read::<ProduceResponse>(&reply, 12).responses[0].partition_responses[0].error_code, 0);
    w.end_with(End::Kill);

    w.change(true);
    w.model.set_full(true);
    w.start(true);
    assert!(w.disk().doubt());
    w.end_with(End::Power);

    w.model.set_full(false);
    w.start(true);
    let end = EndTxnRequest { transactional_id: name, producer_id, producer_epoch, committed: true };
    assert_eq!(read::<EndTxnResponse>(&w.ask(&end, 5), 5).error_code, 90);
    let visible = |w: &mut World, committed| batches(&w.ask(&fetch(0, 0, committed, 1 << 20, 0), 11), 0).0;
    assert_eq!(visible(&mut w, false), [(0, (1, 1))]);
    assert!(visible(&mut w, true).is_empty());
}

/// Two transactions and somebody without one store the same position, in every order, with a start of the server while both are open.
#[test]
fn the_last_position_counts_whoever_decides_first() {
    let mut w = World::new(2).without_most();
    w.same = true;
    w.change(true);
    w.start(true);
    let mut s = Story::new(&mut w);
    s.create(&mut w).unwrap();
    let error = |bytes: &[u8]| read::<TxnOffsetCommitResponse<'_>>(bytes, 5).topics[0].partitions[0].error_code;
    let start = |w: &mut World, name| {
        let init = InitProducerIdRequest {
            transactional_id: Some(name),
            transaction_timeout_ms: 600_000,
            producer_id: -1,
            producer_epoch: -1,
            ..Default::default()
        };
        let r = read::<InitProducerIdResponse>(&w.ask(&init, 4), 4);
        assert_eq!(r.error_code, 0);
        (r.producer_id, r.producer_epoch)
    };
    let mut ids = [NAMES[0], NAMES[1]].map(|name| start(&mut w, name));

    // Clients that do not add the group by themselves have to say it before, and only then the position is taken.
    for (version, code) in [(3, 48), (4, 120)] {
        let bytes = w.ask(&store(NAMES[0], ids[0], s.topic, 0, 1), version);
        let r: TxnOffsetCommitResponse<'_> = read(&bytes, version);
        assert_eq!(r.topics[0].partitions[0].error_code, code);
    }

    // The number of the position that counts, and of the last one that was stored.
    let (mut counts, mut last) = (None, 0);
    for case in 0..72 {
        let (first, commits, between, again) =
            (case % 2, [case / 2 % 2 == 0, case / 4 % 2 == 0], case / 8 % 3, case / 24);
        let mut open = [None; 2];
        let check = |w: &mut World, counts: Option<usize>, open: &[Option<usize>; 2]| {
            let undecided = open.iter().any(|n| *n > counts);
            let mut now = |stable| places_in(&w.ask(&places(stable), 7));
            let (all, stable) = (now(false), now(true));
            assert_eq!(all, (counts.map(|n| (0, n)).into_iter().collect(), BTreeSet::new()), "case {case}");
            assert_eq!(stable.1.contains(&0), undecided, "case {case}, {open:?} after {counts:?}");
            assert_eq!(stable.0.get(&0).copied(), counts.filter(|_| !undecided), "case {case}");
        };
        for i in 0..2 {
            last += 1;
            assert_eq!(error(&w.ask(&store(NAMES[i], ids[i], s.topic, 0, last), 5)), 0);
            open[i] = Some(last);
            check(&mut w, counts, &open);
            if between == i + 1 {
                last += 1;
                let r = w.ask(&plain(0, last), 7);
                assert_eq!(read::<OffsetCommitResponse<'_>>(&r, 7).topics[0].partitions[0].error_code, 0);
                counts = Some(last);
                check(&mut w, counts, &open);
            }
        }
        if again > 0 {
            // From the journal alone, and from a snapshot.
            let end = w.segments() + 2;
            while again == 2 && w.segments() < end {
                let bytes = build(&mut w, (0, last as u64), None);
                w.ask(&produce(None, 1, &bytes), 12);
            }
            w.end_with(crate::files::End::Kill);
            w.start(true);
            check(&mut w, counts, &open);
        }
        for i in [first, 1 - first] {
            let (producer_id, producer_epoch) = ids[i];
            let end = EndTxnRequest { transactional_id: NAMES[i], producer_id, producer_epoch, committed: commits[i] };
            let r: EndTxnResponse = read(&w.ask(&end, 5), 5);
            assert_eq!(r.error_code, 0);
            ids[i] = (r.producer_id, r.producer_epoch);
            let mine = open[i].take();
            if commits[i] {
                counts = counts.max(mine);
            }
            check(&mut w, counts, &open);
        }
    }

    // With the group everything goes that a transaction had for it, and its end brings nothing back.
    assert_eq!(error(&w.ask(&store(NAMES[0], ids[0], s.topic, 0, 1000), 5)), 0);
    let delete = DeleteGroupsRequest { groups_names: vec![GROUP] };
    assert_eq!(read::<DeleteGroupsResponse<'_>>(&w.ask(&delete, 2), 2).results[0].error_code, 0);
    let (producer_id, producer_epoch) = ids[0];
    let end = EndTxnRequest { transactional_id: NAMES[0], producer_id, producer_epoch, committed: true };
    assert_eq!(read::<EndTxnResponse>(&w.ask(&end, 5), 5).error_code, 0);
    assert_eq!(places_in(&w.ask(&places(true), 7)), Default::default());
}
