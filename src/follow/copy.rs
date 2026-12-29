//! Copies the partitions that one server of the source leads: at most one fetch is on its way while what the one before has brought is stored.
use super::{
    Following,
    cut::{cut, empty},
    link::{Link, wrong},
    *,
};
use crate::protocol::{
    batch::{self, Batch},
    messages::*,
    wire::Records,
};
use std::{
    borrow::Cow,
    collections::HashMap,
    io,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering::*},
        mpsc::{Receiver, Sender},
    },
    time::{SystemTime, UNIX_EPOCH},
};

/// The most that one fetch brings, unless a single batch is larger.
const MOST: i32 = 8 << 20;
/// The most batches in one request to the server here.
const BATCHES: usize = 10_000;
/// How many batches without records it goes back over to find one that can be compared.
const BACK: usize = 1000;

pub struct Part {
    pub topic: String,
    pub index: i32,
    pub id: Uuid,
    pub source: Option<Arc<str>>,
    saved: i64,
    /// Where the next batch has to begin here, and from where on the source is asked.
    next: i64,
    from: i64,
    asked: i64,
    /// Where the source begins.
    start: i64,
    /// Nobody has looked yet where it goes on, or that has changed.
    new: bool,
    /// The source has just said that what comes next is not there any more.
    deleted: bool,
    /// Nothing is here yet.
    first: bool,
    over: bool,
    behind: bool,
    /// Up to where it is here, for those who ask.
    copied: Arc<AtomicI64>,
}

impl Part {
    pub fn new(topic: String, index: i32, copied: Arc<AtomicI64>) -> Part {
        let (new, deleted, first, over, behind) = (true, false, false, false, true);
        Part {
            topic,
            index,
            id: Uuid::ZERO,
            source: None,
            saved: 0,
            next: 0,
            from: 0,
            asked: -1,
            start: 0,
            new,
            deleted,
            first,
            over,
            behind,
            copied,
        }
    }

    /// Up to where it is here, -1 if nobody has looked yet.
    pub fn copied(&self) -> i64 {
        self.copied.load(Relaxed)
    }

    fn go_on(&mut self, end: i64) {
        self.first = end == 0;
        self.next = if self.first { self.start } else { end };
        self.from = self.next.max(self.start);
    }
}

struct Copy<'a> {
    all: &'a Following,
    here: Link,
    there: Link,
    /// Partitions that are to be copied as well, and where to say that one cannot be read here.
    inbox: Receiver<Vec<Part>>,
    news: &'a Sender<News>,
    parts: Vec<Part>,
    /// In which order the source is asked. Who got something goes to the end: only the first one is sure to get a batch of any size.
    order: Vec<usize>,
    find: HashMap<String, HashMap<i32, usize>>,
    ids: HashMap<Uuid, usize>,
    fetch: i16,
}

/// Copies the partitions that come in, until the round is over or none of them is left.
pub fn run(all: &Following, address: &str, inbox: Receiver<Vec<Part>>, news: &Sender<News>) -> io::Result<()> {
    let (here, there) = (Link::home(&all.here, &all.word)?, Link::new(address)?);
    let mut c = Copy {
        all,
        here,
        there,
        inbox,
        news,
        order: vec![],
        parts: vec![],
        find: HashMap::new(),
        ids: HashMap::new(),
        fetch: FETCH,
    };
    let mut buf = Vec::new();
    c.begin()?;
    c.ask()?;
    while !all.again.load(Relaxed) && !c.order.is_empty() {
        c.turn(&mut buf)?;
    }
    Ok(())
}

/// The offsets at a time (-1: the end, -2: the start) of the partitions, each as its error if it has one. With an isolation level of 1 the end is
/// before the first open transaction.
pub fn offsets(link: &mut Link, parts: &[&Part], time: i64, isolation_level: i8) -> io::Result<Vec<Result<i64, i16>>> {
    use list_offsets_request::*;
    let partition =
        |p: &&Part| ListOffsetsPartition { partition_index: p.index, current_leader_epoch: -1, timestamp: time };
    let topics = parts.chunk_by(|a, b| a.topic == b.topic);
    let topics =
        topics.map(|t| ListOffsetsTopic { name: &t[0].topic, partitions: t.iter().map(partition).collect() }).collect();
    link.say(&ListOffsetsRequest { replica_id: -1, isolation_level, topics, ..Default::default() }, OFFSETS)?;
    let mut buf = Vec::new();
    let r: ListOffsetsResponse<'_> = link.hear(&mut buf, OFFSETS)?;
    let mut found = HashMap::new();
    for t in &r.topics {
        found.extend(t.partitions.iter().map(|p| ((t.name, p.partition_index), p)));
    }
    let of = |p: &&Part| match found.get(&(p.topic.as_str(), p.index)) {
        Some(o) if o.error_code == 0 && o.offset >= 0 => Ok(o.offset),
        o => Err(o.map_or(-1, |o| o.error_code)),
    };
    Ok(parts.iter().map(of).collect())
}

/// Check a name-based answer before using it for a topic with a known identity.
pub(super) fn verify<'a>(link: &mut Link, parts: impl Iterator<Item = &'a Part>) -> io::Result<()> {
    use metadata_request::MetadataRequestTopic;
    let mut expected = HashMap::new();
    for p in parts {
        if let Some(source) = &p.source {
            expected.insert(p.topic.as_str(), source);
        }
    }
    if expected.is_empty() {
        return Ok(());
    }
    let topics = expected.keys().map(|&name| MetadataRequestTopic { name: Some(name), ..Default::default() }).collect();
    let ask = MetadataRequest { topics: Some(topics), allow_auto_topic_creation: false, ..Default::default() };
    link.say(&ask, WITH_IDS)?;
    let mut buf = Vec::new();
    let r: MetadataResponse<'_> = link.hear(&mut buf, WITH_IDS)?;
    for t in &r.topics {
        if let Some(id) = t.name.and_then(|name| expected.remove(name))
            && (t.error_code != 0 || origin(r.cluster_id, t.topic_id).as_ref() != Some(id))
        {
            return Err(wrong("a source topic changed while it was being copied"));
        }
    }
    if !expected.is_empty() {
        return Err(wrong("the source did not confirm the identity of every topic"));
    }
    Ok(())
}

/// The batch that holds an offset, or the first one after it. None if there is none any more.
pub fn batch_at(link: &mut Link, p: &Part, offset: i64) -> io::Result<Option<Batch>> {
    read_at(link, p, offset, FETCH)
}

fn read_at(link: &mut Link, p: &Part, offset: i64, version: i16) -> io::Result<Option<Batch>> {
    link.say(&question([(p, offset, 1)].into_iter(), 1, 0), version)?;
    let mut buf = Vec::new();
    let r: FetchResponse<'_> = link.hear(&mut buf, version)?;
    if version == FETCH_BY_ID && r.responses.first().is_none_or(|t| t.topic_id != p.id) {
        return Err(wrong("the source answered for a different topic"));
    }
    match r.responses.first().and_then(|t| t.partitions.first()).map(|p| (p.error_code, &p.records)) {
        Some((0, Records::Here(b))) => {
            Ok(batch::split(b).map(|b| b.0).find(|b| b.count > 0 && b.base.saturating_add(b.count as i64) > offset))
        }
        Some((0 | 1, _)) => Ok(None),
        other => Err(wrong(format!(
            "{} {} cannot be read (error {})",
            p.topic,
            p.index,
            other.map_or(r.error_code, |o| o.0)
        ))),
    }
}

fn question<'a>(parts: impl Iterator<Item = (&'a Part, i64, i32)>, most: i32, isolation_level: i8) -> FetchRequest<'a> {
    use fetch_request::*;
    let mut topics: Vec<FetchTopic<'_>> = Vec::new();
    for (p, fetch_offset, partition_max_bytes) in parts {
        if topics.last().is_none_or(|t| t.topic != p.topic) {
            topics.push(FetchTopic { topic: &p.topic, topic_id: p.id, ..Default::default() });
        }
        let one = FetchPartition {
            partition: p.index,
            current_leader_epoch: -1,
            fetch_offset,
            log_start_offset: -1,
            partition_max_bytes,
            ..Default::default()
        };
        topics.last_mut().unwrap().partitions.push(one);
    }
    FetchRequest {
        replica_id: -1,
        max_wait_ms: 500,
        min_bytes: 1,
        max_bytes: most,
        isolation_level,
        session_epoch: -1,
        topics,
        ..Default::default()
    }
}

impl Copy<'_> {
    /// Takes in what has come, and looks where new partitions go on: from what is here, if that is a copy of what the source has.
    fn begin(&mut self) -> io::Result<()> {
        for p in self.inbox.try_iter().flatten() {
            if p.id != Uuid::ZERO {
                self.ids.insert(p.id, self.parts.len());
            }
            self.find.entry(p.topic.clone()).or_default().insert(p.index, self.parts.len());
            self.order.push(self.parts.len());
            self.parts.push(p);
        }
        let mut new: Vec<usize> =
            (0..self.parts.len()).filter(|i| self.parts[*i].new && !self.parts[*i].over).collect();
        if new.is_empty() {
            return Ok(());
        }
        new.sort_by_key(|i| (&self.parts[*i].topic, self.parts[*i].index));
        let parts: Vec<&Part> = new.iter().map(|i| &self.parts[*i]).collect();
        let [start, end] = [-2, -1].map(|time| offsets(&mut self.there, &parts, time, 1));
        let [mine, from] = [-1, -2].map(|time| offsets(&mut self.here, &parts, time, 1));
        let (start, end, mine, from) = (start?, end?, mine?, from?);

        // ListOffsets uses names even on a new broker. Before a deletion here, verify that the
        // reported start still belongs to this topic, not a replacement under the same name.
        let trimming = parts
            .iter()
            .zip(&start)
            .zip(&from)
            .filter_map(|((&p, start), from)| matches!((start, from), (Ok(s), Ok(f)) if f < s).then_some(p));
        verify(&mut self.there, trimming)?;

        // A restart after retention can affect every partition at once. Read the confirmations in batches.
        let expired: Vec<_> = new
            .iter()
            .copied()
            .zip(start.iter().copied().zip(mine.iter().copied().zip(from.iter().copied())))
            .filter_map(|(i, row)| {
                let (Ok(start), (Ok(end), Ok(from))) = row else { return None };
                let p = &self.parts[i];
                (p.source.is_some() && from < end && end <= start && p.copied() != end).then_some(i)
            })
            .collect();
        self.read_saved(&expired)?;
        let all = start.into_iter().zip(end).zip(mine.into_iter().zip(from));
        for (i, one) in new.into_iter().zip(all) {
            let (start, end, mine, from) = match one {
                ((Ok(start), Ok(end)), (Ok(mine), Ok(from))) => (start, end, mine, from),
                (_, (Err(3), _)) => {
                    self.end(i, "the topic was deleted here");
                    continue;
                }
                ((Err(e), _) | (_, Err(e)), _) | (_, (Err(e), _) | (_, Err(e))) => {
                    self.lose(i, &format!("cannot be read (error {e})"));
                    continue;
                }
            };
            self.parts[i].new = false;
            self.parts[i].start = start;
            self.parts[i].go_on(mine);
            // Remove the tentative end so a failed comparison cannot authorize a later retry.
            let confirmed = self.parts[i].copied.swap(-1, AcqRel);
            if mine > end {
                self.end(i, "there is more in it here than in the source");
            } else if mine > 0 && mine != confirmed && !self.is_copy(i, from, mine)? {
                self.end(i, "what is in it here did not come from this source");
            } else if mine < start && start == end {
                // All its records are deleted. The next one gets the same offset here, and the positions of groups stay valid.
                let time = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |t| t.as_millis() as i64);
                let base = if mine == 0 { start - 1 } else { mine };
                let count = (start - base).min(i32::MAX as i64) as i32;
                self.send(&[(i, &empty(base, count, time))])?;
                self.parts[i].go_on(base + count as i64);
                self.parts[i].new = self.parts[i].next < start;
            } else {
                if from < start && mine >= start {
                    self.trim(i)?;
                }
                self.parts[i].copied.store(mine, Release);
            }
        }
        Ok(())
    }

    fn read_saved(&mut self, expired: &[usize]) -> io::Result<()> {
        for batch in expired.chunks(1000) {
            let topics = batch
                .chunk_by(|&a, &b| self.parts[a].topic == self.parts[b].topic)
                .map(|indices| offset_fetch_request::OffsetFetchRequestTopic {
                    name: &self.parts[indices[0]].topic,
                    partition_indexes: indices.iter().map(|&i| self.parts[i].index).collect(),
                })
                .collect();
            let request = OffsetFetchRequest { group_id: &self.all.word, topics: Some(topics), ..Default::default() };
            self.here.say(&request, 7)?;
            let mut buf = Vec::new();
            let reply: OffsetFetchResponse<'_> = self.here.hear(&mut buf, 7)?;
            let mut rows = reply.topics.iter().flat_map(|t| t.partitions.iter().map(move |p| (t.name, p)));
            for &i in batch {
                let p = &mut self.parts[i];
                let Some((topic, saved)) = rows.next() else { return Err(wrong("missing position of the copy")) };
                if reply.error_code != 0
                    || saved.error_code != 0
                    || topic != p.topic
                    || saved.partition_index != p.index
                {
                    return Err(wrong("cannot read the positions of the copy"));
                }
                p.saved = if saved.metadata == p.source.as_deref() { saved.committed_offset } else { 0 };
            }
        }
        Ok(())
    }

    fn is_copy(&mut self, i: usize, start: i64, end: i64) -> io::Result<bool> {
        let (p, mut at) = (&self.parts[i], end - 1);
        if end <= p.start && start < end {
            return Ok(p.saved == end);
        }
        let mut doubt = false;
        for _ in 0..BACK {
            let Some(b) = batch_at(&mut self.here, p, at)? else { break };
            if b.records > 0 {
                // Without any overlap, trimming could erase data that came from somewhere else.
                if b.end() <= p.start {
                    return Ok(false);
                }
                let version = if p.id == Uuid::ZERO { FETCH } else { FETCH_BY_ID };
                let Some(s) = read_at(&mut self.there, p, b.base.max(p.start), version)?.filter(|s| s.base <= b.base)
                else {
                    return Ok(false);
                };
                if (s.base, s.count, s.crc) == (b.base, b.count, b.crc) {
                    return Ok(true);
                }
                let who = |b: &Batch| (b.base, b.count, b.producer, b.epoch, b.sequence);
                if who(&s) != who(&b) || s.records >= b.records {
                    return Ok(false);
                }
                // The source has compacted it since then. The number of its producer proves that, without one an older batch has to.
                if b.producer >= 0 {
                    return Ok(true);
                }
                doubt = true;
            }
            if b.base <= start {
                break;
            }
            at = b.base - 1;
        }
        Ok(!doubt)
    }

    /// A source can begin in the middle of a batch. What it has deleted does not come back here.
    fn trim(&mut self, i: usize) -> io::Result<()> {
        use delete_records_request::*;
        let p = &self.parts[i];
        let partitions = vec![DeleteRecordsPartition { partition_index: p.index, offset: p.start }];
        let topics = vec![DeleteRecordsTopic { name: &p.topic, partitions }];
        self.here.say(&DeleteRecordsRequest { topics, timeout_ms: 10_000 }, 1)?;
        let mut buf = Vec::new();
        let answer: DeleteRecordsResponse<'_> = self.here.hear(&mut buf, 1)?;
        let result = answer.topics.first().and_then(|t| t.partitions.first());
        if result.is_none_or(|r| r.error_code != 0 || r.low_watermark < p.start) {
            return Err(wrong(format!("{} {} cannot be trimmed to {}", p.topic, p.index, p.start)));
        }
        Ok(())
    }

    /// This partition is not copied any further.
    fn end(&mut self, i: usize, why: &str) {
        let p = &mut self.parts[i];
        self.all.leave_out(p, why);
        self.all.hold(p, None);
        p.over = true;
        self.all.caught_up(p);
    }

    /// Perhaps somebody else leads it now. The others go on.
    fn lose(&mut self, i: usize, why: &str) {
        let p = &mut self.parts[i];
        self.all.hold(p, None);
        p.over = true;
        self.news.send(News::Lost(p.topic.clone(), p.index, wrong(format!("{} {} {why}", p.topic, p.index)))).ok();
    }

    fn ask(&mut self) -> io::Result<()> {
        self.order.retain(|i| !self.parts[*i].over);
        self.order.iter().for_each(|i| self.parts[*i].asked = self.parts[*i].from);
        let each = (MOST / self.order.len().max(1) as i32).max(1 << 20);
        let parts = self.order.iter().map(|i| (&self.parts[*i], self.parts[*i].from, each));
        self.fetch = if self.ids.len() == self.find.len() { FETCH_BY_ID } else { FETCH };
        self.there.say(&question(parts, MOST, 1), self.fetch)
    }

    /// Hears one fetch, asks for the next one, and stores what the first has brought.
    fn turn(&mut self, buf: &mut Vec<u8>) -> io::Result<()> {
        let r: FetchResponse<'_> = self.there.hear(buf, self.fetch)?;
        if r.error_code != 0 {
            return Err(wrong(format!("a fetch fails with error {}", r.error_code)));
        }
        let answers = r.responses.iter().flat_map(|t| t.partitions.iter().map(move |p| (t, p)));
        let quiet = answers.clone().all(|(_, p)| matches!(p.records, Records::Null | Records::Here([])));
        let (mut ready, mut there) = (Vec::new(), Vec::new());
        for (t, a) in answers {
            let topic = if self.fetch == FETCH_BY_ID {
                let Some(&i) = self.ids.get(&t.topic_id) else {
                    return Err(wrong("the source answered for a different topic"));
                };
                self.parts[i].topic.as_str()
            } else {
                t.topic
            };
            let Some(&i) = self.find.get(topic).and_then(|t| t.get(&a.partition_index)) else { continue };
            let p = &mut self.parts[i];
            if p.over || p.new || p.asked != p.from {
                continue;
            }
            match a.error_code {
                0 => {}
                // It has deleted what comes next here. Where does it begin now?
                1 if !p.deleted => {
                    (p.new, p.deleted) = (true, true);
                    continue;
                }
                29 => {
                    self.end(i, "reading it is not allowed");
                    continue;
                }
                e => {
                    self.lose(i, &format!("cannot be read (error {e})"));
                    continue;
                }
            }
            p.deleted = false;
            // An answer without records says that nothing visible is left before the open transaction. Redpanda has offsets there that it does not show.
            let from = if quiet { a.last_stable_offset } else { p.from };
            self.all.hold(p, open::undecided(a.last_stable_offset, a.high_watermark, from));
            // A reader at the end still gets successful fetches when the source deletes a prefix.
            if a.log_start_offset > p.start {
                p.new = true;
                continue;
            }
            let Records::Here(bytes) = a.records else { continue };
            let aborted: Vec<_> =
                a.aborted_transactions.iter().flatten().map(|t| (t.producer_id, t.first_offset)).collect();
            match cut(bytes, &mut p.next, p.first, &aborted) {
                Ok(batches) if batches.is_empty() => {}
                Ok(batches) => {
                    p.from = p.next;
                    ready.push((i, batches));
                    self.order.retain(|o| *o != i);
                    self.order.push(i);
                }
                Err(why) => self.end(i, why),
            }
            if self.parts[i].behind && (quiet || self.parts[i].from >= a.last_stable_offset) {
                there.push(i);
            }
        }
        if self.fetch == FETCH {
            verify(&mut self.there, ready.iter().map(|(i, _)| &self.parts[*i]))?;
        }
        self.begin()?;
        self.ask()?;
        self.store(ready)?;
        // Save before reporting that the copy is ready. Once caught up, coalesce progress while the source is busy.
        if quiet || !there.is_empty() {
            save(&mut self.here, &self.all.word, &mut self.parts)?;
        }
        for i in there {
            if std::mem::take(&mut self.parts[i].behind) {
                self.all.caught_up(&self.parts[i]);
            }
        }
        Ok(())
    }

    fn store(&mut self, ready: Vec<(usize, Vec<Cow<'_, [u8]>>)>) -> io::Result<()> {
        // The first batch of a partition goes alone: a later one that arrives before it would become the beginning.
        let (mut begin, mut rest) = (Vec::new(), Vec::new());
        for (i, batches) in &ready {
            for (n, b) in batches.iter().enumerate() {
                if n == 0 && self.parts[*i].first { begin.push((*i, &b[..])) } else { rest.push((*i, &b[..])) }
            }
        }
        self.send(&begin)?;
        for (i, _) in begin {
            self.parts[i].first = false;
        }
        loop {
            rest.retain(|(i, _)| !self.parts[*i].over);
            if rest.is_empty() {
                return Ok(());
            }
            let (mut size, mut fit) = (0, 0);
            while fit < rest.len().min(BATCHES) && size < MOST as usize {
                size += rest[fit].1.len();
                fit += 1;
            }
            let after = rest.split_off(fit);
            self.send(&std::mem::replace(&mut rest, after))?;
        }
    }

    fn send(&mut self, batches: &[(usize, &[u8])]) -> io::Result<()> {
        use produce_request::*;
        if batches.is_empty() {
            return Ok(());
        }
        let mut topic_data: Vec<TopicProduceData<'_>> = Vec::new();
        for (i, b) in batches {
            let p = &self.parts[*i];
            if topic_data.last().is_none_or(|t| t.name != p.topic) {
                topic_data.push(TopicProduceData { name: &p.topic, ..Default::default() });
            }
            let one = PartitionProduceData { index: p.index, records: Records::Here(b) };
            topic_data.last_mut().unwrap().partition_data.push(one);
        }
        let transactional_id = Some(self.all.word.as_str());
        self.here.say(&ProduceRequest { transactional_id, acks: -1, timeout_ms: 30_000, topic_data }, PRODUCE)?;
        let mut buf = Vec::new();
        let r: ProduceResponse<'_> = self.here.hear(&mut buf, PRODUCE)?;
        let results: Vec<_> = r
            .responses
            .iter()
            .flat_map(|t| &t.partition_responses)
            .map(|p| (p.error_code, p.log_start_offset))
            .collect();
        if results.len() != batches.len() {
            return Err(wrong("the server here has not answered for every batch"));
        }
        for ((i, b), (result, start)) in batches.iter().zip(results) {
            match result {
                0 => {
                    let b = Batch::read(b).ok_or_else(|| wrong("a batch that was stored cannot be read"))?;
                    // The first batch can overlap a deleted prefix or just stand for an empty partition.
                    // Do not report progress to groups until the local beginning is correct too.
                    let wanted = self.parts[*i].start;
                    if start < wanted && b.end() >= wanted && self.parts[*i].copied() < wanted {
                        self.trim(*i)?;
                    }
                    self.all.records.fetch_add(b.records as u64, Relaxed);
                    self.parts[*i].copied.fetch_max(b.base + b.count as i64, Release);
                }
                _ if self.parts[*i].over => {}
                // Somebody else was faster, or a part is missing: it is asked again where the copy ends.
                1 => self.lose(*i, "does not end here where the copy should"),
                2 | 87 => self.end(*i, "the source sends a batch that is damaged"),
                10 => self.end(*i, "a batch in it is larger than this server takes"),
                3 => self.end(*i, "the topic was deleted here"),
                e => return Err(wrong(format!("the server here cannot store it (error {e})"))),
            }
        }
        Ok(())
    }
}

/// Commit only confirmed ends. A client group can have any name, so these positions use the private connection.
pub(super) fn save(here: &mut Link, word: &str, parts: &mut [Part]) -> io::Result<()> {
    use offset_commit_request::*;
    let changed: Vec<_> = parts
        .iter()
        .enumerate()
        .filter_map(|(i, p)| {
            let end = p.copied();
            (!p.over && p.source.is_some() && end > p.saved).then_some((i, end))
        })
        .collect();
    for batch in changed.chunks(1000) {
        let topics = batch
            .chunk_by(|a, b| parts[a.0].topic == parts[b.0].topic)
            .map(|rows| {
                let partitions = rows
                    .iter()
                    .map(|&(i, end)| OffsetCommitRequestPartition {
                        partition_index: parts[i].index,
                        committed_offset: end,
                        committed_leader_epoch: -1,
                        committed_metadata: parts[i].source.as_deref(),
                    })
                    .collect();
                OffsetCommitRequestTopic { name: &parts[rows[0].0].topic, partitions, ..Default::default() }
            })
            .collect();
        here.say(
            &OffsetCommitRequest {
                group_id: "",
                member_id: word,
                generation_id_or_member_epoch: -1,
                topics,
                ..Default::default()
            },
            7,
        )?;
        let mut buf = Vec::new();
        let reply: OffsetCommitResponse<'_> = here.hear(&mut buf, 7)?;
        let mut replies = reply.topics.iter().flat_map(|t| &t.partitions);
        if replies.clone().count() != batch.len() || replies.any(|p| p.error_code != 0) {
            return Err(wrong("could not store the positions of the copy"));
        }
        for &(i, end) in batch {
            parts[i].saved = end;
        }
    }
    Ok(())
}
