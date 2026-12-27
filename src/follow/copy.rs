//! Copies the partitions that one server of the source leads: at most one fetch is on its way while what the one before has brought is stored.
use super::{
    Following,
    cut::cut,
    link::{Link, wrong},
    *,
};
use crate::protocol::{
    batch::{self, Batch},
    messages::*,
    wire::Records,
};
use std::{borrow::Cow, collections::HashMap, io, sync::atomic::Ordering::Relaxed};

/// The most that one fetch brings, unless a single batch is larger.
const MOST: i32 = 8 << 20;
/// The most batches in one request to the server here.
const BATCHES: usize = 10_000;
/// How many batches without records it goes back over to find one that can be compared.
const BACK: usize = 1000;

pub struct Part {
    pub topic: String,
    pub index: i32,
    /// Where the next batch has to begin here, and from where on the source is asked.
    next: i64,
    from: i64,
    asked: i64,
    /// Where the source begins.
    start: i64,
    /// Nothing is here yet.
    first: bool,
    over: bool,
    behind: bool,
}

impl Part {
    pub fn new(topic: String, index: i32) -> Part {
        Part { topic, index, next: 0, from: 0, asked: -1, start: 0, first: false, over: false, behind: true }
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
    parts: Vec<Part>,
    /// In which order the source is asked. Who got something goes to the end: only the first one is sure to get a batch of any size.
    order: Vec<usize>,
    find: HashMap<String, HashMap<i32, usize>>,
}

pub fn run(all: &Following, address: &str, parts: Vec<Part>) -> io::Result<()> {
    let mut find: HashMap<String, HashMap<i32, usize>> = HashMap::new();
    for (i, p) in parts.iter().enumerate() {
        find.entry(p.topic.clone()).or_default().insert(p.index, i);
    }
    let (here, there) = (Link::new(&all.here)?, Link::new(address)?);
    let mut c = Copy { all, here, there, order: (0..parts.len()).collect(), parts, find };
    c.begin()?;
    let mut buf = Vec::new();
    c.ask()?;
    while !all.again.load(Relaxed) {
        c.turn(&mut buf)?;
    }
    Ok(())
}

/// The offsets at a time (-1: the end, -2: the start) of the partitions, each as its error if it has one.
fn offsets(link: &mut Link, parts: &[Part], time: i64) -> io::Result<Vec<Result<i64, i16>>> {
    use list_offsets_request::*;
    let partition =
        |p: &Part| ListOffsetsPartition { partition_index: p.index, current_leader_epoch: -1, timestamp: time };
    let topics = parts.chunk_by(|a, b| a.topic == b.topic);
    let topics =
        topics.map(|t| ListOffsetsTopic { name: &t[0].topic, partitions: t.iter().map(partition).collect() }).collect();
    link.say(&ListOffsetsRequest { replica_id: -1, isolation_level: 1, topics, ..Default::default() }, OFFSETS)?;
    let mut buf = Vec::new();
    let r: ListOffsetsResponse<'_> = link.hear(&mut buf, OFFSETS)?;
    let mut found = HashMap::new();
    for t in &r.topics {
        found.extend(t.partitions.iter().map(|p| ((t.name, p.partition_index), p)));
    }
    let of = |p: &Part| match found.get(&(p.topic.as_str(), p.index)) {
        Some(o) if o.error_code == 0 && o.offset >= 0 => Ok(o.offset),
        o => Err(o.map_or(-1, |o| o.error_code)),
    };
    Ok(parts.iter().map(of).collect())
}

/// The batch that holds an offset, or the first one after it. None if there is none any more.
fn batch_at(link: &mut Link, p: &Part, offset: i64) -> io::Result<Option<Batch>> {
    link.say(&question([(p, offset, 1)].into_iter(), 1, 0), FETCH)?;
    let mut buf = Vec::new();
    let r: FetchResponse<'_> = link.hear(&mut buf, FETCH)?;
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
            topics.push(FetchTopic { topic: &p.topic, ..Default::default() });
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
    /// Goes on from what is here, if that is a copy of what the source has.
    fn begin(&mut self) -> io::Result<()> {
        let [start, end] = [-2, -1].map(|time| offsets(&mut self.there, &self.parts, time));
        let [mine, from] = [-1, -2].map(|time| offsets(&mut self.here, &self.parts, time));
        let all = start?.into_iter().zip(end?).zip(mine?.into_iter().zip(from?));
        for (i, one) in all.enumerate() {
            let ((Ok(start), Ok(end)), (Ok(mine), Ok(from))) = one else {
                return Err(wrong(format!("{} {} has no leader now", self.parts[i].topic, self.parts[i].index)));
            };
            self.parts[i].start = start;
            self.parts[i].go_on(mine);
            if self.all.is_left_out(&self.parts[i]) {
                self.end(i, None);
            } else if mine > end {
                self.end(i, Some("there is more in it here than in the source"));
            } else if mine > 0 && !self.is_copy(i, from, mine)? {
                self.end(i, Some("what is in it here did not come from this source"));
            } else if from < start && mine > start {
                self.trim(i)?;
            }
        }
        Ok(())
    }

    fn is_copy(&mut self, i: usize, start: i64, end: i64) -> io::Result<bool> {
        let (p, mut at) = (&self.parts[i], end - 1);
        if !self.all.is_new(p) {
            return Ok(true);
        }
        let mut doubt = false;
        for _ in 0..BACK {
            let Some(b) = batch_at(&mut self.here, p, at)? else { break };
            if b.records > 0 {
                // Deleted there since then: nothing speaks against it.
                let Some(s) = batch_at(&mut self.there, p, b.base)?.filter(|s| s.base <= b.base) else { break };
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
        if batch_at(&mut self.here, p, p.start)?.is_none_or(|b| b.base >= p.start) {
            return Ok(());
        }
        let partitions = vec![DeleteRecordsPartition { partition_index: p.index, offset: p.start }];
        let topics = vec![DeleteRecordsTopic { name: &p.topic, partitions }];
        self.here.say(&DeleteRecordsRequest { topics, timeout_ms: 10_000 }, 1)?;
        self.here.hear::<DeleteRecordsResponse<'_>>(&mut Vec::new(), 1).map(|_| ())
    }

    /// This partition is not copied any further.
    fn end(&mut self, i: usize, why: Option<&str>) {
        let p = &mut self.parts[i];
        if let Some(why) = why {
            self.all.leave_out(p, why);
        }
        p.over = true;
        if std::mem::take(&mut p.behind) {
            self.all.caught_up();
        }
    }

    fn ask(&mut self) -> io::Result<()> {
        self.order.retain(|i| !self.parts[*i].over);
        self.order.iter().for_each(|i| self.parts[*i].asked = self.parts[*i].from);
        let each = (MOST / self.order.len().max(1) as i32).max(1 << 20);
        let parts = self.order.iter().map(|i| (&self.parts[*i], self.parts[*i].from, each));
        self.there.say(&question(parts, MOST, 1), FETCH)
    }

    /// Hears one fetch, asks for the next one, and stores what the first has brought.
    fn turn(&mut self, buf: &mut Vec<u8>) -> io::Result<()> {
        let r: FetchResponse<'_> = self.there.hear(buf, FETCH)?;
        if r.error_code != 0 {
            return Err(wrong(format!("a fetch fails with error {}", r.error_code)));
        }
        let answers = r.responses.iter().flat_map(|t| t.partitions.iter().map(move |p| (t.topic, p)));
        let quiet = answers.clone().all(|(_, p)| matches!(p.records, Records::Null | Records::Here([])));
        let (mut ready, mut there) = (Vec::new(), Vec::new());
        for (topic, a) in answers {
            let Some(&i) = self.find.get(topic).and_then(|t| t.get(&a.partition_index)) else { continue };
            let p = &mut self.parts[i];
            if p.over || p.asked != p.from {
                continue;
            }
            match a.error_code {
                0 => {}
                // It has deleted what comes next here. Everybody looks again where it begins.
                1 => return Err(wrong(format!("{topic} {} begins later now", p.index))),
                29 => {
                    self.end(i, Some("reading it is not allowed"));
                    continue;
                }
                e => return Err(wrong(format!("{topic} {} cannot be read (error {e})", p.index))),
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
                Err(why) => self.end(i, Some(why)),
            }
            if self.parts[i].behind && (quiet || self.parts[i].from >= a.last_stable_offset) {
                there.push(i);
            }
        }
        self.ask()?;
        self.store(ready)?;
        for i in there {
            if std::mem::take(&mut self.parts[i].behind) {
                self.all.caught_up();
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
            self.trim(i)?;
        }
        while !rest.is_empty() {
            let (mut size, mut fit) = (0, 0);
            while fit < rest.len().min(BATCHES) && size < MOST as usize {
                size += rest[fit].1.len();
                fit += 1;
            }
            let after = rest.split_off(fit);
            self.send(&std::mem::replace(&mut rest, after))?;
        }
        Ok(())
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
        let results: Vec<_> = r.responses.iter().flat_map(|t| &t.partition_responses).map(|p| p.error_code).collect();
        if results.len() != batches.len() {
            return Err(wrong("the server here has not answered for every batch"));
        }
        let mut again = false;
        for ((i, b), result) in batches.iter().zip(results) {
            match result {
                0 => _ = self.all.records.fetch_add(Batch::read(b).map_or(0, |b| b.records as u64), Relaxed),
                _ if self.parts[*i].over => {}
                1 => again = true,
                2 | 87 => self.end(*i, Some("the source sends a batch that is damaged")),
                10 => self.end(*i, Some("a batch in it is larger than this server takes")),
                3 => self.end(*i, Some("the topic was deleted here")),
                e => return Err(wrong(format!("the server here cannot store it (error {e})"))),
            }
        }
        // Somebody else was faster, or a part is missing. Everybody asks again where the copy ends.
        if again { Err(wrong("the copy does not end where it should")) } else { Ok(()) }
    }
}
