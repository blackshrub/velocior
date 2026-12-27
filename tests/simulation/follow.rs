//! A copy of another server: every record that is left there ends up here once, at its old offset, whatever goes wrong on the way.
use crate::world::World;
use std::collections::BTreeMap;
use velocior::protocol::{
    batch,
    messages::*,
    request,
    wire::{Message, Records},
};

const WORD: &str = "word";
const TOPIC: &str = "copy";

/// Offset, time, key and value.
type Kept = (i64, i64, Vec<u8>, Vec<u8>);

/// What the other server has. Where compaction left a hole there, the copy puts a batch without records.
struct Source {
    first: i64,
    /// Each with the offset after it.
    batches: Vec<(i64, Vec<u8>)>,
    kept: Vec<Kept>,
}

impl Source {
    fn new(w: &mut World) -> Source {
        let first = [0, 1, 1000, 1 << 40][w.random.below(4) as usize];
        let (mut s, mut at) = (Source { first, batches: Vec::new(), kept: Vec::new() }, first);
        // In some there is no record any more.
        let left = [0, 30, 70, 100][w.random.below(4) as usize];
        let (size, now) = (1 + w.random.below(3000), w.now.wall);
        for i in 0..1 + w.random.below(80) as i64 {
            let (count, sequence) = (1 + w.random.below(6) as i64, (at - first) as i32);
            let empty = w.random.below(4) == 0;
            // A batch without records may say any time.
            let time =
                now - 100_000 + i * 100 + if empty { [-50_000, 0, 1_000_000][w.random.below(3) as usize] } else { 0 };
            let all: Vec<Kept> = (at..at + count)
                .map(|o| {
                    let value = vec![o as u8; w.random.below(size) as usize];
                    (o, time + w.random.below(300) as i64, o.to_be_bytes().to_vec(), value)
                })
                .collect();
            let kept: Vec<_> = all.iter().filter(|_| !empty && w.random.below(100) < left).cloned().collect();
            let records: Vec<_> = all.iter().map(|r| (r.1, &r.2[..], &r.3[..])).collect();
            let (id, epoch, sequence) = if w.random.below(3) == 0 { (7, 0, sequence) } else { (-1, -1, -1) };
            let mut b = batch::build(&records, id, epoch, sequence);
            b[..8].copy_from_slice(&at.to_be_bytes());
            at += count;
            s.batches.push((at, batch::thin(&b, |o| kept.iter().any(|r| r.0 == o))));
            s.kept.extend(kept);
        }
        s
    }
}

/// Waits for the answer. There is none if the server ends.
fn ask<'a>(w: &mut World, message: &impl Message<'a>, version: i16) -> Option<Vec<u8>> {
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

fn hear<'a, M: Message<'a>>(bytes: &'a [u8], version: i16) -> M {
    request::hear(bytes, version).expect("an answer that cannot be read").1
}

/// Without a disk that is waited for, a power cut can take the topic too.
fn create(w: &mut World) -> Option<()> {
    use create_topics_request::*;
    let topic = CreatableTopic { name: TOPIC, num_partitions: 1, replication_factor: 1, ..Default::default() };
    let bytes = ask(w, &CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5)?;
    let error = hear::<CreateTopicsResponse<'_>>(&bytes, 5).topics[0].error_code;
    assert!([0, 36].contains(&error), "the topic could not be created: {error}");
    Some(())
}

/// The offset for a time, and the time of its record.
fn offset(w: &mut World, timestamp: i64) -> Option<(i64, i64)> {
    use list_offsets_request::*;
    let partition = ListOffsetsPartition { partition_index: 0, current_leader_epoch: -1, timestamp };
    let topics = vec![ListOffsetsTopic { name: TOPIC, partitions: vec![partition] }];
    let bytes = ask(w, &ListOffsetsRequest { replica_id: -1, topics, ..Default::default() }, 7)?;
    let r: ListOffsetsResponse<'_> = hear(&bytes, 7);
    let p = &r.topics[0].partitions[0];
    assert_eq!(p.error_code, 0);
    Some((p.offset, p.timestamp))
}

fn send(w: &mut World, records: &[u8]) -> u64 {
    use produce_request::*;
    let data = PartitionProduceData { index: 0, records: Records::Here(records) };
    let topic_data = vec![TopicProduceData { name: TOPIC, partition_data: vec![data], ..Default::default() }];
    let r = ProduceRequest { transactional_id: Some(WORD), acks: -1, timeout_ms: 1000, topic_data };
    w.send(&r, 7)
}

/// Brings the copy up to the end of the source. For `rough` steps the server ends now and then. Returns how many batches were confirmed.
fn copy(w: &mut World, s: &Source, mut rough: u64, sure: &mut i64) -> u64 {
    let (mut next, mut sent, mut confirmed) = (None, BTreeMap::new(), 0);
    loop {
        if !w.runs() {
            (next, sent) = (None, BTreeMap::new());
            w.answers.clear();
            if w.start(rough == 0) {
                *sure = 0;
            }
            continue;
        }
        // After a start, and when a batch came before the one it follows, it asks for the end and goes on there.
        let Some(i) = next else {
            let Some((end, _)) = create(w).and_then(|_| offset(w, -1)) else { continue };
            assert!(end >= *sure, "the copy ends at {end}, and everything up to {sure} was confirmed", sure = *sure);
            let place = s.batches.iter().position(|b| b.0 == end);
            assert!(end == 0 || place.is_some(), "the copy ends at {end}, inside of a batch");
            next = Some(place.map_or(0, |p| p + 1));
            continue;
        };
        if i == s.batches.len() && sent.is_empty() {
            return confirmed;
        }
        match w.random.below(100) {
            // The first one goes alone: whichever comes first is where the copy begins.
            60..85 if i < s.batches.len() && sent.len() < if i < 2 { 1 } else { 4 } => {
                sent.insert(send(w, &s.batches[i].1), i);
                next = Some(i + 1);
            }
            0..60 => drop(w.turn()),
            97 => w.pass(20_000),
            98 if rough > 0 => w.end_soon(),
            99 if rough > 0 => w.end(),
            _ => w.pass(1),
        }
        rough = rough.saturating_sub(1);
        if rough == 0 {
            w.model.go_on();
        }
        for (number, answer) in std::mem::take(&mut w.answers) {
            let Some(i) = sent.remove(&number) else { continue };
            let bytes = answer.bytes().expect("the server closed a connection");
            let r: ProduceResponse<'_> = hear(&bytes[4..], 7);
            let p = &r.responses[0].partition_responses[0];
            match p.error_code {
                0 => {
                    let base = if i == 0 { s.first } else { s.batches[i - 1].0 };
                    assert_eq!(p.base_offset, base, "a batch went somewhere else");
                    (*sure, confirmed) = (s.batches[i].0.max(*sure), confirmed + 1);
                }
                1 => next = None,
                e => panic!("batch {i} is refused: {e}"),
            }
        }
        if next.is_none() {
            sent.clear();
        }
    }
}

/// Reads all of the copy, and looks for times in it. Returns the number of searches.
fn check(w: &mut World, s: &Source) -> u64 {
    let end = s.batches.last().unwrap().0;
    // Batches without records at the beginning have no time, so they may be gone already, as too old. No record goes with them.
    let first = s.kept.first().map_or(end, |r| r.0);
    let [start, last] = [-2, -1].map(|time| offset(w, time).unwrap().0);
    assert!((s.first..=first).contains(&start) && last == end, "the copy goes from {start} to {last}");
    let (mut at, mut found) = (first, Vec::new());
    while at < end {
        let partition_max_bytes = 1 << w.random.below(20);
        let p = fetch_request::FetchPartition { fetch_offset: at, partition_max_bytes, ..Default::default() };
        let topics = vec![fetch_request::FetchTopic { topic: TOPIC, partitions: vec![p], ..Default::default() }];
        let r = FetchRequest { max_wait_ms: 500, min_bytes: 1, max_bytes: 1 << 20, topics, ..Default::default() };
        let bytes = ask(w, &r, 11).unwrap();
        let r: FetchResponse<'_> = hear(&bytes, 11);
        let p = &r.responses[0].partitions[0];
        let Records::Here(records) = p.records else { panic!("nothing comes at {at}") };
        assert_eq!((p.error_code, p.high_watermark), (0, end));
        let from = at;
        for (b, bytes) in batch::split(records) {
            assert!(b.base == at || b.base < at && at == first, "after {at} comes a batch at {}", b.base);
            let text = |t: Option<&[u8]>| t.unwrap().to_vec();
            found.extend(batch::records(bytes).map(|r| (r.offset, r.time, text(r.key), text(r.value))));
            at = b.end();
        }
        assert!(at > from, "a reader gets no further than {at}");
    }
    assert!(found == s.kept, "{} records are left, and {} came", s.kept.len(), found.len());

    // Whatever the batches without records say, only a record has a time.
    let latest = s.kept.iter().map(|r| r.1).max().unwrap_or(-1);
    let (place, time) = offset(w, -3).unwrap();
    assert_eq!(time, latest, "the latest record is another one");
    assert!(s.kept.iter().any(|r| (r.0, r.1) == (place, time)) || (place, time) == (-1, -1));
    for _ in 0..10 {
        let time = w.now.wall.min(1_700_000_000_000) - 160_000
            + w.random.below(1_200_000) as i64 / [1, 10][w.random.below(2) as usize];
        let first = s.kept.iter().find(|r| r.1 >= time).map_or((-1, -1), |r| (r.0, r.1));
        assert_eq!(offset(w, time), Some(first), "the first record from {time} on is another one");
    }
    11
}

pub fn run(seed: u64) -> [u64; 4] {
    let mut w = World::new(seed).without_most();
    w.follow(WORD);
    let (s, mut sure) = (Source::new(&mut w), 0);
    trace!("the source begins with {:?}, its first record is at {:?}", s.batches[0].0, s.kept.first().map(|r| r.0));
    w.start(true);
    let rough = [0, 500, 2000][w.random.below(3) as usize];
    let mut batches = copy(&mut w, &s, rough, &mut sure);
    w.model.go_on();
    let mut searches = check(&mut w, &s);
    // And what the next start finds, also after it went to the files of the partition.
    w.end();
    batches += copy(&mut w, &s, 0, &mut sure);
    w.pass(100_000);
    searches += check(&mut w, &s);
    [w.starts, batches, s.kept.len() as u64, searches]
}
