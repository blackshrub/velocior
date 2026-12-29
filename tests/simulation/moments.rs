//! Moments that chance hardly ever finds. Each is told from beginning to end here, in worlds that differ in everything else.
use crate::{
    files::{self, End},
    world::{HONEST, Role, World, frame, read},
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
use velocior::{
    archive::{IN_CHUNK, Store},
    core::Answer,
    protocol::{
        batch,
        error::Error,
        messages::{
            create_partitions_request::*, create_topics_request::*, delete_records_request::*, fetch_request::*,
            join_group_request::*, list_offsets_request::*, offset_fetch_request::*, produce_request::*,
            sync_group_request::*, *,
        },
        request::{ask, hear},
        wire::Records,
    },
    server::files::Files,
    slice::Slice,
};

/// Records only go here because of the limits of their own topic.
fn world(seed: u64) -> World {
    World::new(seed).without_most()
}

/// The first try at a segment has met a full disk, and until the second one somebody has deleted records.
#[test]
fn a_second_try_at_a_segment_leaves_nothing_of_the_first() {
    let mut left = 0;
    for mut w in (1..200).map(world).filter(World::remembers).take(20) {
        w.first_start();
        let (disk, id) = (w.disk(), 1 << 20);
        let ring = disk.recent.as_ref().unwrap();
        // More than the first part holds: this call only asks for memory.
        assert!(ring.ring.take(w.settings.recent as usize / 8).is_none());
        ring.tend();
        let begin = |records: &[u8]| {
            let mut segment = disk.create(id..=id, false, 1 << 20).unwrap();
            segment.write(records).unwrap();
            segment
        };
        drop(begin(&[1; 1 << 20]));
        left += disk.recent(id, 0, 100).is_some() as usize;
        begin(&[2; 5000]).close().unwrap();
        for at in [0, 4000, 6000] {
            assert!(disk.recent(id, at, 100).is_none_or(|b| at < 5000 && b.iter().all(|b| *b == 2)), "{at}");
        }
    }
    assert!(left > 2, "the ring had the first try {left} times");
}

/// Consumers that are only a little behind do not wait for the disk, although nothing of what was written there directly is in the system's memory.
#[test]
fn what_was_just_written_is_still_in_memory() {
    let mut there = 0;
    for mut w in (1..200).map(world).filter(World::remembers).take(20) {
        w.first_start();
        // The first call only asks for memory.
        let recent = w.disk();
        let recent = recent.recent.as_ref().unwrap();
        recent.ring.take(1);
        recent.tend();
        let topic = CreatableTopic { name: "new", num_partitions: 3, replication_factor: 1, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        while w.turn() {}
        let disk = w.disk();
        let places = (1..4).flat_map(|chunk| (0..1000).map(move |block| (chunk, IN_CHUNK + block * 4096)));
        let found: Vec<_> = places.filter_map(|(id, at)| Some((id, at, disk.recent(id, at, 100)?))).collect();
        // Whoever reads there checks nothing, so it has to be what the file has at this place. Some files are gone by now.
        let mut compared = 0;
        for (id, at, bytes) in &found {
            let mut there = [0; 100];
            if w.model.aside(|| disk.read(*id, *at, &mut there)).is_ok() {
                assert_eq!(bytes[..], there, "chunk {id}, {at}");
                compared += 1;
            }
        }
        there += (compared > 0) as usize;
    }
    assert!(there > 15, "only {there} of 20 times");
}

/// Many batches come at the same moment. What a round has taken in counts as waiting, although nobody else can see it yet, so the others wait for
/// their turns.
#[test]
fn a_round_does_not_take_in_all_that_waits() {
    const BATCH: usize = 6000;
    // One turn after the other, and each only begins when the one before is on the disk.
    let is_fit = |w: &World| !w.durable() && w.turns().0.keep == 1 && w.turns().1 < BATCH && w.batch() > BATCH;
    let mut worlds = (1..1000).map(world).filter(is_fit);
    for mut w in worlds.by_ref().take(20) {
        w.first_start();
        let name = "many";
        let topic = CreatableTopic { name, num_partitions: 1, replication_factor: 1, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        while w.turn() {}
        assert_eq!(w.unwritten(), 0);
        let one = batch::build(&[(w.now.wall, b"", &[1; BATCH])], -1, -1, -1);
        let numbers = [(); 16].map(|_| {
            let partition_data = vec![PartitionProduceData { index: 0, records: Records::Here(&one) }];
            let topic_data = vec![TopicProduceData { name, partition_data, ..Default::default() }];
            w.send(&ProduceRequest { acks: -1, timeout_ms: 1000, topic_data, ..Default::default() }, 7)
        });
        while w.turn() {
            assert!(w.unwritten() < 2 * BATCH, "{} bytes wait", w.unwritten());
        }
        for n in numbers {
            let bytes = w.hear(n);
            let r: ProduceResponse<'_> = hear(&bytes, 7).unwrap().1;
            assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
        }
    }
    assert!(worlds.next().is_some(), "too few of them are fit for this");
}

#[test]
fn manual_assignments_distinguish_missing_partitions_from_missing_brokers() {
    let mut w = world(42);
    w.first_start();
    let node = w.settings.node;
    let topic = |name, indices: [i32; 2], broker| {
        let assignments = indices
            .into_iter()
            .map(|partition_index| CreatableReplicaAssignment { partition_index, broker_ids: vec![broker] })
            .collect();
        CreatableTopic { name, assignments, num_partitions: -1, replication_factor: -1, ..Default::default() }
    };
    let topics = vec![
        topic("gap", [0, 2], node),
        topic("negative", [-1, 0], node),
        topic("twice", [0, 0], node),
        topic("broker", [0, 1], node + 1),
        topic("valid", [1, 0], node),
    ];
    let answer = w.ask(&CreateTopicsRequest { topics, timeout_ms: 1000, validate_only: false }, 5);
    let response = hear::<CreateTopicsResponse>(&answer, 5).unwrap().1;
    let results = &response.topics;
    for r in &results[..4] {
        assert_eq!(r.error_code, Error::InvalidReplicaAssignment.code());
    }
    for r in &results[..2] {
        assert!(r.error_message.unwrap().contains("consecutive 0-based integer sequence"));
    }
    assert!(results[2].error_message.unwrap().contains("multiple manual partition assignments"));
    assert_eq!(results[3].error_message, Some(Error::InvalidReplicaAssignment.text()));
    assert_eq!((results[4].error_code, results[4].num_partitions), (0, 2));

    let assignments = Some(vec![CreatePartitionsAssignment { broker_ids: vec![node] }]);
    let topics = vec![CreatePartitionsTopic { name: "valid", count: 4, assignments }];
    let answer = w.ask(&CreatePartitionsRequest { topics, timeout_ms: 1000, validate_only: false }, 1);
    let response = hear::<CreatePartitionsResponse>(&answer, 1).unwrap().1;
    let result = &response.results[0];
    assert_eq!(result.error_code, Error::InvalidReplicaAssignment.code());
    assert_eq!(
        result.error_message,
        Some("Attempted to add 2 additional partition(s), but only 1 assignment(s) were specified.")
    );
}

/// The cleaner goes by a list of partitions from a while ago, and a new one has got its first records since then.
#[test]
fn a_new_partition_is_not_taken_for_a_deleted_one() {
    let mut worlds = (1..100).map(world).filter(World::durable);
    for mut w in worlds.by_ref().take(5) {
        w.first_start();
        w.hold(Role::Cleaner, true);
        let name = "new";
        let topic = CreatableTopic { name, num_partitions: 3, replication_factor: 1, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        let grow = |w: &mut World, count| {
            let topics = vec![CreatePartitionsTopic { name, count, assignments: None }];
            w.ask(&CreatePartitionsRequest { topics, timeout_ms: 1000, validate_only: false }, 1);
        };
        // This leaves two places for later ones, and the next list still says that nobody has them.
        grow(&mut w, 4);
        w.pass(5000);
        grow(&mut w, 5);
        let (before, mut count) = (w.segments(), 0);
        while w.segments() < before + 2 {
            let one = batch::build(&[(w.now.wall, b"", &[1; 5000])], -1, -1, -1);
            let partition_data = vec![PartitionProduceData { index: 4, records: Records::Here(&one) }];
            let topic_data = vec![TopicProduceData { name, partition_data, ..Default::default() }];
            let bytes = w.ask(&ProduceRequest { acks: -1, timeout_ms: 1000, topic_data, ..Default::default() }, 7);
            let r: ProduceResponse<'_> = hear(&bytes, 7).unwrap().1;
            assert_eq!(r.responses[0].partition_responses[0].base_offset, count);
            count += 1;
        }
        w.hold(Role::Cleaner, false);
        while w.turn() {}

        // After a start, only what is on the disk is left.
        w.end();
        w.start(true);
        let partitions = vec![FetchPartition { partition: 4, partition_max_bytes: 1, ..Default::default() }];
        let topics = vec![FetchTopic { topic: name, partitions, ..Default::default() }];
        let bytes = w.ask(&FetchRequest { max_bytes: 1, topics, ..Default::default() }, 11);
        let r: FetchResponse<'_> = hear(&bytes, 11).unwrap().1;
        let Records::Here(records) = r.responses[0].partitions[0].records else { panic!("the records are gone") };
        assert_eq!(batch::split(records).next().unwrap().0.base, 0);
    }
    assert!(worlds.next().is_some(), "too few of them keep everything on the disk");
}

/// Sends one batch, of a length that pays to leave it where it is: with what comes around it, it fills two blocks of the journal.
fn give(w: &mut World, name: &str) -> (u64, Vec<u8>) {
    let value: Vec<u8> = (0..1000).flat_map(|_| w.random.draw().to_le_bytes()).collect();
    let one = batch::build(&[(w.now.wall, b"", &value)], -1, -1, -1);
    let partition_data = vec![PartitionProduceData { index: 0, records: Records::Here(&one) }];
    let topic_data = vec![TopicProduceData { name, partition_data, ..Default::default() }];
    (w.send(&ProduceRequest { acks: -1, timeout_ms: 1000, topic_data, ..Default::default() }, 7), one)
}

/// The same, and waits until it is stored.
fn store(w: &mut World, name: &str) -> Vec<u8> {
    let (number, one) = give(w, name);
    let bytes = w.hear(number);
    assert_eq!(hear::<ProduceResponse<'_>>(&bytes, 7).unwrap().1.responses[0].partition_responses[0].error_code, 0);
    one
}

/// Writes records that are all different to the first partition of a topic, until there are so many more segments.
fn fill(w: &mut World, name: &str, more: usize) -> Vec<Vec<u8>> {
    let (end, mut all) = (w.segments() + more, Vec::new());
    while w.segments() < end {
        all.push(store(w, name));
    }
    all
}

/// Whether there are records in this answer. They have to be the first ones that were sent.
fn is_right(bytes: &[u8], sent: &[Vec<u8>]) -> bool {
    let r: FetchResponse<'_> = hear(bytes, 11).unwrap().1;
    let p = &r.responses[0].partitions[0];
    let Records::Here(records) = p.records else { panic!("no records") };
    for ((i, (b, one)), sent) in batch::split(records).enumerate().zip(sent) {
        assert!(b.base == i as i64 && one[batch::COVERED..] == sent[batch::COVERED..], "other records");
    }
    assert!([Error::None, Error::OffsetOutOfRange].iter().any(|e| e.code() == p.error_code));
    !records.is_empty()
}

/// A client can take its time to read an answer. Until then its records can become too old, and their file is used for new ones.
#[test]
fn records_on_their_way_outlast_their_file() {
    // How a file gets its next use depends on the promise and on the file system, and with the memory for recent records it is that memory. How often
    // each kind had its turn, and how often all of them came right from there: from the file of a chunk, or from this memory.
    let mut kinds: BTreeMap<_, (usize, usize)> = BTreeMap::new();
    let enough = |c: &(usize, usize)| c.0 >= 8 && c.1 >= 2;
    for mut w in (1..1000).map(world) {
        let remembers = w.remembers();
        let count = kinds.entry((w.durable(), w.model.direct, remembers)).or_default();
        if enough(count) {
            if kinds.len() == 5 && kinds.values().all(enough) {
                return;
            }
            continue;
        }
        w.start(true);
        w.hold(Role::Cleaner, true);
        let (name, configs) = ("old", vec![CreatableTopicConfig { name: "retention.bytes", value: Some("1") }]);
        let topic = CreatableTopic { name, num_partitions: 1, replication_factor: 1, configs, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        let all = fill(&mut w, name, 4);
        let ask = |w: &mut World| {
            let partitions = vec![FetchPartition { partition_max_bytes: 1 << 20, ..Default::default() }];
            let topics = vec![FetchTopic { topic: name, partitions, ..Default::default() }];
            w.send(&FetchRequest { max_bytes: 1 << 20, topics, ..Default::default() }, 11)
        };
        // Several at the same moment, for a file that nobody has read yet.
        let mut asked: Vec<u64> = (0..3).map(|_| ask(&mut w)).collect();
        while asked.iter().any(|n| w.answers.iter().all(|a| a.0 != *n)) {
            if !w.turn() {
                w.pass(1);
            }
        }
        let stays_there = |s: &Slice| match s {
            Slice::There(_) => true,
            Slice::Here(b) => b.place().is_some(),
        };
        let is_there = |a: &Answer| matches!(a, Answer::Fetched(f) if f.slices().iter().any(stays_there));
        let stays = w.model.names().iter().any(|p| p.extension().is_some_and(|x| x == "index"));
        // Some of them have it by then, or all. Then the system may still be sending it.
        let some = count.0 % 2 == 0;
        count.0 += 1;
        count.1 += ((stays || remembers) && w.answers.iter().all(|a| is_there(&a.1))) as usize;

        asked.retain(|n| some && w.random.below(2) == 0 || !is_right(&w.hear(*n), &all));
        w.hold(Role::Cleaner, false);
        // The next chunks take the files that were free last.
        for _ in 0..4 {
            w.pass(11_000);
            // Others come while the records are deleted.
            asked.extend((0..if some { 3 } else { 0 }).map(|_| ask(&mut w)));
            while w.turn() {}
            fill(&mut w, name, 2);
        }
        for number in asked {
            is_right(&w.hear(number), &all);
        }
    }
    panic!("how often they came right from there: {kinds:?}");
}

/// In a power cut a file system can lose the name of a segment and still have that of a later one. Nothing behind such a gap counts.
#[test]
fn nothing_counts_behind_a_segment_that_is_missing() {
    let mut count = 0;
    for mut w in (1..60).map(world) {
        w.start(true);
        if w.durable() {
            // Nothing counts before it is on the disk, and that has the names as well.
            continue;
        }
        let name = "gap";
        let topic = CreatableTopic { name, num_partitions: 1, replication_factor: 1, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        let mut all = fill(&mut w, name, 1);
        w.hold(Role::Flusher, true);
        all.extend(fill(&mut w, name, 4));
        w.hold(Role::Flusher, false);
        w.end();
        w.model.restart();
        // Those up to the last flush are safe, and only the others are looked at.
        let files = files::Disk(w.model.clone());
        let mut flushed = [0; 8];
        let _ = files.look(Path::new("/data/flushed")).and_then(|f| f.read(0, &mut flushed));
        let number = |p: &PathBuf| p.file_stem()?.to_str()?.parse::<u64>().ok();
        let is_late = |p: &PathBuf| {
            p.extension().is_some_and(|x| x == "segment" || x == "index")
                && number(p) > Some(u64::from_le_bytes(flushed))
        };
        let late: Vec<PathBuf> = w.model.names().into_iter().filter(is_late).collect();
        // One more has the topic and the first records.
        if late.len() + (flushed != [0; 8]) as usize >= 3 {
            w.model.lose(&late[late.len() - 2]);
            count += 1;
        }
        w.start(true);
        let mut next = 0;
        loop {
            let one = FetchPartition { fetch_offset: next as i64, partition_max_bytes: 1 << 20, ..Default::default() };
            let topics = vec![FetchTopic { topic: name, partitions: vec![one], ..Default::default() }];
            let bytes = w.ask(&FetchRequest { max_bytes: 1 << 20, topics, ..Default::default() }, 11);
            let r: FetchResponse<'_> = hear(&bytes, 11).unwrap().1;
            let p = &r.responses[0].partitions[0];
            let Records::Here(records) = p.records else { panic!("no records") };
            if records.is_empty() {
                // Without the topic it is -1.
                assert_eq!(p.high_watermark.max(0), next as i64, "records are missing, and later ones count");
                break;
            }
            for (b, one) in batch::split(records) {
                assert_eq!(b.base, next as i64, "records are missing, and later ones are there");
                assert!(one[batch::COVERED..] == all[next][batch::COVERED..], "other records");
                next += 1;
            }
        }
        if count == 3 {
            return;
        }
    }
    panic!("only {count} worlds had enough segments");
}

const HOUR: i64 = 60 * 60 * 1000;
const NONE: i64 = -1;

/// A topic with two partitions whose records come with times of their own, or without one. The second only fills segments.
struct Times(World);

impl Times {
    fn new(seed: u64) -> Times {
        let mut w = world(seed);
        w.start(true);
        let topic = CreatableTopic { name: "old", num_partitions: 2, replication_factor: 1, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        Times(w)
    }

    /// Stores one batch with a record for each of these times.
    fn store(&mut self, index: i32, times: &[i64]) {
        let records: Vec<_> = times.iter().map(|t| (*t, &b""[..], &[1; 5000][..])).collect();
        let all = batch::build(&records, -1, -1, -1);
        let partition_data = vec![PartitionProduceData { index, records: Records::Here(&all) }];
        let topic_data = vec![TopicProduceData { name: "old", partition_data, ..Default::default() }];
        let bytes = self.0.ask(&ProduceRequest { acks: -1, timeout_ms: 1000, topic_data, ..Default::default() }, 7);
        let r: ProduceResponse<'_> = hear(&bytes, 7).unwrap().1;
        assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
    }

    /// Everything that is stored so far goes to segments.
    fn settle(&mut self) {
        let before = self.0.segments();
        while self.0.segments() < before + 2 {
            self.store(1, &[self.0.now.wall]);
        }
    }

    fn restart(&mut self) {
        self.0.end();
        self.0.start(true);
    }

    fn days(&mut self, count: i64) {
        for _ in 0..2 * count {
            self.0.pass(12 * HOUR);
            while self.0.turn() {}
        }
    }

    /// The offset and the time that a search in the first partition finds.
    fn find(&mut self, timestamp: i64) -> (i64, i64) {
        let partitions = vec![ListOffsetsPartition { timestamp, ..Default::default() }];
        let topics = vec![ListOffsetsTopic { name: "old", partitions }];
        let bytes = self.0.ask(&ListOffsetsRequest { replica_id: -1, topics, ..Default::default() }, 7);
        let r: ListOffsetsResponse<'_> = hear(&bytes, 7).unwrap().1;
        let p = &r.topics[0].partitions[0];
        assert_eq!(p.error_code, 0);
        (p.offset, p.timestamp)
    }

    /// The first offset that is left, and the next one to give out.
    fn ends(&mut self) -> (i64, i64) {
        (self.find(-2).0, self.find(-1).0)
    }
}

#[test]
fn the_first_batch_of_a_sparse_topic_survives_cleaning_and_restarts() {
    let mut t = Times::new(42);
    let topics = vec![CreatePartitionsTopic { name: "old", count: 1000, assignments: None }];
    t.0.ask(&CreatePartitionsRequest { topics, timeout_ms: 1000, validate_only: false }, 1);
    t.0.hold(Role::Cleaner, true);
    t.0.pass(5000);
    t.store(999, &[t.0.now.wall]);
    t.settle();
    t.0.hold(Role::Cleaner, false);
    while t.0.turn() {}
    t.restart();
    assert_eq!(t.ends(), (0, 0));
    let one = |partition| FetchPartition { partition, partition_max_bytes: 1 << 20, ..Default::default() };
    let topics = vec![FetchTopic { topic: "old", partitions: vec![one(998), one(999)], ..Default::default() }];
    let bytes = t.0.ask(&FetchRequest { max_bytes: 1 << 20, topics, ..Default::default() }, 11);
    let r: FetchResponse<'_> = hear(&bytes, 11).unwrap().1;
    let parts = &r.responses[0].partitions;
    assert_eq!((parts[0].error_code, parts[0].high_watermark), (0, 0));
    assert_eq!((parts[1].error_code, parts[1].high_watermark), (0, 1));
    let Records::Here(bytes) = parts[1].records else { panic!("the first batch is gone") };
    assert_eq!(batch::split(bytes).next().unwrap().0.base, 0);
}

/// Records without a time are kept for as long as all others, counted from when they were stored.
#[test]
fn a_record_without_a_time_is_not_old() {
    for old in [0, 1] {
        for (settled, before, after) in
            [(false, false, false), (false, true, false), (true, false, false), (true, false, true), (true, true, true)]
        {
            let story = (old, settled, before, after);
            let mut t = Times::new(7);
            if old == 1 {
                t.store(0, &[t.0.now.wall - 6 * 24 * HOUR]);
            }
            (0..5).for_each(|_| t.store(0, &[NONE]));
            if before {
                t.restart();
            }
            if settled {
                t.settle();
            }
            if after {
                t.restart();
            }
            t.days(6);
            let (first, end) = t.ends();
            assert!(first <= old && end == old + 5, "{story:?}: {first} to {end} are left after six days");
            t.days(2);
            assert_eq!(t.ends(), (end, end), "{story:?}, after eight days");
        }
    }
}

/// A search by time passes over them, wherever they are.
#[test]
fn a_record_without_a_time_is_not_found_by_time() {
    for settled in [false, true] {
        let mut t = Times::new(7);
        let begin = t.0.now.wall;
        for time in [begin, NONE, begin + 50, NONE, begin + 40, NONE] {
            t.store(0, &[time]);
            if settled {
                t.settle();
            }
            t.0.pass(HOUR);
        }
        if settled {
            t.restart();
        }
        assert_eq!(t.find(begin), (0, begin));
        assert_eq!(t.find(begin + 1), (2, begin + 50));
        assert_eq!(t.find(begin + 51), (-1, -1));
        assert_eq!(t.find(-3), (2, begin + 50));
        let partitions = vec![DeleteRecordsPartition { partition_index: 0, offset: 3 }];
        let topics = vec![DeleteRecordsTopic { name: "old", partitions }];
        t.0.ask(&DeleteRecordsRequest { topics, timeout_ms: 1000 }, 1);
        assert_eq!(t.find(-3), (4, begin + 40));
        // Of several that are equally new, the first one counts.
        t.store(0, &[begin + 40]);
        assert_eq!(t.find(-3), (4, begin + 40));
    }
}

/// A consumer that waits for many bytes gets them as soon as they are there, also if the server has already let go of them.
#[test]
fn long_batches_count_in_full_for_whoever_waits() {
    for mut w in (1..=16).map(world) {
        w.start(true);
        let topic = CreatableTopic { name: "wait", num_partitions: 1, replication_factor: 1, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        let partitions = vec![FetchPartition { partition_max_bytes: 1 << 20, ..Default::default() }];
        let topics = vec![FetchTopic { topic: "wait", partitions, ..Default::default() }];
        let wait =
            FetchRequest { max_bytes: 1 << 20, min_bytes: 8000, max_wait_ms: 1_000_000, topics, ..Default::default() };
        let number = w.send(&wait, 11);
        while w.turn() {}
        assert!(w.answers.iter().all(|a| a.0 != number), "there is nothing yet");
        let begin = w.now.steady;
        let all = [store(&mut w, "wait")];
        while w.answers.iter().all(|a| a.0 != number) {
            if !w.turn() {
                w.pass(1);
            }
            assert!(w.now.steady < begin + 100_000, "it still waits");
        }
        assert!(is_right(&w.hear(number), &all));
    }
}

/// The numbers of all segments that are there.
fn segments(w: &World) -> Vec<u64> {
    let is_segment = |p: &PathBuf| p.extension().is_some_and(|x| x == "segment" || x == "index");
    let all = w.model.names().into_iter().filter(is_segment);
    all.map(|p| p.file_stem().unwrap().to_str().unwrap().parse().unwrap()).collect()
}

/// Enough time for everything that is done behind the scenes.
fn rest(w: &mut World) {
    for _ in 0..6 {
        w.pass(11_000);
        while w.turn() {}
    }
}

/// A server notes up to which segment everything is on disk. If it is killed right then, only the system may have that note. Old segments go because
/// of it, and then a power cut must not bring back the note before it: without them, nothing would count any more.
#[test]
fn a_note_that_only_the_system_had_is_certain_after_a_start() {
    let mut count = 0;
    for mut w in (1..80).map(world) {
        w.start(true);
        if w.durable() {
            continue;
        }
        let (name, configs) = ("old", vec![CreatableTopicConfig { name: "retention.bytes", value: Some("1") }]);
        let topic = CreatableTopic { name, num_partitions: 1, replication_factor: 1, configs, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        w.hold(Role::Cleaner, true);
        fill(&mut w, name, 4);
        rest(&mut w);
        w.hold(Role::Cleaner, false);
        w.end_with(End::Kill);
        w.model.restart();
        // Two segments came to the disk with one flush, so the note before was that of the one before both.
        let all = segments(&w);
        let disk = files::Disk(w.model.clone());
        let note = disk.open(Path::new("/data/flushed"), false).unwrap();
        let mut last = [0; 12];
        note.read(0, &mut last).unwrap();
        if last[..8] != all[all.len() - 1].to_le_bytes() {
            continue;
        }
        let mut before = all[all.len() - 3].to_le_bytes().to_vec();
        before.extend(crc32c::crc32c(&before).to_le_bytes());
        note.write(0, &before, false).unwrap();
        note.sync().unwrap();
        note.write(0, &last, false).unwrap();

        w.start(true);
        // The next segment would come with a new note.
        w.hold(Role::Settler, true);
        rest(&mut w);
        w.hold(Role::Settler, false);
        count += (segments(&w).len() == 1) as usize;
        // Any flush of the names makes certain that the old segments are gone.
        disk.sync_folder(Path::new("/data/log")).unwrap();
        w.end_with(End::Power);
        w.start(true);
        let partitions = vec![FetchPartition { partition_max_bytes: 1 << 20, ..Default::default() }];
        let topics = vec![FetchTopic { topic: name, partitions, ..Default::default() }];
        let bytes = w.ask(&FetchRequest { max_bytes: 1 << 20, topics, ..Default::default() }, 11);
        let r: FetchResponse<'_> = hear(&bytes, 11).unwrap().1;
        // The first records are too old by now.
        let error = r.responses[0].partitions[0].error_code;
        assert!([Error::None, Error::OffsetOutOfRange].iter().any(|e| e.code() == error), "nothing is left: {error}");
    }
    assert!(count >= 5, "only {count} times the old segments were gone");
}

/// A server that waits for the disk flushes a segment, gives it its name, and flushes the names. If it is killed before the last step, only the
/// system has the name. The next one may promise less, but it notes that all segments are on disk, and a power cut must not make that wrong.
#[test]
fn a_name_that_only_the_system_had_is_certain_after_a_start() {
    let mut count = 0;
    for mut w in (1..60).map(world) {
        w.change(true);
        w.start(true);
        // It may have drawn others by itself.
        if !w.durable() {
            continue;
        }
        let topic = CreatableTopic { name: "names", num_partitions: 1, replication_factor: 1, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        fill(&mut w, "names", 4);
        rest(&mut w);
        w.end_with(End::Kill);
        w.model.restart();
        let (disk, id) = (files::Disk(w.model.clone()), *segments(&w).last().unwrap());
        let name = w.model.names().into_iter().find(|p| p.ends_with(format!("{id:020}.segment")));
        // The records of some segments stay in the files of their chunks.
        let Some(name) = name else { continue };
        let before = name.with_extension("new");
        disk.rename(&name, &before).unwrap();
        disk.sync_folder(Path::new("/data/log")).unwrap();
        disk.rename(&before, &name).unwrap();

        w.change(false);
        w.start(true);
        if w.durable() {
            continue;
        }
        w.end_with(End::Power);
        w.model.restart();
        assert!(w.model.names().contains(&name), "the note says that segment {id} is on disk, but its name is gone");
        w.start(true);
        count += 1;
    }
    assert!(count >= 10, "only {count} times the next server promised less");
}

/// On a full disk the files go that an earlier run has made ahead of time. Then there is space after all, and the next chunk gets the number of one that
/// has not gone yet.
#[test]
fn a_file_that_goes_does_not_take_the_next_one_with_it() {
    let mut count = 0;
    for mut w in (1..80).map(world) {
        w.start(true);
        let topic = CreatableTopic { name: "room", num_partitions: 1, replication_factor: 1, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        let mut all = fill(&mut w, "room", 1);
        rest(&mut w);
        // Its chunk waits for a segment, and that has the first claim to the space.
        all.push(store(&mut w, "room"));
        w.end_with(End::Kill);
        w.model.restart();
        w.hold(Role::Maker, true);
        w.start(true);
        let chunks = |w: &World| w.model.names().iter().filter(|p| p.extension().is_some_and(|x| x == "chunk")).count();
        let (gone, before) = (w.model.gone(), chunks(&w));
        w.model.set_size(1);
        w.hold(Role::Maker, false);
        while w.model.gone() == gone && w.turn() {}
        w.model.set_size(usize::MAX);
        count += (w.model.gone() == gone + 1 && chunks(&w) + 1 == before) as usize;

        all.extend(fill(&mut w, "room", 3));
        rest(&mut w);
        w.end_with(End::Kill);
        w.model.restart();
        w.start(true);
        let partitions = vec![FetchPartition { partition_max_bytes: 1 << 20, ..Default::default() }];
        let topics = vec![FetchTopic { topic: "room", partitions, ..Default::default() }];
        let number = w.send(&FetchRequest { max_bytes: 1 << 20, topics, ..Default::default() }, 11);
        assert!(is_right(&w.hear(number), &all), "the records are gone");
    }
    assert!(count >= 10, "only {count} times one of the files was gone");
}

/// Somebody in a group: the id it got, and the name it gave itself.
struct Member {
    id: String,
    instance: Option<&'static str>,
    /// How long it may be silent, and how long the others wait for it to join again.
    times: [i32; 2],
}

/// A group, and what its members do.
struct Group {
    w: World,
    generation: i32,
}

impl Group {
    fn join(&mut self, m: &Member) -> u64 {
        let line = self.w.connect(HONEST);
        self.join_on(line, m)
    }

    fn join_on(&mut self, line: u64, m: &Member) -> u64 {
        let request = JoinGroupRequest {
            group_id: "g",
            session_timeout_ms: m.times[0],
            rebalance_timeout_ms: m.times[1],
            member_id: &m.id,
            group_instance_id: m.instance,
            protocol_type: "consumer",
            protocols: vec![JoinGroupRequestProtocol { name: "range", metadata: b"" }],
            ..Default::default()
        };
        self.w.send_on(line, &request, if m.instance.is_some() { 5 } else { 3 })
    }

    /// The answer to a request to join. Returns whether this member decides for the others.
    fn joined(&mut self, m: &mut Member, number: u64) -> Result<bool, i16> {
        let bytes = self.w.hear(number);
        let r: JoinGroupResponse<'_> = hear(&bytes, if m.instance.is_some() { 5 } else { 3 }).unwrap().1;
        if r.error_code != 0 {
            return Err(r.error_code);
        }
        (self.generation, m.id) = (r.generation_id, r.member_id.into());
        Ok(r.leader == r.member_id)
    }

    /// Asks for the part of a member. Whoever decides says what the parts are: the id of whoever has it.
    fn sync(&mut self, m: &Member, all: &[&Member]) -> Result<String, i16> {
        let one = |m: &&&Member| m.id.clone();
        let ids: Vec<String> = all.iter().map(|m| one(&m)).collect();
        let parts = ids.iter().map(|id| SyncGroupRequestAssignment { member_id: id, assignment: id.as_bytes() });
        let request = SyncGroupRequest {
            group_id: "g",
            generation_id: self.generation,
            member_id: &m.id,
            group_instance_id: m.instance,
            assignments: parts.collect(),
            ..Default::default()
        };
        let bytes = self.w.ask(&request, 3);
        let r: SyncGroupResponse<'_> = hear(&bytes, 3).unwrap().1;
        if r.error_code == 0 { Ok(String::from_utf8_lossy(r.assignment).into()) } else { Err(r.error_code) }
    }

    fn heartbeat(&mut self, m: &Member) -> i16 {
        let (generation_id, member_id) = (self.generation, &m.id[..]);
        let request = HeartbeatRequest { group_id: "g", generation_id, member_id, group_instance_id: m.instance };
        let bytes = self.w.ask(&request, 3);
        hear::<HeartbeatResponse>(&bytes, 3).unwrap().1.error_code
    }

    fn count(&mut self) -> usize {
        let bytes = self.w.ask(&DescribeGroupsRequest { groups: vec!["g"], ..Default::default() }, 4);
        hear::<DescribeGroupsResponse<'_>>(&bytes, 4).unwrap().1.groups[0].members.len()
    }

    /// Two members in a group where everything is decided. The first one is who decides.
    fn new(seed: u64, instances: [Option<&'static str>; 2], times: [i32; 2]) -> (Group, [Member; 2]) {
        let mut g = Group { w: world(seed), generation: 0 };
        g.w.start(true);
        let mut all = instances.map(|instance| Member { id: String::new(), instance, times });
        let numbers = [g.join(&all[0]), g.join(&all[1])];
        let first = g.joined(&mut all[0], numbers[0]).unwrap();
        let second = g.joined(&mut all[1], numbers[1]).unwrap();
        assert!(first != second && g.generation == 1);
        if second {
            all.swap(0, 1);
        }
        g.agree(&all);
        (g, all)
    }

    fn agree(&mut self, all: &[Member; 2]) {
        assert_eq!(self.sync(&all[0], &[&all[0], &all[1]]).as_ref(), Ok(&all[0].id));
        assert_eq!(self.sync(&all[1], &[]).as_ref(), Ok(&all[1].id));
    }

    fn pass(&mut self, time: i64) {
        self.w.pass(time);
        while self.w.turn() {}
    }
}

/// Everybody has to join again.
const AGAIN: i16 = 27;

/// One with a name of its own keeps its place while its program starts again, for as long as its session lasts. When it comes back, it has as much
/// time as everybody else to ask for its part.
#[test]
fn a_member_with_a_name_can_come_back_late() {
    for seed in 1..=20 {
        let (mut g, [mut first, mut second]) = Group::new(seed, [Some("a"), Some("b")], [20_000, 1000]);
        for round in 2..=3 {
            // A new round begins without the second one.
            let number = g.join(&first);
            assert_eq!((g.joined(&mut first, number), g.generation), (Ok(true), round));
            assert!(g.sync(&first, &[&first, &second]).is_ok());
            // By now it should have asked, if it had heard of the round.
            g.pass(3000);
            assert_eq!(g.heartbeat(&first), 0);
            let number = g.join(&second);
            assert_eq!((g.joined(&mut second, number), g.generation), (Ok(false), round));
            if round == 2 {
                assert_eq!(g.sync(&second, &[]).as_ref(), Ok(&second.id));
            }
        }
        // It has heard of the third one, and still does not ask.
        g.pass(900);
        assert_eq!(g.heartbeat(&first), 0);
        g.pass(200);
        assert_eq!((g.heartbeat(&first), g.count()), (AGAIN, 1));
    }
}

/// Whoever waits for the group is there for as long as its connection lasts, and then for one more session.
#[test]
fn a_member_whose_connection_breaks_can_come_back() {
    for seed in 1..=20 {
        let (mut g, [mut first, mut second]) = Group::new(seed, [None, None], [10_000, 60_000]);
        // The other one has not noticed that everybody has to join again, and is still there.
        let number = g.join(&first);
        for _ in 0..3 {
            g.pass(3000);
            assert_eq!(g.heartbeat(&second), AGAIN);
        }
        g.w.break_off(number);
        g.pass(5000);
        assert_eq!((g.heartbeat(&second), g.count()), (AGAIN, 2));
        let numbers = [g.join(&first), g.join(&second)];
        assert_eq!((g.joined(&mut first, numbers[0]), g.joined(&mut second, numbers[1])), (Ok(true), Ok(false)));
        assert_eq!(g.generation, 2);
        g.agree(&[first, second]);
    }
}

#[test]
fn a_member_that_does_not_come_back_is_out_after_a_session() {
    for seed in 1..=20 {
        let (mut g, [first, second]) = Group::new(seed, [None, None], [10_000, 60_000]);
        let number = g.join(&first);
        g.pass(1000);
        g.w.break_off(number);
        for left in [2, 2, 2, 1] {
            g.pass(3000);
            assert_eq!((g.heartbeat(&second), g.count()), (AGAIN, left));
        }
    }
}

/// Whoever was gone when its answer came has not heard it, and has all of the time to ask for its part once it hears the next one.
#[test]
fn a_member_that_missed_its_answer_has_its_full_time_again() {
    for seed in 1..=20 {
        let (mut g, [mut first, mut second]) = Group::new(seed, [None, None], [20_000, 1000]);
        let (line, number) = (g.w.connect(HONEST), g.join(&first));
        g.pass(10);
        let other = g.join_on(line, &second);
        assert_eq!((g.joined(&mut first, number), g.joined(&mut second, other)), (Ok(true), Ok(false)));
        g.w.hang_up(line);
        assert!(g.sync(&first, &[&first, &second]).is_ok());
        g.pass(900);
        let number = g.join(&second);
        assert_eq!((g.joined(&mut second, number), g.generation), (Ok(false), 2));
        g.pass(900);
        assert_eq!((g.count(), g.sync(&second, &[]).as_ref()), (2, Ok(&second.id)));
    }
}

/// A name may have 32 KB, and whoever looks for it goes through all of them. However such names come in, the core does not go through more of
/// them in one round than there is time for.
#[test]
fn long_names_are_work() {
    let long = "n".repeat(i16::MAX as usize);
    let steps = long.len() as u64 / 256;
    let topic = |name, n| OffsetFetchRequestTopic { name, partition_indexes: (0..n).collect() };
    let fetch = |group_id, topics| {
        let r = OffsetFetchRequest { group_id, topics: Some(topics), ..Default::default() };
        ask(&r, 6, 7, "test")[4..].to_vec()
    };
    let beat = ask(&HeartbeatRequest { group_id: &long, member_id: "m", ..Default::default() }, 4, 7, "test");
    let mut hard = 0;
    for seed in 0..60 {
        let mut w = world(seed);
        w.start(true);
        while w.turn() {}
        let topics = (w.batch() / 2 / 33_000).min(300);
        // The same group again in every piece, a name for each topic, and many small requests.
        let stories = [
            (fetch(&long, vec![topic("t", 500)]), 1),
            (fetch("g", vec![topic(&long, 1); topics]), 1),
            (beat[4..].to_vec(), 300),
        ];
        for (story, (bytes, count)) in stories.into_iter().enumerate() {
            if bytes.len() > w.batch() / 2 {
                continue;
            }
            let pieces = read(&bytes).unwrap().pieces(w.piece).len();
            let names = [pieces, topics, count][story] as u64;
            let (line, before) = (w.connect(0), w.rounds);
            w.hand(line, vec![frame(&bytes); count]).take(count).for_each(|n| drop(w.hear(n)));
            let (rounds, most) = (w.rounds - before, (w.slice() + w.piece as u64) / steps + 1);
            hard += (names > 2 * most) as u32;
            let world = (seed, story, w.slice(), w.piece);
            assert!(rounds * most >= names, "{world:?}: {names} long names in {rounds} rounds, {most} fit into one");
        }
    }
    assert!(hard > 30, "only {hard} of these stories say anything");
}

/// A heartbeat of the only consumer in a group of the new kind, which joins with epoch 0. The error, the epoch, and how many partitions of each topic it may
/// read, if the answer says so.
fn beat(w: &mut World, member_epoch: i32, pattern: Option<&str>) -> (i16, i32, Option<Vec<usize>>) {
    let request = ConsumerGroupHeartbeatRequest {
        group_id: "g",
        member_id: "m",
        member_epoch,
        rebalance_timeout_ms: 60_000,
        subscribed_topic_names: (member_epoch == 0).then(Vec::new),
        subscribed_topic_regex: pattern,
        topic_partitions: (member_epoch == 0).then(Vec::new),
        ..Default::default()
    };
    let bytes = w.ask(&request, 1);
    let r = hear::<ConsumerGroupHeartbeatResponse<'_>>(&bytes, 1).unwrap().1;
    let counts = r.assignment.map(|a| {
        let mut all: Vec<usize> = a.topic_partitions.iter().map(|t| t.partitions.len()).collect();
        all.sort_unstable();
        all
    });
    (r.error_code, r.member_epoch, counts)
}

#[test]
fn a_pattern_finds_topics_that_come_later() {
    for mut w in (1..100).map(World::new).filter(World::durable).take(5) {
        w.first_start();
        let make = |w: &mut World, name, num_partitions| {
            let topic = CreatableTopic { name, num_partitions, replication_factor: 1, ..Default::default() };
            w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        };
        make(&mut w, "other", 7);
        make(&mut w, "orders-1", 3);
        let (error, epoch, reads) = beat(&mut w, 0, Some("orders.*"));
        assert_eq!((error, reads), (0, Some(vec![3])));
        // One that is not valid changes nothing.
        assert_eq!(beat(&mut w, epoch, Some("orders(")).0, 128);
        assert_eq!(beat(&mut w, epoch, None), (0, epoch, None));
        make(&mut w, "orders-2", 2);
        let (error, _, reads) = beat(&mut w, epoch, None);
        assert_eq!((error, reads), (0, Some(vec![2, 3])));
        // The pattern is still known after a start. A server that is not sure of the last changes waits a while, and lets everybody join again.
        w.end();
        w.start(true);
        make(&mut w, "orders-3", 1);
        w.pass(6000);
        let (error, _, reads) = beat(&mut w, 0, None);
        assert_eq!((error, reads), (0, Some(vec![1, 2, 3])));
        assert_eq!(beat(&mut w, -1, None).0, 0);
        // Fails if a pattern is left without a member.
        w.audit();
    }
}
