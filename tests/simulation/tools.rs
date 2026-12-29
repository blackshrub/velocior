//! What tools ask about transactions and producers, and what they can do to them.
use crate::{
    files::End,
    transactions::{Mark, PARTS, RECORDS, Story, TOPIC, ask, batches, build, fetch, produce, read},
    world::{GUEST, World},
};
use std::collections::BTreeMap;
pub use velocior::protocol::messages::describe_producers_response::ProducerState as Producer;
use velocior::{
    core::{
        access::{Action, Kind},
        configs::OF_SERVER,
        look::MOST,
    },
    protocol::{batch, messages::*},
};

/// What a tool hears about a name.
#[derive(Debug, PartialEq)]
pub struct Shown {
    pub error: i16,
    pub state: String,
    pub id: (i64, i16),
    pub timeout: i32,
    pub began: i64,
    /// Those of the topic of this story.
    pub parts: Vec<i32>,
}

// Each of these questions has no answer if the server ends.

pub fn describe(w: &mut World, names: &[&str]) -> Option<Vec<Shown>> {
    let bytes = ask(w, &DescribeTransactionsRequest { transactional_ids: names.to_vec() }, 0)?;
    let r: DescribeTransactionsResponse<'_> = read(&bytes, 0);
    assert!(r.transaction_states.iter().map(|t| t.transactional_id).eq(names.iter().copied()));
    let one = |t: &describe_transactions_response::TransactionState<'_>| Shown {
        error: t.error_code,
        state: t.transaction_state.into(),
        id: (t.producer_id, t.producer_epoch),
        timeout: t.transaction_timeout_ms,
        began: t.transaction_start_time_ms,
        parts: t.topics.iter().filter(|t| t.topic == TOPIC).flat_map(|t| t.partitions.clone()).collect(),
    };
    Some(r.transaction_states.iter().map(one).collect())
}

/// The question for all names.
pub fn everything() -> ListTransactionsRequest<'static> {
    ListTransactionsRequest { duration_filter: -1, ..Default::default() }
}

/// Name, state and producer.
pub fn list(w: &mut World, r: &ListTransactionsRequest<'_>) -> Option<Vec<(String, String, i64)>> {
    let bytes = ask(w, r, 2)?;
    let r: ListTransactionsResponse<'_> = read(&bytes, 2);
    assert_eq!(r.error_code, 0);
    let all = r.transaction_states.iter();
    Some(all.map(|t| (t.transactional_id.into(), t.transaction_state.into(), t.producer_id)).collect())
}

pub fn producers(w: &mut World, part: i32) -> Option<Vec<Producer>> {
    use describe_producers_request::*;
    let topics = vec![TopicRequest { name: TOPIC, partition_indexes: vec![part] }];
    let bytes = ask(w, &DescribeProducersRequest { topics }, 0)?;
    let r: DescribeProducersResponse<'_> = read(&bytes, 0);
    let p = &r.topics[0].partitions[0];
    assert_eq!((r.topics[0].name, p.partition_index, p.error_code, p.error_message), (TOPIC, part, 0, None));
    Some(p.active_producers.clone())
}

/// Ends what a producer has open in a partition, as Kafka's tool does it. Returns the error.
pub fn end(w: &mut World, part: i32, id: (i64, i16), commit: bool) -> Option<i16> {
    use write_txn_markers_request::*;
    let topics = vec![WritableTxnMarkerTopic { name: TOPIC, partition_indexes: vec![part] }];
    let (producer_id, producer_epoch) = id;
    let m = WritableTxnMarker { producer_id, producer_epoch, transaction_result: commit, topics, ..Default::default() };
    let version = 1 + (part % 2) as i16;
    let bytes = ask(w, &WriteTxnMarkersRequest { markers: vec![m] }, version)?;
    let r: WriteTxnMarkersResponse<'_> = read(&bytes, version);
    let [m] = &r.markers[..] else { panic!("{} answers", r.markers.len()) };
    assert_eq!((m.producer_id, m.topics[0].name), (id.0, TOPIC));
    Some(m.topics[0].partitions[0].error_code)
}

fn begin(w: &mut World, name: &str, timeout: i32, was: (i64, i16)) -> Result<(i64, i16), i16> {
    let r = InitProducerIdRequest {
        transactional_id: Some(name),
        transaction_timeout_ms: timeout,
        producer_id: was.0,
        producer_epoch: was.1,
        ..Default::default()
    };
    let r: InitProducerIdResponse = read(&w.ask(&r, 4), 4);
    if r.error_code == 0 { Ok((r.producer_id, r.producer_epoch)) } else { Err(r.error_code) }
}

const NEW: (i64, i16) = (-1, -1);

/// Stores a batch of a transaction. `number`: so many batches there were before it. Returns where it is, counted in batches as well.
fn send(w: &mut World, name: &str, id: (i64, i16), part: i32, number: i32) -> Result<i64, i16> {
    let bytes = build(w, (1, 1), Some((id, number * RECORDS)));
    store(w, Some(name), part, &bytes).map(|offset| offset / RECORDS as i64)
}

fn store(w: &mut World, name: Option<&str>, part: i32, bytes: &[u8]) -> Result<i64, i16> {
    let bytes = w.ask(&produce(name, part, bytes), 12);
    let r: ProduceResponse<'_> = read(&bytes, 12);
    let p = &r.responses[0].partition_responses[0];
    if p.error_code == 0 { Ok(p.base_offset) } else { Err(p.error_code) }
}

fn decide(w: &mut World, name: &str, id: (i64, i16), committed: bool) -> Result<(i64, i16), i16> {
    let r = EndTxnRequest { transactional_id: name, producer_id: id.0, producer_epoch: id.1, committed };
    let r: EndTxnResponse = read(&w.ask(&r, 5), 5);
    if r.error_code == 0 { Ok((r.producer_id, r.producer_epoch)) } else { Err(r.error_code) }
}

/// What a reader of committed records gets from this offset on, where it is then, and how far others can read.
fn visible(w: &mut World, part: i32, from: i64) -> (Vec<(i64, Mark)>, i64, i64, i64) {
    let (mut all, mut at) = (Vec::new(), from);
    // An answer can bring somebody only past what was aborted.
    loop {
        let (more, next, stable, high) = batches(&w.ask(&fetch(part, at, true, 1 << 20, 0), 11), at);
        all.extend(more);
        if next == at || next == stable {
            return (all, next, stable, high);
        }
        at = next;
    }
}

/// More segments, from records in another partition.
fn segments(w: &mut World, more: u64) {
    let end = w.made() + more;
    while w.made() < end {
        let bytes = build(w, (0, 0), None);
        store(w, None, 1, &bytes).unwrap();
    }
}

pub fn world(seed: u64) -> World {
    let mut w = World::new(seed).without_most();
    w.same = true;
    w.change(true);
    w
}

pub fn with_topic(w: &mut World) {
    w.start(true);
    Story::new(w).create(w).unwrap();
}

/// A broker setting for the whole cluster, without one the default.
pub fn set(w: &mut World, name: &str, value: Option<&str>) -> i16 {
    use incremental_alter_configs_request::*;
    let configs = vec![AlterableConfig { name, config_operation: value.is_none() as i8, value }];
    let resources = vec![AlterConfigsResource { resource_type: OF_SERVER, resource_name: "", configs }];
    let bytes = w.ask(&IncrementalAlterConfigsRequest { resources, ..Default::default() }, 1);
    read::<IncrementalAlterConfigsResponse<'_>>(&bytes, 1).responses[0].error_code
}

/// The core tells names in several answers, and a helper compares them with a pattern in several turns.
#[test]
fn a_tool_finds_the_names_that_it_asks_for() {
    let mut w = world(11);
    with_topic(&mut w);
    // The end of the list falls on the end of an answer, and behind it.
    for count in [0, 1, MOST - 1, MOST, MOST + 1, 3 * MOST + 7] {
        let known = list(&mut w, &everything()).unwrap().len();
        for n in known..count {
            let (name, id) = (format!("name-{n:04}"), begin(&mut w, &format!("name-{n:04}"), 60_000, NEW).unwrap());
            if n % 4 > 0 {
                send(&mut w, &name, id, 0, 0).unwrap();
            }
            if n % 4 > 1 {
                decide(&mut w, &name, id, n % 4 == 2).unwrap();
            }
            if n == 20 {
                w.pass(1000);
            }
        }
        let all = list(&mut w, &everything()).unwrap();
        let state = |n: usize| ["Empty", "Ongoing", "CompleteCommit", "CompleteAbort"][n % 4];
        let expected = |only: &dyn Fn(usize) -> bool| -> Vec<(String, String)> {
            (0..count).filter(|n| only(*n)).map(|n| (format!("name-{n:04}"), state(n).to_string())).collect()
        };
        let short = |all: Vec<(String, String, i64)>| -> Vec<(String, String)> {
            all.into_iter().map(|(name, state, _)| (name, state)).collect()
        };
        assert_eq!(short(all.clone()), expected(&|_| true));
        if count < 100 {
            continue;
        }
        let mut find = |r: ListTransactionsRequest<'_>| short(list(&mut w, &r).unwrap());
        let r = ListTransactionsRequest { state_filters: vec!["Ongoing", "CompleteAbort", "Late"], ..everything() };
        assert_eq!(find(r), expected(&|n| n % 2 == 1));
        assert_eq!(find(ListTransactionsRequest { state_filters: vec!["Late"], ..everything() }), []);
        let some = [7, 300, 301].map(|n: usize| all[n].2);
        let r = ListTransactionsRequest { producer_id_filters: vec![some[1], 5, some[0], some[2]], ..everything() };
        assert_eq!(find(r), expected(&|n| [7, 300, 301].contains(&n)));
        // Whoever has begun nothing is older than everything, as in Kafka.
        let r = ListTransactionsRequest { duration_filter: 999, ..everything() };
        let old = find(r);
        assert!(expected(&|n| n <= 20 || n % 4 == 0).iter().all(|one| old.contains(one)), "{old:?}");
        for (pattern, only) in
            [("name-00.*", &|n| n < 100), ("ame-.*", &|_| false), (".*[02468]", &|n| n % 2 == 0), ("", &|_| true)]
                as [(&str, &dyn Fn(usize) -> bool); 4]
        {
            let r = ListTransactionsRequest { transactional_id_pattern: Some(pattern), ..everything() };
            assert_eq!(find(r), expected(only), "{pattern}");
        }
    }
    let unknown = ListTransactionsRequest { state_filters: vec!["Late", "Empty"], ..everything() };
    let bytes = w.ask(&unknown, 0);
    assert_eq!(read::<ListTransactionsResponse<'_>>(&bytes, 0).unknown_state_filters, ["Late"]);
    for pattern in ["(", "a)|(b", "((a{100}){100}){100}"] {
        let r = ListTransactionsRequest { transactional_id_pattern: Some(pattern), ..everything() };
        let bytes = w.ask(&r, 2);
        let r = read::<ListTransactionsResponse<'_>>(&bytes, 2);
        assert_eq!((r.error_code, r.transaction_states.len()), (128, 0), "{pattern}");
    }
}

/// The core looks through all producers in several turns, and in between some go and others come.
#[test]
fn a_tool_finds_every_producer_of_a_partition() {
    let mut w = world(12);
    w.settings.most_producers = 5000;
    with_topic(&mut w);
    let mut sent = BTreeMap::new();
    let store = |w: &mut World, sent: &mut BTreeMap<_, _>, id: i64| {
        let (part, first, count) = ((id % PARTS as i64) as i32, if id % 5 == 0 { i32::MAX - 1 } else { 0 }, 1 + id % 3);
        let bytes = batch::build(&vec![(w.now.wall, &b"key"[..], &b"value"[..]); count as usize], id, 3, first);
        sent.insert(id, (part, ((first as i64 + count - 1) & i32::MAX as i64) as i32, w.now.wall));
        w.send(&produce(None, part, &bytes), 9)
    };
    let hear = |w: &mut World, number: u64| {
        let bytes = w.hear(number);
        assert_eq!(read::<ProduceResponse<'_>>(&bytes, 9).responses[0].partition_responses[0].error_code, 0);
    };
    for id in 0..5000 {
        let number = store(&mut w, &mut sent, id);
        hear(&mut w, number);
    }
    use describe_producers_request::*;
    let topics = vec![
        TopicRequest { name: TOPIC, partition_indexes: vec![2, 0, 1, 7, 2] },
        TopicRequest { name: "nothing", partition_indexes: vec![0] },
    ];
    let question = DescribeProducersRequest { topics };
    let mut next = 5000;
    for busy in (0..12).map(|round| round > 0) {
        let number = w.send(&question, 0);
        while busy && w.answers.iter().all(|a| a.0 != number) {
            store(&mut w, &mut sent, next);
            next += 1;
            w.turn();
        }
        let bytes = w.hear(number);
        let r: DescribeProducersResponse<'_> = read(&bytes, 0);
        while w.turn() {}
        w.answers.clear();
        let bytes = w.ask(&question, 0);
        let later: DescribeProducersResponse<'_> = read(&bytes, 0);
        assert_eq!(r.topics.iter().map(|t| t.name).collect::<Vec<_>>(), [TOPIC, "nothing"]);
        let errors: Vec<_> =
            r.topics.iter().flat_map(|t| &t.partitions).map(|p| (p.partition_index, p.error_code)).collect();
        assert_eq!(errors, [(2, 0), (0, 0), (1, 0), (7, 3), (2, 42), (0, 3)]);
        for (p, later) in r.topics[0].partitions.iter().zip(&later.topics[0].partitions).take(3) {
            let ids: Vec<i64> = p.active_producers.iter().map(|p| p.producer_id).collect();
            assert!(ids.is_sorted_by(|a, b| a < b), "one comes twice");
            // Those that are still there after the answer were there all the time.
            let mut stayed = later.active_producers.iter().map(|p| p.producer_id).filter(|id| *id < 5000);
            assert!(stayed.all(|id| ids.binary_search(&id).is_ok()), "one is missing");
            assert!(busy || ids.len() as i64 == (5000 - p.partition_index as i64 + PARTS as i64 - 1) / PARTS as i64);
            for p1 in &p.active_producers {
                let (part, last, time) = sent[&p1.producer_id];
                let expected = Producer {
                    producer_id: p1.producer_id,
                    producer_epoch: 3,
                    last_sequence: last,
                    last_timestamp: time,
                    coordinator_epoch: -1,
                    current_txn_start_offset: -1,
                };
                assert_eq!((part, p1), (p.partition_index, &expected));
            }
        }
    }
    assert!(next > 5010, "nobody came in between");
}

/// Whoever ends what is open in one partition ends all of the transaction, and its producer can begin again.
#[test]
fn a_tool_ends_a_transaction_as_a_whole() {
    let mut w = world(13);
    with_topic(&mut w);
    let id = begin(&mut w, "bills", 600_000, NEW).unwrap();
    let id = decide(&mut w, "bills", id, true).unwrap();
    assert_eq!((0..2).map(|part| send(&mut w, "bills", id, part, 0)).collect::<Vec<_>>(), [Ok(0), Ok(0)]);
    let began = describe(&mut w, &["bills"]).unwrap()[0].began;
    let shown = |state: &str, id, parts: &[i32]| {
        let (state, parts) = (state.into(), parts.to_vec());
        Shown { error: 0, state, id, timeout: 600_000, began, parts }
    };
    // From the journal alone, and from a snapshot.
    for again in 0..3 {
        w.pass(1000);
        assert_eq!(describe(&mut w, &["bills"]).unwrap(), [shown("Ongoing", id, &[0, 1])], "start {again}");
        let end = w.segments() + 2;
        let mut n = 1;
        while again == 1 && w.segments() < end {
            let bytes = build(&mut w, (0, n), None);
            w.ask(&produce(None, 2, &bytes), 12);
            n += 1;
        }
        w.end_with(End::Kill);
        w.start(true);
    }
    let p = producers(&mut w, 1).unwrap();
    assert_eq!((p.len(), p[0].producer_id, p[0].current_txn_start_offset, p[0].coordinator_epoch), (1, id.0, 0, 0));

    let mut end = |part, id, commit| end(&mut w, part, id, commit).unwrap();
    assert_eq!(end(7, id, false), 3);
    assert_eq!(end(1, id, true), 42, "only a producer can commit");
    assert_eq!(end(1, (id.0, id.1 - 1), false), 47);
    assert_eq!([end(2, id, false), end(1, (77, 0), false)], [0, 0], "nothing is open there");
    let all = describe(&mut w, &["", "bills", "nobody", "bills"]).unwrap();
    assert_eq!(all.iter().map(|t| t.error).collect::<Vec<_>>(), [42, 0, 105, 42], "a name counts once");
    assert_eq!(all[1], shown("Ongoing", id, &[0, 1]));
    assert_eq!(visible(&mut w, 0, 0).2, 0);

    let end = |w: &mut World, part, id| self::end(w, part, id, false).unwrap();
    assert_eq!(end(&mut w, 1, id), 0);
    let now = (id.0, id.1 + 1);
    for part in 0..2 {
        let (all, next, stable, high) = visible(&mut w, part, 0);
        assert_eq!((all.len(), next, stable, high), (0, 3, 3, 3), "{part} is not free");
        assert_eq!(producers(&mut w, part).unwrap()[0].current_txn_start_offset, -1);
    }
    assert_eq!(describe(&mut w, &["bills"]).unwrap(), [shown("CompleteAbort", now, &[])]);
    // Its producer hears of it, and goes on with the epoch that it has now.
    assert_eq!(send(&mut w, "bills", id, 0, 1), Err(47));
    assert_eq!(decide(&mut w, "bills", id, true), Err(90));
    assert_eq!(begin(&mut w, "bills", 600_000, id), Ok(now));
    assert_eq!(send(&mut w, "bills", now, 0, 0), Ok(1));
    assert_eq!(end(&mut w, 0, id), 47, "the new one is not meant");
    let next = decide(&mut w, "bills", now, true).unwrap();
    assert_eq!(visible(&mut w, 0, 0).0.len(), 1);
    // Also after its end the older epoch is wrong.
    assert_eq!([end(&mut w, 0, id), end(&mut w, 0, now), end(&mut w, 0, next)], [47, 0, 0]);
}

/// Somebody aborts without end, and some of it only after its records are in segments. The server forgets that again, and the records of others stay.
#[test]
fn what_was_aborted_takes_no_memory_for_long() {
    let mut w = world(15);
    with_topic(&mut w);
    let names: Vec<String> = (0..12).map(|n| format!("name {n}")).collect();
    let mut ids: Vec<_> = names.iter().map(|n| begin(&mut w, n, 600_000, NEW).unwrap()).collect();
    let (mut most, mut aborted, mut good) = (0, 0, 0);
    let (mut since, mut sent) = (vec![0; names.len()], vec![0; names.len()]);
    for round in 0..2500 {
        let n = round % names.len();
        // The first ones decide at once, the others when there are some more segments.
        let is_done = n < 4 || w.made() > since[n] + 1;
        send(&mut w, &names[n], ids[n], 0, sent[n]).unwrap();
        sent[n] += 1;
        if is_done {
            ids[n] = decide(&mut w, &names[n], ids[n], false).unwrap();
            (since[n], sent[n]) = (w.made(), 0);
            aborted += 1;
        }
        if round % 10 == 0 {
            let bytes = build(&mut w, (0, round as u64), None);
            w.ask(&produce(None, 0, &bytes), 12);
            good += 1;
            w.pass(20);
        }
        most = most.max(w.aborted());
    }
    for n in 0..names.len() {
        decide(&mut w, &names[n], ids[n], false).unwrap();
    }
    segments(&mut w, 3);
    for _ in 0..4 {
        w.pass(60_000);
        while w.turn() {}
    }
    assert_eq!(w.aborted(), 0, "something is never forgotten");
    // That is how much fits into the memory for batches, however long it goes on.
    assert!(most < 400 && aborted > 1000, "{most} of {aborted} were known at a time");
    assert_eq!(visible(&mut w, 0, 0).0.len(), good);
}

/// A producer may also send something that is not a part of its transaction. That counts, however the transaction ends.
#[test]
fn a_batch_outside_of_a_transaction_always_counts() {
    let mut w = world(16);
    with_topic(&mut w);
    let id = begin(&mut w, "bills", 600_000, NEW).unwrap();
    assert_eq!(send(&mut w, "bills", id, 0, 0), Ok(0));
    let mut plain = build(&mut w, (0, 5), Some((id, RECORDS)));
    plain[22] &= !0x10;
    let crc = crc32c::crc32c(&plain[21..]);
    plain[17..21].copy_from_slice(&crc.to_be_bytes());
    assert_eq!(store(&mut w, None, 0, &plain), Ok(3));
    assert_eq!(send(&mut w, "bills", id, 0, 2), Ok(2));
    decide(&mut w, "bills", id, false).unwrap();
    for round in 0..3 {
        assert_eq!(visible(&mut w, 0, 0), (vec![(3, (0, 5))], 9, 9, 9), "{round}");
        segments(&mut w, 3);
        w.pass(60_000);
        while w.turn() {}
        assert_eq!(visible(&mut w, 0, 0), (vec![(3, (0, 5))], 9, 9, 9), "{round}, from segments");
        w.end_with(End::Kill);
        w.start(true);
    }
}

/// Nobody waits long because one client reads where very much was aborted: an answer passes a part of it, and brings the client that far.
#[test]
fn one_answer_passes_only_so_much_that_was_aborted() {
    let mut w = world(17);
    // All of it stays in memory.
    w.settings.chunk = 32 << 20;
    with_topic(&mut w);
    let id = begin(&mut w, "bills", 600_000, NEW).unwrap();
    for n in 0..5000 {
        let mut bytes = batch::build(&[(w.now.wall, b"key", b"")], id.0, id.1, n);
        bytes[22] |= 0x10;
        let crc = crc32c::crc32c(&bytes[21..]);
        bytes[17..21].copy_from_slice(&crc.to_be_bytes());
        assert_eq!(store(&mut w, Some("bills"), 0, &bytes), Ok(n as i64));
    }
    decide(&mut w, "bills", id, false).unwrap();
    let ends: Vec<i64> = [0, 4097].map(|at| batches(&w.ask(&fetch(0, at, true, 1 << 20, 0), 11), at).1).into();
    assert_eq!(ends, [4097, 5000]);
}

/// What is told about a transaction with very many partitions comes in parts, and the answer has all of them.
#[test]
fn a_tool_sees_all_partitions_of_a_wide_transaction() {
    use add_partitions_to_txn_request::*;
    let mut w = world(18);
    w.settings.most_partitions = 10_000;
    with_topic(&mut w);
    let count = 9 * MOST as i32;
    let topic = create_topics_request::CreatableTopic {
        name: "wide",
        num_partitions: count,
        replication_factor: 1,
        ..Default::default()
    };
    let r = CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() };
    assert_eq!(read::<CreateTopicsResponse<'_>>(&w.ask(&r, 7), 7).topics[0].error_code, 0);
    let id = begin(&mut w, "bills", 600_000, NEW).unwrap();
    let r = AddPartitionsToTxnRequest {
        v3_and_below_transactional_id: "bills",
        v3_and_below_producer_id: id.0,
        v3_and_below_producer_epoch: id.1,
        v3_and_below_topics: vec![AddPartitionsToTxnTopic { name: "wide", partitions: (0..count).collect() }],
        ..Default::default()
    };
    w.ask(&r, 3);
    let bytes = w.ask(&DescribeTransactionsRequest { transactional_ids: vec!["bills"] }, 0);
    let r: DescribeTransactionsResponse<'_> = read(&bytes, 0);
    let topics = &r.transaction_states[0].topics;
    assert!(topics.iter().all(|t| t.topic == "wide"));
    let mut parts: Vec<i32> = topics.iter().flat_map(|t| t.partitions.clone()).collect();
    parts.sort_unstable();
    assert_eq!(parts, (0..count).collect::<Vec<_>>());
}

/// Whoever deletes records can let a partition begin inside of a transaction, and inside of a batch. If it is aborted, nobody gets the rest of it: not
/// from the memory, not from a segment, not after a start, and not when the segment is written again.
#[test]
fn a_partition_can_begin_inside_of_what_was_aborted() {
    use delete_records_request::*;
    // Some of these topics are compacted.
    for n in 0..16 {
        let (in_segments, deleted_first) = (n & 1 > 0, n & 2 > 0);
        let mut w = world(20 + n);
        with_topic(&mut w);
        let delete = |w: &mut World, offset| {
            let partitions = vec![DeleteRecordsPartition { partition_index: 0, offset }];
            let topics = vec![DeleteRecordsTopic { name: TOPIC, partitions }];
            let bytes = w.ask(&DeleteRecordsRequest { topics, timeout_ms: 1000 }, 1);
            let r: DeleteRecordsResponse<'_> = read(&bytes, 1);
            assert_eq!((r.topics[0].partitions[0].error_code, r.topics[0].partitions[0].low_watermark), (0, offset));
        };
        let id = begin(&mut w, "bills", 600_000, NEW).unwrap();
        (0..2).for_each(|n| assert_eq!(send(&mut w, "bills", id, 0, n), Ok(n as i64)));
        let last = build(&mut w, (0, 5), None);
        w.ask(&produce(None, 0, &last), 12);
        segments(&mut w, 3 * in_segments as u64);
        if deleted_first {
            delete(&mut w, 4);
            for _ in 0..3 * in_segments as u32 {
                w.pass(60_000);
                while w.turn() {}
            }
            assert_eq!(visible(&mut w, 0, 4), (Vec::new(), 4, 4, 9));
        }
        decide(&mut w, "bills", id, false).unwrap();
        let right = |w: &mut World, when: &str| {
            for from in 4 * (deleted_first || when != "at first") as i64..=6 {
                assert_eq!(visible(w, 0, from), (vec![(6, (0, 5))], 9, 9, 9), "{when}, from {from}, {n}");
            }
        };
        right(&mut w, "at first");
        if !deleted_first {
            delete(&mut w, 4);
            right(&mut w, "after records were deleted");
        }
        for round in 0..3 {
            segments(&mut w, 3);
            w.pass(60_000);
            while w.turn() {}
            right(&mut w, "from segments");
            if round < 2 {
                w.end_with(End::Kill);
                w.start(true);
                right(&mut w, "after a start");
            }
        }
        assert!(in_segments || w.aborted() == 0, "no segment has it, and it is not forgotten");
        // One segment more is not written again for so little, but when the records go, so does what is known about them.
        delete(&mut w, 9);
        w.pass(60_000);
        while w.turn() {}
        assert_eq!(w.aborted(), 0, "nobody can read it, and it is not forgotten");
    }
}

/// How long something lasts can be changed while the server runs.
#[test]
fn the_times_of_transactions_and_producers_can_be_set() {
    let mut w = world(14);
    with_topic(&mut w);
    assert_eq!(begin(&mut w, "flink", 3_600_000, NEW), Err(50));
    assert_eq!(set(&mut w, "transaction.max.timeout.ms", Some("3600000")), 0);
    let id = begin(&mut w, "flink", 3_600_000, NEW).unwrap();
    send(&mut w, "flink", id, 0, 0).unwrap();
    let other = begin(&mut w, "bills", 60_000, NEW).unwrap();
    send(&mut w, "bills", other, 0, 0).unwrap();
    decide(&mut w, "bills", other, true).unwrap();
    // What is open goes on with the time that it has.
    assert_eq!(set(&mut w, "transaction.max.timeout.ms", None), 0);
    assert_eq!(begin(&mut w, "late", 900_001, NEW), Err(50));

    let names = |w: &mut World| -> Vec<String> { list(w, &everything()).unwrap().into_iter().map(|n| n.0).collect() };
    let ids = |w: &mut World| -> Vec<i64> { producers(w, 0).unwrap().iter().map(|p| p.producer_id).collect() };
    let both = {
        let mut both = vec![id.0, other.0];
        both.sort_unstable();
        both
    };
    w.pass(20_000);
    assert_eq!((names(&mut w), ids(&mut w)), (vec!["bills".into(), "flink".into()], both.clone()));
    assert_eq!(set(&mut w, "transactional.id.expiration.ms", Some("30000")), 0);
    assert_eq!(set(&mut w, "producer.id.expiration.ms", Some("0")), 40);
    w.pass(5_000);
    assert_eq!(names(&mut w), ["bills", "flink"]);
    w.pass(10_000);
    // Whoever has a transaction open is not forgotten.
    assert_eq!((names(&mut w), ids(&mut w)), (vec!["flink".into()], both));
    assert_eq!(describe(&mut w, &["bills", ""]).unwrap().iter().map(|s| s.error).collect::<Vec<_>>(), [105, 42]);
    assert_eq!(decide(&mut w, "bills", other, true), Err(49));
    assert_eq!(set(&mut w, "producer.id.expiration.ms", Some("30000")), 0);
    assert_eq!(ids(&mut w), [id.0]);
    let end = w.segments() + 2;
    let mut n = 1;
    while w.segments() < end {
        let bytes = build(&mut w, (0, n), None);
        w.ask(&produce(None, 2, &bytes), 12);
        n += 1;
    }
    w.end_with(End::Kill);
    w.start(true);
    // Its next batch still has to be the next one.
    assert_eq!(send(&mut w, "flink", id, 0, 7), Err(45));
    assert_eq!(send(&mut w, "flink", id, 0, 1), Ok(2));
    assert!(decide(&mut w, "flink", id, true).is_ok());
}

/// Everybody hears only of what they may see, and only an administrator ends what belongs to others.
#[test]
fn a_tool_needs_the_right_for_what_it_asks() {
    use create_acls_request::AclCreation;
    let mut w = world(15);
    w.settings.admins = vec!["admin".into()];
    with_topic(&mut w);
    for name in ["mine-1", "other"] {
        let id = begin(&mut w, name, 60_000, NEW).unwrap();
        send(&mut w, name, id, 0, 0).unwrap();
    }
    let guest = |w: &mut World| {
        let r = DescribeTransactionsRequest { transactional_ids: vec!["mine-1", "other", "nobody"] };
        let number = w.send_from(GUEST, &r, 0);
        let bytes = w.hear(number);
        let r: DescribeTransactionsResponse<'_> = read(&bytes, 0);
        let names: Vec<_> = r.transaction_states.iter().map(|t| (t.error_code, t.topics.len())).collect();
        let number = w.send_from(GUEST, &everything(), 2);
        let bytes = w.hear(number);
        let r: ListTransactionsResponse<'_> = read(&bytes, 2);
        let listed: Vec<String> = r.transaction_states.iter().map(|t| t.transactional_id.into()).collect();
        use describe_producers_request::TopicRequest;
        let topics = [TOPIC, "nothing"].map(|name| TopicRequest { name, partition_indexes: vec![0] });
        let number = w.send_from(GUEST, &DescribeProducersRequest { topics: topics.into() }, 0);
        let bytes = w.hear(number);
        let r: DescribeProducersResponse<'_> = read(&bytes, 0);
        let all = r.topics.iter().flat_map(|t| &t.partitions);
        let writers: Vec<_> = all.map(|p| (p.error_code, p.active_producers.len())).collect();
        use write_txn_markers_request::*;
        let topics = vec![WritableTxnMarkerTopic { name: TOPIC, partition_indexes: vec![0] }];
        let marker = WritableTxnMarker { producer_id: 5, topics, ..Default::default() };
        let number = w.send_from(GUEST, &WriteTxnMarkersRequest { markers: vec![marker] }, 1);
        let bytes = w.hear(number);
        let r: WriteTxnMarkersResponse<'_> = read(&bytes, 1);
        (names, listed, writers, r.markers[0].topics[0].partitions[0].error_code)
    };
    let nothing = (vec![(53, 0); 3], vec![], vec![(29, 0); 2], 31);
    assert_eq!(guest(&mut w), nothing);
    let mut allow = |kind: Kind, resource_name, prefix, action: Action| {
        let creation = AclCreation {
            resource_type: kind as i8,
            resource_name,
            resource_pattern_type: if prefix { 4 } else { 3 },
            principal: "User:guest",
            host: "*",
            operation: action as i8,
            permission_type: 3,
        };
        let bytes = w.ask(&CreateAclsRequest { creations: vec![creation] }, 3);
        assert_eq!(read::<CreateAclsResponse<'_>>(&bytes, 3).results[0].error_code, 0);
        guest(&mut w)
    };
    // Whoever may see a name still does not hear of topics that are not theirs.
    let mut expected = nothing;
    (expected.0[0], expected.1) = ((0, 0), vec!["mine-1".to_string()]);
    assert_eq!(allow(Kind::Transaction, "mine-", true, Action::Describe), expected);
    expected.0[0].1 = 1;
    assert_eq!(allow(Kind::Topic, TOPIC, false, Action::Describe), expected);
    expected.2[0] = (0, 2);
    assert_eq!(allow(Kind::Topic, TOPIC, false, Action::Read), expected);
    expected.3 = 0;
    assert_eq!(allow(Kind::Cluster, "kafka-cluster", false, Action::Alter), expected);
}
