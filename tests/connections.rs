//! The real server with its sockets and threads, and many clients at once. What the core decides is tested in `simulation`.
mod broker;

use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    thread,
    time::Duration,
};
use velocior::{
    core::Settings,
    protocol::{
        batch,
        codec::Codec,
        messages::{join_group_request::*, offset_commit_request::*, sync_group_request::*, *},
        request,
        wire::{Message, Records},
    },
    server::{Options, start},
};

const TOPIC: &str = "t";
/// Twice as many connections as this are open all the time, spread over the threads of the server.
const CLIENTS: i32 = 48;
const RECORDS: i64 = 150;
/// Requests of a producer on their way at the same time.
const WINDOW: i64 = 5;

struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
    said: i32,
    heard: i32,
    /// What it says in place of a transaction.
    word: Option<&'static str>,
}

impl Client {
    fn new(server: SocketAddr) -> Client {
        let stream = TcpStream::connect(server).unwrap();
        stream.set_nodelay(true).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        Client { stream, buf: Vec::new(), said: 0, heard: 0, word: None }
    }

    fn say<'a>(&mut self, message: &impl Message<'a>, version: i16) {
        self.stream.write_all(&request::ask(message, version, self.said, "test")).unwrap();
        self.said += 1;
    }

    /// The next answer. It has to be the one for the oldest request that has none yet.
    fn hear<'a, M: Message<'a>>(&'a mut self, version: i16) -> M {
        let mut len = [0; 4];
        self.stream.read_exact(&mut len).expect("no answer");
        self.buf.resize(u32::from_be_bytes(len) as usize, 0);
        self.stream.read_exact(&mut self.buf).unwrap();
        let (number, message) = request::hear(&self.buf, version).expect("an answer that cannot be read");
        assert_eq!(number, self.heard, "an answer out of order");
        self.heard += 1;
        message
    }

    fn produce(&mut self, index: i32) {
        let records = batch::build(&[(now(), b"", b"content")], -1, -1, -1);
        self.produce_all(TOPIC, -1, [(index, &records[..])]);
    }

    fn produce_all<'a>(&mut self, name: &'a str, acks: i16, all: impl IntoIterator<Item = (i32, &'a [u8])>) {
        self.produce_as(name, acks, all, 7);
    }

    fn produce_as<'a>(
        &mut self,
        name: &'a str,
        acks: i16,
        all: impl IntoIterator<Item = (i32, &'a [u8])>,
        version: i16,
    ) {
        use produce_request::*;
        let data = |(index, b)| PartitionProduceData { index, records: Records::Here(b) };
        let topic =
            TopicProduceData { name, partition_data: all.into_iter().map(data).collect(), ..Default::default() };
        let (transactional_id, topic_data) = (self.word, vec![topic]);
        self.say(&ProduceRequest { transactional_id, acks, timeout_ms: 1000, topic_data }, version);
    }

    fn create(&mut self, name: &str, num_partitions: i32, configs: &[(&str, &str)]) {
        use create_topics_request::*;
        let configs = configs.iter().map(|(name, value)| CreatableTopicConfig { name, value: Some(value) }).collect();
        let topic = CreatableTopic { name, num_partitions, replication_factor: 1, configs, ..Default::default() };
        self.say(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        assert_eq!(self.hear::<CreateTopicsResponse<'_>>(5).topics[0].error_code, 0);
    }

    /// Where the oldest record without a confirmation is now.
    fn stored(&mut self) -> i64 {
        let r: ProduceResponse<'_> = self.hear(7);
        let p = &r.responses[0].partition_responses[0];
        assert_eq!(p.error_code, 0);
        p.base_offset
    }

    /// Waits for so many bytes.
    fn fetch(&mut self, partition: i32, fetch_offset: i64, min_bytes: i32) {
        let p = fetch_request::FetchPartition {
            partition,
            fetch_offset,
            partition_max_bytes: 1 << 20,
            ..Default::default()
        };
        let topics = vec![fetch_request::FetchTopic { topic: TOPIC, partitions: vec![p], ..Default::default() }];
        self.say(
            &FetchRequest { max_wait_ms: 60_000, min_bytes, max_bytes: 1 << 20, topics, ..Default::default() },
            11,
        );
    }

    /// The offset after the last record that came.
    fn fetched(&mut self) -> Option<i64> {
        let r: FetchResponse<'_> = self.hear(11);
        let Records::Here(records) = r.responses[0].partitions[0].records else { return None };
        batch::split(records).last().map(|b| b.0.end())
    }
}

fn now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

/// The server runs until the test program ends, so its folder stays there until the next time.
fn server(name: &str, settings: Settings) -> SocketAddr {
    let data = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&data);
    let options = Options {
        listen: ([127, 0, 0, 1], 0).into(),
        tls: None,
        users: None,
        data,
        threads: 4,
        memory: 64 << 20,
        settings,
        metrics: None,
    };
    let address = start(options).unwrap().0;
    let mut c = Client::new(address);
    c.create(TOPIC, CLIENTS, &[]);
    address
}

/// The slices are so small that nearly every request has to wait for its turn. All connections come from one address.
fn everybody_hears_what_they_asked_for(durable: bool) {
    let name = if durable { "disk" } else { "system" };
    let address = server(name, Settings { slice: 8, durable, chunk: 4 << 20, ..Default::default() });
    thread::scope(|s| {
        for n in 0..CLIENTS {
            s.spawn(move || {
                let mut c = Client::new(address);
                for i in 0..RECORDS + WINDOW {
                    if i >= WINDOW {
                        assert_eq!(c.stored(), i - WINDOW);
                    }
                    if i < RECORDS {
                        c.produce(n);
                    }
                }
            });
            s.spawn(move || {
                let (mut c, mut at) = (Client::new(address), 0);
                while at < RECORDS {
                    c.fetch(n, at, 1);
                    // Somebody else goes away while it waits.
                    let mut other = Client::new(address);
                    other.fetch(n, at, 1 << 20);
                    if at % 2 == 0 {
                        other.produce(n + CLIENTS);
                    }
                    drop(other);
                    at = c.fetched().unwrap_or(at);
                }
            });
        }
    });
}

#[test]
fn every_request_gets_its_own_answer() {
    everybody_hears_what_they_asked_for(false);
}

#[test]
fn every_request_gets_its_own_answer_from_the_disk() {
    everybody_hears_what_they_asked_for(true);
}

/// The system has to read the files from the disk again, as if other programs had needed its memory.
fn forget(folder: &std::path::Path) {
    for entry in std::fs::read_dir(folder).unwrap().flatten() {
        if entry.path().is_dir() {
            forget(&entry.path());
            continue;
        }
        // The server may have removed it in the meantime.
        let Ok(file) = std::fs::File::open(entry.path()) else { continue };
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            file.sync_data().unwrap();
            // SAFETY: a plain system call on an open file. It is only advice.
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
        let _ = file;
    }
}

/// Old records go from the file to the socket, and the server does not look at them. That has to work for clients that take their time, too.
#[test]
fn old_records_come_as_they_were_sent() {
    const ALL: i64 = 1000;
    // Each fetch gets so many of them.
    const EACH: i64 = 21;
    let batch = |n: i64| {
        let value: Vec<u8> =
            (0..6000).flat_map(|i| (n * 6000 + i).wrapping_mul(0x5851_f42d_4c95_7f2d).to_le_bytes()).collect();
        batch::build(&[(1, b"", &value)], -1, -1, -1)
    };
    let name = "old";
    let address = server(name, Settings { durable: false, chunk: 8 << 20, cache: 1 << 20, ..Default::default() });
    let mut c = Client::new(address);
    for n in 0..ALL {
        c.produce_all(TOPIC, -1, [(0, &batch(n)[..])]);
        if n >= WINDOW {
            c.stored();
        }
    }
    (0..WINDOW).for_each(|_| assert!(c.stored() < ALL));
    let is_right = |c: &mut Client, first: i64| {
        let r: FetchResponse<'_> = c.hear(11);
        let Records::Here(records) = r.responses[0].partitions[0].records else { panic!("no records") };
        let mut n = first;
        for (b, bytes) in batch::split(records) {
            assert!(b.base == n && bytes[batch::COVERED..] == batch(n)[batch::COVERED..], "record {n} is another one");
            n += 1;
        }
        // It may end one earlier, where a long piece ends. The last ones are still in memory, and an answer may end before them.
        assert!(n > first && (n >= first + EACH - 1 || first > ALL - 100), "{first} to {n}");
    };
    let folder = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    thread::scope(|s| {
        for reader in 0..12 {
            let folder = &folder;
            s.spawn(move || {
                let mut c = Client::new(address);
                let all: Vec<i64> = (reader * 7..ALL).step_by(EACH as usize).collect();
                // Some have many requests on their way, and most answers to them have to wait in the server.
                let window = if reader % 2 == 0 { 1 } else { 24 };
                for (i, first) in all.iter().enumerate() {
                    c.fetch(0, *first, 1);
                    if i >= window {
                        is_right(&mut c, all[i - window]);
                    }
                    if i % 10 == 0 && reader > 8 {
                        forget(folder);
                    }
                }
                all[all.len() - window..].iter().for_each(|first| is_right(&mut c, *first));
            });
        }
    });
}

fn broker_settings(c: &mut Client, set: &[(&str, Option<&str>)]) {
    use incremental_alter_configs_request::*;
    let configs = set
        .iter()
        .map(|&(name, value)| AlterableConfig { name, config_operation: i8::from(value.is_none()), value })
        .collect();
    let resources = vec![AlterConfigsResource { resource_type: 4, resource_name: "1", configs }];
    c.say(&IncrementalAlterConfigsRequest { resources, ..Default::default() }, 0);
    let r = c.hear::<IncrementalAlterConfigsResponse<'_>>(0);
    assert_eq!(r.responses[0].error_code, 0, "{r:?}");
}

#[test]
fn broker_defaults_apply_on_open_connections() {
    let addr = server("running-settings", Settings::default());
    let (mut admin, mut c) = (Client::new(addr), Client::new(addr));
    let count = |c: &mut Client, name: &str| {
        let topics = Some(vec![topic(name)]);
        c.say(&MetadataRequest { topics, allow_auto_topic_creation: true, ..Default::default() }, 9);
        let r = c.hear::<MetadataResponse<'_>>(9);
        (r.topics[0].partitions.len(), r.topics[0].error_code)
    };
    let put = |c: &mut Client, name: &str, size| {
        let data = batch::build(&[(now(), b"", &vec![7; size])], -1, -1, -1);
        c.produce_all(name, -1, [(0, &data[..])]);
        c.hear::<ProduceResponse<'_>>(7).responses[0].partition_responses[0].error_code
    };
    c.create("own", 1, &[("max.message.bytes", "1024")]);
    assert_eq!(put(&mut c, TOPIC, 200), 0);
    let (auto, partitions, limit) = ("auto.create.topics.enable", "num.partitions", "message.max.bytes");
    broker_settings(&mut admin, &[(auto, Some("false")), (partitions, Some("4")), (limit, Some("128"))]);
    assert_eq!(count(&mut c, "new"), (0, 3));
    assert_eq!(count(&mut c, TOPIC), (CLIENTS as usize, 0));
    c.create("explicit", -1, &[]);
    assert_eq!(count(&mut c, "explicit"), (4, 0));
    assert_eq!(put(&mut c, TOPIC, 200), 10);
    assert_eq!(put(&mut c, "explicit", 200), 10);
    assert_eq!(put(&mut c, TOPIC, 2), 0);
    assert_eq!(put(&mut c, "own", 200), 0);
    broker_settings(&mut admin, &[(auto, Some("true"))]);
    assert_eq!(count(&mut c, "new"), (4, 0));
    broker_settings(&mut admin, &[(auto, None), (partitions, None), (limit, None)]);
    assert_eq!(count(&mut c, "new"), (4, 0));
    assert_eq!(count(&mut c, "another"), (1, 0));
    assert_eq!(put(&mut c, TOPIC, 200), 0);
}

/// The limit for all topics together holds without waiting for the next check, which comes after five minutes. The records of a topic without a
/// limit of its own all stay.
#[test]
fn all_topics_together_stay_below_their_limit() {
    for (name, restore) in [("most", false), ("restore-most", true)] {
        check_budget(name, restore);
    }
}

fn check_budget(name: &str, restore: bool) {
    const MOST: u64 = 24 << 20;
    use list_offsets_request::*;
    let data = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&data);
    let settings = Settings { most: Some(MOST), chunk: 1 << 20, cache: 1 << 20, ..Default::default() };
    let log = data.join("log");
    let options = Options {
        listen: ([127, 0, 0, 1], 0).into(),
        tls: None,
        users: None,
        data,
        threads: 2,
        memory: 4 << 20,
        settings,
        metrics: None,
    };
    let c = &mut Client::new(start(options).unwrap().0);
    let key = "velocior.max.log.bytes";
    if restore {
        broker_settings(c, &[(key, Some("-1"))]);
    }
    c.create("first", 1, &[]);
    c.create("second", 1, &[]);
    c.create("stays", 1, &[("retention.ms", "-1")]);
    let batch = |len: usize| batch::build(&[(now(), b"", &vec![7; len])], -1, -1, -1);
    for n in 0..800 {
        let (name, len) = if n % 10 == 0 { ("stays", 20_000) } else { (["first", "second"][n % 2], 100_000) };
        c.produce_all(name, -1, [(0, &batch(len)[..])]);
        c.stored();
    }
    // The files with records, and all of them together.
    let sizes = || {
        let (mut records, mut all) = (0, 0);
        for f in std::fs::read_dir(&log).unwrap() {
            let f = f.unwrap();
            // It went between the list and the question.
            let Ok(m) = f.metadata() else { return (u64::MAX, u64::MAX) };
            all += m.len();
            let p = f.path();
            if p.extension().is_none_or(|e| e != "chunk") || p.with_extension("index").exists() {
                records += m.len();
            }
        }
        (records, all)
    };
    let start = |c: &mut Client, name: &str| {
        let partitions = vec![ListOffsetsPartition { partition_index: 0, current_leader_epoch: -1, timestamp: -2 }];
        let topics = vec![ListOffsetsTopic { name, partitions }];
        c.say(&ListOffsetsRequest { replica_id: -1, topics, ..Default::default() }, 7);
        c.hear::<ListOffsetsResponse<'_>>(7).topics[0].partitions[0].offset
    };
    if restore {
        assert_eq!((start(c, "first"), start(c, "second")), (0, 0));
        broker_settings(c, &[(key, None)]);
    }
    // While somebody writes, the server looks whenever a file is full, and does not count that one yet. After a change of the limit it counts them
    // all. Beside them it has files that are ready for the next records: the one that it writes to, two ahead, and up to eight that a large cleanup
    // left. Merging goes on for a moment.
    const FILE: u64 = 1 << 20;
    let most = if restore { MOST } else { MOST + FILE };
    let begin = std::time::Instant::now();
    loop {
        let (records, all) = sizes();
        if records <= most && all <= records + 11 * FILE {
            break;
        }
        assert!(begin.elapsed() < Duration::from_secs(20), "{name}: {records} bytes with records, {all} in all files");
        thread::sleep(Duration::from_millis(20));
    }
    // More than half of the records are gone, but none of the newest quarter, and as much of the one as of the other.
    let (first, second) = (start(c, "first") as f64 / 320.0, start(c, "second") as f64 / 400.0);
    assert!(first > 0.5 && first < 0.8 && (first - second).abs() < 0.04, "{first} and {second} of them are gone");
    assert_eq!(start(c, "stays"), 0);
}

/// A helper reads the large ones, and in the meantime nothing on the same connection may overtake them.
#[test]
fn large_requests_keep_their_place() {
    let mut c = Client::new(server("large", Settings { durable: false, ..Default::default() }));
    // One long batch, and many short ones after it. The last of them is damaged.
    let long = batch::build(&[(now(), b"", &vec![1; 1_000_000])], -1, -1, -1);
    let short = batch::build(&[(now(), b"", b"content"), (now(), b"", b"more")], -1, -1, -1);
    let mut damaged = [short.clone(), long.clone()];
    damaged.iter_mut().for_each(|b| *b.last_mut().unwrap() ^= 1);
    let mut all = vec![(0, &long[..])];
    all.extend(vec![(0, &short[..]); 20_000]);
    all.extend(damaged.iter().map(|b| (0, &b[..])));
    let names: Vec<String> = (0..50_000).map(|n| format!("nothing-{n}")).collect();
    for round in 0..3 {
        c.produce(0);
        c.produce_all(TOPIC, -1, all.iter().copied());
        c.produce(0);
        let topics = names.iter().map(|n| topic(n)).chain([topic(TOPIC), topic(TOPIC)]).collect();
        c.say(&MetadataRequest { topics: Some(topics), allow_auto_topic_creation: false, ..Default::default() }, 9);
        c.produce(0);

        let first = round * 40_004;
        assert_eq!(c.stored(), first);
        let r: ProduceResponse<'_> = c.hear(7);
        let parts = &r.responses[0].partition_responses;
        let errors = [parts[20_001].error_code, parts[20_002].error_code];
        assert_eq!((parts.len(), parts[0].base_offset, errors), (20_003, first + 1, [2, 2]));
        assert!((1..=20_000).all(|i| parts[i as usize].base_offset == first + 2 * i));
        assert_eq!(c.stored(), first + 40_002);
        let r: MetadataResponse<'_> = c.hear(9);
        // A name that is there twice is answered once.
        assert_eq!(r.topics.len(), 50_001);
        assert!(r.topics[..50_000].iter().all(|t| t.error_code == 3));
        assert_eq!((r.topics[50_000].name, r.topics[50_000].partitions.len()), (Some(TOPIC), CLIENTS as usize));
        assert_eq!(c.stored(), first + 40_003);
    }
    // What nobody can read ends the connection, after everything before it is answered.
    c.produce(0);
    c.stream.write_all(&(200_000u32).to_be_bytes()).unwrap();
    c.stream.write_all(&[&3i16.to_be_bytes()[..], &9i16.to_be_bytes(), &[255; 199_996]].concat()).unwrap();
    assert_eq!(c.stored(), 3 * 40_004);
    assert_eq!(c.stream.read(&mut [0; 1]).unwrap(), 0);
}

fn topic(name: &str) -> metadata_request::MetadataRequestTopic<'_> {
    metadata_request::MetadataRequestTopic { name: Some(name), ..Default::default() }
}

#[test]
fn a_producer_has_to_keep_to_the_rules_of_the_topic() {
    let mut c = Client::new(server("rules", Settings { durable: false, ..Default::default() }));
    // Far more than a busy machine needs between the look at the clock and the answer.
    let minute = [("message.timestamp.before.max.ms", "60000"), ("message.timestamp.after.max.ms", "60000")];
    let rules = [("max.message.bytes", "200"), ("cleanup.policy", "compact")];
    c.create("strict", 1, &[&minute[..], &rules].concat());
    c.create("stamped", 1, &[&minute[..], &[("message.timestamp.type", "LogAppendTime")]].concat());

    let now = now();
    let one = |time, size| batch::build(&[(time, b"key", &vec![1; size])], -1, -1, -1);
    let mut damaged = one(now, 10);
    *damaged.last_mut().unwrap() ^= 1;
    let all = [one(now, 10), one(now, 300), one(now - 300_000, 10), one(now + 300_000, 10), damaged, one(now, 20)];
    let mut result = |name, acks, partition| {
        c.produce_all(name, acks, all.iter().map(|b| (partition, &b[..])));
        let r: ProduceResponse<'_> = c.hear(7);
        let parts = &r.responses[0].partition_responses;
        parts.iter().map(|p| (p.error_code, p.base_offset, p.log_append_time_ms)).collect::<Vec<_>>()
    };
    let refused = |error| (error, -1, -1);
    let strict = [(0, 0, -1), refused(10), refused(32), refused(32), refused(2), (0, 1, -1)];
    assert_eq!(result("strict", -1, 0), strict);
    // Where the server sets the time, it does not matter what the producer thinks.
    let stamped = result("stamped", 1, 0);
    assert_eq!(
        stamped.iter().map(|r| (r.0, r.1)).collect::<Vec<_>>(),
        [(0, 0), (0, 1), (0, 2), (0, 3), (2, -1), (0, 4)]
    );
    assert!(stamped.iter().all(|r| r.0 != 0 || (now..now + 20_000).contains(&r.2)));
    let unknown = |error| [error, error, error, error, 2, error].map(refused);
    assert_eq!((result("strict", -1, 1), result("nothing", -1, 0)), (unknown(3).to_vec(), unknown(3).to_vec()));
    assert_eq!(result("strict", 2, 0), [refused(21); 6]);

    // What keeps the last record of each key cannot be cut off, or a key would be lost.
    let mut cut = |name| {
        use delete_records_request::*;
        let partitions = vec![DeleteRecordsPartition { partition_index: 0, offset: 1 }];
        let topics = vec![DeleteRecordsTopic { name, partitions }];
        c.say(&DeleteRecordsRequest { topics, timeout_ms: 1000 }, 1);
        let r: DeleteRecordsResponse<'_> = c.hear(1);
        (r.topics[0].partitions[0].error_code, r.topics[0].partitions[0].low_watermark)
    };
    assert_eq!((cut("strict"), cut("stamped")), ((44, -1), (0, 1)));
}

/// Compaction keeps the last record of each key, so one without a key could never go. Long and compressed batches are looked through by a helper, and the
/// order of the batches of a connection stays the same.
#[test]
fn a_compacted_topic_takes_no_record_without_a_key() {
    let mut c = Client::new(server("keys", Settings { durable: false, ..Default::default() }));
    c.create("compacted", 1, &[("cleanup.policy", "compact")]);
    c.create("other", 1, &[]);
    let time = now();
    let build = |last_has_a_key: bool, count: usize| {
        let mut b = batch::build(&vec![(time, &b"key"[..], &b"some value"[..]); count], -1, -1, -1);
        if !last_has_a_key {
            // One more record, with -1 as the length of its key and nothing else. Its number is written with three bytes.
            let n = count as u32 * 2;
            let place = [n as u8 | 0x80, (n >> 7) as u8 | 0x80, (n >> 14) as u8];
            b.extend_from_slice(&[[16, 0, 0].as_slice(), &place, &[1, 1, 0]].concat());
            let (len, count) = (b.len() as i32 - 12, count as i32);
            b[8..12].copy_from_slice(&len.to_be_bytes());
            b[23..27].copy_from_slice(&count.to_be_bytes());
            b[57..61].copy_from_slice(&(count + 1).to_be_bytes());
            let crc = crc32c::crc32c(&b[batch::COVERED..]);
            b[17..21].copy_from_slice(&crc.to_be_bytes());
        }
        b
    };
    let mut all = Vec::new();
    for (good, count) in [(true, 1), (false, 1), (true, 5000), (false, 5000), (true, 2)] {
        let plain = build(good, count);
        all.extend(Codec::ALL.map(|codec| (good, count, batch::pack(&plain, codec).unwrap())));
        all.push((good, count, plain));
    }
    for (name, takes_all) in [("compacted", false), ("other", true)] {
        // Everything is on its way before the first answer is read.
        all.iter().for_each(|b| c.produce_as(name, -1, [(0, &b.2[..])], 8));
        let mut next = 0;
        for (good, count, b) in &all {
            let r: ProduceResponse<'_> = c.hear(8);
            let p = &r.responses[0].partition_responses[0];
            let stored = *good || takes_all;
            let expected = if stored { (0, next) } else { (87, -1) };
            assert_eq!((p.error_code, p.base_offset), expected, "{name}: {good} {count}, {} bytes", b.len());
            // The producer learns which record it was, so that it does not blame the others.
            let wrong: Vec<_> = p.record_errors.iter().map(|e| e.batch_index).collect();
            assert_eq!(wrong, if stored { vec![] } else { vec![*count as i32] });
            next += if stored { *count as i64 + !good as i64 } else { 0 };
        }
    }
    // A few bytes can hold very many such records. An answer names so many of them and no more, however the batches are packed.
    let bare = batch::build_any(&vec![(time, None, None); batch::NAMED - 10], -1, -1, -1);
    for codec in [None, Some(Codec::Zstd)] {
        let b = codec.map_or(bare.clone(), |codec| batch::pack(&bare, codec).unwrap());
        c.produce_as("compacted", -1, [(0, &b[..]), (0, &all[0].2[..]), (0, &b[..]), (0, &b[..])], 8);
        let r: ProduceResponse<'_> = c.hear(8);
        let found: Vec<_> =
            r.responses[0].partition_responses.iter().map(|p| (p.error_code, p.record_errors.len())).collect();
        assert_eq!(found, [(87, batch::NAMED - 10), (0, 0), (87, 10), (87, 0)]);
    }
}

/// Nobody writes any more, and the records are far too few to fill a chunk of the journal. Still only the newest record of each key is there soon,
/// because the topic says that older ones may not stay for long.
#[test]
fn a_quiet_server_compacts_in_time() {
    let mut c = Client::new(server("quiet-compact", Settings { durable: false, ..Default::default() }));
    let settings =
        [("cleanup.policy", "compact"), ("max.compaction.lag.ms", "100"), ("min.cleanable.dirty.ratio", "1")];
    c.create("newest", 1, &settings);
    let mut wanted = std::collections::BTreeMap::new();
    for n in 0..400i64 {
        // Every fourth record has a key that no other one has. The first key is deleted at the end.
        let key = if n % 4 == 3 { n } else { n % 4 };
        let (name, value) = (key.to_string(), if n == 396 { None } else { Some(vec![n as u8; 200]) });
        let b = batch::build_any(&[(now(), Some(name.as_bytes()), value.as_deref())], -1, -1, -1);
        c.produce_all("newest", -1, [(0, &b[..])]);
        assert_eq!(c.stored(), n);
        wanted.insert(key, (n, value));
    }
    let mut wanted: Vec<_> = wanted.into_iter().map(|(key, (n, value))| (n, key.to_string(), value)).collect();
    wanted.sort();
    let begin = std::time::Instant::now();
    loop {
        let (mut found, mut next) = (Vec::new(), 0);
        while next < 400 {
            let p = fetch_request::FetchPartition {
                fetch_offset: next,
                partition_max_bytes: 1 << 20,
                ..Default::default()
            };
            let topics = vec![fetch_request::FetchTopic { topic: "newest", partitions: vec![p], ..Default::default() }];
            c.say(
                &FetchRequest { max_wait_ms: 1000, min_bytes: 1, max_bytes: 1 << 20, topics, ..Default::default() },
                11,
            );
            let r: FetchResponse<'_> = c.hear(11);
            let Records::Here(records) = r.responses[0].partitions[0].records else { panic!("nothing from {next} on") };
            for (b, bytes) in batch::split(records) {
                let text = |b: &[u8]| String::from_utf8(b.to_vec()).unwrap();
                let records = batch::records(bytes).filter(|_| !b.is_empty());
                found.extend(records.map(|r| (r.offset, text(r.key.unwrap()), r.value.map(<[u8]>::to_vec))));
                next = b.end();
            }
        }
        if found == wanted {
            return;
        }
        assert!(found.len() == 400, "{} records are there", found.len());
        assert!(begin.elapsed() < Duration::from_secs(40), "all of them are still there");
        thread::sleep(Duration::from_millis(200));
    }
}

/// What copies another server says a secret word, and only with it a batch goes to the offsets it brings along. Nobody else can store anything
/// until the copy ends.
#[test]
fn only_a_copy_decides_where_its_batches_go() {
    let batch = |base: i64, keep: fn(i64) -> bool| {
        let mut b = batch::build(&[(now(), b"key".as_slice(), b"value".as_slice()); 3], -1, -1, -1);
        b[..8].copy_from_slice(&base.to_be_bytes());
        b[12..16].copy_from_slice(&5i32.to_be_bytes());
        batch::thin(&b, keep)
    };
    let (whole, thin, empty) = (batch(40, |_| true), batch(43, |o| o != 44), batch(46, |_| false));
    let send = |c: &mut Client, word, b: &[u8]| {
        c.word = word;
        c.produce_all(TOPIC, -1, [(0, b), (1, b)]);
        let r: ProduceResponse<'_> = c.hear(7);
        let [a, b] = [0, 1].map(|i| &r.responses[0].partition_responses[i]);
        assert_eq!((a.error_code, a.base_offset), (b.error_code, b.base_offset));
        (a.error_code, a.base_offset)
    };

    let mut c = Client::new(server("alone", Settings { durable: false, ..Default::default() }));
    assert_eq!([None, Some("word")].map(|word| send(&mut c, word, &whole)), [(0, 0), (0, 3)]);
    for word in [None, Some("word")] {
        assert_eq!([&thin, &empty].map(|b| send(&mut c, word, b)), [(87, -1); 2]);
    }
    assert_eq!(send(&mut c, None, &whole), (0, 6));

    let follower = Some("word".into());
    let mut c = Client::new(server("copy", Settings { follower, durable: false, ..Default::default() }));
    let refused = |c: &mut Client| {
        for word in [None, Some("other"), Some("")] {
            assert_eq!([&whole, &thin, &empty].map(|b| send(c, word, b)), [(6, -1); 3]);
        }
    };
    refused(&mut c);
    // The first batch may begin anywhere, the others only where the one before ends.
    let (hole, early) = (batch(44, |_| true), batch(37, |_| true));
    let all = [&whole, &whole, &hole, &early, &thin, &empty, &thin, &whole, &empty];
    let results = all.map(|b| send(&mut c, Some("word"), b));
    assert_eq!(results, [(0, 40), (0, 40), (1, -1), (1, -1), (0, 43), (0, 46), (0, 43), (0, 40), (0, 46)]);
    refused(&mut c);
    for partition in [0, 1] {
        c.fetch(partition, 40, 1);
        let r: FetchResponse<'_> = c.hear(11);
        let p = &r.responses[0].partitions[0];
        let Records::Here(records) = p.records else { panic!("nothing is there") };
        let found: Vec<_> =
            batch::split(records).map(|(b, bytes)| (b.base, b.end(), b.records, &bytes[12..16])).collect();
        assert_eq!((p.log_start_offset, p.high_watermark), (40, 49));
        // The epoch is the one that the metadata here says, not the one of the source.
        assert_eq!(found, [(40, 43, 3, &[0; 4][..]), (43, 46, 2, &[0; 4]), (46, 49, 0, &[0; 4])]);
    }
}

/// Kafka's older clients get their id with the first answer. Whoever hangs up before that cannot come back, so nobody has to wait for them.
/// Kafka's tools show the version of a cluster and who leads its controllers.
#[test]
fn the_tools_of_kafka_see_a_version_and_a_leader() {
    let mut c = Client::new(server("tools", Settings::default()));
    c.say(&ApiVersionsRequest { client_software_name: "test", client_software_version: "1", ..Default::default() }, 4);
    let about: ApiVersionsResponse = c.hear(4);
    let can: Vec<_> = about.supported_features.iter().map(|f| (f.name, f.min_version, f.max_version)).collect();
    let does: Vec<_> =
        about.finalized_features.iter().map(|f| (f.name, f.min_version_level, f.max_version_level)).collect();
    assert_eq!(can, [("group.version", 1, 1), ("metadata.version", 33, 33), ("transaction.version", 2, 2)]);
    assert_eq!(does, can);
    assert_eq!((about.error_code, about.finalized_features_epoch), (0, 0));

    // How far the decisions have come on the disk, or the error for a question about anything else.
    let quorum = |c: &mut Client, topic_name: &str, partitions: &[i32]| -> Result<i64, Vec<i16>> {
        use describe_quorum_request::*;
        let partitions = partitions.iter().map(|&partition_index| PartitionData { partition_index }).collect();
        c.say(&DescribeQuorumRequest { topics: vec![TopicData { topic_name, partitions }] }, 2);
        let r: DescribeQuorumResponse = c.hear(2);
        let all = &r.topics[0].partitions;
        if all.iter().any(|p| p.error_code != 0) {
            assert!(r.nodes.is_empty() && all.iter().all(|p| p.current_voters.is_empty() && p.leader_id == 0));
            return Err(all.iter().map(|p| p.error_code).collect());
        }
        let ([p], [node]) = (&all[..], &r.nodes[..]) else { panic!("one partition on one server: {r:?}") };
        let [voter] = &p.current_voters[..] else { panic!("one vote: {p:?}") };
        assert_eq!(
            (p.leader_id, voter.replica_id, voter.log_end_offset),
            (node.node_id, node.node_id, p.high_watermark)
        );
        assert!((now() - voter.last_fetch_timestamp).abs() < 60_000, "{voter:?}");
        Ok(p.high_watermark)
    };
    let before = quorum(&mut c, "__cluster_metadata", &[0]).unwrap();
    c.create("orders", 1, &[]);
    assert!(quorum(&mut c, "__cluster_metadata", &[0]).unwrap() > before);
    assert_eq!(quorum(&mut c, "__cluster_metadata", &[1]), Err(vec![3]));
    assert_eq!(quorum(&mut c, "__cluster_metadata", &[0, 1]), Err(vec![3, 3]));
    assert_eq!(quorum(&mut c, "orders", &[0]), Err(vec![3]));
}

#[test]
fn whoever_hangs_up_while_joining_is_not_waited_for() {
    let address = server("members", Settings { durable: false, ..Default::default() });
    let (mut lost, mut member, mut c) = (Client::new(address), Client::new(address), Client::new(address));
    let protocols = vec![JoinGroupRequestProtocol { name: "range", metadata: b"topics" }];
    let join = JoinGroupRequest {
        group_id: "g",
        session_timeout_ms: 30_000,
        rebalance_timeout_ms: 30_000,
        protocol_type: "consumer",
        protocols,
        ..Default::default()
    };
    (0..50).for_each(|_| lost.say(&join, 1));
    let joined = |c: &mut Client| {
        c.say(&DescribeGroupsRequest { groups: vec!["g"], ..Default::default() }, 0);
        c.hear::<DescribeGroupsResponse<'_>>(0).groups[0].members.len()
    };
    while joined(&mut c) == 0 {}
    drop(lost);

    member.say(&join, 1);
    let r: JoinGroupResponse<'_> = member.hear(1);
    assert_eq!((r.error_code, r.members.len()), (0, 1));
    let (generation_id, member_id) = (r.generation_id, r.member_id.to_owned());
    let assignments = vec![SyncGroupRequestAssignment { member_id: &member_id, assignment: b"all" }];
    c.say(
        &SyncGroupRequest { group_id: "g", generation_id, member_id: &member_id, assignments, ..Default::default() },
        0,
    );
    assert_eq!(c.hear::<SyncGroupResponse<'_>>(0).assignment, b"all");
    for _ in 0..10 {
        thread::sleep(Duration::from_millis(50));
        c.say(&HeartbeatRequest { group_id: "g", generation_id, member_id: &member_id, ..Default::default() }, 0);
        assert_eq!(c.hear::<HeartbeatResponse>(0).error_code, 0, "somebody disturbs the group");
    }
}

fn program(data: &std::path::Path, options: &[&str]) -> (broker::Running, SocketAddr) {
    let mut server = broker::start(
        std::process::Command::new(env!("CARGO_BIN_EXE_velocior"))
            .args(["--listen", "127.0.0.1:0", "--data"])
            .arg(data)
            .args(options),
    );
    let mut line = String::new();
    std::io::BufRead::read_line(&mut std::io::BufReader::new(server.0.stdout.take().unwrap()), &mut line).unwrap();
    let address = line.split(' ').nth(2).unwrap().parse().unwrap();
    (server, address)
}

/// The program with these options, asked for a topic that is not there: how many partitions it has a moment later, and what the last answer says.
fn asked_for_a_new_topic(name: &str, options: &[&str]) -> (usize, i16) {
    let data = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&data);
    let (_server, address) = program(&data, options);
    let mut c = Client::new(address);
    let mut seen = (0, 0);
    for _ in 0..50 {
        let topics = Some(vec![topic("new")]);
        c.say(&MetadataRequest { topics, allow_auto_topic_creation: true, ..Default::default() }, 9);
        let answer = c.hear::<MetadataResponse<'_>>(9);
        seen = (answer.topics[0].partitions.len(), answer.topics[0].error_code);
        if seen.0 > 0 {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    seen
}

/// A topic that is made because somebody asks for it has as many partitions as the option says.
#[test]
fn the_option_says_how_many_partitions_a_new_topic_has() {
    assert_eq!(asked_for_a_new_topic("partitions", &["--partitions", "3"]), (3, 0));
}

/// Without topics on demand, a client that asks for a topic with a typing error in its name is told that it is not there.
#[test]
fn a_topic_is_only_made_on_demand_if_the_server_may() {
    assert_eq!(asked_for_a_new_topic("on-demand", &["--auto-create", "yes"]), (1, 0));
    assert_eq!(asked_for_a_new_topic("not-on-demand", &["--auto-create", "no"]), (0, 3));
}

#[test]
fn options_with_a_wrong_value_stop_the_start() {
    for wrong in [
        ["--partitions", "0"],
        ["--partitions", "-1"],
        ["--partitions", "many"],
        ["--partitions", "4000000000"],
        ["--auto-create", "maybe"],
    ] {
        let end =
            std::process::Command::new(env!("CARGO_BIN_EXE_velocior")).args(wrong).arg("--help").output().unwrap();
        assert_eq!(end.status.code(), Some(2), "{wrong:?}");
    }
}

/// Whoever asks what they may do hears the same as from Kafka without access lists.
#[test]
fn everybody_may_do_everything() {
    let mut c = Client::new(server("operations", Settings { durable: false, ..Default::default() }));
    c.create("orders", 1, &[]);
    let offset = OffsetCommitRequestTopic {
        name: "orders",
        partitions: vec![OffsetCommitRequestPartition::default()],
        ..Default::default()
    };
    c.say(&OffsetCommitRequest { group_id: "g", topics: vec![offset], ..Default::default() }, 8);
    assert_eq!(c.hear::<OffsetCommitResponse<'_>>(8).topics[0].partitions[0].error_code, 0);
    // Kafka 4.4 says so to its own client library. Whoever does not ask gets the lowest number.
    for (asks, on_topic, on_cluster, on_group) in [(true, 3576, 8096, 3400), (false, i32::MIN, i32::MIN, i32::MIN)] {
        let r = MetadataRequest {
            topics: Some(vec![topic("orders")]),
            include_topic_authorized_operations: asks,
            include_cluster_authorized_operations: asks,
            ..Default::default()
        };
        c.say(&r, 8);
        let r: MetadataResponse<'_> = c.hear(8);
        assert_eq!((r.topics[0].topic_authorized_operations, r.cluster_authorized_operations), (on_topic, on_cluster));
        c.say(&DescribeClusterRequest { include_cluster_authorized_operations: asks, ..Default::default() }, 0);
        assert_eq!(c.hear::<DescribeClusterResponse<'_>>(0).cluster_authorized_operations, on_cluster);
        let r = DescribeGroupsRequest { groups: vec!["g"], include_authorized_operations: asks };
        c.say(&r, 5);
        assert_eq!(c.hear::<DescribeGroupsResponse<'_>>(5).groups[0].authorized_operations, on_group);
    }
}

/// Clients hear which cluster this is. It is the one that the file in the data folder names, also after a restart, and another folder is another cluster.
#[test]
fn a_cluster_keeps_its_identity() {
    let home = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("identity");
    let _ = std::fs::remove_dir_all(&home);
    let said = |data: &str| {
        let data = home.join(data);
        let (server, address) = program(&data, &[]);
        let mut c = Client::new(address);
        c.say(&MetadataRequest { topics: Some(Vec::new()), ..Default::default() }, 9);
        let id = c.hear::<MetadataResponse<'_>>(9).cluster_id.unwrap().to_string();
        c.say(&DescribeClusterRequest::default(), 0);
        assert_eq!(c.hear::<DescribeClusterResponse<'_>>(0).cluster_id, id);
        drop(server);
        assert!(std::fs::read_to_string(data.join("identity")).unwrap().contains(&format!("\ncluster {id}\n")), "{id}");
        id
    };
    let id = said("one");
    assert_eq!(id.len(), 22);
    assert_eq!(said("one"), id);
    assert_ne!(said("two"), id);
}

#[test]
fn even_an_unknown_version_reports_only_enabled_group_protocols() {
    let settings = Settings {
        group_config: vec![("group.coordinator.rebalance.protocols".into(), "classic".into())],
        ..Settings::default()
    };
    let mut c = Client::new(server("classic-only", settings));
    for version in [0, i16::MAX] {
        c.say(&ApiVersionsRequest::default(), version);
        let reply: ApiVersionsResponse = c.hear(0);
        assert_eq!(reply.error_code, if version == 0 { 0 } else { 35 });
        assert!(reply.api_keys.iter().any(|api| api.api_key == 11));
        assert!(!reply.api_keys.iter().any(|api| matches!(api.api_key, 68 | 69)));
    }
}

/// A whole round of local answers can finish before some of the ready clients get a turn.
/// They must still get their answers without having to send anything else.
#[cfg(unix)]
#[test]
fn a_read_left_for_the_next_round_still_gets_its_answer() {
    let data = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("next-round");
    let _ = std::fs::remove_dir_all(&data);
    let (server, address) = program(&data, &["--threads", "1"]);
    let mut clients: Vec<_> = (0..512).map(|_| Client::new(address)).collect();
    for c in &mut clients {
        c.say(&ApiVersionsRequest::default(), 0);
        assert_eq!(c.hear::<ApiVersionsResponse>(0).error_code, 0);
    }
    // All requests are ready together, independent of which process runs first.
    let pid = server.0.id() as libc::pid_t;
    let mut status = 0;
    // SAFETY: the child belongs to this test and the status points at a live integer.
    unsafe {
        assert_eq!(libc::kill(pid, libc::SIGSTOP), 0);
        assert_eq!(libc::waitpid(pid, &mut status, libc::WUNTRACED), pid);
    }
    assert!(libc::WIFSTOPPED(status));
    for c in &mut clients {
        c.say(&ApiVersionsRequest::default(), 0);
    }
    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
    for c in &mut clients {
        assert_eq!(c.hear::<ApiVersionsResponse>(0).error_code, 0);
    }
}

#[test]
fn a_group_lookup_makes_one_internal_partition_even_without_auto_creation() {
    let addr = server("coordinator", Settings { auto_create: false, partitions: 9, ..Default::default() });
    let mut c = Client::new(addr);
    let find = FindCoordinatorRequest { key: "one", ..Default::default() };
    for _ in 0..2 {
        c.say(&find, 0);
        assert_eq!(c.hear::<FindCoordinatorResponse<'_>>(0).error_code, 0);
    }
    let mut other = Client::new(addr);
    for name in ["__transaction_state", "__share_group_state", "__orders"] {
        other.create(name, 2, &[]);
    }
    let names = ["__consumer_offsets", "__transaction_state", "__share_group_state", "__orders"];
    for v in [1, 9, 12] {
        let topics = Some(names.iter().map(|name| topic(name)).collect());
        other.say(&MetadataRequest { topics, ..Default::default() }, v);
        let reply: MetadataResponse<'_> = other.hear(v);
        assert_eq!(reply.topics.len(), names.len());
        for (i, t) in reply.topics.iter().enumerate() {
            assert_eq!(t.name, Some(names[i]));
            assert_eq!(t.error_code, 0, "version {v}, {}", names[i]);
            assert_eq!(t.is_internal, i < 3);
            assert_eq!(t.partitions.len(), if i == 0 { 1 } else { 2 });
        }
    }
}

/// A partition read from a segment must share the answer with all the others. Only the first batch can be larger.
#[test]
fn old_records_and_new_ones_share_one_fetch_limit() {
    let settings = Settings { chunk: 1 << 20, cache: 1 << 20, recent: 0, ..Default::default() };
    let mut c = Client::new(server("fetch-limit", settings));
    let b = batch::build(&[(now(), b"", &[1; 64 << 10])], -1, -1, -1);
    // The first two partitions leave the cache while the third stays in it.
    for i in [0, 1] {
        c.produce_all(TOPIC, -1, [(i, &b[..])]);
        assert_eq!(c.stored(), 0);
    }
    for _ in 0..64 {
        c.produce_all(TOPIC, -1, [(3, &b[..])]);
        c.stored();
    }
    c.produce_all(TOPIC, -1, [(2, &b[..])]);
    assert_eq!(c.stored(), 0);
    let size = b.len() as i32;
    for (order, max_bytes, partition_max_bytes) in [
        ([0, 1, 2], size + 1, size * 3),
        ([2, 0, 1], size + 1, size * 3),
        ([0, 1, 2], size + 1, 1),
        ([0, 2, 1], size + 1, 1),
        ([0, 1, 2], 1, 1),
        ([2, 1, 0], size * 3, size),
    ] {
        let partitions = order
            .into_iter()
            .map(|partition| fetch_request::FetchPartition { partition, partition_max_bytes, ..Default::default() })
            .collect();
        let topics = vec![fetch_request::FetchTopic { topic: TOPIC, partitions, ..Default::default() }];
        c.say(&FetchRequest { max_bytes, topics, ..Default::default() }, 11);
        let r: FetchResponse<'_> = c.hear(11);
        let lengths: Vec<_> = r.responses[0]
            .partitions
            .iter()
            .map(|p| {
                assert_eq!(p.error_code, 0);
                let Records::Here(records) = p.records else { panic!("missing records") };
                records.len() as i32
            })
            .collect();
        let expected = if max_bytes == size * 3 { [size; 3] } else { [size, 0, 0] };
        assert_eq!(lengths, expected, "{order:?} max {max_bytes} per partition {partition_max_bytes}");
    }
}
