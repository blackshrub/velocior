//! One server copies another with `--follow`, as a program of its own that can be killed at any time.
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicI16, AtomicUsize, Ordering::Relaxed},
    },
    thread::{sleep, spawn},
    time::{Duration, Instant},
};
use velocior::{
    core::Settings,
    follow,
    protocol::{
        batch,
        messages::*,
        request,
        wire::{Message, Records},
    },
    server::{Options, start},
};

const TOPICS: [&str; 3] = ["orders", "clicks", "a.b"];
const PARTS: i32 = 3;

fn call<'a, 'b, M: Message<'a>>(to: &mut TcpStream, buf: &'a mut Vec<u8>, ask: &impl Message<'b>, v: i16) -> M {
    to.write_all(&request::ask(ask, v, 1, "test")).unwrap();
    let mut len = [0; 4];
    to.read_exact(&mut len).unwrap();
    buf.resize(u32::from_be_bytes(len) as usize, 0);
    to.read_exact(buf).unwrap();
    request::hear(buf, v).unwrap().1
}

fn create(to: SocketAddr) {
    use create_topics_request::*;
    let topic = |name| CreatableTopic { name, num_partitions: PARTS, replication_factor: 1, ..Default::default() };
    let ask = CreateTopicsRequest { topics: TOPICS.map(topic).into(), timeout_ms: 1000, ..Default::default() };
    let (mut c, mut buf) = (TcpStream::connect(to).unwrap(), Vec::new());
    assert!(call::<CreateTopicsResponse<'_>>(&mut c, &mut buf, &ask, 5).topics.iter().all(|t| t.error_code == 0));
}

fn put(to: &mut TcpStream, word: Option<&str>, name: &str, index: i32, b: &[u8]) {
    use produce_request::*;
    let partition_data = vec![PartitionProduceData { index, records: Records::Here(b) }];
    let topic_data = vec![TopicProduceData { name, partition_data, ..Default::default() }];
    let ask = ProduceRequest { transactional_id: word, acks: -1, timeout_ms: 1000, topic_data };
    let mut buf = Vec::new();
    let r: ProduceResponse<'_> = call(to, &mut buf, &ask, 7);
    assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
}

/// Where a partition begins and ends, and every batch with records: its offset and all that its checksum covers.
type Found = (i64, i64, BTreeMap<i64, Vec<u8>>);

fn read(from: SocketAddr, topic: &str, partition: i32) -> Option<Found> {
    use fetch_request::*;
    let (mut c, mut buf) = (TcpStream::connect(from).ok()?, Vec::new());
    let (mut at, mut start, mut all) = (0, None, BTreeMap::new());
    loop {
        let p = FetchPartition { partition, fetch_offset: at, partition_max_bytes: 1 << 20, ..Default::default() };
        let topics = vec![FetchTopic { topic, partitions: vec![p], ..Default::default() }];
        let ask = FetchRequest { max_bytes: 1 << 20, topics, ..Default::default() };
        let r: FetchResponse<'_> = call(&mut c, &mut buf, &ask, 11);
        let p = &r.responses[0].partitions[0];
        if p.error_code == 3 {
            return None;
        }
        if start.is_none() && at < p.log_start_offset {
            (at, start) = (p.log_start_offset, Some(p.log_start_offset));
            continue;
        }
        assert_eq!(p.error_code, 0, "{topic} {partition} at {at}");
        if let Records::Here(bytes) = p.records {
            for (b, one) in batch::split(bytes) {
                assert!(b.base == at, "{topic} {partition}: after {at} comes {}", b.base);
                at = b.end();
                if b.records > 0 {
                    all.insert(b.base, one[17..].to_vec());
                }
            }
        }
        if at >= p.high_watermark {
            return Some((start.unwrap_or(p.log_start_offset), at, all));
        }
    }
}

struct Program(Child, SocketAddr, PathBuf);

impl Program {
    fn start(data: &Path, source: Option<SocketAddr>) -> Program {
        // The port has to be free again before the program starts.
        let address = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        Program::start_at(address, data, source)
    }

    fn start_at(address: SocketAddr, data: &Path, source: Option<SocketAddr>) -> Program {
        let out = data.with_extension("out");
        let file = std::fs::File::options().create(true).append(true).open(&out).unwrap();
        let mut c = Command::new(env!("CARGO_BIN_EXE_velocior"));
        c.args(["--listen", &address.to_string(), "--threads", "2", "--data"])
            .arg(data)
            .stdout(file)
            .stderr(Stdio::inherit());
        if let Some(source) = source {
            c.args(["--follow", &source.to_string()]);
        }
        let p = Program(c.spawn().unwrap(), address, out);
        until("the program is ready", || TcpStream::connect(address).is_ok());
        p
    }
}

/// As kill -9 does it.
impl Drop for Program {
    fn drop(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let begin = Instant::now();
    while !done() {
        assert!(begin.elapsed() < Duration::from_secs(30), "not in 30 seconds: {what}");
        sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_copy_has_every_record_where_the_source_has_it() {
    let tmp = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let (data, copy) = (tmp.join("followed"), tmp.join("follower"));
    for d in [&data, &copy] {
        let _ = std::fs::remove_dir_all(d);
    }
    std::fs::remove_file(copy.with_extension("out")).ok();
    // The secret word lets this test leave holes in the source and begin above 0, as a Kafka does after compaction and retention.
    let settings = Settings { follower: Some("word".into()), durable: false, ..Default::default() };
    let options = Options { listen: ([127, 0, 0, 1], 0).into(), data, threads: 2, memory: 64 << 20, settings };
    let source = start(options).unwrap();
    create(source);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    let mut c = TcpStream::connect(source).unwrap();
    let mut write = |from: i64, to: i64| {
        for n in from..to {
            for (t, name) in TOPICS.iter().enumerate() {
                for index in 0..PARTS {
                    let first = [0, 1000, 1 << 40][(t + index as usize) % 3];
                    let value = format!("{name} {index} {n}").repeat(1 + n as usize % 40);
                    let records = [0, 1, 2].map(|i| (now + n * 3 + i, b"key".as_slice(), value.as_bytes()));
                    let mut b = batch::build(&records, -1, -1, -1);
                    b[..8].copy_from_slice(&(first + n * 3).to_be_bytes());
                    // Every 5th batch has lost a record, every 7th all of them, the very first one too.
                    let b = batch::thin(&b, |o| n % 7 != 0 && (n % 5 != 0 || o % 3 == 0));
                    put(&mut c, Some("word"), name, index, &b);
                }
            }
        }
    };
    write(0, 300);

    // Somebody has written into one partition here before.
    {
        let p = Program::start(&copy, None);
        create(p.1);
        let other = batch::build(&[(now, b"".as_slice(), b"not from there".as_slice()); 3], -1, -1, -1);
        put(&mut TcpStream::connect(p.1).unwrap(), None, "a.b", 1, &other);
    }
    // It is killed while it copies, again and again, and the source goes on.
    for n in 0..6 {
        let _p = Program::start(&copy, Some(source));
        write(300 + n * 20, 320 + n * 20);
        sleep(Duration::from_millis(n as u64 * 15));
    }
    let p = Program::start(&copy, Some(source));
    write(420, 500);
    for name in TOPICS {
        for index in 0..PARTS {
            let all = read(source, name, index).unwrap();
            assert_eq!(all.2.len(), 428);
            if (name, index) == ("a.b", 1) {
                let mine = read(p.1, name, index).unwrap();
                assert_eq!((mine.0, mine.1, mine.2.len()), (0, 3, 1), "nothing is added to what somebody else wrote");
                continue;
            }
            until(&format!("{name} {index} has caught up"), || read(p.1, name, index).is_some_and(|m| m.1 >= all.1));
            let mine = read(p.1, name, index).unwrap();
            assert_eq!((mine.0, mine.1), (all.0, all.1), "{name} {index}");
            assert!(mine.2 == all.2, "{name} {index}: the records differ");
        }
    }
    until("it says so", || std::fs::read_to_string(&p.2).unwrap().contains("caught up with 3 topics"));
    let said = std::fs::read_to_string(&p.2).unwrap();
    assert!(said.contains("Topic a.b partition 1 is not copied any further"), "{said}");
}

fn server(name: &str, settings: Settings) -> SocketAddr {
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&data);
    let settings = Settings { durable: false, ..settings };
    start(Options { listen: ([127, 0, 0, 1], 0).into(), data, threads: 2, memory: 64 << 20, settings }).unwrap()
}

fn new_topic(at: SocketAddr, name: &str, num_partitions: i32, set: &[(&str, &str)]) {
    use create_topics_request::*;
    let configs = set.iter().map(|(name, value)| CreatableTopicConfig { name, value: Some(value) }).collect();
    let topic = CreatableTopic { name, num_partitions, replication_factor: 1, configs, ..Default::default() };
    let ask = CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() };
    let (mut c, mut buf) = (TcpStream::connect(at).unwrap(), Vec::new());
    assert_eq!(call::<CreateTopicsResponse<'_>>(&mut c, &mut buf, &ask, 5).topics[0].error_code, 0);
}

/// What is set on a topic, without the defaults.
fn set_on(at: SocketAddr, resource_name: &str) -> Option<BTreeMap<String, String>> {
    use describe_configs_request::*;
    let resources = vec![DescribeConfigsResource { resource_type: 2, resource_name, configuration_keys: None }];
    let (mut c, mut buf) = (TcpStream::connect(at).unwrap(), Vec::new());
    let ask = DescribeConfigsRequest { resources, ..Default::default() };
    let r: DescribeConfigsResponse<'_> = call(&mut c, &mut buf, &ask, 1);
    let set = r.results[0].configs.iter().filter(|c| c.config_source == 1);
    (r.results[0].error_code == 0).then(|| set.map(|c| (c.name.into(), c.value.unwrap().into())).collect())
}

fn alter(at: SocketAddr, resource_name: &str, name: &str, value: Option<&str>) {
    use incremental_alter_configs_request::*;
    let configs = vec![AlterableConfig { name, config_operation: value.is_none() as i8, value }];
    let resources = vec![AlterConfigsResource { resource_type: 2, resource_name, configs }];
    let (mut c, mut buf) = (TcpStream::connect(at).unwrap(), Vec::new());
    let ask = IncrementalAlterConfigsRequest { resources, ..Default::default() };
    assert_eq!(call::<IncrementalAlterConfigsResponse<'_>>(&mut c, &mut buf, &ask, 0).responses[0].error_code, 0);
}

fn grow(at: SocketAddr, name: &str, count: i32) {
    use create_partitions_request::*;
    let topics = vec![CreatePartitionsTopic { name, count, assignments: None }];
    let (mut c, mut buf) = (TcpStream::connect(at).unwrap(), Vec::new());
    let ask = CreatePartitionsRequest { topics, timeout_ms: 1000, ..Default::default() };
    assert_eq!(call::<CreatePartitionsResponse<'_>>(&mut c, &mut buf, &ask, 1).results[0].error_code, 0);
}

fn now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

/// Three records of 30 days ago.
fn old() -> Vec<u8> {
    batch::build(&[(now() - 30 * 86_400_000, b"key".as_slice(), b"old".as_slice()); 3], -1, -1, -1)
}

fn put_old(at: SocketAddr, name: &str, index: i32) {
    put(&mut TcpStream::connect(at).unwrap(), None, name, index, &old());
}

fn same(a: SocketAddr, b: SocketAddr, name: &str, index: i32) {
    let all = read(a, name, index).unwrap();
    until(&format!("{name} {index} is here"), || read(b, name, index).is_some_and(|m| m.1 >= all.1));
    let mine = read(b, name, index).unwrap();
    let short = |f: &Found| format!("{} to {}, batches at {:?}", f.0, f.1, f.2.keys());
    assert!(mine == all, "{name} {index}: {} instead of {}", short(&mine), short(&all));
}

#[test]
fn settings_come_before_the_records_and_what_is_new_comes_while_it_runs() {
    let source = server("settings-source", Settings::default());
    let copy = server("settings-copy", Settings { follower: Some("word".into()), check: 50, ..Default::default() });
    new_topic(source, "forever", 1, &[("retention.ms", "-1"), ("label.team", "sales")]);
    new_topic(source, "latest", 1, &[("cleanup.policy", "compact"), ("label.team", "stock")]);
    new_topic(source, "known", 2, &[("retention.ms", "-1")]);
    // This one is here already, with other settings and fewer partitions.
    new_topic(copy, "known", 1, &[("retention.ms", "1000"), ("delete.retention.ms", "5")]);
    new_topic(copy, "control", 1, &[]);
    // Only a check that deletes old records says anything about those that stay.
    let checked = || {
        let (end, mut b) = (read(copy, "control", 0).unwrap().1, old());
        b[..8].copy_from_slice(&end.to_be_bytes());
        put(&mut TcpStream::connect(copy).unwrap(), Some("word"), "control", 0, &b);
        until("a check has deleted old records", || read(copy, "control", 0).unwrap().0 >= end + 3);
    };
    checked();
    let topics = [("forever", 0), ("latest", 0), ("known", 0), ("known", 1)];
    topics.iter().for_each(|(name, index)| put_old(source, name, *index));
    follow::start(copy, source.to_string(), "word".into(), Duration::from_millis(200)).unwrap();
    let all_same = |topics: &[(&str, i32)]| {
        topics.iter().for_each(|(name, index)| same(source, copy, name, *index));
        checked();
        for (name, index) in topics {
            let found = read(copy, name, *index).unwrap();
            assert_eq!((found.0, found.1), (0, read(source, name, *index).unwrap().1), "{name} {index} lost records");
            assert_eq!(set_on(copy, name), set_on(source, name), "{name}");
        }
    };
    all_same(&topics);
    let has = |topic, name: &str, value: &str| set_on(copy, topic).unwrap().get(name).is_some_and(|v| v == value);
    assert!(has("forever", "retention.ms", "-1") && has("forever", "label.team", "sales"));
    assert!(has("latest", "cleanup.policy", "compact") && has("known", "retention.ms", "-1"));

    new_topic(source, "new", 1, &[("retention.ms", "-1")]);
    put_old(source, "new", 0);
    grow(source, "forever", 2);
    put_old(source, "forever", 1);
    alter(source, "latest", "label.team", Some("other"));
    alter(source, "forever", "label.team", None);
    put_old(source, "latest", 0);
    for name in ["latest", "forever"] {
        until("the settings have changed", || set_on(copy, name) == set_on(source, name));
    }
    assert!(has("latest", "label.team", "other") && !has("forever", "label.team", "sales"));
    all_same(&[("new", 0), ("forever", 0), ("forever", 1), ("latest", 0), ("known", 0), ("known", 1)]);
}

#[test]
fn it_goes_on_when_the_source_comes_back() {
    let tmp = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let (data, copy) = (tmp.join("gone-source"), tmp.join("gone-copy"));
    for d in [&data, &copy] {
        let _ = std::fs::remove_dir_all(d);
        std::fs::remove_file(d.with_extension("out")).ok();
    }
    let source = Program::start(&data, None);
    let address = source.1;
    create(address);
    let write = || {
        for n in 0..90 {
            let b = batch::build(&[(now(), b"key".as_slice(), format!("{n}").as_bytes())], -1, -1, -1);
            put(&mut TcpStream::connect(address).unwrap(), None, TOPICS[n % 3], (n / 3 % 3) as i32, &b);
        }
    };
    write();
    let p = Program::start(&copy, Some(address));
    let all_same = || TOPICS.iter().for_each(|name| (0..PARTS).for_each(|index| same(address, p.1, name, index)));
    all_same();
    drop(source);
    sleep(Duration::from_secs(3));
    let _source = Program::start_at(address, &data, None);
    write();
    all_same();
    let said = std::fs::read_to_string(&p.2).unwrap();
    assert_eq!(said.matches("It tries again until it works").count(), 1, "{said}");
    assert!(said.lines().count() < 6, "{said}");
}

/// Stands before a source, and can let it answer every fetch of the topic "lonely" with an error.
#[derive(Default)]
struct Door {
    error: AtomicI16,
    refused: AtomicUsize,
    connections: AtomicUsize,
}

impl Door {
    fn open(self: Arc<Door>, listen: TcpListener, source: SocketAddr) {
        fn frame(from: &mut TcpStream) -> Option<Vec<u8>> {
            let mut all = vec![0; 4];
            from.read_exact(&mut all).ok()?;
            all.resize(4 + u32::from_be_bytes(all[..4].try_into().unwrap()) as usize, 0);
            from.read_exact(&mut all[4..]).ok()?;
            Some(all)
        }
        for c in listen.incoming() {
            let (mut c, mut s, door) = (c.unwrap(), TcpStream::connect(source).unwrap(), self.clone());
            door.connections.fetch_add(1, Relaxed);
            spawn(move || -> Option<()> {
                loop {
                    let ask = frame(&mut c)?;
                    s.write_all(&ask).ok()?;
                    let (mut answer, error) = (frame(&mut s)?, door.error.load(Relaxed));
                    // After the name come the number of partitions, which one is the first, and its error.
                    let at = answer.windows(8).position(|w| w == b"\0\x06lonely");
                    if let Some(at) = at.filter(|_| ask[4..6] == [0, 1] && error != 0) {
                        answer[at + 16..at + 18].copy_from_slice(&error.to_be_bytes());
                        door.refused.fetch_add(1, Relaxed);
                    }
                    c.write_all(&answer).ok()?;
                }
            });
        }
    }
}

#[test]
fn a_partition_that_cannot_be_read_stops_no_other() {
    let (listen, door) = (TcpListener::bind("127.0.0.1:0").unwrap(), Arc::new(Door::default()));
    let address = listen.local_addr().unwrap();
    let advertised = Some((address.ip().to_string(), address.port() as i32));
    let source = server("door-source", Settings { advertised, ..Default::default() });
    let copy = server("door-copy", Settings { follower: Some("word".into()), ..Default::default() });
    let d = door.clone();
    spawn(move || d.open(listen, source));
    let write = |name| {
        let b = batch::build(&[(now(), b"key".as_slice(), b"value".as_slice())], -1, -1, -1);
        put(&mut TcpStream::connect(source).unwrap(), None, name, 0, &b);
    };
    for name in ["lonely", "busy"] {
        new_topic(source, name, 1, &[]);
        write(name);
    }
    follow::start(copy, address.to_string(), "word".into(), Duration::from_millis(200)).unwrap();
    ["lonely", "busy"].iter().for_each(|name| same(source, copy, name, 0));
    let connections = door.connections.load(Relaxed);
    // What it asks for was deleted, and: somebody else leads it now.
    for error in [1, 6] {
        let before = door.refused.load(Relaxed);
        door.error.store(error, Relaxed);
        write("lonely");
        for _ in 0..20 {
            write("busy");
            same(source, copy, "busy", 0);
            sleep(Duration::from_millis(30));
        }
        assert!(read(copy, "lonely", 0).unwrap().1 < read(source, "lonely", 0).unwrap().1);
        let refused = door.refused.load(Relaxed) - before;
        assert!((1..40).contains(&refused), "asked {refused} times");
        door.error.store(0, Relaxed);
        same(source, copy, "lonely", 0);
    }
    assert_eq!(door.connections.load(Relaxed), connections, "the copy of the others was not interrupted");
}
