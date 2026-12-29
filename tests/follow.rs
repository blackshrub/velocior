//! One server copies another with `--follow`, as a program of its own that can be killed at any time.
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicI16, AtomicUsize, Ordering::Relaxed},
    },
    thread::{sleep, spawn},
    time::{Duration, Instant},
};
use velocior::{
    core::Settings,
    follow,
    front::{scram::Mechanism, users::new_line},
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
        if at < p.log_start_offset {
            // Also in the middle: what is deleted while this reads does not count any more.
            (at, start) = (p.log_start_offset, Some(p.log_start_offset));
            all.clear();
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
        Program::start_at(Program::place(), data, source)
    }

    /// An address that is free.
    fn place() -> SocketAddr {
        // Below the ports that the system gives out: nobody else gets this one before the program starts, or while it is away.
        static NEXT: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(20_000);
        let mut ports = std::iter::repeat_with(|| NEXT.fetch_add(1, Relaxed));
        let port = ports.find(|p| TcpListener::bind(("127.0.0.1", *p)).is_ok()).unwrap();
        ([127, 0, 0, 1], port).into()
    }

    fn start_at(address: SocketAddr, data: &Path, source: Option<SocketAddr>) -> Program {
        Program::start_with(address, data, source, &[])
    }

    fn start_with(address: SocketAddr, data: &Path, source: Option<SocketAddr>, options: &[&str]) -> Program {
        let out = data.with_extension("out");
        let file = std::fs::File::options().create(true).append(true).open(&out).unwrap();
        let mut c = Command::new(env!("CARGO_BIN_EXE_velocior"));
        c.args(["--listen", &address.to_string(), "--threads", "2", "--data"])
            .arg(data)
            .args(options)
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

impl Program {
    /// Asks it to stop. Whether it says that everything is here, and all that it has said.
    fn end(&mut self) -> (bool, String) {
        unsafe { libc::kill(self.0.id() as i32, libc::SIGTERM) };
        let end = self.0.wait().unwrap();
        (end.success(), std::fs::read_to_string(&self.2).unwrap())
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
    let options = Options {
        listen: ([127, 0, 0, 1], 0).into(),
        tls: None,
        users: None,
        data,
        threads: 2,
        memory: 64 << 20,
        settings,
        metrics: None,
    };
    let source = start(options).unwrap().0;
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
    start(Options {
        listen: ([127, 0, 0, 1], 0).into(),
        tls: None,
        users: None,
        data,
        threads: 2,
        memory: 64 << 20,
        settings,
        metrics: None,
    })
    .unwrap()
    .0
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
    configured(at, 2, resource_name)
}

fn configured(at: SocketAddr, resource_type: i8, resource_name: &str) -> Option<BTreeMap<String, String>> {
    use describe_configs_request::*;
    let resources = vec![DescribeConfigsResource { resource_type, resource_name, configuration_keys: None }];
    let (mut c, mut buf) = (TcpStream::connect(at).unwrap(), Vec::new());
    let ask = DescribeConfigsRequest { resources, ..Default::default() };
    let r: DescribeConfigsResponse<'_> = call(&mut c, &mut buf, &ask, 1);
    let source = if resource_type == 2 { 1 } else { 8 };
    let set = r.results[0].configs.iter().filter(|c| c.config_source == source);
    (r.results[0].error_code == 0).then(|| set.map(|c| (c.name.into(), c.value.unwrap().into())).collect())
}

fn alter(at: SocketAddr, resource_name: &str, name: &str, value: Option<&str>) {
    set_option(at, 2, resource_name, name, value)
}

fn set_option(at: SocketAddr, resource_type: i8, resource_name: &str, name: &str, value: Option<&str>) {
    use incremental_alter_configs_request::*;
    let configs = vec![AlterableConfig { name, config_operation: value.is_none() as i8, value }];
    let resources = vec![AlterConfigsResource { resource_type, resource_name, configs }];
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
    new_topic(
        source,
        "latest",
        1,
        &[("cleanup.policy", "compact"), ("compaction.strategy", "offset"), ("label.team", "stock")],
    );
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

/// Limits are for clients. The part of the server that copies is none, although it stores more than all of them.
#[test]
fn limits_do_not_hold_up_the_copy() {
    let tmp = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let (data, copy) = (tmp.join("limited-source"), tmp.join("limited-copy"));
    for d in [&data, &copy] {
        let _ = std::fs::remove_dir_all(d);
        std::fs::remove_file(d.with_extension("out")).ok();
    }
    let source = Program::start(&data, None);
    create(source.1);
    let p = Program::start(&copy, Some(source.1));
    {
        use alter_client_quotas_request::*;
        for (entity_type, key) in [("user", "producer_byte_rate"), ("client-id", "request_percentage")] {
            let ops = vec![OpData { key, value: 0.001f64.max((key.len() == 18) as u8 as f64), remove: false }];
            let entries = vec![EntryData { entity: vec![EntityData { entity_type, entity_name: None }], ops }];
            let ask = AlterClientQuotasRequest { entries, validate_only: false };
            let (mut c, mut buf) = (TcpStream::connect(p.1).unwrap(), Vec::new());
            assert_eq!(call::<AlterClientQuotasResponse<'_>>(&mut c, &mut buf, &ask, 1).entries[0].error_code, 0);
        }
    }
    let begin = Instant::now();
    let b = batch::build(&[(now(), b"key".as_slice(), &[1; 10_000])], -1, -1, -1);
    (0..30).for_each(|n| put(&mut TcpStream::connect(source.1).unwrap(), None, TOPICS[0], n % PARTS, &b));
    (0..PARTS).for_each(|index| same(source.1, p.1, TOPICS[0], index));
    assert!(begin.elapsed() < Duration::from_secs(20), "{:?}", begin.elapsed());
}

#[derive(Clone, Copy, Debug)]
enum MetadataFault {
    Denied,
    Missing,
    PartitionError,
    Replaced,
}

/// Stands before a source, and can let it answer every fetch of the topic "lonely" with an error.
#[derive(Default)]
struct Door {
    by_id: bool,
    pause_fetch: AtomicBool,
    metadata: OnceLock<MetadataFault>,
    waiting: AtomicBool,
    error: AtomicI16,
    refused: AtomicUsize,
    /// Connections that have ended.
    ended: AtomicUsize,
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
            let end = self.clone();
            let mut pass = move || -> Option<()> {
                let mut offsets = false;
                loop {
                    let ask = frame(&mut c)?;
                    if ask[4..6] == [0, 1] && door.pause_fetch.load(Relaxed) {
                        door.waiting.store(true, Relaxed);
                        while door.pause_fetch.load(Relaxed) {
                            sleep(Duration::from_millis(5));
                        }
                    }
                    s.write_all(&ask).ok()?;
                    let (mut answer, error) = (frame(&mut s)?, door.error.load(Relaxed));
                    // The fault tests below also cover a source with name-based fetches.
                    if ask[4..6] == [0, 18] && !door.by_id {
                        let (id, mut versions) = request::hear::<ApiVersionsResponse>(&answer[4..], 0).ok()?;
                        versions.api_keys.iter_mut().find(|k| k.api_key == FetchRequest::KEY)?.max_version = 11;
                        answer = request::respond(&versions, 0, id).buf;
                    }
                    offsets |= ask[4..6] == ListOffsetsRequest::KEY.to_be_bytes();
                    if ask[4..6] == MetadataRequest::KEY.to_be_bytes()
                        && let Some(fault) = door.metadata.get()
                    {
                        let v = i16::from_be_bytes(ask[6..8].try_into().unwrap());
                        let (id, mut r) = request::hear::<MetadataResponse>(&answer[4..], v).ok()?;
                        if let Some(t) = r.topics.iter_mut().find(|t| t.name == Some("lonely")) {
                            match fault {
                                MetadataFault::Denied => {
                                    t.error_code = 29;
                                    t.partitions.clear();
                                }
                                MetadataFault::Missing => r.topics.retain(|t| t.name != Some("lonely")),
                                MetadataFault::PartitionError => t.partitions[0].error_code = 5,
                                MetadataFault::Replaced if offsets => t.topic_id.0[0] ^= 1,
                                MetadataFault::Replaced => {}
                            }
                            answer = request::respond(&r, v, id).buf;
                        }
                    }
                    // After the name come the number of partitions, which one is the first, and its error.
                    let at = answer.windows(8).position(|w| w == b"\0\x06lonely");
                    if let Some(at) = at.filter(|_| ask[4..6] == [0, 1] && error != 0) {
                        answer[at + 16..at + 18].copy_from_slice(&error.to_be_bytes());
                        door.refused.fetch_add(1, Relaxed);
                    }
                    c.write_all(&answer).ok()?;
                }
            };
            spawn(move || {
                pass();
                end.ended.fetch_add(1, Relaxed);
            });
        }
    }
}

/// A transient error while comparing the last batch is no evidence that the two logs agree.
#[test]
fn a_retry_compares_the_local_records_again() {
    let (listen, door) = (TcpListener::bind("127.0.0.1:0").unwrap(), Arc::new(Door::default()));
    let address = listen.local_addr().unwrap();
    let advertised = Some((address.ip().to_string(), address.port() as i32));
    let source = server("retry-source", Settings { advertised, ..Default::default() });
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join("retry-here");
    let _ = std::fs::remove_dir_all(&data);
    let _ = std::fs::remove_file(data.with_extension("out"));
    let here = Program::start(&data, None);
    for at in [source, here.1] {
        new_topic(at, "lonely", 1, &[]);
    }
    let other = batch::build(&[(now(), b"key".as_slice(), b"other".as_slice())], -1, -1, -1);
    put(&mut TcpStream::connect(here.1).unwrap(), None, "lonely", 0, &other);
    put_some(source, "lonely", 0, 1);
    put_some(source, "lonely", 0, 1);
    drop(here);
    door.error.store(6, Relaxed);
    let d = door.clone();
    spawn(move || d.open(listen, source));
    let here = Program::start(&data, Some(address));
    until("the first comparison failed", || door.refused.load(Relaxed) > 0);
    door.error.store(0, Relaxed);
    until("the second comparison found the difference", || {
        end_of(here.1, "lonely") > 1
            || std::fs::read_to_string(&here.2).unwrap().contains("did not come from this source")
    });
    assert_eq!(end_of(here.1, "lonely"), 1);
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
    let ended = door.ended.load(Relaxed);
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
    assert_eq!(door.ended.load(Relaxed), ended, "the copy of the others was interrupted");
}

fn commit(at: SocketAddr, group_id: &str, name: &str, index: i32, offset: i64) {
    use offset_commit_request::*;
    let partition = OffsetCommitRequestPartition {
        partition_index: index,
        committed_offset: offset,
        committed_leader_epoch: 7,
        committed_metadata: Some("a note"),
    };
    let topics = vec![OffsetCommitRequestTopic { name, partitions: vec![partition], ..Default::default() }];
    let ask = OffsetCommitRequest { group_id, generation_id_or_member_epoch: -1, topics, ..Default::default() };
    let mut buf = Vec::new();
    let r: OffsetCommitResponse<'_> = call(&mut TcpStream::connect(at).unwrap(), &mut buf, &ask, 7);
    assert_eq!(r.topics[0].partitions[0].error_code, 0);
}

/// Where a group is, -1 if nowhere. What a client needs beside it is right too.
fn position(at: SocketAddr, group_id: &str, name: &str, partition: i32) -> i64 {
    use offset_fetch_request::*;
    let topics = Some(vec![OffsetFetchRequestTopic { name, partition_indexes: vec![partition] }]);
    let ask = OffsetFetchRequest { group_id, topics, ..Default::default() };
    let mut buf = Vec::new();
    let r: OffsetFetchResponse<'_> = call(&mut TcpStream::connect(at).unwrap(), &mut buf, &ask, 7);
    let p = &r.topics[0].partitions[0];
    if p.committed_offset >= 0 {
        assert_eq!(p.metadata, Some("a note"));
    }
    p.committed_offset
}

/// So many records, one after the other.
fn put_some(at: SocketAddr, name: &str, index: i32, count: usize) {
    let all: Vec<(i64, &[u8], &[u8])> = (0..count).map(|_| (now(), &b"key"[..], &b"value"[..])).collect();
    put(&mut TcpStream::connect(at).unwrap(), None, name, index, &batch::build(&all, -1, -1, -1));
}

fn delete_all(at: SocketAddr, name: &str) {
    delete_first(at, name, -1);
}

fn delete_first(at: SocketAddr, name: &str, offset: i64) {
    use delete_records_request::*;
    let partitions = vec![DeleteRecordsPartition { partition_index: 0, offset }];
    let ask = DeleteRecordsRequest { topics: vec![DeleteRecordsTopic { name, partitions }], timeout_ms: 5000 };
    let mut buf = Vec::new();
    let _: DeleteRecordsResponse<'_> = call(&mut TcpStream::connect(at).unwrap(), &mut buf, &ask, 1);
}

#[test]
fn a_switch_needs_the_source_to_confirm_its_partitions_and_identity() {
    use MetadataFault::*;
    for fault in [Denied, Missing, PartitionError, Replaced] {
        let listen = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listen.local_addr().unwrap();
        let advertised = Some((address.ip().to_string(), address.port() as i32));
        let source = server(&format!("confirm-source-{fault:?}"), Settings { advertised, ..Default::default() });
        let copy =
            server(&format!("confirm-copy-{fault:?}"), Settings { follower: Some("w".into()), ..Default::default() });
        let door = Arc::new(Door { by_id: true, ..Default::default() });
        let d = door.clone();
        spawn(move || d.open(listen, source));
        new_topic(source, "lonely", 1, &[]);
        put_some(source, "lonely", 0, 2);
        let f = follow::start(copy, address.to_string(), "w".into(), Duration::from_millis(200)).unwrap();
        same(source, copy, "lonely", 0);
        // Offsets still agree when permissions are lost or a different topic has the same length.
        door.metadata.set(fault).unwrap();
        assert!(!f.finish(Duration::from_millis(300)), "{fault:?}");
    }
}

#[test]
fn a_copy_must_see_the_deleted_prefix_before_the_switch() {
    let (listen, door) = (TcpListener::bind("127.0.0.1:0").unwrap(), Arc::new(Door::default()));
    let address = listen.local_addr().unwrap();
    let advertised = Some((address.ip().to_string(), address.port() as i32));
    let source = server("last-source", Settings { advertised, ..Default::default() });
    let copy = server("last-copy", Settings { follower: Some("word".into()), ..Default::default() });
    let d = door.clone();
    spawn(move || d.open(listen, source));
    new_topic(source, "lonely", 1, &[]);
    put_some(source, "lonely", 0, 2);
    let following = follow::start(copy, address.to_string(), "word".into(), Duration::from_millis(200)).unwrap();
    same(source, copy, "lonely", 0);
    // A final fetch fails, but the source still answers requests for offsets.
    door.error.store(29, Relaxed);
    until("fetch is refused", || door.refused.load(Relaxed) > 0);
    delete_all(source, "lonely");
    assert_ne!(read(copy, "lonely", 0), read(source, "lonely", 0));
    assert!(!following.finish(Duration::from_secs(1)));
}

/// The two servers count the age of records for themselves, and a Kafka keeps old ones until a whole segment is old.
#[test]
fn a_copy_that_has_deleted_old_records_already_is_complete() {
    let source = server("later-source", Settings::default());
    let here = server("later-here", Settings { follower: Some("w".into()), ..Default::default() });
    new_topic(source, "trim", 1, &[]);
    put_some(source, "trim", 0, 2);
    put_some(source, "trim", 0, 2);
    let following = follow::start(here, source.to_string(), "w".into(), Duration::from_millis(200)).unwrap();
    same(source, here, "trim", 0);
    delete_first(here, "trim", 2);
    assert_eq!(read(here, "trim", 0).unwrap().0, 2);
    assert!(following.finish(Duration::from_secs(5)));
}

#[test]
fn a_live_copy_advances_past_a_deleted_prefix() {
    let source = server("trim-source", Settings::default());
    let here = server("trim-here", Settings { follower: Some("w".into()), ..Default::default() });
    new_topic(source, "trim", 1, &[]);
    put_some(source, "trim", 0, 4);
    follow::start(here, source.to_string(), "w".into(), Duration::from_millis(200)).unwrap();
    same(source, here, "trim", 0);
    delete_all(source, "trim");
    put_some(source, "trim", 0, 2);
    same(source, here, "trim", 0);
}

#[test]
fn deleted_records_do_not_prove_that_the_copy_matches() {
    let source = server("unrelated-source", Settings::default());
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join("unrelated-copy");
    let _ = std::fs::remove_dir_all(&data);
    let _ = std::fs::remove_file(data.with_extension("out"));
    let here = Program::start(&data, None);
    for at in [source, here.1] {
        new_topic(at, "old", 1, &[]);
        put_some(at, "old", 0, 2);
    }
    let before = read(here.1, "old", 0).unwrap();
    drop(here);
    delete_all(source, "old");
    let mut here = Program::start(&data, Some(source));
    until("the comparison is over", || std::fs::read_to_string(&here.2).unwrap().contains("caught up"));
    assert_eq!(read(here.1, "old", 0).unwrap(), before);
    let (complete, log) = here.end();
    assert!(!complete && !log.contains(": all records are here"), "{log}");
}

#[test]
fn groups_are_where_they_were() {
    let source = server("groups-source", Settings::default());
    let here = server("groups-here", Settings { follower: Some("w".into()), ..Default::default() });
    for (name, count) in [("orders", 2), ("gone", 1)] {
        new_topic(source, name, count, &[]);
        put_some(source, name, 0, 10);
    }
    delete_all(source, "gone");
    commit(source, "reads", "orders", 0, 4);
    commit(source, "rests", "orders", 0, 10);
    commit(source, "rests", "gone", 0, 10);
    commit(source, "mine", "orders", 0, 9);
    commit(source, "beyond", "orders", 1, 25);
    // Somebody reads with this group here.
    let protocols = vec![join_group_request::JoinGroupRequestProtocol { name: "range", ..Default::default() }];
    let join = JoinGroupRequest {
        group_id: "mine",
        session_timeout_ms: 60_000,
        rebalance_timeout_ms: 60_000,
        protocol_type: "consumer",
        protocols,
        ..Default::default()
    };
    let (mut member, mut buf) = (TcpStream::connect(here).unwrap(), Vec::new());
    let r: JoinGroupResponse<'_> = call(&mut member, &mut buf, &join, 3);
    assert_eq!(r.error_code, 0);

    velocior::follow::start(here, source.to_string(), "w".into(), Duration::from_millis(200)).unwrap();
    until("the positions are here", || {
        position(here, "reads", "orders", 0) == 4 && position(here, "rests", "orders", 0) == 10
    });
    until("a partition without any record left goes on where it was", || position(here, "rests", "gone", 0) == 10);
    same(source, here, "gone", 0);
    put_some(source, "gone", 0, 3);
    until("its next records are here", || end_of(here, "gone") == 13);
    // One of them reads on while it is copied.
    for n in 1..=30 {
        put_some(source, "orders", 0, 1);
        commit(source, "reads", "orders", 0, 10 + n);
        let at = position(here, "reads", "orders", 0);
        assert!(at <= end_of(here, "orders"), "the position {at} is here before its records");
    }
    until("the group has read on", || position(here, "reads", "orders", 0) == 40);
    commit(source, "reads", "orders", 0, 2);
    until("it was set back", || position(here, "reads", "orders", 0) == 2);
    // By now all groups were looked at more than once.
    assert_eq!(position(here, "mine", "orders", 0), -1, "a group with a member here was moved");
    assert_eq!(position(here, "beyond", "orders", 1), -1, "a position is here before its records");
    put_some(source, "orders", 1, 24);
    std::thread::sleep(Duration::from_millis(600));
    assert_eq!(position(here, "beyond", "orders", 1), -1, "a position is here before its last record");
    put_some(source, "orders", 1, 1);
    until("the records before the position are here", || position(here, "beyond", "orders", 1) == 25);
}

fn end_of(at: SocketAddr, name: &str) -> i64 {
    use list_offsets_request::*;
    let partition = ListOffsetsPartition { partition_index: 0, current_leader_epoch: -1, timestamp: -1 };
    let topics = vec![ListOffsetsTopic { name, partitions: vec![partition] }];
    let mut buf = Vec::new();
    let ask = ListOffsetsRequest { replica_id: -1, topics, ..Default::default() };
    let r: ListOffsetsResponse<'_> = call(&mut TcpStream::connect(at).unwrap(), &mut buf, &ask, 5);
    r.topics[0].partitions[0].offset
}

#[test]
fn the_last_positions_come_along_at_the_switch() {
    let source = server("switch-source", Settings::default());
    new_topic(source, "orders", 1, &[]);
    put_some(source, "orders", 0, 100);
    commit(source, "reads", "orders", 0, 50);
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join("switch-here");
    let _ = std::fs::remove_dir_all(&data);
    let mut p = Program::start(&data, Some(source));
    let begin = Instant::now();
    while position(p.1, "reads", "orders", 0) != 50 {
        let said = std::fs::read_to_string(&p.2).unwrap();
        assert!(begin.elapsed().as_secs() < 30, "the first position is not here: {:?}, {said}", p.0.try_wait());
        sleep(Duration::from_millis(10));
    }
    // The next look is seconds away.
    commit(source, "reads", "orders", 0, 87);
    let (all, said) = p.end();
    assert!(all && said.contains("all records are here"), "{said}");
    drop(p);
    let p = Program::start(&data, None);
    assert_eq!((position(p.1, "reads", "orders", 0), end_of(p.1, "orders")), (87, 100));
}

/// Whoever switches too early would lose records without noticing. So the program says what is missing, and a script can tell by its end.
#[test]
fn it_says_what_is_missing_when_it_stops() {
    let source = server("missing-source", Settings::default());
    ["wide", "whole"].iter().for_each(|name| new_topic(source, name, 1, &[]));
    ["wide", "whole"].iter().for_each(|name| put_some(source, name, 0, 7));
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join("missing-here");
    let _ = std::fs::remove_dir_all(&data);
    let p = Program::start(&data, None);
    // More partitions than there: this topic cannot be copied.
    new_topic(p.1, "wide", 3, &[]);
    drop(p);
    let mut p = Program::start(&data, Some(source));
    until("the other topic is here", || end_of(p.1, "whole") == 7);
    let (all, said) = p.end();
    assert!(
        !all && said.contains("caught up with 1 topics")
            && said.contains("records missing here: 7 (in 1 of 2 partitions, for example wide partition 0)"),
        "{said}"
    );
}

#[test]
fn a_position_without_records_goes_to_the_end_of_that_range() {
    let source = server("holes-source", Settings { follower: Some("s".into()), ..Default::default() });
    let here = server("holes-here", Settings { follower: Some("w".into()), ..Default::default() });
    new_topic(source, "orders", 1, &[]);
    let place = |base: i64, count: usize, keep: bool| {
        let all: Vec<(i64, &[u8], &[u8])> = (0..count).map(|_| (now(), &b"key"[..], &b"value"[..])).collect();
        let mut b = batch::thin(&batch::build(&all, -1, -1, -1), |_| keep);
        b[..8].copy_from_slice(&base.to_be_bytes());
        put(&mut TcpStream::connect(source).unwrap(), Some("s"), "orders", 0, &b);
    };
    for (base, count, keep) in [(0, 3, true), (3, 2, false), (5, 2, false), (7, 2, true), (9, 1, false)] {
        place(base, count, keep);
    }
    let there = [("in", 1), ("before", 3), ("inside", 4), ("later", 6), ("next", 7), ("last", 9)];
    there.iter().for_each(|(group, at)| commit(source, group, "orders", 0, *at));
    velocior::follow::start(here, source.to_string(), "w".into(), Duration::from_millis(200)).unwrap();
    let are = |last| {
        let is = there.map(|(group, _)| position(here, group, "orders", 0));
        is == [1, 7, 7, 7, 7, last]
    };
    until("the positions are at the next record", || are(10));
    place(10, 2, false);
    until("the last range has grown", || are(12));
    place(12, 1, true);
    until("a record has ended it", || end_of(here, "orders") == 13);
    sleep(Duration::from_millis(500));
    assert!(are(12));
}

/// Whoever copies has a word of its own to sign in with, so the clients of the copy need a name and rules from the first moment on.
#[test]
fn a_copy_can_ask_everybody_else_for_a_name() {
    let source = server("open", Settings::default());
    new_topic(source, "orders", 2, &[]);
    (0..2).for_each(|index| put_some(source, "orders", index, 50));
    commit(source, "app", "orders", 1, 7);
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join("closed");
    let _ = std::fs::remove_dir_all(&data);
    std::fs::remove_file(data.with_extension("out")).ok();
    let users = data.with_extension("users");
    std::fs::write(&users, new_line("bo", Mechanism::Sha256, "right")).unwrap();
    let options = ["--users", users.to_str().unwrap(), "--admin", "bo"];
    let mut p = Program::start_with(Program::place(), &data, Some(source), &options);
    until("it has caught up", || std::fs::read_to_string(&p.2).unwrap().contains("caught up with 1 topic"));
    let mut c = TcpStream::connect(p.1).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    c.write_all(&request::ask(&MetadataRequest::default(), 4, 1, "test")).unwrap();
    assert!(!matches!(c.read(&mut [0; 4]), Ok(1..)), "somebody without a name got an answer");
    let (all, said) = p.end();
    assert!(all && said.contains("all records are here"), "{said}");
    drop(p);
    let p = Program::start(&data, None);
    (0..2).for_each(|index| same(source, p.1, "orders", index));
    assert_eq!(position(p.1, "app", "orders", 1), 7);
}

/// Only a durable confirmation from this source can justify discarding a nonempty copy without an overlap.
#[test]
fn a_copy_resumes_after_all_its_records_expire_only_at_the_same_source() {
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join("resumed-copy");
    let _ = std::fs::remove_dir_all(&data);
    let start = |source| {
        let _ = std::fs::remove_file(data.with_extension("out"));
        let copy = Program::start(&data, Some(source));
        until("the comparison is over", || std::fs::read_to_string(&copy.2).unwrap().contains("caught up"));
        copy
    };
    let source = server("resume-source", Settings::default());
    let other = server("resume-other", Settings::default());
    for at in [source, other] {
        new_topic(at, "resume", 1, &[]);
        put_some(at, "resume", 0, 3);
    }
    let first = start(source);
    let before = read(first.1, "resume", 0).unwrap();
    assert_eq!(before, read(source, "resume", 0).unwrap());
    drop(first);
    for at in [source, other] {
        put_some(at, "resume", 0, 2);
        delete_all(at, "resume");
        put_some(at, "resume", 0, 1);
    }
    let wrong = start(other);
    assert_eq!(read(wrong.1, "resume", 0).unwrap(), before);
    drop(wrong);
    let mut right = start(source);
    assert_eq!(read(right.1, "resume", 0).unwrap(), read(source, "resume", 0).unwrap());
    assert!(right.end().0);
    delete_all(source, "resume");
    let mut empty = start(source);
    assert_eq!(read(empty.1, "resume", 0).unwrap(), read(source, "resume", 0).unwrap());
    assert!(empty.end().0);

    // A later local append invalidates even a genuine confirmation from the right topic.
    let local = Program::start(&data, None);
    put_some(local.1, "resume", 0, 1);
    let changed = read(local.1, "resume", 0).unwrap();
    drop(local);
    put_some(source, "resume", 0, 2);
    delete_all(source, "resume");
    let stale = start(source);
    assert_eq!(read(stale.1, "resume", 0).unwrap(), changed);
}

#[test]
fn replacing_a_topic_at_the_source_does_not_stop_the_others() {
    for by_id in [true, false] {
        replace_while_fetching(by_id);
    }
}

fn replace_while_fetching(by_id: bool) {
    let listen = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listen.local_addr().unwrap();
    let advertised = Some((address.ip().to_string(), address.port() as i32));
    let source = server(&format!("replaced-source-{by_id}"), Settings { advertised, ..Default::default() });
    let door = Arc::new(Door { by_id, ..Default::default() });
    let d = door.clone();
    spawn(move || d.open(listen, source));
    let copy =
        server(&format!("replaced-copy-{by_id}"), Settings { follower: Some("word".into()), ..Default::default() });
    for name in ["old", "other"] {
        new_topic(source, name, 1, &[]);
        put_some(source, name, 0, 3);
    }
    let f = follow::start(copy, address.to_string(), "word".into(), Duration::from_millis(150)).unwrap();
    for name in ["old", "other"] {
        same(source, copy, name, 0);
    }
    // Hold a fetch already addressed to the old topic until its replacement has records at the same offsets.
    door.pause_fetch.store(true, Relaxed);
    until("a fetch is on the way", || door.waiting.load(Relaxed));
    let remove = DeleteTopicsRequest { topic_names: vec!["old"], timeout_ms: 1000, ..Default::default() };
    let mut to = TcpStream::connect(source).unwrap();
    let r = call::<DeleteTopicsResponse<'_>>(&mut to, &mut Vec::new(), &remove, 3).responses[0].error_code;
    assert_eq!(r, 0);
    new_topic(source, "old", 1, &[]);
    put_some(source, "old", 0, 3);
    put_some(source, "old", 0, 3);
    door.pause_fetch.store(false, Relaxed);
    new_topic(source, "new", 1, &[]);
    put_some(source, "new", 0, 3);
    same(source, copy, "new", 0);
    put_some(source, "old", 0, 6);
    put_some(source, "other", 0, 5);
    same(source, copy, "other", 0);
    assert_eq!(end_of(copy, "old"), 3);
    assert!(!f.finish(Duration::from_millis(250)));
}

#[test]
fn group_settings_follow_even_without_members_or_offsets() {
    let source = server("group-settings-source", Settings::default());
    let copy = server("group-settings-copy", Settings { follower: Some("word".into()), ..Default::default() });
    let key = "consumer.session.timeout.ms";
    let interval = "consumer.assignment.interval.ms";
    let set = |at, group, value| set_option(at, 32, group, key, value);
    let get = |group| configured(copy, 32, group).unwrap();
    set(source, "empty", Some("52000"));
    set_option(copy, 32, "empty", interval, Some("2000"));
    let f = follow::start(copy, source.to_string(), "word".into(), Duration::from_millis(100)).unwrap();
    until("explicit group setting", || get("empty").get(key).is_some_and(|v| v == "52000"));
    assert_eq!(get("empty").len(), 2);
    set(source, "empty", Some("53000"));
    until("group setting changed", || get("empty")[key] == "53000");
    set(source, "empty", None);
    until("last source setting deleted", || !get("empty").contains_key(key));
    assert_eq!(get("empty")[interval], "2000");
    set(source, "late", Some("54000"));
    assert!(f.finish(Duration::from_secs(5)));
    assert_eq!(get("late")[key], "54000");
}

#[test]
fn a_conflicting_local_group_setting_prevents_a_silent_switch() {
    let source = server("conflict-source", Settings::default());
    let copy = server("conflict-copy", Settings { follower: Some("word".into()), ..Default::default() });
    let key = "consumer.session.timeout.ms";
    set_option(source, 32, "work", key, Some("51000"));
    set_option(copy, 32, "work", key, Some("60000"));
    let f = follow::start(copy, source.to_string(), "word".into(), Duration::from_millis(100)).unwrap();
    assert!(!f.finish(Duration::from_secs(1)));
    assert_eq!(configured(copy, 32, "work").unwrap()[key], "60000");
}

#[test]
fn a_group_setting_changed_or_removed_while_the_copy_was_down() {
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join("down-copy");
    let _ = std::fs::remove_dir_all(&data);
    let source = server("down-source", Settings::default());
    let key = "consumer.session.timeout.ms";
    let local = "consumer.assignment.interval.ms";
    for group in ["changed", "deleted"] {
        set_option(source, 32, group, key, Some("52000"));
    }
    let get = |at, group| configured(at, 32, group).unwrap();
    let start = || Program::start(&data, Some(source));
    {
        let p = start();
        until("the group settings before the crash", || {
            ["changed", "deleted"].iter().all(|g| get(p.1, g).contains_key(key))
        });
        set_option(p.1, 32, "changed", local, Some("2000"));
    }
    set_option(source, 32, "deleted", key, None);
    {
        let mut p = start();
        let (done, report) = p.end();
        assert!(done, "{report}");
        let p = Program::start(&data, None);
        assert!(get(p.1, "deleted").is_empty());
        assert_eq!(get(p.1, "changed")[local], "2000");
    }
    set_option(source, 32, "changed", key, Some("53000"));
    let mut p = start();
    let (done, report) = p.end();
    assert!(done, "{report}");
    let p = Program::start(&data, None);
    assert_eq!(get(p.1, "changed")[key], "53000");
    assert_eq!(get(p.1, "changed")[local], "2000");
}

#[test]
fn a_group_setting_cannot_be_taken_over_by_another_source_or_an_ordinary_client() {
    use alter_configs_request::*;
    let source = server("group-one", Settings::default());
    let other = server("group-two", Settings::default());
    let copy = server("group-here", Settings { follower: Some("word".into()), ..Default::default() });
    let key = "consumer.session.timeout.ms";
    let sync = |at: SocketAddr| {
        follow::start(copy, at.to_string(), "word".into(), Duration::from_millis(100))
            .unwrap()
            .finish(Duration::from_secs(2))
    };
    let configs =
        vec![AlterableConfig { name: "", value: Some("fake") }, AlterableConfig { name: key, value: Some("51000") }];
    let resources = vec![AlterConfigsResource { resource_type: -32, resource_name: "a", configs }];
    let ask = AlterConfigsRequest { resources, validate_only: false };
    let (mut c, mut buf) = (TcpStream::connect(copy).unwrap(), Vec::new());
    let r: AlterConfigsResponse<'_> = call(&mut c, &mut buf, &ask, 0);
    assert_ne!(r.responses[0].error_code, 0);
    assert!(configured(copy, 32, "a").unwrap().is_empty());
    set_option(source, 32, "a", key, Some("53000"));
    set_option(source, 32, "same", key, Some("54000"));
    set_option(copy, 32, "same", key, Some("54000"));
    assert!(sync(source));
    assert!(!sync(other));
    assert_eq!(configured(copy, 32, "a").unwrap()[key], "53000");
    set_option(source, 32, "same", key, None);
    assert!(sync(source));
    assert_eq!(configured(copy, 32, "same").unwrap()[key], "54000");
    set_option(copy, 32, "a", key, Some("55000"));
    set_option(source, 32, "a", key, None);
    assert!(!sync(source));
    assert_eq!(configured(copy, 32, "a").unwrap()[key], "55000");
}

#[test]
fn deleting_the_only_copied_group_setting_is_a_local_edit() {
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join("local-delete");
    let _ = std::fs::remove_dir_all(&data);
    let source = server("local-delete-source", Settings::default());
    let key = "consumer.session.timeout.ms";
    let get = |at| configured(at, 32, "work").unwrap();
    set_option(source, 32, "work", key, Some("52000"));
    {
        let p = Program::start(&data, Some(source));
        until("initial group setting", || get(p.1).contains_key(key));
        set_option(p.1, 32, "work", key, None);
    }
    {
        let mut p = Program::start(&data, Some(source));
        let (done, report) = p.end();
        assert!(!done, "{report}");
    }
    let p = Program::start(&data, None);
    assert!(get(p.1).is_empty());
    let ask = ListConfigResourcesRequest { resource_types: vec![32] };
    let (mut c, mut buf) = (TcpStream::connect(p.1).unwrap(), Vec::new());
    let r: ListConfigResourcesResponse<'_> = call(&mut c, &mut buf, &ask, 1);
    assert_eq!(r.error_code, 0);
    assert!(r.config_resources.is_empty());
    drop(p);

    // Once both sides agree on the deletion, a new setting can be copied again.
    set_option(source, 32, "work", key, None);
    let mut p = Program::start(&data, Some(source));
    let (done, report) = p.end();
    assert!(done, "{report}");
    set_option(source, 32, "work", key, Some("53000"));
    let p = Program::start(&data, Some(source));
    until("new group setting", || get(p.1).get(key).is_some_and(|v| v == "53000"));
}

#[test]
fn the_source_decides_which_version_survives_even_when_the_brokers_disagree() {
    let source = server("order-source", Settings::default());
    let copy = server("order-copy", Settings { follower: Some("word".into()), ..Default::default() });
    let (strategy, field) = ("log.cleaner.compaction.strategy", "log.cleaner.compaction.strategy.header");
    set_option(copy, 4, "1", strategy, Some("timestamp"));
    set_option(copy, 4, "1", field, Some("other"));
    new_topic(source, "latest", 1, &[("cleanup.policy", "compact")]);
    follow::start(copy, source.to_string(), "word".into(), Duration::from_millis(200)).unwrap();
    let check = |order: &str, key: Option<&str>| {
        until(&format!("the source order is {order} with header {key:?}"), || {
            set_on(copy, "latest").is_some_and(|set| {
                set.get("compaction.strategy").map(String::as_str) == Some(order)
                    && set.get("compaction.strategy.header").map(String::as_str) == key
            })
        });
    };
    check("offset", None);
    set_option(source, 4, "1", strategy, Some("header"));
    check("header", Some("version"));
    set_option(source, 4, "1", field, Some("other"));
    check("header", Some("other"));
    set_option(copy, 4, "1", field, Some("local"));
    alter(source, "latest", "compaction.strategy.header", Some("sequence"));
    check("header", Some("sequence"));
    set_option(source, 4, "1", strategy, None);
    alter(source, "latest", "compaction.strategy.header", None);
    check("offset", Some("other"));
    set_option(source, 4, "1", field, None);
    check("offset", None);
}

/// A producer with a name, in the middle of a transaction.
struct Open(TcpStream, &'static str, i64, i16);

impl Open {
    fn begin(at: SocketAddr, name: &'static str, topics: &[&str]) -> Open {
        use add_partitions_to_txn_request::AddPartitionsToTxnTopic;
        let (mut c, mut buf) = (TcpStream::connect(at).unwrap(), Vec::new());
        let ask = InitProducerIdRequest {
            transactional_id: Some(name),
            transaction_timeout_ms: 600_000,
            ..Default::default()
        };
        let r: InitProducerIdResponse = call(&mut c, &mut buf, &ask, 4);
        assert_eq!(r.error_code, 0);
        let (id, epoch) = (r.producer_id, r.producer_epoch);
        let ask = AddPartitionsToTxnRequest {
            v3_and_below_transactional_id: name,
            v3_and_below_producer_id: id,
            v3_and_below_producer_epoch: epoch,
            v3_and_below_topics: topics
                .iter()
                .map(|name| AddPartitionsToTxnTopic { name, partitions: vec![0] })
                .collect(),
            ..Default::default()
        };
        let r: AddPartitionsToTxnResponse<'_> = call(&mut c, &mut buf, &ask, 3);
        assert!(
            r.results_by_topic_v3_and_below
                .iter()
                .flat_map(|t| &t.results_by_partition)
                .all(|p| p.partition_error_code == 0)
        );
        Open(c, name, id, epoch)
    }

    fn put(&mut self, topic: &str, value: &str) {
        let mut b = batch::build(&[(now(), &b"key"[..], value.as_bytes())], self.2, self.3, 0);
        // The bit for transactions, and the checksum over it.
        b[22] |= 0x10;
        let crc = crc32c::crc32c(&b[batch::COVERED..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
        put(&mut self.0, Some(self.1), topic, 0, &b);
    }

    /// Moves the position of a group in partition 0, once this transaction is committed.
    fn position(&mut self, group_id: &str, name: &str, committed_offset: i64) {
        use txn_offset_commit_request::*;
        let (Open(c, transactional_id, producer_id, producer_epoch), mut buf) = (self, Vec::new());
        let (transactional_id, producer_id, producer_epoch) = (*transactional_id, *producer_id, *producer_epoch);
        let ask = AddOffsetsToTxnRequest { transactional_id, producer_id, producer_epoch, group_id };
        assert_eq!(call::<AddOffsetsToTxnResponse>(c, &mut buf, &ask, 3).error_code, 0);
        let partitions = vec![TxnOffsetCommitRequestPartition {
            committed_offset,
            committed_metadata: Some("a note"),
            ..Default::default()
        }];
        let topics = vec![TxnOffsetCommitRequestTopic { name, partitions, ..Default::default() }];
        let ask = TxnOffsetCommitRequest {
            transactional_id,
            group_id,
            producer_id,
            producer_epoch,
            topics,
            ..Default::default()
        };
        let r: TxnOffsetCommitResponse<'_> = call(c, &mut buf, &ask, 3);
        assert_eq!(r.topics[0].partitions[0].error_code, 0);
    }

    fn end(mut self, committed: bool) {
        let Open(_, transactional_id, producer_id, producer_epoch) = self;
        let ask = EndTxnRequest { transactional_id, producer_id, producer_epoch, committed };
        let mut buf = Vec::new();
        assert_eq!(call::<EndTxnResponse>(&mut self.0, &mut buf, &ask, 3).error_code, 0);
    }
}

/// Every value that a reader of committed records gets from a partition, with its offset.
fn committed(from: SocketAddr, topic: &str) -> Vec<(i64, String)> {
    use fetch_request::*;
    let (mut c, mut buf) = (TcpStream::connect(from).unwrap(), Vec::new());
    let (mut at, mut all) = (0, Vec::new());
    loop {
        let p = FetchPartition { partition: 0, fetch_offset: at, partition_max_bytes: 1 << 20, ..Default::default() };
        let topics = vec![FetchTopic { topic, partitions: vec![p], ..Default::default() }];
        let ask = FetchRequest { max_bytes: 1 << 20, isolation_level: 1, topics, ..Default::default() };
        let r: FetchResponse<'_> = call(&mut c, &mut buf, &ask, 11);
        let p = &r.responses[0].partitions[0];
        assert_eq!(p.error_code, 0);
        if let Records::Here(bytes) = p.records {
            for (b, one) in batch::split(bytes) {
                at = b.end();
                if b.producer >= 0 || b.attributes & 0x20 == 0 {
                    let values = batch::records(one).map(|r| String::from_utf8(r.value.unwrap().into()).unwrap());
                    all.extend((b.base..).zip(values));
                }
            }
        }
        if at >= p.last_stable_offset {
            return all;
        }
    }
}

/// Nobody but the source decides how a transaction ends. Until then its records and those behind it are missing, and whoever moves hears why.
#[test]
fn a_transaction_that_is_open_holds_up_the_switch_and_has_a_name() {
    let source = server("open-source", Settings::default());
    ["orders", "clicks"].iter().for_each(|name| new_topic(source, name, 1, &[]));
    let plain = |value: &str| {
        let b = batch::build(&[(now(), &b"key"[..], value.as_bytes())], -1, -1, -1);
        put(&mut TcpStream::connect(source).unwrap(), None, "orders", 0, &b);
    };
    for (name, value, commit) in [("done", "counts", true), ("failed", "aborted", false)] {
        let mut t = Open::begin(source, name, &["orders", "clicks"]);
        ["orders", "clicks"].iter().for_each(|topic| t.put(topic, value));
        t.end(commit);
    }
    plain("before");
    let mut billing = Open::begin(source, "billing", &["orders", "clicks"]);
    ["orders", "clicks"].iter().for_each(|topic| billing.put(topic, "undecided"));
    // The older one of the two is what holds up everything.
    let mut second = Open::begin(source, "second", &["clicks"]);
    second.put("clicks", "aborted");
    plain("behind");

    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join("open-here");
    let _ = std::fs::remove_dir_all(&data);
    let _ = std::fs::remove_file(data.with_extension("out"));
    let mut p = Program::start(&data, Some(source));
    until("what is decided is here", || end_of(p.1, "orders") == 3);
    let (all, said) = p.end();
    assert!(!all && said.contains("records missing here: 4 (in 2 of 2 partitions"), "{said}");
    let why = format!(
        "topic clicks partition 0 waits at offset 2 for a transaction that is still open there (transactional.id billing), and 1 other \
         partition waits too. If its program does not come back, end the transaction: kafka-transactions.sh --bootstrap-server {source} \
         abort --topic clicks --partition 0 --start-offset 2\n"
    );
    assert!(said.contains(&why), "{said}");
    drop(p);

    // The program goes on with it after all, and another one fails while the copy runs.
    let mut p = Program::start(&data, Some(source));
    billing.end(true);
    second.end(false);
    let mut late = Open::begin(source, "late", &["orders"]);
    late.put("orders", "aborted too");
    plain("last");
    until("the decision is here", || end_of(p.1, "orders") == 5);
    late.end(false);
    let (all, said) = p.end();
    assert!(all && said.contains("all records are here"), "{said}");
    drop(p);
    let p = Program::start(&data, None);
    let orders = [(0, "counts"), (2, "before"), (3, "undecided"), (4, "behind"), (6, "last")];
    assert_eq!(committed(p.1, "orders"), orders.map(|(at, value)| (at, value.to_string())));
    assert_eq!(committed(p.1, "clicks"), [(0, "counts"), (2, "undecided")].map(|(at, value)| (at, value.to_string())));
    for topic in ["orders", "clicks"] {
        assert_eq!((committed(source, topic), end_of(source, topic)), (committed(p.1, topic), end_of(p.1, topic)));
    }
}

/// A list of the positions of a group says nothing about one that a transaction is about to set for the first time.
#[test]
fn the_first_position_of_a_group_in_an_open_transaction_holds_up_the_switch() {
    let source = server("first-position-source", Settings::default());
    new_topic(source, "inbox", 1, &[]);
    put_some(source, "inbox", 0, 8);
    let mut ledger = Open::begin(source, "ledger", &[]);
    ledger.position("books", "inbox", 4);
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join("first-position-here");
    let _ = std::fs::remove_dir_all(&data);
    let _ = std::fs::remove_file(data.with_extension("out"));
    let mut p = Program::start(&data, Some(source));
    until("the records are here", || end_of(p.1, "inbox") == 8);
    let (all, said) = p.end();
    let why = format!(
        "may be older here than there: a transaction that is still open there moves group books in topic inbox partition 0. See it with \
         kafka-transactions.sh --bootstrap-server {source} list\n"
    );
    assert!(!all && said.contains("all records are here") && said.contains(&why), "{said}");
    drop(p);
    ledger.end(true);
    let mut p = Program::start(&data, Some(source));
    until("the records are here", || end_of(p.1, "inbox") == 8);
    let (all, said) = p.end();
    assert!(all, "{said}");
    drop(p);
    assert_eq!(position(Program::start(&data, None).1, "books", "inbox", 0), 4);
}

/// Whoever reads this may be about to end a transaction of somebody else, so it only says what the source has confirmed.
#[test]
fn a_source_that_is_gone_says_nothing_about_its_transactions() {
    let [there, data] = ["silent-source", "silent-here"].map(|name| Path::new(env!("CARGO_TARGET_TMPDIR")).join(name));
    for folder in [&there, &data] {
        let _ = std::fs::remove_dir_all(folder);
        let _ = std::fs::remove_file(folder.with_extension("out"));
    }
    let source = Program::start(&there, None);
    new_topic(source.1, "orders", 1, &[]);
    put_some(source.1, "orders", 0, 3);
    let mut open = Open::begin(source.1, "billing", &["orders"]);
    open.put("orders", "undecided");
    let mut p = Program::start(&data, Some(source.1));
    until("what is decided is here", || end_of(p.1, "orders") == 3);
    drop(source);
    let (all, said) = p.end();
    assert!(!all && said.contains("nobody can say whether all records are here"), "{said}");
    assert!(!said.contains("abort") && !said.contains("still open"), "{said}");
}
