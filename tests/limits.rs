//! Limits for clients over real sockets: who is over the limit hears how long to wait, its connection is quiet for that long, and nobody else is.
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use velocior::{
    core::Settings,
    protocol::{
        batch,
        messages::*,
        request,
        wire::{Message, Records},
    },
    server::{Options, start},
};

struct Client {
    stream: TcpStream,
    name: &'static str,
    said: i32,
}

impl Client {
    fn new(server: SocketAddr, name: &'static str) -> Client {
        let stream = TcpStream::connect(server).unwrap();
        stream.set_nodelay(true).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        Client { stream, name, said: 0 }
    }

    fn say<'a>(&mut self, message: &impl Message<'a>, version: i16) {
        self.said += 1;
        self.stream.write_all(&request::ask(message, version, self.said, self.name)).unwrap();
    }

    fn hear<'a, M: Message<'a>>(&mut self, version: i16, buf: &'a mut Vec<u8>) -> M {
        let mut len = [0; 4];
        self.stream.read_exact(&mut len).expect("no answer");
        buf.resize(u32::from_be_bytes(len) as usize, 0);
        self.stream.read_exact(buf).unwrap();
        request::hear(buf, version).expect("an answer that cannot be read").1
    }

    /// Sends a batch. With `acks` 0 there is no answer.
    fn send(&mut self, records: &[u8], acks: i16) {
        use produce_request::*;
        let partition_data = vec![PartitionProduceData { index: 0, records: Records::Here(records) }];
        let topic_data = vec![TopicProduceData { name: "t", partition_data, ..Default::default() }];
        self.say(&ProduceRequest { acks, timeout_ms: 1000, topic_data, ..Default::default() }, 9);
    }

    /// Sends a batch, and returns how long the client has to wait then.
    fn produce(&mut self, records: &[u8]) -> i32 {
        self.send(records, -1);
        let mut buf = Vec::new();
        let r: ProduceResponse<'_> = self.hear(9, &mut buf);
        assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
        r.throttle_time_ms
    }

    /// Reads from the first offset. Returns how many bytes there were, and how long to wait.
    fn fetch(&mut self) -> (usize, i32) {
        use fetch_request::*;
        let partitions = vec![FetchPartition { partition_max_bytes: 1 << 20, ..Default::default() }];
        let topics = vec![FetchTopic { topic: "t", partitions, ..Default::default() }];
        self.say(
            &FetchRequest { max_bytes: 1 << 20, min_bytes: 1 << 20, max_wait_ms: 5000, topics, ..Default::default() },
            11,
        );
        let mut buf = Vec::new();
        let r: FetchResponse<'_> = self.hear(11, &mut buf);
        let Records::Here(b) = r.responses[0].partitions[0].records else { panic!("no records") };
        (b.len(), r.throttle_time_ms)
    }

    /// The error of each topic, and how long to wait.
    fn create(&mut self, names: &[&str], count: i32, version: i16) -> (Vec<i16>, i32) {
        use create_topics_request::*;
        let topics = names.iter().map(|name| CreatableTopic {
            name,
            num_partitions: count,
            replication_factor: 1,
            ..Default::default()
        });
        self.say(&CreateTopicsRequest { topics: topics.collect(), timeout_ms: 1000, ..Default::default() }, version);
        let mut buf = Vec::new();
        let r: CreateTopicsResponse<'_> = self.hear(version, &mut buf);
        (r.topics.iter().map(|t| t.error_code).collect(), r.throttle_time_ms)
    }

    /// Sets a limit for all clients with a name. Returns the error.
    fn limit(&mut self, client: Option<&str>, key: &str, rate: Option<f64>) -> (i16, String) {
        self.limit_or_try(client, key, rate, false)
    }

    fn limit_or_try(
        &mut self,
        client: Option<&str>,
        key: &str,
        rate: Option<f64>,
        validate_only: bool,
    ) -> (i16, String) {
        use alter_client_quotas_request::*;
        let entity = vec![EntityData { entity_type: "client-id", entity_name: client }];
        let ops = vec![OpData { key, value: rate.unwrap_or(0.0), remove: rate.is_none() }];
        let entries = vec![EntryData { entity, ops }];
        self.say(&AlterClientQuotasRequest { entries, validate_only }, 1);
        let mut buf = Vec::new();
        let r: AlterClientQuotasResponse<'_> = self.hear(1, &mut buf);
        (r.entries[0].error_code, r.entries[0].error_message.unwrap_or("").into())
    }

    /// All limits that a filter finds, as text.
    fn limits(&mut self, components: &[(&str, i8, Option<&str>)], strict: bool) -> Result<Vec<String>, i16> {
        use describe_client_quotas_request::*;
        let components = components.iter().map(|(entity_type, match_type, name)| ComponentData {
            entity_type,
            match_type: *match_type,
            r#match: *name,
        });
        self.say(&DescribeClientQuotasRequest { components: components.collect(), strict }, 1);
        let mut buf = Vec::new();
        let r: DescribeClientQuotasResponse<'_> = self.hear(1, &mut buf);
        let Some(entries) = r.entries else { return Err(r.error_code) };
        let one = |e: &describe_client_quotas_response::EntryData<'_>| {
            let names: Vec<_> =
                e.entity.iter().map(|p| format!("{} {}", p.entity_type, p.entity_name.unwrap_or("*"))).collect();
            let values: Vec<_> = e.values.iter().map(|v| format!("{} {}", v.key, v.value)).collect();
            format!("{}: {}", names.join(", "), values.join(", "))
        };
        Ok(entries.iter().map(one).collect())
    }
}

fn server(name: &str) -> SocketAddr {
    server_with(name, None)
}

fn server_with(name: &str, metrics: Option<TcpListener>) -> SocketAddr {
    let data = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&data);
    let options = Options {
        listen: ([127, 0, 0, 1], 0).into(),
        tls: None,
        users: None,
        data,
        threads: 2,
        memory: 64 << 20,
        settings: Settings { durable: false, chunk: 4 << 20, ..Default::default() },
        metrics,
    };
    let address = start(options).unwrap().0;
    assert_eq!(Client::new(address, "operator").create(&["t"], 1, 7), (vec![0], 0));
    address
}

fn records(size: usize) -> Vec<u8> {
    batch::build(&[(0, b"", &vec![7; size])], -1, -1, -1)
}

/// The answer comes at once and says how long to wait. What the client sends in spite of that stays where it is until then.
#[test]
fn who_sends_too_much_is_quiet_for_a_while() {
    let address = server("limits-produce");
    let mut operator = Client::new(address, "operator");
    assert_eq!(operator.limit(Some("app"), "producer_byte_rate", Some(10_000.0)).0, 0);
    let (mut app, mut other, big) = (Client::new(address, "app"), Client::new(address, "other"), records(16_000));
    let begin = Instant::now();
    // 6,000 more than may come at once.
    let wait = app.produce(&big);
    assert!((500..900).contains(&wait), "{wait} ms");
    let delay = Duration::from_millis(wait as u64);
    assert!(begin.elapsed() < delay, "the answer has waited too");
    // Another connection with the same name shares the limit. Its first request is always taken.
    let more = Client::new(address, "app").produce(&records(1_000));
    assert!(more > 100, "{more} ms");
    // Check the other client's allowance while this one waits. Twenty round trips can outlast that wait.
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..20 {
                assert_eq!(other.produce(&big), 0);
            }
        });
        app.produce(&records(10));
        assert!(begin.elapsed() >= delay, "only {:?} of {wait} ms", begin.elapsed());
    });
    // A limit that is gone does not count any more.
    assert_eq!(operator.limit(Some("app"), "producer_byte_rate", None).0, 0);
    assert_eq!(Client::new(address, "app").produce(&big), 0);
}

/// Without an answer nobody can tell the client to wait. Its connection is quiet all the same.
#[test]
fn who_wants_no_answer_waits_too() {
    let address = server("limits-silent");
    let mut operator = Client::new(address, "operator");
    assert_eq!(operator.limit(Some("app"), "producer_byte_rate", Some(500_000.0)).0, 0);
    let (mut app, begin) = (Client::new(address, "app"), Instant::now());
    // So large that a helper reads it: twice as much as may come at once.
    app.send(&records(1_000_000), 0);
    app.say(&MetadataRequest { topics: None, ..Default::default() }, 9);
    assert_eq!(app.hear::<MetadataResponse<'_>>(9, &mut Vec::new()).throttle_time_ms, 0);
    assert!((950..3_000).contains(&begin.elapsed().as_millis()), "{:?}", begin.elapsed());
}

/// What a client has sent before it went is stored, and its connection ends then. It does not stay for a wait that nobody needs any more.
#[test]
fn who_goes_leaves_nothing_behind() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let metrics = listener.local_addr().unwrap();
    let address = server_with("limits-gone", Some(listener));
    let mut operator = Client::new(address, "operator");
    let mut end = || {
        use list_offsets_request::*;
        let partitions = vec![ListOffsetsPartition { timestamp: -1, ..Default::default() }];
        let topics = vec![ListOffsetsTopic { name: "t", partitions }];
        operator.say(&ListOffsetsRequest { replica_id: -1, topics, ..Default::default() }, 5);
        operator.hear::<ListOffsetsResponse<'_>>(5, &mut Vec::new()).topics[0].partitions[0].offset
    };
    assert_eq!(end(), 0);
    let mut other = Client::new(address, "operator");
    assert_eq!(other.limit(Some("app"), "producer_byte_rate", Some(1.0)).0, 0);
    let mut app = Client::new(address, "app");
    assert_eq!(app.produce(&records(1_000)), 30_000);
    (0..5).for_each(|_| app.send(&records(1_000), 0));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(end(), 1);
    drop(app);
    let open = || {
        let (mut stream, mut text) = (TcpStream::connect(metrics).unwrap(), String::new());
        stream.write_all(b"GET /metrics HTTP/1.1\r\nHost: here\r\n\r\n").unwrap();
        stream.read_to_string(&mut text).unwrap();
        text.lines().find_map(|l| l.strip_prefix("velocior_connections ")).unwrap().parse::<usize>().unwrap()
    };
    let begin = Instant::now();
    while (end(), open()) != (6, 2) {
        assert!(begin.elapsed() < Duration::from_secs(10), "{} records, {} connections", end(), open());
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn who_reads_too_much_gets_a_little_often() {
    let address = server("limits-fetch");
    let mut operator = Client::new(address, "operator");
    for _ in 0..30 {
        assert_eq!(operator.produce(&records(2_000)), 0);
    }
    // For everybody without a limit of its own.
    assert_eq!(operator.limit(None, "consumer_byte_rate", Some(10_000.0)).0, 0);
    let (mut app, begin, mut all) = (Client::new(address, "app"), Instant::now(), 0);
    for n in 0..3 {
        let (bytes, wait) = app.fetch();
        // Not more than one second allows, although the client asks for more, and wants to wait until there is more.
        assert!((1..=10_000).contains(&bytes), "{bytes} bytes");
        assert_eq!(wait > 0, n > 0, "{wait} ms after {n} answers before");
        all += bytes;
    }
    let least = (all - 10_000) as f64 / 10_000.0 - 1.0;
    assert!(begin.elapsed().as_secs_f64() >= least, "{all} bytes after {:?}", begin.elapsed());
}

/// Any request costs time. Nobody waits longer than a second for that.
#[test]
fn work_has_a_limit_too() {
    let address = server("limits-work");
    let mut operator = Client::new(address, "operator");
    assert_eq!(operator.limit(Some("app"), "request_percentage", Some(0.0001)).0, 0);
    let mut app = Client::new(address, "app");
    let ask = |app: &mut Client| {
        app.say(&MetadataRequest { topics: None, ..Default::default() }, 9);
        app.hear::<MetadataResponse<'_>>(9, &mut Vec::new()).throttle_time_ms
    };
    let begin = Instant::now();
    let waits: Vec<i32> = (0..2).map(|_| ask(&mut app)).collect();
    assert_eq!(waits, [1_000; 2]);
    assert!((900..5_000).contains(&begin.elapsed().as_millis()), "{:?}", begin.elapsed());
    assert_eq!(ask(&mut operator), 0);
    // Most work is not done where the connection is. This limit is enough to read a request, and not to look at a thousand topics.
    let names: Vec<String> = (0..1_000).map(|n| format!("many-{n}")).collect();
    assert_eq!(operator.create(&names.iter().map(|n| &**n).collect::<Vec<_>>(), 1, 7).1, 0);
    assert_eq!(operator.limit(Some("web"), "request_percentage", Some(0.01)).0, 0);
    let mut web = Client::new(address, "web");
    web.say(&MetadataRequest { topics: Some(vec![]), ..Default::default() }, 9);
    assert_eq!(web.hear::<MetadataResponse<'_>>(9, &mut Vec::new()).throttle_time_ms, 0);
    let wait = ask(&mut web);
    assert!(wait > 300, "{wait} ms");
    // Such a long list is made by a helper.
    assert_eq!(operator.create(&["large"], 20_000, 7), (vec![0], 0));
    assert_eq!(operator.limit(Some("shop"), "request_percentage", Some(0.01)).0, 0);
    let wait = ask(&mut Client::new(address, "shop"));
    assert!(wait > 300, "{wait} ms");
    // The core has to look through all limits, to find one of them.
    let names: Vec<String> = (0..8_000).map(|n| format!("client-{n}")).collect();
    let entry = |name| alter_client_quotas_request::EntryData {
        entity: vec![alter_client_quotas_request::EntityData { entity_type: "client-id", entity_name: Some(name) }],
        ops: vec![alter_client_quotas_request::OpData { key: "producer_byte_rate", value: 1e9, remove: false }],
    };
    let entries = names.iter().map(|n| entry(&**n)).collect();
    operator.say(&AlterClientQuotasRequest { entries, validate_only: false }, 1);
    let mut buf = Vec::new();
    assert!(operator.hear::<AlterClientQuotasResponse<'_>>(1, &mut buf).entries.iter().all(|e| e.error_code == 0));
    assert_eq!(operator.limit(Some("last"), "request_percentage", Some(0.01)).0, 0);
    let (entity_type, name) = ("client-id", Some("last"));
    let components = vec![describe_client_quotas_request::ComponentData { entity_type, match_type: 0, r#match: name }];
    let mut last = Client::new(address, "last");
    last.say(&DescribeClientQuotasRequest { components, strict: true }, 1);
    let found: DescribeClientQuotasResponse<'_> = last.hear(1, &mut buf);
    assert_eq!((found.entries.unwrap().len(), found.throttle_time_ms), (1, 1_000));
}

/// A server that ends with its test, also if the test fails. Whoever reads what the test says would wait for the server otherwise.
#[cfg(target_os = "linux")]
struct Running(Child);

#[cfg(target_os = "linux")]
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// However many requests there are, the server works for the client as long as its limit says.
#[cfg(target_os = "linux")]
#[test]
fn the_time_for_a_client_is_measured() {
    let data = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("limits-time");
    let _ = fs::remove_dir_all(&data);
    // In a process of its own nothing else uses these threads.
    let options =
        ["--listen", "127.0.0.1:0", "--threads", "1", "--confirm", "system", "--data", data.to_str().unwrap()];
    let p = Command::new(env!("CARGO_BIN_EXE_velocior")).args(options).stdout(Stdio::piped()).spawn().unwrap();
    let mut p = Running(p);
    let mut line = String::new();
    BufReader::new(p.0.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let address = line.split(' ').nth(2).unwrap().parse().unwrap();
    // How long its thread has worked, and how long it was ready to and had to wait for a processor.
    let worked = || -> [u64; 2] {
        let threads = fs::read_dir(format!("/proc/{}/task", p.0.id())).unwrap().map(|t| t.unwrap().path());
        let mut net = threads.filter(|t| fs::read_to_string(t.join("comm")).unwrap().starts_with("net-"));
        let all = fs::read_to_string(net.next().unwrap().join("schedstat")).unwrap();
        let mut all = all.split(' ').map(|n| n.parse().unwrap());
        [all.next().unwrap(), all.next().unwrap()]
    };
    let mut operator = Client::new(address, "operator");
    assert_eq!(operator.create(&["t"], 1, 7), (vec![0], 0));
    assert_eq!(operator.limit(Some("app"), "request_percentage", Some(5.0)).0, 0);
    let (mut app, batch, mut buf) = (Client::new(address, "app"), records(100), Vec::new());
    let mut work = || {
        (0..16).for_each(|_| app.send(&batch, -1));
        (0..16).map(|_| app.hear::<ProduceResponse<'_>>(9, &mut buf).throttle_time_ms).max().unwrap()
    };
    // At first it may use as much as in one second. The server goes by the clock, so a wait for a processor counts as well.
    let (begin, before) = (Instant::now(), worked());
    while work() == 0 {
        assert!(begin.elapsed() < Duration::from_secs(30), "it never has to wait");
    }
    let after = worked();
    let first = (after[0] + after[1] - before[0] - before[1]) as f64 / 1e6;
    let begin = Instant::now();
    while begin.elapsed() < Duration::from_millis(1500) {
        work();
    }
    let then = (worked()[0] - after[0]) as f64 / begin.elapsed().as_nanos() as f64 * 100.0;
    drop(p);
    assert!(first > 40.0 && then < 10.0, "{first:.1} ms and then {then:.1} % of a processor");
}

/// Eleven seconds' worth at once, as in Kafka. Then a new client gets an error, and an old one waits.
#[test]
fn who_makes_too_many_partitions_hears_it() {
    let address = server("limits-changes");
    let mut operator = Client::new(address, "operator");
    assert_eq!(operator.limit(Some("app"), "controller_mutation_rate", Some(10.0)).0, 0);
    let mut app = Client::new(address, "app");
    let (errors, wait) = app.create(&["a", "b", "c"], 58, 7);
    assert_eq!(errors, [0, 0, 89]);
    assert!((1..=600).contains(&wait), "{wait} ms");
    // Now it has waited.
    assert_eq!(app.create(&["c"], 4, 7), (vec![0], 0));
    // Version 5 accepts the change and reports the debt. Even a completely refilled meter holds only 110.
    let (errors, wait) = app.create(&["d"], 111, 5);
    assert_eq!(errors, [0]);
    assert!(wait >= 100, "{wait} ms");
    assert_eq!(operator.create(&["e"], 500, 7), (vec![0], 0));
}

#[test]
fn an_operator_sees_what_counts_and_what_is_wrong() {
    let address = server("limits-operator");
    let mut c = Client::new(address, "operator");
    let (produce, fetch) = ("producer_byte_rate", "consumer_byte_rate");
    for (name, key, rate) in [(Some("app"), produce, 1024.0), (Some("app"), fetch, 2048.0), (None, produce, 512.0)] {
        assert_eq!(c.limit(name, key, Some(rate)), (0, String::new()));
    }
    let (app, all) = (
        "client-id app: producer_byte_rate 1024, consumer_byte_rate 2048".to_string(),
        "client-id *: producer_byte_rate 512".to_string(),
    );
    assert_eq!(c.limits(&[], false).unwrap(), [all.clone(), app.clone()]);
    assert_eq!(c.limits(&[("client-id", 0, Some("app"))], false).unwrap(), [&*app]);
    assert_eq!(c.limits(&[("client-id", 1, None)], true).unwrap(), [&*all]);
    assert_eq!(c.limits(&[("client-id", 2, None)], true).unwrap(), [all, app]);
    let nobody: [&str; 0] = [];
    assert_eq!(c.limits(&[("client-id", 2, None), ("user", 2, None)], true).unwrap(), nobody);
    assert_eq!(c.limits(&[("ip", 2, None)], false).unwrap(), nobody);
    // Somebody only wants to know whether that would be right.
    assert_eq!(c.limit_or_try(Some("app"), produce, None, true).0, 0);
    assert_eq!(c.limit_or_try(Some("web"), produce, Some(1.0), true).0, 0);
    assert_eq!(c.limits(&[], false).unwrap().len(), 2);
    // What makes no sense.
    assert_eq!(c.limits(&[("client-id", 2, None), ("client-id", 1, None)], false), Err(42));
    assert_eq!(c.limits(&[("client-id", 0, None)], false), Err(42));
    assert_eq!(c.limits(&[("client-id", 7, None)], false), Err(42));
    assert_eq!(c.limits(&[("group", 2, None)], false), Err(35));
    for (key, rate, text) in [
        ("byte_rate", 1.0, "Invalid configuration key byte_rate"),
        (produce, 0.0, "Quota producer_byte_rate must be greater than 0"),
        (fetch, f64::NAN, "Quota consumer_byte_rate must be greater than 0"),
        (fetch, 1.5, "consumer_byte_rate cannot be a fractional value."),
        (fetch, 1e19, "Proposed value for consumer_byte_rate is too large."),
    ] {
        assert_eq!(c.limit(Some("app"), key, Some(rate)), (42, text.to_string()));
    }
    assert_eq!(c.limit(Some(""), produce, Some(1.0)), (42, "Empty client-id not supported".to_string()));
    // Whatever is not there is easily taken away.
    assert_eq!(c.limit(Some("web"), produce, None).0, 0);
    assert_eq!(c.limit(None, produce, None).0, 0);
    assert_eq!(c.limits(&[], false).unwrap().len(), 1);
}
