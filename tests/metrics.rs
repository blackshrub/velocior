//! What the server says about itself over HTTP, while clients use it.
use std::{
    collections::BTreeSet,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use velocior::{
    core::Settings,
    protocol::{
        batch,
        messages::{offset_commit_request::*, *},
        request,
        wire::{Message, Records},
    },
    server::{Options, start},
};

/// More than the core tells at once, both of partitions and of offsets.
const PARTITIONS: i32 = 600;

/// Asks one thing after the other.
struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
    asked: i32,
}

impl Client {
    fn ask<'a, 'b, M: Message<'b>>(&'b mut self, message: &impl Message<'a>, version: i16) -> M {
        self.stream.write_all(&request::ask(message, version, self.asked, "test")).unwrap();
        self.asked += 1;
        let mut len = [0; 4];
        self.stream.read_exact(&mut len).unwrap();
        self.buf.resize(u32::from_be_bytes(len) as usize, 0);
        self.stream.read_exact(&mut self.buf).unwrap();
        request::hear(&self.buf, version).unwrap().1
    }
}

/// Returns the address for clients, and the one for questions about the server. It runs until the test program ends.
fn server(name: &str) -> (SocketAddr, SocketAddr) {
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&data);
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let metrics = listener.local_addr().unwrap();
    let options = Options {
        listen: ([127, 0, 0, 1], 0).into(),
        tls: None,
        users: None,
        data,
        threads: 2,
        memory: 64 << 20,
        settings: Settings { advertised: Some(("log.example.com".into(), 9092)), ..Default::default() },
        metrics: Some(listener),
    };
    (start(options).unwrap().0, metrics)
}

/// Everything the server says to this, until it ends the connection.
fn say(metrics: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(metrics).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    answer
}

/// Returns the status and the text.
fn get(metrics: SocketAddr, path: &str) -> (String, String) {
    let answer = say(metrics, &format!("GET {path} HTTP/1.1\r\nHost: here\r\n\r\n"));
    let (head, text) = answer.split_once("\r\n\r\n").unwrap();
    assert!(head.contains(&format!("\r\nContent-Length: {}\r\n", text.len())), "{head}");
    (head[9..12].into(), text.into())
}

#[test]
fn the_numbers_are_what_clients_did() {
    let (address, metrics) = server("metrics");
    let mut c = Client { stream: TcpStream::connect(address).unwrap(), buf: Vec::new(), asked: 0 };
    let topic = create_topics_request::CreatableTopic {
        name: "t",
        num_partitions: PARTITIONS,
        replication_factor: 1,
        ..Default::default()
    };
    let topics = CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() };
    assert_eq!(c.ask::<CreateTopicsResponse<'_>>(&topics, 5).topics[0].error_code, 0);

    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    let records = batch::build(&[(now, &b""[..], &b"content"[..]); 5], -1, -1, -1);
    let data = produce_request::PartitionProduceData { index: 0, records: Records::Here(&records) };
    let topic = produce_request::TopicProduceData { name: "t", partition_data: vec![data], ..Default::default() };
    let five = ProduceRequest { acks: -1, timeout_ms: 1000, topic_data: vec![topic], ..Default::default() };
    assert_eq!(c.ask::<ProduceResponse<'_>>(&five, 7).responses[0].partition_responses[0].error_code, 0);

    let first = fetch_request::FetchPartition { partition_max_bytes: 1 << 20, ..Default::default() };
    let topic = fetch_request::FetchTopic { topic: "t", partitions: vec![first], ..Default::default() };
    let all = FetchRequest { max_bytes: 1 << 20, topics: vec![topic], ..Default::default() };
    let Records::Here(fetched) = c.ask::<FetchResponse<'_>>(&all, 11).responses[0].partitions[0].records else {
        panic!("no records")
    };
    assert_eq!(fetched.len(), records.len());

    // The group has read three of five records, and it never came to the last partition.
    let offset = |i| OffsetCommitRequestPartition {
        partition_index: i,
        committed_offset: if i == 0 { 3 } else { 0 },
        ..Default::default()
    };
    let topic = OffsetCommitRequestTopic {
        name: "t",
        partitions: (0..PARTITIONS - 1).map(offset).collect(),
        ..Default::default()
    };
    let commit = OffsetCommitRequest {
        group_id: "a\"b\\c\nd",
        generation_id_or_member_epoch: -1,
        topics: vec![topic],
        ..Default::default()
    };
    let done: OffsetCommitResponse<'_> = c.ask(&commit, 7);
    assert!(done.topics[0].partitions.iter().all(|p| p.error_code == 0));

    let (status, text) = get(metrics, "/metrics");
    assert_eq!(status, "200");
    let (group, bytes) = (r#"consumergroup="a\"b\\c\nd""#, records.len());
    for line in [
        r#"kafka_topic_partitions{topic="t"} 600"#,
        r#"kafka_topic_partition_leader{partition="599",topic="t"} 1"#,
        r#"kafka_topic_partition_leader_is_preferred{partition="599",topic="t"} 1"#,
        r#"kafka_topic_partition_replicas{partition="599",topic="t"} 1"#,
        r#"kafka_topic_partition_in_sync_replica{partition="599",topic="t"} 1"#,
        r#"kafka_topic_partition_under_replicated_partition{partition="599",topic="t"} 0"#,
        "kafka_brokers 1",
        r#"kafka_broker_info{address="log.example.com:9092",id="1"} 1"#,
        "velocior_disk_full 0",
        r#"kafka_topic_partition_current_offset{partition="0",topic="t"} 5"#,
        r#"kafka_topic_partition_current_offset{partition="599",topic="t"} 0"#,
        r#"kafka_topic_partition_oldest_offset{partition="0",topic="t"} 0"#,
        &format!(r#"velocior_partition_bytes_in_total{{partition="0",topic="t"}} {bytes}"#),
        &format!(r#"kafka_consumergroup_members{{{group}}} 0"#),
        &format!(r#"kafka_consumergroup_current_offset{{{group},partition="0",topic="t"}} 3"#),
        &format!(r#"kafka_consumergroup_current_offset{{{group},partition="599",topic="t"}} -1"#),
        &format!(r#"kafka_consumergroup_current_offset_sum{{{group},topic="t"}} 3"#),
        &format!(r#"kafka_consumergroup_lag{{{group},partition="0",topic="t"}} 2"#),
        &format!(r#"kafka_consumergroup_lag{{{group},partition="598",topic="t"}} 0"#),
        &format!(r#"kafka_consumergroup_lag{{{group},partition="599",topic="t"}} -1"#),
        &format!(r#"kafka_consumergroup_lag_sum{{{group},topic="t"}} 2"#),
        "velocior_records_in_total 5",
        "velocior_records_out_total 5",
        &format!("velocior_bytes_in_total {bytes}"),
        &format!("velocior_bytes_out_total {bytes}"),
        r#"velocior_old_bytes_out_total{from="memory"} 0"#,
        r#"velocior_old_bytes_out_total{from="disk"} 0"#,
        "velocior_connections 1",
        concat!("velocior_build_info{version=\"", env!("CARGO_PKG_VERSION"), "\"} 1"),
    ] {
        assert!(text.lines().any(|l| l == line), "this is missing: {line}");
    }
    // Eight numbers of each partition, two of each offset, and 19 more. None is missing where a question ended, and none is there twice.
    let numbers: Vec<_> = text.lines().filter(|l| !l.starts_with('#')).collect();
    let names: BTreeSet<_> = numbers.iter().map(|l| l.rsplit_once(' ').unwrap().0).collect();
    assert_eq!((numbers.len(), names.len()), (10 * 600 + 19, 10 * 600 + 19));
    let value = |name| text.lines().find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse::<u64>().ok()).unwrap();
    // The first files are there already, but nothing beyond them.
    let settings = Settings::default();
    assert!((settings.chunk..16 * settings.chunk).contains(&value("velocior_log_bytes")));
    assert!(value("velocior_disk_free_bytes") > 0);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    assert!((now - 60..=now).contains(&value("process_start_time_seconds")));

    drop(c);
    let begin = Instant::now();
    while !get(metrics, "/metrics").1.contains("\nvelocior_connections 0\n") {
        assert!(begin.elapsed() < Duration::from_secs(20), "a connection that ended still counts");
    }
}

/// One of them, and then more than there are places.
#[test]
fn nobody_waits_for_silent_clients() {
    let metrics = server("metrics-silent").1;
    let mut silent = Vec::new();
    for many in [1, 20] {
        while silent.len() < many {
            let mut stream = TcpStream::connect(metrics).unwrap();
            stream.write_all(b"G").unwrap();
            silent.push(stream);
        }
        for path in ["/live", "/ready", "/metrics"] {
            let begin = Instant::now();
            assert_eq!(get(metrics, path).0, "200");
            // Each of them may take five for its request.
            assert!(begin.elapsed() < Duration::from_secs(2), "{path} had to wait for {many}");
        }
    }
}

#[test]
fn a_wrong_request_gets_an_answer_too() {
    let metrics = server("metrics-wrong").1;
    let long = format!("GET /live HTTP/1.1\r\nX: {}\r\n\r\n", "x".repeat(1 << 20));
    for (request, status) in [
        (&*long, "431"),
        ("GET /other HTTP/1.1\r\n\r\n", "404"),
        ("POST /live HTTP/1.1\r\n\r\n", "405"),
        ("hello\r\n\r\n", "400"),
        ("GET /ready?now HTTP/1.1\r\n\r\n", "200"),
    ] {
        let answer = say(metrics, request);
        assert_eq!(&answer[9..12], status);
        assert_eq!(answer.contains("\r\nAllow: GET\r\n"), status == "405");
    }
}

/// docs/MONITORING.md explains every metric there is, and none that there is not.
#[test]
fn every_metric_is_documented() {
    let (_, metrics) = server("every_metric_is_documented");
    let answer = say(metrics, "GET /metrics HTTP/1.1\r\nConnection: close\r\n\r\n");
    let reported: BTreeSet<&str> =
        answer.lines().filter_map(|line| line.strip_prefix("# TYPE ")?.split(' ').next()).collect();

    let page = include_str!("../docs/MONITORING.md");
    let missing: Vec<_> = reported.iter().filter(|name| !page.contains(&format!("`{name}`"))).collect();
    assert!(missing.is_empty(), "docs/MONITORING.md lacks {missing:?}");

    let table = page.split("\n## ").find(|part| part.starts_with("Every metric")).unwrap();
    let mut names =
        table.split('`').skip(1).step_by(2).filter(|name| name.starts_with("velocior_") || name.starts_with("kafka_"));
    assert_eq!(
        names.find(|name| !reported.contains(name)),
        None,
        "docs/MONITORING.md explains what the server does not report"
    );
}

/// A client may send its last request and go without an answer. Then its words and its end can arrive together.
#[test]
fn whoever_goes_at_once_is_gone() {
    let (address, metrics) = server("metrics-gone");
    let ask = request::ask(&MetadataRequest::default(), 4, 1, "test");
    let all: Vec<_> = (0..500).map(|_| TcpStream::connect(address).unwrap()).collect();
    // The server has seen all of them, so it hears of each again only when something comes.
    std::thread::sleep(Duration::from_millis(100));
    all.into_iter().for_each(|mut c| c.write_all(&ask).unwrap());
    let (begin, mut text) = (Instant::now(), String::new());
    while !text.contains("\nvelocior_connections 0\n") {
        text = get(metrics, "/metrics").1;
        let left = text.lines().find(|l| l.starts_with("velocior_connections ")).unwrap();
        assert!(begin.elapsed() < Duration::from_secs(10), "all clients are gone: {left}");
    }
}
