//! rdkafka for Rust, which is librdkafka in C underneath.
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, Headers, Message, OwnedHeaders};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{pin::pin, thread, thread::sleep};

const PARTITIONS: i32 = 6;
const FIRST: usize = 5000;
const EACH: usize = 500;
const MORE: usize = 100;
const TOPIC: &str = "clients.rdkafka";
const GROUP: &str = "clients.rdkafka.readers";
const LONG: Duration = Duration::from_secs(10);

fn record(n: usize) -> (String, String, String) {
    (format!("key-{}", n % 97), format!("value {n}"), n.to_string())
}

fn config() -> ClientConfig {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", std::env::args().nth(1).unwrap());
    config
}

/// Waits for an answer without a runtime.
fn answer<T>(asked: impl Future<Output = T>) -> T {
    let mut asked = pin!(asked);
    loop {
        if let Poll::Ready(answer) = asked.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            return answer;
        }
        sleep(Duration::from_millis(5));
    }
}

fn write(numbers: Range<usize>, more: &[(&str, &str)]) {
    let mut config = config();
    for (name, value) in more {
        config.set(*name, *value);
    }
    let producer: BaseProducer = config.create().unwrap();
    for n in numbers {
        let (key, value, number) = record(n);
        let headers = OwnedHeaders::new().insert(Header { key: "number", value: Some(&number) });
        producer.send(BaseRecord::to(TOPIC).key(&key).payload(&value).headers(headers)).map_err(|(error, _)| error).unwrap();
        producer.poll(Duration::ZERO);
    }
    producer.flush(3 * LONG).unwrap();
}

/// What a group has read. Each member gets the records of a key in their order, and none twice. A second member may get one again: a partition that moves to
/// it begins where the group has confirmed.
struct Seen {
    all: Range<usize>,
    members: usize,
    now: Mutex<Now>,
}

struct Now {
    left: HashSet<usize>,
    last: HashMap<(usize, String), usize>,
    there: HashSet<usize>,
    end: Instant,
}

impl Seen {
    fn new(all: Range<usize>, members: usize) -> Seen {
        let now = Now { left: all.clone().collect(), last: HashMap::new(), there: HashSet::new(), end: Instant::now() + 4 * LONG };
        Seen { all, members, now: Mutex::new(now) }
    }

    fn take(&self, consumer: &BaseConsumer, member: usize) {
        while Instant::now() < self.now.lock().unwrap().end {
            let Some(message) = consumer.poll(Duration::from_millis(100)) else { continue };
            let message = message.unwrap();
            let text = |bytes: Option<&[u8]>| String::from_utf8(bytes.unwrap().to_vec()).unwrap();
            let headers = message.headers().unwrap();
            let came = (text(message.key()), text(message.payload()), text(headers.get(0).value));
            let n = came.2.parse().unwrap();
            assert!(came == record(n) && headers.count() == 1 && headers.get(0).key == "number", "record {n} came back as {came:?}");
            let mut now = self.now.lock().unwrap();
            let last = now.last.insert((member, came.0), n);
            assert!(self.all.contains(&n) && last.is_none_or(|last| last < n), "record {n} came to member {member} after {last:?}");
            now.there.insert(member);
            if now.left.remove(&n) && now.left.is_empty() {
                now.end = Instant::now() + Duration::from_secs(1); // A second longer, for what should not come any more.
            }
            let alone = now.there.len() < self.members;
            drop(now);
            if alone {
                sleep(Duration::from_millis(10)); // Slow, so that the first one does not read everything before the others are there.
            }
        }
    }

    fn check(&self) {
        let now = self.now.lock().unwrap();
        assert!(now.left.is_empty(), "{} records are missing", now.left.len());
        assert_eq!(now.there.len(), self.members, "members that have read something");
    }
}

fn reader(group: &str) -> BaseConsumer {
    config().set("group.id", group).set("auto.offset.reset", "earliest").create().unwrap()
}

fn read(numbers: Range<usize>, members: usize) {
    let seen = Seen::new(numbers, members);
    thread::scope(|all| {
        for member in 0..members {
            let seen = &seen;
            all.spawn(move || {
                let consumer = reader(GROUP);
                consumer.subscribe(&[TOPIC]).unwrap();
                seen.take(&consumer, member);
                match consumer.commit_consumer_state(CommitMode::Sync) {
                    Ok(()) | Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::NoOffset)) => {} // Or nothing is left to confirm.
                    Err(error) => panic!("{error}"),
                }
            });
        }
    });
    seen.check();
}

fn every(offset: Offset) -> TopicPartitionList {
    let mut list = TopicPartitionList::new();
    (0..PARTITIONS).for_each(|p| list.add_partition_offset(TOPIC, p, offset).unwrap());
    list
}

fn lag() -> i64 {
    let consumer = reader(GROUP);
    let confirmed = consumer.committed_offsets(every(Offset::Invalid), LONG).unwrap();
    let behind = |p: rdkafka::topic_partition_list::TopicPartitionListElem| {
        consumer.fetch_watermarks(TOPIC, p.partition(), LONG).unwrap().1 - p.offset().to_raw().unwrap_or(0).max(0)
    };
    confirmed.elements().into_iter().map(behind).sum()
}

fn partitions() -> i32 {
    let there = reader(GROUP).fetch_metadata(None, LONG).unwrap();
    there.topics().iter().find(|t| t.name() == TOPIC).map_or(0, |t| t.partitions().len() as i32)
}

fn main() {
    let lock = include_str!("../Cargo.lock");
    let version = lock.split("name = \"rdkafka\"\nversion = \"").nth(1).unwrap().split('"').next().unwrap();
    println!("rdkafka {version} Rust");
    let admin: AdminClient<DefaultClientContext> = config().create().unwrap();
    println!("make a topic");
    let topic = NewTopic::new(TOPIC, PARTITIONS, TopicReplication::Fixed(1));
    answer(admin.create_topics(&[topic], &AdminOptions::new())).unwrap().remove(0).unwrap();
    while partitions() != PARTITIONS {
        sleep(Duration::from_millis(50)); // Kafka shows a new topic a moment after it says that it is made.
    }
    println!("write");
    write(0..FIRST, &[]);
    let mut written = FIRST;
    for kind in ["gzip", "snappy", "lz4", "zstd"] {
        println!("write {kind}");
        write(written..written + EACH, &[("compression.type", kind)]);
        written += EACH;
    }
    println!("read in a group of two");
    read(0..written, 2);
    println!("go on where the group was");
    sleep(Duration::from_millis(50));
    let moment = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
    sleep(Duration::from_millis(50));
    let more = written..written + MORE;
    write(more.clone(), &[]);
    assert_eq!(lag(), MORE as i64);
    read(more.clone(), 1);
    assert_eq!(lag(), 0);
    println!("read from a time on");
    let consumer = reader("clients.rdkafka.time");
    consumer.assign(&consumer.offsets_for_times(every(Offset::Offset(moment)), LONG).unwrap()).unwrap();
    let seen = Seen::new(more, 1);
    seen.take(&consumer, 0);
    seen.check();
    println!("delete the topic");
    answer(admin.delete_topics(&[TOPIC], &AdminOptions::new())).unwrap().remove(0).unwrap();
    while partitions() != 0 {
        sleep(Duration::from_millis(50));
    }
    println!("passed");
}
