//! The real server with its sockets and threads, and many clients at once. What the core decides is tested in `simulation`.
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    thread,
    time::Duration,
};
use stream_engine::{
    core::Settings,
    protocol::{batch, messages::*, request, wire::Message, wire::Records},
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
}

impl Client {
    fn new(server: SocketAddr) -> Client {
        let stream = TcpStream::connect(server).unwrap();
        stream.set_nodelay(true).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        Client { stream, buf: Vec::new(), said: 0, heard: 0 }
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
        let partition = produce_request::PartitionProduceData { index, records: Records::Here(&records) };
        let topic =
            produce_request::TopicProduceData { name: TOPIC, partition_data: vec![partition], ..Default::default() };
        self.say(&ProduceRequest { acks: -1, timeout_ms: 1000, topic_data: vec![topic], ..Default::default() }, 7);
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
    let data = std::env::temp_dir().join(format!("stream-engine-{name}"));
    let _ = std::fs::remove_dir_all(&data);
    let options = Options { listen: ([127, 0, 0, 1], 0).into(), data, threads: 4, memory: 64 << 20, settings };
    let address = start(options).unwrap();
    let mut c = Client::new(address);
    let new = create_topics_request::CreatableTopic {
        name: TOPIC,
        num_partitions: CLIENTS,
        replication_factor: 1,
        ..Default::default()
    };
    c.say(&CreateTopicsRequest { topics: vec![new], timeout_ms: 1000, ..Default::default() }, 5);
    let r: CreateTopicsResponse<'_> = c.hear(5);
    assert_eq!(r.topics[0].error_code, 0);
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
