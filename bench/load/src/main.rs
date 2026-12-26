//! Load for any server that speaks the Kafka protocol, and what the clients see of it.
//!
//! With `--rate`, every batch is due at a fixed time. Latency counts from that time and not from when the batch could be sent, so a server
//! that stalls for a moment cannot hide it: everything that was due during the stall counts as late. Without `--rate` each producer sends as
//! fast as its window allows.
use std::{
    io::{self, Read, Write},
    net::TcpStream,
    process::exit,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
        mpsc::sync_channel,
    },
    thread,
    time::{Duration, Instant},
};
use stream_engine::protocol::{batch, messages::*, request, wire::Records};

const HELP: &str = "Usage: load [--server HOST:PORT] [--topic NAME] [--partitions N] [--producers N] [--consumers N]
            [--size BYTES] [--batch RECORDS] [--window REQUESTS] [--rate RECORDS_PER_SECOND] [--seconds N] [--warm N]

  --rate 0     as fast as possible (default)
  --warm 2     seconds at the start that do not count
  --window 5   requests of one producer that may wait for an answer";

/// Bytes before the content of records repeats.
const NOISE: usize = 4 << 20;

struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    fn new(server: &str) -> io::Result<Client> {
        let stream = TcpStream::connect(server)?;
        stream.set_nodelay(true)?;
        Ok(Client { stream, buf: Vec::new() })
    }

    /// The next response, without its length.
    fn hear(&mut self) -> io::Result<&[u8]> {
        let mut len = [0; 4];
        self.stream.read_exact(&mut len)?;
        self.buf.resize(u32::from_be_bytes(len) as usize, 0);
        self.stream.read_exact(&mut self.buf)?;
        Ok(&self.buf)
    }
}

/// Milliseconds since 1970, for the time of a record.
fn wall() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

#[derive(Default)]
struct Seen {
    /// Microseconds, one for each batch.
    late: Vec<u32>,
    records: u64,
}

fn report(what: &str, all: Vec<Seen>, size: usize, seconds: f64) {
    let records: u64 = all.iter().map(|s| s.records).sum();
    let mut late: Vec<u32> = all.into_iter().flat_map(|s| s.late).collect();
    late.sort_unstable();
    let at = |q: f64| {
        late.get(((late.len() as f64 * q) as usize).min(late.len().saturating_sub(1)))
            .map_or(0.0, |x| *x as f64 / 1000.0)
    };
    println!(
        "{what}: {:.0} records/s, {:.1} MB/s, ms: p50 {:.2}, p90 {:.2}, p99 {:.2}, p99.9 {:.2}, max {:.2}",
        records as f64 / seconds,
        records as f64 * size as f64 / 1e6 / seconds,
        at(0.5),
        at(0.9),
        at(0.99),
        at(0.999),
        at(1.0)
    );
}

fn main() -> io::Result<()> {
    let (mut server, mut topic) = ("127.0.0.1:9092".to_string(), format!("load-{}", wall()));
    let names = ["partitions", "producers", "consumers", "size", "batch", "window", "rate", "seconds", "warm"];
    let mut numbers = [8.0, 4.0, 0.0, 1024.0, 16.0, 5.0, 0.0, 10.0, 2.0];
    let mut args = std::env::args().skip(1);
    while let Some(name) = args.next() {
        let place = name.strip_prefix("--").and_then(|n| names.iter().position(|x| *x == n));
        match (name.as_str(), place, args.next()) {
            ("--server", _, Some(v)) => server = v,
            ("--topic", _, Some(v)) => topic = v,
            (_, Some(i), Some(v)) if v.parse::<f64>().is_ok_and(|n| n >= 0.0) => numbers[i] = v.parse().unwrap(),
            _ => {
                eprintln!("{HELP}");
                exit(2)
            }
        }
    }
    let [partitions, producers, consumers, size, count, window, rate] = std::array::from_fn(|i| numbers[i] as usize);
    let [.., seconds, warm] = numbers;
    let mut admin = Client::new(&server)?;
    let new = create_topics_request::CreatableTopic {
        name: &topic,
        num_partitions: partitions as i32,
        replication_factor: 1,
        ..Default::default()
    };
    let create = CreateTopicsRequest { topics: vec![new], timeout_ms: 10_000, ..Default::default() };
    admin.stream.write_all(&request::ask(&create, 5, 0, "load"))?;
    admin.hear()?;
    thread::sleep(Duration::from_millis(500));

    let begin = Instant::now();
    let stop = AtomicBool::new(false);
    let failed = AtomicUsize::new(0);
    let since = |t: Instant| t.duration_since(begin).as_micros() as u64;
    let (from, to) = ((warm * 1e6) as u64, ((warm + seconds) * 1e6) as u64);
    let counts = |due: u64| (from..to).contains(&due);
    let gap = if rate == 0 { 0 } else { (producers * count) as u64 * 1_000_000 / rate as u64 };
    let (topic, server) = (topic.as_str(), server.as_str());
    let (sent, got) = thread::scope(|s| {
        let consumers: Vec<_> = (0..consumers)
            .map(|n| {
                let (stop, counts, since) = (&stop, &counts, &since);
                s.spawn(move || -> io::Result<Seen> {
                    let (mut c, mut seen) = (Client::new(server)?, Seen::default());
                    let mut offsets: Vec<(i32, i64)> =
                        (n..partitions).step_by(consumers).map(|p| (p as i32, 0)).collect();
                    while !stop.load(Relaxed) {
                        let one = |p: &(i32, i64)| fetch_request::FetchPartition {
                            partition: p.0,
                            fetch_offset: p.1,
                            partition_max_bytes: 1 << 20,
                            ..Default::default()
                        };
                        let topics = vec![fetch_request::FetchTopic {
                            topic,
                            partitions: offsets.iter().map(one).collect(),
                            ..Default::default()
                        }];
                        let ask = FetchRequest {
                            max_wait_ms: 500,
                            min_bytes: 1,
                            max_bytes: 50 << 20,
                            topics,
                            ..Default::default()
                        };
                        c.stream.write_all(&request::ask(&ask, 11, 0, "load"))?;
                        let (_, answer): (_, FetchResponse<'_>) =
                            request::hear(c.hear()?, 11).map_err(|_| io::ErrorKind::InvalidData)?;
                        let now = since(Instant::now());
                        for p in answer.responses.iter().flat_map(|t| &t.partitions) {
                            let place = offsets.iter_mut().find(|o| o.0 == p.partition_index).unwrap();
                            let Records::Here(records) = p.records else { continue };
                            for (b, bytes) in batch::split(records).filter(|b| b.0.base >= place.1).collect::<Vec<_>>()
                            {
                                place.1 = b.end();
                                let due = batch::records(bytes)
                                    .next()
                                    .and_then(|r| r.value?.get(..8)?.try_into().ok())
                                    .map_or(0, u64::from_be_bytes);
                                if counts(due) {
                                    seen.late.push(now.saturating_sub(due) as u32);
                                    seen.records += b.count as u64;
                                }
                            }
                        }
                    }
                    Ok(seen)
                })
            })
            .collect();
        let producers: Vec<_> = (0..producers)
            .map(|n| {
                let (failed, counts, since) = (&failed, &counts, &since);
                s.spawn(move || -> io::Result<Seen> {
                    let mut c = Client::new(server)?;
                    let mut stream = c.stream.try_clone()?;
                    let (tx, rx) = sync_channel::<u64>(window.max(1) - 1);
                    let answers = thread::spawn(move || -> io::Result<(Vec<(u64, u64)>, usize)> {
                        let (mut all, mut bad) = (Vec::new(), 0);
                        for due in rx {
                            let (_, r): (_, ProduceResponse<'_>) =
                                request::hear(c.hear()?, 7).map_err(|_| io::ErrorKind::InvalidData)?;
                            bad += r
                                .responses
                                .iter()
                                .flat_map(|t| &t.partition_responses)
                                .filter(|p| p.error_code != 0)
                                .count();
                            all.push((due, begin.elapsed().as_micros() as u64));
                        }
                        Ok((all, bad))
                    });
                    // Every record is a different piece of this. The bytes do not compress, neither here nor in whatever stores the disk.
                    let mut x = 0x9e37_79b9_7f4a_7c15u64 + n as u64;
                    let noise: Vec<u8> = (0..NOISE + size)
                        .map(|_| {
                            x ^= x << 13;
                            x ^= x >> 7;
                            x ^= x << 17;
                            x as u8
                        })
                        .collect();
                    let (mut at, mut head) = (0, vec![0; size]);
                    let first = gap * n as u64 / producers as u64;
                    for i in 0.. {
                        let mut due = since(Instant::now());
                        if gap > 0 {
                            let planned = first + gap * i;
                            thread::sleep(Duration::from_micros(planned.saturating_sub(due)));
                            due = planned;
                        }
                        if due >= to {
                            break;
                        }
                        if gap > 0 && tx.send(due).is_err() {
                            break;
                        }
                        let time = wall();
                        let mut values = (0..count).map(|_| {
                            at = (at + size) % NOISE;
                            (time, &b""[..], &noise[at..at + size])
                        });
                        // The first one says when its batch was due.
                        head.copy_from_slice(values.next().unwrap().2);
                        head[..8.min(size)].copy_from_slice(&due.to_be_bytes()[..8.min(size)]);
                        let all: Vec<_> = std::iter::once((time, &b""[..], &head[..])).chain(values).collect();
                        let records = batch::build(&all, -1, -1, -1);
                        let index = ((n as u64 + i * producers as u64) % partitions as u64) as i32;
                        let topic_data = vec![produce_request::TopicProduceData {
                            name: topic,
                            partition_data: vec![produce_request::PartitionProduceData {
                                index,
                                records: Records::Here(&records),
                            }],
                            ..Default::default()
                        }];
                        let ask = ProduceRequest { acks: -1, timeout_ms: 30_000, topic_data, ..Default::default() };
                        let ask = request::ask(&ask, 7, i as i32, "load");
                        // At full speed the time a batch waits for its turn is the load's own doing, so it counts from when it is sent.
                        if gap == 0 && tx.send(since(Instant::now())).is_err() {
                            break;
                        }
                        stream.write_all(&ask)?;
                    }
                    drop(tx);
                    let (all, bad) = answers.join().unwrap()?;
                    failed.fetch_add(bad, Relaxed);
                    let late: Vec<u32> = all.iter().filter(|a| counts(a.0)).map(|a| (a.1 - a.0) as u32).collect();
                    Ok(Seen { records: (late.len() * count) as u64, late })
                })
            })
            .collect();
        let sent: io::Result<Vec<Seen>> = producers.into_iter().map(|p| p.join().unwrap()).collect();
        thread::sleep(Duration::from_millis(if consumers.is_empty() { 0 } else { 1000 }));
        stop.store(true, Relaxed);
        let got: io::Result<Vec<Seen>> = consumers.into_iter().map(|c| c.join().unwrap()).collect();
        (sent, got)
    });
    report("produce", sent?, size, seconds);
    if consumers > 0 {
        report("consume", got?, size, seconds);
    }
    match failed.into_inner() {
        0 => Ok(()),
        n => Err(io::Error::other(format!("{n} batches were refused"))),
    }
}
