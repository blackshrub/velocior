//! Load for any server that speaks the Kafka protocol, and for NATS, Iggy and Pulsar, and what the clients see of it.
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
        mpsc::{channel, sync_channel},
    },
    thread,
    time::{Duration, Instant},
};
use velocior::protocol::{batch, messages::*, request, wire::Records};

mod iggy;
mod nats;
mod pulsar;

const HELP: &str = "Usage: load [--server HOST:PORT] [--topic NAME] [--partitions N] [--producers N] [--consumers N]
            [--size BYTES] [--batch RECORDS] [--window REQUESTS] [--rate RECORDS_PER_SECOND] [--seconds N] [--warm N]
            [--behind N] [--speaks kafka|nats|nats-fast|iggy|iggy-disk|pulsar]

  --rate 0     as fast as possible (default)
  --warm 2     seconds at the start that do not count
  --window 5   requests of one producer that may wait for an answer
  --behind 0   seconds that the consumers begin later than the producers, with the first record";

/// Bytes before the content of records repeats.
const NOISE: usize = 4 << 20;

/// One record of a batch begins with the time when the batch was due, and with this. It is the first one, or the last one with NATS, which knows
/// nothing of batches and sends message after message.
const SIGN: [u8; 8] = *b"velocior";

fn due_time(value: &[u8]) -> Option<u64> {
    let (time, sign) = value.first_chunk::<16>()?.split_at(8);
    (sign == SIGN).then(|| u64::from_be_bytes(time.try_into().unwrap()))
}

/// Up to here a consumer counts as one that has read everything, in microseconds.
const NEAR: u64 = 200_000;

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

/// How a producer writes a batch.
enum Speaks {
    Kafka,
    Nats(nats::Pipe),
    Iggy(iggy::Pipe),
    Pulsar(pulsar::Pipe),
}

/// The side of a producer that hears what is confirmed.
enum Ears {
    Kafka(Client),
    Nats(nats::Ears),
    Iggy(iggy::Ears),
    Pulsar(pulsar::Ears),
}

type Values<'a> = [(i64, &'a [u8], &'a [u8])];

impl Speaks {
    /// The bytes of batch `i`. Making them does not count as waiting for the server.
    fn batch(&self, topic: &str, partition: usize, i: u64, values: &Values<'_>) -> Vec<u8> {
        match self {
            Speaks::Kafka => {}
            Speaks::Nats(pipe) => return pipe.batch(partition, i, values),
            Speaks::Iggy(pipe) => return pipe.batch(partition, i, values),
            Speaks::Pulsar(pipe) => return pipe.batch(partition, i, values),
        }
        let records = batch::build(values, -1, -1, -1);
        let topic_data = vec![produce_request::TopicProduceData {
            name: topic,
            partition_data: vec![produce_request::PartitionProduceData {
                index: partition as i32,
                records: Records::Here(&records),
            }],
            ..Default::default()
        }];
        let ask = ProduceRequest { acks: -1, timeout_ms: 30_000, topic_data, ..Default::default() };
        request::ask(&ask, 7, i as i32, "load")
    }
}

impl Ears {
    /// Waits until batch `i` is confirmed: when that was, and how many of its parts were refused.
    fn hear(&mut self, i: u64) -> io::Result<(Instant, usize)> {
        let c = match self {
            Ears::Kafka(c) => c,
            Ears::Nats(ears) => return ears.hear(i),
            Ears::Iggy(ears) => return ears.hear(i),
            Ears::Pulsar(ears) => return ears.hear(i),
        };
        let (_, r): (_, ProduceResponse<'_>) = request::hear(c.hear()?, 7).map_err(|_| io::ErrorKind::InvalidData)?;
        let parts = r.responses.iter().flat_map(|t| &t.partition_responses);
        Ok((Instant::now(), parts.filter(|p| p.error_code != 0).count()))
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
    occupied: u64,
}

/// How long the producer's window was occupied, in batch-microseconds. Count only the part of each wait inside
/// the measured interval, including requests sent during warm-up. Only at full speed is the due time the send time.
fn occupied(times: &[(u64, u64)], from: u64, to: u64) -> u64 {
    times.iter().map(|&(sent, heard)| heard.min(to).saturating_sub(sent.max(from))).sum()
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

/// What a consumer has seen.
#[derive(Default)]
struct Reads {
    size: usize,
    count: usize,
    /// What counts, by when it was due.
    from: u64,
    to: u64,
    seen: Seen,
    /// The partitions that it reads, and how old the last batch from each of them was when it came.
    own: Vec<usize>,
    last: Vec<Option<u64>>,
    /// When it began, when it had read everything there was for the first time, and how many bytes it had read by then.
    began: u64,
    near: Option<u64>,
    until_near: u64,
}

impl Reads {
    fn batch(&mut self, partition: usize, due: u64, now: u64) {
        let late = now.saturating_sub(due);
        if (self.from..self.to).contains(&due) {
            self.seen.late.push(late as u32);
            self.seen.records += self.count as u64;
        }
        if self.near.is_none() {
            self.last[partition] = Some(late);
            self.until_near += (self.size * self.count) as u64;
            if self.own.iter().all(|p| self.last[*p].is_some_and(|l| l < NEAR)) {
                self.near = Some(now);
            }
        }
    }
}

fn consume(server: &str, topic: &str, r: &mut Reads, stop: &AtomicBool, now: impl Fn() -> u64) -> io::Result<()> {
    let mut c = Client::new(server)?;
    let mut offsets: Vec<(i32, i64)> = r.own.iter().map(|p| (*p as i32, 0)).collect();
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
        let ask = FetchRequest { max_wait_ms: 500, min_bytes: 1, max_bytes: 50 << 20, topics, ..Default::default() };
        c.stream.write_all(&request::ask(&ask, 11, 0, "load"))?;
        let (_, answer): (_, FetchResponse<'_>) =
            request::hear(c.hear()?, 11).map_err(|_| io::ErrorKind::InvalidData)?;
        let now = now();
        for p in answer.responses.iter().flat_map(|t| &t.partitions) {
            let place = offsets.iter_mut().find(|o| o.0 == p.partition_index).unwrap();
            let Records::Here(records) = p.records else { continue };
            for (b, bytes) in batch::split(records).filter(|b| b.0.base >= place.1).collect::<Vec<_>>() {
                place.1 = b.end();
                let due = batch::records(bytes).next().and_then(|r| due_time(r.value?));
                r.batch(p.partition_index as usize, due.unwrap_or(0), now);
            }
        }
    }
    Ok(())
}

/// Linux wakes up a thread up to 50 microseconds later than asked, so that it can do several things at once. That would count as latency of the
/// server. All threads that this one starts get the same.
fn be_on_time() {
    unsafe extern "C" {
        fn prctl(what: i32, ...) -> i32;
    }
    const PR_SET_TIMERSLACK: i32 = 29;
    // SAFETY: a plain system call that changes nothing but this thread.
    unsafe { prctl(PR_SET_TIMERSLACK, 1u64) };
}

fn main() -> io::Result<()> {
    let (mut server, mut topic) = ("127.0.0.1:9092".to_string(), format!("load-{}", wall()));
    let mut speaks = "kafka".to_string();
    let names =
        ["partitions", "producers", "consumers", "size", "batch", "window", "rate", "behind", "seconds", "warm"];
    let mut numbers = [8.0, 4.0, 0.0, 1024.0, 16.0, 5.0, 0.0, 0.0, 10.0, 2.0];
    let mut args = std::env::args().skip(1);
    while let Some(name) = args.next() {
        let place = name.strip_prefix("--").and_then(|n| names.iter().position(|x| *x == n));
        match (name.as_str(), place, args.next()) {
            ("--server", _, Some(v)) => server = v,
            ("--topic", _, Some(v)) => topic = v,
            ("--speaks", _, Some(v))
                if ["kafka", "nats", "nats-fast", "iggy", "iggy-disk", "pulsar"].contains(&v.as_str()) =>
            {
                speaks = v
            }
            (_, Some(i), Some(v)) if v.parse::<f64>().is_ok_and(|n| n >= 0.0) => numbers[i] = v.parse().unwrap(),
            _ => {
                eprintln!("{HELP}");
                exit(2)
            }
        }
    }
    let [partitions, producers, consumers, size, count, window, rate] = std::array::from_fn(|i| numbers[i] as usize);
    let [.., behind, seconds, warm] = numbers;
    if size < 16 {
        eprintln!("A record has at least 16 bytes here.");
        exit(2)
    }
    match speaks.as_str() {
        "kafka" => {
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
        }
        "iggy" | "iggy-disk" => iggy::create(&server, &topic, partitions, speaks == "iggy-disk")?,
        "pulsar" => pulsar::create(&server, &topic, partitions)?,
        _ => nats::create(&server, &topic, partitions)?,
    }
    be_on_time();
    thread::sleep(Duration::from_millis(500));

    let begin = Instant::now();
    let stop = AtomicBool::new(false);
    let failed = AtomicUsize::new(0);
    let since = |t: Instant| t.duration_since(begin).as_micros() as u64;
    let (from, to) = ((warm * 1e6) as u64, ((warm + seconds) * 1e6) as u64);
    let counts = |due: u64| (from..to).contains(&due);
    let gap = if rate == 0 { 0 } else { (producers * count) as u64 * 1_000_000 / rate as u64 };
    let (topic, server, speaks) = (topic.as_str(), server.as_str(), speaks.as_str());
    let (sent, got) = thread::scope(|s| {
        let consumers: Vec<_> = (0..consumers)
            .map(|n| {
                let (stop, since) = (&stop, &since);
                let own = (n..partitions).step_by(consumers).collect();
                let mut reads =
                    Reads { size, count, from, to, last: vec![None; partitions], own, ..Default::default() };
                s.spawn(move || -> io::Result<Reads> {
                    thread::sleep(Duration::from_secs_f64(behind));
                    reads.began = since(Instant::now());
                    let now = || since(Instant::now());
                    match speaks {
                        "kafka" => consume(server, topic, &mut reads, stop, now)?,
                        "iggy" | "iggy-disk" => iggy::consume(server, topic, &mut reads, stop, now)?,
                        "pulsar" => pulsar::consume(server, topic, &mut reads, stop, now)?,
                        _ => nats::consume(server, topic, &mut reads, stop, now)?,
                    }
                    Ok(reads)
                })
            })
            .collect();
        let producers: Vec<_> = (0..producers)
            .map(|n| {
                let (failed, counts, since) = (&failed, &counts, &since);
                s.spawn(move || -> io::Result<Seen> {
                    let (mut stream, how, mut ears) = match speaks {
                        "kafka" => {
                            let c = Client::new(server)?;
                            (c.stream.try_clone()?, Speaks::Kafka, Ears::Kafka(c))
                        }
                        "iggy" | "iggy-disk" => {
                            let (stream, pipe, ears) = iggy::connect(server, topic, partitions)?;
                            (stream, Speaks::Iggy(pipe), Ears::Iggy(ears))
                        }
                        "pulsar" => {
                            let (stream, pipe, ears) =
                                pulsar::producer(server, topic, n, producers, partitions, count)?;
                            (stream, Speaks::Pulsar(pipe), Ears::Pulsar(ears))
                        }
                        _ => {
                            let (stream, pipe, ears) =
                                nats::producer(server, topic, n, partitions, count, speaks == "nats-fast")?;
                            (stream, Speaks::Nats(pipe), Ears::Nats(ears))
                        }
                    };
                    // Every batch on its way has a place, and `tx` tells when it was due.
                    let (place, places) = sync_channel::<()>(window.max(1));
                    let (tx, rx) = channel::<u64>();
                    let answers = thread::spawn(move || -> io::Result<(Vec<(u64, u64)>, usize)> {
                        let (mut all, mut bad) = (Vec::new(), 0);
                        for (i, due) in rx.into_iter().enumerate() {
                            let (when, no) = ears.hear(i as u64)?;
                            places.recv().unwrap();
                            bad += no;
                            all.push((due, when.duration_since(begin).as_micros() as u64));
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
                    let (mut at, mut marked) = (0, vec![0; size]);
                    let first = gap * n as u64 / producers as u64;
                    for i in 0.. {
                        if place.send(()).is_err() {
                            break;
                        }
                        let mut due = since(Instant::now());
                        if gap > 0 {
                            let planned = first + gap * i;
                            thread::sleep(Duration::from_micros(planned.saturating_sub(due)));
                            due = planned;
                        }
                        if due >= to {
                            break;
                        }
                        let time = wall();
                        let values = (0..count).map(|_| {
                            at = (at + size) % NOISE;
                            (time, &b""[..], &noise[at..at + size])
                        });
                        let mut all: Vec<_> = values.collect();
                        let one = if speaks.starts_with("nats") { count - 1 } else { 0 };
                        marked.copy_from_slice(all[one].2);
                        marked[..8].copy_from_slice(&due.to_be_bytes());
                        marked[8..16].copy_from_slice(&SIGN);
                        all[one].2 = &marked;
                        // With a fast batch of NATS a producer stays with one stream. Iggy takes only one batch at a time from a client for each
                        // partition, so there the next one goes to the next partition. That way as many are on their way as with the others.
                        let index = match speaks {
                            "nats-fast" => n as u64,
                            "iggy" | "iggy-disk" => n as u64 + i,
                            _ => n as u64 + i * producers as u64,
                        } % partitions as u64;
                        let ask = how.batch(topic, index as usize, i, &all);
                        // At full speed the time a batch waits for its turn is the load's own doing, so it counts from when it is sent.
                        if gap == 0 {
                            due = since(Instant::now());
                        }
                        if tx.send(due).is_err() {
                            break;
                        }
                        match &how {
                            Speaks::Iggy(pipe) => pipe.send(ask)?,
                            Speaks::Pulsar(pipe) => pipe.send(&ask)?,
                            _ => stream.write_all(&ask)?,
                        }
                    }
                    drop(tx);
                    let (all, bad) = answers.join().unwrap()?;
                    failed.fetch_add(bad, Relaxed);
                    let late: Vec<u32> = all.iter().filter(|a| counts(a.0)).map(|a| (a.1 - a.0) as u32).collect();
                    let occupied = if gap == 0 { occupied(&all, from, to) } else { 0 };
                    Ok(Seen { records: (late.len() * count) as u64, late, occupied })
                })
            })
            .collect();
        let sent: io::Result<Vec<Seen>> = producers.into_iter().map(|p| p.join().unwrap()).collect();
        thread::sleep(Duration::from_millis(if consumers.is_empty() { 0 } else { 1000 }));
        stop.store(true, Relaxed);
        let got: io::Result<Vec<Reads>> = consumers.into_iter().map(|c| c.join().unwrap()).collect();
        (sent, got)
    });
    let sent = sent?;
    let occupied = sent.iter().map(|s| s.occupied).sum::<u64>();
    report("produce", sent, size, seconds);
    if gap == 0 && from < to {
        let mean = occupied as f64 / (to - from) as f64;
        println!("in flight: {mean:.2} batches on average");
    }
    let again = iggy::AGAIN.load(Relaxed);
    if again > 0 {
        println!("again: {again} times a batch was refused at first and sent once more");
    }
    if consumers > 0 {
        let got = got?;
        if behind > 0.0 {
            // How long the last of them took.
            let time = got.iter().map(|r| r.near.map(|t| (t - r.began) as f64 / 1e6)).max_by(|a, b| {
                let never = f64::INFINITY;
                a.unwrap_or(never).total_cmp(&b.unwrap_or(never))
            });
            let until = got.iter().map(|r| r.until_near).sum::<u64>() as f64 / 1e6;
            match time.unwrap() {
                Some(t) => println!("behind: {until:.0} MB read in {t:.2} s, {:.0} MB/s, then up to date", until / t),
                None => println!("behind: {until:.0} MB read, and still not up to date at the end"),
            }
        }
        report("consume", got.into_iter().map(|r| r.seen).collect(), size, seconds);
    }
    match failed.into_inner() {
        0 => Ok(()),
        n => Err(io::Error::other(format!("{n} batches were refused"))),
    }
}

#[test]
fn only_the_time_in_flight_inside_the_interval_counts() {
    // Two requests overlap the beginning, a third the end. Those fully outside contribute nothing.
    let times = [(2, 9), (5, 12), (6, 29), (12, 16), (18, 27), (25, 31)];
    assert_eq!(occupied(&times, 10, 20), 2 + 10 + 4 + 2);
}
