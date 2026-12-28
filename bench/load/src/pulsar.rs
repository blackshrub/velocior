//! The same load for Apache Pulsar, in its own protocol. A batch is one entry there, stored as it came, and one answer confirms all of it.
//!
//! Every partition is a topic of its own. One connection carries a producer of Pulsar for each partition that is written to. When a batch counts
//! as stored is a setting of the server, so the client does the same with and without a disk.
//!
//! A consumer has a subscription for each partition, for itself alone. The server sends without being asked, as long as the consumer has room: 1000
//! records at first, and it tells of new room when half of them are read. What it has read it confirms every 100 ms. All of this is what Pulsar's
//! own client does by itself.
use super::{Reads, Values, due_time};
use std::{
    collections::{BTreeSet, VecDeque},
    io::{self, BufRead, BufReader, Read, Write},
    net::TcpStream,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

// What a command is. The field that says more about it has the same number.
const CONNECT: u64 = 2;
const CONNECTED: u64 = 3;
const SUBSCRIBE: u64 = 4;
const PRODUCER: u64 = 5;
const SEND: u64 = 6;
const SEND_RECEIPT: u64 = 7;
const SEND_ERROR: u64 = 8;
const MESSAGE: u64 = 9;
const ACK: u64 = 10;
const FLOW: u64 = 11;
const SUCCESS: u64 = 13;
const PRODUCER_SUCCESS: u64 = 17;
const PING: u64 = 18;
const PONG: u64 = 19;
const LOOKUP: u64 = 23;
const LOOKUP_RESPONSE: u64 = 24;

/// Before a batch: these two bytes, and the checksum of everything behind it.
const MAGIC: [u8; 2] = [0x0e, 0x01];

/// Records of a partition that a consumer has room for.
const ROOM: u64 = 1000;

/// How often a consumer confirms what it has read, in microseconds.
const CONFIRM: u64 = 100_000;

/// The side that hears writes as well: from time to time the server asks whether somebody is still there.
type Way = Arc<Mutex<TcpStream>>;

/// How a producer writes.
pub struct Pipe {
    /// For each partition the name that the server gave to its producer. Every batch carries it.
    names: Vec<Vec<u8>>,
    way: Way,
}

pub struct Ears {
    from: BufReader<TcpStream>,
    way: Way,
    /// The last command, and what came behind it.
    command: Vec<u8>,
    rest: Vec<u8>,
    /// When the answers came, beginning with the batch that is waited for, and 1 for a batch that was refused. An answer can overtake others.
    open: VecDeque<Option<(Instant, usize)>>,
    /// Records in a batch.
    count: u64,
    /// Whether it has already said why batches are refused.
    told: bool,
}

/// How far a consumer is in a partition.
#[derive(Clone, Default)]
struct Place {
    /// The entries of a partition lie in ledgers, one after the other. In each of them they are counted from 0.
    ledger: u64,
    next: u64,
    /// Records since the server heard of new room.
    used: u64,
    /// Whether there is something to confirm.
    news: bool,
}

// The server speaks protobuf. Only numbers (0) and bytes with their length (2) occur in the messages that are needed here.

fn varint(b: &mut Vec<u8>, mut n: u64) {
    while n > 127 {
        b.push(n as u8 | 128);
        n >>= 7;
    }
    b.push(n as u8);
}

fn number(b: &mut Vec<u8>, field: u64, n: u64) {
    varint(b, field << 3);
    varint(b, n);
}

fn bytes(b: &mut Vec<u8>, field: u64, all: &[u8]) {
    varint(b, (field << 3) | 2);
    varint(b, all.len() as u64);
    b.extend_from_slice(all);
}

/// A field as a number and as bytes. What is not there is 0 and empty.
fn get(mut b: &[u8], field: u64) -> (u64, &[u8]) {
    while !b.is_empty() {
        let [key, n] = [(); 2].map(|_| {
            let len = b.iter().position(|x| *x < 128).map_or(b.len(), |p| p + 1);
            let (n, rest) = b.split_at(len);
            b = rest;
            n.iter().rev().fold(0, |n, x| (n << 7) | (x & 127) as u64)
        });
        let (all, rest) = b.split_at(if key & 7 == 2 { b.len().min(n as usize) } else { 0 });
        b = rest;
        if key >> 3 == field {
            return (n, all);
        }
    }
    (0, &[])
}

/// What has its length before it, and what follows.
fn split(b: &[u8]) -> Option<(&[u8], &[u8])> {
    let (len, b) = b.split_first_chunk()?;
    b.split_at_checked(u32::from_be_bytes(*len) as usize)
}

fn set(b: &mut [u8], at: usize, n: usize) {
    b[at..at + 4].copy_from_slice(&(n as u32).to_be_bytes());
}

/// The bytes of a command. Before it stands its length, and before that the length of everything.
fn command(what: u64, more: &[u8]) -> Vec<u8> {
    let mut b = vec![0; 8];
    number(&mut b, 1, what);
    bytes(&mut b, what, more);
    let len = b.len();
    set(&mut b, 0, len - 4);
    set(&mut b, 4, len - 8);
    b
}

/// The topic that a partition is.
fn partition(topic: &str, partition: usize) -> Vec<u8> {
    format!("persistent://public/default/{topic}-partition-{partition}").into_bytes()
}

/// Nothing came within the time that a read may take.
fn late(e: &io::Error) -> bool {
    [io::ErrorKind::WouldBlock, io::ErrorKind::TimedOut, io::ErrorKind::Interrupted].contains(&e.kind())
}

/// Reads until `b` is full. What has begun to come is waited for, also longer than a read may take.
fn fill(from: &mut impl Read, mut b: &mut [u8]) -> io::Result<()> {
    while !b.is_empty() {
        match from.read(b) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => b = &mut b[n..],
            Err(e) if late(&e) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

impl Ears {
    fn tell(&self, what: u64, more: &[u8]) -> io::Result<()> {
        self.way.lock().unwrap().write_all(&command(what, more))
    }

    /// What the next command is. There is none if nothing came within the time that a read may take, and if the server only asked whether
    /// somebody is there.
    fn next(&mut self) -> io::Result<Option<u64>> {
        match self.from.fill_buf() {
            Err(e) if late(&e) => return Ok(None),
            some => some?,
        };
        let mut head = [0; 8];
        fill(&mut self.from, &mut head)?;
        let [all, len] = [0, 4].map(|at| u32::from_be_bytes(head[at..at + 4].try_into().unwrap()) as usize);
        let rest = all.checked_sub(len + 4).ok_or(io::ErrorKind::InvalidData)?;
        self.command.resize(len, 0);
        fill(&mut self.from, &mut self.command)?;
        self.rest.resize(rest, 0);
        fill(&mut self.from, &mut self.rest)?;
        match get(&self.command, 1).0 {
            PING => self.tell(PONG, &[]).map(|_| None),
            what => Ok(Some(what)),
        }
    }

    /// Field `field` of the last command.
    fn said(&self, what: u64, field: u64) -> (u64, &[u8]) {
        get(get(&self.command, what).1, field)
    }

    /// The last command is not one that belongs here. When it is an error, it says why.
    fn wrong(&self, what: u64) -> io::Error {
        let why = String::from_utf8_lossy(self.said(what, 3).1);
        io::Error::other(format!("Pulsar sent a command of type {what} out of turn: {why}"))
    }

    /// Sends a command and waits for its answer.
    fn ask(&mut self, what: u64, more: &[u8], answer: u64) -> io::Result<()> {
        self.tell(what, more)?;
        loop {
            match self.next()? {
                None => {}
                Some(what) if what == answer => return Ok(()),
                Some(what) => return Err(self.wrong(what)),
            }
        }
    }

    /// Waits until batch `i` is confirmed: when that was, and 1 if it was refused.
    pub fn hear(&mut self, i: u64) -> io::Result<(Instant, usize)> {
        loop {
            if let Some(Some(done)) = self.open.front().copied() {
                self.open.pop_front();
                return Ok(done);
            }
            let Some(what) = self.next()? else { continue };
            let now = Instant::now();
            if ![SEND_RECEIPT, SEND_ERROR].contains(&what) {
                return Err(self.wrong(what));
            }
            let batch = self.said(what, 2).0 / self.count;
            let at = batch.checked_sub(i).ok_or(io::ErrorKind::InvalidData)? as usize;
            if self.open.len() <= at {
                self.open.resize(at + 1, None);
            }
            self.open[at] = Some((now, (what == SEND_ERROR) as usize));
            if what == SEND_ERROR && !self.told {
                eprintln!("Pulsar refused a batch: {}", String::from_utf8_lossy(self.said(what, 4).1));
                self.told = true;
            }
        }
    }
}

/// A topic with its partitions. Pulsar takes that over HTTP, at another port.
pub fn create(server: &str, topic: &str, partitions: usize) -> io::Result<()> {
    let host = server.rsplit_once(':').map_or(server, |s| s.0);
    let mut web = TcpStream::connect((host, 8080))?;
    let body = partitions.to_string();
    let ask = format!(
        "PUT /admin/v2/persistent/public/default/{topic}/partitions HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    web.write_all(ask.as_bytes())?;
    let mut answer = String::new();
    web.read_to_string(&mut answer)?;
    match answer.split(' ').nth(1) {
        Some(code) if code.starts_with('2') => Ok(()),
        _ => Err(io::Error::other(format!("Pulsar did not create the topic: {answer}"))),
    }
}

/// A connection to the server, which has taken these partitions in.
fn connect(server: &str, topic: &str, partitions: &[usize], count: usize) -> io::Result<(TcpStream, Ears)> {
    let to = TcpStream::connect(server)?;
    to.set_nodelay(true)?;
    let mut ears = Ears {
        from: BufReader::with_capacity(1 << 16, to.try_clone()?),
        way: Arc::new(Mutex::new(to.try_clone()?)),
        command: Vec::new(),
        rest: Vec::new(),
        open: VecDeque::new(),
        count: count as u64,
        told: false,
    };
    let mut hello = Vec::new();
    bytes(&mut hello, 1, b"load");
    // The version of the protocol.
    number(&mut hello, 4, 21);
    ears.ask(CONNECT, &hello, CONNECTED)?;
    for p in partitions {
        // A server takes a partition in when somebody asks who has it. There is only one here, so it names itself (1).
        let mut lookup = Vec::new();
        bytes(&mut lookup, 1, &partition(topic, *p));
        number(&mut lookup, 2, *p as u64);
        ears.ask(LOOKUP, &lookup, LOOKUP_RESPONSE)?;
        if ears.said(LOOKUP_RESPONSE, 3).0 != 1 {
            let why = String::from_utf8_lossy(ears.said(LOOKUP_RESPONSE, 7).1);
            return Err(io::Error::other(format!("Pulsar does not have partition {p}: {why}")));
        }
    }
    Ok((to, ears))
}

/// The connection of load producer `n`, with a producer of Pulsar for each partition that it writes to: where it sends, how it writes, and where it
/// hears the answers.
pub fn producer(
    server: &str,
    topic: &str,
    n: usize,
    producers: usize,
    partitions: usize,
    count: usize,
) -> io::Result<(TcpStream, Pipe, Ears)> {
    // Its batches go round, so after this many the same partitions come again.
    let own: BTreeSet<usize> = (0..partitions).map(|i| (n + i * producers) % partitions).collect();
    let own = Vec::from_iter(own);
    let (to, mut ears) = connect(server, topic, &own, count)?;
    let mut names = vec![Vec::new(); partitions];
    for p in own {
        // The number of the partition is also the one of its producer, and the one of this request.
        let mut new = Vec::new();
        bytes(&mut new, 1, &partition(topic, p));
        number(&mut new, 2, p as u64);
        number(&mut new, 3, p as u64);
        ears.ask(PRODUCER, &new, PRODUCER_SUCCESS)?;
        names[p] = ears.said(PRODUCER_SUCCESS, 2).1.to_vec();
    }
    Ok((to, Pipe { names, way: ears.way.clone() }, ears))
}

impl Pipe {
    pub fn send(&self, batch: &[u8]) -> io::Result<()> {
        self.way.lock().unwrap().write_all(batch)
    }

    /// The bytes of batch `i`.
    pub fn batch(&self, partition: usize, i: u64, values: &Values<'_>) -> Vec<u8> {
        // The records are counted over all partitions of the connection. In each of them the numbers grow, and more is not asked for.
        let count = values.len() as u64;
        let (first, last) = (i * count, i * count + count - 1);
        let mut send = Vec::new();
        number(&mut send, 1, partition as u64);
        number(&mut send, 2, first);
        number(&mut send, 3, count);
        number(&mut send, 6, last);
        let mut about = Vec::new();
        bytes(&mut about, 1, &self.names[partition]);
        number(&mut about, 2, first);
        number(&mut about, 3, values[0].0 as u64);
        number(&mut about, 11, count);
        number(&mut about, 24, last);
        let mut b = command(SEND, &send);
        b.reserve(10 + about.len() + values.iter().map(|v| 24 + v.2.len()).sum::<usize>());
        b.extend(MAGIC);
        let sum = b.len();
        b.extend([0; 4]);
        b.extend((about.len() as u32).to_be_bytes());
        b.extend(about);
        for (k, (_, _, value)) in values.iter().enumerate() {
            let at = b.len();
            b.extend([0; 4]);
            number(&mut b, 3, value.len() as u64);
            number(&mut b, 8, first + k as u64);
            let len = b.len() - at - 4;
            set(&mut b, at, len);
            b.extend_from_slice(value);
        }
        let crc = crc32c::crc32c(&b[sum + 4..]);
        set(&mut b, sum, crc as usize);
        let len = b.len() - 4;
        set(&mut b, 0, len);
        b
    }
}

/// Reads the partitions of one consumer, from the first record on.
pub fn consume(server: &str, topic: &str, r: &mut Reads, stop: &AtomicBool, now: impl Fn() -> u64) -> io::Result<()> {
    let own = r.own.clone();
    let (to, mut ears) = connect(server, topic, &own, r.count)?;
    for p in &own {
        // The subscription is for one consumer (0), and it begins with the first record (1).
        let mut new = Vec::new();
        bytes(&mut new, 1, &partition(topic, *p));
        bytes(&mut new, 2, b"load");
        number(&mut new, 3, 0);
        number(&mut new, 4, *p as u64);
        number(&mut new, 5, *p as u64);
        number(&mut new, 13, 1);
        ears.ask(SUBSCRIBE, &new, SUCCESS)?;
    }
    let room = |ears: &Ears, p: usize, records: u64| {
        let mut flow = Vec::new();
        number(&mut flow, 1, p as u64);
        number(&mut flow, 2, records);
        ears.tell(FLOW, &flow)
    };
    for p in &own {
        room(&ears, *p, ROOM)?;
    }
    to.set_read_timeout(Some(Duration::from_micros(CONFIRM)))?;
    let mut places = vec![Place::default(); r.last.len()];
    let mut confirmed = now();
    while !stop.load(Relaxed) {
        let what = ears.next()?;
        let now = now();
        if let Some(what) = what {
            if what != MESSAGE {
                return Err(ears.wrong(what));
            }
            let (p, id) = (ears.said(MESSAGE, 1).0 as usize, ears.said(MESSAGE, 2).1);
            let (ledger, entry) = (get(id, 1).0, get(id, 2).0);
            let place = places.get_mut(p).ok_or(io::ErrorKind::InvalidData)?;
            let next = if ledger == place.ledger { place.next } else { 0 };
            if ledger < place.ledger || entry != next {
                let what = format!("Pulsar left out records of partition {p}, or sent some twice");
                return Err(io::Error::other(what));
            }
            let batch = ears.rest.strip_prefix(&MAGIC).and_then(|b| split(b.get(4..)?));
            let (about, records) = batch.ok_or(io::ErrorKind::InvalidData)?;
            let value = split(records).map(|first| first.1);
            r.batch(p, value.and_then(due_time).unwrap_or(0), now);
            *place = Place { ledger, next: entry + 1, used: place.used + get(about, 11).0, news: true };
            if place.used >= ROOM / 2 {
                room(&ears, p, place.used)?;
                place.used = 0;
            }
        }
        if now - confirmed >= CONFIRM {
            confirmed = now;
            for (p, place) in places.iter_mut().enumerate().filter(|p| p.1.news) {
                // This entry and all before it (1).
                let (mut id, mut ack) = (Vec::new(), Vec::new());
                number(&mut id, 1, place.ledger);
                number(&mut id, 2, place.next - 1);
                number(&mut ack, 1, p as u64);
                number(&mut ack, 2, 1);
                bytes(&mut ack, 3, &id);
                ears.tell(ACK, &ack)?;
                place.news = false;
            }
        }
    }
    Ok(())
}
