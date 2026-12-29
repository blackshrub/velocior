//! The same load for Apache Iggy 0.10, in its own protocol. A batch is one request there, and one answer confirms all of it.
//!
//! When a batch counts as stored belongs to the topic, so the client chooses it: `iggy` takes what the server does by itself (`replicated`), where
//! a confirmation does not wait for the disk. With `iggy-disk` (`persisted`) it does.
//!
//! A batch that the server does not take in now (error 58) is sent again after 1 ms. Its latency counts from the first time.
//!
//! One client can have one batch on its way to each partition. So a producer sends each batch to the next partition: then as many are on their way
//! as `--window` says, as long as there are more partitions than that.
//!
//! A consumer reads with the plain poll, which is answered at once. After a round without a single record it asks again 1 ms later. The polls that
//! wait in the server until there is something (106 and 109) are not used.
use super::{Reads, Values, due_time};
use std::{
    cell::Cell,
    collections::VecDeque,
    hash::{BuildHasher, RandomState},
    io::{self, BufReader, Read, Write},
    net::TcpStream,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        mpsc::{Receiver, Sender, channel},
    },
    thread,
    time::{Duration, Instant},
};

// What a request asks for.
const LOGIN: u8 = 1;
const QUESTION: u8 = 2;
const CREATE_STREAM: u8 = 128;
const CREATE_TOPIC: u8 = 132;
const SEND: u8 = 160;

/// Every request, every answer and every batch begins with this many bytes. Most of them stay 0.
const HEAD: usize = 256;

/// The error of a request that did not get in. It may be sent again, and Iggy's own client does that after a pause as well.
const LATER: u32 = 58;
const PAUSE: Duration = Duration::from_millis(1);

/// How many times a batch was sent again.
pub static AGAIN: AtomicU64 = AtomicU64::new(0);

/// How a producer writes.
pub struct Pipe {
    /// Who this is: a number of its own choice, and the one that the server gave it at the login.
    client: u128,
    session: u64,
    /// The name of the stream and of its only topic.
    topic: String,
    /// For each partition the number of its present history. The server refuses a batch that names another one.
    incarnations: Vec<u64>,
    /// For each partition the request that has no answer yet, or 0.
    busy: Vec<Cell<u64>>,
    /// The requests that were answered.
    done: Receiver<u64>,
    /// The side that hears writes here too: a batch that was refused goes out again between two others.
    way: Arc<Mutex<TcpStream>>,
    /// What went out, for the side that hears.
    sent: Sender<Arc<Vec<u8>>>,
}

pub struct Ears {
    from: BufReader<TcpStream>,
    /// When the answers came, beginning with the batch that is waited for, and 1 for a batch that was refused. An answer can overtake others.
    open: VecDeque<Option<(Instant, usize)>>,
    body: Vec<u8>,
    /// The number of the last request before the load begins.
    before: u64,
    /// Whether it has already said why batches are refused.
    told: bool,
    done: Sender<u64>,
    way: Arc<Mutex<TcpStream>>,
    sent: Receiver<Arc<Vec<u8>>>,
    /// The bytes of the batches, beginning with the one that is waited for.
    kept: VecDeque<Arc<Vec<u8>>>,
}

/// Another number every time.
fn random() -> u128 {
    let half = || RandomState::new().hash_one(()) as u128;
    (half() << 64) | half()
}

fn int(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn long(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn set(b: &mut [u8], at: usize, bytes: &[u8]) {
    b[at..at + bytes.len()].copy_from_slice(bytes);
}

fn name(b: &mut Vec<u8>, text: &str) {
    b.push(text.len() as u8);
    b.extend_from_slice(text.as_bytes());
}

/// Streams and topics can be called by number (1) or by name (2).
fn by_name(b: &mut Vec<u8>, text: &str) {
    b.push(2);
    name(b, text);
}

impl Ears {
    /// The next answer: to which request, and the number of the error, or 0. What else it says is in `body`.
    fn next(&mut self) -> io::Result<(u64, u32)> {
        let mut head = [0; HEAD];
        self.from.read_exact(&mut head)?;
        let (size, kind) = (int(&head, 48) as usize, head[60]);
        if kind != 8 || size < HEAD {
            return Err(io::Error::other(format!("Iggy sent no answer, but a message of kind {kind}")));
        }
        self.body.resize(size - HEAD, 0);
        self.from.read_exact(&mut self.body)?;
        Ok((long(&head, 200), int(&head, 216)))
    }

    /// Sends a request that has to go alone, and waits for its answer.
    fn ask(&mut self, to: &mut TcpStream, request: Vec<u8>) -> io::Result<()> {
        let request = sized(request);
        loop {
            to.write_all(&request)?;
            match self.next()? {
                (_, 0) => return Ok(()),
                (_, LATER) => thread::sleep(PAUSE),
                (_, error) => return Err(io::Error::other(format!("Iggy refused a request with error {error}"))),
            }
        }
    }

    /// Waits until batch `i` is confirmed: when that was, and 1 if it was refused.
    pub fn hear(&mut self, i: u64) -> io::Result<(Instant, usize)> {
        loop {
            if let Some(Some(done)) = self.open.front().copied() {
                self.open.pop_front();
                self.kept.pop_front();
                return Ok(done);
            }
            let (request, error) = self.next()?;
            let now = Instant::now();
            let at = request.checked_sub(self.before + 1 + i).ok_or(io::ErrorKind::InvalidData)? as usize;
            while self.kept.len() <= at {
                self.kept.push_back(self.sent.recv().map_err(|_| io::ErrorKind::BrokenPipe)?);
            }
            if error == LATER {
                // Its partition stays busy, so the order is kept. The answers to the others are heard during the pause.
                let (way, batch) = (self.way.clone(), self.kept[at].clone());
                thread::spawn(move || {
                    thread::sleep(PAUSE);
                    way.lock().unwrap().write_all(&batch)
                });
                AGAIN.fetch_add(1, Relaxed);
                continue;
            }
            let _ = self.done.send(request);
            if self.open.len() <= at {
                self.open.resize(at + 1, None);
            }
            self.open[at] = Some((now, (error != 0) as usize));
            if error != 0 && !self.told {
                eprintln!("Iggy refused a batch with error {error}");
                self.told = true;
            }
        }
    }
}

/// A connection that is logged in and knows the partitions of its topic: where it sends, how it writes, and where it hears the answers.
pub fn connect(server: &str, topic: &str, partitions: usize) -> io::Result<(TcpStream, Pipe, Ears)> {
    let mut to = TcpStream::connect(server)?;
    to.set_nodelay(true)?;
    let from = BufReader::with_capacity(1 << 16, to.try_clone()?);
    let ((done, answered), (sent, kept)) = (channel(), channel());
    let way = Arc::new(Mutex::new(to.try_clone()?));
    let mut ears = Ears {
        from,
        open: VecDeque::new(),
        body: Vec::new(),
        before: partitions as u64,
        told: false,
        done,
        way: way.clone(),
        sent: kept,
        kept: VecDeque::new(),
    };
    let mut pipe = Pipe {
        client: random(),
        session: 0,
        topic: topic.to_string(),
        incarnations: Vec::new(),
        busy: vec![Cell::new(0); partitions],
        done: answered,
        way,
        sent,
    };
    let mut login = pipe.request(LOGIN, 0);
    // The version of the protocol: 0.12.2.
    login.extend(((12u32 << 10) | 2).to_le_bytes());
    name(&mut login, "load");
    name(&mut login, "1");
    login.extend(random().to_le_bytes());
    login.extend(random().to_le_bytes());
    // The user and the password.
    name(&mut login, "iggy");
    name(&mut login, "iggy");
    login.extend([0; 4]);
    ears.ask(&mut to, login)?;
    pipe.session = long(ears.body.get(..12).ok_or(io::ErrorKind::InvalidData)?, 4);
    for p in 0..partitions {
        let mut route = pipe.request(QUESTION, p as u64 + 1);
        set(&mut route, 196, &105u32.to_le_bytes());
        by_name(&mut route, topic);
        by_name(&mut route, topic);
        route.extend((p as u32).to_le_bytes());
        ears.ask(&mut to, route)?;
        pipe.incarnations.push(long(ears.body.get(..8).ok_or(io::ErrorKind::InvalidData)?, 0));
    }
    Ok((to, pipe, ears))
}

/// A stream with one topic, both of the same name.
pub fn create(server: &str, topic: &str, partitions: usize, disk: bool) -> io::Result<()> {
    let (mut to, pipe, mut ears) = connect(server, topic, 0)?;
    let mut new = pipe.request(CREATE_STREAM, 1);
    name(&mut new, topic);
    ears.ask(&mut to, new)?;
    let mut new = pipe.request(CREATE_TOPIC, 2);
    by_name(&mut new, topic);
    new.extend((partitions as u32).to_le_bytes());
    name(&mut new, topic);
    for text in ["durability", if disk { "persisted" } else { "replicated" }] {
        new.push(2);
        new.extend((text.len() as u32).to_le_bytes());
        new.extend(text.as_bytes());
    }
    ears.ask(&mut to, new)
}

/// Reads the partitions of one consumer, from the first record on. It asks for all of them together, with one request for each, and for more when
/// the last of these is answered.
pub fn consume(server: &str, topic: &str, r: &mut Reads, stop: &AtomicBool, now: impl Fn() -> u64) -> io::Result<()> {
    let (mut to, pipe, mut ears) = connect(server, topic, r.last.len())?;
    let who = r.own.first().map_or(0, |p| *p as u32) + 1;
    // As many whole batches as fit into 1 MB.
    let most = ((1 << 20) / (r.size * r.count)).max(1) * r.count;
    let mut offsets: Vec<(usize, u64)> = r.own.iter().map(|p| (*p, 0)).collect();
    let mut asked = r.last.len() as u64;
    while !stop.load(Relaxed) {
        let before = asked;
        let mut polls = Vec::new();
        for (partition, offset) in &offsets {
            asked += 1;
            polls.extend(pipe.poll(asked, who, *partition, *offset, most as u32));
        }
        to.write_all(&polls)?;
        let mut nothing = true;
        for _ in 0..offsets.len() {
            let (request, error) = ears.next()?;
            let now = now();
            match error {
                0 => {}
                // It could not answer just now. The next round asks again.
                LATER => continue,
                _ => return Err(io::Error::other(format!("Iggy refused a poll with error {error}"))),
            }
            let place = request.checked_sub(before + 1).and_then(|k| offsets.get_mut(k as usize));
            let (partition, next) = place.ok_or(io::ErrorKind::InvalidData)?;
            // The first 40 bytes are about the partition. Then come the batches, as they are stored.
            let mut rest = ears.body.get(40..).ok_or(io::ErrorKind::InvalidData)?;
            while !rest.is_empty() {
                let batch = rest.get(..long(rest, 32) as usize).ok_or(io::ErrorKind::InvalidData)?;
                rest = &rest[batch.len()..];
                let first = batch.get(HEAD..).filter(|f| f.len() > 48).ok_or(io::ErrorKind::InvalidData)?;
                let later = int(first, 24);
                if long(batch, 8) + later as u64 != *next {
                    let what = format!("Iggy left out records of partition {partition}, or sent some twice");
                    return Err(io::Error::other(what));
                }
                *next += int(batch, 48) as u64;
                nothing = false;
                // A batch can come in parts. It counts when its first record is there.
                if later == 0 {
                    let value = first.get(48..48 + int(first, 36) as usize);
                    r.batch(*partition, value.and_then(due_time).unwrap_or(0), now);
                }
            }
        }
        if nothing {
            thread::sleep(PAUSE);
        }
    }
    Ok(())
}

/// A request with its length, which counts from its first byte.
fn sized(mut request: Vec<u8>) -> Vec<u8> {
    let len = request.len() as u32;
    set(&mut request, 48, &len.to_le_bytes());
    request
}

impl Pipe {
    /// Request `number` up to its body.
    fn request(&self, operation: u8, number: u64) -> Vec<u8> {
        let mut b = vec![0; HEAD];
        b[60] = 5;
        set(&mut b, 128, &self.client.to_le_bytes());
        if ![QUESTION, SEND].contains(&operation) {
            // It tells a request that is sent again from a new one with the same number.
            set(&mut b, 144, &random().to_le_bytes());
        }
        set(&mut b, 168, &number.to_le_bytes());
        b[176] = operation;
        set(&mut b, 184, &self.session.to_le_bytes());
        b
    }

    /// Asks for up to `count` records of a partition, beginning with `offset`.
    fn poll(&self, number: u64, who: u32, partition: usize, offset: u64, count: u32) -> Vec<u8> {
        let mut b = self.request(QUESTION, number);
        set(&mut b, 196, &100u32.to_le_bytes());
        set(&mut b, 200, &self.incarnations[partition].to_le_bytes());
        // A consumer that reads alone (1), called by its number.
        b.extend([1, 1, 4]);
        b.extend(who.to_le_bytes());
        by_name(&mut b, &self.topic);
        by_name(&mut b, &self.topic);
        // It names the partition (1), and the offset to begin with (1).
        b.push(1);
        b.extend((partition as u32).to_le_bytes());
        b.push(1);
        b.extend(offset.to_le_bytes());
        b.extend(count.to_le_bytes());
        // The server does not have to remember how far it has read.
        b.push(0);
        sized(b)
    }

    /// Sends a batch and keeps its bytes until it is confirmed.
    pub fn send(&self, batch: Vec<u8>) -> io::Result<()> {
        self.way.lock().unwrap().write_all(&batch)?;
        let _ = self.sent.send(Arc::new(batch));
        Ok(())
    }

    /// The bytes of batch `i`.
    pub fn batch(&self, partition: usize, i: u64, values: &Values<'_>) -> Vec<u8> {
        let count = (values.len() as u32).to_le_bytes();
        let mut to = Vec::new();
        by_name(&mut to, &self.topic);
        by_name(&mut to, &self.topic);
        // The client chooses the partition (2), by its number.
        to.extend([2, 4]);
        to.extend((partition as u32).to_le_bytes());
        to.extend(count);
        let number = self.incarnations.len() as u64 + 1 + i;
        let mut b = self.request(SEND, number);
        set(&mut b, 200, &self.incarnations[partition].to_le_bytes());
        b.reserve(4 + to.len() + HEAD + values.iter().map(|v| 48 + v.2.len()).sum::<usize>());
        b.extend((to.len() as u32).to_le_bytes());
        b.extend(to);
        let at = b.len();
        b.resize(at + HEAD, 0);
        let mut sums = Vec::with_capacity(values.len() * 8);
        for (k, (_, _, value)) in values.iter().enumerate() {
            let begin = b.len();
            b.extend([0; 8]);
            let id = self.client.wrapping_add(((i as u128) << 32) + k as u128);
            b.extend(id.to_le_bytes());
            // Its place, how much later it is than the first one, and the length of its headers.
            b.extend((k as u32).to_le_bytes());
            b.extend([0; 8]);
            b.extend((value.len() as u32).to_le_bytes());
            b.extend([0; 8]);
            b.extend_from_slice(value);
            let sum = xxh3(&b[begin + 8..]).to_le_bytes();
            set(&mut b, begin, &sum);
            sums.extend(sum);
        }
        // All records of a batch have the same time here. Where they are in the partition is for the server to say.
        let (time, len) = (values[0].0 as u64 * 1000, (b.len() - at) as u64);
        set(&mut b, at + 24, &time.to_le_bytes());
        set(&mut b, at + 32, &len.to_le_bytes());
        set(&mut b, at + 48, &count);
        let sum = xxh3(&[&b[at..at + 40], &count, &sums].concat());
        set(&mut b, at + 40, &sum.to_le_bytes());
        // The server refuses a second batch for a partition before the first one has its answer. So this one waits, as it does for a place in the
        // window. Without anybody who hears answers it goes on, and the load ends with that error.
        while self.busy[partition].get() != 0 {
            let Ok(request) = self.done.recv() else { break };
            self.busy.iter().filter(|b| b.get() == request).for_each(|b| b.set(0));
        }
        self.busy[partition].set(number);
        sized(b)
    }
}

const PRIME32: [u64; 3] = [0x9e37_79b1, 0x85eb_ca77, 0xc2b2_ae3d];
const PRIME64: [u64; 5] =
    [0x9e37_79b1_85eb_ca87, 0xc2b2_ae3d_27d4_eb4f, 0x1656_67b1_9e37_79f9, 0x85eb_ca77_c2b2_ae63, 0x27d4_eb2f_1656_67c5];
const SECRET: [u8; 192] = [
    0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c, 0xde, 0xd4, 0x6d,
    0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f, 0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0,
    0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21, 0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0,
    0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c, 0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b,
    0x1b, 0x53, 0x2e, 0xa3, 0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac,
    0xd8, 0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d, 0x8a, 0x51,
    0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64, 0xea, 0xc5, 0xac, 0x83, 0x34,
    0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb, 0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49,
    0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e, 0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8,
    0xd1, 0x7a, 0xd0, 0x31, 0xce, 0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b,
    0x40, 0x7e,
];

/// XXH3 with 64 bits, seed 0 and the secret it comes with. The server checks one for every message and one for every batch.
fn xxh3(b: &[u8]) -> u64 {
    let key = |at: usize| long(&SECRET, at);
    let fold = |x: u64, y: u64| {
        let both = x as u128 * y as u128;
        both as u64 ^ (both >> 64) as u64
    };
    let mix = |at: usize, secret: usize| fold(long(b, at) ^ key(secret), long(b, at + 8) ^ key(secret + 8));
    let last = |x: u64| {
        let x = (x ^ (x >> 37)).wrapping_mul(0x1656_6791_9e37_79f9);
        x ^ (x >> 32)
    };
    let last_of_few = |x: u64| {
        let x = (x ^ (x >> 33)).wrapping_mul(PRIME64[1]);
        let x = (x ^ (x >> 29)).wrapping_mul(PRIME64[2]);
        x ^ (x >> 32)
    };
    let (len, n) = (b.len(), b.len() as u64);
    let mut sum = n.wrapping_mul(PRIME64[0]);
    match len {
        0 => last_of_few(key(56) ^ key(64)),
        1..=3 => {
            let [first, middle, end] = [b[0], b[len / 2], b[len - 1]].map(u64::from);
            let all = (first << 16) | (middle << 24) | end | (n << 8);
            last_of_few(all ^ (int(&SECRET, 0) ^ int(&SECRET, 4)) as u64)
        }
        4..=8 => {
            let x = ((int(b, 0) as u64) << 32) + int(b, len - 4) as u64;
            let x = x ^ key(8) ^ key(16);
            let x = (x ^ x.rotate_left(49) ^ x.rotate_left(24)).wrapping_mul(0x9fb2_1c65_1e98_df25);
            let x = (x ^ (x >> 35).wrapping_add(n)).wrapping_mul(0x9fb2_1c65_1e98_df25);
            x ^ (x >> 28)
        }
        9..=16 => {
            let (x, y) = (long(b, 0) ^ key(24) ^ key(32), long(b, len - 8) ^ key(40) ^ key(48));
            last(n.wrapping_add(x.swap_bytes()).wrapping_add(y).wrapping_add(fold(x, y)))
        }
        17..=128 => {
            // From both ends to the middle.
            for i in 0..len.div_ceil(32) {
                sum = sum.wrapping_add(mix(16 * i, 32 * i)).wrapping_add(mix(len - 16 * (i + 1), 32 * i + 16));
            }
            last(sum)
        }
        129..=240 => {
            for i in 0..8 {
                sum = sum.wrapping_add(mix(16 * i, 16 * i));
            }
            sum = last(sum);
            for i in 8..len / 16 {
                sum = sum.wrapping_add(mix(16 * i, 16 * (i - 8) + 3));
            }
            last(sum.wrapping_add(mix(len - 16, 119)))
        }
        _ => {
            let [p1, p2, p3, p4, p5] = PRIME64;
            let mut lanes = [PRIME32[2], p1, p2, p3, p4, PRIME32[1], p5, PRIME32[0]];
            let mut add = |stripe: &[u8], secret: &[u8], shake: bool| {
                let (stripe, secret) = (&stripe[..64], &secret[..64]);
                for i in 0..8 {
                    let (x, k) = (long(stripe, 8 * i), long(stripe, 8 * i) ^ long(secret, 8 * i));
                    lanes[i ^ 1] = lanes[i ^ 1].wrapping_add(x);
                    lanes[i] = lanes[i].wrapping_add((k & 0xffff_ffff) * (k >> 32));
                }
                if shake {
                    for (i, x) in lanes.iter_mut().enumerate() {
                        *x = (*x ^ (*x >> 47) ^ key(128 + 8 * i)).wrapping_mul(PRIME32[0]);
                    }
                }
            };
            // Every 16 of them make a block. The last one goes to the end of the data, also when that lies over the one before.
            for (i, stripe) in b[..len - 1].chunks_exact(64).enumerate() {
                add(stripe, &SECRET[i % 16 * 8..], i % 16 == 15);
            }
            add(&b[len - 64..], &SECRET[121..], false);
            for (i, two) in lanes.chunks_exact(2).enumerate() {
                sum = sum.wrapping_add(fold(two[0] ^ key(16 * i + 11), two[1] ^ key(16 * i + 19)));
            }
            last(sum)
        }
    }
}

#[cfg(test)]
mod tests {
    /// Data and results of the check that comes with xxHash itself, and 140 bytes, a way through the function that it leaves out.
    #[test]
    fn xxh3() {
        let mut x = 2_654_435_761u64;
        let data: Vec<u8> = (0..2367)
            .map(|_| {
                let byte = (x >> 56) as u8;
                x = x.wrapping_mul(11_400_714_785_074_694_797);
                byte
            })
            .collect();
        for (len, sum) in [
            (0, 0x2d06_8005_38d3_94c2),
            (1, 0xc44b_dff4_074e_ecdb),
            (6, 0x27b5_6a84_cd2d_7325),
            (12, 0xa713_daf0_dfbb_77e7),
            (24, 0xa3fe_70bf_9d35_10eb),
            (48, 0x397d_a259_ecba_1f11),
            (80, 0xbcde_fbbb_2c47_c90a),
            (140, 0xca0d_611f_4c6d_0492),
            (195, 0xcd94_217e_e362_ec3a),
            (403, 0xcdeb_804d_65c6_dea4),
            (512, 0x617e_4959_9013_cb6b),
            (2048, 0xdd59_e2c3_a5f0_38e0),
            (2099, 0xc6b9_d9b3_fc9a_c765),
            (2240, 0x6e73_a905_39cf_2948),
            (2367, 0xcb37_aeb9_e5d3_61ed),
        ] {
            assert_eq!(super::xxh3(&data[..len]), sum, "{len} bytes");
        }
    }
}
