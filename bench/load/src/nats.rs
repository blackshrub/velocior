//! The same load for NATS JetStream. A partition is a stream there, and a batch is as many single messages, because that is how NATS keeps them.
//!
//! Two ways of its own to publish: `nats` asks for an answer to every message, `nats-fast` is the fast batch of version 2.14, where one answer
//! covers many messages. A batch counts as confirmed when all of its messages are.
use super::{Reads, due_time};
use std::{
    collections::VecDeque,
    io::{self, BufRead, BufReader, Read, Write},
    net::TcpStream,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    time::{Duration, Instant},
};

/// How many messages one answer covers at most with a fast batch, if the load does not send fewer at once.
const FLOW: usize = 128;

/// How a producer writes.
pub struct Pipe {
    fast: bool,
    /// Subjects without the number of the partition, and where answers go.
    topic: String,
    inbox: String,
    count: u64,
    /// With a fast batch: the last message before the load begins.
    before: u64,
}

pub struct Ears {
    from: BufReader<TcpStream>,
    to: TcpStream,
    fast: bool,
    count: usize,
    before: u64,
    /// For each batch from `first` on: answers so far, how many said no, and when the last one came.
    open: VecDeque<(usize, usize, Option<Instant>)>,
    first: u64,
    line: String,
    body: Vec<u8>,
}

fn number(text: &str, name: &str) -> Option<u64> {
    let rest = &text[text.find(&format!("\"{name}\":"))? + name.len() + 3..];
    rest[..rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len())].parse().ok()
}

impl Ears {
    /// The next message: where it was sent to. What it says is in `body`.
    fn next(&mut self) -> io::Result<String> {
        loop {
            self.line.clear();
            if self.from.read_line(&mut self.line)? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let mut words = self.line.split_ascii_whitespace();
            match words.next() {
                Some("MSG") => {
                    let to = words.next().unwrap_or_default().to_string();
                    let len: usize = words.last().and_then(|n| n.parse().ok()).ok_or(io::ErrorKind::InvalidData)?;
                    self.body.resize(len + 2, 0);
                    self.from.read_exact(&mut self.body)?;
                    return Ok(to);
                }
                Some("PING") => self.to.write_all(b"PONG\r\n")?,
                Some("-ERR") => return Err(io::Error::other(self.line.trim().to_string())),
                _ => {}
            }
        }
    }

    /// Waits until batch `i` is confirmed: when that was, and how many of its messages were refused.
    pub fn hear(&mut self, i: u64) -> io::Result<(Instant, usize)> {
        loop {
            if let Some((_, bad, Some(when))) = self.open.front().copied() {
                debug_assert_eq!(self.first, i);
                self.open.pop_front();
                self.first += 1;
                return Ok((when, bad));
            }
            let to = self.next()?;
            let now = Instant::now();
            let text = String::from_utf8_lossy(&self.body);
            let no =
                text.contains("\"error\"") || text.contains("\"type\":\"err\"") || text.contains("\"type\":\"gap\"");
            if self.fast {
                if no {
                    return Err(io::Error::other(text.trim().to_string()));
                }
                // Everything up to this number is stored.
                let done = number(&text, "seq").unwrap_or(0).saturating_sub(self.before) / self.count as u64;
                while self.first + (self.open.len() as u64) < done {
                    self.open.push_back((0, 0, Some(now)));
                }
            } else {
                let batch: u64 =
                    to.rsplit('.').next().and_then(|n| n.parse().ok()).ok_or(io::ErrorKind::InvalidData)?;
                let at = (batch - self.first) as usize;
                while self.open.len() <= at {
                    self.open.push_back((0, 0, None));
                }
                let one = &mut self.open[at];
                one.0 += 1;
                one.1 += no as usize;
                if one.0 == self.count {
                    one.2 = Some(now);
                }
            }
        }
    }
}

/// Sends a request to the server itself and hands back what it says.
fn ask(ears: &mut Ears, subject: &str, body: &str) -> io::Result<String> {
    let ask = format!("SUB _INBOX.ask 9\r\nPUB {subject} _INBOX.ask {}\r\n{body}\r\n", body.len());
    ears.to.write_all(ask.as_bytes())?;
    ears.next()?;
    ears.to.write_all(b"UNSUB 9\r\n")?;
    Ok(String::from_utf8_lossy(&ears.body).to_string())
}

fn connect(server: &str, fast: bool, count: usize) -> io::Result<Ears> {
    let mut to = TcpStream::connect(server)?;
    to.set_nodelay(true)?;
    to.write_all(b"CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":1,\"lang\":\"load\",\"version\":\"1\"}\r\n")?;
    let from = BufReader::with_capacity(1 << 16, to.try_clone()?);
    Ok(Ears {
        from,
        to,
        fast,
        count,
        before: 0,
        open: VecDeque::new(),
        first: 0,
        line: String::new(),
        body: Vec::new(),
    })
}

/// One stream for each partition, in files, without copies.
pub fn create(server: &str, topic: &str, partitions: usize) -> io::Result<()> {
    let mut ears = connect(server, false, 1)?;
    for p in 0..partitions {
        let config = format!(
            "{{\"name\":\"{topic}-{p}\",\"subjects\":[\"{topic}.{p}\"],\"storage\":\"file\",\"retention\":\"limits\",\"discard\":\"old\",\
             \"num_replicas\":1,\"max_bytes\":-1,\"max_msgs\":-1,\"max_age\":0,\"allow_batched\":true}}"
        );
        let answer = ask(&mut ears, &format!("$JS.API.STREAM.CREATE.{topic}-{p}"), &config)?;
        if answer.contains("\"error\"") {
            return Err(io::Error::other(answer.trim().to_string()));
        }
    }
    Ok(())
}

/// Reads streams from the first message on, the way its client libraries do it when every message has to come in order: the server sends all by
/// itself, and from time to time it asks whether the client still keeps up.
pub fn consume(server: &str, topic: &str, r: &mut Reads, stop: &AtomicBool, now: impl Fn() -> u64) -> io::Result<()> {
    let mut ears = connect(server, false, 1)?;
    let mut text = String::new();
    for p in r.own.iter() {
        let to = format!("_INBOX.{}.{p}", std::process::id());
        let config = format!(
            "{{\"stream_name\":\"{topic}-{p}\",\"config\":{{\"deliver_subject\":\"{to}\",\"deliver_policy\":\"all\",\"ack_policy\":\"none\",\
             \"replay_policy\":\"instant\",\"max_deliver\":1,\"flow_control\":true,\"idle_heartbeat\":5000000000,\"mem_storage\":true,\
             \"num_replicas\":1}}}}"
        );
        text +=
            &format!("SUB {to} {}\r\nPUB $JS.API.CONSUMER.CREATE.{topic}-{p} {}\r\n{config}\r\n", p + 10, config.len());
    }
    ears.to.write_all(text.as_bytes())?;
    ears.from.get_ref().set_read_timeout(Some(Duration::from_millis(100)))?;
    while !stop.load(Relaxed) {
        // Between two messages it may take as long as it likes.
        match ears.from.fill_buf() {
            Err(e) if [io::ErrorKind::WouldBlock, io::ErrorKind::TimedOut].contains(&e.kind()) => continue,
            other => other?,
        };
        ears.from.get_ref().set_read_timeout(None)?;
        while !ears.from.buffer().is_empty() {
            ears.line.clear();
            ears.from.read_line(&mut ears.line)?;
            let words: Vec<&str> = ears.line.split_ascii_whitespace().collect();
            let len = |n: &str| n.parse::<usize>().map_err(|_| io::Error::from(io::ErrorKind::InvalidData));
            match words[..] {
                ["MSG", _, id, .., n] => {
                    ears.body.resize(len(n)? + 2, 0);
                    ears.from.read_exact(&mut ears.body)?;
                    if let Some(due) = due_time(&ears.body) {
                        r.batch(len(id)? - 10, due, now());
                    }
                }
                ["HMSG", _, _, .., n] => {
                    ears.body.resize(len(n)? + 2, 0);
                    ears.from.read_exact(&mut ears.body)?;
                    // A question, or a sign of life that says that such a question got no answer.
                    let head = String::from_utf8_lossy(&ears.body);
                    let stalled = head.lines().find_map(|l| l.strip_prefix("Nats-Consumer-Stalled: "));
                    let back = if head.contains("FlowControl") && words.len() == 6 { Some(words[3]) } else { stalled };
                    if let Some(back) = back {
                        ears.to.write_all(format!("PUB {} 0\r\n\r\n", back.trim()).as_bytes())?;
                    }
                }
                ["PING"] => ears.to.write_all(b"PONG\r\n")?,
                ["-ERR", ..] => return Err(io::Error::other(ears.line.trim().to_string())),
                _ => {}
            }
        }
        ears.from.get_ref().set_read_timeout(Some(Duration::from_millis(100)))?;
    }
    Ok(())
}

/// The connection of producer `n`: where it sends, how it writes, and where it hears what is confirmed.
pub fn producer(
    server: &str,
    topic: &str,
    n: usize,
    partitions: usize,
    count: usize,
    fast: bool,
) -> io::Result<(TcpStream, Pipe, Ears)> {
    let mut ears = connect(server, fast, count)?;
    let mut to = ears.to.try_clone()?;
    to.write_all(format!("SUB _INBOX.p{n}.> 1\r\n").as_bytes())?;
    let inbox = if fast { format!("_INBOX.p{n}.b{n}.{}.fail", FLOW.min(count)) } else { format!("_INBOX.p{n}") };
    let mut pipe = Pipe { fast, topic: topic.to_string(), inbox, count: count as u64, before: 0 };
    if fast {
        // The first message opens the batch, and nothing may follow before its answer. The server begins with few messages for one answer and
        // doubles them each time. The load begins right after the first answer that covers as many as it asked for, so that every answer ends
        // a batch.
        let (mut sent, mut text) = (1, Vec::new());
        pipe.message(&mut text, n % partitions, &format!("{}.1.0.$FI", pipe.inbox), b"open");
        loop {
            to.write_all(&text)?;
            text.clear();
            ears.next()?;
            let answer = String::from_utf8_lossy(&ears.body).to_string();
            let (true, Some(seq), Some(step)) =
                (answer.contains("\"type\":\"ack\""), number(&answer, "seq"), number(&answer, "msgs"))
            else {
                return Err(io::Error::other(answer.trim().to_string()));
            };
            if seq == sent && step == FLOW.min(count) as u64 {
                break;
            }
            while sent < seq + step {
                sent += 1;
                pipe.message(&mut text, n % partitions, &format!("{}.{sent}.1.$FI", pipe.inbox), b"open");
            }
        }
        (pipe.before, ears.before) = (sent, sent);
    }
    Ok((to, pipe, ears))
}

impl Pipe {
    fn message(&self, text: &mut Vec<u8>, partition: usize, reply: &str, value: &[u8]) {
        let _ = write!(text, "PUB {}.{partition} {reply} {}\r\n", self.topic, value.len());
        text.extend_from_slice(value);
        text.extend_from_slice(b"\r\n");
    }

    /// The bytes of batch `i`.
    pub fn batch(&self, partition: usize, i: u64, values: &[(i64, &[u8], &[u8])]) -> Vec<u8> {
        let mut text = Vec::with_capacity(values.iter().map(|v| v.2.len() + 80).sum());
        for (k, value) in values.iter().enumerate() {
            let reply = match self.fast {
                true => format!("{}.{}.1.$FI", self.inbox, self.before + i * self.count + k as u64 + 1),
                false => format!("{}.{i}", self.inbox),
            };
            self.message(&mut text, partition, &reply, value.2);
        }
        text
    }
}
