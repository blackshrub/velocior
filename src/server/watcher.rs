//! Says over HTTP how the server is: `/live`, `/ready`, and `/metrics` for Prometheus.
//!
//! A thread of its own does this, and it never runs the core: whoever does that also begins writes, and a disk that hangs would then hold up
//! `/live`. It leaves its questions in the inbox, as a connection does, and the answers come by mail.
use super::{Shared, net::Mail};
use crate::{
    core::{
        Address, Answer, Ask, Event, Reply,
        directory::Topic,
        look::{self, Look, Seen},
    },
    protocol::wire::Uuid,
};
use mio::{
    Events, Interest, Poll, Token,
    net::{TcpListener, TcpStream},
};
use std::{
    collections::BTreeMap,
    fmt::{Display, Write as _},
    io::{self, ErrorKind, Read, Write},
    net::Shutdown,
    sync::{Arc, OnceLock, atomic::Ordering::Relaxed},
    thread,
    time::{Duration, Instant},
};

/// All sockets have the same one. There are so few that each of them gets a look, whoever it was that woke the thread.
const SOCKET: Token = Token(0);
/// So many may be here at the same time.
const VISITORS: usize = 8;
/// A request may have this many bytes,
const REQUEST: usize = 8 << 10;
/// and take this long to arrive.
const ASKING: Duration = Duration::from_secs(5);
/// After this time a visitor has to go, whatever it waits for.
const STAY: Duration = Duration::from_secs(30);
/// Bytes in a report. If there is more to say, the answer is an error: a part of the numbers would look like all of them.
const LIMIT: usize = 256 << 20;

/// What there is to say, in this order.
#[derive(Clone, Copy)]
enum Family {
    Partitions,
    Newest,
    Oldest,
    Stored,
    Leader,
    Preferred,
    Replicas,
    InSync,
    TooFew,
    Members,
    Committed,
    CommittedSum,
    Lag,
    LagSum,
    RecordsIn,
    RecordsOut,
    BytesIn,
    BytesOut,
    OldBytesOut,
    Recent,
    Connections,
    Brokers,
    Broker,
    DiskFull,
    LogSize,
    Free,
    Begun,
    Version,
}
use Family::*;

/// The name and the meaning of each. Those with `kafka` have the names of kafka_exporter, so that dashboards made for it find them.
const FAMILIES: [(&str, &str); Version as usize + 1] = [
    ("kafka_topic_partitions", "Partitions of a topic"),
    ("kafka_topic_partition_current_offset", "The offset after the newest record of a partition"),
    ("kafka_topic_partition_oldest_offset", "The offset of the oldest record of a partition"),
    (
        "velocior_partition_bytes_in_total",
        "Bytes that were ever stored in a partition, with those that are deleted by now",
    ),
    ("kafka_topic_partition_leader", "The number of the server that leads a partition"),
    ("kafka_topic_partition_leader_is_preferred", "1 if the first server of a partition leads it"),
    ("kafka_topic_partition_replicas", "Servers that keep a partition"),
    ("kafka_topic_partition_in_sync_replica", "Servers that have everything of a partition"),
    ("kafka_topic_partition_under_replicated_partition", "1 if a server lacks something of a partition"),
    ("kafka_consumergroup_members", "Members of a consumer group"),
    ("kafka_consumergroup_current_offset", "The offset a consumer group has committed, or -1"),
    (
        "kafka_consumergroup_current_offset_sum",
        "The committed offsets of a consumer group in all partitions of a topic",
    ),
    ("kafka_consumergroup_lag", "Records after the committed offset of a consumer group, or -1 if there is none"),
    (
        "kafka_consumergroup_lag_sum",
        "Records after the committed offsets of a consumer group in all partitions of a topic",
    ),
    ("velocior_records_in_total", "Records stored since the start"),
    ("velocior_records_out_total", "Records sent to consumers since the start"),
    ("velocior_bytes_in_total", "Bytes of records stored since the start"),
    ("velocior_bytes_out_total", "Bytes of records sent to consumers since the start"),
    (
        "velocior_old_bytes_out_total",
        "Bytes of older records sent to consumers, from the memory for recent records or from the disk",
    ),
    (
        "velocior_recent_memory_bytes",
        "Memory for recent records that is in use. Other programs get it when they need it",
    ),
    ("velocior_connections", "Open connections of clients"),
    ("kafka_brokers", "Servers that belong together"),
    ("kafka_broker_info", "The number and the address of a server"),
    ("velocior_disk_full", "1 if new records are refused because the disk is full"),
    ("velocior_log_bytes", "Bytes that the log takes on the disk"),
    ("velocior_disk_free_bytes", "Bytes that are free on the disk with the log"),
    ("process_start_time_seconds", "When the server started, in seconds since 1970"),
    ("velocior_build_info", "The version of the server"),
];

/// There once the server is ready.
pub type Started = Arc<OnceLock<Arc<Shared>>>;

/// Starts the thread. Returns how to reach it.
pub fn start(listener: std::net::TcpListener, server: Started) -> io::Result<Arc<Mail>> {
    listener.set_nonblocking(true)?;
    let mut listener = TcpListener::from_std(listener);
    let (poll, mail) = Mail::new()?;
    poll.registry().register(&mut listener, SOCKET, Interest::READABLE)?;
    let mail = Arc::new(mail);
    let watcher = Watcher { listener, poll, mail: mail.clone(), server, visitors: Vec::new(), report: None };
    thread::Builder::new().name("watcher".into()).spawn(move || watcher.run())?;
    Ok(mail)
}

struct Watcher {
    listener: TcpListener,
    poll: Poll,
    mail: Arc<Mail>,
    server: Started,
    /// In the order they came.
    visitors: Vec<Visitor>,
    /// One at a time, for all who wait.
    report: Option<Report>,
}

impl Watcher {
    fn run(mut self) {
        let mut events = Events::with_capacity(VISITORS);
        let mut again = false;
        loop {
            let next = self.visitors.iter().map(Visitor::until).min();
            let wait = next.map(|t| if again { Duration::ZERO } else { t.saturating_duration_since(Instant::now()) });
            for reply in self.mail.wait(&mut self.poll, &mut events, wait) {
                self.hear(reply);
            }
            again = false;
            let mut visitors = std::mem::take(&mut self.visitors);
            visitors.retain_mut(|v| {
                let more = v.go_on(|request| self.answer(request));
                again |= matches!(more, Ok(true));
                more.is_ok() && Instant::now() < v.until()
            });
            self.visitors = visitors;
            // After the others, because they may have made room.
            again |= self.let_in();
            self.look_after_report();
        }
    }

    /// Lets in who is at the door. Returns whether somebody came.
    ///
    /// If all places are taken, the first who has its answer or says nothing has to go: `/live` must not wait for somebody who does nothing.
    fn let_in(&mut self) -> bool {
        let mut came = 0;
        while came < VISITORS {
            let idle = self.visitors.iter().position(|v| matches!(v.step, Step::Asks | Step::Leaves));
            let full = self.visitors.len() == VISITORS;
            if full && idle.is_none() {
                break;
            }
            let Ok((mut stream, _)) = self.listener.accept() else { break };
            if let Some(i) = idle.filter(|_| full) {
                self.visitors.remove(i);
            }
            if self.poll.registry().register(&mut stream, SOCKET, Interest::READABLE | Interest::WRITABLE).is_ok() {
                self.visitors.push(Visitor { stream, came: Instant::now(), request: Vec::new(), step: Step::Asks });
            }
            came += 1;
        }
        came > 0
    }

    /// The answer to a request, or None if it takes a report.
    fn answer(&self, request: &[u8]) -> Option<Vec<u8>> {
        const NOT_NOW: &str = "503 Service Unavailable";
        let line = request.split(|b| *b == b'\r').next().and_then(|l| str::from_utf8(l).ok()).unwrap_or_default();
        let words: Vec<_> = line.split(' ').collect();
        let [method, target, "HTTP/1.1" | "HTTP/1.0"] = words[..] else {
            return Some(short("400 Bad Request", "this is not a request of HTTP/1.1\n"));
        };
        let server = self.server.get();
        Some(match (method, target.split('?').next().unwrap()) {
            ("GET", "/live") => short("200 OK", "live\n"),
            ("GET", "/ready" | "/metrics") if server.is_none() => short(NOT_NOW, "the server is starting\n"),
            ("GET", "/ready") if server.is_some_and(|s| s.is_full()) => short(NOT_NOW, "the disk is full\n"),
            ("GET", "/ready") => short("200 OK", "ready\n"),
            ("GET", "/metrics") => return None,
            ("GET", _) => short("404 Not Found", "there are /live, /ready and /metrics\n"),
            _ => short("405 Method Not Allowed\r\nAllow: GET", ""),
        })
    }

    /// Begins a report if somebody waits for one, and gives it up if nobody does any more.
    fn look_after_report(&mut self) {
        if !self.visitors.iter().any(|v| matches!(v.step, Step::Waits)) {
            self.report = None;
        } else if self.report.is_none()
            && let Some(server) = self.server.get()
        {
            let report = Report::new(server);
            ask(server, report.number, report.question());
            self.report = Some(report);
        }
    }

    /// Goes on with the report once the core has answered.
    fn hear(&mut self, reply: Reply) {
        let (Some(server), Some(report)) = (self.server.get(), &mut self.report) else { return };
        let Reply { to, answer: Answer::Seen(seen) } = reply else { return };
        // This was for a report that nobody waited for any more.
        if to.connection != report.number {
            return;
        }
        if let Some(look) = report.add(server, seen) {
            return ask(server, report.number, look);
        }
        let text = Arc::new(self.report.take().unwrap().finish());
        for v in self.visitors.iter_mut().filter(|v| matches!(v.step, Step::Waits)) {
            v.step = Step::Hears(text.clone(), 0);
        }
    }
}

/// Leaves a question for the core, and has a network thread see to it.
fn ask(server: &Shared, connection: u64, look: Look) {
    let to = Address { thread: server.mail.len() as u32, connection, ..Default::default() };
    server.inbox.lock().unwrap().push(Event::Ask(to, Ask::Look(look)));
    server.mail[0].wake();
}

struct Visitor {
    stream: TcpStream,
    came: Instant,
    /// As far as it has arrived.
    request: Vec<u8>,
    step: Step,
}

enum Step {
    /// The request has not arrived in full.
    Asks,
    /// For the report.
    Waits,
    /// So many bytes of the answer are sent.
    Hears(Arc<Vec<u8>>, usize),
    /// It has the answer and ends the connection. If the server did that while something is unread, the answer could get lost on its way.
    Leaves,
}

impl Visitor {
    fn until(&self) -> Instant {
        self.came + if let Step::Asks = self.step { ASKING } else { STAY }
    }

    /// Reads or writes once, so that everybody has a turn soon. Returns whether there may be more to do right now, or an error if this one is gone.
    fn go_on(&mut self, answer: impl FnOnce(&[u8]) -> Option<Vec<u8>>) -> io::Result<bool> {
        let mut bytes = [0; 4096];
        let done = match &mut self.step {
            Step::Waits => return Ok(false),
            Step::Hears(text, sent) => self.stream.write(&text[*sent..]).inspect(|n| *sent += n),
            Step::Asks | Step::Leaves => self.stream.read(&mut bytes),
        };
        let n = match done {
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(n) => n,
            Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
            Err(e) if e.kind() == ErrorKind::Interrupted => return Ok(true),
            Err(e) => return Err(e),
        };
        match &self.step {
            Step::Asks => {
                self.request.extend_from_slice(&bytes[..n]);
                let answer = match self.request.windows(4).position(|w| w == b"\r\n\r\n") {
                    Some(end) if end <= REQUEST => answer(&self.request[..end]),
                    None if self.request.len() <= REQUEST => return Ok(true),
                    _ => Some(short("431 Request Header Fields Too Large", "a request may have 8 KB\n")),
                };
                self.step = answer.map_or(Step::Waits, |a| Step::Hears(Arc::new(a), 0));
            }
            Step::Hears(text, sent) if *sent == text.len() => {
                self.stream.shutdown(Shutdown::Write)?;
                self.step = Step::Leaves;
            }
            _ => {}
        }
        Ok(true)
    }
}

fn short(status: &str, line: &str) -> Vec<u8> {
    reply(status, vec![line.into()])
}

fn reply(status: &str, body: Vec<String>) -> Vec<u8> {
    let length: usize = body.iter().map(String::len).sum();
    let mut out = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n"
    )
    .into_bytes();
    out.reserve_exact(length);
    // Each piece goes once it is copied, so a long report is never there twice.
    body.into_iter().for_each(|b| out.extend_from_slice(b.as_bytes()));
    out
}

/// What `/metrics` says, as far as it is known. The core gets one small question after the other, so clients do not have to wait for this.
struct Report {
    /// The connection that these questions come from.
    number: u64,
    topics: BTreeMap<Uuid, Arc<Topic>>,
    /// All partitions with their places in the core, and how many of them are told.
    parts: Vec<(u64, i32, Arc<Topic>)>,
    told: usize,
    group: Option<Arc<str>>,
    offsets: Option<Offsets>,
    text: Text,
}

impl Report {
    fn new(server: &Shared) -> Report {
        let (mut topics, mut parts, mut last) = (BTreeMap::new(), Vec::new(), Arc::from(""));
        loop {
            let more = server.directory.after(&last, 1000);
            let Some(end) = more.last() else { break };
            last = end.name.clone();
            for t in more {
                parts.extend(t.slots().zip(0..).map(|(slot, partition)| (slot, partition, t.clone())));
                topics.insert(t.id, t);
            }
        }
        let head = |(name, meaning): (&str, &str)| {
            let kind = if name.ends_with("_total") { "counter" } else { "gauge" };
            format!("# HELP {name} {meaning}\n# TYPE {name} {kind}\n")
        };
        let text = Text { families: FAMILIES.map(head).into(), size: 0 };
        let number = server.connections.fetch_add(1, Relaxed);
        Report { number, topics, parts, told: 0, group: None, offsets: None, text }
    }

    /// About the next partitions, and after the last one about groups.
    fn question(&self) -> Look {
        let rest = &self.parts[self.told..];
        if rest.is_empty() {
            return Look::Groups(None);
        }
        Look::Parts(rest.iter().take(look::MOST).map(|p| p.0).collect())
    }

    /// Takes an answer. Returns the next question, or None if this was the last one.
    fn add(&mut self, server: &Shared, seen: Seen) -> Option<Look> {
        let text = &mut self.text;
        let look = match seen {
            Seen::Parts(extents) => {
                for ((_, partition, topic), extent) in self.parts[self.told..].iter().zip(&extents) {
                    // The topic is gone.
                    let Some(e) = extent else { continue };
                    let partition = partition.to_string();
                    let labels = [("partition", &*partition), ("topic", &*topic.name)];
                    text.line(Newest, &labels, e.durable);
                    text.line(Oldest, &labels, e.start);
                    text.line(Stored, &labels, e.bytes);
                    // The same as the answers to clients say.
                    text.line(Leader, &labels, server.node);
                    text.line(Preferred, &labels, 1);
                    text.line(Replicas, &labels, 1);
                    text.line(InSync, &labels, 1);
                    text.line(TooFew, &labels, 0);
                    if labels[0].1 == "0" {
                        text.line(Partitions, &labels[1..], topic.count());
                    }
                }
                self.told += extents.len();
                self.question()
            }
            Seen::Groups(groups, after) => {
                groups.into_iter().for_each(|g| self.add_group(g));
                if after.is_none() {
                    self.end_offsets();
                }
                after.map_or(Look::Traffic, |a| Look::Groups(Some(a)))
            }
            Seen::Traffic(t) => {
                // Old records go out without the core.
                let old = &server.archive;
                text.line(RecordsIn, &[], t.stored.records);
                text.line(RecordsOut, &[], t.sent.records + old.sent_records.load(Relaxed));
                text.line(BytesIn, &[], t.stored.bytes);
                let (recent, all) = (old.sent_recent.load(Relaxed), old.sent_bytes.load(Relaxed));
                let hot = old.sent_hot.load(Relaxed);
                text.line(BytesOut, &[], t.sent.bytes + all);
                text.line(OldBytesOut, &[("from", "memory")], recent);
                text.line(OldBytesOut, &[("from", "disk")], all.saturating_sub(recent + hot));
                text.line(Recent, &[], server.disk.recent.as_ref().map_or(0, |r| r.ring.used()));
                text.line(Connections, &[], server.open.load(Relaxed));
                text.line(Brokers, &[], 1);
                if let Some(address) = &server.advertised {
                    text.line(Broker, &[("address", address), ("id", &server.node.to_string())], 1);
                }
                text.line(DiskFull, &[], server.is_full() as u8);
                // Without a number nobody takes a fault for an empty disk.
                if let Ok(size) = server.disk.log_size() {
                    text.line(LogSize, &[], size);
                }
                if let Some(free) = server.disk.free() {
                    text.line(Free, &[], free);
                }
                text.line(Begun, &[], server.begun);
                text.line(Version, &[("version", env!("CARGO_PKG_VERSION"))], 1);
                return None;
            }
            Seen::Names(..) | Seen::Writers(..) | Seen::Transactions(..) => {
                unreachable!("the metrics do not ask for these")
            }
        };
        (self.text.size <= LIMIT).then_some(look)
    }

    /// Takes a group, or the next piece of a large one.
    fn add_group(&mut self, group: look::Group) {
        if self.group.as_ref() != Some(&group.name) {
            self.end_offsets();
            self.text.line(Members, &[("consumergroup", &group.name)], group.members);
            self.group = Some(group.name.clone());
        }
        for c in group.offsets {
            if self.offsets.as_ref().is_none_or(|o| o.topic.id != c.topic) {
                self.end_offsets();
                // If it is not there, the topic was made a moment ago. The next report has it.
                let Some(topic) = self.topics.get(&c.topic).cloned() else { continue };
                self.offsets = Some(Offsets { group: group.name.clone(), topic, next: 0, sum: 0, lag: 0 });
            }
            let offsets = self.offsets.as_mut().unwrap();
            offsets.skip_to(c.partition, &mut self.text);
            offsets.add(c.offset, c.lag, &mut self.text);
            offsets.sum += c.offset;
            offsets.lag += c.lag;
        }
    }

    fn end_offsets(&mut self) {
        let Some(mut o) = self.offsets.take() else { return };
        o.skip_to(o.topic.count() as i32, &mut self.text);
        let labels = [("consumergroup", &*o.group), ("topic", &*o.topic.name)];
        self.text.line(CommittedSum, &labels, o.sum);
        self.text.line(LagSum, &labels, o.lag);
    }

    fn finish(self) -> Vec<u8> {
        if self.text.size > LIMIT {
            return short("500 Internal Server Error", "there are too many partitions and groups for one answer\n");
        }
        reply("200 OK", self.text.families)
    }
}

/// The offsets of a group in one topic, as far as they are told.
struct Offsets {
    group: Arc<str>,
    topic: Arc<Topic>,
    next: i32,
    sum: i64,
    lag: i64,
}

impl Offsets {
    fn add(&mut self, offset: i64, lag: i64, text: &mut Text) {
        let partition = self.next.to_string();
        let labels = [("consumergroup", &*self.group), ("partition", &*partition), ("topic", &*self.topic.name)];
        text.line(Committed, &labels, offset);
        text.line(Lag, &labels, lag);
        self.next += 1;
    }

    /// The partitions before this one have no offset. They are named too, or nobody would see that nothing is read there.
    fn skip_to(&mut self, partition: i32, text: &mut Text) {
        while self.next < partition {
            self.add(-1, -1, text);
        }
    }
}

/// Every family has a text of its own, because the format wants all lines of one together.
struct Text {
    families: Vec<String>,
    size: usize,
}

impl Text {
    fn line(&mut self, family: Family, labels: &[(&str, &str)], value: impl Display) {
        if self.size > LIMIT {
            return;
        }
        let out = &mut self.families[family as usize];
        let begin = out.len();
        out.push_str(FAMILIES[family as usize].0);
        for (i, (name, label)) in labels.iter().enumerate() {
            let _ = write!(out, "{}{name}=\"", if i == 0 { '{' } else { ',' });
            escape(label, out);
            out.push('"');
        }
        let _ = writeln!(out, "{} {value}", if labels.is_empty() { "" } else { "}" });
        self.size += out.len() - begin;
    }
}

/// The name of a group can be any text. Written like this, it ends neither the label nor the line.
fn escape(label: &str, out: &mut String) {
    for c in label.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            // Some readers take it for the end of the text.
            '\0' => out.push('\u{fffd}'),
            c => out.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_name_ends_its_label() {
        let mut out = String::new();
        escape("a\"b\\c\nd\0é", &mut out);
        assert_eq!(out, "a\\\"b\\\\c\\nd\u{fffd}é");
    }

    #[test]
    fn a_server_that_starts_is_live_but_not_ready() {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        start(listener, Started::default()).unwrap();
        for (path, status) in [("/live", "200"), ("/ready", "503"), ("/metrics", "503")] {
            let mut stream = std::net::TcpStream::connect(address).unwrap();
            write!(stream, "GET {path} HTTP/1.1\r\n\r\n").unwrap();
            let mut answer = String::new();
            stream.read_to_string(&mut answer).unwrap();
            assert_eq!(answer.split(' ').nth(1), Some(status), "{path}");
        }
    }
}
