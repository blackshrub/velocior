//! Limits for clients. An operator changes them while everything goes wrong, and none of what was confirmed may be gone after a crash. In calm
//! worlds many clients share a few limits: nobody gets more than its rate, one second's worth of it and one request for each connection, and nobody
//! starves next to others.
use crate::{
    clients::Clients,
    world::{HONEST, World},
};
use std::collections::BTreeMap;
use velocior::protocol::{
    batch,
    messages::*,
    request::{ask, hear},
    wire::Records,
};

const NAMES: [&str; 4] = ["producer_byte_rate", "consumer_byte_rate", "request_percentage", "controller_mutation_rate"];

/// The user and the client, as a request names them: not at all, as the default, or with a name.
type Entity = (Option<Option<&'static str>>, Option<Option<&'static str>>);
type Limits = BTreeMap<Entity, BTreeMap<&'static str, f64>>;
/// New rates, or none for a limit that goes.
type News = (Entity, Vec<(&'static str, Option<f64>)>);

fn set(news: &[News]) -> AlterClientQuotasRequest<'static> {
    use alter_client_quotas_request::*;
    let entity = |(user, client): Entity| {
        let one = |entity_type, part: Option<_>| part.map(|entity_name| EntityData { entity_type, entity_name });
        one("user", user).into_iter().chain(one("client-id", client)).collect()
    };
    let op =
        |(key, rate): &(&'static str, Option<f64>)| OpData { key, value: rate.unwrap_or(0.0), remove: rate.is_none() };
    let entries = news.iter().map(|(e, ops)| EntryData { entity: entity(*e), ops: ops.iter().map(op).collect() });
    AlterClientQuotasRequest { entries: entries.collect(), validate_only: false }
}

fn applied(bytes: &[u8]) {
    let r: AlterClientQuotasResponse<'_> = hear(bytes, 1).unwrap().1;
    r.entries.iter().for_each(|e| assert_eq!((e.error_code, e.error_message), (0, None), "{:?}", e.entity));
}

pub struct Operator {
    /// Whether there is one in this run.
    here: bool,
    /// The limits after each change that somebody wanted, and the last of them that is confirmed.
    limits: Vec<Limits>,
    sure: usize,
    asked: Option<u64>,
    /// Something that was confirmed may be gone, as this server does not promise more.
    lost: bool,
    pub changes: u64,
}

impl Operator {
    pub fn new(w: &mut World) -> Operator {
        let here = w.random.below(4) == 0;
        Operator { here, limits: vec![Limits::default()], sure: 0, asked: None, lost: false, changes: 0 }
    }

    pub fn act(&mut self, w: &mut World) {
        if self.here && self.asked.is_none() && w.runs() && w.random.below(6) == 0 {
            self.change(w);
        }
    }

    fn change(&mut self, w: &mut World) {
        let users = [None, None, Some(None), Some(Some("ANONYMOUS")), Some(Some("admin")), Some(Some("evil"))];
        let clients = [None, None, Some(None), Some(Some("test")), Some(Some("nobody"))];
        let mut news = BTreeMap::new();
        for _ in 0..1 + w.random.below(3) {
            let user = users[w.random.below(users.len() as u64) as usize];
            let client = clients[w.random.below(clients.len() as u64) as usize];
            // Whoever is in a group has to say so in time. That is checked elsewhere, so only bytes are limited for those.
            let kinds = if user == Some(Some("evil")) || client == Some(Some("nobody")) { 4 } else { 2 };
            let mut ops = BTreeMap::new();
            for _ in 0..1 + w.random.below(3) {
                let name = NAMES[w.random.below(kinds) as usize];
                // Enough for the largest request of an honest client in a few seconds.
                let rate = 20_000 << w.random.below(12);
                ops.insert(name, (w.random.below(3) > 0).then_some(rate as f64));
            }
            if (user, client) != (None, None) {
                news.insert((user, client), ops);
            }
        }
        if news.is_empty() {
            return;
        }
        let list: Vec<_> = news.into_iter().map(|(e, ops)| (e, ops.into_iter().collect::<Vec<_>>())).collect();
        trace!("limits {list:?}");
        let mut limits = self.limits.last().unwrap().clone();
        for (entity, ops) in &list {
            let one = limits.entry(*entity).or_default();
            for (name, rate) in ops {
                match rate {
                    Some(rate) => one.insert(name, *rate),
                    None => one.remove(name),
                };
            }
            limits.retain(|_, l| !l.is_empty());
        }
        self.limits.push(limits);
        self.asked = Some(w.send_from(HONEST, &set(&list), 1));
    }

    pub fn hear(&mut self, w: &mut World) {
        let Some(number) = self.asked else { return };
        if let Some((_, answer)) = w.answers.extract_if(.., |a| a.0 == number).next() {
            applied(&answer.bytes().unwrap()[4..]);
            (self.asked, self.sure) = (None, self.limits.len() - 1);
            self.changes += 1;
        }
    }

    pub fn settle(&mut self, w: &mut World) {
        if let Some(number) = self.asked.take() {
            applied(&w.hear(number));
            self.sure = self.limits.len() - 1;
        }
    }

    /// The server is gone. Whether the last change counts shows later.
    pub fn disconnect(&mut self) {
        self.asked = None;
    }

    /// After a start the limits are those that were confirmed last, or those of the change behind it.
    pub fn check(&mut self, w: &mut World, c: &mut Clients, lost: bool) {
        self.lost |= lost;
        if !self.here || !w.runs() {
            return;
        }
        let number = w.send_from(HONEST, &DescribeClientQuotasRequest::default(), 1);
        let Some(bytes) = c.wait(w, number) else { return };
        let r: DescribeClientQuotasResponse<'_> = hear(&bytes[4..], 1).unwrap().1;
        assert_eq!(r.error_code, 0);
        let mut found = BTreeMap::new();
        for e in r.entries.iter().flatten() {
            let part = |kind| e.entity.iter().find(|p| p.entity_type == kind).map(|p| p.entity_name);
            let rates: BTreeMap<_, _> = e.values.iter().map(|v| (v.key, v.value)).collect();
            found.insert((part("user"), part("client-id")), rates);
        }
        let from = if self.lost { 0 } else { self.sure };
        let Some(now) = (from..self.limits.len()).rev().find(|i| self.limits[*i] == found) else {
            panic!("after the start there are the limits {found:?}, which is none of {:?}", &self.limits[from..]);
        };
        self.limits.truncate(now + 1);
        (self.sure, self.lost) = (now, false);
    }
}

/// One connection of a client in a calm world.
struct Line {
    line: u64,
    /// It does not ask before the time is over that it was told to wait.
    polite: bool,
    ready: i64,
    /// Until then the server takes nothing from it.
    quiet: i64,
    asked: Option<u64>,
    sent: i64,
    /// Bytes of the request, if they count for the limit.
    bytes: usize,
    requests: u64,
}

/// A client with a limit, and all its connections. Each one asks again as soon as it can.
struct Client {
    name: &'static str,
    reads: bool,
    rate: f64,
    lines: Vec<Line>,
    /// Bytes that it got through, the most that one request may ask for, and the most that one had so far.
    used: usize,
    largest: usize,
    top: usize,
    /// Bytes that it may have used before the rate changed.
    before: f64,
    since: i64,
    /// When the last request with an answer was sent, and what a new rate gives for the time from then on until it was set.
    last: i64,
    more: f64,
}

impl Client {
    fn may(&self, now: i64) -> f64 {
        self.before + self.rate * (now - self.since) as f64 / 1000.0
    }
}

/// A world with one topic, where nothing goes wrong.
fn calm(seed: u64) -> World {
    let mut w = World::new(seed).without_most();
    w.start(true);
    let topic = create_topics_request::CreatableTopic {
        name: "t",
        num_partitions: 1,
        replication_factor: 1,
        ..Default::default()
    };
    w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
    w
}

/// Somebody sets a limit that is far too low, and a client sends much more than that at once. Its answer speaks of half a minute, and it has to wait
/// for all of the time as long as nobody sees the mistake. Then it goes on within half a minute.
#[test]
fn a_mistake_is_over_in_half_a_minute() {
    for (seed, right) in [(1, None), (2, Some(1e6)), (3, Some(1.0))] {
        let mut w = calm(seed);
        let limit = |rate| set(&[((None, Some(Some("app"))), vec![("producer_byte_rate", rate)])]);
        applied(&w.ask(&limit(Some(1.0)), 1));
        let one = batch::build(&[(w.now.wall, b"", &[1; 900])], -1, -1, -1);
        let line = w.connect(HONEST);
        let first = w.send_as("app", line, &produce(&one), 9);
        let answer = w.hear(first);
        assert_eq!(hear::<ProduceResponse<'_>>(&answer, 9).unwrap().1.throttle_time_ms, 30_000);
        let next = w.send_as("app", line, &produce(&one), 9);
        let mut later = |w: &mut World, times| {
            for _ in 0..times {
                w.pass(30_000);
                while w.turn() {}
            }
            w.given.contains_key(&next)
        };
        assert!(!later(&mut w, 10), "it had to wait for only a part of the time");
        applied(&w.ask(&limit(right), 1));
        assert_eq!(later(&mut w, 1), right != Some(1.0));
        // About a thousand bytes, one in every second.
        assert!(later(&mut w, 25), "everything is paid for, and it still has to wait");
    }
}

/// Many clients share a few limits, and one has none.
pub fn run(seed: u64) -> [u64; 3] {
    let mut w = calm(seed);
    // Something for those that read.
    let one = batch::build(&[(w.now.wall, b"", &[1; 900])], -1, -1, -1);
    for _ in 0..40 {
        w.ask(&produce(&one), 9);
    }
    let start = w.now.steady;
    let names = ["a", "b", "c", "d"];
    let count = 1 + w.random.below(names.len() as u64) as usize;
    let mut clients: Vec<Client> = names[..count].iter().map(|name| client(&mut w, name, start)).collect();
    let entity = |name| (None, Some(Some(name)));
    let news: Vec<_> = clients.iter().map(|c| (entity(c.name), vec![(kind(c), Some(c.rate))])).collect();
    applied(&w.ask(&set(&news), 1));

    let (mut requests, mut waited, end) = (0, 0, start + 6_000 + w.random.below(6_000) as i64);
    let (mut change, free) = (start + w.random.below(12_000) as i64, w.connect(HONEST));
    while w.now.steady < end {
        for c in &mut clients {
            for l in c.lines.iter_mut().filter(|l| l.asked.is_none()) {
                if l.polite && w.now.steady < l.ready {
                    continue;
                }
                let number = if c.reads {
                    let most = 1 + w.random.below(c.largest as u64) as i32;
                    c.top = c.top.max(most as usize).max(one.len());
                    w.send_as(c.name, l.line, &fetch(most), 11)
                } else {
                    let size = w.random.below(c.largest as u64) as usize;
                    let records = batch::build(&[(w.now.wall, b"", &vec![1; size])], -1, -1, -1);
                    // The four bytes with the length are not a part of the request.
                    l.bytes = ask(&produce(&records), 9, 0, c.name).len() - 4;
                    c.top = c.top.max(l.bytes);
                    w.send_as(c.name, l.line, &produce(&records), 9)
                };
                (l.asked, l.sent) = (Some(number), w.now.steady);
            }
        }
        let number = (w.random.below(8) == 0).then(|| w.send_as("free", free, &produce(&one), 9));
        while w.turn() {}
        for (number, answer) in std::mem::take(&mut w.answers) {
            let bytes = &answer.bytes().unwrap()[4..];
            let Some((c, l)) = clients.iter_mut().find_map(|c| {
                let at = c.lines.iter().position(|l| l.asked == Some(number))?;
                Some((c, at))
            }) else {
                continue;
            };
            let wait = if c.reads {
                let r: FetchResponse<'_> = hear(bytes, 11).unwrap().1;
                let p = &r.responses[0].partitions[0];
                assert_eq!(p.error_code, 0);
                let Records::Here(b) = p.records else { panic!("the log has enough for everybody") };
                // One batch comes in any case, and more only as far as one second allows.
                assert!(b.len() <= one.len().max(c.rate as usize), "{} bytes at {} a second", b.len(), c.rate);
                c.used += b.len();
                r.throttle_time_ms
            } else {
                let r: ProduceResponse<'_> = hear(bytes, 9).unwrap().1;
                assert_eq!(r.responses[0].partition_responses[0].error_code, 0);
                c.used += c.lines[l].bytes;
                r.throttle_time_ms
            };
            let l = &mut c.lines[l];
            c.last = l.sent;
            assert!(w.now.steady >= l.quiet, "it was told to wait, and its next request did not have to");
            // Records count when they come, and the answer tells it only when they are written.
            let begin = if c.reads { w.now.steady } else { l.sent.max(l.quiet) };
            l.quiet = begin + wait as i64;
            (l.asked, l.ready, l.requests) = (None, w.now.steady + wait as i64, l.requests + 1);
            (requests, waited) = (requests + 1, waited + (wait > 0) as u64);
        }
        assert!(number.is_none_or(|n| w.given.contains_key(&n)), "a client without a limit waits for the others");
        for c in &clients {
            let most = c.may(w.now.steady) + c.more + c.rate + (c.lines.len() * c.top) as f64;
            assert!(
                c.used as f64 <= most,
                "{} has {} bytes after {} ms, and {most} would be right",
                c.name,
                c.used,
                w.now.steady - start
            );
        }
        if w.now.steady >= change {
            // Another rate counts from now on, and also for the time since the last request.
            change = i64::MAX;
            let c = &mut clients[0];
            c.more = c.rate * 3.0 * (w.now.steady - c.last) as f64 / 1000.0;
            (c.before, c.since, c.rate) = (c.may(w.now.steady), w.now.steady, c.rate * 4.0);
            let news = vec![(entity(c.name), vec![(kind(c), Some(c.rate))])];
            applied(&w.ask(&set(&news), 1));
        }
        let time = 1 + w.random.below(12) as i64;
        w.pass(time);
    }
    for c in &clients {
        let least = c.may(end) * 0.8 - (c.lines.len() * c.top) as f64;
        assert!(c.used as f64 >= least, "{} has only {} bytes, and may have {}", c.name, c.used, c.may(end));
    }
    for c in &clients {
        let all: u64 = c.lines.iter().map(|l| l.requests).sum();
        let least = c.lines.iter().map(|l| l.requests).min().unwrap();
        assert!(
            least + 2 >= all / c.lines.len() as u64 / 4,
            "{} starves one of its connections: {least} of {all}",
            c.name
        );
    }
    [requests, waited, (w.now.steady - start) as u64 / 1000]
}

fn kind(c: &Client) -> &'static str {
    if c.reads { "consumer_byte_rate" } else { "producer_byte_rate" }
}

fn client(w: &mut World, name: &'static str, since: i64) -> Client {
    let lines = (0..1 + w.random.below(4)).map(|_| {
        let (line, polite) = (w.connect(HONEST), w.random.below(2) == 0);
        Line { line, polite, ready: 0, quiet: 0, asked: None, sent: 0, bytes: 0, requests: 0 }
    });
    let lines = lines.collect();
    // A request may take a small part of a second to be paid for, or two seconds.
    let rate: usize = 2000 << w.random.below(8);
    let (largest, rate) = (((rate * 2) >> w.random.below(6)).min(w.batch() / 2), rate as f64);
    Client {
        name,
        reads: w.random.below(2) == 0,
        rate,
        lines,
        used: 0,
        largest,
        top: 0,
        before: 0.0,
        since,
        last: since,
        more: 0.0,
    }
}

fn produce(records: &[u8]) -> ProduceRequest<'_> {
    use produce_request::*;
    let partition_data = vec![PartitionProduceData { index: 0, records: Records::Here(records) }];
    let topic_data = vec![TopicProduceData { name: "t", partition_data, ..Default::default() }];
    ProduceRequest { acks: -1, timeout_ms: 1000, topic_data, ..Default::default() }
}

fn fetch(max_bytes: i32) -> FetchRequest<'static> {
    use fetch_request::*;
    let partitions = vec![FetchPartition { partition: 0, partition_max_bytes: max_bytes, ..Default::default() }];
    let topics = vec![FetchTopic { topic: "t", partitions, ..Default::default() }];
    FetchRequest { max_bytes, topics, ..Default::default() }
}
