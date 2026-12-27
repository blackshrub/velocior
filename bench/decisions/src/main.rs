//! What a request costs: the front and the core on one processor, without sockets, disk or other threads.
//!
//! The two are measured one by one, because every network thread has a front of its own, and all share the core.
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use velocior::{
    buf::Buf,
    core::{Address, Answer, Core, Event, Now, Out, Peer, Settings},
    front::{Front, State},
    journal::{self, Hand, Journal, Mark, Next, Signs},
    memory::Memory,
    protocol::{batch, messages::*, request, request::Request, wire::Message, wire::Records},
};

#[global_allocator]
static MEMORY: Memory = Memory;

const CLIENTS: usize = 256;

struct Bench {
    core: Core,
    front: Front,
    journal: Arc<Journal>,
    hand: Hand,
    out: Out,
    peer: Arc<Peer>,
    /// The requests that wait for the core, by number.
    open: Vec<(u64, State)>,
    asked: u64,
    /// The time in the front and in the core.
    spent: [Duration; 2],
    events: Vec<Event>,
    begin: Instant,
}

impl Bench {
    fn new(partitions: i32) -> Bench {
        let settings = Settings { most_partitions: 2_000_000, ..Default::default() };
        let signs =
            Signs { files: Mutex::new((0..100_000).map(|n| (n, Default::default())).collect()), ..Default::default() };
        let journal = Arc::new(Journal::new(settings.shape(), 1, 0, Arc::new(signs)));
        let run = Mark { run: 1, counts: vec![0], ..Default::default() };
        journal.start(journal::begin(1, 0, &run, &Mark::default()).write(None).1);
        let core = Core::new(settings, journal.clone());
        let mut b = Bench {
            front: core.front(1000),
            core,
            hand: Hand::new(journal.clone()),
            journal,
            out: Out::default(),
            peer: Arc::new(Peer::new("/client".into(), ("server".into(), 9092))),
            open: Vec::new(),
            asked: 0,
            spent: Default::default(),
            events: Vec::new(),
            begin: Instant::now(),
        };
        b.core.ready(b.now());
        for first in 0..(partitions + PER_TOPIC - 1) / PER_TOPIC {
            let name = format!("t{first}");
            let topic = create_topics_request::CreatableTopic {
                name: &name,
                num_partitions: PER_TOPIC.min(partitions),
                replication_factor: 1,
                ..Default::default()
            };
            b.ask(0, &CreateTopicsRequest { topics: vec![topic], ..Default::default() }, 5);
            b.round();
        }
        while b.round() {}
        b.spent = Default::default();
        b
    }

    fn now(&self) -> Now {
        let steady = self.begin.elapsed().as_millis() as i64;
        Now { wall: 1_700_000_000_000 + steady, steady }
    }

    fn ask<'a>(&mut self, client: usize, message: &impl Message<'a>, version: i16) {
        let bytes = request::ask(message, version, 1, "bench");
        let frame = Arc::new(Buf::copy(&bytes[4..]));
        let from = Address { connection: client as u64, order: self.asked, ..Default::default() };
        (self.front.now, self.front.spent) = (self.now(), 0);
        let begin = Instant::now();
        let state = self.front.begin(from, &self.peer, Request::read(frame).unwrap());
        self.spent[0] += begin.elapsed();
        if !matches!(state, State::Ready(_)) {
            self.open.push((self.asked, state));
        }
        self.asked += 1;
    }

    /// Hands over what there is, as a network thread does. Returns whether something came out of it.
    fn round(&mut self) -> bool {
        let mut events = std::mem::take(&mut self.events);
        events.append(&mut self.front.events);
        let begin = Instant::now();
        let now = self.now();
        self.core.with(&mut self.hand, |core| {
            for e in events {
                core.handle(now, e, &mut self.out);
            }
            core.finish(now, &mut self.out);
        });
        self.spent[1] += begin.elapsed();
        self.hand.submit();
        let out = std::mem::take(&mut self.out);
        let more = !out.replies.is_empty();
        let begin = Instant::now();
        for r in out.replies {
            let i = self.open.binary_search_by_key(&r.to.order, |o| o.0).unwrap();
            self.front.go_on(&mut self.open[i].1, r.to, r.answer);
        }
        self.open.retain(|o| !matches!(o.1, State::Ready(Answer::Bytes(_))));
        self.spent[0] += begin.elapsed();
        while let Some(job) = self.journal.take(now.wall) {
            let group = job.write(None).1;
            self.events.extend(self.journal.done(group.place, Some(group)).map(Event::Written));
        }
        match self.journal.settle() {
            Next::Nothing => {}
            Next::Ask(chunk, _) => self.events.push(Event::End(chunk)),
            Next::Settle(job) => self.journal.settled(*job.chunks.end()),
        }
        more || !self.events.is_empty() || self.core.busy()
    }
}

/// Partitions in one topic.
const PER_TOPIC: i32 = 1000;

fn main() {
    let records = batch::build(&[(1_700_000_000_000, b"", &[7; 100])], -1, -1, -1);
    println!(
        "nanoseconds in the front and in the core for each request, by partitions and by requests at the same time"
    );
    for partitions in [1, 1000, 100_000, 1_000_000] {
        for together in [1, 16, 256] {
            let mut b = Bench::new(partitions);
            let count = 200_000 / together * together;
            let mut line = format!("{partitions:>8} partitions, {together:>3} at once:");
            for i in 0..count {
                let to = (i as i64 * 7919 % partitions as i64) as i32;
                let (name, index) = (format!("t{}", to / PER_TOPIC), to % PER_TOPIC);
                let partition = produce_request::PartitionProduceData { index, records: Records::Here(&records) };
                let topic = produce_request::TopicProduceData {
                    name: &name,
                    partition_data: vec![partition],
                    ..Default::default()
                };
                let ask = ProduceRequest { acks: -1, topic_data: vec![topic], ..Default::default() };
                b.ask(i % CLIENTS, &ask, 7);
                if i % together == together - 1 {
                    b.round();
                }
            }
            while b.round() {}
            let each = |spent: [Duration; 2]| spent.map(|s| s.as_nanos() as usize / count);
            line += &format!("  produce {:>5?}", each(b.spent));
            b.spent = Default::default();
            for i in 0..count {
                let ask = HeartbeatRequest { group_id: "nobody", member_id: "nobody", ..Default::default() };
                b.ask(i % CLIENTS, &ask, 3);
                if i % together == together - 1 {
                    b.round();
                }
            }
            line += &format!("  heartbeat {:>5?}", each(b.spent));
            println!("{line}");
        }
    }
}
