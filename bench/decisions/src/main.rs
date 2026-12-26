//! What a decision costs: the core alone on one processor, without sockets, disk or other threads.
//!
//! Everything that happens outside of the core in the real server also happens outside of the measured time here.
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use stream_engine::{
    buf::Buf,
    core::{Address, Call, Core, Event, Host, Now, Out, Peer, Settings},
    journal::{self, Hand, Journal, Mark, Next, Place},
    protocol::{batch, messages::*, request, request::Request, wire::Message, wire::Records},
};

#[global_allocator]
static MEMORY: mimalloc::MiMalloc = mimalloc::MiMalloc;

const CLIENTS: usize = 256;

struct Bench {
    core: Core,
    journal: Arc<Journal>,
    hand: Hand,
    out: Out,
    peers: Vec<Arc<Peer>>,
    asked: u64,
    spent: Duration,
    events: Vec<Event>,
    begin: Instant,
}

impl Bench {
    fn new(partitions: i32) -> Bench {
        let host = Arc::new(Host::new(1));
        let peer = |_| Arc::new(Peer::new(host.clone(), "/client".into(), ("server".into(), 9092)));
        let settings = Settings { most_partitions: 2_000_000, ..Default::default() };
        let journal = Arc::new(Journal::new(settings.shape(), 1, 0, Arc::default()));
        let first = journal::begin(Place { chunk: 1, ..Default::default() }, 0, 1, 1, &Mark::default());
        journal.start(first.gather(4096).1);
        let mut b = Bench {
            core: Core::new(settings, journal.clone()),
            hand: Hand::new(journal.clone()),
            journal,
            out: Out::default(),
            peers: (0..CLIENTS).map(peer).collect(),
            asked: 0,
            spent: Duration::ZERO,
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
        b.spent = Duration::ZERO;
        b
    }

    fn now(&self) -> Now {
        let steady = self.begin.elapsed().as_millis() as i64;
        Now { wall: 1_700_000_000_000 + steady, steady }
    }

    fn ask<'a>(&mut self, client: usize, message: &impl Message<'a>, version: i16) {
        let bytes = request::ask(message, version, 1, "bench");
        let request = Request::read(Arc::new(Buf::copy(&bytes[4..]))).unwrap();
        let from = Address { connection: client as u64, order: self.asked, ..Default::default() };
        self.asked += 1;
        self.events.push(Event::Call(Call { from, peer: self.peers[client].clone(), request }));
    }

    /// Hands over what there is, as a network thread does. Returns whether something came out of it.
    fn round(&mut self) -> bool {
        let events = std::mem::take(&mut self.events);
        let begin = Instant::now();
        let now = self.now();
        self.core.with(&mut self.hand, |core| {
            for e in events {
                core.handle(now, e, &mut self.out);
            }
            core.finish(now, &mut self.out);
        });
        self.spent += begin.elapsed();
        self.hand.submit();
        let out = std::mem::take(&mut self.out);
        while let Some(job) = self.journal.take(now.wall) {
            self.events.push(Event::Written(self.journal.done(job.gather(4096).1)));
        }
        match self.journal.settle() {
            Next::Nothing => {}
            Next::Ask(chunk, _) => self.events.push(Event::End(chunk)),
            Next::Settle(jobs) => self.journal.settled(jobs.last().unwrap().chunk),
        }
        !out.replies.is_empty() || !self.events.is_empty() || self.core.busy()
    }
}

/// Partitions in one topic.
const PER_TOPIC: i32 = 1000;

fn main() {
    let records = batch::build(&[(1_700_000_000_000, b"", &[7; 100])], -1, -1, -1);
    println!("nanoseconds of the core for each request, by partitions and by requests that come at the same time");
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
            line += &format!("  produce {:>5.0}", b.spent.as_nanos() as f64 / count as f64);
            b.spent = Duration::ZERO;
            for i in 0..count {
                let ask = HeartbeatRequest { group_id: "nobody", member_id: "nobody", ..Default::default() };
                b.ask(i % CLIENTS, &ask, 3);
                if i % together == together - 1 {
                    b.round();
                }
            }
            line += &format!("  heartbeat {:>5.0}", b.spent.as_nanos() as f64 / count as f64);
            println!("{line}");
        }
    }
}
