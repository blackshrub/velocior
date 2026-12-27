//! Copies all topics of a running Kafka into this server while both go on. It is a client of both, in threads of its own: the rest of the
//! server knows of it only that batches with the secret word go where they say.
mod copy;
mod cut;
mod link;

use crate::protocol::{messages::*, wire::Message};
use copy::Part;
use link::{Link, wrong};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io,
    net::{IpAddr, SocketAddr},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*},
    },
    thread,
    time::{Duration, Instant},
};

const INTERNAL: [&str; 3] = ["__consumer_offsets", "__transaction_state", "__share_group_state"];
/// The versions it speaks. Kafka has all of them since 2.3.
const METADATA: i16 = 8;
const OFFSETS: i16 = 5;
const FETCH: i16 = 11;
const PRODUCE: i16 = 7;
const CREATE: i16 = 5;
const PAUSE: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(10));

struct Following {
    here: String,
    word: String,
    /// Something is not as it was: every thread ends, and the next round goes on from what is here.
    again: AtomicBool,
    /// Partitions that were compared with the source, and those that are left out.
    compared: Mutex<HashSet<(String, i32)>>,
    left_out: Mutex<HashSet<(String, i32)>>,
    records: AtomicU64,
    /// Partitions that have not caught up yet in this round, and what to say when none is left.
    behind: AtomicUsize,
    ready: Mutex<Option<String>>,
}

/// `word` is the one in the settings of the server at `here`.
pub fn start(here: SocketAddr, source: String, word: String) -> io::Result<()> {
    let ip = match here.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::from([127, 0, 0, 1]),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::from([0, 0, 0, 0, 0, 0, 0, 1]),
        ip => ip,
    };
    let f = Following {
        here: SocketAddr::new(ip, here.port()).to_string(),
        word,
        again: AtomicBool::new(false),
        compared: Default::default(),
        left_out: Default::default(),
        records: AtomicU64::new(0),
        behind: AtomicUsize::new(0),
        ready: Default::default(),
    };
    println!("Following {source}: all its topics are copied. Writing to them here has to wait until --follow is gone");
    thread::Builder::new().name("follow".into()).spawn(move || f.go_on(&source)).map(|_| ())
}

impl Following {
    fn go_on(&self, source: &str) {
        let (mut pause, mut told, mut said) = (PAUSE.0, None, HashSet::new());
        loop {
            let before = self.records.load(Relaxed);
            let result = self.round(source, &mut said);
            if self.records.load(Relaxed) != before {
                pause = PAUSE.0;
            }
            if let Err(e) = result
                && told.is_none_or(|t: Instant| t.elapsed() > 6 * PAUSE.1)
            {
                println!("Following {source}: {e}. It tries again until it works");
                told = Some(Instant::now());
            }
            thread::sleep(pause);
            pause = (pause * 2).min(PAUSE.1);
        }
    }

    /// Looks which topics there are and who leads them, and copies until something is not as it was.
    fn round(&self, source: &str, said: &mut HashSet<String>) -> io::Result<()> {
        let (mut there, mut here, mut buf) = (Link::new(source)?, Link::new(&self.here)?, Vec::new());
        there.say(&ApiVersionsRequest::default(), 0)?;
        let r: ApiVersionsResponse<'_> = there.hear(&mut buf, 0)?;
        let speaks =
            |key, v| r.api_keys.iter().any(|k| k.api_key == key && (k.min_version..=k.max_version).contains(&v));
        if ![(MetadataRequest::KEY, METADATA), (ListOffsetsRequest::KEY, OFFSETS), (FetchRequest::KEY, FETCH)]
            .iter()
            .all(|k| speaks(k.0, k.1))
        {
            return Err(wrong("it is older than Kafka 2.3, and only later ones can be followed"));
        }
        let all = MetadataRequest { topics: None, ..Default::default() };
        there.say(&all, METADATA)?;
        let r: MetadataResponse<'_> = there.hear(&mut buf, METADATA)?;
        let mut buf = Vec::new();
        here.say(&all, METADATA)?;
        let mine: MetadataResponse<'_> = here.hear(&mut buf, METADATA)?;
        let mine: HashMap<_, _> = mine.topics.iter().filter_map(|t| Some((t.name?, t.partitions.len()))).collect();

        let mut leave_out = |name: &str, why: String| {
            if said.insert(name.to_string()) {
                println!("Following {source}: topic {name} is left out: {why}");
            }
        };
        let mut leaders: BTreeMap<String, Vec<Part>> = BTreeMap::new();
        let (mut topics, mut missing) = (0, false);
        for t in &r.topics {
            let Some(name) = t.name.filter(|n| !INTERNAL.contains(n)) else { continue };
            let count = t.partitions.len();
            if t.error_code != 0 || count == 0 {
                missing = true;
                continue;
            }
            match mine.get(name) {
                Some(n) if *n == count => {}
                Some(n) => {
                    leave_out(name, format!("it has {n} partitions here and {count} there"));
                    continue;
                }
                None => {
                    if let Err(e) = create(&mut here, name, count as i32)? {
                        leave_out(name, format!("it cannot be created here (error {e})"));
                        continue;
                    }
                }
            }
            topics += 1;
            for p in &t.partitions {
                match r.brokers.iter().find(|b| b.node_id == p.leader_id && (0..=65535).contains(&b.port)) {
                    Some(b) => {
                        let host = if b.host.contains(':') { format!("[{}]", b.host) } else { b.host.to_string() };
                        leaders
                            .entry(format!("{host}:{}", b.port))
                            .or_default()
                            .push(Part::new(name.into(), p.partition_index));
                    }
                    None => missing = true,
                }
            }
        }
        let count = leaders.values().map(Vec::len).sum::<usize>();
        if count == 0 {
            return Ok(());
        }
        self.again.store(false, Relaxed);
        self.behind.store(count, Relaxed);
        if let Some(line) = &mut *self.ready.lock().unwrap() {
            line.clear();
        } else {
            *self.ready.lock().unwrap() = Some(format!("Following {source}: caught up with {topics} topics"));
        }
        let begun = Instant::now();
        thread::scope(|s| {
            let threads: Vec<_> = leaders
                .into_iter()
                .map(|(address, parts)| {
                    s.spawn(move || {
                        // It counts as an end also when the thread panics.
                        struct End<'a>(&'a AtomicBool);
                        impl Drop for End<'_> {
                            fn drop(&mut self) {
                                self.0.store(true, Relaxed);
                            }
                        }
                        let _end = End(&self.again);
                        copy::run(self, &address, parts)
                    })
                })
                .collect();
            while missing && !self.again.load(Relaxed) {
                thread::sleep(PAUSE.0);
                // A partition had no leader. Perhaps it has one now.
                if begun.elapsed() > PAUSE.1 {
                    self.again.store(true, Relaxed);
                }
            }
            // All of them are heard first: one that nobody asks would end this thread too.
            let ends = threads.into_iter().map(|t| t.join().unwrap_or_else(|_| Err(wrong("a thread has failed"))));
            ends.collect::<Vec<_>>().into_iter().collect()
        })
    }

    fn caught_up(&self) {
        if self.behind.fetch_sub(1, Relaxed) == 1
            && let Some(line) = &mut *self.ready.lock().unwrap()
            && !line.is_empty()
        {
            let out = self.left_out.lock().unwrap().len();
            let left = if out > 0 { format!(", {out} partitions are left out") } else { String::new() };
            println!("{line}, {} records copied{left}. New ones follow as they come", self.records.load(Relaxed));
            line.clear();
        }
    }

    fn is_left_out(&self, p: &Part) -> bool {
        self.left_out.lock().unwrap().contains(&(p.topic.clone(), p.index))
    }

    /// Whether it still has to be compared. That is asked once, and after that it counts as compared.
    fn is_new(&self, p: &Part) -> bool {
        self.compared.lock().unwrap().insert((p.topic.clone(), p.index))
    }

    fn leave_out(&self, p: &Part, why: &str) {
        println!("Topic {} partition {} is not copied any further: {why}", p.topic, p.index);
        self.left_out.lock().unwrap().insert((p.topic.clone(), p.index));
    }
}

fn create(here: &mut Link, name: &str, num_partitions: i32) -> io::Result<Result<(), i16>> {
    use create_topics_request::*;
    let topic = CreatableTopic { name, num_partitions, replication_factor: 1, ..Default::default() };
    here.say(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 30_000, ..Default::default() }, CREATE)?;
    let mut buf = Vec::new();
    let r: CreateTopicsResponse<'_> = here.hear(&mut buf, CREATE)?;
    Ok(match r.topics.first().map_or(-1, |t| t.error_code) {
        // Somebody else has created it in the meantime: the next round looks how.
        0 => Ok(()),
        e => Err(e),
    })
}
