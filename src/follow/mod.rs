//! Copies all topics of a running Kafka into this server while both go on. It is a client of both, in threads of its own: the rest of the
//! server recognizes its batches and private positions by the secret word.
mod copy;
mod cut;
mod groups;
mod link;
mod open;
mod settings;

use crate::protocol::{
    INTERNAL,
    messages::*,
    wire::{Message, Uuid},
};
use copy::Part;
use link::{Link, wrong};
use settings::Set;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering::*},
        mpsc::{self, Sender},
    },
    thread,
    time::{Duration, Instant},
};

/// The versions it speaks. Kafka has all of them since 2.3.
const METADATA: i16 = 8;
/// Older sources can still be compared by their records, but cannot prove a topic was not recreated.
const WITH_IDS: i16 = 12;

fn origin(cluster: Option<&str>, topic: Uuid) -> Option<Arc<str>> {
    let cluster = cluster.filter(|c| !c.is_empty())?;
    (topic != Uuid::ZERO).then(|| format!("{cluster}:{topic}").into())
}
const OFFSETS: i16 = 5;
const FETCH: i16 = 11;
const FETCH_BY_ID: i16 = 13;
const PRODUCE: i16 = 7;
const CREATE: i16 = 5;
const GROW: i16 = 1;
const DESCRIBE: i16 = 1;
const ALTER: i16 = 0;
/// How often it looks for new topics, new partitions and other settings.
pub const LOOK: Duration = Duration::from_secs(10);
const PAUSE: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(10));

thread_local! {
    /// Only the final check reports progress. A busy background copy cannot hide a stalled check.
    static CHECK: std::cell::OnceCell<mpsc::SyncSender<Option<bool>>> = const { std::cell::OnceCell::new() };
}

/// A complete reply or a finished attempt. One pending notification is enough.
fn progress() {
    CHECK.with(|check| {
        if let Some(to) = check.get() {
            let _ = to.try_send(None);
        }
    });
}

pub struct Following {
    source: String,
    here: String,
    word: String,
    look: Duration,
    /// The round is over: every thread ends, and the next round goes on from what is here.
    again: AtomicBool,
    /// Partitions that cannot be copied.
    left_out: Mutex<HashSet<(String, i32)>>,
    /// Up to where the partitions are here, -1 as long as that was not compared.
    copied: Mutex<HashMap<(String, i32), Arc<AtomicI64>>>,
    /// An end confirmed on one topic must never stand for a replacement with the same name.
    origins: Mutex<HashMap<String, Arc<str>>>,
    groups: Mutex<groups::Groups>,
    /// This server is about to stop.
    last: AtomicBool,
    topics: AtomicUsize,
    records: AtomicU64,
    /// Partitions where the copy has come to a transaction that the source has not decided: the offset, and since when it waits there.
    held: Mutex<BTreeMap<(String, i32), open::Held>>,
    /// Partitions that have not caught up yet, and whether it was said that there are none any more.
    behind: Mutex<HashSet<(String, i32)>>,
    ready: AtomicBool,
    /// When it last said what is wrong.
    told: Mutex<Option<Instant>>,
}

/// What a thread that copies says to the one that gives out the partitions.
enum News {
    /// The partition cannot be read where it was.
    Lost(String, i32, io::Error),
    /// The thread for this address has ended, and all its partitions are free.
    Ended(String, io::Result<()>),
}

/// What the looks have found.
#[derive(Default)]
struct Known {
    metadata: i16,
    by_id: bool,
    /// What was said once and is not said again.
    said: HashSet<String>,
    /// Topics that were brought here with their settings, and when all settings were compared.
    topics: HashSet<String>,
    compared: Option<Instant>,
    /// Never start another copy under a name whose history changed.
    replaced: HashSet<String>,
}

/// `word` is the one in the settings of the server at `here`, `look` how often it asks for new topics and settings.
pub fn start(here: SocketAddr, source: String, word: String, look: Duration) -> io::Result<Arc<Following>> {
    let ip = match here.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::from([127, 0, 0, 1]),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::from([0, 0, 0, 0, 0, 0, 0, 1]),
        ip => ip,
    };
    println!("Following {source}: copying all its topics. Until --follow is gone, clients can only read here");
    let f = Arc::new(Following {
        source,
        here: SocketAddr::new(ip, here.port()).to_string(),
        word,
        look,
        again: AtomicBool::new(false),
        left_out: Default::default(),
        copied: Default::default(),
        origins: Default::default(),
        groups: Default::default(),
        last: AtomicBool::new(false),
        topics: AtomicUsize::new(0),
        records: AtomicU64::new(0),
        held: Default::default(),
        behind: Default::default(),
        ready: AtomicBool::new(false),
        told: Default::default(),
    });
    let (copy, groups) = (f.clone(), f.clone());
    thread::Builder::new().name("follow".into()).spawn(move || copy.go_on())?;
    thread::Builder::new().name("follow-groups".into()).spawn(move || groups.bring_groups())?;
    Ok(f)
}

impl Following {
    fn go_on(&self) {
        let (mut pause, mut known) = (PAUSE.0, Known::default());
        loop {
            let before = self.records.load(Relaxed);
            let result = self.round(&mut known);
            if self.records.load(Relaxed) != before {
                pause = PAUSE.0;
            }
            if let Err(e) = result {
                self.tell(&e);
            }
            thread::sleep(pause);
            pause = (pause * 2).min(PAUSE.1);
        }
    }

    /// Says what is wrong, at most once a minute.
    fn tell(&self, e: &io::Error) {
        let mut told = self.told.lock().unwrap();
        if told.is_none_or(|t| t.elapsed() > 6 * PAUSE.1) {
            println!("Following {}: {e}. It tries again until it works", self.source);
            *told = Some(Instant::now());
        }
    }

    /// Copies as long as the source answers: gives every partition to the thread of the server that leads it, and looks again and again
    /// whether something is new.
    fn round(&self, known: &mut Known) -> io::Result<()> {
        let (mut there, mut here, mut buf) =
            (Link::new(&self.source)?, Link::home(&self.here, &self.word)?, Vec::new());
        there.say(&ApiVersionsRequest::default(), 0)?;
        let r: ApiVersionsResponse<'_> = there.hear(&mut buf, 0)?;
        let speaks =
            |key, v| r.api_keys.iter().any(|k| k.api_key == key && (k.min_version..=k.max_version).contains(&v));
        known.metadata = if speaks(MetadataRequest::KEY, WITH_IDS) { WITH_IDS } else { METADATA };
        known.by_id = speaks(FetchRequest::KEY, FETCH_BY_ID);
        let needs = [
            (MetadataRequest::KEY, METADATA),
            (ListOffsetsRequest::KEY, OFFSETS),
            (FetchRequest::KEY, FETCH),
            (DescribeConfigsRequest::KEY, DESCRIBE),
        ];
        if !needs.iter().all(|k| speaks(k.0, k.1)) {
            return Err(wrong("it is older than Kafka 2.3, and only later ones can be followed"));
        }
        /// However the round ends, its threads end too.
        struct End<'a>(&'a AtomicBool);
        impl Drop for End<'_> {
            fn drop(&mut self) {
                self.0.store(true, Relaxed);
            }
        }
        self.again.store(false, Relaxed);
        known.compared = None;
        self.held.lock().unwrap().clear();
        let mut taken: HashMap<(String, i32), String> = HashMap::new();
        let mut threads: HashMap<String, Sender<Vec<Part>>> = HashMap::new();
        let (news, heard) = mpsc::channel();
        let mut pause = PAUSE.0;
        thread::scope(|s| {
            let _end = End(&self.again);
            loop {
                let (free, missing) = self.look(&mut there, &mut here, known, &taken)?;
                for (address, parts) in free {
                    taken.extend(parts.iter().map(|p| ((p.topic.clone(), p.index), address.clone())));
                    let to = threads.entry(address.clone()).or_insert_with(|| {
                        let ((to, inbox), news) = (mpsc::channel(), news.clone());
                        s.spawn(move || {
                            let run = std::panic::AssertUnwindSafe(|| copy::run(self, &address, inbox, &news));
                            let result = std::panic::catch_unwind(run);
                            let result = result.unwrap_or_else(|_| Err(wrong("a thread has failed")));
                            news.send(News::Ended(address, result)).ok();
                        });
                        to
                    });
                    to.send(parts).ok();
                }
                let regular = Instant::now() + self.look;
                let mut next = if missing { regular.min(Instant::now() + pause) } else { regular };
                while let Ok(news) = heard.recv_timeout(next.saturating_duration_since(Instant::now())) {
                    let result = match news {
                        News::Lost(topic, index, e) => {
                            taken.remove(&(topic, index));
                            Err(e)
                        }
                        News::Ended(address, result) => {
                            threads.remove(&address);
                            taken.retain(|_, a| *a != address);
                            result
                        }
                    };
                    result.unwrap_or_else(|e| self.tell(&e));
                    next = next.min(Instant::now() + pause);
                }
                pause = if next == regular { PAUSE.0 } else { (pause * 2).min(PAUSE.1) };
                if let Some(text) = self.what_hangs() {
                    println!("Following {}: {text}", self.source);
                }
            }
        })
    }

    /// Asks which topics the source has. New ones, new partitions and other settings are brought here. Returns the partitions that nobody
    /// copies yet, by who leads them, and whether there are others that nobody can read now.
    fn look(
        &self,
        there: &mut Link,
        here: &mut Link,
        known: &mut Known,
        taken: &HashMap<(String, i32), String>,
    ) -> io::Result<(BTreeMap<String, Vec<Part>>, bool)> {
        let all = MetadataRequest { topics: None, ..Default::default() };
        let (mut buf, mut other) = (Vec::new(), Vec::new());
        there.say(&all, known.metadata)?;
        let r: MetadataResponse<'_> = there.hear(&mut buf, known.metadata)?;
        here.say(&all, METADATA)?;
        let mine: MetadataResponse<'_> = here.hear(&mut other, METADATA)?;
        let mine: HashMap<_, _> = mine.topics.iter().filter_map(|t| Some((t.name?, t.partitions.len()))).collect();

        let mut missing = false;
        let mut topics = Vec::new();
        let mut changed = false;
        for t in &r.topics {
            let Some(name) = t.name.filter(|n| !INTERNAL.contains(n)) else { continue };
            if known.replaced.contains(name) {
                continue;
            }
            if t.error_code != 0 || t.partitions.is_empty() {
                missing = true;
                continue;
            }
            let source = origin(r.cluster_id, t.topic_id);
            let mut origins = self.origins.lock().unwrap();
            if let Some(previous) = origins.get(name) {
                if Some(previous) != source.as_ref() {
                    known.replaced.insert(name.into());
                    changed = true;
                    println!("Following {}: topic {name} is left out because its source changed", self.source);
                    continue;
                }
            } else if let Some(id) = &source {
                origins.insert(name.into(), id.clone());
            }
            topics.push((name, t, source));
        }
        if changed {
            // End all in-flight fetches once. In later rounds the other topics can go on as usual.
            let replaced = |key: &(String, i32)| known.replaced.contains(&key.0);
            self.behind.lock().unwrap().retain(|key| !replaced(key));
            let copied = self.copied.lock().unwrap();
            self.left_out.lock().unwrap().extend(copied.keys().filter(|key| replaced(key)).cloned());
            return Err(wrong("restarting the copy of the remaining topics"));
        }
        let every = known.compared.is_none_or(|t| t.elapsed() >= self.look);
        let ask: Vec<&str> = topics.iter().map(|t| t.0).filter(|n| every || !known.topics.contains(*n)).collect();
        let mut should = settings::read(there, &ask, true)?;
        let ask: Vec<&str> = ask.into_iter().filter(|n| mine.contains_key(n)).collect();
        let is = settings::read(here, &ask, false)?;
        if every {
            known.compared = Some(Instant::now());
        }

        let (mut free, mut good) = (BTreeMap::<String, Vec<Part>>::new(), 0);
        for (name, t, source) in topics {
            let old = known.topics.contains(name);
            let set = match should.remove(name) {
                Some(Ok(set)) => Some(self.fit(&mut known.said, name, set)),
                _ if old => None,
                // It was deleted while it was asked for.
                None | Some(Err(3)) => {
                    missing = true;
                    continue;
                }
                Some(Err(e)) => {
                    self.once(&mut known.said, name, || {
                        format!("topic {name} waits: its settings cannot be read (error {e})")
                    });
                    continue;
                }
            };
            if let Err(why) =
                self.bring(here, name, t.partitions.len(), mine.get(name).copied(), old, set, is.get(name))?
            {
                self.once(&mut known.said, name, || format!("topic {name} is left out: {why}"));
                continue;
            }
            if !old {
                known.topics.insert(name.into());
            }
            good += 1;
            for p in &t.partitions {
                let key = (name.to_string(), p.partition_index);
                if taken.contains_key(&key) || self.left_out.lock().unwrap().contains(&key) {
                    continue;
                }
                match leader(&r, p.leader_id) {
                    Some(address) => {
                        let copied = self
                            .copied
                            .lock()
                            .unwrap()
                            .entry(key.clone())
                            .or_insert_with(|| Arc::new(AtomicI64::new(-1)))
                            .clone();
                        let mut part = Part::new(name.into(), p.partition_index, copied);
                        part.source = source.clone();
                        if known.by_id {
                            part.id = t.topic_id;
                        }
                        free.entry(address).or_default().push(part);
                    }
                    None => missing = true,
                }
                self.behind.lock().unwrap().insert(key);
            }
        }
        self.topics.store(good, Relaxed);
        Ok((free, missing))
    }

    /// Makes a topic here what it is there, before anything is copied into it. Says why, if that is not possible.
    #[allow(clippy::too_many_arguments)]
    fn bring(
        &self,
        here: &mut Link,
        name: &str,
        count: usize,
        mine: Option<usize>,
        old: bool,
        should: Option<Set>,
        is: Option<&Result<Set, i16>>,
    ) -> io::Result<Result<(), String>> {
        let Some(mine) = mine else {
            if old {
                return Ok(Err("it was deleted here".into()));
            }
            let e = create(here, name, count as i32, &should.unwrap_or_default())?;
            return Ok(if e == 0 { Ok(()) } else { Err(format!("it cannot be created here (error {e})")) });
        };
        if mine > count {
            return Ok(Err(format!("it has {mine} partitions here and {count} there")));
        }
        if let (Some(should), Some(Ok(is))) = (&should, is) {
            let e = settings::change(here, name, is, should)?;
            if e != 0 {
                return Ok(Err(format!("its settings cannot be changed here (error {e})")));
            }
        }
        let e = if mine < count { grow(here, name, count as i32)? } else { 0 };
        Ok(if e == 0 { Ok(()) } else { Err(format!("it cannot get {count} partitions here (error {e})")) })
    }

    /// What of these settings can be set here.
    fn fit(&self, said: &mut HashSet<String>, topic: &str, set: Set) -> Set {
        let (fit, wrong) = settings::fit(set);
        for (name, why) in wrong {
            self.once(said, &format!("setting {name}"), || format!("a setting of topic {topic} is left out: {why}"));
        }
        fit
    }

    fn once(&self, said: &mut HashSet<String>, about: &str, text: impl FnOnce() -> String) {
        if said.insert(about.to_string()) {
            println!("Following {}: {}", self.source, text());
        }
    }

    fn caught_up(&self, p: &Part) {
        let mut behind = self.behind.lock().unwrap();
        if behind.remove(&(p.topic.clone(), p.index)) && behind.is_empty() && !self.ready.swap(true, Relaxed) {
            let out = self.left_out.lock().unwrap().len();
            let left = if out > 0 { format!(", {out} partitions are left out") } else { String::new() };
            let (topics, records) = (self.topics.load(Relaxed), self.records.load(Relaxed));
            println!(
                "Following {}: caught up with {topics} topics, {records} records copied{left}. New ones follow as they come",
                self.source
            );
        }
    }

    /// Only for the program that exits immediately afterwards. A silent source, or one that sends a reply a byte at a time, must not keep it alive.
    /// A large copy may take many requests to check. Give it time as long as complete replies arrive.
    pub fn finish_on_exit(self: &Arc<Self>, patience: Duration) -> bool {
        let (send, answers) = mpsc::sync_channel(1);
        let copy = self.clone();
        thread::spawn(move || {
            CHECK.with(|check| check.set(send.clone()).unwrap());
            let _ = send.send(Some(copy.finish(patience)));
        });
        loop {
            match answers.recv_timeout(patience) {
                Ok(Some(done)) => return done,
                Ok(None) => continue,
                Err(_) => {
                    println!(
                        "Following {}: nobody can say whether all records are here. The final check stalled. Start with --follow again before switching.",
                        self.source
                    );
                    return false;
                }
            }
        }
    }

    /// Before this server stops: waits so long for what is still on its way, first the records and then the positions of the groups. Says what the
    /// source had at the end and this server does not. Whether everything is here.
    pub fn finish(&self, patience: Duration) -> bool {
        let until = Instant::now() + patience;
        while !matches!(self.missing(), Ok((0, ..))) && Instant::now() < until {
            progress();
            thread::sleep(groups::SOON);
        }
        let positions = self.last_look(until.saturating_duration_since(Instant::now()).max(PAUSE.0));
        let missing = self.missing();
        match &missing {
            Ok((0, ..)) => println!("Following {}: all records are here", self.source),
            Ok((records, parts, one)) => println!(
                "Following {}: records missing here: {records} ({parts}, for example {one}). Before programs write here, start it with --follow again",
                self.source
            ),
            Err(e) => println!("Following {}: nobody can say whether all records are here, {e}", self.source),
        }
        if matches!(missing, Ok((1.., ..)))
            && let Some(why) = self.what_is_open()
        {
            println!("Following {}: {why}", self.source);
        }
        positions && matches!(missing, Ok((0, ..)))
    }

    /// How many records of the source are not here, in how many of its partitions, and the name of one of these.
    fn missing(&self) -> io::Result<(u64, String, String)> {
        let (mut there, mut buf) = (Link::new(&self.source)?, Vec::new());
        let version = if self.origins.lock().unwrap().is_empty() { METADATA } else { WITH_IDS };
        there.say(&MetadataRequest { topics: None, ..Default::default() }, version)?;
        let r: MetadataResponse<'_> = there.hear(&mut buf, version)?;
        let mut all: BTreeMap<String, Vec<Part>> = BTreeMap::new();
        let mut seen = HashSet::new();
        for t in &r.topics {
            let name = t.name.ok_or_else(|| wrong("the source returned an unnamed topic"))?;
            if INTERNAL.contains(&name) {
                continue;
            }
            if t.error_code != 0 || t.partitions.is_empty() {
                return Err(wrong(format!(
                    "the source did not confirm the partitions of {name} (error {})",
                    t.error_code
                )));
            }
            let source = origin(r.cluster_id, t.topic_id);
            if self.origins.lock().unwrap().get(name).is_some_and(|id| Some(id) != source.as_ref()) {
                return Err(wrong(format!("the source of {name} has changed")));
            }
            for p in &t.partitions {
                if p.error_code != 0
                    || p.partition_index as usize >= t.partitions.len()
                    || !seen.insert((name, p.partition_index))
                {
                    return Err(wrong(format!("the source did not confirm {name} partition {}", p.partition_index)));
                }
                let address = leader(&r, p.leader_id);
                let address =
                    address.ok_or_else(|| wrong(format!("{name} partition {} has no leader", p.partition_index)))?;
                let key = (name.to_string(), p.partition_index);
                // Nothing of it is here as long as nobody has begun with it.
                let copied = self.copied.lock().unwrap().get(&key).cloned().unwrap_or(Arc::new(AtomicI64::new(-1)));
                let mut part = Part::new(key.0, key.1, copied);
                part.source = source.clone();
                all.entry(address).or_default().push(part);
            }
        }
        // A topic may also disappear from a listing entirely when the right to describe it is lost.
        if let Some((name, i)) =
            self.copied.lock().unwrap().keys().find(|(name, i)| !seen.contains(&(name.as_str(), *i)))
        {
            return Err(wrong(format!(
                "the source does not list {name} partition {i} any more. If it was deleted there, start this server with --follow again"
            )));
        }
        let mut here = Link::home(&self.here, &self.word)?;
        let (mut count, mut records, mut one) = (0, 0, String::new());
        for (address, parts) in &all {
            let (mut link, parts) = (Link::new(address)?, parts.iter().collect::<Vec<_>>());
            // With the records of transactions that are not decided yet: whoever switches now would lose them.
            let [begin, end] = [-2, -1].map(|time| copy::offsets(&mut link, &parts, time, 0));
            // ListOffsets uses names. A replacement can have the same beginning and end.
            copy::verify(&mut link, parts.iter().copied())?;
            // The end alone does not show a deletion between the last fetch and the switch. Old records can be gone here before they are gone there: a
            // Kafka keeps them until a whole segment is old.
            let [from, mine] = [-2, -1].map(|time| copy::offsets(&mut here, &parts, time, 0));
            let local = from?.into_iter().map(Result::ok).zip(mine?.into_iter().map(Result::ok));
            for (((p, begin), end), (from, mine)) in parts.iter().zip(begin?).zip(end?).zip(local) {
                let name = || format!("{} partition {}", p.topic, p.index);
                let (Ok(begin), Ok(end)) = (begin, end) else {
                    return Err(wrong(format!("{} cannot be read", name())));
                };
                let copied = p.copied();
                let left = end - copied.max(begin);
                if left > 0 {
                    (count, records) = (count + 1, records + left as u64);
                    one = if one.is_empty() { name() } else { one };
                } else if copied != end || from.is_none_or(|from| from < begin) || mine != Some(end) {
                    return Err(wrong(format!(
                        "{} has not confirmed the source offsets {begin} to {end} here",
                        name()
                    )));
                }
            }
        }
        // A busy source may have sent more records just before the switch, without an idle fetch in between.
        if records == 0 && self.last.load(Relaxed) {
            for parts in all.values_mut() {
                copy::save(&mut here, &self.word, parts)?;
            }
        }
        let number: usize = all.values().map(|p| p.len()).sum();
        Ok((records, format!("in {count} of {number} partitions"), one))
    }

    fn leave_out(&self, p: &Part, why: &str) {
        println!("Topic {} partition {} is not copied any further: {why}", p.topic, p.index);
        self.left_out.lock().unwrap().insert((p.topic.clone(), p.index));
    }
}

/// The address of the server that leads a partition.
fn leader(r: &MetadataResponse<'_>, id: i32) -> Option<String> {
    r.brokers.iter().find(|b| b.node_id == id).and_then(address)
}

fn address(b: &metadata_response::MetadataResponseBroker<'_>) -> Option<String> {
    (0..=65535).contains(&b.port).then_some(())?;
    Some(if b.host.contains(':') { format!("[{}]:{}", b.host, b.port) } else { format!("{}:{}", b.host, b.port) })
}

fn create(here: &mut Link, name: &str, num_partitions: i32, set: &Set) -> io::Result<i16> {
    use create_topics_request::*;
    let configs = set.iter().map(|(name, value)| CreatableTopicConfig { name, value: Some(value) }).collect();
    let topic = CreatableTopic { name, num_partitions, replication_factor: 1, configs, ..Default::default() };
    here.say(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 30_000, ..Default::default() }, CREATE)?;
    let mut buf = Vec::new();
    let r: CreateTopicsResponse<'_> = here.hear(&mut buf, CREATE)?;
    Ok(r.topics.first().map_or(-1, |t| t.error_code))
}

fn grow(here: &mut Link, name: &str, count: i32) -> io::Result<i16> {
    use create_partitions_request::*;
    let topics = vec![CreatePartitionsTopic { name, count, assignments: None }];
    here.say(&CreatePartitionsRequest { topics, timeout_ms: 30_000, ..Default::default() }, GROW)?;
    let mut buf = Vec::new();
    let r: CreatePartitionsResponse<'_> = here.hear(&mut buf, GROW)?;
    Ok(r.results.first().map_or(-1, |t| t.error_code))
}
