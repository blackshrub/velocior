//! Takes the positions of the groups along. The offsets here are those of the source, so a position is right here as it is, as soon as the
//! records before it are here.
use super::{
    copy::{Part, batch_at},
    link::{Link, wrong},
    *,
};
use offset_fetch_request::OffsetFetchRequestTopic;

/// Kafka has them since 2.5: only then it says that a transaction is about to move a position.
const LIST: i16 = 2;
const POSITIONS: i16 = 7;
const COMMIT: i16 = 7;
/// A transaction that is not decided is about to move this position.
const UNSTABLE: i16 = 88;
/// How often it looks whether the records before a position have come.
pub const SOON: Duration = Duration::from_millis(20);

#[derive(Default)]
pub struct Groups {
    links: HashMap<String, Link>,
    /// By group and partition: what was written here.
    written: HashMap<String, HashMap<(String, i32), Written>>,
    /// Groups that somebody else has moved here.
    alone: HashSet<String>,
    said: HashSet<String>,
    /// A position that the source has not decided at the last look.
    open: Option<String>,
}

struct Written {
    /// The position in the source, and the one here.
    from: i64,
    to: i64,
    /// Up to this end of the copy no record followed. A later one may show that the range without records is longer.
    open: Option<i64>,
}

struct Position {
    part: Part,
    copied: Arc<AtomicI64>,
    from: i64,
    note: String,
}

/// The positions of a group, each as its error if it has one.
type All = Vec<((String, i32), Result<(i64, String), i16>)>;

/// In these partitions, or in all where the group has a position.
fn positions(link: &mut Link, group_id: &str, of: Option<&BTreeMap<String, Vec<i32>>>) -> io::Result<Result<All, i16>> {
    let one = |(name, parts): (_, &Vec<i32>)| OffsetFetchRequestTopic { name, partition_indexes: parts.clone() };
    let topics = of.map(|of| of.iter().map(|(name, parts)| one((name.as_str(), parts))).collect());
    link.say(&OffsetFetchRequest { group_id, topics, require_stable: true, ..Default::default() }, POSITIONS)?;
    let mut buf = Vec::new();
    let r: OffsetFetchResponse<'_> = link.hear(&mut buf, POSITIONS)?;
    if r.error_code != 0 {
        return Ok(Err(r.error_code));
    }
    let all = r.topics.iter().flat_map(|t| t.partitions.iter().map(move |p| (t.name, p)));
    let all = all.filter(|(_, p)| p.error_code != 0 || p.committed_offset >= 0);
    let all = all.map(|(name, p)| {
        let is = (p.committed_offset, p.metadata.unwrap_or("").to_string());
        ((name.to_string(), p.partition_index), if p.error_code == 0 { Ok(is) } else { Err(p.error_code) })
    });
    Ok(Ok(all.collect()))
}

/// All positions of a group. A list of them leaves out one that a transaction is about to set for the first time. `last` asks for each partition by its
/// name too, and there such a position is an error.
fn every(link: &mut Link, group: &str, last: Option<&BTreeMap<String, Vec<i32>>>) -> io::Result<Result<All, i16>> {
    let mut all = match positions(link, group, None)? {
        Ok(all) => all,
        e => return Ok(e),
    };
    if last.is_some() {
        let named = match positions(link, group, last)? {
            Ok(named) => named,
            e => return Ok(e),
        };
        let newer: HashSet<_> = named.iter().map(|(key, _)| key).collect();
        all.retain(|(key, _)| !newer.contains(key));
        all.extend(named);
    }
    Ok(Ok(all))
}

/// The groups that a server knows, with the type of their protocol. It is empty as long as a group has never had a member.
fn list(link: &mut Link) -> io::Result<Result<HashMap<String, String>, i16>> {
    link.say(&ListGroupsRequest::default(), LIST)?;
    let mut buf = Vec::new();
    let r: ListGroupsResponse<'_> = link.hear(&mut buf, LIST)?;
    let all = r.groups.iter().map(|g| (g.group_id.to_string(), g.protocol_type.to_string()));
    Ok(if r.error_code == 0 { Ok(all.collect()) } else { Err(r.error_code) })
}

/// Where a position belongs here: in a range without records that is the end of the range. Whether the copy ends there too.
fn place(here: &mut Link, p: &Part, from: i64, end: i64) -> io::Result<(i64, bool)> {
    let mut at = from;
    while at < end {
        // What is asked for is older than the start.
        let Some(b) = batch_at(here, p, at)? else { return Ok((from, false)) };
        if b.records > 0 {
            return Ok((at, false));
        }
        at = b.base + b.count as i64;
    }
    Ok((at, true))
}

impl Groups {
    /// Brings every position here whose records are here until then. Whether none is missing.
    pub fn look(&mut self, f: &Following, until: Instant, last: bool) -> io::Result<bool> {
        let mut here = Link::home(&f.here, &f.word)?;
        let mine = list(&mut here)?.map_err(|e| wrong(format!("the groups here cannot be listed (error {e})")))?;
        self.written.retain(|g, _| mine.contains_key(g));
        self.alone.retain(|g| mine.contains_key(g));
        // It stays open like the others: this is asked again and again.
        let mut there = match self.links.remove("") {
            Some(link) => link,
            None => Link::new(&f.source)?,
        };
        there.say(&ApiVersionsRequest::default(), 0)?;
        let mut buf = Vec::new();
        let r: ApiVersionsResponse<'_> = there.hear(&mut buf, 0)?;
        if !r.api_keys.iter().any(|k| k.api_key == OffsetFetchRequest::KEY && k.max_version >= POSITIONS) {
            return Err(wrong("the positions of its groups can only be read since Kafka 2.5"));
        }
        let lists = r
            .api_keys
            .iter()
            .any(|k| k.api_key == ListConfigResourcesRequest::KEY && (k.min_version..=k.max_version).contains(&1));
        there.say(&MetadataRequest { topics: Some(vec![]), ..Default::default() }, METADATA)?;
        let r: MetadataResponse<'_> = there.hear(&mut buf, METADATA)?;
        let source = if lists {
            Some(r.cluster_id.filter(|id| !id.is_empty()).ok_or_else(|| wrong("no cluster id for group settings"))?)
        } else {
            None
        };
        let configured = settings::groups(&mut there, &mut here, source);
        self.links.insert(String::new(), there);

        let (mut complete, mut waiting) = (true, HashMap::new());
        let copied = last.then(|| f.all_copied());
        self.open = None;
        // Each server knows only the groups that it looks after.
        for b in &r.brokers {
            let host = if b.host.contains(':') { format!("[{}]", b.host) } else { b.host.to_string() };
            let address = format!("{host}:{}", b.port);
            let link = match self.links.remove(&address) {
                Some(link) => link,
                None => Link::new(&address)?,
            };
            let link = self.links.entry(address).or_insert(link);
            let Ok(groups) = list(link)? else {
                complete = false;
                continue;
            };
            for (group, kind) in groups {
                let why = if kind == "share" {
                    "share groups have no positions that can be copied"
                } else if mine.get(&group).is_some_and(|kind| !kind.is_empty()) {
                    "it has members here, or had some. Once it is deleted here, its positions are copied again"
                } else if self.alone.contains(&group) {
                    "somebody else has moved it here. Once it is deleted here, its positions are copied again"
                } else {
                    match every(link, &group, copied.as_ref())? {
                        Ok(all) => {
                            let (list, sure, open) = f.known(all);
                            complete &= sure;
                            if let Some((topic, partition)) = open {
                                self.open = Some(format!(
                                    "a transaction that is still open there moves group {} in topic {topic} partition {partition}. See it with \
                                     kafka-transactions.sh --bootstrap-server {} list",
                                    open::shown(&group),
                                    f.source
                                ));
                            }
                            waiting.insert(group, list);
                            continue;
                        }
                        Err(30) => "reading its positions is not allowed",
                        Err(_) => {
                            complete = false;
                            continue;
                        }
                    }
                };
                f.once(&mut self.said, &format!("{group} {why}"), || format!("group {group} is left alone: {why}"));
            }
        }
        loop {
            for (group, list) in &mut waiting {
                let ready = list.extract_if(.., |p| p.copied.load(Acquire) >= p.from).collect();
                self.write(&mut here, group, ready)?;
            }
            waiting.retain(|_, list| !list.is_empty());
            if waiting.is_empty() || Instant::now() >= until || !last && f.last.load(Relaxed) {
                configured?;
                return Ok(complete && waiting.is_empty());
            }
            thread::sleep(SOON);
        }
    }

    /// Writes positions here, if they are not here yet and nobody else reads with this group here.
    fn write(&mut self, here: &mut Link, group: &str, list: Vec<Position>) -> io::Result<()> {
        use offset_commit_request::*;
        let old = self.written.get(group);
        let mut new = Vec::new();
        for p in list {
            let end = p.copied.load(Acquire);
            let key = (p.part.topic.clone(), p.part.index);
            let was = old.and_then(|o| o.get(&key)).filter(|w| w.from == p.from);
            if was.is_some_and(|w| w.open.is_none_or(|e| e == end)) {
                continue;
            }
            let (to, open) = place(here, &p.part, p.from, end)?;
            let same = was.is_some_and(|w| w.to == to);
            new.push((key, Written { from: p.from, to, open: open.then_some(end) }, p.note, same));
        }
        if new.iter().any(|n| !n.3) {
            if let Some(old) = old {
                let is: HashMap<_, _> = positions(here, group, None)?.unwrap_or_default().into_iter().collect();
                if old.iter().any(|(key, w)| matches!(is.get(key), Some(Ok(p)) if p.0 != w.to)) {
                    self.alone.insert(group.into());
                    return Ok(());
                }
            }
            let one = |(key, w, note, _): &'_ (_, Written, String, _)| -> (String, i32, i64, String) {
                let (topic, index): &(String, i32) = key;
                (topic.clone(), *index, w.to, note.clone())
            };
            let all: Vec<_> = new.iter().filter(|n| !n.3).map(one).collect();
            let topics = all.chunk_by(|a, b| a.0 == b.0).map(|t| OffsetCommitRequestTopic {
                name: &t[0].0,
                partitions: t
                    .iter()
                    .map(|p| OffsetCommitRequestPartition {
                        partition_index: p.1,
                        committed_offset: p.2,
                        // The epochs of the source mean nothing here: a client would wait for one that never comes.
                        committed_leader_epoch: -1,
                        committed_metadata: Some(&p.3),
                    })
                    .collect(),
                ..Default::default()
            });
            let r = OffsetCommitRequest {
                group_id: group,
                generation_id_or_member_epoch: -1,
                topics: topics.collect(),
                ..Default::default()
            };
            here.say(&r, COMMIT)?;
            let mut buf = Vec::new();
            let r: OffsetCommitResponse<'_> = here.hear(&mut buf, COMMIT)?;
            match r.topics.iter().flat_map(|t| &t.partitions).map(|p| p.error_code).find(|e| !matches!(e, 0 | 3)) {
                None => {}
                // Somebody has joined just now. The next look says so.
                Some(22 | 25 | 27) => return Ok(()),
                Some(e) => return Err(wrong(format!("the positions of group {group} cannot be stored (error {e})"))),
            }
        }
        if !new.is_empty() {
            let written = self.written.entry(group.into()).or_default();
            written.extend(new.into_iter().map(|(key, w, ..)| (key, w)));
        }
        Ok(())
    }
}

impl Following {
    fn all_copied(&self) -> BTreeMap<String, Vec<i32>> {
        let mut all: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for (topic, partition) in self.copied.lock().unwrap().keys() {
            all.entry(topic.clone()).or_default().push(*partition);
        }
        all
    }

    /// The positions in partitions that are copied, whether all of them are certain, and one that a transaction is about to move.
    fn known(&self, all: All) -> (Vec<Position>, bool, Option<(String, i32)>) {
        let (copied, out, mut sure) = (self.copied.lock().unwrap(), self.left_out.lock().unwrap(), true);
        let mut open = None;
        let mut list = Vec::new();
        for (key, is) in all {
            if out.contains(&key) || INTERNAL.contains(&&key.0[..]) {
                continue;
            }
            let Some(copied) = copied.get(&key).cloned() else {
                sure = false;
                continue;
            };
            match is {
                Ok((from, note)) if from >= 0 => {
                    let part = Part::new(key.0, key.1, copied.clone());
                    list.push(Position { part, copied, from, note });
                }
                Ok(_) => {}
                Err(e) => {
                    sure = false;
                    open = open.or((e == UNSTABLE).then_some(key));
                }
            }
        }
        list.sort_by(|a, b| (&a.part.topic, a.part.index).cmp(&(&b.part.topic, b.part.index)));
        (list, sure, open)
    }

    pub(super) fn bring_groups(&self) {
        let mut pause = PAUSE.0;
        while !self.last.load(Relaxed) {
            let next = Instant::now() + self.look;
            let mut groups = self.groups.lock().unwrap();
            let result = groups.look(self, next, false);
            if result.is_err() {
                groups.links.clear();
            }
            drop(groups);
            let good = matches!(result, Ok(true));
            result.map_or_else(|e| self.tell(&e), |_| ());
            thread::sleep(if good { next.saturating_duration_since(Instant::now()) } else { pause });
            pause = if good { PAUSE.0 } else { (pause * 2).min(PAUSE.1) };
        }
    }

    /// Brings the positions here that have changed since the last look, before this server stops. Whether all of them are here.
    pub fn last_look(&self, patience: Duration) -> bool {
        let until = Instant::now() + patience;
        self.last.store(true, Relaxed);
        let (mut result, mut open) = (Err(wrong("there was no time for it")), None);
        while Instant::now() < until && !matches!(result, Ok(true)) {
            if let Ok(mut groups) = self.groups.try_lock() {
                result = groups.look(self, until, true);
                open = groups.open.take();
                if result.is_err() {
                    groups.links.clear();
                }
            }
            thread::sleep(SOON);
        }
        let all = matches!(result, Ok(true));
        let why = result.err().map(|e| e.to_string()).or(open).unwrap_or("a transaction or records are missing".into());
        let what = if all { "are here".into() } else { format!("may be older here than there: {why}") };
        println!("Following {}: it ends, and the group positions and settings {what}", self.source);
        all
    }
}
