//! Groups of consumers that join, share the partitions, store how far they are, leave, fall silent, and start again.
//!
//! They check what a group promises: nobody reads what belongs to somebody else, whoever was replaced cannot store an offset any more, and an
//! offset that was stored is found again. A member that does its part is never thrown out, and a crash of the server alone changes nothing.
use crate::{
    clients::{Clients, UNKNOWN, read, version},
    world::World,
};
use std::collections::{BTreeMap, BTreeSet};
use velocior::protocol::{
    error::Error,
    messages::*,
    wire::{Reader, Uuid, Writer},
};

/// An offset may be forgotten after seven days without use.
const FORGET: i64 = 7 * 86_400_000;
const GROUPS: u64 = 3;

#[derive(Debug, Clone, Copy, PartialEq)]
enum State {
    Out,
    Joining,
    Syncing,
    Stable,
}

struct Member {
    number: u64,
    group: u64,
    /// The name it keeps when its program starts again.
    instance: Option<String>,
    id: String,
    generation: i32,
    round: u64,
    state: State,
    /// Its request to join or to learn its part, as long as it waits.
    waits: Option<u64>,
    topics: Vec<String>,
    session: i32,
    rebalance: i32,
    /// When it sent the last request that the server accepted.
    seen: i64,
    /// Since when the server cannot have forgotten it.
    kept: Option<u64>,
    /// The server may not know it any more, for a good reason.
    doubt: bool,
    /// Another one with the same name wanted to take its place.
    replaced: bool,
    /// It has asked once more to join, on a new connection. The older question may still be on its way, and then it takes its own place.
    twice: bool,
    /// Its requests to join since it last knew what to read, without those on connections of which the server knows that they broke. The time to ask
    /// for its part begins with the first answer to one of them, also if nobody heard that one.
    joins: Vec<u64>,
    /// Those that it gave up. The server may get to one of them after the one that was heard, and then the next generation begins without its knowing.
    old: Vec<u64>,
    /// What it reads.
    part: Vec<(String, i32)>,
}

/// When a member asked for something, and in which round it was then.
#[derive(Clone, Copy)]
struct When {
    sent: i64,
    round: u64,
}

/// One generation of a group.
struct Round {
    number: u64,
    group: u64,
    generation: i32,
    /// Everybody who was in it. An id is given out only once, so rounds with somebody in common belong to the same life of the group.
    ids: BTreeSet<String>,
    life: u64,
    /// Who gets what, by name or id. There may be several if the leader had to ask again, and only one of them can come true.
    plans: Vec<BTreeMap<String, Vec<u8>>>,
    /// After which start of the server somebody heard last that this generation has begun.
    begun: u64,
    /// When the server first told somebody of it, since its last start.
    since: i64,
    /// Somebody got a part, so it is certain.
    fact: Option<u64>,
}

/// An offset that was sent to be stored, or its deletion.
struct Stored {
    serial: u64,
    offset: i64,
    note: String,
    time: i64,
    /// What was known when it was sent, and how often the server had started.
    facts: u64,
    life: u64,
    fact: Option<u64>,
}

impl Stored {
    fn new(serial: u64, offset: i64, note: String) -> Stored {
        Stored { serial, offset, note, time: 0, facts: 0, life: 0, fact: None }
    }

    /// Whether this is certain, if everything up to a fact is.
    fn is_sure(&self, sure: u64) -> bool {
        self.fact.is_some_and(|f| f <= sure)
    }

    /// Whether another one has taken its place for certain. Of two that were on their way at the same time either can be the last one.
    fn replaced(&self, all: &[Stored], sure: u64) -> bool {
        let before = |s: &Stored| self.fact.is_some_and(|f| f <= s.facts) || self.life < s.life;
        all.iter().any(|s| s.serial != self.serial && s.is_sure(sure) && before(s))
    }
}

type Place = (u64, Uuid, i32);

/// What an offset may be at the moment when somebody asks for it.
type Values = BTreeMap<(Uuid, i32), Vec<(i64, String)>>;

enum Asked {
    Join(u64),
    Sync(u64, i64),
    Heartbeat(u64, When),
    /// The third says whether it has to be refused.
    Commit(Option<(u64, When)>, bool, Vec<(Place, u64)>),
    Leave,
    Offsets(u64, Values),
    Delete(Vec<(Place, u64)>),
}

pub struct Groups {
    members: Vec<Member>,
    rounds: Vec<Round>,
    offsets: BTreeMap<Place, Vec<Stored>>,
    asked: BTreeMap<u64, (i16, Asked)>,
    /// Members that are gone without a word, and until when the server waits for them.
    ghosts: Vec<(u64, i64)>,
    /// Groups in which nothing was going on when the server ended.
    calm: Vec<u64>,
    /// The last fact that has to be there after a crash, and whether that was the last one of all, until it is checked.
    lost: Option<(u64, bool)>,
    /// Groups for which somebody asked to delete everything.
    deleted: BTreeSet<u64>,
    /// Offsets that are gone, and that may only be if the records at them are too.
    suspects: Vec<(Place, i64)>,
    /// Commits that named a topic and not its id: group, topic, partition, offset and note.
    by_name: BTreeSet<(u64, String, i32, i64, String)>,
    count: u64,
    pub commits: u64,
}

fn name(group: u64) -> String {
    format!("group-{group}")
}

/// How a member appears in a plan: with its own name if it has one, because then the next one with that name takes over its part.
fn key(id: &str) -> String {
    let name = id.starts_with("name-").then(|| id.rsplitn(6, '-').last().unwrap());
    name.unwrap_or(id).into()
}

fn subscription(topics: &[String]) -> Vec<u8> {
    let mut w = Writer::default();
    w.i16(0);
    w.list(Some(topics), false, |w, t| w.str(t, false));
    w.maybe_bytes(None, false);
    w.buf
}

fn subscribed(bytes: &[u8]) -> Vec<String> {
    let mut r = Reader::new(bytes);
    r.i16().unwrap();
    r.list(false, |r| r.str(false).map(String::from)).unwrap()
}

fn encode(part: &[(String, i32)]) -> Vec<u8> {
    let mut w = Writer::default();
    w.list(Some(part), false, |w, p| {
        w.str(&p.0, false);
        w.i32(p.1);
    });
    w.buf
}

fn decode(bytes: &[u8]) -> Vec<(String, i32)> {
    if bytes.is_empty() {
        return Vec::new();
    }
    Reader::new(bytes).list(false, |r| Ok((r.str(false)?.into(), r.i32()?))).unwrap()
}

impl Member {
    /// Whether the server has a reason not to know it any more.
    fn excused(&self, now: i64) -> bool {
        self.doubt || self.replaced || self.kept.is_none() || now - self.seen >= self.session.min(self.rebalance) as i64
    }
}

impl Groups {
    pub fn new() -> Groups {
        Groups {
            members: Vec::new(),
            rounds: Vec::new(),
            offsets: BTreeMap::new(),
            asked: BTreeMap::new(),
            ghosts: Vec::new(),
            calm: Vec::new(),
            lost: None,
            deleted: BTreeSet::new(),
            suspects: Vec::new(),
            by_name: BTreeSet::new(),
            count: 0,
            commits: 0,
        }
    }

    fn next(&mut self) -> u64 {
        self.count += 1;
        self.count
    }

    pub fn asks(&self, number: u64) -> bool {
        self.asked.contains_key(&number)
    }

    fn at(&self, number: u64) -> Option<usize> {
        self.members.iter().position(|m| m.number == number)
    }

    // ---- Asking.

    /// One of the consumers does something, or somebody from outside does something with a group.
    pub fn act(&mut self, w: &mut World, c: &mut Clients) {
        match w.random.below(100) {
            0..12 if self.members.len() < 12 => self.come(w, c),
            12..14 => self.delete(w, c),
            14..17 => self.commit_from_outside(w, c),
            17..24 => {
                let group = w.random.below(GROUPS);
                self.fetch(w, c, group);
            }
            _ if !self.members.is_empty() => {
                let i = w.random.below(self.members.len() as u64) as usize;
                self.step(w, c, i)
            }
            _ => {}
        }
    }

    /// Somebody new takes part.
    fn come(&mut self, w: &mut World, c: &Clients) {
        let group = w.random.below(GROUPS);
        let topics = self.choose(w, c);
        let instance = (w.random.below(3) == 0).then(|| format!("name-{}", self.next()));
        self.add(w, group, topics, instance);
    }

    fn add(&mut self, w: &mut World, group: u64, topics: Vec<String>, instance: Option<String>) {
        let number = self.next();
        self.members.push(Member {
            number,
            group,
            instance,
            id: String::new(),
            generation: -1,
            round: 0,
            state: State::Out,
            waits: None,
            topics,
            session: 6000 + w.random.below(20_000) as i32,
            rebalance: [500, 5000, 30_000][w.random.below(3) as usize],
            seen: w.now.steady,
            kept: None,
            doubt: false,
            replaced: false,
            twice: false,
            joins: Vec::new(),
            old: Vec::new(),
            part: Vec::new(),
        });
    }

    fn choose(&self, w: &mut World, c: &Clients) -> Vec<String> {
        let all: Vec<&String> = c.topics.values().filter(|t| !t.ending).map(|t| &t.name).collect();
        all.into_iter().filter(|_| w.random.below(2) == 0).cloned().collect()
    }

    /// A member does what comes next for it, or something unusual.
    fn step(&mut self, w: &mut World, c: &mut Clients, i: usize) {
        match self.members[i].state {
            State::Out => self.join(w, i),
            State::Joining | State::Syncing => {
                if w.random.below(50) == 0 {
                    // Its connection breaks, and it has to ask again. The server may have a new member now that nobody knows.
                    let m = &mut self.members[i];
                    let number = m.waits.take().unwrap();
                    m.old.extend((m.state == State::Joining).then_some(number));
                    (m.state, m.twice) = (State::Out, true);
                    self.asked.remove(&number);
                    self.ghosts.push((m.group, w.now.steady + 60_000));
                    trace!("member {} of group {} breaks off request {number}", m.number, m.group);
                    if w.random.below(3) > 0 {
                        m.joins.retain(|n| *n != number);
                        w.break_off(number);
                    }
                }
            }
            State::Stable => match w.random.below(100) {
                0..40 => {
                    self.heartbeat(w, i);
                }
                40..75 => self.commit(w, c, i),
                75..80 => {
                    let topics = self.choose(w, c);
                    self.members[i].topics = topics;
                    self.join(w, i);
                }
                80..84 => self.leave(w, i),
                84..88 => {
                    // Its program is gone. Another one with the same name may take its place.
                    let m = self.members.swap_remove(i);
                    if m.instance.is_some() && w.random.below(4) > 0 {
                        self.add(w, m.group, m.topics, m.instance);
                    } else {
                        self.ghosts.push((m.group, w.now.steady + m.session as i64));
                    }
                }
                88..90 if self.members[i].instance.is_some() => {
                    // Two programs with the same name: the older one has to notice.
                    let m = &self.members[i];
                    let (group, topics, instance) = (m.group, m.topics.clone(), m.instance.clone());
                    self.add(w, group, topics, instance);
                    let new = self.members.len() - 1;
                    self.join(w, new);
                }
                _ => {}
            },
        }
    }

    fn join(&mut self, w: &mut World, i: usize) {
        use join_group_request::*;
        let m = &self.members[i];
        let about = subscription(&m.topics);
        let protocols = ["range", "sticky"].map(|name| JoinGroupRequestProtocol { name, metadata: &about });
        let r = JoinGroupRequest {
            group_id: &name(m.group),
            session_timeout_ms: m.session,
            rebalance_timeout_ms: m.rebalance,
            member_id: &m.id,
            group_instance_id: m.instance.as_deref(),
            protocol_type: "consumer",
            protocols: protocols[..1 + w.random.below(2) as usize].to_vec(),
            ..Default::default()
        };
        let v = version::<JoinGroupRequest>(w, if m.instance.is_some() { 5 } else { 1 });
        let number = w.send(&r, v);
        if let (name @ Some(_), true) = (self.members[i].instance.clone(), self.members[i].id.is_empty()) {
            self.members.iter_mut().filter(|m| m.instance == name).for_each(|m| m.replaced = true);
        }
        let m = &mut self.members[i];
        m.replaced &= !m.id.is_empty();
        let times = (m.session, m.rebalance);
        trace!("member {} of group {} joins as {:?} {times:?}, request {number}", m.number, m.group, m.id);
        (m.state, m.waits) = (State::Joining, Some(number));
        m.joins.push(number);
        self.asked.insert(number, (v, Asked::Join(m.number)));
    }

    /// Asks for the part of a member. The leader says who gets what.
    fn sync(&mut self, w: &mut World, i: usize, plan: &BTreeMap<String, Vec<u8>>) {
        use sync_group_request::*;
        let m = &self.members[i];
        let v = version::<SyncGroupRequest>(w, if m.instance.is_some() { 3 } else { 0 });
        let assignments = plan.iter().map(|(id, part)| SyncGroupRequestAssignment { member_id: id, assignment: part });
        let r = SyncGroupRequest {
            group_id: &name(m.group),
            generation_id: m.generation,
            member_id: &m.id,
            group_instance_id: m.instance.as_deref(),
            assignments: assignments.collect(),
            ..Default::default()
        };
        let number = w.send(&r, v);
        let m = &mut self.members[i];
        trace!("member {} of group {} asks for its part in {}, request {number}", m.number, m.group, m.generation);
        (m.state, m.waits) = (State::Syncing, Some(number));
        self.asked.insert(number, (v, Asked::Sync(m.number, w.now.steady)));
    }

    fn heartbeat(&mut self, w: &mut World, i: usize) -> u64 {
        let m = &self.members[i];
        let r = HeartbeatRequest {
            group_id: &name(m.group),
            generation_id: m.generation,
            member_id: &m.id,
            group_instance_id: m.instance.as_deref(),
        };
        let v = version::<HeartbeatRequest>(w, if m.instance.is_some() { 3 } else { 0 });
        let number = w.send(&r, v);
        self.asked.insert(number, (v, Asked::Heartbeat(m.number, When { sent: w.now.steady, round: m.round })));
        number
    }

    fn leave(&mut self, w: &mut World, i: usize) {
        use leave_group_request::*;
        let m = self.members.swap_remove(i);
        let one = MemberIdentity { member_id: &m.id, group_instance_id: m.instance.as_deref(), ..Default::default() };
        let v = version::<LeaveGroupRequest>(w, if m.instance.is_some() { 3 } else { 0 });
        let r = LeaveGroupRequest { group_id: &name(m.group), member_id: &m.id, members: vec![one] };
        let number = w.send(&r, v);
        self.asked.insert(number, (v, Asked::Leave));
        // It may never have arrived.
        self.ghosts.push((m.group, w.now.steady + m.session as i64));
    }

    /// Stores how far a member is, for some of the partitions it reads.
    fn commit(&mut self, w: &mut World, c: &Clients, i: usize) {
        let m = &self.members[i];
        let refused = self.over(w, m.round);
        let some: Vec<_> = m.part.iter().filter(|_| w.random.below(3) > 0).cloned().collect();
        let (group, id, instance, generation) = (m.group, m.id.clone(), m.instance.clone(), m.generation);
        let who = Some((m.number, id, instance, generation));
        self.send_commit(w, c, group, who, &some, refused);
    }

    /// Tools can store offsets as long as nobody is in the group.
    fn commit_from_outside(&mut self, w: &mut World, c: &Clients) {
        let topics = self.choose(w, c);
        let some: Vec<_> = topics.into_iter().map(|t| (t, w.random.below(2) as i32)).collect();
        let group = w.random.below(GROUPS);
        self.send_commit(w, c, group, None, &some, false);
    }

    fn send_commit(
        &mut self,
        w: &mut World,
        c: &Clients,
        group: u64,
        who: Option<(u64, String, Option<String>, i32)>,
        some: &[(String, i32)],
        refused: bool,
    ) {
        use offset_commit_request::*;
        let (mut stored, mut list) = (Vec::new(), Vec::new());
        for (topic, part) in some {
            let Some((id, t)) = c.named(topic) else { continue };
            let Some(p) = t.parts.get(*part as usize) else { continue };
            let offset = w.random.below(p.high as u64 + 1) as i64;
            let serial = self.next();
            let place = (group, id, *part);
            list.push((topic.clone(), id, *part, offset, format!("n{serial}")));
            self.sent(w, c, place, Stored::new(serial, offset, format!("n{serial}")));
            stored.push((place, serial));
        }
        if list.is_empty() {
            return;
        }
        let instance = who.as_ref().and_then(|w| w.2.as_deref());
        let v = version::<OffsetCommitRequest>(w, if instance.is_some() { 7 } else { 2 });
        let topics = list.iter().map(|(name, id, part, offset, note)| OffsetCommitRequestTopic {
            name,
            topic_id: *id,
            partitions: vec![OffsetCommitRequestPartition {
                partition_index: *part,
                committed_offset: *offset,
                committed_leader_epoch: -1,
                committed_metadata: Some(note),
            }],
        });
        let r = OffsetCommitRequest {
            group_id: &name(group),
            generation_id_or_member_epoch: who.as_ref().map_or(-1, |w| w.3),
            member_id: who.as_ref().map_or("", |w| &w.1),
            group_instance_id: instance,
            topics: topics.collect(),
            ..Default::default()
        };
        let number = w.send(&r, v);
        trace!("commit {:?} for group {group} by {who:?}, request {number}", list);
        if v < 10 {
            // If somebody deletes the topic now and makes a new one with this name, it may be the new one that gets the offset.
            let one = |(name, _, part, offset, note)| (group, name, part, offset, note);
            self.by_name.extend(list.into_iter().map(one));
        }
        let who = who.map(|m| {
            let round = self.at(m.0).map_or(0, |i| self.members[i].round);
            (m.0, When { sent: w.now.steady, round })
        });
        self.asked.insert(number, (v, Asked::Commit(who, refused, stored)));
    }

    /// Asks for the offsets of a group: those of all topics that are there, by name, by id, or simply for everything it has.
    fn fetch(&mut self, w: &mut World, c: &Clients, group: u64) -> u64 {
        use offset_fetch_request::*;
        let v = version::<OffsetFetchRequest>(w, 1);
        let there: Vec<_> = c.topics.iter().filter(|t| !t.1.ending).collect();
        let list = || {
            let one = |t: &(&Uuid, &crate::clients::Topic)| (0..t.1.parts.len() as i32).collect::<Vec<_>>();
            there.iter().map(move |t| (*t.0, &t.1.name[..], one(t)))
        };
        let everything = v >= 2 && w.random.below(3) == 0;
        let name = name(group);
        let topics = (!everything).then(|| {
            list().map(|(_, name, partition_indexes)| OffsetFetchRequestTopic { name, partition_indexes }).collect()
        });
        let topics8 = (!everything).then(|| {
            let one =
                |(topic_id, name, partition_indexes)| OffsetFetchRequestTopics { name, topic_id, partition_indexes };
            list().map(one).collect()
        });
        let r = if v >= 8 {
            let one = OffsetFetchRequestGroup { group_id: &name, topics: topics8, ..Default::default() };
            OffsetFetchRequest { groups: vec![one], ..Default::default() }
        } else {
            OffsetFetchRequest { group_id: &name, topics, ..Default::default() }
        };
        let mut values = Values::new();
        for (id, t) in there {
            for part in 0..t.parts.len() as i32 {
                values.insert((*id, part), self.values(c, (group, *id, part), u64::MAX, w.now.wall));
            }
        }
        let number = w.send(&r, v);
        self.asked.insert(number, (v, Asked::Offsets(group, values)));
        number
    }

    /// What the server may answer for an offset now. Whatever is certain up to the fact `sure` cannot be overtaken by something older.
    fn values(&self, c: &Clients, place: Place, sure: u64, now: i64) -> Vec<(i64, String)> {
        let none = Vec::new();
        let all = self.offsets.get(&place).unwrap_or(&none);
        let left = all.iter().filter(|s| !s.replaced(all, sure));
        let mut values: Vec<_> = left.map(|s| (s.offset, s.note.clone())).collect();
        if !all.iter().any(|s| s.is_sure(sure)) {
            // A group that reads a topic begins with the first record of every partition that is new.
            let (asked, time) = c.topics[&place.1].asked[place.2 as usize];
            let fresh = |s: &Stored| s.offset >= 0 && time - s.time < FORGET;
            let reads = |s: &Stored| fresh(s) && s.fact.is_some_and(|f| f <= asked.min(sure));
            let mut same = self.offsets.range((place.0, place.1, 0)..=(place.0, place.1, i32::MAX));
            let new = asked > 0;
            let welcome =
                new && !self.deleted.contains(&place.0) && now - time < FORGET && same.any(|l| l.1.iter().any(reads));
            if new {
                values.push((0, String::new()));
            }
            if !welcome {
                values.push((-1, String::new()));
            }
        }
        values
    }

    /// Somebody wants to delete a group with all its offsets.
    fn delete(&mut self, w: &mut World, c: &Clients) {
        let group = w.random.below(GROUPS);
        let v = version::<DeleteGroupsRequest>(w, 0);
        let mut list = Vec::new();
        for place in self.places(group) {
            let serial = self.next();
            self.sent(w, c, place, Stored::new(serial, -1, String::new()));
            list.push((place, serial));
        }
        // Whoever asks right now may find nothing, also in new partitions that nobody has looked at.
        for (_, asked) in self.asked.values_mut() {
            if let Asked::Offsets(g, values) = asked
                && *g == group
            {
                values.values_mut().for_each(|allowed| allowed.push((-1, String::new())));
            }
        }
        self.deleted.insert(group);
        let number = w.send(&DeleteGroupsRequest { groups_names: vec![&name(group)] }, v);
        trace!("somebody deletes group {group}, request {number}");
        self.asked.insert(number, (v, Asked::Delete(list)));
    }

    /// Notes what was sent. Whoever asks for the offsets right now may see it, if its question takes longer to get there.
    fn sent(&mut self, w: &World, c: &Clients, place: Place, mut one: Stored) {
        (one.time, one.facts, one.life) = (w.now.wall, c.facts(), w.starts);
        for (_, asked) in self.asked.values_mut() {
            if let Asked::Offsets(group, values) = asked
                && *group == place.0
                && let Some(allowed) = values.get_mut(&(place.1, place.2))
            {
                allowed.push((one.offset, one.note.clone()));
            }
        }
        self.offsets.entry(place).or_default().push(one);
    }

    fn places(&self, group: u64) -> Vec<Place> {
        self.offsets.keys().filter(|p| p.0 == group).copied().collect()
    }

    // ---- Hearing.

    /// Takes the answers that belong to consumers.
    pub fn hear(&mut self, w: &mut World, c: &mut Clients) {
        c.look(w);
        let mine: Vec<_> = w.answers.extract_if(.., |a| self.asks(a.0)).collect();
        for (number, answer) in mine {
            // One of the answers before may have made this one meaningless.
            let Some((v, asked)) = self.asked.remove(&number) else { continue };
            let bytes = answer.bytes().expect("the server closed a connection");
            let given = w.given[&number];
            self.answer(w, c, v, asked, given, &bytes);
        }
        for (place, offset) in std::mem::take(&mut self.suspects) {
            if c.topics.get(&place.1).is_some_and(|t| !t.ending) {
                let Some(start) = c.first(w, place.1, place.2) else { return };
                assert!(offset < start, "offset {offset} of {place:?} is forgotten, but its records begin at {start}");
            }
        }
    }

    fn answer(&mut self, w: &mut World, c: &mut Clients, v: i16, asked: Asked, given: i64, bytes: &[u8]) {
        match asked {
            Asked::Join(number) => {
                let r: JoinGroupResponse = read(bytes, v);
                let i = self.at(number).unwrap();
                self.members[i].waits = None;
                self.joined(w, c, i, given, &r);
            }
            Asked::Sync(number, sent) => {
                let r: SyncGroupResponse = read(bytes, v);
                let i = self.at(number).unwrap();
                self.members[i].waits = None;
                self.synced(w, c, i, sent, &r);
            }
            Asked::Heartbeat(number, when) => {
                let r: HeartbeatResponse = read(bytes, v);
                if let Some(i) = self.at(number) {
                    let m = &mut self.members[i];
                    if r.error_code == 0 && m.state == State::Stable {
                        // Only this says that nobody has begun a new round.
                        m.seen = m.seen.max(when.sent);
                    }
                    self.told(i, r.error_code, when, w.now.steady);
                }
            }
            Asked::Commit(who, refused, list) => self.committed(c, who, w.now.steady, refused, list, &read(bytes, v)),
            Asked::Leave => {
                let r: LeaveGroupResponse = read(bytes, v);
                let known = [0, Error::UnknownMember.code(), Error::FencedInstanceId.code()];
                assert!(known.contains(&r.error_code), "nobody can leave: {r:?}");
            }
            Asked::Offsets(group, values) => self.offsets(w, c, group, values, v, &read(bytes, v)),
            Asked::Delete(list) => {
                let r: DeleteGroupsResponse = read(bytes, v);
                let error = r.results[0].error_code;
                let known = [0, Error::NonEmptyGroup.code(), Error::GroupIdNotFound.code()];
                assert!(known.contains(&error), "a group cannot be deleted: {r:?}");
                for (place, serial) in list {
                    if error == 0 { self.certain(c, place, serial, false) } else { self.refused(place, serial) }
                }
            }
        }
    }

    /// The server took this offset.
    fn certain(&mut self, c: &mut Clients, place: Place, serial: u64, again: bool) {
        let fact = c.fact();
        let Some(all) = self.offsets.get_mut(&place) else { return };
        if let Some(s) = all.iter_mut().find(|s| s.serial == serial) {
            // After a crash an older fact may not count any more, but this one does.
            s.fact = Some(if again { fact } else { s.fact.unwrap_or(fact) });
        }
        // What came before one that no crash can take away is of no interest any more.
        let old: Vec<u64> = all.iter().filter(|s| s.replaced(all, c.sure)).map(|s| s.serial).collect();
        all.retain(|s| !old.contains(&s.serial));
    }

    fn refused(&mut self, place: Place, serial: u64) {
        if let Some(all) = self.offsets.get_mut(&place) {
            all.retain(|s| s.serial != serial);
        }
    }

    fn joined(&mut self, w: &mut World, c: &mut Clients, i: usize, given: i64, r: &JoinGroupResponse) {
        let m = &mut self.members[i];
        trace!("member {} of group {} hears {} {} {:?}", m.number, m.group, r.error_code, r.generation_id, r.member_id);
        if r.error_code != 0 {
            m.state = State::Out;
            m.joins.clear();
            if r.error_code == Error::MemberIdRequired.code() {
                assert!(m.id.is_empty() && !r.member_id.is_empty());
                m.id = r.member_id.into();
            } else {
                self.turned_away(i, r.error_code, w.now.steady);
            }
            return;
        }
        assert!(!r.member_id.is_empty() && r.generation_id > 0, "{r:?}");
        // From then on the server waits for the next sign of life.
        let first = m.joins.iter().filter_map(|n| w.given.get(n)).fold(given, |t, g| t.min(*g));
        (m.id, m.generation, m.seen) = (r.member_id.into(), r.generation_id, first);
        m.old.retain(|n| w.given.get(n).is_none_or(|t| *t >= given));
        let (group, leads) = (m.group, r.leader == r.member_id);
        let decides = leads && !r.skip_assignment;
        let at = self.round(group, r, w.starts, given);
        let (m, round) = (&mut self.members[i], &self.rounds[at]);
        m.round = round.number;
        // It may be too late to ask what to read, if the others were here long ago.
        m.doubt |= w.now.steady - round.since >= m.rebalance as i64;
        if !decides {
            return self.sync(w, i, &BTreeMap::new());
        }
        // The leader decides: every partition goes to one of those who want its topic.
        let who: Vec<_> = r.members.iter().map(|m| (m.member_id, subscribed(m.metadata))).collect();
        let mut parts: BTreeMap<&str, Vec<(String, i32)>> = who.iter().map(|w| (w.0, Vec::new())).collect();
        let topics: BTreeSet<&String> = who.iter().flat_map(|w| &w.1).collect();
        for topic in topics {
            let readers: Vec<&str> = who.iter().filter(|w| w.1.contains(topic)).map(|w| w.0).collect();
            for part in 0..c.named(topic).map_or(0, |t| t.1.parts.len()) {
                parts.get_mut(readers[part % readers.len()]).unwrap().push((topic.clone(), part as i32));
            }
        }
        let plan: BTreeMap<String, Vec<u8>> = parts.iter().map(|(id, p)| (id.to_string(), encode(p))).collect();
        let by_name = |w: &(&str, _)| (key(w.0), plan[w.0].clone());
        let round = &mut self.rounds[at];
        assert!(round.fact.is_none(), "generation {} of group {group} is decided twice", r.generation_id);
        // It may have decided before, and there were other partitions then. Nobody knows which of its plans arrived.
        let plan_by_name = who.iter().map(by_name).collect();
        if !round.plans.contains(&plan_by_name) {
            round.plans.push(plan_by_name);
        }
        self.sync(w, i, &plan);
    }

    /// The round that an answer tells about. A group that is gone and comes back begins to count again, and the answers to its first life may
    /// arrive after those to the second one.
    fn round(&mut self, group: u64, r: &JoinGroupResponse, start: u64, given: i64) -> usize {
        let ids: BTreeSet<&str> = r.members.iter().map(|m| m.member_id).chain([r.member_id, r.leader]).collect();
        let shares = |x: &Round| x.group == group && ids.iter().any(|id| x.ids.contains(*id));
        let known = self.rounds.iter().rposition(|x| x.generation == r.generation_id && shares(x));
        let at = known.unwrap_or_else(|| {
            self.count += 1;
            let (number, generation) = (self.count, r.generation_id);
            let (ids, plans) = Default::default();
            let since = given;
            let new = Round { number, group, generation, ids, life: number, plans, begun: 0, since, fact: None };
            self.rounds.push(new);
            self.rounds.len() - 1
        });
        if std::mem::replace(&mut self.rounds[at].begun, start) != start {
            self.rounds[at].since = given;
        }
        let life = self.rounds[at].life;
        let same: BTreeSet<u64> = self.rounds.iter().filter(|x| shares(x)).map(|x| x.life).collect();
        self.rounds.iter_mut().filter(|x| same.contains(&x.life)).for_each(|x| x.life = life);
        self.rounds[at].ids.extend(ids.into_iter().map(String::from));
        at
    }

    /// Whether the group went on after this round. One that was not over when the server ended never happened.
    fn over(&self, w: &World, number: u64) -> bool {
        let x = self.rounds.iter().find(|x| x.number == number).unwrap();
        let later = |y: &&Round| y.life == x.life && y.generation > x.generation;
        self.rounds.iter().filter(later).any(|y| y.begun == w.starts || y.fact.is_some())
    }

    fn synced(&mut self, w: &mut World, c: &mut Clients, i: usize, sent: i64, r: &SyncGroupResponse) {
        let m = &mut self.members[i];
        m.joins.clear();
        if r.error_code != 0 {
            m.state = State::Out;
            return self.turned_away(i, r.error_code, w.now.steady);
        }
        let fact = c.fact();
        trace!("fact {fact}: member {} of group {} has its part in {}", m.number, m.group, m.generation);
        let (of, key) = ((m.group, m.generation), key(&m.id));
        let same = |p: &BTreeMap<String, Vec<u8>>| p.get(&key).is_some_and(|a| a == r.assignment);
        let mut at = self.rounds.iter().position(|x| x.number == m.round).unwrap();
        if !self.rounds[at].plans.iter().any(same) {
            // Nobody was asked to decide, so it took the place of somebody with the same name, and got back what that one had. Or two rounds before
            // had the same number, because crashes ended both, and the leader was in the other one.
            let old = |x: &Round| (x.group, x.generation) == of && x.plans.iter().any(same);
            let known = self.rounds.iter().rposition(old);
            let known = known.unwrap_or_else(|| {
                panic!("{key} got a part of {of:?} that nobody gave it: {:?}", decode(r.assignment))
            });
            let (new, life) = (self.rounds[at].life, self.rounds[known].life);
            self.rounds.iter_mut().filter(|x| x.life == new).for_each(|x| x.life = life);
            let ids = std::mem::take(&mut self.rounds[at].ids);
            self.rounds[known].ids.extend(ids);
            m.round = self.rounds[known].number;
            at = known;
        }
        let round = &mut self.rounds[at];
        round.plans.retain(same);
        round.fact.get_or_insert(fact);
        (m.state, m.seen, m.doubt, m.part) = (State::Stable, sent, false, decode(r.assignment));
        m.kept = Some(fact);
    }

    /// An answer to a request that only members may send.
    fn told(&mut self, i: usize, error: i16, when: When, now: i64) {
        let m = &mut self.members[i];
        if m.state != State::Stable || m.round != when.round {
            // It belongs to something that is over.
            return;
        }
        if error == 0 {
            m.doubt = false;
            return;
        }
        m.state = State::Out;
        self.turned_away(i, error, now);
    }

    /// The server refused something because of the state of the group. Is that right?
    fn turned_away(&mut self, i: usize, error: i16, now: i64) {
        let m = &mut self.members[i];
        trace!("member {} of group {} is turned away with {error}", m.number, m.group);
        if error == Error::RebalanceInProgress.code() {
            return;
        }
        if error == Error::FencedInstanceId.code() {
            let m = self.members.swap_remove(i);
            let other = self.members.iter().any(|x| x.instance == m.instance);
            let known = other || m.twice || !m.id.is_empty();
            assert!(m.instance.is_some() && known, "nobody took the place of {:?}", m.instance);
            return;
        }
        let known = [Error::UnknownMember.code(), Error::IllegalGeneration.code()];
        assert!(known.contains(&error), "a member hears error {error}");
        let overtaken = error == Error::IllegalGeneration.code() && !m.old.is_empty();
        assert!(
            overtaken || m.excused(now),
            "member {} of group {} is thrown out with {error}, although it was there at {} and now it is {now}",
            m.number,
            m.group,
            m.seen
        );
        if error == Error::UnknownMember.code() {
            (m.id, m.kept, m.doubt) = (String::new(), None, false);
        }
    }

    fn committed(
        &mut self,
        c: &mut Clients,
        who: Option<(u64, When)>,
        now: i64,
        refused: bool,
        list: Vec<(Place, u64)>,
        r: &OffsetCommitResponse,
    ) {
        assert_eq!(r.topics.len(), list.len());
        // What the answer says about the member that asked. Nothing, if the topics are gone.
        let mut last = None;
        for ((place, serial), t) in list.into_iter().zip(&r.topics) {
            let error = t.partitions[0].error_code;
            if error == 0 {
                assert!(!refused, "somebody who was replaced has stored an offset for {place:?}");
                self.certain(c, place, serial, false);
                self.commits += 1;
                last.get_or_insert(0);
            } else {
                self.refused(place, serial);
                let gone = UNKNOWN.contains(&error) && c.topics.get(&place.1).is_none_or(|t| t.ending);
                last = if gone { last } else { Some(error) };
            }
        }
        if let (Some((number, when)), Some(error)) = (who, last)
            && let Some(i) = self.at(number)
        {
            self.told(i, error, when, now);
        }
    }

    /// The offsets of a group. Each has to be the last one that was stored for certain, or one that was sent later.
    fn offsets(&mut self, w: &World, c: &mut Clients, group: u64, values: Values, v: i16, r: &OffsetFetchResponse) {
        let mut found: BTreeMap<(Uuid, i32), (i64, String)> = BTreeMap::new();
        let mut take = |id: Option<Uuid>, part: i32, error: i16, offset: i64, note: Option<&str>| {
            if let Some(id) = id
                && error == 0
            {
                found.insert((id, part), (offset, note.unwrap_or("").to_string()));
            }
        };
        if v >= 8 {
            assert_eq!(r.groups[0].error_code, 0);
            for t in &r.groups[0].topics {
                let id = if v >= 10 { Some(t.topic_id) } else { c.named(t.name).map(|t| t.0) };
                let mut one = |p: &offset_fetch_response::OffsetFetchResponsePartitions| {
                    take(id, p.partition_index, p.error_code, p.committed_offset, p.metadata)
                };
                t.partitions.iter().for_each(&mut one);
            }
        } else {
            for t in &r.topics {
                let id = c.named(t.name).map(|t| t.0);
                for p in &t.partitions {
                    take(id, p.partition_index, p.error_code, p.committed_offset, p.metadata);
                }
            }
        }
        for ((id, part), allowed) in values {
            if c.topics.get(&id).is_none_or(|t| t.ending) {
                continue;
            }
            let value = found.remove(&(id, part)).unwrap_or((-1, String::new()));
            let place = (group, id, part);
            let name = c.topics[&id].name.clone();
            if !allowed.contains(&value) && self.by_name.remove(&(group, name, part, value.0, value.1.clone())) {
                let serial = self.next();
                self.sent(w, c, place, Stored::new(serial, value.0, value.1));
                self.certain(c, place, serial, self.lost.is_some());
                continue;
            }
            if self.offsets.contains_key(&place) {
                trace!("the offset of {place:?} is {value:?}");
            }
            if !allowed.contains(&value) {
                // An offset may be forgotten after a long time, but only if the records after it are gone too.
                let all = self.offsets.get(&place).into_iter().flatten();
                let old: Vec<&Stored> = all.filter(|s| w.now.wall - s.time >= FORGET).collect();
                assert!(
                    value.0 == -1 && !old.is_empty(),
                    "the offset of {place:?} is {value:?}, not one of {allowed:?}"
                );
                self.suspects.push((place, old.iter().map(|s| s.offset).min().unwrap()));
                // A power cut can still bring it back.
                let serial = self.next();
                self.sent(w, c, place, Stored::new(serial, -1, String::new()));
                self.certain(c, place, serial, self.lost.is_some());
                continue;
            }
            let all = self.offsets.entry(place).or_default();
            if let Some(serial) = all.iter().rfind(|s| (s.offset, &s.note) == (value.0, &value.1)).map(|s| s.serial) {
                self.certain(c, place, serial, self.lost.is_some());
            }
        }
    }

    // ---- After a start of the server.

    /// All connections are gone.
    pub fn disconnect(&mut self, w: &World) {
        // If the server ended again before everything was checked, what was before the first time counts.
        for group in (0..GROUPS).filter(|_| self.lost.is_none()) {
            let of = |m: &&Member| m.group == group;
            let first = self.members.iter().find(of).map(|m| m.round);
            let stable = |m: &Member| m.state == State::Stable && Some(m.round) == first && !m.doubt;
            let late = |m: &Member| w.now.steady - m.seen >= m.session.min(m.rebalance) as i64;
            if first.is_some()
                && self.members.iter().filter(of).all(|m| stable(m) && !late(m))
                && self.ghosts.iter().all(|g| g.0 != group)
                && !self.over(w, first.unwrap())
            {
                self.calm.push(group);
            }
        }
        self.asked.clear();
        for m in &mut self.members {
            m.doubt |= m.excused(w.now.steady);
            m.waits = None;
            m.joins.clear();
            m.old.clear();
            if m.state != State::Stable {
                m.state = State::Out;
            }
        }
    }

    /// The server runs again. `sure` is the last fact that cannot be lost, and `certain` says that it was the last fact of all.
    pub fn lost(&mut self, sure: u64, certain: bool) {
        let before = self.lost.unwrap_or((u64::MAX, true));
        self.lost = Some((before.0.min(sure), before.1 && certain));
    }

    /// The clients know which topics there are. Then the groups have to be as they were.
    pub fn check(&mut self, w: &mut World, c: &mut Clients) {
        let (sure, certain) = self.lost.unwrap();
        for m in &mut self.members {
            m.seen = 1;
            m.doubt |= m.kept.is_none_or(|k| k > sure) || !certain;
        }
        // The server may know somebody again who had been replaced.
        self.ghosts.extend((0..GROUPS).filter(|_| !certain).map(|g| (g, 0)));
        self.ghosts.iter_mut().for_each(|g| g.1 = 60_000);
        // What is not sure did not happen, as long as nobody says something else.
        let offsets = self.offsets.values_mut().flatten().map(|s| &mut s.fact);
        offsets.chain(self.rounds.iter_mut().map(|r| &mut r.fact)).for_each(|f| *f = f.filter(|f| *f <= sure));
        for group in self.calm.clone() {
            // Nothing happened but the crash, so nobody has to join again.
            for i in (0..self.members.len()).rev().filter(|i| self.members[*i].group == group).collect::<Vec<_>>() {
                if self.members[i].doubt {
                    continue;
                }
                let number = self.heartbeat(w, i);
                let (v, _) = self.asked.remove(&number).unwrap();
                let Some(bytes) = c.wait(w, number) else { return };
                let r: HeartbeatResponse = read(&bytes, v);
                if r.error_code == Error::FencedInstanceId.code() {
                    self.turned_away(i, r.error_code, w.now.steady);
                } else {
                    assert_eq!(r.error_code, 0, "a member of group {group} was turned away after a crash");
                }
            }
        }
        for group in 0..GROUPS {
            let number = self.fetch(w, c, group);
            let Some((v, Asked::Offsets(_, mut values))) = self.asked.remove(&number) else { panic!() };
            for ((id, part), all) in &mut values {
                *all = self.values(c, (group, *id, *part), sure, w.now.wall);
            }
            let Some(bytes) = c.wait(w, number) else { return };
            let before = c.facts();
            self.offsets(w, c, group, values.clone(), v, &read(&bytes, v));
            // What the server does not know now is lost for good, and what it said is certain.
            // A partition that is gone may be made once more, and then it is a new one.
            // Only a power cut can bring back what was there before, as long as this is not on the disk.
            let seen = before + 1..=c.facts();
            // The server may also have found an offset at its start and forgotten it since, because it is old.
            let old = |s: &Stored| s.offset >= 0 && w.now.wall - s.time >= FORGET;
            self.offsets.retain(|p, all| {
                let now = |s: &Stored| s.fact.is_some_and(|f| seen.contains(&f));
                if p.0 == group && w.solid {
                    let found = all.iter().any(|s| now(s) && s.offset >= 0);
                    all.retain(|s| now(s) || !found && old(s));
                } else if p.0 == group {
                    all.iter_mut().filter(|s| now(s)).for_each(|s| s.life = w.starts);
                }
                p.0 != group || !w.solid || values.contains_key(&(p.1, p.2))
            });
        }
        self.calm.clear();
        self.lost = None;
    }

    // ---- At the end.

    /// Everybody does only what has to be done. Before long every group is complete, and every partition has a reader.
    pub fn settle(&mut self, w: &mut World, c: &mut Clients) {
        for _ in 0..2000 {
            w.pass(200);
            for i in (0..self.members.len()).rev() {
                let m = &self.members[i];
                match m.state {
                    State::Out => self.join(w, i),
                    State::Stable if w.now.steady - m.seen > m.session.min(m.rebalance) as i64 / 3 => {
                        self.heartbeat(w, i);
                    }
                    _ => {}
                }
            }
            while w.turn() {}
            self.hear(w, c);
            c.hear(w);
            if self.complete(w) && self.describe(w, c) {
                return;
            }
        }
        let all: Vec<_> = self.members.iter().map(|m| (m.number, m.group, m.state, m.generation, &m.id)).collect();
        panic!("the groups never come to rest: {all:?}, time {}", w.now.steady);
    }

    fn complete(&self, w: &World) -> bool {
        let first = |group| self.members.iter().find(|m| m.group == group).map(|m| m.round);
        self.asked.is_empty()
            && self
                .members
                .iter()
                .all(|m| m.state == State::Stable && Some(m.round) == first(m.group) && !self.over(w, m.round))
    }

    /// Whether the server says the same about the groups. It may still wait for somebody who will never come back.
    fn describe(&mut self, w: &mut World, c: &mut Clients) -> bool {
        let names: Vec<String> = (0..GROUPS).map(name).collect();
        let r = DescribeGroupsRequest { groups: names.iter().map(|n| &n[..]).collect(), ..Default::default() };
        let v = version::<DescribeGroupsRequest>(w, 0);
        let number = w.send(&r, v);
        let bytes = c.wait(w, number).unwrap();
        let r: DescribeGroupsResponse = read(&bytes, v);
        for (group, d) in (0..GROUPS).zip(&r.groups) {
            let here: BTreeSet<&str> = self.members.iter().filter(|m| m.group == group).map(|m| &m.id[..]).collect();
            let there: BTreeSet<&str> = d.members.iter().map(|m| m.member_id).collect();
            if here != there || !here.is_empty() && d.group_state != "Stable" {
                trace!("group {group} is {} with {there:?}", d.group_state);
                return false;
            }
            // Every partition that was given out has exactly one reader.
            let mut all = BTreeSet::new();
            for m in self.members.iter().filter(|m| m.group == group) {
                m.part.iter().for_each(|p| assert!(all.insert(p), "{p:?} has two readers in group {group}"));
                // If the server ended in between there may be two plans, and nobody knows which one came true.
                let mut plans = self.rounds.iter().find(|x| x.number == m.round).unwrap().plans.iter();
                let have: usize = self.members.iter().filter(|m| m.group == group).map(|m| m.part.len()).sum();
                let all = plans.any(|p| p.values().map(|a| decode(a).len()).sum::<usize>() == have);
                assert!(all, "not every partition of group {group} has a reader");
            }
        }
        true
    }

    /// Everybody goes, some without a word.
    pub fn leave_all(&mut self, w: &mut World) {
        while !self.members.is_empty() {
            if w.random.below(2) == 0 { self.leave(w, 0) } else { drop(self.members.swap_remove(0)) }
        }
        self.asked.clear();
    }

    /// The topics are gone, and with them the offsets, so there are no groups any more.
    pub fn gone(&self, w: &mut World, c: &mut Clients) {
        let number = w.send(&ListGroupsRequest::default(), 5);
        let bytes = c.wait(w, number).unwrap();
        let r: ListGroupsResponse = read(&bytes, 5);
        if let Some(g) = r.groups.first() {
            let groups = vec![g.group_id];
            let number = w.send(&DescribeGroupsRequest { groups, ..Default::default() }, 5);
            let bytes = c.wait(w, number).unwrap();
            panic!("there is still a group: {:?}", read::<DescribeGroupsResponse>(&bytes, 5).groups);
        }
    }
}
