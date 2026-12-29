//! Consumer groups: who belongs to a group, which partitions each member reads, and how far the group has come.
//!
//! This is Kafka's classic protocol. A group goes through these phases:
//!
//! ```text
//! Empty ──► Joining ──► Assigning ──► Stable
//!   ▲          ▲            │            │
//!   └──────────┴────────────┴────────────┘  somebody joins, leaves or falls silent
//! ```
//!
//! While a group is `Joining`, every member has to say that it is there. The answers wait until all have, or until the time for it is over. Then
//! one member, the leader, learns who the others are and decides who reads what. In `Assigning` the others wait for that decision.
//!
//! Only the outcome goes to the journal: a group that is stable, or empty again. After a start of the server its members go on as if nothing had
//! happened. A round that was not over begins again.
mod consumers;
pub mod patterns;

use super::{
    Answer, Asked, At, Call, Core, Out, Peer, Timer,
    access::{Action, Kind},
    answer,
    change::{self, Change},
    directory::Topic,
    members,
    pass::Pass,
    positions::Positions,
    topics::Topics,
    transactions::{Open, Place},
};
use crate::buf::Bytes;
use crate::protocol::{
    error::Error,
    messages::*,
    wire::{Reader, Uuid, Writer},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::{
        Bound::{Excluded, Unbounded},
        Deref, Range,
    },
    sync::Arc,
};

/// A group as it was when this part of the list was read.
pub struct Listed {
    pub id: Arc<str>,
    pub protocol: Arc<str>,
    pub state: &'static str,
    pub kind: &'static str,
}

/// When a member joins an empty group, others are probably on their way. The group begins once nobody came for a while: at least the first of
/// these times, and longer if it took longer until now. The second is the end of it, and the time that Kafka always waits.
const QUIET: i64 = 100;
const GATHER: i64 = 3_000;
/// Most bytes of text that can be stored with an offset, and most offsets in one change.
const NOTE: usize = 4096;
const OFFSETS: usize = 1000;
/// Versions of the request that stores positions in a transaction: from which on it adds the group to the transaction by itself, knows the error
/// after which a transaction can only be aborted, and has a word for a group or an epoch that is gone.
const ADDS: i16 = 5;
const ABORTABLE: i16 = 4;
const TELLS_MORE: i16 = 6;
/// Positions written by the local follower use the existing offsets format but never expire.
/// A client commit gets the server's wall time and cannot supply this marker.
const FOLLOWED: i64 = i64::MIN;
/// An offset that nobody used for this many milliseconds may be forgotten: seven days, as in Kafka. See `check_groups`.
const FORGET: i64 = 7 * 86_400_000;
/// A member names the ways to share out partitions that it knows. Clients know a handful.
const PROTOCOLS: usize = 100;
/// The type of protocol that Kafka's consumers use. For those the server can tell which topics they read.
const CONSUMER: &str = "consumer";

#[derive(Debug, Clone, Copy, PartialEq, Default)]
enum Phase {
    #[default]
    Empty,
    Joining,
    Assigning,
    Stable,
}

impl Phase {
    /// As Kafka's tools show it.
    fn name(self) -> &'static str {
        match self {
            Phase::Empty => "Empty",
            Phase::Joining => "PreparingRebalance",
            Phase::Assigning => "CompletingRebalance",
            Phase::Stable => "Stable",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Step {
    Join,
    Sync,
}

/// Whether a member has asked what to read in this generation.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
enum Asks {
    /// It has not heard of this generation. Only one with a name of its own can stay without that.
    #[default]
    Unheard,
    /// It has heard of it, and is out if it does not ask until then.
    Until(i64),
    Done,
}

#[derive(Default)]
struct Member {
    /// A name that the member keeps when its program starts again. Then it gets back what it had, without a new round.
    instance: Option<String>,
    client: String,
    host: String,
    /// How long it may be silent, and how long it may take to join again.
    session: i32,
    rebalance: i32,
    protocols: Vec<(String, Bytes)>,
    assignment: Vec<u8>,
    /// Its request that waits, until everybody has joined or until the leader has decided.
    waits: Option<(Step, Asked)>,
    /// The connection of the last request that waited.
    peer: Option<Arc<Peer>>,
    /// The client hears its id with the first answer. If it never gets that, nobody can come back as this member.
    unheard: bool,
    asks: Asks,
    /// Without a sign of life until then it is out. The timer looks after it.
    deadline: i64,
    timer: At,
}

impl Member {
    fn new(r: &JoinGroupRequest<'_>, call: &Call, now: i64) -> Member {
        Member {
            instance: r.group_instance_id.map(String::from),
            client: call.request.client().into(),
            host: call.peer.address.clone(),
            session: r.session_timeout_ms,
            // The first version of the request has no time of its own for this.
            rebalance: if r.rebalance_timeout_ms < 0 { r.session_timeout_ms } else { r.rebalance_timeout_ms },
            protocols: protocols(r, call),
            waits: Some((Step::Join, call.asked())),
            peer: Some(call.peer.clone()),
            unheard: r.member_id.is_empty() && r.group_instance_id.is_none(),
            deadline: now + r.session_timeout_ms as i64,
            ..Default::default()
        }
    }

    fn is(&self, step: Step) -> bool {
        self.waits.is_some_and(|w| w.0 == step)
    }

    fn is_lost(&self) -> bool {
        self.unheard && self.is(Step::Join) && self.peer.as_ref().is_some_and(|p| p.is_gone())
    }

    /// The group has kept it waiting, so its session begins again: now, or when its connection ended.
    fn waited(&mut self, now: i64) {
        self.deadline = self.peer.as_ref().map_or(now, |p| p.last_seen(now)) + self.session as i64;
    }

    fn asks_until(&self) -> Option<i64> {
        if let Asks::Until(t) = self.asks { Some(t) } else { None }
    }

    /// What it says about itself for this protocol, such as the topics it reads.
    fn metadata(&self, protocol: &str) -> Option<&Bytes> {
        self.protocols.iter().find(|p| p.0 == protocol).map(|p| &p.1)
    }
}

/// What a member can do, each once.
fn protocols(r: &JoinGroupRequest<'_>, call: &Call) -> Vec<(String, Bytes)> {
    let mut all: Vec<(String, Bytes)> = Vec::with_capacity(r.protocols.len());
    for p in &r.protocols {
        if !all.iter().any(|x| x.0 == p.name) {
            all.push((p.name.into(), call.request.keep(p.metadata)));
        }
    }
    all
}

/// The members of a group by id. What is asked about all of them is counted, so that a large group is no slower than a small one.
#[derive(Default)]
struct Members {
    all: BTreeMap<Arc<str>, Member>,
    /// Ids by the names that members gave themselves.
    named: BTreeMap<String, Arc<str>>,
    /// How many members know each protocol, and how many have joined.
    known: BTreeMap<String, usize>,
    joined: usize,
}

impl Deref for Members {
    type Target = BTreeMap<Arc<str>, Member>;

    fn deref(&self) -> &Self::Target {
        &self.all
    }
}

impl Members {
    fn put(&mut self, id: Arc<str>, m: Member) {
        if let Some(name) = &m.instance {
            self.named.insert(name.clone(), id.clone());
        }
        for (name, _) in &m.protocols {
            match self.known.get_mut(name) {
                Some(n) => *n += 1,
                None => drop(self.known.insert(name.clone(), 1)),
            }
        }
        self.joined += m.is(Step::Join) as usize;
        self.all.insert(id, m);
    }

    fn take(&mut self, id: &str) -> Option<(Arc<str>, Member)> {
        let (id, m) = self.all.remove_entry(id)?;
        if let Some(name) = &m.instance {
            self.named.remove(name);
        }
        for (name, _) in &m.protocols {
            let n = self.known.get_mut(name).unwrap();
            *n -= 1;
            if *n == 0 {
                self.known.remove(name);
            }
        }
        self.joined -= m.is(Step::Join) as usize;
        Some((id, m))
    }

    /// For everything but what the counts are about.
    fn get_mut(&mut self, id: &str) -> Option<&mut Member> {
        self.all.get_mut(id)
    }

    /// Sets what a member waits for. Returns what it waited for until now.
    fn wait(&mut self, id: &str, what: Option<(Step, Asked)>) -> Option<(Step, Asked)> {
        let m = self.all.get_mut(id)?;
        let old = std::mem::replace(&mut m.waits, what);
        let joined = |w: &Option<(Step, Asked)>| w.is_some_and(|w| w.0 == Step::Join) as usize;
        self.joined = self.joined + joined(&what) - joined(&old);
        old
    }

    /// Everybody who waits for this, and does so no more.
    fn end_waits(&mut self, step: Step) -> Vec<(Arc<str>, Asked)> {
        let mut all = Vec::new();
        for (id, m) in &mut self.all {
            if let Some((_, asked)) = m.waits.take_if(|w| w.0 == step) {
                all.push((id.clone(), asked));
            }
        }
        self.joined -= if step == Step::Join { all.len() } else { 0 };
        all
    }
}

#[derive(Default)]
pub struct Group {
    phase: Phase,
    /// The type of protocol. Empty for a group that only stores offsets.
    kind: Arc<str>,
    generation: i32,
    /// Numbers that the next generation leaves out. See `wake_groups`.
    skip: i32,
    protocol: Option<String>,
    leader: Arc<str>,
    members: Members,
    /// Ids given to clients that have to join again with them, and the timers that end this.
    invited: BTreeMap<Arc<str>, At>,
    /// How long the whole group waits.
    timer: Option<At>,
    /// The group was empty until this time, and gathers its first members. Whether somebody came since the last look.
    gathers: Option<i64>,
    came: bool,
    /// Since when it has been empty.
    since: i64,
    /// The change that was last written to the journal for it. This is what a start of the server finds.
    stored: Vec<u8>,
    /// The entry in the journal that last changed it or its offsets.
    changed: u64,
    offsets: BTreeMap<(Uuid, i32), Offset>,
    /// Those that belong to transactions which are not decided yet.
    open: Positions,
    /// If the server shares out the partitions in this group: its members, and what belongs to them. Then `members` above is empty.
    shared: consumers::Shared,
}

pub(super) struct Offset {
    pub offset: i64,
    pub epoch: i32,
    pub note: Box<str>,
    pub time: i64,
}

/// The positions of one change: for each topic the partition, the offset, the leader epoch and the text.
type List<'a> = Vec<(Uuid, Vec<Position<'a>>)>;
type Position<'a> = (i32, i64, i32, &'a str);

/// Goes through the positions that somebody wants to store, and finds out which of them can be.
struct Sorter<'s, 'a> {
    topics: &'s Topics,
    pass: Pass<'s>,
    /// Why nothing at all may be stored for this group, and why not by this client now.
    group: Result<(), Error>,
    allowed: Result<(), Error>,
    list: List<'a>,
    count: usize,
    changes: Vec<List<'a>>,
}

impl<'s, 'a> Sorter<'s, 'a> {
    fn new(topics: &'s Topics, pass: Pass<'s>, group: Result<(), Error>, allowed: Result<(), Error>) -> Self {
        Sorter { topics, pass, group, allowed, list: Vec::new(), count: 0, changes: Vec::new() }
    }

    /// The partitions of one topic, and what the client hears about each of them.
    fn sort(
        &mut self,
        name: &str,
        id: Uuid,
        all: impl Iterator<Item = Position<'a>>,
    ) -> impl Iterator<Item = (i32, i16)> {
        let find = || self.pass.check(Action::Read, name, self.topics.find(name, id));
        let topic = self.group.and_then(|_| find()).map(|x| (x.id, x.count() as i32));
        let (mut answers, mut good) = (Vec::with_capacity(all.size_hint().0), Vec::new());
        for p in all {
            let known =
                topic.and_then(|t| (0..t.1).contains(&p.0).then_some(t.0).ok_or(Error::UnknownTopicOrPartition));
            let error = match (known, self.allowed) {
                (Err(e), _) | (_, Err(e)) => e,
                _ if p.3.len() > NOTE => Error::OffsetMetadataTooLarge,
                (Ok(id), Ok(())) => {
                    good.push(p);
                    self.count += 1;
                    if self.count == OFFSETS {
                        self.list.push((id, std::mem::take(&mut good)));
                        self.changes.push(std::mem::take(&mut self.list));
                        self.count = 0;
                    }
                    Error::None
                }
            };
            answers.push((p.0, error.code()));
        }
        if let Ok((id, _)) = topic
            && !good.is_empty()
        {
            self.list.push((id, good));
        }
        answers.into_iter()
    }

    /// What is to be written down.
    fn changes(mut self) -> Vec<List<'a>> {
        if !self.list.is_empty() {
            self.changes.push(self.list);
        }
        self.changes
    }
}

impl Group {
    /// How many members it has, and its offsets behind this one, or all of them.
    pub(super) fn after(&self, told: Option<(Uuid, i32)>) -> (usize, impl Iterator<Item = ((Uuid, i32), i64)>) {
        let offsets = self.offsets.range((told.map_or(Unbounded, Excluded), Unbounded));
        let members = self.consumers().map_or(self.members.len(), |c| c.len());
        (members, offsets.map(|(at, o)| (*at, o.offset)))
    }

    fn with_instance(&self, instance: &str) -> Option<&Arc<str>> {
        self.members.named.get(instance)
    }

    /// Whether this is a member of the group.
    fn knows(&self, id: &str, instance: Option<&str>) -> Result<(), Error> {
        match instance {
            Some(i) => match self.with_instance(i) {
                Some(m) if **m == *id => Ok(()),
                Some(_) => Err(Error::FencedInstanceId),
                None => Err(Error::UnknownMember),
            },
            None => self.members.contains_key(id).then_some(()).ok_or(Error::UnknownMember),
        }
    }

    /// Whether somebody with these protocols can take part: at least one of them has to be known to everybody.
    fn accepts(&self, r: &JoinGroupRequest<'_>) -> bool {
        if self.members.is_empty() {
            return self.consumers().is_none_or(|c| c.len() == 0)
                && !r.protocol_type.is_empty()
                && !r.protocols.is_empty();
        }
        &*self.kind == r.protocol_type && r.protocols.iter().any(|p| self.all_know(p.name))
    }

    fn all_know(&self, protocol: &str) -> bool {
        self.members.known.get(protocol) == Some(&self.members.len())
    }

    /// The protocol that everybody knows and most members like best.
    fn vote(&self) -> String {
        let mut votes: BTreeMap<&str, usize> = BTreeMap::new();
        for m in self.members.values() {
            if let Some(p) = m.protocols.iter().find(|p| self.all_know(&p.0)) {
                *votes.entry(&p.0).or_default() += 1;
            }
        }
        votes.into_iter().max_by_key(|v| v.1).map_or(String::new(), |v| v.0.into())
    }

    /// The longest time that any member needs to join again.
    fn patience(&self) -> i64 {
        self.members.values().map(|m| m.rebalance as i64).max().unwrap_or(0).max(QUIET)
    }

    fn complete(&self) -> bool {
        self.gathers.is_none() && self.invited.is_empty() && self.members.joined == self.members.len()
    }

    fn next_generation(&mut self) {
        self.generation = self.generation.checked_add(1 + std::mem::take(&mut self.skip)).unwrap_or(1);
    }

    /// The topics its members read, if that can be found out.
    fn topics(&self) -> Option<BTreeSet<&str>> {
        if let Some(c) = self.consumers() {
            return Some(c.topics());
        }
        if &*self.kind != CONSUMER {
            return None;
        }
        let mut all = BTreeSet::new();
        for m in self.members.values() {
            // They say the same in every protocol, so before one is chosen any will do.
            let about = self.protocol.as_deref().or(m.protocols.first().map(|p| &p.0[..])).unwrap_or("");
            let mut r = Reader::new(m.metadata(about).map_or(&[], |b| b));
            r.i16().ok()?;
            all.extend(r.list(false, |r| r.str(false)).ok()?);
        }
        Some(all)
    }

    /// The answer to a member that has joined. Only the leader learns who the others are.
    fn joined(&self, id: &Arc<str>, asked: Asked) -> Answer {
        self.tell(id, self.leader.clone(), self.leader == *id, false, asked)
    }

    /// What the others said about themselves can be long, so all of it is written down outside.
    fn tell(&self, id: &Arc<str>, leader: Arc<str>, all: bool, skip_assignment: bool, asked: Asked) -> Answer {
        let (generation_id, kind, id) = (self.generation, self.kind.clone(), id.clone());
        let protocol = self.protocol.clone().unwrap_or_default();
        let one = |(id, m): (&Arc<str>, &Member)| (id.clone(), m.instance.clone(), m.metadata(&protocol).cloned());
        let others: Vec<_> = self.members.iter().filter(|_| all).map(one).collect();
        Answer::Later(Box::new(move || {
            let members = others.iter().map(|(id, instance, metadata)| join_group_response::JoinGroupResponseMember {
                member_id: id,
                group_instance_id: instance.as_deref(),
                metadata: metadata.as_ref().map_or(&[], |b| b),
            });
            asked.bytes(&JoinGroupResponse {
                generation_id,
                protocol_type: Some(&kind),
                protocol_name: Some(&protocol),
                leader: &leader,
                skip_assignment,
                member_id: &id,
                members: members.collect(),
                ..Default::default()
            })
        }))
    }

    /// What a member has to read.
    fn assigned(&self, member: &Member, asked: Asked) -> Answer {
        asked.answer(&SyncGroupResponse {
            protocol_type: Some(&self.kind),
            protocol_name: self.protocol.as_deref(),
            assignment: &member.assignment,
            ..Default::default()
        })
    }

    /// Takes over what the journal says. What members are waiting for at the moment stays.
    fn restore(&mut self, change: &Change<'_>) {
        let Change::Group { generation, kind, protocol, leader, time, members, .. } = change else { return };
        let mut w = Writer::default();
        change.write(&mut w);
        self.unshare();
        self.stored = w.buf;
        (self.generation, self.since) = (*generation, *time);
        (self.kind, self.protocol, self.leader) = ((*kind).into(), protocol.map(String::from), (*leader).into());
        let mut old = std::mem::take(&mut self.members);
        for m in members {
            let (id, before) = old.take(m.id).unwrap_or_else(|| (m.id.into(), Member::default()));
            let member = Member {
                instance: m.instance.map(String::from),
                client: m.client.into(),
                host: m.host.into(),
                session: m.session,
                rebalance: m.rebalance,
                protocols: m.protocols.iter().map(|p| (p.0.into(), p.1.into())).collect(),
                assignment: m.assignment.into(),
                ..before
            };
            self.members.put(id, member);
        }
        self.phase = if self.members.is_empty() { Phase::Empty } else { Phase::Stable };
    }
}

fn not_joined(asked: Asked, error: Error, id: &str) -> Answer {
    asked.answer(&JoinGroupResponse {
        error_code: error.code(),
        generation_id: -1,
        // Older clients do not expect that there is none.
        protocol_name: (asked.version < 7).then_some(""),
        member_id: id,
        ..Default::default()
    })
}

fn not_assigned(asked: Asked, error: Error) -> Answer {
    asked.answer(&SyncGroupResponse { error_code: error.code(), ..Default::default() })
}

fn refused(step: Step, asked: Asked, error: Error, id: &str) -> Answer {
    match step {
        Step::Join => not_joined(asked, error, id),
        Step::Sync => not_assigned(asked, error),
    }
}

/// The name of a topic, if a request gave its id.
fn name(topics: &Topics, id: Uuid) -> &str {
    topics.with_id(id).map_or("", |t| &t.name)
}

impl Core {
    // ---- Joining.

    pub(super) fn join_group(&mut self, call: &Call, r: &JoinGroupRequest<'_>, out: &mut Out) {
        if let Err((error, id)) = self.join(call, r, out) {
            self.reply_after(self.group_settings.changed, call.from, not_joined(call.asked(), error, &id), out);
        }
    }

    /// An error comes with the member id that belongs into the answer.
    fn join(&mut self, call: &Call, r: &JoinGroupRequest<'_>, out: &mut Out) -> Result<(), (Error, Arc<str>)> {
        let given: Arc<str> = r.member_id.into();
        let no = |e: Error| (e, given.clone());
        self.pass(call).group(Action::Read, r.group_id).map_err(no)?;
        if r.group_id.is_empty() {
            return Err(no(Error::InvalidGroupId));
        }
        let policy = self.group_settings.policy;
        if !(policy.min..=policy.max).contains(&r.session_timeout_ms) {
            return Err(no(Error::InvalidSessionTimeout));
        }
        if r.protocols.len() > PROTOCOLS {
            return Err(no(Error::InconsistentGroupProtocol));
        }
        let id: Arc<str> = match self.groups.get_key_value(r.group_id) {
            Some(g) => g.0.clone(),
            None if given.is_empty() => r.group_id.into(),
            None => return Err(no(Error::UnknownMember)),
        };
        let new: Arc<str> =
            format!("{}-{}", r.group_instance_id.unwrap_or(call.request.client()), self.fresh_id()).into();
        let g = self.group(&id);
        if !g.accepts(r) {
            return Err(no(Error::InconsistentGroupProtocol));
        }
        // An invitation does not reserve a place. Never count a rejoin or a replacement as another member.
        if g.members.len() >= policy.classic_size
            && (given.is_empty() || g.invited.contains_key(&given))
            && !r.group_instance_id.is_some_and(|name| g.with_instance(name).is_some())
        {
            if let Some(at) = g.invited.remove(&given) {
                let waiting = g.phase == Phase::Joining;
                self.timers.remove(&at);
                if waiting {
                    self.gather(&id, out);
                }
            }
            return Err(no(Error::GroupMaxSizeReached));
        }
        g.unshare();
        if given.is_empty() {
            if let Some(old) = r.group_instance_id.and_then(|i| g.with_instance(i)).cloned() {
                self.replace(&id, &old, new, call, r, out);
            } else if r.group_instance_id.is_none() && call.request.version >= 4 {
                // The client may never see this answer. Then its id is forgotten, and no member that does not exist holds up the group.
                let at = self.timer(r.session_timeout_ms as i64, Timer::Invited(id.clone(), new.clone()));
                self.group(&id).invited.insert(new.clone(), at);
                return Err((Error::MemberIdRequired, new));
            } else {
                self.enter(&id, new, call, r, out);
            }
        } else if r.group_instance_id.is_none()
            && let Some(at) = g.invited.remove(&given)
        {
            self.timers.remove(&at);
            self.enter(&id, given, call, r, out);
        } else {
            g.knows(&given, r.group_instance_id).map_err(no)?;
            self.rejoin(&id, &given, call, r, out);
        }
        Ok(())
    }

    fn enter(&mut self, id: &Arc<str>, new: Arc<str>, call: &Call, r: &JoinGroupRequest<'_>, out: &mut Out) {
        let g = self.groups.get_mut(id).unwrap();
        if g.members.is_empty() {
            (g.kind, g.leader) = (r.protocol_type.into(), new.clone());
        }
        g.came = true;
        let timer = self.timer(r.session_timeout_ms as i64, Timer::Session(id.clone(), new.clone()));
        let member = Member { timer, ..Member::new(r, call, self.now.steady) };
        self.group(id).members.put(new, member);
        self.gather(id, out);
    }

    /// A member joins that belongs to the group already.
    fn rejoin(&mut self, id: &Arc<str>, member: &Arc<str>, call: &Call, r: &JoinGroupRequest<'_>, out: &mut Out) {
        let now = self.now.steady;
        let g = self.groups.get_mut(id).unwrap();
        let m = g.members.get_mut(member).unwrap();
        m.deadline = now + m.session as i64;
        let next = Member::new(r, call, now);
        let again = match g.phase {
            Phase::Joining => true,
            Phase::Assigning => m.protocols != next.protocols,
            // The leader joins again when topics have changed, and then somebody has to decide again.
            _ => m.protocols != next.protocols || g.leader == *member,
        };
        if !again {
            // It did not get the last answer, or it has started again.
            let answer = g.joined(member, call.asked());
            let after = g.patience();
            let m = g.members.get_mut(member).unwrap();
            // An answer to a connection that is gone was not heard either.
            let unheard = |m: &Member| m.asks_until().is_some() && m.peer.as_ref().is_some_and(|p| p.is_gone());
            let first = m.asks == Asks::Unheard || unheard(m);
            if first {
                (m.asks, m.peer) = (Asks::Until(now + after), Some(call.peer.clone()));
            }
            // The timer can be later than that, if somebody with more patience has left since.
            if first && g.timer.is_none_or(|t| t.0 > now + after) {
                self.wait_for_group(id, after, Timer::Assigning);
            }
            return self.reply_after(self.group_settings.changed, call.from, answer, out);
        }
        let (member, old) = g.members.take(member).unwrap();
        g.members.put(member.clone(), Member { assignment: old.assignment, timer: old.timer, ..next });
        if let Some((step, asked)) = old.waits {
            self.reply(asked.from, refused(step, asked, Error::RebalanceInProgress, &member), out);
        }
        self.gather(id, out);
    }

    /// The program of a member with a name of its own has started again. The new one takes the place of the old one.
    fn replace(
        &mut self,
        id: &Arc<str>,
        old: &Arc<str>,
        new: Arc<str>,
        call: &Call,
        r: &JoinGroupRequest<'_>,
        out: &mut Out,
    ) {
        let timer = self.timer(r.session_timeout_ms as i64, Timer::Session(id.clone(), new.clone()));
        let g = self.groups.get_mut(id).unwrap();
        let (_, before) = g.members.take(old).unwrap();
        let leads = g.leader == *old;
        if leads {
            g.leader = new.clone();
        }
        let next =
            Member { assignment: before.assignment, asks: Asks::Done, timer, ..Member::new(r, call, self.now.steady) };
        g.members.put(new.clone(), next);
        let same = g.phase == Phase::Stable && Some(g.vote()) == g.protocol;
        self.timers.remove(&before.timer);
        if let Some((step, asked)) = before.waits {
            self.reply(asked.from, refused(step, asked, Error::FencedInstanceId, old), out);
        }
        if !same || !self.store(id) {
            return self.gather(id, out);
        }
        // Nothing changes for the others, so the group simply goes on.
        let (now, asked) = (self.now.steady, call.asked());
        let g = self.groups.get_mut(id).unwrap();
        g.members.wait(&new, None);
        let m = g.members.get_mut(&new).unwrap();
        m.deadline = now + m.session as i64;
        let answer = if asked.version >= 9 && leads {
            // It learns that it is the leader, but there is nothing to decide.
            g.tell(&new, new.clone(), true, true, asked)
        } else {
            // An older client would decide again if it was told that it is the leader.
            let leader = if leads { old } else { &g.leader };
            g.tell(&new, leader.clone(), false, false, asked)
        };
        let after = g.changed;
        self.reply_after(after, asked.from, answer, out);
    }

    /// Somebody came, left or changed. From here on everybody has to join again, if that is not so already.
    fn gather(&mut self, id: &Arc<str>, out: &mut Out) {
        let now = self.now.steady;
        let Some(g) = self.groups.get_mut(id) else { return };
        if g.phase != Phase::Joining {
            let first = g.phase == Phase::Empty;
            (g.phase, g.gathers, g.came) = (Phase::Joining, first.then_some(now), false);
            let after = if first { QUIET } else { g.patience() };
            let waiting = g.members.end_waits(Step::Sync);
            self.spent += g.members.len() as u64 / 8;
            self.wait_for_group(id, after, Timer::Joining);
            for (_, asked) in waiting {
                self.reply(asked.from, not_assigned(asked, Error::RebalanceInProgress), out);
            }
        }
        if self.groups[id].complete() {
            self.begin(id, out);
        }
    }

    /// Fails if parts of a group do not fit together. Returns how many timers all groups have.
    pub(super) fn audit_groups(&self) -> usize {
        assert_eq!(self.names.len(), self.groups.len(), "the names of the groups");
        assert!(self.names.iter().all(|n| self.groups.contains_key(n)), "the name of a group that is gone");
        let members = self.groups.values().filter_map(Group::consumers).flat_map(|c| c.each());
        self.patterns.audit(members.filter_map(|(m, _)| m.pattern));
        let mut timers = 0;
        for (id, g) in &self.groups {
            let has = |at: &At, timer: Timer| assert_eq!(self.timers.get(at), Some(&timer), "a timer is missing");
            let (mut named, mut joined, mut known) = (0, 0, BTreeMap::<&str, usize>::new());
            for (member, m) in g.members.iter() {
                has(&m.timer, Timer::Session(id.clone(), member.clone()));
                if let Some(name) = &m.instance {
                    assert_eq!(g.with_instance(name), Some(member), "a fixed name leads to somebody else");
                    named += 1;
                }
                joined += m.is(Step::Join) as usize;
                m.protocols.iter().for_each(|p| *known.entry(&p.0).or_default() += 1);
            }
            assert_eq!((named, joined), (g.members.named.len(), g.members.joined), "a count of {id} is wrong");
            assert!(known.into_iter().eq(g.members.known.iter().map(|k| (&k.0[..], *k.1))), "protocols of {id}");
            g.invited.iter().for_each(|(member, at)| has(at, Timer::Invited(id.clone(), member.clone())));
            if let Some(at) = &g.timer {
                let kind = match g.phase {
                    _ if g.consumers().is_some() => Timer::Silent,
                    Phase::Joining => Timer::Joining,
                    _ => Timer::Assigning,
                };
                has(at, kind(id.clone()));
            }
            if let Some(c) = g.consumers() {
                c.audit();
                assert!(
                    g.phase == Phase::Empty && g.members.is_empty() && g.invited.is_empty(),
                    "{id} is of both kinds"
                );
                let end = c.next_end();
                assert_eq!(g.timer.is_some(), end.is_some(), "whether somebody looks at {id}");
                assert!(end.is_none_or(|end| g.timer.is_some_and(|at| at.0 <= end)), "nobody looks at {id} in time");
            }
            assert!(g.phase != Phase::Joining || g.timer.is_some(), "nobody ends the round of {id}");
            let ask = g.members.values().filter_map(Member::asks_until).min().filter(|_| g.phase != Phase::Joining);
            assert!(
                ask.is_none_or(|t| g.timer.is_some_and(|at| at.0 <= t)),
                "nobody waits until all of {id} have asked"
            );
            g.open.audit();
            g.open.producers().for_each(|p| assert!(self.transactions.has(p, id), "nobody ends what {p} has in {id}"));
            timers += g.members.len() + g.invited.len() + g.timer.is_some() as usize;
        }
        timers
    }

    /// Sets the timer of a group. It has one, so an earlier one goes.
    fn wait_for_group(&mut self, id: &Arc<str>, after: i64, timer: fn(Arc<str>) -> Timer) {
        let at = self.timer(after, timer(id.clone()));
        if let Some(old) = self.group(id).timer.replace(at) {
            self.timers.remove(&old);
        }
    }

    /// The time for joining is over.
    pub(super) fn joining_ends(&mut self, id: &Arc<str>, out: &mut Out) {
        let now = self.now.steady;
        let Some(g) = self.groups.get_mut(id) else { return };
        g.timer = None;
        if let Some(begin) = g.gathers {
            let passed = now - begin;
            if (std::mem::take(&mut g.came) || !g.invited.is_empty()) && passed < GATHER {
                return self.wait_for_group(id, passed.max(QUIET).min(GATHER - passed), Timer::Joining);
            }
            g.gathers = None;
        }
        self.begin(id, out);
    }

    /// A new generation, of all members that have joined.
    fn begin(&mut self, id: &Arc<str>, out: &mut Out) {
        let now = self.now;
        // One with a name of its own may come back, so it keeps its place until its session is over.
        let late = |m: &Member| !m.is(Step::Join) && (m.instance.is_none() || m.deadline <= now.steady);
        self.put_out(id, |m| late(m) || m.is_lost(), out);
        let g = self.groups.get_mut(id).unwrap();
        if let Some(old) = g.timer.take() {
            self.timers.remove(&old);
        }
        self.spent += g.members.len() as u64;
        let Some(first) = g.members.iter().find(|m| m.1.is(Step::Join)).map(|m| m.0.clone()) else {
            if g.members.is_empty() {
                g.next_generation();
                (g.phase, g.protocol, g.leader, g.since) = (Phase::Empty, None, "".into(), now.wall);
                self.store(id);
            } else {
                // Nobody is there who could decide.
                let after = g.patience();
                self.wait_for_group(id, after, Timer::Joining);
            }
            return;
        };
        if !g.members.get(&g.leader).is_some_and(|m| m.is(Step::Join)) {
            g.leader = first;
        }
        g.next_generation();
        (g.phase, g.protocol) = (Phase::Assigning, Some(g.vote()));
        let after = g.patience();
        g.members.all.values_mut().for_each(|m| m.asks = Asks::Unheard);
        let waiting = g.members.end_waits(Step::Join);
        for (id, _) in &waiting {
            let m = g.members.get_mut(id).unwrap();
            m.asks = Asks::Until(now.steady + after);
            // Whoever is silent gets no more time because of the others.
            m.waited(now.steady);
        }
        let answers: Vec<_> = waiting.into_iter().map(|(id, asked)| (asked.from, g.joined(&id, asked))).collect();
        self.wait_for_group(id, after, Timer::Assigning);
        for (to, answer) in answers {
            self.reply_after(self.group_settings.changed, to, answer, out);
        }
    }

    /// Takes members out of a group, together with their timers.
    fn put_out(&mut self, id: &str, which: impl Fn(&Member) -> bool, out: &mut Out) -> usize {
        let members = &mut self.groups.get_mut(id).unwrap().members;
        let ids: Vec<Arc<str>> = members.iter().filter(|m| which(m.1)).map(|m| m.0.clone()).collect();
        let all: Vec<Member> = ids.iter().map(|m| members.take(m).unwrap().1).collect();
        for m in &all {
            self.timers.remove(&m.timer);
            if let Some((_, asked)) = m.waits {
                self.reply(asked.from, Answer::Nothing, out);
            }
        }
        all.len()
    }

    // ---- Assigning.

    pub(super) fn sync_group(&mut self, call: &Call, r: &SyncGroupRequest<'_>, out: &mut Out) {
        if let Err(e) = self.sync(call, r, out) {
            self.reply(call.from, not_assigned(call.asked(), e), out);
        }
    }

    fn sync(&mut self, call: &Call, r: &SyncGroupRequest<'_>, out: &mut Out) -> Result<(), Error> {
        let (now, asked) = (self.now.steady, call.asked());
        self.pass(call).group(Action::Read, r.group_id)?;
        let g = self.groups.get_mut(r.group_id).ok_or(Error::UnknownMember)?;
        g.knows(r.member_id, r.group_instance_id)?;
        if r.generation_id != g.generation {
            return Err(Error::IllegalGeneration);
        }
        if r.protocol_type.is_some_and(|t| t != &*g.kind)
            || r.protocol_name.is_some_and(|n| g.protocol.as_deref() != Some(n))
        {
            return Err(Error::InconsistentGroupProtocol);
        }
        let m = g.members.get_mut(r.member_id).unwrap();
        // Also whoever comes too late for this round is there.
        m.deadline = now + m.session as i64;
        match g.phase {
            Phase::Empty => return Err(Error::UnknownMember),
            Phase::Joining => return Err(Error::RebalanceInProgress),
            Phase::Stable => {
                m.asks = Asks::Done;
                let (after, answer) = (g.changed, g.assigned(&g.members[r.member_id], asked));
                self.reply_after(after, asked.from, answer, out);
                return Ok(());
            }
            Phase::Assigning => {}
        }
        (m.asks, m.peer) = (Asks::Done, Some(call.peer.clone()));
        if let Some((_, asked)) = g.members.wait(r.member_id, Some((Step::Sync, asked))) {
            self.reply(asked.from, not_assigned(asked, Error::RebalanceInProgress), out);
        }
        let g = self.groups.get_mut(r.group_id).unwrap();
        if *g.leader != *r.member_id {
            return Ok(());
        }
        // The leader has decided.
        self.spent += g.members.len() as u64;
        g.members.all.values_mut().for_each(|m| m.assignment.clear());
        for a in &r.assignments {
            if let Some(m) = g.members.get_mut(a.member_id) {
                m.assignment = a.assignment.into();
            }
        }
        let id: Arc<str> = r.group_id.into();
        let stored = self.store(&id);
        let g = self.groups.get_mut(&id).unwrap();
        let (after, waiting) = (g.changed, g.members.end_waits(Step::Sync));
        waiting.iter().for_each(|w| g.members.get_mut(&w.0).unwrap().waited(now));
        let answers: Vec<_> = waiting
            .into_iter()
            .map(|(id, asked)| {
                let answer =
                    if stored { g.assigned(&g.members[&id], asked) } else { not_assigned(asked, Error::Unknown) };
                (asked.from, answer)
            })
            .collect();
        for (to, answer) in answers {
            self.reply_after(after, to, answer, out);
        }
        if !stored {
            self.gather(&id, out);
        }
        Ok(())
    }

    /// Whoever should have asked by now what to read is out.
    pub(super) fn assigning_ends(&mut self, id: &Arc<str>, out: &mut Out) {
        let now = self.now.steady;
        let Some(g) = self.groups.get_mut(id) else { return };
        g.timer = None;
        self.spent += g.members.len() as u64 / 8;
        if self.put_out(id, |m| m.asks_until().is_some_and(|t| t <= now), out) > 0 {
            self.gather(id, out);
        } else if let Some(next) = self.groups[id].members.values().filter_map(Member::asks_until).min() {
            // Somebody heard of this generation later than the others.
            self.wait_for_group(id, next - now, Timer::Assigning);
        }
    }

    // ---- Staying and leaving.

    pub(super) fn heartbeat(&mut self, call: &Call, r: &HeartbeatRequest<'_>, out: &mut Out) {
        let allowed = self.pass(call).group(Action::Read, r.group_id);
        let error = allowed.and_then(|_| self.alive(r)).err().unwrap_or(Error::None);
        let answer = answer(call, &HeartbeatResponse { error_code: error.code(), ..Default::default() });
        self.reply(call.from, answer, out);
    }

    fn alive(&mut self, r: &HeartbeatRequest<'_>) -> Result<(), Error> {
        let now = self.now.steady;
        let g = self.groups.get_mut(r.group_id).ok_or(Error::UnknownMember)?;
        g.knows(r.member_id, r.group_instance_id)?;
        if r.generation_id != g.generation {
            return Err(Error::IllegalGeneration);
        }
        let m = g.members.get_mut(r.member_id).unwrap();
        m.deadline = now + m.session as i64;
        if g.phase == Phase::Joining { Err(Error::RebalanceInProgress) } else { Ok(()) }
    }

    /// A member may have been silent for too long.
    pub(super) fn session_ends(&mut self, id: &Arc<str>, member: &Arc<str>, out: &mut Out) {
        let now = self.now.steady;
        let Some(m) = self.groups.get_mut(id).and_then(|g| g.members.get_mut(member)) else { return };
        if m.waits.is_some() {
            // It is the group that takes its time.
            m.waited(now);
        }
        if m.deadline > now {
            let left = m.deadline - now;
            let timer = self.timer(left, Timer::Session(id.clone(), member.clone()));
            self.group(id).members.get_mut(member).unwrap().timer = timer;
            return;
        }
        self.leave(id, member, out);
    }

    /// Somebody who got an id never came back with it.
    pub(super) fn invitation_ends(&mut self, id: &Arc<str>, member: &Arc<str>, out: &mut Out) {
        if let Some(g) = self.groups.get_mut(id)
            && g.invited.remove(member).is_some()
            && g.phase == Phase::Joining
        {
            self.gather(id, out);
        }
    }

    fn leave(&mut self, id: &Arc<str>, member: &str, out: &mut Out) {
        let Some((_, m)) = self.groups.get_mut(id).and_then(|g| g.members.take(member)) else { return };
        self.timers.remove(&m.timer);
        if let Some((step, asked)) = m.waits {
            self.reply(asked.from, refused(step, asked, Error::UnknownMember, member), out);
        }
        self.gather(id, out);
    }

    pub(super) fn leave_group(&mut self, call: &Call, r: &LeaveGroupRequest<'_>, out: &mut Out) {
        use {leave_group_request::MemberIdentity, leave_group_response::*};
        if let Err(e) = self.pass(call).group(Action::Read, r.group_id) {
            let answer = answer(call, &LeaveGroupResponse { error_code: e.code(), ..Default::default() });
            return self.reply(call.from, answer, out);
        }
        let one = [MemberIdentity { member_id: r.member_id, ..Default::default() }];
        // Older versions name one member and get one error.
        let several = call.request.version >= 3;
        let (mut members, group) = (Vec::new(), self.groups.get_key_value(r.group_id).map(|g| g.0.clone()));
        for m in if several { &r.members[..] } else { &one[..] } {
            let error = match &group {
                None => Error::UnknownMember,
                Some(id) => self.leaves(id, m.member_id, m.group_instance_id, out).err().unwrap_or(Error::None),
            };
            members.push(MemberResponse {
                member_id: m.member_id,
                group_instance_id: m.group_instance_id,
                error_code: error.code(),
            });
        }
        let error_code = match &group {
            None => Error::UnknownMember.code(),
            _ if several => 0,
            _ => members[0].error_code,
        };
        let message = LeaveGroupResponse { error_code, members, ..Default::default() };
        let answer = answer(call, &message);
        self.reply(call.from, answer, out);
    }

    fn leaves(&mut self, id: &Arc<str>, member: &str, instance: Option<&str>, out: &mut Out) -> Result<(), Error> {
        let g = self.groups.get_mut(id).ok_or(Error::UnknownMember)?;
        if let Some(at) = g.invited.remove(member) {
            let joining = g.phase == Phase::Joining;
            self.timers.remove(&at);
            if joining {
                self.gather(id, out);
            }
            return Ok(());
        }
        // An administrator may only know the name that a member gave itself.
        let known = instance.filter(|_| member.is_empty()).and_then(|i| g.with_instance(i)).cloned();
        let member = known.as_deref().unwrap_or(member);
        g.knows(member, instance)?;
        self.leave(id, member, out);
        Ok(())
    }

    // ---- The journal.

    /// Writes a group to the journal as it is now. With members that means it is stable.
    fn store(&mut self, id: &Arc<str>) -> bool {
        let g = &self.groups[id];
        let mut w = Writer::default();
        let members = g.members.iter().map(|(id, m)| change::Member {
            id,
            instance: m.instance.as_deref(),
            client: &m.client,
            host: &m.host,
            session: m.session,
            rebalance: m.rebalance,
            protocols: m.protocols.iter().map(|p| (&p.0[..], &p.1[..])).collect(),
            assignment: &m.assignment,
        });
        Change::Group {
            id,
            generation: g.generation,
            kind: &g.kind,
            protocol: g.protocol.as_deref(),
            leader: &g.leader,
            time: g.since,
            members: members.collect(),
        }
        .write(&mut w);
        self.record(&w.buf)
    }

    pub(super) fn apply_group(&mut self, change: &Change<'_>, entry: u64) {
        match change {
            Change::Group { id, .. } => {
                let g = self.group(id);
                g.changed = entry;
                g.restore(change);
            }
            Change::NoGroup { id } => {
                self.groups_gone = entry;
                self.remove_group(id);
            }
            Change::Offsets { group, time, list } => {
                let g = if *time == FOLLOWED && group.is_empty() { &mut self.followed } else { self.group(group) };
                g.changed = entry;
                for (at, o) in offsets(list, *time) {
                    g.open.overtake(&at);
                    g.offsets.insert(at, o);
                }
            }
            Change::Positions { producer, epoch, group, time, list } => {
                let now = super::Now { wall: *time, ..self.now };
                self.transactions.took_positions((*producer, *epoch), group, now);
                let g = self.group(group);
                g.changed = entry;
                offsets(list, *time).for_each(|(at, o)| g.open.add(*producer, at, o));
            }
            Change::NoOffsets { group, list } => {
                let g = self.group(group);
                g.changed = entry;
                for (topic, partitions) in list {
                    for at in partitions.iter().map(|p| (*topic, *p)) {
                        g.open.overtake(&at);
                        g.offsets.remove(&at);
                    }
                }
            }
            Change::Consumer { .. } | Change::NoConsumer { .. } => self.apply_consumers(change, entry),
            _ => {}
        }
    }

    /// A transaction has ended, and with it its positions count or go. Whoever asks for them hears that when the end is on the disk.
    pub(super) fn end_positions(&mut self, open: &Open, commit: bool, entry: u64) {
        for id in open.groups.iter().filter(|g| *g.1).map(|g| &**g.0) {
            // The group can have been deleted since then.
            let Some(g) = self.groups.get_mut(id) else { continue };
            g.changed = entry;
            let counts = g.open.end(open.id.0, commit);
            self.spent += counts.len() as u64;
            g.offsets.extend(counts);
        }
    }

    fn remove_group(&mut self, id: &str) {
        let Some(g) = self.groups.remove(id) else { return };
        self.names.remove(id);
        for at in g.members.values().map(|m| m.timer).chain(g.invited.into_values()).chain(g.timer) {
            self.timers.remove(&at);
        }
    }

    /// The offsets of a topic that was deleted mean nothing any more, even if one with the same name comes back.
    pub(super) fn forget_topic(&mut self, id: Uuid) {
        for g in self.groups.values_mut().chain([&mut self.followed]) {
            if !g.offsets.is_empty() {
                g.offsets.retain(|o, _| o.0 != id);
            }
            g.open.forget(id);
        }
    }

    /// The entry in the journal that an answer about this group is based on. If there is no such group, it may have been deleted just now.
    fn group_based_on(&self, id: &str) -> u64 {
        self.groups.get(id).map_or(self.groups_gone, |g| g.changed)
    }

    fn group(&mut self, id: &str) -> &mut Group {
        if !self.groups.contains_key(id) {
            // One with the same name may have been deleted just now.
            let changed = self.groups_gone;
            let name: Arc<str> = id.into();
            self.names.insert(name.clone());
            self.groups.insert(name, Group { changed, ..Default::default() });
        }
        self.groups.get_mut(id).unwrap()
    }

    /// Everything a start needs to know about the groups.
    pub(super) fn write_groups(&self, w: &mut Writer) {
        for (id, g) in self.groups.iter().map(|(id, g)| (&**id, g)).chain([("", &self.followed)]) {
            w.buf.extend_from_slice(&g.stored);
            Core::write_all_consumers(id, g, w);
            let all: Vec<_> = g.offsets.iter().collect();
            // One change has one time, so those with the same time go together.
            for same in all.chunk_by(|a, b| a.1.time == b.1.time).flat_map(|c| c.chunks(OFFSETS)) {
                let list = same.chunk_by(|a, b| a.0.0 == b.0.0).map(|t| {
                    (t[0].0.0, t.iter().map(|(at, o)| (at.1, o.offset, o.epoch, &*o.note)).collect::<Vec<_>>())
                });
                Change::Offsets { group: id, time: same[0].1.time, list: list.collect() }.write(w);
            }
            for (producer, all) in g.open.all() {
                for same in all.chunk_by(|a, b| a.1.time == b.1.time).flat_map(|c| c.chunks(OFFSETS)) {
                    let list = same.chunk_by(|a, b| a.0.0 == b.0.0).map(|t| {
                        (t[0].0.0, t.iter().map(|(at, o)| (at.1, o.offset, o.epoch, &*o.note)).collect::<Vec<_>>())
                    });
                    let (time, list) = (same[0].1.time, list.collect());
                    // The transaction is known already, and says itself which groups it has.
                    Change::Positions { producer, epoch: -1, group: id, time, list }.write(w);
                }
            }
        }
    }

    /// After a start every member has a whole session to show that it is still there.
    ///
    /// A power cut may have taken back the last generations, although their members were told. If the same numbers were given out again, somebody
    /// who missed the new round would look like a part of it, and go on with what now belongs to somebody else. So some numbers are left out.
    pub(super) fn wake_groups(&mut self) {
        let now = self.now.steady;
        for (id, g) in &mut self.groups {
            g.skip = if self.settings.durable { 0 } else { self.random.below(1 << 16) as i32 };
            for (member, m) in &mut g.members.all {
                (m.asks, m.deadline) = (Asks::Done, now + m.session as i64);
                self.counter += 1;
                m.timer = (m.deadline, self.counter);
                self.timers.insert(m.timer, Timer::Session(id.clone(), member.clone()));
            }
        }
        let shared = self.groups.iter().filter(|g| g.1.consumers().is_some());
        for id in shared.map(|g| g.0.clone()).collect::<Vec<_>>() {
            self.wake_consumers(&id);
        }
    }

    // ---- Offsets.

    pub(super) fn commit_offsets(&mut self, call: &Call, r: &OffsetCommitRequest<'_>, out: &mut Out) {
        use offset_commit_response::*;
        let group = self.pass(call).group(Action::Read, r.group_id);
        let follow = r.group_id.is_empty() && self.settings.follower.as_deref() == Some(r.member_id);
        let allowed = if follow { group } else { group.and_then(|_| self.may_commit(call.request.version, r)) };
        let mut sorter = Sorter::new(&self.topics, self.pass(call), group, allowed);
        let topics = r.topics.iter().map(|t| {
            let all = t.partitions.iter().map(|p| {
                (p.partition_index, p.committed_offset, p.committed_leader_epoch, p.committed_metadata.unwrap_or(""))
            });
            let partitions = (sorter.sort(t.name, t.topic_id, all))
                .map(|(partition_index, error_code)| OffsetCommitResponsePartition { partition_index, error_code });
            OffsetCommitResponseTopic { name: t.name, topic_id: t.topic_id, partitions: partitions.collect() }
        });
        let message = OffsetCommitResponse { topics: topics.collect(), ..Default::default() };
        let changes = sorter.changes();
        let after = if changes.is_empty() { self.topics.deleted } else { self.log.added + changes.len() as u64 };
        let time = if follow { FOLLOWED } else { self.now.wall };
        for list in changes {
            self.change(&Change::Offsets { group: r.group_id, time, list });
        }
        self.reply_after(after, call.from, answer(call, &message), out);
    }

    /// The same as a part of a transaction: these positions count when it is committed.
    pub(super) fn commit_in_transaction(&mut self, call: &Call, r: &TxnOffsetCommitRequest<'_>, out: &mut Out) {
        use txn_offset_commit_response::*;
        let (version, pass) = (call.request.version, self.pass(call));
        let (producer, epoch) = (r.producer_id, r.producer_epoch);
        let group = match pass.may(Action::Write, Kind::Transaction, r.transactional_id) {
            true => pass.group(Action::Read, r.group_id),
            false => Err(Error::TransactionNotAllowed),
        };
        let place = Place::Group(r.group_id);
        let allowed = (group.and_then(|_| {
            self.transactions.check(r.transactional_id, (producer, epoch), place, version >= ADDS)?;
            self.may_begin(producer)?;
            self.may_commit_in_transaction(version, r)
        }))
        .map_err(|e| match e {
            Error::InvalidTxnState if version >= ABORTABLE => Error::TransactionAbortable,
            e => e,
        });
        let mut sorter = Sorter::new(&self.topics, pass, group, allowed);
        let topics = r.topics.iter().map(|t| {
            let all = t.partitions.iter().map(|p| {
                (p.partition_index, p.committed_offset, p.committed_leader_epoch, p.committed_metadata.unwrap_or(""))
            });
            let partitions = (sorter.sort(t.name, t.topic_id, all))
                .map(|(partition_index, error_code)| TxnOffsetCommitResponsePartition { partition_index, error_code });
            TxnOffsetCommitResponseTopic { name: t.name, topic_id: t.topic_id, partitions: partitions.collect() }
        });
        let message = TxnOffsetCommitResponse { topics: topics.collect(), ..Default::default() };
        for list in sorter.changes() {
            self.change(&Change::Positions { producer, epoch, group: r.group_id, time: self.now.wall, list });
        }
        // Also an error can come from something that is not on the disk yet.
        self.reply_after(self.log.added, call.from, answer(call, &message), out);
    }

    /// Whether a transaction may bring positions for this group. Older clients do not say who they are, so a round that has not ended is no
    /// reason against it.
    fn may_commit_in_transaction(&self, version: i16, r: &TxnOffsetCommitRequest<'_>) -> Result<(), Error> {
        let (generation, newest) = (r.generation_id_or_member_epoch, version >= TELLS_MORE);
        let Some(g) = self.groups.get(r.group_id) else {
            let unknown = if newest { Error::GroupIdNotFound } else { Error::IllegalGeneration };
            return if generation < 0 { Ok(()) } else { Err(unknown) };
        };
        let nobody = r.member_id.is_empty() && r.group_instance_id.is_none();
        if generation < 0 && (g.is_empty() || nobody) {
            return Ok(());
        }
        if let Some(c) = g.consumers() {
            let old = |e| if e == Error::StaleMemberEpoch && !newest { Error::IllegalGeneration } else { e };
            return c.may_store(r.member_id, generation).map_err(old);
        }
        g.knows(r.member_id, r.group_instance_id)?;
        if generation == g.generation { Ok(()) } else { Err(Error::IllegalGeneration) }
    }

    fn may_commit(&mut self, version: i16, r: &OffsetCommitRequest<'_>) -> Result<(), Error> {
        let (now, generation) = (self.now.steady, r.generation_id_or_member_epoch);
        let Some(g) = self.groups.get_mut(r.group_id) else {
            return if generation < 0 { Ok(()) } else { Err(Error::IllegalGeneration) };
        };
        // Tools, and consumers that choose their partitions themselves, belong to no generation.
        if generation < 0 && g.is_empty() {
            return Ok(());
        }
        if let Some(c) = g.consumers() {
            let allowed = c.may_store(r.member_id, generation);
            // Older versions of the request have no word for an epoch that is over.
            return allowed
                .map_err(|e| if version < 9 && e == Error::StaleMemberEpoch { Error::UnsupportedVersion } else { e });
        }
        g.knows(r.member_id, r.group_instance_id)?;
        if generation != g.generation {
            return Err(Error::IllegalGeneration);
        }
        let m = g.members.get_mut(r.member_id).unwrap();
        m.deadline = now + m.session as i64;
        if g.phase == Phase::Assigning { Err(Error::RebalanceInProgress) } else { Ok(()) }
    }

    pub(super) fn fetch_offsets(&mut self, call: &Call, r: &OffsetFetchRequest<'_>, out: &mut Out) {
        use offset_fetch_response::*;
        let (topics, pass) = (&self.topics, self.pass(call));
        let may_see = |name: &str| pass.may(Action::Describe, Kind::Topic, name);
        let mut count = 0;
        let follow = call.request.version < 8 && self.settings.follower.as_deref() == Some(r.group_id);
        let message = if call.request.version >= 8 {
            let groups = r.groups.iter().map(|asked| {
                let g = self.groups.get(asked.group_id);
                // Only a member of the new kind of group says who it is.
                let known = |c: &members::Members| c.may_store(asked.member_id.unwrap_or(""), asked.member_epoch);
                let names_itself = asked.member_id.is_some() || asked.member_epoch >= 0;
                let refused = || g.and_then(Group::consumers).filter(|_| names_itself).and_then(|c| known(c).err());
                let refused = pass.group(Action::Describe, asked.group_id).err().or_else(refused);
                if let Some(e) = refused {
                    let (group_id, error_code) = (asked.group_id, e.code());
                    return OffsetFetchResponseGroup { group_id, error_code, ..Default::default() };
                }
                let topics = match &asked.topics {
                    None => g.map_or(Vec::new(), |g| all_offsets(topics, g, r.require_stable, may_see)),
                    Some(list) => {
                        let one = |t: &offset_fetch_request::OffsetFetchRequestTopics<'_>| {
                            let topic = pass.check(Action::Describe, t.name, topics.find(t.name, t.topic_id));
                            some_offsets(g, r.require_stable, topic, &t.partition_indexes)
                        };
                        let named = |t| (one(t), t);
                        let all = list.iter().map(named).map(|(partitions, t)| OffsetFetchResponseTopics {
                            name: t.name,
                            topic_id: t.topic_id,
                            partitions,
                        });
                        all.collect()
                    }
                };
                count += topics.iter().map(|t| t.partitions.len()).sum::<usize>();
                OffsetFetchResponseGroup { group_id: asked.group_id, topics, ..Default::default() }
            });
            OffsetFetchResponse { groups: groups.collect(), ..Default::default() }
        } else {
            let g = if follow { Some(&self.followed) } else { self.groups.get(r.group_id) };
            let refused = pass.group(Action::Describe, r.group_id);
            let list: Vec<(&str, Vec<_>)> = match &r.topics {
                None => (g.filter(|_| refused.is_ok()))
                    .map_or(Vec::new(), |g| all_offsets(topics, g, r.require_stable, may_see))
                    .into_iter()
                    .map(|t| (t.name, t.partitions))
                    .collect(),
                Some(t) => {
                    let one = |t: &offset_fetch_request::OffsetFetchRequestTopic<'_>| {
                        let topic = || pass.check(Action::Describe, t.name, topics.find(t.name, Uuid::ZERO));
                        some_offsets(g, r.require_stable, refused.and_then(|_| topic()), &t.partition_indexes)
                    };
                    t.iter().map(|t| (t.name, one(t))).collect()
                }
            };
            let topics = list.into_iter().map(|(name, partitions)| {
                count += partitions.len();
                OffsetFetchResponseTopic {
                    name,
                    partitions: partitions
                        .into_iter()
                        .map(|p| OffsetFetchResponsePartition {
                            partition_index: p.partition_index,
                            committed_offset: p.committed_offset,
                            committed_leader_epoch: p.committed_leader_epoch,
                            metadata: p.metadata,
                            error_code: p.error_code,
                        })
                        .collect(),
                }
            });
            let error_code = refused.err().map_or(0, |e| e.code());
            OffsetFetchResponse { topics: topics.collect(), error_code, ..Default::default() }
        };
        let asked = r.groups.iter().map(|g| g.group_id).chain([r.group_id]);
        let changed =
            if follow { self.followed.changed } else { asked.map(|g| self.group_based_on(g)).max().unwrap_or(0) };
        let after = changed.max(self.topics.deleted);
        let answer = answer(call, &message);
        self.spent += count as u64;
        self.reply_after(after, call.from, answer, out);
    }

    pub(super) fn delete_offsets(&mut self, call: &Call, r: &OffsetDeleteRequest<'_>, out: &mut Out) {
        use offset_delete_response::*;
        let (group, pass) = (self.groups.get(r.group_id), self.pass(call));
        let error = match group {
            _ if !pass.may(Action::Delete, Kind::Group, r.group_id) => Error::GroupNotAllowed,
            None => Error::GroupIdNotFound,
            // What members of another kind read is not known.
            Some(g) if g.phase != Phase::Empty && &*g.kind != CONSUMER => Error::NonEmptyGroup,
            _ => Error::None,
        };
        let (mut topics, mut list) = (Vec::new(), Vec::new());
        // The topics that members may still be reading.
        let reads = group.filter(|g| !g.is_empty()).map(Group::topics);
        for t in r.topics.iter().filter(|_| error == Error::None) {
            let topic = pass.check(Action::Read, t.name, self.topics.find(t.name, Uuid::ZERO));
            let read = topic.is_ok() && reads.as_ref().is_some_and(|r| r.as_ref().is_none_or(|r| r.contains(t.name)));
            let check = |p: &offset_delete_request::OffsetDeleteRequestPartition| {
                let error = match topic {
                    Err(e) => e,
                    Ok(x) if !(0..x.count() as i32).contains(&p.partition_index) => Error::UnknownTopicOrPartition,
                    Ok(_) if read => Error::GroupSubscribedToTopic,
                    Ok(_) => Error::None,
                };
                OffsetDeleteResponsePartition { partition_index: p.partition_index, error_code: error.code() }
            };
            let partitions: Vec<_> = t.partitions.iter().map(check).collect();
            let good: Vec<i32> = partitions.iter().filter(|p| p.error_code == 0).map(|p| p.partition_index).collect();
            if let Ok(x) = topic
                && !good.is_empty()
            {
                list.push((x.id, good));
            }
            topics.push(OffsetDeleteResponseTopic { name: t.name, partitions });
        }
        let answer = answer(call, &OffsetDeleteResponse { error_code: error.code(), topics, ..Default::default() });
        let mut after = self.group_based_on(r.group_id).max(self.topics.deleted);
        if !list.is_empty() {
            self.change(&Change::NoOffsets { group: r.group_id, list });
            after = self.log.added;
        }
        self.reply_after(after, call.from, answer, out);
    }

    /// Groups that read a topic begin with the first record of its new partitions. Without this their consumers would find no offset there, and
    /// those that are set to begin with the newest record would skip everything that arrived before they noticed the partition.
    pub(super) fn welcome(&mut self, topic: Uuid, name: &str, new: Range<i32>) {
        let reads = |g: &Group| {
            g.offsets.range((topic, 0)..=(topic, i32::MAX)).next().is_some()
                || g.open.about(topic)
                || g.topics().is_some_and(|t| t.contains(name))
        };
        let mut all: Vec<Arc<str>> = self.groups.iter().filter(|g| reads(g.1)).map(|g| g.0.clone()).collect();
        all.sort_unstable();
        let (time, new) = (self.now.wall, new.map(|p| (p, 0, -1, "")).collect::<Vec<_>>());
        for group in &all {
            for some in new.chunks(OFFSETS) {
                self.change(&Change::Offsets { group, time, list: vec![(topic, some.to_vec())] });
            }
        }
    }

    // ---- Looking after the groups.

    /// Use the same ordered names as the metrics. The cursor also works if the last group has since gone.
    pub(super) fn list_groups(&mut self, from: super::Address, range: Option<(Arc<str>, Arc<str>)>, out: &mut Out) {
        use std::ops::Bound::Included;
        let (start, end) = match range {
            Some((last, end)) => (Excluded(last), Included(end)),
            None => (Unbounded, self.names.last().cloned().map_or(Unbounded, Included)),
        };
        let mut after = self.groups_gone;
        let mut list = Vec::new();
        for id in self.names.range((start, end.clone())).take(super::look::MOST) {
            let g = &self.groups[id];
            after = after.max(g.changed);
            list.push(Listed {
                id: id.clone(),
                protocol: g.kind.clone(),
                state: g.state(),
                kind: if g.consumers().is_some() { "Consumer" } else { "Classic" },
            });
        }
        self.spent += list.len() as u64;
        let more = match (list.last(), end) {
            (Some(last), Included(end)) if list.len() == super::look::MOST && last.id < end => {
                Some((last.id.clone(), end))
            }
            _ => None,
        };
        self.reply_after(after, from, Answer::Listed(list, more), out);
    }

    pub(super) fn describe_groups(&mut self, call: &Call, r: &DescribeGroupsRequest<'_>, out: &mut Out) {
        use describe_groups_response::*;
        let (mut groups, pass, asked) = (Vec::new(), self.pass(call), r.include_authorized_operations);
        for id in &r.groups {
            if let Err(e) = pass.group(Action::Describe, id) {
                groups.push(DescribedGroup { error_code: e.code(), group_id: id, ..Default::default() });
                continue;
            }
            let Some(g) = self.groups.get(*id).filter(|g| g.consumers().is_none()) else {
                // Before there was an error for it, a group that does not exist was called dead.
                let error = if call.request.version >= 6 { Error::GroupIdNotFound } else { Error::None };
                groups.push(DescribedGroup {
                    error_code: error.code(),
                    error_message: error.message(),
                    group_id: id,
                    group_state: "Dead",
                    authorized_operations: pass.actions(asked && error == Error::None, Kind::Group, id),
                    ..Default::default()
                });
                continue;
            };
            let protocol = g.protocol.as_deref().filter(|_| g.phase == Phase::Stable).unwrap_or("");
            let members = g.members.iter().map(|(id, m)| DescribedGroupMember {
                member_id: id,
                group_instance_id: m.instance.as_deref(),
                client_id: &m.client,
                client_host: &m.host,
                member_metadata: m.metadata(protocol).map_or(&[], |b| b),
                member_assignment: if g.phase == Phase::Stable { &m.assignment } else { &[] },
            });
            groups.push(DescribedGroup {
                group_id: id,
                group_state: g.phase.name(),
                protocol_type: &g.kind,
                protocol_data: protocol,
                members: members.collect(),
                authorized_operations: pass.actions(asked, Kind::Group, id),
                ..Default::default()
            });
        }
        let after = r.groups.iter().map(|g| self.group_based_on(g)).max().unwrap_or(0);
        let answer = answer(call, &DescribeGroupsResponse { groups, ..Default::default() });
        self.reply_after(after, call.from, answer, out);
    }

    pub(super) fn delete_groups(&mut self, call: &Call, r: &DeleteGroupsRequest<'_>, out: &mut Out) {
        use delete_groups_response::*;
        let (mut results, mut after) = (Vec::new(), 0);
        for id in &r.groups_names {
            let error = match self.groups.get(*id) {
                _ if !self.pass(call).may(Action::Delete, Kind::Group, id) => Error::GroupNotAllowed,
                None => {
                    after = after.max(self.groups_gone);
                    Error::GroupIdNotFound
                }
                Some(g) if !g.is_empty() => Error::NonEmptyGroup,
                Some(_) => {
                    self.change(&Change::NoGroup { id });
                    after = self.log.added;
                    Error::None
                }
            };
            results.push(DeletableGroupResult {
                group_id: id,
                error_code: error.code(),
                error_message: error.message(),
            });
        }
        let answer = answer(call, &DeleteGroupsResponse { results, ..Default::default() });
        self.reply_after(after, call.from, answer, out);
    }

    /// Forgets offsets that are of no use any more, and groups with nothing left in them.
    ///
    /// Kafka forgets the offsets of a group that was away for a week, and those of a topic that nobody in the group reads for a week. When its
    /// consumers come back they skip records or read them again, although the records are still there. Here an offset stays for as long as the
    /// records after it do.
    pub(super) fn check_groups(&mut self) {
        let old = self.now.wall - FORGET;
        let (mut offsets, mut groups) = (Vec::new(), Vec::new());
        for (id, g) in &self.groups {
            let empty = g.is_empty();
            // While its members join, nobody knows what they will read.
            let read = if g.phase == Phase::Stable || g.consumers().is_some() { g.topics() } else { None };
            let useless = |&(topic, partition): &(Uuid, i32), o: &Offset| {
                // Taking it away would take away what a transaction has for it, too.
                if g.open.holds(&(topic, partition)) {
                    return false;
                }
                let Some(t) = self.topics.with_id(topic) else { return true };
                let part = t.slot(partition).and_then(|s| self.partition(s));
                let away = if empty { g.since < old } else { read.as_ref().is_some_and(|r| !r.contains(&*t.name)) };
                away && part.is_none_or(|p| o.offset < p.start)
            };
            let mut gone: Vec<(Uuid, Vec<i32>)> = Vec::new();
            for (at, _) in g.offsets.iter().filter(|(at, o)| o.time < old && useless(at, o)) {
                match gone.last_mut().filter(|l| l.0 == at.0) {
                    Some(l) => l.1.push(at.1),
                    None => gone.push((at.0, vec![at.1])),
                }
            }
            let unused = empty && g.invited.is_empty() && g.open.is_empty();
            if unused && gone.iter().map(|l| l.1.len()).sum::<usize>() == g.offsets.len() {
                let never_stored = g.stored.is_empty() && g.offsets.is_empty() && g.consumers().is_none();
                groups.push((id.clone(), never_stored));
            } else if !gone.is_empty() {
                offsets.push((id.clone(), gone));
            }
        }
        for (group, list) in offsets {
            self.change(&Change::NoOffsets { group: &group, list });
        }
        for (id, never_stored) in groups {
            if never_stored {
                self.remove_group(&id);
            } else {
                self.change(&Change::NoGroup { id: &id });
            }
        }
    }
}

/// The positions of a change, each with its place.
fn offsets<'a>(list: &'a List<'_>, time: i64) -> impl Iterator<Item = ((Uuid, i32), Offset)> + 'a {
    list.iter().flat_map(move |(topic, all)| {
        let one = move |p: &Position<'_>| ((*topic, p.0), Offset { offset: p.1, epoch: p.2, note: p.3.into(), time });
        all.iter().map(one)
    })
}

fn one<'a>(partition: i32, o: &'a Offset) -> offset_fetch_response::OffsetFetchResponsePartitions<'a> {
    offset_fetch_response::OffsetFetchResponsePartitions {
        partition_index: partition,
        committed_offset: o.offset,
        committed_leader_epoch: o.epoch,
        metadata: Some(&o.note),
        ..Default::default()
    }
}

/// Somebody who only wants positions that stay as they are has to ask again, because a transaction can still change this one.
fn undecided<'a>(partition_index: i32) -> offset_fetch_response::OffsetFetchResponsePartitions<'a> {
    offset_fetch_response::OffsetFetchResponsePartitions {
        partition_index,
        committed_offset: -1,
        committed_leader_epoch: -1,
        metadata: Some(""),
        error_code: Error::UnstableOffsetCommit.code(),
    }
}

/// Every offset that a group has, except in topics that the client may not see.
fn all_offsets<'a>(
    topics: &'a Topics,
    g: &'a Group,
    stable: bool,
    may_see: impl Fn(&str) -> bool,
) -> Vec<offset_fetch_response::OffsetFetchResponseTopics<'a>> {
    let all: Vec<_> = g.offsets.iter().collect();
    let topic = |t: &[(&(Uuid, i32), &'a Offset)]| offset_fetch_response::OffsetFetchResponseTopics {
        name: name(topics, t[0].0.0),
        topic_id: t[0].0.0,
        partitions: t
            .iter()
            .map(|(at, o)| if stable && g.open.holds(at) { undecided(at.1) } else { one(at.1, o) })
            .collect(),
    };
    all.chunk_by(|a, b| a.0.0 == b.0.0).map(topic).filter(|t| may_see(t.name)).collect()
}

fn some_offsets<'a>(
    g: Option<&'a Group>,
    stable: bool,
    topic: Result<&Topic, Error>,
    partitions: &[i32],
) -> Vec<offset_fetch_response::OffsetFetchResponsePartitions<'a>> {
    let topic = topic.map(|t| t.id);
    // Asking for an id that does not exist is an error, asking for a name is not.
    let error_code = topic.err().filter(|e| *e != Error::UnknownTopicOrPartition).map_or(0, |e| e.code());
    let open = |p: &i32| stable && g.is_some_and(|g| topic.is_ok_and(|t| g.open.holds(&(t, *p))));
    let find = |p: &i32| match topic.ok().and_then(|t| g?.offsets.get(&(t, *p))) {
        _ if open(p) => undecided(*p),
        Some(o) => one(*p, o),
        None => offset_fetch_response::OffsetFetchResponsePartitions {
            partition_index: *p,
            committed_offset: -1,
            committed_leader_epoch: -1,
            metadata: Some(""),
            error_code,
        },
    };
    partitions.iter().map(find).collect()
}

#[test]
fn a_private_position_survives_a_snapshot_but_not_topic_deletion() {
    use crate::{core::Settings, journal::Journal};
    let new = || {
        let settings = Settings::default();
        let journal = Arc::new(Journal::new(settings.shape(), 1, 0, Default::default()));
        Core::new(settings, journal)
    };
    let mut core = new();
    let id = Uuid([42; 16]);
    core.topics.add(id, "test", vec![], (0, 1), 0);
    for (time, end) in [(FOLLOWED, 17), (1, 23)] {
        let list = vec![(id, vec![(0, end, -1, "source")])];
        core.apply_group(&Change::Offsets { group: "", time, list }, 1);
    }
    let mut other = new();
    other.restore(&core.snapshot()).unwrap();
    assert_eq!(other.groups.len(), 1);
    assert_eq!(other.groups[""].offsets[&(id, 0)].offset, 23);
    let private = &other.followed.offsets[&(id, 0)];
    assert_eq!((private.offset, &*private.note), (17, "source"));
    other.forget_topic(id);
    assert!(other.followed.offsets.is_empty());
}

#[test]
fn listing_groups_resumes_by_name_and_waits_for_the_journal() {
    use crate::{
        buf::Buf,
        core::{Address, Event, Settings, look::MOST},
        front::State,
        journal::Journal,
        protocol::request::{Request, ask, hear},
    };
    let settings = Settings::default();
    let journal = Arc::new(Journal::new(settings.shape(), 1, 0, Default::default()));
    let mut core = Core::new(settings, journal);
    let count = 2 * MOST + 3;
    for i in (0..count).rev() {
        core.group(&format!("{i:06}"));
    }
    let to = Address::default();
    let peer = Arc::new(Peer::new("local".into(), ("here".into(), 9092)));
    let mut front = core.front(count);
    let request = ListGroupsRequest { states_filter: vec!["empty"], types_filter: vec!["CLASSIC"] };
    let frame = ask(&request, 5, 42, "test");
    let request = Request::read(Arc::new(Buf::copy(&frame[4..]))).unwrap();
    let mut state = front.begin(to, &peer, request);
    let mut out = Out::default();
    let mut turns = 0;
    while let Some(Event::Ask(_, ask)) = front.events.pop() {
        let before = core.spent;
        core.ask(to, ask, &mut out);
        assert!(core.spent - before <= super::EVENT + MOST as u64);
        let answer = out.replies.pop().unwrap().answer;
        if turns == 0 {
            core.remove_group(&format!("{:06}", MOST - 1));
            core.group("later");
        }
        turns += 1;
        front.go_on(&mut state, to, answer);
    }
    assert_eq!(turns, count.div_ceil(MOST));
    let State::Ready(Answer::Bytes(bytes)) = state else { panic!("incomplete group list") };
    let (id, r) = hear::<ListGroupsResponse>(&bytes[4..], 5).unwrap();
    assert_eq!((id, r.groups.len()), (42, count));
    for (i, group) in r.groups.iter().enumerate() {
        assert_eq!(group.group_id, format!("{i:06}"));
    }

    core.group("000001").changed = core.log.durable + 1;
    core.list_groups(to, None, &mut out);
    assert!(out.replies.is_empty());
    assert_eq!(core.held.len(), 1);
}
