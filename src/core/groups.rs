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
use super::{
    Answer, Asked, Call, Core, Out, Timer, answer,
    change::{self, Change},
    topics::Topics,
};
use crate::protocol::{
    error::Error,
    messages::*,
    wire::{Reader, Uuid, Writer},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::{Range, RangeInclusive},
    sync::Arc,
};

/// The shortest and the longest session a member can ask for, in milliseconds. The same as in Kafka.
const SESSION: RangeInclusive<i32> = 6_000..=1_800_000;
/// When a member joins an empty group, others are probably on their way. The group begins once nobody came for a while: at least the first of
/// these times, and longer if it took longer until now. The second is the end of it, and the time that Kafka always waits.
const QUIET: i64 = 100;
const GATHER: i64 = 3_000;
/// Most bytes of text that can be stored with an offset, and most offsets in one change.
const NOTE: usize = 4096;
const OFFSETS: usize = 1000;
/// An offset that nobody used for this many milliseconds may be forgotten: seven days, as in Kafka. See `check_groups`.
const FORGET: i64 = 7 * 86_400_000;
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

#[derive(Default)]
struct Member {
    /// A name that the member keeps when its program starts again. Then it gets back what it had, without a new round.
    instance: Option<String>,
    client: String,
    host: String,
    /// How long it may be silent, and how long it may take to join again.
    session: i32,
    rebalance: i32,
    protocols: Vec<(String, Vec<u8>)>,
    assignment: Vec<u8>,
    /// Its request that waits, until everybody has joined or until the leader has decided.
    waits: Option<(Step, Asked)>,
    /// It asked what to read in this generation.
    synced: bool,
    /// Without a sign of life until then it is out.
    deadline: i64,
}

impl Member {
    fn new(r: &JoinGroupRequest<'_>, call: &Call) -> Member {
        Member {
            instance: r.group_instance_id.map(String::from),
            client: call.request.client().into(),
            host: call.peer.host.clone(),
            session: r.session_timeout_ms,
            // The first version of the request has no time of its own for this.
            rebalance: if r.rebalance_timeout_ms < 0 { r.session_timeout_ms } else { r.rebalance_timeout_ms },
            protocols: r.protocols.iter().map(|p| (p.name.into(), p.metadata.into())).collect(),
            waits: Some((Step::Join, call.asked())),
            ..Default::default()
        }
    }

    fn is(&self, step: Step) -> bool {
        self.waits.is_some_and(|w| w.0 == step)
    }

    /// What it says about itself for this protocol, such as the topics it reads.
    fn metadata(&self, protocol: &str) -> &[u8] {
        self.protocols.iter().find(|p| p.0 == protocol).map_or(&[], |p| &p.1)
    }
}

#[derive(Default)]
pub struct Group {
    phase: Phase,
    /// The type of protocol. Empty for a group that only stores offsets.
    kind: String,
    generation: i32,
    /// Numbers that the next generation leaves out. See `wake_groups`.
    skip: i32,
    protocol: Option<String>,
    leader: Arc<str>,
    members: BTreeMap<Arc<str>, Member>,
    /// Ids given to clients that have to join again with them.
    invited: BTreeSet<Arc<str>>,
    /// The number of the last wait for the whole group, so that the timer of an earlier one does nothing. A group can be deleted and come back
    /// while such a timer still runs, so no number is used twice.
    round: u64,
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
}

struct Offset {
    offset: i64,
    epoch: i32,
    note: Box<str>,
    time: i64,
}

impl Group {
    fn with_instance(&self, instance: &str) -> Option<&Arc<str>> {
        self.members.iter().find(|m| m.1.instance.as_deref() == Some(instance)).map(|m| m.0)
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
            return !r.protocol_type.is_empty() && !r.protocols.is_empty();
        }
        self.kind == r.protocol_type
            && r.protocols.iter().any(|p| self.members.values().all(|m| m.protocols.iter().any(|x| x.0 == p.name)))
    }

    /// The protocol that everybody knows and most members like best.
    fn vote(&self) -> String {
        let mut votes: BTreeMap<&str, usize> = BTreeMap::new();
        for m in self.members.values() {
            let known = |name: &str| self.members.values().all(|m| m.protocols.iter().any(|p| p.0 == name));
            if let Some(p) = m.protocols.iter().find(|p| known(&p.0)) {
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
        self.gathers.is_none() && self.invited.is_empty() && self.members.values().all(|m| m.is(Step::Join))
    }

    fn next_generation(&mut self) {
        self.generation = self.generation.checked_add(1 + std::mem::take(&mut self.skip)).unwrap_or(1);
    }

    /// The topics its members read, if that can be found out.
    fn topics(&self) -> Option<BTreeSet<&str>> {
        if self.kind != CONSUMER {
            return None;
        }
        let mut all = BTreeSet::new();
        for m in self.members.values() {
            // They say the same in every protocol, so before one is chosen any will do.
            let about = self.protocol.as_deref().or(m.protocols.first().map(|p| &p.0[..])).unwrap_or("");
            let mut r = Reader::new(m.metadata(about));
            r.i16().ok()?;
            all.extend(r.list(false, |r| r.str(false)).ok()?);
        }
        Some(all)
    }

    /// Whether a member may still be reading this topic.
    fn reads(&self, topic: &str) -> bool {
        self.phase != Phase::Empty && self.topics().is_none_or(|t| t.contains(topic))
    }

    /// The answer to a member that has joined. Only the leader learns who the others are.
    fn joined(&self, id: &str, asked: Asked) -> Answer {
        asked.answer(&JoinGroupResponse {
            generation_id: self.generation,
            protocol_type: Some(&self.kind),
            protocol_name: Some(self.protocol.as_deref().unwrap_or("")),
            leader: &self.leader,
            member_id: id,
            members: if *self.leader == *id { self.everybody() } else { Vec::new() },
            ..Default::default()
        })
    }

    fn everybody(&self) -> Vec<join_group_response::JoinGroupResponseMember<'_>> {
        self.members
            .iter()
            .map(|(id, m)| join_group_response::JoinGroupResponseMember {
                member_id: id,
                group_instance_id: m.instance.as_deref(),
                metadata: m.metadata(self.protocol.as_deref().unwrap_or("")),
            })
            .collect()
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
        self.stored = w.buf;
        (self.generation, self.since) = (*generation, *time);
        (self.kind, self.protocol, self.leader) = ((*kind).into(), protocol.map(String::from), (*leader).into());
        let mut old = std::mem::take(&mut self.members);
        for m in members {
            let (id, before) = old.remove_entry(m.id).unwrap_or_else(|| (m.id.into(), Member::default()));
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
            self.members.insert(id, member);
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
            self.reply(call.from, not_joined(call.asked(), error, &id), out);
        }
    }

    /// An error comes with the member id that belongs into the answer.
    fn join(&mut self, call: &Call, r: &JoinGroupRequest<'_>, out: &mut Out) -> Result<(), (Error, Arc<str>)> {
        let given: Arc<str> = r.member_id.into();
        let no = |e: Error| (e, given.clone());
        if r.group_id.is_empty() {
            return Err(no(Error::InvalidGroupId));
        }
        if !SESSION.contains(&r.session_timeout_ms) {
            return Err(no(Error::InvalidSessionTimeout));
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
        if given.is_empty() {
            if let Some(old) = r.group_instance_id.and_then(|i| g.with_instance(i)).cloned() {
                self.replace(&id, &old, new, call, r, out);
            } else if r.group_instance_id.is_none() && call.request.version >= 4 {
                // The client may never see this answer. Then its id is forgotten, and no member that does not exist holds up the group.
                g.invited.insert(new.clone());
                self.timer(r.session_timeout_ms as i64, Timer::Invited(id, new.clone()));
                return Err((Error::MemberIdRequired, new));
            } else {
                self.enter(&id, new, call, r, out);
            }
        } else if g.invited.remove(&given) {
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
        g.members.insert(new.clone(), Member::new(r, call));
        g.came = true;
        self.timer(r.session_timeout_ms as i64, Timer::Session(id.clone(), new));
        self.gather(id, out);
    }

    /// A member joins that belongs to the group already.
    fn rejoin(&mut self, id: &Arc<str>, member: &Arc<str>, call: &Call, r: &JoinGroupRequest<'_>, out: &mut Out) {
        let g = self.groups.get_mut(id).unwrap();
        let m = g.members.get_mut(member).unwrap();
        let next = Member::new(r, call);
        let again = match g.phase {
            Phase::Joining => true,
            Phase::Assigning => m.protocols != next.protocols,
            // The leader joins again when topics have changed, and then somebody has to decide again.
            _ => m.protocols != next.protocols || g.leader == *member,
        };
        if !again {
            // It did not get the last answer.
            let answer = g.joined(member, call.asked());
            return self.reply(call.from, answer, out);
        }
        let assignment = std::mem::take(&mut m.assignment);
        let old = std::mem::replace(m, Member { assignment, ..next });
        if let Some((step, asked)) = old.waits {
            self.reply(asked.from, refused(step, asked, Error::RebalanceInProgress, member), out);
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
        let g = self.groups.get_mut(id).unwrap();
        let before = g.members.remove(old).unwrap();
        let leads = g.leader == *old;
        if leads {
            g.leader = new.clone();
        }
        g.members.insert(new.clone(), Member { assignment: before.assignment, synced: true, ..Member::new(r, call) });
        let same = g.phase == Phase::Stable && Some(g.vote()) == g.protocol;
        self.timer(r.session_timeout_ms as i64, Timer::Session(id.clone(), new.clone()));
        if let Some((step, asked)) = before.waits {
            self.reply(asked.from, refused(step, asked, Error::FencedInstanceId, old), out);
        }
        if !same || !self.store(id) {
            return self.gather(id, out);
        }
        // Nothing changes for the others, so the group simply goes on.
        let (now, asked) = (self.now.steady, call.asked());
        let g = self.groups.get_mut(id).unwrap();
        let m = g.members.get_mut(&new).unwrap();
        (m.waits, m.deadline) = (None, now + m.session as i64);
        let answer = if asked.version >= 9 && leads {
            asked.answer(&JoinGroupResponse {
                generation_id: g.generation,
                protocol_type: Some(&g.kind),
                protocol_name: g.protocol.as_deref(),
                leader: &new,
                // It learns that it is the leader, but there is nothing to decide.
                skip_assignment: true,
                member_id: &new,
                members: g.everybody(),
                ..Default::default()
            })
        } else {
            asked.answer(&JoinGroupResponse {
                generation_id: g.generation,
                protocol_type: Some(&g.kind),
                protocol_name: g.protocol.as_deref(),
                // An older client would decide again if it was told that it is the leader.
                leader: if leads { old } else { &g.leader },
                member_id: &new,
                ..Default::default()
            })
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
            self.counter += 1;
            g.round = self.counter;
            let (after, timer) = (if first { QUIET } else { g.patience() }, Timer::Joining(id.clone(), g.round));
            let waiting: Vec<Asked> =
                g.members.values_mut().filter_map(|m| m.waits.take_if(|w| w.0 == Step::Sync)).map(|w| w.1).collect();
            self.timer(after, timer);
            for asked in waiting {
                self.reply(asked.from, not_assigned(asked, Error::RebalanceInProgress), out);
            }
        }
        if self.groups[id].complete() {
            self.begin(id, out);
        }
    }

    /// The time for joining is over.
    pub(super) fn joining_ends(&mut self, id: &Arc<str>, round: u64, out: &mut Out) {
        let now = self.now.steady;
        let Some(g) = self.groups.get_mut(id).filter(|g| g.round == round && g.phase == Phase::Joining) else { return };
        if let Some(begin) = g.gathers {
            let passed = now - begin;
            if (std::mem::take(&mut g.came) || !g.invited.is_empty()) && passed < GATHER {
                return self.timer(passed.max(QUIET).min(GATHER - passed), Timer::Joining(id.clone(), round));
            }
            g.gathers = None;
        }
        self.begin(id, out);
    }

    /// A new generation, of all members that have joined.
    fn begin(&mut self, id: &Arc<str>, out: &mut Out) {
        let now = self.now;
        let g = self.groups.get_mut(id).unwrap();
        // One with a name of its own may come back, so it keeps its place until its session is over.
        g.members.retain(|_, m| m.is(Step::Join) || m.instance.is_some() && m.deadline > now.steady);
        self.counter += 1;
        g.round = self.counter;
        let Some(first) = g.members.iter().find(|m| m.1.is(Step::Join)).map(|m| m.0.clone()) else {
            if g.members.is_empty() {
                g.next_generation();
                (g.phase, g.protocol, g.leader, g.since) = (Phase::Empty, None, "".into(), now.wall);
                self.store(id);
            } else {
                // Nobody is there who could decide.
                let (after, timer) = (g.patience(), Timer::Joining(id.clone(), g.round));
                self.timer(after, timer);
            }
            return;
        };
        if !g.members.get(&g.leader).is_some_and(|m| m.is(Step::Join)) {
            g.leader = first;
        }
        g.next_generation();
        (g.phase, g.protocol) = (Phase::Assigning, Some(g.vote()));
        let mut waiting = Vec::new();
        for (id, m) in &mut g.members {
            m.synced = false;
            // Whoever is silent gets no more time because of the others.
            if let Some((_, asked)) = m.waits.take() {
                m.deadline = now.steady + m.session as i64;
                waiting.push((id.clone(), asked));
            }
        }
        let answers: Vec<_> = waiting.into_iter().map(|(id, asked)| (asked.from, g.joined(&id, asked))).collect();
        let (after, timer) = (g.patience(), Timer::Assigning(id.clone(), g.round));
        self.timer(after, timer);
        for (to, answer) in answers {
            self.reply(to, answer, out);
        }
    }

    // ---- Assigning.

    pub(super) fn sync_group(&mut self, call: &Call, r: &SyncGroupRequest<'_>, out: &mut Out) {
        if let Err(e) = self.sync(call, r, out) {
            self.reply(call.from, not_assigned(call.asked(), e), out);
        }
    }

    fn sync(&mut self, call: &Call, r: &SyncGroupRequest<'_>, out: &mut Out) -> Result<(), Error> {
        let (now, asked) = (self.now.steady, call.asked());
        let g = self.groups.get_mut(r.group_id).ok_or(Error::UnknownMember)?;
        g.knows(r.member_id, r.group_instance_id)?;
        if r.generation_id != g.generation {
            return Err(Error::IllegalGeneration);
        }
        if r.protocol_type.is_some_and(|t| t != g.kind)
            || r.protocol_name.is_some_and(|n| g.protocol.as_deref() != Some(n))
        {
            return Err(Error::InconsistentGroupProtocol);
        }
        let m = g.members.get_mut(r.member_id).unwrap();
        match g.phase {
            Phase::Empty => return Err(Error::UnknownMember),
            Phase::Joining => return Err(Error::RebalanceInProgress),
            Phase::Stable => {
                (m.synced, m.deadline) = (true, now + m.session as i64);
                let (after, answer) = (g.changed, g.assigned(&g.members[r.member_id], asked));
                self.reply_after(after, asked.from, answer, out);
                return Ok(());
            }
            Phase::Assigning => {}
        }
        m.synced = true;
        if let Some((_, asked)) = m.waits.replace((Step::Sync, asked)) {
            self.reply(asked.from, not_assigned(asked, Error::RebalanceInProgress), out);
        }
        let g = self.groups.get_mut(r.group_id).unwrap();
        if *g.leader != *r.member_id {
            return Ok(());
        }
        // The leader has decided.
        g.members.values_mut().for_each(|m| m.assignment.clear());
        for a in &r.assignments {
            if let Some(m) = g.members.get_mut(a.member_id) {
                m.assignment = a.assignment.into();
            }
        }
        let id: Arc<str> = r.group_id.into();
        let stored = self.store(&id);
        let g = self.groups.get_mut(&id).unwrap();
        let (after, mut waiting) = (g.changed, Vec::new());
        for (id, m) in &mut g.members {
            if let Some((_, asked)) = m.waits.take() {
                m.deadline = now + m.session as i64;
                waiting.push((id.clone(), asked));
            }
        }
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

    /// Whoever has not asked by now what to read is out.
    pub(super) fn assigning_ends(&mut self, id: &Arc<str>, round: u64, out: &mut Out) {
        let Some(g) = self.groups.get_mut(id).filter(|g| g.round == round) else { return };
        let all = g.members.len();
        g.members.retain(|_, m| m.synced);
        if g.members.len() < all {
            self.gather(id, out);
        }
    }

    // ---- Staying and leaving.

    pub(super) fn heartbeat(&mut self, call: &Call, r: &HeartbeatRequest<'_>, out: &mut Out) {
        let error = self.alive(r).err().unwrap_or(Error::None);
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
            m.deadline = now + m.session as i64;
        }
        if m.deadline > now {
            let left = m.deadline - now;
            return self.timer(left, Timer::Session(id.clone(), member.clone()));
        }
        self.leave(id, member, out);
    }

    /// Somebody who got an id never came back with it.
    pub(super) fn invitation_ends(&mut self, id: &Arc<str>, member: &Arc<str>, out: &mut Out) {
        if let Some(g) = self.groups.get_mut(id)
            && g.invited.remove(member)
            && g.phase == Phase::Joining
        {
            self.gather(id, out);
        }
    }

    fn leave(&mut self, id: &Arc<str>, member: &str, out: &mut Out) {
        let Some(m) = self.groups.get_mut(id).and_then(|g| g.members.remove(member)) else { return };
        if let Some((step, asked)) = m.waits {
            self.reply(asked.from, refused(step, asked, Error::UnknownMember, member), out);
        }
        self.gather(id, out);
    }

    pub(super) fn leave_group(&mut self, call: &Call, r: &LeaveGroupRequest<'_>, out: &mut Out) {
        use {leave_group_request::MemberIdentity, leave_group_response::*};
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
        if g.invited.remove(member) {
            if g.phase == Phase::Joining {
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
                self.groups.remove(*id);
            }
            Change::Offsets { group, time, list } => {
                let g = self.group(group);
                g.changed = entry;
                for (topic, partitions) in list {
                    for &(partition, offset, epoch, note) in partitions {
                        g.offsets.insert((*topic, partition), Offset { offset, epoch, note: note.into(), time: *time });
                    }
                }
            }
            Change::NoOffsets { group, list } => {
                let g = self.group(group);
                g.changed = entry;
                for (topic, partitions) in list {
                    partitions.iter().for_each(|p| drop(g.offsets.remove(&(*topic, *p))));
                }
            }
            _ => {}
        }
    }

    /// The offsets of a topic that was deleted mean nothing any more, even if one with the same name comes back.
    pub(super) fn forget_topic(&mut self, id: Uuid) {
        for g in self.groups.values_mut().filter(|g| !g.offsets.is_empty()) {
            g.offsets.retain(|o, _| o.0 != id);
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
            self.groups.insert(id.into(), Group { changed, ..Default::default() });
        }
        self.groups.get_mut(id).unwrap()
    }

    /// Everything a start needs to know about the groups.
    pub(super) fn write_groups(&self, w: &mut Writer) {
        for (id, g) in &self.groups {
            w.buf.extend_from_slice(&g.stored);
            let all: Vec<_> = g.offsets.iter().collect();
            // One change has one time, so those with the same time go together.
            for same in all.chunk_by(|a, b| a.1.time == b.1.time).flat_map(|c| c.chunks(OFFSETS)) {
                let list = same.chunk_by(|a, b| a.0.0 == b.0.0).map(|t| {
                    (t[0].0.0, t.iter().map(|(at, o)| (at.1, o.offset, o.epoch, &*o.note)).collect::<Vec<_>>())
                });
                Change::Offsets { group: id, time: same[0].1.time, list: list.collect() }.write(w);
            }
        }
    }

    /// After a start every member has a whole session to show that it is still there.
    ///
    /// A power cut may have taken back the last generations, although their members were told. If the same numbers were given out again, somebody
    /// who missed the new round would look like a part of it, and go on with what now belongs to somebody else. So some numbers are left out.
    pub(super) fn wake_groups(&mut self) {
        let now = self.now.steady;
        let mut all = Vec::new();
        for (id, g) in &mut self.groups {
            g.skip = if self.settings.durable { 0 } else { self.random.below(1 << 16) as i32 };
            for (member, m) in &mut g.members {
                (m.synced, m.deadline) = (true, now + m.session as i64);
                all.push((m.session as i64, Timer::Session(id.clone(), member.clone())));
            }
        }
        all.into_iter().for_each(|(after, timer)| self.timer(after, timer));
    }

    // ---- Offsets.

    pub(super) fn commit_offsets(&mut self, call: &Call, r: &OffsetCommitRequest<'_>, out: &mut Out) {
        use offset_commit_response::*;
        let allowed = self.may_commit(r);
        let (mut list, mut count, mut changes) = (Vec::new(), 0, Vec::new());
        let mut topics = Vec::new();
        for t in &r.topics {
            let topic = self.topics.find(t.name, t.topic_id).map(|x| (x.id, x.slots.len()));
            let (mut answers, mut good) = (Vec::with_capacity(t.partitions.len()), Vec::new());
            for p in &t.partitions {
                let note = p.committed_metadata.unwrap_or("");
                let known = topic.and_then(|t| {
                    (0..t.1 as i32).contains(&p.partition_index).then_some(t.0).ok_or(Error::UnknownTopicOrPartition)
                });
                let error = match (known, allowed) {
                    (Err(e), _) | (_, Err(e)) => e,
                    _ if note.len() > NOTE => Error::OffsetMetadataTooLarge,
                    (Ok(id), Ok(())) => {
                        good.push((p.partition_index, p.committed_offset, p.committed_leader_epoch, note));
                        count += 1;
                        if count == OFFSETS {
                            list.push((id, std::mem::take(&mut good)));
                            changes.push(std::mem::take(&mut list));
                            count = 0;
                        }
                        Error::None
                    }
                };
                answers.push(OffsetCommitResponsePartition {
                    partition_index: p.partition_index,
                    error_code: error.code(),
                });
            }
            if let Ok((id, _)) = topic
                && !good.is_empty()
            {
                list.push((id, good));
            }
            topics.push(OffsetCommitResponseTopic { name: t.name, topic_id: t.topic_id, partitions: answers });
        }
        if !list.is_empty() {
            changes.push(list);
        }
        let after = if changes.is_empty() { self.topics.deleted } else { self.log.added + changes.len() as u64 };
        for list in changes {
            self.change(&Change::Offsets { group: r.group_id, time: self.now.wall, list });
        }
        let answer = answer(call, &OffsetCommitResponse { topics, ..Default::default() });
        self.reply_after(after, call.from, answer, out);
    }

    fn may_commit(&mut self, r: &OffsetCommitRequest<'_>) -> Result<(), Error> {
        let (now, generation) = (self.now.steady, r.generation_id_or_member_epoch);
        let Some(g) = self.groups.get_mut(r.group_id) else {
            return if generation < 0 { Ok(()) } else { Err(Error::IllegalGeneration) };
        };
        // Tools, and consumers that choose their partitions themselves, belong to no generation.
        if generation < 0 && g.phase == Phase::Empty {
            return Ok(());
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
        let none = OffsetFetchResponsePartitions {
            committed_offset: -1,
            committed_leader_epoch: -1,
            metadata: Some(""),
            ..Default::default()
        };
        let all = |group: &str| -> Vec<OffsetFetchResponseTopics<'_>> {
            let Some(g) = self.groups.get(group) else { return Vec::new() };
            let all: Vec<_> = g.offsets.iter().collect();
            all.chunk_by(|a, b| a.0.0 == b.0.0)
                .map(|t| OffsetFetchResponseTopics {
                    name: name(&self.topics, t[0].0.0),
                    topic_id: t[0].0.0,
                    partitions: t.iter().map(|(at, o)| one(at.1, o)).collect(),
                })
                .collect()
        };
        let some = |group: &str, topic: &str, id: Uuid, partitions: &[i32]| -> Vec<OffsetFetchResponsePartitions<'_>> {
            let (g, topic) = (self.groups.get(group), self.topics.find(topic, id).map(|t| t.id));
            let find = |p: &i32| match topic {
                // Asking for an id that does not exist is an error, asking for a name is not.
                Err(Error::UnknownTopicId) => OffsetFetchResponsePartitions {
                    partition_index: *p,
                    error_code: Error::UnknownTopicId.code(),
                    ..none.clone()
                },
                _ => match topic.ok().and_then(|t| g?.offsets.get(&(t, *p))) {
                    Some(o) => one(*p, o),
                    None => OffsetFetchResponsePartitions { partition_index: *p, ..none.clone() },
                },
            };
            partitions.iter().map(find).collect()
        };
        let message = if call.request.version >= 8 {
            let groups = r.groups.iter().map(|g| OffsetFetchResponseGroup {
                group_id: g.group_id,
                topics: match &g.topics {
                    None => all(g.group_id),
                    Some(t) => t
                        .iter()
                        .map(|t| OffsetFetchResponseTopics {
                            name: t.name,
                            topic_id: t.topic_id,
                            partitions: some(g.group_id, t.name, t.topic_id, &t.partition_indexes),
                        })
                        .collect(),
                },
                ..Default::default()
            });
            OffsetFetchResponse { groups: groups.collect(), ..Default::default() }
        } else {
            let topics: Vec<(&str, Vec<_>)> = match &r.topics {
                None => all(r.group_id).into_iter().map(|t| (t.name, t.partitions)).collect(),
                Some(t) => {
                    let one = |t: &offset_fetch_request::OffsetFetchRequestTopic<'_>| {
                        some(r.group_id, t.name, Uuid::ZERO, &t.partition_indexes)
                    };
                    t.iter().map(|t| (t.name, one(t))).collect()
                }
            };
            let topics = topics.into_iter().map(|(name, partitions)| OffsetFetchResponseTopic {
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
            });
            OffsetFetchResponse { topics: topics.collect(), ..Default::default() }
        };
        let asked = r.groups.iter().map(|g| g.group_id).chain([r.group_id]);
        let after = asked.map(|g| self.group_based_on(g)).max().unwrap_or(0).max(self.topics.deleted);
        let answer = answer(call, &message);
        self.reply_after(after, call.from, answer, out);
    }

    pub(super) fn delete_offsets(&mut self, call: &Call, r: &OffsetDeleteRequest<'_>, out: &mut Out) {
        use offset_delete_response::*;
        let group = self.groups.get(r.group_id);
        let error = match group {
            None => Error::GroupIdNotFound,
            // What members of another kind read is not known.
            Some(g) if g.phase != Phase::Empty && g.kind != CONSUMER => Error::NonEmptyGroup,
            _ => Error::None,
        };
        let (mut topics, mut list) = (Vec::new(), Vec::new());
        for t in r.topics.iter().filter(|_| error == Error::None) {
            let topic = self.topics.named(t.name);
            let read = topic.is_some() && group.is_some_and(|g| g.reads(t.name));
            let check = |p: &offset_delete_request::OffsetDeleteRequestPartition| {
                let error = match topic {
                    Some(x) if (0..x.slots.len() as i32).contains(&p.partition_index) => {
                        if read {
                            Error::GroupSubscribedToTopic
                        } else {
                            Error::None
                        }
                    }
                    _ => Error::UnknownTopicOrPartition,
                };
                OffsetDeleteResponsePartition { partition_index: p.partition_index, error_code: error.code() }
            };
            let partitions: Vec<_> = t.partitions.iter().map(check).collect();
            let good: Vec<i32> = partitions.iter().filter(|p| p.error_code == 0).map(|p| p.partition_index).collect();
            if let Some(x) = topic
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

    pub(super) fn list_groups(&mut self, call: &Call, r: &ListGroupsRequest<'_>, out: &mut Out) {
        use list_groups_response::*;
        const TYPE: &str = "Classic";
        let wanted = |list: &[&str], x: &str| list.is_empty() || list.iter().any(|l| l.eq_ignore_ascii_case(x));
        let mut groups: Vec<_> = self
            .groups
            .iter()
            .filter(|(_, g)| wanted(&r.states_filter, g.phase.name()) && wanted(&r.types_filter, TYPE))
            .map(|(id, g)| ListedGroup {
                group_id: id,
                protocol_type: &g.kind,
                group_state: g.phase.name(),
                group_type: TYPE,
            })
            .collect();
        groups.sort_unstable_by_key(|g| g.group_id);
        let after = self.groups.values().map(|g| g.changed).fold(self.groups_gone, u64::max);
        let answer = answer(call, &ListGroupsResponse { groups, ..Default::default() });
        self.reply_after(after, call.from, answer, out);
    }

    pub(super) fn describe_groups(&mut self, call: &Call, r: &DescribeGroupsRequest<'_>, out: &mut Out) {
        use describe_groups_response::*;
        let mut groups = Vec::new();
        for id in &r.groups {
            let Some(g) = self.groups.get(*id) else {
                // Before there was an error for it, a group that does not exist was called dead.
                let error = if call.request.version >= 6 { Error::GroupIdNotFound } else { Error::None };
                groups.push(DescribedGroup {
                    error_code: error.code(),
                    error_message: error.message(),
                    group_id: id,
                    group_state: "Dead",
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
                member_metadata: m.metadata(protocol),
                member_assignment: if g.phase == Phase::Stable { &m.assignment } else { &[] },
            });
            groups.push(DescribedGroup {
                group_id: id,
                group_state: g.phase.name(),
                protocol_type: &g.kind,
                protocol_data: protocol,
                members: members.collect(),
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
                None => {
                    after = after.max(self.groups_gone);
                    Error::GroupIdNotFound
                }
                Some(g) if g.phase != Phase::Empty => Error::NonEmptyGroup,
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
            let empty = g.phase == Phase::Empty;
            // While its members join, nobody knows what they will read.
            let read = if g.phase == Phase::Stable { g.topics() } else { None };
            let useless = |&(topic, partition): &(Uuid, i32), o: &Offset| {
                let Some(t) = self.topics.with_id(topic) else { return true };
                let part = t.slots.get(partition as usize).and_then(|s| self.parts[*s as usize].as_deref());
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
            if empty && g.invited.is_empty() && gone.iter().map(|l| l.1.len()).sum::<usize>() == g.offsets.len() {
                groups.push((id.clone(), g.stored.is_empty() && g.offsets.is_empty()));
            } else if !gone.is_empty() {
                offsets.push((id.clone(), gone));
            }
        }
        for (group, list) in offsets {
            self.change(&Change::NoOffsets { group: &group, list });
        }
        for (id, never_stored) in groups {
            if never_stored {
                self.groups.remove(&id);
            } else {
                self.change(&Change::NoGroup { id: &id });
            }
        }
    }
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
