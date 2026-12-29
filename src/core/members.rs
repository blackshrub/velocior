//! The members of one group in Kafka's new consumer protocol (KIP-848), and which partitions each of them reads.
//!
//! Here the server shares out the partitions, and nobody stops for it. When a member comes or goes, or a topic changes, the group begins a new
//! epoch with a new target for everybody. Each member hears in the answers to its own heartbeats how to get there:
//!
//! ```text
//! has too much ──► is told to give it back ──► says that it did ──► gets the epoch of the group, and what is free
//! ```
//!
//! One claim must never break: a partition gets a new owner only after the old one has said that it gave it back, or is out of the group.
//! `held` sees to that. A partition is in there from the moment somebody gets it until then, and only one that is not in there can be given out.
//!
//! What a member has, and with which epoch, is written down whenever it changes, before the member hears of it. The targets are not: a start of
//! the server shares out the partitions again and begins with what everybody has.
//!
//! There is no network, no disk and no clock in here: the caller brings the time.
use super::change;
use crate::protocol::{error::Error, wire::Uuid};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

/// The id of a topic, and the number of one of its partitions.
pub type Partition = (Uuid, i32);
pub type Partitions = BTreeSet<Partition>;

/// The epoch of somebody who leaves, and of somebody who leaves and will be back soon with the same name of its own.
pub const LEAVES: i32 = -1;
pub const AWAY: i32 = -2;

/// For how long members that join wait for others at most, and for how long after the last one, in milliseconds. See `Members::due`.
const TOGETHER: i64 = 1_000;
const QUIET: i64 = 100;

/// The same partitions, for each topic.
pub fn by_topic(all: &Partitions) -> Vec<(Uuid, Vec<i32>)> {
    let all: Vec<&Partition> = all.iter().collect();
    all.chunk_by(|a, b| a.0 == b.0).map(|t| (t[0].0, t.iter().map(|p| p.1).collect())).collect()
}

fn from_topics(all: &[(Uuid, Vec<i32>)]) -> Partitions {
    all.iter().flat_map(|(id, list)| list.iter().map(|n| (*id, *n))).collect()
}

/// What a member says. After its first heartbeat it leaves out what did not change, until an answer gets lost.
#[derive(Debug, Clone, Default)]
pub struct Heartbeat<'a> {
    pub member: &'a str,
    pub instance: Option<&'a str>,
    /// Only for those who want to know who the members are.
    pub client: &'a str,
    pub host: &'a str,
    /// 0 to join, `LEAVES`, `AWAY`, otherwise the epoch from the last answer that arrived.
    pub epoch: i32,
    pub topics: Option<Vec<&'a str>>,
    /// A regular expression for more of them. An empty one takes it away.
    pub pattern: Option<&'a str>,
    /// The partitions that it has in its hands.
    pub owned: Option<Partitions>,
    /// How long it may take to give something back, in milliseconds. -1 when it leaves that out.
    pub rebalance: i32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Reply {
    pub epoch: i32,
    /// The next heartbeat should come after this many milliseconds.
    pub interval: i32,
    /// All that the member may read from now on, or None if that stays as it is.
    pub assignment: Option<Partitions>,
}

#[derive(Default, Clone, Copy, PartialEq)]
enum Stands {
    #[default]
    In,
    /// It is not certain what it was told last. It keeps what it has until it joins again.
    Doubtful,
    /// It will be back soon. Its place waits for whoever comes with its name.
    Away,
}

#[derive(Default)]
struct Member {
    /// A name that it keeps when its program starts again. Only one member at a time can have it.
    instance: Option<String>,
    client: String,
    host: String,
    stands: Stands,
    topics: BTreeSet<String>,
    pattern: Option<String>,
    /// The epoch in the last answer to it, and the one that it came with. The answer has arrived for certain once it comes with the new one.
    epoch: i32,
    previous: i32,
    /// What it shall have in the end, what it may read now, and what it was told to give back.
    target: Partitions,
    owned: Partitions,
    returns: Partitions,
    /// When it came last, and when it was last told to give something back.
    seen: i64,
    told: i64,
    /// How long it may be silent, and how long it may take to give something back.
    session: i32,
    rebalance: i32,
}

impl Member {
    /// Whether that is another one than before. `uses` is for the one who counts.
    fn set_pattern(&mut self, pattern: Option<&str>, uses: &mut Vec<(String, bool)>) -> bool {
        if self.pattern.as_deref() == pattern {
            return false;
        }
        let old = std::mem::replace(&mut self.pattern, pattern.map(String::from));
        uses.extend(self.pattern.clone().map(|p| (p, true)));
        uses.extend(old.map(|p| (p, false)));
        true
    }

    /// Whether it can come with this epoch. If the last answer got lost it comes with the epoch before once more, and says what it has. An older
    /// message that arrives late must not count: what it says about the partitions is no longer true. One that is late but not older looks like
    /// a repeated one, so the caller must not bring messages from a connection that the client has given up.
    fn accepts(&self, beat: &Heartbeat<'_>) -> bool {
        let known = |p: &Partition| self.owned.contains(p) || self.returns.contains(p);
        self.stands == Stands::In
            && (beat.epoch == self.epoch
                || beat.epoch == self.previous && beat.owned.as_ref().is_some_and(|o| o.iter().all(known)))
    }

    /// When the group does without it, if it says nothing more.
    fn end(&self) -> i64 {
        let silent = self.seen + self.session as i64;
        if self.returns.is_empty() { silent } else { silent.min(self.told + self.rebalance as i64) }
    }

    /// Brings it closer to its target, as far as the others let it. `has` is what it says that it has. True if it may read something else now.
    fn settle(&mut self, has: Option<&Partitions>, held: &mut Partitions, epoch: i32, now: i64, calm: bool) -> bool {
        let surplus: Vec<Partition> = self.owned.difference(&self.target).copied().collect();
        if !surplus.is_empty() {
            self.told = now;
        }
        for p in &surplus {
            self.owned.remove(p);
            self.returns.insert(*p);
        }
        // What it does not have is free: it gave it back, or it never heard that it got it.
        let free: Vec<Partition> = has.map_or(Vec::new(), |has| self.returns.difference(has).copied().collect());
        for p in &free {
            self.returns.remove(p);
            held.remove(p);
        }
        // Until it has given back everything it keeps its epoch and gets nothing new.
        if !self.returns.is_empty() {
            return !surplus.is_empty();
        }
        let new = self.target.difference(&self.owned).filter(|p| !calm && held.insert(**p));
        let new: Vec<Partition> = new.copied().collect();
        self.owned.extend(&new);
        self.epoch = epoch;
        !surplus.is_empty() || !new.is_empty()
    }

    fn release(&self, held: &mut Partitions) {
        for p in self.owned.iter().chain(&self.returns) {
            held.remove(p);
        }
    }

    /// What is written down about it, besides what it only says when it joins.
    fn state(&self) -> (i32, usize, usize, i32) {
        (self.epoch, self.owned.len(), self.returns.len(), self.rebalance)
    }
}

pub struct Members {
    epoch: i32,
    all: BTreeMap<String, Member>,
    /// The id of each topic that somebody reads, and how many partitions it has.
    topics: BTreeMap<String, (Uuid, i32)>,
    /// The topics that each pattern stands for.
    matches: BTreeMap<String, BTreeSet<String>>,
    /// Since the last look, each pattern that a member began to use, or gave up (false).
    uses: Vec<(String, bool)>,
    /// Every partition that a member has or still has to give back.
    held: Partitions,
    session: i32,
    interval: i32,
    /// Members that join together get their partitions together: not before this many milliseconds after the last time, see `due`.
    /// Leaves and changes of subscription still take effect immediately.
    assignment: Option<i32>,
    last_assignment: i64,
    /// Somebody has joined since then, the last one at this time.
    pending: bool,
    came: i64,
    /// Until then nobody gets anything new. See `wake`.
    calm: i64,
    /// Members with something new to write down, also those that are gone.
    news: Vec<String>,
    /// Steps of work since the last look.
    work: u64,
}

impl Members {
    /// The epochs go on from this one. A member may be silent for so long and should come so often, in milliseconds.
    pub fn new(epoch: i32, session: i32, interval: i32) -> Members {
        let (all, topics, matches, uses, held, news) = Default::default();
        Members {
            epoch,
            all,
            topics,
            matches,
            uses,
            held,
            session,
            interval,
            assignment: None,
            last_assignment: i64::MIN,
            pending: false,
            came: i64::MIN,
            calm: i64::MIN,
            news,
            work: 0,
        }
    }

    pub(super) fn configure(&mut self, policy: super::group_settings::Policy) {
        self.session = policy.session;
        self.interval = policy.heartbeat;
        self.assignment = policy.assignment;
    }

    pub fn epoch(&self) -> i32 {
        self.epoch
    }

    pub fn len(&self) -> usize {
        self.all.len()
    }

    /// The names that somebody subscribed to.
    pub fn topics(&self) -> BTreeSet<&str> {
        self.all.values().flat_map(|m| &m.topics).map(|t| &t[..]).collect()
    }

    pub fn patterns(&self) -> BTreeSet<&str> {
        self.all.values().filter_map(|m| m.pattern.as_deref()).collect()
    }

    pub fn pattern(&self, member: &str) -> Option<&str> {
        self.all.get(member)?.pattern.as_deref()
    }

    pub fn take_uses(&mut self) -> Vec<(String, bool)> {
        std::mem::take(&mut self.uses)
    }

    /// The topics that somebody reads or is about to read, as far as there are any with these names, and the names that each pattern stands for.
    pub fn set_topics(&mut self, topics: BTreeMap<String, (Uuid, i32)>, matches: BTreeMap<String, BTreeSet<String>>) {
        let other = |t: &String| self.topics.get(t) != topics.get(t);
        let finds_others = |p| self.matches.get(p) != matches.get(p) || matches.get(p).into_iter().flatten().any(other);
        let changed =
            self.all.values().flat_map(|m| &m.topics).any(other) || self.patterns().into_iter().any(finds_others);
        (self.topics, self.matches) = (topics, matches);
        if changed {
            self.share_out();
        }
    }

    /// When those who joined get their partitions. If nobody has set a time, the wait ends as soon as nobody else comes: two consumers that start
    /// together do not wait for a second, and a thousand of them do not lead to a thousand assignments.
    fn due(&self) -> i64 {
        let after = |ms| self.last_assignment.saturating_add(ms);
        self.assignment.map_or_else(|| after(TOGETHER).min(self.came.saturating_add(QUIET)), |ms| after(ms as i64))
    }

    /// Reject a new id before looking up topics or compiling patterns. A static member may return with another id.
    pub(super) fn full(&self, size: usize, member: &str, instance: Option<&str>) -> bool {
        self.all.len() >= size
            && !self.all.contains_key(member)
            && !instance.is_some_and(|id| self.all.values().any(|m| m.instance.as_deref() == Some(id)))
    }

    pub fn heartbeat(&mut self, beat: &Heartbeat<'_>, now: i64) -> Result<Reply, Error> {
        let joins = beat.epoch == 0;
        let other = |(id, m): &(&String, &Member)| *id != beat.member && m.instance.as_deref() == beat.instance;
        if beat.instance.is_some()
            && let Some((id, m)) = self.all.iter().find(other)
        {
            if !joins {
                return Err(Error::FencedInstanceId);
            }
            if m.stands != Stands::Away {
                return Err(Error::UnreleasedInstanceId);
            }
            // It comes back with another id, to the place that waited for it.
            let id = id.clone();
            if self.all.contains_key(beat.member) {
                self.remove(&[beat.member.into()]);
            }
            let m = self.all.remove(&id).unwrap();
            self.all.insert(beat.member.into(), m);
            self.news.push(id);
        }
        let is_new = match self.all.get(beat.member) {
            None if joins => true,
            None => return Err(Error::UnknownMember),
            Some(m) if beat.epoch > 0 && !m.accepts(beat) => return Err(Error::FencedMemberEpoch),
            Some(_) => false,
        };
        if beat.epoch < 0 {
            let m = self.all.get_mut(beat.member).ok_or(Error::UnknownMember)?;
            if beat.epoch == AWAY && m.instance.is_some() {
                (m.stands, m.seen) = (Stands::Away, now);
                self.news.push(beat.member.into());
            } else {
                self.remove(&[beat.member.into()]);
            }
            return Ok(Reply { epoch: beat.epoch, interval: self.interval, assignment: None });
        }
        let m = self.all.entry(beat.member.into()).or_default();
        let before = m.state();
        (m.previous, m.seen, m.session) = (beat.epoch, now, self.session);
        if joins {
            (m.stands, m.instance) = (Stands::In, beat.instance.map(String::from));
            (m.client, m.host) = (beat.client.into(), beat.host.into());
            // Whoever joins has nothing, also if the group knows it from before.
            m.release(&mut self.held);
            (m.owned, m.returns) = Default::default();
        }
        if beat.rebalance >= 0 {
            m.rebalance = beat.rebalance;
        }
        let topics = beat.topics.iter().flatten().map(|t| t.to_string()).collect();
        let other_names = beat.topics.is_some() && m.topics != topics;
        if other_names {
            m.topics = topics;
        }
        let pattern = |p| Some(p).filter(|p: &&str| !p.is_empty());
        let other_pattern = beat.pattern.is_some_and(|p| m.set_pattern(pattern(p), &mut self.uses));
        let reads_others = is_new || other_names || other_pattern;
        if is_new {
            (self.pending, self.came) = (true, now);
        }
        let due = self.due();
        if (!is_new && reads_others) || (self.pending && (now >= due || self.all.len() == 1)) {
            self.share_out();
            self.last_assignment = now;
        }
        let interval = if self.pending { (due - now).min(self.interval as i64) as i32 } else { self.interval };
        let m = self.all.get_mut(beat.member).ok_or(Error::UnknownMember)?;
        let changed = m.settle(beat.owned.as_ref(), &mut self.held, self.epoch, now, now < self.calm);
        let assignment = (changed || joins || beat.owned.is_some()).then(|| m.owned.clone());
        if joins || reads_others || changed || m.state() != before {
            self.news.push(beat.member.into());
        }
        Ok(Reply { epoch: m.epoch, interval, assignment })
    }

    /// Whether a member can store offsets with this epoch.
    pub fn may_store(&self, member: &str, epoch: i32) -> Result<(), Error> {
        match self.all.get(member) {
            None => Err(Error::UnknownMember),
            Some(m) if m.epoch != epoch || m.stands != Stands::In => Err(Error::StaleMemberEpoch),
            Some(_) => Ok(()),
        }
    }

    /// Puts out the members that fell silent or did not give back their partitions in time.
    pub fn put_out(&mut self, now: i64) {
        let out: Vec<String> = self.all.iter().filter(|(_, m)| m.end() <= now).map(|(id, _)| id.clone()).collect();
        if !out.is_empty() {
            self.remove(&out);
        }
    }

    /// When that can next happen to this member, or to any.
    pub fn end(&self, member: &str) -> Option<i64> {
        self.all.get(member).map(Member::end)
    }

    pub fn next_end(&self) -> Option<i64> {
        self.all.values().map(Member::end).min()
    }

    fn remove(&mut self, members: &[String]) {
        for id in members {
            if let Some(mut m) = self.all.remove(id) {
                m.release(&mut self.held);
                m.set_pattern(None, &mut self.uses);
                self.news.push(id.clone());
            }
        }
        self.share_out();
    }

    /// Begins a new epoch with new targets. A member keeps what it has, and of two that read the same topics none has two partitions more.
    fn share_out(&mut self) {
        self.pending = false;
        self.epoch += 1;
        let topics = &self.topics;
        let mut free: Partitions = topics.values().flat_map(|&(id, count)| (0..count).map(move |n| (id, n))).collect();
        self.work += (free.len() + 4 * self.all.len()) as u64;
        let ids = |names: &BTreeSet<String>| names.iter().filter_map(|t| topics.get(t)).map(|t| t.0).collect();
        // Once for each pattern, as many members may have the same one.
        let found: BTreeMap<&String, BTreeSet<Uuid>> = self.matches.iter().map(|(p, names)| (p, ids(names))).collect();
        let mut shares: Vec<(Cow<'_, BTreeSet<Uuid>>, &mut Partitions)> = Vec::new();
        for m in self.all.values_mut() {
            let named: BTreeSet<Uuid> = ids(&m.topics);
            let reads = match m.pattern.as_ref().and_then(|p| found.get(p)) {
                Some(found) if named.is_empty() => Cow::Borrowed(found),
                Some(found) => Cow::Owned(&named | found),
                None => Cow::Owned(named),
            };
            m.target.retain(|p| reads.contains(&p.0) && free.remove(p));
            shares.push((reads, &mut m.target));
        }
        for p in free {
            self.work += shares.len() as u64;
            let readers = shares.iter_mut().filter(|s| s.0.contains(&p.0));
            if let Some(fewest) = readers.min_by_key(|s| s.1.len()) {
                fewest.1.insert(p);
            }
        }
        // Whoever has the fewest takes one from whoever has the most, until that makes nothing more even.
        loop {
            self.work += shares.len() as u64;
            shares.sort_by_key(|s| s.1.len());
            let found = shares.iter().enumerate().find_map(|(to, (reads, has))| {
                let fuller = shares.iter().enumerate().rev().take_while(|(_, s)| s.1.len() > has.len() + 1);
                let mut theirs = fuller.flat_map(|(from, s)| s.1.iter().rev().map(move |p| (from, *p)));
                theirs.find(|(_, p)| reads.contains(&p.0)).map(|(from, p)| (from, to, p))
            });
            let Some((from, to, p)) = found else { break };
            shares[from].1.remove(&p);
            shares[to].1.insert(p);
        }
    }

    /// Steps of work since the last call.
    pub fn take_work(&mut self) -> u64 {
        std::mem::take(&mut self.work)
    }

    // ---- What is written down.

    /// The members with something new to write down. Those that are not there any more are gone.
    pub fn take_news(&mut self) -> Vec<String> {
        std::mem::take(&mut self.news)
    }

    /// What a start of the server has to know about a member, if it is there.
    pub fn kept(&self, id: &str) -> Option<change::Consumer<'_>> {
        let (id, m) = self.all.get_key_value(id)?;
        Some(change::Consumer {
            id,
            instance: m.instance.as_deref(),
            client: &m.client,
            host: &m.host,
            rebalance: m.rebalance,
            epoch: if m.stands == Stands::Away { AWAY } else { m.epoch },
            topics: m.topics.iter().map(|t| &t[..]).collect(),
            pattern: m.pattern.as_deref(),
            owned: by_topic(&m.owned),
            returns: by_topic(&m.returns),
        })
    }

    /// All members, and what each one shall have in the end.
    pub fn each(&self) -> impl Iterator<Item = (change::Consumer<'_>, Vec<(Uuid, Vec<i32>)>)> {
        self.all.iter().filter_map(|(id, m)| Some((self.kept(id)?, by_topic(&m.target))))
    }

    /// Puts a member back as it was written down.
    pub fn put(&mut self, epoch: i32, c: &change::Consumer<'_>) {
        self.take_out(epoch, None);
        let mut old = self.all.remove(c.id).unwrap_or_default();
        old.release(&mut self.held);
        old.set_pattern(c.pattern, &mut self.uses);
        let (owned, returns) = (from_topics(&c.owned), from_topics(&c.returns));
        self.held.extend(owned.iter().chain(&returns));
        let m = Member {
            instance: c.instance.map(String::from),
            client: c.client.into(),
            host: c.host.into(),
            stands: if c.epoch == AWAY { Stands::Away } else { Stands::In },
            topics: c.topics.iter().map(|t| t.to_string()).collect(),
            epoch: c.epoch,
            rebalance: c.rebalance,
            owned,
            returns,
            ..old
        };
        self.all.insert(c.id.into(), m);
    }

    /// The group was at this epoch when this member was written down as gone.
    pub fn take_out(&mut self, epoch: i32, gone: Option<&str>) {
        self.epoch = self.epoch.max(epoch);
        if let Some(mut m) = gone.and_then(|id| self.all.remove(id)) {
            m.release(&mut self.held);
            m.set_pattern(None, &mut self.uses);
        }
    }

    /// After a start of the server every member has a whole session to show that it is there.
    ///
    /// If the last changes may be missing, nobody knows what the members were told last. So each one has to join again, and until then nobody else
    /// gets its partitions. Another one may still have some of them, or one that belongs to nobody here. It hears with its next heartbeat that it has
    /// to join, and until everybody had the time for one, nobody gets anything.
    pub fn wake(&mut self, now: i64, sure: bool) {
        self.calm = if sure { i64::MIN } else { now + self.interval as i64 };
        for m in self.all.values_mut() {
            (m.seen, m.told, m.session, m.previous) = (now, now, self.session, m.epoch);
            m.target = m.owned.clone();
            if !sure && m.stands == Stands::In {
                m.stands = Stands::Doubtful;
            }
        }
    }

    /// `Empty`, `Reconciling` or `Stable`, as in Kafka.
    pub fn state(&self) -> &'static str {
        let settled = |m: &Member| m.epoch == self.epoch && m.returns.is_empty() && m.owned == m.target;
        match self.all.is_empty() {
            true => "Empty",
            false if !self.pending && self.all.values().all(settled) => "Stable",
            false => "Reconciling",
        }
    }

    /// Fails if what is held is not exactly what the members have.
    pub fn audit(&self) {
        let all: Vec<&Partition> = self.all.values().flat_map(|m| m.owned.iter().chain(&m.returns)).collect();
        assert!(
            all.iter().all(|p| self.held.contains(p)) && all.len() == self.held.len(),
            "a partition has no owner, or two"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        core::change::Change,
        hash::Random,
        protocol::wire::{Reader, Writer},
    };

    const TOPICS: [(&str, i32); 3] = [("orders", 20), ("payments", 12), ("visits", 8)];
    const CLIENTS: usize = 20;

    /// It reads a partition as soon as it hears of it, and gives it back as late as it can.
    #[derive(Default)]
    struct Client {
        id: &'static str,
        instance: Option<&'static str>,
        topics: Vec<&'static str>,
        epoch: i32,
        /// What it reads, what it should read, and what it last said that it reads.
        has: Partitions,
        wants: Partitions,
        said: Partitions,
        /// It has joined, and neither left nor was put out. Or it is away for a short time, and its place waits for it.
        inside: bool,
        away: bool,
        silent: bool,
        /// The server has started since the last message that counted. Whether everything was there that it had written down.
        started: Option<bool>,
        /// It reads what may belong to somebody else by now, because it said nothing for too long.
        lost: bool,
        /// It says that it is there, but gives nothing back.
        stubborn: bool,
        /// What the group last let it read and still wants back from it, when it took something from it, and when it last heard from it.
        given: Partitions,
        back: Partitions,
        told: i64,
        seen: i64,
        /// Its next message says everything: the first one, and the one after a lost answer.
        full: bool,
        last: Option<Heartbeat<'static>>,
        /// An older message that is still on its way.
        late: Option<Heartbeat<'static>>,
    }

    impl Client {
        fn next(&self) -> Heartbeat<'static> {
            Heartbeat {
                member: self.id,
                instance: self.instance.filter(|_| self.full),
                client: "",
                host: "",
                epoch: self.epoch,
                topics: self.full.then(|| self.topics.clone()),
                pattern: None,
                owned: (self.full || self.has != self.said).then(|| self.has.clone()),
                rebalance: if self.full { 90_000 } else { -1 },
            }
        }

        fn give_back(&mut self) {
            self.has.retain(|p| self.wants.contains(p));
        }

        /// It forgets everything, and the group does not know that yet.
        fn start_over(&mut self) {
            let old = std::mem::take(self);
            let Client { id, instance, topics, inside, away, started, late, given, back, told, seen, .. } = old;
            let group = Client { inside, away, started, given, back, told, seen, ..Client::default() };
            *self = Client { id, instance, topics, late, full: true, ..group };
        }
    }

    fn apply(group: &mut Members, change: &[u8]) {
        match Change::read(&mut Reader::new(change)).unwrap() {
            Change::Consumer { epoch, member, .. } => group.put(epoch, &member),
            Change::NoConsumer { epoch, id, .. } => group.take_out(epoch, id),
            _ => unreachable!(),
        }
        group.audit();
    }

    struct Story {
        seed: u64,
        random: Random,
        now: i64,
        group: Members,
        /// What the group has written down, and the part of its partitions that every topic has now.
        log: Vec<Vec<u8>>,
        part: i32,
        assignment: Option<i32>,
        clients: Vec<Client>,
        errors: BTreeSet<i16>,
    }

    impl Drop for Story {
        fn drop(&mut self) {
            if std::thread::panicking() {
                eprintln!("The story with the seed {} went wrong after {} ms.", self.seed, self.now);
            }
        }
    }

    /// Half of the clients read all topics, the others one, two or three.
    fn some_topics(random: &mut Random) -> Vec<&'static str> {
        let some = random.below(14) + 1;
        TOPICS.iter().enumerate().filter(|(n, _)| some > 7 || some >> n & 1 == 1).map(|(_, t)| t.0).collect()
    }

    impl Story {
        fn new(seed: u64, ids: &[&'static str]) -> Story {
            let mut random = Random(seed);
            // Some instance ids belong to two clients: only one of the two can be in the group.
            let names = [None, Some("red"), Some("green"), Some("blue")];
            let mut clients = Vec::new();
            for (n, id) in ids.iter().enumerate() {
                let (instance, topics) = (names.get(n % 10).copied().flatten(), some_topics(&mut random));
                clients.push(Client { id, instance, topics, full: true, ..Client::default() });
            }
            let assignment = [None, Some(0), Some(3_000)][seed as usize % 3];
            let group = Members { assignment, ..Members::new(0, 45_000, 5_000) };
            let (log, errors) = Default::default();
            let mut story = Story { seed, random, now: 0, group, log, part: 2, assignment, clients, errors };
            story.set_topics(2);
            story
        }

        /// At first the topics have only a part of their partitions.
        fn set_topics(&mut self, part: i32) {
            let topics = TOPICS.iter().zip(1..).map(|(t, n)| (t.0.into(), (Uuid([n; 16]), t.1 / part)));
            self.group.set_topics(topics.collect(), BTreeMap::new());
            self.part = part;
        }

        /// Writes down what is new. Whoever is not in the group any more was put out, or somebody else has its place.
        fn note(&mut self) {
            for id in self.group.take_news() {
                let (mut w, epoch) = (Writer::default(), self.group.epoch());
                match self.group.kept(&id) {
                    Some(member) => Change::Consumer { group: "g", epoch, member },
                    None => Change::NoConsumer { group: "g", epoch, time: 0, id: Some(&id) },
                }
                .write(&mut w);
                apply(&mut self.group, &w.buf);
                self.log.push(w.buf);
            }
            self.look();
        }

        fn look(&mut self) {
            for c in &mut self.clients {
                let member = self.group.kept(c.id);
                (c.inside, c.away) = (member.is_some(), member.is_some_and(|m| m.epoch == AWAY));
            }
        }

        /// Whoever is silent for too long is put out, and whoever keeps for too long what the group wants back. Nobody else is.
        fn wait(&mut self, time: i64) {
            self.now += time;
            let before: Vec<bool> = self.clients.iter().map(|c| c.inside).collect();
            self.group.put_out(self.now);
            self.note();
            for (c, _) in self.clients.iter().zip(before).filter(|c| c.1) {
                let keeps = !c.back.is_empty() && self.now - c.told >= 90_000;
                assert_eq!(!c.inside, keeps || self.now - c.seen >= 45_000, "whether {} is put out", c.id);
            }
        }

        /// The server starts again, with what is left of the log.
        fn start(&mut self, sure: bool, missing: usize) {
            let read = |log: &[Vec<u8>]| {
                let mut group = Members::new(0, 45_000, 5_000);
                log.iter().for_each(|change| apply(&mut group, change));
                group
            };
            let whole = read(&self.log);
            for c in &self.clients {
                assert_eq!(whole.kept(c.id), self.group.kept(c.id), "the log leads to something else");
            }
            self.log.truncate(self.log.len().saturating_sub(missing));
            self.group = Members { assignment: self.assignment, ..read(&self.log) };
            self.group.wake(self.now, sure);
            for c in &mut self.clients {
                // What was on its way got lost with its connection. Whoever is silent now does not hear in time that it has to join again, and somebody
                // who was put out does not know it either.
                (c.late, c.started) = (None, Some(sure));
                c.lost |= !sure && (c.silent || !c.inside);
                (c.seen, c.told) = (self.now, self.now);
                if let Some(m) = self.group.kept(c.id) {
                    (c.given, c.back) = (from_topics(&m.owned), from_topics(&m.returns));
                }
            }
            self.look();
            self.set_topics(self.part);
        }

        /// The server starts again. If it lost the last changes, everybody who is there says something before anybody gets anything new.
        fn restart(&mut self) {
            if self.random.below(2) == 0 {
                // One message may have been too late for the log. Its sender got no answer.
                let (n, before) = (self.random.below(CLIENTS as u64) as usize, self.log.len());
                if self.random.below(2) == 0 && !self.clients[n].silent {
                    let beat = self.clients[n].next();
                    let _ = self.deliver(n, &beat);
                    (self.clients[n].full, self.clients[n].last) = (true, Some(beat));
                }
                return self.start(true, self.log.len() - before);
            }
            let missing = self.random.below(8) as usize;
            self.start(false, missing);
            let first = self.random.below(CLIENTS as u64) as usize;
            for n in (0..CLIENTS).map(|n| (first + n) % CLIENTS) {
                if !self.clients[n].silent {
                    self.wait(4_999 / CLIENTS as i64);
                    self.send(n, false);
                    self.check();
                }
            }
        }

        /// The group takes a message, unless there is one of the reasons to refuse it.
        fn deliver(&mut self, n: usize, beat: &Heartbeat<'static>) -> Result<Reply, Error> {
            let c = &self.clients[n];
            let twin = |o: &Client| o.inside && o.id != c.id && o.instance == beat.instance;
            let twin = self.clients.iter().find(|o| beat.instance.is_some() && twin(o));
            let known = self.group.kept(c.id).map_or(0, |m| m.epoch);
            // After a start the group only knows the epoch that it gave to the member last, and only if that is certain.
            let is_late = match c.started {
                None if beat.owned.is_none() => beat.epoch < c.epoch,
                None => c.last.as_ref().is_some_and(|l| beat.epoch < l.epoch),
                Some(sure) => !sure || beat.epoch != known,
            };
            let error = match beat.epoch {
                0 => twin.is_some_and(|t| !t.away).then_some(Error::UnreleasedInstanceId),
                _ if twin.is_some() => Some(Error::FencedInstanceId),
                _ if !c.inside => Some(Error::UnknownMember),
                _ => (beat.epoch > 0 && is_late).then_some(Error::FencedMemberEpoch),
            };
            let answer = self.group.heartbeat(beat, self.now);
            assert_eq!(answer.as_ref().err(), error.as_ref(), "{beat:?}");
            if error == Some(Error::FencedMemberEpoch) {
                assert_eq!(self.group.may_store(c.id, beat.epoch), Err(Error::StaleMemberEpoch));
            }
            self.errors.extend(error.map(|e| e.code()));
            self.note();
            if error.is_none() {
                let c = &mut self.clients[n];
                assert_eq!(c.away, beat.epoch == AWAY && c.instance.is_some());
                assert_eq!(c.inside, beat.epoch >= 0 || c.away);
                (c.started, c.seen) = (None, self.now);
                if beat.epoch == 0 {
                    c.given.clear();
                }
                if let Some(now) = answer.as_ref().ok().and_then(|a| a.assignment.as_ref()) {
                    if !c.given.is_subset(now) {
                        c.told = self.now;
                    }
                    c.back = beat.owned.as_ref().unwrap_or(&c.said).difference(now).copied().collect();
                    c.given = now.clone();
                }
            }
            answer
        }

        /// After a lost answer a client sends the same once more, or says everything that is true now.
        fn send(&mut self, n: usize, lost: bool) {
            let (again, keep) = (self.random.below(2) == 0, self.random.below(5) == 0);
            let c = &mut self.clients[n];
            let last = c.last.take().filter(|l| c.full && again && l.owned.is_some());
            let beat = last.unwrap_or_else(|| c.next());
            let answer = self.deliver(n, &beat);
            let c = &mut self.clients[n];
            // A join that arrives late looks like a member that starts over: nobody can tell the two apart.
            if keep && c.late.is_none() && beat.epoch > 0 {
                c.late = Some(beat.clone());
            }
            match answer {
                _ if lost => c.full = true,
                Ok(reply) => {
                    (c.epoch, c.full) = (reply.epoch, false);
                    if let Some(owned) = &beat.owned {
                        c.said = owned.clone();
                    }
                    if let Some(assignment) = reply.assignment {
                        c.has.extend(&assignment);
                        c.wants = assignment;
                    }
                    assert_eq!(self.group.may_store(c.id, c.epoch), Ok(()));
                }
                Err(Error::UnreleasedInstanceId) => {}
                Err(_) => return c.start_over(),
            }
            c.last = Some(beat);
        }

        fn step(&mut self) {
            let time = self.random.below(2_000) as i64;
            self.wait(time);
            let (n, event) = (self.random.below(CLIENTS as u64) as usize, self.random.below(100));
            let topics = some_topics(&mut self.random);
            let c = &mut self.clients[n];
            match event {
                // It goes on where it was, whether it is still a member or not.
                _ if c.silent => c.silent = event >= 10,
                0..5 => c.silent = true,
                5..10 => {
                    let epoch = if event % 2 == 0 { AWAY } else { LEAVES };
                    let beat = Heartbeat { epoch, ..c.next() };
                    c.start_over();
                    // Sometimes the group does not hear of it, and the member joins although it never left.
                    if event < 8 {
                        let _ = self.deliver(n, &beat);
                    }
                }
                10..15 => (c.topics, c.full, c.last) = (topics, true, None),
                98.. => self.restart(),
                95..98 => c.stubborn = true,
                // Whoever comes with the epoch before has to say what it reads.
                90..95 => {
                    if let Some(last) = c.last.clone().filter(|l| 0 < l.epoch && l.epoch < c.epoch) {
                        let _ = self.deliver(n, &Heartbeat { topics: None, owned: None, ..last });
                    }
                }
                15..25 => {
                    let is_old = |l: &mut Heartbeat<'_>| c.last.as_ref().is_some_and(|last| l.epoch < last.epoch);
                    if let Some(beat) = c.late.take_if(is_old) {
                        let _ = self.deliver(n, &beat);
                    }
                }
                _ => {
                    if event % 2 == 0 && !c.stubborn {
                        c.give_back();
                    }
                    self.send(n, event < 45);
                }
            }
            self.check();
        }

        /// Also a client that fell silent may still be reading, until it is put out.
        fn check(&self) {
            let mut all = Partitions::new();
            self.group.audit();
            for c in self.clients.iter().filter(|c| c.inside && !c.lost) {
                assert!(c.has.iter().all(|p| all.insert(*p)), "{} reads what somebody else reads", c.id);
            }
        }

        /// Nothing goes wrong any more, and nobody comes back who fell silent. One client reads all topics.
        fn calm_down(&mut self) {
            let c = &mut self.clients[0];
            (c.silent, c.full, c.last) = (false, true, None);
            c.topics = TOPICS.iter().map(|t| t.0).collect();
            for _ in 0..16 {
                self.wait(5_000);
                for n in 0..CLIENTS {
                    if !self.clients[n].silent {
                        self.clients[n].give_back();
                        self.send(n, false);
                        self.check();
                    }
                }
            }
            let inside: Vec<&Client> = self.clients.iter().filter(|c| c.inside).collect();
            assert_eq!(inside.iter().map(|c| c.has.len()).sum::<usize>(), 40);
            for (n, a) in inside.iter().enumerate() {
                assert_eq!(a.epoch, self.group.epoch);
                let same = inside[n..].iter().filter(|b| b.topics == a.topics);
                same.for_each(|b| assert!(a.has.len().abs_diff(b.has.len()) < 2, "{} and {}", a.id, b.id));
            }
        }
    }

    #[test]
    fn those_who_join_together_get_their_partitions_together() {
        let group = |assignment| {
            let mut group = Members { assignment, ..Members::new(0, 45_000, 5_000) };
            group.set_topics([("orders".into(), (Uuid([1; 16]), 40))].into(), BTreeMap::new());
            group
        };
        let join = |group: &mut Members, member: &str, now| {
            let topics = Some(vec!["orders"]);
            let beat = Heartbeat { member, topics, owned: Some(Partitions::new()), ..Heartbeat::default() };
            let reply = group.heartbeat(&beat, now).unwrap();
            (group.epoch, reply.interval)
        };
        let again = |group: &mut Members, member: &str, now| {
            let beat = Heartbeat { member, epoch: group.all[member].epoch, ..Heartbeat::default() };
            let reply = group.heartbeat(&beat, now).unwrap();
            (group.epoch, reply.interval)
        };
        // The wait ends 100 ms after the last one, and whoever is there already hears of it as well.
        let mut g = group(None);
        assert_eq!(join(&mut g, "a", 0), (1, 5_000));
        assert_eq!(join(&mut g, "b", 10), (1, 100));
        assert_eq!(join(&mut g, "c", 60), (1, 100));
        assert_eq!(again(&mut g, "b", 110), (1, 50));
        assert_eq!(again(&mut g, "a", 159), (1, 1));
        assert_eq!(g.state(), "Reconciling");
        assert_eq!(again(&mut g, "b", 160), (2, 5_000));
        // Nobody waits when the last time is long ago, and nobody longer than a second when somebody comes all the time.
        assert_eq!(join(&mut g, "d", 1_160), (3, 5_000));
        for n in 1..20 {
            assert_eq!(join(&mut g, &format!("e{n}"), 1_160 + n * 50), (3, (1_000 - n * 50).min(100) as i32));
        }
        assert_eq!(join(&mut g, "f", 2_160), (4, 5_000));
        // A time that somebody has set is kept, however quiet it is.
        let mut g = group(Some(700));
        assert_eq!(join(&mut g, "a", 0), (1, 5_000));
        assert_eq!(join(&mut g, "b", 10), (1, 690));
        assert_eq!(again(&mut g, "b", 699), (1, 1));
        assert_eq!(again(&mut g, "b", 700), (2, 5_000));
        let mut g = group(Some(0));
        assert_eq!(join(&mut g, "a", 0), (1, 5_000));
        assert_eq!(join(&mut g, "b", 0), (2, 5_000));
    }

    #[test]
    fn no_partition_ever_has_two_owners_and_after_a_quiet_time_each_has_one() {
        let ids: Vec<&'static str> = (0..CLIENTS).map(|n| &*format!("member-{n}").leak()).collect();
        let stories = &|first: u64| {
            let mut errors = BTreeSet::new();
            for seed in (first..2_000).step_by(16) {
                let mut story = Story::new(seed, &ids);
                (0..150).for_each(|_| story.step());
                story.set_topics(1);
                (0..150).for_each(|_| story.step());
                story.calm_down();
                errors.append(&mut story.errors);
            }
            errors
        };
        let errors: BTreeSet<i16> = std::thread::scope(|s| {
            let threads: Vec<_> = (0..16).map(|first| s.spawn(move || stories(first))).collect();
            threads.into_iter().flat_map(|t| t.join().unwrap()).collect()
        });
        assert_eq!(errors, [25, 82, 110, 111].into());
    }
}
