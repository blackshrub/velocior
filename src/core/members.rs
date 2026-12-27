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
//! There is no network, no disk and no clock in here: the caller brings the time.
use crate::protocol::{error::Error, wire::Uuid};
use std::collections::{BTreeMap, BTreeSet};

/// The id of a topic, and the number of one of its partitions.
pub type Partition = (Uuid, i32);
pub type Partitions = BTreeSet<Partition>;

/// What a member says. After its first heartbeat it leaves out what did not change, until an answer gets lost.
#[derive(Debug, Clone)]
pub struct Heartbeat<'a> {
    pub member: &'a str,
    pub instance: Option<&'a str>,
    /// 0 to join, -1 to leave, otherwise the epoch from the last answer that arrived.
    pub epoch: i32,
    pub topics: Option<Vec<&'a str>>,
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

#[derive(Default)]
struct Member {
    /// A name that it keeps when its program starts again. Only one member at a time can have it.
    instance: Option<String>,
    topics: BTreeSet<String>,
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
    /// Whether it can come with this epoch. If the last answer got lost it comes with the epoch before once more, and says what it has. An older
    /// message that arrives late must not count: what it says about the partitions is no longer true. One that is late but not older looks like
    /// a repeated one, so the caller must not bring messages from a connection that the client has given up.
    fn accepts(&self, beat: &Heartbeat<'_>) -> bool {
        let known = |p: &Partition| self.owned.contains(p) || self.returns.contains(p);
        beat.epoch == self.epoch
            || beat.epoch == self.previous && beat.owned.as_ref().is_some_and(|o| o.iter().all(known))
    }

    fn is_over(&self, now: i64) -> bool {
        let slow = !self.returns.is_empty() && now - self.told >= self.rebalance as i64;
        slow || now - self.seen >= self.session as i64
    }

    /// Brings it closer to its target, as far as the others let it. `has` is what it says that it has. True if it may read something else now.
    fn settle(&mut self, has: Option<&Partitions>, held: &mut Partitions, epoch: i32, now: i64) -> bool {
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
        let new: Vec<Partition> = self.target.difference(&self.owned).filter(|p| held.insert(**p)).copied().collect();
        self.owned.extend(&new);
        self.epoch = epoch;
        !surplus.is_empty() || !new.is_empty()
    }
}

pub struct Members {
    epoch: i32,
    all: BTreeMap<String, Member>,
    /// The id of each topic, and how many partitions it has.
    topics: BTreeMap<String, (Uuid, i32)>,
    /// Every partition that a member has or still has to give back.
    held: Partitions,
    session: i32,
    interval: i32,
}

impl Members {
    /// How long a member may be silent, and how often it should come, in milliseconds.
    pub fn new(session: i32, interval: i32) -> Members {
        let (all, topics, held) = Default::default();
        Members { epoch: 0, all, topics, held, session, interval }
    }

    /// These are all topics there are now, with their ids and numbers of partitions.
    pub fn set_topics(&mut self, topics: BTreeMap<String, (Uuid, i32)>) {
        let changed = self.all.values().flat_map(|m| &m.topics).any(|t| self.topics.get(t) != topics.get(t));
        self.topics = topics;
        if changed {
            self.share_out();
        }
    }

    pub fn heartbeat(&mut self, beat: &Heartbeat<'_>, now: i64) -> Result<Reply, Error> {
        let joins = beat.epoch == 0;
        let other = |(id, m): (&String, &Member)| id != beat.member && m.instance.as_deref() == beat.instance;
        if beat.instance.is_some() && self.all.iter().any(other) {
            return Err(if joins { Error::UnreleasedInstanceId } else { Error::FencedInstanceId });
        }
        let is_new = match self.all.get(beat.member) {
            None if joins => true,
            None => return Err(Error::UnknownMember),
            Some(m) if beat.epoch > 0 && !m.accepts(beat) => return Err(Error::FencedMemberEpoch),
            Some(_) => false,
        };
        // With -2 a member says that it will be back soon. The group does not wait for it yet: it leaves like the others.
        if beat.epoch < 0 {
            self.remove(&[beat.member.into()]);
            return Ok(Reply { epoch: beat.epoch, interval: self.interval, assignment: None });
        }
        let m = self.all.entry(beat.member.into()).or_default();
        (m.previous, m.seen, m.session) = (beat.epoch, now, self.session);
        if joins {
            m.instance = beat.instance.map(String::from);
        }
        if beat.rebalance >= 0 {
            m.rebalance = beat.rebalance;
        }
        let topics = beat.topics.iter().flatten().map(|t| t.to_string()).collect();
        if is_new || beat.topics.is_some() && m.topics != topics {
            m.topics = topics;
            self.share_out();
        }
        // Whoever joins has nothing, also if the group knows it from before.
        let nothing = Partitions::new();
        let has = if joins { Some(&nothing) } else { beat.owned.as_ref() };
        let m = self.all.get_mut(beat.member).ok_or(Error::UnknownMember)?;
        let changed = m.settle(has, &mut self.held, self.epoch, now);
        let assignment = (changed || has.is_some()).then(|| m.owned.clone());
        Ok(Reply { epoch: m.epoch, interval: self.interval, assignment })
    }

    /// Whether a member can store offsets with this epoch.
    pub fn may_store(&self, member: &str, epoch: i32) -> Result<(), Error> {
        match self.all.get(member) {
            None => Err(Error::UnknownMember),
            Some(m) if m.epoch != epoch => Err(Error::StaleMemberEpoch),
            Some(_) => Ok(()),
        }
    }

    /// Puts out the members that fell silent or did not give back their partitions in time, and names them.
    pub fn put_out(&mut self, now: i64) -> Vec<String> {
        let out: Vec<String> = self.all.iter().filter(|(_, m)| m.is_over(now)).map(|(id, _)| id.clone()).collect();
        if !out.is_empty() {
            self.remove(&out);
        }
        out
    }

    fn remove(&mut self, members: &[String]) {
        for m in members.iter().filter_map(|id| self.all.remove(id)).collect::<Vec<_>>() {
            for p in m.owned.iter().chain(&m.returns) {
                self.held.remove(p);
            }
        }
        self.share_out();
    }

    /// Begins a new epoch with new targets. A member keeps what it has, and of two that read the same topics none has two partitions more.
    fn share_out(&mut self) {
        self.epoch += 1;
        let topics = &self.topics;
        let mut free: Partitions = topics.values().flat_map(|&(id, count)| (0..count).map(move |n| (id, n))).collect();
        let mut shares: Vec<(BTreeSet<Uuid>, &mut Partitions)> = Vec::new();
        for m in self.all.values_mut() {
            let reads: BTreeSet<Uuid> = m.topics.iter().filter_map(|t| topics.get(t)).map(|t| t.0).collect();
            m.target.retain(|p| reads.contains(&p.0) && free.remove(p));
            shares.push((reads, &mut m.target));
        }
        for p in free {
            let readers = shares.iter_mut().filter(|s| s.0.contains(&p.0));
            if let Some(fewest) = readers.min_by_key(|s| s.1.len()) {
                fewest.1.insert(p);
            }
        }
        // Whoever has the fewest takes one from whoever has the most, until that makes nothing more even.
        loop {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::Random;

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
        /// It has joined, and neither left nor was put out.
        inside: bool,
        silent: bool,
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
                epoch: self.epoch,
                topics: self.full.then(|| self.topics.clone()),
                owned: (self.full || self.has != self.said).then(|| self.has.clone()),
                rebalance: if self.full { 90_000 } else { -1 },
            }
        }

        fn give_back(&mut self) {
            self.has.retain(|p| self.wants.contains(p));
        }

        fn start_over(&mut self) {
            let (topics, late) = (std::mem::take(&mut self.topics), self.late.take());
            let Client { id, instance, inside, .. } = *self;
            *self = Client { id, instance, topics, inside, full: true, late, ..Client::default() };
        }
    }

    struct Story {
        seed: u64,
        random: Random,
        now: i64,
        group: Members,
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
            let group = Members::new(45_000, 5_000);
            let mut story = Story { seed, random, now: 0, group, clients, errors: BTreeSet::new() };
            story.set_topics(2);
            story
        }

        /// At first the topics have only a part of their partitions.
        fn set_topics(&mut self, part: i32) {
            let topics = TOPICS.iter().zip(1..).map(|(t, n)| (t.0.into(), (Uuid([n; 16]), t.1 / part)));
            self.group.set_topics(topics.collect());
        }

        fn wait(&mut self, time: i64) {
            self.now += time;
            for id in self.group.put_out(self.now) {
                self.clients.iter_mut().filter(|c| c.id == id).for_each(|c| c.inside = false);
            }
        }

        /// The group takes a message, unless there is one of the reasons to refuse it.
        fn deliver(&mut self, n: usize, beat: &Heartbeat<'static>) -> Result<Reply, Error> {
            let c = &self.clients[n];
            let twin = |o: &Client| o.inside && o.id != c.id && o.instance == beat.instance;
            let twin = beat.instance.is_some() && self.clients.iter().any(twin);
            let is_late = beat.epoch > 0 && c.last.as_ref().is_some_and(|l| beat.epoch < l.epoch);
            let error = match beat.epoch {
                0 => twin.then_some(Error::UnreleasedInstanceId),
                _ if twin => Some(Error::FencedInstanceId),
                _ if !c.inside => Some(Error::UnknownMember),
                _ => is_late.then_some(Error::FencedMemberEpoch),
            };
            let answer = self.group.heartbeat(beat, self.now);
            assert_eq!(answer.as_ref().err(), error.as_ref(), "{beat:?}");
            if error == Some(Error::FencedMemberEpoch) {
                assert_eq!(self.group.may_store(c.id, beat.epoch), Err(Error::StaleMemberEpoch));
            }
            self.errors.extend(error.map(|e| e.code()));
            if error.is_none() {
                self.clients[n].inside = beat.epoch >= 0;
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
                    let beat = Heartbeat { epoch: -1, ..c.next() };
                    c.start_over();
                    // Sometimes the group does not hear of it, and the member joins although it never left.
                    if event < 8 {
                        let _ = self.deliver(n, &beat);
                    }
                }
                10..15 => (c.topics, c.full, c.last) = (topics, true, None),
                15..25 => {
                    let is_old = |l: &mut Heartbeat<'_>| c.last.as_ref().is_some_and(|last| l.epoch < last.epoch);
                    if let Some(beat) = c.late.take_if(is_old) {
                        let _ = self.deliver(n, &beat);
                    }
                }
                _ => {
                    if event % 2 == 0 {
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
            for c in self.clients.iter().filter(|c| c.inside) {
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
