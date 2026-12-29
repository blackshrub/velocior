//! Groups in Kafka's new consumer protocol (KIP-848), where the server shares out the partitions. What happens in such a group is in `members`.
//! Here it meets the rest of the core: requests, timers, topics and the journal.
use super::*;
use crate::core::members::{AWAY, Heartbeat, LEAVES, Members as Consumers, Partitions};

/// How long a member may be silent, and how often it should come, in milliseconds. The same as in Kafka, where the server sets both too.
const SILENT: i32 = 45_000;
const INTERVAL: i32 = 5_000;
/// The one way to share out partitions, by the name that it has in Kafka.
const UNIFORM: &str = "uniform";

/// The new kind of group.
#[derive(Default)]
pub struct Shared {
    members: Option<Box<Consumers>>,
    /// The change of a topic that the members already know about.
    topics: Option<u64>,
    /// The entry in the journal that last changed a member.
    changed: u64,
}

impl Group {
    /// Whether nobody is in it, whichever kind it is.
    pub(super) fn is_empty(&self) -> bool {
        self.phase == Phase::Empty && self.consumers().is_none_or(|c| c.len() == 0)
    }

    pub(super) fn state(&self) -> &'static str {
        self.consumers().map_or(self.phase.name(), Consumers::state)
    }

    pub(super) fn consumers(&self) -> Option<&Consumers> {
        self.shared.members.as_deref()
    }

    /// Turns a group without members into one of the new kind, unless it is one. The epochs go on where the generations ended.
    pub(super) fn share(&mut self) -> &mut Consumers {
        self.shared.members.get_or_insert_with(|| {
            (self.kind, self.protocol, self.leader) = (CONSUMER.into(), None, "".into());
            self.stored.clear();
            Box::new(Consumers::new(self.generation, SILENT, INTERVAL))
        })
    }

    /// Turns it back.
    pub(super) fn unshare(&mut self) {
        if let Some(c) = std::mem::take(&mut self.shared).members {
            self.generation = self.generation.max(c.epoch());
        }
    }
}

/// Kafka's own checks. What is missing in a request is something that the member has to say in this state.
fn check(r: &ConsumerGroupHeartbeatRequest<'_>, version: i16) -> Result<(), Error> {
    let (joins, empty) = (r.member_epoch == 0, |s: Option<&str>| s.is_some_and(str::is_empty));
    let nameless = r.group_id.is_empty() || empty(r.instance_id) || empty(r.rack_id);
    // In the first version the server gave out the ids.
    let unknown = r.member_id.is_empty() && !(joins && version == 0);
    let subscribes = r.subscribed_topic_names.is_some() || r.subscribed_topic_regex.is_some();
    let silent = r.rebalance_timeout_ms < 0 || !subscribes;
    let bad_join = joins && (silent || r.topic_partitions.as_ref().is_none_or(|t| !t.is_empty()));
    let bad_leave = r.member_epoch < AWAY || r.member_epoch == AWAY && r.instance_id.is_none();
    if nameless || unknown || bad_join || bad_leave {
        Err(Error::InvalidRequest)
    } else if r.server_assignor.is_some_and(|a| a != UNIFORM) {
        Err(Error::UnsupportedAssignor)
    } else {
        Ok(())
    }
}

impl Core {
    pub(in crate::core) fn consumer_heartbeat(
        &mut self,
        call: &Call,
        r: &ConsumerGroupHeartbeatRequest<'_>,
        out: &mut Out,
    ) {
        use consumer_group_heartbeat_response::*;
        let made = if r.member_id.is_empty() { self.fresh_id() } else { String::new() };
        let member = if r.member_id.is_empty() { &made } else { r.member_id };
        let (message, after) = match self.beat(call, r, member) {
            Ok((reply, after)) => {
                let topics = |all: &Partitions| members::by_topic(all).into_iter();
                let topic = |(topic_id, partitions)| TopicPartitions { topic_id, partitions };
                let assignment =
                    reply.assignment.as_ref().map(|a| Assignment { topic_partitions: topics(a).map(topic).collect() });
                let message = ConsumerGroupHeartbeatResponse {
                    member_id: Some(member),
                    member_epoch: reply.epoch,
                    heartbeat_interval_ms: reply.interval,
                    assignment,
                    ..Default::default()
                };
                (message, after)
            }
            Err(e) => {
                let (error_code, error_message) = (e.code(), e.message());
                (ConsumerGroupHeartbeatResponse { error_code, error_message, ..Default::default() }, 0)
            }
        };
        let answer = answer(call, &message);
        self.reply_after(after.max(self.group_settings.changed), call.from, answer, out);
    }

    /// With the entry in the journal that the reply has to wait for.
    fn beat(
        &mut self,
        call: &Call,
        r: &ConsumerGroupHeartbeatRequest<'_>,
        member: &str,
    ) -> Result<(members::Reply, u64), Error> {
        check(r, call.request.version)?;
        let pass = self.pass(call);
        pass.group(Action::Read, r.group_id)?;
        r.subscribed_topic_names.iter().flatten().try_for_each(|name| pass.topic(Action::Describe, name))?;
        let (now, joins) = (self.now.steady, r.member_epoch == 0);
        let policy = self.group_settings.for_group(r.group_id);
        if joins && !policy.consumer {
            return Err(Error::UnsupportedVersion);
        }
        // Its member may already have said something newer on another connection. Whoever leaves does not wait for the answer.
        if call.peer.is_gone() && r.member_epoch > LEAVES {
            return Err(Error::UnknownMember);
        }
        match self.groups.get(r.group_id) {
            Some(g) if g.consumers().is_some() || joins && g.is_empty() && g.invited.is_empty() => {}
            Some(_) if joins => return Err(Error::GroupIdNotFound),
            None if joins => {}
            _ => return Err(Error::UnknownMember),
        }
        let consumers = self.groups.get(r.group_id).and_then(Group::consumers);
        if joins && consumers.is_some_and(|c| c.full(policy.consumer_size, member, r.instance_id)) {
            return Err(Error::GroupMaxSizeReached);
        }
        let has = consumers.and_then(|c| c.pattern(member));
        // Some clients send an empty pattern beside their names, and that means none.
        let new = |p: &&str| !p.is_empty() && has != Some(*p) && r.member_epoch >= 0;
        let pattern = r.subscribed_topic_regex.filter(new);
        if let Some(p) = pattern {
            // This use ends with the request. That of the member is counted where its change takes effect.
            let mut looked = 0;
            let valid = self.patterns.add(p, self.topics.names().inspect(|_| looked += 1));
            self.spent += looked;
            if !valid {
                return Err(Error::InvalidRegularExpression);
            }
        }
        self.group(r.group_id);
        let (id, _) = self.groups.get_key_value(r.group_id).unwrap();
        let id = id.clone();
        let g = self.groups.get_mut(&id).unwrap();
        // New rules can change which topics a pattern finds.
        let last = Some(self.topics.last.max(self.rules.changed));
        let known = std::mem::replace(&mut g.shared.topics, last) == last;
        let c = g.share();
        c.configure(policy);
        if !known || r.subscribed_topic_names.is_some() || pattern.is_some() {
            // As in Kafka, a pattern finds what the member may see whose request led to this look.
            let pass = Pass::new(&call.peer, self.settings.guarded().then_some(&*self.rules.now), self.settings.open);
            let seen = |name: &&str| pass.may(Action::Describe, Kind::Topic, name);
            let found = |p: &str| (p.to_string(), self.patterns.names(p).filter(seen).map(String::from).collect());
            let matches: BTreeMap<String, BTreeSet<String>> =
                c.patterns().into_iter().chain(pattern).map(found).collect();
            let mut names = c.topics();
            names.extend(r.subscribed_topic_names.iter().flatten());
            names.extend(matches.values().flatten().map(|n| &n[..]));
            self.spent += names.len() as u64;
            let topics = names.into_iter().filter_map(|n| self.topics.named(n));
            let topics = topics.map(|t| (t.name.to_string(), (t.id, t.count() as i32))).collect();
            c.set_topics(topics, matches);
        }
        let owned = r.topic_partitions.as_ref();
        let beat = Heartbeat {
            member,
            instance: r.instance_id,
            client: call.request.client(),
            host: &call.peer.address,
            epoch: r.member_epoch,
            topics: r.subscribed_topic_names.clone(),
            pattern: r.subscribed_topic_regex,
            owned: owned.map(|all| all.iter().flat_map(|t| t.partitions.iter().map(|p| (t.topic_id, *p))).collect()),
            rebalance: r.rebalance_timeout_ms,
        };
        let reply = c.heartbeat(&beat, now);
        let end = c.end(member);
        self.write_consumers(&id);
        self.watch(&id, end);
        if let Some(p) = pattern {
            self.patterns.remove(p);
        }
        let reply = reply?;
        // An assignment tells about topics. Those have to exist after a power cut too.
        let topics = if reply.assignment.is_some() { self.topics.last } else { 0 };
        Ok((reply, self.groups[&id].shared.changed.max(topics)))
    }

    /// Writes down what is new about the members.
    fn write_consumers(&mut self, id: &Arc<str>) {
        let Some(c) = self.groups.get_mut(id).and_then(|g| g.shared.members.as_mut()) else { return };
        self.spent += c.take_work();
        for member in c.take_news() {
            let (mut w, c) = (Writer::default(), self.groups[id].consumers().unwrap());
            let epoch = c.epoch();
            match c.kept(&member) {
                Some(member) => Change::Consumer { group: id, epoch, member },
                None => Change::NoConsumer { group: id, epoch, time: self.now.wall, id: Some(&member) },
            }
            .write(&mut w);
            let fits = self.record(&w.buf);
            debug_assert!(fits, "a member that is longer than a chunk");
        }
    }

    /// Sees to it that somebody looks at the group at this time, or before. One without members needs nobody.
    fn watch(&mut self, id: &Arc<str>, end: Option<i64>) {
        let g = self.groups.get_mut(id).unwrap();
        let empty = g.is_empty();
        let old = g.timer.take_if(|at| empty || end.is_some_and(|end| end < at.0));
        if let Some(at) = &old {
            self.timers.remove(at);
        }
        if let Some(end) = end.filter(|_| !empty && self.groups[id].timer.is_none()) {
            let timer = self.timer(end - self.now.steady, Timer::Silent(id.clone()));
            self.group(id).timer = Some(timer);
        }
    }

    /// Somebody may have been silent for too long, or did not give back in time what it was told to.
    pub(in crate::core) fn silence_ends(&mut self, id: &Arc<str>) {
        let Some(g) = self.groups.get_mut(id) else { return };
        g.timer = None;
        let Some(c) = g.shared.members.as_mut() else { return };
        c.put_out(self.now.steady);
        let end = c.next_end();
        self.spent += c.len() as u64;
        self.write_consumers(id);
        self.watch(id, end);
    }

    pub(super) fn apply_consumers(&mut self, change: &Change<'_>, entry: u64) {
        let (Change::Consumer { group, .. } | Change::NoConsumer { group, .. }) = change else { return };
        let g = self.group(group);
        (g.changed, g.shared.changed) = (entry, entry);
        match change {
            Change::Consumer { epoch, member, .. } => g.share().put(*epoch, member),
            Change::NoConsumer { epoch, time, id, .. } => {
                g.since = *time;
                g.share().take_out(*epoch, *id);
            }
            _ => {}
        }
        for (pattern, begins) in g.share().take_uses() {
            if begins {
                self.patterns.add(&pattern, self.topics.names());
            } else {
                self.patterns.remove(&pattern);
            }
        }
    }

    /// Everything a start needs to know about the members of such a group.
    pub(super) fn write_all_consumers(id: &str, g: &Group, w: &mut Writer) {
        let Some(c) = g.consumers() else { return };
        let epoch = c.epoch();
        Change::NoConsumer { group: id, epoch, time: g.since, id: None }.write(w);
        c.each().for_each(|(member, _)| Change::Consumer { group: id, epoch, member }.write(w));
    }

    pub(super) fn wake_consumers(&mut self, id: &Arc<str>) {
        let Some(c) = self.groups.get_mut(id).and_then(|g| g.shared.members.as_mut()) else { return };
        c.configure(self.group_settings.for_group(id));
        c.wake(self.now.steady, self.settings.durable);
        let end = c.next_end();
        self.watch(id, end);
    }

    pub(in crate::core) fn describe_consumers(
        &mut self,
        call: &Call,
        r: &ConsumerGroupDescribeRequest<'_>,
        out: &mut Out,
    ) {
        use consumer_group_describe_response::*;
        let assignment = |all: Vec<(Uuid, Vec<i32>)>| {
            let topic =
                |(id, partitions)| TopicPartitions { topic_id: id, topic_name: name(&self.topics, id), partitions };
            Assignment { topic_partitions: all.into_iter().map(topic).collect() }
        };
        let (mut groups, mut count, pass) = (Vec::new(), 0, self.pass(call));
        for id in &r.group_ids {
            let refused = |e: Error| {
                let (error_code, error_message) = (e.code(), e.message());
                DescribedGroup { error_code, error_message, group_id: id, ..Default::default() }
            };
            if let Err(e) = pass.group(Action::Describe, id) {
                groups.push(refused(e));
                continue;
            }
            let Some(c) = self.groups.get(*id).and_then(Group::consumers) else {
                groups.push(refused(Error::GroupIdNotFound));
                continue;
            };
            let members = c.each().map(|(m, target)| {
                count += m.owned.iter().map(|t| 1 + t.1.len()).sum::<usize>();
                Member {
                    member_id: m.id,
                    instance_id: m.instance,
                    member_epoch: m.epoch,
                    client_id: m.client,
                    client_host: m.host,
                    subscribed_topic_names: m.topics,
                    subscribed_topic_regex: m.pattern,
                    assignment: assignment(m.owned),
                    target_assignment: assignment(target),
                    // One that uses this protocol. A group can have no others here.
                    member_type: 1,
                    ..Default::default()
                }
            });
            let members: Vec<_> = members.collect();
            // The names of topics that the client may not see must not come out here either.
            let assigned = members.iter().flat_map(|m| [&m.assignment, &m.target_assignment]);
            if let Err(e) = (assigned.flat_map(|a| &a.topic_partitions))
                .try_for_each(|t| pass.topic(Action::Describe, t.topic_name))
            {
                groups.push(refused(e));
                continue;
            }
            groups.push(DescribedGroup {
                group_id: id,
                group_state: c.state(),
                group_epoch: c.epoch(),
                assignment_epoch: c.epoch(),
                assignor_name: UNIFORM,
                members,
                authorized_operations: pass.actions(r.include_authorized_operations, Kind::Group, id),
                ..Default::default()
            });
        }
        let after = r.group_ids.iter().map(|g| self.group_based_on(g)).max().unwrap_or(0);
        let answer = answer(call, &ConsumerGroupDescribeResponse { groups, ..Default::default() });
        self.spent += count as u64;
        self.reply_after(after, call.from, answer, out);
    }
}
