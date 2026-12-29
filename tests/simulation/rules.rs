//! Access rules while everything goes wrong: an administrator changes them all the time, and a guest asks for things that it may do or not.
//!
//! Each answer has to be right by the rules of some moment between the question and the answer. So once a change is confirmed, no request goes by
//! the rules before it any more, and no crash brings them back.
use crate::{
    clients::{Clients, read},
    world::{GUEST, HONEST, USERS, World, user},
};
use std::collections::BTreeMap;
use velocior::{
    core::{
        Peer,
        access::{Action, Filter, Kind, Pattern, Rule, Rules},
        pass::{CLUSTER, Pass},
    },
    protocol::{error::Error, messages::*, wire::Records},
};

/// What the guest wants to do.
struct Question {
    action: Action,
    kind: Kind,
    name: String,
    /// The rules that were confirmed before it asked.
    from: usize,
}

pub struct Guard {
    guest: Peer,
    /// The rules after each change that somebody wanted.
    rules: Vec<Rules>,
    /// The last of them that are confirmed.
    sure: usize,
    /// The change without an answer yet, and what it has to remove.
    change: Option<(u64, Option<Vec<Rule>>)>,
    asked: BTreeMap<u64, Question>,
    /// Something that was confirmed may be gone, as this server does not promise more.
    lost: bool,
    pub answers: u64,
}

impl Guard {
    /// Some servers have an administrator, and rules for all others.
    pub fn new(w: &mut World) -> Guard {
        w.settings.admins = if w.random.below(3) == 0 { vec!["admin".into()] } else { Vec::new() };
        w.settings.open = w.settings.guarded() && w.random.below(3) == 0;
        let guest = Peer::new("/test".into(), Default::default());
        guest.user.set(user(GUEST)).unwrap();
        let (rules, asked) = (vec![Rules::default()], BTreeMap::new());
        Guard { guest, rules, sure: 0, change: None, asked, lost: false, answers: 0 }
    }

    /// Who wants to do harm may do everything at first, except to change the rules.
    pub fn begin(&mut self, w: &mut World) {
        use Action::*;
        if !w.settings.guarded() {
            return;
        }
        let one = |kind, name: &str, action| {
            let (name, user, host) = (name.into(), USERS[1].into(), "*".into());
            Rule { kind, name, prefix: false, user, host, action, allow: true }
        };
        let mut new: Vec<Rule> = [Kind::Topic, Kind::Group, Kind::Transaction].map(|kind| one(kind, "*", All)).into();
        new.extend(
            [Create, Describe, DescribeConfigs, AlterConfigs, IdempotentWrite].map(|a| one(Kind::Cluster, CLUSTER, a)),
        );
        self.create(w, new);
        self.settle(w);
    }

    pub fn act(&mut self, w: &mut World, c: &Clients) {
        if !w.settings.guarded() || !w.runs() {
            return;
        }
        match w.random.below(8) {
            0 if self.change.is_none() => {
                let new = (0..1 + w.random.below(3)).map(|_| rule(w, c)).collect();
                self.create(w, new);
            }
            1 if self.change.is_none() => self.delete(w, c),
            _ if self.asked.len() < 20 => self.ask(w, c),
            _ => {}
        }
    }

    fn create(&mut self, w: &mut World, new: Vec<Rule>) {
        let creations = new.iter().map(|r| create_acls_request::AclCreation {
            resource_type: r.kind as i8,
            resource_name: &r.name,
            resource_pattern_type: if r.prefix { Pattern::Prefixed } else { Pattern::Literal } as i8,
            principal: &r.user,
            host: &r.host,
            operation: r.action as i8,
            permission_type: if r.allow { 3 } else { 2 },
        });
        let number = w.send(&CreateAclsRequest { creations: creations.collect() }, 3);
        trace!("{number}: rules {new:?}");
        let mut rules = self.rules.last().unwrap().clone();
        for r in new {
            rules.add(r);
        }
        self.rules.push(rules);
        self.change = Some((number, None));
    }

    /// Removes the rules that a filter finds, except those of others.
    fn delete(&mut self, w: &mut World, c: &Clients) {
        let r = rule(w, c);
        let mut maybe = || w.random.below(2) == 0;
        let filter = Filter {
            kind: maybe().then_some(r.kind),
            name: maybe().then(|| r.name.clone()),
            pattern: [Pattern::Any, Pattern::Match, Pattern::Literal, Pattern::Prefixed][w.random.below(4) as usize],
            user: Some(r.user.clone()),
            host: None,
            action: (w.random.below(4) == 0).then_some(r.action),
            allow: (w.random.below(2) == 0).then_some(r.allow),
        };
        let one = delete_acls_request::DeleteAclsFilter {
            resource_type_filter: filter.kind.map_or(1, |k| k as i8),
            resource_name_filter: filter.name.as_deref(),
            pattern_type_filter: filter.pattern as i8,
            principal_filter: filter.user.as_deref(),
            host_filter: None,
            operation: filter.action.map_or(1, |a| a as i8),
            permission_type: filter.allow.map_or(1, |allow| if allow { 3 } else { 2 }),
        };
        let number = w.send(&DeleteAclsRequest { filters: vec![one] }, 3);
        let mut rules = self.rules.last().unwrap().clone();
        let gone = rules.find(&filter);
        trace!("{number}: no longer {gone:?}");
        for r in &gone {
            rules.remove(r);
        }
        self.rules.push(rules);
        self.change = Some((number, Some(gone)));
    }

    fn ask(&mut self, w: &mut World, c: &Clients) {
        let (kind, action) = [
            (Kind::Topic, Action::Describe),
            (Kind::Topic, Action::Describe),
            (Kind::Topic, Action::Read),
            (Kind::Topic, Action::Write),
            (Kind::Topic, Action::DescribeConfigs),
            (Kind::Topic, Action::Delete),
            (Kind::Group, Action::Describe),
            (Kind::Group, Action::Read),
            (Kind::Cluster, Action::Describe),
        ][w.random.below(9) as usize];
        let name = name(w, c, kind);
        let n = &name[..];
        let number = match (kind, action) {
            (Kind::Topic, Action::Read) => {
                use fetch_request::*;
                let part = FetchPartition { partition_max_bytes: 1, ..Default::default() };
                let topics = vec![FetchTopic { topic: n, partitions: vec![part], ..Default::default() }];
                w.send_from(GUEST, &FetchRequest { topics, max_bytes: 1, ..Default::default() }, 12)
            }
            (Kind::Topic, Action::Write) => {
                use produce_request::*;
                let partition_data = vec![PartitionProduceData { index: 0, records: Records::Here(&[]) }];
                let topic_data = vec![TopicProduceData { name: n, partition_data, ..Default::default() }];
                w.send_from(GUEST, &ProduceRequest { acks: -1, topic_data, ..Default::default() }, 9)
            }
            (Kind::Topic, Action::DescribeConfigs) => {
                use describe_configs_request::*;
                let resources =
                    vec![DescribeConfigsResource { resource_type: 2, resource_name: n, ..Default::default() }];
                w.send_from(GUEST, &DescribeConfigsRequest { resources, ..Default::default() }, 4)
            }
            // Never one of those that the others use.
            (Kind::Topic, Action::Delete) => {
                let r = DeleteTopicsRequest { topic_names: vec!["nothing"], timeout_ms: 1000, ..Default::default() };
                w.send_from(GUEST, &r, 5)
            }
            (Kind::Group, Action::Read) => {
                let r = HeartbeatRequest { group_id: n, generation_id: 1, member_id: "nobody", ..Default::default() };
                w.send_from(GUEST, &r, 4)
            }
            (Kind::Group, _) => {
                let r = DescribeGroupsRequest { groups: vec![n], include_authorized_operations: true };
                w.send_from(GUEST, &r, 5)
            }
            _ => {
                let topic = metadata_request::MetadataRequestTopic { name: Some(n), ..Default::default() };
                let r = MetadataRequest {
                    topics: (w.random.below(3) > 0).then(|| vec![topic]).filter(|_| kind == Kind::Topic),
                    allow_auto_topic_creation: false,
                    include_cluster_authorized_operations: true,
                    include_topic_authorized_operations: true,
                };
                w.send_from(GUEST, &r, 10)
            }
        };
        self.asked.insert(number, Question { action, kind, name, from: self.sure });
    }

    pub fn hear(&mut self, w: &mut World) {
        let number = self.change.as_ref().map(|c| c.0);
        if let Some((_, answer)) = w.answers.extract_if(.., |a| Some(a.0) == number).next()
            && let Some((_, gone)) = self.change.take()
        {
            let bytes = answer.bytes().expect("the server closed the connection of an administrator");
            if let Some(gone) = gone {
                let r: DeleteAclsResponse = read(&bytes, 3);
                let mut found: Vec<_> = r.filter_results[0].matching_acls.iter().map(removed).collect();
                found.sort();
                assert_eq!(
                    (r.filter_results[0].error_code, &found),
                    (0, &gone),
                    "other rules went than those that were meant"
                );
            } else {
                let r: CreateAclsResponse = read(&bytes, 3);
                assert!(r.results.iter().all(|r| r.error_code == 0), "{r:?}");
            }
            self.sure = self.rules.len() - 1;
        }
        for (number, answer) in w.answers.extract_if(.., |a| self.asked.contains_key(&a.0)).collect::<Vec<_>>() {
            let q = self.asked.remove(&number).unwrap();
            let bytes = answer.bytes().expect("the server closed the connection of a guest");
            for (name, error, actions) in outcome(&q, &bytes) {
                self.answers += 1;
                let refused = match q.kind {
                    Kind::Topic => Error::TopicNotAllowed,
                    _ => Error::GroupNotAllowed,
                };
                let fits = |rules: &Rules| {
                    let pass = Pass::new(&self.guest, Some(rules), w.settings.open);
                    let may = match (q.kind, q.action) {
                        (Kind::Cluster, _) => true,
                        // Whoever may see topics learns that there is none.
                        (Kind::Topic, Action::Delete) => {
                            let right =
                                error == Error::UnknownTopicOrPartition.code() || pass.may(q.action, q.kind, &name);
                            pass.cluster(q.action).is_ok() || right && pass.may(Action::Describe, q.kind, &name)
                        }
                        _ => pass.may(q.action, q.kind, &name),
                    };
                    may == (error != refused.code()) && actions.is_none_or(|a| a == pass.actions(true, q.kind, &name))
                };
                assert!(
                    self.rules[q.from..].iter().any(fits),
                    "{number}: {:?} of {:?} {name} ends with {error} and {actions:?}, which none of {} sets of rules says: {:?}",
                    q.action,
                    q.kind,
                    self.rules.len() - q.from,
                    self.rules.last().unwrap().find(&Filter::default()),
                );
            }
        }
    }

    /// Everybody hears an answer.
    pub fn settle(&mut self, w: &mut World) {
        for _ in 0..200_000 {
            self.hear(w);
            if self.change.is_none() && self.asked.is_empty() {
                return;
            }
            if !w.turn() {
                w.pass(1);
            }
        }
        panic!("no answer to a question about the rules: {}", w.state());
    }

    /// The server is gone. Whether the last change counts shows later.
    pub fn disconnect(&mut self) {
        self.change = None;
        self.asked.clear();
    }

    /// After a start the rules are those that were confirmed last, or those of the change behind it.
    pub fn check(&mut self, w: &mut World, c: &mut Clients, lost: bool) {
        self.lost |= lost;
        if !w.settings.guarded() || !w.runs() {
            return;
        }
        let r = DescribeAclsRequest {
            resource_type_filter: 1,
            resource_name_filter: None,
            pattern_type_filter: Pattern::Any as i8,
            principal_filter: None,
            host_filter: None,
            operation: 1,
            permission_type: 1,
        };
        let number = w.send_from(HONEST, &r, 3);
        let Some(bytes) = c.wait(w, number) else { return };
        let r: DescribeAclsResponse = read(&bytes, 3);
        assert_eq!(r.error_code, 0);
        let mut found = Vec::new();
        for of in &r.resources {
            found.extend(of.acls.iter().map(|a| Rule {
                kind: Kind::from(of.resource_type).unwrap(),
                name: of.resource_name.into(),
                prefix: of.pattern_type == Pattern::Prefixed as i8,
                user: a.principal.into(),
                host: a.host.into(),
                action: Action::from(a.operation).unwrap(),
                allow: a.permission_type == 3,
            }));
        }
        found.sort();
        let from = if self.lost { 0 } else { self.sure };
        let same = |i: &usize| self.rules[*i].find(&Filter::default()) == found;
        let Some(now) = (from..self.rules.len()).rev().find(same) else {
            panic!("after the start there are the rules {found:?}, which is none of {}", self.rules.len() - from);
        };
        self.rules.truncate(now + 1);
        (self.sure, self.lost) = (now, false);
    }
}

fn removed(r: &delete_acls_response::DeleteAclsMatchingAcl<'_>) -> Rule {
    Rule {
        kind: Kind::from(r.resource_type).unwrap(),
        name: r.resource_name.into(),
        prefix: r.pattern_type == Pattern::Prefixed as i8,
        user: r.principal.into(),
        host: r.host.into(),
        action: Action::from(r.operation).unwrap(),
        allow: r.permission_type == 3,
    }
}

/// What the answer says about each thing: its name, the error, and everything that may be done with it if it says so.
fn outcome(q: &Question, bytes: &[u8]) -> Vec<(String, i16, Option<i32>)> {
    let one = |error| vec![(q.name.clone(), error, None)];
    match (q.kind, q.action) {
        (Kind::Topic, Action::Read) => one(read::<FetchResponse>(bytes, 12).responses[0].partitions[0].error_code),
        (Kind::Topic, Action::Write) => {
            one(read::<ProduceResponse>(bytes, 9).responses[0].partition_responses[0].error_code)
        }
        (Kind::Topic, Action::DescribeConfigs) => one(read::<DescribeConfigsResponse>(bytes, 4).results[0].error_code),
        (Kind::Topic, Action::Delete) => {
            vec![("nothing".into(), read::<DeleteTopicsResponse>(bytes, 5).responses[0].error_code, None)]
        }
        (Kind::Group, Action::Read) => one(read::<HeartbeatResponse>(bytes, 4).error_code),
        (Kind::Group, _) => {
            let r: DescribeGroupsResponse = read(bytes, 5);
            let g = &r.groups[0];
            vec![(q.name.clone(), g.error_code, (g.error_code == 0).then_some(g.authorized_operations))]
        }
        (Kind::Cluster, _) => {
            let r: MetadataResponse = read(bytes, 10);
            vec![(CLUSTER.into(), 0, Some(r.cluster_authorized_operations))]
        }
        _ => {
            let r: MetadataResponse = read(bytes, 10);
            let one = |t: &metadata_response::MetadataResponseTopic<'_>| {
                (t.name.unwrap().into(), t.error_code, (t.error_code == 0).then_some(t.topic_authorized_operations))
            };
            r.topics.iter().map(one).collect()
        }
    }
}

/// Something that a rule or a question can be about.
fn name(w: &mut World, c: &Clients, kind: Kind) -> String {
    match kind {
        Kind::Cluster => CLUSTER.into(),
        Kind::Group => format!("group-{}", w.random.below(3)),
        _ => {
            let all: Vec<&String> = c.topics.values().map(|t| &t.name).collect();
            let some = all.get(w.random.below(all.len() as u64 + 1) as usize);
            some.map_or("nothing".into(), |name| name.to_string())
        }
    }
}

/// Any rule for the guest, for its role or for everybody. Most of them matter for what it asks for.
fn rule(w: &mut World, c: &Clients) -> Rule {
    use Action::*;
    let kind = [Kind::Topic, Kind::Topic, Kind::Topic, Kind::Group, Kind::Cluster][w.random.below(5) as usize];
    let (mut name, mut prefix) = (name(w, c, kind), false);
    if kind != Kind::Cluster {
        match w.random.below(4) {
            0 => name = "*".into(),
            1 => {
                name.truncate(1 + w.random.below(name.len() as u64) as usize);
                prefix = true;
            }
            // It takes space, and nothing begins like that.
            2 if w.random.below(5) == 0 => name = "x".repeat(200 + w.random.below(4000) as usize),
            _ => {}
        }
    }
    let actions = [All, Read, Write, Create, Delete, Alter, Describe, DescribeConfigs, AlterConfigs, ClusterAction];
    Rule {
        kind,
        name: name.into(),
        prefix,
        user: ["User:*", "Role:visitors", USERS[GUEST], USERS[GUEST]][w.random.below(4) as usize].into(),
        host: ["*", "*", "test", "elsewhere"][w.random.below(4) as usize].into(),
        action: actions[w.random.below(actions.len() as u64) as usize],
        allow: w.random.below(3) > 0,
    }
}
