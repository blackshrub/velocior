//! Broker defaults and settings for group membership and transactions. On a heartbeat only the parsed policy and a single group lookup are needed.
use super::{
    change::Change,
    configs::{DEFAULT, GIVEN_AT_START, Kind, Known, OF_SERVER, known},
    directory::Configs,
    directory::Directory,
};
use crate::protocol::wire::{Malformed, Writer};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

pub const OF_GROUP: i8 = 32;
/// An internal replacement of only the settings brought over from another cluster.
pub(crate) const COPIED: i8 = -OF_GROUP;
const BROKER: i8 = 2;
const CLUSTER: i8 = 3;
pub(crate) const GROUP: i8 = 8;

const SERVER_OPTIONS: &[Known] = known! {
    "num.partitions" Kind::Int(1), "1", "Number of partitions for a new topic when no count is given.";
    "auto.create.topics.enable" Kind::Bool, "true", "Whether a metadata request can create a topic.";
    "message.max.bytes" Kind::Int(1), super::configs::MESSAGE_DEFAULT, "Largest batch in bytes unless the topic has its own limit.";
    "log.cleaner.compaction.strategy" super::configs::STRATEGY, "offset", "Default order of records for compacted topics.";
    "log.cleaner.compaction.strategy.header" Kind::Header, "version", "Default name of the header containing the signed 64-bit version.";
    "velocior.max.log.bytes" Kind::Long(-1), "-1", "Total retention budget in bytes, at least 1 GB or -1 for no limit.";
    "transaction.max.timeout.ms" Kind::Int(1), "900000", "Longest time in milliseconds that a producer may ask for to finish a transaction.";
    "transaction.two.phase.commit.enable" Kind::Bool, "false", "Whether a producer can ask for transactions that stay open until somebody decides them.";
    "transactional.id.expiration.ms" Kind::Int(1), "604800000", "How long an unused transactional id is remembered, in milliseconds.";
    "producer.id.expiration.ms" Kind::Int(1), "86400000", "How long a partition remembers a producer that sends nothing, in milliseconds.";
    "group.min.session.timeout.ms" Kind::Int(1), "6000", "Shortest session allowed in a classic group, in milliseconds.";
    "group.max.session.timeout.ms" Kind::Int(1), "1800000", "Longest session allowed in a classic group, in milliseconds.";
    "group.max.size" Kind::Int(1), "2147483647", "Maximum members in a classic group.";
    "group.consumer.max.size" Kind::Int(1), "2147483647", "Maximum members in a consumer group.";
    "group.consumer.session.timeout.ms" Kind::Int(1), "45000", "How long a consumer can be silent, in milliseconds.";
    "group.consumer.min.heartbeat.interval.ms" Kind::Int(1), "5000", "Shortest allowed consumer heartbeat interval, in milliseconds.";
    "group.consumer.heartbeat.interval.ms" Kind::Int(1), "5000", "Milliseconds between consumer heartbeats.";
    "group.consumer.assignment.interval.ms" Kind::Int(0), "1000", "Minimum milliseconds between assignments when consumers join. If nobody sets it, the wait also ends when nobody has joined for 100 ms.";
    "group.coordinator.rebalance.protocols" Kind::Some(&["classic", "consumer"]), "classic,consumer", "Group protocols available to new clients.";
};

const GROUP_OPTIONS: &[Known] = known! {
    "consumer.session.timeout.ms" Kind::Int(1), "45000", "How long a consumer can be silent, in milliseconds.";
    "consumer.heartbeat.interval.ms" Kind::Int(1), "5000", "Milliseconds between consumer heartbeats.";
    "consumer.assignment.interval.ms" Kind::Int(0), "1000", "Minimum milliseconds between assignments when consumers join. If nobody sets it, the wait also ends when nobody has joined for 100 ms.";
    "share.auto.offset.reset" Kind::OneOf(&["earliest", "latest"]), "latest", "Initial offset preference for a share group. Share consumption is not available yet.";
};

pub fn options(kind: i8) -> &'static [Known] {
    match kind {
        OF_SERVER => SERVER_OPTIONS,
        OF_GROUP => GROUP_OPTIONS,
        _ => &[],
    }
}

pub fn find(kind: i8, key: &str) -> Option<&'static Known> {
    options(kind).iter().find(|k| k.name == key)
}

fn value<'a>(set: &'a [(String, String)], key: &str) -> Option<&'a str> {
    set.iter().find(|c| c.0 == key).map(|c| c.1.as_str())
}

pub(crate) fn parent(topic_key: &str) -> Option<&'static Known> {
    let key = match topic_key {
        "max.message.bytes" => "message.max.bytes",
        "compaction.strategy" => "log.cleaner.compaction.strategy",
        "compaction.strategy.header" => "log.cleaner.compaction.strategy.header",
        _ => return None,
    };
    find(OF_SERVER, key)
}

fn check(kind: i8, set: &Configs) -> Result<(), String> {
    for (i, (key, v)) in set.iter().enumerate() {
        let k = find(kind, key).ok_or_else(|| format!("Unknown setting {key}."))?;
        if value(&set[..i], key).is_some() {
            return Err(format!("The setting {key} is given twice."));
        }
        if v.len() > k.kind.broker_limit() || !k.kind.allows(v) {
            return Err(format!("Invalid value for {key}. {}", k.about));
        }
        if key == "num.partitions" && v.parse::<i32>().unwrap() > super::topics::MOST {
            return Err(format!("A topic can start with at most {} partitions.", super::topics::MOST));
        }
        if key == "velocior.max.log.bytes" && (0..1_000_000_000).contains(&v.parse::<i64>().unwrap()) {
            return Err(k.about.into());
        }
        if key == "group.coordinator.rebalance.protocols" {
            let mut protocols: Vec<_> = v.split(',').map(str::trim).collect();
            protocols.sort_unstable();
            if protocols != ["classic"] && protocols != ["classic", "consumer"] {
                return Err("Enable classic alone or classic,consumer.".into());
            }
        }
    }
    Ok(())
}

pub fn validate(start: &Configs) -> Result<(), String> {
    check(OF_SERVER, start)?;
    // The others have an option of their own.
    if let Some((key, _)) =
        start.iter().find(|(key, _)| !["group.", "transaction", "producer."].iter().any(|p| key.starts_with(p)))
    {
        return Err(format!("The option --config cannot set {key}. Use the option for it, see --help."));
    }
    Layers::default().policy(start).validate()
}

#[derive(Clone, Copy)]
pub(super) struct Policy {
    pub min: i32,
    pub max: i32,
    pub classic_size: usize,
    pub consumer_size: usize,
    pub session: i32,
    pub heartbeat: i32,
    min_heartbeat: i32,
    /// None if nobody has set it, see `members::Members::due`.
    pub assignment: Option<i32>,
    pub consumer: bool,
    /// The longest time that a transaction may ask for.
    pub transaction: i32,
    /// Whether it may ask for no limit at all.
    pub two_phase: bool,
    /// How long a name for transactions is remembered, and a producer in a partition.
    pub name_life: i64,
    pub producer_life: i64,
}

impl Policy {
    fn validate(self) -> Result<(), String> {
        if self.min > self.max {
            return Err("group.min.session.timeout.ms exceeds group.max.session.timeout.ms.".into());
        }
        if self.heartbeat < self.min_heartbeat || self.heartbeat >= self.session {
            return Err("group.consumer.heartbeat.interval.ms must reach the minimum and be shorter than group.consumer.session.timeout.ms.".into());
        }
        Ok(())
    }
}

#[derive(Default, Clone)]
pub(crate) struct Layers {
    broker: Arc<Configs>,
    cluster: Arc<Configs>,
}

impl Layers {
    fn policy(&self, start: &Configs) -> Policy {
        let set = |key| value(&self.broker, key).or_else(|| value(&self.cluster, key)).or_else(|| value(start, key));
        let get = |key| set(key).unwrap_or_else(|| find(OF_SERVER, key).unwrap().default);
        let number = |key| get(key).parse::<i32>().unwrap();
        Policy {
            min: number("group.min.session.timeout.ms"),
            max: number("group.max.session.timeout.ms"),
            classic_size: number("group.max.size") as usize,
            consumer_size: number("group.consumer.max.size") as usize,
            session: number("group.consumer.session.timeout.ms"),
            heartbeat: number("group.consumer.heartbeat.interval.ms"),
            min_heartbeat: number("group.consumer.min.heartbeat.interval.ms"),
            assignment: set("group.consumer.assignment.interval.ms").map(|v| v.parse().unwrap()),
            consumer: get("group.coordinator.rebalance.protocols").split(',').any(|v| v.trim() == "consumer"),
            transaction: number("transaction.max.timeout.ms"),
            two_phase: get("transaction.two.phase.commit.enable") == "true",
            name_life: number("transactional.id.expiration.ms") as i64,
            producer_life: number("producer.id.expiration.ms") as i64,
        }
    }
}

/// The last values received from this source. A local edit must not be mistaken for a source update.
#[derive(Debug, PartialEq)]
pub(super) struct Source {
    cluster: String,
    set: Configs,
}

pub(super) fn write(w: &mut Writer, kind: i8, name: &str, set: &Configs, source: Option<&Source>) {
    let mut configs: Vec<_> = set.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    if let Some(source) = source {
        // No valid setting has an empty key. Both halves have to survive a crash together.
        configs.push(("", &source.cluster));
        configs.extend(source.set.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    }
    Change::GroupSettings { kind: if source.is_some() { COPIED } else { kind }, name, configs }.write(w);
}

#[derive(Clone, Default)]
struct Overrides {
    source: Option<Arc<Source>>,
    set: Arc<Configs>,
    assignment: Option<i32>,
    session: Option<i32>,
    heartbeat: Option<i32>,
}

impl Overrides {
    fn new(set: Arc<Configs>) -> Self {
        let number = |key| value(&set, key).and_then(|v| v.parse().ok());
        Self {
            source: None,
            assignment: number("consumer.assignment.interval.ms"),
            session: number("consumer.session.timeout.ms"),
            heartbeat: number("consumer.heartbeat.interval.ms"),
            set,
        }
    }

    fn on(&self, mut policy: Policy) -> Policy {
        policy.assignment = self.assignment.or(policy.assignment);
        policy.session = self.session.unwrap_or(policy.session);
        policy.heartbeat = self.heartbeat.unwrap_or(policy.heartbeat);
        policy
    }
}

/// Changing a broker setting must not invalidate even one group. Keep the extremes so a change never scans all groups.
#[derive(Default)]
struct Bounds {
    sessions_with_default_heartbeat: BTreeMap<i32, usize>,
    heartbeats_with_default_session: BTreeMap<i32, usize>,
    heartbeats: BTreeMap<i32, usize>,
}

impl Bounds {
    fn count(&mut self, group: &Overrides, add: bool) {
        let adjust = |counts: &mut BTreeMap<i32, usize>, n| {
            let count = counts.entry(n).or_default();
            if add {
                *count += 1;
            } else {
                *count -= 1;
                if *count == 0 {
                    counts.remove(&n);
                }
            }
        };
        if let Some(n) = group.heartbeat {
            adjust(&mut self.heartbeats, n);
            if group.session.is_none() {
                adjust(&mut self.heartbeats_with_default_session, n);
            }
        } else if let Some(n) = group.session {
            adjust(&mut self.sessions_with_default_heartbeat, n);
        }
    }

    fn check(&self, policy: Policy) -> Result<(), String> {
        if self.sessions_with_default_heartbeat.first_key_value().is_some_and(|(&s, _)| policy.heartbeat >= s)
            || self.heartbeats_with_default_session.last_key_value().is_some_and(|(&h, _)| h >= policy.session)
            || self.heartbeats.first_key_value().is_some_and(|(&h, _)| h < policy.min_heartbeat)
        {
            return Err("The new broker settings conflict with a group's session timeout or heartbeat interval.".into());
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct View {
    layers: Layers,
    groups: BTreeMap<Arc<str>, Overrides>,
}

#[derive(Clone)]
struct Update {
    name: Arc<str>,
    kind: i8,
    overrides: Overrides,
}

impl Layers {
    fn put(&mut self, name: &str, new: Arc<Configs>) {
        if name.is_empty() {
            self.cluster = new;
        } else {
            self.broker = new;
        }
    }

    fn valid(&self, start: &Configs) -> Result<(), String> {
        // The cluster defaults must also work without the local override.
        Self { cluster: self.cluster.clone(), ..Default::default() }.policy(start).validate()?;
        self.policy(start).validate()
    }
}

impl View {
    fn put(&mut self, update: Update) {
        let Update { kind, name, overrides } = update;
        if kind == OF_SERVER {
            self.layers.put(&name, overrides.set);
        } else if overrides.set.is_empty() && overrides.source.is_none() {
            self.groups.remove(&name);
        } else {
            self.groups.insert(name, overrides);
        }
    }

    /// A migration must still compare a group whose last imported setting was deleted locally.
    /// Count hidden groups towards the page limit too, to bound time under the read lock.
    pub fn after(&self, name: &str, most: usize, migrating: bool) -> (Vec<Arc<str>>, Option<Arc<str>>) {
        use std::ops::Bound::{Excluded, Unbounded};
        let mut names = Vec::new();
        for (i, (name, group)) in self.groups.range::<str, _>((Excluded(name), Unbounded)).enumerate() {
            if migrating || !group.set.is_empty() {
                names.push(name.clone());
            }
            if i + 1 == most {
                return (names, Some(name.clone()));
            }
        }
        (names, None)
    }

    pub fn broker(&self, key: &str) -> Option<&str> {
        value(&self.layers.broker, key).or_else(|| value(&self.layers.cluster, key))
    }

    pub fn partitions(&self, start: u32) -> u32 {
        self.broker("num.partitions").map_or(start, |n| n.parse().unwrap())
    }

    pub(super) fn inherited(&self, k: &Known) -> (&str, i8) {
        let key = k.name;
        if let Some(v) = value(&self.layers.broker, key) {
            (v, BROKER)
        } else if let Some(v) = value(&self.layers.cluster, key) {
            (v, CLUSTER)
        } else {
            (k.default, DEFAULT)
        }
    }

    pub fn enabled(&self, start: &Configs) -> bool {
        let key = "group.coordinator.rebalance.protocols";
        self.broker(key).or_else(|| value(start, key)).is_none_or(|v| v.split(',').any(|s| s.trim() == "consumer"))
    }

    pub fn two_phase(&self, start: &Configs) -> bool {
        let key = "transaction.two.phase.commit.enable";
        self.broker(key).or_else(|| value(start, key)) == Some("true")
    }

    // The front never holds the directory lock while formatting a response.
    pub fn read(&self, kind: i8, name: &str) -> Read {
        let group = (kind == OF_GROUP).then(|| self.groups.get(name)).flatten().map(|g| g.set.clone());
        let mut layers = self.layers.clone();
        if kind == OF_SERVER && name.is_empty() {
            layers.broker = Arc::default();
        }
        Read { group, layers }
    }
}

pub(crate) struct Read {
    layers: Layers,
    group: Option<Arc<Configs>>,
}

impl Read {
    pub fn sources<'a>(&'a self, start: &'a Configs, kind: i8, k: &'static Known) -> Vec<(&'static str, &'a str, i8)> {
        let mut all = Vec::new();
        if let Some(v) = self.group.as_ref().and_then(|set| value(set, k.name)) {
            all.push((k.name, v, GROUP));
        }
        let parent = match (kind, k.name) {
            (OF_GROUP, "consumer.session.timeout.ms") => find(OF_SERVER, "group.consumer.session.timeout.ms"),
            (OF_GROUP, "consumer.heartbeat.interval.ms") => find(OF_SERVER, "group.consumer.heartbeat.interval.ms"),
            (OF_GROUP, "consumer.assignment.interval.ms") => find(OF_SERVER, "group.consumer.assignment.interval.ms"),
            (OF_GROUP, _) => None,
            _ => Some(k),
        };
        if let Some(p) = parent {
            for (set, source) in
                [(&*self.layers.broker, BROKER), (&*self.layers.cluster, CLUSTER), (start, GIVEN_AT_START)]
            {
                if let Some(v) = value(set, p.name) {
                    all.push((p.name, v, source));
                }
            }
        }
        let k = parent.unwrap_or(k);
        all.push((k.name, k.default, DEFAULT));
        all
    }
}

pub(super) struct Book {
    pub policy: Policy,
    pub changed: u64,
    now: View,
    bounds: Bounds,
    pending: VecDeque<(u64, Update)>,
}

impl Book {
    /// The cleaning plan waits for the journal entry of any option it uses.
    pub(super) fn order(&self, topic: &Configs) -> Option<crate::archive::Order> {
        use crate::archive::Order;
        let pick = |key| value(topic, key).unwrap_or_else(|| self.now.inherited(parent(key).unwrap()).0);
        match pick("compaction.strategy") {
            "timestamp" => Some(Order::Timestamp),
            "header" => Some(Order::Header(pick("compaction.strategy.header").into())),
            _ => None,
        }
    }

    pub fn new(start: &Configs) -> Self {
        Self {
            policy: Layers::default().policy(start),
            changed: 0,
            now: View::default(),
            bounds: Bounds::default(),
            pending: VecDeque::new(),
        }
    }

    pub fn for_group(&self, id: &str) -> Policy {
        self.now.groups.get(id).map_or(self.policy, |g| g.on(self.policy))
    }

    pub fn current(&self, kind: i8, name: &str) -> &[(String, String)] {
        match kind {
            OF_GROUP => self.now.groups.get(name).map_or(&[], |g| &g.set[..]),
            _ if name.is_empty() => &self.now.layers.cluster,
            _ => &self.now.layers.broker,
        }
    }

    pub fn source(&self, name: &str) -> Option<&Source> {
        self.now.groups.get(name)?.source.as_deref()
    }

    /// Reconcile with the latest local edit under the same lock as the journal change.
    pub fn reconcile(&self, name: &str, incoming: Configs) -> Result<(Configs, Option<Source>), String> {
        let is = self.current(OF_GROUP, name);
        let before = self.source(name);
        let mut it = incoming.into_iter();
        let Some((key, cluster)) = it.next() else {
            // A source without ListConfigResources cannot confirm an earlier copy.
            if before.is_some() {
                return Err("The source no longer lists group settings.".into());
            }
            return Ok((is.to_vec(), None));
        };
        if !key.is_empty() || cluster.is_empty() || before.is_some_and(|s| s.cluster != cluster) {
            return Err("The group settings belong to a different source.".into());
        }
        let mut set: Configs = it.collect();
        set.sort_unstable();
        check(OF_GROUP, &set)?;
        let mut target = is.to_vec();
        if let Some(previous) = before {
            target.retain(|(k, _)| value(&previous.set, k).is_none());
        }
        for (k, v) in &set {
            if let Some(pair) = target.iter_mut().find(|pair| pair.0 == *k) {
                pair.1.clone_from(v);
            } else {
                target.push((k.clone(), v.clone()));
            }
        }
        for (key, _) in target.iter().chain(is) {
            let old = before.and_then(|s| value(&s.set, key));
            if value(is, key) != value(&target, key) && value(is, key) != old {
                return Err("The same group setting was changed here.".into());
            }
        }
        // An identical value already set here remains local. Its removal at the source must leave it alone.
        set.retain(|(k, _)| value(is, k).is_none() || before.is_some_and(|s| value(&s.set, k).is_some()));
        Ok((target, (!set.is_empty()).then_some(Source { cluster, set })))
    }

    pub fn check(&self, start: &Configs, kind: i8, name: &str, new: &Configs) -> Result<(), String> {
        check(kind, new)?;
        if kind == OF_SERVER {
            let mut layers = self.now.layers.clone();
            layers.put(name, Arc::new(new.clone()));
            layers.valid(start)?;
            self.bounds.check(layers.policy(start))?;
        } else {
            Overrides::new(Arc::new(new.clone())).on(self.policy).validate()?;
        }
        Ok(())
    }

    pub fn apply(
        &mut self,
        start: &Configs,
        kind: i8,
        name: &str,
        configs: &[(&str, &str)],
        entry: u64,
    ) -> Result<(), Malformed> {
        let (kind, configs, source) = if kind == COPIED {
            let split = configs.iter().position(|(k, _)| k.is_empty()).ok_or(Malformed)?;
            let cluster = configs[split].1;
            let set: Configs = configs[split + 1..].iter().map(|&(k, v)| (k.into(), v.into())).collect();
            if cluster.is_empty() || set.is_empty() {
                return Err(Malformed);
            }
            check(OF_GROUP, &set).map_err(|_| Malformed)?;
            (OF_GROUP, &configs[..split], Some(Arc::new(Source { cluster: cluster.into(), set })))
        } else {
            (kind, configs, None)
        };
        if !matches!(kind, OF_SERVER | OF_GROUP)
            || kind == OF_GROUP && name.is_empty()
            || kind == OF_SERVER && !name.is_empty() && !name.parse::<i32>().is_ok_and(|n| n >= 0)
        {
            return Err(Malformed);
        }
        let set: Configs = configs.iter().map(|&(k, v)| (k.into(), v.into())).collect();
        check(kind, &set).map_err(|_| Malformed)?;
        let mut overrides = Overrides::new(Arc::new(set));
        overrides.source = source;
        if kind == OF_GROUP {
            if let Some(previous) = self.now.groups.get(name) {
                self.bounds.count(previous, false);
            }
            self.bounds.count(&overrides, true);
        }
        let update = Update { kind, name: name.into(), overrides };
        self.now.put(update.clone());
        if kind == OF_SERVER {
            self.policy = self.now.layers.policy(start);
        }
        self.pending.push_back((entry, update));
        self.changed = entry;
        Ok(())
    }

    /// Returns whether the retention budget changed. Cleanup may start only after the write is safe.
    pub fn publish(&mut self, durable: u64, directory: &Directory) -> bool {
        let mut clean = false;
        while self.pending.front().is_some_and(|(entry, _)| *entry <= durable) {
            let (_, update) = self.pending.pop_front().unwrap();
            let mut view = directory.group_settings.write().unwrap();
            if update.kind == OF_SERVER {
                let budget = |v: &View| v.broker("velocior.max.log.bytes").map(|n| n.parse::<i64>().unwrap());
                let before = budget(&view);
                view.put(update);
                clean |= before != budget(&view);
                directory.set_message_limit(view.inherited(parent("max.message.bytes").unwrap()).0.parse().unwrap());
            } else {
                view.put(update);
            }
        }
        clean
    }

    pub fn write(&self, w: &mut Writer, node: i32) {
        for (name, set) in [("", &self.now.layers.cluster), (&*node.to_string(), &self.now.layers.broker)] {
            if !set.is_empty() {
                write(w, OF_SERVER, name, set, None);
            }
        }
        for (name, group) in &self.now.groups {
            write(w, OF_GROUP, name, &group.set, group.source.as_deref());
        }
    }
}

impl super::Core {
    pub(super) fn max_log(&self) -> Option<u64> {
        match self.directory.group_settings.read().unwrap().broker("velocior.max.log.bytes") {
            None => self.settings.most,
            Some(v) => v.parse::<u64>().ok(), // -1 removes the limit.
        }
    }

    pub(crate) fn check_group_settings(&self) -> Result<(), String> {
        self.group_settings.now.layers.valid(&self.settings.group_config)?;
        self.group_settings.bounds.check(self.group_settings.policy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        core::{Core, Settings},
        journal::{Journal, Signs},
    };

    fn server(start: Configs) -> Core {
        let settings = Settings { group_config: start, ..Default::default() };
        let journal = Journal::new(settings.shape(), 1, 0, Arc::new(Signs::default()));
        Core::new(settings, Arc::new(journal))
    }

    #[test]
    fn a_produce_request_keeps_its_limit_between_turns() {
        use crate::{
            buf::Buf,
            core::{Address, Event, Peer, configs::Limits, directory::Topic},
            front::{Front, talk::Talk},
            protocol::{
                batch,
                messages::{ProduceRequest, produce_request::*},
                request::ask,
                wire::{Records, Uuid},
            },
        };
        let mut core = server(vec![]);
        let dir = &core.directory;
        let topic = Topic::new(Uuid([1; 16]), "t", Limits::new(&[]), 0, 8);
        dir.put((Arc::new(topic), Arc::default()));
        let mut front = Front::new(Arc::new(Settings::default()), dir.clone(), 8);
        let peer = Arc::new(Peer::new("client".into(), ("here".into(), 9092)));
        let mut connection = Talk::new(Address::default(), peer, false);
        let data = batch::build(&[(0, b"", &[7; 200])], -1, -1, -1);
        let partition_data =
            (0..8).map(|index| PartitionProduceData { index, records: Records::Here(&data) }).collect();
        let topic_data = vec![TopicProduceData { name: "t", partition_data, ..Default::default() }];
        let frame = ask(&ProduceRequest { acks: -1, topic_data, ..Default::default() }, 7, 1, "writer");
        connection.hear(Arc::new(Buf::copy(&frame[4..])), true, &mut front).unwrap();
        let advance = |front: &mut Front, c: &mut Talk| {
            front.spent = 0;
            c.go_on(true, front);
        };
        if front.events.is_empty() {
            advance(&mut front, &mut connection);
        }
        assert!((1..8).contains(&front.events.len()));
        let settings = &mut core.group_settings;
        let key = "velocior.max.log.bytes";
        settings.apply(&vec![], OF_SERVER, "1", &[("message.max.bytes", "128"), (key, "-1")], 2).unwrap();
        assert!(!settings.publish(1, dir));
        assert_eq!(dir.message_limit(), 1048588);
        assert!(settings.publish(2, dir));
        assert_eq!(dir.message_limit(), 128);
        for _ in 0..8 {
            advance(&mut front, &mut connection);
        }
        assert_eq!(front.events.iter().filter(|e| matches!(e, Event::Append(_))).count(), 8);
        settings.apply(&vec![], OF_SERVER, "1", &[], 3).unwrap();
        assert!(settings.publish(3, dir));
        assert_eq!(dir.message_limit(), 1048588);
    }

    #[test]
    fn a_snapshot_remembers_the_origin_of_a_group_setting() {
        let mut old = server(vec![]);
        let key = "consumer.session.timeout.ms";
        let configs = vec![(key, "52000"), ("consumer.assignment.interval.ms", "2000"), ("", "source"), (key, "52000")];
        old.apply(&Change::GroupSettings { kind: COPIED, name: "g", configs }).unwrap();
        let mut new = server(vec![]);
        new.restore(&old.snapshot()).unwrap();
        let book = &new.group_settings;
        assert!(book.reconcile("g", vec![]).is_err());
        let (target, source) = book.reconcile("g", vec![("".into(), "source".into())]).unwrap();
        assert_eq!(target, vec![("consumer.assignment.interval.ms".into(), "2000".into())]);
        assert!(source.is_none());
    }

    #[test]
    fn a_snapshot_keeps_a_local_deletion_out_of_the_public_group_list() {
        let mut old = server(vec![]);
        let key = "consumer.session.timeout.ms";
        let configs = vec![("", "source"), (key, "52000")];
        old.apply(&Change::GroupSettings { kind: COPIED, name: "first", configs }).unwrap();
        old.apply(&Change::GroupSettings { kind: OF_GROUP, name: "second", configs: vec![(key, "51000")] }).unwrap();
        let mut new = server(vec![]);
        new.restore(&old.snapshot()).unwrap();
        let book = &new.group_settings;
        let (names, next) = book.now.after("", 1, false);
        assert!(names.is_empty());
        assert_eq!(book.now.after(&next.unwrap(), 1, false).0[0].as_ref(), "second");
        assert_eq!(book.now.after("", 1, true).0[0].as_ref(), "first");
        let incoming = vec![("".into(), "source".into()), (key.into(), "52000".into())];
        assert!(book.reconcile("first", incoming).is_err());
    }

    #[test]
    fn a_snapshot_keeps_only_overrides_and_checks_the_new_startup_values() {
        const MIN: &str = "group.min.session.timeout.ms";
        const MAX: &str = "group.max.session.timeout.ms";
        let mut old = server(vec![(MIN.into(), "600".into())]);
        let mut apply = |kind, name, configs| old.apply(&Change::GroupSettings { kind, name, configs }).unwrap();
        apply(OF_SERVER, "", vec![(MAX, "3000")]);
        apply(OF_SERVER, "1", vec![("group.max.size", "10")]);
        apply(OF_GROUP, "gone", vec![("consumer.assignment.interval.ms", "777")]);
        apply(OF_GROUP, "gone", Vec::new());
        apply(OF_GROUP, "g", vec![("consumer.session.timeout.ms", "50000")]);
        let snapshot = old.snapshot();
        let mut new = server(vec![(MIN.into(), "700".into())]);
        new.restore(&snapshot).unwrap();
        new.check_group_settings().unwrap();
        let policy = new.group_settings.for_group("g");
        assert_eq!((policy.min, policy.max, policy.classic_size, policy.session), (700, 3000, 10, 50000));
        assert_eq!(new.group_settings.now.groups.len(), 1);
        assert_eq!(snapshot.changes, new.snapshot().changes);
        let mut changed = server(vec![]);
        changed.restore(&snapshot).unwrap();
        assert!(changed.check_group_settings().is_err());
        assert!(
            changed.apply(&Change::GroupSettings { kind: OF_SERVER, name: "", configs: vec![(MAX, "bad")] }).is_err()
        );
    }
}
